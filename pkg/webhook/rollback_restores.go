package webhook

import (
	"context"
	"errors"
	"fmt"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/checkstate"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// rollbackRestoringBlock blocks a PR's check once its rollback-confirm starts
// restoring tables from quarantine. It carries the reason a completed rollback
// carries, so only a fresh plan finding no diff lifts it, and it stays true
// whether the restores finished, were refused, or were cut short by a restart.
var rollbackRestoringBlock = checkBlockReason{
	blockingReason: checkstate.BlockRollbackCompleted,
	message:        "A rollback in this environment restores tables this PR dropped. Plan again to see what the target needs before this check can pass.",
}

// errRollbackRestoreCheckSuperseded reports that the PR's check could not be
// blocked before the restores because a newer apply of the PR took the row.
var errRollbackRestoreCheckSuperseded = errors.New("a newer apply of the pull request holds its stored check state")

// msgRollbackRestoreCheckSuperseded answers a rollback-confirm whose check a
// newer apply of the PR holds, so nothing was restored.
const msgRollbackRestoreCheckSuperseded = "A newer apply of this pull request started in %s after this rollback was planned, so the rollback did not start and nothing was restored. Run the rollback command again to plan from where the database is now."

// errRollbackRestoreCheckMissing reports that an open PR in a repository
// whose checks gate merges has no stored check state for the rollback's
// database, so nothing could be blocked before the restores.
var errRollbackRestoreCheckMissing = errors.New("the open pull request has no stored check state for the database")

// msgRollbackRestoreCheckMissing answers a rollback-confirm on an open PR
// with no stored check state for the database, so nothing was restored.
const msgRollbackRestoreCheckMissing = "This pull request has no check recorded for %s in %s, so the rollback could not block it before restoring tables. The rollback did not start and nothing was restored. Plan this pull request again to record its check, then confirm the rollback again."

// rollbackRestoreRefusals are the reasons the check cannot be blocked before
// the restores, so the confirm stops and tells the operator what to do instead.
// A missing check row stops being missing once the PR is planned again, so the
// refusal is recorded and a re-drive posts it rather than restoring tables
// for a confirm SchemaBot refused (AV-7).
var rollbackRestoreRefusals = []struct {
	err     error
	log     string
	comment func(rollbackConfirmRequest) string
}{
	{
		err: errRollbackRestoreCheckSuperseded,
		log: "rollback-confirm refused: a newer apply of the pull request holds its check, so the check was not blocked and nothing was restored",
		comment: func(confirm rollbackConfirmRequest) string {
			return fmt.Sprintf(msgRollbackRestoreCheckSuperseded, ui.CodeSpan(confirm.environment))
		},
	},
	{
		err: errRollbackRestoreCheckMissing,
		log: "rollback-confirm refused: the open pull request has no stored check state for the database, so the check was not blocked and nothing was restored",
		comment: func(confirm rollbackConfirmRequest) string {
			return fmt.Sprintf(msgRollbackRestoreCheckMissing, ui.CodeSpan(confirm.plan.Database), ui.CodeSpan(confirm.environment))
		},
	},
}

// rollbackConfirmRequest is the rollback-confirm a PR comment asked for: the
// PR, who asked, and the rollback plan its pinned lock names.
type rollbackConfirmRequest struct {
	repo           string
	pr             int
	installationID int64
	requestedBy    string
	environment    string
	plan           *storage.Plan
	lock           *storage.Lock
}

// logAttrs are the identifiers that triage a rollback-confirm's log lines.
func (c rollbackConfirmRequest) logAttrs() []any {
	return []any{"repo", c.repo, "pr", c.pr, "database", c.plan.Database, "database_type", c.plan.DatabaseType,
		"environment", c.environment, "plan_id", c.plan.PlanIdentifier}
}

// gateRollbackRestoresOnCheck blocks the PR's check before a rollback-confirm
// restores tables from quarantine, and reports whether the confirm stops, with
// its disposition. Every rollback restores before its apply is stored or
// reaches the terminal state that moves the check to action_required, whether
// that apply is stored already completed because the restores were all it had
// to do or runs the rest of the rollback. Either way the check is blocked first
// (MG-7). A plan with no restores passes through untouched.
func (h *Handler) gateRollbackRestoresOnCheck(ctx context.Context, confirm rollbackConfirmRequest, result CommandResult) (stop, retry bool, err error) {
	if len(confirm.plan.Restores()) == 0 {
		return false, false, nil
	}
	err = h.blockCheckBeforeRollbackRestores(ctx, confirm)
	if err == nil {
		return false, false, nil
	}
	attrs := append(confirm.logAttrs(), "command", action.RollbackConfirm, "error", err)
	for _, refusal := range rollbackRestoreRefusals {
		if !errors.Is(err, refusal.err) {
			continue
		}
		h.logger.Warn(refusal.log, attrs...)
		retry, err = h.postRecordedAnswer(ctx, confirm.repo, confirm.pr, confirm.installationID, result,
			h.commandErrorBody(action.RollbackConfirm, confirm.environment, confirm.requestedBy, refusal.comment(confirm)))
		return true, retry, err
	}
	h.logger.Error("rollback-confirm did not start: the check could not be blocked before restoring tables from quarantine, so nothing was restored", attrs...)
	h.postRollbackConfirmRetryableError(confirm.repo, confirm.pr, confirm.installationID, confirm.environment, confirm.requestedBy, result.SuppressRetryComments,
		rollbackNotStartedMessage("block this pull request's check before restoring its dropped tables"))
	return true, true, fmt.Errorf("rollback-confirm block check before restoring tables of rollback plan %s %s#%d environment %s: %w",
		confirm.plan.PlanIdentifier, confirm.repo, confirm.pr, confirm.environment, err)
}

// blockCheckBeforeRollbackRestores writes action_required to the PR's stored
// check state for the rollback's database and confirms the Check Run shows it.
// The write is conditioned on no apply of the PR newer than its latest one, so
// an apply that starts after the read keeps the row.
func (h *Handler) blockCheckBeforeRollbackRestores(ctx context.Context, confirm rollbackConfirmRequest) error {
	plan := confirm.plan
	check, err := h.service.Storage().Checks().Get(ctx, confirm.repo, confirm.pr, confirm.environment, plan.DatabaseType, plan.Database)
	if err != nil {
		return fmt.Errorf("look up stored check state: %w", err)
	}
	if check == nil {
		return h.restoresNeedNoCheck(ctx, confirm)
	}
	latest, err := h.latestPRApplyOnTarget(ctx, confirm)
	if err != nil {
		return err
	}
	check.Status = checkStatusCompleted
	check.Conclusion = checkConclusionActionRequired
	check.HasChanges = true
	check.BlockingReason = rollbackRestoringBlock.blockingReason
	check.ErrorMessage = rollbackRestoringBlock.message
	updated, err := h.service.Storage().Checks().MarkActionRequiredBeforeRollbackRestore(ctx, check, latest)
	if err != nil {
		return fmt.Errorf("mark stored check state action_required: %w", err)
	}
	if !updated {
		return errRollbackRestoreCheckSuperseded
	}
	h.logger.Info("blocked the stored check state before a rollback-confirm restores tables from quarantine",
		append(latest.LogAttrs(), "plan_id", plan.PlanIdentifier, "restores", len(plan.Restores()))...)
	return h.showRollbackRestoreBlock(ctx, confirm, latest)
}

// restoresNeedNoCheck decides a rollback-confirm whose PR has no stored check
// state for the database. Nothing gates merge on that state when the
// repository's checks are off or the PR is no longer open, so the restores
// proceed. An open PR whose checks gate merge is refused, since its Check Run
// could not show the block (MG-7).
func (h *Handler) restoresNeedNoCheck(ctx context.Context, confirm rollbackConfirmRequest) error {
	if !h.config().AreChecksEnabled(confirm.repo) {
		h.logger.Info("rollback-confirm restores tables with no stored check state; checks are off for the repository, so nothing gates the pull request",
			confirm.logAttrs()...)
		return nil
	}
	client, err := h.clientForRepo(confirm.repo, confirm.installationID)
	if err != nil {
		return fmt.Errorf("resolve the GitHub App client to read whether the pull request is open: %w", err)
	}
	prInfo, err := client.FetchPullRequestNoCache(ctx, confirm.repo, confirm.pr)
	if err != nil {
		return fmt.Errorf("read whether the pull request is open: %w", err)
	}
	if prInfo.Merged || prInfo.IsClosed() {
		h.logger.Info("rollback-confirm restores tables with no stored check state; the pull request is no longer open, so no check gates it",
			append(confirm.logAttrs(), "merged", prInfo.Merged)...)
		return nil
	}
	return errRollbackRestoreCheckMissing
}

// showRollbackRestoreBlock publishes the blocked stored check state on the
// aggregate Check Run, and returns an error unless the Check Run now shows
// it: a restore must not start while the PR still shows a passing check.
// The stored check state keeps its outcome publish token until it is shown,
// so terminal check reconciliation publishes it again either way.
func (h *Handler) showRollbackRestoreBlock(ctx context.Context, confirm rollbackConfirmRequest, latest *storage.Apply) error {
	ctx = withApplyOutcomePublication(ctx)
	plan := confirm.plan
	client, err := h.clientForRepo(confirm.repo, confirm.installationID)
	if err != nil {
		return fmt.Errorf("resolve the GitHub App client to publish the blocked check: %w", err)
	}
	check, err := h.service.Storage().Checks().Get(ctx, confirm.repo, confirm.pr, confirm.environment, plan.DatabaseType, plan.Database)
	if err != nil {
		return fmt.Errorf("reload the blocked stored check state: %w", err)
	}
	if check == nil {
		return errors.New("the blocked stored check state is gone before it was published")
	}
	prInfo, err := client.FetchPullRequestNoCache(ctx, confirm.repo, confirm.pr)
	if err != nil {
		return fmt.Errorf("read the pull request head to publish the blocked check: %w", err)
	}
	shown, err := h.foldAggregateForApplyOutcome(publishHeadCtx(ctx, latest, prInfo), client, confirm.repo, confirm.pr, aggregatePublishSHA(check, prInfo), confirm.environment)
	if err != nil {
		return fmt.Errorf("publish the blocked check: %w", err)
	}
	if !shown {
		return errors.New("the aggregate Check Run does not show the blocked check")
	}
	h.clearOutcomePublishToken(ctx, check, applyCheckLogFields(latest, "rollback restore"))
	return nil
}

// latestPRApplyOnTarget returns the newest apply of the pull request on the
// rollback's database. A PR rollback always reverses an apply of the PR, so
// finding none is an error.
func (h *Handler) latestPRApplyOnTarget(ctx context.Context, confirm rollbackConfirmRequest) (*storage.Apply, error) {
	plan := confirm.plan
	applies, err := h.service.Storage().Applies().GetByDatabase(ctx, plan.Database, plan.DatabaseType, confirm.environment)
	if err != nil {
		return nil, fmt.Errorf("list applies on database %s: %w", plan.Database, err)
	}
	var latest *storage.Apply
	for _, apply := range applies {
		if apply.Repository != confirm.repo || apply.PullRequest != confirm.pr {
			continue
		}
		if latest == nil || apply.ID > latest.ID {
			latest = apply
		}
	}
	if latest == nil {
		return nil, fmt.Errorf("no apply of %s#%d found on database %s", confirm.repo, confirm.pr, plan.Database)
	}
	return latest, nil
}

// answerRollbackRestored posts the tables a rollback-confirm restored from
// quarantine, and reports whether the confirm is done: a rollback whose only
// work was the restores is stored already completed, so its lock is released
// here and nothing is left to track. A failed release keeps the lock, and the comment
// says how to release it.
func (h *Handler) answerRollbackRestored(ctx context.Context, confirm rollbackConfirmRequest, resp *apitypes.ApplyResponse) bool {
	if len(resp.Restored) == 0 {
		return false
	}
	data := templates.RollbackRestoredData{
		Database:     confirm.plan.Database,
		Environment:  confirm.environment,
		Restored:     resp.Restored,
		RestoredOnly: resp.RestoredOnly,
		Tenant:       h.deploymentTenant(),
	}
	if data.RestoredOnly {
		data.LockHeldBy = h.releaseRestoreOnlyRollbackLock(ctx, confirm)
	}
	h.postComment(confirm.repo, confirm.pr, confirm.installationID, templates.RenderRollbackRestored(data))
	return data.RestoredOnly
}

// rollbackStoredRestoreOnly reports whether existing, the apply plan already
// produced, records a rollback whose only work was restoring tables: one
// stored completed, with nothing else to run.
func rollbackStoredRestoreOnly(plan *storage.Plan, existing *storage.Apply) bool {
	return len(plan.Restores()) > 0 && !plan.HasWork() && state.IsState(existing.State, state.Apply.Completed)
}

// finishStoredRestoreOnlyRollback finishes a restore-only rollback whose apply
// is stored but whose lock still pins its plan: the confirm that stored it
// stopped before releasing the lock and posting the restored tables. A
// restore-only rollback releases its lock as it finishes, so a lock still
// pinning the plan means that release is owed. It does both now, so the
// re-drive leaves the database unlocked and the PR naming what came back.
func (h *Handler) finishStoredRestoreOnlyRollback(ctx context.Context, confirm rollbackConfirmRequest, existing *storage.Apply) {
	h.logger.Info("rollback-confirm found the restore-only rollback already stored while the lock still pins its plan; releasing the lock and posting the restored tables",
		append(existing.LogAttrs(), "command", action.RollbackConfirm, "plan_id", confirm.plan.PlanIdentifier, "lock_owner", confirm.lock.Owner)...)
	restores := api.PlanContentFromStorage(confirm.plan).RollbackRestores
	h.answerRollbackRestored(ctx, confirm, &apitypes.ApplyResponse{Accepted: true, ApplyID: existing.ApplyIdentifier, Restored: restores, RestoredOnly: true})
}

// releaseRestoreOnlyRollbackLock releases the lock of a rollback whose only
// work was its restores, and returns the lock's owner when it could not be
// released, so the comment says how to release it.
func (h *Handler) releaseRestoreOnlyRollbackLock(ctx context.Context, confirm rollbackConfirmRequest) string {
	lock := confirm.lock
	released, err := h.service.Storage().Locks().ReleaseIfPendingPlanID(ctx, confirm.plan.Database, confirm.plan.DatabaseType, lock.Owner, lock.PendingPlanID)
	if err != nil {
		h.logger.Error("rollback restored its tables and had nothing else to run, but the database lock could not be released; applies on this database stay blocked until it is",
			append(confirm.logAttrs(), "lock_owner", lock.Owner, "error", err)...)
		return lock.Owner
	}
	if !released {
		h.logger.Info("rollback restored its tables and had nothing else to run; the lock was already released or now pins another plan, so it is left as it is",
			append(confirm.logAttrs(), "lock_owner", lock.Owner)...)
	}
	return ""
}
