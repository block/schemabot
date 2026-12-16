package webhook

import (
	"context"
	"errors"
	"fmt"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/checkstate"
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
// its disposition. A rollback that only restores stores no apply, so no apply
// reaches the terminal state that moves the check to action_required. A mixed
// rollback restores before it stores its apply. Either way the check is
// blocked first (MG-7). A plan with no restores passes through untouched.
func (h *Handler) gateRollbackRestoresOnCheck(ctx context.Context, confirm rollbackConfirmRequest, suppressRetryComments bool) (stop, retry bool, err error) {
	if len(confirm.plan.Restores()) == 0 {
		return false, false, nil
	}
	err = h.blockCheckBeforeRollbackRestores(ctx, confirm)
	if err == nil {
		return false, false, nil
	}
	attrs := append(confirm.logAttrs(), "command", action.RollbackConfirm, "error", err)
	if errors.Is(err, errRollbackRestoreCheckSuperseded) {
		h.logger.Warn("rollback-confirm refused: a newer apply of the pull request holds its check, so the check was not blocked and nothing was restored", attrs...)
		h.postCommandError(confirm.repo, confirm.pr, confirm.installationID, action.RollbackConfirm, confirm.environment, confirm.requestedBy,
			fmt.Sprintf(msgRollbackRestoreCheckSuperseded, ui.CodeSpan(confirm.environment)))
		return true, false, nil
	}
	h.logger.Error("rollback-confirm did not start: the check could not be blocked before restoring tables from quarantine, so nothing was restored", attrs...)
	h.postRollbackConfirmRetryableError(confirm.repo, confirm.pr, confirm.installationID, confirm.environment, confirm.requestedBy, suppressRetryComments,
		rollbackNotStartedMessage("block this pull request's check before restoring its dropped tables"))
	return true, true, fmt.Errorf("rollback-confirm block check before restoring tables of rollback plan %s %s#%d environment %s: %w",
		confirm.plan.PlanIdentifier, confirm.repo, confirm.pr, confirm.environment, err)
}

// blockCheckBeforeRollbackRestores writes action_required to the PR's stored
// check state for the rollback's database and publishes it on the Check Run.
// The write is conditioned on no apply of the PR newer than its latest one, so
// an apply that starts after the read keeps the row. A PR with no stored check
// state for the database has nothing gating it, so nothing is written.
func (h *Handler) blockCheckBeforeRollbackRestores(ctx context.Context, confirm rollbackConfirmRequest) error {
	plan := confirm.plan
	check, err := h.service.Storage().Checks().Get(ctx, confirm.repo, confirm.pr, confirm.environment, plan.DatabaseType, plan.Database)
	if err != nil {
		return fmt.Errorf("look up stored check state: %w", err)
	}
	if check == nil {
		h.logger.Info("rollback-confirm restores tables with no stored check state for the database; nothing gates the pull request on it",
			confirm.logAttrs()...)
		return nil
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
	updated, err := h.service.Storage().Checks().MarkActionRequiredForApply(ctx, check, latest)
	if err != nil {
		return fmt.Errorf("mark stored check state action_required: %w", err)
	}
	if !updated {
		return errRollbackRestoreCheckSuperseded
	}
	h.logger.Info("blocked the check before a rollback-confirm restores tables from quarantine",
		append(latest.LogAttrs(), "plan_id", plan.PlanIdentifier, "restores", len(plan.Restores()))...)
	if _, _, published := h.publishApplyAggregate(ctx, latest, applyCheckLogFields(latest, "rollback restore"), false); !published {
		return fmt.Errorf("publish the blocked check on the Check Run for apply %s", latest.ApplyIdentifier)
	}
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
// work was the restores stores no apply, so its lock is released here and
// nothing is left to track. A failed release keeps the lock, and the comment
// says how to release it.
func (h *Handler) answerRollbackRestored(ctx context.Context, confirm rollbackConfirmRequest, resp *apitypes.ApplyResponse, applyID int64) bool {
	if len(resp.Restored) == 0 {
		return false
	}
	data := templates.RollbackRestoredData{
		Database:     confirm.plan.Database,
		Environment:  confirm.environment,
		Restored:     resp.Restored,
		RestoredOnly: applyID <= 0,
		Tenant:       h.deploymentTenant(),
	}
	if data.RestoredOnly {
		data.LockHeldBy = h.releaseRestoreOnlyRollbackLock(ctx, confirm)
	}
	h.postComment(confirm.repo, confirm.pr, confirm.installationID, templates.RenderRollbackRestored(data))
	return data.RestoredOnly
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
