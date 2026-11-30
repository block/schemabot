package webhook

import (
	"context"
	"errors"
	"fmt"

	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// planThisPRShowedBefore returns the newest plan the PR was shown for the same
// change before the automatic apply planned again: the same database,
// environment, head commit, deployment, target and narrowing, as a primary plan
// rather than a rollout member's. Every plan the PR's comments render is stored
// with the head it was made against, and a rollback plan is not, so a plan of
// this head is one an operator saw on the PR. It returns nil when the PR showed
// no such plan, which leaves the apply's own comment as the first disclosure.
func (h *Handler) planThisPRShowedBefore(ctx context.Context, current *storage.Plan) (*storage.Plan, error) {
	plans, err := h.service.Storage().Plans().GetByPR(ctx, current.Repository, current.PullRequest)
	if err != nil {
		return nil, fmt.Errorf("list plans of %s#%d: %w", current.Repository, current.PullRequest, err)
	}
	var shown *storage.Plan
	for _, plan := range plans {
		if !showsTheSameChangeAs(plan, current) {
			continue
		}
		if shown == nil || plan.CreatedAt.After(shown.CreatedAt) || (plan.CreatedAt.Equal(shown.CreatedAt) && plan.ID > shown.ID) {
			shown = plan
		}
	}
	return shown, nil
}

// showsTheSameChangeAs reports whether plan is an earlier plan of the change
// current plans: made for the same head of the same PR, against the same
// database, environment and rollout member, and narrowed the same way.
func showsTheSameChangeAs(plan, current *storage.Plan) bool {
	return plan.PlanIdentifier != current.PlanIdentifier &&
		plan.ID < current.ID &&
		plan.HeadSHA != "" && plan.HeadSHA == current.HeadSHA &&
		plan.PrimaryPlanIdentifier == "" &&
		plan.Database == current.Database &&
		plan.DatabaseType == current.DatabaseType &&
		plan.Environment == current.Environment &&
		plan.Deployment == current.Deployment &&
		plan.Target == current.Target &&
		plan.NarrowedTo == current.NarrowedTo
}

// planChangedSincePRPlanCause names, per table, how the plan the apply would
// run differs from the one the PR showed, so the reader sees what the database
// changed without comparing two comments.
func planChangedSincePRPlanCause(planResp *apitypes.PlanResponse, shown *storage.Plan) *templates.PausedApplyCauseData {
	entries := planDriftEntries(planDriftStatements(responsePlanIdentities(planResp)), planDriftStatements(storedPlanIdentities(shown)), "")
	return &templates.PausedApplyCauseData{
		Heading: fmt.Sprintf("The database changed since this PR's plan at %s, so the apply plans different changes", shown.CreatedAt.UTC().Format("2006-01-02 15:04 UTC")),
		Entries: capPlanDriftEntries(entries),
	}
}

// capPlanDriftEntries keeps a drift disclosure to planDriftEntryCap entries
// and counts the rest.
func capPlanDriftEntries(entries []string) []string {
	if len(entries) <= planDriftEntryCap {
		return entries
	}
	remaining := len(entries) - planDriftEntryCap
	return append(entries[:planDriftEntryCap:planDriftEntryCap],
		fmt.Sprintf("and %d more %s", remaining, ui.PluralizeLabel("change", "changes", remaining)))
}

// pauseAutomaticApply turns an automatic apply into a pending confirmation:
// the lock already pins this plan, so the comment it posts is the one
// apply-confirm acts on. The check record is stored before the comment, so the
// pause is acknowledged only once the stored check state blocks the merge gate
// on the pending changes. A storage failure releases the lock (keyed on this
// plan's intent) and stays retryable: the re-drive plans from the top,
// reacquires the lock, and reaches the same pause, so the pause is never
// acknowledged over unknown check state. reason names the pause in logs.
func (h *Handler) pauseAutomaticApply(
	ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64,
	schemaResult *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment, requestedBy string,
	result CommandResult, rollout reviewDriftOutcome, runsMemberWork bool, commentData templates.PlanCommentData, reason string,
) (bool, error) {
	database, dbType := schemaResult.Database, schemaResult.Type
	headSHA, checkErr := h.storeApplyCheckRecord(ctx, client, repo, pr, schemaResult, planResp, environment, rollout, runsMemberWork)
	if errors.Is(checkErr, errPRClosed) {
		return h.stopApplyOnClosedPR(ctx, client, repo, pr, installationID, database, dbType, environment, planResp.PlanID, requestedBy, result.SuppressRetryComments)
	}
	if checkErr != nil {
		h.logger.Error("failed to store check state for a paused automatic apply; the merge gate does not reflect the pending changes, so the command stays retryable",
			"repo", repo, "pr", pr, "database", database, "database_type", dbType,
			"environment", environment, "plan_id", planResp.PlanID, "reason", reason, "error", checkErr)
		h.releaseApplyLockIfIntentUnchanged(ctx, repo, pr, database, dbType, environment, planResp.PlanID, reason+" check state store failure")
		if !result.SuppressRetryComments {
			h.postCommandError(repo, pr, installationID, action.Apply, environment, requestedBy,
				"SchemaBot could not record the check state for this apply. Retry the command, and see server logs if it persists.")
		}
		return true, fmt.Errorf("apply command %s check record %s#%d: %w", reason, repo, pr, checkErr)
	}
	if headSHA != "" {
		h.updateAggregateCheck(ctx, client, repo, pr, headSHA)
	}
	if postErr := h.postPendingConfirmation(ctx, repo, pr, installationID, database, dbType, environment, planResp.PlanID,
		templates.RenderPlanComment(commentData), reason+" disclosure post failure"); postErr != nil {
		return true, fmt.Errorf("apply command %s disclosure %s#%d: %w", reason, repo, pr, postErr)
	}
	return false, nil
}
