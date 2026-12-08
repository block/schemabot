package webhook

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// planThisPRShowedBefore returns the plan the PR showed last for the same
// change before the automatic apply planned again: the same database,
// environment, head commit, deployment, target and narrowing, as a primary plan
// rather than a rollout member's. Only a plan whose comment was posted counts,
// and the last one is the last to post, not the last to be made: two plans of
// one head can post in the other order. A plan is stored before its comment, so
// one whose comment failed to post, or was held back because the visible
// comment still answered, is a plan nobody saw, and the comparison stays with
// the last one somebody did. It returns nil when the PR showed no such plan,
// which leaves the apply's own comment as the first disclosure. The plan it
// returns can lack ShownAt (see publicationUnrecorded).
//
// A push that changes no schema input keeps the visible plan comment of an
// earlier head rather than posting a new one, so the PR can show no plan of
// the current head at all. The plan behind that visible comment is then what
// the operator saw, and it is the one compared.
func (h *Handler) planThisPRShowedBefore(ctx context.Context, current *storage.Plan) (*storage.Plan, error) {
	plans, err := h.service.Storage().Plans().GetByPR(ctx, current.Repository, current.PullRequest)
	if err != nil {
		return nil, fmt.Errorf("list plans of %s#%d: %w", current.Repository, current.PullRequest, err)
	}
	if shown := lastPostedPlanOfChange(plans, current); shown != nil {
		return shown, nil
	}
	visible, err := h.visiblePlanComment(ctx, current.Repository, current.PullRequest, current.Database, string(current.DatabaseType))
	if err != nil {
		return nil, fmt.Errorf("read the plan comment %s#%d shows for database %s: %w", current.Repository, current.PullRequest, current.Database, err)
	}
	if visible == nil || visible.HeadSHA == "" || visible.HeadSHA == current.HeadSHA {
		h.logger.Debug("no plan comment of an earlier head is visible to compare the apply's plan against",
			"repo", current.Repository, "pr", current.PullRequest, "database", current.Database,
			"database_type", current.DatabaseType, "environment", current.Environment, "head_sha", current.HeadSHA)
		return nil, nil
	}
	shown := lastPostedPlanOfChangeAtHead(plans, current, visible.HeadSHA)
	if shown != nil {
		h.logger.Info("comparing the apply's plan with the plan behind the visible comment of an earlier head",
			"repo", current.Repository, "pr", current.PullRequest, "database", current.Database,
			"database_type", current.DatabaseType, "environment", current.Environment,
			"head_sha", current.HeadSHA, "shown_head_sha", visible.HeadSHA, "shown_plan_id", shown.PlanIdentifier)
	}
	return shown, nil
}

// lastPostedPlanOfChange returns, of the plans, the one whose comment began
// posting last among those showing the same change as current, or nil.
func lastPostedPlanOfChange(plans []*storage.Plan, current *storage.Plan) *storage.Plan {
	return lastPostedPlanOfChangeAtHead(plans, current, current.HeadSHA)
}

// lastPostedPlanOfChangeAtHead is lastPostedPlanOfChange for plans made for
// headSHA, which may be an earlier head of the PR than current's.
func lastPostedPlanOfChangeAtHead(plans []*storage.Plan, current *storage.Plan, headSHA string) *storage.Plan {
	var shown *storage.Plan
	for _, plan := range plans {
		if !showsTheSameChangeAtHead(plan, current, headSHA) {
			continue
		}
		if shown == nil || postedAfter(plan, shown) {
			shown = plan
		}
	}
	return shown
}

// postedAfter reports whether plan's comment began posting after other's,
// taking the later-stored plan when both began at the same instant.
func postedAfter(plan, other *storage.Plan) bool {
	if plan.PostingAt.Equal(*other.PostingAt) {
		return plan.ID > other.ID
	}
	return plan.PostingAt.After(*other.PostingAt)
}

// publicationUnrecorded reports whether the plan's comment began posting but
// was never recorded as posted: it is still posting, or it posted and the
// record failed. Whether the PR shows this plan is then unknown.
func publicationUnrecorded(plan *storage.Plan) bool {
	return plan.ShownAt == nil
}

// showsTheSameChangeAs reports whether plan is an earlier plan of the change
// current plans, whose comment began posting: made for the same head of the
// same PR, against the same database, environment and rollout member, and
// narrowed the same way.
func showsTheSameChangeAs(plan, current *storage.Plan) bool {
	return showsTheSameChangeAtHead(plan, current, current.HeadSHA)
}

// showsTheSameChangeAtHead is showsTheSameChangeAs for a plan made for
// headSHA rather than current's own head.
func showsTheSameChangeAtHead(plan, current *storage.Plan, headSHA string) bool {
	return plan.PlanIdentifier != current.PlanIdentifier &&
		plan.PostingAt != nil &&
		plan.ID < current.ID &&
		plan.HeadSHA != "" && plan.HeadSHA == headSHA &&
		plan.PrimaryPlanIdentifier == "" &&
		plan.Database == current.Database &&
		plan.DatabaseType == current.DatabaseType &&
		plan.Environment == current.Environment &&
		plan.Deployment == current.Deployment &&
		plan.Target == current.Target &&
		plan.NarrowedTo == current.NarrowedTo
}

// prPlanChanged reports whether the plan the apply would run differs from the
// one the PR showed in anything the apply executes or the comment showed: the
// table changes and each shard's own changes, the objects each statement acts
// on, how each runs, its unsafe verdict, and the finalizers and VSchema.
func prPlanChanged(shown, current *storage.Plan) bool {
	return memberWorkDifference(shown, current) != workUnchanged
}

// planChangedSincePRPlanCause names how the plan the apply would run differs
// from the one the PR showed, so the reader sees what the database changed
// without comparing two comments: per table for the statements, per shard for
// a shard's own statements, and per table for a statement that now acts on
// another object. A difference outside those, such as how a statement runs,
// is named once for the whole plan.
func planChangedSincePRPlanCause(shown, current *storage.Plan) *templates.PausedApplyCauseData {
	entries := planDriftEntries(planDriftStatements(storedPlanIdentities(current)), planDriftStatements(storedPlanIdentities(shown)), "")
	entries = append(entries, shardStatementEntries(shown, current)...)
	entries = append(entries, changedObjectEntries(objectsChangedSinceReview(shown, current), "")...)
	if len(entries) == 0 {
		entries = targetPlanDriftEntries(shown, current, "")
	}
	return &templates.PausedApplyCauseData{
		Heading: fmt.Sprintf("The database changed since this PR's plan at %s, so the apply plans different changes", shown.CreatedAt.UTC().Format("2006-01-02 15:04 UTC")),
		Entries: capPlanDriftEntries(entries),
	}
}

// shardStatementEntries names each shard whose own statements differ between
// the two plans, including a shard only one of them has.
func shardStatementEntries(was, is *storage.Plan) []string {
	type shardKey struct{ namespace, shard string }
	changesByShard := func(plan *storage.Plan) map[shardKey][]storage.TableChange {
		byShard := make(map[shardKey][]storage.TableChange, len(plan.Shards))
		for _, shard := range plan.Shards {
			key := shardKey{shard.Namespace, shard.Shard}
			byShard[key] = append(byShard[key], shard.Changes...)
		}
		return byShard
	}
	before, after := changesByShard(was), changesByShard(is)
	keys := make(map[shardKey]struct{}, len(before)+len(after))
	for key := range before {
		keys[key] = struct{}{}
	}
	for key := range after {
		keys[key] = struct{}{}
	}
	sorted := slices.SortedFunc(maps.Keys(keys), func(a, b shardKey) int {
		return cmp.Or(cmp.Compare(a.namespace, b.namespace), cmp.Compare(a.shard, b.shard))
	})
	var entries []string
	for _, key := range sorted {
		if slices.EqualFunc(before[key], after[key], sameStatement) {
			continue
		}
		entries = append(entries, fmt.Sprintf("Shard `%s/%s`: its statements changed", key.namespace, key.shard))
	}
	return entries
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
