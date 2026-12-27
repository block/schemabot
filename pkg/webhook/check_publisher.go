package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

func (h *Handler) shouldPublishChecks(ctx context.Context, repo string, operation string) bool {
	if h.service == nil || h.service.Config().AreChecksEnabled(repo) {
		return true
	}
	metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
		Operation:  operation,
		Repository: repo,
		Status:     "skipped",
	})
	h.logger.Info("status check publishing disabled for repository", "repo", repo, "operation", operation)
	return false
}

// verifyHeadSHAStillCurrentForPR returns false when writing status check state
// for headSHA would be unsafe because the PR now points at a different commit
// SHA. It records a metric and logs the reason before every false return so
// callers can stop without adding duplicate log noise.
func (h *Handler) verifyHeadSHAStillCurrentForPR(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA, operation string) bool {
	current, _ := h.verifyHeadSHACurrency(ctx, client, repo, pr, headSHA, operation)
	return current
}

// verifyHeadSHACurrency is the lossless form of verifyHeadSHAStillCurrentForPR:
// it returns the same current bool plus the underlying error so a caller with a
// retry mechanism can tell a transient failure (empty head SHA or a PR-fetch
// error, both non-nil) apart from a genuinely superseded head (current=false,
// err=nil), which must never be retried as if GitHub had failed. It records the
// same metrics and logs as before. A superseded head is not an operational
// failure, so it returns a nil error. Verified branch exclusion instead returns
// errPRTargetExcluded, allowing retry owners to stop without treating it as
// infrastructure failure.
func (h *Handler) verifyHeadSHACurrency(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA, operation string) (bool, error) {
	if headSHA == "" {
		return h.verifyPublicationPRInfo(ctx, client, repo, pr, headSHA, operation, nil)
	}

	prInfo, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  operation,
			Repository: repo,
			Status:     "error",
		})
		h.logger.Error("failed to verify status check head SHA before update",
			"repo", repo, "pr", pr, "head_sha", headSHA, "operation", operation, "error", err)
		return false, fmt.Errorf("verify head SHA for %s#%d (%s): %w", repo, pr, operation, err)
	}
	return h.verifyPublicationPRInfo(ctx, client, repo, pr, headSHA, operation, prInfo)
}

// verifyPublicationSnapshot validates the initial discovery snapshot without
// spending another GitHub request. Every Check Run write still performs the
// uncached verification above after its scope and stored inputs are read.
func (h *Handler) verifyPublicationSnapshot(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA, operation string) (bool, error) {
	snapshot, ok := ctx.Value(publicationTargetKey{}).(publicationTarget)
	if !ok {
		return false, fmt.Errorf("missing publication target snapshot for %s#%d", repo, pr)
	}
	return h.verifyPublicationPRInfo(ctx, client, repo, pr, headSHA, operation, &snapshot.info)
}

func (h *Handler) verifyPublicationPRInfo(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA, operation string, prInfo *ghclient.PullRequestInfo) (bool, error) {
	if headSHA == "" {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  operation,
			Repository: repo,
			Status:     "error",
		})
		h.logger.Error("refusing to update status check without head SHA", "repo", repo, "pr", pr, "operation", operation)
		return false, fmt.Errorf("verify head SHA for %s#%d (%s): missing head SHA", repo, pr, operation)
	}

	if prInfo.HeadSHA != headSHA {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  operation,
			Repository: repo,
			Status:     "stale",
		})
		h.logger.Info("skipping stale status check update because head SHA is no longer current for PR",
			"repo", repo, "pr", pr, "operation", operation,
			"stale_head_sha", headSHA, "current_head_sha", prInfo.HeadSHA)
		return false, nil
	}
	var snapshotInfo *ghclient.PullRequestInfo
	if snapshot, ok := ctx.Value(publicationTargetKey{}).(publicationTarget); ok && snapshot.repository == repo && snapshot.pr == pr {
		if !samePRTargetContext(&snapshot.info, prInfo) {
			h.logger.Info("discarding check publication because PR target changed", "repo", repo, "pr", pr, "head_sha", headSHA, "operation", operation)
			return false, nil
		}
		snapshotInfo = &snapshot.info
	}
	if discardsPublicationOnClose(ctx, snapshotInfo, prInfo) {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  operation,
			Repository: repo,
			Status:     "skipped",
		})
		h.logger.Info("discarding check publication because the PR is closed; a closed PR's check state is not recreated",
			"repo", repo, "pr", pr, "head_sha", headSHA, "operation", operation, "merged", prInfo.Merged, "plan", isPlanPublication(ctx))
		return false, nil
	}
	decision, err := h.evaluatePRTarget(ctx, client, repo, prInfo)
	if err != nil {
		h.logger.Error("failed to verify status check target before update", "repo", repo, "pr", pr, "head_sha", headSHA, "operation", operation, "error", err)
		return false, fmt.Errorf("verify publication target for %s#%d: %w", repo, pr, err)
	}
	if !decision.Eligible {
		h.logger.Info("check publication suppressed for excluded PR target", "repo", repo, "pr", pr, "head_sha", headSHA, "effective_target", decision.Target, "operation", operation)
		return false, errPRTargetExcluded
	}
	return true, nil
}

// aggregateFoldFollowUp names the post-fold side effect a caller must apply
// after updateAggregateCheckOnce returns. The one-shot fold never schedules a
// timer or mutates the re-fold budget itself, so the owner of retries (the
// updateAggregateCheck wrapper today; the durable dispatch path later) decides
// how to act on the disposition. A ScheduleParticipantRefold follow-up with a
// nil error means the aggregate was published but at least one expected
// participant has not yet converged (not reported, not terminal, or its Check
// Run read failed).
//
// Participant Check Run *read* failures are deliberately conveyed only through
// this retriable disposition, not the error return: participant convergence is
// owned by the re-fold budget, and folding those reads into the error would make
// a retry-owning caller (the durable path) and the re-fold timer double-retry
// the same condition. So a nil error here does NOT assert that no operational
// GitHub read failed during the fold — only that the fold itself completed and
// the aggregate was written. Operational failures the caller must react to (head
// verification, PR-files fetch, per-environment upserts) do return a non-nil
// error alongside their disposition.
type aggregateFoldFollowUp uint8

const (
	aggregateFoldNoFollowUp aggregateFoldFollowUp = iota
	aggregateFoldClearParticipantRefoldBudget
	aggregateFoldScheduleRefold
	aggregateFoldScheduleParticipantRefold
)

// updateAggregateCheck is the fire-and-forget wrapper: it folds the aggregate
// and applies the returned follow-up (timer scheduling / budget clearing) that
// the callers with no way to react to a failed fold rely on. Callers that own a
// retry mechanism call updateAggregateCheckOnce directly and act on its error.
func (h *Handler) updateAggregateCheck(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string) {
	followUp, _ := h.updateAggregateCheckOnce(ctx, client, repo, pr, headSHA)
	h.applyAggregateFoldFollowUp(ctx, client, repo, pr, headSHA, followUp)
}

// planFold names a plan path that stored check state for a PR head, and the
// environment and database the state is for.
type planFold struct {
	repo        string
	pr          int
	headSHA     string
	path        string
	environment string
	database    string
}

// logAttrs returns the identifiers the path's logs carry.
func (f planFold) logAttrs() []any {
	return []any{"repo", f.repo, "pr", f.pr, "head_sha", f.headSHA, "plan_path", f.path,
		"environment", f.environment, "database", f.database}
}

// foldAggregateWithCatchUp folds the PR's aggregate once after a plan path
// stored check state, and applies the fold's follow-up as updateAggregateCheck
// does. When the fold fails, the Check Run on the head can still show an
// earlier pass over stored check state that now blocks the merge, and the
// in-memory re-fold timer is not armed on every deployment, so it queues a
// durable re-plan of the head that folds the aggregate again once GitHub
// answers (MG-1, MG-10).
func (h *Handler) foldAggregateWithCatchUp(ctx context.Context, client *ghclient.InstallationClient, fold planFold) {
	followUp, err := h.updateAggregateCheckOnce(ctx, client, fold.repo, fold.pr, fold.headSHA)
	h.applyAggregateFoldFollowUp(ctx, client, fold.repo, fold.pr, fold.headSHA, followUp)
	if err != nil {
		h.queuePlanFoldCatchUp(ctx, client, fold, err)
	}
}

// queuePlanFoldCatchUp queues the durable re-plan of a head whose aggregate
// fold failed after a plan stored check state. A failure to queue it
// is logged with the fold's own error, since the Check Run then stays wrong
// until the PR is pushed or its SchemaBot check is re-run.
func (h *Handler) queuePlanFoldCatchUp(ctx context.Context, client *ghclient.InstallationClient, fold planFold, foldErr error) {
	repo := storage.CanonicalKey(fold.repo)
	installationID := client.InstallationID()
	if installationID <= 0 {
		var err error
		installationID, err = h.resolveRepoWebhookInstallation(ctx, repo)
		if err != nil {
			h.logger.Error("a plan stored check state, but the aggregate fold that publishes it failed and no re-plan could be queued without the installation; the Check Run keeps its old result until the PR is pushed or its SchemaBot check is re-run",
				append(fold.logAttrs(), "fold_error", foldErr, "error", err)...)
			return
		}
	}
	next, err := h.nextPlanFoldCatchUp(ctx, repo, fold)
	if err == nil && next.guid != "" && !next.covered {
		_, err = h.enqueueSynthesizedHeadDelivery(ctx, next.guid, repo, fold.pr, fold.headSHA, installationID, next.notBefore)
	}
	switch {
	case err != nil:
		h.logger.Error("a plan stored check state, but the aggregate fold that publishes it failed and no re-plan could be queued; the Check Run keeps its old result until the PR is pushed or its SchemaBot check is re-run",
			append(fold.logAttrs(), "fold_error", foldErr, "error", err)...)
	case next.guid == "":
		h.logger.Error("a plan stored check state, but the aggregate fold that publishes it failed after every re-plan the catch-up budget allows, so the Check Run keeps its old result until the PR is pushed or its SchemaBot check is re-run",
			append(fold.logAttrs(), "catch_ups", maxPlanFoldCatchUps, "error", foldErr)...)
	default:
		h.logger.Warn("a plan stored check state, but the aggregate fold that publishes it failed; a durable re-plan of the PR head is queued to correct the Check Run",
			append(fold.logAttrs(), "delivery_id", next.guid, "already_queued", next.covered, "not_before", next.notBefore, "error", foldErr)...)
	}
}

// planFoldCatchUp is the catch-up delivery queuePlanFoldCatchUp queues: its
// GUID, when it may first run, and whether a queued delivery that has not yet
// run already covers the head. An empty guid means the budget is spent.
type planFoldCatchUp struct {
	guid      string
	notBefore *time.Time
	covered   bool
}

// nextPlanFoldCatchUp picks the catch-up for a failed fold. Each catch-up of a
// head and path is a numbered delivery, and a fold failure queues the first
// number with no delivery yet. So a catch-up whose own re-plan fails its fold
// queues the next one, rather than deduplicating against itself while it runs
// or reopening itself at once after it completes. A delivery that is queued and
// has not run yet will plan and fold again, so it covers the failure. Every
// catch-up after the first waits a doubling backoff, and after
// maxPlanFoldCatchUps catch-ups no more are queued.
func (h *Handler) nextPlanFoldCatchUp(ctx context.Context, repo string, fold planFold) (planFoldCatchUp, error) {
	store := h.webhookEventStore()
	if store == nil {
		return planFoldCatchUp{}, fmt.Errorf("webhook event storage is unavailable")
	}
	for generation := range maxPlanFoldCatchUps {
		guid := synthesizedDeliveryGUID(repo, fold.pr, fold.headSHA, planFoldCatchUpIdentity(fold.path, generation))
		prior, err := store.GetByDeliveryID(ctx, storage.ProviderGitHub, guid)
		if err != nil {
			return planFoldCatchUp{}, fmt.Errorf("read plan fold catch-up %s for %s#%d: %w", guid, repo, fold.pr, err)
		}
		switch {
		case prior == nil:
			return planFoldCatchUp{guid: guid, notBefore: planFoldCatchUpNotBefore(generation)}, nil
		case prior.State == storage.WebhookEventPending || prior.State == storage.WebhookEventFailedRetryable:
			return planFoldCatchUp{guid: guid, covered: true}, nil
		}
	}
	return planFoldCatchUp{}, nil
}

// planFoldCatchUpNotBefore is when the catch-up of generation may first run.
// The first runs at once, and each later one waits twice as long as the one
// before it.
func planFoldCatchUpNotBefore(generation int) *time.Time {
	if generation == 0 {
		return nil
	}
	at := time.Now().Add(planFoldCatchUpBackoff << (generation - 1))
	return &at
}

// The plan paths that fold the aggregate through foldAggregateWithCatchUp.
const (
	planFoldPathManualPlan         = "manual-plan"
	planFoldPathNamespacePlacement = "namespace-placement"
	planFoldPathPlanFailures       = "plan-failures"
	planFoldPathPausedApply        = "paused-apply"
)

const (
	// maxPlanFoldCatchUps bounds how many catch-up re-plans one head and plan
	// path get for failed aggregate folds. With planFoldCatchUpBackoff they
	// span about 15 minutes, which outlasts a short GitHub outage without
	// re-planning the head for as long as a Check Run write keeps failing.
	maxPlanFoldCatchUps = 5
	// planFoldCatchUpBackoff is how long the second catch-up waits. Each later
	// one waits twice as long.
	planFoldCatchUpBackoff = time.Minute
)

// planFoldCatchUpIdentity scopes a plan path's catch-up delivery to that path
// and its generation, so a failed fold on one path does not share a dedup key
// with another path's on the same head, and each catch-up has its own row.
func planFoldCatchUpIdentity(path string, generation int) string {
	return fmt.Sprintf("plan-fold\x00%s\x00%d", path, generation)
}

// applyAggregateFoldFollowUp applies the in-memory post-fold side effect
// updateAggregateCheckOnce returns: scheduling a bounded re-fold timer or
// clearing the participant re-fold budget. It is shared by the fire-and-forget
// wrapper and the durable dispatch path so both react to a disposition the same
// way; the fold core never mutates timers or the budget itself.
func (h *Handler) applyAggregateFoldFollowUp(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, followUp aggregateFoldFollowUp) {
	switch followUp {
	case aggregateFoldNoFollowUp:
	case aggregateFoldClearParticipantRefoldBudget:
		h.clearParticipantRefoldBudget(repo, pr)
	case aggregateFoldScheduleRefold:
		h.scheduleAggregateRefoldIfConfigured(ctx, repo, pr, client.InstallationID())
	case aggregateFoldScheduleParticipantRefold:
		h.scheduleParticipantRefold(ctx, repo, pr, client.InstallationID())
	default:
		// A follow-up the fold core returns but this switch doesn't apply would
		// silently drop the post-fold side effect (a re-fold that never gets
		// scheduled, a budget that never clears). Fail loud so a new disposition
		// can't no-op here unnoticed.
		h.logger.Error("unhandled aggregate fold follow-up, post-fold side effect dropped",
			"repo", repo, "pr", pr, "head_sha", headSHA, "follow_up", followUp)
	}
}

// updateAggregateCheckOnce recomputes and creates/updates aggregate check runs
// that roll up per-database checks for a PR. It does the fold exactly once and
// returns the follow-up its caller must apply plus the underlying error, so a
// caller with a retry mechanism can react to a failed fold. It never schedules a
// timer or mutates the re-fold budget itself.
//
// When allowed_environments is configured, per-environment aggregates are created
// (e.g., "SchemaBot (staging)") that only roll up checks for that environment.
// Deployments can customize the base name when independent SchemaBot gates share
// a repository.
//
// When allowed_environments is NOT configured, a single aggregate is created
// that rolls up all per-database checks. Before it publishes a pass, or when
// nothing is stored at all, the fold verifies which local databases the PR's
// head expects a result from and folds a pending result for each one with no
// stored check state, so a missing result blocks.
//
// Aggregate logic (first match wins):
//   - ANY check "in_progress"     → aggregate status "in_progress"
//   - ANY check "failure"         → aggregate "failure"
//   - ANY check "action_required" → aggregate "action_required"
//   - ALL checks "success"        → aggregate "success"
//   - NO applicable contributions → verified no-work success
func (h *Handler) updateAggregateCheckOnce(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string) (aggregateFoldFollowUp, error) {
	if !h.shouldPublishChecks(ctx, repo, "aggregate_check_sync") {
		recordAggregateUngated(ctx)
		return aggregateFoldNoFollowUp, nil
	}
	// The fold reads trees and config files to decide what the aggregate says,
	// so the quota reserve, which is held back for check publication, sends
	// those reads instead of deferring them like a plan's.
	ctx = ghclient.WithCheckPublicationReads(ctx)

	ctx, snapshotErr := snapshotPublicationTarget(ctx, client, repo, pr)
	if snapshotErr != nil {
		return aggregateFoldScheduleRefold, snapshotErr
	}

	current, err := h.verifyPublicationSnapshot(ctx, client, repo, pr, headSHA, "aggregate_check_sync")
	if !current {
		// A non-current head covers a transient PR-fetch failure (non-nil err)
		// as well as a genuinely newer head (nil err); either way a leader's
		// next re-fold fetches the then-current head, so arm a bounded re-fold
		// instead of stranding an aggregate waiting on a participant re-read.
		// verifyHeadSHACurrency already logged the reason.
		if errors.Is(err, errPRTargetExcluded) {
			recordAggregateUngated(ctx)
			return aggregateFoldNoFollowUp, nil
		}
		return aggregateFoldScheduleRefold, err
	}

	checks, err := h.service.Storage().Checks().GetByPR(ctx, repo, pr)
	if err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  "aggregate_check_sync",
			Repository: repo,
			Status:     "error",
		})
		h.logger.Error("failed to fetch checks for aggregate", "repo", repo, "pr", pr, "error", err)
		// A storage blip must not end a leader's retry chain while its
		// aggregate renders unresolved participants as in_progress; the
		// bounded re-fold retries the read.
		return aggregateFoldScheduleRefold, fmt.Errorf("fetch checks for aggregate %s#%d: %w", repo, pr, err)
	}

	// Filter out aggregate checks — only per-database checks contribute
	var dbChecks []*storage.Check
	for _, c := range checks {
		if !isAggregateCheck(c) {
			dbChecks = append(dbChecks, c)
		}
	}

	config := h.service.Config()

	// The aggregate-check leader gates its per-environment aggregate on the
	// Check Runs published by participant deployments, so it must fold those in
	// even when it has no per-database checks of its own. Non-leaders (and repos
	// with no aggregate config) fold no participants.
	var expectedParticipants []api.ExpectedTenant
	// leaderFiles is the PR's files the unscoped leader read to select its
	// participants; nil when the leader did not read them. Proving a passing
	// unscoped aggregate reuses them rather than listing them again.
	var leaderFiles *aggregatePRFiles
	if config.IsAggregateLeaderForRepo(repo) && len(config.AllowedEnvironments) == 0 {
		files, err := client.FetchPRFiles(ctx, repo, pr)
		if err != nil {
			// The leader cannot determine which participants a PR requires without
			// the changed files. Fail closed: do not publish an aggregate at all,
			// which leaves any existing (still-blocking) aggregate in place rather
			// than downgrading it to a passing success we cannot justify. The read
			// failure is as transient as a failed participant Checks read, so arm
			// a bounded re-fold — otherwise one API blip strands the aggregate
			// until an external event re-folds it.
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:  "aggregate_check_sync",
				Repository: repo,
				Status:     "error",
			})
			h.logger.Error("aggregate leader cannot fetch PR files, not publishing aggregate",
				"repo", repo, "pr", pr, "head_sha", headSHA, "error", err)
			return aggregateFoldScheduleParticipantRefold, fmt.Errorf("fetch PR files for aggregate leader %s#%d: %w", repo, pr, err)
		}
		// The participants a PR requires are read from what it proposes against
		// the default branch, the list auto-plan reads, so a file the PR only
		// inherited from history it has not caught up with expects no
		// participant on any path. Without the comparison the leader cannot
		// tell an inherited file from a proposed one, so it fails closed the
		// same way as a failed listing.
		listed := files
		files, _, err = client.PRFilesProposedAgainstDefaultBranch(ctx, repo, headSHA, files)
		if err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:  "aggregate_check_sync",
				Repository: repo,
				Status:     "error",
			})
			h.logger.Error("aggregate leader cannot scope PR files to what the PR proposes, not publishing aggregate",
				"repo", repo, "pr", pr, "head_sha", headSHA, "error", err)
			return aggregateFoldScheduleParticipantRefold, fmt.Errorf("scope PR files for aggregate leader %s#%d to what it proposes: %w", repo, pr, err)
		}
		// A participant only the listed files select keeps blocking while its
		// own Check Run on this head is not passing; one it cannot read leaves
		// the leader unable to tell, so it fails closed the same way.
		expectedParticipants, err = h.leaderParticipantsForPR(ctx, client, repo, pr, headSHA, listed, files)
		if err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:  "aggregate_check_sync",
				Repository: repo,
				Status:     "error",
			})
			h.logger.Error("aggregate leader cannot read a participant the PR no longer proposes work for, not publishing aggregate",
				"repo", repo, "pr", pr, "head_sha", headSHA, "error", err)
			return aggregateFoldScheduleParticipantRefold, fmt.Errorf("resolve participants for aggregate leader %s#%d: %w", repo, pr, err)
		}
		leaderFiles = &aggregatePRFiles{listed: listed, proposed: files}
	}

	var scope *aggregatePRScope
	// expectedByEnvironment is what an environment-scoped fold reads in place
	// of expectedParticipants.
	var expectedByEnvironment map[string][]api.ExpectedTenant
	if len(config.AllowedEnvironments) > 0 {
		var followUp aggregateFoldFollowUp
		scope, followUp, err = h.verifiedAggregateScope(ctx, client, repo, pr, headSHA, nil)
		if scope == nil {
			return followUp, err
		}
		// Each environment's aggregate folds the participants it expects for
		// that environment. A participant only the listed files select keeps
		// blocking while its own run for the environment on this head is not
		// passing; one the leader cannot read leaves it unable to tell, so it
		// fails closed the same way as the unscoped leader.
		expectedByEnvironment, err = h.expectedParticipantsByEnvironment(ctx, client, repo, pr, headSHA, scope)
		if err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:  "aggregate_check_sync",
				Repository: repo,
				Status:     "error",
			})
			h.logger.Error("scoped aggregate leader cannot read a participant the PR no longer proposes work for, not publishing aggregate",
				"repo", repo, "pr", pr, "head_sha", headSHA, "error", err)
			return aggregateFoldScheduleParticipantRefold, fmt.Errorf("resolve participants for scoped aggregate leader %s#%d: %w", repo, pr, err)
		}
		// Unlike a failed read, an environment the order omits is a known
		// coverage gap, so every aggregate fails as it does when discovery
		// finds the same gap in a participant the PR proposes work for.
		if err := scope.validateExpectedParticipantOrder(config, expectedByEnvironment); err != nil {
			return h.failAggregatesForUnverifiedScope(ctx, client, repo, pr, headSHA, err)
		}
		if h.isAggregateParticipant(repo) && !scope.participantSelected && !hasBlockingCheckForEnvironment(dbChecks, aggregateSentinel) {
			h.logger.Debug("aggregate participant has no selected paths; staying silent", "repo", repo, "pr", pr, "head_sha", headSHA)
			recordAggregateUngated(ctx)
			return aggregateFoldNoFollowUp, nil
		}
		fresh, err := h.service.Storage().Checks().GetByPR(ctx, repo, pr)
		if err != nil {
			return aggregateFoldScheduleParticipantRefold, fmt.Errorf("reload aggregate contributions for %s#%d: %w", repo, pr, err)
		}
		dbChecks = nil
		for _, check := range fresh {
			if !isAggregateCheck(check) {
				dbChecks = append(dbChecks, check)
			}
		}
		dbChecks = scope.withPendingChecks(dbChecks, repo, pr, headSHA)
		if !h.verifyHeadSHAStillCurrentForPR(ctx, client, repo, pr, headSHA, "aggregate_check_sync") {
			return aggregateFoldScheduleRefold, nil
		}
	} else if len(dbChecks) == 0 && len(expectedParticipants) == 0 {
		// With nothing stored, this fold would publish nothing and leave the
		// head's existing Check Run standing, which may be a pass from before
		// the PR's rows were removed. A database the head expects a result
		// from therefore blocks as pending; only a verified empty scope stays
		// silent, or lets a leader settle its aggregate. A guard block keeps a
		// non-leader's fold from publishing at all, so it needs no proof.
		if leaderFiles == nil {
			held, err := h.storedGuardBlockHoldsAggregate(ctx, repo, pr, aggregateSentinel)
			if err != nil {
				h.logger.Error("cannot read the stored unscoped aggregate, not publishing aggregate",
					"repo", repo, "pr", pr, "head_sha", headSHA, "error", err)
				return aggregateFoldScheduleParticipantRefold, err
			}
			if held {
				h.logger.Debug("no per-database checks for unscoped aggregate and a guard block holds it; staying silent", "repo", repo, "pr", pr, "head_sha", headSHA)
				return aggregateFoldNoFollowUp, nil
			}
		}
		scope, followUp, err := h.verifiedAggregateScope(ctx, client, repo, pr, headSHA, leaderFiles)
		if scope == nil {
			return followUp, err
		}
		dbChecks = scope.withPendingChecks(nil, repo, pr, headSHA)
		if len(dbChecks) == 0 && leaderFiles != nil {
			return h.settleLeaderAggregateWithNoProposedWork(ctx, client, repo, pr, headSHA, checks, leaderFiles.proposed)
		}
		if len(dbChecks) == 0 {
			h.logger.Debug("no per-database checks, expected participants, or expected local results for unscoped aggregate", "repo", repo, "pr", pr, "head_sha", headSHA)
			return aggregateFoldNoFollowUp, nil
		}
		h.logger.Info("unscoped aggregate blocks on databases the PR's head changes with no stored result",
			"repo", repo, "pr", pr, "head_sha", headSHA, "pending_results", len(dbChecks))
	}

	checkNameBase := h.aggregateCheckNameForRepo(repo)

	// A retriable participant outcome (not reported yet, or a failed Checks
	// API read) can newly resolve on a later re-read. Participants with no
	// schema work publish their check but never comment, so no nudge will
	// arrive — the leader must re-fold on its own schedule or the aggregate
	// stays blocked on a participant that already reported green. While the
	// re-fold budget lasts, unresolved participants render as in_progress
	// (equally merge-blocking) so the wait is not mislabeled as pending
	// applies.
	participantsRetriable := false
	retryPending := h.participantRefoldBudgetRemaining(repo, pr)

	// Every configured environment is attempted even if an earlier upsert fails,
	// and the failures are joined so the participant follow-up below is still
	// decided from the full fold — a single environment's write failure must not
	// skip the others or drop the re-fold decision.
	var upsertErrs []error

	if len(config.AllowedEnvironments) > 0 {
		// Per-environment aggregates: create one aggregate per allowed environment.
		// Each uses the real environment name in the storage key to avoid collisions
		// between environments (e.g., staging vs production aggregates).
		environments := slices.Clone(scope.environments)
		for _, check := range dbChecks {
			if config.IsEnvironmentAllowed(check.Environment) && !slices.Contains(environments, check.Environment) && checkBlocksPassingAggregate(check) {
				environments = append(environments, check.Environment)
			}
		}
		for _, env := range environments {
			envChecks := filterChecksByEnvironment(dbChecks, env)
			participantChecks, retriable := h.participantCheckOutcomes(ctx, client, repo, pr, env, headSHA, expectedByEnvironment[env], retryPending)
			participantsRetriable = participantsRetriable || retriable
			envChecks = h.withLocalPrerequisites(envChecks, dbChecks, env, repo, pr, headSHA)
			envChecks = append(envChecks, participantChecks...)
			// A leader cannot know another tenant's per-database promotion order.
			// Earlier covered environments conservatively remain prerequisites.
			order := config.PromotionEnvironmentOrder()
			// Scope validation rejects unlisted participant environments. A local
			// database override may still name an environment with no participants.
			preceding := max(slices.Index(order, env), 0)
			for _, prior := range order[:preceding] {
				if !config.IsEnvironmentAllowed(prior) {
					continue
				}
				priorChecks, retry := h.participantCheckOutcomes(ctx, client, repo, pr, prior, headSHA, expectedByEnvironment[prior], retryPending)
				participantsRetriable = participantsRetriable || retry
				for _, check := range priorChecks {
					if check.Status != checkStatusCompleted || check.Conclusion != checkConclusionSuccess {
						check.BlockingReason = prerequisiteContribution
						for _, tenant := range expectedByEnvironment[prior] {
							if tenant.Tenant == check.DatabaseName {
								check.ChangeSummary = participantCheckName(tenant.CheckName, prior)
							}
						}
						envChecks = append(envChecks, check)
					}
				}
			}
			if len(envChecks) == 0 {
				target := aggregateCheckTarget{name: aggregateCheckNameForEnv(checkNameBase, env), environment: env}
				if err := h.postPassingAggregateTargets(ctx, client, repo, pr, headSHA, unmanagedSchemaConfigData(scope.configs), []aggregateCheckTarget{target}); err != nil {
					upsertErrs = append(upsertErrs, err)
				}
				continue
			}
			checkName := aggregateCheckNameForEnv(checkNameBase, env)
			if err := h.upsertAggregateCheckRunOnce(ctx, client, repo, pr, headSHA, envChecks, checkName, env); err != nil {
				upsertErrs = append(upsertErrs, err)
			}
		}
	} else {
		// Single aggregate. Uses aggregateSentinel for the environment field
		// since there is no per-environment scoping.
		participantChecks, retriable := h.participantCheckOutcomes(ctx, client, repo, pr, aggregateSentinel, headSHA, expectedParticipants, retryPending)
		participantsRetriable = retriable
		aggChecks := make([]*storage.Check, 0, len(dbChecks)+len(participantChecks))
		aggChecks = append(aggChecks, dbChecks...)
		aggChecks = append(aggChecks, participantChecks...)
		wouldPass, err := h.aggregateWouldPass(ctx, repo, pr, headSHA, aggregateSentinel, aggChecks)
		if err != nil {
			h.logger.Error("cannot tell whether the unscoped aggregate would pass, not publishing aggregate",
				"repo", repo, "pr", pr, "head_sha", headSHA, "error", err)
			return aggregateFoldScheduleParticipantRefold, err
		}
		if wouldPass {
			// Stored rows only say what was planned. Before they pass the
			// aggregate, verify which local databases the head expects a
			// result from and fold a pending result for each one with no row
			// (MG-2). A blocking fold needs no such proof. Discovery takes
			// several GitHub round trips, so the rows are read again after it,
			// as the environment-scoped fold does: a result stored meanwhile
			// is folded instead of the snapshot that would pass.
			scope, followUp, err := h.verifiedAggregateScope(ctx, client, repo, pr, headSHA, leaderFiles)
			if scope == nil {
				return followUp, err
			}
			current, err := h.currentContributions(ctx, repo, pr, headSHA, aggregateSentinel, participantChecks)
			if err != nil {
				return aggregateFoldScheduleParticipantRefold, fmt.Errorf("reload unscoped aggregate contributions for %s#%d after scope discovery: %w", repo, pr, err)
			}
			aggChecks = scope.withPendingChecks(current, repo, pr, headSHA)
			if pending := len(aggChecks) - len(current); pending > 0 {
				h.logger.Info("unscoped aggregate blocks on databases the PR's head changes with no stored result",
					"repo", repo, "pr", pr, "head_sha", headSHA, "pending_results", pending)
			}
		}
		if err := h.upsertAggregateCheckRunOnce(ctx, client, repo, pr, headSHA, aggChecks, checkNameBase, aggregateSentinel); err != nil {
			upsertErrs = append(upsertErrs, err)
		}
	}

	if participantsRetriable {
		return aggregateFoldScheduleParticipantRefold, errors.Join(upsertErrs...)
	}
	if len(upsertErrs) > 0 {
		// A failed aggregate publish (the GitHub Check Run write or the storage
		// write recording it) left at least one environment's gate not
		// reflecting this fold. Callers that own a durable retry act on the
		// returned error, but the fire-and-forget entry points (apply and
		// rollback claims, webhook events) have none — arm the bounded re-fold
		// so one transient write failure cannot strand the gate on its previous
		// state, such as a passing aggregate persisting over a just-claimed
		// rollback.
		return aggregateFoldScheduleParticipantRefold, errors.Join(upsertErrs...)
	}
	return aggregateFoldClearParticipantRefoldBudget, nil
}

// failAggregatesForUnverifiedScope fails every aggregate the repository
// publishes when the fold cannot establish which environments the PR's
// participants and databases cover. It returns scopeErr with the follow-up that
// arms the bounded re-fold.
func (h *Handler) failAggregatesForUnverifiedScope(
	ctx context.Context,
	client *ghclient.InstallationClient,
	repo string,
	pr int,
	headSHA string,
	scopeErr error,
) (aggregateFoldFollowUp, error) {
	h.logger.Error("aggregate scope could not be verified; no no-work success will be published",
		"repo", repo, "pr", pr, "head_sha", headSHA, "error", scopeErr)
	errorsByEnvironment := map[string]string{}
	for _, target := range h.aggregateCheckTargetsForRepo(repo) {
		errorsByEnvironment[target.environment] = "Environment coverage could not be verified. Retry planning this PR."
	}
	h.postFailingAggregatesWithBlock(ctx, client, repo, pr, headSHA, errorsByEnvironment, checkBlockReason{})
	return aggregateFoldScheduleParticipantRefold, scopeErr
}

// settleLeaderAggregateWithNoProposedWork handles an unscoped leader fold that
// finds no per-database checks and no expected participant in what the PR
// proposes against the default branch.
//
// That answer can change on the same head commit: when the default branch
// acquires a change the PR carried, the participant it selected is no longer
// expected and, if it never reported, never will. A participant that did report
// a run on the head that is not passing stays expected
// (participantsExpectedOnHead), so this is reached only when every dropped
// participant has no run on the head or a passing one. An aggregate this leader
// already published on the head while waiting for that participant would then
// block with nothing left to fold it again (MG-10), so a non-passing aggregate on
// the head is settled through the verified no-work publish, which leaves stored
// blockers and any stored aggregate block in place. Everything else stays
// silent: with no aggregate on the head, the head-commit events own the first
// publish, and while the PR still proposes SchemaBot files the leader's own plan
// owns the gate.
//
// The settle runs only when something else folds the PR. Nothing re-folds open
// PRs when the default branch moves, and the participant refold budget runs out
// shortly after the participant was first expected, so an aggregate left
// waiting when the default branch absorbs the change converges here only on a
// later fold event, such as a Check Run or a command on the PR.
func (h *Handler) settleLeaderAggregateWithNoProposedWork(
	ctx context.Context, client *ghclient.InstallationClient,
	repo string, pr int, headSHA string,
	stored []*storage.Check, proposedFiles []ghclient.PRFile,
) (aggregateFoldFollowUp, error) {
	var existing *storage.Check
	for _, c := range stored {
		if isAggregateCheck(c) && c.Environment == aggregateSentinel {
			existing = c
		}
	}
	if existing == nil {
		h.logger.Debug("no per-database checks or expected participants for unscoped aggregate and no stored aggregate; staying silent",
			"repo", repo, "pr", pr, "head_sha", headSHA)
		return aggregateFoldNoFollowUp, nil
	}
	if existing.HeadSHA != headSHA {
		h.logger.Debug("no per-database checks or expected participants for unscoped aggregate and the stored aggregate names another commit; staying silent",
			"repo", repo, "pr", pr, "head_sha", headSHA, "aggregate_head_sha", existing.HeadSHA)
		return aggregateFoldNoFollowUp, nil
	}
	if existing.Status == checkStatusCompleted && existing.Conclusion == checkConclusionSuccess {
		h.logger.Debug("no per-database checks or expected participants for unscoped aggregate and the aggregate on this head already passes",
			"repo", repo, "pr", pr, "head_sha", headSHA, "check_run_id", existing.CheckRunID)
		return aggregateFoldNoFollowUp, nil
	}
	if prHasCurrentSchemaBotFiles(proposedFiles) {
		h.logger.Info("unscoped aggregate keeps blocking: no participant is expected, but the PR still proposes SchemaBot files whose plan has stored no checks",
			"repo", repo, "pr", pr, "head_sha", headSHA, "check_run_id", existing.CheckRunID,
			"check_status", existing.Status, "conclusion", existing.Conclusion)
		return aggregateFoldNoFollowUp, nil
	}
	h.logger.Info("settling unscoped aggregate as verified no-work: the PR no longer proposes anything an expected participant or this leader must check",
		"repo", repo, "pr", pr, "head_sha", headSHA, "check_run_id", existing.CheckRunID,
		"check_status", existing.Status, "conclusion", existing.Conclusion)
	if err := h.postPassingAggregateTargets(ctx, client, repo, pr, headSHA, nil, h.aggregateCheckTargetsForRepo(repo)); err != nil {
		return aggregateFoldScheduleParticipantRefold, fmt.Errorf("settle unscoped aggregate with no proposed work for %s#%d: %w", repo, pr, err)
	}
	return aggregateFoldClearParticipantRefoldBudget, nil
}

// anyApplyOwnedInProgress reports whether any contribution is an in-progress
// row an apply owns — the only kind of row a stopped apply can be holding open.
func anyApplyOwnedInProgress(checks []*storage.Check) bool {
	for _, c := range checks {
		if c.Status == checkStatusInProgress && c.ApplyID != 0 {
			return true
		}
	}
	return false
}

// stoppedAppliesForPR resolves which of a PR's applies are stopped, so the fold
// can tell a check held open by a stopped apply from one held open by running
// work.
//
// Folds run on every webhook event and re-fold, and the set is consulted only
// for in-progress apply-owned rows, so a fold with none — the steady state once
// a PR's contributions have all completed — skips the read entirely rather than
// paying for a result it would discard.
//
// The set decides the aggregate's status and conclusion, not just its title: a
// row held by a stopped apply folds as completed/action_required rather than
// in_progress. A lookup failure returns no set rather than an error, so every
// such row folds as in_progress for that fold. That still blocks merge, which
// is the fail-closed direction; failing the whole fold instead would leave the
// Check Run on whatever it last said. The error is logged.
func (h *Handler) stoppedAppliesForPR(ctx context.Context, repo string, pr int, checks []*storage.Check) stoppedApplyIDs {
	if !anyApplyOwnedInProgress(checks) {
		return nil
	}
	stopped, err := h.loadStoppedApplies(ctx, repo, pr)
	if err != nil {
		h.logger.Warn("aggregate will fold stopped applies as in progress, still blocking merge; failed to load the PR's applies",
			"repo", repo, "pr", pr, "error", err)
		return nil
	}
	return stopped
}

// loadStoppedApplies reads which of a PR's applies are resting in the stopped
// state.
func (h *Handler) loadStoppedApplies(ctx context.Context, repo string, pr int) (stoppedApplyIDs, error) {
	applies, err := h.service.Storage().Applies().GetByPR(ctx, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("load applies for %s#%d: %w", repo, pr, err)
	}
	var stopped stoppedApplyIDs
	for _, a := range applies {
		if !state.IsState(a.State, state.Apply.Stopped) {
			continue
		}
		if stopped == nil {
			stopped = stoppedApplyIDs{}
		}
		stopped[a.ID] = true
	}
	return stopped, nil
}

// prFilePaths extracts the changed-file paths from a PR file listing for
// expected-participant matching. A rename contributes the path it vacated as
// well as its new one: moving a participant's schema file to a name or
// directory outside the participant's paths stops the default branch declaring
// that participant's tables, so the participant is still expected.
func prFilePaths(files []ghclient.PRFile) []string {
	paths := make([]string, 0, len(files))
	for _, f := range files {
		paths = append(paths, f.Filename)
		if f.PreviousFilename != "" && f.PreviousFilename != f.Filename {
			paths = append(paths, f.PreviousFilename)
		}
	}
	return paths
}

// upsertAggregateCheckRunOnce computes the aggregate conclusion from the given
// checks and creates or updates a GitHub check run with the specified name.
//
// The fold reads which applies are stopped once, then spends several GitHub
// round trips publishing what it read. An apply that stops or starts again in
// that window leaves the published run describing a state the apply has left,
// and with nothing serializing folds for a PR, a fold that read the older state
// can be the last to publish. So once a fold that consulted the stopped set has
// published, the set is read again, and if it moved the aggregate is folded
// once more from the stored check state read again. A rollout's target counts are re-read the
// same way, so a target that finishes while the fold publishes is not left
// out of the counts the run shows.
//
// A fold that published a pass reads the stored check state again instead, and
// folds once more if a row stopped passing meanwhile.
func (h *Handler) upsertAggregateCheckRunOnce(
	ctx context.Context, client *ghclient.InstallationClient,
	repo string, pr int, headSHA string,
	dbChecks []*storage.Check, checkName string, environment string,
) error {
	folded, err := h.foldAggregateCheckRun(ctx, client, repo, pr, headSHA, dbChecks, checkName, environment)
	if err != nil {
		return err
	}
	if !anyApplyOwnedInProgress(folded.contributions) {
		// A fold that published a pass holds no in-progress apply-owned row.
		fold := aggregateFoldRef{repo: repo, pr: pr, headSHA: headSHA, checkName: checkName, environment: environment, inputs: dbChecks}
		return h.refoldIfPublishedPassStopped(ctx, client, fold, folded)
	}
	current, err := h.loadStoppedApplies(ctx, repo, pr)
	if err != nil {
		h.logger.Warn("aggregate check not re-checked against the PR's stopped applies; the published run stands until the next fold",
			"repo", repo, "pr", pr, "check_name", checkName,
			"environment", environment, "head_sha", headSHA, "error", err)
		return nil
	}
	if !maps.Equal(current, folded.stopped) {
		h.logger.Info("re-folding aggregate check: an apply stopped or started again while the fold published",
			"repo", repo, "pr", pr, "check_name", checkName,
			"environment", environment, "head_sha", headSHA,
			"folded_stopped_applies", len(folded.stopped), "current_stopped_applies", len(current))
		return h.refoldAggregateFromCurrentState(ctx, client, repo, pr, headSHA, dbChecks, checkName, environment)
	}
	currentProgress, err := h.loadRolloutProgress(ctx, folded.contributions)
	if err != nil {
		h.logger.Warn("aggregate check not re-checked against the rollout's target counts; the published counts stand until the next fold",
			"repo", repo, "pr", pr, "check_name", checkName,
			"environment", environment, "head_sha", headSHA, "error", err)
		return nil
	}
	if maps.Equal(currentProgress, folded.progress) {
		return nil
	}
	refresh, err := h.refreshAggregateRolloutCounts(ctx, client, repo, pr, environment, checkName)
	if err != nil {
		h.logger.Warn("aggregate check not refreshed with the rollout target that moved while the fold published; the published counts stand until the next fold",
			"repo", repo, "pr", pr, "check_name", checkName,
			"environment", environment, "head_sha", headSHA, "error", err)
		return nil
	}
	if refresh != rolloutCountsNeedFold {
		return nil
	}
	h.logger.Info("re-folding aggregate check: a rollout target moved while the fold published",
		"repo", repo, "pr", pr, "check_name", checkName,
		"environment", environment, "head_sha", headSHA)
	return h.refoldAggregateFromCurrentState(ctx, client, repo, pr, headSHA, dbChecks, checkName, environment)
}

// refoldIfPublishedPassStopped reads the PR's stored check state again after a
// fold published a pass, and folds once more if the aggregate would no longer
// pass. A row that turned blocking while the fold published (a plan marked
// pending, or an apply claiming the row) belongs to a fold that may have
// published before this one, so the pass would otherwise be the last write.
// It does nothing for a fold that published anything else.
//
// The re-read narrows that window and does not close it: a row that turns
// blocking after the re-read can still lose to this fold's pass until the next
// fold. A pass that still holds costs storage reads and no GitHub request. A
// re-read that fails returns its error, so the caller arms the bounded re-fold
// rather than leaving an unchecked pass standing as if it held.
func (h *Handler) refoldIfPublishedPassStopped(ctx context.Context, client *ghclient.InstallationClient, fold aggregateFoldRef, folded aggregateFold) error {
	if !folded.publishedPass {
		return nil
	}
	stillPasses, err := h.publishedPassStillHolds(ctx, fold)
	if err != nil {
		return fmt.Errorf("re-check passing aggregate %s on %s#%d: %w", fold.checkName, fold.repo, fold.pr, err)
	}
	if stillPasses {
		return nil
	}
	h.logger.Info("re-folding aggregate check: stored check state stopped passing while the fold published a pass",
		"repo", fold.repo, "pr", fold.pr, "check_name", fold.checkName,
		"environment", fold.environment, "head_sha", fold.headSHA)
	return h.refoldAggregateFromCurrentState(ctx, client, fold.repo, fold.pr, fold.headSHA, fold.inputs, fold.checkName, fold.environment)
}

// publishedPassStillHolds reports whether the PR's stored per-database rows,
// as they are now, would still fold into a pass. Only the rows are re-checked.
// A guard block stored after the fold's own write holds any re-fold, which then
// publishes nothing over the pass, so reading the block here could not repair
// the pass either.
func (h *Handler) publishedPassStillHolds(ctx context.Context, fold aggregateFoldRef) (bool, error) {
	current, err := h.currentContributions(ctx, fold.repo, fold.pr, fold.headSHA, fold.environment, fold.inputs)
	if err != nil {
		return false, fmt.Errorf("re-read stored check state after publishing a pass: %w", err)
	}
	_, _, _, conclusion, status := h.aggregateOutcome(ctx, fold.repo, fold.pr, fold.headSHA, current)
	return isPassingOutcome(status, conclusion), nil
}

// aggregateFoldRef names the aggregate one fold publishes: the PR and head
// commit it folds for, its Check Run name, the environment key it stores its
// state under, and the checks it folded.
type aggregateFoldRef struct {
	repo        string
	pr          int
	headSHA     string
	checkName   string
	environment string
	inputs      []*storage.Check
}

// refoldAggregateFromCurrentState folds the aggregate once more after the
// state a fold read moved while it published. It reads the PR's stored check
// state again first, so the run ends on the rows as they are now rather than
// on the snapshot that was found stale.
func (h *Handler) refoldAggregateFromCurrentState(
	ctx context.Context, client *ghclient.InstallationClient,
	repo string, pr int, headSHA string,
	folded []*storage.Check, checkName string, environment string,
) error {
	current, err := h.currentContributions(ctx, repo, pr, headSHA, environment, folded)
	if err != nil {
		return fmt.Errorf("re-read stored check state to re-fold aggregate %s on %s#%d: %w", checkName, repo, pr, err)
	}
	if environment == aggregateSentinel {
		// The fold that published may have blocked and so skipped the proof
		// that no expected result is missing. A re-fold whose current rows
		// would pass runs that proof first (MG-2).
		current, err = h.withProvenUnscopedScope(ctx, client, repo, pr, headSHA, current)
		if err != nil {
			return fmt.Errorf("verify scope to re-fold aggregate %s on %s#%d: %w", checkName, repo, pr, err)
		}
		if current == nil {
			return nil
		}
	}
	_, err = h.foldAggregateCheckRun(ctx, client, repo, pr, headSHA, current, checkName, environment)
	return err
}

// withProvenUnscopedScope returns the unscoped aggregate's contributions with
// a pending result for each database the head expects one from and has none,
// when the contributions would otherwise pass. Contributions that already
// block are returned as they are. A nil result with a nil error means the head
// moved or the target was excluded during discovery, so nothing is published;
// a discovery failure has already failed the aggregate and is returned.
func (h *Handler) withProvenUnscopedScope(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, contributions []*storage.Check) ([]*storage.Check, error) {
	wouldPass, err := h.aggregateWouldPass(ctx, repo, pr, headSHA, aggregateSentinel, contributions)
	if err != nil {
		return nil, err
	}
	if !wouldPass {
		return contributions, nil
	}
	scope, _, err := h.verifiedAggregateScope(ctx, client, repo, pr, headSHA, nil)
	if scope == nil {
		if err == nil {
			h.logger.Info("unscoped aggregate re-fold publishes nothing: discovery found the head moved or the target excluded",
				"repo", repo, "pr", pr, "head_sha", headSHA)
		}
		return nil, err
	}
	return scope.withPendingChecks(contributions, repo, pr, headSHA), nil
}

// currentContributions rebuilds a fold's inputs for one environment from the
// PR's stored check state as it is now: that environment's per-database rows
// and the earlier environments' rows it waits on, or every per-database row for
// the aggregate that spans all environments. Inputs that are not stored rows
// (participant outcomes, and placeholders for a database with no row yet) are
// carried over from the fold, except a placeholder a stored row now replaces.
func (h *Handler) currentContributions(ctx context.Context, repo string, pr int, headSHA, environment string, folded []*storage.Check) ([]*storage.Check, error) {
	checks, err := h.service.Storage().Checks().GetByPR(ctx, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("fetch checks for %s#%d: %w", repo, pr, err)
	}
	var stored []*storage.Check
	for _, c := range checks {
		if !isAggregateCheck(c) {
			stored = append(stored, c)
		}
	}
	current := stored
	if environment != aggregateSentinel {
		current = filterChecksByEnvironment(stored, environment)
		current = h.withLocalPrerequisites(current, stored, environment, repo, pr, headSHA)
	}
	for _, c := range folded {
		if c.ID != 0 {
			continue
		}
		if !isParticipantCheck(c) && hasStoredRowFor(stored, c) {
			continue
		}
		current = append(current, c)
	}
	return current, nil
}

// hasStoredRowFor reports whether a stored per-database row exists for the
// database a placeholder stands in for.
func hasStoredRowFor(stored []*storage.Check, placeholder *storage.Check) bool {
	return slices.ContainsFunc(stored, func(c *storage.Check) bool {
		return c.Environment == placeholder.Environment && c.DatabaseType == placeholder.DatabaseType && c.DatabaseName == placeholder.DatabaseName
	})
}

type aggregatePublicationKey struct{}

// aggregatePublication records what one fold did to the aggregate Check Runs,
// for a caller that has to know whether a Check Run now shows stored check
// state. Each environment key is the aggregate's storage environment:
// aggregateSentinel for the aggregate that spans every environment.
type aggregatePublication struct {
	// written holds the aggregates whose Check Run the fold wrote, and held
	// those it left alone because a stored guard block holds them.
	written map[string]bool
	held    map[string]bool
	// ungated is set when SchemaBot deliberately gates nothing on the PR:
	// checks are off for the repository, the PR target is excluded, or the
	// deployment is a participant the PR selects no paths of. No fold will
	// ever publish there.
	ungated bool
}

// withAggregatePublication returns a context under which the fold records
// what it published into the returned report.
func withAggregatePublication(ctx context.Context) (context.Context, *aggregatePublication) {
	p := &aggregatePublication{written: map[string]bool{}, held: map[string]bool{}}
	return context.WithValue(ctx, aggregatePublicationKey{}, p), p
}

// aggregatePublicationFrom returns the report ctx carries, or nil when the
// fold's caller asked for none.
func aggregatePublicationFrom(ctx context.Context) *aggregatePublication {
	p, _ := ctx.Value(aggregatePublicationKey{}).(*aggregatePublication)
	return p
}

func recordAggregateWritten(ctx context.Context, environment string) {
	if p := aggregatePublicationFrom(ctx); p != nil {
		p.written[environment] = true
	}
}

func recordAggregateHeld(ctx context.Context, environment string) {
	if p := aggregatePublicationFrom(ctx); p != nil {
		p.held[environment] = true
	}
}

func recordAggregateUngated(ctx context.Context) {
	if p := aggregatePublicationFrom(ctx); p != nil {
		p.ungated = true
	}
}

// shows reports whether the aggregate Check Run that gates environment shows
// the stored check state the fold read: the fold wrote it and no stored guard
// block held it, or SchemaBot deliberately gates nothing on the PR.
func (p *aggregatePublication) shows(environment string) bool {
	if p.ungated {
		return true
	}
	if p.held[environment] || p.held[aggregateSentinel] {
		return false
	}
	return p.written[environment] || p.written[aggregateSentinel]
}

// aggregateFold is what one fold published from: the contributions after
// stale-commit normalization, and the stopped applies it read. Both are empty
// when the fold published nothing.
type aggregateFold struct {
	contributions []*storage.Check
	stopped       stoppedApplyIDs
	progress      rolloutProgress
	// publishedPass is set when the fold published a completed, successful
	// Check Run.
	publishedPass bool
}

// isPassingOutcome reports whether a status and conclusion pair is the
// completed, successful result that satisfies branch protection.
func isPassingOutcome(status, conclusion string) bool {
	return status == checkStatusCompleted && conclusion == checkConclusionSuccess
}

// aggregateOutcome folds dbChecks into the conclusion and status the
// aggregate Check Run publishes for headSHA. Rows recorded for another commit
// are first replaced by blocking placeholders (staleCount counts them), and
// rows held by a stopped apply fold as waiting on an operator.
func (h *Handler) aggregateOutcome(ctx context.Context, repo string, pr int, headSHA string, dbChecks []*storage.Check) (contributions []*storage.Check, staleCount int, stopped stoppedApplyIDs, conclusion, status string) {
	contributions, staleCount = normalizeStaleContributions(dbChecks, headSHA)
	stopped = h.stoppedAppliesForPR(ctx, repo, pr, contributions)
	conclusion, status = computeAggregate(contributions, stopped)
	return contributions, staleCount, stopped, conclusion, status
}

// guardBlockHoldsAggregate reports whether stored aggregate state carries a
// PR-level guard block, which keeps a recompute from publishing over it.
func guardBlockHoldsAggregate(existing *storage.Check) bool {
	return existing != nil && existing.BlockingReason != ""
}

// storedGuardBlockHoldsAggregate reads the stored aggregate state for
// environment and reports whether a guard block keeps a recompute from
// publishing over it.
func (h *Handler) storedGuardBlockHoldsAggregate(ctx context.Context, repo string, pr int, environment string) (bool, error) {
	existing, err := h.service.Storage().Checks().Get(ctx, repo, pr, environment, aggregateSentinel, aggregateSentinel)
	if err != nil {
		return false, fmt.Errorf("look up aggregate check for %s#%d (env %s): %w", repo, pr, environment, err)
	}
	return guardBlockHoldsAggregate(existing), nil
}

// aggregateWouldPass reports whether folding checks into the aggregate for
// environment on headSHA would publish a passing Check Run: no guard block
// holds the aggregate, and the outcome the fold publishes is a success.
func (h *Handler) aggregateWouldPass(ctx context.Context, repo string, pr int, headSHA, environment string, checks []*storage.Check) (bool, error) {
	held, err := h.storedGuardBlockHoldsAggregate(ctx, repo, pr, environment)
	if err != nil {
		return false, err
	}
	if held {
		return false, nil
	}
	_, _, _, conclusion, status := h.aggregateOutcome(ctx, repo, pr, headSHA, checks)
	return isPassingOutcome(status, conclusion), nil
}

// foldAggregateCheckRun folds the given checks into one aggregate and publishes
// it as a GitHub check run with the specified name.
//
// The environment parameter controls the storage key: for per-environment aggregates
// it is the real environment name (e.g., "staging"), for the global aggregate it is
// aggregateSentinel. DatabaseType and DatabaseName always use aggregateSentinel.
//
// Two fail-closed rules shape the fold:
//   - A blocking reason read from stored aggregate state prevents this
//     recompute from publishing. Blocking reasons record PR-level guard failures (config
//     discovery, managed-directory coverage, environment coverage) and are
//     released only after the auto-plan guards re-verify the PR
//     (clearAggregateBlocksForVerifiedPR).
//   - Per-database rows recorded for a different commit contribute a blocking
//     in-progress placeholder instead of their stored conclusion, so results
//     computed for a previous commit can never pass the aggregate on the
//     current one.
//
// It records the same operation metrics and logs as before and additionally
// returns the underlying error so a caller with a retry mechanism can react to a
// failed GitHub or storage write. A stored blocking reason is an intentional
// fail-closed skip, not an operational failure, so it returns no error. It also
// returns what it published from, so the caller can check whether the stopped
// applies moved while it published. Concurrent folds are not serialized: a
// guard or result recorded after these reads can be overwritten by publication.
func (h *Handler) foldAggregateCheckRun(
	ctx context.Context, client *ghclient.InstallationClient,
	repo string, pr int, headSHA string,
	dbChecks []*storage.Check, checkName string, environment string,
) (aggregateFold, error) {
	// Look up existing aggregate check state using the environment-specific key.
	existing, err := h.service.Storage().Checks().Get(ctx, repo, pr, environment, aggregateSentinel, aggregateSentinel)
	if err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:   "aggregate_check_sync",
			Repository:  repo,
			Environment: environment,
			Status:      "error",
		})
		h.logger.Error("failed to look up aggregate check", "repo", repo, "pr", pr, "environment", environment, "error", err)
		return aggregateFold{}, fmt.Errorf("look up aggregate check for %s#%d (env %s): %w", repo, pr, environment, err)
	}

	// A stored blocking reason means a PR-level guard failed the aggregate
	// closed. Recompute paths (apply completion, participant Check Run events,
	// manual plans, stale cleanup) do not re-verify the guard condition, so
	// they must leave both the stored state and the failing Check Run in place.
	if guardBlockHoldsAggregate(existing) {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:   "aggregate_check_sync",
			Repository:  repo,
			Environment: environment,
			Status:      "blocked",
		})
		h.logger.Info("aggregate recompute skipped: stored aggregate state is blocked; the aggregate check will keep blocking merge until auto-plan guards re-verify the PR",
			"repo", repo, "pr", pr, "check_name", checkName,
			"environment", environment, "head_sha", headSHA,
			"blocked_head_sha", existing.HeadSHA,
			"blocking_reason", existing.BlockingReason,
			"check_run_id", existing.CheckRunID)
		recordAggregateHeld(ctx, environment)
		return aggregateFold{}, nil
	}

	contributions, staleCount, stopped, conclusion, status := h.aggregateOutcome(ctx, repo, pr, headSHA, dbChecks)
	var ownContributions []*storage.Check
	for _, contribution := range contributions {
		if contribution.BlockingReason != prerequisiteContribution {
			ownContributions = append(ownContributions, contribution)
		}
	}
	render := aggregateRender{
		HeadSHA:            headSHA,
		Status:             status,
		Conclusion:         conclusion,
		Contributions:      ownContributions,
		Stopped:            stopped,
		Progress:           h.rolloutProgressForPR(ctx, repo, pr, ownContributions),
		PrerequisiteNotice: prerequisiteSummary(contributions, h.aggregateCheckNameForRepo(repo), repo, headSHA),
		Inputs:             renderInputsOf(dbChecks),
		Tenant:             h.deploymentTenant(),
	}
	if staleCount > 0 {
		h.logger.Info("aggregate fold holds rows recorded for another commit as blocking until results land for the current commit",
			"repo", repo, "pr", pr, "check_name", checkName,
			"environment", environment, "head_sha", headSHA, "stale_rows", staleCount)
		render.AwaitingCurrentCommit = status == checkStatusInProgress && !anyInProgressOnCommit(dbChecks, headSHA)
	}
	title, summary := render.text()

	opts := ghclient.CheckRunOptions{
		Name:   checkName,
		Status: status,
		Output: &ghclient.CheckRunOutput{
			Title:   title,
			Summary: summary,
		},
	}
	// GitHub requires conclusion only when status is "completed"
	if status == checkStatusCompleted {
		opts.Conclusion = conclusion
	}

	// Create a new check run if no existing record, or if the HEAD SHA changed
	// (new commit pushed). Updating an old check run tied to a previous SHA is
	// invisible on the PR — GitHub only shows checks for the HEAD commit.
	reuseExistingRun := existing != nil && existing.CheckRunID != 0 && existing.HeadSHA == headSHA

	// Branch protection gates on the newest Check Run for this name on this
	// commit, and stored state can skew from it: the GitHub write and the
	// storage write are not atomic, and concurrent folds can each publish a
	// run. Decide reuse against that newest run's real status, not the stored
	// one — updating the run stored state names can leave a newer, concluded
	// run gating the PR with a conclusion this fold never intended.
	var liveRun *ghclient.CheckRunResult
	if reuseExistingRun {
		run, _, err := client.FindCheckRunByName(ctx, repo, headSHA, checkName)
		if err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_check_sync",
				Repository:  repo,
				Environment: environment,
				Status:      "error",
			})
			h.logger.Error("failed to resolve the newest aggregate check run, not publishing aggregate",
				"repo", repo, "pr", pr, "check_name", checkName,
				"environment", environment, "head_sha", headSHA,
				"stored_check_run_id", existing.CheckRunID, "error", err)
			return aggregateFold{}, fmt.Errorf("resolve newest aggregate check run %q for %s#%d@%s (env %s): %w", checkName, repo, pr, headSHA, environment, err)
		}
		if run == nil {
			// Stored state names a run for this commit that no trusted App run
			// matches on GitHub. Publish a fresh run instead of updating a run
			// this deployment cannot see.
			h.logger.Warn("stored aggregate check run not found on the commit, publishing a fresh aggregate check run",
				"repo", repo, "pr", pr, "check_name", checkName,
				"environment", environment, "head_sha", headSHA,
				"stored_check_run_id", existing.CheckRunID)
			reuseExistingRun = false
		}
		liveRun = run
	}

	// A concluded Check Run cannot be rewound: GitHub does not move a
	// completed run back to in_progress — it applies the new output but keeps
	// the stored conclusion, leaving a passing Check Run whose text says an
	// apply is running. Publish the rewind as a fresh Check Run on the same
	// name and SHA instead; the new in-progress run replaces the concluded one
	// on the PR and in branch protection.
	rewound := reuseExistingRun && rewindsConcludedCheckRun(liveRun, status)
	if rewound {
		h.logger.Info("re-creating aggregate check run: the newest run already concluded and GitHub cannot move it back out of completed",
			"repo", repo, "pr", pr, "check_name", checkName,
			"environment", environment, "head_sha", headSHA,
			"concluded_check_run_id", liveRun.ID,
			"concluded_conclusion", liveRun.Conclusion, "check_status", status)
		reuseExistingRun = false
	}
	current, err := h.verifyHeadSHACurrency(ctx, client, repo, pr, headSHA, "aggregate_check_sync")
	if err != nil {
		return aggregateFold{}, err
	}
	if !current {
		return aggregateFold{}, fmt.Errorf("aggregate head or target changed for %s#%d", repo, pr)
	}
	var checkRunID int64
	if reuseExistingRun {
		if liveRun.ID != existing.CheckRunID {
			// The newest run is not the one stored state recorded — a previous
			// fold published a run but failed the storage write, or another
			// fold raced this one. Adopt the newest run: it is what gates the
			// PR, and recording it below re-converges stored state with GitHub.
			h.logger.Warn("adopting a newer aggregate check run than the stored one",
				"repo", repo, "pr", pr, "check_name", checkName,
				"environment", environment, "head_sha", headSHA,
				"stored_check_run_id", existing.CheckRunID, "check_run_id", liveRun.ID)
		}
		if err := client.UpdateCheckRun(ctx, repo, liveRun.ID, opts); err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_check_sync",
				Repository:  repo,
				Environment: environment,
				Status:      "error",
			})
			h.logger.Error("failed to update aggregate check run",
				"repo", repo, "pr", pr, "check_name", checkName,
				"environment", environment, "check_run_id", liveRun.ID,
				"head_sha", headSHA, "check_status", status,
				"conclusion", conclusion, "error", err)
			return aggregateFold{}, fmt.Errorf("update aggregate check run %d for %s#%d (env %s): %w", liveRun.ID, repo, pr, environment, err)
		}
		checkRunID = liveRun.ID
	} else {
		if existing != nil && existing.HeadSHA != headSHA {
			h.logger.Info("re-creating aggregate check on new HEAD SHA",
				"repo", repo, "pr", pr,
				"old_sha", existing.HeadSHA, "new_sha", headSHA)
		}
		id, err := client.CreateCheckRun(ctx, repo, headSHA, opts)
		if err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_check_sync",
				Repository:  repo,
				Environment: environment,
				Status:      "error",
			})
			h.logger.Error("failed to create aggregate check run",
				"repo", repo, "pr", pr, "check_name", checkName,
				"environment", environment, "head_sha", headSHA,
				"check_status", status, "conclusion", conclusion, "error", err)
			return aggregateFold{}, fmt.Errorf("create aggregate check run for %s#%d@%s (env %s): %w", repo, pr, headSHA, environment, err)
		}
		if rewound {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_check_sync",
				Repository:  repo,
				Environment: environment,
				Status:      "recreated",
			})
		}
		checkRunID = id
	}

	// The render is stored with the state it was published with, in the same
	// write, so a refresh never pairs this run with another fold's text.
	render.CheckRunID = checkRunID
	renderJSON, err := json.Marshal(render)
	if err != nil {
		h.logger.Warn("aggregate check state stored without its render; the next rollout count refresh folds in full",
			"repo", repo, "pr", pr, "check_name", checkName,
			"environment", environment, "check_run_id", checkRunID, "error", err)
		renderJSON = nil
	}
	aggCheck := &storage.Check{
		Repository:   repo,
		PullRequest:  pr,
		HeadSHA:      headSHA,
		Environment:  environment,
		DatabaseType: aggregateSentinel,
		DatabaseName: aggregateSentinel,
		CheckRunID:   checkRunID,
		HasChanges:   conclusion != checkConclusionSuccess,
		Status:       status,
		Conclusion:   conclusion,

		AggregateRender: renderJSON,
	}
	if err := h.service.Storage().Checks().Upsert(ctx, aggCheck); err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:   "aggregate_check_sync",
			Repository:  repo,
			Environment: environment,
			Status:      "error",
		})
		h.logger.Error("failed to store aggregate check state",
			"repo", repo, "pr", pr, "check_name", checkName,
			"environment", environment, "check_run_id", checkRunID,
			"head_sha", headSHA, "check_status", status,
			"conclusion", conclusion, "error", err)
		return aggregateFold{}, fmt.Errorf("store aggregate check state for %s#%d (env %s): %w", repo, pr, environment, err)
	}

	metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
		Operation:   "aggregate_check_sync",
		Repository:  repo,
		Environment: environment,
		Status:      "success",
	})
	h.logger.Info("aggregate check updated",
		"repo", repo, "pr", pr, "check_name", checkName,
		"environment", environment, "check_run_id", checkRunID,
		"check_status", status, "conclusion", conclusion,
		"per_database_checks", len(dbChecks))
	recordAggregateWritten(ctx, environment)
	return aggregateFold{
		contributions: contributions,
		stopped:       stopped,
		progress:      render.Progress,
		publishedPass: isPassingOutcome(status, conclusion),
	}, nil
}

// rewindsConcludedCheckRun reports whether publishing the recomputed status to
// the given live Check Run would move an already-concluded run out of
// "completed". The GitHub Checks API does not allow that transition on an
// existing run, so callers must publish the rewind as a fresh Check Run
// instead.
func rewindsConcludedCheckRun(run *ghclient.CheckRunResult, status string) bool {
	return run.Status == checkStatusCompleted && status != checkStatusCompleted
}

// postPassingAggregates posts a passing aggregate check for each allowed environment.
// Called when this instance has no work to do for a PR — either because the PR doesn't
// touch schema files, or because the databases don't have environments this instance
// manages. Without this, branch protection would block indefinitely waiting for a
// check that would never come. It does not publish success over existing
// per-database state that still needs operator attention. unmanaged lists the
// schema configs the PR changes that this deployment does not manage; when it
// is non-empty the check says so instead of claiming no schema files changed.
func (h *Handler) postPassingAggregates(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, unmanaged []templates.UnmanagedSchemaConfigNoticeData) {
	if len(h.service.Config().AllowedEnvironments) > 0 {
		h.updateAggregateCheck(ctx, client, repo, pr, headSHA)
		return
	}
	if err := h.postPassingAggregateTargets(ctx, client, repo, pr, headSHA, unmanaged, h.aggregateCheckTargetsForRepo(repo)); err != nil {
		h.logger.Error("failed to publish passing aggregates", "repo", repo, "pr", pr, "head_sha", headSHA, "error", err)
	}
}

// postPassingAggregateTargets publishes success only for targets whose PR scope
// the caller has verified empty. Stored blockers and current-head checks remain
// authoritative even after discovery proves there is no applicable work.
func (h *Handler) postPassingAggregateTargets(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, unmanaged []templates.UnmanagedSchemaConfigNoticeData, checks []aggregateCheckTarget) error {
	if !h.shouldPublishChecks(ctx, repo, "aggregate_check_sync") {
		return nil
	}

	ctx, snapshotErr := snapshotPublicationTarget(ctx, client, repo, pr)
	if snapshotErr != nil {
		return snapshotErr
	}

	current, err := h.verifyPublicationSnapshot(ctx, client, repo, pr, headSHA, "aggregate_check_sync")
	if !current {
		if errors.Is(err, errPRTargetExcluded) {
			return nil
		}
		return err
	}

	storedChecks, err := h.service.Storage().Checks().GetByPR(ctx, repo, pr)
	if err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  "aggregate_check_sync",
			Repository: repo,
			Status:     "error",
		})
		h.logger.Error("failed to fetch checks before passing aggregate", "repo", repo, "pr", pr, "error", err)
		return fmt.Errorf("read checks before passing aggregate %s#%d: %w", repo, pr, err)
	}
	var publishErrors []error

	h.logger.Debug("posting passing aggregates", "repo", repo, "pr", pr, "head_sha", headSHA, "count", len(checks))

	for _, ec := range checks {
		checkName := ec.name

		if hasBlockingCheckForEnvironment(storedChecks, ec.environment) {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_check_sync",
				Repository:  repo,
				Environment: ec.environment,
				Status:      "blocked",
			})
			h.logger.Info("skipping passing aggregate because stored checks still block",
				"repo", repo, "pr", pr, "check_name", checkName, "environment", ec.environment)
			continue
		}

		title, summary := passingAggregateOutput(ec.environment, unmanaged)
		opts := ghclient.CheckRunOptions{
			Name:       checkName,
			Status:     checkStatusCompleted,
			Conclusion: checkConclusionSuccess,
			Output: &ghclient.CheckRunOutput{
				Title:   title,
				Summary: summary,
			},
		}

		existing, err := h.service.Storage().Checks().Get(ctx, repo, pr, ec.environment, aggregateSentinel, aggregateSentinel)
		if err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_check_sync",
				Repository:  repo,
				Environment: ec.environment,
				Status:      "error",
			})
			h.logger.Error("failed to look up aggregate check", "repo", repo, "pr", pr, "env", ec.environment, "error", err)
			publishErrors = append(publishErrors, fmt.Errorf("look up passing aggregate %s#%d environment %s: %w", repo, pr, ec.environment, err))
			continue
		}

		if existing != nil && existing.BlockingReason != "" {
			h.logger.Info("passing aggregate skipped because stored aggregate block remains authoritative",
				"repo", repo, "pr", pr, "environment", ec.environment, "blocking_reason", existing.BlockingReason)
			continue
		}

		// Skip if already passing for this SHA
		if existing != nil && existing.HeadSHA == headSHA && existing.Conclusion == checkConclusionSuccess {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_check_sync",
				Repository:  repo,
				Environment: ec.environment,
				Status:      "noop",
			})
			h.logger.Debug("passing aggregate already exists", "repo", repo, "pr", pr, "check_name", checkName)
			continue
		}

		current, verifyErr := h.verifyHeadSHACurrency(ctx, client, repo, pr, headSHA, "aggregate_check_sync")
		if verifyErr != nil {
			return verifyErr
		}
		if !current {
			return nil
		}
		var checkRunID int64
		if existing != nil && existing.CheckRunID != 0 && existing.HeadSHA == headSHA {
			if err := client.UpdateCheckRun(ctx, repo, existing.CheckRunID, opts); err != nil {
				metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
					Operation:   "aggregate_check_sync",
					Repository:  repo,
					Environment: ec.environment,
					Status:      "error",
				})
				h.logger.Error("failed to update passing aggregate",
					"repo", repo, "pr", pr, "check_name", checkName,
					"environment", ec.environment, "check_run_id", existing.CheckRunID,
					"head_sha", headSHA, "error", err)
				publishErrors = append(publishErrors, fmt.Errorf("publish passing aggregate %s#%d environment %s: %w", repo, pr, ec.environment, err))
				continue
			}
			checkRunID = existing.CheckRunID
		} else {
			id, err := client.CreateCheckRun(ctx, repo, headSHA, opts)
			if err != nil {
				metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
					Operation:   "aggregate_check_sync",
					Repository:  repo,
					Environment: ec.environment,
					Status:      "error",
				})
				h.logger.Error("failed to create passing aggregate",
					"repo", repo, "pr", pr, "check_name", checkName,
					"environment", ec.environment, "head_sha", headSHA, "error", err)
				publishErrors = append(publishErrors, fmt.Errorf("create passing aggregate %s#%d environment %s: %w", repo, pr, ec.environment, err))
				continue
			}
			checkRunID = id
		}

		aggCheck := &storage.Check{
			Repository:   repo,
			PullRequest:  pr,
			HeadSHA:      headSHA,
			Environment:  ec.environment,
			DatabaseType: aggregateSentinel,
			DatabaseName: aggregateSentinel,
			CheckRunID:   checkRunID,
			HasChanges:   false,
			Status:       checkStatusCompleted,
			Conclusion:   checkConclusionSuccess,
		}
		if err := h.service.Storage().Checks().Upsert(ctx, aggCheck); err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_check_sync",
				Repository:  repo,
				Environment: ec.environment,
				Status:      "error",
			})
			h.logger.Error("failed to store passing aggregate check",
				"repo", repo, "pr", pr, "check_name", checkName,
				"environment", ec.environment, "check_run_id", checkRunID,
				"head_sha", headSHA, "error", err)
			publishErrors = append(publishErrors, fmt.Errorf("store passing aggregate %s#%d environment %s: %w", repo, pr, ec.environment, err))
			continue
		}

		action := "created"
		if existing != nil && existing.CheckRunID != 0 && existing.HeadSHA == headSHA {
			action = "updated"
		}
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:   "aggregate_check_sync",
			Repository:  repo,
			Environment: ec.environment,
			Status:      "success",
		})
		h.logger.Info("posted passing aggregate",
			"repo", repo, "pr", pr, "head_sha", headSHA, "check_name", checkName,
			"environment", ec.environment, "action", action)
	}
	return errors.Join(publishErrors...)
}

// postFailingAggregates posts a failing aggregate check for each allowed environment
// that has errors. Called when all environments fail during planning so branch
// protection shows a clear failure instead of waiting indefinitely.
func (h *Handler) postFailingAggregates(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, errors map[string]string) {
	h.postFailingAggregatesWithBlock(ctx, client, repo, pr, headSHA, errors, checkBlockReason{})
}

// failClosedPostTimeout bounds a failing aggregate post that runs past the
// deadline of the run that found the failure.
const failClosedPostTimeout = 10 * time.Second

// failClosedPostContext returns the context a failing aggregate post runs on.
// The post is what tells the author why the PR is blocked, and the failure it
// reports is often the run's own work deadline, so it must not lose to that
// same deadline. When an auto-plan run's or a PR command's deadline has passed,
// or leaves less than failClosedPostTimeout, the post gets its own short
// budget.
//
// That budget hangs off the context the run was started from, so whatever
// would have stopped the run still stops the post at any point: for a durable
// delivery that is lease loss or shutdown, and the delivery is re-run by
// whichever driver picks it up next. A run started from a context that never
// ends is bounded by the budget alone. The post also starts with an empty
// PR-info cache, so its head check reads the PR again rather than trusting a
// head cached before a push could have replaced it.
func (h *Handler) failClosedPostContext(ctx context.Context, repo string, pr int, headSHA string) (context.Context, context.CancelFunc) {
	parent, isBoundedRun := runParent(ctx)
	if !isBoundedRun {
		return ctx, func() {}
	}
	if parent.Err() != nil {
		h.logger.Info("failing aggregate post keeps the run's context because the run has ended; the next driver re-runs the delivery",
			"repo", repo, "pr", pr, "head_sha", headSHA, "cause", context.Cause(parent))
		return ctx, func() {}
	}
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline || time.Until(deadline) >= failClosedPostTimeout {
		return ctx, func() {}
	}
	h.logger.Info("failing aggregate post runs on its own budget because the run that found the failure is at or near its deadline",
		"repo", repo, "pr", pr, "head_sha", headSHA, "budget", failClosedPostTimeout, "run_time_left", time.Until(deadline).Round(time.Millisecond))
	postCtx, cancel := context.WithTimeout(parent, failClosedPostTimeout)
	postCtx = ghclient.WithPRInfoCache(postCtx)
	// The fresh context starts from the run's parent, so carry over the PR
	// snapshot the work started from. Without it the post would snapshot the
	// PR as it is now, and a PR that closed during the work would look like
	// one that was already closed when the work began. A plan's post also
	// keeps its plan marker, so it is still dropped on a closed PR.
	if snapshot, ok := ctx.Value(publicationTargetKey{}).(publicationTarget); ok {
		postCtx = context.WithValue(postCtx, publicationTargetKey{}, snapshot)
	}
	if isPlanPublication(ctx) {
		postCtx = withPlanPublication(postCtx)
	}
	return postCtx, cancel
}

// postFailingAggregatesWithBlock stores a blocking reason only for callers with
// a stable failure class. Generic plan errors should use postFailingAggregates.
//
// It reports whether every failing aggregate it set out to post was published
// and stored. A caller about to fold the aggregate from stored check state
// reads false as "the fold may not see this failure" and must not fold.
func (h *Handler) postFailingAggregatesWithBlock(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, errors map[string]string, block checkBlockReason) bool {
	return h.postFailingAggregateTargetsWithBlock(ctx, client, repo, pr, headSHA, h.aggregateCheckTargetsForRepo(repo), errors, block)
}

// postFailingAggregateTargetsWithBlock is postFailingAggregatesWithBlock over
// the aggregates the caller names. With allowed environments configured, it
// posts the targets whose environment has an error.
func (h *Handler) postFailingAggregateTargetsWithBlock(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, targets []aggregateCheckTarget, errors map[string]string, block checkBlockReason) bool {
	ctx, cancel := h.failClosedPostContext(ctx, repo, pr, headSHA)
	defer cancel()

	if !h.shouldPublishChecks(ctx, repo, "aggregate_check_sync") {
		return false
	}

	ctx, snapshotErr := snapshotPublicationTarget(ctx, client, repo, pr)
	if snapshotErr != nil {
		h.logger.Error("could not snapshot failing aggregate target", "repo", repo, "pr", pr, "error", snapshotErr)
		return false
	}

	current, verifyErr := h.verifyPublicationSnapshot(ctx, client, repo, pr, headSHA, "aggregate_check_sync")
	if verifyErr != nil {
		h.logger.Error("could not verify failing aggregate target", "repo", repo, "pr", pr, "error", verifyErr)
		return false
	}
	if !current {
		return false
	}

	config := h.service.Config()
	checkNameBase := h.aggregateCheckNameForRepo(repo)

	type envCheck struct {
		name        string
		environment string
	}

	var checks []envCheck
	if len(config.AllowedEnvironments) > 0 {
		for _, target := range targets {
			env := target.environment
			if _, hasError := errors[env]; hasError {
				checks = append(checks, envCheck{
					name:        aggregateCheckNameForEnv(checkNameBase, env),
					environment: env,
				})
			}
		}
	} else {
		checks = append(checks, envCheck{
			name:        checkNameBase,
			environment: aggregateSentinel,
		})
	}

	if len(checks) == 0 {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  "aggregate_check_sync",
			Repository: repo,
			Status:     "noop",
		})
		h.logger.Debug("no failing aggregate checks to post", "repo", repo, "pr", pr)
		return true
	}

	stored := true
	for _, ec := range checks {
		// Build summary from the error for this environment
		summary := planFailedCheckText
		if errMsg, ok := errors[ec.environment]; ok {
			summary = errMsg
		} else if len(errors) > 0 {
			// Single-instance mode: use first error
			for _, msg := range errors {
				summary = msg
				break
			}
		}

		blockingReason := block.blockingReason
		errorMessage := ""
		if blockingReason != "" {
			errorMessage = summary
		} else {
			existing, err := h.service.Storage().Checks().Get(ctx, repo, pr, ec.environment, aggregateSentinel, aggregateSentinel)
			if err != nil {
				metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
					Operation:   "aggregate_check_sync",
					Repository:  repo,
					Environment: ec.environment,
					Status:      "error",
				})
				h.logger.Error("failed to look up stored aggregate state before failing aggregate; not publishing so any stored block stays authoritative",
					"repo", repo, "pr", pr, "check_name", ec.name,
					"environment", ec.environment, "head_sha", headSHA, "error", err)
				stored = false
				continue
			}
			if existing != nil && existing.BlockingReason != "" {
				// A generic failure must not replace a stored blocking reason —
				// carry it forward so the block keeps gating until the auto-plan
				// guards re-verify the PR.
				blockingReason = existing.BlockingReason
				errorMessage = existing.ErrorMessage
				h.logger.Info("failing aggregate carries forward stored blocking reason",
					"repo", repo, "pr", pr, "check_name", ec.name,
					"environment", ec.environment, "head_sha", headSHA,
					"blocking_reason", blockingReason)
			}
		}
		// The title follows the block this call posts, never one carried
		// forward from storage: a carried block sits under a new failure's
		// summary, and that failure is what the title has to name.
		title, conclusion := block.checkTitle(), checkConclusionFailure
		if block == prSchemaCapBlock {
			title, conclusion = prSchemaCapTitle, checkConclusionActionRequired
			existing, err := h.service.Storage().Checks().Get(ctx, repo, pr, ec.environment, aggregateSentinel, aggregateSentinel)
			if err != nil {
				h.logger.Warn("could not read stored database limit check", "repo", repo, "pr", pr, "error", err)
				stored = false
				continue
			}
			if existing != nil && existing.HeadSHA == headSHA && existing.BlockingReason == blockingReason &&
				existing.ErrorMessage == errorMessage && existing.CheckRunID != 0 {
				continue
			}
		} else if !block.summaryIsSafeMarkup {
			summary = sanitizeCheckRunErrorSummary(summary)
		}

		opts := ghclient.CheckRunOptions{
			Name:       ec.name,
			Status:     checkStatusCompleted,
			Conclusion: conclusion,
			Output: &ghclient.CheckRunOutput{
				Title:   title,
				Summary: summary,
			},
		}

		if !h.verifyHeadSHAStillCurrentForPR(ctx, client, repo, pr, headSHA, "aggregate_check_sync") {
			return false
		}
		id, err := client.CreateCheckRun(ctx, repo, headSHA, opts)
		if err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_check_sync",
				Repository:  repo,
				Environment: ec.environment,
				Status:      "error",
			})
			h.logger.Error("failed to create failing aggregate", "repo", repo, "pr", pr, "head_sha", headSHA, "environment", ec.environment, "check_name", ec.name, "error", err)
			stored = false
			continue
		}

		aggCheck := &storage.Check{
			Repository:     repo,
			PullRequest:    pr,
			HeadSHA:        headSHA,
			Environment:    ec.environment,
			DatabaseType:   aggregateSentinel,
			DatabaseName:   aggregateSentinel,
			CheckRunID:     id,
			HasChanges:     false,
			Status:         checkStatusCompleted,
			Conclusion:     conclusion,
			BlockingReason: blockingReason,
			ErrorMessage:   errorMessage,
		}
		if err := h.service.Storage().Checks().Upsert(ctx, aggCheck); err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_check_sync",
				Repository:  repo,
				Environment: ec.environment,
				Status:      "error",
			})
			h.logger.Error("failed to store failing aggregate check", "repo", repo, "pr", pr, "head_sha", headSHA, "environment", ec.environment, "check_name", ec.name, "check_run_id", id, "error", err)
			stored = false
			continue
		}

		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:   "aggregate_check_sync",
			Repository:  repo,
			Environment: ec.environment,
			Status:      "success",
		})
		h.logger.Info("posted failing aggregate",
			"repo", repo, "pr", pr, "check_name", ec.name, "env", ec.environment)
	}
	return stored
}

// planFailedCheckText is the fixed title and fallback summary a failing plan
// aggregate Check Run shows when no more specific error text is available.
const planFailedCheckText = "Plan failed"

// planBlockedCheckText is the aggregate title when every failing database's
// plan named a change the engine refuses to run.
const planBlockedCheckText = "Plan blocked"

// checkRunSummaryEscaper neutralizes the markup that renders in a Check Run
// summary: HTML tags, plus the Markdown constructs that can carry a payload —
// links and images (brackets), which would let error text phish or fire an
// outbound request from every viewer, and code spans (backticks). Entity
// references decode on render but cannot form Markdown structure, so the
// displayed text is unchanged. Quotes are left alone — unlike
// html.EscapeString — as a source-readability choice: they need no
// neutralization here and operator-facing prose stays byte-verbatim.
// Emphasis characters are also left alone; they can restyle text but cannot
// inject content or reach out.
var checkRunSummaryEscaper = strings.NewReplacer(
	"&", "&amp;", "<", "&lt;", ">", "&gt;",
	"[", "&#91;", "]", "&#93;", "`", "&#96;",
)

// sanitizeCheckRunErrorSummary makes error text safe for a Check Run summary:
// single-line sanitization (endpoint redaction, control stripping, clamping)
// plus markup escaping. Text that sanitizes to nothing falls back to a fixed
// summary so the Check Run never publishes with an empty summary.
func sanitizeCheckRunErrorSummary(summary string) string {
	sanitized := presentation.InlineError(summary)
	if sanitized == "" {
		return planFailedCheckText
	}
	return checkRunSummaryEscaper.Replace(sanitized)
}

// clearAggregateBlocksForVerifiedPR releases stored aggregate blocking reasons
// after the auto-plan guards re-verified the PR at headSHA: config discovery
// succeeded, every schema change under a server-managed directory resolved a
// config, and — re-checked here — every discovered database resolves to at
// least one registered environment. A known database served only by another
// publisher is no local work. Recompute paths never release blocks, so this
// releases the aggregate block only after replacing old successes with durable
// pending evidence. The auto-plan that follows must store replacement results.
//
// The storage clear is conditional on the head SHA and reason of the row that
// was read, so a block recorded concurrently (for example by a newer commit's
// guards on another pod) stays authoritative.
func (h *Handler) clearAggregateBlocksForVerifiedPR(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, configs []ghclient.DiscoveredConfig) {
	if h.isRepoListenOnly(repo) {
		// A listen-only repository publishes no aggregate check, so it has no
		// block to release. Its databases are usually registered by another
		// deployment, and the registry check below would warn on every pull
		// request that merge stays blocked, though nothing blocks it. Make
		// the uncached head read a deployment that serves the repository
		// makes, so the listener measures it, and stop. The read goes around
		// the verification helper because that helper records status-check
		// metrics and logs for a check this repository never has.
		if _, err := client.FetchPullRequestNoCache(ctx, repo, pr); err != nil {
			h.logger.Warn("listen-only PR head read failed; this delivery's GitHub request measurement misses the head read a serving deployment makes",
				"repo", repo, "pr", pr, "head_sha", headSHA, "listen_only", true, "error", err)
		}
		return
	}
	for _, cfg := range configs {
		environments, err := h.configuredDatabaseEnvironments(cfg.Config.Database)
		if err != nil {
			h.logger.Warn("stored aggregate blocks retained: cannot re-verify registered environments for database; the aggregate check will keep blocking merge",
				"repo", repo, "pr", pr, "head_sha", headSHA,
				"database", cfg.Config.Database, "error", err)
			return
		}
		if len(environments) == 0 {
			h.logger.Info("stored aggregate blocks retained: database has no registered environments; the aggregate check will keep blocking merge",
				"repo", repo, "pr", pr, "head_sha", headSHA, "database", cfg.Config.Database)
			return
		}
	}

	if !h.verifyHeadSHAStillCurrentForPR(ctx, client, repo, pr, headSHA, "aggregate_block_clear") {
		return
	}

	for _, target := range h.aggregateCheckTargetsForRepo(repo) {
		existing, err := h.service.Storage().Checks().Get(ctx, repo, pr, target.environment, aggregateSentinel, aggregateSentinel)
		if err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_block_clear",
				Repository:  repo,
				Environment: target.environment,
				Status:      "error",
			})
			h.logger.Error("failed to look up aggregate check for block clear; any stored block stays in place",
				"repo", repo, "pr", pr, "environment", target.environment,
				"head_sha", headSHA, "error", err)
			continue
		}
		if existing == nil || existing.BlockingReason == "" {
			h.logger.Debug("no stored aggregate block to clear",
				"repo", repo, "pr", pr, "environment", target.environment, "head_sha", headSHA)
			continue
		}
		// Discovery alone cannot supersede a failed plan. Replace old successes
		// with durable pending evidence before releasing the aggregate block. A
		// crash or another failed write then leaves every fold blocking (MG-1/2).
		if err := h.markAggregatePlansPending(ctx, repo, pr, headSHA, target.environment, configs); err != nil {
			h.logger.Error("could not invalidate prior plan evidence; retaining aggregate block", "repo", repo, "pr", pr, "environment", target.environment, "error", err)
			continue
		}
		cleared, err := h.service.Storage().Checks().ClearAggregateBlock(ctx, existing)
		if err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_block_clear",
				Repository:  repo,
				Environment: target.environment,
				Status:      "error",
			})
			h.logger.Error("failed to clear aggregate block after guard re-verification; the aggregate check will keep blocking merge",
				"repo", repo, "pr", pr, "environment", target.environment,
				"head_sha", headSHA, "blocking_reason", existing.BlockingReason, "error", err)
			continue
		}
		if !cleared {
			// The row changed between the read and the conditional write —
			// another writer re-blocked or moved the aggregate. That newer
			// stored state stays authoritative.
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:   "aggregate_block_clear",
				Repository:  repo,
				Environment: target.environment,
				Status:      "noop",
			})
			h.logger.Info("aggregate block not cleared because stored state changed concurrently; the newer stored state stays authoritative",
				"repo", repo, "pr", pr, "environment", target.environment,
				"head_sha", headSHA, "blocked_head_sha", existing.HeadSHA,
				"blocking_reason", existing.BlockingReason)
			continue
		}
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:   "aggregate_block_clear",
			Repository:  repo,
			Environment: target.environment,
			Status:      "success",
		})
		h.logger.Info("cleared aggregate block after guards re-verified the PR",
			"repo", repo, "pr", pr, "environment", target.environment,
			"head_sha", headSHA, "blocked_head_sha", existing.HeadSHA,
			"blocking_reason", existing.BlockingReason)
	}
}

// markAggregatePlansPending covers every local database because an aggregate
// failure does not identify which database's result failed to persist.
func (h *Handler) markAggregatePlansPending(ctx context.Context, repo string, pr int, headSHA, aggregateEnvironment string, configs []ghclient.DiscoveredConfig) error {
	for _, cfg := range configs {
		environments, err := h.configuredDatabaseEnvironments(cfg.Config.Database)
		if err != nil {
			return err
		}
		for _, env := range environments {
			if !h.service.Config().IsEnvironmentAllowed(env) || (aggregateEnvironment != aggregateSentinel && aggregateEnvironment != env) {
				continue
			}
			if err := h.service.Storage().Checks().MarkPlanPending(ctx, &storage.Check{
				Repository: repo, PullRequest: pr, HeadSHA: headSHA, Environment: env,
				DatabaseType: string(cfg.Config.GetType()), DatabaseName: cfg.Config.Database,
			}); err != nil {
				return err
			}
		}
	}
	return nil
}

// passingAggregateOutput is the title and summary of a passing aggregate for
// one environment's check: "No schema files changed" when the PR changes no
// schema at all, or a summary of the unmanaged schema it does change. The
// aggregate sentinel environment is a deployment serving every environment.
func passingAggregateOutput(environment string, unmanaged []templates.UnmanagedSchemaConfigNoticeData) (title, summary string) {
	if len(unmanaged) == 0 {
		return "No schema files changed", "SchemaBot found no changes to managed schema files in this PR."
	}
	if environment == aggregateSentinel {
		environment = ""
	}
	return templates.RenderUnmanagedSchemaPassingCheck(environment, unmanaged)
}
