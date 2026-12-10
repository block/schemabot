package webhook

import (
	"context"
	"fmt"
	"strconv"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// publishOriginatingApplyOutcome publishes the apply's outcome on the PR that
// ran it, from the merge gate request, so the outcome reaches every
// environment's aggregate Check Run under the request's retry budget.
//
// The apply's terminal check refresh does the same work, but on the pod that
// finished the apply, with a fold that reports no error and a re-fold timer
// that lives in that pod's memory. A pod that stops between storing the
// apply's result and folding a later environment's aggregate leaves that
// aggregate waiting on a prerequisite that has already passed, and nothing
// else re-folds it until someone comments or pushes. This path closes that
// gap: a fold that fails, or that needs another pass, fails the request, and
// the request retries.
//
// Every write is safe to repeat. The stored check write lands only while the
// apply still holds its row in progress, so once the terminal refresh or a
// later plan has settled the row, this path changes nothing and only folds
// what is stored. The fold rewrites each aggregate from stored check state.
// After a fold lands, the re-plan the terminal refresh owes a PR whose head
// moved runs under its own eligibility guard, so a retry after an attempt that
// stored the result and then failed still re-plans.
//
// A request from an apply that ran outside a PR has no originating PR, and
// returns nil.
func (h *Handler) publishOriginatingApplyOutcome(ctx context.Context, req *storage.MergeGateRequest) error {
	if req.ChangeKey == "" {
		h.logger.Debug("merge gate request has no originating PR; no apply outcome to publish on a PR",
			"apply_id", req.ApplyIdentifier, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName)
		return nil
	}
	pr, err := strconv.Atoi(req.ChangeKey)
	if err != nil || pr <= 0 {
		// No retry can parse the key, so retrying would only re-run the
		// sibling fan-out until the request ran out of attempts.
		h.logger.Error("merge gate request names an originating change that is not a PR number; the originating PR's aggregate Check Runs are not refreshed from this request",
			"apply_id", req.ApplyIdentifier, "repo", req.Repository, "origin_change", req.ChangeKey,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "error", err)
		return nil
	}

	apply, err := h.service.Storage().Applies().Get(ctx, req.ApplyID)
	if err != nil {
		return fmt.Errorf("load apply %s to publish its outcome on %s#%d: %w", req.ApplyIdentifier, req.Repository, pr, err)
	}
	if apply == nil {
		h.logger.Warn("merge gate request's apply no longer exists; the originating PR's aggregate Check Runs are not refreshed from this request",
			"apply_id", req.ApplyIdentifier, "repo", req.Repository, "pr", pr,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName)
		return nil
	}
	if !state.IsTerminalApplyState(apply.State) {
		h.logger.Warn("merge gate request's apply is not terminal; its own lifecycle publishes its outcome",
			apply.LogAttrs()...)
		return nil
	}

	check, err := h.service.Storage().Checks().Get(ctx, apply.Repository, apply.PullRequest, apply.Environment, apply.DatabaseType, apply.Database)
	if err != nil {
		return fmt.Errorf("load stored check state for apply %s on %s#%d: %w", apply.ApplyIdentifier, apply.Repository, apply.PullRequest, err)
	}
	if check == nil {
		// The PR closed and its stored check state was removed, so no
		// aggregate is left to gate on this result.
		h.logger.Info("merge gate found no stored check state for the originating PR; nothing to publish",
			apply.LogAttrs()...)
		return nil
	}

	opts := apply.GetOptions()
	if opts.HiddenTableCleanup && !opts.HiddenTableCleanupOwnsCheck {
		return h.safeRefreshPRPlanForTarget(ctx, req, check, true, false, newDefaultTipMemo())
	}

	stored, err := h.storeOriginatingApplyOutcome(ctx, mixedApplyVerification{request: req, check: check, apply: apply})
	if err != nil {
		return fmt.Errorf("store outcome of apply %s on %s#%d: %w", apply.ApplyIdentifier, apply.Repository, apply.PullRequest, err)
	}

	return h.publishStoredOriginatingApplyOutcome(ctx, apply, stored)
}

func (h *Handler) publishStoredOriginatingApplyOutcome(ctx context.Context, apply *storage.Apply, stored bool) error {
	prCtx, cancel, client, err := h.bootstrapOriginatingApply(ctx, apply)
	defer cancel()
	if err != nil {
		return fmt.Errorf("bootstrap GitHub client to publish outcome of apply %s on %s#%d: %w", apply.ApplyIdentifier, apply.Repository, apply.PullRequest, err)
	}

	// Read the head once, uncached, and use it both as the commit the
	// aggregates publish on and as the currency check the fold starts from
	// (MG-11). A failed read is retried with the request rather than falling
	// back to the apply's commit.
	prInfo, err := client.FetchPullRequestNoCache(prCtx, apply.Repository, apply.PullRequest)
	if err != nil {
		return fmt.Errorf("read head of %s#%d to publish outcome of apply %s: %w", apply.Repository, apply.PullRequest, apply.ApplyIdentifier, err)
	}
	// Reload on every attempt, not only when this one stored the outcome: an
	// earlier attempt may have stored it and then failed to fold, and the
	// re-plan below decides from the row as it stands now.
	check, err := h.service.Storage().Checks().Get(prCtx, apply.Repository, apply.PullRequest, apply.Environment, apply.DatabaseType, apply.Database)
	if err != nil {
		return fmt.Errorf("reload stored check state for apply %s on %s#%d: %w", apply.ApplyIdentifier, apply.Repository, apply.PullRequest, err)
	}
	if check == nil {
		h.logger.Info("merge gate found the originating PR's stored check state removed before publishing the apply's outcome; nothing to publish",
			apply.LogAttrs()...)
		return nil
	}
	sha := aggregatePublishSHA(check, prInfo)
	foldCtx := publishHeadCtx(withApplyOutcomePublication(prCtx), apply, prInfo)
	followUp, err := h.updateAggregateCheckOnce(foldCtx, client, apply.Repository, apply.PullRequest, sha)
	h.applyAggregateFoldFollowUp(foldCtx, client, apply.Repository, apply.PullRequest, sha, followUp)
	if err != nil {
		return fmt.Errorf("update aggregate Check Runs on %s#%d@%s for apply %s: %w", apply.Repository, apply.PullRequest, sha, apply.ApplyIdentifier, err)
	}
	if aggregateFoldNeedsAnotherPass(followUp) {
		// The fold stopped without publishing because the head moved or could
		// not be re-verified. The re-fold it scheduled lives in this pod's
		// memory, so the durable request keeps the retry.
		return fmt.Errorf("aggregate fold on %s#%d@%s for apply %s needs another pass", apply.Repository, apply.PullRequest, sha, apply.ApplyIdentifier)
	}
	h.logger.Info("merge gate published the apply's outcome on every environment's aggregate Check Run of the originating PR",
		append(apply.LogAttrs(), "head_sha", sha, "stored_outcome", stored)...)

	if !apply.GetOptions().HiddenTableCleanupOwnsCheck {
		h.replanAfterTerminalApply(apply, check, prInfo)
	}
	return nil
}

// storeOriginatingApplyOutcome settles a check after its apply completes.
func (h *Handler) storeOriginatingApplyOutcome(ctx context.Context, outcome mixedApplyVerification) (bool, error) {
	apply := outcome.apply
	if !state.IsState(apply.State, state.Apply.Completed) {
		// Other terminal outcomes are handled by the apply lifecycle or stale reconciliation.
		return false, nil
	}
	if !apply.GetOptions().HiddenTableCleanupOwnsCheck {
		return h.updateHeldCheckRecordForApplyResult(ctx, apply.Repository, apply.PullRequest, apply)
	}
	if !checkHeldByApply(outcome.check, apply) {
		return false, nil
	}
	prCtx, cancel, client, err := h.bootstrapOriginatingApply(ctx, apply)
	defer cancel()
	if err != nil {
		return false, err
	}
	return false, h.verifyCompletedMixedApply(prCtx, client, outcome)
}

func (h *Handler) bootstrapOriginatingApply(ctx context.Context, apply *storage.Apply) (context.Context, context.CancelFunc, *ghclient.InstallationClient, error) {
	installationID := apply.InstallationID
	if installationID == 0 {
		resolvedID, err := h.resolveRepoWebhookInstallation(ctx, apply.Repository)
		if err != nil {
			return ctx, func() {}, nil, fmt.Errorf("resolve GitHub installation: %w", err)
		}
		installationID = resolvedID
	}
	return h.commandBootstrap(ctx, apply.Repository, installationID)
}

// aggregateFoldNeedsAnotherPass reports whether a fold that returned no error
// stopped without publishing, so a caller that owns a durable retry keeps it.
//
// Only a fold that found the head moved, or could not re-verify it, stopped
// short. A fold that published but still waits on a participant's Check Run
// is done here: the participant's own completion is queued durably and
// re-folds the leader, and the bounded participant re-fold covers the rest.
// Retrying the request for it would spend the request's attempts on a wait
// that is not this request's to resolve.
func aggregateFoldNeedsAnotherPass(followUp aggregateFoldFollowUp) bool {
	switch followUp {
	case aggregateFoldScheduleRefold:
		return true
	case aggregateFoldNoFollowUp, aggregateFoldClearParticipantRefoldBudget, aggregateFoldScheduleParticipantRefold:
		return false
	default:
		// An unknown disposition may be one that stopped short, so keep the
		// durable retry rather than complete the request on a guess.
		return true
	}
}
