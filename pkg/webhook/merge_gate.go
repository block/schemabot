// merge_gate.go drives the merge gate guardrail: when an apply reaches
// terminal success on a (environment, database type, database) target, every
// other open PR with stored plan check state against that target planned
// against a schema that no longer exists. The operator drive tail (and a
// backstop sweep here) records a durable merge_gate_requests row, and this
// processor consumes it: it finds the sibling PRs' stored check state through
// the checks reverse index, re-plans each PR against the live schema, and —
// when a re-plan fails — fails the stored check closed so a stale plan can
// never keep passing. CLI/gRPC applies carry no PR surface at all, so this
// processor is the only path that keeps their targets' sibling PR checks
// honest.
package webhook

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

const (
	defaultMergeGatePollInterval  = 30 * time.Second
	defaultMergeGateLeaseDuration = 2 * time.Minute

	// defaultMergeGateSweepLookback bounds the backstop sweep over completed
	// applies missing a merge gate request. The sweep exists for the crash window
	// between an apply's terminal write and the drive tail's recording, plus
	// process downtime; requests are unique per apply, so re-sweeping the same
	// window is a no-op.
	defaultMergeGateSweepLookback = 6 * time.Hour

	// mergeGateRetryDelay is the pause before a failed fan-out is reclaimed.
	mergeGateRetryDelay = time.Minute

	// mergeGatePRConcurrency bounds how many sibling PRs one fan-out
	// re-plans at once, so a hot target with many open PRs cannot saturate the
	// GitHub API or the plan engine.
	mergeGatePRConcurrency = 3

	// mergeGateCheckPageSize is how many stored check rows the fan-out reads
	// per query. A busy target keeps a row for every PR that ever planned
	// against it, so the fan-out walks them in pages instead of one query.
	mergeGateCheckPageSize = 200

	// mergeGateSweepBatchSize bounds how many completed applies one sweep
	// pass backfills. The oldest go first, and the next pass takes the rest.
	mergeGateSweepBatchSize = 100

	// maxMergeGateAttempts aliases the store's claim ceiling so the drive
	// records a retryable failure as terminal on the same attempt at which
	// ClaimNext would stop handing the request out.
	maxMergeGateAttempts = storage.MaxMergeGateAttempts

	// mergeGateFinalFlipTimeout bounds the fail-closed flip of one sibling on
	// the final attempt. The flip runs detached from the drive's context so a
	// lost lease or a shutdown cannot skip it: no driver claims the request
	// again after its final attempt, so this flip is the last chance before
	// the stuck sweep.
	mergeGateFinalFlipTimeout = 30 * time.Second

	// maxFinalFlipHeadReads bounds how many times a final-attempt flip reads
	// a sibling's row again after a push moved it to a newer head.
	maxFinalFlipHeadReads = 3

	// mergeGateReplanCap bounds how many sibling PRs one request re-plans in
	// full. A re-plan costs about as many GitHub requests as an auto-plan,
	// and every sibling shares the installation's quota with every other PR
	// it serves, so the fan-out's cost must not grow with the number of open
	// PRs on a database. Only a sibling whose check could pass and whose PR
	// changes the database competes for a slot. Finding those costs a PR read,
	// which is conditional and free while the PR is unchanged, and a read of
	// the PR's files once per head. The siblings past the cap are blocked with
	// one storage write and one Check Run update each.
	mergeGateReplanCap = 10
)

// Per-PR fan-out outcomes recorded via metrics.RecordMergeGatePROutcome.
const (
	mergeGateOutcomeRefreshed         = "refreshed"
	mergeGateOutcomeBlockedReplan     = "blocked_replan_failed"
	mergeGateOutcomeSkippedInFlight   = "skipped_in_flight"
	mergeGateOutcomeSkippedPRClosed   = "skipped_pr_closed"
	mergeGateOutcomeSkippedNotManaged = "skipped_not_managed"
	mergeGateOutcomeSkippedNoChange   = "skipped_no_schema_change"
	mergeGateOutcomeSkippedSuperseded = "skipped_superseded"
	mergeGateOutcomeSkippedCurrent    = "skipped_current"
	mergeGateOutcomeDeferredReplan    = "deferred_replan"
	mergeGateOutcomeSkippedDeferred   = "skipped_deferred"
)

// StartMergeGateProcessor starts the background driver that consumes
// durable merge gate requests. Idempotent; StopMergeGateProcessor stops
// it and waits for the in-flight pass to finish.
func (h *Handler) StartMergeGateProcessor(ctx context.Context) {
	if h.mergeGateStore() == nil {
		h.logger.Warn("merge gate processor not started: storage is unavailable; sibling PR checks will go stale after applies until it recovers")
		return
	}
	// Store the sweep floor before the operator starts completing applies.
	// A failure here does not stop the processor: each sweep pass retries with
	// the same candidate, so the floor still lands before every apply this
	// server completes.
	if _, err := h.mergeGateSweepFloor(ctx); err != nil {
		h.logger.Error("merge gate sweep floor not stored at startup; each sweep pass retries it with this server's start time", "error", err)
	}

	h.mergeGateMu.Lock()
	if h.mergeGateStop != nil {
		h.mergeGateMu.Unlock()
		h.logger.Info("merge gate processor already running")
		return
	}
	stop := make(chan struct{})
	driverCtx, cancel := context.WithCancel(ctx)
	h.mergeGateStop = stop
	h.mergeGateCancel = cancel
	// Register on the WaitGroup while the mutex is held so Start cannot race a
	// concurrent Stop's Wait.
	h.mergeGateWg.Go(func() {
		h.mergeGateDriver(driverCtx, stop)
	})
	h.mergeGateMu.Unlock()

	h.logger.Info("merge gate processor started",
		"interval", h.mergeGatePollInterval,
		"lease_duration", h.mergeGateLeaseDuration,
		"sweep_lookback", h.mergeGateSweepLookback)
}

// StopMergeGateProcessor stops the merge gate driver and waits for the
// in-flight pass to finish its current drive.
func (h *Handler) StopMergeGateProcessor() {
	h.mergeGateMu.Lock()
	if h.mergeGateStop == nil {
		h.mergeGateMu.Unlock()
		h.logger.Debug("merge gate processor stop requested but it is not running")
		return
	}
	stop := h.mergeGateStop
	cancel := h.mergeGateCancel
	h.mergeGateStop = nil
	h.mergeGateCancel = nil
	h.mergeGateMu.Unlock()

	close(stop)
	if cancel != nil {
		cancel()
	}
	h.mergeGateWg.Wait()
	h.logger.Info("merge gate processor stopped")
}

// KickMergeGate wakes the merge gate driver to run a pass now instead
// of waiting for the next poll tick. Non-blocking: when a kick is already
// pending, the coming pass drains the new request too. The durable request
// row is the source of truth — a kick that lands with no driver running, or
// on a different pod than the one that will claim the request, only costs
// poll latency, never the refresh.
func (h *Handler) KickMergeGate() {
	select {
	case h.mergeGateKick <- struct{}{}:
	default:
	}
}

func (h *Handler) mergeGateDriver(ctx context.Context, stop <-chan struct{}) {
	owner := mergeGateLeaseOwner()
	ticker := time.NewTicker(h.mergeGatePollInterval)
	defer ticker.Stop()

	h.logger.Debug("merge gate driver started", "lease_owner", owner)
	h.runMergeGatePass(ctx, owner)

	for {
		select {
		case <-stop:
			h.logger.Debug("merge gate driver stopping")
			return
		case <-ctx.Done():
			h.logger.Debug("merge gate driver context cancelled")
			return
		case <-h.mergeGateKick:
			h.logger.Debug("merge gate driver woken by recorded-request kick")
			h.runMergeGatePass(ctx, owner)
		case <-ticker.C:
			h.runMergeGatePass(ctx, owner)
		}
	}
}

// runMergeGatePass runs one full processor pass: backfill requests the
// drive tails missed, terminalize requests wedged past the attempt cap, then
// claim and drive requests until none remain claimable.
func (h *Handler) runMergeGatePass(ctx context.Context, owner string) {
	h.sweepMergeGateRequests(ctx)
	h.terminateStuckMergeGateRequests(ctx)
	h.drainMergeGateRequests(ctx, owner)
}

// sweepMergeGateRequests backfills merge gate requests for completed applies
// that have none — the applies table is the outbox, so a pod crash between an
// apply's terminal write and its drive-tail recording cannot lose the fan-out.
// It looks back no further than the sweep floor, the time the merge gate first
// ran on this deployment, so the first boot does not re-plan the siblings of
// applies that finished before any drive tail could record them.
func (h *Handler) sweepMergeGateRequests(ctx context.Context) {
	floor, err := h.mergeGateSweepFloor(ctx)
	if err != nil {
		h.logger.Error("merge gate sweep skipped this pass: cannot read or set the sweep floor; drive-tail gaps stay unbackfilled until the next pass", "error", err)
		return
	}
	store := h.mergeGateStore()
	applies, err := store.FindCompletedAppliesMissingRequest(ctx, h.mergeGateSweepLookback, floor, mergeGateSweepBatchSize)
	if err != nil {
		h.logger.Error("merge gate sweep failed to find completed applies missing a merge gate request; drive-tail gaps stay unbackfilled until the next pass", "error", err)
		return
	}
	for _, apply := range applies {
		recorded, err := store.Record(ctx, &storage.MergeGateRequest{
			ApplyID:         apply.ID,
			ApplyIdentifier: apply.ApplyIdentifier,
			Environment:     apply.Environment,
			DatabaseType:    apply.DatabaseType,
			DatabaseName:    apply.Database,
			Repository:      apply.Repository,
			ChangeKey:       storage.ChangeKeyForPullRequest(apply.PullRequest),
			RequestedBy:     apply.Caller,
		})
		if err != nil {
			// Each apply's backfill is independent; a failed one is retried on
			// the next sweep pass.
			h.logger.Error("merge gate sweep failed to backfill a merge gate request for a completed apply",
				append(apply.LogAttrs(), "error", err)...)
			metrics.RecordMergeGateRecordFailure(ctx, apply.Database, apply.Environment)
			continue
		}
		if !recorded {
			// A drive tail recorded it between the sweep query and this insert.
			h.logger.Debug("merge gate sweep found the merge gate request already recorded",
				apply.LogAttrs()...)
			continue
		}
		h.logger.Info("merge gate sweep backfilled a merge gate request the drive tail did not record",
			apply.LogAttrs()...)
		metrics.RecordMergeGateRecorded(ctx, apply.Database, apply.Environment, metrics.MergeGateSourceSweep)
	}
}

// mergeGateSweepFloorWriteAttempts bounds how often mergeGateSweepFloor
// re-reads the floor after another server changed it between a read and a
// write. Each such change only sets or lowers the floor, so it settles fast.
const mergeGateSweepFloorWriteAttempts = 3

// mergeGateSweepFloor returns the sweep floor: the earliest start time of any
// server that has run the merge gate on this deployment. It stores this
// server's start time when no floor is stored, and lowers a stored floor that
// is later than it. A server whose writes failed at first therefore still gets
// its start time stored once one succeeds, even after a server that started
// later stored its own, so no apply an earlier server completed falls below
// the floor. Using the start time rather than the time of the first successful
// write keeps a failing write from raising the floor past an apply this server
// completed meanwhile.
//
// It is stored to the second, rounded down, so an apply that completed in the
// same second as a server started is still backfilled: being re-planned
// needlessly is the safe side of that boundary.
func (h *Handler) mergeGateSweepFloor(ctx context.Context) (time.Time, error) {
	settings := h.service.Storage().Settings()
	key := storage.MergeGateSweepFloorSettingKey
	candidate := h.mergeGateSweepFloorCandidate
	for attempt := 1; attempt <= mergeGateSweepFloorWriteAttempts; attempt++ {
		existing, err := settings.Get(ctx, key)
		if err != nil {
			return time.Time{}, fmt.Errorf("read merge gate sweep floor setting %q: %w", key, err)
		}
		if existing != nil {
			stored, err := parseMergeGateSweepFloor(existing.Value)
			if err != nil {
				return time.Time{}, err
			}
			if !candidate.Before(stored) {
				return stored, nil
			}
		}

		written, err := settings.CompareAndSet(ctx, key, existing, candidate.Format(time.RFC3339))
		if err != nil {
			return time.Time{}, fmt.Errorf("set merge gate sweep floor setting %q: %w", key, err)
		}
		if !written {
			h.logger.Debug("merge gate sweep floor changed by another server between the read and the write; reading it again",
				"attempt", attempt)
			continue
		}
		if existing == nil {
			h.logger.Info("merge gate sweep floor set; applies that completed before it are never backfilled, so sibling PRs are not re-planned for them",
				"floor", candidate.Format(time.RFC3339))
		} else {
			h.logger.Warn("merge gate sweep floor lowered to this server's earlier start time; the sweep now also backfills applies this server completed before the previous floor",
				"floor", candidate.Format(time.RFC3339), "previous_floor", existing.Value)
		}
		return candidate, nil
	}
	return time.Time{}, fmt.Errorf("merge gate sweep floor setting %q changed under each of %d write attempts", key, mergeGateSweepFloorWriteAttempts)
}

// parseMergeGateSweepFloor reads a stored sweep floor. A value that does not
// parse is an error rather than a missing floor: treating it as missing would
// set a new, later floor and skip applies the old one still covered.
func parseMergeGateSweepFloor(value string) (time.Time, error) {
	floor, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse merge gate sweep floor setting %q value %q: %w", storage.MergeGateSweepFloorSettingKey, value, err)
	}
	return floor, nil
}

// stuckMergeGateReason is the terminal error recorded on a request whose
// driver stopped on its final attempt.
const stuckMergeGateReason = "merge gate request exceeded its attempt cap with an expired lease"

// terminateStuckMergeGateRequests terminalizes requests wedged in processing
// past the attempt cap with an expired lease, so a poison request cannot be
// reclaimed forever. The driver that stopped never finished its fan-out, so
// before a request is terminated every sibling PR stored check for its target
// that does not already reflect it is failed closed (MG-1). A request whose
// siblings could not all be failed closed stays wedged, and the next sweep
// tries again.
func (h *Handler) terminateStuckMergeGateRequests(ctx context.Context) {
	store := h.mergeGateStore()
	stuck, err := store.ListStuckProcessing(ctx)
	if err != nil {
		h.logger.Error("merge gate stuck-processing sweep failed to list wedged requests; they stay wedged until the next pass", "error", err)
		return
	}
	for _, req := range stuck {
		if ctx.Err() != nil {
			return
		}
		if err := h.failClosedStuckMergeGateSiblings(ctx, req); err != nil {
			h.logger.Error("merge gate could not fail every sibling PR stored check closed for a wedged request; the request stays wedged and the next sweep retries",
				"apply_id", req.ApplyIdentifier, "environment", req.Environment,
				"database_type", req.DatabaseType, "database", req.DatabaseName,
				"attempts", req.Attempts, "error", err)
			continue
		}
		terminated, err := store.TerminateStuck(ctx, req.ID, stuckMergeGateReason)
		if err != nil {
			h.logger.Error("merge gate failed to terminate a wedged request after failing its siblings closed; the next sweep retries",
				"apply_id", req.ApplyIdentifier, "environment", req.Environment,
				"database_type", req.DatabaseType, "database", req.DatabaseName, "error", err)
			continue
		}
		if !terminated {
			h.logger.Info("merge gate wedged request was already terminated by another sweep",
				"apply_id", req.ApplyIdentifier, "environment", req.Environment,
				"database_type", req.DatabaseType, "database", req.DatabaseName)
			continue
		}
		metrics.RecordMergeGateEventOutcome(ctx, req.DatabaseName, req.Environment, "failed_terminal")
		h.logger.Error("merge gate terminated a request whose driver stopped on its final attempt; sibling PR stored checks for the target that it had not re-planned are failed closed until those PRs re-plan",
			"apply_id", req.ApplyIdentifier, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName,
			"attempts", req.Attempts)
	}
}

// failClosedStuckMergeGateSiblings fails closed every sibling PR stored check
// for a wedged request's target that the request's fan-out would still have
// re-planned. A failed Check Run update whose catch-up re-plan was queued
// counts as done: the stored check state blocks and the queued delivery
// corrects the Check Run. Any other failure is returned so the request is not
// terminated.
func (h *Handler) failClosedStuckMergeGateSiblings(ctx context.Context, req *storage.MergeGateRequest) error {
	// Pending requests for the target were not coalesced into this one, so it
	// covers only itself.
	req.CoveredThroughID = req.ID
	checks, err := h.listTargetChecks(ctx, req)
	if err != nil {
		return err
	}
	cause := fmt.Errorf("merge gate driver stopped on its final attempt before re-planning this PR")
	var errs []error
	for _, check := range checks {
		if isOriginatingChange(check, req) || plannedThroughCoveredRequests(check, req) {
			continue
		}
		if deferredByEarlierRequest(check, req) {
			raised, err := h.raiseDeferredBlock(ctx, req, check)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if raised {
				h.logger.Debug("merge gate leaving sibling PR deferred while terminating a request: an earlier request blocked it and published the block",
					"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
					"environment", req.Environment, "database_type", req.DatabaseType,
					"database", req.DatabaseName, "check_head_sha", check.HeadSHA)
				continue
			}
		}
		if check.Status == checkStatusInProgress {
			// A started apply owns this row, and its own lifecycle settles it.
			continue
		}
		err := h.failClosedAfterRetriesExhausted(ctx, req, check, cause)
		if err != nil && !errors.Is(err, errCheckRunCatchUpQueued) {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// drainMergeGateRequests claims and drives requests until none remain
// claimable, so a backlog is worked down within a single tick. It stops on the
// first empty claim or claim error — a storage error must not spin a tight
// loop — and on context cancellation.
func (h *Handler) drainMergeGateRequests(ctx context.Context, owner string) {
	for {
		if ctx.Err() != nil {
			return
		}
		if !h.driveNextMergeGate(ctx, owner) {
			return
		}
	}
}

// driveNextMergeGate claims and drives at most one request. It reports
// whether a request was claimed, so the drain loop knows whether to continue.
func (h *Handler) driveNextMergeGate(ctx context.Context, owner string) (claimed bool) {
	store := h.mergeGateStore()
	req, err := store.ClaimNext(ctx, owner, h.mergeGateLeaseDuration)
	if err != nil {
		h.logger.Error("merge gate driver failed to claim a request", "lease_owner", owner, "error", err)
		return false
	}
	if req == nil {
		h.logger.Debug("merge gate driver found no request to claim")
		return false
	}

	h.logger.Info("merge gate driver claimed a request",
		"lease_owner", owner,
		"apply_id", req.ApplyIdentifier,
		"environment", req.Environment,
		"database_type", req.DatabaseType,
		"database", req.DatabaseName,
		"origin_repo", req.Repository,
		"origin_change", req.ChangeKey,
		"requested_by", req.RequestedBy,
		"attempts", req.Attempts)

	h.driveClaimedMergeGate(ctx, store, req)
	return true
}

// driveClaimedMergeGate runs the fan-out → heartbeat → finish lifecycle for
// a freshly claimed request, coalescing pending sibling requests for the same
// target once the fan-out succeeds.
func (h *Handler) driveClaimedMergeGate(ctx context.Context, store storage.MergeGateRequestStore, req *storage.MergeGateRequest) {
	// Capture the pending siblings before the fan-out starts: the fan-out
	// re-plans against the live schema, so it covers every schema change
	// recorded before it began. A request recorded mid-fan-out is not covered
	// and stays pending for the next drain.
	pending, err := store.PendingForTarget(ctx, req)
	if err != nil {
		// Coalescing is an optimization: without the sibling list each pending
		// request runs its own fan-out, which re-plans the same PRs again —
		// wasteful but safe.
		h.logger.Warn("merge gate driver could not list pending sibling requests; siblings will fan out on their own",
			"apply_id", req.ApplyIdentifier, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName, "error", err)
		pending = nil
	}
	siblings := h.coveredMergeGateSiblings(req, pending)
	req.CoveredThroughID = coveredThroughID(req, siblings)

	runCtx, cancelRun := context.WithCancel(ctx)
	stopHeartbeat := h.startMergeGateHeartbeat(runCtx, req, cancelRun)
	fanErr := h.safeFanOutMergeGate(runCtx, req, siblings, req.Attempts >= maxMergeGateAttempts)
	heartbeatErr := stopHeartbeat()
	cancelRun()

	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	if fanErr != nil && ctx.Err() != nil {
		h.releaseInterruptedMergeGate(finishCtx, store, req, fanErr)
		return
	}
	if fanErr != nil {
		retryAfter := (*time.Time)(nil)
		if req.Attempts < maxMergeGateAttempts {
			due := time.Now().Add(mergeGateRetryDelay)
			retryAfter = &due
		} else {
			h.logger.Error("merge gate request exhausted its retry budget and is now terminal; sibling PR stored checks for the target may remain stale until those PRs re-plan",
				"apply_id", req.ApplyIdentifier, "environment", req.Environment,
				"database_type", req.DatabaseType, "database", req.DatabaseName,
				"attempts", req.Attempts, "error", fanErr)
		}
		if err := store.MarkFailed(finishCtx, req.ID, req.LeaseToken, fanErr.Error(), retryAfter); err != nil {
			if errors.Is(err, storage.ErrMergeGateLeaseLost) || errors.Is(err, storage.ErrMergeGateNotFound) {
				h.logger.Warn("merge gate driver lost the request lease before recording failure; another driver owns the request",
					"apply_id", req.ApplyIdentifier, "environment", req.Environment,
					"database_type", req.DatabaseType, "database", req.DatabaseName)
				metrics.RecordMergeGateEventOutcome(finishCtx, req.DatabaseName, req.Environment, "lease_lost")
				return
			}
			h.logger.Error("merge gate driver failed to record the fan-out failure",
				"apply_id", req.ApplyIdentifier, "environment", req.Environment,
				"database_type", req.DatabaseType, "database", req.DatabaseName, "error", err)
			return
		}
		outcome := "failed_terminal"
		if retryAfter != nil {
			outcome = "failed_retrying"
		}
		metrics.RecordMergeGateEventOutcome(finishCtx, req.DatabaseName, req.Environment, outcome)
		h.logger.Warn("merge gate driver recorded a fan-out failure",
			"apply_id", req.ApplyIdentifier, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName,
			"retry", retryAfter != nil, "error", fanErr)
		return
	}
	if heartbeatErr != nil {
		// The fan-out reported success but the lease heartbeat failed, so
		// ownership is uncertain. Do not mark it completed — leave the row
		// processing so lease expiry hands it to another driver. Re-planning
		// the same PRs again is safe.
		h.logger.Warn("merge gate driver skipped completion because the request lease heartbeat failed; leaving the request for reclaim",
			"apply_id", req.ApplyIdentifier, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName, "error", heartbeatErr)
		metrics.RecordMergeGateEventOutcome(finishCtx, req.DatabaseName, req.Environment, "lease_lost")
		return
	}
	if err := store.MarkCompleted(finishCtx, req.ID, req.LeaseToken); err != nil {
		if errors.Is(err, storage.ErrMergeGateLeaseLost) || errors.Is(err, storage.ErrMergeGateNotFound) {
			h.logger.Warn("merge gate driver lost the request lease before recording completion; another driver owns the request",
				"apply_id", req.ApplyIdentifier, "environment", req.Environment,
				"database_type", req.DatabaseType, "database", req.DatabaseName)
			metrics.RecordMergeGateEventOutcome(finishCtx, req.DatabaseName, req.Environment, "lease_lost")
			return
		}
		h.logger.Error("merge gate driver failed to mark the request completed",
			"apply_id", req.ApplyIdentifier, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName, "error", err)
		return
	}
	metrics.RecordMergeGateEventOutcome(finishCtx, req.DatabaseName, req.Environment, "completed")
	h.logger.Info("merge gate driver completed the request",
		"apply_id", req.ApplyIdentifier, "environment", req.Environment,
		"database_type", req.DatabaseType, "database", req.DatabaseName)

	for _, sibling := range siblings {
		coalesced, err := store.CompletePendingCoalesced(finishCtx, sibling.ID)
		if err != nil {
			// Each sibling completes independently; a failed coalesce leaves
			// the sibling pending, so its own fan-out (a redundant but safe
			// re-plan) finishes it.
			h.logger.Warn("merge gate driver failed to coalesce a covered sibling request; it will run its own fan-out",
				"apply_id", req.ApplyIdentifier, "sibling_apply_id", sibling.ApplyIdentifier,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName, "error", err)
			continue
		}
		if !coalesced {
			h.logger.Debug("merge gate sibling request no longer pending; its own lifecycle finishes it",
				"apply_id", req.ApplyIdentifier, "sibling_apply_id", sibling.ApplyIdentifier,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName)
			continue
		}
		h.logger.Info("merge gate driver coalesced a sibling request covered by this fan-out",
			"apply_id", req.ApplyIdentifier, "sibling_apply_id", sibling.ApplyIdentifier,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName)
	}
}

// safeFanOutMergeGate publishes each covered apply's outcome on the PR that
// ran it, then runs the sibling fan-out, with panic recovery: the row stays
// processing until its lease expires and is then claimable again, so a driver
// panic would otherwise crash-loop every replica on the same poison request. A
// recovered panic is a retryable failure, so the attempt cap makes a
// deterministic panic terminal instead. covered lists the pending requests
// this one completes on success, whose originating PRs get no fan-out of their
// own.
func (h *Handler) safeFanOutMergeGate(ctx context.Context, req *storage.MergeGateRequest, covered []*storage.MergeGateRequest, finalAttempt bool) (err error) {
	defer func() {
		if r := recover(); r != nil {
			h.logger.Error("merge gate driver recovered from panic during fan-out",
				"apply_id", req.ApplyIdentifier, "environment", req.Environment,
				"database_type", req.DatabaseType, "database", req.DatabaseName,
				"panic", fmt.Sprintf("%v", r), "stack", string(debug.Stack()))
			err = fmt.Errorf("panic during merge gate fan-out for apply %s: %v", req.ApplyIdentifier, r)
		}
	}()
	var errs []error
	for _, origin := range slices.Concat([]*storage.MergeGateRequest{req}, covered) {
		errs = append(errs, h.publishOriginatingApplyOutcome(ctx, origin))
	}
	errs = append(errs, h.fanOutMergeGate(ctx, req, finalAttempt))
	return errors.Join(errs...)
}

// listTargetChecks reads every stored check row for the request's target,
// one page at a time. A failed page fails the whole read: a fan-out that
// skipped part of the target could leave a stale plan passing.
func (h *Handler) listTargetChecks(ctx context.Context, req *storage.MergeGateRequest) ([]*storage.Check, error) {
	var checks []*storage.Check
	var afterID int64
	for {
		page, err := h.service.Storage().Checks().GetByTarget(ctx, req.Environment, req.DatabaseType, req.DatabaseName, afterID, mergeGateCheckPageSize)
		if err != nil {
			return nil, fmt.Errorf("list stored check state for target %s/%s in %s after id %d for merge gate of apply %s: %w",
				req.DatabaseType, req.DatabaseName, req.Environment, afterID, req.ApplyIdentifier, err)
		}
		checks = append(checks, page...)
		if len(page) < mergeGateCheckPageSize {
			return checks, nil
		}
		afterID = page[len(page)-1].ID
	}
}

// fanOutMergeGate re-plans every sibling PR whose stored check state
// targets the request's (environment, database type, database). A returned
// error means at least one PR was neither refreshed nor safely failed closed,
// so the request must be retried; re-planning already-refreshed PRs on that
// retry is safe.
//
// On the final attempt there is no retry left to re-plan a PR that errored, so
// each such PR's stored check state is failed closed instead, with a storage
// write that needs no GitHub call. Every sibling then either re-plans or fails
// closed, however long GitHub stays unavailable (MG-1).
func (h *Handler) fanOutMergeGate(ctx context.Context, req *storage.MergeGateRequest, finalAttempt bool) error {
	// Aggregate rows never match: their database type and name are the
	// aggregate sentinel, not a real target.
	checks, err := h.listTargetChecks(ctx, req)
	if err != nil {
		return err
	}

	var targets []*storage.Check
	var skipErrs []error
	for _, check := range checks {
		if isOriginatingChange(check, req) {
			// The originating PR ran the apply, so its stored check state
			// records that apply's outcome rather than a plan the schema
			// change made stale. safeFanOutMergeGate publishes that outcome;
			// a re-plan here would race the apply's own result.
			h.logger.Debug("merge gate not re-planning the originating PR",
				"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName)
			continue
		}
		if plannedThroughCoveredRequests(check, req) {
			// A plan that started after every covered apply completed already
			// stored this result, so re-planning would compute the same thing.
			// This also keeps a retry to the siblings that failed.
			h.logger.Info("merge gate skipping sibling PR whose stored plan already reflects the schema change",
				"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName, "planned_through_request_id", check.PlannedThroughRequestID,
				"covered_through_request_id", req.CoveredThroughID)
			metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedCurrent)
			skipErrs = append(skipErrs, h.republishCurrentBlockOnRetry(ctx, req, check, finalAttempt))
			continue
		}
		targets = append(targets, check)
	}
	if len(targets) == 0 {
		h.logger.Info("merge gate found no sibling PR check state for the target",
			"apply_id", req.ApplyIdentifier, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName)
		return errors.Join(skipErrs...)
	}

	// Every sibling is read from GitHub first and kept only when its PR still
	// changes the target, so a PR that leaves the database alone keeps its
	// stored check state as it was (MG-15). A sibling whose stored check state
	// could pass is the one a stale plan can merge through, so those take
	// re-plan slots first, the most recently updated first. A sibling that
	// already blocks takes a slot only when one is left, and is otherwise
	// deferred. A sibling an earlier request deferred already blocks until its
	// PR is re-planned, so it is not read again: it takes a slot only when one
	// is left, and otherwise has its block's position raised with one storage
	// write. A row an in-flight apply owns never takes a slot: it is left to
	// that apply.
	var couldPass, blocking, deferredEarlier, inFlight []*storage.Check
	for _, check := range targets {
		switch {
		case check.Status == checkStatusInProgress:
			inFlight = append(inFlight, check)
		case deferredByEarlierRequest(check, req):
			deferredEarlier = append(deferredEarlier, check)
		case concludedBlocking(check):
			blocking = append(blocking, check)
		default:
			couldPass = append(couldPass, check)
		}
	}
	tips := newDefaultTipMemo()
	gated, triageErr := h.triageMergeGateSiblings(ctx, req, slices.Concat(couldPass, blocking), tips, finalAttempt)
	triaged := make(map[*storage.Check]bool, len(gated))
	for _, check := range gated {
		triaged[check] = true
	}
	gatedCouldPass := slices.DeleteFunc(slices.Clone(couldPass), func(c *storage.Check) bool { return !triaged[c] })
	gatedBlocking := slices.DeleteFunc(slices.Clone(blocking), func(c *storage.Check) bool { return !triaged[c] })
	orderSiblingsByRecentActivity(gatedCouldPass)
	orderSiblingsByRecentActivity(gatedBlocking)
	orderSiblingsByRecentActivity(deferredEarlier)
	ranked := slices.Concat(gatedCouldPass, gatedBlocking, deferredEarlier)
	siblings := slices.Concat(ranked, inFlight)
	replanAllowed := slices.Concat(assignReplanSlots(ranked), make([]bool, len(inFlight)))

	h.logger.Info("merge gate fanning out to sibling PRs whose plans predate the schema change",
		"apply_id", req.ApplyIdentifier, "environment", req.Environment,
		"database_type", req.DatabaseType, "database", req.DatabaseName,
		"requested_by", req.RequestedBy, "sibling_prs", len(targets),
		"could_pass", len(couldPass), "could_pass_changing_target", len(gatedCouldPass),
		"blocking", len(blocking), "blocking_changing_target", len(gatedBlocking),
		"deferred_earlier", len(deferredEarlier), "in_flight", len(inFlight),
		"replan_slots", min(len(ranked), mergeGateReplanCap), "replan_cap", mergeGateReplanCap)

	sem := make(chan struct{}, mergeGatePRConcurrency)
	var wg sync.WaitGroup
	var mu sync.Mutex
	errs := slices.Concat(skipErrs, []error{triageErr})
	for i, check := range siblings {
		allowed := replanAllowed[i]
		if !allowed && deferredByEarlierRequest(check, req) {
			// The row already blocks until its PR is re-planned, and the
			// earlier request published that block. Raising its position
			// keeps a plan that read the live schema before this schema
			// change from replacing the block. A re-run of the check, a push,
			// or a later fan-out with a re-plan slot left over re-plans it.
			kept, err := h.keepDeferredBlock(ctx, req, check, finalAttempt)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if kept {
				continue
			}
		}
		alreadyTriaged := triaged[check]
		wg.Go(func() {
			sem <- struct{}{}
			defer func() { <-sem }()
			err := h.safeRefreshPRPlanForTarget(ctx, req, check, allowed, alreadyTriaged, tips)
			if err != nil && finalAttempt {
				err = h.failClosedOnFinalAttempt(ctx, req, check, err)
			}
			if err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// failClosedOnFinalAttempt fails one sibling closed after its re-plan failed
// on the request's final attempt. It runs on a context detached from the
// drive's, so a final attempt whose lease was lost or whose process is
// shutting down still flips the sibling instead of leaving a stale pass.
//
// A re-plan that stored a blocking result but could not publish it did not
// fail: the row already blocks with the re-plan's own summary, and a fail
// closed write would be refused as older than that plan. Its Check Run is
// published again instead, and the request fails unless that publish lands.
func (h *Handler) failClosedOnFinalAttempt(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, cause error) error {
	if ctx.Err() != nil {
		h.logger.Warn("merge gate final attempt's context ended before the sibling's re-plan finished; settling the sibling's stored check state on a detached context",
			"repo", check.Repository, "pr", check.PullRequest, "check_head_sha", check.HeadSHA,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "apply_id", req.ApplyIdentifier, "error", ctx.Err())
	}
	flipCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mergeGateFinalFlipTimeout)
	defer cancel()
	if unpublished, ok := errors.AsType[*replanUnpublishedError](cause); ok {
		return h.publishStoredSiblingBlock(flipCtx, req, unpublished.check)
	}
	return h.failClosedAfterRetriesExhausted(flipCtx, req, check, cause)
}

// replanUnpublishedError is a sibling re-plan that stored a blocking result
// whose Check Run update failed. check is the row the re-plan stored.
type replanUnpublishedError struct {
	check *storage.Check
	err   error
}

func (e *replanUnpublishedError) Error() string {
	return fmt.Sprintf("re-plan of %s#%d stored a blocking result that its Check Run does not show yet: %v",
		e.check.Repository, e.check.PullRequest, e.err)
}

func (e *replanUnpublishedError) Unwrap() error { return e.err }

// republishCurrentBlockOnRetry publishes again the Check Run of a sibling a
// retry skips as already re-planned, when its stored result blocks. An earlier
// attempt may have stored that result and then failed to publish it and to
// queue the catch-up, which leaves the Check Run passing while the stored
// state blocks (MG-1, MG-10). A first attempt has no earlier attempt to
// repair, and a passing row cannot let a merge through that storage blocks.
func (h *Handler) republishCurrentBlockOnRetry(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, finalAttempt bool) error {
	if req.Attempts <= 1 || !concludedBlocking(check) {
		return nil
	}
	h.logger.Info("merge gate publishing a sibling PR's stored block again on a retry: an earlier attempt may have stored it without updating its Check Run",
		"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
		"check_head_sha", check.HeadSHA, "environment", req.Environment,
		"database_type", req.DatabaseType, "database", req.DatabaseName, "attempt", req.Attempts)
	if finalAttempt {
		publishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mergeGateFinalFlipTimeout)
		defer cancel()
		ctx = publishCtx
	}
	return h.publishStoredSiblingBlock(ctx, req, check)
}

// publishStoredSiblingBlock folds the aggregate Check Run of a sibling whose
// stored check state already blocks, resolving the installation itself. When
// the fold fails it queues a durable re-plan of the head and returns an error,
// so the request is not recorded as completed while the Check Run may still
// show a pass.
func (h *Handler) publishStoredSiblingBlock(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check) error {
	installationID, err := h.resolveRepoWebhookInstallation(ctx, check.Repository)
	if err != nil {
		return fmt.Errorf("stored check state for %s#%d blocks, but its Check Run was not updated and no re-plan could be queued without the installation: %w",
			check.Repository, check.PullRequest, err)
	}
	if err := h.publishFailedClosedCheck(ctx, check, installationID); err != nil {
		return h.queueCheckRunCatchUp(ctx, req, check, installationID, err)
	}
	return nil
}

// safeRefreshPRPlanForTarget runs one sibling PR's re-plan with panic
// recovery. Each re-plan runs on its own goroutine, and a recover only catches
// a panic on the goroutine that deferred it, so the fan-out's own recover
// cannot contain one. A recovered panic is a retryable failure of the request,
// and the attempt cap makes a deterministic panic terminal.
func (h *Handler) safeRefreshPRPlanForTarget(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, replanAllowed, triaged bool, tips *defaultTipMemo) (err error) {
	defer func() {
		if r := recover(); r != nil {
			h.logger.Error("merge gate driver recovered from panic while re-planning a sibling PR",
				"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName, "panic", fmt.Sprintf("%v", r), "stack", string(debug.Stack()))
			err = fmt.Errorf("panic re-planning %s#%d for merge gate of apply %s: %v",
				check.Repository, check.PullRequest, req.ApplyIdentifier, r)
		}
	}()
	return h.refreshPRPlanForTarget(ctx, req, check, replanAllowed, triaged, tips)
}

// refreshPRPlanForTarget re-plans one sibling PR's stored check state against
// the target's live schema. It returns nil when the PR was refreshed or safely
// skipped (closed, in-flight-owned, changing no schema for the target, no
// longer managed, or superseded by a racing write), and nil when a re-plan
// failure was durably failed closed. A
// returned error means the PR was neither refreshed nor failed closed, so the
// request must be retried. It also means a re-plan that stored a blocking
// result could not update the PR's Check Run, which a queued catch-up corrects.
//
// When replanAllowed is false the PR is not re-planned: its stored check state
// is blocked instead (see deferSiblingReplan). When triaged is true, this
// fan-out already read the PR and found that it changes the target, so it is
// not read again before the re-plan.
func (h *Handler) refreshPRPlanForTarget(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, replanAllowed, triaged bool, tips *defaultTipMemo) error {
	repo, pr := check.Repository, check.PullRequest

	if check.Status == checkStatusInProgress {
		// A started apply remains authoritative for its stored check state; a
		// re-plan here would fight the in-flight apply's own lifecycle. The
		// apply's terminal update (or stale-check reconciliation) refreshes it.
		h.logger.Info("merge gate leaving in-flight apply-owned check state untouched",
			"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "check_apply_id", check.ApplyID,
			"check_head_sha", check.HeadSHA)
		metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedInFlight)
		return nil
	}

	prCtx, cancel, client, err := h.bootstrapMergeGateSibling(ctx, req, check)
	defer cancel()
	if err != nil {
		return err
	}

	if !replanAllowed {
		// A PR the gate would not re-plan anyway still gets the words that
		// name its way out: a fork PR from an outside author is re-planned
		// only by someone commenting the plan command (AZ-16). Both blocks keep
		// the sibling from merging, so when the PR cannot be read it gets the
		// plan comment wording, which holds for any PR, rather than retrying
		// the request for wording alone.
		trusted, err := h.siblingAuthorTrusted(prCtx, client, req, check)
		if err != nil {
			h.logger.Warn("merge gate could not read a sibling PR's author past the re-plan cap; blocking it with the plan comment wording, which holds for any PR",
				"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
				"check_head_sha", check.HeadSHA, "environment", req.Environment,
				"database_type", req.DatabaseType, "database", req.DatabaseName, "error", err)
			return h.deferUntrustedForkReplan(prCtx, client, req, check)
		}
		if !trusted {
			return h.deferUntrustedForkReplan(prCtx, client, req, check)
		}
		return h.deferSiblingReplan(prCtx, client, req, check)
	}

	if !triaged {
		gated, err := h.siblingStillGated(prCtx, client, req, check, tips)
		if err != nil {
			return err
		}
		if !gated {
			return nil
		}
	}

	trusted, err := h.siblingAuthorTrusted(prCtx, client, req, check)
	if err != nil {
		return err
	}
	if !trusted {
		return h.deferUntrustedForkReplan(prCtx, client, req, check)
	}

	schemaResult, err := h.createManagedSchemaRequestFromPR(prCtx, client, repo, pr, req.Environment, req.DatabaseName, action.Plan)
	if err != nil {
		if isMergeGateNotManagedError(err) {
			// A determinate answer, not uncertainty: the PR's current head no
			// longer manages this target here, so there is nothing to re-plan.
			h.logger.Info("merge gate skipping PR that no longer manages the target",
				"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName, "reason", err)
			metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedNotManaged)
			return nil
		}
		if ghclient.IsUnavailableError(err) {
			// GitHub being down says nothing about the PR's schema: keep the
			// request retryable so the next attempt re-plans, rather than
			// failing a healthy PR's check closed.
			return fmt.Errorf("discover schema config for merge gate of %s#%d (target %s/%s in %s, apply %s): %w",
				repo, pr, req.DatabaseType, req.DatabaseName, req.Environment, req.ApplyIdentifier, err)
		}
		return h.blockCheckForFailedRefresh(prCtx, client, req, check,
			fmt.Errorf("discover schema config: %w", err))
	}
	if err := h.attachServerEnvironments(schemaResult, req.Environment); err != nil {
		if isMergeGateNotManagedError(err) {
			h.logger.Info("merge gate skipping PR whose target environment is no longer configured",
				"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName, "reason", err)
			metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedNotManaged)
			return nil
		}
		return h.blockCheckForFailedRefresh(prCtx, client, req, check,
			fmt.Errorf("validate schema environments: %w", err))
	}

	planReq := prPlanRequest(repo, pr, req.Environment, schemaResult)

	// The databases sharing this one's schema must agree on who owns each
	// table before it plans, exactly as a PR plan requires.
	if _, err := h.verifySharedSchemaIgnoreLists(prCtx, client, repo, pr, req.Environment, action.Plan, schemaResult, nil); err != nil {
		return h.blockCheckForFailedRefresh(prCtx, client, req, check,
			fmt.Errorf("verify shared schema ignore lists: %w", err))
	}
	planProto, planResp, planOrder, err := h.executePlanProtoWithTransientRetry(prCtx, planReq, repo, pr)
	if err != nil {
		return h.blockCheckForFailedRefresh(prCtx, client, req, check,
			fmt.Errorf("re-plan against changed schema: %w", err))
	}

	// Roll up every deployment's diff against the refreshed plan so drift on a
	// non-primary deployment fails the check closed, exactly as at review time.
	drift, driftPreview := h.reviewTimeDrift(prCtx, planReq, planProto, planResp, repo, pr)
	drift.planOrder = planOrder
	if drift.admissionErr != nil {
		return h.blockCheckForFailedRefresh(prCtx, client, req, check,
			fmt.Errorf("admit re-planned rollout: %w", drift.admissionErr))
	}

	sha, stored, write, err := h.upsertPlanCheckRecord(prCtx, client, repo, pr, schemaResult, planResp, req.Environment, drift, mergeGateNote(req))
	if err != nil {
		if errors.Is(err, errPlanCheckHeadStale) {
			// A racing synchronize replaced the PR head mid-refresh; its own
			// auto-plan against the new head is authoritative.
			h.logger.Info("merge gate superseded by a newer PR head; the newer head's plan is authoritative",
				"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName, "planned_head_sha", schemaResult.HeadSHA)
			metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedSuperseded)
			return nil
		}
		if errors.Is(err, errPRClosed) {
			h.logger.Info("merge gate skipping PR that closed while it was re-planned; its stored checks no longer gate a merge",
				"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName, "planned_head_sha", schemaResult.HeadSHA)
			metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedPRClosed)
			return nil
		}
		return h.blockCheckForFailedRefresh(prCtx, client, req, check,
			fmt.Errorf("store refreshed plan check record: %w", err))
	}
	switch write {
	case planCheckRefusedApplyOwned:
		// An apply claimed the row after the fan-out read it. The apply stays
		// authoritative for its stored check state (MG-5).
		h.logger.Info("merge gate re-plan not stored: an apply started on the PR after the fan-out read its stored check state, and that apply stays authoritative",
			"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "planned_head_sha", schemaResult.HeadSHA)
		metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedInFlight)
		return nil
	case planCheckTargetMissing:
		h.logger.Info("merge gate re-plan not stored: the PR closed and its stored check state was deleted while it was re-planned",
			"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "planned_head_sha", schemaResult.HeadSHA)
		metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedPRClosed)
		return nil
	case planCheckSupersededByNewerPlan:
		h.logger.Info("merge gate re-plan not stored: a plan that started after a newer apply on the target already stored its result",
			"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "planned_head_sha", schemaResult.HeadSHA)
		metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedSuperseded)
		return nil
	}
	publishErr := h.publishReplannedSiblingCheck(prCtx, client, req, repo, pr, sha, stored)
	h.postPlanCommentWhenReplanChanged(prCtx, client, req, schemaResult, planReq, planResp, drift, driftPreview)

	h.logger.Info("merge gate re-planned sibling PR against the changed schema",
		"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr, "head_sha", sha,
		"environment", req.Environment, "database_type", req.DatabaseType,
		"database", req.DatabaseName, "requested_by", req.RequestedBy,
		"has_changes", planResp.HasChanges())
	metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeRefreshed)
	return publishErr
}

// publishReplannedSiblingCheck updates a re-planned sibling PR's aggregate
// Check Run on head sha from the result the re-plan stored. It returns an error
// only when a blocking result could not reach the Check Run, as a
// *replanUnpublishedError.
func (h *Handler) publishReplannedSiblingCheck(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, repo string, pr int, sha string, stored *storage.Check) error {
	if concludedBlocking(stored) {
		// A stored result that blocks must reach the Check Run that branch
		// protection reads: when the fold fails, the Check Run may still show the
		// pass this plan replaced. The queued catch-up corrects it, and a retry
		// that finds the PR already re-planned publishes the stored block again
		// (MG-1, MG-10).
		if err := h.publishSiblingCheckRun(ctx, client, req, stored); err != nil {
			return &replanUnpublishedError{check: stored, err: err}
		}
		return nil
	}
	// A passing result cannot let a merge through that the stored state
	// blocks, so a failed fold is left to the fold's own re-fold timer.
	h.updateAggregateCheck(ctx, client, repo, pr, sha)
	return nil
}

// blockCheckForFailedRefresh fails a sibling PR's stored check state closed
// after its refresh re-plan failed, then updates the PR's aggregate Check Run.
// Returns nil once the block is durable (or a racing write superseded it) and
// an error when the flip itself failed, so the request is retried.
func (h *Handler) blockCheckForFailedRefresh(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, check *storage.Check, cause error) error {
	flipped, err := h.failStoredCheckClosed(ctx, req, check, cause)
	if err != nil {
		return err
	}
	if !flipped {
		return nil
	}
	return h.publishSiblingCheckRun(ctx, client, req, check)
}

// failClosedAfterRetriesExhausted fails a sibling PR's stored check state
// closed when its re-plan errored on the request's final attempt. The flip is
// a storage write, so it lands even while GitHub is unavailable. The Check Run
// update after it needs GitHub. When that update fails, the stored check
// state still blocks, a durable re-plan of the PR head is queued so the Check
// Run catches up once GitHub recovers, and the error fails the request rather
// than recording it as completed.
func (h *Handler) failClosedAfterRetriesExhausted(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, cause error) error {
	check, flipped, err := h.failCurrentHeadClosed(ctx, req, check, fmt.Errorf("retry budget exhausted: %w", cause))
	if err != nil {
		return errors.Join(cause, err)
	}
	if !flipped {
		return nil
	}
	return h.publishStoredSiblingBlock(ctx, req, check)
}

// failCurrentHeadClosed fails a sibling's stored check state closed at the
// head the row holds now, and returns the row it blocked. No retry follows the
// final attempt, so a push that moved the row past the head the fan-out read
// must not end the request with the new head passing on a plan older than this
// schema change. When storage refuses the block for that reason, the row is
// read again and the block is written at its current head. A head that keeps
// moving is bounded by maxFinalFlipHeadReads and returned as an error, which
// leaves the request for the stuck sweep.
func (h *Handler) failCurrentHeadClosed(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, cause error) (*storage.Check, bool, error) {
	for read := 1; ; read++ {
		flipped, err := h.failStoredCheckClosed(ctx, req, check, cause)
		if !errors.Is(err, storage.ErrCheckHeadMovedPastBlock) {
			return check, flipped, err
		}
		if read == maxFinalFlipHeadReads {
			return check, false, fmt.Errorf("fail %s#%d closed for apply %s: the PR head moved on each of %d reads: %w",
				check.Repository, check.PullRequest, req.ApplyIdentifier, read, err)
		}
		current, getErr := h.service.Storage().Checks().Get(ctx, check.Repository, check.PullRequest,
			check.Environment, check.DatabaseType, check.DatabaseName)
		if getErr != nil {
			return check, false, fmt.Errorf("re-read %s#%d to fail its newer head closed for apply %s: %w",
				check.Repository, check.PullRequest, req.ApplyIdentifier, errors.Join(err, getErr))
		}
		if current == nil {
			h.logger.Info("merge gate final attempt found the sibling PR's stored check removed after its head moved; nothing is left to fail closed",
				"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName, "check_head_sha", check.HeadSHA)
			return check, false, nil
		}
		h.logger.Info("merge gate final attempt failing the sibling PR's newer head closed",
			"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "check_head_sha", check.HeadSHA,
			"current_head_sha", current.HeadSHA)
		check = current
	}
}

// publishFailedClosedCheck folds the PR's aggregate Check Run once after a
// fail-closed flip and returns the fold error, so the caller can react to a
// Check Run that still shows the old result.
func (h *Handler) publishFailedClosedCheck(ctx context.Context, check *storage.Check, installationID int64) error {
	prCtx, cancel, client, err := h.commandBootstrap(ctx, check.Repository, installationID)
	defer cancel()
	if err != nil {
		return fmt.Errorf("bootstrap GitHub client for %s#%d: %w", check.Repository, check.PullRequest, err)
	}
	followUp, err := h.updateAggregateCheckOnce(prCtx, client, check.Repository, check.PullRequest, check.HeadSHA)
	h.applyAggregateFoldFollowUp(prCtx, client, check.Repository, check.PullRequest, check.HeadSHA, followUp)
	if err != nil {
		return fmt.Errorf("update aggregate Check Run for %s#%d@%s: %w", check.Repository, check.PullRequest, check.HeadSHA, err)
	}
	return nil
}

// queueCheckRunCatchUp queues a durable pull_request delivery for a sibling
// PR head whose stored check state now blocks but whose Check Run update
// failed. The durable dispatcher re-plans that head through the ordinary
// auto-plan flow under the inbox's retry budget, so the Check Run that branch
// protection reads stops passing once GitHub answers. A delivery that runs out
// of retries is dead-lettered and logged at Error by the dispatcher. It always
// returns an error naming the failed publish, so the merge gate request is not
// recorded as completed.
func (h *Handler) queueCheckRunCatchUp(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, installationID int64, publishErr error) error {
	guid := synthesizedDeliveryGUID(check.Repository, check.PullRequest, check.HeadSHA, mergeGateCatchUpIdentity(req))
	inserted, err := h.enqueueSynthesizedHeadDelivery(ctx, guid, check.Repository, check.PullRequest, check.HeadSHA, installationID, nil)
	if err != nil {
		h.logger.Error("merge gate changed a sibling's stored check state, but its Check Run still shows the old result and no re-plan could be queued; the Check Run stays wrong until the PR is pushed or its SchemaBot check is re-run",
			"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
			"check_head_sha", check.HeadSHA, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName,
			"publish_error", publishErr, "error", err)
		return errors.Join(
			fmt.Errorf("stored check state for %s#%d changed, but its Check Run was not updated: %w", check.Repository, check.PullRequest, publishErr),
			fmt.Errorf("queue re-plan delivery %s: %w", guid, err))
	}
	h.logger.Error("merge gate changed a sibling's stored check state, but its Check Run update failed; a durable re-plan of the PR head is queued to correct the Check Run",
		"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
		"check_head_sha", check.HeadSHA, "environment", req.Environment,
		"database_type", req.DatabaseType, "database", req.DatabaseName,
		"delivery_id", guid, "newly_queued", inserted, "error", publishErr)
	return fmt.Errorf("stored check state for %s#%d changed, but its Check Run was not updated (%w %s): %w",
		check.Repository, check.PullRequest, errCheckRunCatchUpQueued, guid, publishErr)
}

// errCheckRunCatchUpQueued marks a fail-closed sibling whose Check Run update
// failed but whose durable catch-up re-plan was queued.
var errCheckRunCatchUpQueued = errors.New("re-plan delivery queued")

// mergeGateCatchUpIdentity scopes a catch-up delivery's dedup key to the
// merge gate request, so a later apply on the same target queues its own
// delivery instead of colliding with a finished one for the same head.
func mergeGateCatchUpIdentity(req *storage.MergeGateRequest) string {
	return "merge-gate\x00" + req.ApplyIdentifier
}

// failStoredCheckClosed flips a sibling PR's stored check state to blocking:
// the plan on record was computed against a schema that no longer exists, so
// it must not keep passing. The raw cause is logged server-side with full
// identifiers; the stored check carries only the fixed sanitized block
// message. It reports whether the flip landed; false means a racing write
// superseded it.
func (h *Handler) failStoredCheckClosed(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, cause error) (bool, error) {
	h.logger.Error("merge gate re-plan failed; failing the stored check closed",
		"repo", check.Repository, "pr", check.PullRequest, "check_head_sha", check.HeadSHA,
		"environment", req.Environment, "database_type", req.DatabaseType,
		"database", req.DatabaseName, "apply_id", req.ApplyIdentifier,
		"requested_by", req.RequestedBy, "error", cause)

	flipped, err := h.storeMergeGateBlock(ctx, req, check, schemaChangedReplanFailedBlock, fmt.Sprintf(
		"schema for %s in %s changed (apply %s), and re-planning failed. See the server logs",
		req.DatabaseName, req.Environment, req.ApplyIdentifier))
	if err != nil {
		return false, fmt.Errorf("fail stored check closed after re-plan failure: %w", err)
	}
	if flipped {
		metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeBlockedReplan)
	}
	return flipped, nil
}

// deferSiblingReplan blocks a sibling PR's stored check state without
// re-planning it. The fan-out does this for the siblings past the re-plan cap,
// so its GitHub cost does not grow with the number of open PRs on the target.
// Every block it writes is published, because a blocking row in storage does
// not prove the Check Run blocks: an earlier update may have failed. Returns
// nil once the block is durable and published (or a racing write superseded
// it), and an error when the write failed or the Check Run update failed, so
// the request is retried.
func (h *Handler) deferSiblingReplan(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, check *storage.Check) error {
	if deferredByThisRequest(check, req) {
		// An earlier attempt of this request stored the block and failed,
		// possibly before its Check Run update landed. The block and its
		// position already stand, so only the publish is repeated, and the
		// deferral is not counted twice.
		h.logger.Info("merge gate publishing a sibling PR block an earlier attempt of this request stored",
			"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
			"check_head_sha", check.HeadSHA, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName)
		return h.publishSiblingCheckRun(ctx, client, req, check)
	}
	flipped, err := h.storeMergeGateBlock(ctx, req, check, schemaChangedReplanDeferredBlock, fmt.Sprintf(
		"schema for %s in %s changed (apply %s). Re-run this check to re-plan",
		req.DatabaseName, req.Environment, req.ApplyIdentifier))
	if err != nil {
		return fmt.Errorf("defer re-plan past the re-plan cap: %w", err)
	}
	if !flipped {
		return nil
	}
	metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeDeferredReplan)
	h.logger.Info("merge gate blocked a sibling PR's check instead of re-planning it; the check blocks until the PR is re-planned",
		"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
		"check_head_sha", check.HeadSHA, "environment", req.Environment,
		"database_type", req.DatabaseType, "database", req.DatabaseName,
		"conclusion", check.Conclusion, "replan_cap", mergeGateReplanCap)
	return h.publishSiblingCheckRun(ctx, client, req, check)
}

// siblingAuthorTrusted reports whether the merge gate may re-plan a sibling PR
// on its own: SchemaBot plans a PR without being asked only when the
// repository trusts its author (AZ-16). A GitHub failure returns an error and
// never a guess. A caller about to re-plan keeps the request retryable, and a
// caller that blocks either way blocks with wording that holds for any PR.
func (h *Handler) siblingAuthorTrusted(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, check *storage.Check) (bool, error) {
	prInfo, err := client.FetchPullRequest(ctx, check.Repository, check.PullRequest)
	if err != nil {
		return false, fmt.Errorf("read PR author for merge gate of %s#%d (target %s/%s in %s, apply %s): %w",
			check.Repository, check.PullRequest, req.DatabaseType, req.DatabaseName, req.Environment, req.ApplyIdentifier, err)
	}
	if pullRequestFacts(prInfo).FromTrustedSource() {
		return true, nil
	}
	h.logger.Warn("merge gate not re-planning a sibling PR: it comes from a fork whose author is not an owner, member, or collaborator of the repository",
		"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
		"head_sha", prInfo.HeadSHA, "check_head_sha", check.HeadSHA,
		"author", prInfo.User, "author_association", prInfo.AuthorAssociation, "head_repo", prInfo.HeadRepo,
		"environment", req.Environment, "database_type", req.DatabaseType, "database", req.DatabaseName)
	return false, nil
}

// deferUntrustedForkReplan blocks a sibling PR's check in place of the re-plan
// the merge gate does not run for a PR from an untrusted fork author. The
// block stands until a maintainer comments `schemabot plan`.
func (h *Handler) deferUntrustedForkReplan(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, check *storage.Check) error {
	if deferredByThisRequest(check, req) {
		h.logger.Info("merge gate publishing a sibling PR block an earlier attempt of this request stored",
			"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
			"check_head_sha", check.HeadSHA, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName)
		return h.publishSiblingCheckRun(ctx, client, req, check)
	}
	flipped, err := h.storeMergeGateBlock(ctx, req, check, untrustedForkReplanDeferredBlock, fmt.Sprintf(
		"schema for %s in %s changed (apply %s). Comment schemabot plan to re-plan",
		req.DatabaseName, req.Environment, req.ApplyIdentifier))
	if err != nil {
		return fmt.Errorf("defer re-plan of a PR from an untrusted fork author: %w", err)
	}
	if !flipped {
		return nil
	}
	metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeDeferredReplan)
	h.logger.Info("merge gate blocked a sibling PR's check instead of re-planning it; the check blocks until a maintainer comments schemabot plan",
		"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
		"check_head_sha", check.HeadSHA, "environment", req.Environment,
		"database_type", req.DatabaseType, "database", req.DatabaseName,
		"conclusion", check.Conclusion)
	return h.publishSiblingCheckRun(ctx, client, req, check)
}

// publishSiblingCheckRun updates a sibling PR's aggregate Check Run once after
// the merge gate stored a blocking result for it, by blocking it or by
// re-planning it. When the update fails, it queues a durable re-plan of the PR
// head so the Check Run catches up once GitHub answers, and returns an error
// either way, so the request is not recorded as completed while the Check Run
// may still show a pass.
func (h *Handler) publishSiblingCheckRun(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, check *storage.Check) error {
	followUp, err := h.updateAggregateCheckOnce(ctx, client, check.Repository, check.PullRequest, check.HeadSHA)
	h.applyAggregateFoldFollowUp(ctx, client, check.Repository, check.PullRequest, check.HeadSHA, followUp)
	if err == nil {
		return nil
	}
	publishErr := fmt.Errorf("update aggregate Check Run for %s#%d@%s: %w", check.Repository, check.PullRequest, check.HeadSHA, err)
	installationID, err := h.resolveRepoWebhookInstallation(ctx, check.Repository)
	if err != nil {
		h.logger.Error("merge gate changed a sibling's stored check state, but its Check Run still shows the old result and no re-plan could be queued without the installation; the request will be retried",
			"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
			"check_head_sha", check.HeadSHA, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName,
			"publish_error", publishErr, "error", err)
		return errors.Join(publishErr, fmt.Errorf("resolve installation to queue a re-plan of %s#%d: %w", check.Repository, check.PullRequest, err))
	}
	return h.queueCheckRunCatchUp(ctx, req, check, installationID, publishErr)
}

// concludedBlocking reports whether stored check state already concluded with
// a result that blocks the merge. Such a row cannot merge through a stale
// plan, so the fan-out ranks it behind the rows that could.
func concludedBlocking(check *storage.Check) bool {
	if check.Status != checkStatusCompleted {
		return false
	}
	return check.Conclusion == checkConclusionFailure || check.Conclusion == checkConclusionActionRequired
}

// storeMergeGateBlock writes a merge gate block to a sibling PR's stored check
// state, with the block's fixed message and the given change summary. It
// reports whether the block landed; false means a racing write superseded it,
// which it logs and counts.
func (h *Handler) storeMergeGateBlock(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, block checkBlockReason, summary string) (bool, error) {
	blocked := *check
	blocked.Status = checkStatusCompleted
	blocked.Conclusion = checkConclusionActionRequired
	blocked.HasChanges = true
	blocked.BlockingReason = block.blockingReason
	blocked.ErrorMessage = block.message
	blocked.PlannedThroughRequestID = mergeGateBlockPosition(req)
	blocked.ChangeSummary = sanitizeSummaryCell(summary)
	flipped, err := h.service.Storage().Checks().MarkBlockedForFailedRefresh(ctx, &blocked)
	if errors.Is(err, storage.ErrCheckHeadMovedPastBlock) {
		// A push landed after the fan-out read the row, and the new head's
		// plan read the live schema before this schema change. The write
		// fails so the caller reads the new head again: a retry re-plans or
		// blocks it, and a final attempt blocks it.
		h.logger.Info("merge gate re-evaluating: a sibling PR moved to a newer head whose plan predates the schema change",
			"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "check_head_sha", check.HeadSHA,
			"blocking_reason", block.blockingReason, "error", err)
	}
	if err != nil {
		return false, fmt.Errorf("store %s block for %s#%d (target %s/%s in %s, apply %s): %w",
			block.blockingReason, check.Repository, check.PullRequest, req.DatabaseType, req.DatabaseName,
			req.Environment, req.ApplyIdentifier, err)
	}
	if !flipped {
		// A guard refused the write: a racing synchronize re-planned a newer
		// head, an apply in flight owns the row, a settled apply's result
		// already blocks, or a plan that read the schema after the covered
		// applies is already stored. Either way that write is authoritative.
		h.logger.Info("merge gate block superseded by a racing write; the newer stored check state is authoritative",
			"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "check_head_sha", check.HeadSHA,
			"blocking_reason", block.blockingReason)
		metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedSuperseded)
		return false, nil
	}
	return true, nil
}

// mergeGateBlockPosition is the plan position a merge gate block records. The
// block stands for every covered apply, so a plan that started before them
// cannot replace it.
func mergeGateBlockPosition(req *storage.MergeGateRequest) int64 {
	return max(req.ID, req.CoveredThroughID)
}

// raiseDeferredBlock raises the position of a block an earlier request
// deferred to this request's, with one storage write and no GitHub request.
// It reports false when a write replaced the block after the fan-out read the
// row, so the caller blocks the row again in full.
func (h *Handler) raiseDeferredBlock(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check) (bool, error) {
	raised := *check
	raised.PlannedThroughRequestID = mergeGateBlockPosition(req)
	ok, err := h.service.Storage().Checks().RaiseMergeGateBlockPosition(ctx, &raised)
	if err != nil {
		return false, fmt.Errorf("raise deferred block position for %s#%d (target %s/%s in %s, apply %s): %w",
			check.Repository, check.PullRequest, req.DatabaseType, req.DatabaseName,
			req.Environment, req.ApplyIdentifier, err)
	}
	if !ok {
		h.logger.Info("merge gate blocking a deferred sibling PR again: a write replaced its block after the fan-out read it",
			"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "check_head_sha", check.HeadSHA)
	}
	return ok, nil
}

// keepDeferredBlock keeps a block an earlier request deferred in place for
// this request by raising its position. It reports true when the row needs
// nothing more from this fan-out, and false when a write replaced the block
// after the fan-out read the row, so the caller blocks the row again in full.
//
// No attempt follows a final one, so a raise that fails there would leave the
// block at the earlier request's position, where a plan that read the schema
// before this schema change could replace it. A final attempt fails the row
// closed at this request's position instead, on a detached context.
func (h *Handler) keepDeferredBlock(ctx context.Context, req *storage.MergeGateRequest, check *storage.Check, finalAttempt bool) (bool, error) {
	raised, err := h.raiseDeferredBlock(ctx, req, check)
	if err != nil {
		if !finalAttempt {
			return true, err
		}
		h.logger.Warn("merge gate final attempt could not raise a deferred sibling PR's block; failing its stored check state closed at this request's position",
			"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
			"environment", req.Environment, "database_type", req.DatabaseType,
			"database", req.DatabaseName, "check_head_sha", check.HeadSHA, "error", err)
		return true, h.failClosedOnFinalAttempt(ctx, req, check, err)
	}
	if !raised {
		return false, nil
	}
	h.logger.Info("merge gate leaving sibling PR deferred: an earlier fan-out already blocked it and this one has no re-plan slot for it",
		"apply_id", req.ApplyIdentifier, "repo", check.Repository, "pr", check.PullRequest,
		"environment", req.Environment, "database_type", req.DatabaseType,
		"database", req.DatabaseName, "check_head_sha", check.HeadSHA)
	metrics.RecordMergeGatePROutcome(ctx, req.DatabaseName, req.Environment, mergeGateOutcomeSkippedDeferred)
	return true, nil
}

// replanAlreadyDeferred reports whether a fan-out blocked this row instead of
// re-planning it. A plan of the PR clears that block: a re-run of the check, a
// push, or a later fan-out with a re-plan slot left over.
func replanAlreadyDeferred(check *storage.Check) bool {
	return check.BlockingReason == schemaChangedReplanDeferredBlock.blockingReason
}

// deferredByEarlierRequest reports whether an earlier merge gate request
// deferred this row's re-plan. That request published the block or queued a
// catch-up before it completed, so the row needs nothing more until it is
// re-planned. A row this request deferred on an earlier attempt does not
// count: that attempt failed, possibly before its Check Run update landed.
func deferredByEarlierRequest(check *storage.Check, req *storage.MergeGateRequest) bool {
	return replanAlreadyDeferred(check) && check.PlannedThroughRequestID < req.ID
}

// deferredByThisRequest reports whether this request, or a later one, already
// deferred this row's re-plan: an earlier attempt of this request stored the
// block, so its position already covers this request.
func deferredByThisRequest(check *storage.Check, req *storage.MergeGateRequest) bool {
	return replanAlreadyDeferred(check) && check.PlannedThroughRequestID >= req.ID
}

// orderSiblingsByRecentActivity sorts siblings most recently updated first,
// so the re-plan cap goes to the PRs most likely to merge next, where a stale
// plan is most likely to become a bad merge. A push or a plan updates a row,
// and so does the merge gate's own write. Ties go to the newer row. Order never
// skips a sibling: a sibling past the cap is blocked, not left passing.
func orderSiblingsByRecentActivity(checks []*storage.Check) {
	slices.SortStableFunc(checks, func(a, b *storage.Check) int {
		if c := b.UpdatedAt.Compare(a.UpdatedAt); c != 0 {
			return c
		}
		return cmp.Compare(b.ID, a.ID)
	})
}

// assignReplanSlots reports, for each ranked sibling in order, whether it may
// re-plan in full: the first mergeGateReplanCap do, and the rest are blocked.
func assignReplanSlots(checks []*storage.Check) []bool {
	allowed := make([]bool, len(checks))
	for i := range min(len(checks), mergeGateReplanCap) {
		allowed[i] = true
	}
	return allowed
}

// startMergeGateHeartbeat extends the request lease on a fixed cadence
// while the fan-out runs, so a fan-out spanning many PRs is not reclaimed
// mid-flight. On lease loss it cancels the run context so in-flight work
// stops. The returned join function stops the heartbeat and reports the
// heartbeat failure (nil when the lease was held for the whole run).
func (h *Handler) startMergeGateHeartbeat(ctx context.Context, req *storage.MergeGateRequest, cancelRun context.CancelFunc) func() error {
	hbCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	var heartbeatErr error // written once before close(done)
	interval := h.mergeGateLeaseDuration / 3
	if interval <= 0 {
		interval = 10 * time.Second
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				if err := h.mergeGateStore().Heartbeat(hbCtx, req.ID, req.LeaseToken, h.mergeGateLeaseDuration); err != nil {
					if hbCtx.Err() != nil {
						// The heartbeat was stopped intentionally mid-call; the
						// interrupted call is not a lease failure.
						h.logger.Debug("merge gate heartbeat interrupted by intentional stop; not a lease failure",
							"apply_id", req.ApplyIdentifier)
						return
					}
					if errors.Is(err, storage.ErrMergeGateLeaseLost) || errors.Is(err, storage.ErrMergeGateNotFound) {
						// Lease loss and a deleted row are both terminal for this
						// run: the result has nowhere to land, so stop instead of
						// finishing work that cannot be recorded.
						h.logger.Warn("merge gate heartbeat lost the request lease; driver will stop",
							"apply_id", req.ApplyIdentifier, "environment", req.Environment,
							"database_type", req.DatabaseType, "database", req.DatabaseName, "error", err)
						heartbeatErr = err
						cancelRun()
						return
					}
					// A transient store error is not lease loss: the lease is
					// still ours until it expires, so keep working and retry on
					// the next tick.
					h.logger.Warn("merge gate heartbeat failed; will retry",
						"apply_id", req.ApplyIdentifier, "environment", req.Environment,
						"database_type", req.DatabaseType, "database", req.DatabaseName, "error", err)
				}
			}
		}
	}()
	return func() error {
		stop()
		<-done
		return heartbeatErr
	}
}

// isMergeGateNotManagedError reports whether a schema discovery error is a
// determinate "this PR does not manage the target here" answer — safe to skip
// — as opposed to uncertainty (GitHub unavailability, storage failure), which
// must fail closed or retry.
func isMergeGateNotManagedError(err error) bool {
	var dbNotFound *ghclient.DatabaseNotFoundError
	var outsideAllowedDirs *schemaConfigOutsideAllowedDirsError
	var dbNotConfigured *api.DatabaseNotConfiguredError
	var envNotConfigured *environmentNotConfiguredError
	return errors.Is(err, ghclient.ErrNoConfig) ||
		errors.As(err, &dbNotFound) ||
		errors.As(err, &outsideAllowedDirs) ||
		errors.As(err, &dbNotConfigured) ||
		errors.As(err, &envNotConfigured)
}

// coveredMergeGateSiblings returns the pending sibling requests the claimed
// request's fan-out covers. The fan-out re-plans every PR on the target except
// the claimed request's own originating PR. A sibling from a different change
// would re-plan that PR against its schema change, so only a sibling from the
// same change is covered, unless the claimed request has no originating change
// and skips no PR. Uncovered siblings stay pending and run their own fan-out.
func (h *Handler) coveredMergeGateSiblings(req *storage.MergeGateRequest, pending []*storage.MergeGateRequest) []*storage.MergeGateRequest {
	var covered []*storage.MergeGateRequest
	for _, sibling := range pending {
		if !fanOutCoversSibling(req, sibling) {
			h.logger.Info("merge gate sibling request comes from a different change; it keeps its own fan-out so the claimed request's originating PR is re-planned",
				"apply_id", req.ApplyIdentifier, "sibling_apply_id", sibling.ApplyIdentifier,
				"environment", req.Environment, "database_type", req.DatabaseType,
				"database", req.DatabaseName)
			continue
		}
		covered = append(covered, sibling)
	}
	return covered
}

// fanOutCoversSibling reports whether the claimed request's fan-out re-planned
// every PR the sibling's own fan-out would have.
func fanOutCoversSibling(claimed, sibling *storage.MergeGateRequest) bool {
	if claimed.ChangeKey == "" {
		return true
	}
	return sibling.Repository == claimed.Repository && sibling.ChangeKey == claimed.ChangeKey
}

// releaseInterruptedMergeGate hands a request back when the driver stopped
// mid-fan-out, such as on pod shutdown. The interruption says nothing about
// the request, so its attempt is refunded rather than spent on a failure.
func (h *Handler) releaseInterruptedMergeGate(ctx context.Context, store storage.MergeGateRequestStore, req *storage.MergeGateRequest, fanErr error) {
	if err := store.Release(ctx, req.ID, req.LeaseToken); err != nil {
		if errors.Is(err, storage.ErrMergeGateLeaseLost) || errors.Is(err, storage.ErrMergeGateNotFound) {
			h.logger.Warn("merge gate driver lost the request lease before handing back an interrupted fan-out; another driver owns the request",
				"apply_id", req.ApplyIdentifier, "environment", req.Environment,
				"database_type", req.DatabaseType, "database", req.DatabaseName)
			metrics.RecordMergeGateEventOutcome(ctx, req.DatabaseName, req.Environment, "lease_lost")
			return
		}
		h.logger.Error("merge gate driver failed to hand back an interrupted fan-out; the request is reclaimed when its lease expires",
			"apply_id", req.ApplyIdentifier, "environment", req.Environment,
			"database_type", req.DatabaseType, "database", req.DatabaseName, "error", err)
		return
	}
	metrics.RecordMergeGateEventOutcome(ctx, req.DatabaseName, req.Environment, "released")
	h.logger.Info("merge gate driver stopped mid-fan-out and handed the request back with its attempt refunded",
		"apply_id", req.ApplyIdentifier, "environment", req.Environment,
		"database_type", req.DatabaseType, "database", req.DatabaseName, "error", fanErr)
}

// coveredThroughID returns the highest id among the claimed request and the
// pending siblings its fan-out covers.
func coveredThroughID(req *storage.MergeGateRequest, siblings []*storage.MergeGateRequest) int64 {
	through := req.ID
	for _, sibling := range siblings {
		through = max(through, sibling.ID)
	}
	return through
}

// plannedThroughCoveredRequests reports whether a sibling's stored plan
// started after every apply the fan-out covers completed. A row the merge
// gate blocked is never current: its marker stands for the block, not for a
// plan. A retry re-plans a row whose re-plan failed, and publishes again a row
// it deferred, since the failed attempt may not have published it.
//
// A row blocked for a review-time reason is never current either. When a
// re-plan of such a row fails, MarkBlockedForFailedRefresh keeps its reason
// but still raises its marker, so the marker no longer shows how far its plan
// reached.
//
// The comparison uses the claimed request's own id as a floor, so a request
// whose covered id was never set re-plans its siblings instead of skipping
// every one of them.
func plannedThroughCoveredRequests(check *storage.Check, req *storage.MergeGateRequest) bool {
	if slices.Contains(storage.MergeGateBlockingReasons(), check.BlockingReason) {
		return false
	}
	if slices.Contains(storage.ReviewTimeBlockingReasons(), check.BlockingReason) {
		return false
	}
	return check.PlannedThroughRequestID >= max(req.ID, req.CoveredThroughID)
}

// isOriginatingChange reports whether a stored check belongs to the change
// that originated the merge gate request. CLI/gRPC applies carry no
// originating change (empty ChangeKey) and therefore match nothing.
func isOriginatingChange(check *storage.Check, req *storage.MergeGateRequest) bool {
	if req.ChangeKey == "" {
		return false
	}
	return check.Repository == req.Repository &&
		storage.ChangeKeyForPullRequest(check.PullRequest) == req.ChangeKey
}

// mergeGateNote renders the attribution line appended to a refreshed
// check's stored change summary, so the aggregate's Change column says why an
// unchanged PR was re-planned. The requester is named as the person who drove
// the apply, never the machine, as plain text: RequestedBy is
// caller-influenced, so the text is sanitized for markdown-table rendering and
// clamped to the column width.
func mergeGateNote(req *storage.MergeGateRequest) string {
	note := fmt.Sprintf("re-planned: schema for %s in %s changed (apply %s", req.DatabaseName, req.Environment, req.ApplyIdentifier)
	if requester := requesterText(req.RequestedBy); requester != "" {
		note += " by " + requester
	}
	return sanitizeSummaryCell(note + ")")
}

// requesterText names the person behind a stored caller as plain text for a
// table cell, in the same wording as the PR comments
// (templates.CallerAttribution). A backtick in the name is neutralized so it
// cannot open a code span.
func requesterText(storedCaller string) string {
	return templates.CallerAttribution(storedCaller, func(name string) string {
		return strings.ReplaceAll(name, "`", "'")
	})
}

// appendRefreshNote joins a plan's own change summary with the refresh
// attribution note, keeping the combined value within the stored column width.
func appendRefreshNote(changeSummary, note string) string {
	if changeSummary == "" {
		return note
	}
	return sanitizeSummaryCell(changeSummary + " · " + note)
}

func (h *Handler) mergeGateStore() storage.MergeGateRequestStore {
	if h.service == nil || h.service.Storage() == nil {
		return nil
	}
	return h.service.Storage().MergeGateRequests()
}

func mergeGateLeaseOwner() string {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "unknown-host"
	}
	return fmt.Sprintf("%s/%d/merge-gate", hostname, os.Getpid())
}
