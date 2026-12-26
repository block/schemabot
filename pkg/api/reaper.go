package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// The reaper is the operator's cleanup component: it settles rows no driver
// will ever take, so they cannot masquerade as live work. Each kind of row is
// its own independent sweep, and sweeps that want the same cadence share a
// per-tick pass; new cleanup responsibilities belong here.
//
// Every sweep is a maintenance writer rather than a driver: it writes rows it
// holds no lease on, so what keeps it off a driver's rows is reading that
// driver's lease and declining. That is the property to preserve when adding
// one — see the note on lease exclusion below.
//
// The stranded-operation sweep settles apply_operations rows that nothing will
// ever claim.
//
// An operation row is claimed and driven while its parent apply is active. When
// the parent reaches a final verdict, that verdict is recorded on the parent
// alone, so a row still pending underneath it becomes unreachable: no driver
// claims an operation whose parent has settled. The row stays pending forever,
// and pending comes to mean two things at once — queued work, and dead history.
//
//   applies                     apply_operations (apply_id = 7)
//   ┌──────────────────┐        ┌────────────────────────────────┐
//   │ id=7  completed  │        │ id=8  completed                │
//   └──────────────────┘        │ id=9  pending   ← stranded     │
//     the verdict, and          └────────────────────────────────┘
//     only the verdict            nothing will claim id=9 again
//
// A pass mirrors the parent's verdict onto those rows. Which rows qualify, how
// each write is guarded, and why the parent apply row is never touched are the
// storage layer's contract — see storage.ApplyOperationStore.ReapStranded. What
// lives here is the shape of a pass:
//
//   every StrandedReaperInterval
//        │
//        ▼
//   elect one reaper (advisory lock) ─── held elsewhere ──▶ skip the pass
//        │ elected
//        ▼
//   select ≤ strandedReaperBatch rows, oldest first: pending, unleased,
//   and under a parent that settled at least a quiescence window ago
//        │
//        ▼
//   guarded write per row ─── row moved meanwhile ──▶ skip the row
//        │ landed
//        ▼
//   log the settlement + count it by parent_state
//
// Two properties of that shape are worth keeping in mind when changing it.
//
// The cadence is deliberately slow and separate from the driver poll tick. Every
// row a pass can settle has already been idle for the quiescence window, so a
// faster pass has nothing new to discover, and unlike a claim — which reads one
// apply — a pass scans the whole pending set.
//
// The election is an efficiency gate, not a safety one. Every write is already
// guarded and idempotent, so concurrent reapers would be correct; they would just
// each pay the full scan to settle rows the first one already handled.
//
// What keeps a reaper off a driver's rows is the lease, not the election and not
// the quiescence windows. Every sweep takes only rows whose lease is absent or
// stale by the claim path's own reckoning, which is the same test a driver
// applies before taking work from a peer — so the two writer classes exclude each
// other by one mechanism rather than by two that have to be kept in agreement.
// The windows sit on top of that, deciding when a row is worth looking at rather
// than whether it is safe to write.
//
// The retryable-task sweep reaps dead retryable tasks: failed_retryable task
// rows under a settled parent apply. A failed_retryable task promises a retry that
// only the parent's recovery path can dispatch, so once the parent settles the
// promise is dead — and the row poisons every reader that treats
// failed_retryable as "a retry is coming", most critically the control plane's
// remote-progress snapshot, which copies the row verbatim and reads it as a
// permanent retryable pause. Which rows qualify and how each write is guarded is
// the storage layer's contract — see storage.TaskStore.ReapStrandedRetryable.
// The sweep shape is the same as above, with its own election lock and a longer
// parent-quiescence window sized past the retryable-recovery freshness window.
//
// The retryable-expiry pass settles the other direction: the parent apply
// itself, when a failed_retryable apply has spent its retry budget or gone
// stale, together with the operation and task rows underneath it. It is the one
// sweep whose subject is an apply rather than the residue of one, and it runs on
// its own short cadence rather than in the shared pass — see
// RetryableExpiryInterval. Because it writes a whole apply's tree at once it
// cannot decide row by row: it excludes a live driver by taking only applies
// with no operation a driver is part-way through driving, and then takes the
// tree whole. It locks every operation and rechecks leases before writing;
// a fresh retryable lease is protected too. See storage.ApplyStore.ExpireRetryable.
//
// The stranded control-request sweep answers pending stop, start, and cancel
// requests left on a settled apply. A drive answers the requests of the apply it
// settles, but that answer is a write of its own, made after the verdict is
// stored; when it fails, the verdict stands and nothing re-claims a settled apply
// to try again. The sweep reads such requests through
// storage.ControlRequestStore.ListStrandedPending and hands each apply to the
// same settlement the drive would have run, so what the operator reads about
// their command is the same whichever writer answered it. The sweep shape is
// the same as above: its own election lock, the operation sweep's quiescence
// window, and the apply-granular lease gate, so a sibling drive still working
// under a settled fan-out parent keeps the answer for itself.

// StrandedReaperInterval is how often the reaper runs a pass. Override with
// SetStrandedReaperInterval.
const StrandedReaperInterval = 1 * time.Minute

// strandedReaperBatch bounds how many operation rows one pass settles, keeping a
// single pass's work bounded on a large backlog. One instance reaps per pass, so
// this is the fleet-wide drain rate per interval, not a per-driver rate.
const strandedReaperBatch = 200

// RetryableExpiryInterval is how often the expiry pass runs. Override with
// SetRetryableExpiryInterval.
//
// It is far shorter than StrandedReaperInterval because the two passes wait on
// different things. Every row the stranded sweeps can settle has already sat out
// a quiescence window, so a faster pass finds nothing new. Expiry's budget arm
// has no such window: an apply qualifies the moment its last redispatch consumes
// the budget, and until it settles it holds the one-active-apply guard against
// every new apply for that database. A pass that costs one elected scan is worth
// running at the cadence a driver notices.
const RetryableExpiryInterval = OperatorPollInterval

// endedOperationBatch bounds how many applies one pass of each ended-operation
// sweep stops or settles, for the same reason as retryableExpiryBatch.
const endedOperationBatch = 200

// endedOperationStoppableDatabaseTypes are the database types whose stop
// pauses the work, so stopping the operations held behind an ended one saves
// what they copied. On a type whose stop ends the change, the stop would throw
// that work away, so those applies are left to wait out the cutover timeout.
// A type missing from this list is never stopped, which is the safe direction.
var endedOperationStoppableDatabaseTypes = func() []string {
	var types []string
	for _, databaseType := range []string{
		storage.DatabaseTypeMySQL, storage.DatabaseTypeStrata,
		storage.DatabaseTypePostgres, storage.DatabaseTypeVitess,
	} {
		if !tern.StopTerminatesChange(databaseType) {
			types = append(types, databaseType)
		}
	}
	return types
}()

// retryableExpiryBatch bounds how many applies one expiry pass settles. Sized
// like strandedReaperBatch and for the same reason: one instance expires per
// pass, so this is the fleet-wide drain rate per interval.
const retryableExpiryBatch = 200

// SetStrandedReaperInterval sets how often the stranded sweeps run. Call before
// StartOperator so the reaper creates its ticker with the intended interval.
func (s *Service) SetStrandedReaperInterval(interval time.Duration) error {
	return s.setReaperInterval(interval, "stranded reaper", &s.strandedReaperEvery)
}

// SetRetryableExpiryInterval sets how often the expiry pass runs. Call before
// StartOperator so the reaper creates its ticker with the intended interval.
func (s *Service) SetRetryableExpiryInterval(interval time.Duration) error {
	return s.setReaperInterval(interval, "retryable expiry", &s.retryableExpiryEvery)
}

func (s *Service) setReaperInterval(interval time.Duration, name string, into *time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("%s interval must be positive", name)
	}
	s.operatorMu.Lock()
	defer s.operatorMu.Unlock()
	if s.stopRecovery != nil {
		return fmt.Errorf("operator already running")
	}
	*into = interval
	return nil
}

// reaperLoop runs one named pass on every tick until the operator stops. It
// shares the driver lifecycle rather than having its own: the rows these passes
// settle are the residue of driving applies, so a process that does not run the
// operator has nothing to reap.
//
// Each cadence gets its own loop rather than a shared ticker that skips passes,
// so the slow sweeps are not woken on every fast tick only to decide they have
// nothing to do.
func (s *Service) reaperLoop(ctx context.Context, stop <-chan struct{}, interval time.Duration, name string, pass func(context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	if claimGateClosed(stop) {
		s.logger.Debug("operator: reaper stopping before its first pass", "pass", name)
		return
	}
	pass(ctx)

	for {
		select {
		case <-stop:
			s.logger.Debug("operator: reaper stopping", "pass", name)
			return
		case <-ctx.Done():
			s.logger.Debug("operator: reaper stopping", "pass", name, "error", ctx.Err())
			return
		case <-ticker.C:
			if claimGateClosed(stop) {
				s.logger.Debug("operator: reaper stopping instead of a polled pass", "pass", name)
				return
			}
			pass(ctx)
		}
	}
}

// runStrandedReaperPass runs one pass over the four kinds of dead row. It is
// best-effort maintenance: a storage error is logged and recorded, and the next
// pass retries. Losing the election is the expected outcome on every instance
// but one, so it is not an error.
//
// The sweeps run concurrently. They share nothing — separate election locks,
// separate connections, no row in common — and none may wait behind another: the
// retryable-task sweep is what frees a remote drive waiting out a dead pause, so
// a slow scan of the pending-operation set must not defer it to the next tick. A
// failure in one likewise cannot starve the others.
func (s *Service) runStrandedReaperPass(ctx context.Context) {
	var sweeps sync.WaitGroup
	sweeps.Go(func() { s.reapStrandedOperations(ctx) })
	sweeps.Go(func() { s.reapStrandedRetryableTasks(ctx) })
	sweeps.Go(func() { s.reapStrandedActiveTasks(ctx) })
	sweeps.Go(func() { s.reapStrandedControlRequests(ctx) })
	sweeps.Wait()
}

// reapSweep identifies one of the reaper's sweeps to the outcome handling they
// share: the sentinel its election returns when another instance holds the
// lock, the phrase naming what it settles, and the claim-failure reason a
// storage error ticks.
type reapSweep struct {
	busy          error
	subject       string
	failureReason string
}

var (
	strandedOperationSweep = reapSweep{
		busy:          storage.ErrStrandedReaperBusy,
		subject:       "stranded apply operations",
		failureReason: "stranded_reaper_error",
	}
	strandedRetryableTaskSweep = reapSweep{
		busy:          storage.ErrStrandedTaskReaperBusy,
		subject:       "stranded retryable tasks",
		failureReason: "stranded_task_reaper_error",
	}
	strandedActiveTaskSweep = reapSweep{
		busy:          storage.ErrStrandedActiveTaskReaperBusy,
		subject:       "stranded active tasks",
		failureReason: "stranded_active_task_reaper_error",
	}
	strandedControlRequestSweep = reapSweep{
		busy:          storage.ErrStrandedControlRequestReaperBusy,
		subject:       "stranded control requests",
		failureReason: "stranded_control_request_reaper_error",
	}
	retryableExpirySweep = reapSweep{
		busy:          storage.ErrRetryableExpiryBusy,
		subject:       "expired retryable applies",
		failureReason: "expire_retryable_error",
	}
	degradedRetryExpirySweep = reapSweep{
		busy:          storage.ErrRetryableExpiryBusy,
		subject:       "expired retryable operations under degraded rollouts",
		failureReason: "expire_degraded_retry_error",
	}
	endedOperationStopSweep = reapSweep{
		busy:          storage.ErrEndedOperationStopBusy,
		subject:       "applies held by an ended operation",
		failureReason: "ended_operation_stop_error",
	}
	endedOperationSettleSweep = reapSweep{
		busy:          storage.ErrEndedOperationSettleBusy,
		subject:       "applies stopped for an ended operation",
		failureReason: "ended_operation_settle_error",
	}
)

// recordSweepOutcome handles how a sweep ended, after its settlements have
// already been reported. The three endings stay apart because only the last is
// a fault: an unelected pass is the expected outcome on every instance but one,
// and a pass cut short by shutdown is a routine deploy, so neither may tick the
// claim-failure counter operators alert on.
func (s *Service) recordSweepOutcome(ctx context.Context, sweep reapSweep, reaped int, err error) {
	if errors.Is(err, sweep.busy) {
		s.logger.Debug("operator: another instance is reaping " + sweep.subject + "; skipping this pass")
		return
	}
	if ctx.Err() != nil {
		s.logger.Debug("operator: reaper sweep interrupted by shutdown",
			"sweep", sweep.subject, "reaped_before_shutdown", reaped, "error", err)
		return
	}
	if err != nil {
		s.logger.Error("operator: failed to reap "+sweep.subject,
			"reaped_before_failure", reaped, "error", err)
		metrics.RecordOperatorClaimFailure(ctx, sweep.failureReason)
	}
}

// runRetryableExpiryPass settles failed_retryable applies that have exhausted
// their retry budget or freshness window, along with the task and operation rows
// underneath them, and publishes each one's terminal summary to its PR. It is
// best-effort maintenance on the same terms as the stranded sweeps: a storage
// error is logged and recorded, and the next pass retries.
//
// It is a pass of its own rather than a fourth sweep in runStrandedReaperPass
// because it wants a much shorter interval than the stranded sweeps do; see
// RetryableExpiryInterval.
func (s *Service) runRetryableExpiryPass(ctx context.Context) {
	expired, err := s.storage.Applies().ExpireRetryable(ctx, endedOperationStoppableDatabaseTypes, retryableExpiryBatch)

	// A pass settles its whole batch in one transaction, so this is all of what
	// it expired or none of it — an error means nothing committed and there is
	// nothing here to report. Each apply still gets its own line and its own
	// durable log entry, because "why did this apply stop retrying" is asked one
	// apply at a time.
	for _, expiration := range expired {
		apply := expiration.Apply
		s.logger.Error("operator: retryable apply expired",
			append(apply.LogAttrs(),
				"attempt", apply.Attempt,
				"reason", expiration.Reason)...)
		metrics.RecordOperatorResumeFailure(ctx, apply.Database, apply.Deployment, apply.Environment, string(expiration.Reason))
		s.logApplyExpiration(ctx, apply, expiration.Reason)
		// No drive holds an expired apply, so no drive runs the release a
		// failed drive runs. It runs before the summary so the summary reads
		// what the release did.
		s.releaseExpiredApplyArtifacts(ctx, apply)
		// Expiry is the transition that makes the apply terminal and no driver
		// holds it, so this pass is the one that publishes the outcome to the
		// PR and completes its Check Run. The log entry is appended first so
		// the summary's failure details include why recovery stopped.
		s.publishTerminalSummary(ctx, apply, "publisher", "retryable_expiry", "expiry_reason", string(expiration.Reason))
	}

	s.recordSweepOutcome(ctx, retryableExpirySweep, len(expired), err)

	s.expireDegradedRetries(ctx)
}

// releaseExpiredApplyArtifacts reclaims what an expired apply left on its
// targets, such as a helper constraint a retryable failure kept for the resume
// that never came. Each operation is released on the client for its own
// deployment, as the artifact release retry does, so a deployment's helper is
// dropped on that deployment's target. An apply with no operations is
// released on its own deployment. A failure is logged and leaves the apply's
// expiry as it was.
func (s *Service) releaseExpiredApplyArtifacts(ctx context.Context, apply *storage.Apply) {
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		s.logger.Error("operator: cannot list an expired apply's operations to release their artifacts; whatever the apply left on its targets stays there",
			append(apply.LogAttrs(), "error", err)...)
		return
	}
	if len(ops) == 0 {
		s.releaseExpiredOperationArtifacts(ctx, apply, apply.Deployment, 0)
		return
	}
	for _, op := range ops {
		s.releaseExpiredOperationArtifacts(ctx, apply, op.Deployment, op.ID)
	}
}

// releaseExpiredOperationArtifacts reclaims what one operation of an expired
// apply left on deployment's target. Only a client that executes against the
// target can: with a remote data plane, that plane settles its own apply and
// releases there.
func (s *Service) releaseExpiredOperationArtifacts(ctx context.Context, apply *storage.Apply, deployment string, operationID int64) {
	attrs := append(apply.LogAttrs(), "apply_operation_id", operationID, "operation_deployment", deployment)
	client, err := s.TernClient(deployment, apply.Environment)
	if err != nil {
		s.logger.Warn("operator: cannot resolve the client to release an expired apply's artifacts; whatever the apply left on the target stays there",
			append(attrs, "error", err)...)
		return
	}
	releaser, ok := client.(tern.ExpiredApplyReleaser)
	if !ok {
		s.logger.Debug("operator: the expired apply's client does not execute against the target; its plane releases the artifacts", attrs...)
		return
	}
	if err := releaser.ReleaseExpiredOperationArtifacts(ctx, apply, operationID); err != nil {
		s.logger.Error("operator: cannot release an expired apply's artifacts; whatever the apply left on the target stays there",
			append(attrs, "error", err)...)
	}
}

// expireDegradedRetries settles the paused retry under a running_degraded
// rollout once the rollout's retry budget or freshness window is spent. The
// rollout itself stays as it is: it is a parent whose other deployments may
// still be working, and the rollout projection derives its verdict and
// publishes the terminal summary once its last row settles, as it would had a
// drive settled that row. So unlike an expired apply, an expired operation
// gets its log line, its metric, its durable apply log entry, and the release
// of what it left on its own deployment's target here, and nothing else. No
// pass selects the row again once it settles, so the release runs now or not
// at all.
func (s *Service) expireDegradedRetries(ctx context.Context) {
	expired, err := s.storage.Applies().ExpireRetryableOperations(ctx, retryableExpiryBatch)

	for _, expiration := range expired {
		apply, op := expiration.Apply, expiration.Operation
		s.logger.Error("operator: retryable operation expired under degraded rollout",
			append(apply.LogAttrs(),
				"apply_operation_id", op.ID,
				"operation_deployment", op.Deployment,
				"attempt", apply.Attempt,
				"reason", expiration.Reason)...)
		metrics.RecordOperatorResumeFailure(ctx, apply.Database, op.Deployment, apply.Environment, string(expiration.Reason))
		s.logOperationExpiration(ctx, apply, op, expiration.Reason)
		s.releaseExpiredOperationArtifacts(ctx, apply, op.Deployment, op.ID)
	}

	s.recordSweepOutcome(ctx, degradedRetryExpirySweep, len(expired), err)
}

// logOperationExpiration appends a durable apply log entry recording that
// operator recovery gave up on one deployment of a rollout. The entry carries
// no state transition because the apply does not transition here; the rollout
// settles once its remaining deployments do. Best-effort on the same terms as
// logApplyExpiration.
func (s *Service) logOperationExpiration(ctx context.Context, apply *storage.Apply, op *storage.ApplyOperation, reason storage.RetryableExpirationReason) {
	s.appendApplyLog(ctx, s.logger, &storage.ApplyLog{
		ApplyID:   apply.ID,
		Level:     storage.LogLevelError,
		EventType: storage.LogEventError,
		Source:    storage.LogSourceSchemaBot,
		Message: fmt.Sprintf("Operator recovery gave up on deployment %s after %d of %d attempts (%s). It will not be retried automatically, and the rollout settles once its remaining deployments do",
			op.Deployment, apply.Attempt, storage.MaxRecoveryAttempts, reason),
		CreatedAt: s.clock.Now(),
	}, "why recovery stopped", append(apply.LogAttrs(), "operation_deployment", op.Deployment)...)
}

// runEndedOperationPass ends applies that deferred their cutover and had an
// operation end before it. Such an apply can never run its cutover for every
// operation, and its other operations would otherwise wait at the cutover until
// the wait timed out, holding the target the whole time. The pass works in two
// steps, across passes. It first records a stop on the apply as SchemaBot, and
// the drives holding its operations carry the stop out on whichever plane runs
// them, saving each operation's work. Once nothing is driven any more, it
// settles the apply failed. Settling runs first in a pass, so an apply stopped
// on one pass settles on a later one, after its drives have let go.
//
// It runs on the expiry cadence for the same reason expiry does: until the
// apply settles, it holds its target against every new apply.
func (s *Service) runEndedOperationPass(ctx context.Context) {
	s.settleAppliesStoppedForEndedOperation(ctx)
	s.stopAppliesHeldByEndedOperation(ctx)
}

// stopAppliesHeldByEndedOperation records SchemaBot's stop on each apply whose
// deferred cutover an ended operation has made impossible. Each apply is its
// own outcome: one that fails to stop is logged and offered again next pass,
// and the rest are still stopped.
func (s *Service) stopAppliesHeldByEndedOperation(ctx context.Context) {
	held, err := s.storage.Applies().ListAppliesHeldByEndedOperation(ctx, endedOperationStoppableDatabaseTypes, endedOperationBatch)
	for _, h := range held {
		s.stopApplyHeldByEndedOperation(ctx, h)
	}
	s.recordSweepOutcome(ctx, endedOperationStopSweep, len(held), err)
}

func (s *Service) stopApplyHeldByEndedOperation(ctx context.Context, held *storage.EndedOperationApply) {
	apply, ended := held.Apply, held.EndedOperation
	endedName, err := s.operationDisplayName(ctx, ended)
	if err != nil {
		s.logger.Warn("operator: could not name the ended operation for the stop log; naming it by deployment",
			append(apply.LogAttrs(), "ended_operation_id", ended.ID, "error", err)...)
		endedName = ended.Deployment
	}
	attrs := append(apply.LogAttrs(),
		"ended_operation_id", ended.ID,
		"ended_operation", endedName,
		"ended_operation_state", ended.State)
	resp, responseStatus, err := s.queueStopForApplyOwner(ctx, apply, storage.EndedOperationStopCaller, time.Time{})
	if err != nil {
		s.logger.Error("operator: failed to stop an apply whose deferred cutover can no longer run; the next pass retries",
			append(attrs, "error", err)...)
		return
	}
	if !resp.Accepted {
		s.logger.Error("operator: stop of an apply whose deferred cutover can no longer run was not accepted; the next pass retries",
			append(attrs, "error_message", resp.ErrorMessage, "response_status", responseStatus)...)
		return
	}
	if responseStatus == stopResponseStatusAlreadyRequested {
		s.logger.Info("operator: an apply whose deferred cutover can no longer run already has a stop pending; leaving the apply to that stop",
			append(attrs, "response_status", responseStatus)...)
		return
	}
	s.logger.Info("operator: stopping an apply whose deferred cutover can no longer run because an operation ended before it",
		append(attrs, "response_status", responseStatus)...)
	s.logControlOperationForApply(ctx, apply, storage.EndedOperationStopCaller, storage.LogEventStopRequested,
		fmt.Sprintf("%s ended before the cutover, so the cutover cannot run for every operation. A stop is queued for the others, and each keeps its work when it stops", endedName))
	s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
}

// settleAppliesStoppedForEndedOperation settles failed each apply SchemaBot
// stopped for an ended operation, once nothing drives it, then answers the
// stop and any cutover an operator asked for, and publishes the apply's
// terminal summary.
func (s *Service) settleAppliesStoppedForEndedOperation(ctx context.Context) {
	settled, err := s.storage.Applies().SettleAppliesStoppedForEndedOperation(ctx, endedOperationBatch)

	// A pass settles its whole batch in one transaction, so this is all of what
	// it settled or none of it.
	for _, h := range settled {
		s.reportApplySettledForEndedOperation(ctx, h)
	}
	s.recordSweepOutcome(ctx, endedOperationSettleSweep, len(settled), err)
}

func (s *Service) reportApplySettledForEndedOperation(ctx context.Context, settled *storage.EndedOperationApply) {
	apply, ended := settled.Apply, settled.EndedOperation
	endedName, err := s.operationDisplayName(ctx, ended)
	if err != nil {
		s.logger.Warn("operator: could not name the ended operation for the settle log; naming it by deployment",
			append(apply.LogAttrs(), "ended_operation_id", ended.ID, "error", err)...)
		endedName = ended.Deployment
	}
	attrs := append(apply.LogAttrs(),
		"ended_operation_id", ended.ID,
		"ended_operation", endedName)
	s.logger.Error("operator: apply failed because an operation ended before its deferred cutover; the other operations were stopped with their work saved",
		append(attrs, "settled_from", settled.SettledFrom)...)
	adjustActiveAppliesForProjectedTransition(ctx, apply, settled.SettledFrom, apply.State)
	s.appendApplyLog(ctx, s.logger, &storage.ApplyLog{
		ApplyID:   apply.ID,
		Level:     storage.LogLevelError,
		EventType: storage.LogEventError,
		Source:    storage.LogSourceSchemaBot,
		Message: fmt.Sprintf("The apply failed: %s ended before the cutover. The other operations were stopped and their work is saved. Applying the change again resumes it",
			endedName),
		NewState:  state.Apply.Failed,
		CreatedAt: s.clock.Now(),
	}, "why the apply failed", apply.LogAttrs()...)

	// The apply is terminal now, so the requests on it are answered the way
	// every other path answers them on a terminal apply: the cutover first, so
	// the stop that kept it from running is still pending while it settles
	// (CO-4). A failed answer leaves the request pending for the stranded
	// control request sweep.
	if err := s.settleCutoverSupersededByStop(ctx, apply); err != nil {
		s.logger.Warn("operator: failed to answer the pending cutover of an apply stopped for an ended operation; the stranded control request sweep answers it",
			append(attrs, "error", err)...)
	} else if err := s.storage.ControlRequests().CompletePending(ctx, apply.ID, storage.ControlOperationStop); err != nil {
		s.logger.Warn("operator: failed to complete SchemaBot's stop of an apply stopped for an ended operation; the stranded control request sweep answers it",
			append(attrs, "error", err)...)
	}

	// No driver holds the apply, so this pass is the one that publishes the
	// outcome to the PR and completes its Check Run.
	s.publishTerminalSummary(ctx, apply, "publisher", "ended_operation_settle", "ended_operation_id", ended.ID)
}

// operationDisplayName names an operation the way the PR comment labels it.
func (s *Service) operationDisplayName(ctx context.Context, op *storage.ApplyOperation) (string, error) {
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, op.ApplyID)
	if err != nil {
		return "", fmt.Errorf("list operations of apply %d to name operation %d: %w", op.ApplyID, op.ID, err)
	}
	return memberDisplayName(ops, memberDisplayNames(ops), op), nil
}

// logApplyExpiration appends a durable apply log entry recording that operator
// recovery gave up on the apply. Expiry is what makes a retryable failure
// permanent, so without it the apply log ends on the last paused attempt and an
// operator reading the CLI or the PR summary sees the apply reach a terminal
// state with nothing stating why. Best-effort: a failed append must not stop the
// pass from expiring the remaining applies.
func (s *Service) logApplyExpiration(ctx context.Context, apply *storage.Apply, reason storage.RetryableExpirationReason) {
	s.appendApplyLog(ctx, s.logger, &storage.ApplyLog{
		ApplyID:   apply.ID,
		Level:     storage.LogLevelError,
		EventType: storage.LogEventError,
		Source:    storage.LogSourceSchemaBot,
		Message: fmt.Sprintf("Operator recovery gave up on the apply after %d of %d attempts (%s). It will not be retried automatically",
			apply.Attempt, storage.MaxRecoveryAttempts, reason),
		OldState:  state.Apply.FailedRetryable,
		NewState:  state.Apply.Failed,
		CreatedAt: s.clock.Now(),
	}, "why recovery stopped", apply.LogAttrs()...)
}

// reapStrandedOperations settles pending operation rows under settled parent
// applies, mirroring the parent's outcome onto them.
func (s *Service) reapStrandedOperations(ctx context.Context) {
	reaped, err := s.storage.ApplyOperations().ReapStranded(ctx, strandedReaperBatch)

	// Report what landed before handling the error. A failed pass still returns
	// the rows it settled before failing, and those writes are committed — an
	// operator asking who changed a settled apply's rows must find them.
	for _, settled := range reaped {
		parent, op := settled.Parent, settled.Operation
		s.logger.Info("operator: reaped a stranded apply operation to its parent apply's recorded outcome",
			append(parent.LogAttrs(),
				"apply_operation_id", op.ID,
				"operation_deployment", op.Deployment)...)
		metrics.RecordOperatorStrandedOperationReaped(ctx, parent.Database, op.Deployment, parent.Environment, parent.State)
	}

	s.recordSweepOutcome(ctx, strandedOperationSweep, len(reaped), err)
}

// reapStrandedRetryableTasks hardens failed_retryable task rows under settled
// parent applies to failed, retiring retry promises nothing will ever dispatch.
// Settlements are logged, not counted: the rows are the rare residue of a
// partial failure write, so a rate would read zero for weeks — a log-based
// monitor can count the line below if that day arrives.
func (s *Service) reapStrandedRetryableTasks(ctx context.Context) {
	reaped, err := s.storage.Tasks().ReapStrandedRetryable(ctx, strandedReaperBatch)

	// Report what landed before handling the error. A failed pass still returns
	// the rows it settled before failing, and those writes are committed — an
	// operator asking who changed a settled apply's task rows must find them.
	for _, settled := range reaped {
		parent, task := settled.Parent, settled.Task
		// task_state, not the parent's state: the line's own subject is the task
		// it hardened, while parent.LogAttrs() carries the settled verdict the
		// retry promise died under — which is as often completed or cancelled as
		// failed. A monitor keyed on the outcome needs the task's.
		s.logger.Info("operator: reaped a stranded retryable task to failed; its settled parent apply will never dispatch the retry",
			append(parent.LogAttrs(),
				"task_id", task.TaskIdentifier,
				"table", task.TableName,
				"task_state", task.State,
				"task_error", task.ErrorMessage)...)
	}

	s.recordSweepOutcome(ctx, strandedRetryableTaskSweep, len(reaped), err)
}

// reapStrandedActiveTasks settles task rows left in an active state under a
// settled, quiescent parent apply, mirroring the parent's outcome onto them.
// These are the rows that make a completed apply render a table still copying:
// their driver recorded the verdict on the parent and exited without closing
// them. Only a lease-class writer can correct them — a reader cannot, because
// correcting them is a write, and because a reader cannot tell a stranded row
// from a sibling still copying under an apply that a failed task already
// settled. The operation lease is what tells those apart.
//
// Settlements are logged, not counted, for the same reason as the retryable
// sweep's: they are the rare residue of a driver that stopped mid-write, so a
// rate would read zero for weeks.
func (s *Service) reapStrandedActiveTasks(ctx context.Context) {
	reaped, err := s.storage.Tasks().ReapStrandedActive(ctx, strandedReaperBatch)

	// Report what landed before handling the error. A failed pass still returns
	// the rows it settled before failing, and those writes are committed — an
	// operator asking who changed a settled apply's task rows must find them.
	for _, settled := range reaped {
		parent, task := settled.Parent, settled.Task
		s.logger.Info("operator: reaped a stranded active task to its parent apply's recorded outcome",
			append(parent.LogAttrs(),
				"task_id", task.TaskIdentifier,
				"table", task.TableName,
				"task_state", task.State)...)
	}

	s.recordSweepOutcome(ctx, strandedActiveTaskSweep, len(reaped), err)
}

// reaperLogger is the identity the reaper settles under, in place of a driver
// id, so a settlement line names which writer answered.
func (s *Service) reaperLogger() *slog.Logger {
	return s.logger.With("reaper", "stranded_control_requests")
}

// reapStrandedControlRequests answers pending control requests left on settled
// applies, running the same post-drive settlement a drive would have run.
//
// The storage read lists requests, but the settlement runs per apply: it reloads
// the apply and reads the pending requests itself, deciding each one's outcome
// from the stored state, so the sweep only has to name which applies to visit.
// Settlements are logged by the settlement itself and not counted here: they
// are the rare residue of a storage failure that outlived a drive, so a rate
// would read zero for weeks.
//
// Each apply is settled by its own committed writes, so a failure part-way
// through leaves the earlier settlements in place and surfaces the error for
// the next pass to retry the rest.
func (s *Service) reapStrandedControlRequests(ctx context.Context) {
	requests := s.storage.ControlRequests()
	if requests == nil {
		s.recordSweepOutcome(ctx, strandedControlRequestSweep, 0,
			fmt.Errorf("list stranded control requests: control request store is not available"))
		return
	}
	stranded, err := requests.ListStrandedPending(ctx, strandedReaperBatch)
	if err != nil {
		s.recordSweepOutcome(ctx, strandedControlRequestSweep, 0, err)
		return
	}
	settled, err := s.settleStrandedControlRequests(ctx, stranded)
	s.recordSweepOutcome(ctx, strandedControlRequestSweep, settled, err)
}

// settleStrandedControlRequests runs the post-drive settlement once per
// distinct apply among the listed requests, in listing order, and reports how
// many applies it settled before the first failure.
func (s *Service) settleStrandedControlRequests(ctx context.Context, stranded []*storage.StrandedControlRequest) (int, error) {
	logger := s.reaperLogger()
	visited := make(map[int64]bool, len(stranded))
	settled := 0
	for _, entry := range stranded {
		apply, req := entry.Apply, entry.Request
		logger.Info("operator: reaping a control request stranded on a settled apply; no drive is left to answer it",
			append(apply.LogAttrs(),
				"operation", req.Operation,
				"requested_by", req.RequestedBy,
				"requested_at", req.CreatedAt)...)
		if visited[apply.ID] {
			continue
		}
		visited[apply.ID] = true
		if err := s.completePendingControlRequestsIfApplyResolved(ctx, logger, apply.ID); err != nil {
			return settled, fmt.Errorf("settle control requests stranded on apply %s: %w", apply.ApplyIdentifier, err)
		}
		settled++
	}
	return settled, nil
}
