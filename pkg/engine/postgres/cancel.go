package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/progress"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/ui"
)

// cancelSettleTimeout bounds how long Cancel waits for a signalled drive to
// publish its outcome. A cancelled build returns as soon as the server aborts
// its statement; what follows is the executor's detached catalog verdict,
// which runs under its own statement timeout, the removal of the invalid
// index the build left behind, which runs detached under
// cancelledIndexCleanupBound, and the terminal publish. The settle wait
// must hold all three, which is why the cleanup bound is kept well inside
// it. A drive that has not settled by then is reported as still running
// rather than as cancelled, and the next cancel attempt waits for it again.
const cancelSettleTimeout = 2 * time.Minute

// cancelAttemptSettleTimeout bounds how long a drive that sees a cancelled
// build waits for in-flight Cancel calls to learn whether their signal was
// sent. By then the build has returned and released the tracker's session,
// so a waiting call finds no build to signal at once, and a call already
// signalling is held to the tracker's own bound on the signal's round trip.
const cancelAttemptSettleTimeout = 30 * time.Second

// Cancel ends this apply's index build and answers with the outcome the
// drive settles on. The build backend is signalled through the apply's
// pg-sprite tracker; when that signal cannot reach a running statement — the
// build has not started, has already returned, or its backend is not
// observable or signallable by this role — the drive's own context is
// cancelled instead, which ends whatever statement it is on. A partitioned
// build's drive context is cancelled after a signal too, because the signal
// reaches only the partition in flight. The
// durable control request remains the source of operator intent; the
// tracked apply's cancelRequested only tells the drive that the cancellation
// it sees is this one.
//
// Cancel does not report before the drive has published: a signal that races
// the build's completion may find the index already valid, and that apply is
// complete, not cancelled. Only the drive's terminal result decides, so a
// cancel that beats the outcome is answered from it and a cancel that arrives
// after it is answered the same way.
func (e *Engine) Cancel(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	key := ""
	if req != nil {
		key = progressIdentity(req.ResumeState)
	}
	if key == "" {
		// Without the apply's identity the engine cannot tell which build to
		// end, or whether one runs at all, so the cancel fails rather than
		// reporting that nothing runs.
		return nil, errMissingApplyIdentity("cancel")
	}

	e.mu.Lock()
	tracked := e.progress[key]
	if tracked == nil {
		e.mu.Unlock()
		// The engine tracks its applies in this process, so with nothing
		// tracked there is no change this instance could ever cancel;
		// retrying cannot make one appear.
		return nil, engine.NewPermanentError("no active PostgreSQL schema change to cancel for apply %q", key)
	}
	if tracked.result.State.IsTerminal() {
		e.mu.Unlock()
		return e.settledCancel(key, tracked)
	}
	if !tracked.cancellableBuild {
		e.mu.Unlock()
		return e.cancelStepAwaitingLock(ctx, key, tracked)
	}
	tracker, logger, cancelApply, done, partitioned := tracked.tracker, tracked.logger, tracked.cancelApply, tracked.done, tracked.partitionedBuild
	if err := ctx.Err(); err != nil {
		e.mu.Unlock()
		// A caller that has already given up sends nothing and records
		// nothing on the apply.
		logger.Info("PostgreSQL cancel not attempted: the caller gave up before the build was signalled",
			"task_id", key, "reason", err)
		return nil, fmt.Errorf("cancel PostgreSQL index build for apply %q: caller gave up before signalling: %w", key, err)
	}
	// The intent is visible to the drive before the signal goes out, since the
	// build can return cancelled before CancelBuild does.
	if tracked.cancelsInFlight == 0 {
		tracked.cancelsSettled = make(chan struct{})
	}
	tracked.cancelsInFlight++
	e.mu.Unlock()

	err := tracker.CancelBuild(ctx)
	callerErr := ctx.Err()
	// The attempt settles exactly once, before anything acts on its outcome,
	// so the record is in place before the drive's context is cancelled.
	mayHaveActed := cancelAttemptMayHaveActed(err, callerErr != nil)
	e.settleCancelAttempt(tracked, mayHaveActed)
	if err != nil {
		if callerErr != nil {
			if mayHaveActed {
				logger.Warn("PostgreSQL cancel caller gave up after the build backend may have been signalled; the drive will still read a cancellation as the operator's",
					"task_id", key, "reason", err, "caller_error", callerErr)
			} else {
				logger.Info("PostgreSQL cancel caller gave up and the build backend was not signalled; the apply is unchanged",
					"task_id", key, "reason", err, "caller_error", callerErr)
			}
			return nil, fmt.Errorf("cancel PostgreSQL index build for apply %q: %w (caller gave up: %w)", key, err, callerErr)
		}
		// Whatever kept the signal from a running statement — no build
		// tracked yet, a build that already returned, a backend this role
		// cannot observe or signal, a reserved session that failed — the
		// drive's own context still ends the statement it is on, and a build
		// that has already returned settles on its own.
		logger.Info("PostgreSQL cancel could not signal the build backend; cancelling the apply's own context instead",
			"task_id", key, "reason", err)
		cancelApply()
	} else if partitioned {
		// The signal reaches only the partition build in flight, and that
		// build can finish before the signal lands, which would leave the
		// next partition to start. Ending the drive's context stops the
		// build at whatever partition it is on. The partitions already
		// built keep their index, and a build that had already finished
		// every partition has published completed, which the settle below
		// reports.
		logger.Info("PostgreSQL cancel signalled the partition build in flight; cancelling the apply's own context so no later partition starts",
			"task_id", key)
		cancelApply()
	}

	settle, cancel := context.WithTimeout(ctx, cancelSettleTimeout)
	defer cancel()
	select {
	case <-done:
		return e.settledCancel(key, tracked)
	case <-settle.Done():
		return nil, fmt.Errorf("cancel PostgreSQL index build for apply %q: the build was signalled but has not settled: %w", key, settle.Err())
	}
}

// settledCancel answers a cancel from the terminal result the drive published.
// A completed change is reported as such so the caller reconciles to the
// outcome that actually landed. A failed change is refused as a settled
// outcome: the failure, such as a statement whose commit outcome is unknown,
// is what the operator has to act on, so it stands and the apply is never
// recorded as cancelled over it.
func (e *Engine) settledCancel(key string, tracked *trackedApply) (*engine.ControlResult, error) {
	e.mu.Lock()
	state, detail, logger, build := tracked.result.State, tracked.result.ErrorMessage, tracked.logger, tracked.cancellableBuild
	e.mu.Unlock()
	switch state {
	case engine.StateCompleted:
		return nil, engine.NewAlreadyCompletedError("cancel rejected: the PostgreSQL schema change for apply %q completed before the cancel took effect", key)
	case engine.StateCancelled:
		if !build {
			return &engine.ControlResult{Accepted: true, Message: "Schema change cancelled before its statement committed"}, nil
		}
		return &engine.ControlResult{Accepted: true, Message: "Index build cancelled"}, nil
	case engine.StateFailed:
		logger.Info("PostgreSQL cancel refused: the schema change had already failed, and the failure stands",
			"task_id", key, "detail", detail)
		if detail == "" {
			return nil, engine.NewSettledOutcomeError("cancel rejected: the PostgreSQL schema change for apply %q failed before the cancel took effect", key)
		}
		return nil, engine.NewSettledOutcomeError("cancel rejected: the PostgreSQL schema change for apply %q failed before the cancel took effect: %s", key, detail)
	default:
		return nil, fmt.Errorf("cancel PostgreSQL schema change for apply %q: the drive settled in state %q, which cancel has no answer for", key, state)
	}
}

// settleCancelAttempt ends one Cancel call's in-flight claim on the apply.
// A call whose signal may have been sent, or that went on to cancel the
// drive's context, leaves the cancel recorded for good; a call that sent
// nothing leaves the record as the other calls made it, so an earlier or
// concurrent Cancel whose signal did go out is still read as the operator's.
func (e *Engine) settleCancelAttempt(tracked *trackedApply, mayHaveActed bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if mayHaveActed {
		tracked.cancelRequested = true
	}
	tracked.cancelsInFlight--
	if tracked.cancelsInFlight == 0 {
		close(tracked.cancelsSettled)
	}
}

// cancelAttemptMayHaveActed reports whether one Cancel call may have reached
// the apply, given what CancelBuild returned and whether the caller had given
// up by then. Only a caller that gave up on an outcome that positively says
// nothing was signalled leaves the apply as it found it.
func cancelAttemptMayHaveActed(signalErr error, callerGaveUp bool) bool {
	if signalErr == nil {
		// The signal was accepted for a backend running the build.
		return true
	}
	if !callerGaveUp {
		// A caller still waiting goes on to cancel the drive's context.
		return true
	}
	// Any error that is not a typed not-sent outcome may have come back after
	// the signal landed.
	return !cancelSignalNotSent(signalErr)
}

// cancelSignalNotSent reports whether a CancelBuild error positively says no
// signal was sent to the build backend: no build was tracked, the server
// showed no statement running on its backend, the backend's state was hidden
// so none was sent blind, or the caller gave up before the signal was
// dispatched. A bare context error is not in the set: it can come back after
// the signal was sent, so it is read as possibly signalled.
func cancelSignalNotSent(err error) bool {
	return errors.Is(err, progress.ErrNoActiveBuild) ||
		errors.Is(err, progress.ErrBuildNotRunning) ||
		errors.Is(err, progress.ErrBuildUnobservable) ||
		errors.Is(err, progress.ErrCancelNotDispatched)
}

// cancelRequested reports whether a Cancel may have acted on the apply, so
// the drive can classify the cancellation it sees as the operator's. Cancel
// calls still in flight are waited for, up to cancelAttemptSettleTimeout,
// because only they know whether their signal went out.
func (e *Engine) cancelRequested(key string) bool {
	return e.cancelRequestedWithin(key, cancelAttemptSettleTimeout)
}

// cancelRequestedWithin is cancelRequested with the wait for in-flight Cancel
// calls bounded by bound. A call still in flight when the bound passes may
// yet have signalled the build, so the cancel is then read as requested.
func (e *Engine) cancelRequestedWithin(key string, bound time.Duration) bool {
	e.mu.Lock()
	tracked := e.progress[key]
	if tracked == nil {
		e.mu.Unlock()
		return false
	}
	if tracked.cancelRequested || tracked.cancelsInFlight == 0 {
		requested := tracked.cancelRequested
		e.mu.Unlock()
		return requested
	}
	settled, inFlight, logger := tracked.cancelsSettled, tracked.cancelsInFlight, tracked.logger
	e.mu.Unlock()

	timer := time.NewTimer(bound)
	defer timer.Stop()
	select {
	case <-settled:
		return e.cancelRequestedAfterSettle(tracked)
	case <-timer.C:
	}
	// The calls can settle just as the bound passes, so the drive falls back
	// to reading the cancel as the operator's only while they are still in
	// flight.
	select {
	case <-settled:
		return e.cancelRequestedAfterSettle(tracked)
	default:
	}
	logger.Warn("PostgreSQL cancel attempts did not settle before the drive classified the cancelled build; reading it as the operator's cancel",
		"task_id", key, "cancels_in_flight", inFlight, "waited", bound)
	return true
}

// cancelRequestedAfterSettle reads the verdict the settled Cancel calls left
// on the apply.
func (e *Engine) cancelRequestedAfterSettle(tracked *trackedApply) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return tracked.cancelRequested
}

// isCancellation reports whether an executor error is a cancelled statement in
// any of the forms a cancellation takes: the server's query_canceled surfaced
// by pg-sprite as an external cancellation, the drive's own context ending
// while a statement ran, or that context's error surfaced directly by a step
// that had no statement in flight.
func isCancellation(err error) bool {
	return errors.Is(err, executor.ErrCancelledExternally) ||
		errors.Is(err, executor.ErrCancelledByCaller) ||
		errors.Is(err, context.Canceled)
}

// outcomeUnknown reports whether a step ended without knowing whether its
// statement took effect. A cancel that lands while a step's transaction
// commits ends the commit with the drive's cancelled context, and the commit
// may still have landed on the server. Such an error is never an operator's
// cancel: it falls through to the refusal that has the operator inspect the
// target before the apply runs again.
func outcomeUnknown(err error) bool {
	switch executor.OutcomeCode(err) {
	case executor.CodeCommitOutcomeUnknown, executor.CodeBlockingOutcomeUnknown:
		return true
	default:
		return false
	}
}

// cancelStepAwaitingLock answers a cancel of a change that is not an index
// build. Such a step can be cancelled only before its statement runs: while it
// waits outside the lock queue for a conflicting session to end. Ending the
// drive's context then ends the wait, so the statement is never sent. The
// step runs its statement in one transaction, so a cancel that races the end
// of the wait either rolls that transaction back or finds it committed, which
// the drive publishes as completed and the settle reports as such; the step is
// never left half applied. A step whose statement is running, or that does
// not run as one transaction, commits or fails on its own, and the cancel is
// declined for the running step only, since a step after it could still
// honor it.
func (e *Engine) cancelStepAwaitingLock(ctx context.Context, key string, tracked *trackedApply) (*engine.ControlResult, error) {
	e.mu.Lock()
	single, tracker, logger, bound := tracked.singleTransactionStep, tracked.tracker, tracked.logger, tracked.validationBound
	e.mu.Unlock()
	if !single {
		return nil, runningStepCancelDecline(single, false, bound)
	}
	readCtx, cancelRead := context.WithTimeout(context.WithoutCancel(ctx), executorProgressReadTimeout)
	snapshot, err := tracker.Progress(readCtx)
	cancelRead()
	if err != nil {
		// The lock wait is held in the tracker's memory and the snapshot
		// carries it even when the server read behind it fails, so the
		// answer still comes from the snapshot.
		logger.Warn("PostgreSQL cancel could not read the step's server progress; deciding from the step position the engine holds",
			"task_id", key, "error", err)
	}
	wait := snapshot.Detail.LockHolderWait
	if decline := runningStepCancelDecline(single, wait != nil, bound); decline != nil {
		return nil, decline
	}

	e.mu.Lock()
	if tracked.result.State.IsTerminal() {
		e.mu.Unlock()
		return e.settledCancel(key, tracked)
	}
	// Recorded before the context is cancelled, so the drive reads the
	// cancellation it sees as the operator's.
	tracked.cancelRequested = true
	cancelApply, done := tracked.cancelApply, tracked.done
	e.mu.Unlock()
	logger.Info("PostgreSQL cancel ends a step waiting for a conflicting session to release its lock; the step's statement does not run",
		"task_id", key, "lock_holder_pid", wait.PID, "lock_holder_table", wait.Table, "waited", wait.Waited)
	cancelApply()

	settle, cancel := context.WithTimeout(ctx, cancelSettleTimeout)
	defer cancel()
	select {
	case <-done:
		return e.settledCancel(key, tracked)
	case <-settle.Done():
		return nil, fmt.Errorf("cancel PostgreSQL schema change for apply %q: the step waiting for its lock was cancelled but has not settled: %w", key, settle.Err())
	}
}

// markSingleTransactionStep records that the apply's drive has reached a step
// that waits outside the lock queue and then runs one transactional statement.
func (e *Engine) markSingleTransactionStep(key string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if tracked := e.progress[key]; tracked != nil {
		tracked.singleTransactionStep = true
	}
}

// runningStepCancelDecline is the decline a cancel gets from a step other
// than an index build, or nil when the cancel can act: the step runs one
// transactional statement and is still waiting outside the lock queue for a
// conflicting session to end. Cancel and the progress poll both decide with
// it, so the hint a poll publishes is the answer a cancel would get.
func runningStepCancelDecline(singleTransaction, waitingForLock bool, validationBound time.Duration) error {
	if singleTransaction && waitingForLock {
		return nil
	}
	return cancelUnsupported(validationBound)
}

// cancelUnsupported is the refusal for a cancel of a running statement that
// is not an index build. It declines for the running step only: the step
// ends on its own, and a step queued behind it has not started. A constraint
// validation can run for as long as its bound, so the refusal names the bound
// and what is left if the scan runs out: the constraint stays NOT VALID and
// still checks new writes.
func cancelUnsupported(validationBound time.Duration) error {
	if validationBound > 0 {
		return engine.NewRunningStepDeclineError("a running constraint validation cannot be cancelled: it ends on its own within %s (validate_max_duration), and leaves the constraint NOT VALID if the scan does not finish", ui.FormatHumanDuration(validationBound))
	}
	return engine.NewRunningStepDeclineError("a running PostgreSQL statement other than an index build cannot be cancelled: it commits or fails on its own")
}
