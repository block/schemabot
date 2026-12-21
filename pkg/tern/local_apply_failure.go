package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// logApplyFailure records a permanent failure in the apply's own log stream. It
// is the only surface an operator reads from the CLI or the PR summary, so a
// failure that lands only in the server logs reads there as an apply that went
// terminal for no stated reason. Call it only after the state change is stored,
// so the log never claims an outcome storage did not take.
func (c *LocalClient) logApplyFailure(ctx context.Context, apply *storage.Apply, previousState, errMsg string) {
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelError, storage.LogEventError, storage.LogSourceSchemaBot,
		fmt.Sprintf("Apply failed: %s", errMsg), previousState, state.Apply.Failed)
}

// logApplyPausedForRetry records a retryable pause with the budget it has left,
// so the apply log shows recovery counting down its attempts rather than only
// the silence between them. Recovery resumes the apply on its own, so the line
// says it will retry rather than asking anything of the operator. The remaining count is derived from the apply's own
// attempt counter, which a recovery claim advances — counting drives instead
// would run past the budget it is measured against.
func (c *LocalClient) logApplyPausedForRetry(ctx context.Context, apply *storage.Apply, previousState, errMsg string) {
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventError, storage.LogSourceSchemaBot,
		retryPauseMessage(storage.MaxRecoveryAttempts-apply.Attempt, errMsg),
		previousState, state.Apply.FailedRetryable)
}

// retryPauseMessage is the apply log line for a retryable pause with left
// recovery attempts remaining. Once none remain, recovery fails the apply
// instead of retrying it, so the line says that rather than promising a
// retry.
func retryPauseMessage(left int, errMsg string) string {
	if left <= 0 {
		return fmt.Sprintf("Apply has used all %d recovery attempts and will fail: %s", storage.MaxRecoveryAttempts, errMsg)
	}
	return fmt.Sprintf("Apply will retry (%d of %d recovery attempts left): %s", left, storage.MaxRecoveryAttempts, errMsg)
}

// retryPauseLogLine is the server log message for a retryable pause with left
// recovery attempts remaining. It follows the same budget as retryPauseMessage,
// so an operator reading the server log is not told recovery will retry an
// apply that has used every attempt.
func retryPauseLogLine(left int) string {
	if left <= 0 {
		return "apply paused with no recovery attempts left, so recovery will fail it"
	}
	return "apply paused. Recovery retries it automatically"
}

// postTerminalReconcileError is a failure in the work an apply owes after its
// terminal outcome is durably stored, such as answering the start that
// admitted the claim. The outcome it follows is already recorded, so the error
// describes a side effect left undone, never the schema change: a caller must
// not record a failure or a retryable pause over the stored outcome, and
// returns the error so the drive reports what it left undone.
type postTerminalReconcileError struct {
	storedState string
	err         error
}

func (e *postTerminalReconcileError) Error() string {
	return fmt.Sprintf("reconcile after the stored %s outcome: %v", e.storedState, e.err)
}

func (e *postTerminalReconcileError) Unwrap() error { return e.err }

// Is matches ErrPostTerminalReconcile, so a caller outside this package can
// recognise the failure without depending on its concrete type.
func (e *postTerminalReconcileError) Is(target error) bool { return target == ErrPostTerminalReconcile }

// driveCancelled reports whether the drive's context has been cancelled, and
// records in the server log that the apply is being handed back when it has.
//
// A cancelled drive is a process shutting down or a claim being released. From
// that moment every engine call and storage write fails with the same
// cancellation, so a failure observed under it describes the driver rather than
// the schema change: the change itself is untouched and often still healthy on
// the provider. Recording that failure would fail or pause a change that is
// fine, and because the write recording it runs on the same cancelled context,
// whether the false outcome lands at all is a race with the successor's claim.
// That race is not the protection — this guard is. A settlement write detached
// from the drive's context so it survives cancellation (context.WithoutCancel)
// would record the false outcome reliably instead of rarely, so every
// settlement write stays behind this guard whatever context it runs on.
// The apply is left exactly as it stands, for the driver that reclaims it to
// resume from its stored state.
//
// An operator-initiated stop or cancel does not rely on this path: the control
// handler settles the tasks and the apply itself on its own request context,
// and cancels the drive only so it stops iterating.
func (c *LocalClient) driveCancelled(ctx context.Context, apply *storage.Apply, during string) bool {
	if ctx.Err() == nil {
		return false
	}
	c.logger.With(apply.IdentityLogAttrs()...).Info(
		"drive cancelled "+during+", so the apply is handed back for another driver to claim",
		append(apply.MutableLogAttrs(), "error", ctx.Err())...)
	return true
}

// taskVerdictMessage returns the error message a failure verdict records on a
// task: the task's own error when the engine reported one, otherwise the
// apply-wide reason.
func taskVerdictMessage(task *storage.Task, errMsg string) string {
	if task.ErrorMessage != "" {
		return task.ErrorMessage
	}
	return errMsg
}

// refusedTaskVerdict decides what an apply failure helper returns when storage
// refuses a task's verdict write. The apply's outcome — and, in a
// multi-operation drive, the operation row the operator derives — is read from
// the task rows, so the helper stops before recording anything on top of a
// verdict storage never took: the apply stays active, and the claim that picks
// it up next reads every task as stored and settles it. A write refused because
// the drive was cancelled hands the apply back with nil, like the apply write.
//
// Verdicts already stored for earlier tasks stay stored, and the next claim
// reads one of them as the apply's outcome and settles the refused table from
// it. The error wraps ErrTaskVerdictRefused so the operator leaves an operation
// drive's row as found and claimable instead of deriving it from the partly
// settled task set.
func (c *LocalClient) refusedTaskVerdict(ctx context.Context, apply *storage.Apply, task *storage.Task, verdict, errMsg string, err error) error {
	if c.driveCancelled(ctx, apply, "while recording a task verdict") {
		return nil
	}
	attrs := append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "verdict", verdict, "failure", errMsg, "error", err)
	if lease, ok := storage.OperationLeaseFromContext(ctx); ok {
		attrs = append(attrs, "apply_operation_id", lease.OperationID)
	}
	switch {
	case errors.Is(err, storage.ErrApplyLeaseLost):
		c.logger.Warn("task verdict was refused because the drive's lease was lost; this driver exits and leaves the apply to the lease holder", attrs...)
	case errors.Is(err, errDropSettleUnread):
		c.logger.Warn("task verdict was not recorded because the target could not be read to settle what the DROP moved; this driver exits with the apply still active, for the next claim to settle", attrs...)
	case errors.Is(err, storage.ErrValueRejected):
		// The same write is refused every time, so the apply stays active
		// through every claim that retries it rather than settling.
		c.logger.Error("task verdict was refused outright because storage cannot hold a value it carries; this driver exits with the apply still active, and every later claim is refused the same write until the stored value changes", attrs...)
	default:
		c.logger.Error("failed to record a task verdict; current driver will exit with the apply still active and no terminal side effects run, for the next claim to settle", attrs...)
	}
	return fmt.Errorf("%w: record %s task verdicts for apply %s (database %s): %w",
		ErrTaskVerdictRefused, verdict, apply.ApplyIdentifier, apply.Database, err)
}

// failApplyWithTasks marks all tasks and the apply as failed with the given error.
// If the apply is already in a terminal state (e.g., cancelled by Stop()), the
// stored state is not overwritten; the settled state is adopted into the
// in-memory apply so callers that notify observers afterwards report the
// concurrent verdict instead of the stale pre-failure state.
//
// Each task's failed verdict is stored before anything is recorded on the
// apply. A refused verdict write stops the helper there and returns the error
// with the apply untouched (see refusedTaskVerdict).
//
// The in-memory apply reads terminal on return only when storage holds a
// terminal state for it. A failed write that returns an error is re-read
// (outcomeWriteLanded): when storage holds the failure anyway, the write
// landed and the helper carries on as if it had returned nil. When the failed
// write does not land, the in-memory apply is put back to its pre-failure
// state, the active-apply gauge is left alone, and the write error is
// returned: the stored apply is still active, so nothing that answers for its
// outcome may run, and the claim that picks it up next settles it. The same
// holds when the re-read before the write fails (see storedTerminalApply): the
// failure is not written and the read error is returned. A drive cancelled
// before or while recording the failure hands the apply back with nil and the
// apply untouched.
//
// It records the failure only. The side effects a terminal apply owes —
// settling the control requests it moots and posting the terminal summary —
// are the caller's; failApplyAndNotify runs both for drives that owe nothing
// else.
func (c *LocalClient) failApplyWithTasks(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, errMsg string) error {
	if c.driveCancelled(ctx, apply, "before recording that the apply failed") {
		return nil
	}
	for _, task := range tasks {
		if state.IsTerminalTaskState(task.State) {
			continue
		}
		if err := c.markTaskFailed(ctx, apply, task, taskVerdictMessage(task, errMsg)); err != nil {
			return c.refusedTaskVerdict(ctx, apply, task, "failed", errMsg, err)
		}
	}

	now := time.Now()
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	// A multi-operation drive owns only its operation: the failed tasks above
	// carry the outcome, the operator derives the operation row from them and
	// projects the parent, so the parent failed write, apply-level metric, and
	// failure log are the operator's to make.
	if suppressParentApplyWrites(ctx) {
		logger.Info("operation drive failed its tasks; operator derives the operation row and projects the parent",
			"error_message", errMsg)
		return nil
	}
	// Re-read the apply from storage — Stop() may have already set a terminal
	// state (e.g., cancelled) between when the engine error occurred and now.
	fresh, err := c.storedTerminalApply(ctx, apply)
	if err != nil {
		if c.driveCancelled(ctx, apply, "while re-reading the apply before recording that it failed") {
			return nil
		}
		logOutcomeReReadFailure(logger, apply, "recording that it failed", err, "failure", errMsg)
		return fmt.Errorf("record apply %s failed: %w", apply.ApplyIdentifier, err)
	}
	if fresh != nil {
		logger.Debug("apply already in terminal state, not overwriting",
			"state", fresh.State)
		*apply = *fresh
		return nil
	}

	previous := *apply
	apply.State = state.Apply.Failed
	apply.ErrorMessage = errMsg
	apply.CompletedAt = &now
	apply.UpdatedAt = now
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		*apply = previous
		if c.driveCancelled(ctx, apply, "while recording that the apply failed") {
			return nil
		}
		landed, stored := c.outcomeWriteLanded(ctx, apply, state.Apply.Failed, errMsg, err)
		if !landed {
			logger.Error("failed to record the apply failed; current apply owner will exit for operator retry with the apply still active, its pending control requests pending, and no terminal summary posted",
				append(apply.MutableLogAttrs(), "failure", errMsg, "error", err)...)
			return fmt.Errorf("record apply %s (database %s) failed from stored state %s: %w",
				apply.ApplyIdentifier, apply.Database, previous.State, err)
		}
		logger.Warn("the write recording the apply failed returned an error, but storage holds the failure; continuing with the stored outcome",
			append(stored.MutableLogAttrs(), "error", err)...)
		*apply = *stored
	}
	c.logApplyFailure(ctx, apply, previous.State, errMsg)
	metrics.AdjustActiveApplies(ctx, -1, apply.Database, apply.Deployment, apply.Environment)
	return nil
}

// storedTerminalApply re-reads the apply before the drive records an outcome
// for it, and returns the stored row when that row is already terminal, so the
// caller keeps the outcome that landed first. It returns nil when the stored
// apply is still active.
//
// The re-read is what keeps a stopped apply stopped: storage refuses an outcome
// that would reopen a finished apply or replace a settled one, but a stopped
// apply is not settled, so a failed write would land on it and turn an apply
// the operator can resume into one they must re-apply. A re-read that fails, or
// finds no row, is therefore an error and not a reason to write blind.
func (c *LocalClient) storedTerminalApply(ctx context.Context, apply *storage.Apply) (*storage.Apply, error) {
	fresh, err := c.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("re-read apply %s (database %s): %w", apply.ApplyIdentifier, apply.Database, err)
	}
	if fresh == nil {
		return nil, fmt.Errorf("re-read apply %s (database %s): %w", apply.ApplyIdentifier, apply.Database, storage.ErrApplyNotFound)
	}
	if !state.IsTerminalApplyState(fresh.State) {
		return nil, nil
	}
	return fresh, nil
}

// logOutcomeReReadFailure logs a storedTerminalApply error that leaves the
// apply's outcome unrecorded. A missing row and a failed read get separate
// lines, because the next step differs: a failed read leaves the stored apply
// for the next claim, and a missing row has nothing left to claim. The
// in-memory state in the attributes is the drive's copy, not what storage
// holds, so the message does not say what the stored state is.
func logOutcomeReReadFailure(logger *slog.Logger, apply *storage.Apply, outcome string, err error, attrs ...any) {
	attrs = append(append(apply.MutableLogAttrs(), attrs...), "error", err)
	if errors.Is(err, storage.ErrApplyNotFound) {
		logger.Error("apply row was not found when re-reading it before "+outcome+"; current apply owner will exit without recording an outcome", attrs...)
		return
	}
	logger.Error("could not re-read the apply before "+outcome+"; current apply owner will exit for operator retry, leaving the stored apply as it is", attrs...)
}

// outcomeWriteLanded re-reads the apply after a write recording it in
// wantState with errMsg returned an error, and reports whether storage holds
// that outcome anyway: the write committed and only its reply was lost, as
// when the connection drops before the server's acknowledgement arrives. The
// write is this drive's only when storage holds the apply in wantState with
// errMsg and still under this drive's apply lease: a successor that reclaimed
// the apply can record the same outcome with the same message, and a displaced
// driver must exit rather than take that outcome, or its side effects, as its
// own (OW-2). So a write refused for a lost lease is never recovered, and
// neither is one made by a drive holding no apply lease, since nothing then
// proves whose write storage holds. Anything else, including a re-read that
// fails, is a write that did not land, and the drive goes on to treat it that
// way.
//
// Failing closed on a failed re-read leaves one known drift: a first pause for
// retry that committed but whose re-read also fails is returned as an error,
// so neither the drive nor the operator releases the active-applies gauge for
// it. The gauge then reads one too high while the apply is paused, and stays
// so after it settles, since the count the retry claim adds is the one that
// settlement releases.
func (c *LocalClient) outcomeWriteLanded(ctx context.Context, apply *storage.Apply, wantState, errMsg string, writeErr error) (bool, *storage.Apply) {
	if errors.Is(writeErr, storage.ErrApplyLeaseLost) {
		return false, nil
	}
	lease, held := storage.ApplyLeaseFromContext(ctx)
	if !held || lease.ApplyID != apply.ID {
		c.logger.Debug("the drive holds no apply lease to prove the outcome write was its own; treating the outcome as not recorded",
			append(apply.LogAttrs(), "want_state", wantState)...)
		return false, nil
	}
	stored, err := c.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		c.logger.Warn("could not re-read the apply after the write recording its outcome returned an error; treating the outcome as not recorded",
			append(apply.LogAttrs(), "want_state", wantState, "error", err)...)
		return false, nil
	}
	if stored == nil {
		c.logger.Warn("the apply was not found when re-read after the write recording its outcome returned an error; treating the outcome as not recorded",
			append(apply.LogAttrs(), "want_state", wantState)...)
		return false, nil
	}
	if !state.IsState(stored.State, wantState) {
		c.logger.Debug("storage does not hold the outcome the write that returned an error was recording; the write did not land",
			append(stored.LogAttrs(), "want_state", wantState)...)
		return false, nil
	}
	if !storedUnderLeaseWithMessage(stored, errMsg, lease) {
		// Storage holds the outcome, but not provably this drive's: another
		// drive recorded its own, or a successor recorded the same one under
		// its own lease. The token value itself is never logged.
		c.logger.Warn("storage holds the outcome, but not provably by this drive's write; treating the outcome as not recorded and leaving it to the drive that owns it",
			append(stored.LogAttrs(),
				"want_state", wantState,
				"message_matched", storedMessageMatches(stored, errMsg),
				"lease_token_matched", stored.LeaseToken == lease.Token)...)
		return false, nil
	}
	return true, stored
}

// storedUnderLeaseWithMessage reports whether the stored apply carries errMsg
// and still carries the lease token the drive wrote under.
func storedUnderLeaseWithMessage(stored *storage.Apply, errMsg string, lease storage.ApplyLease) bool {
	return storedMessageMatches(stored, errMsg) &&
		stored.LeaseToken == lease.Token
}

// storedMessageMatches reports whether the stored apply carries errMsg in the
// form storage records it. A message too long for its column, or not valid
// UTF-8, is stored changed, so the drive's own copy is compared in that form.
func storedMessageMatches(stored *storage.Apply, errMsg string) bool {
	return stored.ErrorMessage == storage.StoredMessage(errMsg)
}

// failApplyAndNotify fails the apply and, once storage holds a terminal state
// for it, runs the side effects that state owes: the start that admitted this
// claim is answered with the failure, the pending control requests the outcome
// moots are settled, then the observer posts the terminal summary. Nothing
// later re-claims a failed apply to do any of these, so a drive that fails an
// apply and owes nothing more than that goes through here rather than calling
// failApplyWithTasks directly. A settlement failure is logged and the summary
// still posts (see settleRequestsForStoredOutcome); the operator's post-drive
// settlement retries the requests left pending.
//
// A multi-operation drive owns only its operation, so there the operator's
// projection settles the parent and posts the summary; failApplyWithTasks
// already logged that handoff. A drive cancelled before the failure was
// recorded leaves the apply non-terminal for another driver, so it owes
// nothing. A failure write that did not land is returned with nothing settled.
func (c *LocalClient) failApplyAndNotify(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, errMsg string) error {
	if err := c.failApplyWithTasks(ctx, apply, tasks, errMsg); err != nil {
		return err
	}
	if suppressParentApplyWrites(ctx) {
		return nil
	}
	if !state.IsTerminalApplyState(apply.State) {
		c.logger.Debug("apply left non-terminal by a cancelled drive; no terminal side effects are owed",
			apply.LogAttrs()...)
		return nil
	}
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	if state.IsState(apply.State, state.Apply.Failed) {
		c.failPendingStartForFailedApply(ctx, logger, apply, errMsg)
	}
	c.settleRequestsForStoredOutcome(ctx, logger, apply)
	c.notifyTerminalObserver(ctx, apply, tasks)
	return nil
}

// failPendingStartForFailedApply answers the pending start of an apply whose
// stored state is failed. The start admitted the claim that failed, and no
// later claim of a failed apply will consume it, so it fails with the apply's
// reason: the operator reads that their command did not take effect. An apply
// adopted into another terminal state keeps its pending start — a stopped
// apply's start stays deliverable to the claim that resumes it.
//
// A read or write that does not land is logged rather than returned (RC-5):
// the request stays pending and nothing re-claims the apply to settle it,
// which the log says, while the caller still posts the summary the stored
// failure owes.
func (c *LocalClient) failPendingStartForFailedApply(ctx context.Context, logger *slog.Logger, apply *storage.Apply, errMsg string) {
	startReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStart)
	if err != nil {
		logger.Warn("failed to read the pending start request for the stored failure; a pending start stays pending with nothing left to claim the failed apply, and the terminal summary still posts",
			append(apply.MutableLogAttrs(), "error", err)...)
		return
	}
	if startReq == nil {
		logger.Debug("no pending start request to answer for the stored failure")
		return
	}
	if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, errMsg); err != nil {
		logger.Warn("failed to fail the pending start request for the stored failure; it stays pending with nothing left to claim the failed apply, and the terminal summary still posts",
			append(apply.MutableLogAttrs(), "error", err)...)
	}
}

// markApplyRetryableWithTasks pauses an apply after a retryable engine failure.
// Non-terminal tasks move to failed_retryable so operator recovery can decide
// which work to re-dispatch on the next attempt.
//
// Like failApplyWithTasks, a refused task verdict write stops the helper
// before the apply is touched, and the pause's side effects — the retry log, the
// active-apply gauge release, and the observer's progress update — run only
// once the pause is stored. A pause write that returns an error is re-read
// (outcomeWriteLanded): when storage holds the pause under this drive's lease,
// the write landed and the helper runs those side effects as if it had
// returned nil, so the retry claim that counts the apply again finds it
// released. Otherwise the in-memory apply is put back to its pre-pause state,
// the gauge is left alone, and the write error is returned. A re-read before
// the write that fails returns its error the same way, with nothing written.
func (c *LocalClient) markApplyRetryableWithTasks(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, errMsg string) error {
	if c.driveCancelled(ctx, apply, "before pausing the apply for retry") {
		return nil
	}
	for _, task := range tasks {
		if state.IsTerminalTaskState(task.State) {
			continue
		}
		if err := c.markTaskRetryable(ctx, task, taskVerdictMessage(task, errMsg)); err != nil {
			return c.refusedTaskVerdict(ctx, apply, task, "failed_retryable", errMsg, err)
		}
	}

	logger := c.logger.With(apply.IdentityLogAttrs()...)
	// A multi-operation drive owns only its operation, so it pauses that row
	// and leaves the parent retryable write, apply-level metric, retry log, and
	// observer to the operator, which projects the parent from it. The row
	// carries the cause, which the projection lifts onto the parent, and the
	// pause is what puts the re-claim under the parent's recovery budget: an
	// operation with no tasks to derive a state from would otherwise stay
	// running and be re-claimed on every lease lapse.
	if opLease, operationScoped := operationLeaseOnlyDrive(ctx); operationScoped && opLease.Valid() {
		if err := c.storage.ApplyOperations().MarkFailedRetryable(ctx, opLease.OperationID, errMsg); err != nil {
			if c.driveCancelled(ctx, apply, "while pausing the operation for retry") {
				return nil
			}
			logger.Error("failed to pause the operation for retry; current operation owner will exit with the operation still active",
				"apply_operation_id", opLease.OperationID, "failure", errMsg, "error", err)
			return fmt.Errorf("pause apply_operation %d of apply %s (database %s) for retry: %w",
				opLease.OperationID, apply.ApplyIdentifier, apply.Database, err)
		}
		logger.Info("operation drive paused its operation for retry; operator projects the parent",
			"apply_operation_id", opLease.OperationID, "error_message", errMsg)
		return nil
	}
	// Re-read the apply from storage; Stop() may have already moved it to a
	// terminal state between the engine error and this update.
	fresh, err := c.storedTerminalApply(ctx, apply)
	if err != nil {
		if c.driveCancelled(ctx, apply, "while re-reading the apply before pausing it for retry") {
			return nil
		}
		logOutcomeReReadFailure(logger, apply, "pausing it for retry", err, "failure", errMsg)
		return fmt.Errorf("pause apply %s for retry: %w", apply.ApplyIdentifier, err)
	}
	if fresh != nil {
		logger.Debug("apply already in terminal state, not marking retryable",
			"state", fresh.State)
		*apply = *fresh
		return nil
	}

	previous := *apply
	apply.State = state.Apply.FailedRetryable
	apply.ErrorMessage = errMsg
	apply.CompletedAt = nil
	apply.UpdatedAt = time.Now()
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		*apply = previous
		if c.driveCancelled(ctx, apply, "while pausing the apply for retry") {
			return nil
		}
		landed, stored := c.outcomeWriteLanded(ctx, apply, state.Apply.FailedRetryable, errMsg, err)
		if !landed {
			logger.Error("failed to record the apply paused for retry; current apply owner will exit for operator retry with the apply still active",
				append(apply.MutableLogAttrs(), "failure", errMsg, "error", err)...)
			return fmt.Errorf("record apply %s (database %s) paused for retry from stored state %s: %w",
				apply.ApplyIdentifier, apply.Database, previous.State, err)
		}
		logger.Warn("the write pausing the apply for retry returned an error, but storage holds the pause; continuing with the stored pause",
			append(stored.MutableLogAttrs(), "error", err)...)
		*apply = *stored
	}
	c.logApplyPausedForRetry(ctx, apply, previous.State, errMsg)
	metrics.AdjustActiveApplies(ctx, -1, apply.Database, apply.Deployment, apply.Environment)
	if obs := c.getObserver(apply.ID); obs != nil {
		obs.OnProgress(apply, tasks)
	}
	return nil
}
