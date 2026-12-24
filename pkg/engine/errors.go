package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ErrTargetHeld reports that an engine could not start a schema change because
// another run already holds the target, such as a run an earlier driver of the
// same apply started and has not yet brought down. The refusal is not a failure
// of the schema change: the work can start once the holder releases the target,
// and retrying sooner is only refused again.
var ErrTargetHeld = errors.New("target is held by another run of a schema change")

// ErrNoSessionAffinity is the cause a caller wraps for a failed result whose
// NoSessionAffinity is set, so a refusal that reached it as progress reads the
// same, to errors.Is, as one the engine returned from a call.
var ErrNoSessionAffinity = errors.New("target connection does not keep one database session")

// ErrCancelledByOperator is the cause a driver cancels a drive's context with
// when an operator command ends the schema change for good, as a cancel does.
// No driver resumes the change afterwards, so work the engine set up for it
// and kept only so a resume could continue from it is the engine's to remove.
// A drive cancelled for any other reason, such as a lost lease or a shutdown,
// carries no such cause: another driver resumes the change from its stored
// state, and that work must be kept.
var ErrCancelledByOperator = errors.New("schema change cancelled by an operator")

// ErrReattachFailed marks an Apply that was resuming work the engine had
// already accepted, such as a deploy request it created and stored, and failed
// before it could hand that work back to the caller. The work is still the
// engine's and a later resume reattaches to it again, so the failure does not
// mean any new work started. An engine wraps only failures on the reattach
// path with it: one that gives up on the stored work and starts afresh returns
// that path's errors unwrapped.
var ErrReattachFailed = errors.New("reattach to accepted engine work failed")

// CancelledByOperator reports whether ctx ended because an operator cancelled
// the schema change (ErrCancelledByOperator), as opposed to the drive being
// handed to another driver.
func CancelledByOperator(ctx context.Context) bool {
	return errors.Is(context.Cause(ctx), ErrCancelledByOperator)
}

// PermanentError wraps an error to indicate it should not be retried.
// Engines return this when the error is permanent.
type PermanentError struct {
	Err error
}

func (e *PermanentError) Error() string { return e.Err.Error() }
func (e *PermanentError) Unwrap() error { return e.Err }

// NewPermanentError wraps err as a permanent error.
func NewPermanentError(msg string, args ...any) error {
	return &PermanentError{Err: fmt.Errorf(msg, args...)}
}

// OutageError is an engine's report that it could not reach its provider, or
// that the provider answered as unavailable or throttled. The failure says
// nothing about the schema change itself, which may still be running at the
// provider, so a caller can keep polling instead of treating it as a fault.
// The engine classifies what it saw, so callers check the type rather than the
// error's text.
type OutageError struct {
	Err error
}

func (e *OutageError) Error() string { return e.Err.Error() }
func (e *OutageError) Unwrap() error { return e.Err }

// NewOutageError wraps err as a provider outage.
func NewOutageError(err error) error {
	return &OutageError{Err: err}
}

// IsOutage reports whether err is, or wraps, an OutageError.
func IsOutage(err error) bool {
	var outage *OutageError
	return errors.As(err, &outage)
}

// NotReadyError wraps an error to indicate the engine's backend was not yet
// ready to accept the operation and is expected to accept it once it catches
// up. Polling drives should treat this as an expected condition and reattempt
// on a later tick rather than reporting the attempt as a failure.
type NotReadyError struct {
	Err error
}

func (e *NotReadyError) Error() string { return e.Err.Error() }
func (e *NotReadyError) Unwrap() error { return e.Err }

// NewNotReadyError wraps err as a not-ready error.
func NewNotReadyError(msg string, args ...any) error {
	return &NotReadyError{Err: fmt.Errorf(msg, args...)}
}

// IsNotReady reports whether err indicates the engine's backend was not yet
// ready to accept the operation.
func IsNotReady(err error) bool {
	if err == nil {
		return false
	}
	var notReady *NotReadyError
	return errors.As(err, &notReady)
}

// OutcomeUnknownError wraps an error to indicate the engine asked its backend
// to start work and cannot tell whether the backend started it: the request
// failed in a way that does not prove a refusal, and reading the work's state
// did not settle the question. The work may be running, so the
// schema change is not failed. Callers never record it as a failure, but how
// they wait depends on the work: an apply pauses for recovery, because the
// engine has recorded resume state naming the work and a recovery attempt
// re-observes that same work instead of starting it again; a cutover holds its
// control request pending and sends the cutover again on a later tick, within
// a bounded window. Spirit's sentinel drop that releases the cutover is
// idempotent, and a resend that PlanetScale refuses because the first send
// already took effect is read as unknown again until progress shows the
// cutover or the window closes.
type OutcomeUnknownError struct {
	Err error
}

func (e *OutcomeUnknownError) Error() string { return e.Err.Error() }
func (e *OutcomeUnknownError) Unwrap() error { return e.Err }

// NewOutcomeUnknownError wraps err as an unknown-outcome error.
func NewOutcomeUnknownError(msg string, args ...any) error {
	return &OutcomeUnknownError{Err: fmt.Errorf(msg, args...)}
}

// IsOutcomeUnknown reports whether err indicates the engine cannot tell
// whether its backend started the work it was asked to start.
func IsOutcomeUnknown(err error) bool {
	if err == nil {
		return false
	}
	var unknown *OutcomeUnknownError
	return errors.As(err, &unknown)
}

// NotSettledError wraps an error to indicate the engine took a control
// operation, such as a stop or cancel, but the work it interrupted has not
// come down within the engine's wait. The schema change keeps the outcome the
// operation asked for, but that outcome is not settled while the work can
// still change the target. It stays retryable: a caller consuming a durable
// control request leaves the request pending and sends the operation again,
// never resolving it as done or failed.
type NotSettledError struct {
	Err error
}

func (e *NotSettledError) Error() string { return e.Err.Error() }
func (e *NotSettledError) Unwrap() error { return e.Err }

// IsNotSettled reports whether err indicates the engine took a control
// operation whose interrupted work has not come down yet.
func IsNotSettled(err error) bool {
	if err == nil {
		return false
	}
	var notSettled *NotSettledError
	return errors.As(err, &notSettled)
}

// AlreadyCompletedError wraps an error to indicate the engine's backend
// rejected a control operation because the schema change had already completed
// before the operation arrived. The backend's terminal outcome is
// authoritative and retrying can never succeed, so callers should reconcile
// stored state to the completed outcome instead of retrying — leaving the
// operation pending would re-run a rejection forever against a change that has
// already landed.
type AlreadyCompletedError struct {
	Err error
}

func (e *AlreadyCompletedError) Error() string { return e.Err.Error() }
func (e *AlreadyCompletedError) Unwrap() error { return e.Err }

// NewAlreadyCompletedError wraps err as an already-completed error.
func NewAlreadyCompletedError(msg string, args ...any) error {
	return &AlreadyCompletedError{Err: fmt.Errorf(msg, args...)}
}

// IsAlreadyCompleted reports whether err indicates the engine's backend
// rejected a control operation because the schema change had already
// completed.
func IsAlreadyCompleted(err error) bool {
	if err == nil {
		return false
	}
	var alreadyCompleted *AlreadyCompletedError
	return errors.As(err, &alreadyCompleted)
}

// SettledOutcomeError wraps an error to indicate the engine refused a control
// operation because the schema change had already settled on an outcome of its
// own, such as failed or cancelled, or is committed to one, such as a cutover
// that has begun, that the operation must not replace. It is
// a refusal for this change at this moment, not a gap in what the engine
// supports. Retrying can never succeed, because the outcome will not change
// back, so a caller consuming a durable control request should resolve the
// request terminally with the engine's reason and keep driving, so the drive
// records the outcome the engine reports. A completed change has its own type,
// AlreadyCompletedError, because its caller reconciles to completed instead. A
// ControlResult that is not accepted is the same terminal refusal, and a
// caller that disposes of errors carries it as this type.
type SettledOutcomeError struct {
	Err error
}

func (e *SettledOutcomeError) Error() string { return e.Err.Error() }
func (e *SettledOutcomeError) Unwrap() error { return e.Err }

// NewSettledOutcomeError wraps err as a settled-outcome refusal.
func NewSettledOutcomeError(msg string, args ...any) error {
	return &SettledOutcomeError{Err: fmt.Errorf(msg, args...)}
}

// AsSettledOutcome extracts the settled-outcome refusal from err's tree,
// reporting whether one is present.
func AsSettledOutcome(err error) (*SettledOutcomeError, bool) {
	var settled *SettledOutcomeError
	if errors.As(err, &settled) {
		return settled, true
	}
	return nil, false
}

// IsSettledOutcome reports whether err indicates the engine refused a control
// operation because the schema change had already settled on its own outcome.
func IsSettledOutcome(err error) bool {
	_, ok := AsSettledOutcome(err)
	return ok
}

// UnsupportedOperationError wraps an error to indicate the engine declines
// the requested control operation deterministically: it will refuse it for
// every schema change on its database type, not just for this one or this
// moment, so retrying through the engine can never succeed. A caller
// consuming a durable control request should resolve the request terminally
// with the engine's reason instead of retrying, leaving the underlying
// schema change untouched to settle on its own. The decline speaks for the
// engine, not the database: the operation may still be possible out of band
// at the database itself, and the decline reason should tell the operator
// how when it is.
//
// A decline with RunningStepOnly set speaks for the step the engine is
// running now rather than for the database type: that step cannot be
// interrupted, but it ends on its own, and a later step could still honor the
// operation. The decline is terminal for the engine call all the same; whether
// the durable request waits for the next step is the caller's decision.
type UnsupportedOperationError struct {
	Err             error
	RunningStepOnly bool
}

func (e *UnsupportedOperationError) Error() string { return e.Err.Error() }
func (e *UnsupportedOperationError) Unwrap() error { return e.Err }

// NewUnsupportedOperationError builds a typed unsupported-operation decline
// from msg, optionally treating it as a format string when args are given.
// The message reaches operator-facing surfaces verbatim, so with no args it
// is used as-is rather than interpreted as a format string — a literal `%`
// in a decline reason must never render as a corrupted fmt verb.
func NewUnsupportedOperationError(msg string, args ...any) error {
	if len(args) == 0 {
		return &UnsupportedOperationError{Err: errors.New(msg)}
	}
	return &UnsupportedOperationError{Err: fmt.Errorf(msg, args...)}
}

// NewRunningStepDeclineError builds a typed unsupported-operation decline
// that applies only to the step the engine is running (RunningStepOnly), with
// msg handled as in NewUnsupportedOperationError.
func NewRunningStepDeclineError(msg string, args ...any) error {
	decline, _ := AsUnsupportedOperation(NewUnsupportedOperationError(msg, args...))
	decline.RunningStepOnly = true
	return decline
}

// DeclinesRunningStepOnly reports whether err is an unsupported-operation
// decline that applies only to the step the engine is running.
func DeclinesRunningStepOnly(err error) bool {
	decline, ok := AsUnsupportedOperation(err)
	return ok && decline.RunningStepOnly
}

// AsUnsupportedOperation extracts the unsupported-operation decline from
// err's tree, reporting whether one is present. Callers that only need the
// boolean use IsUnsupportedOperation.
func AsUnsupportedOperation(err error) (*UnsupportedOperationError, bool) {
	var unsupported *UnsupportedOperationError
	if errors.As(err, &unsupported) {
		return unsupported, true
	}
	return nil, false
}

// IsUnsupportedOperation reports whether err indicates the engine cannot
// perform the requested control operation for its database type.
func IsUnsupportedOperation(err error) bool {
	_, ok := AsUnsupportedOperation(err)
	return ok
}

// PlanRefusedError wraps an error to indicate the engine declined to plan
// because the declared schema cannot be applied safely as written, such as a
// change that would drop a table the database still depends on. It is not a
// failure of the engine or its backend: planning the same schema files against
// the same target is refused again. The remedy is the operator's, and the
// wrapped message says what it is: usually a change to those files, and for
// some refusals a change on the target, such as waiting until a table due to
// be dropped has gone long enough without a write.
//
// When the refusal is about statements in the schema files, Problems lists
// each one, located in its file, so the files' author can change them all in
// one edit. Err still describes the whole refusal for callers that show only
// text. A refusal with no Problems is about the target or the request as a
// whole, and Err alone says what to do.
type PlanRefusedError struct {
	Err      error
	Problems []PlanProblem
}

// PlanProblem is one statement in the schema files that the engine cannot plan
// as written.
type PlanProblem struct {
	// File is the schema file's path under the schema root, such as
	// "app/orders.sql".
	File string
	// Line is the 1-based line the statement starts on, or 0 when the engine
	// cannot locate it.
	Line int
	// Message says what is wrong with the statement and what to change, for
	// the file's author. It does not repeat the file, the line or the SQL.
	Message string
	// Statement is the statement's SQL as the file declares it. A renderer
	// shows an excerpt, enough to recognize the statement.
	Statement string
}

func (e *PlanRefusedError) Error() string { return e.Err.Error() }
func (e *PlanRefusedError) Unwrap() error { return e.Err }

// PlanProblemsError is the text of a refusal about statements in the schema
// files: every problem listed for a reader that shows only text. It wraps the
// errors behind the problems, so a caller can still match a parser's sentinel.
type PlanProblemsError struct {
	Problems []PlanProblem
	Causes   []error
}

func (e *PlanProblemsError) Error() string { return PlanProblemsText(e.Problems) }

func (e *PlanProblemsError) Unwrap() []error { return e.Causes }

// PlanProblemsText is a refusal's text for a reader that shows only text, such
// as the CLI: every problem on its own line, located in its file.
func PlanProblemsText(problems []PlanProblem) string {
	return PlanProblemsTextListing(problems, 0)
}

// PlanProblemsTextListing is the text of a refusal that lists the problems
// given and counts omitted more it leaves out. The heading counts problems,
// not statements, since a problem can be about a file as a whole.
func PlanProblemsTextListing(listed []PlanProblem, omitted int) string {
	var sb strings.Builder
	sb.WriteString("SchemaBot can't plan the schema files. ")
	sb.WriteString(FixProblemsHeading(len(listed) + omitted))
	sb.WriteString(", then plan again:")
	for _, problem := range listed {
		sb.WriteString("\n- ")
		sb.WriteString(problem.File)
		if problem.Line > 0 {
			fmt.Fprintf(&sb, ", line %d", problem.Line)
		}
		sb.WriteString(": ")
		sb.WriteString(problem.Message)
	}
	if omitted > 0 {
		fmt.Fprintf(&sb, "\n…and %s not shown.", MoreProblems(omitted))
	}
	return sb.String()
}

// FixProblemsHeading asks the files' author to fix n problems.
func FixProblemsHeading(n int) string {
	if n == 1 {
		return "Fix this problem"
	}
	return fmt.Sprintf("Fix these %d problems", n)
}

// MoreProblems counts the n problems a listing leaves out.
func MoreProblems(n int) string {
	if n == 1 {
		return "1 more problem"
	}
	return fmt.Sprintf("%d more problems", n)
}

// IsPlanRefused reports whether err indicates the engine declined to plan the
// declared schema as written.
func IsPlanRefused(err error) bool {
	var refused *PlanRefusedError
	return errors.As(err, &refused)
}

// IsRetryable returns true if the error should be retried by the operator.
// All errors are retryable by default, and engines explicitly wrap only
// permanent errors with PermanentError.
//
// AlreadyCompletedError deliberately stays retryable here even though the
// rejected operation can never succeed: callers treat a non-retryable error as
// a permanent failure, and recording a failure for a schema change that
// already landed would misrepresent the target. Paths that can receive an
// already-completed rejection must reconcile to the completed outcome via
// IsAlreadyCompleted instead; anywhere that doesn't, retrying keeps the stored
// state honest until a drive that reconciles picks it up.
//
// UnsupportedOperationError stays retryable for the same reason: the schema
// change itself is not failed — only the control operation is undeliverable —
// so classifying it permanent here would let a generic failure path record a
// healthy change as failed. Paths that can receive an unsupported rejection
// must resolve the control request terminally via IsUnsupportedOperation
// instead.
//
// SettledOutcomeError stays retryable for a different reason: the change has
// settled, but its outcome is the engine's to report through progress, and it
// is not always a failure. Classifying the refusal permanent would let a
// generic failure path record failed over a change that was cancelled, or
// replace the engine's own failure reason with the refusal's. Paths that can
// receive a settled-outcome refusal must resolve the control request terminally
// via IsSettledOutcome and let the drive record the engine's outcome.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	var permanent *PermanentError
	return !errors.As(err, &permanent)
}

// IsTransientTransportError reports whether err matches common transport
// failures that often resolve on a later attempt.
func IsTransientTransportError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "i/o timeout") ||
		strings.Contains(msg, "context deadline exceeded") ||
		strings.Contains(msg, "Too many requests")
}
