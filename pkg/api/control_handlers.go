package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/auth"
	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/presentation"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// controlStatus returns "success" if accepted, "rejected" otherwise.
func controlStatus(accepted bool) string {
	if accepted {
		return "success"
	}
	return "rejected"
}

// controlMetricStatus returns the control metric status for a failed control
// operation: "rejected" when the requester can act on the error, "error" for an
// internal failure.
func controlMetricStatus(err error) string {
	if controlOperationHTTPStatus(err) < http.StatusInternalServerError {
		return "rejected"
	}
	return "error"
}

type controlOperationHTTPError struct {
	status int
	code   string
	err    error
}

type terminalControlError struct {
	err error
	// shown is the text a 5xx answer carries: text SchemaBot wrote for the
	// requester. Empty when the error carries a cause SchemaBot did not
	// write, which goes to the server log instead.
	shown string
}

func (e *terminalControlError) Error() string {
	return e.err.Error()
}

func (e *terminalControlError) Unwrap() error {
	return e.err
}

func (e *controlOperationHTTPError) Error() string {
	return e.err.Error()
}

func (e *controlOperationHTTPError) Unwrap() error {
	return e.err
}

// controlConflictf marks an operator request as rejected rather than failed.
// Storage, Tern, and operator errors still fall back to 500s.
func controlConflictf(format string, args ...any) error {
	return &controlOperationHTTPError{
		status: http.StatusConflict,
		err:    fmt.Errorf(format, args...),
	}
}

// controlConflictCodef is controlConflictf with an error code, for a rejection
// a client acts on by its code rather than by its message.
func controlConflictCodef(code, format string, args ...any) error {
	return &controlOperationHTTPError{
		status: http.StatusConflict,
		code:   code,
		err:    fmt.Errorf(format, args...),
	}
}

// terminalControlf marks a control failure that retrying the same request
// cannot repair: an internal data invariant violation or a deterministic
// downstream rejection. Its text is shown to the requester only when no
// argument is an error: an error can carry storage, driver, or engine text
// whichever verb formats it.
func terminalControlf(format string, args ...any) error {
	err := fmt.Errorf(format, args...)
	shown := err.Error()
	if slices.ContainsFunc(args, func(arg any) bool { _, isErr := arg.(error); return isErr }) {
		shown = ""
	}
	return &terminalControlError{err: err, shown: shown}
}

// authoredTerminalControlf is terminalControlf for a message SchemaBot wrote
// in full, including the errors it wraps, so the whole text is shown.
func authoredTerminalControlf(format string, args ...any) error {
	err := fmt.Errorf(format, args...)
	return &terminalControlError{err: err, shown: err.Error()}
}

// ControlOperationErrorCode is the error code a rejection carries, empty for
// one that carries none. The PR comment reads it to name a remedy in its own
// command form, where the server's message names the CLI's.
func ControlOperationErrorCode(err error) string {
	if _, code, ok := changeGateErrorStatus(err); ok {
		return code
	}
	if httpErr, ok := errors.AsType[*controlOperationHTTPError](err); ok {
		return httpErr.code
	}
	return ""
}

// rollbackRevertRemedy is the next step for a rollback SchemaBot refuses
// for good: the way to undo the apply without a rollback. The server does not
// read the pull request, so for an apply that came from one it names the way
// for each state the pull request can be in.
func rollbackRevertRemedy(apply *storage.Apply) string {
	if apply.Repository == "" || apply.PullRequest <= 0 {
		return fmt.Sprintf("To undo %s, apply schema files without its change.", apply.ApplyIdentifier)
	}
	return fmt.Sprintf("To undo %s, apply schema files without its change: revert it in its open PR, or in a new PR if it merged. If it closed unmerged, open a PR that only toggles a `# nonce` line in `schemabot.yaml`.", apply.ApplyIdentifier)
}

// RollbackUndoError refuses a rollback for good: the apply cannot be rolled
// back, and the way to undo its change is to apply schema files without it.
// Its text is Reason followed by the remedy for every state the apply's pull
// request can be in. A PR comment reads Reason and names the remedy for the
// state that pull request is in.
type RollbackUndoError struct {
	// Reason says why the apply cannot be rolled back, as one sentence
	// without its closing period. Cut to fit beside the remedy.
	Reason string
	// ApplyID is the apply the remedy undoes.
	ApplyID string
	err     error
}

func (e *RollbackUndoError) Error() string { return e.err.Error() }
func (e *RollbackUndoError) Unwrap() error { return e.err }

// rollbackUndoConflict refuses a rollback of apply for reason, naming the way
// to undo the apply without a rollback.
func rollbackUndoConflict(apply *storage.Apply, reason string) error {
	return &RollbackUndoError{
		Reason:  reason,
		ApplyID: apply.ApplyIdentifier,
		err:     controlConflictf("%s. %s", reason, rollbackRevertRemedy(apply)),
	}
}

// rollbackUndoBudget is the room, in runes, a refusal's reason has once
// prefix and the undo remedy are set beside it, so the remedy stays whole on
// every surface. The remedy takes whichever is longer: the server's own
// wording or the room a PR comment keeps for its wording.
func rollbackUndoBudget(apply *storage.Apply, prefix string) int {
	remedy := max(utf8.RuneCountInString(". "+rollbackRevertRemedy(apply)), presentation.RollbackUndoReserve)
	return presentation.MaxErrorLen - utf8.RuneCountInString(prefix) - remedy
}

// rollbackNotCapturedConflict refuses a rollback of an apply whose plan could
// not save the current schema of a namespace. When the plan recorded which
// tables kept it from saving, the refusal names them with why, as the plan
// did before anyone applied it, and names the way to undo the change instead.
// The table list is cut to fit the error length a PR comment shows, so the
// remedy after it is never cut off.
func rollbackNotCapturedConflict(apply *storage.Apply, plan *storage.Plan) error {
	for _, namespace := range slices.Sorted(maps.Keys(plan.Namespaces)) {
		data := plan.Namespaces[namespace]
		if data == nil || data.OriginalFilesCaptured || len(data.RollbackBlockers) == 0 {
			continue
		}
		prefix := fmt.Sprintf("%s can't be rolled back: when it was planned, SchemaBot couldn't save the current schema of these tables in namespace %s: ",
			apply.ApplyIdentifier, namespace)
		return rollbackUndoConflict(apply, prefix+rollbackBlockerList(data.RollbackBlockers, rollbackUndoBudget(apply, prefix)))
	}
	return rollbackUndoConflict(apply, fmt.Sprintf("%s can't be rolled back: its plan didn't save the schema it started from", apply.ApplyIdentifier))
}

// rollbackBlockerList names a namespace's rollback blockers with why, as many
// as the plan lists and as fit in budget runes, and counts the rest.
func rollbackBlockerList(blockers []storage.RollbackBlocker, budget int) string {
	shown, _ := presentation.RollbackBlockersShown(len(blockers))
	var tables []string
	used := 0
	for i, blocker := range blockers[:shown] {
		entry := fmt.Sprintf("%s (%s)", blocker.Table, blocker.Reason)
		if i > 0 {
			entry = ", " + entry
		}
		rest := len(blockers) - i - 1
		reserve := 0
		if rest > 0 {
			reserve = utf8.RuneCountInString(", " + presentation.RollbackBlockersMore(rest))
		}
		if used+utf8.RuneCountInString(entry)+reserve > budget {
			break
		}
		tables = append(tables, entry)
		used += utf8.RuneCountInString(entry)
	}
	if more := len(blockers) - len(tables); more > 0 {
		if len(tables) == 0 {
			return presentation.RollbackBlockersCount(more)
		}
		tables = append(tables, ", "+presentation.RollbackBlockersMore(more))
	}
	return strings.Join(tables, "")
}

func controlOperationHTTPStatus(err error) int {
	if status, _, ok := changeGateErrorStatus(err); ok {
		return status
	}
	if httpErr, ok := errors.AsType[*controlOperationHTTPError](err); ok {
		return httpErr.status
	}
	return http.StatusInternalServerError
}

// IsInternalControlError reports whether a control operation error is an
// internal failure (storage, Tern, or other unexpected errors) rather than an
// operator-actionable rejection such as a state conflict. Callers use this to
// pick error-level logging for failures operators must investigate, versus
// warning-level logging for rejections the requester can act on.
func IsInternalControlError(err error) bool {
	return controlOperationHTTPStatus(err) >= http.StatusInternalServerError
}

// IsTerminalControlError reports whether retrying the same control request
// cannot change its outcome. Internal invariant failures remain HTTP 500s but
// are terminal for durable command processing.
func IsTerminalControlError(err error) bool {
	var terminalErr *terminalControlError
	return errors.As(err, &terminalErr) || !IsInternalControlError(err)
}

// ControlOperationHTTPStatus returns the HTTP status associated with a control
// operation error. Untyped errors are internal failures.
func ControlOperationHTTPStatus(err error) int {
	return controlOperationHTTPStatus(err)
}

// applyNotFoundMessage is the answer for an apply ID this server has no record
// of. It names no binary, since the server cannot know what the host's CLI is
// called; the CLI answers the same absence with its own wording.
func applyNotFoundMessage(applyID string) string {
	return fmt.Sprintf("no schema change found for apply %q on this server. Check the ID against the applies the status command lists.", applyID)
}

// endSentence returns s with trailing white space removed and a full stop
// added when it does not already end a sentence, so a message built from a
// clause reads as one.
func endSentence(s string) string {
	s = strings.TrimRight(s, " \t\r\n")
	if s == "" {
		return ""
	}
	switch s[len(s)-1] {
	case '.', '!', '?':
		return s
	}
	return s + "."
}

// rejectionMessage is the text of a rejection that blames the request. A
// rejection sent under an authored error code (apitypes.IsAuthoredErrorCode)
// is SchemaBot's own sentences, which the CLI prints alone, so it carries no
// "<operation> rejected:" prefix that would read as a chain before the first
// sentence ends. Any other rejection keeps the prefix that names the operation.
func rejectionMessage(operation, code string, err error) string {
	if apitypes.IsAuthoredErrorCode(code) {
		return endSentence(err.Error())
	}
	return operation + " rejected: " + err.Error()
}

// errStartSupersededByStop refuses a start that a stop sent after it keeps
// from resuming the schema change.
func errStartSupersededByStop() error {
	return controlConflictCodef(apitypes.ErrCodeStoppedAfterStart, "a stop sent after this start keeps the schema change stopped")
}

func controlHTTPErrorf(status int, format string, args ...any) error {
	return &controlOperationHTTPError{
		status: status,
		err:    fmt.Errorf(format, args...),
	}
}

// controlHTTPCodeErrorf is controlHTTPErrorf with an error code, for an answer
// a client acts on by its code rather than by its status or message.
func controlHTTPCodeErrorf(status int, code, format string, args ...any) error {
	return &controlOperationHTTPError{
		status: status,
		code:   code,
		err:    fmt.Errorf(format, args...),
	}
}

// RollbackSourceRequest identifies the completed apply that a rollback command
// wants to reverse. GitHub comment flows require repository and pull request
// scope to keep a PR from rolling back another PR's work.
type RollbackSourceRequest struct {
	ApplyIdentifier         string
	Environment             string
	Repository              string
	PullRequest             int
	RequirePullRequestScope bool
}

// ValidateRollbackSourceApply rejects rollback requests that cannot be mapped
// unambiguously to the rollback planner's current source apply. Until rollback
// planning targets a selected apply directly, only the latest completed source
// apply with stored original schema is safe to roll back. The environment is
// folded with the same function the rollback plan route uses, so both entry
// points accept the same spellings.
func (s *Service) ValidateRollbackSourceApply(ctx context.Context, req RollbackSourceRequest) (*storage.Apply, *storage.Plan, error) {
	req.Environment = storage.CanonicalKey(req.Environment)
	if req.ApplyIdentifier == "" {
		return nil, nil, controlHTTPErrorf(http.StatusBadRequest, "apply_id is required")
	}
	if req.Environment == "" {
		return nil, nil, controlHTTPErrorf(http.StatusBadRequest, "environment is required")
	}
	if s.storage == nil {
		return nil, nil, terminalControlf("storage is not available")
	}

	applyStore := s.storage.Applies()
	if applyStore == nil {
		return nil, nil, terminalControlf("apply store is not available")
	}
	planStore := s.storage.Plans()
	if planStore == nil {
		return nil, nil, terminalControlf("plan store is not available")
	}
	taskStore := s.storage.Tasks()
	if taskStore == nil {
		return nil, nil, terminalControlf("task store is not available")
	}

	apply, err := applyStore.GetByApplyIdentifier(ctx, req.ApplyIdentifier)
	if err != nil {
		return nil, nil, fmt.Errorf("load apply %s for rollback: %w", req.ApplyIdentifier, err)
	}
	if apply == nil {
		return nil, nil, controlHTTPCodeErrorf(http.StatusNotFound, apitypes.ErrCodeNotFound, "%s", applyNotFoundMessage(req.ApplyIdentifier))
	}

	if err := validateRollbackSourceScope(req, apply); err != nil {
		return apply, nil, err
	}
	if err := refuseShardNarrowedRollback(apply); err != nil {
		s.logger.Warn("rollback refused: the apply changed only some shards, and a rollback would run on every shard",
			append(apply.LogAttrs(), "narrowed_to_shards", apply.GetOptions().NarrowedToShards)...)
		return apply, nil, err
	}

	plan, err := planStore.GetByID(ctx, apply.PlanID)
	if err != nil {
		return apply, nil, fmt.Errorf("load source plan %d for rollback apply %s: %w", apply.PlanID, apply.ApplyIdentifier, err)
	}
	if plan == nil {
		return apply, nil, terminalControlf("source plan %d not found for rollback apply %s. %s", apply.PlanID, apply.ApplyIdentifier, rollbackRevertRemedy(apply))
	}
	if !plan.HasOriginalFilesCapture() {
		return apply, plan, rollbackNotCapturedConflict(apply, plan)
	}

	latestTask, err := latestCompletedTaskForRollback(ctx, taskStore, apply.Database, apply.DatabaseType, apply.Environment)
	if err != nil {
		return apply, plan, err
	}
	if latestTask == nil {
		return apply, plan, rollbackUndoConflict(apply, fmt.Sprintf("no completed schema change task found for database %s environment %s", apply.Database, apply.Environment))
	}
	if latestTask.ApplyID != apply.ID {
		return apply, plan, s.notLatestApplyConflict(ctx, applyStore, apply, latestTask)
	}
	if latestTask.PlanID != apply.PlanID {
		memberOfRound, err := taskPlanIsMemberOfRound(ctx, planStore, latestTask, plan)
		if err != nil {
			return apply, plan, err
		}
		if !memberOfRound {
			return apply, plan, terminalControlf("latest schema change task for database %s points to plan %d, but apply %s points to plan %d. %s", apply.Database, latestTask.PlanID, apply.ApplyIdentifier, apply.PlanID, rollbackRevertRemedy(apply))
		}
		s.logger.Debug("rollback source task ran a member plan of the apply's review round",
			append(apply.LogAttrs(), "task_id", latestTask.TaskIdentifier, "task_plan_id", latestTask.PlanID)...)
	}

	return apply, plan, nil
}

// notLatestApplyConflict refuses a rollback of an apply a later schema change
// on the same database and environment has superseded. Only the latest
// completed schema change can be rolled back, so the refusal names that one,
// and says so when it is itself a rollback, since rolling it back redoes the
// change it undid. A failure to load the latest apply is logged and the
// refusal leaves it unnamed rather than failing the request.
func (s *Service) notLatestApplyConflict(ctx context.Context, applyStore storage.ApplyStore, apply *storage.Apply, latestTask *storage.Task) error {
	latest, err := applyStore.Get(ctx, latestTask.ApplyID)
	if err != nil {
		s.logger.Warn("failed to load the latest apply to name it in a rollback refusal",
			append(apply.LogAttrs(), "latest_task_id", latestTask.TaskIdentifier, "error", err)...)
	}
	if err == nil && latest == nil {
		s.logger.Warn("latest completed task names an apply that is not stored; the rollback refusal leaves it unnamed",
			append(apply.LogAttrs(), "latest_task_id", latestTask.TaskIdentifier)...)
	}
	if latest == nil {
		return rollbackUndoConflict(apply, fmt.Sprintf("%s can't be rolled back: a later schema change completed on %s in %s, and only the latest one can be rolled back",
			apply.ApplyIdentifier, apply.Database, apply.Environment))
	}
	if latest.IsRollback() {
		return rollbackUndoConflict(apply, fmt.Sprintf("%s can't be rolled back: only the latest schema change on %s in %s can be, and that is %s%s, a rollback. Rolling it back redoes the change it undid",
			apply.ApplyIdentifier, apply.Database, apply.Environment, latest.ApplyIdentifier, applyPullRequestRef(latest)))
	}
	return rollbackUndoConflict(apply, fmt.Sprintf("%s can't be rolled back: only the latest schema change on %s in %s can be, and that is %s%s",
		apply.ApplyIdentifier, apply.Database, apply.Environment, latest.ApplyIdentifier, applyPullRequestRef(latest)))
}

// applyPullRequestRef names the pull request an apply came from, as
// " (owner/repo#123)", or nothing for an apply that came from none.
func applyPullRequestRef(apply *storage.Apply) string {
	if apply.Repository == "" || apply.PullRequest <= 0 {
		return ""
	}
	return fmt.Sprintf(" (%s#%d)", apply.Repository, apply.PullRequest)
}

// taskPlanIsMemberOfRound reports whether task ran a member plan stored for
// the review round of primary. A rollout whose targets are each planned
// against their own schema runs every target but the primary from a plan of
// its own, bound to the primary plan, so its tasks legitimately point at a plan
// other than the apply's.
func taskPlanIsMemberOfRound(ctx context.Context, planStore storage.PlanStore, task *storage.Task, primary *storage.Plan) (bool, error) {
	taskPlan, err := planStore.GetByID(ctx, task.PlanID)
	if err != nil {
		return false, fmt.Errorf("load plan %d of rollback source task %s: %w", task.PlanID, task.TaskIdentifier, err)
	}
	if taskPlan == nil {
		return false, nil
	}
	return primary.PlanIdentifier != "" && taskPlan.PrimaryPlanIdentifier == primary.PlanIdentifier, nil
}

// validateRollbackSourceScope refuses a rollback of an apply outside the
// request's environment, repository, or pull request, and then one of an
// apply that has not completed. The scope comes first, so a refusal names the
// pull request or environment the apply belongs to before any next step that
// only its own pull request can take.
func validateRollbackSourceScope(req RollbackSourceRequest, apply *storage.Apply) error {
	if apply.Environment != req.Environment {
		return controlHTTPErrorf(http.StatusBadRequest,
			"apply %q belongs to environment %q, not %q. Roll it back in environment %q.", apply.ApplyIdentifier, apply.Environment, req.Environment, apply.Environment)
	}
	if req.RequirePullRequestScope {
		if req.Repository == "" {
			return controlHTTPErrorf(http.StatusBadRequest, "repository is required")
		}
		if req.PullRequest <= 0 {
			return controlHTTPErrorf(http.StatusBadRequest, "pull_request is required")
		}
	}
	if req.Repository != "" || req.PullRequest > 0 {
		if apply.Repository == "" || apply.PullRequest <= 0 {
			return controlHTTPErrorf(http.StatusBadRequest,
				"apply %q came from the CLI, not a pull request. Roll it back from the CLI.", apply.ApplyIdentifier)
		}
	}
	if req.Repository != "" {
		if apply.Repository != req.Repository {
			return controlHTTPErrorf(http.StatusBadRequest,
				"apply %q belongs to repository %q, not %q. Roll it back from a pull request in %s.", apply.ApplyIdentifier, apply.Repository, req.Repository, apply.Repository)
		}
	}
	if req.PullRequest > 0 {
		if apply.PullRequest != req.PullRequest {
			return controlHTTPErrorf(http.StatusBadRequest,
				"apply %q belongs to PR #%d, not #%d. Roll it back from PR #%d.", apply.ApplyIdentifier, apply.PullRequest, req.PullRequest, apply.PullRequest)
		}
	}
	if !state.IsState(apply.State, state.Apply.Completed) {
		return rollbackIncompleteRefusal(apply)
	}
	return nil
}

// rollbackIncompleteRefusal refuses a rollback of an apply that has not
// completed, with the next step its state calls for: the operation that moves
// a held apply on, the way to undo one that ended without completing, or that
// a reverted apply has nothing left to undo. An apply a later apply superseded
// can never be started again, so it names its successor before any step its
// state would otherwise call for.
func rollbackIncompleteRefusal(apply *storage.Apply) error {
	id := apply.ApplyIdentifier
	switch {
	case apply.SupersededBy != "":
		return controlConflictf("%s was superseded by %s, which took over its unfinished work, so it cannot be started or rolled back. Check %s for the outcome of this work, and roll it back once it completes.", id, apply.SupersededBy, apply.SupersededBy)
	case state.IsState(apply.State, state.Apply.Reverted):
		return controlConflictf("%s was reverted, so its change is already undone and there is nothing to roll back.", id)
	case state.IsState(apply.State, state.Apply.Stopped):
		return controlConflictf("%s is stopped and still holds the database. Rollback requires a completed apply. Start it and run the rollback again once it completes, or cancel it.", id)
	case state.IsState(apply.State, state.Apply.WaitingForDeploy):
		return controlConflictf("%s is waiting for its deferred deploy to start. Rollback requires a completed apply. Start it and run the rollback again once it completes.", id)
	case state.IsState(apply.State, state.Apply.WaitingForCutover):
		return controlConflictf("%s is waiting for cutover. Rollback requires a completed apply. Cut it over and run the rollback again once it completes, or cancel it.", id)
	case state.IsState(apply.State, state.Apply.RevertWindow):
		return controlConflictf("%s is in its revert window. Rollback requires a completed apply. Revert it to undo its change, or skip the revert and run the rollback again once it completes.", id)
	case state.IsState(apply.State, state.Apply.Paused):
		return controlConflictf("%s is paused after a failed deployment. Rollback requires a completed apply. Release it to continue the remaining deployments and run the rollback again once it completes, or stop it.", id)
	case state.IsState(apply.State, state.Apply.FailedRetryable):
		return controlConflictf("%s is waiting for a retry. Rollback requires a completed apply. Retry it and run the rollback again once it completes, or cancel it.", id)
	case state.IsTerminalApplyState(apply.State):
		return rollbackUndoConflict(apply, fmt.Sprintf("%s is %s. Rollback requires a completed apply", id, apply.State))
	default:
		return controlConflictf("%s is %s. Rollback requires a completed apply. Run the rollback again after it completes.", id, apply.State)
	}
}

func latestCompletedTaskForRollback(ctx context.Context, store storage.TaskStore, database, dbType, environment string) (*storage.Task, error) {
	tasks, err := store.GetByDatabase(ctx, database)
	if err != nil {
		return nil, fmt.Errorf("load completed schema change tasks for database %s environment %s: %w", database, environment, err)
	}

	var latest *storage.Task
	for _, task := range tasks {
		if rollbackTaskMatchesPlannerScope(task, dbType, environment) && latest == nil {
			latest = task
		} else if rollbackTaskMatchesPlannerScope(task, dbType, environment) && rollbackTaskCompletedAfter(task, latest) {
			latest = task
		}
	}
	return latest, nil
}

func rollbackTaskMatchesPlannerScope(task *storage.Task, dbType, environment string) bool {
	return state.IsState(task.State, state.Task.Completed) && task.DatabaseType == dbType && task.Environment == environment
}

func rollbackTaskCompletedAfter(candidate, current *storage.Task) bool {
	if candidate.CompletedAt != nil && current.CompletedAt != nil {
		return candidate.CompletedAt.After(*current.CompletedAt)
	}
	if candidate.CompletedAt != nil {
		return true
	}
	if current.CompletedAt != nil {
		return false
	}
	return candidate.CreatedAt.After(current.CreatedAt)
}

// resolveCaller returns the identity an operation is attributed to: the
// authenticated caller when the request carried a real identity (API auth
// enabled), otherwise the caller supplied in the request. The authenticated
// identity wins so a direct-API action is auditable to the verified user rather
// than a client-supplied string; with auth disabled (or on paths with no
// authenticated user, like control-plane dispatch) the request caller is used
// unchanged.
//
// When the request caller declares a CLI origin ("cli:<user>@<host>"), the
// verified subject replaces the client-claimed username but the channel prefix
// and hostname are preserved: they carry no identity weight, and an operator
// triaging an apply wants to see how it was driven and from which machine.
// Only the CLI channel is preserved; any other channel prefix is attributed to
// the subject alone. So is a hostname that fails validation, or a composite
// that would not fit the stored caller column — the verified identity is never
// sacrificed for the advisory hostname.
func resolveCaller(ctx context.Context, requestCaller string) string {
	subject, ok := auth.AuthenticatedSubject(ctx)
	if !ok {
		return requestCaller
	}
	if _, host, ok := caller.SplitCLI(requestCaller); ok && caller.ValidHost(host) {
		if composite := caller.FormatCLI(subject, host); len(composite) <= storage.MaxCallerChars {
			return composite
		}
	}
	return subject
}
func (s *Service) logControlOperationForApply(ctx context.Context, apply *storage.Apply, caller, eventType, message string) {
	logStore := s.storage.ApplyLogs()
	if logStore == nil {
		s.logger.Error("apply log store not available for control operation log",
			append(apply.LogAttrs(),
				"event", eventType)...)
		return
	}
	logMessage := fmt.Sprintf("%s (caller: %s)", message, storage.ApplyLogCaller(caller))
	if err := logStore.Append(ctx, &storage.ApplyLog{
		ApplyID:   apply.ID,
		Level:     storage.LogLevelInfo,
		EventType: eventType,
		Source:    storage.LogSourceSchemaBot,
		Message:   logMessage,
	}); err != nil {
		s.logger.Error("failed to append control operation log",
			append(apply.LogAttrs(),
				"event", eventType, "error", err)...)
	}
}

// logFreezeOverrideForApply writes the apply log entry for an apply, start or
// cutover that an approved override request let past a freeze. It does nothing when no
// override admitted the change.
func (s *Service) logFreezeOverrideForApply(ctx context.Context, apply *storage.Apply, caller, eventType string, request *storage.FreezeOverrideRequest) {
	if request == nil {
		return
	}
	if request.OnReason() {
		s.logControlOperationForApply(ctx, apply, caller, eventType, fmt.Sprintf(
			"Freeze override %s admitted this change on the requester's reason: requested by %s, covering %s, reason %q",
			request.Identifier, request.RequestedBy, strings.Join(request.Blockers, ", "), request.Reason))
		return
	}
	s.logControlOperationForApply(ctx, apply, caller, eventType, fmt.Sprintf(
		"Freeze override %s admitted this change: requested by %s, approved by %s, covering %s",
		request.Identifier, request.RequestedBy, request.ApprovedBy, strings.Join(request.Blockers, ", ")))
}

// controlInternalFailureMessage is what a control request answers when it fails
// inside SchemaBot after the request was accepted for processing. The cause
// can carry DSN or host fragments, storage or driver text, or an engine RPC
// error, so it goes to the server log and never to the requester. The request
// may already have been recorded, so the message tells the requester to check
// the schema change before sending it again. Planning a rollback records no
// request, so for it the message says no rollback was started.
func controlInternalFailureMessage(opName string, apply *storage.Apply) string {
	subject := opName + " failed"
	if apply != nil {
		subject += " for apply " + apply.ApplyIdentifier
	}
	effect := "The request may already be recorded, so check the schema change's status before sending it again."
	if opName == "rollback plan" {
		effect = "No rollback was started."
	}
	return subject + ": SchemaBot hit an internal error. " + effect +
		" The cause is in the SchemaBot server log."
}

// controlNotAttemptedMessage is what a control request answers when SchemaBot
// fails to load the apply or its routing before it attempts the operation. The
// cause goes to the server log. Nothing was recorded, so the requester can send
// the request again.
func controlNotAttemptedMessage(operation, applyIdentifier string) string {
	return fmt.Sprintf("The %s was not attempted for apply %q because of an internal SchemaBot error, so nothing was changed. "+
		"Retry in a moment. If it keeps failing, the cause is in the SchemaBot server log.",
		strings.ReplaceAll(operation, "_", "-"), applyIdentifier)
}

// controlMissingDeploymentMessage is what a control request answers when the
// stored apply has no deployment to route it to. Nothing was changed, and
// sending it again meets the same record, so it does not suggest a retry.
func controlMissingDeploymentMessage(operation, applyIdentifier string) string {
	return fmt.Sprintf("The %s was not attempted for apply %q because SchemaBot has no deployment recorded for it, so nothing was changed. "+
		"Sending it again will fail the same way. The apply is in the SchemaBot server log.",
		strings.ReplaceAll(operation, "_", "-"), applyIdentifier)
}

// AuthoredControlFailureMessage returns the text a control error shows the
// requester, which SchemaBot wrote and which carries the next step. A typed
// HTTP failure, such as the engine-unavailable 503, shows the message it was
// built with, and a terminal control error shows its shown text. It reads the
// text from the typed error itself, so anything an outer wrap added stays out
// of it. It reports false for an error with no such text, whose own text can
// carry storage, driver, or engine detail and belongs in the server log, so a
// PR comment names the failure in words of its own instead.
func AuthoredControlFailureMessage(err error) (string, bool) {
	if httpErr, ok := errors.AsType[*controlOperationHTTPError](err); ok {
		return httpErr.err.Error(), true
	}
	terminalErr, ok := errors.AsType[*terminalControlError](err)
	if !ok || terminalErr.shown == "" {
		return "", false
	}
	return terminalErr.shown, true
}

// writeControlError logs and writes an HTTP error for a control operation.
// A 5xx answer carries a fixed message, because the error behind it is not
// SchemaBot's to show a requester, unless SchemaBot wrote the message itself;
// a 5xx answer also keeps its error code, so a client can tell a retryable
// engine-unavailable 503 apart. A rejection carries its own text.
func (s *Service) writeControlError(w http.ResponseWriter, opName string, apply *storage.Apply, err error) {
	if s.writeChangeGateError(w, opName, err) {
		return
	}
	status := controlOperationHTTPStatus(err)
	attrs := []any{"error", err}
	if apply != nil {
		attrs = append(attrs, apply.LogAttrs()...)
	}
	if status >= http.StatusInternalServerError {
		s.logger.Error(opName+" failed", attrs...)
		// The code is what tells a client that an engine-unavailable 503 is
		// worth retrying.
		code := ControlOperationErrorCode(err)
		if authored, ok := AuthoredControlFailureMessage(err); ok {
			s.writeErrorCode(w, status, code, opName+" failed: "+authored)
			return
		}
		s.writeErrorCode(w, status, code, controlInternalFailureMessage(opName, apply))
	} else {
		s.logger.Warn(opName+" rejected", attrs...)
		code := ControlOperationErrorCode(err)
		s.writeErrorCode(w, status, code, rejectionMessage(opName, code, err))
	}
}

func (s *Service) rejectControlIfStopPending(ctx context.Context, opName string, apply *storage.Apply) error {
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return fmt.Errorf("control request store is not available")
	}
	for _, controlOp := range []storage.ControlOperation{storage.ControlOperationStop, storage.ControlOperationCancel} {
		controlReq, err := controlStore.GetPending(ctx, apply.ID, controlOp)
		if err != nil {
			return fmt.Errorf("load pending %s control request for apply %s before %s: %w", controlOp, apply.ApplyIdentifier, opName, err)
		}
		if controlReq == nil {
			continue
		}
		logEvent := storage.LogEventStopRequested
		if controlOp == storage.ControlOperationCancel {
			logEvent = storage.LogEventCancelRequested
		}
		s.logControlOperationForApply(ctx, apply, controlReq.RequestedBy, logEvent,
			fmt.Sprintf("Pending %s request blocked %s", controlOp, opName))
		return controlConflictf("schema change has a pending %s request, so %s is blocked until %s is processed", controlOp, opName, controlOp)
	}
	return nil
}

// rejectStartSentBeforeLatestStop refuses a start sent before the apply's
// latest stop, which the operator sent after it to keep the apply stopped
// (CO-4). A start can reach the server after a stop sent later than it, such
// as a PR comment delivered late, so the order they were sent in decides,
// not the order they arrived in. A zero sentAt is a start sent now, and a
// stop request that records no sent time, or that failed, refuses nothing.
func (s *Service) rejectStartSentBeforeLatestStop(ctx context.Context, apply *storage.Apply, caller string, sentAt time.Time) error {
	if sentAt.IsZero() {
		return nil
	}
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return fmt.Errorf("control request store is not available")
	}
	stop, err := controlStore.GetByOperation(ctx, apply.ID, storage.ControlOperationStop)
	if err != nil {
		return fmt.Errorf("load stop control request for apply %s before start: %w", apply.ApplyIdentifier, err)
	}
	if stop == nil {
		s.logger.Debug("start has no stop to compare with: the apply was never stopped",
			append(apply.LogAttrs(), "requested_by", caller)...)
		return nil
	}
	if stop.Status == storage.ControlRequestFailed {
		s.logger.Debug("start is not compared with the apply's stop: the stop failed, so it did not stop the apply",
			append(apply.LogAttrs(), "requested_by", caller)...)
		return nil
	}
	stopSentAt, found, err := stop.StopSentAt()
	if err != nil {
		return fmt.Errorf("read when the latest stop of apply %s was sent before start: %w", apply.ApplyIdentifier, err)
	}
	if !found {
		s.logger.Debug("start is not compared with the apply's stop: the stop records no sent time",
			append(apply.LogAttrs(), "requested_by", caller)...)
		return nil
	}
	if !storage.StartSentNoLaterThanStop(sentAt, stopSentAt) {
		return nil
	}
	s.logger.Info("start rejected: the apply's latest stop was sent after it",
		append(apply.LogAttrs(), "requested_by", caller, "start_sent_at", sentAt, "stop_sent_at", stopSentAt, "stopped_by", stop.RequestedBy)...)
	return errStartSupersededByStop()
}

// authorizeControlRequest runs the per-database authorization for a control
// request against the apply it names. Requests in the control tier also
// admit the database's control groups; any other request needs a write grant.
func (s *Service) authorizeControlRequest(w http.ResponseWriter, r *http.Request, operation string, apply *storage.Apply) bool {
	if auth.TierForRequest(r.Method, r.URL.Path) == auth.TierControl {
		return s.authorizeDirectControl(w, r, operation, apply.Database, apply.Environment)
	}
	return s.authorizeDirectWrite(w, r, operation, apply.Database, apply.Environment)
}

// decodeControlRequest decodes a control request (stop, start, cutover,
// cancel, release, revert, skip-revert), loads the apply record, authorizes
// the caller against the apply's database, and returns a Tern client using the
// deployment stored on that apply. Control operations are scoped by apply_id +
// environment; the database is derived from storage so callers cannot target a
// different database than the one originally planned — which is also why
// per-database authorization happens here, after the target resolves, and not
// in the middleware. operation is the control operation name, used for
// authorization decisions and metrics.
func (s *Service) decodeControlRequest(w http.ResponseWriter, r *http.Request, operation string, dest any,
	applyID, environment *string) (tern.Client, *storage.Apply, string, bool) {

	if err := decodeStrictJSONBody(r, dest); err != nil {
		s.writeBodyDecodeError(w, err)
		return nil, nil, "", false
	}
	*environment = storage.CanonicalKey(*environment)
	if *applyID == "" {
		s.writeError(w, http.StatusBadRequest, "apply_id is required")
		return nil, nil, "", false
	}
	if *environment == "" {
		s.writeError(w, http.StatusBadRequest, "environment is required")
		return nil, nil, "", false
	}

	applyIdentifier := *applyID
	if s.storage == nil {
		s.logger.Error("storage not available for control request", "path", r.URL.Path, "operation", operation, "apply_id", applyIdentifier, "environment", *environment)
		s.writeError(w, http.StatusInternalServerError, controlNotAttemptedMessage(operation, applyIdentifier))
		return nil, nil, "", false
	}
	applyStore := s.storage.Applies()
	if applyStore == nil {
		s.logger.Error("apply store not available for control request", "path", r.URL.Path, "operation", operation, "apply_id", applyIdentifier, "environment", *environment)
		s.writeError(w, http.StatusInternalServerError, controlNotAttemptedMessage(operation, applyIdentifier))
		return nil, nil, "", false
	}
	apply, err := applyStore.GetByApplyIdentifier(r.Context(), applyIdentifier)
	if err != nil {
		s.logger.Error("failed to load apply for control request", "path", r.URL.Path, "operation", operation, "apply_id", applyIdentifier, "environment", *environment, "error", err)
		s.writeError(w, http.StatusInternalServerError, controlNotAttemptedMessage(operation, applyIdentifier))
		return nil, nil, "", false
	}
	if apply == nil {
		s.writeErrorCode(w, http.StatusNotFound, apitypes.ErrCodeNotFound, applyNotFoundMessage(applyIdentifier))
		return nil, nil, "", false
	}
	resolvedApplyID := ternApplyIDForStoredApply(apply)
	if apply.Environment != *environment {
		s.writeError(w, http.StatusBadRequest,
			fmt.Sprintf("apply %q belongs to environment %q, not %q", applyIdentifier, apply.Environment, *environment))
		return nil, nil, "", false
	}
	if !s.authorizeControlRequest(w, r, operation, apply) {
		return nil, nil, "", false
	}
	deployment, err := storedDeploymentForApply(apply)
	if err != nil {
		s.logger.Error("control request apply is missing stored deployment metadata",
			append(apply.LogAttrs(),
				"operation", operation, "path", r.URL.Path, "error", err)...)
		s.writeError(w, http.StatusInternalServerError, controlMissingDeploymentMessage(operation, applyIdentifier))
		return nil, nil, "", false
	}

	client, err := s.TernClient(deployment, apply.Environment)
	if err != nil {
		s.logger.Error("failed to create Tern client",
			append(apply.LogAttrs(),
				"operation", operation, "error", err)...)
		failure := controlTernClientFailure(apply, deployment, err)
		s.writeErrorCode(w, controlOperationHTTPStatus(failure), ControlOperationErrorCode(failure), failure.Error())
		return nil, nil, "", false
	}

	return client, apply, resolvedApplyID, true
}

// controlTarget resolves the apply, environment check, and Tern client for an
// in-process control request. The environment is folded with the same function
// the HTTP prelude uses, so a spelling that one entry point accepts is accepted
// by the other.
func (s *Service) controlTarget(ctx context.Context, operation, applyIdentifier, environment string) (tern.Client, *storage.Apply, string, error) {
	environment = storage.CanonicalKey(environment)
	if applyIdentifier == "" {
		return nil, nil, "", controlHTTPErrorf(http.StatusBadRequest, "apply_id is required")
	}
	if environment == "" {
		return nil, nil, "", controlHTTPErrorf(http.StatusBadRequest, "environment is required")
	}
	if s.storage == nil {
		s.logger.Error("storage not available for control request", "operation", operation, "apply_id", applyIdentifier, "environment", environment)
		return nil, nil, "", fmt.Errorf("storage is not available")
	}
	applyStore := s.storage.Applies()
	if applyStore == nil {
		s.logger.Error("apply store not available for control request", "operation", operation, "apply_id", applyIdentifier, "environment", environment)
		return nil, nil, "", fmt.Errorf("apply store is not available")
	}
	apply, err := applyStore.GetByApplyIdentifier(ctx, applyIdentifier)
	if err != nil {
		s.logger.Error("failed to load apply for control request", "operation", operation, "apply_id", applyIdentifier, "environment", environment, "error", err)
		return nil, nil, "", fmt.Errorf("failed to look up apply %q: %w", applyIdentifier, err)
	}
	if apply == nil {
		return nil, nil, "", controlHTTPCodeErrorf(http.StatusNotFound, apitypes.ErrCodeNotFound, "%s", applyNotFoundMessage(applyIdentifier))
	}
	if apply.Environment != environment {
		return nil, apply, "", controlHTTPErrorf(http.StatusBadRequest,
			"apply %q belongs to environment %q, not %q", applyIdentifier, apply.Environment, environment)
	}
	deployment, err := storedDeploymentForApply(apply)
	if err != nil {
		s.logger.Error("control request apply is missing stored deployment metadata",
			append(apply.LogAttrs(),
				"operation", operation, "error", err)...)
		return nil, apply, "", &terminalControlError{err: err, shown: controlMissingDeploymentMessage(operation, applyIdentifier)}
	}
	client, err := s.TernClient(deployment, apply.Environment)
	if err != nil {
		s.logger.Error("failed to create Tern client",
			append(apply.LogAttrs(),
				"operation", operation, "error", err)...)
		return nil, apply, "", controlTernClientFailure(apply, deployment, err)
	}
	return client, apply, ternApplyIDForStoredApply(apply), nil
}

// controlEngineUnavailableMessage is what a control request answers when the
// Tern client for its apply's deployment cannot be built. The cause can carry
// DSN or host fragments, so it goes to the server log and never to the
// requester. It is used only for a failure that a later attempt can clear,
// such as a secrets backend call that failed.
const controlEngineUnavailableMessage = "SchemaBot could not connect to the schema change engine for this deployment. " +
	"Retry in a moment. If it keeps failing, the cause is in the SchemaBot server log."

// controlTernClientFailure maps a failure to obtain the Tern client for an
// apply's deployment to the error a control request answers with.
//
// A deployment that is not in the server configuration is a 404 with the
// deployment-not-found code, which the requester cannot repair by retrying.
// Its message is built from the apply's own database, deployment, and
// environment, never from the failure's text, so nothing a later wrap adds to
// that text can reach the requester.
//
// A configuration entry that can never produce a client (errTernClientConfig)
// is terminal too: a 500 with no retry code, telling the requester that an
// operator has to fix the server configuration. Its message is built the same
// way, from the apply alone.
//
// Any other failure means a call that can succeed later did not, such as a
// secrets backend lookup for the DSN or token. That is a 503 with the
// engine-unavailable code, which clients treat as retryable. Nothing is
// recorded for a request answered this way, so a retry cannot wedge an apply,
// and a caller that retries must bound its attempts.
func controlTernClientFailure(apply *storage.Apply, deployment string, err error) error {
	if errors.Is(err, errTernDeploymentNotConfigured) {
		return controlHTTPCodeErrorf(http.StatusNotFound, apitypes.ErrCodeDeploymentNotFound,
			"no tern client configured for database %q (deployment=%q, environment=%q) — add this database to the server config",
			apply.Database, deployment, apply.Environment)
	}
	if errors.Is(err, errTernClientConfig) {
		return terminalControlf("the server configuration for database %q (deployment=%q, environment=%q) cannot produce a client for the schema change engine, so retrying will not help. "+
			"The cause is in the SchemaBot server log. Fix it in the server config",
			apply.Database, deployment, apply.Environment)
	}
	return controlHTTPCodeErrorf(http.StatusServiceUnavailable, apitypes.ErrCodeEngineUnavailable,
		"%s", controlEngineUnavailableMessage)
}

// ternApplyIDForStoredApply returns the identifier that a Tern RPC expects for
// an apply-scoped control or progress request.
//
// HTTP callers use SchemaBot's apply_identifier. In remote gRPC mode,
// SchemaBot queues work locally first; after the operator dispatches it, Tern
// returns its own apply ID and SchemaBot stores that value as external_id.
// Subsequent RPCs to remote Tern must use external_id. In local mode, the API
// layer and LocalClient share storage, so external_id stays empty and the
// apply_identifier is already the Tern-facing ID.
func ternApplyIDForStoredApply(apply *storage.Apply) string {
	if apply.ExternalID != "" {
		return apply.ExternalID
	}
	return apply.ApplyIdentifier
}

// immediateControlReach says whether an immediate control attempt can address
// an apply on the data plane, and when it cannot, why not.
type immediateControlReach int

const (
	// immediateControlAddressable means the apply row holds the ID the data
	// plane knows the apply by. Local Tern shares SchemaBot's storage and its
	// apply_identifier, so a local apply is always addressable.
	immediateControlAddressable immediateControlReach = iota
	// immediateControlUndispatched means the apply has not been sent to remote
	// Tern, so no remote apply exists to address.
	immediateControlUndispatched
	// immediateControlHeldByOperation means the apply has been sent to remote
	// Tern and its remote apply ID is recorded on an operation row, not on the
	// apply. A drive under the operation lease records it there, and that drive
	// resolves which ID its control calls carry.
	immediateControlHeldByOperation
	// immediateControlDispatchUnknown means the operation rows could not be
	// read, so whether the apply has been sent is not known.
	immediateControlDispatchUnknown
)

// immediateControlReachFor reports whether an immediate control attempt has an
// apply to address. Remote Tern names an apply by the ID it returns at
// dispatch, which SchemaBot stores as external_id, so until that ID is on the
// apply row nothing the handler holds identifies the apply to the data plane:
// SchemaBot's own apply_identifier is unknown there, and an empty ID is
// refused. The durable control request already recorded is then the only path
// to the apply, and the immediate attempt is skipped rather than sent to fail.
//
// An empty external_id on the apply row does not by itself mean the apply is
// unsent: a drive under the operation lease records the remote ID on its
// operation row and leaves the apply row empty. The operation rows are read so
// the reason given for the skip is the true one.
func (s *Service) immediateControlReachFor(ctx context.Context, client tern.Client, apply *storage.Apply, operation, caller string) immediateControlReach {
	if !client.IsRemote() || apply.ExternalID != "" {
		return immediateControlAddressable
	}
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		s.logger.Warn("could not read apply operations to tell whether the apply has been sent to remote Tern; immediate "+operation+" skipped and the durable request remains pending for the apply owner",
			append(apply.LogAttrs(), "requested_by", caller, "error", err)...)
		return immediateControlDispatchUnknown
	}
	for _, op := range ops {
		if op.RemoteApplyID() != "" {
			s.logger.Info("immediate "+operation+" skipped because the remote apply ID is recorded on the apply's operation and not on the apply; the drive that owns the operation delivers the durable request",
				append(apply.LogAttrs(), "requested_by", caller, "apply_operation_id", op.ID, "operation_deployment", op.Deployment)...)
			return immediateControlHeldByOperation
		}
	}
	s.logger.Info("immediate "+operation+" skipped because the apply has not been sent to remote Tern yet, so there is no remote apply to address; durable request remains pending for the apply owner",
		append(apply.LogAttrs(), "requested_by", caller)...)
	return immediateControlUndispatched
}

// CutoverRequest is the HTTP request body for POST /api/cutover.
type CutoverRequest struct {
	ApplyID     string `json:"apply_id"`
	Environment string `json:"environment"`
	Caller      string `json:"caller,omitempty"`
	// Override is the reason to ask for a freeze override when a freeze
	// refuses the cutover. At most 500 characters after trimming.
	Override string `json:"override,omitempty"`
}

// handleCutover handles POST /api/cutover requests.
func (s *Service) handleCutover(w http.ResponseWriter, r *http.Request) {
	var req CutoverRequest
	client, apply, ternApplyID, ok := s.decodeControlRequest(w, r, "cutover", &req, &req.ApplyID, &req.Environment)
	if !ok {
		return
	}
	override, ok := s.overrideReasonFromRequest(w, r, req.Override)
	if !ok {
		return
	}
	if override != "" && !s.authorizeControlOverride(w, r, "cutover", apply) {
		return
	}

	resp, httpStatus, err := s.executeCutoverForApply(r.Context(), client, apply, ternApplyID, req.Caller, override, "")
	if err != nil {
		s.writeControlError(w, "cutover", apply, s.withholdOverrideOffer(r, apply, err))
		return
	}
	s.writeJSON(w, httpStatus, resp)
}

// ExecuteCutover records durable cutover intent for an apply. The operator
// owner is responsible for completing cutover against the data plane.
func (s *Service) ExecuteCutover(ctx context.Context, req apitypes.ControlRequest) (*apitypes.ControlResponse, error) {
	client, apply, ternApplyID, err := s.controlTarget(ctx, "cutover", req.ApplyID, req.Environment)
	if err != nil {
		return nil, err
	}
	resp, _, err := s.executeCutoverForApply(ctx, client, apply, ternApplyID, req.Caller, strings.TrimSpace(req.Override), req.CommandID)
	return resp, err
}

// executeCutoverForApply records durable cutover intent for an apply. The
// returned HTTP status is meaningful only when err == nil; every error path
// returns a zero status, and callers must derive the response status from the
// error (e.g. via writeControlError).
//
// A non-empty commandID names the operator command the cutover carries. A
// re-send of a command that already settled the cutover answers with that
// outcome and records nothing, and a re-send while its cutover is still
// pending answers as already requested. Both are answered before any check of
// the apply's current state, since that state can be the command's own effect,
// so a failed cutover is never retried without the operator asking again. A
// later command that finds an earlier one's cutover pending is answered as
// already requested and joins it, so its own re-send is answered the same way
// (joinPendingCutoverCommand); when that cutover settled before the join, the
// command is answered with its outcome as already handled. A cutover recorded
// without a command, such as one sent over the HTTP route, keeps the command
// the request already names when it re-arms it
// (storage.ControlRequestStore.RequestPending), so a later re-send of that
// command still finds the retry's outcome.
func (s *Service) executeCutoverForApply(ctx context.Context, client tern.Client, apply *storage.Apply, ternApplyID, caller, override, commandID string) (*apitypes.ControlResponse, int, error) {
	caller = resolveCaller(ctx, caller)
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		err := fmt.Errorf("control request store is not available")
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
		return nil, 0, err
	}
	if commandID != "" {
		resp, httpStatus, err := s.repeatedCutoverCommandResponse(ctx, controlStore, apply, caller, commandID)
		if err != nil {
			metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
			return nil, 0, err
		}
		if resp != nil {
			return resp, httpStatus, nil
		}
	}
	if err := s.rejectControlIfStopPending(ctx, "cutover", apply); err != nil {
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, controlMetricStatus(err))
		return nil, 0, err
	}
	controlReq, err := controlStore.GetPending(ctx, apply.ID, storage.ControlOperationCutover)
	if err != nil {
		err := fmt.Errorf("load pending cutover control request for apply %s: %w", apply.ApplyIdentifier, err)
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
		return nil, 0, err
	}
	if controlReq != nil {
		if err := s.rejectPendingCutoverMissingMembers(ctx, apply, controlReq, caller); err != nil {
			return nil, 0, err
		}
		settled, err := s.joinPendingCutoverCommand(ctx, controlStore, apply, controlReq.Revision, commandID)
		if err != nil {
			metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
			return nil, 0, err
		}
		if settled != nil {
			resp, httpStatus := s.settledCutoverResponse(apply, settled, commandID)
			return resp, httpStatus, nil
		}
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "success")
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventCutoverTriggered,
			"Cutover requested by user while cutover request already pending")
		s.logger.Info("cutover request already pending",
			append(apply.LogAttrs(),
				"requested_by", caller, "original_requested_by", controlReq.RequestedBy)...)
		s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
		return &apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, http.StatusAccepted, nil
	}
	multiOp, err := s.applyHasMultipleOperations(ctx, apply)
	if err != nil {
		err := fmt.Errorf("check operation count for apply %s before cutover: %w", apply.ApplyIdentifier, err)
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
		return nil, 0, err
	}
	readiness, err := s.cutoverRequestReadiness(ctx, client, apply, ternApplyID, multiOp)
	if err != nil {
		err := fmt.Errorf("check cutover readiness for apply %s: %w", apply.ApplyIdentifier, err)
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
		return nil, 0, err
	}
	// One member's cutover in progress does not make the request redundant
	// for the rest of a multi-operation apply: under an ordered policy another
	// member can be parked and free to cut over at the same time. The turn is
	// decided before the in-progress answer, so the request lands on that
	// member, and the in-progress answer is left for when nothing is.
	var turn cutoverTurn
	if multiOp && (readiness == cutoverRequestReady || readiness == cutoverRequestAlreadyInProgress) {
		turn, err = s.cutoverTurnForRequest(ctx, apply)
		if err != nil {
			err := fmt.Errorf("check cutover order for apply %s: %w", apply.ApplyIdentifier, err)
			metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
			return nil, 0, err
		}
		if hold := turn.hold; hold != nil {
			s.logger.Info("cutover request rejected because an earlier member holds every parked member",
				append(apply.LogAttrs(),
					"requested_by", caller,
					"parked_member", hold.parked,
					"blocking_member", hold.blocker,
					"blocking_state", hold.blockerState)...)
			err := controlConflictf("%s", hold.message())
			metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "rejected")
			return nil, 0, err
		}
		if turn.notReady != "" {
			s.logger.Info("cutover request rejected because not every member of a deferred apply waits at its cutover",
				append(apply.LogAttrs(), "requested_by", caller, "reason", turn.notReady)...)
			err := controlConflictf("%s", turn.notReady)
			metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "rejected")
			return nil, 0, err
		}
		switch {
		case len(turn.takers) > 0:
			readiness = cutoverRequestReady
		case turn.inProgress:
			readiness = cutoverRequestAlreadyInProgress
		}
	}
	if readiness == cutoverRequestAlreadyInProgress {
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "success")
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventCutoverTriggered,
			"Cutover requested by user while cutover already in progress")
		s.logger.Info("cutover request accepted because cutover is already in progress",
			append(apply.LogAttrs(),
				"requested_by", caller)...)
		return &apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyInProgress}, http.StatusAccepted, nil
	}
	if readiness == cutoverRequestRecovering {
		s.logger.Info("cutover request rejected while apply is recovering",
			append(apply.LogAttrs(),
				"requested_by", caller)...)
		err := controlConflictf("schema change is recovering after restart. Cutover will be available once recovery completes")
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "rejected")
		return nil, 0, err
	}
	if readiness == cutoverRequestNotReady {
		err := controlConflictf("schema change is not waiting for cutover (current state: %s)", apply.State)
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "rejected")
		return nil, 0, err
	}
	// The change gates run only for a cutover this command would start: a
	// request already pending or a cutover in progress was answered above.
	admitCtx, overridden, err := s.checkChangeGatesForApply(ctx, changeGateCheckpointCutover, apply, caller, override)
	if err != nil {
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, controlMetricStatus(err))
		return nil, 0, err
	}
	cutoverReq := &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: caller,
	}
	if len(turn.takers) > 0 {
		// Bind the request to the members that take it, so this one command
		// cuts over each member free to cut over now and cannot pass on to a
		// member that becomes free later.
		metadata, err := storage.CutoverRequestSetMetadata(operationIDs(turn.takers))
		if err != nil {
			err := fmt.Errorf("bind cutover request for apply %s to its members: %w", apply.ApplyIdentifier, err)
			metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
			return nil, 0, err
		}
		cutoverReq.Metadata = metadata
	}
	recorded, alreadyPending, err := s.recordCutoverRequest(admitCtx, controlStore, apply, cutoverReq, commandID)
	if isFreezeAdmissionRefusal(err) {
		err := s.changeGateAdmissionError(ctx, changeGateCheckpointCutover, apply.Environment, err)
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
		return nil, 0, err
	}
	if err != nil {
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
		return nil, 0, err
	}
	// The command settled its cutover between the reads above and the write.
	if !alreadyPending && recorded.Status != storage.ControlRequestPending {
		resp, httpStatus := s.settledCutoverResponse(apply, recorded, commandID)
		return resp, httpStatus, nil
	}
	ownPending, err := recorded.PendingForControlCommand(commandID)
	if err != nil {
		err := fmt.Errorf("check whether command %s holds the pending cutover for apply %s: %w", commandID, apply.ApplyIdentifier, err)
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
		return nil, 0, err
	}
	if alreadyPending && !ownPending {
		// Another command was recorded first, bound to the members free when
		// it was issued. This one is acknowledged by it only if it covers
		// every member free now.
		if err := s.rejectPendingCutoverMissingMembers(ctx, apply, recorded, caller); err != nil {
			return nil, 0, err
		}
	}
	metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "success")
	message := "Cutover requested by user"
	if alreadyPending {
		message = "Cutover requested by user while cutover request already pending"
	}
	s.logControlOperationForApply(ctx, apply, caller, storage.LogEventCutoverTriggered, message)
	s.logFreezeOverrideForApply(ctx, apply, caller, storage.LogEventCutoverTriggered, overridden)
	s.logger.Info("cutover request queued for operator",
		append(apply.LogAttrs(),
			"requested_by", caller)...)
	s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
	if alreadyPending {
		return &apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, http.StatusAccepted, nil
	}
	return &apitypes.ControlResponse{Accepted: true}, http.StatusOK, nil
}

// repeatedCutoverCommandResponse answers a re-send of the cutover command
// commandID, or returns a nil response when the command has not been recorded.
// A command that settled the cutover is answered with that outcome. One whose
// cutover is still pending is answered as already requested, without the
// member check a different command's pending cutover gets: the members it is
// bound to are the ones this command chose.
func (s *Service) repeatedCutoverCommandResponse(ctx context.Context, controlStore storage.ControlRequestStore, apply *storage.Apply, caller, commandID string) (*apitypes.ControlResponse, int, error) {
	existing, err := controlStore.GetByOperation(ctx, apply.ID, storage.ControlOperationCutover)
	if err != nil {
		return nil, 0, fmt.Errorf("load cutover control request for apply %s to check command %s: %w", apply.ApplyIdentifier, commandID, err)
	}
	settled, err := existing.SettledByControlCommand(commandID)
	if err != nil {
		return nil, 0, fmt.Errorf("check whether command %s settled the cutover control request for apply %s: %w", commandID, apply.ApplyIdentifier, err)
	}
	if settled {
		resp, httpStatus := s.settledCutoverResponse(apply, existing, commandID)
		return resp, httpStatus, nil
	}
	pending, err := existing.PendingForControlCommand(commandID)
	if err != nil {
		return nil, 0, fmt.Errorf("check whether command %s holds the pending cutover for apply %s: %w", commandID, apply.ApplyIdentifier, err)
	}
	if !pending {
		s.logger.Debug("cutover command has not been recorded; handling it as a new command",
			append(apply.LogAttrs(), "command_id", commandID)...)
		return nil, 0, nil
	}
	metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "success")
	s.logger.Info("cutover command re-sent while its cutover request is pending; answering as already requested",
		append(apply.LogAttrs(), "command_id", commandID, "requested_by", caller, "original_requested_by", existing.RequestedBy)...)
	s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
	return &apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, http.StatusAccepted, nil
}

// recordCutoverRequest records a pending cutover request. A non-empty
// commandID is recorded on the request, which is then recorded once per
// command (storage.ControlRequestStore.RequestPendingCommand): when the
// command already settled the row, the settled row is returned as it is.
func (s *Service) recordCutoverRequest(ctx context.Context, controlStore storage.ControlRequestStore, apply *storage.Apply, cutoverReq *storage.ApplyControlRequest, commandID string) (*storage.ApplyControlRequest, bool, error) {
	if commandID == "" {
		recorded, alreadyPending, err := controlStore.RequestPending(ctx, cutoverReq)
		if err != nil {
			return nil, false, fmt.Errorf("record cutover control request for apply %s: %w", apply.ApplyIdentifier, err)
		}
		return recorded, alreadyPending, nil
	}
	metadata, err := storage.WithControlCommandID(cutoverReq.Metadata, commandID)
	if err != nil {
		return nil, false, fmt.Errorf("record command %s on cutover control request for apply %s: %w", commandID, apply.ApplyIdentifier, err)
	}
	cutoverReq.Metadata = metadata
	recorded, alreadyPending, err := controlStore.RequestPendingCommand(ctx, cutoverReq)
	if err != nil {
		return nil, false, fmt.Errorf("record cutover control request for command %s on apply %s: %w", commandID, apply.ApplyIdentifier, err)
	}
	return recorded, alreadyPending, nil
}

// joinPendingCutoverCommand records commandID on the cutover request it read
// as pending at revision observed, when it is the latest command to reach it
// (storage.ApplyControlRequest.TakesControlCommand). Once that cutover
// settles, a re-send of the command finds it settled by the command and is
// answered with its outcome, rather than reading as a new command that re-arms
// a failed cutover the operator did not ask to retry. The write is made under
// the request's row lock and changes only its metadata, so it never re-arms a
// cutover. A request that names no command, such as one sent over the HTTP
// route, has nothing to record.
//
// A cutover that settled after the read still records the command and is
// returned, so the caller answers this command with that outcome. A request
// re-armed since the read is a later cutover, bound to members this command
// was never checked against, and is left alone.
func (s *Service) joinPendingCutoverCommand(ctx context.Context, controlStore storage.ControlRequestStore, apply *storage.Apply, observed int64, commandID string) (*storage.ApplyControlRequest, error) {
	if commandID == "" {
		return nil, nil
	}
	record, err := controlStore.RecordCommandOnObserved(ctx, apply.ID, storage.ControlOperationCutover, observed, commandID)
	if err != nil {
		return nil, fmt.Errorf("record command %s on the pending cutover control request for apply %s: %w", commandID, apply.ApplyIdentifier, err)
	}
	attrs := append(apply.LogAttrs(), "command_id", commandID, "observed_revision", observed)
	switch {
	case record.Outcome == storage.CommandRequestMissing:
		s.logger.Warn("pending cutover control request disappeared before this command could join it; answering as already requested without recording the command", attrs...)
		return nil, nil
	case record.Outcome == storage.CommandRevisionMoved:
		s.logger.Info("cutover control request was re-armed by a later cutover since this command read it; the command is not recorded on it",
			append(attrs, "revision", record.Request.Revision)...)
		return nil, nil
	case record.Request.Status != storage.ControlRequestPending:
		s.logger.Warn("cutover control request settled between this command's read and its join; answering the command with that outcome as already handled",
			append(attrs, "status", record.Request.Status, "recorded", record.Outcome == storage.CommandRecorded)...)
		return record.Request, nil
	case record.Outcome == storage.CommandRecorded:
		s.logger.Info("cutover command joined the pending cutover control request", attrs...)
	default:
		s.logger.Info("cutover command not recorded on the pending cutover control request: it carries the same, an earlier, or an unordered command", attrs...)
	}
	return nil, nil
}

// settledCutoverResponse answers a re-send of a cutover command that already
// settled the cutover with that outcome. It records no control event and wakes
// no driver, since the operator asked once and that request already ran. A
// cutover that failed is answered as not accepted, so the re-send reads as the
// failure it was rather than as a cutover that will run.
func (s *Service) settledCutoverResponse(apply *storage.Apply, settled *storage.ApplyControlRequest, commandID string) (*apitypes.ControlResponse, int) {
	s.logger.Info("cutover command already settled; answering with its outcome instead of running the cutover again",
		append(apply.LogAttrs(), "command_id", commandID, "request_status", settled.Status)...)
	resp := &apitypes.ControlResponse{
		Accepted: settled.Status != storage.ControlRequestFailed,
		Status:   apitypes.ControlStatusAlreadyHandled,
	}
	if settled.Status == storage.ControlRequestFailed {
		resp.ErrorMessage = settled.ErrorMessage
	}
	return resp, http.StatusAccepted
}

// rejectPendingCutoverMissingMembers refuses a cutover that a pending cutover
// would acknowledge without carrying: the pending request is bound to the
// members that were free when it was issued, and a member free now that it
// does not name would never be cut over by it. A pending request bound to no
// member is taken by whichever member's drive reaches it, as it always was. A
// deferred apply with a member that has not reached its cutover is refused as
// a first cutover would be.
func (s *Service) rejectPendingCutoverMissingMembers(ctx context.Context, apply *storage.Apply, pending *storage.ApplyControlRequest, caller string) error {
	boundIDs, err := pending.CutoverOperationIDs()
	if err != nil {
		err := fmt.Errorf("read the members the pending cutover of apply %s is bound to: %w", apply.ApplyIdentifier, err)
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
		return err
	}
	if len(boundIDs) == 0 {
		return nil
	}
	turn, err := s.cutoverTurnForRequest(ctx, apply)
	if err != nil {
		err := fmt.Errorf("check cutover order for apply %s: %w", apply.ApplyIdentifier, err)
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "error")
		return err
	}
	if turn.notReady != "" {
		s.logger.Info("cutover request rejected because not every member of a deferred apply waits at its cutover",
			append(apply.LogAttrs(), "requested_by", caller, "original_requested_by", pending.RequestedBy, "reason", turn.notReady)...)
		metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "rejected")
		return controlConflictf("%s", turn.notReady)
	}
	var missing []string
	for _, op := range turn.takers {
		if !slices.Contains(boundIDs, op.ID) {
			missing = append(missing, cutoverOperationName(op))
		}
	}
	if len(missing) == 0 {
		return nil
	}
	s.logger.Info("cutover request rejected because the pending cutover does not include every member free to cut over",
		append(apply.LogAttrs(), "requested_by", caller, "original_requested_by", pending.RequestedBy,
			"cutover_operation_ids", boundIDs, "not_included", missing)...)
	metrics.RecordControlOperation(ctx, "cutover", apply.Database, apply.Deployment, apply.Environment, "rejected")
	return controlConflictf("a cutover sent earlier is still pending and does not include %s. Run cutover again once it settles", strings.Join(missing, ", "))
}

type cutoverRequestReadiness int

const (
	cutoverRequestNotReady cutoverRequestReadiness = iota
	cutoverRequestReady
	cutoverRequestAlreadyInProgress
	cutoverRequestRecovering
)

func (s *Service) cutoverRequestReadiness(ctx context.Context, client tern.Client, apply *storage.Apply, ternApplyID string, multiOp bool) (cutoverRequestReadiness, error) {
	// The stored state is authoritative over the remote data plane: a schema
	// change SchemaBot has already ended cannot be cut over, whatever the remote
	// still reports.
	if state.IsTerminalApplyState(apply.State) {
		s.logger.Info("cutover request rejected because the schema change has already ended",
			apply.LogAttrs()...)
		return cutoverRequestNotReady, nil
	}
	if state.IsState(apply.State, state.Apply.WaitingForCutover) {
		return cutoverRequestReady, nil
	}
	if state.IsState(apply.State, state.Apply.CuttingOver) {
		return cutoverRequestAlreadyInProgress, nil
	}
	if state.IsState(apply.State, state.Apply.Recovering) {
		return cutoverRequestRecovering, nil
	}
	// A multi-operation apply has no single remote data-plane apply id, so a
	// remote probe keyed on one ternApplyID would report at most one operation's
	// readiness. Derive readiness from the stored task rows below, which span
	// every operation of the apply, and let the operator drive cutover per
	// operation.
	if !multiOp && client != nil && client.IsRemote() && ternApplyID != "" {
		progress, err := client.Progress(ctx, &ternv1.ProgressRequest{
			ApplyId:     ternApplyID,
			Environment: apply.Environment,
		})
		if err != nil {
			return cutoverRequestNotReady, fmt.Errorf("check remote apply %s before cutover: %w", apply.ApplyIdentifier, err)
		}
		remoteState := tern.ProtoStateToStorage(progress.State)
		if state.IsState(remoteState, state.Apply.WaitingForCutover) {
			return cutoverRequestReady, nil
		}
		if state.IsState(remoteState, state.Apply.Recovering) {
			return cutoverRequestRecovering, nil
		}
		if state.IsState(remoteState, state.Apply.CuttingOver) {
			return cutoverRequestReady, nil
		}
		return cutoverRequestNotReady, nil
	}
	if !state.IsRunningApplyState(apply.State) {
		return cutoverRequestNotReady, nil
	}
	taskStore := s.storage.Tasks()
	if taskStore == nil {
		return cutoverRequestNotReady, fmt.Errorf("task store is not available")
	}
	tasks, err := taskStore.GetByApplyID(ctx, apply.ID)
	if err != nil {
		return cutoverRequestNotReady, fmt.Errorf("load tasks for apply %s before cutover: %w", apply.ApplyIdentifier, err)
	}
	readyForCutover := false
	for _, task := range tasks {
		if state.IsState(task.State, state.Task.CuttingOver) {
			return cutoverRequestAlreadyInProgress, nil
		}
		if state.IsState(task.State, state.Task.WaitingForCutover) {
			readyForCutover = true
		}
	}
	if readyForCutover {
		return cutoverRequestReady, nil
	}
	return cutoverRequestNotReady, nil
}

// cutoverTurnHold names the members of an ordered rollout when a cutover
// request has no member that could take it: the first parked member, and the
// earlier member whose state holds it.
type cutoverTurnHold struct {
	parked           string
	blocker          string
	blockerState     string
	blockerOnFailure string
}

// message is the refusal an operator reads: which member holds the cutover,
// its state, and what lets the rollout go on from there (storage
// CutoverBlocker). An earlier target of the same deployment holds only in a
// state the rollout halts on, so each of those cases names the one action
// that clears it; an earlier deployment holds until it has completed, so the
// default case names the member to wait for.
func (h *cutoverTurnHold) message() string {
	switch h.blockerState {
	case state.ApplyOperation.Failed:
		next := "Stop the schema change, or fix the failure and apply again"
		if h.blockerOnFailure == storage.OnFailurePause {
			next = "Release the rollout to continue past it, or stop the schema change"
		}
		return fmt.Sprintf("cutover is held: %s failed ahead of %s, and on_failure %s holds every later cutover. %s",
			h.blocker, h.parked, h.blockerOnFailure, next)
	case state.ApplyOperation.FailedRetryable:
		return fmt.Sprintf("cutover is held: %s is retrying a failure ahead of %s. Run cutover again once %s recovers",
			h.blocker, h.parked, h.blocker)
	case state.ApplyOperation.Stopped:
		return fmt.Sprintf("cutover is held: %s is stopped ahead of %s. Start the schema change to resume it, or cancel it",
			h.blocker, h.parked)
	case state.ApplyOperation.Cancelled, state.ApplyOperation.Reverted:
		return fmt.Sprintf("cutover is held: %s was %s ahead of %s, so later members do not run their cutover. Stop the schema change and apply again",
			h.blocker, h.blockerState, h.parked)
	default:
		return fmt.Sprintf("cutover follows deployment order: %s is in an earlier deployment than %s and is %s. Run cutover again once %s has completed",
			h.blocker, h.parked, h.blockerState, h.blocker)
	}
}

// cutoverTurn is the intake's answer for a cutover request on a
// multi-operation apply. takers are the parked operations whose cutover has
// not started and that no earlier member holds, which the request is bound
// to: every such operation of an apply that deferred its cutover, so one
// command cuts over each member free to cut over when it was issued, and the
// first of them otherwise. hold is set instead when an earlier member holds
// every such operation.
// inProgress reports, under an ordered policy with no taker and no hold, that
// a member's cutover has already started, so the request has nothing left to
// start. All are unset when the cutover of an apply that did not defer it is
// unordered, or when no member is parked by task evidence, which leaves the
// decision to the caller's readiness check.
type cutoverTurn struct {
	takers     []*storage.ApplyOperation
	hold       *cutoverTurnHold
	inProgress bool
	// notReady refuses the request on an apply that deferred its cutover
	// while an operation free to cut over has not reached it.
	notReady string
}

// cutoverTurnForRequest decides which member of a multi-operation apply that
// has a member parked at cutover may take a cutover request now. The request is
// apply-level and only a parked member no earlier member holds may take it
// (the drive's own gate, operationCutoverRequestTurn in pkg/tern), so
// accepting one while an earlier member holds every parked member would queue
// it for a consumer that is not there yet. A parked member under an unordered
// cutover policy takes an unbound request as it always has, unless the apply
// deferred its cutover: the shards of one member drive in parallel under every
// policy, so they all park, and the request is bound to each of them. The turn
// is decided by storage CutoverBlocker, the rule the automatic cutover claim
// follows.
func (s *Service) cutoverTurnForRequest(ctx context.Context, apply *storage.Apply) (cutoverTurn, error) {
	opStore := s.storage.ApplyOperations()
	ops, err := opStore.ListByApply(ctx, apply.ID)
	if err != nil {
		return cutoverTurn{}, fmt.Errorf("list apply operations for apply %s: %w", apply.ApplyIdentifier, err)
	}
	taskStore := s.storage.Tasks()
	if taskStore == nil {
		return cutoverTurn{}, fmt.Errorf("task store is not available")
	}
	tasks, err := taskStore.GetByApplyID(ctx, apply.ID)
	if err != nil {
		return cutoverTurn{}, fmt.Errorf("load tasks for apply %s: %w", apply.ApplyIdentifier, err)
	}
	tasksByOp := make(map[int64][]*storage.Task, len(ops))
	for _, task := range tasks {
		if task.ApplyOperationID == nil {
			continue
		}
		tasksByOp[*task.ApplyOperationID] = append(tasksByOp[*task.ApplyOperationID], task)
	}
	names := memberDisplayNames(ops)
	// An apply started with --defer-cutover holds every member until the
	// operator acts, so one command releases every member free to cut over,
	// the way the automatic cutover would have released each of them. Without
	// it a member waits only where the rollout parks it, and each command
	// cuts over the next member in turn.
	releasesEveryFreeMember := apply.GetOptions().DeferCutover
	var turn cutoverTurn
	cutoverStarted := false
	for i, op := range ops {
		if cutoverStartedOnTasks(tasksByOp[op.ID]) {
			cutoverStarted = true
			continue
		}
		if !parkedOnTasks(tasksByOp[op.ID]) {
			continue
		}
		if !storage.IsOrderedCutoverPolicy(op.CutoverPolicy) && !releasesEveryFreeMember {
			return cutoverTurn{}, nil
		}
		blocker, err := opStore.CutoverBlocker(ctx, op.ID)
		if err != nil {
			return cutoverTurn{}, fmt.Errorf("check cutover order for member %s of apply %s: %w", names[i], apply.ApplyIdentifier, err)
		}
		if blocker == nil {
			turn.takers = append(turn.takers, op)
			if !releasesEveryFreeMember {
				return cutoverTurn{takers: turn.takers}, nil
			}
			continue
		}
		if turn.hold == nil {
			turn.hold = &cutoverTurnHold{
				parked:           names[i],
				blocker:          memberDisplayName(ops, names, blocker),
				blockerState:     blocker.CutoverHoldState(tasksByOp[blocker.ID]),
				blockerOnFailure: blocker.OnFailure,
			}
		}
	}
	if releasesEveryFreeMember {
		waiting, notReached, err := deferredCutoverReadiness(ctx, opStore, ops, tasksByOp)
		if err != nil {
			return cutoverTurn{}, fmt.Errorf("check every member of apply %s waits at its cutover: %w", apply.ApplyIdentifier, err)
		}
		if len(notReached) > 0 {
			return cutoverTurn{notReady: deferredCutoverNotReadyMessage(waiting, notReached)}, nil
		}
	}
	if len(turn.takers) > 0 {
		return cutoverTurn{takers: turn.takers}, nil
	}
	if turn.hold == nil {
		turn.inProgress = cutoverStarted
	}
	return turn, nil
}

// operationIDs returns the identifiers of ops, in order.
func operationIDs(ops []*storage.ApplyOperation) []int64 {
	ids := make([]int64, 0, len(ops))
	for _, op := range ops {
		ids = append(ids, op.ID)
	}
	return ids
}

// parkedOnTasks reports whether an operation's tasks are parked at the
// cutover.
func parkedOnTasks(tasks []*storage.Task) bool {
	for _, task := range tasks {
		if state.IsState(task.State, state.Task.WaitingForCutover) {
			return true
		}
	}
	return false
}

// cutoverStartedOnTasks reports whether an operation's cutover has started:
// one of its tasks is cutting over. A request cuts over a member's remote
// apply as a whole, so a member that has started is not one a later request
// can take again.
func cutoverStartedOnTasks(tasks []*storage.Task) bool {
	for _, task := range tasks {
		if state.IsState(task.State, state.Task.CuttingOver) {
			return true
		}
	}
	return false
}

// memberDisplayNames resolves the operator-facing name of every operation of
// an apply, naming a member by deployment/target only where its deployment
// addresses several targets — the rule the PR comment labels members by.
func memberDisplayNames(ops []*storage.ApplyOperation) []string {
	members := make([]routing.ExecutionTarget, len(ops))
	for i, op := range ops {
		members[i] = routing.ExecutionTarget{Deployment: op.Deployment, Target: op.Target}
	}
	return routing.DisplayNames(members)
}

// memberDisplayName returns op's name from names, index-parallel to ops,
// falling back to its deployment when op is not among them.
func memberDisplayName(ops []*storage.ApplyOperation, names []string, op *storage.ApplyOperation) string {
	for i, candidate := range ops {
		if candidate.ID == op.ID {
			return names[i]
		}
	}
	return op.Deployment
}

// StopRequest is the HTTP request body for POST /api/stop.
type StopRequest struct {
	ApplyID     string `json:"apply_id"`
	Environment string `json:"environment"`
	Caller      string `json:"caller,omitempty"`
}

type stopControlRequestMetadata struct {
	StoppedCount int64 `json:"stopped_count,omitempty"`
	SkippedCount int64 `json:"skipped_count,omitempty"`
}

const stopResponseStatusAlreadyRequested = apitypes.ControlStatusAlreadyRequested

// stopResponseStatusLeftToClaimedDrive marks a stop recorded on a stopped apply
// whose operation a drive has already claimed. The parent stays stopped while
// that drive resumes the operation, so a stopped parent is no proof the stop
// landed, and only the drive may complete the stop. It never reaches the wire:
// the caller sees an ordinary pending stop.
const stopResponseStatusLeftToClaimedDrive = "left_to_claimed_drive"

// handleStop handles POST /api/stop requests.
// Records durable stop intent for the apply owner to process.
func (s *Service) handleStop(w http.ResponseWriter, r *http.Request) {
	var req StopRequest
	client, apply, ternApplyID, ok := s.decodeControlRequest(w, r, "stop", &req, &req.ApplyID, &req.Environment)
	if !ok {
		return
	}
	stopResp, httpStatus, err := s.executeStopForApply(r.Context(), client, apply, ternApplyID, req.Caller, time.Time{})
	if err != nil {
		s.writeControlError(w, "stop", apply, err)
		return
	}
	s.writeJSON(w, httpStatus, stopResp)
}

// ExecuteStop records durable stop intent for an apply. The operator owner is
// responsible for completing the stop if the immediate local attempt cannot.
func (s *Service) ExecuteStop(ctx context.Context, req apitypes.ControlRequest) (*apitypes.StopResponse, error) {
	client, apply, ternApplyID, err := s.controlTarget(ctx, "stop", req.ApplyID, req.Environment)
	if err != nil {
		return nil, err
	}
	resp, _, err := s.executeStopForApply(ctx, client, apply, ternApplyID, req.Caller, req.SentAt)
	return resp, err
}

// executeStopForApply records durable stop intent for an apply and attempts an
// immediate local stop. sentAt is when the operator sent the stop, or zero
// for now (apitypes.ControlRequest.SentAt). The returned HTTP status is
// meaningful only when err == nil; every error path returns a zero status, and
// callers must derive the response status from the error (e.g. via
// writeControlError).
func (s *Service) executeStopForApply(ctx context.Context, client tern.Client, apply *storage.Apply, ternApplyID, caller string, sentAt time.Time) (*apitypes.StopResponse, int, error) {
	caller = resolveCaller(ctx, caller)
	// SchemaBot's own stop of an apply whose deferred cutover can no longer
	// run is told apart by its caller: the drive tail leaves it for the settle
	// and retry expiry skips the apply. A stop sent under that caller would
	// hold the apply open with nothing to settle it, so it is refused.
	if caller == storage.EndedOperationStopCaller {
		s.logger.Warn("operator: refused a stop sent under the caller SchemaBot reserves for its own stop",
			append(apply.LogAttrs(), "caller", caller)...)
		metrics.RecordControlOperation(ctx, "stop", apply.Database, apply.Deployment, apply.Environment, "rejected")
		return nil, 0, controlHTTPErrorf(http.StatusBadRequest, "the caller %q is reserved for SchemaBot's own stop. Send the stop under your own name", caller)
	}
	// Status reads a stop sent under a freeze's caller as that freeze's stop,
	// so only the freeze may send one.
	if storage.IsFreezeStopCaller(caller) {
		s.logger.Warn("refused a stop sent under the caller SchemaBot reserves for a freeze's stop",
			append(apply.LogAttrs(), "caller", caller)...)
		metrics.RecordControlOperation(ctx, "stop", apply.Database, apply.Deployment, apply.Environment, "rejected")
		return nil, 0, controlHTTPErrorf(http.StatusBadRequest, "the caller %q is reserved for the stop a freeze issues. Send the stop under your own name", caller)
	}
	return s.stopApply(ctx, client, apply, ternApplyID, caller, sentAt)
}

// stopRefusal returns the operator-facing reason a stop of apply is refused,
// and the error code that names its remedy for a client that renders the
// command itself, or "" when the reason alone says what to do.
type stopRefusal func(s *Service, ctx context.Context, apply *storage.Apply) (code, reason string)

// stopRefusals maps every engine to how a stop of its schema change is
// refused, or to nil when the engine can stop. An engine with no stopped
// phase declines every stop, so accepting one would record an operator's
// command that can never take effect; the stop is refused before anything is
// recorded, with the remedy presentation.StopCommand offers.
// TestStopRefusalsClassifyEveryEngine keeps the map complete.
var stopRefusals = map[string]stopRefusal{
	storage.EngineSpirit: nil,
	storage.EngineStrata: nil,
	storage.EnginePlanetScale: func(*Service, context.Context, *storage.Apply) (string, string) {
		return "", "stop is not supported for this schema change. Use cancel to permanently cancel it"
	},
	storage.EnginePostgres: (*Service).postgresStopRefusal,
}

// stopRefusalForEngine reports whether a stop of apply is refused, with the
// operator-facing reason and the error code that names its remedy. An engine
// outside stopRefusals is left to decline the stop itself.
func (s *Service) stopRefusalForEngine(ctx context.Context, apply *storage.Apply) (code, reason string, refused bool) {
	refusal := stopRefusals[apply.Engine]
	if refusal == nil {
		return "", "", false
	}
	code, reason = refusal(s, ctx, apply)
	return code, reason, true
}

// postgresStopRefusal says why PostgreSQL refuses a stop and names what the
// operator can do instead, with this apply's ID and environment filled in:
// cancel for a concurrent index build that is its only statement, which is
// what the PR comment offers, and following its progress for anything else,
// which finishes on its own. The error code names the same remedy, so the CLI
// can render the command with the route the operator invoked it with and the
// PR comment can render it as a comment command or point at its progress
// comment. progress is named with --no-watch because a watching progress can
// stop or cancel the apply from its keys.
func (s *Service) postgresStopRefusal(ctx context.Context, apply *storage.Apply) (string, string) {
	cancel := fmt.Sprintf("`schemabot cancel %s -e %s`", apply.ApplyIdentifier, apply.Environment)
	progress := fmt.Sprintf("`schemabot progress %s -e %s --no-watch`", apply.ApplyIdentifier, apply.Environment)
	command, err := s.storedStopCommand(ctx, apply)
	if err != nil {
		s.logger.Warn("operator: could not read the apply's stored progress for a refused PostgreSQL stop; the refusal names the remedy for each kind of statement",
			append(apply.LogAttrs(), "error", err)...)
		return apitypes.ErrCodeStopUnsupported, "PostgreSQL can't pause a schema change. If it is a single index build, end it with " + cancel +
			". Anything else finishes on its own. To follow it: " + progress
	}
	if command == presentation.StopCommandCancel {
		return apitypes.ErrCodeStopUnsupportedCancel, "PostgreSQL can't pause an index build. To end it: " + cancel
	}
	return apitypes.ErrCodeStopUnsupportedFinishes, "PostgreSQL can't pause this schema change, and it finishes on its own. To follow it: " + progress
}

// storedStopCommand names the command presentation.StopCommand offers for
// apply from the progress its operations last persisted, which is what the PR
// comment offers too. An apply whose engine has published no progress yet
// gets presentation.StopCommandNone, as the comment does.
func (s *Service) storedStopCommand(ctx context.Context, apply *storage.Apply) (string, error) {
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return "", fmt.Errorf("list operations of apply %s: %w", apply.ApplyIdentifier, err)
	}
	for _, op := range ops {
		metadata, err := op.ParseProgressMetadata()
		if err != nil {
			return "", fmt.Errorf("read stored progress of apply %s operation %d: %w", apply.ApplyIdentifier, op.ID, err)
		}
		work, err := apitypes.ParseBuildWork(metadata)
		if err != nil {
			// The operation's name survives a malformed counter or lock wait,
			// and it is all the command depends on.
			s.logger.Warn("operator: part of the apply's stored build work is malformed; the stop command is read from the rest",
				append(op.LogAttrs(), "error", err)...)
		}
		step, err := apitypes.ParseProgressStep(metadata)
		if err != nil {
			return "", fmt.Errorf("read stored statement position of apply %s operation %d: %w", apply.ApplyIdentifier, op.ID, err)
		}
		if command := presentation.StopCommand(apply.Engine, work, step.StepsTotal); command == presentation.StopCommandCancel {
			return command, nil
		}
	}
	return presentation.StopCommandNone, nil
}

// stopApply records durable stop intent for an apply under a caller already
// resolved and checked, and attempts an immediate local stop. Its arguments
// and returns are those of executeStopForApply.
func (s *Service) stopApply(ctx context.Context, client tern.Client, apply *storage.Apply, ternApplyID, caller string, sentAt time.Time) (*apitypes.StopResponse, int, error) {
	// A finished schema change has nothing to stop on any engine, so that is
	// the answer, rather than an engine's reason it could not pause one that
	// is running. A stopped apply is not finished: a stop still withdraws a
	// start queued behind it (CO-4), so only the settled states answer here.
	if state.IsState(apply.State, state.SettledApplyStates...) {
		s.logger.Info("operator: refused a stop because the apply already finished",
			append(apply.LogAttrs(), "requested_by", caller)...)
		err := alreadyFinishedConflict(apply.State, "stop")
		metrics.RecordControlOperation(ctx, "stop", apply.Database, apply.Deployment, apply.Environment, controlMetricStatus(err))
		return nil, 0, err
	}
	if code, refusal, refused := s.stopRefusalForEngine(ctx, apply); refused {
		s.logger.Info("operator: refused a stop because the apply's engine has no stopped phase",
			append(apply.LogAttrs(), "requested_by", caller)...)
		metrics.RecordControlOperation(ctx, "stop", apply.Database, apply.Deployment, apply.Environment, "rejected")
		return nil, 0, controlHTTPCodeErrorf(http.StatusBadRequest, code, "%s", refusal)
	}
	resp, responseStatus, err := s.queueStopForApplyOwner(ctx, apply, caller, sentAt)
	if err != nil {
		metrics.RecordControlOperation(ctx, "stop", apply.Database, apply.Deployment, apply.Environment, controlMetricStatus(err))
		return nil, 0, err
	}
	metrics.RecordControlOperation(ctx, "stop", apply.Database, apply.Deployment, apply.Environment, controlStatus(resp.Accepted))
	if resp.Accepted {
		requester := "user"
		if freezeID, byFreeze := storage.FreezeFromStopCaller(caller); byFreeze {
			requester = "freeze " + freezeID
		}
		logMessage := "Stop requested by " + requester
		switch responseStatus {
		case stopResponseStatusAlreadyRequested:
			logMessage = "Stop requested by " + requester + " while stop request already pending"
		case apitypes.ControlStatusStartWithdrawn:
			logMessage = "Stop requested by " + requester + " withdrew the queued start. The schema change stays stopped"
		}
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested, logMessage)
		switch responseStatus {
		case apitypes.ControlStatusStartWithdrawn:
			s.logger.Info("immediate stop skipped because the stop withdrew a queued start and the apply is still stopped",
				append(apply.LogAttrs(),
					"requested_by", caller)...)
		case stopResponseStatusAlreadyRequested:
			s.logger.Info("immediate stop skipped because stop request is already pending",
				append(apply.LogAttrs(),
					"requested_by", caller)...)
		case stopResponseStatusLeftToClaimedDrive:
			s.logger.Info("immediate stop skipped because a drive already claimed an operation of the stopped apply; that drive completes the pending stop",
				append(apply.LogAttrs(),
					"requested_by", caller)...)
			responseStatus = ""
		default:
			s.tryImmediateStopAfterQueue(ctx, client, apply, ternApplyID, caller)
		}
		s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
	}

	httpStatus := http.StatusOK
	if responseStatus == stopResponseStatusAlreadyRequested {
		httpStatus = http.StatusAccepted
	}
	return &apitypes.StopResponse{
		Accepted:     resp.Accepted,
		ErrorMessage: apply.OperatorFacingMessage(resp.ErrorMessage),
		StoppedCount: resp.StoppedCount,
		SkippedCount: resp.SkippedCount,
		Status:       responseStatus,
	}, httpStatus, nil
}

// immediateStopCompletionFailedLogMessage is the apply log entry for an
// immediate stop the engine accepted but SchemaBot could not mark complete in
// its own storage.
const immediateStopCompletionFailedLogMessage = "Immediate stop accepted, but SchemaBot could not record it as complete. The durable stop request remains pending and the apply owner will retry it. If the apply does not reach stopped, check the server logs for this apply"

func (s *Service) tryImmediateStopAfterQueue(ctx context.Context, client tern.Client, apply *storage.Apply, ternApplyID, caller string) {
	// A multi-operation apply has no single data-plane apply id: each operation
	// drives against its own deployment with its own remote apply. An apply-scoped
	// immediate stop keyed on a single ternApplyID would stop at most one operation
	// and leave its siblings running. Skip the immediate attempt and let the
	// operator fan the durable stop request out to every operation and reconcile
	// the aggregate. The durable stop request is already queued at this point.
	if multiOp, err := s.applyHasMultipleOperations(ctx, apply); err != nil {
		s.logger.Warn("could not determine apply operation count; attempting single-deployment immediate stop",
			append(apply.LogAttrs(),
				"error", err)...)
	} else if multiOp {
		s.logger.Info("immediate stop skipped for multi-operation apply; operator will fan out the durable stop request per operation",
			append(apply.LogAttrs(),
				"requested_by", caller)...)
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
			"Stop queued. The operator will stop each deployment of this multi-deployment apply")
		return
	}
	if client == nil {
		s.logger.Warn("immediate stop not attempted because Tern client is unavailable; durable stop request remains pending for apply owner retry",
			append(apply.LogAttrs(),
				"requested_by", caller)...)
		return
	}
	switch s.immediateControlReachFor(ctx, client, apply, "stop", caller) {
	case immediateControlAddressable:
	case immediateControlUndispatched:
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
			"Stop queued. The apply has not been sent to the engine yet, so the apply owner completes the durable stop request")
		return
	case immediateControlHeldByOperation:
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
			"Stop queued. The apply owner delivers the durable stop request to the engine")
		return
	case immediateControlDispatchUnknown:
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
			"Stop queued. The apply owner completes the durable stop request")
		return
	}
	if client.IsRemote() {
		s.logger.Info("propagating stop request to remote Tern durable queue",
			append(apply.LogAttrs(),
				"tern_apply_id", ternApplyID, "requested_by", caller)...)
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
			"Stop request propagation to remote Tern durable queue started")
	}
	resp, err := client.Stop(ctx, &ternv1.StopRequest{
		ApplyId:     ternApplyID,
		Environment: apply.Environment,
		Caller:      caller,
	})
	if err != nil {
		s.logger.Warn("immediate stop failed; durable stop request remains pending for apply owner retry",
			append(apply.LogAttrs(),
				"tern_apply_id", ternApplyID, "requested_by", caller, "error", err)...)
		// The transport error is logged above with the identifiers that make it
		// triageable. The apply log is operator-facing, so it carries the outcome
		// rather than raw driver text naming hosts, addresses, or internals.
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
			"Immediate stop attempt failed. The durable stop request remains pending. See server logs")
		return
	}
	if resp == nil {
		s.logger.Warn("immediate stop returned nil response; durable stop request remains pending for apply owner retry",
			append(apply.LogAttrs(),
				"tern_apply_id", ternApplyID, "requested_by", caller)...)
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
			"Immediate stop attempt returned no response. The durable stop request remains pending")
		return
	}
	if !resp.Accepted {
		s.logger.Warn("immediate stop was not accepted; durable stop request remains pending for apply owner retry",
			append(apply.LogAttrs(),
				"tern_apply_id", ternApplyID, "requested_by", caller, "error_message", resp.ErrorMessage, "stopped_count", resp.StoppedCount, "skipped_count", resp.SkippedCount)...)
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
			fmt.Sprintf("Immediate stop attempt was not accepted. The durable stop request remains pending: %s", apply.OperatorFacingMessage(resp.ErrorMessage)))
		return
	}
	stopCompleted, err := s.completeImmediateStopRequestIfStopped(ctx, apply, caller)
	if err != nil {
		s.logger.Error("immediate stop accepted but durable stop request completion failed; durable stop request remains pending for apply owner retry",
			append(apply.LogAttrs(),
				"operation", "complete_immediate_stop", "tern_apply_id", ternApplyID, "requested_by", caller, "stopped_count", resp.StoppedCount, "skipped_count", resp.SkippedCount, "error", err)...)
		// The storage error is logged above with the identifiers that make it
		// triageable. The apply log is operator-facing, so it carries the outcome
		// and the next step rather than raw driver text naming hosts or addresses.
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
			immediateStopCompletionFailedLogMessage)
		return
	}
	if !stopCompleted {
		s.logger.Info("immediate stop accepted; durable apply owner will reconcile final stop state",
			append(apply.LogAttrs(),
				"tern_apply_id", ternApplyID, "requested_by", caller, "stopped_count", resp.StoppedCount, "skipped_count", resp.SkippedCount)...)
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
			"Immediate stop accepted. The apply owner will reconcile the final stop state")
		return
	}
	s.logger.Info("immediate stop accepted and durable stop request completed",
		append(apply.LogAttrs(),
			"tern_apply_id", ternApplyID, "requested_by", caller, "stopped_count", resp.StoppedCount, "skipped_count", resp.SkippedCount)...)
	s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStopRequested,
		"Immediate stop accepted and durable stop request completed")
}

func (s *Service) completeImmediateStopRequestIfStopped(ctx context.Context, apply *storage.Apply, caller string) (bool, error) {
	storedApply, err := s.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		return false, fmt.Errorf("load apply %s after immediate stop: %w", apply.ApplyIdentifier, err)
	}
	if storedApply == nil {
		return false, fmt.Errorf("load apply %s after immediate stop: %w", apply.ApplyIdentifier, storage.ErrApplyNotFound)
	}
	if !stopRequestCompletedByApplyState(storedApply.State) {
		s.logger.Info("immediate stop accepted but stored apply is not stopped; durable stop request remains pending for apply owner retry",
			append(storedApply.LogAttrs(),
				"requested_by", caller)...)
		return false, nil
	}
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return false, fmt.Errorf("control request store is not available")
	}
	if err := s.settleCutoverSupersededByStop(ctx, storedApply); err != nil {
		return false, err
	}
	if err := controlStore.CompletePending(ctx, apply.ID, storage.ControlOperationStop); err != nil {
		return false, fmt.Errorf("complete pending stop control request for apply %s after immediate stop: %w", apply.ApplyIdentifier, err)
	}
	return true, nil
}

// settleCutoverSupersededByStop answers the cutover still pending when the
// apply's stop took effect, so it cannot fire on the copy a later start
// resumes. Callers settle it before completing the stop request (CO-4): the
// pending stop keeps a drive from taking the cutover, so a failed settlement
// leaves the stop pending for the retry that settles it.
func (s *Service) settleCutoverSupersededByStop(ctx context.Context, apply *storage.Apply) error {
	if err := tern.SettlePendingCutoverAfterStop(ctx, s.storage, s.logger, apply); err != nil {
		return fmt.Errorf("settle pending cutover superseded by stop for apply %s: %w", apply.ApplyIdentifier, err)
	}
	return nil
}

func stopRequestCompletedByApplyState(applyState string) bool {
	return state.IsState(applyState, state.Apply.Stopped, state.Apply.Cancelled) || state.IsTerminalApplyState(applyState)
}

type cancelControlRequestMetadata struct {
	CancelledCount int64 `json:"cancelled_count,omitempty"`
	SkippedCount   int64 `json:"skipped_count,omitempty"`
}

const cancelResponseStatusAlreadyRequested = apitypes.ControlStatusAlreadyRequested

func (s *Service) handleCancel(w http.ResponseWriter, r *http.Request) {
	var req apitypes.ControlRequest
	client, apply, _, ok := s.decodeControlRequest(w, r, "cancel", &req, &req.ApplyID, &req.Environment)
	if !ok {
		return
	}
	resp, httpStatus, err := s.executeCancelForApply(r.Context(), client, apply, req.Caller)
	if err != nil {
		s.writeControlError(w, "cancel", apply, err)
		return
	}
	s.writeJSON(w, httpStatus, resp)
}

// ExecuteCancel records durable cancel intent for an apply. The apply owner is
// responsible for consuming the request from the per-apply processing loop.
func (s *Service) ExecuteCancel(ctx context.Context, req apitypes.ControlRequest) (*apitypes.CancelResponse, error) {
	client, apply, _, err := s.controlTarget(ctx, "cancel", req.ApplyID, req.Environment)
	if err != nil {
		return nil, err
	}
	resp, _, err := s.executeCancelForApply(ctx, client, apply, req.Caller)
	return resp, err
}

func (s *Service) executeCancelForApply(ctx context.Context, client tern.Client, apply *storage.Apply, caller string) (*apitypes.CancelResponse, int, error) {
	caller = resolveCaller(ctx, caller)
	if state.IsTerminalApplyState(apply.State) && !state.IsState(apply.State, state.Apply.Stopped) {
		metrics.RecordControlOperation(ctx, "cancel", apply.Database, apply.Deployment, apply.Environment, "rejected")
		return nil, 0, alreadyFinishedConflict(apply.State, "cancel")
	}
	resp, responseStatus, revision, err := s.queueCancelForApplyOwner(ctx, apply, caller)
	if err != nil {
		metrics.RecordControlOperation(ctx, "cancel", apply.Database, apply.Deployment, apply.Environment, controlMetricStatus(err))
		return nil, 0, err
	}
	metrics.RecordControlOperation(ctx, "cancel", apply.Database, apply.Deployment, apply.Environment, controlStatus(resp.Accepted))
	if resp.Accepted {
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventCancelRequested, "Cancel requested by user")
		s.tryImmediateCancel(ctx, client, apply, caller)
		s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
	}

	httpResp := &apitypes.CancelResponse{
		Accepted:       resp.Accepted,
		ErrorMessage:   apply.OperatorFacingMessage(resp.ErrorMessage),
		CancelledCount: resp.CancelledCount,
		SkippedCount:   resp.SkippedCount,
		Status:         responseStatus,
	}
	if resp.Accepted {
		httpResp.ControlRequestRevision = &revision
	}
	httpStatus := http.StatusOK
	if responseStatus == cancelResponseStatusAlreadyRequested {
		httpStatus = http.StatusAccepted
	}
	return httpResp, httpStatus, nil
}

// queueCancelForApplyOwner records the cancel, or joins the one already
// pending, and returns the revision of that request alongside the response, so
// a caller waiting on the outcome reads this request's settlement and not a
// later one recorded on the same row.
func (s *Service) queueCancelForApplyOwner(ctx context.Context, apply *storage.Apply, caller string) (*ternv1.CancelResponse, string, int64, error) {
	var pendingRevision int64
	resp, responseStatus, found, err := pendingControlResponseIfPresent(ctx, s, apply, storage.ControlOperationCancel, cancelResponseStatusAlreadyRequested,
		func(controlReq *storage.ApplyControlRequest) (*ternv1.CancelResponse, error) {
			pendingRevision = controlReq.Revision
			return cancelResponseFromControlRequest(controlReq)
		})
	if err != nil {
		return nil, "", 0, err
	}
	if found {
		return resp, responseStatus, pendingRevision, nil
	}
	tasks, err := s.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return nil, "", 0, fmt.Errorf("get tasks for apply %s: %w", apply.ApplyIdentifier, err)
	}
	cancelledCount, skippedCount := s.controlTableCounts(ctx, apply, tasks, "cancel")
	if cancelledCount == 0 && skippedCount == 0 {
		// The apply owns no task rows: it was queued before its first drive
		// created them, or it is a VSchema-only apply that never has any. The
		// apply row itself is still active work (the caller already rejected
		// terminal applies), so the durable request is recorded and the drive's
		// task-less settle path resolves it — refusing here would leave the
		// apply with no command that can end it.
		s.logger.Info("cancel requested for a task-less apply; recording the durable request for the task-less settle path",
			append(apply.LogAttrs(), "requested_by", caller)...)
	}
	controlReq, outcome, err := s.createCancelControlRequest(ctx, apply, caller, cancelledCount, skippedCount)
	if err != nil {
		return nil, "", 0, err
	}
	if outcome == controlRequestAlreadyPending {
		resp, err := cancelResponseFromControlRequest(controlReq)
		if err != nil {
			return nil, "", 0, err
		}
		return resp, cancelResponseStatusAlreadyRequested, controlReq.Revision, nil
	}
	return &ternv1.CancelResponse{Accepted: true, CancelledCount: cancelledCount, SkippedCount: skippedCount}, "", controlReq.Revision, nil
}

func (s *Service) createCancelControlRequest(ctx context.Context, apply *storage.Apply, caller string, cancelledCount, skippedCount int64) (*storage.ApplyControlRequest, controlRequestOutcome, error) {
	return s.createControlRequest(ctx, apply, storage.ControlOperationCancel, caller, "", cancelControlRequestMetadata{
		CancelledCount: cancelledCount,
		SkippedCount:   skippedCount,
	})
}

func cancelResponseFromControlRequest(controlReq *storage.ApplyControlRequest) (*ternv1.CancelResponse, error) {
	resp := &ternv1.CancelResponse{}
	if controlReq == nil {
		return resp, nil
	}
	metadata, err := decodeControlRequestMetadata[cancelControlRequestMetadata](controlReq, storage.ControlOperationCancel)
	if err != nil {
		return nil, err
	}
	resp.CancelledCount = metadata.CancelledCount
	resp.SkippedCount = metadata.SkippedCount
	applyControlRequestStatus(controlReq, storage.ControlOperationCancel,
		func() { resp.Accepted = true },
		func(msg string) { resp.ErrorMessage = msg })
	return resp, nil
}

// immediateCancelNotAcceptedMessage renders the apply-log line for a cancel the
// fast path attempted and the executing side did not accept. The reason is
// rewritten for the operator, who reads this on the PR timeline and cannot
// resolve a data-plane identifier. A refusal is not obliged to carry a reason,
// so the sentence stands on its own when none is given rather than trailing a
// colon into nothing.
func immediateCancelNotAcceptedMessage(apply *storage.Apply, errorMessage string) string {
	const notAccepted = "Immediate cancel attempt was not accepted. The durable cancel request remains pending"
	if errorMessage == "" {
		return notAccepted
	}
	return fmt.Sprintf("%s: %s", notAccepted, apply.OperatorFacingMessage(errorMessage))
}

func (s *Service) tryImmediateCancel(ctx context.Context, client tern.Client, apply *storage.Apply, caller string) {
	if multiOp, err := s.applyHasMultipleOperations(ctx, apply); err != nil {
		s.logger.Warn("could not determine apply operation count; attempting single-deployment immediate cancel",
			append(apply.LogAttrs(), "requested_by", caller, "error", err)...)
	} else if multiOp {
		s.logger.Info("immediate cancel skipped for multi-operation apply; operator will fan out the durable cancel request per operation",
			append(apply.LogAttrs(), "requested_by", caller)...)
		return
	}
	if client == nil {
		s.logger.Warn("immediate cancel not attempted because Tern client is unavailable; durable cancel request remains pending for apply owner retry",
			append(apply.LogAttrs(), "requested_by", caller)...)
		return
	}
	if s.immediateControlReachFor(ctx, client, apply, "cancel", caller) != immediateControlAddressable {
		return
	}
	ternApplyID := ternApplyIDForStoredApply(apply)
	resp, err := client.Cancel(ctx, &ternv1.CancelRequest{ApplyId: ternApplyID, Environment: apply.Environment, Caller: caller})
	if err != nil {
		s.logger.Warn("immediate cancel failed; durable cancel request remains pending for apply owner retry",
			append(apply.LogAttrs(), "tern_apply_id", ternApplyID, "requested_by", caller, "error", err)...)
		return
	}
	if resp == nil {
		s.logger.Warn("immediate cancel returned nil response; durable cancel request remains pending for apply owner retry",
			append(apply.LogAttrs(), "tern_apply_id", ternApplyID, "requested_by", caller)...)
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventCancelRequested,
			"Immediate cancel attempt returned no response. The durable cancel request remains pending")
		return
	}
	if !resp.Accepted {
		s.logger.Warn("immediate cancel was not accepted; durable cancel request remains pending for apply owner retry",
			append(apply.LogAttrs(), "tern_apply_id", ternApplyID, "requested_by", caller, "error_message", resp.ErrorMessage, "cancelled_count", resp.CancelledCount, "skipped_count", resp.SkippedCount)...)
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventCancelRequested,
			immediateCancelNotAcceptedMessage(apply, resp.ErrorMessage))
		return
	}
	cancelCompleted, err := s.completeImmediateCancelRequestIfCancelled(ctx, apply, caller)
	if err != nil {
		s.logger.Warn("immediate cancel accepted but durable cancel request completion check failed; durable cancel request remains pending for apply owner retry",
			append(apply.LogAttrs(), "tern_apply_id", ternApplyID, "requested_by", caller, "error", err)...)
		return
	}
	if !cancelCompleted {
		s.logger.Info("immediate cancel accepted; durable apply owner will reconcile final cancel state",
			append(apply.LogAttrs(), "tern_apply_id", ternApplyID, "requested_by", caller, "cancelled_count", resp.CancelledCount, "skipped_count", resp.SkippedCount)...)
		return
	}
	s.logger.Info("immediate cancel accepted and durable cancel request completed",
		append(apply.LogAttrs(), "tern_apply_id", ternApplyID, "requested_by", caller, "cancelled_count", resp.CancelledCount, "skipped_count", resp.SkippedCount)...)
}

func (s *Service) completeImmediateCancelRequestIfCancelled(ctx context.Context, apply *storage.Apply, caller string) (bool, error) {
	storedApply, err := s.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		return false, fmt.Errorf("load apply %s after immediate cancel: %w", apply.ApplyIdentifier, err)
	}
	if storedApply == nil {
		return false, fmt.Errorf("load apply %s after immediate cancel: %w", apply.ApplyIdentifier, storage.ErrApplyNotFound)
	}
	if !state.IsState(storedApply.State, state.Apply.Cancelled) {
		s.logger.Info("immediate cancel accepted but stored apply is not cancelled; durable cancel request remains pending for apply owner retry",
			append(storedApply.LogAttrs(), "requested_by", caller)...)
		return false, nil
	}
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return false, fmt.Errorf("control request store is not available")
	}
	if err := controlStore.CompletePending(ctx, apply.ID, storage.ControlOperationCancel); err != nil {
		return false, fmt.Errorf("complete pending cancel control request for apply %s after immediate cancel: %w", apply.ApplyIdentifier, err)
	}
	return true, nil
}

// queueStopForApplyOwner records the stop for the apply's driver to deliver.
// sentAt is when the stop was sent, or zero for now; the stop request records
// it, so a start sent before it is refused (rejectStartSentBeforeLatestStop).
func (s *Service) queueStopForApplyOwner(ctx context.Context, apply *storage.Apply, caller string, sentAt time.Time) (*ternv1.StopResponse, string, error) {
	if sentAt.IsZero() {
		sentAt = time.Now().UTC()
	}
	resp, responseStatus, found, err := s.pendingStopResponseIfPresent(ctx, apply)
	if err != nil {
		return nil, "", err
	}
	if found {
		current, err := s.joinPendingStop(ctx, apply, caller, sentAt)
		if err != nil {
			return nil, "", err
		}
		if current == nil {
			return resp, responseStatus, nil
		}
		apply = current
	}
	tasks, err := s.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return nil, "", fmt.Errorf("get tasks for apply %s: %w", apply.ApplyIdentifier, err)
	}
	stoppedCount, skippedCount := s.controlTableCounts(ctx, apply, tasks, "stop")
	if state.IsState(apply.State, state.Apply.Stopped) {
		resp, responseStatus, resumed, err := s.stopQueuedStart(ctx, apply, caller, stoppedCount, skippedCount, sentAt)
		if err != nil || resumed == nil {
			return resp, responseStatus, err
		}
		apply = resumed
	}
	if state.IsTerminalApplyState(apply.State) {
		return nil, "", alreadyFinishedConflict(apply.State, "stop")
	}
	if stoppedCount == 0 && skippedCount == 0 {
		// The apply owns no task rows: it was queued before its first drive
		// created them, or it is a VSchema-only apply that never has any. The
		// apply row itself is still active work (a terminal apply was rejected
		// above), so the durable request is recorded and the drive's task-less
		// settle path resolves it — refusing here would leave the apply with no
		// stop command that can park it.
		s.logger.Info("stop requested for a task-less apply; recording the durable request for the task-less settle path",
			append(apply.LogAttrs(), "requested_by", caller)...)
	}
	supersedesStart, err := tern.StopSupersedesPendingStart(ctx, s.storage, s.logger, apply, caller)
	if err != nil {
		return nil, "", err
	}
	controlReq, outcome, err := s.createStopControlRequest(ctx, apply, caller, stoppedCount, skippedCount, sentAt, supersedesStart)
	if err != nil {
		return nil, "", err
	}
	if outcome == controlRequestAlreadyPending {
		resp, err := stopResponseFromControlRequest(controlReq)
		if err != nil {
			return nil, "", err
		}
		current, err := s.joinPendingStop(ctx, apply, caller, sentAt)
		if err != nil {
			return nil, "", err
		}
		if current == nil {
			return resp, stopResponseStatusAlreadyRequested, nil
		}
		// The recursion ends: each pass reaches here only when another stop
		// was pending when this one read it and settled before this stop's
		// sent time reached it, so another pass needs a fresh stop recorded
		// and settled in that window.
		return s.queueStopForApplyOwner(ctx, current, caller, sentAt)
	}
	return &ternv1.StopResponse{
		Accepted:     true,
		StoppedCount: stoppedCount,
		SkippedCount: skippedCount,
	}, "", nil
}

// stopQueuedStart answers a stop on a stopped apply. The apply is stopped, but
// an operator's start may be queued behind it that no driver has acted on yet,
// and the stop must win over that start (CO-4): it withdraws the start in the
// same write that records the stop, so no claim can resume the apply. With no
// start queued there is nothing to stop and the stop is refused (CO-6), but
// the same write records when it was sent, so a start sent before it is still
// refused.
//
// A claim may resume the apply between the caller's read and the write, which
// leaves the start to the drive it resumed. resumed is then the reloaded apply,
// for the caller to stop along the path for a running one; otherwise the stop
// is answered here and resumed is nil.
func (s *Service) stopQueuedStart(ctx context.Context, apply *storage.Apply, caller string, stoppedCount, skippedCount int64, sentAt time.Time) (*ternv1.StopResponse, string, *storage.Apply, error) {
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return nil, "", nil, fmt.Errorf("control request store is not available")
	}
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return nil, "", nil, fmt.Errorf("list apply_operations for stopped apply %s before stopping its queued start: %w", apply.ApplyIdentifier, err)
	}
	operationLease, err := tern.ApplyDrivesUnderOperationLease(ctx, s.storage, apply, ops)
	if err != nil {
		return nil, "", nil, fmt.Errorf("decide drive mode of stopped apply %s before stopping its queued start: %w", apply.ApplyIdentifier, err)
	}
	metadata, err := stopRequestMetadata(apply, stoppedCount, skippedCount, sentAt)
	if err != nil {
		return nil, "", nil, err
	}
	_, outcome, err := controlStore.StopQueuedStart(ctx, &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStop,
		Status:      storage.ControlRequestPending,
		RequestedBy: caller,
		Metadata:    metadata,
	}, operationLease)
	if err != nil {
		return nil, "", nil, fmt.Errorf("record stop against the queued start of stopped apply %s: %w", apply.ApplyIdentifier, err)
	}
	attrs := append(apply.LogAttrs(), "requested_by", caller, "operation_lease", operationLease, "outcome", string(outcome))
	switch outcome {
	case storage.QueuedStartWithdrawn:
		s.logger.Info("stop withdrew the queued start of a stopped apply; the apply stays stopped", attrs...)
		if s.OnQueuedStartWithdrawn != nil {
			s.OnQueuedStartWithdrawn(apply, caller)
		} else {
			s.logger.Debug("no PR is told the queued start was withdrawn: no GitHub surface is registered on this server", attrs...)
		}
		return &ternv1.StopResponse{Accepted: true, StoppedCount: stoppedCount, SkippedCount: skippedCount}, apitypes.ControlStatusStartWithdrawn, nil, nil
	case storage.QueuedStartStopPending:
		s.logger.Info("stop withdrew the queued start of a stopped apply and is pending for the drive that already claimed an operation", attrs...)
		return &ternv1.StopResponse{Accepted: true, StoppedCount: stoppedCount, SkippedCount: skippedCount}, stopResponseStatusLeftToClaimedDrive, nil, nil
	case storage.QueuedStartNone:
		// StopQueuedStart recorded this stop's sent time under the apply
		// lock: it is still the latest stop sent, so a start sent before it
		// that arrives later leaves the apply stopped.
		s.logger.Info("stop rejected: the apply is already stopped and no start is queued; its sent time is recorded", attrs...)
		return nil, "", nil, controlConflictCodef(apitypes.ErrCodeAlreadyStopped, "schema change is already stopped")
	case storage.QueuedStartApplyNotStopped:
		resumed, err := s.storage.Applies().Get(ctx, apply.ID)
		if err != nil {
			return nil, "", nil, fmt.Errorf("reload apply %s after a claim resumed it: %w", apply.ApplyIdentifier, err)
		}
		if resumed == nil {
			return nil, "", nil, fmt.Errorf("reload apply %s after a claim resumed it: apply not found", apply.ApplyIdentifier)
		}
		s.logger.Info("stop found the apply already resumed by a claim; stopping it as a running apply",
			append(resumed.LogAttrs(), "requested_by", caller)...)
		return nil, "", resumed, nil
	default:
		return nil, "", nil, fmt.Errorf("record stop against the queued start of stopped apply %s: unknown outcome %q", apply.ApplyIdentifier, outcome)
	}
}

// controlRequestOutcome is what recording a control request did.
type controlRequestOutcome int

const (
	// controlRequestRecorded means this call recorded the request, pending
	// for a driver to act on.
	controlRequestRecorded controlRequestOutcome = iota
	// controlRequestAlreadyPending means an earlier request for the operation
	// is still pending, so nothing new was recorded.
	controlRequestAlreadyPending
	// controlRequestSettledByCommand means the operator command the request
	// names already settled the operation's row, which is returned as it is.
	// Recording it again would run, or retry, the command a second time
	// without the operator asking. Only a call that names a command gets it.
	controlRequestSettledByCommand
)

// createControlRequest marshals metadata and records a pending control request
// for the given operation, keeping the per-operation create helpers to a single
// descriptor call instead of duplicating the store/marshal/record boilerplate.
// A non-empty commandID names the operator command the request carries, and is
// recorded once per command (storage.ControlRequestStore.RequestPendingCommand).
func (s *Service) createControlRequest(ctx context.Context, apply *storage.Apply, op storage.ControlOperation, caller, commandID string, metadata any) (*storage.ApplyControlRequest, controlRequestOutcome, error) {
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return nil, controlRequestRecorded, fmt.Errorf("control request store is not available")
	}
	metadataJSON, err := json.Marshal(metadata)
	if err != nil {
		return nil, controlRequestRecorded, fmt.Errorf("marshal %s control request metadata for apply %s: %w", op, apply.ApplyIdentifier, err)
	}
	req := &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   op,
		Status:      storage.ControlRequestPending,
		RequestedBy: caller,
		Metadata:    metadataJSON,
	}
	if commandID == "" {
		controlReq, alreadyPending, err := controlStore.RequestPending(ctx, req)
		if err != nil {
			return nil, controlRequestRecorded, fmt.Errorf("record %s control request for apply %s: %w", op, apply.ApplyIdentifier, err)
		}
		return controlReq, pendingControlRequestOutcome(alreadyPending), nil
	}
	req.Metadata, err = storage.WithControlCommandID(metadataJSON, commandID)
	if err != nil {
		return nil, controlRequestRecorded, fmt.Errorf("record command %s on %s control request for apply %s: %w", commandID, op, apply.ApplyIdentifier, err)
	}
	controlReq, alreadyPending, err := controlStore.RequestPendingCommand(ctx, req)
	if err != nil {
		return nil, controlRequestRecorded, fmt.Errorf("record %s control request for command %s on apply %s: %w", op, commandID, apply.ApplyIdentifier, err)
	}
	// RequestPendingCommand returns a settled row only when this command
	// settled it, and tells that answer apart by the row's status alone.
	if !alreadyPending && controlReq.Status != storage.ControlRequestPending {
		return controlReq, controlRequestSettledByCommand, nil
	}
	return controlReq, pendingControlRequestOutcome(alreadyPending), nil
}

// pendingControlRequestOutcome reads the alreadyPending answer of a store write
// that leaves the request pending.
func pendingControlRequestOutcome(alreadyPending bool) controlRequestOutcome {
	if alreadyPending {
		return controlRequestAlreadyPending
	}
	return controlRequestRecorded
}

// settledControlRequestForCommand returns the apply's request for op when the
// operator command commandID already settled it
// (storage.ApplyControlRequest.SettledByControlCommand), or nil when the command
// has not run. A re-send of a command that ran answers with its outcome before
// any check of the apply's current state, since that state is the command's
// own effect.
func (s *Service) settledControlRequestForCommand(ctx context.Context, apply *storage.Apply, op storage.ControlOperation, commandID string) (*storage.ApplyControlRequest, error) {
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return nil, fmt.Errorf("control request store is not available")
	}
	existing, err := controlStore.GetByOperation(ctx, apply.ID, op)
	if err != nil {
		return nil, fmt.Errorf("load %s control request for apply %s to check command %s: %w", op, apply.ApplyIdentifier, commandID, err)
	}
	settled, err := existing.SettledByControlCommand(commandID)
	if err != nil {
		return nil, fmt.Errorf("check whether command %s settled the %s control request for apply %s: %w", commandID, op, apply.ApplyIdentifier, err)
	}
	if !settled {
		s.logger.Debug("control command has not settled its request; handling it as a new command",
			append(apply.LogAttrs(), "operation", op, "command_id", commandID)...)
		return nil, nil
	}
	return existing, nil
}

// createStopControlRequest records the stop. When supersedesStart is set, the
// apply's pending start is completed in the same transaction, so a failed stop
// write leaves that start deliverable.
func (s *Service) createStopControlRequest(ctx context.Context, apply *storage.Apply, caller string, stoppedCount, skippedCount int64, sentAt time.Time, supersedesStart bool) (*storage.ApplyControlRequest, controlRequestOutcome, error) {
	metadataJSON, err := stopRequestMetadata(apply, stoppedCount, skippedCount, sentAt)
	if err != nil {
		return nil, controlRequestRecorded, err
	}
	if !supersedesStart {
		return s.createControlRequest(ctx, apply, storage.ControlOperationStop, caller, "", json.RawMessage(metadataJSON))
	}
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return nil, controlRequestRecorded, fmt.Errorf("control request store is not available")
	}
	controlReq, alreadyPending, err := controlStore.RequestPendingSuperseding(ctx, &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStop,
		Status:      storage.ControlRequestPending,
		RequestedBy: caller,
		Metadata:    metadataJSON,
	}, storage.ControlOperationStart)
	if err != nil {
		return nil, controlRequestRecorded, fmt.Errorf("record stop control request superseding the pending start for apply %s: %w", apply.ApplyIdentifier, err)
	}
	return controlReq, pendingControlRequestOutcome(alreadyPending), nil
}

// stopRequestMetadata encodes what a stop request records: the tables the
// stop acts on and leaves alone, and when the stop was sent.
func stopRequestMetadata(apply *storage.Apply, stoppedCount, skippedCount int64, sentAt time.Time) ([]byte, error) {
	counts, err := json.Marshal(stopControlRequestMetadata{StoppedCount: stoppedCount, SkippedCount: skippedCount})
	if err != nil {
		return nil, fmt.Errorf("marshal stop control request metadata for apply %s: %w", apply.ApplyIdentifier, err)
	}
	metadata, _, err := storage.WithStopSentAt(counts, sentAt)
	if err != nil {
		return nil, fmt.Errorf("record when the stop of apply %s was sent: %w", apply.ApplyIdentifier, err)
	}
	return metadata, nil
}

// joinPendingStop records a stop that found the apply's stop already pending on
// that request (recordStopInEffectSentAt) and returns nil when the request was
// still pending, so the stop is answered as already requested. The request
// may have settled after it was read and before this stop's sent time reached
// it, and a start ordered against its earlier time may have been queued, or
// even claimed, in between. Then it returns the apply as it stands now, which
// the caller stops as it would any stop, so the start does not outlive a stop
// sent after it (CO-4).
func (s *Service) joinPendingStop(ctx context.Context, apply *storage.Apply, caller string, sentAt time.Time) (*storage.Apply, error) {
	joined, err := s.recordStopInEffectSentAt(ctx, apply, caller, sentAt)
	if err != nil {
		return nil, err
	}
	if joined {
		return nil, nil
	}
	current, err := s.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("reload apply %s after the stop it joined settled: %w", apply.ApplyIdentifier, err)
	}
	if current == nil {
		return nil, fmt.Errorf("reload apply %s after the stop it joined settled: apply not found", apply.ApplyIdentifier)
	}
	s.logger.Info("the pending stop this stop joined settled before its sent time was recorded; stopping the apply as it stands now",
		append(current.LogAttrs(), "requested_by", caller)...)
	return current, nil
}

// recordStopInEffectSentAt records sentAt on the apply's stop request for a
// stop that wrote no request of its own because a stop was already pending.
// (A stop of an apply already stopped with no start queued is recorded by
// StopQueuedStart, under the apply lock.) It is still the latest stop the operator sent, so a start sent before it
// is refused (rejectStartSentBeforeLatestStop). A freeze's stop is not recorded:
// its sweep stops nothing on such an apply, and the freeze itself holds a
// start, except one an approved override admits, which a sweep time recorded
// here would refuse.
//
// joined reports whether the stop request was still pending when sentAt was
// recorded on it, read under the row lock the write holds. While it is
// pending no start is admitted, and once sentAt is on it, a start sent before
// this stop is refused. A request that settled first may have let such a
// start through in between, so the caller answers this stop against the apply
// as it stands now.
func (s *Service) recordStopInEffectSentAt(ctx context.Context, apply *storage.Apply, caller string, sentAt time.Time) (joined bool, err error) {
	if storage.IsFreezeStopCaller(caller) {
		s.logger.Debug("a freeze's stop found a stop already in effect; the sweep's time is not recorded as a stop sent",
			append(apply.LogAttrs(), "requested_by", caller)...)
		return true, nil
	}
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return false, fmt.Errorf("control request store is not available")
	}
	found, err := controlStore.UpdateMetadata(ctx, apply.ID, storage.ControlOperationStop, func(req *storage.ApplyControlRequest) ([]byte, error) {
		joined = req.Status == storage.ControlRequestPending
		updated, changed, err := storage.WithStopSentAt(req.Metadata, sentAt)
		if err != nil {
			return nil, err
		}
		if !changed {
			return nil, nil
		}
		return updated, nil
	})
	if err != nil {
		return false, fmt.Errorf("record when the stop of apply %s was sent on the stop already in effect: %w", apply.ApplyIdentifier, err)
	}
	if !found {
		s.logger.Warn("the apply has no stop request to record this stop on; stopping the apply as it stands now",
			append(apply.LogAttrs(), "requested_by", caller)...)
	}
	return joined, nil
}

// pendingControlResponseIfPresent loads any pending control request for the
// operation and renders it with build, so each operation's pending-response
// lookup is a single descriptor call instead of duplicating the store/load/
// render boilerplate.
func pendingControlResponseIfPresent[R any](ctx context.Context, s *Service, apply *storage.Apply, op storage.ControlOperation, status string, build func(*storage.ApplyControlRequest) (R, error)) (R, string, bool, error) {
	var zero R
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return zero, "", false, fmt.Errorf("control request store is not available")
	}
	controlReq, err := controlStore.GetPending(ctx, apply.ID, op)
	if err != nil {
		return zero, "", false, fmt.Errorf("load pending %s control request for apply %s: %w", op, apply.ApplyIdentifier, err)
	}
	if controlReq == nil {
		return zero, "", false, nil
	}
	resp, err := build(controlReq)
	if err != nil {
		return zero, "", false, err
	}
	return resp, status, true, nil
}

// decodeControlRequestMetadata unmarshals the operation's stored metadata,
// tolerating an empty payload so a metadata-less request decodes to the zero
// value.
func decodeControlRequestMetadata[M any](controlReq *storage.ApplyControlRequest, op storage.ControlOperation) (M, error) {
	var metadata M
	if len(controlReq.Metadata) > 0 {
		if err := json.Unmarshal(controlReq.Metadata, &metadata); err != nil {
			return metadata, fmt.Errorf("decode %s control request metadata for request %d: %w", op, controlReq.ID, err)
		}
	}
	return metadata, nil
}

// applyControlRequestStatus maps a control request status onto a response via
// the accepted/error setters, so every operation shares one status mapping.
func applyControlRequestStatus(controlReq *storage.ApplyControlRequest, op storage.ControlOperation, setAccepted func(), setError func(string)) {
	switch controlReq.Status {
	case storage.ControlRequestPending, storage.ControlRequestCompleted:
		setAccepted()
	case storage.ControlRequestFailed:
		setError(controlReq.ErrorMessage)
	default:
		setError(fmt.Sprintf("%s control request has unknown status: %s", op, controlReq.Status))
	}
}

func (s *Service) pendingStopResponseIfPresent(ctx context.Context, apply *storage.Apply) (*ternv1.StopResponse, string, bool, error) {
	return pendingControlResponseIfPresent(ctx, s, apply, storage.ControlOperationStop, stopResponseStatusAlreadyRequested, stopResponseFromControlRequest)
}

func stopResponseFromControlRequest(controlReq *storage.ApplyControlRequest) (*ternv1.StopResponse, error) {
	resp := &ternv1.StopResponse{}
	if controlReq == nil {
		return resp, nil
	}
	metadata, err := decodeControlRequestMetadata[stopControlRequestMetadata](controlReq, storage.ControlOperationStop)
	if err != nil {
		return nil, err
	}
	resp.StoppedCount = metadata.StoppedCount
	resp.SkippedCount = metadata.SkippedCount
	applyControlRequestStatus(controlReq, storage.ControlOperationStop,
		func() { resp.Accepted = true },
		func(msg string) { resp.ErrorMessage = msg })
	return resp, nil
}

// StartRequest is the HTTP request body for POST /api/start.
type StartRequest struct {
	ApplyID     string `json:"apply_id"`
	Environment string `json:"environment"`
	Caller      string `json:"caller,omitempty"`
	// Override is the reason to ask for a freeze override when a freeze
	// refuses the start. At most 500 characters after trimming.
	Override string `json:"override,omitempty"`
}

type startControlRequestMetadata struct {
	StartedCount int64 `json:"started_count,omitempty"`
	// SkippedCount preserves how many tables had already finished when the
	// start was accepted. Duplicate start calls use this metadata so clients see
	// the same "already complete" count as the original request.
	SkippedCount int64 `json:"skipped_count,omitempty"`
	// FreezeOverride is the approved freeze override request that admitted
	// this start, so the claim checkpoint honors that request and no other.
	FreezeOverride string `json:"freeze_override,omitempty"`
}

// admittingFreezeOverrideKey carries, to the write that records a start, the
// approved freeze override request that admitted it.
type admittingFreezeOverrideKey struct{}

func withAdmittingFreezeOverride(ctx context.Context, request *storage.FreezeOverrideRequest) context.Context {
	if request == nil {
		return ctx
	}
	return context.WithValue(ctx, admittingFreezeOverrideKey{}, request.Identifier)
}

func admittingFreezeOverride(ctx context.Context) string {
	id, _ := ctx.Value(admittingFreezeOverrideKey{}).(string)
	return id
}

const (
	startResponseStatusQueued           = "queued"
	startResponseStatusAlreadyRequested = apitypes.ControlStatusAlreadyRequested
	startResponseStatusAlreadyHandled   = apitypes.ControlStatusAlreadyHandled
)

// handleStart handles POST /api/start requests.
func (s *Service) handleStart(w http.ResponseWriter, r *http.Request) {
	var req StartRequest
	client, apply, _, ok := s.decodeControlRequest(w, r, "start", &req, &req.ApplyID, &req.Environment)
	if !ok {
		return
	}
	override, ok := s.overrideReasonFromRequest(w, r, req.Override)
	if !ok {
		return
	}
	if override != "" && !s.authorizeControlOverride(w, r, "start", apply) {
		return
	}
	resp, httpStatus, err := s.executeStartForApply(r.Context(), client, apply, req.Caller, "", override, time.Time{})
	if err != nil {
		s.writeControlError(w, "start", apply, s.withholdOverrideOffer(r, apply, err))
		return
	}
	s.writeJSON(w, httpStatus, resp)
}

// ExecuteStart records durable start intent for a stopped apply or deferred
// deploy. The apply owner is responsible for consuming the request from the
// per-apply processing loop. A request that names its command
// (apitypes.ControlRequest.CommandID) records it once: a re-send of a command
// whose start already settled is answered with that outcome
// (apitypes.ControlStatusAlreadyHandled) instead of starting the schema change
// again.
func (s *Service) ExecuteStart(ctx context.Context, req apitypes.ControlRequest) (*apitypes.StartResponse, error) {
	client, apply, _, err := s.controlTarget(ctx, "start", req.ApplyID, req.Environment)
	if err != nil {
		return nil, err
	}
	resp, _, err := s.executeStartForApply(ctx, client, apply, req.Caller, req.CommandID, strings.TrimSpace(req.Override), req.SentAt)
	return resp, err
}

// executeStartForApply records durable start intent for an apply. The returned
// HTTP status is meaningful only when err == nil; every error path returns a
// zero status, and callers must derive the response status from the error (e.g.
// via writeControlError). A non-empty commandID names the operator command the
// start carries, which is recorded once (see ExecuteStart). A non-zero sentAt
// is when the operator sent the start, and a start sent before the apply's
// latest stop is refused (rejectStartSentBeforeLatestStop).
func (s *Service) executeStartForApply(ctx context.Context, client tern.Client, apply *storage.Apply, caller, commandID, override string, sentAt time.Time) (*apitypes.StartResponse, int, error) {
	caller = resolveCaller(ctx, caller)
	// A re-send is answered before the state checks: the apply's state may be
	// the start's own effect, such as running again or finished.
	if commandID != "" {
		resp, httpStatus, err := s.repeatedStartCommandResponse(ctx, apply, caller, commandID)
		if err != nil {
			metrics.RecordControlOperation(ctx, "start", apply.Database, apply.Deployment, apply.Environment, "error")
			return nil, 0, err
		}
		if resp != nil {
			return resp, httpStatus, nil
		}
	}
	if err := validateStartRequestState(apply); err != nil {
		metrics.RecordControlOperation(ctx, "start", apply.Database, apply.Deployment, apply.Environment, "rejected")
		return nil, 0, err
	}
	if err := s.completeResolvedStopBeforeStart(ctx, client, apply, caller); err != nil {
		metrics.RecordControlOperation(ctx, "start", apply.Database, apply.Deployment, apply.Environment, controlMetricStatus(err))
		return nil, 0, err
	}
	if err := s.rejectControlIfStopPending(ctx, "start", apply); err != nil {
		metrics.RecordControlOperation(ctx, "start", apply.Database, apply.Deployment, apply.Environment, controlMetricStatus(err))
		return nil, 0, err
	}
	if err := s.rejectStartSentBeforeLatestStop(ctx, apply, caller, sentAt); err != nil {
		metrics.RecordControlOperation(ctx, "start", apply.Database, apply.Deployment, apply.Environment, controlMetricStatus(err))
		return nil, 0, err
	}
	// The check above is repeated by the write that records the start, under
	// the apply lock a stop of the stopped apply records its sent time under,
	// so a stop that commits between the two still refuses this start.
	ctx = storage.WithStartSentAt(ctx, sentAt)

	var resp *ternv1.StartResponse
	var err error
	responseStatus := ""
	queuedForOperator := false
	// The change gates run only for a start this command would record: a
	// start already pending is an idempotent duplicate and is answered
	// without them.
	// The gate's context goes to the write that records the start, which
	// refuses it if a freeze was created since the check.
	admitCtx := ctx
	var overridden *storage.FreezeOverrideRequest
	resumeGate := func() error {
		gatedCtx, approved, err := s.checkChangeGatesForApply(ctx, changeGateCheckpointResume, apply, caller, override)
		admitCtx = withAdmittingFreezeOverride(gatedCtx, approved)
		overridden = approved
		return err
	}
	switch {
	case state.IsState(apply.State, state.Apply.WaitingForDeploy):
		var foundPendingStart bool
		resp, responseStatus, foundPendingStart, err = s.pendingStartResponseIfPresent(ctx, apply, commandID)
		if err == nil && !foundPendingStart {
			if err = resumeGate(); err == nil {
				resp, responseStatus, err = s.persistStartRequestForOperator(admitCtx, apply, caller, commandID, 1, 0)
			}
		}
		queuedForOperator = err == nil && resp.Accepted
	case state.IsState(apply.State, state.Apply.Pending):
		resp, responseStatus, err = s.startResponseForPendingStartRequest(ctx, apply, commandID)
		queuedForOperator = err == nil && resp.Accepted
	case storedApplyMayHaveStoppedTasksForStart(apply.State):
		// A queued or operator-claimed start can leave the durable request
		// pending while the stored apply is stopped or running. Treat retries in
		// either state as idempotent duplicates instead of revalidating remote
		// state or recording another request.
		var foundPendingStart bool
		resp, responseStatus, foundPendingStart, err = s.pendingStartResponseIfPresent(ctx, apply, commandID)
		queuedForOperator = err == nil && foundPendingStart && resp.Accepted
		// An expired checkpoint is refused before the change gates: the
		// start cannot resume the change, so there is nothing for a gate to
		// admit.
		if err == nil && !foundPendingStart {
			err = s.refuseStartAfterCheckpointExpired(ctx, apply, caller)
		}
		if err == nil && !foundPendingStart {
			err = resumeGate()
		}
		if err == nil && !foundPendingStart && client.IsRemote() && apply.ExternalID != "" {
			resp, responseStatus, err = s.queueRemoteStoppedApplyForOperator(admitCtx, client, apply, caller, commandID)
		} else if err == nil && !foundPendingStart {
			resp, responseStatus, err = s.queueStoppedApplyForOperator(admitCtx, apply, caller, commandID)
		}
		queuedForOperator = queuedForOperator || (err == nil && resp.Accepted)
	default:
		err = startNotAllowedForState(apply)
	}
	err = s.changeGateAdmissionError(ctx, changeGateCheckpointResume, apply.Environment, err)
	if errors.Is(err, storage.ErrStartSentBeforeLatestStop) {
		s.logger.Info("start rejected: a stop sent after it was recorded while the start was being written",
			append(apply.LogAttrs(), "requested_by", caller, "start_sent_at", sentAt)...)
		err = errStartSupersededByStop()
	}
	if err != nil {
		metrics.RecordControlOperation(ctx, "start", apply.Database, apply.Deployment, apply.Environment, controlMetricStatus(err))
		return nil, 0, err
	}
	// The command settled its start between the read at the top and the
	// write: that start already ran, so nothing is logged or woken for it.
	if responseStatus == startResponseStatusAlreadyHandled {
		return s.settledStartResponse(apply, resp, commandID), http.StatusAccepted, nil
	}

	metrics.RecordControlOperation(ctx, "start", apply.Database, apply.Deployment, apply.Environment, controlStatus(resp.Accepted))
	if resp.Accepted {
		s.logControlOperationForApply(ctx, apply, caller, storage.LogEventStartRequested, "Start requested by user")
		s.logFreezeOverrideForApply(ctx, apply, caller, storage.LogEventStartRequested, overridden)
		if queuedForOperator {
			s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
		}
	}

	httpResp := &apitypes.StartResponse{
		Accepted:     resp.Accepted,
		ErrorMessage: apply.OperatorFacingMessage(resp.ErrorMessage),
		StartedCount: resp.StartedCount,
		SkippedCount: resp.SkippedCount,
		Status:       responseStatus,
	}

	httpStatus := http.StatusOK
	if responseStatus == startResponseStatusAlreadyRequested {
		httpStatus = http.StatusAccepted
	}
	return httpResp, httpStatus, nil
}

func (s *Service) completeResolvedStopBeforeStart(ctx context.Context, client tern.Client, apply *storage.Apply, caller string) error {
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return fmt.Errorf("control request store is not available")
	}
	controlReq, err := controlStore.GetPending(ctx, apply.ID, storage.ControlOperationStop)
	if err != nil {
		return fmt.Errorf("load pending stop control request for apply %s before start: %w", apply.ApplyIdentifier, err)
	}
	if controlReq == nil {
		return nil
	}
	stopCaller := controlReq.RequestedBy
	if stopCaller == "" {
		stopCaller = "unknown"
	}

	if stopRequestCompletedByApplyState(apply.State) {
		if err := s.settleCutoverSupersededByStop(ctx, apply); err != nil {
			return err
		}
		if err := controlStore.CompletePending(ctx, apply.ID, storage.ControlOperationStop); err != nil {
			return fmt.Errorf("complete pending stop control request for apply %s before start: %w", apply.ApplyIdentifier, err)
		}
		s.logger.Info("completed resolved stop request before start",
			append(apply.LogAttrs(),
				"requested_by", stopCaller, "start_requested_by", caller)...)
		return nil
	}

	if !client.IsRemote() {
		s.logger.Info("pending stop request not completed before start because local apply is not stopped yet",
			append(apply.LogAttrs(),
				"requested_by", stopCaller, "start_requested_by", caller)...)
		return nil
	}
	if apply.ExternalID == "" {
		s.logger.Warn("pending stop request not completed before start because remote apply has no external id",
			append(apply.LogAttrs(),
				"requested_by", stopCaller, "start_requested_by", caller)...)
		return nil
	}
	progress, err := client.Progress(ctx, &ternv1.ProgressRequest{
		ApplyId:     apply.ExternalID,
		Environment: apply.Environment,
	})
	if err != nil {
		return fmt.Errorf("check remote apply %s before completing pending stop for start: %w", apply.ApplyIdentifier, err)
	}
	remoteState := tern.ProtoStateToStorage(progress.State)
	if !state.IsState(remoteState, state.Apply.Stopped) {
		return nil
	}

	now := time.Now()
	oldState := apply.State
	synced := *apply
	synced.State = state.Apply.Stopped
	synced.CompletedAt = &now
	synced.UpdatedAt = now
	if err := s.storage.Applies().Update(ctx, &synced); err != nil {
		if !errors.Is(err, storage.ErrApplyReopenRefused) {
			return fmt.Errorf("sync remote stopped apply %s before start: %w", apply.ApplyIdentifier, err)
		}
		// The remote check takes real time, and the apply finished in storage
		// while it ran. Writing stopped over that verdict would make a finished
		// apply startable again, so the start proceeds from the stored row and
		// the pending stop stays with whoever finished it.
		return s.reloadApplyAfterRefusedStopSync(ctx, apply, oldState, stopCaller, caller)
	}
	*apply = synced
	if err := s.settleCutoverSupersededByStop(ctx, apply); err != nil {
		return err
	}
	if err := controlStore.CompletePending(ctx, apply.ID, storage.ControlOperationStop); err != nil {
		return fmt.Errorf("complete pending remote stop control request for apply %s before start: %w", apply.ApplyIdentifier, err)
	}
	s.logger.Info("completed remote stop request before start after remote state check",
		append(apply.LogAttrs(),
			"requested_by", stopCaller, "start_requested_by", caller, "old_state", oldState, "new_state", apply.State)...)
	s.logControlOperationForApply(ctx, apply, stopCaller, storage.LogEventStopRequested,
		"Pending remote stop request completed before start")
	return nil
}

// reloadApplyAfterRefusedStopSync replaces the handler's copy of the apply with
// the stored row after storage refused to write stopped over a finished apply,
// then validates the start against that row, so the operator is refused for
// the verdict that won rather than for the stop request it left pending.
func (s *Service) reloadApplyAfterRefusedStopSync(ctx context.Context, apply *storage.Apply, readState, stopCaller, caller string) error {
	fresh, err := s.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("reload apply %s after it finished during the remote stop check: %w", apply.ApplyIdentifier, err)
	}
	if fresh == nil {
		return fmt.Errorf("reload apply %s after it finished during the remote stop check: %w", apply.ApplyIdentifier, storage.ErrApplyNotFound)
	}
	*apply = *fresh
	s.logger.Info("apply finished while the remote stop check ran; stop request left pending and start revalidated against the stored state",
		append(apply.LogAttrs(),
			"requested_by", stopCaller, "start_requested_by", caller, "read_state", readState)...)
	if err := validateStartRequestState(apply); err != nil {
		return fmt.Errorf("start apply %s after it finished during the remote stop check: %w", apply.ApplyIdentifier, err)
	}
	return nil
}

// queueStoppedApplyForOperator makes a user start request claimable by a
// operator driver. Resuming stopped table work can outlive the HTTP request,
// so the handler records intent, normalizes a lagging stored apply row to
// stopped, and wakes the operator.
func (s *Service) queueStoppedApplyForOperator(ctx context.Context, apply *storage.Apply, caller, commandID string) (*ternv1.StartResponse, string, error) {
	if !storedApplyMayHaveStoppedTasksForStart(apply.State) {
		return nil, "", startNotAllowedForState(apply)
	}
	tasks, err := s.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return nil, "", fmt.Errorf("get tasks for apply %s: %w", apply.ApplyIdentifier, err)
	}
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return nil, "", fmt.Errorf("list apply_operations for apply %s: %w", apply.ApplyIdentifier, err)
	}
	neverStarted := neverStartedStoppedOperationIDs(ops)
	members := storage.OperationMembers(ops)
	steps := make([]storage.TableStep, 0, len(tasks))
	for _, task := range tasks {
		step := storage.NewTableStep(task, members)
		step.Resumable = state.IsState(task.State, state.Task.Stopped) || taskQueuedUnderNeverStartedStop(task, neverStarted)
		steps = append(steps, step)
	}
	startedCount, skippedCount := startTableCounts(steps)
	if startedCount == 0 && !stoppedTasklessOperation(neverStarted, tasks) {
		if state.IsState(apply.State, state.Apply.Stopped) {
			return nil, "", controlConflictf("no stopped tasks for apply %s", apply.ApplyIdentifier)
		}
		return nil, "", startNotAllowedForState(apply)
	}
	if state.IsRunningApplyState(apply.State) {
		s.logger.Info("queueing start for stopped tasks while stored apply is still running",
			append(apply.LogAttrs(),
				"resumed_tables", startedCount, "finished_tables", skippedCount)...)
		if err := s.ensureStoredApplyStoppedForStartClaim(ctx, apply); err != nil {
			return nil, "", err
		}
	}
	return s.persistStartRequestForOperator(ctx, apply, caller, commandID, startedCount, skippedCount)
}

// controlTableCounts counts the tables a stop or cancel acts on and the tables
// already finished (storage.ControlTableCounts). The counts only describe the
// control, so apply operations that cannot be read never refuse it: the tasks
// are counted without their rollout members, and the warning says the same
// table on two members counted once.
func (s *Service) controlTableCounts(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, operation string) (int64, int64) {
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		s.logger.Warn("apply operations could not be read for the control's table counts; the same table on two rollout members counts once",
			append(apply.LogAttrs(), "operation", operation, "error", err)...)
		ops = nil
	}
	return storage.ControlTableCounts(tasks, ops)
}

// stoppedTasklessOperation reports whether a stop caught an operation with no
// tasks before it began, such as a finalizer that publishes the change once its
// shards complete. It holds no table, so it adds nothing to the start's table
// count, but it is still work the start resumes.
func stoppedTasklessOperation(neverStarted map[int64]bool, tasks []*storage.Task) bool {
	operationsWithTasks := make(map[int64]bool)
	for _, task := range tasks {
		if task.ApplyOperationID != nil {
			operationsWithTasks[*task.ApplyOperationID] = true
		}
	}
	for id := range neverStarted {
		if !operationsWithTasks[id] {
			return true
		}
	}
	return false
}

// neverStartedStoppedOperationIDs returns the operations a stop caught before
// any engine took them up: stopped, never claimed, and holding no remote
// apply. Their tasks, if they have any, are still pending, because nothing ran
// them, and a start queues them again (RequeueNeverStartedForStartByApply), so
// their work is stopped work the start resumes.
func neverStartedStoppedOperationIDs(ops []*storage.ApplyOperation) map[int64]bool {
	ids := make(map[int64]bool)
	for _, op := range ops {
		if state.IsState(op.State, state.ApplyOperation.Stopped) && op.StartedAt == nil && op.ExternalID == "" {
			ids[op.ID] = true
		}
	}
	return ids
}

// taskQueuedUnderNeverStartedStop reports whether a task is pending work of an
// operation a stop caught before it started.
func taskQueuedUnderNeverStartedStop(task *storage.Task, neverStarted map[int64]bool) bool {
	return task.ApplyOperationID != nil &&
		neverStarted[*task.ApplyOperationID] &&
		state.IsState(task.State, state.Task.Pending)
}

// queueRemoteStoppedApplyForOperator validates remote stopped state before
// recording operator work. In gRPC mode, progress can show the data plane as
// stopped before the control-plane task rows have synced to stopped, so the
// remote apply state is the start gate.
func (s *Service) queueRemoteStoppedApplyForOperator(ctx context.Context, client tern.Client, apply *storage.Apply, caller, commandID string) (*ternv1.StartResponse, string, error) {
	if !storedApplyMayHaveStoppedTasksForStart(apply.State) {
		return nil, "", startNotAllowedForState(apply)
	}
	resp, err := client.Progress(ctx, &ternv1.ProgressRequest{
		ApplyId:     apply.ExternalID,
		Environment: apply.Environment,
	})
	if err != nil {
		return nil, "", fmt.Errorf("check remote apply %s before start: %w", apply.ApplyIdentifier, err)
	}
	remoteState := tern.ProtoStateToStorage(resp.State)
	if !state.IsState(remoteState, state.Apply.Stopped) {
		if remoteState == "" {
			remoteState = resp.State.String()
		}
		return nil, "", controlConflictf("schema change is not stopped (remote state: %s, current state: %s)", remoteState, apply.State)
	}
	startedCount, skippedCount := remoteStoppedApplyStartCounts(resp.Tables)
	if state.IsRunningApplyState(apply.State) {
		s.logger.Info("queueing remote start while stored apply is still running",
			append(apply.LogAttrs(),
				"remote_state", remoteState, "resumed_tables", startedCount, "finished_tables", skippedCount)...)
		if err := s.ensureStoredApplyStoppedForStartClaim(ctx, apply); err != nil {
			return nil, "", err
		}
	}
	return s.persistStartRequestForOperator(ctx, apply, caller, commandID, startedCount, skippedCount)
}

func (s *Service) ensureStoredApplyStoppedForStartClaim(ctx context.Context, apply *storage.Apply) error {
	if !state.IsRunningApplyState(apply.State) {
		return nil
	}
	applyStore := s.storage.Applies()
	if applyStore == nil {
		return fmt.Errorf("apply store is not available")
	}

	previousApply := *apply
	now := time.Now()
	apply.State = state.Apply.Stopped
	apply.CompletedAt = nil
	apply.UpdatedAt = now
	if err := applyStore.Update(ctx, apply); err != nil {
		*apply = previousApply
		return fmt.Errorf("mark stored apply %s stopped before operator start: %w", apply.ApplyIdentifier, err)
	}
	return nil
}

// remoteStoppedApplyStartCounts counts a remote apply's tables for a start.
// A remote apply runs on one member, so its tables carry no member.
func remoteStoppedApplyStartCounts(tables []*ternv1.TableProgress) (int64, int64) {
	steps := make([]storage.TableStep, 0, len(tables))
	for _, table := range tables {
		taskState := state.NormalizeTaskStatus(table.Status)
		steps = append(steps, storage.TableStep{
			Namespace: table.Namespace,
			Table:     table.TableName,
			ID:        table.TaskId,
			Resumable: state.IsState(taskState, state.Task.Stopped),
			Terminal:  state.IsTerminalTaskState(taskState),
		})
	}
	return startTableCounts(steps)
}

// startTableCounts counts the tables a start resumes and the tables it leaves
// alone because they already finished. It counts tables, not tasks, as
// storage.ControlTableCounts does for a stop or cancel: one table can carry
// several tasks, such as the steps of a staged change or one task per shard.
// A table with any resumable task is resumed, even when some of its steps
// already completed; a table whose every task finished is left alone.
func startTableCounts(steps []storage.TableStep) (int64, int64) {
	var startedCount, skippedCount int64
	for _, table := range storage.GroupTableSteps(steps) {
		switch {
		case table.Resumable:
			startedCount++
		case table.AllTerminal:
			skippedCount++
		}
	}
	return startedCount, skippedCount
}

func (s *Service) persistStartRequestForOperator(ctx context.Context, apply *storage.Apply, caller, commandID string, startedCount, skippedCount int64) (*ternv1.StartResponse, string, error) {
	controlReq, outcome, err := s.createStartControlRequest(ctx, apply, caller, commandID, startedCount, skippedCount)
	if err != nil {
		return nil, "", err
	}
	switch outcome {
	case controlRequestAlreadyPending:
		resp, err := startResponseFromControlRequest(controlReq)
		if err != nil {
			return nil, "", err
		}
		return resp, startResponseStatusAlreadyRequested, nil
	case controlRequestSettledByCommand:
		resp, err := startResponseFromControlRequest(controlReq)
		if err != nil {
			return nil, "", err
		}
		return resp, startResponseStatusAlreadyHandled, nil
	}

	return &ternv1.StartResponse{
		Accepted:     true,
		StartedCount: startedCount,
		SkippedCount: skippedCount,
	}, startResponseStatusQueued, nil
}

func (s *Service) createStartControlRequest(ctx context.Context, apply *storage.Apply, caller, commandID string, startedCount, skippedCount int64) (*storage.ApplyControlRequest, controlRequestOutcome, error) {
	return s.createControlRequest(ctx, apply, storage.ControlOperationStart, caller, commandID, startControlRequestMetadata{
		StartedCount:   startedCount,
		SkippedCount:   skippedCount,
		FreezeOverride: admittingFreezeOverride(ctx),
	})
}

func (s *Service) startResponseForPendingStartRequest(ctx context.Context, apply *storage.Apply, commandID string) (*ternv1.StartResponse, string, error) {
	resp, responseStatus, found, err := s.pendingStartResponseIfPresent(ctx, apply, commandID)
	if err != nil {
		return nil, "", err
	}
	if !found {
		return nil, "", startNotAllowedForState(apply)
	}
	return resp, responseStatus, nil
}

// pendingStartResponseIfPresent answers a start that finds an earlier start
// still pending as already requested. A non-empty commandID joins that pending
// start (joinPendingControlCommand), so a re-send of this command after the start
// settles is answered as already handled rather than starting the schema
// change again. When the start settled between the read and the join, the
// command is answered with that outcome as already handled.
func (s *Service) pendingStartResponseIfPresent(ctx context.Context, apply *storage.Apply, commandID string) (*ternv1.StartResponse, string, bool, error) {
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return nil, "", false, fmt.Errorf("control request store is not available")
	}
	pending, err := controlStore.GetPending(ctx, apply.ID, storage.ControlOperationStart)
	if err != nil {
		return nil, "", false, fmt.Errorf("load pending %s control request for apply %s: %w", storage.ControlOperationStart, apply.ApplyIdentifier, err)
	}
	if pending == nil {
		return nil, "", false, nil
	}
	resp, err := startResponseFromControlRequest(pending)
	if err != nil {
		return nil, "", false, err
	}
	if commandID == "" {
		return resp, startResponseStatusAlreadyRequested, true, nil
	}
	settled, err := s.joinPendingControlCommand(ctx, apply, storage.ControlOperationStart, pending.Revision, commandID)
	if err != nil {
		return nil, "", false, err
	}
	if settled != nil {
		resp, err := startResponseFromControlRequest(settled)
		if err != nil {
			return nil, "", false, err
		}
		return resp, startResponseStatusAlreadyHandled, true, nil
	}
	return resp, startResponseStatusAlreadyRequested, true, nil
}

// joinPendingControlCommand records commandID on the apply's op request it
// read as pending at revision observed, when it is the latest command to reach
// it (storage.ApplyControlRequest.TakesControlCommand). The write is made under
// the request's row lock and changes only its metadata, so it never re-arms
// the request: re-arming a start would start the schema change again without
// running the change gates or the state checks a new start gets, and
// re-arming a release would rewind a latch that already completed.
//
// A request that settled after the read, such as a start a stop withdrew,
// still records the command and is returned, so the caller answers this
// command with that outcome and a re-send of it finds the request settled
// (SettledByControlCommand) instead of running the operation again. A request
// re-armed since the read is a later request and is left alone.
func (s *Service) joinPendingControlCommand(ctx context.Context, apply *storage.Apply, op storage.ControlOperation, observed int64, commandID string) (*storage.ApplyControlRequest, error) {
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return nil, fmt.Errorf("control request store is not available")
	}
	record, err := controlStore.RecordCommandOnObserved(ctx, apply.ID, op, observed, commandID)
	if err != nil {
		return nil, fmt.Errorf("record command %s on the %s control request for apply %s: %w", commandID, op, apply.ApplyIdentifier, err)
	}
	attrs := append(apply.LogAttrs(), "operation", op, "command_id", commandID, "observed_revision", observed)
	switch {
	case record.Outcome == storage.CommandRequestMissing:
		s.logger.Warn("control request disappeared before this command could join it; a re-send of the command is handled as a new command", attrs...)
		return nil, nil
	case record.Outcome == storage.CommandRevisionMoved:
		s.logger.Info("control request was re-armed by a later request since this command read it; the command is not recorded on it",
			append(attrs, "revision", record.Request.Revision)...)
		return nil, nil
	case record.Request.Status != storage.ControlRequestPending:
		s.logger.Warn("control request settled between this command's read and its join; answering the command with that outcome as already handled",
			append(attrs, "status", record.Request.Status, "recorded", record.Outcome == storage.CommandRecorded)...)
		return record.Request, nil
	case record.Outcome == storage.CommandRecorded:
		s.logger.Info("control command joined the pending control request", attrs...)
	default:
		s.logger.Info("control command not recorded on the pending control request: it carries the same, an earlier, or an unordered command", attrs...)
	}
	return nil, nil
}

// repeatedStartCommandResponse answers a re-send of the start command
// commandID, or returns a nil response when the command has not been recorded.
// A command that settled its start is answered with that outcome, and one whose
// start is still pending is answered as already requested.
func (s *Service) repeatedStartCommandResponse(ctx context.Context, apply *storage.Apply, caller, commandID string) (*apitypes.StartResponse, int, error) {
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return nil, 0, fmt.Errorf("control request store is not available")
	}
	existing, err := controlStore.GetByOperation(ctx, apply.ID, storage.ControlOperationStart)
	if err != nil {
		return nil, 0, fmt.Errorf("load start control request for apply %s to check command %s: %w", apply.ApplyIdentifier, commandID, err)
	}
	settled, err := existing.SettledByControlCommand(commandID)
	if err != nil {
		return nil, 0, fmt.Errorf("check whether command %s settled the start control request for apply %s: %w", commandID, apply.ApplyIdentifier, err)
	}
	if settled {
		resp, err := startResponseFromControlRequest(existing)
		if err != nil {
			return nil, 0, err
		}
		return s.settledStartResponse(apply, resp, commandID), http.StatusAccepted, nil
	}
	pending, err := existing.PendingForControlCommand(commandID)
	if err != nil {
		return nil, 0, fmt.Errorf("check whether command %s holds the pending start for apply %s: %w", commandID, apply.ApplyIdentifier, err)
	}
	if !pending {
		s.logger.Debug("start command has not been recorded; handling it as a new command",
			append(apply.LogAttrs(), "command_id", commandID)...)
		return nil, 0, nil
	}
	resp, err := startResponseFromControlRequest(existing)
	if err != nil {
		return nil, 0, err
	}
	metrics.RecordControlOperation(ctx, "start", apply.Database, apply.Deployment, apply.Environment, "success")
	s.logger.Info("start command re-sent while its start request is pending; answering as already requested",
		append(apply.LogAttrs(), "command_id", commandID, "requested_by", caller, "original_requested_by", existing.RequestedBy)...)
	s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
	return &apitypes.StartResponse{
		Accepted:     true,
		StartedCount: resp.StartedCount,
		SkippedCount: resp.SkippedCount,
		Status:       startResponseStatusAlreadyRequested,
	}, http.StatusAccepted, nil
}

// settledStartResponse answers a re-send of a start command that already
// settled its request with that outcome. It records no control event and wakes
// no driver, since the operator asked once and that start already ran. A start
// that failed is answered as not accepted. A completed start may also be one a
// stop withdrew before it took effect, which the request does not tell apart,
// so the answer claims only that the command was handled, not that the schema
// change resumed.
func (s *Service) settledStartResponse(apply *storage.Apply, settled *ternv1.StartResponse, commandID string) *apitypes.StartResponse {
	s.logger.Info("start command already settled; answering with its outcome instead of starting again",
		append(apply.LogAttrs(), "command_id", commandID, "accepted", settled.Accepted)...)
	return &apitypes.StartResponse{
		Accepted:     settled.Accepted,
		ErrorMessage: apply.OperatorFacingMessage(settled.ErrorMessage),
		StartedCount: settled.StartedCount,
		SkippedCount: settled.SkippedCount,
		Status:       startResponseStatusAlreadyHandled,
	}
}

func startResponseFromControlRequest(controlReq *storage.ApplyControlRequest) (*ternv1.StartResponse, error) {
	resp := &ternv1.StartResponse{}
	if controlReq == nil {
		return resp, nil
	}
	metadata, err := decodeControlRequestMetadata[startControlRequestMetadata](controlReq, storage.ControlOperationStart)
	if err != nil {
		return nil, err
	}
	resp.StartedCount = metadata.StartedCount
	resp.SkippedCount = metadata.SkippedCount
	applyControlRequestStatus(controlReq, storage.ControlOperationStart,
		func() { resp.Accepted = true },
		func(msg string) { resp.ErrorMessage = msg })
	return resp, nil
}

// storedApplyMayHaveStoppedTasksForStart keeps start requests aligned with the
// durable task rows, not only the derived apply row. Stop persists stopped task
// rows before the apply row necessarily reflects the derived stopped state, so
// a user can start after progress shows stopped while the stored apply still
// says running.
func storedApplyMayHaveStoppedTasksForStart(storedApplyState string) bool {
	return state.IsState(storedApplyState, state.Apply.Stopped) ||
		state.IsRunningApplyState(storedApplyState)
}

func validateStartRequestState(apply *storage.Apply) error {
	// A superseded apply is refused before its state is consulted: the marker
	// records that another apply took over this one's unfinished work, which no
	// state on this row can express. The driver refuses the claim too, so this
	// only decides whether the operator is told now or after a queued start
	// fails.
	if apply.SupersededBy != "" {
		return controlConflictf("schema change was superseded by %s and cannot be started. Check that apply for the outcome of this work", apply.SupersededBy)
	}
	if !isStartRequestAllowedState(apply.State) {
		return startNotAllowedForState(apply)
	}
	if apply.GetOptions().DeferDeploy && !state.IsState(apply.State, state.Apply.WaitingForDeploy) {
		return controlConflictf("schema change is not ready for deploy (current state: %s)", apply.State)
	}
	return nil
}

// isStartRequestAllowedState is an allowlist for states where /start has a
// concrete action. New apply states must opt in here before they can reach the
// operator or Tern start paths. The running family is allowed because stop
// persists stopped task rows before the derived apply row flips, so a start
// against a still-running-family apply row may have real resume work.
func isStartRequestAllowedState(applyState string) bool {
	return state.IsRunningApplyState(applyState) ||
		state.IsState(
			applyState,
			state.Apply.WaitingForDeploy,
			state.Apply.Pending,
			state.Apply.Stopped,
		)
}

func startNotAllowedForState(apply *storage.Apply) error {
	switch {
	case state.IsState(apply.State, state.Apply.Pending):
		return controlConflictf("schema change is pending and no start request is queued")
	case state.IsRunningApplyState(apply.State):
		// Running applies may reach this helper after the handler checks for
		// stopped task rows. Without stopped task rows, there is no operator
		// start work to queue.
		return controlConflictf("schema change is still running. Stop it before starting it again")
	case state.IsState(apply.State, state.Apply.WaitingForCutover):
		return controlConflictf("schema change is waiting for cutover. Use cutover instead of start")
	case state.IsState(apply.State, state.Apply.CuttingOver):
		return controlConflictf("schema change is cutting over. Start is not allowed")
	case state.IsState(apply.State, state.Apply.RevertWindow):
		return controlConflictf("schema change is in revert window. Use revert or skip-revert instead of start")
	case state.IsState(apply.State, state.Apply.Paused):
		return controlConflictf("schema change is paused after a failed deployment. Use release to continue the remaining deployments or stop to abandon them")
	case state.IsState(apply.State, state.Apply.FailedRetryable):
		return controlConflictf("schema change is waiting for operator retry. Start is not allowed")
	case state.IsState(apply.State, state.Apply.Failed):
		return controlConflictf("schema change failed and cannot be started")
	case state.IsState(apply.State, state.Apply.Completed):
		return controlConflictf("schema change already completed and cannot be started")
	case state.IsState(apply.State, state.Apply.Cancelled):
		return controlConflictf("schema change was cancelled and cannot be started. Open a new schema change to apply it again")
	case state.IsState(apply.State, state.Apply.Reverted):
		return controlConflictf("schema change was reverted and cannot be started")
	case state.IsState(apply.State,
		state.Apply.PreparingBranch,
		state.Apply.ApplyingBranchChanges,
		state.Apply.ValidatingBranch,
		state.Apply.CreatingDeployRequest,
		state.Apply.ValidatingDeployRequest,
	):
		return controlConflictf("schema change is in setup state %s. Start is not allowed", state.NormalizeState(apply.State))
	default:
		return controlConflictf("schema change is not stopped (current state: %s)", apply.State)
	}
}

// ReleaseRequest is the HTTP request body for POST /api/release.
type ReleaseRequest struct {
	ApplyID     string `json:"apply_id"`
	Environment string `json:"environment"`
	Caller      string `json:"caller,omitempty"`
}

const releaseResponseStatusAlreadyRequested = apitypes.ControlStatusAlreadyRequested

// handleRelease handles POST /api/release requests. It records a durable release
// latch so the operator lets a rollout paused after an on_failure='pause'
// deployment failure proceed with its remaining deployments.
func (s *Service) handleRelease(w http.ResponseWriter, r *http.Request) {
	var req ReleaseRequest
	_, apply, _, ok := s.decodeControlRequest(w, r, "release", &req, &req.ApplyID, &req.Environment)
	if !ok {
		return
	}
	resp, httpStatus, err := s.executeReleaseForApply(r.Context(), apply, req.Caller, "")
	if err != nil {
		s.writeControlError(w, "release", apply, err)
		return
	}
	s.writeJSON(w, httpStatus, resp)
}

// ExecuteRelease records a durable release latch for a paused apply. It is the
// in-process entry point shared with the GitHub comment flow.
func (s *Service) ExecuteRelease(ctx context.Context, req apitypes.ControlRequest) (*apitypes.ReleaseResponse, error) {
	_, apply, _, err := s.controlTarget(ctx, "release", req.ApplyID, req.Environment)
	if err != nil {
		return nil, err
	}
	resp, _, err := s.executeReleaseForApply(ctx, apply, req.Caller, req.CommandID)
	return resp, err
}

// executeReleaseForApply records the release latch for a paused rollout and
// wakes the operator so the held later deployments can proceed. The returned
// HTTP status is meaningful only when err == nil; every error path returns a
// zero status, and callers derive the response status from the error.
//
// A non-empty commandID names the operator command the release carries. A
// re-send of a command that already settled the release answers with that
// outcome and records nothing, even when the rollout has since moved on from
// the pause, so a failed release is never retried without the operator asking
// again.
func (s *Service) executeReleaseForApply(ctx context.Context, apply *storage.Apply, caller, commandID string) (*apitypes.ReleaseResponse, int, error) {
	caller = resolveCaller(ctx, caller)
	// pendingAtRead is the release this command first read as pending. The
	// command joins it at that revision, so a release that fails before the
	// later latch read is answered as the failure instead of re-armed.
	var pendingAtRead *storage.ApplyControlRequest
	if commandID != "" {
		settled, err := s.settledControlRequestForCommand(ctx, apply, storage.ControlOperationRelease, commandID)
		if err != nil {
			s.recordReleaseRejectionMetric(ctx, apply, err)
			return nil, 0, err
		}
		if settled != nil {
			resp, httpStatus := s.settledReleaseResponse(apply, settled, commandID)
			return resp, httpStatus, nil
		}
		// A release the command recorded stays pending, as the rollout's
		// latch, until the apply settles, and the rollout runs on in the
		// meantime. A re-send in that window finds its release in effect, so
		// it is answered as already requested before the pause check, which
		// would refuse it for a rollout it already released.
		latch, err := s.releaseLatch(ctx, apply)
		if err != nil {
			s.recordReleaseRejectionMetric(ctx, apply, err)
			return nil, 0, err
		}
		pending, err := latch.PendingForControlCommand(commandID)
		if err != nil {
			err = fmt.Errorf("check whether command %s holds the pending release latch for apply %s: %w", commandID, apply.ApplyIdentifier, err)
			s.recordReleaseRejectionMetric(ctx, apply, err)
			return nil, 0, err
		}
		if pending {
			resp, httpStatus := s.acceptedReleaseResponse(ctx, apply, caller,
				"Release requested by user while release was already latched", "", http.StatusAccepted, releaseResponseStatusAlreadyRequested)
			return resp, httpStatus, nil
		}
		if latch != nil && latch.Status == storage.ControlRequestPending {
			pendingAtRead = latch
		}
	}
	if err := s.validateReleaseRequestState(ctx, apply); err != nil {
		s.recordReleaseRejectionMetric(ctx, apply, err)
		return nil, 0, err
	}
	if err := s.rejectControlIfStopPending(ctx, "release", apply); err != nil {
		s.recordReleaseRejectionMetric(ctx, apply, err)
		return nil, 0, err
	}
	// A command that finds another release pending joins it, so a re-send of
	// this command after that release fails finds it settled instead of
	// re-arming it without the operator asking again (CO-2).
	if pendingAtRead != nil {
		settled, err := s.joinPendingControlCommand(ctx, apply, storage.ControlOperationRelease, pendingAtRead.Revision, commandID)
		if err != nil {
			s.recordReleaseRejectionMetric(ctx, apply, err)
			return nil, 0, err
		}
		if settled != nil {
			resp, httpStatus := s.settledReleaseResponse(apply, settled, commandID)
			return resp, httpStatus, nil
		}
	}

	// The release latch is one-way: once a release request latches a paused
	// rollout open (pending or completed, per ReleasesPausedRollout), a repeat
	// release is idempotent. Short-circuit before RequestPending so a completed
	// latch is not rewound to pending — RequestPending resets any non-pending row
	// back to pending, which would clear completed_at and overwrite the original
	// requester/metadata, and would report a fresh request instead of
	// already-latched. Only when no latch exists, or the last attempt failed
	// (which does not latch, fail-closed), do we fall through to record/reset a
	// pending request.
	latch, err := s.releaseLatch(ctx, apply)
	if err != nil {
		s.recordReleaseRejectionMetric(ctx, apply, err)
		return nil, 0, err
	}
	// The command can settle the release between the first read and this one,
	// so a latch it completed is answered with its outcome, not as a repeat.
	settled, err := latch.SettledByControlCommand(commandID)
	if err != nil {
		err = fmt.Errorf("check whether command %s settled the release latch for apply %s: %w", commandID, apply.ApplyIdentifier, err)
		s.recordReleaseRejectionMetric(ctx, apply, err)
		return nil, 0, err
	}
	if settled {
		resp, httpStatus := s.settledReleaseResponse(apply, latch, commandID)
		return resp, httpStatus, nil
	}
	if latch.ReleasesPausedRollout() {
		// A release that became pending, or was re-armed, after the first
		// read is joined here at its current revision. A latch that already
		// completed stays completed and is never failed, so a command that
		// finds it so has nothing to record.
		if commandID != "" && latch.Status == storage.ControlRequestPending && (pendingAtRead == nil || latch.Revision != pendingAtRead.Revision) {
			settled, err := s.joinPendingControlCommand(ctx, apply, storage.ControlOperationRelease, latch.Revision, commandID)
			if err != nil {
				s.recordReleaseRejectionMetric(ctx, apply, err)
				return nil, 0, err
			}
			if settled != nil {
				resp, httpStatus := s.settledReleaseResponse(apply, settled, commandID)
				return resp, httpStatus, nil
			}
		}
		resp, httpStatus := s.acceptedReleaseResponse(ctx, apply, caller,
			"Release requested by user while release was already latched", "", http.StatusAccepted, releaseResponseStatusAlreadyRequested)
		return resp, httpStatus, nil
	}

	controlReq, outcome, err := s.createControlRequest(ctx, apply, storage.ControlOperationRelease, caller, commandID, releaseControlRequestMetadata{})
	if err != nil {
		s.recordReleaseRejectionMetric(ctx, apply, err)
		return nil, 0, err
	}
	// The command settled the release between the read above and the write.
	if outcome == controlRequestSettledByCommand {
		resp, httpStatus := s.settledReleaseResponse(apply, controlReq, commandID)
		return resp, httpStatus, nil
	}

	// An already-pending outcome here is the concurrent-first-request race:
	// another caller created the pending release between our latch read and
	// the write.
	logMessage := "Release requested by user"
	httpStatus := http.StatusOK
	status := ""
	if outcome == controlRequestAlreadyPending {
		logMessage = "Release requested by user while release was already latched"
		httpStatus = http.StatusAccepted
		status = releaseResponseStatusAlreadyRequested
	}
	resp, httpStatus := s.acceptedReleaseResponse(ctx, apply, caller, logMessage, releaseControlRequestErrorMessage(controlReq), httpStatus, status)
	return resp, httpStatus, nil
}

// releaseLatch returns the apply's release request, or nil when it has none.
// The request holds the paused rollout open when it is pending or completed
// (storage.ApplyControlRequest.ReleasesPausedRollout). A failed or absent
// release does not latch, so the caller records a fresh pending request.
func (s *Service) releaseLatch(ctx context.Context, apply *storage.Apply) (*storage.ApplyControlRequest, error) {
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		return nil, fmt.Errorf("control request store is not available")
	}
	existing, err := controlStore.GetByOperation(ctx, apply.ID, storage.ControlOperationRelease)
	if err != nil {
		return nil, fmt.Errorf("load release latch for apply %s: %w", apply.ApplyIdentifier, err)
	}
	return existing, nil
}

// acceptedReleaseResponse records the accept metric, logs the control event,
// wakes the operator, and builds the accepted release response shared by the
// already-latched and freshly-recorded paths.
func (s *Service) acceptedReleaseResponse(ctx context.Context, apply *storage.Apply, caller, logMessage, errorMessage string, httpStatus int, status string) (*apitypes.ReleaseResponse, int) {
	metrics.RecordControlOperation(ctx, "release", apply.Database, apply.Deployment, apply.Environment, controlStatus(true))
	s.logControlOperationForApply(ctx, apply, caller, storage.LogEventReleaseRequested, logMessage)
	s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
	return &apitypes.ReleaseResponse{
		Accepted:     true,
		ErrorMessage: errorMessage,
		Status:       status,
	}, httpStatus
}

// settledReleaseResponse answers a re-send of a release command that already
// settled the release with that outcome. It records no control event and wakes
// no driver, since the operator asked once and that request already ran. A
// release that failed is answered as not accepted, so the re-send reads as the
// failure it was rather than as a release that will proceed.
func (s *Service) settledReleaseResponse(apply *storage.Apply, settled *storage.ApplyControlRequest, commandID string) (*apitypes.ReleaseResponse, int) {
	s.logger.Info("release command already settled; answering with its outcome instead of releasing again",
		append(apply.LogAttrs(), "command_id", commandID, "request_status", settled.Status)...)
	return &apitypes.ReleaseResponse{
		Accepted:     settled.Status != storage.ControlRequestFailed,
		ErrorMessage: releaseControlRequestErrorMessage(settled),
		Status:       apitypes.ControlStatusAlreadyHandled,
	}, http.StatusAccepted
}

func (s *Service) recordReleaseRejectionMetric(ctx context.Context, apply *storage.Apply, err error) {
	metrics.RecordControlOperation(ctx, "release", apply.Database, apply.Deployment, apply.Environment, controlMetricStatus(err))
}

// releaseControlRequestMetadata is the (currently empty) metadata payload stored
// with a release control request. The release latch is binary, so the row's
// existence and status carry the state; the struct keeps the create/decode path
// consistent with the other control operations.
type releaseControlRequestMetadata struct{}

func releaseControlRequestErrorMessage(controlReq *storage.ApplyControlRequest) string {
	if controlReq != nil && controlReq.Status == storage.ControlRequestFailed {
		return controlReq.ErrorMessage
	}
	return ""
}

// validateReleaseRequestState rejects release requests that do not target a
// rollout paused after an on_failure='pause' deployment failure. A release only
// makes sense for a currently paused apply with at least one pause deployment;
// terminal applies and applies without a pause policy are rejected.
func (s *Service) validateReleaseRequestState(ctx context.Context, apply *storage.Apply) error {
	if state.IsTerminalApplyState(apply.State) {
		return controlConflictf("schema change is already terminal (current state: %s). Release only applies to a paused rollout", apply.State)
	}
	opStore := s.storage.ApplyOperations()
	if opStore == nil {
		return fmt.Errorf("apply operations store is not available")
	}
	ops, err := opStore.ListByApply(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("list apply_operations for apply %s before release: %w", apply.ApplyIdentifier, err)
	}
	if !anyPauseOnFailure(ops) {
		return controlConflictf("schema change has no on_failure=pause deployment to release")
	}
	if !state.IsState(apply.State, state.Apply.Paused) {
		return controlConflictf("schema change is not paused (current state: %s). Release only applies to a paused rollout", apply.State)
	}
	return nil
}

// RevertRequest is the HTTP request body for POST /api/revert.
type RevertRequest struct {
	ApplyID     string `json:"apply_id"`
	Environment string `json:"environment"`
	Caller      string `json:"caller,omitempty"`
}

// handleRevert handles POST /api/revert requests.
func (s *Service) handleRevert(w http.ResponseWriter, r *http.Request) {
	var req RevertRequest
	client, apply, ternApplyID, ok := s.decodeControlRequest(w, r, "revert", &req, &req.ApplyID, &req.Environment)
	if !ok {
		return
	}
	resp, httpStatus, err := s.executeRevertForApply(r.Context(), client, apply, ternApplyID, req.Caller, "")
	if err != nil {
		s.writeControlError(w, "revert", apply, err)
		return
	}
	s.writeJSON(w, httpStatus, resp)
}

// ExecuteRevert reverts a completed schema change during its revert window. It
// resolves the apply's data-plane client and proxies the revert, so the HTTP
// handler and the PR-comment command share one path.
func (s *Service) ExecuteRevert(ctx context.Context, req apitypes.ControlRequest) (*apitypes.ControlResponse, error) {
	client, apply, ternApplyID, err := s.controlTarget(ctx, "revert", req.ApplyID, req.Environment)
	if err != nil {
		return nil, err
	}
	resp, _, err := s.executeRevertForApply(ctx, client, apply, ternApplyID, req.Caller, req.CommandID)
	return resp, err
}

// executeRevertForApply records durable revert intent and attempts an immediate
// revert. The returned HTTP status is meaningful only when err == nil; error
// paths return a zero status and callers derive it from the error. commandID
// is as executeRevertWindowControl describes.
func (s *Service) executeRevertForApply(ctx context.Context, client tern.Client, apply *storage.Apply, ternApplyID, caller, commandID string) (*apitypes.ControlResponse, int, error) {
	return s.executeRevertWindowControl(ctx, client, apply, ternApplyID, caller, commandID, revertControl)
}

// revertWindowControl holds what differs between the two controls an operator
// can send while an apply is in its revert window: revert, which undoes the
// change, and skip-revert, which makes it permanent.
type revertWindowControl struct {
	// metricOperation is the operation label recorded on the control metric.
	metricOperation string
	// name is how the control reads in logs and error messages.
	name string
	// title is name written for the start of a sentence.
	title string
	// operation is the durable control request this control records.
	operation storage.ControlOperation
	// logEvent is the apply log event recorded when an operator triggers it.
	logEvent string
	// oppositeOperation and oppositeName identify the contradicting control,
	// which must not already be pending.
	oppositeOperation storage.ControlOperation
	oppositeName      string
	// oppositePendingMessage is the conflict returned when the contradicting
	// control is already pending.
	oppositePendingMessage string
	// callEngine sends the control to the data plane. It returns a nil result
	// when the data plane answered without a response.
	callEngine func(ctx context.Context, client tern.Client, ternApplyID, environment string) (*revertWindowEngineResult, error)
	// recordAccepted runs after the data plane accepts the control and before the
	// durable request is completed. It is nil when there is nothing to record. A
	// failure does not stop the request from completing, because the data plane
	// has accepted the control and cannot be asked again.
	recordAccepted func(ctx context.Context, s *Service, apply *storage.Apply) error
}

// revertWindowEngineResult is the part of a data plane response that revert and
// skip-revert share.
type revertWindowEngineResult struct {
	accepted     bool
	errorMessage string
}

var revertControl = revertWindowControl{
	metricOperation:        "revert",
	name:                   "revert",
	title:                  "Revert",
	operation:              storage.ControlOperationRevert,
	logEvent:               storage.LogEventRevertTriggered,
	oppositeOperation:      storage.ControlOperationSkipRevert,
	oppositeName:           "skip-revert",
	oppositePendingMessage: "skip-revert is already pending for this schema change. The revert window is being closed and the change will become permanent",
	callEngine: func(ctx context.Context, client tern.Client, ternApplyID, environment string) (*revertWindowEngineResult, error) {
		resp, err := client.Revert(ctx, &ternv1.RevertRequest{
			ApplyId:     ternApplyID,
			Environment: environment,
		})
		if err != nil {
			// Returned unwrapped so the caller's log line keeps the data plane's text.
			return nil, err
		}
		if resp == nil {
			return nil, nil
		}
		return &revertWindowEngineResult{accepted: resp.Accepted, errorMessage: resp.ErrorMessage}, nil
	},
}

var skipRevertControl = revertWindowControl{
	metricOperation:        "skip_revert",
	name:                   "skip-revert",
	title:                  "Skip-revert",
	operation:              storage.ControlOperationSkipRevert,
	logEvent:               storage.LogEventSkipRevertTriggered,
	oppositeOperation:      storage.ControlOperationRevert,
	oppositeName:           "revert",
	oppositePendingMessage: "revert is already pending for this schema change. It is being undone",
	callEngine: func(ctx context.Context, client tern.Client, ternApplyID, environment string) (*revertWindowEngineResult, error) {
		resp, err := client.SkipRevert(ctx, &ternv1.SkipRevertRequest{
			ApplyId:     ternApplyID,
			Environment: environment,
		})
		if err != nil {
			// Returned unwrapped so the caller's log line keeps the data plane's text.
			return nil, err
		}
		if resp == nil {
			return nil, nil
		}
		return &revertWindowEngineResult{accepted: resp.Accepted, errorMessage: resp.ErrorMessage}, nil
	},
	recordAccepted: func(ctx context.Context, s *Service, apply *storage.Apply) error {
		if apply.Engine != storage.EnginePlanetScale {
			return nil
		}
		if err := s.storage.Applies().SetRevertSkipped(ctx, apply.ID, time.Now()); err != nil {
			return fmt.Errorf("record skip-revert on apply %s: %w", apply.ApplyIdentifier, err)
		}
		return nil
	},
}

// executeRevertWindowControl records durable intent for a revert-window control
// and attempts it immediately. The returned HTTP status is meaningful only when
// err == nil; error paths return a zero status and callers derive it from the
// error.
//
// A non-empty commandID names the operator command the control carries. A
// re-send of a command that already settled the control answers with that
// outcome and records nothing, and a re-send while its request is still
// pending answers as already requested. Both are answered before the revert
// window and contradicting-control checks, since the apply having left its
// window can be the command's own effect, so a control the data plane refused
// is never retried without the operator asking again.
func (s *Service) executeRevertWindowControl(ctx context.Context, client tern.Client, apply *storage.Apply, ternApplyID, caller, commandID string, control revertWindowControl) (*apitypes.ControlResponse, int, error) {
	caller = resolveCaller(ctx, caller)
	recordMetric := func(status string) {
		metrics.RecordControlOperation(ctx, control.metricOperation, apply.Database, apply.Deployment, apply.Environment, status)
	}
	// Revert undoes a PlanetScale deploy request in its revert window and
	// skip-revert closes that window; other engines hard-error both. Gate on the
	// engine so a non-PlanetScale apply can never accumulate a permanently-pending
	// request.
	if apply.Engine != storage.EnginePlanetScale {
		recordMetric("rejected")
		return nil, 0, controlConflictf("%s is only supported for PlanetScale schema changes", control.name)
	}
	controlStore := s.storage.ControlRequests()
	if controlStore == nil {
		recordMetric("error")
		return nil, 0, fmt.Errorf("control request store is not available")
	}
	if resp, httpStatus, err := s.revertWindowControlAlreadyAnswered(ctx, controlStore, apply, caller, commandID, control); err != nil || resp != nil {
		return resp, httpStatus, err
	}

	// Revert and skip-revert are mutually exclusive intents: one undoes the
	// change, the other makes it permanent. Reject the contradiction up front
	// instead of recording both and leaving the drive to pick a winner by
	// ordering. The check is advisory — under a concurrent race the drive's
	// ordering remains authoritative — but it catches the common sequential case.
	oppositePending, err := controlStore.GetPending(ctx, apply.ID, control.oppositeOperation)
	if err != nil {
		recordMetric("error")
		return nil, 0, fmt.Errorf("check pending %s control request before %s for apply %s: %w", control.oppositeName, control.name, apply.ApplyIdentifier, err)
	}
	if oppositePending != nil {
		recordMetric("rejected")
		return nil, 0, controlConflictf("%s", control.oppositePendingMessage)
	}

	// Record durable intent before the engine call, so a comment-driven control
	// survives the API process dying before the call lands, and so the apply
	// owner (the data-plane operator for a remote apply, not the webhook pod) can
	// drive it to completion.
	recorded, alreadyPending, err := s.recordRevertWindowRequest(ctx, controlStore, apply, caller, commandID, control)
	if err != nil {
		recordMetric("error")
		return nil, 0, err
	}
	// The command settled its request between the read above and the write.
	if !alreadyPending && recorded.Status != storage.ControlRequestPending {
		resp, httpStatus := s.settledRevertWindowResponse(apply, recorded, commandID, control)
		return resp, httpStatus, nil
	}
	if alreadyPending {
		// A prior request of the same kind is already queued; do not re-drive the
		// engine. The apply owner is completing the existing one.
		recordMetric("success")
		s.logControlOperationForApply(ctx, apply, caller, control.logEvent, control.title+" requested by user while "+control.name+" request already pending")
		s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
		return &apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, http.StatusAccepted, nil
	}
	s.logControlOperationForApply(ctx, apply, caller, control.logEvent, control.title+" triggered by user")

	if s.immediateControlSkippedForMultiOperationApply(ctx, apply, control.name, caller) {
		recordMetric("success")
		s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
		return &apitypes.ControlResponse{Accepted: true}, http.StatusAccepted, nil
	}

	// Attempt the control immediately. If it fails or this process dies, the
	// durable request remains pending for the apply owner to retry.
	result, err := control.callEngine(ctx, client, ternApplyID, apply.Environment)
	if err != nil {
		recordMetric("error")
		s.logger.Warn("immediate "+control.name+" failed; durable request remains pending for apply owner retry",
			append(apply.LogAttrs(), "error", err)...)
		s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
		return &apitypes.ControlResponse{Accepted: true}, http.StatusAccepted, nil
	}
	if result == nil {
		recordMetric("error")
		s.logger.Warn("immediate "+control.name+" returned no response; durable request remains pending for apply owner retry",
			apply.LogAttrs()...)
		s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
		return &apitypes.ControlResponse{Accepted: true}, http.StatusAccepted, nil
	}
	recordMetric(controlStatus(result.accepted))

	if result.accepted {
		if control.recordAccepted != nil {
			if err := control.recordAccepted(ctx, s, apply); err != nil {
				s.logger.Error("the data plane accepted "+control.name+" but recording it on the apply failed; the apply owner's drive records it from the completed request",
					append(apply.LogAttrs(), "error", err)...)
			}
		}
		// The engine accepted the control; the durable request's work is done.
		if err := controlStore.CompletePending(ctx, apply.ID, control.operation); err != nil {
			s.logger.Warn("failed to complete "+control.name+" control request after immediate success; operator will reconcile",
				append(apply.LogAttrs(), "error", err)...)
		}
	} else {
		s.logger.Warn(control.name+" was not accepted by the data plane",
			append(apply.LogAttrs(), "error_message", result.errorMessage)...)
		if err := controlStore.FailPending(ctx, apply.ID, control.operation, apply.OperatorFacingMessage(result.errorMessage)); err != nil {
			s.logger.Warn("failed to fail rejected "+control.name+" control request",
				append(apply.LogAttrs(), "error", err)...)
		}
	}
	s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)

	return &apitypes.ControlResponse{Accepted: result.accepted, ErrorMessage: apply.OperatorFacingMessage(result.errorMessage)}, http.StatusOK, nil
}

// revertWindowControlAlreadyAnswered answers a revert-window control that needs
// no new request, or returns a nil response when the control should be
// recorded and sent. It records the control's metric for every answer it gives.
//
// A re-send of commandID is answered first, before the revert window check,
// since the apply having left its window can be the command's own effect.
// Outside the window the control is refused. Inside it, a control the engine
// already accepted is answered as already requested: progress can lag the
// acceptance, and re-arming the completed request would replace the record of
// the acceptance with the answer to a repeat the engine may refuse.
func (s *Service) revertWindowControlAlreadyAnswered(ctx context.Context, controlStore storage.ControlRequestStore, apply *storage.Apply, caller, commandID string, control revertWindowControl) (*apitypes.ControlResponse, int, error) {
	recordMetric := func(status string) {
		metrics.RecordControlOperation(ctx, control.metricOperation, apply.Database, apply.Deployment, apply.Environment, status)
	}
	if commandID != "" {
		resp, httpStatus, err := s.repeatedRevertWindowCommandResponse(ctx, controlStore, apply, caller, commandID, control)
		if err != nil {
			recordMetric("error")
			return nil, 0, err
		}
		if resp != nil {
			return resp, httpStatus, nil
		}
	}
	// Both controls are only meaningful while the apply is in its revert window;
	// gating here keeps a non-revert-window apply from accumulating a
	// permanently-pending request.
	if !state.IsState(apply.State, state.Apply.RevertWindow) {
		recordMetric("rejected")
		return nil, 0, controlConflictf("schema change is not in its revert window (current state: %s)", apply.State)
	}
	existing, err := controlStore.GetByOperation(ctx, apply.ID, control.operation)
	if err != nil {
		recordMetric("error")
		return nil, 0, fmt.Errorf("load %s control request for apply %s: %w", control.name, apply.ApplyIdentifier, err)
	}
	if existing == nil || existing.Status != storage.ControlRequestCompleted {
		return nil, 0, nil
	}
	recordMetric("success")
	s.logger.Info(control.name+" requested again after the engine accepted it; answering as already requested",
		append(apply.LogAttrs(), "requested_by", caller, "original_requested_by", existing.RequestedBy)...)
	// The apply owner's drive records an accepted skip the API could not, so
	// wake it rather than wait for its next poll.
	s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
	return &apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, http.StatusAccepted, nil
}

// repeatedRevertWindowCommandResponse answers a re-send of the revert-window
// command commandID, or returns a nil response when the command has not been
// recorded. A command that settled its request is answered with that outcome,
// and one whose request is still pending is answered as already requested.
func (s *Service) repeatedRevertWindowCommandResponse(ctx context.Context, controlStore storage.ControlRequestStore, apply *storage.Apply, caller, commandID string, control revertWindowControl) (*apitypes.ControlResponse, int, error) {
	existing, err := controlStore.GetByOperation(ctx, apply.ID, control.operation)
	if err != nil {
		return nil, 0, fmt.Errorf("load %s control request for apply %s to check command %s: %w", control.name, apply.ApplyIdentifier, commandID, err)
	}
	settled, err := existing.SettledByControlCommand(commandID)
	if err != nil {
		return nil, 0, fmt.Errorf("check whether command %s settled the %s control request for apply %s: %w", commandID, control.name, apply.ApplyIdentifier, err)
	}
	if settled {
		resp, httpStatus := s.settledRevertWindowResponse(apply, existing, commandID, control)
		return resp, httpStatus, nil
	}
	pending, err := existing.PendingForControlCommand(commandID)
	if err != nil {
		return nil, 0, fmt.Errorf("check whether command %s holds the pending %s for apply %s: %w", commandID, control.name, apply.ApplyIdentifier, err)
	}
	if !pending {
		s.logger.Debug(control.name+" command has not been recorded; handling it as a new command",
			append(apply.LogAttrs(), "command_id", commandID)...)
		return nil, 0, nil
	}
	metrics.RecordControlOperation(ctx, control.metricOperation, apply.Database, apply.Deployment, apply.Environment, "success")
	s.logger.Info(control.name+" command re-sent while its request is pending; answering as already requested",
		append(apply.LogAttrs(), "command_id", commandID, "requested_by", caller, "original_requested_by", existing.RequestedBy)...)
	s.wakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
	return &apitypes.ControlResponse{Accepted: true, Status: apitypes.ControlStatusAlreadyRequested}, http.StatusAccepted, nil
}

// recordRevertWindowRequest records a pending request for a revert-window
// control. A non-empty commandID is recorded on the request, which is then
// recorded once per command (storage.ControlRequestStore.RequestPendingCommand):
// when the command already settled the row, the settled row is returned as it
// is.
func (s *Service) recordRevertWindowRequest(ctx context.Context, controlStore storage.ControlRequestStore, apply *storage.Apply, caller, commandID string, control revertWindowControl) (*storage.ApplyControlRequest, bool, error) {
	req := &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   control.operation,
		Status:      storage.ControlRequestPending,
		RequestedBy: caller,
	}
	if commandID == "" {
		recorded, alreadyPending, err := controlStore.RequestPending(ctx, req)
		if err != nil {
			return nil, false, fmt.Errorf("record %s control request for apply %s: %w", control.name, apply.ApplyIdentifier, err)
		}
		return recorded, alreadyPending, nil
	}
	metadata, err := storage.WithControlCommandID(nil, commandID)
	if err != nil {
		return nil, false, fmt.Errorf("record command %s on %s control request for apply %s: %w", commandID, control.name, apply.ApplyIdentifier, err)
	}
	req.Metadata = metadata
	recorded, alreadyPending, err := controlStore.RequestPendingCommand(ctx, req)
	if err != nil {
		return nil, false, fmt.Errorf("record %s control request for command %s on apply %s: %w", control.name, commandID, apply.ApplyIdentifier, err)
	}
	return recorded, alreadyPending, nil
}

// settledRevertWindowResponse answers a re-send of a revert-window command that
// already settled its request with that outcome. It records no control event
// and wakes no driver, since the operator asked once and that request already
// ran. A request that failed is answered as not accepted, so the re-send reads
// as the failure it was rather than as a control that will run.
func (s *Service) settledRevertWindowResponse(apply *storage.Apply, settled *storage.ApplyControlRequest, commandID string, control revertWindowControl) (*apitypes.ControlResponse, int) {
	s.logger.Info(control.name+" command already settled; answering with its outcome instead of sending it again",
		append(apply.LogAttrs(), "command_id", commandID, "request_status", settled.Status)...)
	resp := &apitypes.ControlResponse{
		Accepted: settled.Status != storage.ControlRequestFailed,
		Status:   apitypes.ControlStatusAlreadyHandled,
	}
	if settled.Status == storage.ControlRequestFailed {
		resp.ErrorMessage = settled.ErrorMessage
	}
	return resp, http.StatusAccepted
}

// immediateControlSkippedForMultiOperationApply reports whether the immediate
// engine attempt of a revert-window control must be skipped because the apply
// spans several operations. Each operation drives against its own deployment
// with its own remote apply, so an immediate call keyed on one apply id would
// act on a single operation and, on acceptance, complete the whole durable
// request before its siblings receive the command. The request is left pending
// for the operations' drives instead. When the operation count cannot be
// determined the immediate attempt is skipped for the same reason.
func (s *Service) immediateControlSkippedForMultiOperationApply(ctx context.Context, apply *storage.Apply, operation, caller string) bool {
	multiOp, err := s.applyHasMultipleOperations(ctx, apply)
	if err != nil {
		s.logger.Warn("could not determine apply operation count; immediate "+operation+" skipped and the durable request stays pending for the driver",
			append(apply.LogAttrs(), "requested_by", caller, "error", err)...)
		return true
	}
	if multiOp {
		s.logger.Info("immediate "+operation+" skipped for multi-operation apply; the durable request stays pending for the operations' drives",
			append(apply.LogAttrs(), "requested_by", caller)...)
	}
	return multiOp
}

// SkipRevertRequest is the HTTP request body for POST /api/skip-revert.
type SkipRevertRequest struct {
	ApplyID     string `json:"apply_id"`
	Environment string `json:"environment"`
	Caller      string `json:"caller,omitempty"`
}

// handleSkipRevert handles POST /api/skip-revert requests.
func (s *Service) handleSkipRevert(w http.ResponseWriter, r *http.Request) {
	var req SkipRevertRequest
	client, apply, ternApplyID, ok := s.decodeControlRequest(w, r, "skip_revert", &req, &req.ApplyID, &req.Environment)
	if !ok {
		return
	}
	resp, httpStatus, err := s.executeSkipRevertForApply(r.Context(), client, apply, ternApplyID, req.Caller, "")
	if err != nil {
		s.writeControlError(w, "skip-revert", apply, err)
		return
	}
	s.writeJSON(w, httpStatus, resp)
}

// ExecuteSkipRevert records durable skip-revert intent for an apply and attempts
// an immediate skip. The apply owner completes it if the immediate attempt
// cannot. It is the in-process entry the PR-comment command path reuses.
func (s *Service) ExecuteSkipRevert(ctx context.Context, req apitypes.ControlRequest) (*apitypes.ControlResponse, error) {
	client, apply, ternApplyID, err := s.controlTarget(ctx, "skip-revert", req.ApplyID, req.Environment)
	if err != nil {
		return nil, err
	}
	resp, _, err := s.executeSkipRevertForApply(ctx, client, apply, ternApplyID, req.Caller, req.CommandID)
	return resp, err
}

// executeSkipRevertForApply records durable skip-revert intent and attempts an
// immediate skip. The returned HTTP status is meaningful only when err == nil;
// error paths return a zero status and callers derive it from the error.
// commandID is as executeRevertWindowControl describes.
func (s *Service) executeSkipRevertForApply(ctx context.Context, client tern.Client, apply *storage.Apply, ternApplyID, caller, commandID string) (*apitypes.ControlResponse, int, error) {
	return s.executeRevertWindowControl(ctx, client, apply, ternApplyID, caller, commandID, skipRevertControl)
}

// RollbackPlanRequest is the HTTP request body for POST /api/rollback/plan.
type RollbackPlanRequest struct {
	ApplyID     string `json:"apply_id"`
	Environment string `json:"environment"`
}

// rollbackPlanShowsRestores reports whether the rollback plan request comes
// from a client that shows restores.
func rollbackPlanShowsRestores(r *http.Request) bool {
	return r.URL.Query().Get(apitypes.RollbackPlanShowsRestoresParam) == "true"
}

// rollbackPlanFor plans the rollback of apply. A client that shows restores
// gets a plan that restores each dropped table whose copy is still
// quarantined. Any other client gets the CREATE TABLE it can show, since a
// plan whose only work is a restore would look empty to it and the dropped
// table would stay dropped.
func (s *Service) rollbackPlanFor(ctx context.Context, apply *storage.Apply, showsRestores bool) (*apitypes.PlanResponse, error) {
	if showsRestores {
		return s.ExecuteRollbackPlanRestoringDrops(ctx, apply)
	}
	s.logger.Info("rollback plan offers no restores because the client does not show them; a table the apply dropped is planned as a CREATE TABLE",
		append(apply.LogAttrs(), "operation", "rollback_plan")...)
	return s.ExecuteRollbackPlanForApply(ctx, apply)
}

// handleRollbackPlan handles POST /api/rollback/plan requests.
// Looks up the specified apply to determine database/environment, then generates
// a plan to revert to the schema state before that apply.
func (s *Service) handleRollbackPlan(w http.ResponseWriter, r *http.Request) {
	var req RollbackPlanRequest
	if err := decodeStrictJSONBody(r, &req); err != nil {
		s.writeBodyDecodeError(w, err)
		return
	}
	req.Environment = storage.CanonicalKey(req.Environment)
	if req.ApplyID == "" {
		s.writeError(w, http.StatusBadRequest, "apply_id is required")
		return
	}
	if req.Environment == "" {
		s.writeError(w, http.StatusBadRequest, "environment is required")
		return
	}

	apply, _, err := s.ValidateRollbackSourceApply(r.Context(), RollbackSourceRequest{
		ApplyIdentifier: req.ApplyID,
		Environment:     req.Environment,
	})
	if err != nil {
		s.writeControlError(w, "rollback plan", apply, err)
		return
	}
	if !s.authorizeDirectWrite(w, r, "rollback_plan", apply.Database, apply.Environment) {
		return
	}

	ctx, cancel := s.extendOperatorWriteDeadline(w, r, s.planBudget)
	defer cancel()
	resp, err := s.rollbackPlanFor(ctx, apply, rollbackPlanShowsRestores(r))
	if err != nil {
		metrics.RecordControlOperation(r.Context(), "rollback_plan", apply.Database, apply.Deployment, apply.Environment, "error")
		if planBudgetExceeded(ctx) {
			s.logger.Error("rollback plan did not finish within the plan budget",
				append(apply.LogAttrs(), "budget", s.planBudget, "error", err)...)
			s.writeError(w, http.StatusGatewayTimeout, planBudgetExceededMessage("rollback plan", apply.Database, apply.Environment, s.planBudget))
			return
		}
		s.writeControlError(w, "rollback plan", apply, err)
		return
	}
	metrics.RecordControlOperation(r.Context(), "rollback_plan", apply.Database, apply.Deployment, apply.Environment, "success")

	// Include database metadata so the caller doesn't need to look it up separately
	resp.Database = apply.Database
	resp.DatabaseType = apply.DatabaseType
	resp.Environment = apply.Environment

	s.writeJSON(w, http.StatusOK, resp)
}

// alreadyFinishedConflict refuses a stop or cancel of a schema change that
// already finished, saying how it finished and that the command has nothing
// left to act on.
func alreadyFinishedConflict(applyState, operation string) error {
	var finished string
	switch {
	case state.IsState(applyState, state.Apply.Completed):
		finished = "already completed"
	case state.IsState(applyState, state.Apply.Failed):
		finished = "already failed"
	case state.IsState(applyState, state.Apply.Cancelled):
		finished = "was already cancelled"
	case state.IsState(applyState, state.Apply.Reverted):
		finished = "was already reverted"
	case state.IsState(applyState, state.Apply.Stopped):
		finished = "is already stopped"
	default:
		finished = "already finished as " + state.NormalizeState(applyState)
	}
	return controlConflictCodef(apitypes.ErrCodeAlreadyFinished, "schema change %s, so there is nothing to %s", finished, operation)
}
