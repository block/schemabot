package presentation

import "github.com/block/schemabot/pkg/state"

// NewApplyRunsWhatRemains says what a new apply after a failure runs, as a
// predicate whose subject is the new apply. Every apply plans from the live
// schema, so once the failure is fixed it runs only what the failed one left
// undone, whether that is whole tables or the later steps of one table's
// change. Some failures must be fixed by hand before a new apply can run,
// such as an interrupted concurrent index drop on PostgreSQL, so the text
// always follows a sentence that says to fix the failure first.
const NewApplyRunsWhatRemains = "plans again from the live schema and runs only what is not applied yet"

// RollbackFailedLeftInPlace says what a failed rollback left behind. Every
// surface that reports a failed rollback opens its recovery with it.
const RollbackFailedLeftInPlace = "The rollback did not finish, so part of the change it was undoing is still in place."

// RollbackFailedRecovery says how to finish undoing a change after its
// rollback failed. The rollback left part of the change in place, and once
// any of its tables completed it is the latest completed schema change, so a
// second rollback of the same apply is refused. An apply from schema files
// that describe the wanted schema always finishes the undo, so that is the
// one step it names. Each sentence is its own line, so a terminal shows it
// without wrapping.
const RollbackFailedRecovery = RollbackFailedLeftInPlace + "\n" +
	"Fix the issue above, then make the schema files describe the schema you want and apply them.\n" +
	"That apply " + NewApplyRunsWhatRemains + "."

// RetryLabel introduces the command that retries a failed apply. It says that
// the new apply plans again and contains only the remaining work, which is
// what decides whether the operator retries or investigates first, then when
// to retry. The surface adds the colon that leads into the command.
const RetryLabel = "A new apply " + NewApplyRunsWhatRemains + ". Once the failure above is fixed, retry with"

// RetryOnceSettledNote follows stop while a failure waits on a rollout that
// is still active, where a new apply for the same targets is refused.
const RetryOnceSettledNote = "A new apply can retry the failure once this one finishes or is stopped. It " + NewApplyRunsWhatRemains + "."

// OffersStop reports whether an apply, or one member of it, in state s is
// doing work an operator can stop: the running family, the engine setup
// phases, and an apply retrying a failed table. Every surface offers the stop
// (or cancel) command under exactly these states.
func OffersStop(s string) bool {
	return state.IsRunningApplyState(s) || state.IsState(s,
		state.Apply.FailedRetryable,
		state.Apply.PreparingBranch,
		state.Apply.ApplyingBranchChanges,
		state.Apply.ValidatingBranch,
		state.Apply.CreatingDeployRequest,
		state.Apply.ValidatingDeployRequest)
}

// HasStoppableLiveWork reports whether any member is still writing to its
// target in a state that offers stop. A member waiting for cutover is left
// out, as it is from a single apply's footer, so a rollout whose members only
// wait for cutover keeps the cutover as its one command.
func (a Apply) HasStoppableLiveWork() bool {
	for _, d := range a.Deployments {
		if OffersStop(d.State) {
			return true
		}
	}
	return false
}

// OffersRetry reports whether a rollout's footer offers a new apply to retry
// its failure. A new apply for the same targets is refused while this one is
// still active, so retry is offered only once the apply is terminal.
func (a Apply) OffersRetry() bool {
	return a.NextAction.Kind == NextActionReviewFailure && state.IsTerminalApplyState(a.State)
}

// RetryWaitsOnActiveApply reports whether a failure is the rollout's verdict
// while the apply is still active, as when a sibling a driver already started
// keeps running past a halting failure. Retry is refused until the apply
// settles, so the footer offers stop instead and says when retry opens up.
func (a Apply) RetryWaitsOnActiveApply() bool {
	return a.NextAction.Kind == NextActionReviewFailure && !state.IsTerminalApplyState(a.State)
}

// OffersRolloutStop reports whether a rollout's footer offers stop (or
// cancel). Every rollout surface decides with it, so the progress output, the
// watch view and the PR comment never disagree on whether stop is there. A
// terminal apply refuses stop. Otherwise stop is offered while the rollout is
// paused after a failure, while a member is still writing to its target,
// while a failure waits on the apply to settle, and, with no other action
// pending, whenever the aggregate state itself offers stop. A rollout whose
// live members only wait for cutover keeps the cutover as its one command.
func (a Apply) OffersRolloutStop() bool {
	if state.IsTerminalApplyState(a.State) {
		return false
	}
	if state.IsState(a.State, state.Apply.Paused) || a.HasStoppableLiveWork() || a.RetryWaitsOnActiveApply() {
		return true
	}
	return a.NextAction.Kind == NextActionNone && OffersStop(a.State)
}
