package presentation

import (
	"fmt"

	"github.com/block/schemabot/pkg/state"
)

// shardStillWorking lists the shard presentations whose work is under way
// now: a shard copying, cutting over, resuming, or about to cut over. A queued
// shard is not among them, since a header that says running while nothing
// moves would hide a stall. Nor is a shard parked for an operator's cutover
// command, which runs only when asked.
var shardStillWorking = map[PresentationState]bool{
	StateRunningCopy:         true,
	StateCuttingOver:         true,
	StateResuming:            true,
	StateReadyForCutoverNext: true,
}

// PartlyRetryingLabel names a sharded apply in applyState, given each shard's
// presentation, whose stored state is retrying while other shards are still
// doing work, for example
// "Running · 3 shards waiting to retry". One shard waiting to retry does not
// stop the others, so the apply reads as running with the retries beside it.
// It returns "" when the apply is not retrying, no shard is waiting to retry,
// or no other shard is doing work now, so the apply's own state label stands.
// The CLI and the PR comment both call it, so the two read the same.
//
// This only changes the label a surface renders. The stored apply state stays
// retrying, which is what lets a driver claim the retry and what the check
// and the comment observer read.
func PartlyRetryingLabel(applyState string, shards []PresentationState) string {
	if !state.IsState(applyState, state.Apply.FailedRetryable) {
		return ""
	}
	retrying, working := 0, 0
	for _, ps := range shards {
		switch {
		case ps == StateRetrying:
			retrying++
		case shardStillWorking[ps]:
			working++
		}
	}
	if retrying == 0 || working == 0 {
		return ""
	}
	noun := "shards"
	if retrying == 1 {
		noun = "shard"
	}
	return fmt.Sprintf("Running · %d %s waiting to retry", retrying, noun)
}
