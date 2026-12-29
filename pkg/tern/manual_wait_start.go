package tern

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// manualWaitLookback is how many of the newest state changes on an apply's
// timeline a drive claim reads to find when its wait for a manual deploy or
// cutover began. A wait whose start falls outside them counts from the oldest
// start they hold, or from the claim when they hold none, which can only make
// the timeout come later.
const manualWaitLookback = 500

// isManualWaitTaskState reports whether a task in taskState waits for an
// operator to deploy or cut over, the waits waitingForManualActionTimeout
// bounds.
func isManualWaitTaskState(taskState string) bool {
	return state.IsState(taskState, state.Task.WaitingForDeploy, state.Task.WaitingForCutover)
}

// resumesWithinManualWait reports whether a change to newState is one
// SchemaBot records while it resumes an apply after a restart or a lease
// handover: the recovery itself, and the engine running the final phases of
// the copy again before it reports the wait again. Nobody acted on the wait,
// so such a change does not end it.
func resumesWithinManualWait(newState string) bool {
	return state.IsState(newState, state.Task.Recovering, state.Apply.Resuming, state.Task.Running,
		state.Task.CatchingUp, state.Task.Checksumming, state.Task.PostChecksum)
}

// manualWaitStartOnTimeline returns when the apply entered the wait for
// waitState that it is still in, given its timeline entries in chronological
// order. The wait began at the oldest entry entering waitState that no other
// state change follows, apart from SchemaBot resuming the apply
// (resumesWithinManualWait). Every drive claim records the state it first
// sees, so a wait that outlived several claims has an entry from each of
// them. Entries that name no new state, such as the timeout itself, say
// nothing about the wait. The zero time means the timeline records no start.
func manualWaitStartOnTimeline(entries []*storage.ApplyLog, waitState string) time.Time {
	var start time.Time
	for _, entry := range slices.Backward(entries) {
		if entry.EventType != storage.LogEventStateTransition || entry.NewState == "" {
			continue
		}
		switch {
		case state.IsState(entry.NewState, waitState):
			start = entry.CreatedAt
		case resumesWithinManualWait(entry.NewState):
			// The wait goes on through SchemaBot resuming the apply.
		default:
			return start
		}
	}
	return start
}

// storedManualWaitStart reads when the apply entered the wait for waitState
// that it is still in from the state changes on its timeline. A drive scoped
// to one operation reads that operation's entries and the entries about the
// whole apply, the same entries its own writes are attributed to, so a
// sibling operation's wait does not shorten its own.
func (c *LocalClient) storedManualWaitStart(ctx context.Context, apply *storage.Apply, waitState string) (time.Time, error) {
	entries, err := c.storage.ApplyLogs().List(ctx, storage.ApplyLogFilter{
		ApplyID:      apply.ID,
		EventType:    storage.LogEventStateTransition,
		Limit:        manualWaitLookback,
		OperationIDs: drivenOperationIDs(ctx, apply.ID),
	})
	if err != nil {
		return time.Time{}, fmt.Errorf("read the state changes of apply %s: %w", apply.ApplyIdentifier, err)
	}
	return manualWaitStartOnTimeline(entries, waitState), nil
}

// drivenOperationIDs returns the operation of applyID that the drive on ctx
// is scoped to, read off its operation lease, which storage attributes the
// drive's timeline entries to. Nil when ctx carries no operation lease for
// the apply.
func drivenOperationIDs(ctx context.Context, applyID int64) []int64 {
	lease, ok := storage.OperationLeaseFromContext(ctx)
	if !ok || lease.ApplyID != applyID {
		return nil
	}
	if lease.OperationID <= 0 {
		return nil
	}
	return []int64{lease.OperationID}
}

// whenStateEntered returns when the apply entered newState, the task state a
// progress tick has just seen it change to. A change the drive saw happen
// happened now. The first tick of a drive claim has seen no state before, so
// for a wait for a manual deploy or cutover it reads when the wait began from
// the apply's timeline instead: a wait that began under an earlier claim
// keeps its waitingForManualActionTimeout deadline across a restart or a
// lease handover. Without a recorded start the wait counts from now.
func (c *LocalClient) whenStateEntered(ctx context.Context, apply *storage.Apply, ps *atomicPollState, newState string) time.Time {
	now := time.Now()
	if ps.lastTaskState != "" || !isManualWaitTaskState(newState) {
		return now
	}
	start, err := c.storedManualWaitStart(ctx, apply, newState)
	if err != nil {
		c.logger.Warn("could not read when the apply's wait for a manual action began; this drive claim counts the wait from now",
			append(apply.LogAttrs(), "task_state", newState, "error", err)...)
		return now
	}
	if start.IsZero() {
		return now
	}
	c.logger.Info("this drive claim continues a wait for a manual action that began before it",
		append(apply.LogAttrs(), "task_state", newState, "waiting_since", start)...)
	return start
}
