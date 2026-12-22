package tern

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// pendingCutoverSet records a pending cutover bound to every operation of the
// fixture, the request one operator command leaves on an apply that deferred
// its cutover with both targets held.
func pendingCutoverSet(t *testing.T, fx *sharedApplyFixture) *storage.ApplyControlRequest {
	t.Helper()
	metadata, err := storage.CutoverRequestSetMetadata([]int64{fx.first.ID, fx.second.ID})
	require.NoError(t, err)
	req := &storage.ApplyControlRequest{
		ID: 1, ApplyID: fx.apply.ID, Operation: storage.ControlOperationCutover, Status: storage.ControlRequestPending,
		RequestedBy: "cli:alice", Metadata: metadata,
	}
	fx.controlRequests.requests = []*storage.ApplyControlRequest{req}
	return req
}

// Both targets of a deferred apply wait at their cutover when the operator
// runs one cutover. Each target's own drive swaps its own target, once, and
// the request stays pending until both have cut over, so the one command
// reaches every target it was issued for instead of only the first.
func TestLocalClient_CutoverSetIsTakenByEveryMembersDrive(t *testing.T) {
	fx := newSharedApplyFixture(state.ApplyOperation.WaitingForCutover, state.ApplyOperation.WaitingForCutover, state.Task.WaitingForCutover, state.Task.WaitingForCutover)
	req := pendingCutoverSet(t, fx)

	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.firstTask}))
	assert.Equal(t, []string{"ctx-op-11"}, fx.engine.cutoverContexts, "payments-001's drive swaps payments-001")
	assert.Equal(t, storage.ControlRequestPending, req.Status, "payments-002 has not cut over yet")

	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.firstTask}))
	assert.Equal(t, []string{"ctx-op-11"}, fx.engine.cutoverContexts, "a drive takes its share of one command once")

	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.secondTask}))
	assert.Equal(t, []string{"ctx-op-11", "ctx-op-12"}, fx.engine.cutoverContexts, "payments-002's drive swaps payments-002")
	assert.Equal(t, storage.ControlRequestPending, req.Status, "the request waits until both targets have cut over")

	fx.first.State = state.ApplyOperation.Completed
	fx.second.State = state.ApplyOperation.Completed
	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.secondTask}))
	assert.Equal(t, storage.ControlRequestCompleted, req.Status)
	assert.Len(t, fx.engine.cutoverContexts, 2, "settling the request swaps nothing")
}

// A later cutover command recorded on the same request row is a new command:
// a drive that took its share of the first one takes its share of the second.
func TestLocalClient_CutoverSetShareIsTakenAgainForANewCommand(t *testing.T) {
	fx := newSharedApplyFixture(state.ApplyOperation.WaitingForCutover, state.ApplyOperation.WaitingForCutover, state.Task.WaitingForCutover, state.Task.WaitingForCutover)
	req := pendingCutoverSet(t, fx)

	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.firstTask}))
	req.Revision++
	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.firstTask}))
	assert.Equal(t, []string{"ctx-op-11", "ctx-op-11"}, fx.engine.cutoverContexts)
}

// A drive whose target is not waiting at its cutover, or is held by an
// earlier member, leaves its share for later and swaps nothing.
func TestLocalClient_CutoverSetShareWaitsForItsMember(t *testing.T) {
	t.Run("not waiting at the cutover", func(t *testing.T) {
		fx := newSharedApplyFixture(state.ApplyOperation.WaitingForCutover, state.ApplyOperation.Running, state.Task.WaitingForCutover, state.Task.Running)
		req := pendingCutoverSet(t, fx)
		require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.secondTask}))
		assert.Empty(t, fx.engine.cutoverContexts)
		assert.Equal(t, storage.ControlRequestPending, req.Status)
	})
	t.Run("held by an earlier member", func(t *testing.T) {
		fx := newSharedApplyFixture(state.ApplyOperation.WaitingForCutover, state.ApplyOperation.WaitingForCutover, state.Task.WaitingForCutover, state.Task.WaitingForCutover)
		req := pendingCutoverSet(t, fx)
		fx.client.storage.(*exactProgressStorage).applyOperations.(*perOperationResumeStore).blocker = fx.first
		require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.secondTask}))
		assert.Empty(t, fx.engine.cutoverContexts)
		assert.Equal(t, storage.ControlRequestPending, req.Status)
	})
}

// payments-001 cut over on the command but payments-002 failed before its
// drive took its share. The request settles failed and says how far it got,
// rather than reading as completed or as never applied.
func TestLocalClient_CutoverSetSettlesNamingHowFarItGot(t *testing.T) {
	fx := newSharedApplyFixture(state.ApplyOperation.Completed, state.ApplyOperation.Failed, state.Task.Completed, state.Task.Failed)
	req := pendingCutoverSet(t, fx)

	require.NoError(t, fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.firstTask}))
	assert.Empty(t, fx.engine.cutoverContexts)
	assert.Equal(t, storage.ControlRequestFailed, req.Status)
	assert.Equal(t, "cutover reached 1 of the 2 operations it was sent for (cutover request was not applied because the operation it was sent for is failed)", req.ErrorMessage)
}

// A stop lands on a deferred apply after payments-001 has cut over on the
// command and before payments-002 took its share. No drive is left to swap
// payments-002, so the request settles at once instead of waiting for it.
func TestSettlePendingCutoverAfterStopSettlesACutoverSet(t *testing.T) {
	fx := newSharedApplyFixture(state.ApplyOperation.Completed, state.ApplyOperation.Stopped, state.Task.Completed, state.Task.Stopped)
	req := pendingCutoverSet(t, fx)
	fx.apply.State = state.Apply.Stopped

	require.NoError(t, SettlePendingCutoverAfterStop(t.Context(), fx.client.storage, slog.Default(), fx.apply))
	assert.Equal(t, storage.ControlRequestFailed, req.Status)
	assert.Equal(t, "cutover reached 1 of the 2 operations it was sent for ("+cutoverSupersededByStopMessage+")", req.ErrorMessage)
}

// payments-001 cut over on the command, then the engine refuses payments-002's
// cutover. payments-002 stays parked, so the request fails at once and says
// how far it got, instead of waiting on a member that cannot take it.
func TestLocalClient_CutoverSetRefusedByTheEngineFailsNamingHowFarItGot(t *testing.T) {
	fx := newSharedApplyFixture(state.ApplyOperation.Completed, state.ApplyOperation.WaitingForCutover, state.Task.Completed, state.Task.WaitingForCutover)
	req := pendingCutoverSet(t, fx)
	fx.engine.cutoverResult = &engine.ControlResult{Accepted: false, Message: "table is locked by another session"}

	err := fx.client.processPendingCutoverControlRequest(t.Context(), fx.apply, []*storage.Task{fx.secondTask})
	require.Error(t, err)
	assert.Equal(t, []string{"ctx-op-12"}, fx.engine.cutoverContexts)
	assert.Equal(t, storage.ControlRequestFailed, req.Status)
	assert.Equal(t, "cutover reached 1 of the 2 operations it was sent for (table is locked by another session)", req.ErrorMessage)
}

// A drive evaluates the pending cutover set, and before its settle lands the
// request is settled and re-armed for the operator's next command. The stale
// settle leaves the new command pending for the drives that will carry it.
func TestSettleCutoverSetLeavesANewerCommandPending(t *testing.T) {
	fx := newSharedApplyFixture(state.ApplyOperation.Completed, state.ApplyOperation.Completed, state.Task.Completed, state.Task.Completed)
	req := pendingCutoverSet(t, fx)
	evaluated := *req
	req.Revision++

	require.NoError(t, settleCutoverSet(t.Context(), fx.client.storage, slog.Default(), fx.apply, &evaluated, []int64{fx.first.ID, fx.second.ID}, nil))
	assert.Equal(t, storage.ControlRequestPending, req.Status)

	require.NoError(t, settleCutoverSet(t.Context(), fx.client.storage, slog.Default(), fx.apply, req, []int64{fx.first.ID, fx.second.ID}, nil))
	assert.Equal(t, storage.ControlRequestCompleted, req.Status)
}

// A cutover counts as taken only once the engine reports a task cutting over
// and no task still waits at the cutover. A task that still waits needs the
// send, so a drive whose tasks are partly cutting over still sends it.
func TestCutoverAlreadyTaken(t *testing.T) {
	tasksIn := func(states ...string) []*storage.Task {
		tasks := make([]*storage.Task, 0, len(states))
		for _, s := range states {
			tasks = append(tasks, &storage.Task{State: s})
		}
		return tasks
	}
	for _, tc := range []struct {
		name  string
		tasks []*storage.Task
		taken bool
	}{
		{name: "no tasks", tasks: nil, taken: false},
		{name: "waiting at the cutover", tasks: tasksIn(state.Task.WaitingForCutover), taken: false},
		{name: "cutting over", tasks: tasksIn(state.Task.CuttingOver), taken: true},
		{name: "cutting over beside a completed task", tasks: tasksIn(state.Task.Completed, state.Task.CuttingOver), taken: true},
		{name: "cutting over beside a task still waiting", tasks: tasksIn(state.Task.CuttingOver, state.Task.WaitingForCutover), taken: false},
		{name: "cutting over beside a task still copying", tasks: tasksIn(state.Task.CuttingOver, state.Task.Running), taken: true},
		{name: "cutting over beside a task not started", tasks: tasksIn(state.Task.CuttingOver, state.Task.Pending), taken: true},
		{name: "cutting over beside a failed task", tasks: tasksIn(state.Task.CuttingOver, state.Task.Failed), taken: true},
		{name: "still copying rows", tasks: tasksIn(state.Task.Running), taken: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.taken, cutoverAlreadyTaken(tc.tasks))
		})
	}
}
