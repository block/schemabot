package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/panicsafe"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// derivedStateRefusingApplyStore serves reads from the wrapped snapshot store
// but fails the rollout projection's state write, modelling a storage outage at
// the moment a grouped drive records the apply's settled state.
type derivedStateRefusingApplyStore struct {
	*snapshotApplyStore
	err error
}

func (s *derivedStateRefusingApplyStore) UpdateDerivedState(ctx context.Context, id int64, expectedState, newState, errorMessage string, startedAt, completedAt *time.Time) (bool, error) {
	if s.err != nil {
		return false, s.err
	}
	return s.snapshotApplyStore.UpdateDerivedState(ctx, id, expectedState, newState, errorMessage, startedAt, completedAt)
}

// pendingControlRequestStore returns a control request store holding one
// pending request of the given operation against applyID.
func pendingControlRequestStore(applyID int64, operation storage.ControlOperation) *testControlRequestStore {
	return &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ID:          1,
		ApplyID:     applyID,
		Operation:   operation,
		Status:      storage.ControlRequestPending,
		RequestedBy: "operator",
	}}}
}

// A sequential apply's last table has finished while an operator's stop is
// still pending, and the write recording the apply completed fails. Storage
// still reports the apply running, so the drive must not answer for an outcome
// it never recorded: the stop stays pending for the claim that finalizes the
// apply next, and the observer posts no terminal summary. Once the write lands,
// the same finalization settles the stop and notifies the observer exactly once.
func TestFinalizeSequentialApply_OutcomeSideEffectsWaitForTheStoredOutcome(t *testing.T) {
	cases := []struct {
		name              string
		updateErr         error
		wantStoredState   string
		wantStopStatus    storage.ControlRequestStatus
		wantTerminalCalls int
	}{
		{
			name:              "outcome write fails",
			updateErr:         errors.New("storage unavailable"),
			wantStoredState:   state.Apply.Running,
			wantStopStatus:    storage.ControlRequestPending,
			wantTerminalCalls: 0,
		},
		{
			name:              "outcome write lands",
			wantStoredState:   state.Apply.Completed,
			wantStopStatus:    storage.ControlRequestCompleted,
			wantTerminalCalls: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stored := failureLogTestApply(state.Apply.Running, 0)
			done := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Completed}
			applies := &mockApplyStore{apply: stored, updateErr: tc.updateErr}
			controlRequests := pendingControlRequestStore(stored.ID, storage.ControlOperationStop)
			client := &LocalClient{
				config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
				storage: &mockStorage{
					applies:         applies,
					tasks:           &mockTaskStore{tasks: []*storage.Task{done}},
					logs:            &mockApplyLogStore{},
					controlRequests: controlRequests,
				},
				logger: slog.Default(),
			}
			observer := &terminalRecordingObserver{}
			client.SetObserver(stored.ID, observer)

			drive := *stored
			err := client.finalizeSequentialApply(t.Context(), &drive, []*storage.Task{done}, nil, false)

			if tc.updateErr != nil {
				require.ErrorIs(t, err, tc.updateErr)
				assert.Contains(t, err.Error(), "apply-7", "the error names the apply the drive could not finalize")
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantStoredState, applies.apply.State)
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, tc.wantStopStatus, controlRequests.requests[0].Status)
			assert.Len(t, observer.terminal, tc.wantTerminalCalls)
		})
	}
}

// A sequential drive records its apply completed while an operator's stop is
// pending. The write commits but its reply is lost, so the drive sees an error
// even though storage holds the apply completed. When the completed row is
// under this drive's lease, the write landed: the drive takes the stored row as
// its own, settles the stop the outcome moots, posts the terminal summary, and
// releases the active-apply gauge. When the row carries another lease's token,
// nothing proves the write was this drive's (OW-2): the drive returns the write
// error, the stop stays pending, nothing posts, and the gauge keeps its count.
func TestFinalizeSequentialApply_SettledWriteWithALostReplyIsAdopted(t *testing.T) {
	storedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		name           string
		storedToken    string
		adopted        bool
		wantStopStatus storage.ControlRequestStatus
		wantGaugeDelta int64
	}{
		{name: "completed under this drive's lease", storedToken: "tok-a", adopted: true, wantStopStatus: storage.ControlRequestCompleted, wantGaugeDelta: 0},
		{name: "completed under another lease", storedToken: "tok-b", wantStopStatus: storage.ControlRequestPending, wantGaugeDelta: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := newTernMetricsReader(t)
			stored := failureLogTestApply(state.Apply.Running, 0)
			stored.LeaseToken = tc.storedToken
			writeErr := errors.New("connection reset by peer")
			applies := &lostReplyApplyStore{snapshotApplyStore: &snapshotApplyStore{stored: *stored}, err: writeErr, storedAt: storedAt}
			done := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Completed}
			controlRequests := pendingControlRequestStore(stored.ID, storage.ControlOperationStop)
			client := &LocalClient{
				config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
				storage: &exactProgressStorage{
					applies:         applies,
					tasks:           &exactProgressTaskStore{tasks: []*storage.Task{done}},
					logs:            &mockApplyLogStore{},
					controlRequests: controlRequests,
				},
				logger: slog.Default(),
			}
			observer := &terminalRecordingObserver{}
			client.SetObserver(stored.ID, observer)
			ctx := storage.WithApplyLease(t.Context(), storage.ApplyLease{ApplyID: stored.ID, Owner: "driver-a", Token: "tok-a"})
			// The claim that admitted this drive counted the apply.
			metrics.AdjustActiveApplies(ctx, 1, stored.Database, stored.Deployment, stored.Environment)

			drive := *stored
			err := client.finalizeSequentialApply(ctx, &drive, []*storage.Task{done}, nil, false)

			assert.Equal(t, state.Apply.Completed, applies.stored.State, "the write committed either way")
			if tc.adopted {
				require.NoError(t, err)
				assert.Equal(t, state.Apply.Completed, drive.State, "the drive adopts the outcome storage holds")
				assert.Equal(t, storedAt, drive.UpdatedAt, "the drive takes the stored row, not its own copy")
				require.Len(t, observer.terminal, 1)
				assert.Equal(t, state.Apply.Completed, observer.terminal[0].State)
			} else {
				require.ErrorIs(t, err, writeErr)
				assert.Empty(t, observer.terminal)
			}
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, tc.wantStopStatus, controlRequests.requests[0].Status)
			assert.Equal(t, tc.wantGaugeDelta, activeAppliesDelta(t, reader))
		})
	}
}

// A grouped apply with no tasks (a VSchema-only plan) has nothing left to run,
// and the write recording it completed commits but its reply is lost. When the
// completed row is under this drive's lease, the write landed: the drive takes
// the stored row as its own, records the transition in the apply log, releases
// the active-apply gauge, and posts the terminal summary. When the row carries
// another lease's token, nothing proves the write was this drive's (OW-2): the
// drive returns the write error, logs and posts nothing, and the gauge keeps
// its count.
func TestCompleteTasklessGroupedApply_SettledWriteWithALostReplyIsAdoptedOnlyUnderThisLease(t *testing.T) {
	storedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		name           string
		storedToken    string
		adopted        bool
		wantGaugeDelta int64
	}{
		{name: "completed under this drive's lease", storedToken: "tok-a", adopted: true, wantGaugeDelta: 0},
		{name: "completed under another lease", storedToken: "tok-b", wantGaugeDelta: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := newTernMetricsReader(t)
			stored := failureLogTestApply(state.Apply.Running, 0)
			stored.LeaseToken = tc.storedToken
			writeErr := errors.New("connection reset by peer")
			applies := &lostReplyApplyStore{snapshotApplyStore: &snapshotApplyStore{stored: *stored}, err: writeErr, storedAt: storedAt}
			logs := &mockApplyLogStore{}
			client := &LocalClient{
				config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeVitess},
				storage: &exactProgressStorage{
					applies:         applies,
					logs:            logs,
					controlRequests: &testControlRequestStore{},
				},
				logger: slog.Default(),
			}
			observer := &terminalRecordingObserver{}
			client.SetObserver(stored.ID, observer)
			ctx := storage.WithApplyLease(t.Context(), storage.ApplyLease{ApplyID: stored.ID, Owner: "driver-a", Token: "tok-a"})
			// The claim that admitted this drive counted the apply.
			metrics.AdjustActiveApplies(ctx, 1, stored.Database, stored.Deployment, stored.Environment)

			drive := *stored
			err := client.completeTasklessGroupedApply(ctx, &drive, "")

			assert.Equal(t, state.Apply.Completed, applies.stored.State, "the write committed either way")
			if tc.adopted {
				require.NoError(t, err)
				assert.Equal(t, state.Apply.Completed, drive.State, "the drive adopts the outcome storage holds")
				assert.Equal(t, storedAt, drive.UpdatedAt, "the drive takes the stored row, not its own copy")
				assert.True(t, hasLogMessageContaining(logs.logs, "Apply completed with state: completed"))
				require.Len(t, observer.terminal, 1)
				assert.Equal(t, state.Apply.Completed, observer.terminal[0].State)
			} else {
				require.ErrorIs(t, err, writeErr)
				assert.Empty(t, logs.logs)
				assert.Empty(t, observer.terminal)
			}
			assert.Equal(t, tc.wantGaugeDelta, activeAppliesDelta(t, reader))
		})
	}
}

// A sequential apply's first table failed permanently with a second table still
// queued behind it. The queued table must be cancelled before the apply is
// recorded failed: a pending row under a settled apply is work storage still
// offers to a drive. When storage refuses that cancellation, the drive returns
// the error with the apply still running and no terminal summary posted, for
// the next claim to finalize again; an operation drive returns the same error
// without adopting the outcome in memory, so the operator leaves its row as
// found rather than deriving it over the pending task. A drive cancelled during
// the cancellation hands the apply back with no error and no outcome. Once the
// write lands, the queued table reads cancelled and the apply failed. A
// retryable failure cancels nothing: the queued table stays pending for the
// operator's recovery and the apply records failed_retryable.
func TestFinalizeSequentialApply_QueuedTaskCancellationMustLandBeforeTheOutcome(t *testing.T) {
	cases := []struct {
		name              string
		driveContext      func(t *testing.T, apply *storage.Apply) context.Context
		failedState       string
		taskUpdateErr     error
		wantRefused       bool
		wantDriveState    string
		wantStoredState   string
		wantQueuedState   string
		wantTerminalCalls int
	}{
		{
			name:            "cancellation refused",
			failedState:     state.Task.Failed,
			taskUpdateErr:   errors.New("storage unavailable"),
			wantRefused:     true,
			wantDriveState:  state.Apply.Running,
			wantStoredState: state.Apply.Running,
			wantQueuedState: state.Task.Pending,
		},
		{
			name: "cancellation refused on an operation drive",
			driveContext: func(t *testing.T, apply *storage.Apply) context.Context {
				return storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: apply.ID, OperationID: 5, Owner: "driver-a", Token: "token-a"})
			},
			failedState:     state.Task.Failed,
			taskUpdateErr:   errors.New("storage unavailable"),
			wantRefused:     true,
			wantDriveState:  state.Apply.Running,
			wantStoredState: state.Apply.Running,
			wantQueuedState: state.Task.Pending,
		},
		{
			name: "cancellation refused on a cancelled drive",
			driveContext: func(t *testing.T, _ *storage.Apply) context.Context {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				return ctx
			},
			failedState:     state.Task.Failed,
			taskUpdateErr:   context.Canceled,
			wantDriveState:  state.Apply.Running,
			wantStoredState: state.Apply.Running,
			wantQueuedState: state.Task.Pending,
		},
		{
			name:              "cancellation lands",
			failedState:       state.Task.Failed,
			wantDriveState:    state.Apply.Failed,
			wantStoredState:   state.Apply.Failed,
			wantQueuedState:   state.Task.Cancelled,
			wantTerminalCalls: 1,
		},
		{
			name:            "retryable failure leaves the queued table pending",
			failedState:     state.Task.FailedRetryable,
			taskUpdateErr:   errors.New("storage unavailable"),
			wantDriveState:  state.Apply.FailedRetryable,
			wantStoredState: state.Apply.FailedRetryable,
			wantQueuedState: state.Task.Pending,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stored := failureLogTestApply(state.Apply.Running, 0)
			failed := &storage.Task{
				ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders",
				State: tc.failedState, ErrorMessage: "engine refused the statement",
			}
			queued := &storage.Task{ID: 2, TaskIdentifier: "task-2", ApplyID: stored.ID, TableName: "users", State: state.Task.Pending}
			applies := &mockApplyStore{apply: stored}
			client := &LocalClient{
				config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
				storage: &mockStorage{
					applies:         applies,
					tasks:           &mockTaskStore{tasks: []*storage.Task{failed, queued}, updateErr: tc.taskUpdateErr},
					logs:            &mockApplyLogStore{},
					controlRequests: &testControlRequestStore{},
				},
				logger: slog.Default(),
			}
			observer := &terminalRecordingObserver{}
			client.SetObserver(stored.ID, observer)
			ctx := t.Context()
			if tc.driveContext != nil {
				ctx = tc.driveContext(t, stored)
			}

			drive := *stored
			err := client.finalizeSequentialApply(ctx, &drive, []*storage.Task{failed, queued}, failed, false)

			if tc.wantRefused {
				require.ErrorIs(t, err, tc.taskUpdateErr)
				require.ErrorIs(t, err, ErrTaskVerdictRefused, "the operator reads this to leave an operation drive's row claimable")
				assert.Contains(t, err.Error(), "apply-7", "the error names the apply the drive could not finalize")
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantDriveState, drive.State, "the in-memory outcome is adopted only once every queued cancellation landed")
			assert.Equal(t, tc.wantStoredState, applies.apply.State)
			assert.Equal(t, tc.wantQueuedState, queued.State)
			assert.Len(t, observer.terminal, tc.wantTerminalCalls)
		})
	}
}

// A previous drive settled every task of an apply but exited before it could
// record the apply's outcome, so the apply was re-claimed still running with an
// operator's revert pending. The re-claim finds no remaining work and records
// the apply completed; the revert that outcome moots settles before the
// terminal summary posts, rather than staying pending on an apply nothing will
// claim again.
func TestResumeApplyWithTasks_NoRemainingWorkSettlesMootedRequests(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &exactProgressTaskStore{}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	plan := &storage.Plan{ID: 5}
	apply.PlanID = plan.ID
	applies.stored = *apply
	store := c.storage.(*exactProgressStorage)
	store.plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
	controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
	store.controlRequests = controlRequests
	for _, task := range tasks {
		task.State = state.Task.Completed
	}
	taskStore.tasks = tasks
	observer := &terminalRecordingObserver{}
	c.SetObserver(apply.ID, observer)
	reader := newTernMetricsReader(t)

	require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

	assert.Equal(t, state.Apply.Completed, applies.stored.State)
	assert.Equal(t, int64(-1), activeAppliesDelta(t, reader), "completing the apply releases it from the active-apply gauge")
	require.Len(t, controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status,
		"the completed outcome outran the pending revert")
	assert.True(t, hasLogMessageContaining(logs.logs, "Revert did not take effect: the schema change completed before the revert could take effect"),
		"the apply history records that the revert never landed")
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Completed, observer.terminal[0].State)
	assert.Empty(t, eng.applied, "an apply with no remaining work hands nothing to the engine")
}

// The same re-claimed apply with an operator's skip-revert pending instead.
// The completed outcome is the revert window closing with the change kept,
// which is what the skip-revert asked for, so the drive that stores it answers
// the skip-revert as carried out rather than leaving it pending.
func TestResumeApplyWithTasks_NoRemainingWorkCompletesPendingSkipRevert(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &exactProgressTaskStore{}
	c, _, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	plan := &storage.Plan{ID: 5}
	apply.PlanID = plan.ID
	applies.stored = *apply
	store := c.storage.(*exactProgressStorage)
	store.plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
	controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationSkipRevert)
	store.controlRequests = controlRequests
	for _, task := range tasks {
		task.State = state.Task.Completed
	}
	taskStore.tasks = tasks
	observer := &terminalRecordingObserver{}
	c.SetObserver(apply.ID, observer)

	require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

	assert.Equal(t, state.Apply.Completed, applies.stored.State)
	require.Len(t, controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestCompleted, controlRequests.requests[0].Status,
		"the completed outcome is the skip-revert having taken effect")
	assert.False(t, hasLogMessageContaining(logs.logs, "did not take effect"),
		"a skip-revert that took effect is not disclosed as not applied")
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Completed, observer.terminal[0].State)
}

// A grouped drive failed every task of an apply, then the write recording the
// apply failed did not land, so the apply was re-claimed still running over
// settled task rows with an operator's revert pending. The live schema of the
// failed task's table already matches the reviewed target, so a re-plan would
// read that task as done. The tasks carry the outcome instead: the re-claim
// records the apply failed with the failed task's error, leaves that task
// failed, settles the revert the failure moots, and posts the failed summary,
// without handing anything to the engine.
func TestResumeApplyWithTasks_SettledFailedTaskFailsTheApply(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &exactProgressTaskStore{}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	plan := &storage.Plan{ID: 5}
	apply.PlanID = plan.ID
	applies.stored = *apply
	store := c.storage.(*exactProgressStorage)
	store.plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
	controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
	store.controlRequests = controlRequests
	failed, done := tasks[0], tasks[1]
	failed.TableName = "orders"
	failed.State = state.Task.Failed
	failed.ErrorMessage = "deploy request 5 not found"
	done.State = state.Task.Completed
	taskStore.tasks = tasks
	observer := &terminalRecordingObserver{}
	c.SetObserver(apply.ID, observer)

	require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

	assert.Equal(t, state.Apply.Failed, applies.stored.State)
	assert.Equal(t, "deploy request 5 not found", applies.stored.ErrorMessage)
	assert.Equal(t, state.Task.Failed, failed.State, "a failed task stays failed")
	require.Len(t, controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status,
		"the failed outcome outran the pending revert")
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
	assert.Empty(t, eng.applied, "an apply whose tasks are all settled hands nothing to the engine")
}

// A grouped drive failed its engine operation, but the write failing one of
// its two tasks was refused and so was the apply's, so the apply was
// re-claimed running with one task failed and its sibling still running. The
// grouped tasks are one engine operation, so the failed task decides the
// outcome: the re-claim fails the sibling with it and records the apply failed,
// rather than re-planning the failed task to completed or re-driving the
// operation that already failed.
func TestResumeApplyWithTasks_GroupedFailedTaskFailsItsRunningSibling(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &exactProgressTaskStore{}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	plan := &storage.Plan{ID: 5}
	apply.PlanID = plan.ID
	apply.DatabaseType = storage.DatabaseTypeVitess
	applies.stored = *apply
	store := c.storage.(*exactProgressStorage)
	store.plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
	failed, sibling := tasks[0], tasks[1]
	failed.TableName = "orders"
	failed.State = state.Task.Failed
	failed.ErrorMessage = "deploy request 5 not found"
	taskStore.tasks = tasks
	observer := &terminalRecordingObserver{}
	c.SetObserver(apply.ID, observer)

	require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

	assert.Equal(t, state.Apply.Failed, applies.stored.State)
	assert.Equal(t, "deploy request 5 not found", applies.stored.ErrorMessage)
	assert.Equal(t, state.Task.Failed, failed.State, "a failed task stays failed")
	assert.Equal(t, state.Task.Failed, sibling.State, "the running sibling fails with its engine operation")
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
	assert.Empty(t, eng.applied, "the failed engine operation is not re-driven")
}

// An on_failure "continue" rollout grouped under defer-cutover has failed its
// first deployment and holds running_degraded with its second deployment never
// started, and an operator queues a stop. No operation is claimable, so stop
// reconciliation claims the whole apply and drives every task. The failed
// sibling's task is the rollout's own record of that deployment's outcome, not
// an unrecorded failure of this drive (ST-10, CO-4): the stop is delivered,
// the never-started sibling is left stopped and resumable, and no terminal
// summary posts.
func TestStopReconciliationOfContinueRolloutDeliversTheStop(t *testing.T) {
	opA, opB := int64(1), int64(2)
	apply := &storage.Apply{
		ID: 31, ApplyIdentifier: "apply-continue-stop", PlanID: 5,
		Database: "orders", Deployment: "orders", DatabaseType: storage.DatabaseTypeMySQL,
		Engine: storage.EngineSpirit, Environment: "staging",
		State:   state.Apply.RunningDegraded,
		Options: []byte(`{"defer_cutover":true}`),
	}
	failed := &storage.Task{ID: 1, ApplyID: apply.ID, ApplyOperationID: &opA, TaskIdentifier: "task-region-a",
		Database: "orders", DatabaseType: storage.DatabaseTypeMySQL, TableName: "orders",
		State: state.Task.Failed, ErrorMessage: "region-a: cutover failed"}
	pending := &storage.Task{ID: 2, ApplyID: apply.ID, ApplyOperationID: &opB, TaskIdentifier: "task-region-b",
		Database: "orders", DatabaseType: storage.DatabaseTypeMySQL, TableName: "orders",
		State: state.Task.Pending}
	tasks := []*storage.Task{failed, pending}
	applies := &snapshotApplyStore{stored: *apply}
	requests := pendingControlRequestStore(apply.ID, storage.ControlOperationStop)
	client := &LocalClient{
		config:       LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
		spiritEngine: &permanentProgressEngine{},
		storage: &exactProgressStorage{
			applies:         applies,
			tasks:           &exactProgressTaskStore{tasks: tasks},
			controlRequests: requests,
			plans:           &scriptedPlanStore{},
		},
		logger: slog.Default(),
	}
	options := apply.GetOptions().Map()
	require.True(t, client.usesGroupedApply(apply, options), "the rollout is grouped")
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	require.NoError(t, client.resumeApplyWithTasks(t.Context(), apply, nil, tasks, options, false, false))

	assert.Equal(t, state.Task.Failed, failed.State, "the failed deployment keeps its own record")
	assert.Equal(t, "region-a: cutover failed", failed.ErrorMessage)
	assert.Equal(t, state.Task.Stopped, pending.State,
		"a deployment that never started is stopped, not failed with its sibling's error")
	assert.Equal(t, state.Apply.Stopped, applies.stored.State,
		"a continue rollout holding a never-started sibling is stopped by the operator's stop, not failed")
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestCompleted, requests.requests[0].Status, "the stop is delivered")
	assert.Empty(t, observer.terminal, "a rollout that has not settled owes no terminal summary")
}

// Every task of a single operation belongs to it, whether the rows name the
// operation or predate operation rows; tasks naming different operations are a
// rollout's, whose failure the projection weighs instead.
func TestTasksShareOneOperation(t *testing.T) {
	opA, opB, opAAgain := int64(1), int64(2), int64(1)
	cases := []struct {
		name  string
		tasks []*storage.Task
		want  bool
	}{
		{name: "no tasks", want: true},
		{name: "tasks naming no operation", tasks: []*storage.Task{{}, {}}, want: true},
		{name: "tasks naming one operation", tasks: []*storage.Task{{ApplyOperationID: &opA}, {ApplyOperationID: &opAAgain}}, want: true},
		{name: "tasks naming two operations", tasks: []*storage.Task{{ApplyOperationID: &opA}, {ApplyOperationID: &opB}}, want: false},
		{name: "one task naming an operation beside one that does not", tasks: []*storage.Task{{ApplyOperationID: &opA}, {}}, want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, tasksShareOneOperation(tc.tasks))
		})
	}
}

// A stored permanent failure is the sequential drive's first read only when
// every task ahead of it in drive order is already terminal; a task that still
// has to run first, or a retryable pause, leaves the drive to resume as usual.
func TestStoredFailureAheadOfWork(t *testing.T) {
	failed := &storage.Task{TaskIdentifier: "task_failed", State: state.Task.Failed}
	pending := &storage.Task{TaskIdentifier: "task_pending", State: state.Task.Pending}
	cancelled := &storage.Task{TaskIdentifier: "task_cancelled", State: state.Task.Cancelled}
	retryable := &storage.Task{TaskIdentifier: "task_retryable", State: state.Task.FailedRetryable}
	cases := []struct {
		name  string
		tasks []*storage.Task
		want  *storage.Task
	}{
		{name: "no tasks", want: nil},
		{name: "failed task first", tasks: []*storage.Task{failed, pending}, want: failed},
		{name: "failed task behind a settled task", tasks: []*storage.Task{cancelled, failed, pending}, want: failed},
		{name: "failed task behind work that still has to run", tasks: []*storage.Task{pending, failed}, want: nil},
		{name: "retryable pause is not a verdict", tasks: []*storage.Task{retryable, failed}, want: nil},
		{name: "only work left", tasks: []*storage.Task{pending, pending}, want: nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Same(t, tc.want, storedFailureAheadOfWork(tc.tasks))
		})
	}
}

// An apply paused for an automatic retry over a task row that is already failed is
// retried by an operator's start. The claim is admitted and the failed task
// decides the outcome: the apply fails from it, and the start that admitted
// the claim is answered with the task's reason rather than left pending
// against an apply nothing will claim again (CO-2).
func TestResumeApplyWithTasks_SettledFailedTaskAnswersTheAdmittingStart(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &exactProgressTaskStore{}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	plan := &storage.Plan{ID: 5}
	apply.PlanID = plan.ID
	apply.State = state.Apply.FailedRetryable
	applies.stored = *apply
	store := c.storage.(*exactProgressStorage)
	store.plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
	controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationStart)
	store.controlRequests = controlRequests
	failed, done := tasks[0], tasks[1]
	failed.State = state.Task.Failed
	failed.ErrorMessage = "deploy request 5 not found"
	done.State = state.Task.Completed
	taskStore.tasks = tasks
	observer := &terminalRecordingObserver{}
	c.SetObserver(apply.ID, observer)

	require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

	assert.Equal(t, state.Apply.Failed, applies.stored.State)
	require.Len(t, controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status,
		"the start that admitted the claim is answered, not left pending or reported completed")
	assert.Contains(t, controlRequests.requests[0].ErrorMessage, "deploy request 5 not found")
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
	assert.Empty(t, eng.applied, "an apply whose tasks are all settled hands nothing to the engine")
}

// A drive cancelled before it records a failure hands the apply back untouched,
// so it owes no terminal side effects: the pending revert stays pending and no
// summary posts for an apply storage still holds active.
func TestFailApplyAndNotify_CancelledDriveOwesNoTerminalSideEffects(t *testing.T) {
	apply, task := revertWindowDrive()
	client, _ := newFailureLogTestClient(apply, []*storage.Task{task})
	requests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
	client.storage.(*controlTestStorage).controlRequests = requests
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	require.NoError(t, client.failApplyAndNotify(cancelledDriveContext(t), apply, []*storage.Task{task}, "context canceled"))

	assert.Equal(t, state.Apply.RevertWindow, apply.State)
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status)
	assert.Empty(t, observer.terminal, "no summary for an apply storage still holds active")
}

// A stopped apply is being driven for its pending start when a concurrent stop
// settles it again before the drive records its failure. The drive adopts the
// stored stopped verdict, so the start stays deliverable to the claim that
// resumes the apply next instead of being failed with a reason that did not
// settle it.
func TestFailApplyAndNotify_AdoptedStoppedVerdictKeepsTheStartDeliverable(t *testing.T) {
	stored := failureLogTestApply(state.Apply.Stopped, 0)
	task := &storage.Task{ID: 1, ApplyID: stored.ID, TaskIdentifier: "task-1", State: state.Task.Stopped}
	requests := pendingControlRequestStore(stored.ID, storage.ControlOperationStart)
	client := &LocalClient{
		config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
		storage: &mockStorage{
			applies:         &mockApplyStore{apply: stored},
			tasks:           &mockTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: requests,
		},
		logger: slog.Default(),
	}
	observer := &terminalRecordingObserver{}
	client.SetObserver(stored.ID, observer)
	drive := *stored
	drive.State = state.Apply.Resuming

	require.NoError(t, client.failApplyAndNotify(t.Context(), &drive, []*storage.Task{task}, "engine rejected resume"))

	assert.Equal(t, state.Apply.Stopped, drive.State, "the drive adopts the stored verdict")
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status,
		"a stopped apply's start stays deliverable to the claim that resumes it")
}

// A whole-apply grouped resume fails permanently and the write recording the
// apply failed is refused: storage still reports the apply active, so the drive
// returns the write error, leaves the admitting start pending for the claim
// that settles the apply next, and posts no terminal summary.
func TestHandleGroupedResumeFailure_RefusedFailureWritePostsNoSummary(t *testing.T) {
	writeErr := errors.New("storage unavailable")
	stored := failureLogTestApply(state.Apply.Resuming, 0)
	task := &storage.Task{ID: 1, ApplyID: stored.ID, TaskIdentifier: "task-1", State: state.Task.Running}
	requests := pendingControlRequestStore(stored.ID, storage.ControlOperationStart)
	client := &LocalClient{
		config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
		storage: &mockStorage{
			applies:         &mockApplyStore{apply: stored, updateErr: writeErr},
			tasks:           &mockTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: requests,
		},
		logger: slog.Default(),
	}
	observer := &terminalRecordingObserver{}
	client.SetObserver(stored.ID, observer)
	drive := *stored

	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: stored.ID, OperationID: 7, Token: "op-lease"})
	ctx = storage.WithApplyLease(ctx, storage.ApplyLease{ApplyID: stored.ID, Token: "apply-lease"})
	err := client.handleGroupedResumeFailure(ctx, &drive, []*storage.Task{task}, engine.NewPermanentError("engine rejected resume"))

	require.ErrorIs(t, err, writeErr)
	require.NotErrorIs(t, err, ErrGroupedResumeFailureCommitted)
	assert.Equal(t, state.Apply.Resuming, drive.State)
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status)
	assert.Empty(t, observer.terminal, "no summary for a failure storage did not record")
}

// A resumed drive's re-plan refuses one of its task rows, so the apply fails
// before anything is handed to the engine. The stored failure owes the same
// side effects as a failure during execution: the start that admitted the
// claim is answered with the refusal, the revert the failure moots is swept,
// and the summary posts — and when the request writes do not land, the summary
// still posts for the stored failure (RC-5) with the requests left for the
// operator's post-drive settlement.
func TestResumeApplyWithTasks_BlockedTaskFailureOwesEveryTerminalSideEffect(t *testing.T) {
	settleErr := errors.New("control request store unavailable")
	cases := []struct {
		name             string
		settleErr        error
		wantStartStatus  storage.ControlRequestStatus
		wantRevertStatus storage.ControlRequestStatus
	}{
		{
			name:             "request writes land",
			wantStartStatus:  storage.ControlRequestFailed,
			wantRevertStatus: storage.ControlRequestFailed,
		},
		{
			name:             "request writes are refused",
			settleErr:        settleErr,
			wantStartStatus:  storage.ControlRequestPending,
			wantRevertStatus: storage.ControlRequestPending,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs := &mockApplyLogStore{}
			taskStore := &exactProgressTaskStore{}
			c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
			plan := &storage.Plan{ID: 5}
			apply.PlanID = plan.ID
			// A start claim moves the stored row to resuming while the drive
			// still holds the claim-time stopped snapshot.
			apply.State = state.Apply.Stopped
			applies.stored = *apply
			applies.stored.State = state.Apply.Resuming
			store := c.storage.(*exactProgressStorage)
			store.plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
			requests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{
				{ID: 1, ApplyID: apply.ID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "operator"},
				{ID: 2, ApplyID: apply.ID, Operation: storage.ControlOperationRevert, Status: storage.ControlRequestPending, RequestedBy: "operator"},
			}}
			if tc.settleErr != nil {
				store.controlRequests = &settleRefusingControlRequestStore{testControlRequestStore: requests, err: tc.settleErr}
			} else {
				store.controlRequests = requests
			}
			landed, blocked := tasks[0], tasks[1]
			landed.State = state.Task.Stopped
			blocked.State = state.Task.Stopped
			blocked.ExecutionMode = engine.ExecutionModeBlocked
			blocked.ModeReason = "the engine refuses this statement on this target"
			taskStore.tasks = tasks
			observer := &terminalRecordingObserver{}
			c.SetObserver(apply.ID, observer)

			require.NoError(t, c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false))

			assert.Equal(t, state.Apply.Failed, applies.stored.State)
			assert.Contains(t, applies.stored.ErrorMessage, "the engine refuses this statement on this target")
			assert.Equal(t, state.Task.Completed, landed.State, "the statement that already landed is settled by the re-plan")
			assert.Equal(t, state.Task.Failed, blocked.State, "the refused row fails with the apply")
			require.Len(t, requests.requests, 2)
			assert.Equal(t, tc.wantStartStatus, requests.requests[0].Status)
			assert.Equal(t, tc.wantRevertStatus, requests.requests[1].Status)
			require.Len(t, observer.terminal, 1, "the stored failure owes its terminal summary")
			assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
			assert.Empty(t, eng.applied, "a refused row is never handed to the engine")
		})
	}
}

// A fresh grouped drive fails before or at the engine call: the plan carries
// no namespace data, the engine refuses permanently, the engine does not
// accept the change, or the engine accepts a Vitess change without the resume
// state the drive needs to follow it. Each is a failure storage records, so
// each settles the revert the failure moots and posts the terminal summary;
// nothing later re-claims a failed apply to do either.
func TestExecuteGroupedApply_FailureReturnsOweTerminalSideEffects(t *testing.T) {
	cases := []struct {
		name          string
		namespaces    map[string]*storage.NamespacePlanData
		engine        *fakeControlEngine
		wantErrorText string
	}{
		{
			name:          "plan has no namespace data",
			engine:        &fakeControlEngine{},
			wantErrorText: "plan has no namespace data",
		},
		{
			name:          "engine refuses permanently",
			namespaces:    map[string]*storage.NamespacePlanData{"commerce": {}},
			engine:        &fakeControlEngine{applyErr: engine.NewPermanentError("deploy request rejected")},
			wantErrorText: "deploy request rejected",
		},
		{
			name:          "engine does not accept the change",
			namespaces:    map[string]*storage.NamespacePlanData{"commerce": {}},
			engine:        &fakeControlEngine{applyResult: &engine.ApplyResult{Accepted: false, Message: "schema change not accepted"}},
			wantErrorText: "schema change not accepted",
		},
		{
			name:          "engine accepts without resume state",
			namespaces:    map[string]*storage.NamespacePlanData{"commerce": {}},
			engine:        &fakeControlEngine{applyResult: &engine.ApplyResult{Accepted: true}},
			wantErrorText: "engine accepted Vitess apply without resume state",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			operationID := int64(7)
			apply := &storage.Apply{
				ID: 42, ApplyIdentifier: "apply-grouped-failure", Database: "testdb",
				DatabaseType: storage.DatabaseTypeVitess, Engine: storage.EnginePlanetScale,
				State: state.Apply.Pending,
			}
			tasks := []*storage.Task{{
				ID: 7, ApplyID: apply.ID, ApplyOperationID: &operationID, TaskIdentifier: "task-grouped-failure",
				Database: "testdb", DatabaseType: storage.DatabaseTypeVitess, Namespace: "commerce", TableName: "users",
				DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", DDLAction: "alter",
				State: state.Task.Pending,
			}}
			plan := &storage.Plan{PlanIdentifier: "plan-grouped-failure", Namespaces: tc.namespaces}
			applyStore := &exactProgressApplyStore{apply: apply}
			requests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
			client := &LocalClient{
				config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
				storage: &exactProgressStorage{
					applies:         applyStore,
					tasks:           &exactProgressTaskStore{tasks: tasks},
					controlRequests: requests,
					applyOperations: &exactProgressApplyOperationStore{},
				},
				planetscaleEngine: tc.engine,
				heartbeatInterval: time.Hour,
				logger:            slog.Default(),
			}
			observer := &terminalRecordingObserver{}
			client.SetObserver(apply.ID, observer)

			require.NoError(t, client.executeGroupedApply(t.Context(), apply, tasks, plan, nil, false))

			assert.Equal(t, state.Apply.Failed, applyStore.apply.State)
			assert.Contains(t, applyStore.apply.ErrorMessage, tc.wantErrorText)
			assert.Equal(t, state.Task.Failed, tasks[0].State)
			require.Len(t, requests.requests, 1)
			assert.Equal(t, storage.ControlRequestFailed, requests.requests[0].Status,
				"the failed outcome outran the pending revert")
			require.Len(t, observer.terminal, 1, "the stored failure owes its terminal summary")
			assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
		})
	}
}

// A fresh grouped Vitess drive whose change is already in place on the target:
// the engine accepts it with a resume state naming a deploy request that
// reported no changes, and the first progress poll reads that request as
// completed. The apply and its task settle as completed, with one terminal
// summary, rather than failing for a resume state the drive did receive.
func TestExecuteGroupedApply_ConvergedDeployRequestCompletes(t *testing.T) {
	operationID := int64(7)
	apply := &storage.Apply{
		ID: 42, ApplyIdentifier: "apply-grouped-converged", Database: "testdb",
		DatabaseType: storage.DatabaseTypeVitess, Engine: storage.EnginePlanetScale,
		State: state.Apply.Pending,
	}
	tasks := []*storage.Task{{
		ID: 7, ApplyID: apply.ID, ApplyOperationID: &operationID, TaskIdentifier: "task-grouped-converged",
		Database: "testdb", DatabaseType: storage.DatabaseTypeVitess, Namespace: "commerce", TableName: "users",
		DDL: "ALTER TABLE `users` MODIFY COLUMN `email` varchar(255)", DDLAction: "alter",
		State: state.Task.Pending,
	}}
	plan := &storage.Plan{
		PlanIdentifier: "plan-grouped-converged",
		Namespaces:     map[string]*storage.NamespacePlanData{"commerce": {}},
	}
	applyStore := &snapshotApplyStore{stored: *apply}
	eng := &fakeControlEngine{
		applyResult: &engine.ApplyResult{
			Accepted: true,
			Message:  "no changes detected",
			ResumeState: &engine.ResumeState{
				MigrationContext: apply.ApplyIdentifier,
				Metadata:         `{"branch_name":"branch-1","deploy_request_id":5}`,
			},
		},
		progressResult: &engine.ProgressResult{State: engine.StateCompleted, Message: "No changes detected"},
	}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
		storage: &exactProgressStorage{
			applies:         applyStore,
			tasks:           &exactProgressTaskStore{tasks: tasks},
			controlRequests: &testControlRequestStore{},
			applyOperations: &exactProgressApplyOperationStore{ops: []*storage.ApplyOperation{
				{ID: operationID, ApplyID: apply.ID, State: state.Apply.Pending},
			}},
		},
		planetscaleEngine:        eng,
		heartbeatInterval:        time.Hour,
		taskPollIntervalOverride: time.Millisecond,
		logger:                   slog.Default(),
	}
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	require.NoError(t, client.executeGroupedApply(t.Context(), apply, tasks, plan, nil, false))

	assert.Equal(t, state.Apply.Completed, applyStore.stored.State)
	assert.Empty(t, applyStore.stored.ErrorMessage)
	assert.Equal(t, state.Task.Completed, tasks[0].State)
	require.NotNil(t, eng.progressReq, "the drive follows the converged deploy request through a progress poll")
	assert.Equal(t, `{"branch_name":"branch-1","deploy_request_id":5}`, eng.progressReq.ResumeState.Metadata)
	require.Len(t, observer.terminal, 1, "the completed apply owes its terminal summary")
	assert.Equal(t, state.Apply.Completed, observer.terminal[0].State)
}

// A grouped Vitess resume whose stored state names no deploy request yet
// reattaches, and the engine finds the change already in place: it accepts the
// resume with a resume state naming a deploy request that reported no changes.
// The resume follows that state to a completed outcome instead of exiting for a
// resume state it did receive and re-reading the same result on every retry.
func TestLaunchAtomicResume_ConvergedDeployRequestCompletes(t *testing.T) {
	operationStore := &exactProgressApplyOperationStore{
		data: &storage.EngineResumeState{ApplyOperationID: 7, MigrationContext: "apply-reattach-vitess"},
	}
	operationStore.ops = []*storage.ApplyOperation{{ID: 7, ApplyID: 42, State: state.Apply.Recovering}}
	applyResult := &engine.ApplyResult{
		Accepted: true,
		Message:  "no changes detected",
		ResumeState: &engine.ResumeState{
			MigrationContext: "apply-reattach-vitess",
			Metadata:         `{"branch_name":"branch-1","deploy_request_id":5}`,
		},
	}
	client, apply, tasks, plan, _ := reattachResumeFixture(operationStore, applyResult)
	eng := client.planetscaleEngine.(*fakeControlEngine)
	eng.progressResult = &engine.ProgressResult{State: engine.StateCompleted, Message: "No changes detected"}
	store := client.storage.(*exactProgressStorage)
	applyStore := &snapshotApplyStore{stored: *apply}
	store.applies = applyStore
	store.controlRequests = &testControlRequestStore{}
	store.logs = &mockApplyLogStore{}
	client.heartbeatInterval = time.Hour
	client.taskPollIntervalOverride = time.Millisecond
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	err := client.launchAtomicResume(t.Context(), apply, tasks, plan, apply.GetOptions().Map(), "Recovering from checkpoint", true, false, false)

	require.NoError(t, err, "a resume state naming the converged deploy request is enough to follow it")
	assert.Equal(t, state.Apply.Completed, applyStore.stored.State)
	assert.Equal(t, state.Task.Completed, tasks[0].State)
	require.NotNil(t, eng.progressReq)
	assert.Equal(t, `{"branch_name":"branch-1","deploy_request_id":5}`, eng.progressReq.ResumeState.Metadata)
	require.Len(t, observer.terminal, 1, "the completed apply owes its terminal summary")
	assert.Equal(t, state.Apply.Completed, observer.terminal[0].State)
}

// PlanetScale accepts a Vitess deploy but its response is lost, and the
// re-read that would show the deploy started fails too, so the engine reports
// the outcome as unknown. The drive pauses the apply as failed_retryable
// instead of failing it: the deploy may be running, and recovery re-reads the
// deploy request named in the stored resume state rather than deploying again.
// Nothing terminal is owed yet, so the pending revert stays pending and no
// terminal summary posts.
func TestExecuteGroupedApply_UnknownDeployOutcomePausesForRecovery(t *testing.T) {
	operationID := int64(7)
	apply := &storage.Apply{
		ID: 42, ApplyIdentifier: "apply-grouped-unknown", Database: "testdb",
		DatabaseType: storage.DatabaseTypeVitess, Engine: storage.EnginePlanetScale,
		State: state.Apply.Pending,
	}
	tasks := []*storage.Task{{
		ID: 7, ApplyID: apply.ID, ApplyOperationID: &operationID, TaskIdentifier: "task-grouped-unknown",
		Database: "testdb", DatabaseType: storage.DatabaseTypeVitess, Namespace: "commerce", TableName: "users",
		DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", DDLAction: "alter",
		State: state.Task.Pending,
	}}
	plan := &storage.Plan{PlanIdentifier: "plan-grouped-unknown", Namespaces: map[string]*storage.NamespacePlanData{"commerce": {}}}
	applyStore := &exactProgressApplyStore{apply: apply}
	requests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
	eng := &fakeControlEngine{applyErr: engine.NewOutcomeUnknownError(
		"deploy deploy request #11: unexpected EOF (re-reading deploy request #11 to check whether the deploy started also failed: connection reset by peer)")}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeVitess},
		storage: &exactProgressStorage{
			applies:         applyStore,
			tasks:           &exactProgressTaskStore{tasks: tasks},
			controlRequests: requests,
			applyOperations: &exactProgressApplyOperationStore{},
		},
		planetscaleEngine: eng,
		heartbeatInterval: time.Hour,
		logger:            slog.Default(),
	}
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	require.NoError(t, client.executeGroupedApply(t.Context(), apply, tasks, plan, nil, false))

	assert.Equal(t, state.Apply.FailedRetryable, applyStore.apply.State)
	assert.Contains(t, applyStore.apply.ErrorMessage, "re-reading deploy request #11")
	assert.Equal(t, state.Task.FailedRetryable, tasks[0].State)
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status,
		"no outcome is settled, so the revert stays pending for the recovery")
	assert.Empty(t, observer.terminal, "a paused apply owes no terminal summary")
}

// A grouped apply's engine reports the schema change completed while an
// operator's revert is still pending, and the rollout projection's write of the
// completed state fails. Storage still reports the apply running, so the drive
// exits without answering for the outcome: the revert stays pending for the
// claim that finalizes the apply next, and the observer posts no terminal
// summary. Once the write lands, the same tick settles the revert and notifies
// the observer exactly once.
func TestPollForCompletionAtomic_OutcomeSideEffectsWaitForTheStoredOutcome(t *testing.T) {
	cases := []struct {
		name              string
		writeErr          error
		wantStoredState   string
		wantRevertStatus  storage.ControlRequestStatus
		wantTerminalCalls int
	}{
		{
			name:              "outcome write fails",
			writeErr:          errors.New("storage unavailable"),
			wantStoredState:   state.Apply.Running,
			wantRevertStatus:  storage.ControlRequestPending,
			wantTerminalCalls: 0,
		},
		{
			name:              "outcome write lands",
			wantStoredState:   state.Apply.Completed,
			wantRevertStatus:  storage.ControlRequestFailed,
			wantTerminalCalls: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eng := &lostWorkEngine{phaseSequenceEngine: phaseSequenceEngine{results: []*engine.ProgressResult{
				{State: engine.StateCompleted},
			}}}
			client, apply, tasks, _ := lostWorkAtomicPollFixture(eng, lostWorkTrustBudgetAmple)
			store := client.storage.(*exactProgressStorage)
			snapshot, ok := store.applies.(*snapshotApplyStore)
			require.True(t, ok)
			store.applies = &derivedStateRefusingApplyStore{snapshotApplyStore: snapshot, err: tc.writeErr}
			controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
			store.controlRequests = controlRequests
			observer := &terminalRecordingObserver{}
			client.SetObserver(apply.ID, observer)

			pollErr := client.pollForCompletionAtomic(t.Context(), apply, tasks, nil, nil, map[string]string{}, false)
			if tc.writeErr != nil {
				require.ErrorIs(t, pollErr, tc.writeErr)
			} else {
				require.NoError(t, pollErr)
			}

			assert.Equal(t, tc.wantStoredState, snapshot.stored.State)
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, tc.wantRevertStatus, controlRequests.requests[0].Status)
			assert.Len(t, observer.terminal, tc.wantTerminalCalls)
		})
	}
}

// lostReplyDerivedStateApplyStore commits the rollout projection's state write
// and then reports err, modelling a grouped drive's settled-state write whose
// acknowledgement was lost when the connection dropped. The committed row
// carries storedAt, when set, as its updated_at, the way a real store stamps
// the write's own time, so a drive that adopts the stored row is told apart
// from one that kept its own copy.
type lostReplyDerivedStateApplyStore struct {
	*snapshotApplyStore
	err      error
	storedAt time.Time
}

func (s *lostReplyDerivedStateApplyStore) UpdateDerivedState(ctx context.Context, id int64, expectedState, newState, errorMessage string, startedAt, completedAt *time.Time) (bool, error) {
	if _, err := s.snapshotApplyStore.UpdateDerivedState(ctx, id, expectedState, newState, errorMessage, startedAt, completedAt); err != nil {
		return false, err
	}
	if !s.storedAt.IsZero() {
		s.stored.UpdatedAt = s.storedAt
	}
	return false, s.err
}

// CheckLease accepts the lease the stored apply carries, so the drive's
// settlement writes run under it once the outcome is stored.
func (s *lostReplyDerivedStateApplyStore) CheckLease(_ context.Context, lease storage.ApplyLease) error {
	if s.stored.LeaseToken != lease.Token {
		return storage.ErrApplyLeaseLost
	}
	return nil
}

// A grouped apply over two shards settles while an operator's revert is
// pending, and the write recording the settled state commits but its reply is
// lost, so the drive sees an error. When storage holds that state under this
// drive's lease, the write landed: the drive takes the stored row as its own
// and answers for the outcome the way a write with a reply would, rather than
// leaving it for the next restart's reconciliation. A completed, failed, or
// stopped apply answers the revert it outran as not applied (none of them is
// the reverted outcome the revert asked for) and posts its terminal summary; a
// stopped apply stays counted on the active-apply gauge and the others release
// it. A failed_retryable pause answers the revert the same way, releases the
// gauge, and sends a progress update rather than a terminal summary. When the stored row
// carries another lease's token, nothing proves the write was this drive's
// (OW-2): the drive exits with the write error, the revert stays pending,
// nothing posts, and the gauge is left alone.
func TestPollForCompletionAtomic_SettledWriteWithALostReplyIsAdoptedOnlyUnderThisLease(t *testing.T) {
	const engineFailure = "copy of shard -80 failed"
	writeErr := errors.New("connection reset by peer")
	storedAt := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		name              string
		result            engine.ProgressResult
		storedToken       string
		wantState         string
		wantRevertStatus  storage.ControlRequestStatus
		wantTerminalCalls int
		wantProgressCalls int
		wantGaugeDelta    int64
	}{
		{
			name:              "completed under this drive's lease",
			result:            engine.ProgressResult{State: engine.StateCompleted},
			storedToken:       "tok-a",
			wantState:         state.Apply.Completed,
			wantRevertStatus:  storage.ControlRequestFailed,
			wantTerminalCalls: 1,
			wantGaugeDelta:    -1,
		},
		{
			name:              "failed under this drive's lease",
			result:            engine.ProgressResult{State: engine.StateFailed, ErrorMessage: engineFailure},
			storedToken:       "tok-a",
			wantState:         state.Apply.Failed,
			wantRevertStatus:  storage.ControlRequestFailed,
			wantTerminalCalls: 1,
			wantGaugeDelta:    -1,
		},
		{
			name:              "stopped under this drive's lease",
			result:            engine.ProgressResult{State: engine.StateStopped},
			storedToken:       "tok-a",
			wantState:         state.Apply.Stopped,
			wantRevertStatus:  storage.ControlRequestFailed,
			wantTerminalCalls: 1,
			wantGaugeDelta:    0,
		},
		{
			name:              "paused for retry under this drive's lease",
			result:            engine.ProgressResult{State: engine.StateFailed, Retryable: true, ErrorMessage: engineFailure},
			storedToken:       "tok-a",
			wantState:         state.Apply.FailedRetryable,
			wantRevertStatus:  storage.ControlRequestFailed,
			wantProgressCalls: 1,
			wantGaugeDelta:    -1,
		},
		{
			name:             "completed under another lease",
			result:           engine.ProgressResult{State: engine.StateCompleted},
			storedToken:      "tok-b",
			wantState:        state.Apply.Completed,
			wantRevertStatus: storage.ControlRequestPending,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := newTernMetricsReader(t)
			result := tc.result
			eng := &lostWorkEngine{phaseSequenceEngine: phaseSequenceEngine{results: []*engine.ProgressResult{&result}}}
			client, apply, tasks, _ := lostWorkAtomicPollFixture(eng, lostWorkTrustBudgetAmple)
			store := client.storage.(*exactProgressStorage)
			snapshot, ok := store.applies.(*snapshotApplyStore)
			require.True(t, ok)
			snapshot.stored.LeaseToken = tc.storedToken
			apply.LeaseToken = "tok-a"
			store.applies = &lostReplyDerivedStateApplyStore{snapshotApplyStore: snapshot, err: writeErr, storedAt: storedAt}
			controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
			store.controlRequests = controlRequests
			observer := &progressRecordingObserver{}
			client.SetObserver(apply.ID, observer)
			ctx := storage.WithApplyLease(t.Context(), storage.ApplyLease{ApplyID: apply.ID, Owner: "driver-a", Token: "tok-a"})

			pollErr := client.pollForCompletionAtomic(ctx, apply, tasks, nil, nil, map[string]string{}, false)

			assert.Equal(t, tc.wantState, snapshot.stored.State, "the write committed either way")
			adopted := tc.wantTerminalCalls+tc.wantProgressCalls > 0
			if adopted {
				require.NoError(t, pollErr)
				assert.Equal(t, tc.wantState, apply.State, "the drive adopts the outcome storage holds")
				assert.Equal(t, storedAt, apply.UpdatedAt, "the drive takes the stored row, not its own copy")
			} else {
				require.ErrorIs(t, pollErr, writeErr)
			}
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, tc.wantRevertStatus, controlRequests.requests[0].Status)
			require.Len(t, observer.terminal, tc.wantTerminalCalls)
			if tc.wantTerminalCalls > 0 {
				assert.Equal(t, tc.wantState, observer.terminal[0].State)
			}
			require.Len(t, observer.progress, tc.wantProgressCalls)
			if tc.wantProgressCalls > 0 {
				assert.Equal(t, tc.wantState, observer.progress[0].State)
				assert.Equal(t, engineFailure, observer.progress[0].ErrorMessage)
			}
			assert.Equal(t, tc.wantGaugeDelta, activeAppliesDelta(t, reader))
		})
	}
}

// driveCancellingApplyStore serves reads from the wrapped snapshot store and
// cancels the drive when the rollout projection's state write is attempted,
// failing the write the way a storage driver does once its context is gone.
// It models an operator's stop landing while a grouped drive is recording the
// apply's settled state.
type driveCancellingApplyStore struct {
	*snapshotApplyStore
	cancel context.CancelFunc
}

func (s *driveCancellingApplyStore) UpdateDerivedState(ctx context.Context, _ int64, _, _, _ string, _, _ *time.Time) (bool, error) {
	s.cancel()
	return false, ctx.Err()
}

// stopCancellingEngine reports a grouped apply still running and, on its first
// progress poll, cancels the drive the way an operator's stop does: through the
// client's registered cancel handle, leaving every other context alive.
type stopCancellingEngine struct {
	*fakeControlEngine
	client *LocalClient
}

func (e *stopCancellingEngine) Progress(ctx context.Context, req *engine.ProgressRequest) (*engine.ProgressResult, error) {
	e.client.cancelApplyHandle(e.client.currentApplyCancel(), nil)
	return e.fakeControlEngine.Progress(ctx, req)
}

// A grouped drive's context ends — an operator's stop cancels it, or its lease
// is lost — before or while the drive records an outcome. The stored apply is
// left as it stands for the next claim, and the poll hands back with no error:
// a cancelled drive is not an outcome the apply failed to record, so reporting
// it as one would have the resume pause or fail a schema change that is still
// healthy. The pending revert stays pending and no terminal summary posts.
func TestPollForCompletionAtomic_CancelledDriveHandsBackWithoutAnOutcome(t *testing.T) {
	cases := []struct {
		name   string
		engine *lostWorkEngine
		// prepare arranges the cancellation and returns the drive context.
		prepare func(t *testing.T, store *exactProgressStorage, snapshot *snapshotApplyStore) context.Context
	}{
		{
			name:   "cancelled before the next poll",
			engine: &lostWorkEngine{phaseSequenceEngine: phaseSequenceEngine{results: []*engine.ProgressResult{{State: engine.StateRunning}}}},
			prepare: func(t *testing.T, _ *exactProgressStorage, _ *snapshotApplyStore) context.Context {
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				return ctx
			},
		},
		{
			name:   "cancelled while recording the settled state",
			engine: &lostWorkEngine{phaseSequenceEngine: phaseSequenceEngine{results: []*engine.ProgressResult{{State: engine.StateCompleted}}}},
			prepare: func(t *testing.T, store *exactProgressStorage, snapshot *snapshotApplyStore) context.Context {
				ctx, cancel := context.WithCancel(t.Context())
				store.applies = &driveCancellingApplyStore{snapshotApplyStore: snapshot, cancel: cancel}
				return ctx
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, apply, tasks, _ := lostWorkAtomicPollFixture(tc.engine, lostWorkTrustBudgetAmple)
			store := client.storage.(*exactProgressStorage)
			snapshot, ok := store.applies.(*snapshotApplyStore)
			require.True(t, ok)
			controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
			store.controlRequests = controlRequests
			observer := &terminalRecordingObserver{}
			client.SetObserver(apply.ID, observer)
			ctx := tc.prepare(t, store, snapshot)

			require.NoError(t, client.pollForCompletionAtomic(ctx, apply, tasks, nil, nil, map[string]string{}, false))

			assert.Equal(t, state.Apply.Running, snapshot.stored.State, "the stored apply is left for the next claim")
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
			assert.Empty(t, observer.terminal)
		})
	}
}

// An operator stops a grouped apply while a blocking resume is polling it. The
// stop cancels only the drive, so the resume returns to its caller with no
// error and the stored apply untouched: the stop handler settles the apply on
// its own request context, and an error here would read as the engine failing
// the schema change and race that settlement with a retryable or failed
// verdict of the drive's own.
func TestLaunchAtomicResume_StopCancellingTheDriveIsNotAnEngineFailure(t *testing.T) {
	operationStore := &exactProgressApplyOperationStore{
		data: &storage.EngineResumeState{
			ApplyOperationID: 7,
			MigrationContext: "ctx-reattach",
			Metadata:         `{"branch_name":"branch-1","deploy_request_id":5}`,
		},
	}
	applyResult := &engine.ApplyResult{
		Accepted: true,
		ResumeState: &engine.ResumeState{
			MigrationContext: "ctx-reattach",
			Metadata:         `{"branch_name":"branch-1","deploy_request_id":5}`,
		},
	}
	client, apply, tasks, plan, applyStore := reattachResumeFixture(operationStore, applyResult)
	client.planetscaleEngine = &stopCancellingEngine{fakeControlEngine: client.planetscaleEngine.(*fakeControlEngine), client: client}
	client.heartbeatInterval = time.Hour
	client.taskPollIntervalOverride = time.Millisecond
	client.storage.(*exactProgressStorage).logs = &mockApplyLogStore{}
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	driveCtx, cancelDrive := context.WithCancelCause(t.Context())
	defer cancelDrive(nil)
	generation := client.setApplyCancel(cancelDrive)
	defer client.clearApplyCancel(generation)

	err := client.launchAtomicResume(driveCtx, apply, tasks, plan, apply.GetOptions().Map(), "Recovering from checkpoint", true, false, false)

	require.NoError(t, err)
	require.ErrorIs(t, driveCtx.Err(), context.Canceled, "the stop cancelled the drive")
	assert.Equal(t, state.Apply.Recovering, applyStore.apply.State, "the stored apply is left for the stop handler to settle")
	assert.Nil(t, applyStore.apply.CompletedAt)
	assert.Empty(t, observer.terminal)
}

// A sequential drive is cancelled — by an operator's stop or a lost lease —
// as it finalizes the apply, and the outcome write fails under the cancelled
// context. The failure describes the cancellation, not the outcome: the drive
// hands the apply back with no error, the stop stays pending for the stop
// handler or the next claim to settle, and no terminal summary posts.
func TestFinalizeSequentialApply_CancelledDriveHandsBackWithoutAnOutcome(t *testing.T) {
	stored := failureLogTestApply(state.Apply.Running, 0)
	done := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Completed}
	applies := &mockApplyStore{apply: stored, updateErr: context.Canceled}
	controlRequests := pendingControlRequestStore(stored.ID, storage.ControlOperationStop)
	client := &LocalClient{
		config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
		storage: &mockStorage{
			applies:         applies,
			tasks:           &mockTaskStore{tasks: []*storage.Task{done}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
		},
		logger: slog.Default(),
	}
	observer := &terminalRecordingObserver{}
	client.SetObserver(stored.ID, observer)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	drive := *stored
	require.NoError(t, client.finalizeSequentialApply(ctx, &drive, []*storage.Task{done}, nil, false))

	assert.Equal(t, state.Apply.Running, applies.apply.State)
	require.Len(t, controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
	assert.Empty(t, observer.terminal)
}

// A sequential drive failed its first table permanently, cancelled the rest,
// and exited when the write recording the apply failed. The next claim resumes
// the still-running apply: it must record the failure the task rows carry, not
// report the schema change completed.
func TestResumeApplySequential_ReclaimAfterUnrecordedFailureKeepsTheFailedVerdict(t *testing.T) {
	logs := &mockApplyLogStore{}
	taskStore := &exactProgressTaskStore{}
	c, eng, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
	tasks[0].State = state.Task.Failed
	tasks[0].ErrorMessage = "duplicate column"
	tasks[1].State = state.Task.Cancelled
	taskStore.tasks = tasks
	observer := &terminalRecordingObserver{}
	c.SetObserver(apply.ID, observer)

	require.NoError(t, c.resumeApplySequential(t.Context(), apply, tasks, &storage.Plan{}, nil))

	assert.Empty(t, eng.applied, "terminal tasks are never re-run")
	stored, err := applies.Get(t.Context(), apply.ID)
	require.NoError(t, err)
	assert.Equal(t, state.Apply.Failed, stored.State, "a failed task's verdict survives the reclaim")
	assert.Contains(t, stored.ErrorMessage, "duplicate column", "the apply carries the failed task's reason")
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
}

// settleRefusingControlRequestStore serves the wrapped store but fails every
// settlement write, modelling a storage outage that begins after the apply's
// outcome landed and before its mooted requests could be settled.
type settleRefusingControlRequestStore struct {
	*testControlRequestStore
	err error
}

func (s *settleRefusingControlRequestStore) CompletePending(context.Context, int64, storage.ControlOperation) error {
	return s.err
}

func (s *settleRefusingControlRequestStore) FailPending(context.Context, int64, storage.ControlOperation, string) error {
	return s.err
}

// The apply's outcome is stored, and only the settlement of the requests it
// moots fails. The outcome is what the summary is owed for (RC-5), so every
// drive shape still posts it and releases the apply: the unsettled stop stays
// pending for the operator's post-drive settlement, which an error return
// would have skipped by ending the drive before it.
func TestStoredOutcome_SettlementFailureStillPostsTheTerminalSummary(t *testing.T) {
	settleErr := errors.New("control request store unavailable")
	drives := map[string]func(t *testing.T) (storedState string, requests *testControlRequestStore, observer *terminalRecordingObserver, err error){
		"sequential finalization": func(t *testing.T) (string, *testControlRequestStore, *terminalRecordingObserver, error) {
			stored := failureLogTestApply(state.Apply.Running, 0)
			done := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Completed}
			applies := &mockApplyStore{apply: stored}
			controlRequests := pendingControlRequestStore(stored.ID, storage.ControlOperationRevert)
			client := &LocalClient{
				config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
				storage: &mockStorage{
					applies:         applies,
					tasks:           &mockTaskStore{tasks: []*storage.Task{done}},
					logs:            &mockApplyLogStore{},
					controlRequests: &settleRefusingControlRequestStore{testControlRequestStore: controlRequests, err: settleErr},
				},
				logger: slog.Default(),
			}
			observer := &terminalRecordingObserver{}
			client.SetObserver(stored.ID, observer)
			drive := *stored
			err := client.finalizeSequentialApply(t.Context(), &drive, []*storage.Task{done}, nil, false)
			return applies.apply.State, controlRequests, observer, err
		},
		"grouped progress tick": func(t *testing.T) (string, *testControlRequestStore, *terminalRecordingObserver, error) {
			eng := &lostWorkEngine{phaseSequenceEngine: phaseSequenceEngine{results: []*engine.ProgressResult{
				{State: engine.StateCompleted},
			}}}
			client, apply, tasks, _ := lostWorkAtomicPollFixture(eng, lostWorkTrustBudgetAmple)
			store := client.storage.(*exactProgressStorage)
			snapshot, ok := store.applies.(*snapshotApplyStore)
			require.True(t, ok)
			controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
			store.controlRequests = &settleRefusingControlRequestStore{testControlRequestStore: controlRequests, err: settleErr}
			observer := &terminalRecordingObserver{}
			client.SetObserver(apply.ID, observer)
			err := client.pollForCompletionAtomic(t.Context(), apply, tasks, nil, nil, map[string]string{}, false)
			return snapshot.stored.State, controlRequests, observer, err
		},
		"sequential resume with no remaining work": func(t *testing.T) (string, *testControlRequestStore, *terminalRecordingObserver, error) {
			logs := &mockApplyLogStore{}
			taskStore := &exactProgressTaskStore{}
			c, _, apply, applies, tasks := newLandedSiblingResume(t, taskStore, logs)
			plan := &storage.Plan{ID: 5}
			apply.PlanID = plan.ID
			applies.stored = *apply
			store := c.storage.(*exactProgressStorage)
			store.plans = &fakePlanStore{getByIDFn: func(int64) (*storage.Plan, error) { return plan, nil }}
			controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
			store.controlRequests = &settleRefusingControlRequestStore{testControlRequestStore: controlRequests, err: settleErr}
			for _, task := range tasks {
				task.State = state.Task.Completed
			}
			taskStore.tasks = tasks
			observer := &terminalRecordingObserver{}
			c.SetObserver(apply.ID, observer)
			err := c.resumeApplyWithTasks(t.Context(), apply, nil, tasks, nil, false, false)
			return applies.stored.State, controlRequests, observer, err
		},
	}
	for name, drive := range drives {
		t.Run(name, func(t *testing.T) {
			storedState, requests, observer, err := drive(t)

			require.NoError(t, err, "a stored outcome is never reported as a drive failure")
			assert.Equal(t, state.Apply.Completed, storedState)
			require.Len(t, requests.requests, 1)
			assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status,
				"the unsettled revert is left for the operator's post-drive settlement")
			require.Len(t, observer.terminal, 1, "the summary is owed for the stored outcome")
			assert.Equal(t, state.Apply.Completed, observer.terminal[0].State)
		})
	}
}

func TestRefuseBlockedTasks_SettlementFailureStillNotifies(t *testing.T) {
	apply := failureLogTestApply(state.Apply.Running, 0)
	task := &storage.Task{ID: 1, ApplyID: apply.ID, TaskIdentifier: "task-1", State: state.Task.Pending}
	client, _ := newFailureLogTestClient(apply, []*storage.Task{task})
	store := client.storage.(*controlTestStorage)
	requests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
	store.controlRequests = &settleRefusingControlRequestStore{
		testControlRequestStore: requests,
		err:                     errors.New("control request store unavailable"),
	}
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	err := client.refuseBlockedTasks(t.Context(), apply, []*storage.Task{task}, errors.New("engine refused task"))

	require.NoError(t, err)
	assert.Equal(t, state.Apply.Failed, store.applies.(*controlTestApplyStore).apply.State)
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status)
	require.Len(t, observer.terminal, 1, "the stored refusal still owes its terminal summary")
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
}

type groupedResumeApplyStore struct {
	*controlTestApplyStore
}

func (*groupedResumeApplyStore) CheckLease(context.Context, storage.ApplyLease) error {
	return nil
}

// An operator's start admitted this grouped resume and the engine refused it
// permanently. The start request is answered with the engine's reason — the
// operator reads that their command did not take effect — and the stored
// failure still posts its terminal summary.
func TestHandleGroupedResumeFailure_FailsTheAdmittingStartWithTheEngineReason(t *testing.T) {
	apply := failureLogTestApply(state.Apply.Resuming, 0)
	task := &storage.Task{ID: 1, ApplyID: apply.ID, TaskIdentifier: "task-1", State: state.Task.Running}
	client, _ := newFailureLogTestClient(apply, []*storage.Task{task})
	store := client.storage.(*controlTestStorage)
	applies := &groupedResumeApplyStore{store.applies.(*controlTestApplyStore)}
	store.applies = applies
	requests := pendingControlRequestStore(apply.ID, storage.ControlOperationStart)
	store.controlRequests = requests
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)
	engineErr := engine.NewPermanentError("engine rejected resume")

	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: apply.ID, OperationID: 7, Token: "op-lease"})
	ctx = storage.WithApplyLease(ctx, storage.ApplyLease{ApplyID: apply.ID, Token: "apply-lease"})
	err := client.handleGroupedResumeFailure(ctx, apply, []*storage.Task{task}, engineErr)

	require.ErrorIs(t, err, engineErr)
	require.ErrorIs(t, err, ErrGroupedResumeFailureCommitted)
	assert.Equal(t, state.Apply.Failed, applies.apply.State)
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, requests.requests[0].Status,
		"the start that admitted the claim is answered, not left pending or reported completed")
	assert.Contains(t, requests.requests[0].ErrorMessage, "engine rejected resume")
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
}

func TestHandleGroupedResumeFailure_SettlementFailureStillNotifies(t *testing.T) {
	apply := failureLogTestApply(state.Apply.Resuming, 0)
	task := &storage.Task{ID: 1, ApplyID: apply.ID, TaskIdentifier: "task-1", State: state.Task.Running}
	client, _ := newFailureLogTestClient(apply, []*storage.Task{task})
	store := client.storage.(*controlTestStorage)
	requests := pendingControlRequestStore(apply.ID, storage.ControlOperationStart)
	store.controlRequests = &settleRefusingControlRequestStore{
		testControlRequestStore: requests,
		err:                     errors.New("control request store unavailable"),
	}
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)
	engineErr := engine.NewPermanentError("engine rejected resume")

	err := client.handleGroupedResumeFailure(t.Context(), apply, []*storage.Task{task}, engineErr)

	require.ErrorIs(t, err, engineErr)
	assert.Equal(t, state.Apply.Failed, store.applies.(*controlTestApplyStore).apply.State)
	require.Len(t, requests.requests, 1)
	assert.Equal(t, storage.ControlRequestPending, requests.requests[0].Status)
	require.Len(t, observer.terminal, 1, "the stored failure still owes its terminal summary")
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
}

// A panic inside a drive is contained to that apply and surfaces as a
// *panicsafe.Error, so the operator routes it through its drive-panic handling
// (AV-5) instead of treating it as a transient drive failure to retry. The
// apply and its tasks are recorded failed with the panic value as the reason.
func TestRunWithRecovery_PanicSurfacesAsAContainedPanic(t *testing.T) {
	apply := failureLogTestApply(state.Apply.Running, 0)
	task := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: apply.ID, TableName: "orders", State: state.Task.Running}
	client, _ := newFailureLogTestClient(apply, []*storage.Task{task})

	err := client.runWithRecovery(t.Context(), apply, []*storage.Task{task}, func() error {
		panic("nil engine result")
	})

	var drivePanic *panicsafe.Error
	require.ErrorAs(t, err, &drivePanic, "the operator detects a contained panic by type")
	assert.Equal(t, "nil engine result", drivePanic.Value)
	assert.NotEmpty(t, drivePanic.Stack)
	assert.Equal(t, state.Apply.Failed, apply.State)
	assert.Equal(t, "panic in apply goroutine: nil engine result", apply.ErrorMessage)
	assert.Equal(t, state.Task.Failed, task.State)
}

// A function that returns its own error, even one wrapping a *panicsafe.Error,
// is not a contained panic: the drive's error passes through untouched and the
// apply is left as the drive recorded it.
func TestRunWithRecovery_ADriveErrorIsNotAPanic(t *testing.T) {
	apply := failureLogTestApply(state.Apply.Running, 0)
	client, _ := newFailureLogTestClient(apply, nil)
	driveErr := errors.New("outcome write refused")

	err := client.runWithRecovery(t.Context(), apply, nil, func() error { return driveErr })

	require.ErrorIs(t, err, driveErr)
	var drivePanic *panicsafe.Error
	assert.False(t, errors.As(err, &drivePanic))
	assert.Equal(t, state.Apply.Running, apply.State, "the drive's own error does not fail the apply here")
}

// terminalWriteRefusingApplyStore serves the wrapped snapshot store but fails
// the write that would record a terminal outcome, leaving the apply active the
// way a storage outage at finalization does.
type terminalWriteRefusingApplyStore struct {
	*snapshotApplyStore
	err error
}

func (s *terminalWriteRefusingApplyStore) Update(ctx context.Context, apply *storage.Apply) error {
	if state.IsTerminalApplyState(apply.State) {
		return s.err
	}
	return s.snapshotApplyStore.Update(ctx, apply)
}

// permanentProgressEngine answers every progress poll with a permanent error,
// the way a deploy request that no longer exists on the provider does.
type permanentProgressEngine struct {
	engine.Engine
}

func (e *permanentProgressEngine) Name() string { return "permanent-progress" }

func (e *permanentProgressEngine) Progress(context.Context, *engine.ProgressRequest) (*engine.ProgressResult, error) {
	return nil, engine.NewPermanentError("deploy request 5 not found")
}

// A grouped apply's progress poll fails permanently while an operator's revert
// is pending. Nothing re-claims a failed apply, so once the failure is stored
// the drive itself settles the revert the failure moots and posts the terminal
// summary. When the write recording the failure fails, storage still reports
// the apply running: the drive exits with the write error, the in-memory apply
// still reads running, the revert stays pending, and no summary posts.
func TestPollForCompletionAtomic_PermanentFailureSideEffectsWaitForTheStoredFailure(t *testing.T) {
	cases := []struct {
		name              string
		writeErr          error
		wantStoredState   string
		wantDriveState    string
		wantRevertStatus  storage.ControlRequestStatus
		wantTerminalCalls int
	}{
		{
			name:              "failure write fails",
			writeErr:          errors.New("storage unavailable"),
			wantStoredState:   state.Apply.Running,
			wantDriveState:    state.Apply.Running,
			wantRevertStatus:  storage.ControlRequestPending,
			wantTerminalCalls: 0,
		},
		{
			name:              "failure write lands",
			wantStoredState:   state.Apply.Failed,
			wantDriveState:    state.Apply.Failed,
			wantRevertStatus:  storage.ControlRequestFailed,
			wantTerminalCalls: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, apply, tasks, _ := lostWorkAtomicPollFixture(&permanentProgressEngine{}, lostWorkTrustBudgetAmple)
			store := client.storage.(*exactProgressStorage)
			snapshot, ok := store.applies.(*snapshotApplyStore)
			require.True(t, ok)
			if tc.writeErr != nil {
				store.applies = &terminalWriteRefusingApplyStore{snapshotApplyStore: snapshot, err: tc.writeErr}
			}
			controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
			store.controlRequests = controlRequests
			observer := &terminalRecordingObserver{}
			client.SetObserver(apply.ID, observer)

			pollErr := client.pollForCompletionAtomic(t.Context(), apply, tasks, nil, &engine.ResumeState{}, map[string]string{}, false)
			if tc.writeErr != nil {
				require.ErrorIs(t, pollErr, tc.writeErr)
				assert.Contains(t, pollErr.Error(), apply.ApplyIdentifier, "the error names the apply the drive could not fail")
			} else {
				require.NoError(t, pollErr)
			}

			assert.Equal(t, tc.wantStoredState, snapshot.stored.State)
			assert.Equal(t, tc.wantDriveState, apply.State, "the drive's apply reads terminal only when storage does")
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, tc.wantRevertStatus, controlRequests.requests[0].Status)
			require.Len(t, observer.terminal, tc.wantTerminalCalls)
			if tc.wantTerminalCalls > 0 {
				assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
				assert.Contains(t, observer.terminal[0].ErrorMessage, "deploy request 5 not found")
			}
		})
	}
}

// progressRecordingObserver records every progress update it is sent.
type progressRecordingObserver struct {
	terminalRecordingObserver
	progress []*storage.Apply
}

func (o *progressRecordingObserver) OnProgress(apply *storage.Apply, _ []*storage.Task) {
	cp := *apply
	o.progress = append(o.progress, &cp)
}

// lostReplyApplyStore commits every apply write and then reports err, modelling
// a write whose acknowledgement was lost when the connection dropped. When
// storedAt is set, the committed row carries it as its updated_at, the way a
// real store stamps the write's own time, so a drive that adopts the stored row
// is told apart from one that kept its own copy.
type lostReplyApplyStore struct {
	*snapshotApplyStore
	err      error
	storedAt time.Time
}

// CheckLease accepts the lease the stored apply carries, so the drive's
// settlement writes run under it once the failure is stored.
func (s *lostReplyApplyStore) CheckLease(_ context.Context, lease storage.ApplyLease) error {
	if s.stored.LeaseToken != lease.Token {
		return storage.ErrApplyLeaseLost
	}
	return nil
}

func (s *lostReplyApplyStore) Update(ctx context.Context, apply *storage.Apply) error {
	if err := s.snapshotApplyStore.Update(ctx, apply); err != nil {
		return err
	}
	if !s.storedAt.IsZero() {
		s.stored.UpdatedAt = s.storedAt
	}
	return s.err
}

// A grouped drive fails an apply over a failed table while an operator's
// start and revert are pending. The write recording the apply failed commits,
// but its reply is lost, so the drive sees an error. Storage holds the
// failure, so the write landed: the drive answers the start with the failure,
// settles the revert the failure moots, records the failure in the apply log,
// and posts the failed summary now, rather than leaving all of it for the
// next restart's reconciliation.
func TestFailApplyAndNotify_LandedWriteWithALostReplyOwesItsSideEffects(t *testing.T) {
	stored := failureLogTestApply(state.Apply.Running, 0)
	stored.LeaseToken = "tok-a"
	applies := &lostReplyApplyStore{snapshotApplyStore: &snapshotApplyStore{stored: *stored}, err: errors.New("connection reset by peer")}
	task := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Running}
	logs := &mockApplyLogStore{}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{
		{ID: 1, ApplyID: stored.ID, Operation: storage.ControlOperationStart, Status: storage.ControlRequestPending, RequestedBy: "operator"},
		{ID: 2, ApplyID: stored.ID, Operation: storage.ControlOperationRevert, Status: storage.ControlRequestPending, RequestedBy: "operator"},
	}}
	client := &LocalClient{
		config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
		storage: &exactProgressStorage{
			applies:         applies,
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            logs,
			controlRequests: controlRequests,
		},
		logger: slog.Default(),
	}
	observer := &terminalRecordingObserver{}
	client.SetObserver(stored.ID, observer)

	drive := *stored
	ctx := storage.WithApplyLease(t.Context(), storage.ApplyLease{ApplyID: stored.ID, Owner: "driver-a", Token: "tok-a"})
	err := client.failApplyAndNotify(ctx, &drive, []*storage.Task{task}, "engine lost its connection to the target")

	require.NoError(t, err)
	assert.Equal(t, state.Apply.Failed, applies.stored.State)
	assert.Equal(t, state.Apply.Failed, drive.State, "the drive adopts the outcome storage holds")
	require.Len(t, controlRequests.requests, 2)
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status, "the admitting start is answered with the failure")
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[1].Status, "the failure outran the pending revert")
	assert.True(t, hasLogMessageContaining(logs.logs, "Apply failed: engine lost its connection to the target"))
	require.Len(t, observer.terminal, 1)
	assert.Equal(t, state.Apply.Failed, observer.terminal[0].State)
}

// The write recording the apply failed returns an error, and storage holds the
// apply failed, but nothing proves the write was this drive's: another drive
// stored it, with its own message or with the same one under its own lease, or
// this drive's write was refused because its lease was lost, or the drive holds
// no apply lease at all. A displaced driver must not take another driver's
// outcome, or its side effects, as its own (OW-2), so the drive returns the
// write error, its copy stays as it was, and it logs and posts nothing.
func TestFailApplyAndNotify_AFailureThisDriveCannotProveIsNotLanded(t *testing.T) {
	const failure = "engine lost its connection to the target"
	ownLease := storage.ApplyLease{ApplyID: 7, Owner: "driver-a", Token: "tok-a"}
	leaseLost := fmt.Errorf("record apply: %w", storage.ErrApplyLeaseLost)
	cases := []struct {
		name          string
		storedMessage string
		storedToken   string
		writeErr      error
		lease         *storage.ApplyLease
	}{
		{name: "another drive's message", storedMessage: "another drive's failure", storedToken: "tok-a", writeErr: errors.New("connection reset by peer"), lease: &ownLease},
		{name: "a successor's same message under its own lease", storedMessage: failure, storedToken: "tok-b", writeErr: errors.New("connection reset by peer"), lease: &ownLease},
		{name: "the write was refused for a lost lease", storedMessage: failure, storedToken: "tok-a", writeErr: leaseLost, lease: &ownLease},
		// An apply driven without a lease stores no token, so only the missing
		// lease, not a token mismatch, tells this write apart.
		{name: "the drive holds no apply lease", storedMessage: failure, storedToken: "", writeErr: errors.New("connection reset by peer")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stored := failureLogTestApply(state.Apply.Failed, 0)
			stored.ErrorMessage = tc.storedMessage
			stored.LeaseToken = tc.storedToken
			applies := &storedThenRefusingApplyStore{stored: *stored, running: true, err: tc.writeErr}
			task := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Running}
			logs := &mockApplyLogStore{}
			client := &LocalClient{
				config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
				storage: &exactProgressStorage{
					applies:         applies,
					tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
					logs:            logs,
					controlRequests: &testControlRequestStore{},
				},
				logger: slog.Default(),
			}
			observer := &terminalRecordingObserver{}
			client.SetObserver(stored.ID, observer)
			ctx := t.Context()
			if tc.lease != nil {
				ctx = storage.WithApplyLease(ctx, *tc.lease)
			}

			drive := *stored
			drive.State = state.Apply.Running
			drive.ErrorMessage = ""
			drive.LeaseToken = tc.storedToken
			if tc.lease != nil {
				drive.LeaseToken = tc.lease.Token
			}
			err := client.failApplyAndNotify(ctx, &drive, []*storage.Task{task}, failure)

			require.ErrorIs(t, err, tc.writeErr)
			assert.Equal(t, state.Apply.Running, drive.State)
			assert.Empty(t, logs.logs)
			assert.Empty(t, observer.terminal)
		})
	}
}

// The re-read after an outcome write returned an error proves the write landed
// only when storage holds the apply in the state the write was recording, with
// this drive's message, under the lease this drive holds for this apply. That
// holds for a failure and for a pause for retry alike. A stored row in any
// other state is not landed even when it already carries this drive's token and
// an equal message; a lease held for a different apply proves nothing about
// this one; and a re-read that fails proves nothing at all.
func TestOutcomeWriteLanded_ProvesTheWriteOnlyFromTheWantedStateUnderThisLease(t *testing.T) {
	const failure = "engine lost its connection to the target"
	writeErr := errors.New("connection reset by peer")
	cases := []struct {
		name                 string
		storedState          string
		wantState            string
		reReadErr            error
		leaseForAnotherApply bool
		landed               bool
	}{
		{name: "failed row under this lease", storedState: state.Apply.Failed, wantState: state.Apply.Failed, landed: true},
		{name: "failed_retryable row under this lease", storedState: state.Apply.FailedRetryable, wantState: state.Apply.FailedRetryable, landed: true},
		{name: "failed row when the write recorded a pause", storedState: state.Apply.Failed, wantState: state.Apply.FailedRetryable},
		{name: "active row with a matching message and token", storedState: state.Apply.Running, wantState: state.Apply.Failed},
		{name: "cancelled row with a matching message and token", storedState: state.Apply.Cancelled, wantState: state.Apply.Failed},
		{name: "lease held for another apply", storedState: state.Apply.Failed, wantState: state.Apply.Failed, leaseForAnotherApply: true},
		{name: "re-read fails", storedState: state.Apply.Failed, wantState: state.Apply.Failed, reReadErr: errors.New("replica unavailable")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stored := failureLogTestApply(tc.storedState, 0)
			stored.ErrorMessage = failure
			stored.LeaseToken = "tok-a"
			client := &LocalClient{
				config:  LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
				storage: &exactProgressStorage{applies: &snapshotApplyStore{stored: *stored, err: tc.reReadErr}},
				logger:  slog.Default(),
			}
			lease := storage.ApplyLease{ApplyID: stored.ID, Owner: "driver-a", Token: "tok-a"}
			if tc.leaseForAnotherApply {
				lease.ApplyID = stored.ID + 1
			}
			ctx := storage.WithApplyLease(t.Context(), lease)

			landed, got := client.outcomeWriteLanded(ctx, stored, tc.wantState, failure, writeErr)

			assert.Equal(t, tc.landed, landed)
			if tc.landed {
				require.NotNil(t, got)
				assert.Equal(t, tc.wantState, got.State)
				assert.Equal(t, failure, got.ErrorMessage)
			} else {
				assert.Nil(t, got)
			}
		})
	}
}

// Storage records a failure message too long for its column cut to fit, and
// one that is not valid UTF-8 with the invalid bytes replaced. A failure write
// that committed under this drive's lease, but whose acknowledgement was lost,
// is still this drive's: the re-read compares the stored message with the
// drive's own in the form storage records it, so the drive adopts the outcome
// instead of exiting with the apply failed and its side effects left undone.
func TestOutcomeWriteLanded_OverLongFailureWhoseAcknowledgementWasLost(t *testing.T) {
	cases := []struct {
		name    string
		failure string
		stored  string
	}{
		{
			name:    "a failure past the column width",
			failure: "x" + strings.Repeat("é", 40_000),
			stored:  "x" + strings.Repeat("é", 32_765) + "…",
		},
		{
			name:    "a failure that is not valid UTF-8",
			failure: "duplicate key \xff\xfe in row",
			stored:  "duplicate key \uFFFD in row",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			row := failureLogTestApply(state.Apply.Failed, 0)
			row.ErrorMessage = tc.stored
			row.LeaseToken = "tok-a"
			client := &LocalClient{
				config:  LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
				storage: &exactProgressStorage{applies: &snapshotApplyStore{stored: *row}},
				logger:  slog.Default(),
			}
			lease := storage.ApplyLease{ApplyID: row.ID, Owner: "driver-a", Token: "tok-a"}
			ctx := storage.WithApplyLease(t.Context(), lease)

			landed, got := client.outcomeWriteLanded(ctx, row, state.Apply.Failed, tc.failure, errors.New("connection reset by peer"))

			assert.True(t, landed, "the write committed under this drive's lease and storage holds the failure")
			require.NotNil(t, got)
			assert.Equal(t, state.Apply.Failed, got.State)
			assert.True(t, tc.stored == got.ErrorMessage, "the drive continues with the message as storage holds it")
		})
	}
}

// storedThenRefusingApplyStore reads the apply as running until its first
// write, which it refuses with err, and as stored from then on, modelling a
// concurrent writer that settled the apply while this drive's write failed.
type storedThenRefusingApplyStore struct {
	storage.ApplyStore
	stored  storage.Apply
	running bool
	err     error
}

func (s *storedThenRefusingApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	cp := s.stored
	if s.running {
		cp.State = state.Apply.Running
		cp.ErrorMessage = ""
	}
	return &cp, nil
}

func (s *storedThenRefusingApplyStore) CheckLease(_ context.Context, lease storage.ApplyLease) error {
	if s.stored.LeaseToken != lease.Token {
		return storage.ErrApplyLeaseLost
	}
	return nil
}

func (s *storedThenRefusingApplyStore) Update(context.Context, *storage.Apply) error {
	s.running = false
	return s.err
}

// A drive fails or pauses an apply and the write recording it fails. Storage
// still reports the apply running, so the drive's own copy must not claim
// otherwise: it is put back to the state storage holds and the write error is
// returned for the drive to exit on, with no apply log entry and no observer
// update for an outcome that was never stored.
func TestApplyFailureWrites_RefusedWriteLeavesTheApplyAsStored(t *testing.T) {
	writeErr := errors.New("storage unavailable")
	record := map[string]func(c *LocalClient, ctx context.Context, apply *storage.Apply, tasks []*storage.Task, errMsg string) error{
		"record the failure":        (*LocalClient).failApplyWithTasks,
		"fail and post the summary": (*LocalClient).failApplyAndNotify,
		"pause for retry":           (*LocalClient).markApplyRetryableWithTasks,
	}
	for name, recordOutcome := range record {
		t.Run(name, func(t *testing.T) {
			stored := failureLogTestApply(state.Apply.Running, 0)
			task := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Running}
			logs := &mockApplyLogStore{}
			controlRequests := pendingControlRequestStore(stored.ID, storage.ControlOperationRevert)
			client := &LocalClient{
				config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
				storage: &mockStorage{
					applies:         &mockApplyStore{apply: stored, updateErr: writeErr},
					tasks:           &mockTaskStore{tasks: []*storage.Task{task}},
					logs:            logs,
					controlRequests: controlRequests,
				},
				logger: slog.Default(),
			}
			observer := &progressRecordingObserver{}
			client.SetObserver(stored.ID, observer)

			drive := *stored
			err := recordOutcome(client, t.Context(), &drive, []*storage.Task{task}, "engine lost its connection to the target")

			require.ErrorIs(t, err, writeErr)
			assert.Contains(t, err.Error(), "apply-7", "the error names the apply whose outcome was not stored")
			assert.Equal(t, state.Apply.Running, drive.State)
			assert.Empty(t, drive.ErrorMessage)
			assert.Nil(t, drive.CompletedAt)
			assert.Empty(t, logs.logs, "the apply log never reports an outcome storage did not take")
			assert.Empty(t, observer.progress)
			assert.Empty(t, observer.terminal)
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
		})
	}
}

// verdictCancellingTaskStore cancels the drive's context inside the write it refuses,
// modelling a shutdown that lands while a task verdict is being recorded.
type verdictCancellingTaskStore struct {
	*verdictRefusingTaskStore
	cancel context.CancelFunc
}

func (s *verdictCancellingTaskStore) Update(ctx context.Context, task *storage.Task) error {
	refusedBefore := s.refused
	err := s.verdictRefusingTaskStore.Update(ctx, task)
	if s.refused > refusedBefore {
		s.cancel()
	}
	return err
}

// A grouped drive fails or pauses an apply over two running tables, and storage
// refuses the write that records the first table's verdict. The apply's outcome
// — and, for an operation drive, the operation row the operator derives — is
// read from the task rows, so nothing may be recorded on top of a verdict that
// never landed: the apply stays running in storage with no apply write, no
// apply log entry, no observer update, and its pending revert still pending,
// and the refused table keeps the state and message it arrived with.
//
// What the drive returns depends on why the write was refused. A storage error
// is returned and logged as an error. A value storage cannot hold is returned
// and logged as an error that says the refusal repeats on every claim. A lost
// lease is returned so the caller can recognise it, and logged as a warning,
// since another driver now owns the apply. A drive cancelled during the write
// hands the apply back with nil and logs neither, like every other write a
// cancelled drive makes. Every log names the refused table and the apply, and
// an operation drive's log names its operation.
func TestApplyFailureWrites_RefusedTaskVerdictLeavesTheApplyActive(t *testing.T) {
	storageErr := errors.New("storage unavailable")
	record := map[string]func(c *LocalClient, ctx context.Context, apply *storage.Apply, tasks []*storage.Task, errMsg string) error{
		"record the failure":        (*LocalClient).failApplyWithTasks,
		"fail and post the summary": (*LocalClient).failApplyAndNotify,
		"pause for retry":           (*LocalClient).markApplyRetryableWithTasks,
	}
	drives := map[string]struct {
		ctx               func(t *testing.T) context.Context
		wantOperationAttr bool
	}{
		"apply drive": {ctx: func(t *testing.T) context.Context { return t.Context() }},
		"operation drive": {ctx: func(t *testing.T) context.Context {
			return storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: 7, OperationID: 3, Owner: "driver", Token: "op-token"})
		}, wantOperationAttr: true},
	}
	refusals := map[string]struct {
		err          error
		cancelsDrive bool
		wantErr      error // nil: the drive hands the apply back
		wantErrors   int
		wantWarnings int
		wantLogged   string
	}{
		"storage error":                    {err: storageErr, wantErr: storageErr, wantErrors: 1, wantLogged: "for the next claim to settle"},
		"value rejected":                   {err: fmt.Errorf("update task: %w", storage.ErrValueRejected), wantErr: storage.ErrValueRejected, wantErrors: 1, wantLogged: "every later claim is refused the same write"},
		"lease lost":                       {err: fmt.Errorf("lease-guarded task update: %w", storage.ErrApplyLeaseLost), wantErr: storage.ErrApplyLeaseLost, wantWarnings: 1, wantLogged: "lease was lost"},
		"drive cancelled during the write": {err: context.Canceled, cancelsDrive: true},
	}
	for name, recordOutcome := range record {
		for driveName, driveKind := range drives {
			for refusalName, refusal := range refusals {
				t.Run(name+"/"+driveName+"/"+refusalName, func(t *testing.T) {
					ctx, cancel := context.WithCancel(driveKind.ctx(t))
					defer cancel()
					stored := failureLogTestApply(state.Apply.Running, 0)
					orders := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Running}
					users := &storage.Task{ID: 2, TaskIdentifier: "task-2", ApplyID: stored.ID, TableName: "users", State: state.Task.Running}
					refusing := newVerdictRefusingTaskStore(refusal.err, 1, orders, users)
					var tasks storage.TaskStore = refusing
					if refusal.cancelsDrive {
						tasks = &verdictCancellingTaskStore{verdictRefusingTaskStore: refusing, cancel: cancel}
					}
					applies := &mockApplyStore{apply: stored}
					logs := &mockApplyLogStore{}
					controlRequests := pendingControlRequestStore(stored.ID, storage.ControlOperationRevert)
					handler := &recordingLogHandler{}
					client := &LocalClient{
						config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
						storage: &exactProgressStorage{
							applies:         applies,
							tasks:           tasks,
							logs:            logs,
							controlRequests: controlRequests,
						},
						logger: slog.New(handler),
					}
					observer := &progressRecordingObserver{}
					client.SetObserver(stored.ID, observer)

					drive := *stored
					err := recordOutcome(client, ctx, &drive, []*storage.Task{orders, users}, "engine lost its connection to the target")

					if refusal.wantErr == nil {
						require.NoError(t, err)
					} else {
						require.ErrorIs(t, err, refusal.wantErr)
						assert.Contains(t, err.Error(), "apply-7", "the error names the apply whose task verdicts were not stored")
					}
					assert.Len(t, handler.messages(slog.LevelError), refusal.wantErrors)
					assert.Len(t, handler.messages(slog.LevelWarn), refusal.wantWarnings)
					if refusal.wantLogged != "" {
						refusalLog := append(handler.recordsAt(slog.LevelError), handler.recordsAt(slog.LevelWarn)...)
						require.Len(t, refusalLog, 1)
						assert.Contains(t, refusalLog[0].Message, refusal.wantLogged)
						attrs := recordAttrs(refusalLog[0])
						assert.Equal(t, "orders", attrs["table"], "the log names the refused table")
						assert.Equal(t, "task-1", attrs["task_id"])
						assert.Equal(t, "apply-7", attrs["apply_id"])
						if driveKind.wantOperationAttr {
							assert.Equal(t, int64(3), attrs["apply_operation_id"], "an operation drive's log names its operation")
						} else {
							assert.NotContains(t, attrs, "apply_operation_id")
						}
					}
					assert.Equal(t, 1, refusing.refused)
					assert.Equal(t, state.Task.Running, refusing.stored["task-1"].State)
					assert.Equal(t, state.Task.Running, orders.State, "the refused table keeps the state storage holds")
					assert.Empty(t, orders.ErrorMessage)
					assert.Nil(t, orders.CompletedAt)
					assert.Equal(t, state.Task.Running, refusing.stored["task-2"].State, "no later table is recorded after a refused verdict")
					assert.Equal(t, state.Apply.Running, drive.State)
					assert.Empty(t, applies.updates, "the apply is not written over an unrecorded task verdict")
					assert.Empty(t, logs.logs)
					assert.Empty(t, observer.progress)
					assert.Empty(t, observer.terminal)
					require.Len(t, controlRequests.requests, 1)
					assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
				})
			}
		}
	}
}

// recordAttrs returns a log record's attributes by key.
func recordAttrs(r slog.Record) map[string]any {
	attrs := make(map[string]any, r.NumAttrs())
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	return attrs
}

// taskRefusingTaskStore keeps task rows by value and refuses every write to one
// task, accepting every other write.
type taskRefusingTaskStore struct {
	*verdictRefusingTaskStore
	refusedTask string
}

func (s *taskRefusingTaskStore) Update(_ context.Context, task *storage.Task) error {
	if task.TaskIdentifier == s.refusedTask {
		s.refused++
		return s.err
	}
	s.stored[task.TaskIdentifier] = *task
	return nil
}

// An operation drive fails two running tables and storage refuses only the
// second table's verdict. The first verdict has landed and stays landed, and
// the helper stops there: the second table keeps the state storage holds and
// the apply is not written. The operation row the operator derives from the
// task rows as they stand reads failed while the second table still reads
// running; the stranded-task reaper, not a later claim, closes that table.
func TestFailApplyWithTasks_SecondVerdictRefusedLeavesTheSiblingRunning(t *testing.T) {
	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: 7, OperationID: 3, Owner: "driver", Token: "op-token"})
	stored := failureLogTestApply(state.Apply.Running, 0)
	orders := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Running}
	users := &storage.Task{ID: 2, TaskIdentifier: "task-2", ApplyID: stored.ID, TableName: "users", State: state.Task.Running}
	tasks := &taskRefusingTaskStore{
		verdictRefusingTaskStore: newVerdictRefusingTaskStore(errors.New("storage unavailable"), 0, orders, users),
		refusedTask:              "task-2",
	}
	applies := &mockApplyStore{apply: stored}
	client := &LocalClient{
		config: LocalConfig{Database: "orders", Type: storage.DatabaseTypeMySQL},
		storage: &exactProgressStorage{
			applies:         applies,
			tasks:           tasks,
			logs:            &mockApplyLogStore{},
			controlRequests: pendingControlRequestStore(stored.ID, storage.ControlOperationRevert),
		},
		logger: slog.New(&recordingLogHandler{}),
	}

	drive := *stored
	err := client.failApplyWithTasks(ctx, &drive, []*storage.Task{orders, users}, "engine lost its connection to the target")

	require.Error(t, err)
	assert.Equal(t, 1, tasks.refused)
	assert.Equal(t, state.Task.Failed, tasks.stored["task-1"].State, "the verdict that landed stays landed")
	assert.Equal(t, "engine lost its connection to the target", tasks.stored["task-1"].ErrorMessage)
	assert.Equal(t, state.Task.Running, tasks.stored["task-2"].State, "the refused table keeps the state storage holds")
	assert.Equal(t, state.Task.Running, users.State)
	assert.Empty(t, applies.updates, "the apply is not written over an unrecorded task verdict")
	assert.Equal(t, state.Apply.Failed, state.DeriveApplyState([]string{tasks.stored["task-1"].State, tasks.stored["task-2"].State}),
		"the operation row derived from the stored tasks settles over the running sibling")
}

// A sequential drive's engine work completes and the write recording the apply
// completed fails. The failure reaches the operator through the drive's
// execution entry point naming the apply once: the drive's own error already
// carries the apply identifier, so the entry point adds no second copy of it.
// The stored apply stays active for the next claim and no summary posts.
func TestRunApplyExecution_OutcomeWriteFailureNamesTheApplyOnce(t *testing.T) {
	writeErr := errors.New("storage unavailable")
	task := &storage.Task{
		ID: 1, ApplyID: 1, TaskIdentifier: "task-1",
		Database: "orders", TableName: "line_items", State: state.Task.Pending,
		DDL: "ALTER TABLE line_items ADD COLUMN sku VARCHAR(64)",
	}
	apply := &storage.Apply{
		ID: 1, ApplyIdentifier: "apply-1", Database: "orders",
		Environment: "staging", State: state.Apply.Pending,
	}
	snapshot := &snapshotApplyStore{stored: *apply}
	controlRequests := pendingControlRequestStore(apply.ID, storage.ControlOperationRevert)
	client := &LocalClient{
		config:                   LocalConfig{Database: "orders"},
		customEngine:             &countingEngine{},
		heartbeatInterval:        time.Hour,
		taskPollIntervalOverride: time.Millisecond,
		storage: &exactProgressStorage{
			applies:         &terminalWriteRefusingApplyStore{snapshotApplyStore: snapshot, err: writeErr},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			controlRequests: controlRequests,
			logs:            &mockApplyLogStore{},
		},
		logger: slog.Default(),
	}
	observer := &terminalRecordingObserver{}
	client.SetObserver(apply.ID, observer)

	err := client.runApplyExecution(t.Context(), apply, []*storage.Task{task}, &storage.Plan{}, nil, false)

	require.ErrorIs(t, err, writeErr)
	assert.Equal(t, 1, strings.Count(err.Error(), apply.ApplyIdentifier), "error: %s", err)
	assert.False(t, state.IsTerminalApplyState(snapshot.stored.State),
		"the stored apply stays active for the next claim; stored state was %q", snapshot.stored.State)
	require.Len(t, controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
	assert.Empty(t, observer.terminal)
}
