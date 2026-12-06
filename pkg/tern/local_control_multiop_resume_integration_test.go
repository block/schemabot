//go:build integration

package tern

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/changeevents"
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// multiOpResumeEngine is a fake engine for operation-scoped resume tests. Its
// re-plan result is configurable so a test can choose whether the driven task
// still has remaining work; Apply can be forced to reject or error so the
// failure and retry paths are exercised without a real backend; Stop can be
// forced to report the change already completed; Cancel can be forced to
// refuse; and its progress can be
// declared externally authoritative so terminal-truth reconciliation runs.
type multiOpResumeEngine struct {
	engine.Engine

	mu                    sync.Mutex
	planChanges           []engine.SchemaChange
	rejectApply           bool
	applyErr              error
	stopErr               error
	cancelErr             error
	cancelCalls           int
	authoritativeProgress bool
	applyCalls            int
}

func (e *multiOpResumeEngine) Name() string { return "multi-op-resume" }

func (e *multiOpResumeEngine) Plan(context.Context, *engine.PlanRequest) (*engine.PlanResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return &engine.PlanResult{Changes: e.planChanges}, nil
}

func (e *multiOpResumeEngine) Apply(context.Context, *engine.ApplyRequest) (*engine.ApplyResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.applyCalls++
	if e.applyErr != nil {
		return nil, e.applyErr
	}
	if e.rejectApply {
		return &engine.ApplyResult{Accepted: false, Message: "engine rejected the schema change"}, nil
	}
	return &engine.ApplyResult{Accepted: true}, nil
}

func (e *multiOpResumeEngine) Progress(context.Context, *engine.ProgressRequest) (*engine.ProgressResult, error) {
	return &engine.ProgressResult{State: engine.StateCompleted, Progress: 100}, nil
}

func (e *multiOpResumeEngine) Start(context.Context, *engine.ControlRequest) (*engine.ControlResult, error) {
	return &engine.ControlResult{Accepted: true}, nil
}

func (e *multiOpResumeEngine) Stop(context.Context, *engine.ControlRequest) (*engine.ControlResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopErr != nil {
		return nil, e.stopErr
	}
	return &engine.ControlResult{Accepted: true}, nil
}

func (e *multiOpResumeEngine) Cancel(context.Context, *engine.ControlRequest) (*engine.ControlResult, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.cancelCalls++
	if e.cancelErr != nil {
		return nil, e.cancelErr
	}
	return &engine.ControlResult{Accepted: true}, nil
}

func (e *multiOpResumeEngine) ProgressIsExternallyAuthoritative() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.authoritativeProgress
}

const multiOpResumeDDL = "ALTER TABLE `users` ADD COLUMN `email` VARCHAR(255)"

// multiOpResumeFixture is a running multi-operation apply whose parent state is
// owned by the operator's rollout projection: two operation rows, with the
// drive's own operation leased and carrying the fixture's tasks.
type multiOpResumeFixture struct {
	stor        storage.Storage
	client      *LocalClient
	eng         *multiOpResumeEngine
	apply       *storage.Apply
	opID        int64
	siblingOpID int64
	opCtx       context.Context
	tasks       []*storage.Task
	leaseDB     *sql.DB
}

// newMultiOpResumeFixture seeds a running two-operation apply with the given
// task states scoped to the first operation, stamps that operation's lease, and
// returns a context carrying the operation lease alone — the shape of an
// operator's operation-scoped drive claim.
func newMultiOpResumeFixture(t *testing.T, taskStates []string, opts ...storage.Option) *multiOpResumeFixture {
	t.Helper()
	_, dsn := setupMySQLContainer(t)
	setupStorageSchema(t, dsn)
	cleanupTasks(t, dsn)
	cleanupTestTables(t, dsn)

	ctx := t.Context()
	stor := createStorage(t, dsn, opts...)
	t.Cleanup(func() { utils.CloseAndLog(stor) })

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	client, err := NewLocalClient(LocalConfig{
		Database:  "testdb",
		Type:      storage.DatabaseTypeMySQL,
		TargetDSN: dsn,
	}, stor, logger)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(client) })
	eng := &multiOpResumeEngine{}
	client.spiritEngine = eng

	now := time.Now()
	plan := &storage.Plan{
		PlanIdentifier: fmt.Sprintf("plan-multiop-%d", now.UnixNano()),
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		Deployment:     "testdb",
		Environment:    localClientTestEnvironment,
		CreatedAt:      now,
		Namespaces: map[string]*storage.NamespacePlanData{
			"testdb": {Tables: []storage.TableChange{{Table: "users", DDL: multiOpResumeDDL, Operation: "alter"}}},
		},
	}
	planID, err := stor.Plans().Create(ctx, plan)
	require.NoError(t, err)

	apply := &storage.Apply{
		ApplyIdentifier: fmt.Sprintf("apply-multiop-%d", now.UnixNano()),
		PlanID:          planID,
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Deployment:      "testdb",
		Environment:     localClientTestEnvironment,
		State:           state.Apply.Running,
		StartedAt:       &now,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	applyID, err := stor.Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID

	opID, err := stor.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID:    applyID,
		Deployment: "testdb",
		Target:     "testdb",
		State:      state.ApplyOperation.Running,
	})
	require.NoError(t, err)
	siblingOpID, err := stor.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID:    applyID,
		Deployment: "testdb-sibling",
		Target:     "testdb-sibling",
		State:      state.ApplyOperation.Running,
	})
	require.NoError(t, err)

	tasks := make([]*storage.Task, 0, len(taskStates))
	for i, taskState := range taskStates {
		task := &storage.Task{
			TaskIdentifier:   fmt.Sprintf("task-multiop-%d-%d", now.UnixNano(), i),
			ApplyID:          applyID,
			ApplyOperationID: &opID,
			PlanID:           planID,
			Database:         "testdb",
			DatabaseType:     storage.DatabaseTypeMySQL,
			Engine:           storage.EngineSpirit,
			Environment:      localClientTestEnvironment,
			State:            taskState,
			Namespace:        "testdb",
			TableName:        "users",
			DDL:              multiOpResumeDDL,
			DDLAction:        "alter",
			CreatedAt:        now,
			UpdatedAt:        now,
		}
		_, err := stor.Tasks().Create(ctx, task)
		require.NoError(t, err)
		tasks = append(tasks, task)
	}

	leaseDB, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(leaseDB) })
	require.NoError(t, leaseDB.PingContext(ctx))
	_, err = leaseDB.ExecContext(ctx, `
		UPDATE apply_operations SET lease_owner = ?, lease_token = ?, lease_acquired_at = NOW() WHERE id = ?
	`, "op-driver", "op-token", opID)
	require.NoError(t, err)

	opCtx := storage.WithOperationLease(ctx, storage.OperationLease{
		ApplyID: applyID, OperationID: opID, Owner: "op-driver", Token: "op-token",
	})

	return &multiOpResumeFixture{
		stor: stor, client: client, eng: eng,
		apply: apply, opID: opID, siblingOpID: siblingOpID, opCtx: opCtx, tasks: tasks, leaseDB: leaseDB,
	}
}

// requireParentUntouched asserts the parent applies row still carries the state
// the operator's projection gave it — running, not completed, no error — so the
// drive provably left the parent to the projection.
func (f *multiOpResumeFixture) requireParentUntouched(t *testing.T) {
	t.Helper()
	parent, err := f.stor.Applies().Get(t.Context(), f.apply.ID)
	require.NoError(t, err)
	require.NotNil(t, parent)
	assert.Equal(t, state.Apply.Running, parent.State,
		"the parent applies row is owned by the rollout projection and must not be written by an operation-scoped drive")
	assert.Nil(t, parent.CompletedAt, "the parent must not be terminalized by an operation-scoped drive")
	assert.Empty(t, parent.ErrorMessage, "the parent must not carry a drive-written error message")
}

func (f *multiOpResumeFixture) taskState(t *testing.T, task *storage.Task) string {
	t.Helper()
	fresh, err := f.stor.Tasks().Get(t.Context(), task.TaskIdentifier)
	require.NoError(t, err)
	require.NotNil(t, fresh)
	return fresh.State
}

// An operation-scoped drive of a multi-operation apply holds only its operation
// lease; the parent applies row belongs to the operator's rollout projection.
// A sequential-mode resume must drive its own tasks to completion without ever
// writing the parent — a parent write would be refused by storage and abort the
// drive before any task work starts, leaving the operation re-claimed and
// re-refused on every operator tick while the schema change never progresses.
func TestLocalClient_SequentialOperationResumeDrivesTasksWithoutParentWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	f := newMultiOpResumeFixture(t, []string{state.Task.Pending})
	f.eng.planChanges = []engine.SchemaChange{{
		Namespace:    "testdb",
		TableChanges: []engine.TableChange{{Table: "users", DDL: multiOpResumeDDL}},
	}}

	require.NoError(t, f.client.ResumeApplyOperation(f.opCtx, f.apply, f.opID),
		"an operation-scoped sequential resume must complete without a parent-write refusal")

	assert.Equal(t, state.Task.Completed, f.taskState(t, f.tasks[0]),
		"the operation's task must be driven to completion")
	f.requireParentUntouched(t)
}

// The first operation drive of a multi-operation apply finds the parent still
// queued: pending, never started. The drive dispatches its tasks to the engine
// and leaves the parent's running state to the operator's projection. Its
// drive-start running write would be refused under the operation lease, and
// standing down on that refusal would leave every task pending and repeat the
// stand-down on every later claim, so the schema change would never start.
func TestLocalClient_OperationFirstDispatchDrivesTasksWithoutParentWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	modes := map[string][]byte{
		"sequential": nil,
		"grouped":    []byte(`{"defer_cutover":"true"}`),
	}
	for mode, options := range modes {
		t.Run(mode, func(t *testing.T) {
			f := newMultiOpResumeFixture(t, []string{state.Task.Pending})
			_, err := f.leaseDB.ExecContext(t.Context(),
				"UPDATE `applies` SET `state` = ?, `started_at` = NULL WHERE `id` = ?",
				state.Apply.Pending, f.apply.ID)
			require.NoError(t, err)
			f.apply.State = state.Apply.Pending
			f.apply.StartedAt = nil
			f.apply.Options = options
			f.eng.planChanges = []engine.SchemaChange{{
				Namespace:    "testdb",
				TableChanges: []engine.TableChange{{Table: "users", DDL: multiOpResumeDDL}},
			}}

			require.NoError(t, f.client.ResumeApplyOperation(f.opCtx, f.apply, f.opID),
				"the first dispatch under the operation lease must reach the engine")

			assert.Equal(t, 1, f.eng.applyCalls, "the operation's task must be handed to the engine")
			assert.Equal(t, state.Task.Completed, f.taskState(t, f.tasks[0]),
				"the operation's task must be driven to completion")
			parent, err := f.stor.Applies().Get(t.Context(), f.apply.ID)
			require.NoError(t, err)
			require.NotNil(t, parent)
			assert.Equal(t, state.Apply.Pending, parent.State,
				"the parent applies row is the projection's to advance; the drive must not write it running")
			assert.Nil(t, parent.StartedAt, "the parent's started time is the projection's to record")
		})
	}
}

// When the resume re-plan finds no remaining work for the operation's tasks,
// the drive marks its own tasks completed and exits; deriving the operation row
// and projecting the parent terminal is the operator's job. The drive must not
// attempt the parent completed write itself — it holds no apply lease.
func TestLocalClient_OperationResumeWithNoRemainingWorkLeavesParentToProjection(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	f := newMultiOpResumeFixture(t, []string{state.Task.Pending})

	require.NoError(t, f.client.ResumeApplyOperation(f.opCtx, f.apply, f.opID),
		"a re-plan that finds no remaining work must exit cleanly under the operation lease")

	assert.Equal(t, state.Task.Completed, f.taskState(t, f.tasks[0]),
		"a task whose live schema already matches the reviewed target settles completed")
	f.requireParentUntouched(t)
}

// When the engine rejects a task during an operation-scoped sequential resume,
// the drive settles its own tasks — the rejected one failed, queued siblings
// cancelled — and leaves the parent failed state to the operator's projection.
func TestLocalClient_OperationResumeEngineFailureSettlesTasksNotParent(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	f := newMultiOpResumeFixture(t, []string{state.Task.Pending, state.Task.Pending})
	f.eng.planChanges = []engine.SchemaChange{{
		Namespace:    "testdb",
		TableChanges: []engine.TableChange{{Table: "users", DDL: multiOpResumeDDL}},
	}}
	f.eng.rejectApply = true

	require.NoError(t, f.client.ResumeApplyOperation(f.opCtx, f.apply, f.opID),
		"an engine rejection settles the operation's tasks; the drive itself exits cleanly")

	assert.Equal(t, state.Task.Failed, f.taskState(t, f.tasks[0]),
		"the rejected task must settle failed with the engine's verdict")
	assert.Equal(t, state.Task.Cancelled, f.taskState(t, f.tasks[1]),
		"a queued sibling task behind a failed one must settle cancelled")
	f.requireParentUntouched(t)
}

// A grouped-mode engine failure during an operation-scoped resume settles the
// drive's own tasks as failed and leaves the parent to the operator's
// projection — and the drive itself exits cleanly. The failure is already
// durably recorded in the tasks; a returned error would read as a transient
// drive failure that leaves the settled operation claimable on every operator
// poll, instead of letting the claim loop persist the operation row from its
// now-failed tasks immediately.
func TestLocalClient_OperationGroupedResumeFailureSettlesTasksAndExitsCleanly(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	f := newMultiOpResumeFixture(t, []string{state.Task.Pending})
	f.apply.Options = []byte(`{"defer_cutover":"true"}`)
	f.eng.planChanges = []engine.SchemaChange{{
		Namespace:    "testdb",
		TableChanges: []engine.TableChange{{Table: "users", DDL: multiOpResumeDDL}},
	}}
	f.eng.rejectApply = true

	require.NoError(t, f.client.ResumeApplyOperation(f.opCtx, f.apply, f.opID),
		"a non-retryable grouped failure settles the operation's tasks; the drive itself exits cleanly")

	assert.Equal(t, state.Task.Failed, f.taskState(t, f.tasks[0]),
		"a grouped failure must settle the driven task as failed")
	f.requireParentUntouched(t)
}

// A retryable engine failure during an operation-scoped grouped resume pauses
// the drive's own tasks as failed_retryable and exits cleanly; deriving the
// operation row and projecting the parent retryable state is the operator's
// job, and the paused tasks keep the work re-dispatchable on a later attempt.
func TestLocalClient_OperationGroupedResumeRetryableFailurePausesTasksNotParent(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	f := newMultiOpResumeFixture(t, []string{state.Task.Pending})
	f.apply.Options = []byte(`{"defer_cutover":"true"}`)
	f.eng.planChanges = []engine.SchemaChange{{
		Namespace:    "testdb",
		TableChanges: []engine.TableChange{{Table: "users", DDL: multiOpResumeDDL}},
	}}
	f.eng.applyErr = fmt.Errorf("copy phase lost its connection: connection reset")

	require.NoError(t, f.client.ResumeApplyOperation(f.opCtx, f.apply, f.opID),
		"a retryable grouped failure pauses the operation's tasks; the drive itself exits cleanly")

	assert.Equal(t, state.Task.FailedRetryable, f.taskState(t, f.tasks[0]),
		"a retryable engine failure must pause the driven task for operator recovery")
	f.requireParentUntouched(t)
}

// A multi-operation apply parked at waiting_for_deploy is started by whichever
// operation drive consumes the pending start request: the drive triggers the
// engine deploy and drives its tasks, but the parent running state belongs to
// the operator's projection and the start request stays pending so sibling
// operations' deferred-deploy claims can still fire. A parent write here would
// be refused by storage and abort the drive after the engine already accepted
// the deploy, re-claiming and re-starting the deploy on every operator tick.
func TestLocalClient_OperationDrivePendingStartTriggersDeployWithoutParentWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	delivered := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		delivered <- string(body)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	sender, err := changeevents.New([]changeevents.Destination{{
		URL: server.URL, Environments: []string{localClientTestEnvironment},
		Events: []string{changeevents.OperationStarted, changeevents.OperationFinished},
		Body:   `{{json .Description}}`,
	}}, slog.Default())
	require.NoError(t, err)
	t.Cleanup(sender.Close)
	f := newMultiOpResumeFixture(t, []string{state.Task.WaitingForDeploy}, storage.WithChangeEvents(sender, nil, slog.Default()))
	ctx := t.Context()
	_, err = f.leaseDB.ExecContext(ctx, "UPDATE `applies` SET `state` = ? WHERE `id` = ?",
		state.Apply.WaitingForDeploy, f.apply.ID)
	require.NoError(t, err)
	f.apply.State = state.Apply.WaitingForDeploy
	_, alreadyPending, err := f.stor.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
		ApplyID:     f.apply.ID,
		Operation:   storage.ControlOperationStart,
		Status:      storage.ControlRequestPending,
		RequestedBy: "integration-test",
	})
	require.NoError(t, err)
	require.False(t, alreadyPending)

	op, err := f.stor.ApplyOperations().Get(ctx, f.opID)
	require.NoError(t, err)
	require.NotNil(t, op)
	drive := storage.WithOperationChangeAttempt(f.opCtx, op)
	require.NoError(t, f.client.ResumeApplyOperation(drive, f.apply, f.opID),
		"consuming a pending start under the operation lease must not abort on a parent-write refusal")

	assert.Equal(t, state.Task.Completed, f.taskState(t, f.tasks[0]),
		"the started deploy must drive the operation's task to completion")
	parent, err := f.stor.Applies().Get(ctx, f.apply.ID)
	require.NoError(t, err)
	require.NotNil(t, parent)
	assert.Equal(t, state.Apply.WaitingForDeploy, parent.State,
		"the parent applies row is the projection's to advance; the drive must not write it running")
	startReq, err := f.stor.ControlRequests().GetPending(ctx, f.apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	assert.NotNil(t, startReq,
		"the start request must stay pending so sibling operations' deferred-deploy claims can still fire")

	// Commit the operation outcome as the operator does after the drive.
	require.NoError(t, f.stor.ApplyOperations().MarkCompleted(drive, f.opID))
	select {
	case description := <-delivered:
		want := fmt.Sprintf("operation.finished apply=%s operation=%d deployment=testdb attempt=1 outcome=completed", f.apply.ApplyIdentifier, f.opID)
		require.JSONEq(t, fmt.Sprintf("%q", want), description)
	case <-time.After(5 * time.Second):
		t.Fatal("deferred deploy did not report its committed outcome")
	}
}

// A stop that races the engine's own completion on an operation-scoped drive
// settles the drive's tasks to the engine's completed truth and accepts the
// stop; the parent completed write is the operator's projection to make. An
// attempted parent write would be refused by storage and turn the accepted
// settle into a drive error the claim loop re-runs forever against an engine
// that will reject the stop the same way every time.
func TestLocalClient_OperationStopAgainstCompletedEngineSettlesTasksNotParent(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	f := newMultiOpResumeFixture(t, []string{state.Task.Running})
	f.eng.stopErr = engine.NewAlreadyCompletedError("schema change already completed on the engine")

	resp, err := f.client.stopOwnedApply(f.opCtx, &ternv1.StopRequest{
		ApplyId:     f.apply.ApplyIdentifier,
		Environment: f.apply.Environment,
	}, "integration-test")
	require.NoError(t, err,
		"a stop racing engine completion must settle, not error, under the operation lease")
	require.NotNil(t, resp)
	assert.True(t, resp.Accepted, "the settle resolves the stop as accepted")

	assert.Equal(t, state.Task.Completed, f.taskState(t, f.tasks[0]),
		"the task must adopt the engine's completed outcome")
	f.requireParentUntouched(t)
}

// multiOpTargetDrainerEngine is multiOpResumeEngine for an engine that runs
// each target as its own schema change, so the stop sweep sends a stop per task
// with live work.
type multiOpTargetDrainerEngine struct {
	*multiOpResumeEngine
}

func (e *multiOpTargetDrainerEngine) DrainContext(context.Context) error { return nil }

func (e *multiOpTargetDrainerEngine) DrainTargetContext(context.Context, engine.DrainTarget) error {
	return nil
}

// On an operation-scoped drive of an engine that runs each target separately,
// every target the stop reaches has already completed. Each task adopts the
// engine's completed outcome and the stop is accepted; the parent completed
// write stays the operator's projection to make, exactly as when a single
// engine stop races completion.
func TestLocalClient_OperationStopAgainstEveryCompletedTargetSettlesTasksNotParent(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	f := newMultiOpResumeFixture(t, []string{state.Task.Running, state.Task.Running})
	f.eng.stopErr = engine.NewAlreadyCompletedError("schema change already completed on the engine")
	f.client.spiritEngine = &multiOpTargetDrainerEngine{multiOpResumeEngine: f.eng}

	resp, err := f.client.stopOwnedApply(f.opCtx, &ternv1.StopRequest{
		ApplyId:     f.apply.ApplyIdentifier,
		Environment: f.apply.Environment,
	}, "integration-test")
	require.NoError(t, err,
		"a stop that finds every target completed must settle, not error, under the operation lease")
	require.NotNil(t, resp)
	assert.True(t, resp.Accepted, "the settle resolves the stop as accepted")
	assert.Equal(t, int64(1), resp.SkippedCount, "both steps alter users on one member: one finished table")

	for _, task := range f.tasks {
		assert.Equal(t, state.Task.Completed, f.taskState(t, task),
			"task %s must adopt the engine's completed outcome", task.TaskIdentifier)
	}
	f.requireParentUntouched(t)
}

// When an operation-scoped drive finds a pending cancel but the engine's
// authoritative backend already reports the change terminal, the drive adopts
// the engine's outcome onto its own tasks and exits; the parent terminal write
// and the mooted cancel request's completion belong to the operator's
// projection, so the request stays pending until the projection resolves it.
func TestLocalClient_OperationDriveAdoptsEngineTerminalTruthWithoutParentWrites(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	f := newMultiOpResumeFixture(t, []string{state.Task.Running})
	f.eng.authoritativeProgress = true
	ctx := t.Context()
	_, alreadyPending, err := f.stor.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
		ApplyID:     f.apply.ID,
		Operation:   storage.ControlOperationCancel,
		Status:      storage.ControlRequestPending,
		RequestedBy: "integration-test",
	})
	require.NoError(t, err)
	require.False(t, alreadyPending)

	require.NoError(t, f.client.ResumeApplyOperation(f.opCtx, f.apply, f.opID),
		"adopting the engine's terminal truth must exit cleanly under the operation lease")

	assert.Equal(t, state.Task.Completed, f.taskState(t, f.tasks[0]),
		"the task must adopt the engine's completed outcome before the cancel is consumed")
	f.requireParentUntouched(t)
	cancelReq, err := f.stor.ControlRequests().GetPending(ctx, f.apply.ID, storage.ControlOperationCancel)
	require.NoError(t, err)
	assert.NotNil(t, cancelReq,
		"the mooted cancel request is the projection's to complete once the parent settles")
}

// Two shards of one apply copy under their own operations, each driven by its
// own drive on this data plane, when the operator stops the apply. Each drive
// consumes the stop at its own checkpoint and records it on its own shard's
// task under its own lease, so both operations settle stopped right away and
// none waits for a lease to go stale. The first drive to consume the stop
// leaves the other shard's task alone and does not wake the other drive, which
// would hand its operation back unsettled.
func TestLocalClient_StopSettlesEachOperationUnderItsOwnLease(t *testing.T) {
	requireEachOperationSettlesUnderItsOwnLease(t, storage.ControlOperationStop, state.Task.Stopped)
}

// The cancel twin of the stop case above.
func TestLocalClient_CancelSettlesEachOperationUnderItsOwnLease(t *testing.T) {
	requireEachOperationSettlesUnderItsOwnLease(t, storage.ControlOperationCancel, state.Task.Cancelled)
}

// An apply has a shard operation copying a table and a second operation with
// no tasks of its own, such as a VSchema-only change, each driven under its own
// lease, when the operator stops it. The task-less operation's drive consumes
// the stop first: it settles its own operation row and leaves the shard's task
// and the apply row alone, so the request stays pending for the shard's drive,
// which then records the stop on its task. Neither drive fails the request.
func TestLocalClient_StopSettlesATasklessOperationBesideATaskedOne(t *testing.T) {
	requireTasklessOperationSettlesBesideTaskedOne(t, storage.ControlOperationStop, state.ApplyOperation.Stopped, state.Task.Stopped)
}

// The cancel twin of the stop case above.
func TestLocalClient_CancelSettlesATasklessOperationBesideATaskedOne(t *testing.T) {
	requireTasklessOperationSettlesBesideTaskedOne(t, storage.ControlOperationCancel, state.ApplyOperation.Cancelled, state.Task.Cancelled)
}

func requireTasklessOperationSettlesBesideTaskedOne(t *testing.T, operation storage.ControlOperation, wantOperationState, wantTaskState string) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	f := newMultiOpResumeFixture(t, []string{state.Task.Running})
	f.client.spiritEngine = &multiOpTargetDrainerEngine{multiOpResumeEngine: f.eng}
	ctx := t.Context()

	// The sibling operation owns no tasks.
	_, err := f.leaseDB.ExecContext(ctx, `
		UPDATE apply_operations SET lease_owner = ?, lease_token = ?, lease_acquired_at = NOW() WHERE id = ?
	`, "taskless-driver", "taskless-token", f.siblingOpID)
	require.NoError(t, err)
	tasklessCtx := storage.WithOperationLease(ctx, storage.OperationLease{
		ApplyID: f.apply.ID, OperationID: f.siblingOpID, Owner: "taskless-driver", Token: "taskless-token",
	})

	_, alreadyPending, err := f.stor.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
		ApplyID:     f.apply.ID,
		Operation:   operation,
		Status:      storage.ControlRequestPending,
		RequestedBy: "integration-test",
	})
	require.NoError(t, err)
	require.False(t, alreadyPending)

	consume := func(opCtx context.Context) (bool, error) {
		if operation == storage.ControlOperationStop {
			return f.client.processPendingStopControlRequest(opCtx, f.apply)
		}
		return f.client.processPendingCancelControlRequest(opCtx, f.apply)
	}
	operationState := func(id int64) string {
		op, err := f.stor.ApplyOperations().Get(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, op)
		return op.State
	}

	standDown, err := consume(tasklessCtx)
	require.NoError(t, err, "the task-less operation's drive must settle its own operation, not fail over the sibling's tasks")
	assert.True(t, standDown, "the task-less operation's drive stands down after consuming the request")
	assert.Equal(t, wantOperationState, operationState(f.siblingOpID), "the task-less operation settles under its own lease")
	assert.Equal(t, state.ApplyOperation.Running, operationState(f.opID), "the shard operation is its own drive's to settle")
	assert.Equal(t, state.Task.Running, f.taskState(t, f.tasks[0]), "the shard's task is its own drive's to record")
	requireControlRequestStatus(t, f.stor, f.apply.ID, operation, storage.ControlRequestPending)
	f.requireParentUntouched(t)

	standDown, err = consume(f.opCtx)
	require.NoError(t, err, "the shard's drive must record the still-pending request on its own task")
	assert.True(t, standDown, "the shard's drive stands down after consuming the request")
	assert.Equal(t, wantTaskState, f.taskState(t, f.tasks[0]), "the shard's drive records the request on its own task")
	assert.Equal(t, wantOperationState, operationState(f.siblingOpID))
	f.requireParentUntouched(t)
}

func requireEachOperationSettlesUnderItsOwnLease(t *testing.T, operation storage.ControlOperation, wantTaskState string) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	f := newMultiOpResumeFixture(t, []string{state.Task.Running})
	f.client.spiritEngine = &multiOpTargetDrainerEngine{multiOpResumeEngine: f.eng}
	ctx := t.Context()

	sibling := *f.tasks[0]
	sibling.ID = 0
	sibling.TaskIdentifier = f.tasks[0].TaskIdentifier + "-sibling"
	sibling.ApplyOperationID = &f.siblingOpID
	sibling.Shard = "80-"
	_, err := f.stor.Tasks().Create(ctx, &sibling)
	require.NoError(t, err)
	_, err = f.leaseDB.ExecContext(ctx, `
		UPDATE apply_operations SET lease_owner = ?, lease_token = ?, lease_acquired_at = NOW() WHERE id = ?
	`, "sibling-driver", "sibling-token", f.siblingOpID)
	require.NoError(t, err)
	siblingCtx := storage.WithOperationLease(ctx, storage.OperationLease{
		ApplyID: f.apply.ID, OperationID: f.siblingOpID, Owner: "sibling-driver", Token: "sibling-token",
	})

	_, alreadyPending, err := f.stor.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
		ApplyID:     f.apply.ID,
		Operation:   operation,
		Status:      storage.ControlRequestPending,
		RequestedBy: "integration-test",
	})
	require.NoError(t, err)
	require.False(t, alreadyPending)

	// The client's current drive is the sibling's.
	var siblingWoken bool
	f.client.setApplyCancel(func(error) { siblingWoken = true })

	consume := func(opCtx context.Context) (bool, error) {
		if operation == storage.ControlOperationStop {
			return f.client.processPendingStopControlRequest(opCtx, f.apply)
		}
		return f.client.processPendingCancelControlRequest(opCtx, f.apply)
	}

	standDown, err := consume(f.opCtx)
	require.NoError(t, err, "the first drive must record the request on its own operation's task only")
	assert.True(t, standDown, "the first drive stands down after consuming the request")
	assert.Equal(t, wantTaskState, f.taskState(t, f.tasks[0]), "the first drive records the request on its own task")
	assert.Equal(t, state.Task.Running, f.taskState(t, &sibling),
		"the sibling's task is the sibling drive's to record, under its own lease")
	assert.False(t, siblingWoken, "the sibling's drive keeps running so it consumes the request at its next checkpoint")
	requireControlRequestStatus(t, f.stor, f.apply.ID, operation, storage.ControlRequestPending)

	standDown, err = consume(siblingCtx)
	require.NoError(t, err, "the sibling drive must record the still-pending request on its own task")
	assert.True(t, standDown, "the sibling drive stands down after consuming the request")
	assert.Equal(t, wantTaskState, f.taskState(t, &sibling), "the sibling drive records the request on its own task")
	assert.Equal(t, wantTaskState, f.taskState(t, f.tasks[0]))
	assert.False(t, siblingWoken)
	if operation == storage.ControlOperationCancel {
		assert.Equal(t, 2, f.eng.cancelCalls, "each drive cancels its own shard's engine work")
	}
	f.requireParentUntouched(t)
}
