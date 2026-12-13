package tern

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// quarantineSettlingEngine answers each settle from a fixed result per
// source table and keeps the requests, standing in for an engine that keeps
// dropped tables in pending drops.
type quarantineSettlingEngine struct {
	*controlCaptureEngine
	results   map[string]*engine.SettlePendingDropResult
	settleErr error
	settles   []*engine.SettlePendingDropRequest
}

func (e *quarantineSettlingEngine) SettlePendingDrop(_ context.Context, req *engine.SettlePendingDropRequest) (*engine.SettlePendingDropResult, error) {
	e.settles = append(e.settles, req)
	if e.settleErr != nil {
		return nil, e.settleErr
	}
	if result, ok := e.results[req.SourceTable]; ok {
		return result, nil
	}
	return &engine.SettlePendingDropResult{Outcome: engine.PendingDropSettleNeverMoved, Fenced: req.Mode == engine.PendingDropSettleFinal}, nil
}

func (e *quarantineSettlingEngine) ListPendingDrops(context.Context, *engine.Credentials) ([]engine.PendingDrop, error) {
	return nil, errors.New("a settle without a poll reads its move through SettlePendingDrop, never the listing")
}

func (e *quarantineSettlingEngine) RestorePendingDrop(context.Context, *engine.RestorePendingDropRequest) (*engine.RestorePendingDropResult, error) {
	return nil, errors.New("restore is not used by these tests")
}

func (e *quarantineSettlingEngine) DropPendingDrop(context.Context, *engine.DropPendingDropRequest) (*engine.DropPendingDropResult, error) {
	return nil, errors.New("drop is not used by these tests")
}

func (e *quarantineSettlingEngine) PrunePendingDropRecords(context.Context, *engine.PrunePendingDropRecordsRequest) (*engine.PrunePendingDropRecordsResult, error) {
	return nil, errors.New("prune is not used by these tests")
}

// settled returns the settle of table, failing the test when there is none.
func (e *quarantineSettlingEngine) settled(t *testing.T, table string) *engine.SettlePendingDropRequest {
	t.Helper()
	for _, req := range e.settles {
		if req.SourceTable == table {
			return req
		}
	}
	require.Failf(t, "no settle", "nothing settled the move of %s", table)
	return nil
}

// The settle reads the quarantine only through an engine that implements it,
// so a fake that stops implementing it must fail to build, not read nothing.
var _ engine.PendingDropQuarantine = (*quarantineSettlingEngine)(nil)

// settleCopiesFixture is an apply dropping orders and sessions, both started,
// and audit_log, still queued, against a target where the move of orders
// landed and the move of sessions never ran.
type settleCopiesFixture struct {
	client                   *LocalClient
	eng                      *quarantineSettlingEngine
	apply                    *storage.Apply
	orders, sessions, queued *storage.Task
	ordersCopy               engine.MovedCopy
}

func newSettleCopiesFixture() *settleCopiesFixture {
	apply := &storage.Apply{
		ID:              46,
		ApplyIdentifier: "apply-settle-drop",
		State:           state.Apply.Running,
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
	}
	dropTask := func(id int64, table, taskState string) *storage.Task {
		return &storage.Task{
			ID: id, ApplyID: apply.ID, TaskIdentifier: "task-" + table,
			Database: "testdb", Namespace: "testdb", TableName: table,
			DDLAction: "drop", State: taskState,
		}
	}
	f := &settleCopiesFixture{
		apply:    apply,
		orders:   dropTask(21, "orders", state.Task.Running),
		sessions: dropTask(22, "sessions", state.Task.Running),
		queued:   dropTask(23, "audit_log", state.Task.Pending),
		ordersCopy: engine.MovedCopy{
			SourceSchema: "testdb", SourceTable: "orders",
			QuarantineSchema: "_schemabot_pending_drops", QuarantineTable: "_orders_q", DropID: "drop-orders",
		},
	}
	f.eng = &quarantineSettlingEngine{
		controlCaptureEngine: &controlCaptureEngine{},
		results: map[string]*engine.SettlePendingDropResult{
			"orders": {Outcome: engine.PendingDropSettleMoved, Copy: engine.PendingDrop{
				QuarantineSchema: f.ordersCopy.QuarantineSchema, Table: f.ordersCopy.QuarantineTable,
				DropID: f.ordersCopy.DropID, SourceSchema: "testdb", SourceTable: "orders",
				ApplyIdentifier: apply.ApplyIdentifier,
			}},
		},
	}
	f.client = newMySQLControlTestClient(apply, []*storage.Task{f.orders, f.sessions, f.queued}, f.eng.controlCaptureEngine)
	f.client.spiritEngine = f.eng
	f.client.config.Metadata = map[string]string{"pending_drops": "true"}
	return f
}

func (f *settleCopiesFixture) tasks() []*storage.Task {
	return []*storage.Task{f.orders, f.sessions, f.queued}
}

// A cancel records its tasks with no final snapshot, so a DROP whose RENAME
// landed after the last poll takes its copy from the target, read under the
// server lock by the drop ID the move derived. A cancel ends the apply's moves
// for good, so each settle is final and a move that never ran is fenced. A
// task that never started reads nothing.
func TestMarkTasksWithState_RecordsTheCopyALandedDropMoved(t *testing.T) {
	f := newSettleCopiesFixture()

	marked, _, _, err := f.client.markTasksWithState(t.Context(), f.tasks(), f.apply.ID,
		StatementIndex[engine.TableProgress]{}, nil, state.Task.Cancelled)

	require.NoError(t, err)
	assert.Equal(t, int64(3), marked)
	assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies,
		"the DROP that landed records the copy this apply moved")
	assert.Empty(t, f.sessions.MovedCopies, "a move that never ran records no copy")
	assert.Empty(t, f.queued.MovedCopies, "a DROP that never started moved nothing")
	require.Len(t, f.eng.settles, 2, "only the started DROPs are settled")
	orders := f.eng.settled(t, "orders")
	assert.Equal(t, engine.PendingDropSettleFinal, orders.Mode)
	assert.Equal(t, engine.PendingDropID(f.apply.ApplyIdentifier, "testdb", "orders"), orders.DropID)
	assert.Equal(t, "testdb", orders.SourceSchema)
	assert.Equal(t, "testdb", orders.Database)
	assert.Equal(t, engine.PendingDropSettleFinal, f.eng.settled(t, "sessions").Mode)
}

// A target whose moves cannot be read keeps every started DROP task open, so
// none closes without its copy, and the read is not repeated per task. The
// error leaves the durable control request pending for a retry.
func TestMarkTasksWithState_UnreadableQuarantineKeepsDropTasksOpen(t *testing.T) {
	f := newSettleCopiesFixture()
	f.eng.settleErr = errors.New("access denied")

	_, _, _, err := f.client.markTasksWithState(t.Context(), f.tasks(), f.apply.ID,
		StatementIndex[engine.TableProgress]{}, nil, state.Task.Cancelled)

	require.ErrorContains(t, err, "access denied")
	assert.Equal(t, state.Task.Running, f.orders.State, "a DROP task whose copy cannot be read stays open")
	assert.Equal(t, state.Task.Running, f.sessions.State)
	assert.Equal(t, state.Task.Cancelled, f.queued.State, "a task that never started has no copy to wait for")
	assert.Len(t, f.eng.settles, 1, "a failed read is not repeated for the next task")
}

// A stop or cancel the engine answers with "already completed" settles the
// started DROP completed without a poll, so its copy comes from the target.
// The apply goes on, so the settle resumes and fences nothing.
func TestSettleControlForCompletedEngineChange_RecordsTheDropCopy(t *testing.T) {
	f := newSettleCopiesFixture()

	_, queued, err := f.client.settleControlForCompletedEngineChange(t.Context(), "stop",
		[]*storage.Task{f.orders, f.queued}, f.apply.ID, f.apply, "operator", engine.NewAlreadyCompletedError("schema change already completed"))

	require.NoError(t, err)
	assert.Equal(t, int64(1), queued)
	assert.Equal(t, state.Task.Completed, f.orders.State)
	assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
	assert.Equal(t, engine.PendingDropSettleResume, f.eng.settled(t, "orders").Mode)
}

// Lost-work settlement completes a DROP the target shows has landed, with no
// poll to report its copy, so the copy comes from the target, read in resume
// mode. A verdict that the change still needs to run reads nothing: the table
// is still there.
func TestSettleLostVerifiedTask_RecordsTheCopyOfALandedDrop(t *testing.T) {
	f := newSettleCopiesFixture()

	require.NoError(t, f.client.settleLostVerifiedTask(t.Context(), f.apply, f.orders,
		replanChangeLanded, engine.StatePending, f.client.quarantineCopiesFor(f.apply)))
	require.NoError(t, f.client.settleLostVerifiedTask(t.Context(), f.apply, f.sessions,
		replanNeedsChange, engine.StatePending, f.client.quarantineCopiesFor(f.apply)))

	assert.Equal(t, state.Task.Completed, f.orders.State)
	assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
	assert.Equal(t, state.Task.FailedRetryable, f.sessions.State)
	require.Len(t, f.eng.settles, 1, "only the landed verdict reads the target")
	assert.Equal(t, engine.PendingDropSettleResume, f.eng.settles[0].Mode)
}

// The move's drop ID and schema follow the apply as the control plane that
// admitted it names it and the target's own name for the schema, so a data
// plane's settle finds the log row its move wrote.
func TestQuarantineCopiesSettlesUnderTheMovesIdentity(t *testing.T) {
	f := newSettleCopiesFixture()
	f.apply.SetOptions(storage.ApplyOptions{OriginApplyIdentifier: "apply-control-plane"})
	f.client.config.SchemaOverrides = map[string]string{"testdb": "testdb_eu"}

	require.NoError(t, f.client.quarantineCopiesFor(f.apply).recordOn(t.Context(), f.orders, state.Task.Stopped))

	orders := f.eng.settled(t, "orders")
	assert.Equal(t, engine.PendingDropID("apply-control-plane", "testdb", "orders"), orders.DropID,
		"the ID comes from the admitting apply and the namespace the move named")
	assert.Equal(t, "testdb_eu", orders.SourceSchema, "the table is read in the target's own schema")
	assert.Equal(t, engine.PendingDropSettleResume, orders.Mode, "a stop keeps the apply's moves alive")
	assert.False(t, orders.Record, "an apply whose admitting plane does not expire recorded copies leaves the copy to the cleaners")
}

// A settled copy is marked recorded only when the plane that admitted the
// apply expires recorded copies, as the apply's options say.
func TestQuarantineCopiesMarksTheCopyOnlyForAPlaneThatExpiresIt(t *testing.T) {
	for _, mark := range []bool{false, true} {
		t.Run(fmt.Sprintf("mark=%t", mark), func(t *testing.T) {
			f := newSettleCopiesFixture()
			f.apply.SetOptions(storage.ApplyOptions{MarkPendingDropCopies: mark})

			require.NoError(t, f.client.quarantineCopiesFor(f.apply).recordOn(t.Context(), f.orders, state.Task.Completed))

			assert.Equal(t, mark, f.eng.settled(t, "orders").Record)
		})
	}
}

// A MySQL target whose DSN binds a database runs the move there whatever the
// task's namespace, so the settle reads that database, while the drop ID still
// comes from the namespace every target of the apply shares.
func TestQuarantineCopiesSettlesInTheDatabaseTheDSNBinds(t *testing.T) {
	f := newSettleCopiesFixture()
	f.client.config.TargetDSN = "root@tcp(127.0.0.1:3306)/testdb_eu"

	require.NoError(t, f.client.quarantineCopiesFor(f.apply).recordOn(t.Context(), f.orders, state.Task.Stopped))

	orders := f.eng.settled(t, "orders")
	assert.Equal(t, "testdb_eu", orders.SourceSchema, "the move ran in the database the DSN binds")
	assert.Equal(t, engine.PendingDropID(f.apply.ApplyIdentifier, "testdb", "orders"), orders.DropID)
}

// A drive that fails a started DROP task settles its move first, finally,
// since no poll follows: the landed copy is recorded on the failed task. A
// settle that cannot read the target keeps the task open.
func TestMarkTaskFailedSettlesTheDropsMove(t *testing.T) {
	t.Run("the landed copy is recorded", func(t *testing.T) {
		f := newSettleCopiesFixture()

		require.NoError(t, f.client.markTaskFailed(t.Context(), f.orders, "engine failed"))

		assert.Equal(t, engine.PendingDropSettleFinal, f.eng.settled(t, "orders").Mode)
		assert.Equal(t, state.Task.Failed, f.orders.State)
		assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
	})
	t.Run("a failed read keeps the task open", func(t *testing.T) {
		f := newSettleCopiesFixture()
		f.eng.settleErr = errors.New("target unreachable")

		err := f.client.markTaskFailed(t.Context(), f.orders, "engine failed")
		require.ErrorContains(t, err, "target unreachable")
		assert.Equal(t, state.Task.Running, f.orders.State, "the task is left as it arrived")
		assert.Empty(t, f.orders.ErrorMessage)
		assert.Empty(t, f.orders.MovedCopies)
	})
}

// A task settles finally only when it ends its apply's move for good.
func TestSettleModeFor(t *testing.T) {
	for settlesTo, want := range map[string]engine.PendingDropSettleMode{
		state.Task.Cancelled:       engine.PendingDropSettleFinal,
		state.Task.Failed:          engine.PendingDropSettleFinal,
		state.Task.Completed:       engine.PendingDropSettleResume,
		state.Task.Stopped:         engine.PendingDropSettleResume,
		state.Task.FailedRetryable: engine.PendingDropSettleResume,
	} {
		assert.Equal(t, want, settleModeFor(settlesTo), settlesTo)
	}
}
