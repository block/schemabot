package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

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

// modesOf returns the mode of each settle of table, in order.
func (e *quarantineSettlingEngine) modesOf(table string) []engine.PendingDropSettleMode {
	var modes []engine.PendingDropSettleMode
	for _, req := range e.settles {
		if req.SourceTable == table {
			modes = append(modes, req.Mode)
		}
	}
	return modes
}

// settled returns the first settle of table, failing the test when there is
// none.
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
	f.client.config.Metadata = map[string]string{"pending_drops": "true", PendingDropsExpiryMetadataKey: PendingDropsCleanupDrops}
	return f
}

func (f *settleCopiesFixture) tasks() []*storage.Task {
	return []*storage.Task{f.orders, f.sessions, f.queued}
}

// A cancel records its tasks with no final snapshot, so a DROP whose RENAME
// landed after the last poll takes its copy from the target, read under the
// server lock by the drop ID the move derived. A cancel ends the apply's moves
// for good, so a move that never ran is fenced, once its task's cancel has
// landed. A task that never started reads nothing.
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
	require.Len(t, f.eng.settles, 3, "only the started DROPs are settled")
	orders := f.eng.settled(t, "orders")
	assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume}, f.eng.modesOf("orders"),
		"a landed move is only read: there is nothing to fence")
	assert.Equal(t, engine.PendingDropID(f.apply.ApplyIdentifier, "testdb", "orders"), orders.DropID)
	assert.Equal(t, "testdb", orders.SourceSchema)
	assert.Equal(t, "testdb", orders.Database)
	assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume, engine.PendingDropSettleFinal}, f.eng.modesOf("sessions"),
		"a move that never ran is read, then fenced after the cancel lands")
}

// A writer whose task write is refused, such as a driver whose lease another
// has taken, changes nothing on the target: the move is only read before the
// write, and the fence waits for the write to land.
func TestMarkTasksWithState_RefusedWriteLeavesNoFence(t *testing.T) {
	f := newSettleCopiesFixture()
	f.client.storage.(*controlTestStorage).tasks = &refusingControlTaskStore{err: storage.ErrApplyLeaseLost}

	_, _, _, err := f.client.markTasksWithState(t.Context(), []*storage.Task{f.sessions}, f.apply.ID,
		StatementIndex[engine.TableProgress]{}, nil, state.Task.Cancelled)

	require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
	assert.Equal(t, state.Task.Running, f.sessions.State)
	assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume}, f.eng.modesOf("sessions"),
		"the move is read but never fenced")
}

// A move that lands between its task's read and the task's settled write is
// found by the fence's settle, which records its copy on the settled task.
func TestQuarantineCopiesRecordsACopyThatLandsAfterTheRead(t *testing.T) {
	f := newSettleCopiesFixture()
	landed := f.eng.results["orders"]
	delete(f.eng.results, "orders")
	copies := f.client.quarantineCopiesFor(f.apply)

	require.NoError(t, copies.recordOn(t.Context(), f.orders, state.Task.Failed))
	require.Empty(t, f.orders.MovedCopies)
	require.NoError(t, f.client.persistTaskStateTransition(t.Context(), f.orders, 0, state.Task.Failed, ""))
	f.eng.results["orders"] = landed
	require.NoError(t, copies.afterWrite(t.Context(), f.orders))

	assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
	assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume, engine.PendingDropSettleFinal}, f.eng.modesOf("orders"))
}

// A copy is marked recorded only once a task names it. When a move lands
// between its task's read and the settled write, the fence's settle finds it
// without marking it, the copy is written on the task, and only then is it
// marked. A task write that fails leaves the copy unmarked, with the cleaners.
func TestQuarantineCopiesMarksALateCopyOnlyAfterTheTaskNamesIt(t *testing.T) {
	for _, writeFails := range []bool{false, true} {
		t.Run(fmt.Sprintf("task write fails=%t", writeFails), func(t *testing.T) {
			f := newSettleCopiesFixture()
			f.apply.SetOptions(storage.ApplyOptions{MarkPendingDropCopies: true})
			landed := f.eng.results["orders"]
			delete(f.eng.results, "orders")
			copies := f.client.quarantineCopiesFor(f.apply)

			require.NoError(t, copies.recordOn(t.Context(), f.orders, state.Task.Failed))
			require.NoError(t, f.client.persistTaskStateTransition(t.Context(), f.orders, 0, state.Task.Failed, ""))
			f.eng.results["orders"] = landed
			if writeFails {
				f.client.storage.(*controlTestStorage).tasks = &refusingControlTaskStore{err: errors.New("storage down")}
			}
			err := copies.afterWrite(t.Context(), f.orders)

			var records []bool
			for _, req := range f.eng.settles {
				records = append(records, req.Record)
			}
			if writeFails {
				require.ErrorContains(t, err, "storage down")
				assert.Empty(t, f.orders.MovedCopies)
				assert.Equal(t, []bool{false, false}, records, "a copy no task names is never marked")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
			assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume, engine.PendingDropSettleFinal, engine.PendingDropSettleResume}, f.eng.modesOf("orders"))
			assert.Equal(t, []bool{false, false, true}, records, "the copy is marked after the task names it")
		})
	}
}

// refusingControlTaskStore refuses every task write.
type refusingControlTaskStore struct {
	storage.TaskStore
	err error
}

func (s *refusingControlTaskStore) Update(context.Context, *storage.Task) error {
	return s.err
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

			copies := f.client.quarantineCopiesFor(f.apply)
			require.NoError(t, copies.recordOn(t.Context(), f.orders, state.Task.Completed))
			assert.False(t, f.eng.settled(t, "orders").Record, "the read before the task's write marks nothing")
			require.NoError(t, copies.afterWrite(t.Context(), f.orders))

			if !mark {
				assert.Len(t, f.eng.settles, 1, "a copy the plane does not expire is left to the cleaners")
				return
			}
			require.Len(t, f.eng.settles, 2)
			assert.True(t, f.eng.settles[1].Record, "the copy is marked once the task's write landed")
			assert.Equal(t, engine.PendingDropSettleResume, f.eng.settles[1].Mode)
		})
	}
}

// A data plane whose expiry policy drops no expired copy refuses every drop a
// control plane's driver asks of it, and the cleaners skip a marked copy, so it
// leaves the copy unmarked for the cleaners even when the apply asks for the
// mark. One that drops expired copies, or only logs them, marks it.
func TestQuarantineCopiesMarksTheCopyOnlyWhereTheDataPlaneExpiresIt(t *testing.T) {
	for _, tc := range []struct {
		expiry string
		marks  bool
	}{
		{expiry: PendingDropsCleanupDrops, marks: true},
		{expiry: PendingDropsCleanupDryRun, marks: true},
		{expiry: PendingDropsCleanupOff, marks: false},
		{expiry: "", marks: false},
	} {
		t.Run(fmt.Sprintf("expiry=%q", tc.expiry), func(t *testing.T) {
			f := newSettleCopiesFixture()
			f.apply.SetOptions(storage.ApplyOptions{MarkPendingDropCopies: true})
			delete(f.client.config.Metadata, PendingDropsExpiryMetadataKey)
			if tc.expiry != "" {
				f.client.config.Metadata[PendingDropsExpiryMetadataKey] = tc.expiry
			}

			copies := f.client.quarantineCopiesFor(f.apply)
			require.NoError(t, copies.recordOn(t.Context(), f.orders, state.Task.Completed))
			require.NoError(t, copies.afterWrite(t.Context(), f.orders))

			if !tc.marks {
				assert.Len(t, f.eng.settles, 1, "the copy is left unmarked, with the cleaners")
				return
			}
			require.Len(t, f.eng.settles, 2)
			assert.True(t, f.eng.settles[1].Record, "the copy is marked once the task's write landed")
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

// A drive that fails a started DROP task settles its move, since no poll
// follows: the landed copy is recorded on the failed task, and a move that
// never ran is fenced once the failure has landed. A read that cannot reach
// the target keeps the task open, and a refused failure leaves no fence.
func TestMarkTaskFailedSettlesTheDropsMove(t *testing.T) {
	t.Run("the landed copy is recorded", func(t *testing.T) {
		f := newSettleCopiesFixture()

		require.NoError(t, f.client.markTaskFailed(t.Context(), f.apply, f.orders, "engine failed"))

		assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume}, f.eng.modesOf("orders"))
		assert.Equal(t, state.Task.Failed, f.orders.State)
		assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
	})
	t.Run("a move that never ran is fenced after the failure lands", func(t *testing.T) {
		f := newSettleCopiesFixture()

		require.NoError(t, f.client.markTaskFailed(t.Context(), f.apply, f.sessions, "engine failed"))

		assert.Equal(t, state.Task.Failed, f.sessions.State)
		assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume, engine.PendingDropSettleFinal}, f.eng.modesOf("sessions"))
	})
	t.Run("a refused failure leaves no fence", func(t *testing.T) {
		f := newSettleCopiesFixture()
		f.client.storage.(*controlTestStorage).tasks = &refusingControlTaskStore{err: storage.ErrApplyLeaseLost}

		err := f.client.markTaskFailed(t.Context(), f.apply, f.sessions, "engine failed")
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
		assert.Equal(t, state.Task.Running, f.sessions.State)
		assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume}, f.eng.modesOf("sessions"))
	})
	t.Run("a failed read keeps the task open", func(t *testing.T) {
		f := newSettleCopiesFixture()
		f.eng.settleErr = errors.New("target unreachable")

		err := f.client.markTaskFailed(t.Context(), f.apply, f.orders, "engine failed")
		require.ErrorContains(t, err, "target unreachable")
		require.ErrorIs(t, err, errDropSettleUnread, "the drive tells an unreadable target from a refused write")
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

// A drive that adopts the engine's terminal outcome closes its DROP tasks
// without another poll. A DROP takes the copy the engine's report names for
// its table, or reads it from the target when the report names none, and a
// cancelled move that never ran is fenced once its task's cancel has landed.
func TestAdoptEngineTerminalTruthSettlesTheDropsMoves(t *testing.T) {
	t.Run("the target is read for copies the report does not name", func(t *testing.T) {
		f := newSettleCopiesFixture()
		progress := &engine.ProgressResult{State: engine.StateCancelled}

		require.NoError(t, f.client.adoptEngineTerminalTruth(t.Context(), f.apply, []*storage.Task{f.orders, f.sessions},
			progress, state.Apply.Cancelled, state.Task.Cancelled, "operator"))

		assert.Equal(t, state.Task.Cancelled, f.orders.State)
		assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
		assert.Equal(t, state.Task.Cancelled, f.sessions.State)
		assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume, engine.PendingDropSettleFinal}, f.eng.modesOf("sessions"))
	})
	t.Run("a copy the report names is recorded without a read", func(t *testing.T) {
		f := newSettleCopiesFixture()
		progress := &engine.ProgressResult{State: engine.StateCompleted, MovedCopies: []engine.MovedCopy{f.ordersCopy}}

		require.NoError(t, f.client.adoptEngineTerminalTruth(t.Context(), f.apply, []*storage.Task{f.orders},
			progress, state.Apply.Completed, state.Task.Completed, "operator"))

		assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
		assert.Empty(t, f.eng.settles)
	})
	t.Run("a failed read after earlier tasks settled leaves the operation claimable", func(t *testing.T) {
		f := newSettleCopiesFixture()
		f.eng.settleErr = errors.New("target unreachable")
		alter := &storage.Task{
			ID: 24, ApplyID: f.apply.ID, TaskIdentifier: "task-alter-customers",
			Database: "testdb", Namespace: "testdb", TableName: "customers",
			DDLAction: "alter", State: state.Task.Running,
		}
		f.client.storage.(*controlTestStorage).tasks = &controlTestTaskStore{tasks: []*storage.Task{alter, f.orders}}

		err := f.client.adoptEngineTerminalTruth(t.Context(), f.apply, []*storage.Task{alter, f.orders},
			&engine.ProgressResult{State: engine.StateFailed, ErrorMessage: "duplicate key"}, state.Apply.Failed, state.Task.Failed, "operator")

		require.ErrorIs(t, err, ErrTaskVerdictRefused, "the operator must not derive the operation from a partly settled task set")
		require.ErrorIs(t, err, errDropSettleUnread)
		assert.Equal(t, state.Task.Failed, alter.State, "the task adopted before the read stays adopted")
		assert.Equal(t, state.Task.Running, f.orders.State)
		assert.Equal(t, state.Apply.Running, f.apply.State)
	})
	t.Run("a failed read keeps the task and the apply as stored", func(t *testing.T) {
		f := newSettleCopiesFixture()
		f.eng.settleErr = errors.New("target unreachable")

		err := f.client.adoptEngineTerminalTruth(t.Context(), f.apply, []*storage.Task{f.orders},
			&engine.ProgressResult{State: engine.StateCancelled}, state.Apply.Cancelled, state.Task.Cancelled, "operator")

		require.ErrorContains(t, err, "target unreachable")
		assert.Equal(t, state.Task.Running, f.orders.State)
		assert.Equal(t, state.Apply.Running, f.apply.State)
	})
}

// recordedSettles counts the settles of table that marked its copy recorded.
func (e *quarantineSettlingEngine) recordedSettles(table string) int {
	n := 0
	for _, req := range e.settles {
		if req.SourceTable == table && req.Record {
			n++
		}
	}
	return n
}

// A DROP whose grouped poll reports its copy as the apply completes is marked
// once the poll's write ends the task, when the apply asks for the mark. A
// later poll that repeats the completed state marks nothing again, and an apply
// that does not ask leaves the copy to the cleaners.
func TestGroupedPollMarksTheCopyOfADropItEnds(t *testing.T) {
	for _, mark := range []bool{false, true} {
		t.Run(fmt.Sprintf("mark=%t", mark), func(t *testing.T) {
			f := newSettleCopiesFixture()
			f.apply.SetOptions(storage.ApplyOptions{MarkPendingDropCopies: mark})
			result := &engine.ProgressResult{State: engine.StateCompleted, MovedCopies: []engine.MovedCopy{f.ordersCopy}}

			for range 2 {
				require.NoError(t, f.client.syncAtomicTaskProgress(t.Context(), slog.Default(),
					[]*storage.Task{f.orders}, result, state.Task.Completed, time.Now(), settledTaskSet{}))
			}

			assert.Equal(t, state.Task.Completed, f.orders.State)
			assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
			if !mark {
				assert.Empty(t, f.eng.settles, "a copy the plane does not expire is left to the cleaners")
				return
			}
			assert.Equal(t, 1, f.eng.recordedSettles("orders"), "the copy is marked once, when its task ends")
		})
	}
}

// A poll that leaves a DROP task running marks nothing, even when it already
// names the copy: the control plane records the copy only once the task ends.
func TestGroupedPollMarksNothingWhileTheDropRuns(t *testing.T) {
	f := newSettleCopiesFixture()
	f.apply.SetOptions(storage.ApplyOptions{MarkPendingDropCopies: true})
	result := &engine.ProgressResult{State: engine.StateRunning, MovedCopies: []engine.MovedCopy{f.ordersCopy}}

	require.NoError(t, f.client.syncAtomicTaskProgress(t.Context(), slog.Default(),
		[]*storage.Task{f.orders}, result, state.Task.Running, time.Now(), settledTaskSet{}))

	assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
	assert.Empty(t, f.eng.settles)
}

// A stop leaves the copy a landed DROP moved unmarked, since the control plane
// records it only once the task ends. The cancel that later ends the task
// marks the copy the task already names.
func TestQuarantineCopiesMarksTheCopyOnlyWhenTheTaskEnds(t *testing.T) {
	f := newSettleCopiesFixture()
	f.apply.SetOptions(storage.ApplyOptions{MarkPendingDropCopies: true})

	stop := f.client.quarantineCopiesFor(f.apply)
	require.NoError(t, stop.recordOn(t.Context(), f.orders, state.Task.Stopped))
	require.NoError(t, f.client.persistTaskStateTransition(t.Context(), f.orders, 0, state.Task.Stopped, ""))
	require.NoError(t, stop.afterWrite(t.Context(), f.orders))
	assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
	assert.Zero(t, f.eng.recordedSettles("orders"), "a stop does not end the task, so the copy stays unmarked")

	cancel := f.client.quarantineCopiesFor(f.apply)
	require.NoError(t, cancel.recordOn(t.Context(), f.orders, state.Task.Cancelled))
	require.NoError(t, f.client.persistTaskStateTransition(t.Context(), f.orders, 0, state.Task.Cancelled, ""))
	require.NoError(t, cancel.afterWrite(t.Context(), f.orders))
	assert.Equal(t, 1, f.eng.recordedSettles("orders"), "the cancel that ends the task marks the copy it names")
}

// A DROP driven one task at a time is marked once the poll that reports it
// complete has ended the task, when the apply asks for the mark. An apply that
// does not ask leaves the copy to the cleaners.
func TestSequentialPollMarksTheCopyOfADropItEnds(t *testing.T) {
	for _, mark := range []bool{false, true} {
		t.Run(fmt.Sprintf("mark=%t", mark), func(t *testing.T) {
			f := newSettleCopiesFixture()
			f.apply.SetOptions(storage.ApplyOptions{MarkPendingDropCopies: mark})
			f.eng.progressResult = &engine.ProgressResult{
				State:       engine.StateCompleted,
				Tables:      []engine.TableProgress{{Namespace: "testdb", Table: "orders", State: state.Task.Completed, Progress: 100}},
				MovedCopies: []engine.MovedCopy{f.ordersCopy},
			}

			action := f.client.pollTaskToCompletion(t.Context(), f.apply, f.orders, nil, nil)

			assert.Equal(t, taskContinue, action)
			assert.Equal(t, state.Task.Completed, f.orders.State)
			assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
			if !mark {
				assert.Empty(t, f.eng.settles, "a copy the plane does not expire is left to the cleaners")
				return
			}
			assert.Equal(t, 1, f.eng.recordedSettles("orders"), "the copy is marked once, when its task ends")
		})
	}
}
