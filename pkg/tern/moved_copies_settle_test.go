package tern

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// quarantineListingEngine serves a fixed quarantine listing and counts the
// reads, standing in for an engine that keeps dropped tables in pending drops.
type quarantineListingEngine struct {
	*controlCaptureEngine
	drops   []engine.PendingDrop
	listErr error
	lists   int
}

func (e *quarantineListingEngine) ListPendingDrops(context.Context, *engine.Credentials) ([]engine.PendingDrop, error) {
	e.lists++
	return e.drops, e.listErr
}

func (e *quarantineListingEngine) RestorePendingDrop(context.Context, *engine.RestorePendingDropRequest) (*engine.RestorePendingDropResult, error) {
	return nil, errors.New("restore is not used by these tests")
}

func (e *quarantineListingEngine) DropPendingDrop(context.Context, *engine.DropPendingDropRequest) (*engine.DropPendingDropResult, error) {
	return nil, errors.New("drop is not used by these tests")
}

func (e *quarantineListingEngine) SettlePendingDrop(context.Context, *engine.SettlePendingDropRequest) (*engine.SettlePendingDropResult, error) {
	return nil, errors.New("settle is not used by these tests")
}

func (e *quarantineListingEngine) PrunePendingDropRecords(context.Context, *engine.PrunePendingDropRecordsRequest) (*engine.PrunePendingDropRecordsResult, error) {
	return nil, errors.New("prune is not used by these tests")
}

// The settle reads the quarantine only through an engine that implements it,
// so a fake that stops implementing it must fail to build, not read nothing.
var _ engine.PendingDropQuarantine = (*quarantineListingEngine)(nil)

// settleCopiesFixture is an apply dropping orders and sessions, both started,
// and audit_log, still queued, against a quarantine that holds the copy this
// apply moved from orders and a copy another apply moved from sessions.
type settleCopiesFixture struct {
	client                   *LocalClient
	eng                      *quarantineListingEngine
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
	f.eng = &quarantineListingEngine{
		controlCaptureEngine: &controlCaptureEngine{},
		drops: []engine.PendingDrop{
			{
				QuarantineSchema: f.ordersCopy.QuarantineSchema, Table: f.ordersCopy.QuarantineTable,
				DropID: f.ordersCopy.DropID, SourceSchema: "testdb", SourceTable: "orders",
				ApplyIdentifier: apply.ApplyIdentifier,
			},
			{
				QuarantineSchema: "_schemabot_pending_drops", Table: "_sessions_old",
				DropID: "drop-other", SourceSchema: "testdb", SourceTable: "sessions",
				ApplyIdentifier: "apply-from-last-week",
			},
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

// A cancel or a halt records its tasks with no final snapshot, so a DROP
// whose RENAME landed after the last poll takes its copy from the quarantine.
// The whole settle reads the quarantine once, takes only this apply's copies,
// and reads nothing for a task that never started.
func TestMarkTasksWithState_RecordsTheCopyALandedDropMoved(t *testing.T) {
	f := newSettleCopiesFixture()

	marked, _, _, err := f.client.markTasksWithState(t.Context(), f.tasks(), f.apply.ID,
		StatementIndex[engine.TableProgress]{}, nil, state.Task.Cancelled)

	require.NoError(t, err)
	assert.Equal(t, int64(3), marked)
	assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies,
		"the DROP that landed records the copy this apply moved")
	assert.Empty(t, f.sessions.MovedCopies,
		"another apply's copy of the same table is never recorded on this task")
	assert.Empty(t, f.queued.MovedCopies, "a DROP that never started moved nothing")
	assert.Equal(t, 1, f.eng.lists, "one settle reads the quarantine once")
}

// A quarantine that cannot be read keeps every started DROP task open, so
// none closes without its copy, and the read is not repeated per task. The
// error leaves the durable control request pending for a retry.
func TestMarkTasksWithState_UnreadableQuarantineKeepsDropTasksOpen(t *testing.T) {
	f := newSettleCopiesFixture()
	f.eng.listErr = errors.New("access denied")

	_, _, _, err := f.client.markTasksWithState(t.Context(), f.tasks(), f.apply.ID,
		StatementIndex[engine.TableProgress]{}, nil, state.Task.Cancelled)

	require.ErrorContains(t, err, "access denied")
	assert.Equal(t, state.Task.Running, f.orders.State, "a DROP task whose copy cannot be read stays open")
	assert.Equal(t, state.Task.Running, f.sessions.State)
	assert.Equal(t, state.Task.Cancelled, f.queued.State, "a task that never started has no copy to wait for")
	assert.Equal(t, 1, f.eng.lists, "a failed read is not repeated for the next task")
}

// A stop or cancel the engine answers with "already completed" settles the
// started DROP completed without a poll, so its copy comes from the
// quarantine.
func TestSettleControlForCompletedEngineChange_RecordsTheDropCopy(t *testing.T) {
	f := newSettleCopiesFixture()

	_, queued, err := f.client.settleControlForCompletedEngineChange(t.Context(), "stop",
		[]*storage.Task{f.orders, f.queued}, f.apply.ID, f.apply, "operator", engine.NewAlreadyCompletedError("schema change already completed"))

	require.NoError(t, err)
	assert.Equal(t, int64(1), queued)
	assert.Equal(t, state.Task.Completed, f.orders.State)
	assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
	assert.Equal(t, 1, f.eng.lists)
}

// Lost-work settlement completes a DROP the target shows has landed, with no
// poll to report its copy, so the copy comes from the quarantine. A verdict
// that the change still needs to run reads nothing: the table is still there.
func TestSettleLostVerifiedTask_RecordsTheCopyOfALandedDrop(t *testing.T) {
	f := newSettleCopiesFixture()

	require.NoError(t, f.client.settleLostVerifiedTask(t.Context(), f.apply, f.orders,
		replanChangeLanded, engine.StatePending, f.client.quarantineCopiesFor(f.apply)))
	require.NoError(t, f.client.settleLostVerifiedTask(t.Context(), f.apply, f.sessions,
		replanNeedsChange, engine.StatePending, f.client.quarantineCopiesFor(f.apply)))

	assert.Equal(t, state.Task.Completed, f.orders.State)
	assert.Equal(t, []engine.MovedCopy{f.ordersCopy}, f.orders.MovedCopies)
	assert.Equal(t, state.Task.FailedRetryable, f.sessions.State)
	assert.Equal(t, 1, f.eng.lists, "only the landed verdict reads the quarantine")
}
