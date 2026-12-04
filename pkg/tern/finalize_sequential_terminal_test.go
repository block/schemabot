package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// terminalDeliveryObserver records every terminal delivery with the apply
// state and task states it carried.
type terminalDeliveryObserver struct {
	deliveries [][]string
}

func (o *terminalDeliveryObserver) OnProgress(*storage.Apply, []*storage.Task) {}
func (o *terminalDeliveryObserver) OnTerminal(apply *storage.Apply, tasks []*storage.Task) {
	delivery := []string{apply.State}
	for _, task := range tasks {
		delivery = append(delivery, task.State)
	}
	o.deliveries = append(o.deliveries, delivery)
}

// An operator cancels an apply while its drive is still running in this
// process, and the cancel path, running elsewhere, records the apply and its
// task cancelled. When the drive finalizes, it finds the apply already
// terminal in storage and delivers the observer it still holds once, with
// the state and task rows the settling writer stored rather than its own
// stale running copies, so the PR's terminal summary reports the cancel. A
// second finalization finds no observer left and delivers nothing.
func TestFinalizeSequentialApplyDeliversAnApplyAnotherWriterSettled(t *testing.T) {
	stored := failureLogTestApply(state.Apply.Cancelled, 0)
	storedTask := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Cancelled}
	client := &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypePostgres},
		storage: &controlTestStorage{
			applies:         &controlTestApplyStore{apply: stored},
			tasks:           &controlTestTaskStore{tasks: []*storage.Task{storedTask}},
			applyLogs:       &capturingApplyLogStore{},
			controlRequests: &testControlRequestStore{},
		},
		logger: slog.Default(),
	}
	observer := &terminalDeliveryObserver{}
	client.SetObserver(stored.ID, observer)

	staleApply := failureLogTestApply(state.Apply.Running, 0)
	staleTask := &storage.Task{ID: 1, TaskIdentifier: "task-1", ApplyID: stored.ID, TableName: "orders", State: state.Task.Running}
	require.NoError(t, client.finalizeSequentialApply(t.Context(), staleApply, []*storage.Task{staleTask}, nil, false))

	assert.Equal(t, [][]string{{state.Apply.Cancelled, state.Task.Cancelled}}, observer.deliveries,
		"the drive delivers the stored terminal state and task rows once")
	assert.Equal(t, state.Apply.Cancelled, staleApply.State, "the drive adopts the stored terminal apply")

	again := failureLogTestApply(state.Apply.Running, 0)
	require.NoError(t, client.finalizeSequentialApply(t.Context(), again, []*storage.Task{staleTask}, nil, false))
	assert.Len(t, observer.deliveries, 1, "a second finalization must not deliver the terminal summary again")
}

// failingTaskReloadStore fails every task reload.
type failingTaskReloadStore struct {
	storage.TaskStore
}

func (failingTaskReloadStore) GetByApplyID(context.Context, int64) ([]*storage.Task, error) {
	return nil, errors.New("connection reset by peer")
}

// The settling writer stored the apply cancelled, but the drive cannot reload
// the task rows it stored. The drive's own task copies predate that write, so
// the terminal summary goes out with the stored apply state and no task rows
// rather than showing a task still running under a cancelled apply. A drive
// whose own context ended by then hands the apply back and delivers nothing.
func TestFinalizeSequentialApplyNeverDeliversStaleTaskCopies(t *testing.T) {
	newClient := func(stored *storage.Apply) *LocalClient {
		return &LocalClient{
			config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypePostgres},
			storage: &controlTestStorage{
				applies:         &controlTestApplyStore{apply: stored},
				tasks:           failingTaskReloadStore{},
				applyLogs:       &capturingApplyLogStore{},
				controlRequests: &testControlRequestStore{},
			},
			logger: slog.Default(),
		}
	}
	staleTask := &storage.Task{ID: 1, TaskIdentifier: "task-1", TableName: "orders", State: state.Task.Running}

	t.Run("a live drive delivers the stored state without task rows", func(t *testing.T) {
		stored := failureLogTestApply(state.Apply.Cancelled, 0)
		client := newClient(stored)
		observer := &terminalDeliveryObserver{}
		client.SetObserver(stored.ID, observer)

		require.NoError(t, client.finalizeSequentialApply(t.Context(), failureLogTestApply(state.Apply.Running, 0),
			[]*storage.Task{staleTask}, nil, false))
		assert.Equal(t, [][]string{{state.Apply.Cancelled}}, observer.deliveries)
	})

	t.Run("a cancelled drive hands the apply back", func(t *testing.T) {
		stored := failureLogTestApply(state.Apply.Cancelled, 0)
		client := newClient(stored)
		observer := &terminalDeliveryObserver{}
		client.SetObserver(stored.ID, observer)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.NoError(t, client.finalizeSequentialApply(ctx, failureLogTestApply(state.Apply.Running, 0),
			[]*storage.Task{staleTask}, nil, false))
		assert.Empty(t, observer.deliveries)
	})
}

// terminalTableObserver records the tables of every terminal delivery, in the
// order the delivery listed them.
type terminalTableObserver struct {
	tables [][]string
}

func (o *terminalTableObserver) OnProgress(*storage.Apply, []*storage.Task) {}
func (o *terminalTableObserver) OnTerminal(_ *storage.Apply, tasks []*storage.Task) {
	var tables []string
	for _, task := range tasks {
		tables = append(tables, task.TableName)
	}
	o.tables = append(o.tables, tables)
}

// A sequential PostgreSQL apply runs ADD CONSTRAINT … NOT VALID, then pauses
// for retry when its VALIDATE cannot get its lock. The resumed drive is handed
// only the steps its replan left to run (VALIDATE, SET NOT NULL, DROP) and
// completes them. The terminal summary still lists all four steps in plan
// order, so the applied comment shows the step the earlier drive ran. A step
// of another operation of the apply stays out of this drive's summary, and a
// failed reload leaves the summary with the steps the drive held.
func TestFinalizeSequentialApplyListsTheStepsEarlierDrivesCompleted(t *testing.T) {
	opID := int64(7)
	otherOpID := int64(8)
	step := func(id int64, table string, op *int64, taskState string) *storage.Task {
		return &storage.Task{ID: id, TaskIdentifier: fmt.Sprintf("task-%d", id), ApplyID: 1, ApplyOperationID: op, TableName: table, State: taskState}
	}
	storedSteps := func() []*storage.Task {
		return []*storage.Task{
			step(1, "add_not_valid", &opID, state.Task.Completed),
			step(2, "other_operation", &otherOpID, state.Task.Completed),
			step(3, "validate", &opID, state.Task.Running),
			step(4, "set_not_null", &opID, state.Task.Pending),
			step(5, "drop_check", &opID, state.Task.Pending),
		}
	}
	driven := func() []*storage.Task {
		return []*storage.Task{
			step(3, "validate", &opID, state.Task.Completed),
			step(4, "set_not_null", &opID, state.Task.Completed),
			step(5, "drop_check", &opID, state.Task.Completed),
		}
	}
	newClient := func(tasks storage.TaskStore) (*LocalClient, *terminalTableObserver) {
		apply := failureLogTestApply(state.Apply.Running, 0)
		client := &LocalClient{
			config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypePostgres},
			storage: &controlTestStorage{
				applies:         &controlTestApplyStore{apply: apply},
				tasks:           tasks,
				applyLogs:       &capturingApplyLogStore{},
				controlRequests: &testControlRequestStore{},
			},
			logger: slog.Default(),
		}
		observer := &terminalTableObserver{}
		client.SetObserver(apply.ID, observer)
		return client, observer
	}

	t.Run("the summary lists every step of the drive's operation", func(t *testing.T) {
		client, observer := newClient(&controlTestTaskStore{tasks: storedSteps()})
		apply := failureLogTestApply(state.Apply.Running, 0)
		require.NoError(t, client.finalizeSequentialApply(t.Context(), apply, driven(), nil, false))

		require.Equal(t, state.Apply.Completed, apply.State)
		assert.Equal(t, [][]string{{"add_not_valid", "validate", "set_not_null", "drop_check"}}, observer.tables)
	})

	t.Run("a failed reload lists the steps the drive held", func(t *testing.T) {
		client, observer := newClient(failingTaskReloadStore{TaskStore: &controlTestTaskStore{tasks: storedSteps()}})
		apply := failureLogTestApply(state.Apply.Running, 0)
		require.NoError(t, client.finalizeSequentialApply(t.Context(), apply, driven(), nil, false))

		assert.Equal(t, [][]string{{"validate", "set_not_null", "drop_check"}}, observer.tables)
	})
}
