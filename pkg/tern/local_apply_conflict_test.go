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
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// newNoActiveChangeClient builds a MySQL client whose engine always reports no
// running schema change — the exact response Spirit gives whenever it has no
// active runner, which is true both after a crash and while a task is
// intentionally paused. The tasks' parent apply defaults to a running apply
// with no lease, so no live driver claims authority over the tasks; tests that
// exercise apply state or lease ownership replace the applies store.
func newNoActiveChangeClient(database string, tasks []*storage.Task) *LocalClient {
	return &LocalClient{
		config: LocalConfig{
			Database: database,
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			applies: &mockApplyStore{apply: unleasedRunningApply(database)},
			tasks:   &exactProgressTaskStore{tasks: tasks},
			logs:    &mockApplyLogStore{},
		},
		spiritEngine: &fakeControlEngine{
			progressResult: &engine.ProgressResult{
				State:   engine.StatePending,
				Message: "No active schema change",
			},
		},
		logger: slog.Default(),
	}
}

// unleasedRunningApply builds a running parent apply with no lease — the shape
// of an apply whose driver has released or lost its claim, so the conflict
// check's engine probe (not a live drive) is the best available signal.
func unleasedRunningApply(database string) *storage.Apply {
	return &storage.Apply{
		ID:              1,
		ApplyIdentifier: "apply-under-test",
		Database:        database,
		DatabaseType:    storage.DatabaseTypeMySQL,
		State:           state.Apply.Running,
	}
}

// A stopped task keeps its Spirit checkpoint and is resumable via Start. When an
// unrelated Apply runs on the same database, the engine reports no active work
// for that database — but the stopped task must stay stopped so its checkpoint
// and the operator's ability to resume are preserved. Its apply is still
// claimable here, so a driver will reach the task on its own and the new apply
// is refused rather than running over work someone is about to drive.
func TestConflictCheckPreservesStoppedTask(t *testing.T) {
	stopped := &storage.Task{
		ID:             1,
		TaskIdentifier: "task-stopped",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Stopped,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{stopped})

	resolved := client.tryResolveStaleTask(t.Context(), stopped, unleasedRunningApply("testdb"), "testdb", newConflictScanMemo())
	assert.False(t, resolved, "stopped task must not be resolved as stale")
	assert.Equal(t, state.Task.Stopped, stopped.State, "stopped task must remain resumable")
	assert.Empty(t, stopped.ErrorMessage, "no abandoned-task error should be written to a stopped task")
	assert.Nil(t, stopped.CompletedAt)

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
	require.Error(t, err, "a new apply must be refused while a stopped task holds the database")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Stopped, stopped.State)
}

// A failed_retryable task is awaiting an operator retry and still owns its Spirit
// checkpoint. A new Apply on the same database sees no active engine work, but the
// task must not be converted to a terminal failure — doing so would silently void
// the operator's retry budget.
func TestConflictCheckPreservesRetryableTask(t *testing.T) {
	retryable := &storage.Task{
		ID:             2,
		TaskIdentifier: "task-retryable",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "orders",
		State:          state.Task.FailedRetryable,
		ErrorMessage:   "engine connection reset",
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{retryable})

	resolved := client.tryResolveStaleTask(t.Context(), retryable, unleasedRunningApply("testdb"), "testdb", newConflictScanMemo())
	assert.False(t, resolved, "retryable task must not be resolved as stale")
	assert.Equal(t, state.Task.FailedRetryable, retryable.State, "retryable task must remain retryable")
	assert.Equal(t, "engine connection reset", retryable.ErrorMessage, "original retry error must be preserved")
	assert.Nil(t, retryable.CompletedAt)

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
	require.Error(t, err, "a new apply must be refused while a retryable task holds the database")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.FailedRetryable, retryable.State)
}

// When the engine's Progress call errors it may return a nil result. The conflict
// check must treat the task as unresolved (and keep it blocking) without
// dereferencing the result when err is non-nil — an earlier version logged
// result.State before the error check and panicked, crashing the Apply RPC
// whenever Progress failed (e.g. a DB connection torn down during shutdown).
func TestConflictCheckHandlesProgressError(t *testing.T) {
	running := &storage.Task{
		ID:             5,
		TaskIdentifier: "task-running",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "events",
		State:          state.Task.Running,
	}
	client := &LocalClient{
		config: LocalConfig{
			Database: "testdb",
			Type:     storage.DatabaseTypeMySQL,
		},
		storage: &exactProgressStorage{
			tasks: &exactProgressTaskStore{tasks: []*storage.Task{running}},
			logs:  &mockApplyLogStore{},
		},
		spiritEngine: &fakeControlEngine{
			progressErr: errors.New("engine unreachable"),
		},
		logger: slog.Default(),
	}

	require.NotPanics(t, func() {
		resolved := client.tryResolveStaleTask(t.Context(), running, unleasedRunningApply("testdb"), "testdb", newConflictScanMemo())
		assert.False(t, resolved, "task must not be resolved when the engine progress call errors")
	})
	assert.Equal(t, state.Task.Running, running.State, "task state must be left untouched on progress error")
	assert.Nil(t, running.CompletedAt)
}

// A running task whose engine has gone silent (e.g. the server crashed mid-apply)
// is genuinely abandoned: storage believes work is in flight but the engine has no
// runner. Such a task is failed so it stops blocking new applies for the database.
func TestConflictCheckFailsAbandonedInFlightTask(t *testing.T) {
	for _, inFlightState := range []string{
		state.Task.Running,
		state.Task.CuttingOver,
		state.Task.WaitingForCutover,
		state.Task.Recovering,
	} {
		t.Run(inFlightState, func(t *testing.T) {
			running := &storage.Task{
				ID:             3,
				TaskIdentifier: "task-running",
				Database:       "testdb",
				DatabaseType:   storage.DatabaseTypeMySQL,
				TableName:      "events",
				State:          inFlightState,
			}
			client := newNoActiveChangeClient("testdb", []*storage.Task{running})
			apply := staleLeaseApply(1, storage.LeaseOwnerProcess()+"/driver-0")

			resolved := client.tryResolveStaleTask(t.Context(), running, apply, "testdb", newConflictScanMemo())
			assert.True(t, resolved, "abandoned in-flight task must be resolved")
			assert.Equal(t, state.Task.Failed, running.State, "abandoned in-flight task must be failed")
			assert.Contains(t, running.ErrorMessage, "server may have crashed")
			assert.NotNil(t, running.CompletedAt)
		})
	}
}

// An in-flight task under an operation lease has no owner on its parent apply.
// This process's idle engine cannot distinguish that live work from abandoned
// work, so the task remains blocking for its driver or the elected reaper.
func TestConflictCheckRefusesUnattributedNoActiveReport(t *testing.T) {
	running := &storage.Task{
		ID: 4, ApplyID: 41, TaskIdentifier: "task-operation-driven", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, TableName: "events", State: state.Task.Running,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{running})
	apply := staleLeaseApply(41, "")
	client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: apply}
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
	require.Error(t, err, "unattributed in-flight work must keep blocking")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Running, running.State)
	assert.Empty(t, running.ErrorMessage)
	assert.Nil(t, running.CompletedAt)
}

// A sharded apply is dispatched one shard at a time, and different shards are
// distinct physical primaries that run concurrently. The conflict check must
// therefore be per-shard: an active task on another shard of the same database
// must not refuse a new shard's apply (otherwise a sharded fan-out serializes on
// its first shard), while same-shard work still conflicts.
func TestConflictCheckIsPerShard(t *testing.T) {
	activeShard := &storage.Task{
		ID:             1,
		TaskIdentifier: "task-shard-neg40",
		Database:       "cdb_resolute",
		DatabaseType:   storage.DatabaseTypeMySQL,
		Namespace:      "cdb_resolute_sharded",
		TableName:      "mutes",
		Shard:          "-40",
		State:          state.Task.Running,
	}
	// The engine reports active work (not "No active schema change"), so the
	// running task genuinely blocks rather than being cleaned up as abandoned.
	client := &LocalClient{
		config: LocalConfig{Database: "cdb_resolute", Type: storage.DatabaseTypeMySQL},
		storage: &exactProgressStorage{
			applies: &mockApplyStore{apply: unleasedRunningApply("cdb_resolute")},
			tasks:   &exactProgressTaskStore{tasks: []*storage.Task{activeShard}},
			logs:    &mockApplyLogStore{},
		},
		spiritEngine: &fakeControlEngine{
			progressResult: &engine.ProgressResult{State: engine.StateRunning, Message: "Copying rows"},
		},
		logger: slog.Default(),
	}
	plan := &storage.Plan{Database: "cdb_resolute", DatabaseType: storage.DatabaseTypeMySQL}
	tasks := []*storage.Task{activeShard}

	// Assert the shard gate directly via findBlockingTask. checkActiveTaskConflict
	// wraps it in a stale-task retry loop that sleeps ~1s on the blocking case,
	// which this test does not need to exercise.

	// A different shard is not a conflict — it runs concurrently.
	blockingOtherShard, _ := client.findBlockingTask(t.Context(), tasks, plan, "", "40-80", 0, newConflictScanMemo())
	assert.False(t, blockingOtherShard.blocks(),
		"an active task on shard -40 must not block an apply on shard 40-80")
	assert.Equal(t, state.Task.Running, activeShard.State, "the other shard's task is left running")

	// The same shard still conflicts.
	blockingSameShard, _ := client.findBlockingTask(t.Context(), tasks, plan, "", "-40", 0, newConflictScanMemo())
	assert.Equal(t, "task-shard-neg40", blockingSameShard.taskIdentifier,
		"an active task on shard -40 must block another apply on shard -40")
}

// A pending task whose apply already reached a terminal state is orphaned: the
// apply will never be claimed again, so the task can never start, and pending
// means no engine work or checkpoint exists. The conflict check cancels it so
// it stops blocking the database, and the new apply is admitted.
func TestConflictCheckCancelsOrphanedPendingTask(t *testing.T) {
	for _, applyState := range []string{
		state.Apply.Completed,
		state.Apply.Failed,
		state.Apply.Cancelled,
	} {
		t.Run(applyState, func(t *testing.T) {
			orphan := &storage.Task{
				ID:             6,
				ApplyID:        61,
				TaskIdentifier: "task-orphan",
				Database:       "testdb",
				DatabaseType:   storage.DatabaseTypeMySQL,
				TableName:      "users",
				Shard:          "-80",
				State:          state.Task.Pending,
			}
			client := newNoActiveChangeClient("testdb", []*storage.Task{orphan})
			client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: &storage.Apply{
				ID: 61, ApplyIdentifier: "apply-terminal", Database: "testdb",
				DatabaseType: storage.DatabaseTypeMySQL, State: applyState,
			}}

			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
			require.NoError(t, err, "an orphaned pending task must not refuse a new apply")
			assert.Equal(t, state.Task.Cancelled, orphan.State, "the orphaned task must be cancelled")
			assert.Contains(t, orphan.ErrorMessage, "orphaned")
			assert.NotNil(t, orphan.CompletedAt)
		})
	}
}

// A terminal parent does not make a pending task orphaned while a sibling
// operation drive still owns it. The operation lease remains authoritative, so
// the task keeps blocking until that drive settles it.
func TestConflictCheckPreservesTerminalApplyTaskWithFreshOperationLease(t *testing.T) {
	operationID := int64(62)
	pending := &storage.Task{
		ID: 62, ApplyID: 62, ApplyOperationID: &operationID, TaskIdentifier: "task-live-sibling",
		Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL, TableName: "users", State: state.Task.Pending,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{pending})
	stor := client.storage.(*exactProgressStorage)
	stor.applies = &mockApplyStore{apply: &storage.Apply{
		ID: 62, ApplyIdentifier: "apply-terminal", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Failed,
	}}
	stor.applyOperations = &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		62: {ID: 62, ApplyID: 62, LeaseOwner: "drive-host/77/driver-3", UpdatedAt: time.Now()},
	}}
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Pending, pending.State)
	assert.Empty(t, pending.ErrorMessage)
	assert.Nil(t, pending.CompletedAt)
}

// A pending task whose apply is still active is normal queued work — the drive
// that owns it will start it. The conflict check must leave it pending and
// refuse the new apply.
func TestConflictCheckPreservesPendingTaskOfActiveApply(t *testing.T) {
	pending := &storage.Task{
		ID:             7,
		ApplyID:        71,
		TaskIdentifier: "task-pending-active",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Pending,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{pending})
	client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: &storage.Apply{
		ID: 71, ApplyIdentifier: "apply-active", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Running,
	}}

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
	require.Error(t, err, "a pending task of an active apply must refuse a new apply")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Pending, pending.State, "the pending task must be left untouched")
	assert.Empty(t, pending.ErrorMessage)
	assert.Nil(t, pending.CompletedAt)
}

// When the pending task's apply cannot be loaded — a storage failure or a
// missing row — the ownership question is unresolved, so the task keeps
// blocking rather than being cancelled on uncertainty.
func TestConflictCheckKeepsPendingTaskOnApplyLookupUncertainty(t *testing.T) {
	t.Run("apply row missing", func(t *testing.T) {
		pending := &storage.Task{
			ID:             8,
			ApplyID:        81,
			TaskIdentifier: "task-pending-no-apply",
			Database:       "testdb",
			DatabaseType:   storage.DatabaseTypeMySQL,
			TableName:      "users",
			State:          state.Task.Pending,
		}
		client := newNoActiveChangeClient("testdb", []*storage.Task{pending})
		client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: nil}

		plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
		_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
		require.Error(t, err, "a pending task with a missing apply row must keep blocking")
		assert.Equal(t, state.Task.Pending, pending.State)
		assert.Nil(t, pending.CompletedAt)
	})

	t.Run("apply load error", func(t *testing.T) {
		pending := &storage.Task{
			ID:             9,
			ApplyID:        91,
			TaskIdentifier: "task-pending-load-error",
			Database:       "testdb",
			DatabaseType:   storage.DatabaseTypeMySQL,
			TableName:      "users",
			State:          state.Task.Pending,
		}
		client := newNoActiveChangeClient("testdb", []*storage.Task{pending})
		client.storage.(*exactProgressStorage).applies = &erroringApplyStore{err: errors.New("storage down")}

		plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
		_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
		require.Error(t, err, "a pending task must keep blocking when its apply cannot be loaded")
		assert.Equal(t, state.Task.Pending, pending.State)
		assert.Nil(t, pending.CompletedAt)
	})
}

// erroringApplyStore fails every load, standing in for storage that is
// unavailable while the conflict check runs.
type erroringApplyStore struct {
	storage.ApplyStore
	err error
}

func (s *erroringApplyStore) Get(context.Context, int64) (*storage.Apply, error) {
	return nil, s.err
}

// An orphan only stops blocking once its cancellation is durably written. If
// the write fails, the task must keep blocking — reporting it resolved would
// admit the new apply while storage still records the orphan as active work —
// and the task must be left pending so a later conflict check retries the
// cancellation cleanly.
func TestConflictCheckKeepsOrphanWhenCancellationWriteFails(t *testing.T) {
	orphan := &storage.Task{
		ID:             10,
		ApplyID:        101,
		TaskIdentifier: "task-orphan-write-fails",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Pending,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{orphan})
	stor := client.storage.(*exactProgressStorage)
	stor.tasks = &updateFailingTaskStore{
		exactProgressTaskStore: stor.tasks.(*exactProgressTaskStore),
		updateErr:              errors.New("storage down"),
	}
	stor.applies = &mockApplyStore{apply: &storage.Apply{
		ID: 101, ApplyIdentifier: "apply-terminal", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Completed,
	}}

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
	require.Error(t, err, "the orphan must keep blocking when its cancellation cannot be written")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Pending, orphan.State, "the task must be restored to pending for a clean retry")
	assert.Empty(t, orphan.ErrorMessage)
	assert.Nil(t, orphan.CompletedAt)
}

// A stale in-flight task only stops blocking once its settlement is durably
// written, whether the engine's own terminal report settles it or its engine
// has no active work and it is failed as abandoned. If storage refuses the
// write, the conflict check must not report the task resolved: the new apply
// would run alongside work storage still records as in flight. The task keeps
// blocking and is left exactly as stored, so a later conflict check retries
// the settlement cleanly.
func TestConflictCheckKeepsStaleTaskWhenSettlementWriteFails(t *testing.T) {
	engineReports := map[string]*engine.ProgressResult{
		"own-process terminal report": {State: engine.StateCompleted, Message: "Complete"},
		"abandoned in-flight work":    {State: engine.StatePending, Message: "No active schema change"},
	}
	writeErrors := map[string]error{
		"storage unavailable": errors.New("storage down"),
		"lease lost":          storage.ErrApplyLeaseLost,
	}
	for reportName, report := range engineReports {
		for errName, writeErr := range writeErrors {
			t.Run(reportName+"/"+errName, func(t *testing.T) {
				running := &storage.Task{
					ID: 15, ApplyID: 151, TaskIdentifier: "task-settlement-write-fails", Database: "testdb",
					DatabaseType: storage.DatabaseTypeMySQL, TableName: "users", State: state.Task.Running,
				}
				client := newNoActiveChangeClient("testdb", []*storage.Task{running})
				stor := client.storage.(*exactProgressStorage)
				stor.tasks = &updateFailingTaskStore{
					exactProgressTaskStore: stor.tasks.(*exactProgressTaskStore),
					updateErr:              writeErr,
				}
				apply := staleLeaseApply(151, storage.LeaseOwnerProcess()+"/driver-0")
				stor.applies = &mockApplyStore{apply: apply}
				client.spiritEngine = &fakeControlEngine{progressResult: report}

				resolved := client.tryResolveStaleTask(t.Context(), running, apply, "testdb", newConflictScanMemo())
				assert.False(t, resolved, "a task whose settlement was refused must not be reported resolved")
				assert.Equal(t, state.Task.Running, running.State, "the task keeps its stored state")
				assert.Empty(t, running.ErrorMessage)
				assert.Nil(t, running.CompletedAt)

				plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
				_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
				require.Error(t, err, "the new apply must be refused while the unsettled task holds the database")
				assert.Contains(t, err.Error(), "schema change already in progress")
				assert.Equal(t, state.Task.Running, running.State)
				assert.Nil(t, running.CompletedAt)
			})
		}
	}
}

// A stale DROP task the conflict check settles has no poll to report what its
// move did, whether the engine's terminal report settles it or it is failed as
// abandoned work, so its move is read first: the landed copy is recorded on
// the task. A read that cannot reach the target keeps the task blocking.
func TestConflictCheckSettlesAStaleDropsMove(t *testing.T) {
	reports := map[string]struct {
		report *engine.ProgressResult
	}{
		"own-process terminal report": {&engine.ProgressResult{State: engine.StateCompleted, Message: "Complete"}},
		"abandoned in-flight work":    {&engine.ProgressResult{State: engine.StatePending, Message: "No active schema change"}},
	}
	for name, tc := range reports {
		for _, readFails := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/read fails=%t", name, readFails), func(t *testing.T) {
				running := &storage.Task{
					ID: 15, ApplyID: 151, TaskIdentifier: "task-stale-drop", Database: "testdb",
					DatabaseType: storage.DatabaseTypeMySQL, Namespace: "testdb", TableName: "users",
					DDLAction: "drop", State: state.Task.Running,
				}
				client := newNoActiveChangeClient("testdb", []*storage.Task{running})
				client.config.TargetDSN = "root@tcp(127.0.0.1:3306)/"
				client.config.Metadata = map[string]string{"pending_drops": "true"}
				apply := staleLeaseApply(151, storage.LeaseOwnerProcess()+"/driver-0")
				client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: apply}
				copied := engine.PendingDrop{QuarantineNamespace: "_pending_drops", Table: "20261208143022123_users",
					SourceNamespace: "testdb", SourceTable: "users", DropID: "drop-users", ApplyIdentifier: apply.ApplyIdentifier}
				eng := &quarantineSettlingEngine{
					controlCaptureEngine: &controlCaptureEngine{progressResult: tc.report},
					results:              map[string]*engine.SettlePendingDropResult{"users": {Outcome: engine.PendingDropSettleMoved, Copy: copied}},
				}
				if readFails {
					eng.settleErr = errors.New("target unreachable")
				}
				client.spiritEngine = eng

				resolved := client.tryResolveStaleTask(t.Context(), running, apply, "testdb", newConflictScanMemo())
				if readFails {
					assert.False(t, resolved, "a task whose move could not be read keeps blocking")
					assert.Equal(t, state.Task.Running, running.State)
					assert.Empty(t, running.MovedCopies)
					return
				}
				assert.True(t, resolved)
				assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume}, eng.modesOf("users"),
					"a landed move is only read")
				assert.Equal(t, []engine.MovedCopy{movedCopyOf(copied)}, running.MovedCopies)
			})
		}
	}
}

// The conflict check fails an abandoned DROP whose move never ran and fences
// that move only once the failure has landed. When a drive claims the
// operation between the lease read and the write, the absence guard refuses
// the write, and the check leaves the target as it found it, so the new
// drive's move is not fenced.
func TestConflictCheckFencesAnAbandonedDropOnlyAfterItsFailureLands(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("write refused=%t", refused), func(t *testing.T) {
			running := &storage.Task{
				ID: 15, ApplyID: 151, TaskIdentifier: "task-abandoned-drop", Database: "testdb",
				DatabaseType: storage.DatabaseTypeMySQL, Namespace: "testdb", TableName: "users",
				DDLAction: "drop", State: state.Task.Running,
			}
			client := newNoActiveChangeClient("testdb", []*storage.Task{running})
			client.config.TargetDSN = "root@tcp(127.0.0.1:3306)/"
			client.config.Metadata = map[string]string{"pending_drops": "true"}
			stor := client.storage.(*exactProgressStorage)
			if refused {
				stor.tasks = &updateFailingTaskStore{
					exactProgressTaskStore: stor.tasks.(*exactProgressTaskStore),
					updateErr:              storage.ErrOperationLeaseActive,
				}
			}
			apply := staleLeaseApply(151, storage.LeaseOwnerProcess()+"/driver-0")
			stor.applies = &mockApplyStore{apply: apply}
			eng := &quarantineSettlingEngine{
				controlCaptureEngine: &controlCaptureEngine{progressResult: &engine.ProgressResult{State: engine.StatePending, Message: "No active schema change"}},
			}
			client.spiritEngine = eng

			resolved := client.tryResolveStaleTask(t.Context(), running, apply, "testdb", newConflictScanMemo())
			if refused {
				assert.False(t, resolved)
				assert.Equal(t, state.Task.Running, running.State)
				assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume}, eng.modesOf("users"),
					"a refused write leaves the move unfenced for the drive that claimed it")
				return
			}
			assert.True(t, resolved)
			assert.Equal(t, state.Task.Failed, running.State)
			assert.Equal(t, []engine.PendingDropSettleMode{engine.PendingDropSettleResume, engine.PendingDropSettleFinal}, eng.modesOf("users"))
		})
	}
}

// updateFailingTaskStore serves tasks normally but fails every state write,
// standing in for storage that becomes unavailable mid-conflict-check.
type updateFailingTaskStore struct {
	*exactProgressTaskStore
	updateErr error
}

func (s *updateFailingTaskStore) Update(context.Context, *storage.Task) error {
	return s.updateErr
}

// While a live driver holds the apply's lease (fresh heartbeat), the local
// engine probe says nothing about that driver's work — Spirit progress is
// in-memory and per-process. The conflict check must leave the task alone and
// refuse the new apply, whether the local engine memory happens to report a
// terminal state from an older run on the same database or has no memory of
// the database at all (which would otherwise read as abandoned work).
func TestConflictCheckLeavesActivelyDrivenTask(t *testing.T) {
	engineMemories := map[string]*engine.ProgressResult{
		"terminal memory of an older run": {State: engine.StateCompleted, Message: "Complete"},
		"no memory of the database":       {State: engine.StatePending, Message: "No active schema change"},
	}
	for name, memory := range engineMemories {
		t.Run(name, func(t *testing.T) {
			running := &storage.Task{
				ID:             11,
				ApplyID:        111,
				TaskIdentifier: "task-driven-elsewhere",
				Database:       "testdb",
				DatabaseType:   storage.DatabaseTypeMySQL,
				TableName:      "users",
				State:          state.Task.Running,
			}
			client := newNoActiveChangeClient("testdb", []*storage.Task{running})
			stor := client.storage.(*exactProgressStorage)
			stor.applies = &mockApplyStore{apply: &storage.Apply{
				ID: 111, ApplyIdentifier: "apply-driven", Database: "testdb",
				DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Running,
				LeaseOwner: "other-host/4242/driver-0", LeaseToken: "token-live",
				UpdatedAt: time.Now(),
			}}
			client.spiritEngine = &fakeControlEngine{progressResult: memory}

			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
			require.Error(t, err, "a task with an actively driven apply must refuse a new apply")
			assert.Contains(t, err.Error(), "schema change already in progress")
			assert.Equal(t, state.Task.Running, running.State, "the driven task must be left untouched")
			assert.Empty(t, running.ErrorMessage)
			assert.Nil(t, running.CompletedAt)
		})
	}
}

// When the apply's lease has gone stale but was last held by another process,
// a terminal report from the local engine is this process's memory of an older
// run on the same database — not the completing driver's own report. The task
// must keep blocking so driver stale-claim recovery settles it with real state.
func TestConflictCheckRefusesForeignTerminalReport(t *testing.T) {
	running := &storage.Task{
		ID:             12,
		ApplyID:        121,
		TaskIdentifier: "task-foreign-lease",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Running,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{running})
	stor := client.storage.(*exactProgressStorage)
	stor.applies = &mockApplyStore{apply: &storage.Apply{
		ID: 121, ApplyIdentifier: "apply-foreign", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Running,
		LeaseOwner: "other-host/4242/driver-0", LeaseToken: "token-stale",
		UpdatedAt: time.Now().Add(-2 * storage.ApplyLeaseStaleAfter),
	}}
	client.spiritEngine = &fakeControlEngine{
		progressResult: &engine.ProgressResult{State: engine.StateCompleted, Message: "Complete"},
	}

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
	require.Error(t, err, "another process's task must not be stamped from this process's engine memory")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Running, running.State, "the task must be left for driver recovery")
	assert.Nil(t, running.CompletedAt)
}

// A terminal report is trusted when the stale lease was last held by this
// process: the engine memory is the completing driver's own record (e.g. the
// drive finished but the final storage write was lost), so the task is settled
// with the engine's state and the new apply is admitted.
func TestConflictCheckStampsOwnProcessTerminalReport(t *testing.T) {
	running := &storage.Task{
		ID:             13,
		ApplyID:        131,
		TaskIdentifier: "task-own-lease",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "users",
		State:          state.Task.Running,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{running})
	stor := client.storage.(*exactProgressStorage)
	stor.applies = &mockApplyStore{apply: &storage.Apply{
		ID: 131, ApplyIdentifier: "apply-own", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Running,
		LeaseOwner: storage.LeaseOwnerProcess() + "/driver-0", LeaseToken: "token-own",
		UpdatedAt: time.Now().Add(-2 * storage.ApplyLeaseStaleAfter),
	}}
	client.spiritEngine = &fakeControlEngine{
		progressResult: &engine.ProgressResult{State: engine.StateCompleted, Message: "Complete"},
	}

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
	require.NoError(t, err, "this process's own terminal report must settle the task and admit the new apply")
	assert.Equal(t, state.Task.Completed, running.State, "the task must carry the engine's terminal state")
	assert.NotNil(t, running.CompletedAt)
}

// An own-process failure report settles a stale task the way the drive would
// have: a failure the engine marks retryable rests as failed_retryable with the
// engine's reason and no completion stamp, so the drive that reclaims its apply
// requeues it as a retry and the task keeps holding the database until then; a
// non-retryable failure ends as failed with the same reason and admits the new
// apply. Only the retryable failure asks for its apply to be paused for retry,
// and a task that records no operation names none in that request.
func TestConflictCheckSettlesOwnProcessFailureReportLikeTheDrive(t *testing.T) {
	for name, tc := range map[string]struct {
		retryable bool
		wantState string
		admits    bool
	}{
		"retryable failure":     {retryable: true, wantState: state.Task.FailedRetryable, admits: false},
		"non-retryable failure": {retryable: false, wantState: state.Task.Failed, admits: true},
	} {
		t.Run(name, func(t *testing.T) {
			running := &storage.Task{
				ID: 15, ApplyID: 151, TaskIdentifier: "task-own-lease", Database: "testdb",
				DatabaseType: storage.DatabaseTypeMySQL, TableName: "users", State: state.Task.Running,
			}
			client := newNoActiveChangeClient("testdb", []*storage.Task{running})
			applies := &mockApplyStore{apply: staleLeaseApply(151, storage.LeaseOwnerProcess()+"/driver-0")}
			client.storage.(*exactProgressStorage).applies = applies
			client.spiritEngine = &fakeControlEngine{progressResult: &engine.ProgressResult{
				State: engine.StateFailed, Message: "Failed", ErrorMessage: "lost connection to the target during the copy",
				Retryable: tc.retryable,
			}}

			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
			if tc.admits {
				require.NoError(t, err, "a permanent failure ends the task and admits the new apply")
				assert.NotNil(t, running.CompletedAt, "a permanent failure is stamped complete")
			} else {
				require.Error(t, err, "a retryable failure keeps holding the database until its retry settles it")
				assert.Contains(t, err.Error(), "schema change already in progress")
				assert.Nil(t, running.CompletedAt, "a retryable failure is not stamped complete")
			}
			assert.Equal(t, tc.wantState, running.State)
			assert.Equal(t, "lost connection to the target during the copy", running.ErrorMessage, "the engine's failure reason must be kept")
			if tc.retryable {
				assert.Equal(t, []storage.StaleRetryableRequest{{
					ApplyID: 151, ApplyLeaseToken: "token-stale",
					ErrorMessage: "lost connection to the target during the copy",
				}}, applies.staleRetryableRequests, "the apply is paused for retry under the lease token the check read, with no operation")
			} else {
				assert.Empty(t, applies.staleRetryableRequests, "a permanent failure does not pause its apply for retry")
			}
		})
	}
}

// staleOperationOf is operation 151 of apply 151 in opState, last leased by a
// driver whose heartbeat has gone stale.
func staleOperationOf(opState string) *mockApplyOperationStore {
	return &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		151: {
			ID: 151, ApplyID: 151, Deployment: "testdb", State: opState,
			LeaseOwner: storage.LeaseOwnerProcess() + "/driver-0", LeaseToken: "op-token-stale",
			UpdatedAt: time.Now().Add(-2 * storage.ApplyLeaseStaleAfter),
		},
	}}
}

// retryableCopyFailure is this process's report of a copy that failed with an
// error the engine marks retryable.
var retryableCopyFailure = &engine.ProgressResult{
	State: engine.StateFailed, Message: "Failed", ErrorMessage: "lost connection to the target during the copy",
	Retryable: true,
}

// A drive in this process was copying `events` for an operation and died: the
// apply and the operation both hold stale leases this process wrote, and the
// engine remembers the copy failing with a retryable error. The conflict check
// settles the task failed_retryable and pauses the apply for retry with it,
// naming the operation and the lease tokens it read, so the apply's next
// recovery is charged against the retry budget. The task keeps holding the
// database and the refusal names the apply's new state.
func TestConflictCheckPausesStaleApplyForRetryOnARetryableFailure(t *testing.T) {
	running, client := operationDrivenTask(storage.LeaseOwnerProcess()+"/driver-0", staleOperationOf(state.ApplyOperation.Running))
	applies := client.storage.(*exactProgressStorage).applies.(*mockApplyStore)
	applies.staleRetryableMoves = true
	client.spiritEngine = &fakeControlEngine{progressResult: retryableCopyFailure}

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

	require.Error(t, err, "a task paused for retry keeps holding the database")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Contains(t, err.Error(), state.Apply.FailedRetryable, "the refusal names the apply's paused state")
	assert.Equal(t, state.Task.FailedRetryable, running.State)
	assert.Equal(t, []storage.StaleRetryableRequest{{
		ApplyID: 151, ApplyLeaseToken: "token-stale",
		OperationID: 151, OperationLeaseToken: "op-token-stale",
		ErrorMessage: "lost connection to the target during the copy",
	}}, applies.staleRetryableRequests, "the apply is paused once, with its operation, under the lease tokens the check read")
	assert.Equal(t, state.Apply.FailedRetryable, applies.apply.State)
}

// tryResolveStaleTask never reports a task it paused for retry as resolved:
// the task rests failed_retryable under a claimable apply and keeps blocking,
// and the in-memory apply carries the stored transition.
func TestTryResolveStaleTaskKeepsBlockingAfterPausingTheApplyForRetry(t *testing.T) {
	running, client := operationDrivenTask(storage.LeaseOwnerProcess()+"/driver-0", staleOperationOf(state.ApplyOperation.Running))
	applies := client.storage.(*exactProgressStorage).applies.(*mockApplyStore)
	applies.staleRetryableMoves = true
	client.spiritEngine = &fakeControlEngine{progressResult: retryableCopyFailure}
	apply := staleLeaseApply(151, storage.LeaseOwnerProcess()+"/driver-0")

	resolved := client.tryResolveStaleTask(t.Context(), running, apply, "testdb", newConflictScanMemo())

	assert.False(t, resolved, "a task paused for retry keeps blocking the database")
	assert.Equal(t, state.Task.FailedRetryable, running.State)
	assert.Equal(t, state.Apply.FailedRetryable, apply.State)
	assert.Equal(t, "lost connection to the target during the copy", apply.ErrorMessage)
	assert.Empty(t, apply.LeaseOwner)
	assert.Empty(t, apply.LeaseToken)
	require.Len(t, applies.staleRetryableRequests, 1)
}

// When the apply cannot be paused for retry — another writer moved a row first,
// a live drive holds a lease under it, or the write fails — the conflict check
// behaves as it does without the pause: the task rests failed_retryable, the
// apply stays running for the stale-active claim, and the dispatch is refused.
func TestConflictCheckLeavesTheApplyActiveWhenThePauseIsRefused(t *testing.T) {
	for name, pauseErr := range map[string]error{
		"refused": nil,
		"failed":  errors.New("deadlock found when trying to get lock"),
	} {
		t.Run(name, func(t *testing.T) {
			running, client := operationDrivenTask(storage.LeaseOwnerProcess()+"/driver-0", staleOperationOf(state.ApplyOperation.Running))
			applies := client.storage.(*exactProgressStorage).applies.(*mockApplyStore)
			applies.staleRetryableErr = pauseErr
			client.spiritEngine = &fakeControlEngine{progressResult: retryableCopyFailure}

			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

			require.Error(t, err, "the task keeps holding the database")
			assert.Contains(t, err.Error(), "schema change already in progress")
			assert.Equal(t, state.Task.FailedRetryable, running.State)
			assert.Len(t, applies.staleRetryableRequests, 1)
			assert.Equal(t, state.Apply.Running, applies.apply.State, "the apply is left for the stale-active claim")
			assert.Equal(t, "token-stale", applies.apply.LeaseToken)
		})
	}
}

// An operation parked at the cutover barrier is reserved for the cutover
// claim. A retryable failure reported for its task rests the task
// failed_retryable as before, but the apply is not paused for retry, so the
// parked operation stays where the barrier expects it.
func TestConflictCheckLeavesAnApplyAtTheCutoverBarrierUnpaused(t *testing.T) {
	running, client := operationDrivenTask(storage.LeaseOwnerProcess()+"/driver-0", staleOperationOf(state.ApplyOperation.WaitingForCutover))
	applies := client.storage.(*exactProgressStorage).applies.(*mockApplyStore)
	applies.staleRetryableMoves = true
	client.spiritEngine = &fakeControlEngine{progressResult: retryableCopyFailure}

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.FailedRetryable, running.State)
	assert.Empty(t, applies.staleRetryableRequests, "an apply whose operation is parked at the barrier is not paused for retry")
	assert.Equal(t, state.Apply.Running, applies.apply.State)
}

// An apply in a revert phase stays in it. Pausing it for retry would let the
// retryable claim rewind it to running and a spent budget settle it failed,
// erasing the stored phase that revert-phase handling owns. The task still
// settles failed_retryable and keeps holding the database.
func TestConflictCheckLeavesARevertPhaseApplyInItsPhase(t *testing.T) {
	for name, phase := range map[string]struct{ apply, task string }{
		"reverting":                             {apply: state.Apply.Reverting, task: state.Task.Reverting},
		"skipping revert":                       {apply: state.Apply.SkippingRevert, task: state.Task.Running},
		"task reverting before the apply moved": {apply: state.Apply.Running, task: state.Task.Reverting},
	} {
		t.Run(name, func(t *testing.T) {
			running, client := operationDrivenTask(storage.LeaseOwnerProcess()+"/driver-0", staleOperationOf(state.ApplyOperation.Running))
			applies := client.storage.(*exactProgressStorage).applies.(*mockApplyStore)
			applies.staleRetryableMoves = true
			client.spiritEngine = &fakeControlEngine{progressResult: retryableCopyFailure}
			running.State = phase.task
			apply := staleLeaseApply(151, storage.LeaseOwnerProcess()+"/driver-0")
			apply.State = phase.apply
			applies.apply = apply

			resolved := client.tryResolveStaleTask(t.Context(), running, apply, "testdb", newConflictScanMemo())

			assert.False(t, resolved, "the task keeps holding the database")
			assert.Equal(t, state.Task.FailedRetryable, running.State)
			assert.Empty(t, applies.staleRetryableRequests, "an apply in a revert phase is not paused for retry")
			assert.Equal(t, phase.apply, apply.State, "the stored phase survives the settlement")
			assert.Equal(t, "token-stale", apply.LeaseToken)
		})
	}
}

// A refused pause leaves the in-memory apply exactly as the conflict check
// read it: the dispatch's refusal names the state storage still holds, and the
// active-applies gauge is not moved for a transition that did not happen.
func TestTryResolveStaleTaskKeepsTheApplyAsReadWhenThePauseIsRefused(t *testing.T) {
	running, client := operationDrivenTask(storage.LeaseOwnerProcess()+"/driver-0", staleOperationOf(state.ApplyOperation.Running))
	applies := client.storage.(*exactProgressStorage).applies.(*mockApplyStore)
	applies.staleRetryableMoves = false
	client.spiritEngine = &fakeControlEngine{progressResult: retryableCopyFailure}
	apply := staleLeaseApply(151, storage.LeaseOwnerProcess()+"/driver-0")

	resolved := client.tryResolveStaleTask(t.Context(), running, apply, "testdb", newConflictScanMemo())

	assert.False(t, resolved)
	require.Len(t, applies.staleRetryableRequests, 1, "the pause is attempted once")
	assert.Equal(t, state.Apply.Running, apply.State, "a refused pause must not rewrite the in-memory apply")
	assert.Equal(t, "token-stale", apply.LeaseToken)
	assert.Equal(t, storage.LeaseOwnerProcess()+"/driver-0", apply.LeaseOwner)
	assert.Empty(t, apply.ErrorMessage)
}

// An own-process stopped report settles a stale task as stopped, a resting
// state: the copy keeps its checkpoint and the apply is still claimable, so the
// task is not stamped complete, records no failure reason, and keeps holding
// the database, the same hold every later conflict check gives a stopped task
// under a claimable apply. The new apply is refused.
func TestConflictCheckSettlesOwnProcessStoppedReportAsResting(t *testing.T) {
	running := &storage.Task{
		ID: 15, ApplyID: 151, TaskIdentifier: "task-own-lease", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, TableName: "users", State: state.Task.Running,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{running})
	applies := &mockApplyStore{apply: staleLeaseApply(151, storage.LeaseOwnerProcess()+"/driver-0"), staleRetryableMoves: true}
	client.storage.(*exactProgressStorage).applies = applies
	client.spiritEngine = &fakeControlEngine{progressResult: &engine.ProgressResult{State: engine.StateStopped, Message: "Stopped"}}

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
	require.Error(t, err, "a stopped task under a claimable apply keeps holding the database")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Stopped, running.State)
	assert.Nil(t, running.CompletedAt, "a stopped task rests and is not stamped complete")
	assert.Empty(t, running.ErrorMessage, "a stop is not a failure")
	assert.Empty(t, applies.staleRetryableRequests, "a stop is not a failure, so its apply is not paused for retry")
	assert.Equal(t, state.Apply.Running, applies.apply.State)
}

// A settled report writes the engine's failure reason only for a failure, falls
// back to the report's message when the engine gives no detail, and never
// replaces a reason the task already carries: that reason was written by the
// drive that owned the task, which outranks this process's memory of the run.
func TestConflictCheckSettlementWritesFailureReasonOnlyForFailures(t *testing.T) {
	for name, tc := range map[string]struct {
		stored     string
		report     *engine.ProgressResult
		wantState  string
		wantReason string
	}{
		"completed report records no reason": {
			report:     &engine.ProgressResult{State: engine.StateCompleted, Message: "Completed"},
			wantState:  state.Task.Completed,
			wantReason: "",
		},
		"failure without detail falls back to the report message": {
			report:     &engine.ProgressResult{State: engine.StateFailed, Message: "Schema change failed"},
			wantState:  state.Task.Failed,
			wantReason: "Schema change failed",
		},
		"a reason the task already carries is kept": {
			stored:     "earlier reason",
			report:     &engine.ProgressResult{State: engine.StateFailed, ErrorMessage: "later reason"},
			wantState:  state.Task.Failed,
			wantReason: "earlier reason",
		},
	} {
		t.Run(name, func(t *testing.T) {
			running := &storage.Task{
				ID: 15, ApplyID: 151, TaskIdentifier: "task-own-lease", Database: "testdb",
				DatabaseType: storage.DatabaseTypeMySQL, TableName: "users", State: state.Task.Running,
				ErrorMessage: tc.stored,
			}
			client := newNoActiveChangeClient("testdb", []*storage.Task{running})
			client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: staleLeaseApply(151, storage.LeaseOwnerProcess()+"/driver-0")}
			client.spiritEngine = &fakeControlEngine{progressResult: tc.report}

			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
			require.NoError(t, err)
			assert.Equal(t, tc.wantState, running.State)
			assert.Equal(t, tc.wantReason, running.ErrorMessage)
		})
	}
}

// A terminal report that names its tables settles a task only when the task's
// table is among them. This process can have run a later schema change on the
// same database under its own lease, so an own-process terminal report for a
// different table is that later run's outcome and leaves the task blocking; the
// same report naming the task's table settles it.
func TestConflictCheckOwnProcessTerminalReportMustNameTaskTable(t *testing.T) {
	for name, tc := range map[string]struct {
		reported string
		settles  bool
	}{
		"other table":  {reported: "orders", settles: false},
		"task's table": {reported: "users", settles: true},
	} {
		t.Run(name, func(t *testing.T) {
			running := &storage.Task{
				ID: 14, ApplyID: 141, TaskIdentifier: "task-own-lease", Database: "testdb",
				DatabaseType: storage.DatabaseTypeMySQL, TableName: "users", State: state.Task.Running,
			}
			client := newNoActiveChangeClient("testdb", []*storage.Task{running})
			client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: staleLeaseApply(141, storage.LeaseOwnerProcess()+"/driver-0")}
			client.spiritEngine = &fakeControlEngine{progressResult: &engine.ProgressResult{
				State: engine.StateCompleted, Message: "Complete",
				Tables: []engine.TableProgress{{Table: tc.reported, State: "complete", Progress: 100}},
			}}

			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
			if !tc.settles {
				require.Error(t, err, "a terminal report for another table must not settle the task")
				assert.Contains(t, err.Error(), "schema change already in progress")
				assert.Equal(t, state.Task.Running, running.State)
				assert.Nil(t, running.CompletedAt)
				return
			}
			require.NoError(t, err, "a terminal report naming the task's table settles it")
			assert.Equal(t, state.Task.Completed, running.State)
			assert.NotNil(t, running.CompletedAt)
		})
	}
}

// retainedTerminalReports are the outcomes the engine keeps reporting for the
// last schema change it ran on a database after that work has ended.
var retainedTerminalReports = map[string]*engine.ProgressResult{
	"completed": {State: engine.StateCompleted, Message: "Complete"},
	"failed":    {State: engine.StateFailed, Message: "Failed"},
}

// staleLeaseApply builds a running apply whose lease went stale while held by
// owner, so the conflict check probes the engine rather than deferring to a
// live driver.
func staleLeaseApply(id int64, owner string) *storage.Apply {
	return &storage.Apply{
		ID: id, ApplyIdentifier: "apply-stale-lease", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Running,
		LeaseOwner: owner, LeaseToken: "token-stale",
		UpdatedAt: time.Now().Add(-2 * storage.ApplyLeaseStaleAfter),
	}
}

// An apply queued behind a finished one has a pending task and no lease yet,
// while the engine still reports the finished apply's outcome for the same
// database. That outcome is not the queued task's: the task has not started, so
// it stays pending for its driver to run, and the next dispatch is refused
// rather than admitted over queued work.
func TestConflictCheckKeepsQueuedTaskPendingUnderAnEarlierRunsOutcome(t *testing.T) {
	for name, report := range retainedTerminalReports {
		t.Run(name, func(t *testing.T) {
			queued := &storage.Task{
				ID:             15,
				ApplyID:        151,
				TaskIdentifier: "task-queued",
				Database:       "testdb",
				DatabaseType:   storage.DatabaseTypeMySQL,
				TableName:      "users",
				State:          state.Task.Pending,
			}
			client := newNoActiveChangeClient("testdb", []*storage.Task{queued})
			client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: &storage.Apply{
				ID: 151, ApplyIdentifier: "apply-queued", Database: "testdb",
				DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Pending,
			}}
			client.spiritEngine = &fakeControlEngine{progressResult: report}

			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
			require.Error(t, err, "queued work must refuse a new apply")
			assert.Contains(t, err.Error(), "schema change already in progress")
			assert.Equal(t, state.Task.Pending, queued.State, "the queued task must stay pending so its driver runs it")
			assert.Empty(t, queued.ErrorMessage)
			assert.Nil(t, queued.CompletedAt)
		})
	}
}

// Even under a lease this process last held, a task that is not in flight has
// no engine work a terminal report could be the outcome of. Pending, stopped,
// and retryable tasks remain untouched rather than being settled from whichever
// outcome the engine retained.
func TestConflictCheckLeavesTaskNotInFlightUnderOwnProcessTerminalReport(t *testing.T) {
	testCases := map[string]struct {
		taskState string
		reports   map[string]*engine.ProgressResult
	}{
		"pending":          {taskState: state.Task.Pending, reports: retainedTerminalReports},
		"failed_retryable": {taskState: state.Task.FailedRetryable, reports: retainedTerminalReports},
		"stopped": {taskState: state.Task.Stopped, reports: map[string]*engine.ProgressResult{
			"stopped": {State: engine.StateStopped, Message: "Stopped"},
		}},
	}
	for stateName, testCase := range testCases {
		for reportName, report := range testCase.reports {
			t.Run(stateName+"/"+reportName, func(t *testing.T) {
				task := &storage.Task{
					ID:             16,
					ApplyID:        161,
					TaskIdentifier: "task-not-in-flight",
					Database:       "testdb",
					DatabaseType:   storage.DatabaseTypeMySQL,
					TableName:      "users",
					State:          testCase.taskState,
				}
				client := newNoActiveChangeClient("testdb", []*storage.Task{task})
				client.storage.(*exactProgressStorage).applies = &mockApplyStore{
					apply: staleLeaseApply(161, storage.LeaseOwnerProcess()+"/driver-0"),
				}
				client.spiritEngine = &fakeControlEngine{progressResult: report}
				plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

				blocking, _ := client.findBlockingTask(t.Context(), []*storage.Task{task}, plan, "", "", 0, newConflictScanMemo())
				require.True(t, blocking.blocks(), "a task that is not in flight must keep blocking")
				assert.Equal(t, "task-not-in-flight", blocking.taskIdentifier)
				assert.Equal(t, testCase.taskState, task.State, "the task must be left in its own state")
				assert.Nil(t, task.CompletedAt)
			})
		}
	}
}

// An in-flight task whose apply records no lease holder cannot be tied to this
// process: the lease was released, or the work runs under an operation lease the
// apply row does not carry, possibly on another process. A terminal report from
// this process's engine memory therefore does not settle the task; it keeps
// blocking for the driver that owns it.
func TestConflictCheckRefusesUnattributedTerminalReport(t *testing.T) {
	for name, report := range retainedTerminalReports {
		t.Run(name, func(t *testing.T) {
			running := &storage.Task{
				ID:             17,
				ApplyID:        171,
				TaskIdentifier: "task-unattributed",
				Database:       "testdb",
				DatabaseType:   storage.DatabaseTypeMySQL,
				TableName:      "users",
				State:          state.Task.Running,
			}
			client := newNoActiveChangeClient("testdb", []*storage.Task{running})
			client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: staleLeaseApply(171, "")}
			client.spiritEngine = &fakeControlEngine{progressResult: report}
			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

			blocking, _ := client.findBlockingTask(t.Context(), []*storage.Task{running}, plan, "", "", 0, newConflictScanMemo())
			require.True(t, blocking.blocks(), "an unattributed terminal report must not settle the task")
			assert.Equal(t, "task-unattributed", blocking.taskIdentifier)
			assert.Equal(t, state.Task.Running, running.State, "the task must be left for its driver")
			assert.Nil(t, running.CompletedAt)
		})
	}
}

// The conflict check re-probes a blocking task on each of its retry attempts. A
// refusal to settle it from engine memory is one decision, so it is logged and
// counted once per scan under its own reason, not once per attempt and not
// under the foreign reason: an apply with no lease holder and one held by
// another pod point at different causes, and a counter that multiplied by the
// retry count would make any alert on it read ten times hot. The log and the
// counter are asserted separately because either could regress alone.
func TestConflictCheckLogsEachOwnershipRefusalOncePerScan(t *testing.T) {
	reader := newTernMetricsReader(t)
	running := &storage.Task{
		ID: 18, ApplyID: 181, TaskIdentifier: "task-unattributed", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, TableName: "users", State: state.Task.Running,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{running})
	client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: staleLeaseApply(181, "")}
	client.spiritEngine = &fakeControlEngine{progressResult: &engine.ProgressResult{State: engine.StateCompleted, Message: "Complete"}}
	var records []capturedLog
	client.logger = slog.New(captureHandler{records: &records})
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

	require.Error(t, err, "the unattributed task keeps blocking through every attempt")
	var unattributed, foreign int
	for _, rec := range records {
		if rec.level != slog.LevelWarn {
			continue
		}
		switch {
		case strings.Contains(rec.msg, "the apply records no lease holder"):
			unattributed++
		case strings.Contains(rec.msg, "last lease belongs to another process"):
			foreign++
		}
	}
	assert.Equal(t, 1, unattributed, "one refusal is reported once per scan, not once per retry attempt")
	assert.Equal(t, 0, foreign, "an apply with no lease holder is reported under its own reason, not as a foreign lease")

	points := collectCounterPoints(t, reader, "schemabot.conflict_check.ownership_blocks_total")
	require.Len(t, points, 1, "one refusal is counted under one reason")
	assert.Equal(t, int64(1), points[0].Value, "the counter records the refusal once per scan, not once per retry attempt")
	assert.Equal(t, "unattributed_terminal_report", counterAttr(t, points[0], "reason"))
	assert.Equal(t, "testdb", counterAttr(t, points[0], "database"))
	assert.Equal(t, storage.DatabaseTypeMySQL, counterAttr(t, points[0], "database_type"))
	assert.Equal(t, state.Task.Running, running.State, "the task is left for its driver")
}

// Every reason the conflict check can refuse to settle a task from engine
// memory is counted once per scan under its own reason label. The label is
// what an operator groups the counter by, so each reason is pinned by name
// against the scenario that produces it: an apply with no lease holder and no
// active report, a report from this process that names a different table, and
// a terminal report from a lease held by another process.
func TestConflictCheckCountsEachOwnershipRefusalReasonOncePerScan(t *testing.T) {
	thisProcess := storage.LeaseOwnerProcess() + "/driver-0"
	tests := []struct {
		name       string
		leaseOwner string
		report     *engine.ProgressResult
		reason     string
	}{
		{
			name:       "no lease holder and no active report",
			leaseOwner: "",
			report:     &engine.ProgressResult{State: engine.StatePending, Message: "No active schema change"},
			reason:     "unattributed_no_active_report",
		},
		{
			name:       "report from this process names another table",
			leaseOwner: thisProcess,
			report:     &engine.ProgressResult{State: engine.StateCompleted, Message: "Complete", Tables: []engine.TableProgress{{Table: "orders"}}},
			reason:     "terminal_report_other_table",
		},
		{
			name:       "terminal report under a lease held by another process",
			leaseOwner: "other-pod/12345/driver-0",
			report:     &engine.ProgressResult{State: engine.StateCompleted, Message: "Complete"},
			reason:     "foreign_terminal_report",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reader := newTernMetricsReader(t)
			running := &storage.Task{
				ID: 19, ApplyID: 191, TaskIdentifier: "task-refused", Database: "testdb",
				DatabaseType: storage.DatabaseTypeMySQL, TableName: "users", State: state.Task.Running,
			}
			client := newNoActiveChangeClient("testdb", []*storage.Task{running})
			client.storage.(*exactProgressStorage).applies = &mockApplyStore{apply: staleLeaseApply(191, tc.leaseOwner)}
			client.spiritEngine = &fakeControlEngine{progressResult: tc.report}
			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

			require.Error(t, err, "the refused task keeps blocking through every attempt")
			points := collectCounterPoints(t, reader, "schemabot.conflict_check.ownership_blocks_total")
			require.Len(t, points, 1, "one refusal is counted under one reason")
			assert.Equal(t, int64(1), points[0].Value, "the counter records the refusal once per scan, not once per retry attempt")
			assert.Equal(t, tc.reason, counterAttr(t, points[0], "reason"))
			assert.Equal(t, state.Task.Running, running.State, "the task is left for its driver")
		})
	}
}

// Crash recovery survives ownership gating: when the stale lease belongs to a
// process that crashed (a restarted process has a new pid, so even the same pod
// counts as another process) and the engine has no active work, the abandoned
// in-flight task is still failed so it stops blocking the database.
func TestConflictCheckFailsAbandonedTaskWithStaleForeignLease(t *testing.T) {
	running := &storage.Task{
		ID:             14,
		ApplyID:        141,
		TaskIdentifier: "task-crashed-owner",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "events",
		State:          state.Task.Running,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{running})
	stor := client.storage.(*exactProgressStorage)
	stor.applies = &mockApplyStore{apply: &storage.Apply{
		ID: 141, ApplyIdentifier: "apply-crashed", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Running,
		LeaseOwner: "crashed-host/4242/driver-0", LeaseToken: "token-crashed",
		UpdatedAt: time.Now().Add(-2 * storage.ApplyLeaseStaleAfter),
	}}

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
	require.NoError(t, err, "an abandoned task under a crashed process's stale lease must be failed and unblock")
	assert.Equal(t, state.Task.Failed, running.State)
	assert.Contains(t, running.ErrorMessage, "server may have crashed")
	assert.NotNil(t, running.CompletedAt)
}

// operationDrivenTask builds a running task owned by operation 151 of apply
// 151, the shape a multi-operation drive leaves: the drive heartbeats only its
// operation row, so the parent apply's lease reads stale while still naming
// parentOwner, and the engine probe has no active schema change to report.
func operationDrivenTask(parentOwner string, operation storage.ApplyOperationStore) (*storage.Task, *LocalClient) {
	operationID := int64(151)
	running := &storage.Task{
		ID: 15, ApplyID: 151, ApplyOperationID: &operationID, TaskIdentifier: "task-operation-driven",
		Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL, TableName: "events", State: state.Task.Running,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{running})
	stor := client.storage.(*exactProgressStorage)
	stor.applies = &mockApplyStore{apply: staleLeaseApply(151, parentOwner)}
	stor.applyOperations = operation
	return running, client
}

// A multi-operation drive is copying `events` under a fresh lease on its own
// operation row, while the parent apply's lease has gone stale and still names
// an owner — this process's or another's. The engine probe reports no active
// schema change, which would read as abandoned work if the parent's lease
// decided alone. The operation's lease proves a live drive owns the task, so
// the dispatch is refused, the task is left running for that drive, and the
// refusal is counted once per scan under its own reason.
func TestConflictCheckLeavesTaskOfALiveOperationDrive(t *testing.T) {
	parentOwners := map[string]string{
		"parent last leased by this process":    storage.LeaseOwnerProcess() + "/driver-0",
		"parent last leased by another process": "other-host/4242/driver-0",
	}
	for name, parentOwner := range parentOwners {
		t.Run(name, func(t *testing.T) {
			reader := newTernMetricsReader(t)
			running, client := operationDrivenTask(parentOwner, &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
				151: {ID: 151, ApplyID: 151, LeaseOwner: "drive-host/77/driver-3", LeaseToken: "token-live", UpdatedAt: time.Now()},
			}})
			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

			require.Error(t, err, "a task under a live operation drive must refuse the dispatch")
			assert.Contains(t, err.Error(), "schema change already in progress")
			assert.Equal(t, state.Task.Running, running.State, "the task is left running for its drive")
			assert.Empty(t, running.ErrorMessage)
			assert.Nil(t, running.CompletedAt)

			points := collectCounterPoints(t, reader, "schemabot.conflict_check.ownership_blocks_total")
			require.Len(t, points, 1, "one refusal is counted under one reason")
			assert.Equal(t, int64(1), points[0].Value, "the counter records the refusal once per scan, not once per retry attempt")
			assert.Equal(t, "fresh_operation_lease", counterAttr(t, points[0], "reason"))
		})
	}
}

// When the lease of the operation that owns an in-flight task cannot be read,
// a live drive cannot be ruled out, so the idle engine report is not trusted:
// the dispatch is refused and the task is left untouched rather than failed.
func TestConflictCheckKeepsTaskWhenItsOperationLeaseIsUnreadable(t *testing.T) {
	operationStores := map[string]storage.ApplyOperationStore{
		"operation read fails":         &erroringApplyOperationStore{err: errors.New("storage down")},
		"operation store not wired up": nil,
		"operation row does not exist": &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{}},
		"operation belongs to another apply": &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
			151: {ID: 151, ApplyID: 999},
		}},
	}
	for name, operations := range operationStores {
		t.Run(name, func(t *testing.T) {
			reader := newTernMetricsReader(t)
			running, client := operationDrivenTask(storage.LeaseOwnerProcess()+"/driver-0", operations)
			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

			require.Error(t, err, "an unreadable operation lease must keep the task blocking")
			assert.Contains(t, err.Error(), "schema change already in progress")
			assert.Equal(t, state.Task.Running, running.State, "the task must not be failed on an unproven lease")
			assert.Empty(t, running.ErrorMessage)
			assert.Nil(t, running.CompletedAt)

			points := collectCounterPoints(t, reader, "schemabot.conflict_check.ownership_blocks_total")
			require.Len(t, points, 1, "one refusal is counted under one reason")
			assert.Equal(t, int64(1), points[0].Value, "the counter records the refusal once per scan, not once per retry attempt")
			assert.Equal(t, "operation_lease_unreadable", counterAttr(t, points[0], "reason"))
		})
	}
}

// A claim that lands after the lease read but before settlement keeps the task
// authoritative to its new drive. The storage write guard rejects settlement,
// so dispatch remains blocked and the in-memory task is restored.
func TestConflictCheckKeepsTaskWhenOperationIsClaimedDuringSettlement(t *testing.T) {
	running, client := operationDrivenTask(storage.LeaseOwnerProcess()+"/driver-0", &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		151: {ID: 151, ApplyID: 151, LeaseOwner: "crashed-host/4242/driver-3", UpdatedAt: time.Now().Add(-2 * storage.ApplyLeaseStaleAfter)},
	}})
	store := client.storage.(*exactProgressStorage).tasks.(*exactProgressTaskStore)
	store.updateErr = func(ctx context.Context, _ *storage.Task) error {
		guard, ok := storage.OperationLeaseAbsenceFromContext(ctx)
		require.True(t, ok, "settlement must carry the atomic operation lease guard")
		assert.Equal(t, storage.OperationLeaseAbsence{ApplyID: 151, OperationID: 151}, guard)
		return storage.ErrOperationLeaseActive
	}
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Running, running.State)
	assert.Empty(t, running.ErrorMessage)
	assert.Nil(t, running.CompletedAt)
}

// erroringApplyOperationStore fails every operation load, standing in for
// storage that is unavailable while the conflict check runs.
type erroringApplyOperationStore struct {
	storage.ApplyOperationStore
	err error
}

func (s *erroringApplyOperationStore) Get(context.Context, int64) (*storage.ApplyOperation, error) {
	return nil, s.err
}

// missingApplyOperationStore answers every operation load the way the SQL
// store answers a row that does not exist: no operation and no error.
type missingApplyOperationStore struct{ storage.ApplyOperationStore }

func (missingApplyOperationStore) Get(context.Context, int64) (*storage.ApplyOperation, error) {
	return nil, nil
}

// A task that names an operation whose row does not exist cannot have its
// lease read, so a live drive cannot be ruled out. The dispatch is refused and
// the task is left untouched, exactly as when the read itself fails.
func TestConflictCheckKeepsTaskWhenItsOperationRowIsMissing(t *testing.T) {
	running, client := operationDrivenTask(storage.LeaseOwnerProcess()+"/driver-0", missingApplyOperationStore{})
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

	require.Error(t, err, "a task whose operation row is missing must keep blocking")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Running, running.State)
	assert.Empty(t, running.ErrorMessage)
	assert.Nil(t, running.CompletedAt)
}

// refuseGuardedTaskWrites makes the client's task store reject every write
// that carries an operation lease absence guard, the storage answer when a
// drive claims the operation between the conflict check's lease read and its
// settlement write. Unguarded writes still succeed, so a settlement that
// dropped the guard would land.
func refuseGuardedTaskWrites(client *LocalClient) {
	store := client.storage.(*exactProgressStorage).tasks.(*exactProgressTaskStore)
	store.updateErr = func(ctx context.Context, _ *storage.Task) error {
		if _, ok := storage.OperationLeaseAbsenceFromContext(ctx); !ok {
			return nil
		}
		return storage.ErrOperationLeaseActive
	}
}

// orphanUnderStaleOperation builds a pending task of a failed apply whose
// operation is served by operations. The parent apply carries no lease, so
// the orphan sweep reaches the operation's lease and, past it, the write.
func orphanUnderStaleOperation(operations storage.ApplyOperationStore) (*storage.Task, *LocalClient) {
	operationID := int64(62)
	pending := &storage.Task{
		ID: 62, ApplyID: 62, ApplyOperationID: &operationID, TaskIdentifier: "task-orphan-op",
		Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL, TableName: "users", State: state.Task.Pending,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{pending})
	stor := client.storage.(*exactProgressStorage)
	stor.applies = &mockApplyStore{apply: &storage.Apply{
		ID: 62, ApplyIdentifier: "apply-terminal", Database: "testdb",
		DatabaseType: storage.DatabaseTypeMySQL, State: state.Apply.Failed,
	}}
	stor.applyOperations = operations
	return pending, client
}

// The orphan sweep settles a task only under the operation lease guard, so a
// drive that claims the operation between the lease read and the write keeps
// the task: the refused write leaves it pending and still blocking.
func TestConflictCheckOrphanSettlementCarriesOperationLeaseGuard(t *testing.T) {
	pending, client := orphanUnderStaleOperation(&mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		62: {ID: 62, ApplyID: 62, LeaseOwner: "crashed-host/1/driver-0", UpdatedAt: time.Now().Add(-2 * storage.ApplyLeaseStaleAfter)},
	}})
	refuseGuardedTaskWrites(client)
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

	require.Error(t, err, "a refused guarded settlement keeps the task blocking")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Pending, pending.State)
	assert.Empty(t, pending.ErrorMessage)
	assert.Nil(t, pending.CompletedAt)
}

// An orphan candidate whose operation lease cannot be read keeps blocking: the
// sweep cannot prove no drive holds the operation, so it does not settle.
func TestConflictCheckKeepsOrphanWhenItsOperationLeaseIsUnreadable(t *testing.T) {
	pending, client := orphanUnderStaleOperation(&erroringApplyOperationStore{err: errors.New("storage down")})
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

	require.Error(t, err, "an unreadable operation lease must keep the orphan candidate blocking")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Pending, pending.State)
	assert.Empty(t, pending.ErrorMessage)
	assert.Nil(t, pending.CompletedAt)
}

// This process's own terminal engine report settles a task only under the
// operation lease guard. A claim that lands first refuses the write, and the
// task is left running and unchanged, with no completion stamp behind.
func TestConflictCheckTerminalSettlementCarriesOperationLeaseGuard(t *testing.T) {
	running, client := operationDrivenTask(storage.LeaseOwnerProcess()+"/driver-0", &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		151: {ID: 151, ApplyID: 151, LeaseOwner: "crashed-host/1/driver-3", UpdatedAt: time.Now().Add(-2 * storage.ApplyLeaseStaleAfter)},
	}})
	client.spiritEngine = &fakeControlEngine{progressResult: &engine.ProgressResult{State: engine.StateCompleted, Message: "Complete"}}
	refuseGuardedTaskWrites(client)
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

	require.Error(t, err, "a refused guarded settlement keeps the task blocking")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.Running, running.State)
	assert.Empty(t, running.ErrorMessage)
	assert.Nil(t, running.CompletedAt, "a refused settlement leaves no completion stamp behind")
}

// A task whose operation's drive has died is abandoned: the operation's lease
// and the parent's have both gone stale, and the engine has no active schema
// change. The task is failed so it stops blocking the database, exactly as when
// the task records no operation at all.
func TestConflictCheckFailsAbandonedTaskUnderAStaleOperationLease(t *testing.T) {
	running, client := operationDrivenTask("crashed-host/4242/driver-0", &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		151: {ID: 151, ApplyID: 151, LeaseOwner: "crashed-host/4242/driver-3", LeaseToken: "token-crashed",
			UpdatedAt: time.Now().Add(-2 * storage.ApplyLeaseStaleAfter)},
	}})
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)

	require.NoError(t, err, "an abandoned task under stale operation and apply leases must be failed and unblock")
	assert.Equal(t, state.Task.Failed, running.State)
	assert.Contains(t, running.ErrorMessage, "server may have crashed")
	assert.NotNil(t, running.CompletedAt)
}

// Once an abandoned in-flight task has been failed, it no longer blocks the
// database, so a new apply is admitted.
func TestConflictCheckAdmitsApplyAfterFailingAbandonedTask(t *testing.T) {
	running := &storage.Task{
		ID:             4,
		TaskIdentifier: "task-running",
		Database:       "testdb",
		DatabaseType:   storage.DatabaseTypeMySQL,
		TableName:      "events",
		State:          state.Task.Running,
	}
	client := newNoActiveChangeClient("testdb", []*storage.Task{running})
	client.storage.(*exactProgressStorage).applies = &mockApplyStore{
		apply: staleLeaseApply(1, storage.LeaseOwnerProcess()+"/driver-0"),
	}

	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}
	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "", "", 0)
	require.NoError(t, err, "new apply should proceed once the abandoned task is failed")
	assert.Equal(t, state.Task.Failed, running.State)
}

// The refusal an apply gets when another holds the database is the whole of what
// an operator sees when their apply dies on arrival, so it has to name what is
// being changed, the apply to act on, and what frees the database. A stopped
// apply holds the database by design, so a refusal naming only the task leaves
// an operator with an identifier they cannot act on and no indication that a
// decision is owed.
func TestBlockingTaskDescribesTheApplyAndItsResolution(t *testing.T) {
	for _, tc := range []struct {
		name     string
		blocking blockingTask
		want     []string
	}{
		{
			name: "a stopped apply holds its database until an operator decides its fate",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.Stopped},
			},
			want: []string{"table xfers", "task-holding", "stopped", "started or cancelled"},
		},
		{
			name: "a running apply releases its database on its own, unless it parks for cutover",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.Running},
			},
			want: []string{
				"table xfers", "task-holding", "running",
				"releases the database when it finishes", "unless it parks for cutover",
			},
		},
		{
			name: "a post-copy phase is still the running family",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.CatchingUp},
			},
			want: []string{"releases the database when it finishes"},
		},
		{
			name: "a sharded change names the shard, since only that shard is held",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
				shard:          "-40",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.Running},
			},
			want: []string{"table xfers shard -40", "task-holding"},
		},
		{
			name: "a multi-table atomic change records no table, so the task names it",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.Running},
			},
			want: []string{"task task-holding is held by a schema change"},
		},
		{
			name: "a sharded multi-table change still names the shard it holds",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				shard:          "-40",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.Running},
			},
			want: []string{"shard -40 (task task-holding)"},
		},
		{
			name: "a retryable failure rests holding its database, so a decision is owed",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.FailedRetryable},
			},
			want: []string{"table xfers", "task-holding", "failed_retryable", "retried or cancelled"},
		},
		{
			name: "an apply parked at the cutover barrier holds its database until its cutover runs",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.WaitingForCutover},
			},
			want: []string{"table xfers", "task-holding", "waiting_for_cutover", "until its cutover runs or it is cancelled"},
		},
		{
			name: "an apply in its revert window rests holding its database, so a decision is owed",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.RevertWindow},
			},
			want: []string{
				"table xfers", "task-holding", "revert_window",
				"reverted or skip-reverted",
			},
		},
		{
			name: "a revert already under way finishes on its own",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.Reverting},
			},
			want: []string{"reverting", "releases the database when the revert finishes"},
		},
		{
			name: "finalizing skip-revert finishes on its own too",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.SkippingRevert},
			},
			want: []string{"skipping_revert", "releases the database when the revert finishes"},
		},
		{
			name: "an apply that could not be loaded still reports what it blocks on",
			blocking: blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
			},
			want: []string{"table xfers", "task-holding", "could not be loaded"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			described := tc.blocking.describe()
			for _, want := range tc.want {
				assert.Contains(t, described, want)
			}
		})
	}
}

// The refusal is a composed sentence an operator reads out of a CLI error, so
// its shape is part of what is being delivered: the table leads, the task
// identifier stays attached as the CLI handle, the apply and its state follow,
// and the resolution hangs off a semicolon. Pinning both branches exactly
// catches an edit that reorders the parts, drops the parenthesised handle, or
// loses the separator — all of which every substring assertion still passes.
func TestBlockingTaskComposesTheWholeRefusal(t *testing.T) {
	held := blockingTask{
		taskIdentifier: "task-holding",
		table:          "xfers",
		shard:          "-40",
		apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.Stopped},
	}
	assert.Equal(t,
		"table xfers shard -40 (task task-holding) is held by a schema change (stopped). "+
			"It holds the database until it is started or cancelled",
		held.describe())

	unloadable := blockingTask{
		taskIdentifier: "task-holding",
		table:          "xfers",
	}
	assert.Equal(t,
		"table xfers (task task-holding) is held by a schema change that could not be loaded",
		unloadable.describe())
}

// The engine's apply identifier resolves only inside the engine: an operator who
// pastes it into the control-plane CLI is refused. The refusal names the pull
// request that owns the holding change instead, which is a handle on both sides.
func TestBlockingTaskNamesTheHolderNotTheEngineIdentifier(t *testing.T) {
	byPR := blockingTask{
		taskIdentifier: "task-holding",
		table:          "xfers",
		apply: &storage.Apply{
			ApplyIdentifier: "apply-holding",
			State:           state.Apply.Stopped,
			Repository:      "acme/payments",
			PullRequest:     4821,
			Caller:          "webhook:acme/payments#4821",
		},
	}
	described := byPR.describe()
	assert.Contains(t, described, "is held by a schema change (stopped) on acme/payments#4821")
	assert.NotContains(t, described, "apply-holding",
		"the engine's identifier does not resolve on the control plane, so it must not be offered as the handle")

	// A change with no pull request is named by whoever started it.
	byCaller := blockingTask{
		taskIdentifier: "task-holding",
		table:          "xfers",
		apply: &storage.Apply{
			ApplyIdentifier: "apply-holding",
			State:           state.Apply.Running,
			Caller:          "cli:dana@laptop",
		},
	}
	assert.Contains(t, byCaller.describe(), "is held by a schema change (running) started by cli:dana@laptop")

	// Provenance the dispatch never recorded leaves the work and the state to
	// describe the conflict on their own.
	anonymous := blockingTask{
		taskIdentifier: "task-holding",
		table:          "xfers",
		apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.Stopped},
	}
	assert.Contains(t, anonymous.describe(), "is held by a schema change (stopped). It holds")
}

// A state whose next move is not certain gets no resolution line rather than a
// guess, so an operator is never pointed at an action the apply will not honour.
func TestBlockingTaskOffersNoResolutionForAnUncertainState(t *testing.T) {
	blocking := blockingTask{
		taskIdentifier: "task-holding",
		apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: state.Apply.CuttingOver},
	}

	assert.Empty(t, state.Hold(blocking.apply.State), "cutting over has no operator action to offer")
	assert.Contains(t, blocking.describe(), state.Apply.CuttingOver, "the state is still named")
}

// The structured conflict is what a caller renders instead of the engine's own
// error text, so it must carry every fact that refusal turns on. The holding
// apply's engine identifier travels with them as a correlation key: a caller
// that dispatched this work recorded that identifier against its own apply, and
// resolving it is how the refusal names a handle an operator can use instead of
// one the control-plane CLI refuses. The engine's own prose still names none.
func TestBlockingTaskConflictCarriesTheFactsAndTheCorrelationKey(t *testing.T) {
	blocking := blockingTask{
		taskIdentifier: "task-holding",
		table:          "xfers",
		shard:          "-40",
		apply: &storage.Apply{
			ApplyIdentifier: "apply-holding",
			State:           "STATE_STOPPED",
			Repository:      "acme/payments",
			PullRequest:     4821,
			Caller:          "webhook:acme/payments#4821",
		},
	}

	conflict := blocking.conflict()
	require.NotNil(t, conflict)
	assert.Equal(t, "xfers", conflict.Table)
	assert.Equal(t, "-40", conflict.Shard)
	assert.Equal(t, state.Apply.Stopped, conflict.BlockingState,
		"the proto-formatted state is normalized so a caller can key on it directly")
	assert.Equal(t, "acme/payments", conflict.Repository)
	assert.Equal(t, int32(4821), conflict.PullRequest)
	assert.Equal(t, "webhook:acme/payments#4821", conflict.Caller)
	assert.Equal(t, "apply-holding", conflict.HolderExternalId,
		"the caller needs the engine's identifier to find its own record of this work")
	assert.NotContains(t, blocking.describe(), "apply-holding",
		"the engine's identifier is a lookup key, never something the engine renders")

	// Nothing to report when no task blocks.
	assert.Nil(t, blockingTask{}.conflict())

	// A task whose apply could not be loaded still blocks — the check fails
	// closed — but nothing about the holder is proven, so there is nothing to
	// render beyond the sanitized error the caller already has.
	assert.Nil(t, blockingTask{taskIdentifier: "task-holding", table: "xfers"}.conflict())
}

// Every other resting state clears by starting, retrying, or cutting over — or
// by cancelling. The revert window is the exception: the change has already cut
// over, so stop and cancel are permanently rejected there, and offering cancel
// would point an operator at a command the control path refuses.
func TestBlockingTaskOffersNoCancelInsideTheRevertWindow(t *testing.T) {
	for _, applyState := range []string{
		state.Apply.RevertWindow, state.Apply.Reverting, state.Apply.SkippingRevert,
	} {
		t.Run(applyState, func(t *testing.T) {
			blocking := blockingTask{
				taskIdentifier: "task-holding",
				table:          "xfers",
				apply:          &storage.Apply{ApplyIdentifier: "apply-holding", State: applyState},
			}

			assert.NotEmpty(t, state.Hold(applyState), "the revert phase names what clears the database")
			assert.NotContains(t, blocking.describe(), "cancel",
				"cancel is rejected once a change has cut over, so the refusal must not offer it")
		})
	}
}

// restingStoppedTask builds a stopped task and the stopped apply that owns it —
// a copy left resting on the target, with its checkpoint intact and no driver
// on its way. The task carries the environment and operation linkage a real
// dispatch stamps, so a release can attribute its work to a dispatch for the
// same environment and target.
func restingStoppedTask() (*storage.Task, *storage.Apply) {
	operationID := int64(11)
	task := &storage.Task{
		ID:               1,
		ApplyID:          1,
		TaskIdentifier:   "task-stopped",
		Database:         "testdb",
		DatabaseType:     storage.DatabaseTypeMySQL,
		Namespace:        "testdb",
		TableName:        "users",
		Environment:      "production",
		ApplyOperationID: &operationID,
		State:            state.Task.Stopped,
	}
	apply := &storage.Apply{
		ID:              1,
		ApplyIdentifier: "apply-holding-testdb",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		State:           state.Apply.Stopped,
	}
	return task, apply
}

// restingTaskPlan is the plan a dispatch meeting the resting task's own target
// carries: same database, same type, and the target the task's operation row
// records.
func restingTaskPlan() *storage.Plan {
	return &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL, Target: "target-a"}
}

// restingTaskClient builds a client whose only task is the given resting one,
// with the control requests the store should report against its apply. The
// operation store carries the task's operation row naming its target, so
// attribution reads resolve the way they do against a real dispatch's rows.
func restingTaskClient(task *storage.Task, apply *storage.Apply, controlRequests storage.ControlRequestStore) *LocalClient {
	return &LocalClient{
		config: LocalConfig{Database: "testdb", Type: storage.DatabaseTypeMySQL},
		storage: &exactProgressStorage{
			applies:         &mockApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            &mockApplyLogStore{},
			controlRequests: controlRequests,
			applyOperations: &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
				11: {ID: 11, ApplyID: apply.ID, Target: "target-a"},
			}},
		},
		spiritEngine: &fakeControlEngine{
			progressResult: &engine.ProgressResult{State: engine.StateRunning, Message: "Copying rows"},
		},
		logger: slog.Default(),
	}
}

// storageWithoutControlRequests is a storage that has no control request store
// at all, the way a partially-wired storage implementation reports one.
type storageWithoutControlRequests struct {
	*exactProgressStorage
}

func (s *storageWithoutControlRequests) ControlRequests() storage.ControlRequestStore { return nil }

// unreadableControlRequestStore fails every pending-request read, standing in
// for a storage outage while the conflict check is deciding.
type unreadableControlRequestStore struct {
	storage.ControlRequestStore
}

func (s *unreadableControlRequestStore) GetPending(context.Context, int64, storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	return nil, errors.New("control request read failed")
}

// A stopped apply's task rests on the target with its checkpoint intact, and no
// driver claims it until a person asks. It therefore stops holding the database
// at the moment of the stop, so an unrelated apply proceeds instead of being
// refused for as long as the stopped copy sits there. The resting task itself is
// left exactly as it was, so starting it later still resumes from its
// checkpoint.
func TestConflictCheckReleasesRestingStoppedTask(t *testing.T) {
	stopped, holdingApply := restingStoppedTask()
	client := restingTaskClient(stopped, holdingApply, nil)
	plan := restingTaskPlan()

	blocking, released := client.findBlockingTask(t.Context(), []*storage.Task{stopped}, plan, "production", "", 0, newConflictScanMemo())
	assert.False(t, blocking.blocks(), "a resting stopped task no longer holds the database")

	require.Len(t, released, 1, "the released holder is named so the dispatch can record a takeover of its copy")
	assert.Equal(t, "apply-holding-testdb", released[0].applyIdentifier)
	assert.Equal(t, int64(1), released[0].applyID)
	assert.Equal(t, "users", released[0].table, "the table decides whether the dispatch meets the resting copy")
	assert.Equal(t, "testdb", released[0].namespace)

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "production", "", 0)
	require.NoError(t, err, "a new apply proceeds past a resting stopped task")

	assert.Equal(t, state.Task.Stopped, stopped.State, "the resting task stays resumable")
	assert.Empty(t, stopped.ErrorMessage, "releasing the hold must not write a failure onto the task")
	assert.Nil(t, stopped.CompletedAt)
}

// A database name is shared by namesakes: this deployment's staging and
// production databases both file task rows under it. A dispatch for one
// environment still proceeds past the other environment's resting copy — the
// hold is released either way — but it takes over none of that work, because
// the superseded marker permanently refuses start on the holder and must never
// land on a namesake's apply.
func TestConflictCheckDoesNotHandOverANamesakeEnvironmentsWork(t *testing.T) {
	stopped, holdingApply := restingStoppedTask()
	client := restingTaskClient(stopped, holdingApply, nil)
	plan := restingTaskPlan()

	blocking, released := client.findBlockingTask(t.Context(), []*storage.Task{stopped}, plan, "staging", "", 0, newConflictScanMemo())

	assert.False(t, blocking.blocks(), "a namesake's resting task does not hold this dispatch's database")
	assert.Empty(t, released, "a namesake environment's work is not this dispatch's to take over")
	assert.Equal(t, state.Task.Stopped, stopped.State, "the namesake's task is left exactly as it was")
}

// Environment and database type alone do not settle whose work a task row is —
// two targets can share both along with the database name — so the holder's
// target is resolved through its operation row. A dispatch for a different
// target proceeds, but marks nothing.
func TestConflictCheckDoesNotHandOverAnotherTargetsWork(t *testing.T) {
	stopped, holdingApply := restingStoppedTask()
	client := restingTaskClient(stopped, holdingApply, nil)
	plan := restingTaskPlan()
	plan.Target = "target-b"

	blocking, released := client.findBlockingTask(t.Context(), []*storage.Task{stopped}, plan, "production", "", 0, newConflictScanMemo())

	assert.False(t, blocking.blocks(), "another target's resting task does not hold this dispatch's database")
	assert.Empty(t, released, "another target's work is not this dispatch's to take over")
}

// When the read that would attribute a released holder's work to a target
// fails, the dispatch still proceeds — the hold is provably released — but the
// takeover is not recorded: an unattributable holder must not be permanently
// refused on a guess, and its marker stays available to the dispatch that can
// prove the work is its own.
func TestConflictCheckDoesNotHandOverUnattributableWork(t *testing.T) {
	stopped, holdingApply := restingStoppedTask()
	client := restingTaskClient(stopped, holdingApply, nil)
	client.storage.(*exactProgressStorage).applyOperations = &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{}}
	plan := restingTaskPlan()

	blocking, released := client.findBlockingTask(t.Context(), []*storage.Task{stopped}, plan, "production", "", 0, newConflictScanMemo())

	assert.False(t, blocking.blocks(), "the release does not depend on attribution, only the takeover does")
	assert.Empty(t, released, "work that cannot be attributed to this dispatch is not taken over")
}

// countingControlRequestStore counts pending-request reads so a test can pin
// how many times a conflict check consults the control requests.
type countingControlRequestStore struct {
	*testControlRequestStore
	pendingReads int
}

func (s *countingControlRequestStore) GetPending(ctx context.Context, applyID int64, operation storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	s.pendingReads++
	return s.testControlRequestStore.GetPending(ctx, applyID, operation)
}

// The conflict check retries to absorb engine staleness, but the resting
// decision is storage-only and cannot change within the check, so it is
// decided once: the apply's control requests are read a single time no matter
// how many attempts the check makes before refusing the dispatch.
func TestConflictCheckDecidesTheRestingHoldOnce(t *testing.T) {
	stopped, holdingApply := restingStoppedTask()
	requests := &countingControlRequestStore{testControlRequestStore: &testControlRequestStore{
		requests: []*storage.ApplyControlRequest{{
			ID:        1,
			ApplyID:   holdingApply.ID,
			Operation: storage.ControlOperationStart,
			Status:    storage.ControlRequestPending,
		}},
	}}
	client := restingTaskClient(stopped, holdingApply, requests)
	plan := restingTaskPlan()

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "production", "", 0)

	require.Error(t, err, "a pending start keeps the database held through every attempt")
	assert.Equal(t, 1, requests.pendingReads,
		"the resting decision is made once per check, not once per retry attempt")
}

// An operator command that a driver has not delivered yet means a driver is
// still on its way to the stopped apply: a start resumes its copy and a cancel
// reclaims it. Either way the database stays held until the command lands, and
// the refusal names the apply an operator acts on rather than the task alone.
func TestConflictCheckKeepsRestingTaskAwaitingAnOperatorCommand(t *testing.T) {
	for _, operation := range []storage.ControlOperation{storage.ControlOperationStart, storage.ControlOperationCancel} {
		t.Run(string(operation), func(t *testing.T) {
			stopped, holdingApply := restingStoppedTask()
			client := restingTaskClient(stopped, holdingApply, &testControlRequestStore{
				requests: []*storage.ApplyControlRequest{{
					ID:        1,
					ApplyID:   holdingApply.ID,
					Operation: operation,
					Status:    storage.ControlRequestPending,
				}},
			})
			plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

			blocking, _ := client.findBlockingTask(t.Context(), []*storage.Task{stopped}, plan, "", "", 0, newConflictScanMemo())

			require.True(t, blocking.blocks(), "a %s a driver has not delivered keeps the database held", operation)
			assert.Equal(t, "task-stopped", blocking.taskIdentifier)
			assert.Equal(t, "users", blocking.table, "the refusal names the table being changed")
			assert.Equal(t, "apply-holding-testdb", blocking.applyIdentifier(),
				"the refusal names the apply an operator acts on, not only the task")
			assert.Equal(t, state.Apply.Stopped, blocking.applyStateName())
			assert.Contains(t, blocking.describe(), "table users",
				"the table an operator recognizes leads the refusal")
		})
	}
}

// A stopped apply whose lease is still fresh is being settled by a live driver
// right now, so its task keeps holding the database until that driver is done
// with it.
func TestConflictCheckKeepsRestingTaskUnderAFreshLease(t *testing.T) {
	stopped, holdingApply := restingStoppedTask()
	holdingApply.LeaseOwner = "driver-settling-the-stop"
	holdingApply.UpdatedAt = time.Now()
	client := restingTaskClient(stopped, holdingApply, nil)
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	blocking, _ := client.findBlockingTask(t.Context(), []*storage.Task{stopped}, plan, "", "", 0, newConflictScanMemo())

	require.True(t, blocking.blocks(), "a live driver's stopped apply keeps holding the database")
	assert.Equal(t, "apply-holding-testdb", blocking.applyIdentifier())
}

// Releasing the hold requires proving no driver is coming. When the apply's
// control requests cannot be read that proof is unavailable, so the task keeps
// blocking rather than admitting a new apply on an unverified assumption.
func TestConflictCheckKeepsRestingTaskWhenControlRequestsAreUnreadable(t *testing.T) {
	stopped, holdingApply := restingStoppedTask()
	client := restingTaskClient(stopped, holdingApply, &unreadableControlRequestStore{})
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	blocking, _ := client.findBlockingTask(t.Context(), []*storage.Task{stopped}, plan, "", "", 0, newConflictScanMemo())

	require.True(t, blocking.blocks(), "an unreadable control request keeps the database held")
	assert.Equal(t, "apply-holding-testdb", blocking.applyIdentifier())
}

// A storage with no control request store cannot say whether a command is
// waiting for a driver, and an unanswerable question is not a "no". The task
// keeps blocking rather than being released on a check that never ran.
func TestConflictCheckKeepsRestingTaskWhenControlRequestsAreUnconfigured(t *testing.T) {
	stopped, holdingApply := restingStoppedTask()
	client := restingTaskClient(stopped, holdingApply, nil)
	client.storage = &storageWithoutControlRequests{exactProgressStorage: client.storage.(*exactProgressStorage)}
	plan := &storage.Plan{Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL}

	require.NotPanics(t, func() {
		blocking, _ := client.findBlockingTask(t.Context(), []*storage.Task{stopped}, plan, "", "", 0, newConflictScanMemo())
		require.True(t, blocking.blocks(), "an unconfigured control request store keeps the database held")
		assert.Equal(t, "apply-holding-testdb", blocking.applyIdentifier())
	})
}

// strandedRetryableTask is the shape a stop leaves behind when it settles the
// apply row but its task writes are refused: the apply says stopped, the task
// still carries the engine failure that paused it, and no driver will ever
// claim the task again because a terminal apply is never claimable.
func strandedRetryableTask() (*storage.Task, *storage.Apply) {
	task, apply := restingStoppedTask()
	task.TaskIdentifier = "task-stranded"
	task.State = state.Task.FailedRetryable
	task.ErrorMessage = "error writing checkpoint: too many connections"
	return task, apply
}

// A task waiting for a driver under a stopped apply is stranded: the stop
// decided the outcome, but the task row never moved, so start cannot resume it
// and the takeover path cannot release it. Settling it into the state the stop
// meant to write puts it back on both paths at once — the copy on the target
// stays resumable, and the dispatch that meets it takes it over instead of
// being refused by it for as long as the row sits there.
func TestConflictCheckSettlesStrandedTaskIntoTheStopItMissed(t *testing.T) {
	stranded, holdingApply := strandedRetryableTask()
	client := restingTaskClient(stranded, holdingApply, nil)
	plan := restingTaskPlan()

	blocking, released := client.findBlockingTask(t.Context(), []*storage.Task{stranded}, plan, "production", "", 0, newConflictScanMemo())
	assert.False(t, blocking.blocks(), "a stranded task settled into the stop no longer holds the database")

	require.Len(t, released, 1, "the settled holder is named so the dispatch can record a takeover of its copy")
	assert.Equal(t, "apply-holding-testdb", released[0].applyIdentifier)
	assert.Equal(t, "users", released[0].table)

	assert.Equal(t, state.Task.Stopped, stranded.State, "the stranded task settles to the stop's own resting state")
	assert.Equal(t, "error writing checkpoint: too many connections", stranded.ErrorMessage,
		"the engine failure that paused the copy is why it stopped where it did, so it is preserved")
	assert.Nil(t, stranded.CompletedAt, "a resumable task has not completed")

	_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "production", "", 0)
	require.NoError(t, err, "a new apply proceeds past a settled stranded task")
}

// An apply that ended for good decided against its remaining work, so a task
// still waiting for a driver under it is cancelled rather than left resumable:
// there is no outcome left for a start to resume toward.
func TestConflictCheckCancelsStrandedTaskOfAnEndedApply(t *testing.T) {
	for _, applyState := range []string{
		state.Apply.Completed,
		state.Apply.Failed,
		state.Apply.Cancelled,
	} {
		t.Run(applyState, func(t *testing.T) {
			stranded, holdingApply := strandedRetryableTask()
			holdingApply.State = applyState
			client := restingTaskClient(stranded, holdingApply, nil)
			plan := restingTaskPlan()

			_, _, err := client.checkActiveTaskConflict(t.Context(), plan, "production", "", 0)
			require.NoError(t, err, "a stranded task of an ended apply must not refuse a new apply")
			assert.Equal(t, state.Task.Cancelled, stranded.State)
			assert.Contains(t, stranded.ErrorMessage, "orphaned")
			assert.NotNil(t, stranded.CompletedAt)
		})
	}
}

// A retryable task under a still-claimable apply is work a driver will pick up
// unprompted. The settlement must not touch it: cancelling or stopping live
// work would race the driver that is about to retry it.
func TestConflictCheckLeavesRetryableTaskOfAClaimableApply(t *testing.T) {
	stranded, holdingApply := strandedRetryableTask()
	holdingApply.State = state.Apply.Running
	client := restingTaskClient(stranded, holdingApply, nil)

	blocking, released := client.findBlockingTask(t.Context(), []*storage.Task{stranded}, restingTaskPlan(), "production", "", 0, newConflictScanMemo())

	require.True(t, blocking.blocks(), "a retryable task of a claimable apply still holds the database")
	assert.Empty(t, released)
	assert.Equal(t, state.Task.FailedRetryable, stranded.State, "the task is left for its driver to retry")
}

// The settlement only stops the task blocking once it is durably written.
// Reporting it settled on a refused write would admit a new apply while storage
// still records the stranded task as active work — the same divergence that
// stranded it in the first place.
func TestConflictCheckKeepsStrandedTaskWhenSettlementWriteFails(t *testing.T) {
	stranded, holdingApply := strandedRetryableTask()
	client := restingTaskClient(stranded, holdingApply, nil)
	stor := client.storage.(*exactProgressStorage)
	stor.tasks = &updateFailingTaskStore{
		exactProgressTaskStore: stor.tasks.(*exactProgressTaskStore),
		updateErr:              errors.New("storage down"),
	}

	_, _, err := client.checkActiveTaskConflict(t.Context(), restingTaskPlan(), "production", "", 0)
	require.Error(t, err, "the stranded task must keep blocking when its settlement cannot be written")
	assert.Contains(t, err.Error(), "schema change already in progress")
	assert.Equal(t, state.Task.FailedRetryable, stranded.State, "the task is restored for a clean retry")
	assert.Equal(t, "error writing checkpoint: too many connections", stranded.ErrorMessage)
	assert.Nil(t, stranded.CompletedAt)
}
