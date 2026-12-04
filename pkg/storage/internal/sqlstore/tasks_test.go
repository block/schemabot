//go:build integration

package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/testutil"
)

// An operation lease scopes a task update to the task's own operation and is
// enforced on the operation's token, taking precedence over a current parent
// apply lease. A stale operation token must fail closed and leave the task row
// untouched.
func TestTaskStore_OperationLeaseGuardsUpdate(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testdb", "mysql")
	apply := createTestApply(t, store, lock, "apply_task_oplease", 1)

	// Parent apply holds a current lease throughout; a successful update proves
	// the operation token is enforced, not the apply token.
	_, err := testDB.ExecContext(ctx, `
		UPDATE applies
		SET lease_owner = ?, lease_token = ?, lease_acquired_at = NOW()
		WHERE id = ?
	`, "current-driver", "apply-token", apply.ID)
	require.NoError(t, err)

	opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-a", Target: "payments",
	})
	require.NoError(t, err)
	stampOperationLease(t, opID, "driver", "op-token")

	now := time.Now()
	taskID, err := store.Tasks().Create(ctx, &storage.Task{
		TaskIdentifier:   "task_oplease_users",
		ApplyID:          apply.ID,
		ApplyOperationID: &opID,
		PlanID:           apply.PlanID,
		Database:         apply.Database,
		DatabaseType:     apply.DatabaseType,
		Engine:           storage.EngineSpirit,
		Environment:      apply.Environment,
		State:            state.Task.Pending,
		TableName:        "users",
		DDL:              "ALTER TABLE `users` ADD COLUMN email VARCHAR(255)",
		DDLAction:        "ALTER",
		Options:          []byte("{}"),
		CreatedAt:        now,
		UpdatedAt:        now,
	})
	require.NoError(t, err)

	task, err := store.Tasks().Get(ctx, "task_oplease_users")
	require.NoError(t, err)
	require.NotNil(t, task)
	task.ID = taskID

	opCtx := func(token string) context.Context {
		return storage.WithOperationLease(ctx, storage.OperationLease{
			ApplyID: apply.ID, OperationID: opID, Owner: "driver", Token: token,
		})
	}

	task.State = state.Task.Completed
	require.ErrorIs(t, store.Tasks().Update(opCtx("stale-op-token"), task), storage.ErrApplyLeaseLost)
	reloaded, err := store.Tasks().Get(ctx, "task_oplease_users")
	require.NoError(t, err)
	assert.Equal(t, state.Task.Pending, reloaded.State)

	require.NoError(t, store.Tasks().Update(opCtx("op-token"), task))
	reloaded, err = store.Tasks().Get(ctx, "task_oplease_users")
	require.NoError(t, err)
	assert.Equal(t, state.Task.Completed, reloaded.State)

	// Operation lease takes precedence: a stale operation token fails closed even
	// when a current apply lease is also on the context.
	task.State = state.Task.Failed
	bothCtx := storage.WithApplyLease(opCtx("stale-op-token"), storage.ApplyLease{
		ApplyID: apply.ID, Owner: "current-driver", Token: "apply-token",
	})
	require.ErrorIs(t, store.Tasks().Update(bothCtx, task), storage.ErrApplyLeaseLost)
	reloaded, err = store.Tasks().Get(ctx, "task_oplease_users")
	require.NoError(t, err)
	assert.Equal(t, state.Task.Completed, reloaded.State)
}

// An operation lease absence guard is the conflict check's settlement write: it
// holds no lease of its own and lands only while no drive holds the task's
// operation. A heartbeated operation lease refuses the write and leaves the row
// untouched; once the lease has aged past the reclaim window the write lands.
func TestTaskStore_OperationLeaseAbsenceGuardsUpdate(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testdb", "mysql")
	apply := createTestApply(t, store, lock, "apply_task_opabsence", 1)

	opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-a", Target: "payments",
	})
	require.NoError(t, err)
	stampOperationLease(t, opID, "driver", "op-token")

	now := time.Now()
	taskID, err := store.Tasks().Create(ctx, &storage.Task{
		TaskIdentifier:   "task_opabsence_users",
		ApplyID:          apply.ID,
		ApplyOperationID: &opID,
		PlanID:           apply.PlanID,
		Database:         apply.Database,
		DatabaseType:     apply.DatabaseType,
		Engine:           storage.EngineSpirit,
		Environment:      apply.Environment,
		State:            state.Task.Running,
		TableName:        "users",
		DDL:              "ALTER TABLE `users` ADD COLUMN email VARCHAR(255)",
		DDLAction:        "ALTER",
		Options:          []byte("{}"),
		CreatedAt:        now,
		UpdatedAt:        now,
	})
	require.NoError(t, err)

	task, err := store.Tasks().Get(ctx, "task_opabsence_users")
	require.NoError(t, err)
	require.NotNil(t, task)
	task.ID = taskID
	guarded := storage.WithOperationLeaseAbsent(ctx, storage.OperationLeaseAbsence{ApplyID: apply.ID, OperationID: opID})

	task.State = state.Task.Failed
	require.ErrorIs(t, store.Tasks().Update(guarded, task), storage.ErrOperationLeaseActive,
		"a drive heartbeating the operation keeps the task")
	reloaded, err := store.Tasks().Get(ctx, "task_opabsence_users")
	require.NoError(t, err)
	assert.Equal(t, state.Task.Running, reloaded.State)

	_, err = testDB.ExecContext(ctx,
		`UPDATE apply_operations SET updated_at = DATE_SUB(NOW(), INTERVAL ? SECOND) WHERE id = ?`,
		int64((storage.ApplyLeaseStaleAfter + time.Minute).Seconds()), opID)
	require.NoError(t, err)

	require.NoError(t, store.Tasks().Update(guarded, task), "a stale operation lease no longer holds the task")
	reloaded, err = store.Tasks().Get(ctx, "task_opabsence_users")
	require.NoError(t, err)
	assert.Equal(t, state.Task.Failed, reloaded.State)
}

// CountByApplyID reports every task row an apply owns — unsharded drive rows
// and shard-tagged rows alike, with no operation-key filtering — and never
// another apply's rows. It is the predicate a drive uses to distinguish a
// genuinely task-less apply (safe to complete as a no-op) from one whose rows
// a filtered loader did not return (must fail closed).
func TestTaskStore_CountByApplyID(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testdb", "mysql")
	applyWithTasks := createTestApply(t, store, lock, "apply_count_tasks", 1)
	tasklessLock := createTestLock(t, store, "otherdb", "mysql")
	applyTaskless := createTestApply(t, store, tasklessLock, "apply_count_taskless", 2)

	opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: applyWithTasks.ID, Deployment: "region-a", Target: "payments",
	})
	require.NoError(t, err)

	createTask := func(identifier, table, shard string) {
		now := time.Now()
		_, err := store.Tasks().Create(ctx, &storage.Task{
			TaskIdentifier:   identifier,
			ApplyID:          applyWithTasks.ID,
			ApplyOperationID: &opID,
			PlanID:           applyWithTasks.PlanID,
			Database:         applyWithTasks.Database,
			DatabaseType:     applyWithTasks.DatabaseType,
			Engine:           storage.EngineSpirit,
			Environment:      applyWithTasks.Environment,
			State:            state.Task.Pending,
			TableName:        table,
			Shard:            shard,
			DDL:              "ALTER TABLE `" + table + "` ADD COLUMN `email` varchar(255)",
			DDLAction:        "ALTER",
			CreatedAt:        now,
			UpdatedAt:        now,
		})
		require.NoError(t, err)
	}

	createTask("task_count_users", "users", "")
	createTask("task_count_users_-80", "users", "-80")
	createTask("task_count_users_80-", "users", "80-")

	count, err := store.Tasks().CountByApplyID(ctx, applyWithTasks.ID)
	require.NoError(t, err)
	assert.Equal(t, int64(3), count, "every row counts, shard-tagged or not")

	count, err = store.Tasks().CountByApplyID(ctx, applyTaskless.ID)
	require.NoError(t, err)
	assert.Equal(t, int64(0), count, "an apply with no rows counts zero, never a sibling apply's rows")
}

// TestTaskStore_GetByApplyOperationID verifies that tasks can be loaded for a
// single apply_operation (one deployment) independently of its sibling
// deployments under the same apply. This is the read primitive an operator
// driver uses to drive only the deployment it has claimed.
func TestTaskStore_GetByApplyOperationID(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testdb", "mysql")
	apply := createTestApply(t, store, lock, "apply_tasks_by_op", 1)

	opA, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-a", Target: "payments",
	})
	require.NoError(t, err)
	opB, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-b", Target: "payments",
	})
	require.NoError(t, err)
	opEmpty, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-c", Target: "payments",
	})
	require.NoError(t, err)

	createTask := func(identifier, table string, operationID int64) {
		now := time.Now()
		_, err := store.Tasks().Create(ctx, &storage.Task{
			TaskIdentifier:   identifier,
			ApplyID:          apply.ID,
			ApplyOperationID: &operationID,
			PlanID:           apply.PlanID,
			Database:         apply.Database,
			DatabaseType:     apply.DatabaseType,
			Engine:           storage.EngineSpirit,
			Environment:      apply.Environment,
			State:            state.Task.Pending,
			TableName:        table,
			DDL:              "ALTER TABLE " + table + " ADD COLUMN email VARCHAR(255)",
			DDLAction:        "ALTER",
			CreatedAt:        now,
			UpdatedAt:        now,
		})
		require.NoError(t, err)
	}

	createTask("task_a_users", "users", opA)
	createTask("task_a_orders", "orders", opA)
	createTask("task_b_users", "users", opB)

	// region-a's operation returns only its two tasks, never region-b's, in
	// creation order — the plan's statement order, which the sequential drive
	// executes as-is. created_at is second-precision, so both tasks usually
	// share a timestamp; the id tiebreaker keeps the order deterministic.
	tasksA, err := store.Tasks().GetByApplyOperationID(ctx, opA)
	require.NoError(t, err)
	require.Len(t, tasksA, 2)
	assert.Equal(t, "task_a_users", tasksA[0].TaskIdentifier)
	assert.Equal(t, "task_a_orders", tasksA[1].TaskIdentifier)
	for _, task := range tasksA {
		require.NotNil(t, task.ApplyOperationID)
		assert.Equal(t, opA, *task.ApplyOperationID)
	}

	// region-b's operation returns only its single task.
	tasksB, err := store.Tasks().GetByApplyOperationID(ctx, opB)
	require.NoError(t, err)
	require.Len(t, tasksB, 1)
	assert.Equal(t, "task_b_users", tasksB[0].TaskIdentifier)
	require.NotNil(t, tasksB[0].ApplyOperationID)
	assert.Equal(t, opB, *tasksB[0].ApplyOperationID)

	// A real operation row that owns zero tasks returns a non-nil empty slice —
	// never nil and never a fallback to the parent apply's tasks.
	tasksEmpty, err := store.Tasks().GetByApplyOperationID(ctx, opEmpty)
	require.NoError(t, err)
	require.NotNil(t, tasksEmpty)
	assert.Empty(t, tasksEmpty)
}

// A task is the per-(table, shard) execution record for a sharded engine: the
// shard and its cutover attempts round-trip through create/get, two shards of
// one table coexist under a single operation, cutover_attempts is updatable, and
// the shard is fixed at creation (Update never rewrites it).
func TestTaskStore_PerShardTaskRoundTrip(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "resolute", "vitess")
	apply := createTestApply(t, store, lock, "apply_shard_tasks", 1)
	opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-a", Target: "resolute",
	})
	require.NoError(t, err)

	now := time.Now()
	createShardTask := func(identifier, shard string, cutoverAttempts int) {
		_, err := store.Tasks().Create(ctx, &storage.Task{
			TaskIdentifier:   identifier,
			ApplyID:          apply.ID,
			ApplyOperationID: &opID,
			PlanID:           apply.PlanID,
			Database:         apply.Database,
			DatabaseType:     apply.DatabaseType,
			Engine:           storage.EngineStrata,
			Environment:      apply.Environment,
			State:            state.Task.Running,
			Namespace:        "resolute",
			TableName:        "users",
			Shard:            shard,
			CutoverAttempts:  cutoverAttempts,
			DDL:              "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
			DDLAction:        "ALTER",
			CreatedAt:        now,
			UpdatedAt:        now,
		})
		require.NoError(t, err)
	}

	createShardTask("task_users_-80", "-80", 1)
	createShardTask("task_users_80-", "80-", 0)

	// Round-trip: shard and cutover_attempts persist on the per-shard row.
	got, err := store.Tasks().Get(ctx, "task_users_-80")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "resolute", got.Namespace)
	assert.Equal(t, "users", got.TableName)
	assert.Equal(t, "-80", got.Shard)
	assert.Equal(t, 1, got.CutoverAttempts)

	// Both shards of the same table coexist under one operation. With no sharded
	// operation key, GetByApplyOperationID treats them as reflected progress rows
	// and keeps them out of the drive pipeline on reload.
	tasks, err := store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	require.Len(t, tasks, 2)
	perTable, err := store.Tasks().GetByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	assert.Empty(t, perTable, "per-shard rows must not leak into the per-table loader")
	shardAttempts := map[string]int{}
	for _, task := range tasks {
		assert.Equal(t, "users", task.TableName)
		shardAttempts[task.Shard] = task.CutoverAttempts
	}
	assert.Equal(t, map[string]int{"-80": 1, "80-": 0}, shardAttempts)

	// cutover_attempts is updatable (incremented across cutover retries); the
	// shard is set at creation and Update must not rewrite it.
	got.CutoverAttempts = 2
	got.Shard = "ignored-on-update"
	require.NoError(t, store.Tasks().Update(ctx, got))
	reloaded, err := store.Tasks().Get(ctx, "task_users_-80")
	require.NoError(t, err)
	assert.Equal(t, 2, reloaded.CutoverAttempts, "cutover_attempts is updatable")
	assert.Equal(t, "-80", reloaded.Shard, "shard is fixed at creation, not changed by Update")
}

// A table paused by the engine's throttler stores the pause flag and its
// display reason on the task row, so readers (PR comment, CLI) render the
// pause from storage without polling the engine. Both fields are written by
// the drive's progress sync every tick: they set while the pause is active and
// clear on the first unpaced tick.
func TestTaskStore_ThrottleRoundTrip(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testapp", "mysql")
	apply := createTestApply(t, store, lock, "apply_throttle", 1)

	now := time.Now()
	_, err := store.Tasks().Create(ctx, &storage.Task{
		TaskIdentifier: "task_throttle",
		ApplyID:        apply.ID,
		PlanID:         apply.PlanID,
		Database:       apply.Database,
		DatabaseType:   apply.DatabaseType,
		Engine:         storage.EngineSpirit,
		Environment:    apply.Environment,
		State:          state.Task.Running,
		Namespace:      "testapp",
		TableName:      "users",
		DDL:            "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
		DDLAction:      "ALTER",
		Throttled:      true,
		ThrottleReason: "replica-lag 12s > 10s",
		ExecutionMode:  "blocked",
		ModeReason:     "requires privileges unavailable to the engine",
		CreatedAt:      now,
		UpdatedAt:      now,
	})
	require.NoError(t, err)

	got, err := store.Tasks().Get(ctx, "task_throttle")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.True(t, got.Throttled)
	assert.Equal(t, "replica-lag 12s > 10s", got.ThrottleReason)
	assert.Equal(t, "blocked", got.ExecutionMode)
	assert.Equal(t, "requires privileges unavailable to the engine", got.ModeReason)

	got.Throttled = false
	got.ThrottleReason = ""
	require.NoError(t, store.Tasks().Update(ctx, got))
	cleared, err := store.Tasks().Get(ctx, "task_throttle")
	require.NoError(t, err)
	assert.False(t, cleared.Throttled, "the pause clears when the throttler releases")
	assert.Empty(t, cleared.ThrottleReason)
	assert.Equal(t, "blocked", cleared.ExecutionMode, "the admitting verdict survives an update that touched other columns")
	assert.Equal(t, "requires privileges unavailable to the engine", cleared.ModeReason)
}

// An engine's ETA and throttle reason are display values it may report past
// what their columns hold, as a copy over a sparse primary key can. The
// progress write fits them to the columns instead of being refused, so the row
// keeps updating, and the caller's task carries the values the row holds.
// A value storage refuses outright comes back as storage.ErrValueRejected, so
// the drive can tell it apart from a write a retry would land.
func TestTaskStore_UpdateBoundsEngineReportedValuesAndReportsRejectedValues(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testapp", "mysql")
	apply := createTestApply(t, store, lock, "apply_eta", 1)
	now := time.Now()
	_, err := store.Tasks().Create(ctx, &storage.Task{
		TaskIdentifier: "task_eta",
		ApplyID:        apply.ID,
		PlanID:         apply.PlanID,
		Database:       apply.Database,
		DatabaseType:   apply.DatabaseType,
		Engine:         storage.EngineSpirit,
		Environment:    apply.Environment,
		State:          state.Task.Running,
		Namespace:      "testapp",
		TableName:      "users",
		DDL:            "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)",
		DDLAction:      "ALTER",
		ETASeconds:     -1,
		ThrottleReason: strings.Repeat("x", 300),
		CreatedAt:      now,
		UpdatedAt:      now,
	})
	require.NoError(t, err)

	task, err := store.Tasks().Get(ctx, "task_eta")
	require.NoError(t, err)
	require.NotNil(t, task)
	assert.Zero(t, task.ETASeconds, "a negative estimate is stored as no estimate")
	assert.Equal(t, strings.Repeat("x", 254)+"…", task.ThrottleReason, "the insert fits the reason to its column")
	task.ETASeconds = math.MaxInt32 + 1_000_000
	task.ThrottleReason = strings.Repeat("é", 300)
	task.RowsCopied = 42
	require.NoError(t, store.Tasks().Update(ctx, task), "engine values past their columns do not refuse the progress write")

	stored, err := store.Tasks().Get(ctx, "task_eta")
	require.NoError(t, err)
	assert.Equal(t, math.MaxInt32, stored.ETASeconds)
	assert.Equal(t, strings.Repeat("é", 254)+"…", stored.ThrottleReason, "the reason is cut on a character boundary")
	assert.Equal(t, int64(42), stored.RowsCopied, "the rest of the progress lands with it")
	assert.Equal(t, stored.ETASeconds, task.ETASeconds, "the caller's task holds what the row holds")
	assert.Equal(t, stored.ThrottleReason, task.ThrottleReason)

	stored.ETASeconds = -5
	require.NoError(t, store.Tasks().Update(ctx, stored))
	reread, err := store.Tasks().Get(ctx, "task_eta")
	require.NoError(t, err)
	assert.Zero(t, reread.ETASeconds, "a negative estimate is stored as no estimate")

	reread.ExecutionMode = strings.Repeat("x", 60)
	err = store.Tasks().Update(ctx, reread)
	require.ErrorIs(t, err, storage.ErrValueRejected, "a value the column cannot hold is reported as rejected")
}

// A sharded work operation's operation key identifies which shard task is real
// drive input. Other shard rows remain progress detail and must not be replayed
// as extra table changes if the operation is resumed.
func TestTaskStore_GetByApplyOperationIDIncludesMatchingShardedWorkTask(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "resolute", storage.DatabaseTypeStrata)
	apply := createTestApply(t, store, lock, "apply_sharded_work_tasks", 1)
	opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID:       apply.ID,
		Deployment:    "region-a",
		OperationKey:  "commerce/-80/users",
		OperationKind: storage.ApplyOperationKindWork,
		Target:        "resolute",
	})
	require.NoError(t, err)

	now := time.Now()
	createShardTask := func(identifier, shard string) {
		_, err := store.Tasks().Create(ctx, &storage.Task{
			TaskIdentifier:   identifier,
			ApplyID:          apply.ID,
			ApplyOperationID: &opID,
			PlanID:           apply.PlanID,
			Database:         apply.Database,
			DatabaseType:     apply.DatabaseType,
			Engine:           storage.EngineStrata,
			Environment:      apply.Environment,
			State:            state.Task.Pending,
			Namespace:        "commerce",
			TableName:        "users",
			Shard:            shard,
			DDL:              "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
			DDLAction:        "ALTER",
			CreatedAt:        now,
			UpdatedAt:        now,
		})
		require.NoError(t, err)
	}
	createShardTask("task_users_-80", "-80")
	createShardTask("task_users_80-", "80-")

	tasks, err := store.Tasks().GetByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	assert.Equal(t, "task_users_-80", tasks[0].TaskIdentifier)
	assert.Equal(t, "-80", tasks[0].Shard)
}

// GetByApplyID is the whole-apply drive loader — an operator claiming a queued
// apply loads every task it must drive through it. A shard-tagged row loads
// only when it is the drive task of a sharded work operation (the operation's
// shard key names the row's namespace/shard/table); unsharded per-table rows
// always load; reflected per-shard progress rows — shard rows whose operation's
// key does not match — stay out of the drive pipeline.
// GetByApplyID returns tasks in creation order — the plan's statement order,
// which the apply-level sequential drive executes as-is. All rows of one plan
// are stamped with a shared timestamp and created_at has second precision, so
// every row ties on the sort key; only the id tiebreaker keeps the order
// deterministic. The row count is large enough that a tie-broken filesort
// would otherwise return rows in arbitrary order.
func TestTaskStore_GetByApplyIDReturnsTasksInCreationOrder(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testdb", "mysql")
	apply := createTestApply(t, store, lock, "apply_tasks_creation_order", 1)

	op, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-a", Target: "payments",
	})
	require.NoError(t, err)

	const taskCount = 20
	now := time.Now()
	for i := range taskCount {
		table := fmt.Sprintf("table_%02d", i)
		_, err := store.Tasks().Create(ctx, &storage.Task{
			TaskIdentifier:   fmt.Sprintf("task_order_%02d", i),
			ApplyID:          apply.ID,
			ApplyOperationID: &op,
			PlanID:           apply.PlanID,
			Database:         apply.Database,
			DatabaseType:     apply.DatabaseType,
			Engine:           storage.EngineSpirit,
			Environment:      apply.Environment,
			State:            state.Task.Pending,
			TableName:        table,
			DDL:              "ALTER TABLE " + table + " ADD COLUMN email VARCHAR(255)",
			DDLAction:        "ALTER",
			CreatedAt:        now,
			UpdatedAt:        now,
		})
		require.NoError(t, err)
	}

	tasks, err := store.Tasks().GetByApplyID(ctx, apply.ID)
	require.NoError(t, err)
	require.Len(t, tasks, taskCount)
	for i, task := range tasks {
		assert.Equalf(t, fmt.Sprintf("task_order_%02d", i), task.TaskIdentifier,
			"task at position %d is out of creation order", i)
	}
}

// GetByApplyID orders tasks as storage.CompareTasksInPlanOrder does: by
// creation time first and by id only within a creation time. A task created
// later is returned after one created earlier even when its id is smaller, so
// code that re-sorts tasks with the comparator reads them as the drive runs
// them.
func TestTaskStore_GetByApplyIDOrdersAsCompareTasksInPlanOrder(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testdb", "mysql")
	apply := createTestApply(t, store, lock, "apply_tasks_plan_order", 1)

	later := time.Now().Truncate(time.Second)
	earlier := later.Add(-time.Hour)
	for i, createdAt := range []time.Time{later, earlier, earlier, later} {
		table := fmt.Sprintf("table_%d", i)
		_, err := store.Tasks().Create(ctx, &storage.Task{
			TaskIdentifier: fmt.Sprintf("task_plan_order_%d", i),
			ApplyID:        apply.ID,
			PlanID:         apply.PlanID,
			Database:       apply.Database,
			DatabaseType:   apply.DatabaseType,
			Engine:         storage.EngineSpirit,
			Environment:    apply.Environment,
			State:          state.Task.Pending,
			TableName:      table,
			DDL:            "ALTER TABLE " + table + " ADD COLUMN email VARCHAR(255)",
			DDLAction:      "ALTER",
			CreatedAt:      createdAt,
			UpdatedAt:      createdAt,
		})
		require.NoError(t, err)
	}

	tasks, err := store.Tasks().GetByApplyID(ctx, apply.ID)
	require.NoError(t, err)
	require.Len(t, tasks, 4)
	identifiers := make([]string, 0, len(tasks))
	for _, task := range tasks {
		identifiers = append(identifiers, task.TaskIdentifier)
	}
	assert.Equal(t, []string{"task_plan_order_1", "task_plan_order_2", "task_plan_order_0", "task_plan_order_3"}, identifiers,
		"creation time orders first, and id breaks a tie")
	assert.True(t, slices.IsSortedFunc(tasks, storage.CompareTasksInPlanOrder), "the store and the comparator agree")
}

func TestTaskStore_GetByApplyIDIncludesShardScopedDriveTasks(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "resolute", storage.DatabaseTypeStrata)
	apply := createTestApply(t, store, lock, "apply_shard_drive_tasks", 1)

	// A sharded work operation: its shard-tagged row for the keyed shard is the
	// drive task; a sibling shard's row under the same operation is not.
	shardedOpID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID:       apply.ID,
		Deployment:    "region-a",
		OperationKey:  "commerce/-80/users",
		OperationKind: storage.ApplyOperationKindWork,
		Target:        "resolute",
	})
	require.NoError(t, err)

	// An unsharded operation: its per-table row drives; a shard-tagged row under
	// it is reflected per-shard progress, not drive work.
	unshardedOpID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID:    apply.ID,
		Deployment: "region-b",
		Target:     "resolute",
	})
	require.NoError(t, err)

	// A work operation of a different apply with the same key. tasks has no
	// foreign-key constraint on apply_operation_id, so a row mis-associated
	// with another apply's operation must still be excluded from drive work.
	otherLock := createTestLock(t, store, "resolute_other", storage.DatabaseTypeStrata)
	otherApply := createTestApply(t, store, otherLock, "apply_other_shard_drive", 1)
	foreignOpID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID:       otherApply.ID,
		Deployment:    "region-a",
		OperationKey:  "commerce/-80/users",
		OperationKind: storage.ApplyOperationKindWork,
		Target:        "resolute_other",
	})
	require.NoError(t, err)

	now := time.Now()
	createTask := func(identifier string, opID int64, table, shard string) {
		_, err := store.Tasks().Create(ctx, &storage.Task{
			TaskIdentifier:   identifier,
			ApplyID:          apply.ID,
			ApplyOperationID: &opID,
			PlanID:           apply.PlanID,
			Database:         apply.Database,
			DatabaseType:     apply.DatabaseType,
			Engine:           storage.EngineStrata,
			Environment:      apply.Environment,
			State:            state.Task.Pending,
			Namespace:        "commerce",
			TableName:        table,
			Shard:            shard,
			DDL:              "ALTER TABLE `" + table + "` ADD COLUMN `email` varchar(255)",
			DDLAction:        "ALTER",
			CreatedAt:        now,
			UpdatedAt:        now,
		})
		require.NoError(t, err)
	}
	createTask("task_users_-80_drive", shardedOpID, "users", "-80")
	createTask("task_users_80-_reflected", shardedOpID, "users", "80-")
	createTask("task_orders_drive", unshardedOpID, "orders", "")
	createTask("task_orders_-80_reflected", unshardedOpID, "orders", "-80")
	createTask("task_users_-80_foreign_op", foreignOpID, "users", "-80")

	tasks, err := store.Tasks().GetByApplyID(ctx, apply.ID)
	require.NoError(t, err)
	identifiers := make([]string, 0, len(tasks))
	for _, task := range tasks {
		identifiers = append(identifiers, task.TaskIdentifier)
	}
	assert.ElementsMatch(t, []string{"task_users_-80_drive", "task_orders_drive"}, identifiers)
}

// An unsharded engine (MySQL/Spirit) uses the empty-string shard sentinel, which
// preserves today's one-task-per-table behavior.
func TestTaskStore_UnshardedTaskHasEmptyShard(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testdb", "mysql")
	apply := createTestApply(t, store, lock, "apply_unsharded", 1)

	now := time.Now()
	_, err := store.Tasks().Create(ctx, &storage.Task{
		TaskIdentifier: "task_unsharded_users",
		ApplyID:        apply.ID,
		PlanID:         apply.PlanID,
		Database:       apply.Database,
		DatabaseType:   apply.DatabaseType,
		Engine:         storage.EngineSpirit,
		Environment:    apply.Environment,
		State:          state.Task.Pending,
		TableName:      "users",
		DDL:            "ALTER TABLE `users` ADD COLUMN email VARCHAR(255)",
		DDLAction:      "ALTER",
		CreatedAt:      now,
		UpdatedAt:      now,
	})
	require.NoError(t, err)

	got, err := store.Tasks().Get(ctx, "task_unsharded_users")
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, "", got.Shard, "unsharded tasks default to the empty-string shard")
	assert.Equal(t, 0, got.CutoverAttempts)
}

// UpsertShardProgress is the operator's lease-held write-through for reflected
// per-shard progress (e.g. PlanetScale shards from SHOW VITESS_MIGRATIONS). The
// single lease-holding operator inserts a new per-shard task and updates it in
// place on later passes (no duplicate row); a caller without the operation lease
// is refused, and a displaced operator that lost the lease fails closed without
// writing — on both the insert and update paths.
func TestTaskStore_UpsertShardProgress(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "resolute", "vitess")
	apply := createTestApply(t, store, lock, "apply_upsert_shard", 1)
	opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-a", Target: "resolute",
	})
	require.NoError(t, err)
	stampOperationLease(t, opID, "driver", "op-token")

	opCtx := func(token string) context.Context {
		return storage.WithOperationLease(ctx, storage.OperationLease{
			ApplyID: apply.ID, OperationID: opID, Owner: "driver", Token: token,
		})
	}

	now := time.Now()
	shardTask := func(shard string) *storage.Task {
		return &storage.Task{
			TaskIdentifier:   "task-" + shard,
			ApplyID:          apply.ID,
			ApplyOperationID: &opID,
			PlanID:           apply.PlanID,
			Database:         apply.Database,
			DatabaseType:     apply.DatabaseType,
			Engine:           storage.EnginePlanetScale,
			Environment:      apply.Environment,
			State:            state.Task.Running,
			Namespace:        "resolute",
			TableName:        "users",
			Shard:            shard,
			DDL:              "ALTER TABLE `users` ADD COLUMN `email` varchar(255)",
			DDLAction:        "ALTER",
			RowsCopied:       100000,
			RowsTotal:        500000,
			ProgressPercent:  20,
			CreatedAt:        now,
			UpdatedAt:        now,
		}
	}

	// Without any drive lease on the context the write is refused outright.
	require.ErrorContains(t, store.Tasks().UpsertShardProgress(ctx, shardTask("-80")),
		"requires an operation or apply lease")

	// A displaced operator (stale token) fails closed on the insert path: nothing written.
	require.ErrorIs(t, store.Tasks().UpsertShardProgress(opCtx("stale"), shardTask("-80")), storage.ErrApplyLeaseLost)
	got, err := store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	assert.Empty(t, got, "a lost lease must not insert a shard task")

	// The lease holder inserts the shard row.
	require.NoError(t, store.Tasks().UpsertShardProgress(opCtx("op-token"), shardTask("-80")))
	got, err = store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "-80", got[0].Shard)
	assert.Equal(t, 20, got[0].ProgressPercent)

	// Re-upserting the same shard with advanced progress updates in place — no duplicate row.
	advanced := shardTask("-80")
	advanced.State = state.Task.Completed
	advanced.ProgressPercent = 100
	advanced.RowsCopied = 500000
	require.NoError(t, store.Tasks().UpsertShardProgress(opCtx("op-token"), advanced))
	got, err = store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	require.Len(t, got, 1, "re-upserting the same shard must update in place, not insert a duplicate")
	assert.Equal(t, state.Task.Completed, got[0].State)
	assert.Equal(t, 100, got[0].ProgressPercent)

	// A stale operator must not overwrite an existing shard row (update path fails closed).
	stale := shardTask("-80")
	stale.State = state.Task.Failed
	stale.ProgressPercent = 5
	require.ErrorIs(t, store.Tasks().UpsertShardProgress(opCtx("stale"), stale), storage.ErrApplyLeaseLost)
	got, err = store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, state.Task.Completed, got[0].State, "a lost lease must not overwrite the shard row")
	assert.Equal(t, 100, got[0].ProgressPercent)

	// A different shard under the same operation is a separate row. The insert
	// fits the engine's display values to their columns rather than being
	// refused over them.
	second := shardTask("80-")
	second.ETASeconds = math.MaxInt32 + 1_000_000
	second.ThrottleReason = strings.Repeat("x", 300)
	require.NoError(t, store.Tasks().UpsertShardProgress(opCtx("op-token"), second))
	got, err = store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	require.Len(t, got, 2, "a different shard is its own per-shard task row")
	for _, row := range got {
		if row.Shard == "80-" {
			assert.Equal(t, math.MaxInt32, row.ETASeconds)
			assert.Equal(t, strings.Repeat("x", 254)+"…", row.ThrottleReason)
		}
	}

	// A row targeting a different operation than the held lease is refused, so
	// the lease cannot gate a write that points at another operation.
	mismatched := shardTask("c0-")
	otherOp := opID + 1000
	mismatched.ApplyOperationID = &otherOp
	require.Error(t, store.Tasks().UpsertShardProgress(opCtx("op-token"), mismatched))

	// A per-shard row must identify its table and shard.
	noTable := shardTask("e0-")
	noTable.TableName = ""
	require.ErrorContains(t, store.Tasks().UpsertShardProgress(opCtx("op-token"), noTable), "requires a table name")
	noShard := shardTask("")
	require.ErrorContains(t, store.Tasks().UpsertShardProgress(opCtx("op-token"), noShard), "requires a non-empty shard")

	// None of the refused writes created rows.
	got, err = store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	assert.Len(t, got, 2, "refused writes must not create rows")
}

// A single-operation (whole-apply) drive holds the apply lease rather than an
// operation lease. UpsertShardProgress accepts the apply lease as the
// single-writer guarantee, so per-shard rows are persisted for PlanetScale
// applies that never claim an operation; a displaced operator (stale apply
// token) still fails closed on both the insert and update paths.
func TestTaskStore_UpsertShardProgressUnderApplyLease(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "resolute", "vitess")
	apply := createTestApply(t, store, lock, "apply_upsert_shard_applylease", 1)
	opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-a", Target: "resolute",
	})
	require.NoError(t, err)

	// The whole-apply drive holds the apply lease; no operation lease is claimed.
	_, err = testDB.ExecContext(ctx, `
		UPDATE applies SET lease_owner = ?, lease_token = ?, lease_acquired_at = NOW() WHERE id = ?
	`, "driver", "apply-token", apply.ID)
	require.NoError(t, err)

	applyCtx := func(token string) context.Context {
		return storage.WithApplyLease(ctx, storage.ApplyLease{
			ApplyID: apply.ID, Owner: "driver", Token: token,
		})
	}

	now := time.Now()
	shardTask := func(shard string) *storage.Task {
		return &storage.Task{
			TaskIdentifier:   "task-applylease-" + shard,
			ApplyID:          apply.ID,
			ApplyOperationID: &opID,
			PlanID:           apply.PlanID,
			Database:         apply.Database,
			DatabaseType:     apply.DatabaseType,
			Engine:           storage.EnginePlanetScale,
			Environment:      apply.Environment,
			State:            state.Task.Running,
			Namespace:        "resolute",
			TableName:        "users",
			Shard:            shard,
			DDL:              "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)",
			DDLAction:        "ALTER",
			RowsCopied:       100000,
			RowsTotal:        500000,
			ProgressPercent:  20,
			CreatedAt:        now,
			UpdatedAt:        now,
		}
	}

	// A displaced operator (stale apply token) fails closed on the insert path.
	require.ErrorIs(t, store.Tasks().UpsertShardProgress(applyCtx("stale"), shardTask("-80")), storage.ErrApplyLeaseLost)
	got, err := store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	assert.Empty(t, got, "a lost apply lease must not insert a shard task")

	// The apply-lease holder inserts the shard row.
	require.NoError(t, store.Tasks().UpsertShardProgress(applyCtx("apply-token"), shardTask("-80")))
	got, err = store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, "-80", got[0].Shard)
	assert.Equal(t, 20, got[0].ProgressPercent)

	// Re-upserting advances the same row in place under the apply lease.
	advanced := shardTask("-80")
	advanced.State = state.Task.Completed
	advanced.ProgressPercent = 100
	advanced.RowsCopied = 500000
	require.NoError(t, store.Tasks().UpsertShardProgress(applyCtx("apply-token"), advanced))
	got, err = store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	require.Len(t, got, 1, "re-upserting the same shard must update in place")
	assert.Equal(t, state.Task.Completed, got[0].State)
	assert.Equal(t, 100, got[0].ProgressPercent)

	// A stale apply token must not overwrite the existing shard row (update path fails closed).
	stale := shardTask("-80")
	stale.State = state.Task.Failed
	stale.ProgressPercent = 5
	require.ErrorIs(t, store.Tasks().UpsertShardProgress(applyCtx("stale"), stale), storage.ErrApplyLeaseLost)
	got, err = store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
	require.NoError(t, err)
	require.Len(t, got, 1)
	assert.Equal(t, state.Task.Completed, got[0].State, "a lost apply lease must not overwrite the shard row")

	// A shard task whose operation belongs to a different apply is rejected:
	// tasks has no FK constraints, so the apply-lease guard alone would not catch
	// an inconsistent (apply_id, apply_operation_id) pair.
	otherLock := createTestLock(t, store, "other_resolute", "vitess")
	otherApply := createTestApply(t, store, otherLock, "apply_other_applylease", apply.PlanID)
	otherOpID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: otherApply.ID, Deployment: "region-a", Target: "resolute",
	})
	require.NoError(t, err)
	crossApply := shardTask("a0-")
	crossApply.ApplyOperationID = &otherOpID // belongs to otherApply, not the leased apply
	require.ErrorContains(t, store.Tasks().UpsertShardProgress(applyCtx("apply-token"), crossApply), "belongs to apply")
}

// missingInsert reports every guarded insert as a miss without running it, so
// a test can reach the branch where the fence let nothing through while the
// lease still reads as current — a path real SQL cannot produce today.
type missingInsert struct{ identityInserter }

func (missingInsert) InsertGuardedID(context.Context, queryExecer, string, ...any) (int64, bool, error) {
	return 0, false, nil
}

// racingShardInsert writes the shard's row through the real inserter just
// before the store's own insert runs, modelling a row that appears after
// UpsertShardProgress looked the shard up and found nothing.
type racingShardInsert struct {
	identityInserter
	race func()
}

func (r racingShardInsert) InsertGuardedID(ctx context.Context, exec queryExecer, query string, args ...any) (int64, bool, error) {
	if r.race != nil {
		r.race()
	}
	return r.identityInserter.InsertGuardedID(ctx, exec, query, args...)
}

// Storage keeps one row per shard of an operation's table even when the
// store's lookup misses a row that is written before its insert. A new shard
// row takes an identifier derived from its key, so the unique index on
// task_identifier refuses the second insert, and the store writes the
// progress onto the row that won. A row holding that identifier under another
// key is never written over.
func TestMySQLUpsertShardProgressKeepsOneRowPerShard(t *testing.T) {
	testUpsertShardProgressKeepsOneRowPerShard(t, func(t *testing.T) *Storage {
		clearTables(t)
		return NewMySQL(testDB)
	})
}

func TestPostgresUpsertShardProgressKeepsOneRowPerShard(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "shard_row_unique")
	applyPostgresTestSchema(t, db)
	testUpsertShardProgressKeepsOneRowPerShard(t, func(t *testing.T) *Storage {
		clearPostgresTables(t, db)
		return NewPostgres(db)
	})
}

func testUpsertShardProgressKeepsOneRowPerShard(t *testing.T, newStore func(*testing.T) *Storage) {
	ctx := t.Context()
	store := newStore(t)
	lock := createTestLock(t, store, "shard_unique_db", "vitess")
	apply := createTestApply(t, store, lock, "apply_shard_unique", 941)
	opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-a", Target: "payments",
	})
	require.NoError(t, err)
	_, err = store.db.ExecContext(ctx, `UPDATE apply_operations SET lease_owner = ?, lease_token = ?, lease_acquired_at = NOW() WHERE id = ?`,
		"driver", "op-token", opID)
	require.NoError(t, err)
	opCtx := storage.WithOperationLease(ctx, storage.OperationLease{ApplyID: apply.ID, OperationID: opID, Owner: "driver", Token: "op-token"})
	shardTask := func(table string, progress int) *storage.Task {
		now := time.Now()
		return &storage.Task{
			TaskIdentifier: fmt.Sprintf("caller-chosen-%s-%d", table, progress), ApplyID: apply.ID, ApplyOperationID: &opID,
			PlanID: apply.PlanID, Database: apply.Database, DatabaseType: apply.DatabaseType,
			Engine: storage.EnginePlanetScale, Environment: apply.Environment,
			State: state.Task.Running, Namespace: "payments", TableName: table, Shard: "-80",
			DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", DDLAction: "ALTER",
			ProgressPercent: progress, CreatedAt: now, UpdatedAt: now,
		}
	}
	realInserter := store.tasks.identity
	t.Cleanup(func() { store.tasks.identity = realInserter })

	t.Run("a row written after the lookup takes the progress", func(t *testing.T) {
		store.tasks.identity = racingShardInsert{identityInserter: realInserter, race: func() {
			store.tasks.identity = realInserter
			require.NoError(t, store.Tasks().UpsertShardProgress(opCtx, shardTask("users", 10)))
		}}

		task := shardTask("users", 40)
		require.NoError(t, store.Tasks().UpsertShardProgress(opCtx, task))

		got, err := store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
		require.NoError(t, err)
		require.Len(t, got, 1, "the shard keeps one row")
		assert.Equal(t, 40, got[0].ProgressPercent, "the later write's progress lands on the row that won")
		assert.Equal(t, got[0].ID, task.ID)
		assert.Equal(t, shardTaskIdentifier(opID, "payments", "users", "-80"), got[0].TaskIdentifier)
	})

	t.Run("table names differing only in case are separate shards on every dialect", func(t *testing.T) {
		store.tasks.identity = realInserter
		require.NoError(t, store.Tasks().UpsertShardProgress(opCtx, shardTask("ledger", 10)))
		require.NoError(t, store.Tasks().UpsertShardProgress(opCtx, shardTask("Ledger", 20)))
		require.NoError(t, store.Tasks().UpsertShardProgress(opCtx, shardTask("ledger", 50)))

		lower := loadTask(t, store, shardTaskIdentifier(opID, "payments", "ledger", "-80"))
		upper := loadTask(t, store, shardTaskIdentifier(opID, "payments", "Ledger", "-80"))
		assert.Equal(t, "ledger", lower.TableName)
		assert.Equal(t, 50, lower.ProgressPercent, "the re-upsert updates its own table's row")
		assert.Equal(t, "Ledger", upper.TableName)
		assert.Equal(t, 20, upper.ProgressPercent, "the other spelling's row is untouched")
	})

	t.Run("a row holding the identifier under another key is not written over", func(t *testing.T) {
		store.tasks.identity = realInserter
		orders := shardTask("orders", 5)
		require.NoError(t, store.Tasks().UpsertShardProgress(opCtx, orders))
		_, err := store.db.ExecContext(ctx, `UPDATE tasks SET task_identifier = ? WHERE id = ?`,
			shardTaskIdentifier(opID, "payments", "invoices", "-80"), orders.ID)
		require.NoError(t, err)

		err = store.Tasks().UpsertShardProgress(opCtx, shardTask("invoices", 70))

		require.Error(t, err)
		assert.ErrorContains(t, err, "refused as a duplicate")
		stored := loadTask(t, store, shardTaskIdentifier(opID, "payments", "invoices", "-80"))
		assert.Equal(t, "orders", stored.TableName)
		assert.Equal(t, 5, stored.ProgressPercent, "the other key's row keeps its own progress")
	})

	t.Run("the same table and shard under another operation or namespace keeps its own row", func(t *testing.T) {
		store.tasks.identity = realInserter
		otherOpID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-b", Target: "payments",
		})
		require.NoError(t, err)
		_, err = store.db.ExecContext(ctx, `UPDATE apply_operations SET lease_owner = ?, lease_token = ?, lease_acquired_at = NOW() WHERE id = ?`,
			"driver", "other-op-token", otherOpID)
		require.NoError(t, err)
		otherOpCtx := storage.WithOperationLease(ctx, storage.OperationLease{ApplyID: apply.ID, OperationID: otherOpID, Owner: "driver", Token: "other-op-token"})
		otherOperation := shardTask("accounts", 20)
		otherOperation.ApplyOperationID = &otherOpID
		otherNamespace := shardTask("accounts", 30)
		otherNamespace.Namespace = "ledger"

		require.NoError(t, store.Tasks().UpsertShardProgress(opCtx, shardTask("accounts", 10)))
		require.NoError(t, store.Tasks().UpsertShardProgress(otherOpCtx, otherOperation))
		require.NoError(t, store.Tasks().UpsertShardProgress(opCtx, otherNamespace))

		progressByNamespace := map[string]int{}
		rows, err := store.Tasks().GetShardProgressByApplyOperationID(ctx, opID)
		require.NoError(t, err)
		for _, row := range rows {
			if row.TableName == "accounts" {
				progressByNamespace[row.Namespace] = row.ProgressPercent
			}
		}
		assert.Equal(t, map[string]int{"payments": 10, "ledger": 30}, progressByNamespace,
			"the operation keeps one row per namespace for the same table and shard")
		other, err := store.Tasks().GetShardProgressByApplyOperationID(ctx, otherOpID)
		require.NoError(t, err)
		require.Len(t, other, 1, "the other operation keeps its own row for the same table and shard")
		assert.Equal(t, 20, other[0].ProgressPercent)
	})

	t.Run("an insert refused for a reason other than a duplicate is returned without a re-read", func(t *testing.T) {
		insertErr := errors.New("connection reset by peer")
		store.tasks.identity = failingInsert{err: insertErr}

		err := store.Tasks().UpsertShardProgress(opCtx, shardTask("receipts", 10))

		require.ErrorIs(t, err, insertErr)
		assert.NotContains(t, err.Error(), "refused as a duplicate", "only a duplicate-key refusal is re-read")
	})
}

// failingInsert fails every guarded insert with a fixed error without running
// it, standing in for a write that storage refused for a reason other than a
// duplicate key.
type failingInsert struct {
	identityInserter
	err error
}

func (f failingInsert) InsertGuardedID(context.Context, queryExecer, string, ...any) (int64, bool, error) {
	return 0, false, f.err
}

// A guarded shard insert that writes nothing while the lease is still current
// must not report success: no row exists and task.ID is still zero, so the
// caller would carry on as if its progress row were stored. Both lease paths
// match ApplyLogs().Append and return an error that is not a lease loss.
func TestTaskStore_UpsertShardProgressReportsMissUnderCurrentLease(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)
	lock := createTestLock(t, store, "probe_shard_miss_db", "vitess")
	apply := createTestApply(t, store, lock, "apply_probe_shard_miss", 939)
	opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
		ApplyID: apply.ID, Deployment: "region-a", Target: "payments",
	})
	require.NoError(t, err)
	realInserter := store.tasks.identity
	store.tasks.identity = missingInsert{realInserter}
	t.Cleanup(func() { store.tasks.identity = realInserter })

	shardTask := func() *storage.Task {
		now := time.Now()
		return &storage.Task{
			TaskIdentifier: "task_shard_miss", ApplyID: apply.ID, ApplyOperationID: &opID,
			PlanID: apply.PlanID, Database: apply.Database, DatabaseType: apply.DatabaseType,
			Engine: storage.EnginePlanetScale, Environment: apply.Environment,
			State: state.Task.Running, Namespace: "payments", TableName: "users", Shard: "-80",
			DDL: "ALTER TABLE `users` ADD COLUMN `email` varchar(255)", DDLAction: "ALTER",
			ProgressPercent: 20, CreatedAt: now, UpdatedAt: now,
		}
	}

	t.Run("apply lease", func(t *testing.T) {
		_, err := testDB.ExecContext(ctx, `
			UPDATE applies SET lease_owner = ?, lease_token = ?, lease_acquired_at = NOW() WHERE id = ?
		`, "driver-a", "apply-token", apply.ID)
		require.NoError(t, err)
		ownerCtx := storage.WithApplyLease(ctx, storage.ApplyLease{ApplyID: apply.ID, Owner: "driver-a", Token: "apply-token"})

		task := shardTask()
		err = store.Tasks().UpsertShardProgress(ownerCtx, task)
		require.Error(t, err, "no shard row was written, yet UpsertShardProgress returned nil with task.ID=%d", task.ID)
		assert.NotErrorIs(t, err, storage.ErrApplyLeaseLost, "a miss under a current lease is not a lease loss")
		assert.ErrorContains(t, err, "matched no rows despite current lease")
		assert.Zero(t, task.ID)
	})

	t.Run("operation lease", func(t *testing.T) {
		_, err := testDB.ExecContext(ctx, `
			UPDATE apply_operations SET lease_owner = ?, lease_token = ? WHERE id = ?
		`, "driver-a", "op-token", opID)
		require.NoError(t, err)
		ownerCtx := storage.WithOperationLease(ctx, storage.OperationLease{ApplyID: apply.ID, OperationID: opID, Owner: "driver-a", Token: "op-token"})

		task := shardTask()
		err = store.Tasks().UpsertShardProgress(ownerCtx, task)
		require.Error(t, err, "no shard row was written, yet UpsertShardProgress returned nil with task.ID=%d", task.ID)
		assert.NotErrorIs(t, err, storage.ErrApplyLeaseLost, "a miss under a current lease is not a lease loss")
		assert.ErrorContains(t, err, "matched no rows despite current lease")
		assert.Zero(t, task.ID)
	})
}

// The object-ownership lookup answers "which pull requests have changed this
// object in this deployment target?" — the question the plan path asks before
// rendering a drop. It is scoped to one database, database type, and
// environment; it collapses a pull request's many tasks into one row carrying
// its most recent activity; and it excludes CLI-originated tasks, which carry
// no pull request to attribute anything to.
func TestTaskStore_FindTableOwners(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testdb", "mysql")
	apply := createTestApply(t, store, lock, "apply_object_owners", 1)

	createTask := func(identifier, table, environment, repo string, pr int, createdAt time.Time) {
		_, err := store.Tasks().Create(ctx, &storage.Task{
			TaskIdentifier: identifier,
			ApplyID:        apply.ID,
			PlanID:         apply.PlanID,
			Database:       apply.Database,
			DatabaseType:   apply.DatabaseType,
			Engine:         storage.EngineSpirit,
			Repository:     repo,
			PullRequest:    pr,
			Environment:    environment,
			State:          state.Task.Completed,
			TableName:      table,
			DDL:            "CREATE TABLE `" + table + "` (`id` bigint unsigned NOT NULL)",
			DDLAction:      "CREATE",
			CreatedAt:      createdAt,
			UpdatedAt:      createdAt,
		})
		require.NoError(t, err)
	}

	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	createTask("task_owner_first", "reconcile_state", "staging", "octocat/hello-world", 7, base)
	createTask("task_owner_second", "reconcile_state", "staging", "octocat/hello-world", 7, base.Add(30*time.Minute))
	createTask("task_owner_other_pr", "reconcile_state", "staging", "octocat/hello-world", 9, base.Add(time.Minute))
	createTask("task_owner_other_env", "reconcile_state", "production", "octocat/hello-world", 11, base)
	createTask("task_owner_other_table", "users", "staging", "octocat/hello-world", 13, base)
	createTask("task_owner_cli", "reconcile_state", "staging", "", 0, base)

	ref := storage.TableRef{
		Database:     apply.Database,
		DatabaseType: apply.DatabaseType,
		Environment:  "staging",
		TableName:    "reconcile_state",
	}
	owners, err := store.Tasks().FindTableOwners(ctx, ref)
	require.NoError(t, err)
	require.Len(t, owners, 2, "one row per pull request, and never the CLI-originated task")
	assert.Equal(t, "octocat/hello-world", owners[0].Repository)
	assert.Equal(t, 7, owners[0].PullRequest, "the pull request seen most recently comes first")
	assert.Equal(t, base.Add(30*time.Minute).UTC(), owners[0].LastSeen.UTC())
	assert.Equal(t, 9, owners[1].PullRequest)

	ref.TableName = "audit_log"
	owners, err = store.Tasks().FindTableOwners(ctx, ref)
	require.NoError(t, err)
	assert.Empty(t, owners, "an object no task names has no owner")
}

// A PostgreSQL set of new objects is stored as one task under its first
// table. A set that creates an enum type and adds a column of it to existing
// tables owns each table it alters, as well as each table it creates, so
// another pull request's later drop of that column names the set's pull
// request. A table the set only mentions is not one it owns.
func TestTaskStore_FindTableOwnersIncludesTheTablesASetAlters(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "shop", storage.DatabaseTypePostgres)
	apply := createTestApply(t, store, lock, "apply_set_alter_owners", 1)
	createdAt := time.Now().Add(-time.Hour).Truncate(time.Second)
	_, err := store.Tasks().Create(ctx, &storage.Task{
		TaskIdentifier: "task_set_alters",
		ApplyID:        apply.ID,
		PlanID:         apply.PlanID,
		Database:       apply.Database,
		DatabaseType:   storage.DatabaseTypePostgres,
		Engine:         storage.EnginePostgres,
		Repository:     "octocat/hello-world",
		PullRequest:    21,
		Environment:    "staging",
		State:          state.Task.Completed,
		TableName:      "orders",
		DDL: "CREATE TYPE public.order_status AS ENUM ('new', 'paid');\n" +
			"ALTER TABLE public.orders ADD COLUMN status public.order_status;\n" +
			"ALTER TABLE public.customers ADD COLUMN last_status public.order_status",
		DDLAction: "ALTER",
		CreatedAt: createdAt,
		UpdatedAt: createdAt,
	})
	require.NoError(t, err)

	ref := storage.TableRef{Database: apply.Database, DatabaseType: storage.DatabaseTypePostgres, Environment: "staging", TableName: "customers"}
	owners, err := store.Tasks().FindTableOwners(ctx, ref)
	require.NoError(t, err)
	require.Len(t, owners, 1)
	assert.Equal(t, 21, owners[0].PullRequest)

	ref.TableName = "order_status"
	owners, err = store.Tasks().FindTableOwners(ctx, ref)
	require.NoError(t, err)
	assert.Empty(t, owners, "a name the set only mentions is not a table it owns")
}

// A long-lived table accumulates an owner for every pull request that ever
// changed it, and the plan path resolves each one's state against GitHub in
// turn. The lookup returns a recency window rather than the whole history, so
// that walk stays bounded no matter how much history a table carries.
func TestTaskStore_FindTableOwnersReturnsARecencyWindow(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "testdb", "mysql")
	apply := createTestApply(t, store, lock, "apply_object_owner_window", 1)

	base := time.Now().Add(-24 * time.Hour).Truncate(time.Second)
	total := tableOwnerLookupLimit + 5
	for i := range total {
		_, err := store.Tasks().Create(ctx, &storage.Task{
			TaskIdentifier: fmt.Sprintf("task_owner_window_%d", i),
			ApplyID:        apply.ID,
			PlanID:         apply.PlanID,
			Database:       apply.Database,
			DatabaseType:   apply.DatabaseType,
			Engine:         storage.EngineSpirit,
			Repository:     "octocat/hello-world",
			PullRequest:    100 + i,
			Environment:    "staging",
			State:          state.Task.Completed,
			TableName:      "reconcile_state",
			DDL:            "ALTER TABLE `reconcile_state` ADD COLUMN `c` int",
			DDLAction:      "ALTER",
			CreatedAt:      base.Add(time.Duration(i) * time.Minute),
			UpdatedAt:      base.Add(time.Duration(i) * time.Minute),
		})
		require.NoError(t, err)
	}

	owners, err := store.Tasks().FindTableOwners(ctx, storage.TableRef{
		Database:     apply.Database,
		DatabaseType: apply.DatabaseType,
		Environment:  "staging",
		TableName:    "reconcile_state",
	})
	require.NoError(t, err)
	require.Len(t, owners, tableOwnerLookupLimit)
	assert.Equal(t, 100+total-1, owners[0].PullRequest, "the window holds the most recent owners")
	assert.Equal(t, 100+total-tableOwnerLookupLimit, owners[len(owners)-1].PullRequest)
}

// createRetryableReapTask stores one task row under the apply in the given
// state, carrying its own error message, and returns the stored row.
func createRetryableReapTask(t *testing.T, store *Storage, apply *storage.Apply, identifier, table, taskState, errorMessage string) *storage.Task {
	t.Helper()
	now := time.Now()
	_, err := store.Tasks().Create(t.Context(), &storage.Task{
		TaskIdentifier: identifier,
		ApplyID:        apply.ID,
		PlanID:         apply.PlanID,
		Database:       apply.Database,
		DatabaseType:   apply.DatabaseType,
		Engine:         storage.EngineSpirit,
		Environment:    apply.Environment,
		State:          taskState,
		ErrorMessage:   errorMessage,
		TableName:      table,
		DDL:            "ALTER TABLE `" + table + "` ADD COLUMN `email` varchar(255)",
		DDLAction:      "ALTER",
		CreatedAt:      now,
		UpdatedAt:      now,
	})
	require.NoError(t, err)
	task, err := store.Tasks().Get(t.Context(), identifier)
	require.NoError(t, err)
	require.NotNil(t, task)
	return task
}

func assertTaskState(t *testing.T, store *Storage, identifier, want string) {
	t.Helper()
	task, err := store.Tasks().Get(t.Context(), identifier)
	require.NoError(t, err)
	require.NotNil(t, task)
	assert.Equal(t, want, task.State)
}

// A failed_retryable task promises a retry that only its parent apply's
// recovery path can dispatch. Once the parent has settled, nothing will ever
// dispatch it, and the row poisons readers that treat failed_retryable as "a
// retry is coming" — most critically the control plane's remote-progress
// snapshot, which copies the row verbatim and reads it as a permanent retryable
// pause. The reaper hardens such rows to failed, keeping the task's own error
// message: its failure is real, only the dead retry promise is retired. Parents
// that are merely paused — stopped or failed_retryable — are resumable, so
// their rows stay with the retry path, as do the rows of a live parent.
func TestTaskStore_ReapStrandedRetryable_HardensTasksUnderSettledParents(t *testing.T) {
	const taskError = "connection reset during copy"
	const parentError = "target rejected the schema change"

	tests := []struct {
		name        string
		parentState string
		settles     bool
	}{
		{"completed parent hardens its dead retryable task", state.Apply.Completed, true},
		{"failed parent hardens its dead retryable task", state.Apply.Failed, true},
		{"cancelled parent hardens its dead retryable task", state.Apply.Cancelled, true},
		{"reverted parent hardens its dead retryable task", state.Apply.Reverted, true},
		{"stopped parent keeps its task for the resume path", state.Apply.Stopped, false},
		{"failed_retryable parent keeps its task for the retry path", state.Apply.FailedRetryable, false},
		{"running parent keeps its task for its driver", state.Apply.Running, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearTables(t)
			ctx := t.Context()
			store := NewMySQL(testDB)

			lock := createTestLock(t, store, "reap_fr_db", "mysql")
			parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_fr_"+tt.parentState, 1, tt.parentState, "staging")
			// The parent carries its own explanation so the assertions below prove
			// the task keeps its own error message rather than inheriting the
			// parent's.
			setApplyErrorMessage(t, parent.ID, parentError)
			backdateApplyUpdatedAt(t, parent.ID, strandedRetryableQuiescence+time.Minute)

			retryable := createRetryableReapTask(t, store, parent, "task_reap_fr_users", "users", state.Task.FailedRetryable, taskError)
			// A sibling in another state is not the reaper's to touch, whatever
			// the parent's verdict: only the dead retry promise is retired.
			completedSibling := createRetryableReapTask(t, store, parent, "task_reap_fr_orders", "orders", state.Task.Completed, "")

			settled, err := store.tasks.reapStrandedRetryable(ctx, 10)
			require.NoError(t, err)

			reloaded, err := store.Tasks().Get(ctx, retryable.TaskIdentifier)
			require.NoError(t, err)
			require.NotNil(t, reloaded)

			if !tt.settles {
				assert.Empty(t, settled, "a %s parent can still dispatch the retry, so its task stays failed_retryable", tt.parentState)
				assert.Equal(t, state.Task.FailedRetryable, reloaded.State)
				assert.Nil(t, reloaded.CompletedAt, "an untouched retryable task has no completion time")
				return
			}

			require.Len(t, settled, 1, "the dead retryable task under a %s parent settles", tt.parentState)
			assert.Equal(t, retryable.TaskIdentifier, settled[0].Task.TaskIdentifier)
			assert.Equal(t, state.Task.Failed, settled[0].Task.State, "the returned row carries the state it was written to")
			assert.Equal(t, parent.ApplyIdentifier, settled[0].Parent.ApplyIdentifier, "the parent travels with the settlement for triage logging")

			assert.Equal(t, state.Task.Failed, reloaded.State, "the task hardens to failed, never to the parent's state")
			assert.Equal(t, taskError, reloaded.ErrorMessage, "the task keeps its own failure explanation")
			assert.NotNil(t, reloaded.CompletedAt, "failed is terminal, so the row is stamped complete")
			assertTaskState(t, store, completedSibling.TaskIdentifier, state.Task.Completed)

			again, err := store.tasks.reapStrandedRetryable(ctx, 10)
			require.NoError(t, err)
			assert.Empty(t, again, "a hardened row is no longer failed_retryable, so a later sweep finds nothing to do")
		})
	}
}

// The reaper's quiescence window is sized past the retryable-recovery freshness
// window the claim paths key on the same parent heartbeat, so a retry admitted
// at the very edge of that window can never race the reap. A parent quiet for
// less than the reaper's window — even one long settled by the operation
// reaper's standard — is left alone until the retry window has definitively
// lapsed.
func TestTaskStore_ReapStrandedRetryable_WaitsOutTheRetryFreshnessWindow(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_fr_fresh_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_fr_fresh", 1, state.Apply.Failed, "staging")
	task := createRetryableReapTask(t, store, parent, "task_reap_fr_fresh", "users", state.Task.FailedRetryable, "copy failed")

	// Quiescent by the operation reaper's standard, but still inside the
	// retryable-recovery freshness window.
	backdateApplyUpdatedAt(t, parent.ID, strandedParentQuiescence+time.Minute)
	settled, err := store.tasks.reapStrandedRetryable(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, settled, "a parent inside the retry freshness window is not yet quiescent for the task reaper")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.FailedRetryable)

	backdateApplyUpdatedAt(t, parent.ID, strandedRetryableQuiescence+time.Minute)
	settled, err = store.tasks.reapStrandedRetryable(ctx, 10)
	require.NoError(t, err)
	require.Len(t, settled, 1, "once the retry window has lapsed the row settles")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Failed)
}

// The sweep is a bounded maintenance pass: it settles at most the requested
// number of rows per call, oldest first, so a large backlog drains across ticks
// instead of in one long transaction.
func TestTaskStore_ReapStrandedRetryable_RespectsLimit(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_fr_limit_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_fr_limit", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedRetryableQuiescence+time.Minute)

	first := createRetryableReapTask(t, store, parent, "task_reap_fr_1", "users", state.Task.FailedRetryable, "copy failed")
	second := createRetryableReapTask(t, store, parent, "task_reap_fr_2", "orders", state.Task.FailedRetryable, "copy failed")
	third := createRetryableReapTask(t, store, parent, "task_reap_fr_3", "items", state.Task.FailedRetryable, "copy failed")
	backdateTaskCreatedAt(t, first.TaskIdentifier, 3)
	backdateTaskCreatedAt(t, second.TaskIdentifier, 2)
	backdateTaskCreatedAt(t, third.TaskIdentifier, 1)

	settled, err := store.tasks.reapStrandedRetryable(ctx, 2)
	require.NoError(t, err)
	require.Len(t, settled, 2)
	assert.Equal(t, first.TaskIdentifier, settled[0].Task.TaskIdentifier, "the oldest stranded row settles first")
	assert.Equal(t, second.TaskIdentifier, settled[1].Task.TaskIdentifier)
	assertTaskState(t, store, third.TaskIdentifier, state.Task.FailedRetryable)

	settled, err = store.tasks.reapStrandedRetryable(ctx, 2)
	require.NoError(t, err)
	require.Len(t, settled, 1, "the next sweep drains the remainder")
	assert.Equal(t, third.TaskIdentifier, settled[0].Task.TaskIdentifier)
}

// backdateTaskCreatedAt ages a task's created_at so ordering assertions do not
// depend on sub-second insert timing (created_at has second precision).
func backdateTaskCreatedAt(t *testing.T, identifier string, ageSeconds int64) {
	t.Helper()
	_, err := testDB.ExecContext(t.Context(),
		"UPDATE tasks SET created_at = NOW() - INTERVAL ? SECOND WHERE task_identifier = ?",
		ageSeconds, identifier)
	require.NoError(t, err)
}

// backdateTaskUpdatedAt ages a task row's liveness signal, standing in for a
// drive that stopped mirroring it that long ago.
func backdateTaskUpdatedAt(t *testing.T, identifier string, age time.Duration) {
	t.Helper()
	_, err := testDB.ExecContext(t.Context(),
		"UPDATE tasks SET updated_at = NOW() - INTERVAL ? SECOND WHERE task_identifier = ?",
		int64(age.Seconds()), identifier)
	require.NoError(t, err)
}

// leasedOperationFor creates an operation under the apply carrying a driver's
// lease, heartbeated as of now, and returns its row ID.
func leasedOperationFor(t *testing.T, store *Storage, apply *storage.Apply, deployment string) int64 {
	t.Helper()
	id, err := store.ApplyOperations().Insert(t.Context(), &storage.ApplyOperation{
		ApplyID:    apply.ID,
		Deployment: deployment,
		Target:     apply.Database,
		State:      state.ApplyOperation.Running,
	})
	require.NoError(t, err)
	stampOperationLease(t, id, "driver-"+deployment, "token-"+deployment)
	return id
}

// attachTaskToOperation puts the task under the operation, the way a drive's
// own task rows are created.
func attachTaskToOperation(t *testing.T, store *Storage, identifier string, operationID int64) {
	t.Helper()
	_, err := store.db.ExecContext(t.Context(),
		"UPDATE tasks SET apply_operation_id = ? WHERE task_identifier = ?", operationID, identifier)
	require.NoError(t, err)
}

// backdateOperationHeartbeat ages the operation's lease heartbeat, which is what
// the claim path reads to decide the lease is re-claimable. The age is taken
// from the server's clock, the one the claim compares against, so the session
// time zone cannot move it.
func backdateOperationHeartbeat(t *testing.T, store *Storage, operationID int64, age time.Duration) {
	t.Helper()
	heartbeat := store.applyOperations.dialect.RelativeTime(TimestampPrecisionDefault, BeforeCurrentTime, LiteralIntervalAmount(uint64(age.Microseconds())), IntervalMicrosecond)
	_, err := store.db.ExecContext(t.Context(),
		fmt.Sprintf("UPDATE apply_operations SET updated_at = %s WHERE id = ?", heartbeat), operationID)
	require.NoError(t, err)
}

// clearOperationLeaseOwner leaves the operation owned by nobody while stamping
// it as of now, the shape the operation reaper's own guarded write produces.
func clearOperationLeaseOwner(t *testing.T, operationID int64) {
	t.Helper()
	_, err := testDB.ExecContext(t.Context(),
		"UPDATE apply_operations SET lease_owner = '', lease_token = '', updated_at = NOW() WHERE id = ?",
		operationID)
	require.NoError(t, err)
}

// Selection and the write are separate statements, so a concurrent writer can
// advance the row in between. The write is guarded on the row still being
// failed_retryable, so the sweep skips it rather than overwriting a newer state.
func TestTaskStore_ReapStrandedRetryable_SkipsRowThatLeftFailedRetryable(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_fr_guard_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_fr_guard", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedRetryableQuiescence+time.Minute)

	task := createRetryableReapTask(t, store, parent, "task_reap_fr_guard", "users", state.Task.FailedRetryable, "copy failed")
	selected, err := store.Tasks().Get(ctx, task.TaskIdentifier)
	require.NoError(t, err)

	// The row advances after selection: another writer moved it to running.
	_, err = testDB.ExecContext(ctx, "UPDATE tasks SET state = ? WHERE id = ?", state.Task.Running, task.ID)
	require.NoError(t, err)

	settledRow, err := store.tasks.reapStrandedRetryableTask(ctx, selected)
	require.NoError(t, err, "losing the race is a skip, not an error")
	assert.False(t, settledRow, "the guarded write reports that it did not land")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Running)
}

// The parent's state is re-asserted by the write, not just by the sweep that
// chose the row: hardening a task under a parent that has left the settled set
// would retire a retry promise the revived rollout can still dispatch.
func TestTaskStore_ReapStrandedRetryable_SkipsParentThatLeftTheSettledSet(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_fr_revived_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_fr_revived", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedRetryableQuiescence+time.Minute)

	task := createRetryableReapTask(t, store, parent, "task_reap_fr_revived", "users", state.Task.FailedRetryable, "copy failed")
	selected, err := store.Tasks().Get(ctx, task.TaskIdentifier)
	require.NoError(t, err)

	// The parent leaves the settled set after selection. Its quiescence is
	// restored so the state it moved to is the only thing the guarded write can
	// object to.
	_, err = testDB.ExecContext(ctx, `UPDATE applies SET state = ? WHERE id = ?`, state.Apply.FailedRetryable, parent.ID)
	require.NoError(t, err)
	backdateApplyUpdatedAt(t, parent.ID, strandedRetryableQuiescence+time.Minute)

	settledRow, err := store.tasks.reapStrandedRetryableTask(ctx, selected)
	require.NoError(t, err, "losing the race is a skip, not an error")
	assert.False(t, settledRow, "the guarded write reports that it did not land")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.FailedRetryable)
}

// Only one instance reaps tasks per pass, and its election is independent of
// the stranded-operation sweep's: the two sweeps hold different locks, so one
// instance settling operations never parks another instance's task reap.
func TestTaskStore_ReapStrandedRetryable_ElectsOneReaperPerPass(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_fr_elect_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_fr_elect", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedRetryableQuiescence+time.Minute)
	task := createRetryableReapTask(t, store, parent, "task_reap_fr_elect", "users", state.Task.FailedRetryable, "copy failed")

	// A second store stands in for another instance: it holds the task-reaper
	// lock on its own connection while the first store tries to reap.
	other := NewMySQL(testDB)
	held, err := other.tasks.db.Conn(ctx)
	require.NoError(t, err)
	acquired, err := namedlock.MySQL{}.Acquire(ctx, held.lockerConn(), strandedTaskReaperLockName, 0)
	require.NoError(t, err)
	require.True(t, acquired, "the stand-in instance should take the task reaper lock")

	_, err = store.Tasks().ReapStrandedRetryable(ctx, 10)
	require.ErrorIs(t, err, storage.ErrStrandedTaskReaperBusy, "a second reaper steps aside rather than re-scanning")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.FailedRetryable)

	// The operation reaper's lock is a different election: holding the task
	// lock does not park it.
	settledOps, err := store.ApplyOperations().ReapStranded(ctx, 10)
	require.NoError(t, err, "the operation reaper elects independently of the task reaper")
	assert.Empty(t, settledOps)

	released, err := namedlock.MySQL{}.Release(ctx, held.lockerConn(), strandedTaskReaperLockName)
	require.NoError(t, err)
	require.True(t, released)
	require.NoError(t, held.Close())

	// With the lock free, the reaper settles the row and releases the lock again,
	// so the pass after it is not locked out by its own predecessor.
	settled, err := store.Tasks().ReapStrandedRetryable(ctx, 10)
	require.NoError(t, err)
	require.Len(t, settled, 1)
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Failed)

	next := createRetryableReapTask(t, store, parent, "task_reap_fr_elect_2", "orders", state.Task.FailedRetryable, "copy failed")
	settled, err = store.Tasks().ReapStrandedRetryable(ctx, 10)
	require.NoError(t, err)
	require.Len(t, settled, 1, "the task reaper lock is released after each pass")
	assert.Equal(t, next.TaskIdentifier, settled[0].Task.TaskIdentifier)
}

// A driver that records its apply's verdict and exits before closing its task
// rows leaves them in an active state under a settled parent. Nothing revisits
// them — the verdict is final — so the rows read as live work forever, which is
// what makes a completed apply render a table still copying. The reaper settles
// them to the parent's recorded outcome. Parents that are merely paused, and
// live parents, keep their rows for the driver or resume path.
func TestTaskStore_ReapStrandedActive_SettlesTasksUnderSettledParents(t *testing.T) {
	const parentError = "target rejected the schema change"

	tests := []struct {
		name        string
		parentState string
		wantState   string
		settles     bool
	}{
		{"completed parent settles its stranded task", state.Apply.Completed, state.Task.Completed, true},
		{"failed parent settles its stranded task", state.Apply.Failed, state.Task.Failed, true},
		{"cancelled parent settles its stranded task", state.Apply.Cancelled, state.Task.Cancelled, true},
		{"reverted parent settles its stranded task", state.Apply.Reverted, state.Task.Reverted, true},
		{"stopped parent keeps its task for the resume path", state.Apply.Stopped, state.Task.Running, false},
		{"failed_retryable parent keeps its task for the retry path", state.Apply.FailedRetryable, state.Task.Running, false},
		{"running parent keeps its task for its driver", state.Apply.Running, state.Task.Running, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearTables(t)
			ctx := t.Context()
			store := NewMySQL(testDB)

			lock := createTestLock(t, store, "reap_active_db", "mysql")
			parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_"+tt.parentState, 1, tt.parentState, "staging")
			setApplyErrorMessage(t, parent.ID, parentError)
			backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)

			stranded := createRetryableReapTask(t, store, parent, "task_reap_active_users", "users", state.Task.Running, "")
			// A failed_retryable sibling belongs to the retryable sweep, which
			// waits out a far longer window because the parent's recovery path
			// may still dispatch its retry. This sweep must not take it.
			retryableSibling := createRetryableReapTask(t, store, parent, "task_reap_active_orders", "orders", state.Task.FailedRetryable, "copy failed")
			// No drive has mirrored either row for longer than a stalled drive
			// would be allowed to run, so nothing is coming back for them.
			backdateTaskUpdatedAt(t, stranded.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)
			backdateTaskUpdatedAt(t, retryableSibling.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

			settled, err := store.tasks.reapStrandedActive(ctx, 10)
			require.NoError(t, err)

			reloaded, err := store.Tasks().Get(ctx, stranded.TaskIdentifier)
			require.NoError(t, err)
			require.NotNil(t, reloaded)
			assertTaskState(t, store, retryableSibling.TaskIdentifier, state.Task.FailedRetryable)

			if !tt.settles {
				assert.Empty(t, settled, "a %s parent may still write its task rows, so they are left alone", tt.parentState)
				assert.Equal(t, tt.wantState, reloaded.State)
				assert.Nil(t, reloaded.CompletedAt, "an untouched active task has no completion time")
				return
			}

			require.Len(t, settled, 1, "the stranded task under a %s parent settles", tt.parentState)
			assert.Equal(t, stranded.TaskIdentifier, settled[0].Task.TaskIdentifier)
			assert.Equal(t, tt.wantState, settled[0].Task.State, "the returned row carries the state it was written to")
			assert.Equal(t, parent.ApplyIdentifier, settled[0].Parent.ApplyIdentifier, "the parent travels with the settlement for triage logging")

			assert.Equal(t, tt.wantState, reloaded.State, "the task takes the parent's recorded verdict")
			assert.NotNil(t, reloaded.CompletedAt, "every settled parent state is non-resumable, so the row is stamped complete")
			if tt.wantState == state.Task.Failed {
				assert.Equal(t, parentError, reloaded.ErrorMessage, "a task with no explanation of its own inherits the parent's")
			}

			again, err := store.tasks.reapStrandedActive(ctx, 10)
			require.NoError(t, err)
			assert.Empty(t, again, "a settled row is no longer active, so a later sweep finds nothing to do")
		})
	}
}

// The reaper settles a stranded task under a failed parent with the parent's
// explanation. An explanation past the column's width is stored cut to fit, so
// the settle lands instead of being refused on every sweep. The parent row
// stored its own message cut already, so the long message is given in the
// parent the sweep read rather than written to the parent row.
func TestTaskStore_ReapStrandedActive_CutsAnOverLongParentFailureToFit(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_long_failure_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_long_failure", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)
	task := createRetryableReapTask(t, store, parent, "task_reap_active_long_failure", "users", state.Task.Running, "")
	backdateTaskUpdatedAt(t, task.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)
	parent.ErrorMessage = "x" + strings.Repeat("é", 40_000)

	settled, err := store.tasks.reapStrandedActiveTask(ctx, task, parent)
	require.NoError(t, err, "settling under a parent with a long failure message is stored")
	assert.True(t, settled)
	reloaded, err := store.Tasks().Get(ctx, task.TaskIdentifier)
	require.NoError(t, err)
	require.NotNil(t, reloaded)
	assert.Equal(t, state.Task.Failed, reloaded.State)
	want := "x" + strings.Repeat("é", 32_765) + "…"
	assert.Equal(t, len(want), len(reloaded.ErrorMessage), "stored length in bytes")
	assert.True(t, want == reloaded.ErrorMessage, "the parent's failure is cut on a character boundary")
}

// The guarded write re-verifies the row's state, so a task a driver advanced
// between the sweep's scan and its write belongs to that driver, not the reaper.
func TestTaskStore_ReapStrandedActive_SkipsRowThatLeftTheStateItWasReadIn(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_race_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_race", 1, state.Apply.Completed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)
	task := createRetryableReapTask(t, store, parent, "task_reap_active_race", "users", state.Task.Running, "")

	// Read the row as the sweep would, then let a driver move it before the
	// guarded write runs.
	task.State = state.Task.CuttingOver
	require.NoError(t, store.Tasks().Update(ctx, task))
	task.State = state.Task.Running
	// Age the row again so the quiescence gate admits it: the state guard alone
	// must be enough to refuse the write.
	backdateTaskUpdatedAt(t, task.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	settled, err := store.tasks.reapStrandedActiveTask(ctx, task, parent)
	require.NoError(t, err)
	assert.False(t, settled, "the row moved after the scan, so it belongs to whoever moved it")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.CuttingOver)
}

// A settled parent does not mean every task under it is dead. Under a fan-out
// rollout a halt-policy deployment that fails projects the apply to failed while
// its siblings keep driving, and a sibling drive holding only an operation lease
// may not bump the parent applies row — so the parent can read settled and
// quiescent while real work continues. The task row is what that drive still
// touches, so its own freshness is what keeps the sweep off it.
func TestTaskStore_ReapStrandedActive_KeepsTaskADriveIsStillMirroring(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_live_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_live", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)

	// The failed deployment's task, untouched since its drive exited.
	dead := createRetryableReapTask(t, store, parent, "task_reap_active_dead", "users", state.Task.Running, "")
	backdateTaskUpdatedAt(t, dead.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)
	// A sibling deployment still copying: its drive mirrored the row just now.
	live := createRetryableReapTask(t, store, parent, "task_reap_active_live", "orders", state.Task.Running, "")

	settled, err := store.tasks.reapStrandedActive(ctx, 10)
	require.NoError(t, err)

	require.Len(t, settled, 1, "only the row no drive is mirroring settles")
	assert.Equal(t, dead.TaskIdentifier, settled[0].Task.TaskIdentifier)
	assertTaskState(t, store, live.TaskIdentifier, state.Task.Running)

	reloaded, err := store.Tasks().Get(ctx, live.TaskIdentifier)
	require.NoError(t, err)
	require.NotNil(t, reloaded)
	assert.Nil(t, reloaded.CompletedAt, "a table still copying is not stamped complete")
	assert.Empty(t, reloaded.ErrorMessage, "a live table does not inherit the failed parent's explanation")
}

// The guarded write re-asserts quiescence, so a drive that mirrors the row
// between the sweep's scan and its write keeps it.
func TestTaskStore_ReapStrandedActive_SkipsRowADriveMirroredAfterTheScan(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_mirror_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_mirror", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)
	task := createRetryableReapTask(t, store, parent, "task_reap_active_mirror", "users", state.Task.Running, "")
	backdateTaskUpdatedAt(t, task.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	// The scan selected the row; before the write lands, its drive mirrors a
	// progress tick, refreshing updated_at without changing state.
	require.NoError(t, store.Tasks().Update(ctx, task))

	settled, err := store.tasks.reapStrandedActiveTask(ctx, task, parent)
	require.NoError(t, err)
	assert.False(t, settled, "a drive spoke for the row after the scan, so it is not stranded")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Running)
}

// A parent settled only moments ago may still be writing its own task rows
// through terminal derivation or stop reconciliation, so the reaper waits out a
// quiescence window before treating a row underneath it as abandoned.
func TestTaskStore_ReapStrandedActive_WaitsOutParentQuiescence(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_quiet_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_quiet", 1, state.Apply.Completed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence-time.Minute)
	task := createRetryableReapTask(t, store, parent, "task_reap_active_quiet", "users", state.Task.Running, "")
	// Age the task past its own window so the parent's is the only gate under
	// test; otherwise this would pass on the task gate and prove nothing.
	backdateTaskUpdatedAt(t, task.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	settled, err := store.tasks.reapStrandedActive(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, settled, "a parent that only just settled may still be writing its own task rows")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Running)
}

// A driver holding the task's operation is the authority over that row, and the
// sweep defers to the lease rather than to any timing argument. The row here is
// stale by every window the sweep applies — its parent settled long ago and no
// drive has mirrored it for longer than a stalled drive would survive — so the
// lease is the only thing that can keep it, and it does. Once the lease stops
// being heartbeated it becomes re-claimable by the claim path's own reckoning,
// and from that moment the row is the reaper's.
func TestTaskStore_ReapStrandedActive_KeepsTaskWhoseOperationADriverHolds(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_lease_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_lease", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)

	held := leasedOperationFor(t, store, parent, "region-a")
	task := createRetryableReapTask(t, store, parent, "task_reap_active_lease", "users", state.Task.Running, "")
	attachTaskToOperation(t, store, task.TaskIdentifier, held)
	backdateTaskUpdatedAt(t, task.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	settled, err := store.tasks.reapStrandedActive(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, settled, "a driver holds the operation, so the row is not the reaper's to write")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Running)

	// The driver goes away without releasing: its heartbeat ages past the point
	// where a peer would take the operation from it.
	backdateOperationHeartbeat(t, store, held, storage.ApplyLeaseStaleAfter+time.Minute)

	settled, err = store.tasks.reapStrandedActive(ctx, 10)
	require.NoError(t, err)
	require.Len(t, settled, 1, "a lease a peer could reclaim no longer speaks for the row")
	assert.Equal(t, task.TaskIdentifier, settled[0].Task.TaskIdentifier)
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Failed)
}

// The guarded write re-reads the lease, so a driver that claims the operation
// between the sweep's scan and its write keeps the row.
func TestTaskStore_ReapStrandedActive_SkipsRowWhoseOperationWasClaimedAfterTheScan(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_reclaim_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_reclaim", 1, state.Apply.Completed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)

	unheld := leasedOperationFor(t, store, parent, "region-a")
	backdateOperationHeartbeat(t, store, unheld, storage.ApplyLeaseStaleAfter+time.Minute)
	task := createRetryableReapTask(t, store, parent, "task_reap_active_reclaim", "users", state.Task.Running, "")
	attachTaskToOperation(t, store, task.TaskIdentifier, unheld)
	backdateTaskUpdatedAt(t, task.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	// The scan selected the row; before the write lands, a peer reclaims the
	// stale operation and starts heartbeating it.
	stampOperationLease(t, unheld, "peer-driver", "peer-token")

	settled, err := store.tasks.reapStrandedActiveTask(ctx, task, parent)
	require.NoError(t, err)
	assert.False(t, settled, "a driver took the operation after the scan, so the row is theirs")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Running)
}

// The retryable sweep defers to the same lease. A failed_retryable row under a
// settled parent is dead only if no driver holds the operation it belongs to.
func TestTaskStore_ReapStrandedRetryable_KeepsTaskWhoseOperationADriverHolds(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_retryable_lease_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_retryable_lease", 1, state.Apply.Completed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedRetryableQuiescence+time.Minute)

	held := leasedOperationFor(t, store, parent, "region-a")
	task := createRetryableReapTask(t, store, parent, "task_reap_retryable_lease", "users", state.Task.FailedRetryable, "copy failed")
	attachTaskToOperation(t, store, task.TaskIdentifier, held)

	settled, err := store.tasks.reapStrandedRetryable(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, settled, "a driver holds the operation, so the retry promise is not the reaper's to retire")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.FailedRetryable)

	backdateOperationHeartbeat(t, store, held, storage.ApplyLeaseStaleAfter+time.Minute)

	settled, err = store.tasks.reapStrandedRetryable(ctx, 10)
	require.NoError(t, err)
	require.Len(t, settled, 1, "a lease a peer could reclaim no longer speaks for the row")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Failed)
}

// The retryable sweep's guarded write re-reads the lease too. A peer that claims
// the operation between the scan and the write keeps the row: a redispatched
// drive holds its task at failed_retryable for its whole run, so hardening the
// row to failed underneath it would retire a retry that is executing.
func TestTaskStore_ReapStrandedRetryable_SkipsRowWhoseOperationWasClaimedAfterTheScan(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_retryable_reclaim_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_retryable_reclaim", 1, state.Apply.Completed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedRetryableQuiescence+time.Minute)

	unheld := leasedOperationFor(t, store, parent, "region-a")
	backdateOperationHeartbeat(t, store, unheld, storage.ApplyLeaseStaleAfter+time.Minute)
	task := createRetryableReapTask(t, store, parent, "task_reap_retryable_reclaim", "users", state.Task.FailedRetryable, "copy failed")
	attachTaskToOperation(t, store, task.TaskIdentifier, unheld)

	// The scan selected the row; before the write lands, a peer reclaims the
	// stale operation and starts heartbeating it.
	stampOperationLease(t, unheld, "peer-driver", "peer-token")

	settled, err := store.tasks.reapStrandedRetryableTask(ctx, task)
	require.NoError(t, err)
	assert.False(t, settled, "a driver took the operation after the scan, so the retry is theirs to finish")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.FailedRetryable)
}

// The lease is read per operation, not per apply, which is the whole point of
// reading it under fan-out: one deployment's drive can be live while another
// deployment's rows are genuinely stranded under the same parent. A lease keeps
// its own operation's rows and must not shield a sibling's, or the reaper would
// stop repairing an abandoned deployment for as long as any sibling lives.
func TestTaskStore_ReapStrandedActive_LeaseCoversOnlyItsOwnOperationsRows(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_fanout_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_fanout", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)

	held := leasedOperationFor(t, store, parent, "region-a")
	abandoned := leasedOperationFor(t, store, parent, "region-b")
	backdateOperationHeartbeat(t, store, abandoned, storage.ApplyLeaseStaleAfter+time.Minute)

	// Both rows are stale by every window the sweep applies, so the only thing
	// that can tell them apart is which operation each one belongs to.
	live := createRetryableReapTask(t, store, parent, "task_reap_fanout_live", "users", state.Task.Running, "")
	attachTaskToOperation(t, store, live.TaskIdentifier, held)
	backdateTaskUpdatedAt(t, live.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	stranded := createRetryableReapTask(t, store, parent, "task_reap_fanout_stranded", "orders", state.Task.Running, "")
	attachTaskToOperation(t, store, stranded.TaskIdentifier, abandoned)
	backdateTaskUpdatedAt(t, stranded.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	settled, err := store.tasks.reapStrandedActive(ctx, 10)
	require.NoError(t, err)
	require.Len(t, settled, 1, "the live deployment's lease speaks for its own rows and no others")
	assert.Equal(t, stranded.TaskIdentifier, settled[0].Task.TaskIdentifier)
	assertTaskState(t, store, stranded.TaskIdentifier, state.Task.Failed)
	assertTaskState(t, store, live.TaskIdentifier, state.Task.Running)
}

// The gate reads the lease with the claim path's own staleness window, so a
// heartbeat anywhere inside that window still holds the row. A driver
// heartbeats several times over the window's length, so a shorter window here
// would read a healthy driver as gone on nearly every pass; a longer one would
// hold rows a peer is already free to take.
func TestTaskStore_ReapStrandedActive_KeepsTaskWhoseHeartbeatIsInsideTheStalenessWindow(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_window_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_window", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)

	held := leasedOperationFor(t, store, parent, "region-a")
	task := createRetryableReapTask(t, store, parent, "task_reap_active_window", "users", state.Task.Running, "")
	attachTaskToOperation(t, store, task.TaskIdentifier, held)
	backdateTaskUpdatedAt(t, task.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	// A heartbeat old enough to look idle, but well inside the window a peer
	// would have to wait out before taking the operation.
	backdateOperationHeartbeat(t, store, held, storage.ApplyLeaseStaleAfter/2)

	settled, err := store.tasks.reapStrandedActive(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, settled, "a heartbeat inside the claim path's window still holds the operation")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Running)

	// One second past the window is where the claim path would let a peer take
	// it, and that is where the row becomes the reaper's.
	backdateOperationHeartbeat(t, store, held, storage.ApplyLeaseStaleAfter+time.Second)

	settled, err = store.tasks.reapStrandedActive(ctx, 10)
	require.NoError(t, err)
	require.Len(t, settled, 1, "past the window the lease no longer speaks for the row")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Failed)
}

// An operation with no lease owner is nobody's, however recently it was written.
// The operation reaper settles a released operation with its own NOW() stamp, so
// a fresh timestamp on an unowned row is routine, and reading it as a live lease
// would strand that operation's task rows behind a driver that does not exist.
func TestTaskStore_ReapStrandedActive_ReapsTaskWhoseOperationHasNoLeaseOwner(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_unowned_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_unowned", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)

	unowned := leasedOperationFor(t, store, parent, "region-a")
	clearOperationLeaseOwner(t, unowned)
	task := createRetryableReapTask(t, store, parent, "task_reap_active_unowned", "users", state.Task.Running, "")
	attachTaskToOperation(t, store, task.TaskIdentifier, unowned)
	backdateTaskUpdatedAt(t, task.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	settled, err := store.tasks.reapStrandedActive(ctx, 10)
	require.NoError(t, err)
	require.Len(t, settled, 1, "an unowned operation holds nothing, whatever its timestamp says")
	assertTaskState(t, store, task.TaskIdentifier, state.Task.Failed)
}

// The gate is asserted on the scan as well as on the guarded write, so a leased
// row never spends the sweep's limit. Asserting it only on the write would
// produce the same outcome per row and hide that: the scan would fill its budget
// with rows the write then refuses, leaving a genuinely stranded row behind them
// for a later pass.
func TestTaskStore_ReapStrandedActive_LeasedRowDoesNotSpendTheScanLimit(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_active_budget_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_active_budget", 1, state.Apply.Failed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedActiveParentQuiescence+time.Minute)

	held := leasedOperationFor(t, store, parent, "region-a")
	abandoned := leasedOperationFor(t, store, parent, "region-b")
	backdateOperationHeartbeat(t, store, abandoned, storage.ApplyLeaseStaleAfter+time.Minute)

	// The leased row is created first, so the sweep's created_at, id ordering
	// offers it before the stranded one.
	live := createRetryableReapTask(t, store, parent, "task_reap_budget_live", "users", state.Task.Running, "")
	attachTaskToOperation(t, store, live.TaskIdentifier, held)
	backdateTaskUpdatedAt(t, live.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	stranded := createRetryableReapTask(t, store, parent, "task_reap_budget_stranded", "orders", state.Task.Running, "")
	attachTaskToOperation(t, store, stranded.TaskIdentifier, abandoned)
	backdateTaskUpdatedAt(t, stranded.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	settled, err := store.tasks.reapStrandedActive(ctx, 1)
	require.NoError(t, err)
	require.Len(t, settled, 1, "the scan skips the leased row rather than spending its one slot on it")
	assert.Equal(t, stranded.TaskIdentifier, settled[0].Task.TaskIdentifier)
	assertTaskState(t, store, live.TaskIdentifier, state.Task.Running)
}

// The retryable sweep's scan carries the gate for the same reason.
func TestTaskStore_ReapStrandedRetryable_LeasedRowDoesNotSpendTheScanLimit(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)

	lock := createTestLock(t, store, "reap_retryable_budget_db", "mysql")
	parent := createTestApplyWithStateAndEnv(t, store, lock, "apply_reap_retryable_budget", 1, state.Apply.Completed, "staging")
	backdateApplyUpdatedAt(t, parent.ID, strandedRetryableQuiescence+time.Minute)

	held := leasedOperationFor(t, store, parent, "region-a")
	abandoned := leasedOperationFor(t, store, parent, "region-b")
	backdateOperationHeartbeat(t, store, abandoned, storage.ApplyLeaseStaleAfter+time.Minute)

	live := createRetryableReapTask(t, store, parent, "task_reap_rbudget_live", "users", state.Task.FailedRetryable, "copy failed")
	attachTaskToOperation(t, store, live.TaskIdentifier, held)

	stranded := createRetryableReapTask(t, store, parent, "task_reap_rbudget_stranded", "orders", state.Task.FailedRetryable, "copy failed")
	attachTaskToOperation(t, store, stranded.TaskIdentifier, abandoned)

	settled, err := store.tasks.reapStrandedRetryable(ctx, 1)
	require.NoError(t, err)
	require.Len(t, settled, 1, "the scan skips the leased row rather than spending its one slot on it")
	assert.Equal(t, stranded.TaskIdentifier, settled[0].Task.TaskIdentifier)
	assertTaskState(t, store, live.TaskIdentifier, state.Task.FailedRetryable)
}
