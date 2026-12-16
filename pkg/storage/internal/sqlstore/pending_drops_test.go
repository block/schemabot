//go:build integration

package sqlstore

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/storagetest"
)

// TestPendingDropStore_StaleLeaseIsTakenOver verifies on MySQL that a driver
// that stopped heartbeating gives its pending drop up to the next claim.
func TestPendingDropStore_StaleLeaseIsTakenOver(t *testing.T) {
	clearTables(t)
	storagetest.TestStalePendingDropLeaseIsTakenOver(t, NewMySQL(testDB), func(t *testing.T, pendingDropID int64) {
		t.Helper()
		_, err := testDB.ExecContext(t.Context(), `
			UPDATE pending_drops SET lease_heartbeat = NOW() - INTERVAL ? SECOND
			WHERE id = ?
		`, int64(storage.ApplyLeaseStaleAfter.Seconds())+1, pendingDropID)
		require.NoError(t, err)
	})
}

// TestPendingDropStore_ExpiryClaimSkipsADropWithAnOpenRequest verifies on
// MySQL that a drop with an open request is never claimed for expiry.
func TestPendingDropStore_ExpiryClaimSkipsADropWithAnOpenRequest(t *testing.T) {
	clearTables(t)
	storagetest.TestExpiryClaimSkipsADropWithAnOpenRequest(t, NewMySQL(testDB), func(t *testing.T, pendingDropID int64) {
		t.Helper()
		_, err := testDB.ExecContext(t.Context(), `UPDATE pending_drops SET request = ? WHERE id = ?`,
			storage.PendingDropRequestRestore, pendingDropID)
		require.NoError(t, err)
	})
}

// An expiry claim reads only the drops that still have a quarantined copy,
// so a long history of settled drops costs it nothing: MySQL finds the
// quarantined copies on the copy state index instead of walking every drop
// by its key.
func TestMySQLPendingDropExpiryClaimStaysIndexed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), planGuardDeadline)
	defer cancel()
	clearTables(t)
	seedPendingDropHistory(ctx, t, storage.PendingDropTargetQuarantined, storage.PendingDropTargetDropped)

	query, args, err := claimablePendingDropQuery(MySQLDialect{}, storage.PendingDropArmExpiry, 0)
	require.NoError(t, err)
	plan := explainPlan(ctx, t, testDB, "FORMAT=TREE "+query, args...)
	assert.Contains(t, plan, "using idx_pending_drop_target_state",
		"the claim must find the quarantined copies on the copy state index: %s", plan)
	assert.NotContains(t, plan, "Index scan on d using PRIMARY",
		"the claim must not walk every drop by its key: %s", plan)
}

// seedPendingDropHistory writes a long history of completed applies, each
// with one drop whose copy is in settled, except the newest drop's copy,
// which is in live. Every drop has its apply, as in real storage, so a plan
// that starts from the applies is no cheaper than it would be there. It
// truncates the tables first: rows a DELETE left are counted by InnoDB's
// index statistics until purge runs, and they would skew the plan.
func seedPendingDropHistory(ctx context.Context, t *testing.T, live, settled storage.PendingDropTargetState) {
	t.Helper()
	conn, err := testDB.Conn(ctx)
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	for _, table := range []string{"pending_drop_targets", "pending_drops", "applies"} {
		_, err = conn.ExecContext(ctx, "TRUNCATE TABLE `"+table+"`")
		require.NoError(t, err)
	}
	_, err = conn.ExecContext(ctx, "SET SESSION cte_max_recursion_depth = 100000")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `
		INSERT INTO applies (id, apply_identifier, lock_id, plan_id, database_name, database_type, repository, pull_request, environment, engine, state, options)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 20000)
		SELECT n, CONCAT('apply-', n), n, n, 'shop', 'mysql', 'org/repo', n, 'production', 'spirit', ?, '{}'
		FROM seq`, state.Apply.Completed)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `
		INSERT INTO pending_drops (drop_identifier, apply_id, database_name, database_type, environment, schema_name, table_name)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 20000)
		SELECT CONCAT('drop-', n), n, 'shop', 'mysql', 'production', 'shop', CONCAT('t_', n)
		FROM seq`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `
		INSERT INTO pending_drop_targets (pending_drop_id, deployment, target, state)
		SELECT id, 'primary', 'db-a', IF(id = 20000, ?, ?) FROM pending_drops`,
		live, settled)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "ANALYZE TABLE applies, pending_drops, pending_drop_targets")
	require.NoError(t, err)
}

// A confirm claim reads only the drops that still have an expected copy, so a
// long history of settled drops costs it nothing: MySQL finds the expected
// copies on the copy state index instead of walking every drop by its key.
func TestMySQLPendingDropConfirmClaimStaysIndexed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), planGuardDeadline)
	defer cancel()
	clearTables(t)
	seedPendingDropHistory(ctx, t, storage.PendingDropTargetExpected, storage.PendingDropTargetQuarantined)

	query, args, err := claimablePendingDropQuery(MySQLDialect{}, storage.PendingDropArmConfirm, 0)
	require.NoError(t, err)
	plan := explainPlan(ctx, t, testDB, "FORMAT=TREE "+query, args...)
	assert.Contains(t, plan, "using idx_pending_drop_target_state",
		"the claim must find the expected copies on the copy state index: %s", plan)
	assert.NotContains(t, plan, "Index scan on d using PRIMARY",
		"the claim must not walk every drop by its key: %s", plan)
}

// A reaper that ends a stranded DROP TABLE task records the copy the task
// moved, in the write that ends it. Here a grouped poll recorded
// `20261213040506789_orders` on the task, the driver went away, and the
// parent apply settled. The active reaper ends a running task with the
// parent's verdict, and the retryable reaper hardens a failed_retryable task
// to failed. Either way the copy's admitted row reads quarantined with the
// copy's name, so the confirm arm never reads the drop as one that moved
// nothing.
func TestPendingDropStore_ReapersRecordTheCopiesOfTheTasksTheyEnd(t *testing.T) {
	tests := []struct {
		name          string
		parentState   string
		taskState     string
		parentQuiet   time.Duration
		wantTaskState string
		reap          func(t *testing.T, store *Storage) []*storage.ReapedTask
	}{
		{
			name: "active reaper", parentState: state.Apply.Completed, taskState: state.Task.Running,
			parentQuiet: strandedActiveParentQuiescence, wantTaskState: state.Task.Completed,
			reap: func(t *testing.T, store *Storage) []*storage.ReapedTask {
				reaped, err := store.tasks.reapStrandedActive(t.Context(), 10)
				require.NoError(t, err)
				return reaped
			},
		},
		{
			name: "retryable reaper", parentState: state.Apply.Failed, taskState: state.Task.FailedRetryable,
			parentQuiet: strandedRetryableQuiescence, wantTaskState: state.Task.Failed,
			reap: func(t *testing.T, store *Storage) []*storage.ReapedTask {
				reaped, err := store.tasks.reapStrandedRetryable(t.Context(), 10)
				require.NoError(t, err)
				return reaped
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearTables(t)
			ctx := t.Context()
			store := NewMySQL(testDB)
			lock := createTestLock(t, store, "pd_reap_db", "mysql")
			apply := &storage.Apply{
				ApplyIdentifier: "apply-pd-reap", LockID: lock.ID, PlanID: 1,
				Database: lock.DatabaseName, DatabaseType: lock.DatabaseType,
				Repository: lock.Repository, PullRequest: lock.PullRequest,
				Environment: "staging", Deployment: "primary", Engine: storage.EngineSpirit,
				State: tt.parentState, RecordsPendingDrops: true,
			}
			now := time.Now()
			task := &storage.Task{
				TaskIdentifier: "task-pd-reap", PlanID: 1,
				Database: lock.DatabaseName, DatabaseType: lock.DatabaseType, Engine: storage.EngineSpirit,
				Repository: lock.Repository, PullRequest: lock.PullRequest, Environment: "staging",
				State: tt.taskState, Namespace: "shop", TableName: "orders",
				DDL: "DROP TABLE `orders`", DDLAction: "drop", CreatedAt: now, UpdatedAt: now,
			}
			applyID, err := store.Applies().CreateWithGroupedOperations(ctx, apply, []*storage.ApplyOperationWithTasks{{
				Operation: &storage.ApplyOperation{Deployment: "primary", Target: "db-a", State: state.ApplyOperation.Pending},
				Tasks:     []*storage.Task{task},
			}})
			require.NoError(t, err)

			stored, err := store.Tasks().Get(ctx, "task-pd-reap")
			require.NoError(t, err)
			stored.MovedCopies = []engine.MovedCopy{{
				SourceNamespace: "shop", SourceTable: "orders", QuarantineNamespace: "_pending_drops",
				QuarantineTable: "20261213040506789_orders",
				DropID:          engine.PendingDropID("apply-pd-reap", "shop", "orders"),
			}}
			require.NoError(t, store.Tasks().Update(ctx, stored))
			backdateApplyUpdatedAt(t, applyID, tt.parentQuiet+time.Minute)
			backdateTaskUpdatedAt(t, "task-pd-reap", strandedActiveTaskQuiescence+time.Minute)

			reaped := tt.reap(t, store)
			require.Len(t, reaped, 1)
			assertTaskState(t, store, "task-pd-reap", tt.wantTaskState)

			drops, err := store.PendingDrops().ListByApply(ctx, applyID)
			require.NoError(t, err)
			require.Len(t, drops, 1)
			copies, err := store.PendingDrops().ListTargets(ctx, drops[0].ID)
			require.NoError(t, err)
			require.Len(t, copies, 1)
			assert.Equal(t, storage.PendingDropTargetQuarantined, copies[0].State, "the reaper's write records the copy the task moved")
			assert.Equal(t, "20261213040506789_orders", copies[0].QuarantineTable)
		})
	}
}

// A stranded DROP TABLE task whose copy cannot be recorded stays as it is,
// and the reaper still settles the tasks behind it. Here the task stores a
// copy whose name is longer than the copy column holds, so recording it fails
// on every pass. The active reaper leaves that task running and its copy row
// expected, logs why, and settles an unrelated stranded task under the same
// parent.
func TestPendingDropStore_ReaperSkipsATaskWhoseCopyCannotBeRecorded(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB)
	lock := createTestLock(t, store, "pd_reap_skip_db", "mysql")
	apply := &storage.Apply{
		ApplyIdentifier: "apply-pd-reap-skip", LockID: lock.ID, PlanID: 1,
		Database: lock.DatabaseName, DatabaseType: lock.DatabaseType,
		Repository: lock.Repository, PullRequest: lock.PullRequest,
		Environment: "staging", Deployment: "primary", Engine: storage.EngineSpirit,
		State: state.Apply.Completed, RecordsPendingDrops: true,
	}
	now := time.Now()
	dropTask := &storage.Task{
		TaskIdentifier: "task-pd-reap-skip", PlanID: 1,
		Database: lock.DatabaseName, DatabaseType: lock.DatabaseType, Engine: storage.EngineSpirit,
		Repository: lock.Repository, PullRequest: lock.PullRequest, Environment: "staging",
		State: state.Task.Running, Namespace: "shop", TableName: "orders",
		DDL: "DROP TABLE `orders`", DDLAction: "drop", CreatedAt: now, UpdatedAt: now,
	}
	applyID, err := store.Applies().CreateWithGroupedOperations(ctx, apply, []*storage.ApplyOperationWithTasks{{
		Operation: &storage.ApplyOperation{Deployment: "primary", Target: "db-a", State: state.ApplyOperation.Pending},
		Tasks:     []*storage.Task{dropTask},
	}})
	require.NoError(t, err)
	apply.ID = applyID

	stored, err := store.Tasks().Get(ctx, "task-pd-reap-skip")
	require.NoError(t, err)
	stored.MovedCopies = []engine.MovedCopy{{
		SourceNamespace: "shop", SourceTable: "orders", QuarantineNamespace: "_pending_drops",
		QuarantineTable: "20261213040506789_" + strings.Repeat("o", 64),
		DropID:          engine.PendingDropID("apply-pd-reap-skip", "shop", "orders"),
	}}
	require.NoError(t, store.Tasks().Update(ctx, stored), "a running task records no copy yet")
	other := createRetryableReapTask(t, store, apply, "task-pd-reap-other", "users", state.Task.Running, "")
	backdateApplyUpdatedAt(t, applyID, strandedActiveParentQuiescence+time.Minute)
	backdateTaskUpdatedAt(t, "task-pd-reap-skip", strandedActiveTaskQuiescence+2*time.Minute)
	backdateTaskUpdatedAt(t, other.TaskIdentifier, strandedActiveTaskQuiescence+time.Minute)

	reaped, err := store.tasks.reapStrandedActive(ctx, 10)
	require.NoError(t, err, "one task's unrecordable copy does not fail the pass")
	require.Len(t, reaped, 1)
	assert.Equal(t, other.TaskIdentifier, reaped[0].Task.TaskIdentifier)
	assertTaskState(t, store, "task-pd-reap-skip", state.Task.Running)
	assertTaskState(t, store, other.TaskIdentifier, state.Task.Completed)

	drops, err := store.PendingDrops().ListByApply(ctx, applyID)
	require.NoError(t, err)
	require.Len(t, drops, 1)
	copies, err := store.PendingDrops().ListTargets(ctx, drops[0].ID)
	require.NoError(t, err)
	require.Len(t, copies, 1)
	assert.Equal(t, storage.PendingDropTargetExpected, copies[0].State, "the task's end rolled back with its copy")
}
