//go:build integration

package sqlstore

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// insertPlacedOperation inserts a pending work operation of the apply on the
// given placement and returns its id.
func insertPlacedOperation(t *testing.T, store *Storage, applyID int64, operationKey, placement string) int64 {
	t.Helper()
	id, err := store.ApplyOperations().Insert(t.Context(), &storage.ApplyOperation{
		ApplyID: applyID, Deployment: "region-a",
		OperationKey:  operationKey,
		OperationKind: storage.ApplyOperationKindWork,
		Placement:     placement,
	})
	require.NoError(t, err)
	return id
}

// drainOperationClaims claims the way the driver pool does, each claim leaving
// its row running, until no operation is claimable. limit bounds the loop above
// any correct result.
func drainOperationClaims(t *testing.T, store *Storage, limit int) []*storage.ApplyOperation {
	t.Helper()
	var claimed []*storage.ApplyOperation
	for range limit {
		got, err := store.ApplyOperations().FindNextApplyOperation(t.Context(), "test-operator")
		require.NoError(t, err)
		if got == nil {
			return claimed
		}
		claimed = append(claimed, got)
	}
	t.Fatalf("still claiming after %d claims", limit)
	return nil
}

func claimsByPlacement(claimed []*storage.ApplyOperation) map[string]int {
	counts := map[string]int{}
	for _, op := range claimed {
		counts[op.Placement]++
	}
	return counts
}

// A sharded apply whose shards sit on two hosts copies one shard per host at
// a time, however much room the driver cap leaves. Shards with no placement
// are not limited. When a host's copy finishes, the next shard on that host
// becomes claimable, so every shard is eventually driven.
func TestApplyOperationStore_FindNextApplyOperation_OneCopyPerPlacement(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB, storage.WithMaxDriversPerApply(8))

	lock := createTestLock(t, store, "placeddb", "mysql")
	apply := createTestApply(t, store, lock, "apply_op_placement", 1)
	hostA := []int64{
		insertPlacedOperation(t, store, apply.ID, "commerce/-40/orders", "host-a"),
		insertPlacedOperation(t, store, apply.ID, "commerce/40-80/orders", "host-a"),
		insertPlacedOperation(t, store, apply.ID, "commerce/80-c0/orders", "host-a"),
	}
	insertPlacedOperation(t, store, apply.ID, "commerce/c0-e0/orders", "host-b")
	insertPlacedOperation(t, store, apply.ID, "commerce/e0-/orders", "host-b")
	insertPlacedOperation(t, store, apply.ID, "customer/-80/users", "")
	insertPlacedOperation(t, store, apply.ID, "customer/80-/users", "")

	first := drainOperationClaims(t, store, 10)
	assert.Equal(t, map[string]int{"host-a": 1, "host-b": 1, "": 2}, claimsByPlacement(first),
		"each host copies one shard at a time; shards with no placement all start")

	var copyingOnA *storage.ApplyOperation
	for _, op := range first {
		if op.Placement == "host-a" {
			copyingOnA = op
		}
	}
	require.NotNil(t, copyingOnA)
	assert.Contains(t, hostA, copyingOnA.ID)
	require.NoError(t, store.ApplyOperations().UpdateState(ctx, copyingOnA.ID, state.ApplyOperation.Completed))

	next := drainOperationClaims(t, store, 10)
	require.Len(t, next, 1, "finishing host-a's copy frees host-a for exactly one more shard")
	assert.Equal(t, "host-a", next[0].Placement)
	assert.Contains(t, hostA, next[0].ID)
	assert.NotEqual(t, copyingOnA.ID, next[0].ID)
}

// The driver cap still bounds the apply when it is below the number of
// placements: the apply runs the cap's worth of copies, each on a different
// placement, rather than two on one host while another host sits idle.
func TestApplyOperationStore_FindNextApplyOperation_DriverCapBoundsPlacements(t *testing.T) {
	clearTables(t)
	store := NewMySQL(testDB, storage.WithMaxDriversPerApply(2))

	lock := createTestLock(t, store, "cappeddb", "mysql")
	apply := createTestApply(t, store, lock, "apply_op_placement_cap", 1)
	for _, host := range []string{"host-a", "host-b", "host-c"} {
		insertPlacedOperation(t, store, apply.ID, "commerce/"+host+"-1/orders", host)
		insertPlacedOperation(t, store, apply.ID, "commerce/"+host+"-2/orders", host)
	}

	claimed := drainOperationClaims(t, store, 10)
	require.Len(t, claimed, 2, "the apply runs the driver cap's worth of copies")
	for placement, copies := range claimsByPlacement(claimed) {
		assert.Equal(t, 1, copies, "placement %q runs one copy", placement)
	}
}

// A shard waiting for its cutover has finished copying, so it no longer holds
// its placement: the next shard on that host starts its copy.
func TestApplyOperationStore_FindNextApplyOperation_CutoverWaitFreesPlacement(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB, storage.WithMaxDriversPerApply(8))

	lock := createTestLock(t, store, "cutoverdb", "mysql")
	apply := createTestApply(t, store, lock, "apply_op_placement_cutover", 1)
	copied := insertPlacedOperation(t, store, apply.ID, "commerce/-80/orders", "host-a")
	waiting := insertPlacedOperation(t, store, apply.ID, "commerce/80-/orders", "host-a")
	require.NoError(t, store.ApplyOperations().UpdateState(ctx, copied, state.ApplyOperation.WaitingForCutover))

	claimed := drainOperationClaims(t, store, 5)
	require.Len(t, claimed, 1)
	assert.Equal(t, waiting, claimed[0].ID)
}

// insertOperationTask records one table of the operation in the given task
// state and returns the task's identifier.
func insertOperationTask(t *testing.T, store *Storage, apply *storage.Apply, operationID int64, table, taskState string) string {
	t.Helper()
	now := time.Now()
	identifier := "task_" + table
	_, err := store.Tasks().Create(t.Context(), &storage.Task{
		TaskIdentifier: identifier, ApplyID: apply.ID, ApplyOperationID: &operationID, PlanID: apply.PlanID,
		Database: apply.Database, DatabaseType: apply.DatabaseType, Environment: apply.Environment, Engine: apply.Engine,
		TableName: table, State: taskState, Options: []byte("{}"), CreatedAt: now, UpdatedAt: now,
	})
	require.NoError(t, err)
	return identifier
}

// Under a manual deferred cutover the driver keeps its claim while the shard
// waits for the operator, so the operation stays running. Its table has
// finished copying, though, so the shard that shares its host starts its copy
// and both shards can reach the cutover. While the table is still copying,
// the second shard waits.
func TestApplyOperationStore_FindNextApplyOperation_DeferredCutoverFreesPlacement(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB, storage.WithMaxDriversPerApply(8))

	lock := createTestLock(t, store, "deferreddb", "mysql")
	apply := createTestApply(t, store, lock, "apply_op_placement_deferred", 1)
	insertPlacedOperation(t, store, apply.ID, "commerce/-80/orders", "host-a")
	insertPlacedOperation(t, store, apply.ID, "commerce/80-/orders", "host-a")

	first := drainOperationClaims(t, store, 5)
	require.Len(t, first, 1)
	copying := first[0]
	taskID := insertOperationTask(t, store, apply, copying.ID, "orders", state.Task.Running)
	assert.Empty(t, drainOperationClaims(t, store, 5), "the second shard waits while the first copies")

	task, err := store.Tasks().Get(ctx, taskID)
	require.NoError(t, err)
	require.NotNil(t, task)
	task.State = state.Task.WaitingForCutover
	require.NoError(t, store.Tasks().Update(ctx, task))
	held, err := store.ApplyOperations().Get(ctx, copying.ID)
	require.NoError(t, err)
	require.NotNil(t, held)
	require.Equal(t, state.ApplyOperation.Running, held.State, "the held claim leaves the operation running")

	next := drainOperationClaims(t, store, 5)
	require.Len(t, next, 1, "the parked shard frees host-a for the other shard")
	assert.NotEqual(t, copying.ID, next[0].ID)
	assert.Equal(t, "host-a", next[0].Placement)
}

// A copy whose driver died keeps running on its host, so its placement stays
// held until crash recovery re-leases it. Recovery itself is never held back
// by the placement, even when two copies already share one host, so neither
// can strand the other.
func TestApplyOperationStore_FindNextApplyOperation_StaleCopyHoldsPlacementUntilRecovered(t *testing.T) {
	clearTables(t)
	ctx := t.Context()
	store := NewMySQL(testDB, storage.WithMaxDriversPerApply(8))

	lock := createTestLock(t, store, "staledb", "mysql")
	apply := createTestApply(t, store, lock, "apply_op_placement_stale", 1)
	staleFirst := insertPlacedOperation(t, store, apply.ID, "commerce/-40/orders", "host-a")
	staleSecond := insertPlacedOperation(t, store, apply.ID, "commerce/40-80/orders", "host-a")
	pending := insertPlacedOperation(t, store, apply.ID, "commerce/80-/orders", "host-a")
	for _, id := range []int64{staleFirst, staleSecond} {
		require.NoError(t, store.ApplyOperations().MarkStarted(ctx, id))
		backdateOperationHeartbeat(t, store, id, 2*time.Minute)
	}

	claimed := drainOperationClaims(t, store, 5)
	recovered := map[int64]bool{}
	for _, op := range claimed {
		recovered[op.ID] = true
	}
	assert.Equal(t, map[int64]bool{staleFirst: true, staleSecond: true}, recovered,
		"both stale copies are recovered, and the pending shard waits for host-a")
	assert.False(t, recovered[pending])
}
