//go:build integration

package sqlstore

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

func TestMySQLFewestHeldFirst(t *testing.T) {
	newStore := func(t *testing.T) *Storage {
		clearTables(t)
		return NewMySQL(testDB, storage.WithMaxDriversPerApply(4))
	}
	testFewestHeldFirst(t, newStore)
	testFewestHeldFirstExemptions(t, newStore)
}

func TestPostgresFewestHeldFirst(t *testing.T) {
	db, _, _ := startStoragePostgres(t, "fewest_held_first")
	applyPostgresTestSchema(t, db)
	newStore := func(t *testing.T) *Storage {
		clearPostgresTables(t, db)
		return NewPostgres(db, storage.WithMaxDriversPerApply(4))
	}
	testFewestHeldFirst(t, newStore)
	testFewestHeldFirstExemptions(t, newStore)
}

// testFewestHeldFirst covers which apply a freed driver goes to when several
// applies have shards waiting for one, on both dialects. Each apply's
// max_drivers_per_apply is four.
func testFewestHeldFirst(t *testing.T, newStore func(*testing.T) *Storage) {
	// Three databases' applies run at once. The oldest already holds three
	// drivers, the next holds one, and the newest holds none, and each has a
	// shard waiting. Oldest first, every freed driver would go to the oldest
	// until it reached its cap. Instead each goes to the apply holding the
	// fewest: the newest, then the next, and only then the oldest.
	t.Run("a freed driver goes to the apply holding the fewest drivers", func(t *testing.T) {
		store := newStore(t)
		oldest := seedHeldApply(t, store, 3, 3*time.Minute)
		middle := seedHeldApply(t, store, 1, 2*time.Minute)
		newest := seedHeldApply(t, store, 0, time.Minute)

		assert.Equal(t, []int64{newest.ID, middle.ID, oldest.ID}, claimApplyOrder(t, store, 3))
	})

	// Without the option the same applies are claimed oldest first.
	t.Run("without it a freed driver goes to the oldest apply", func(t *testing.T) {
		store := newStore(t)
		oldest := seedHeldApply(t, store, 3, 3*time.Minute)
		seedHeldApply(t, store, 0, time.Minute)

		claimed := claimOne(t, store)
		assert.Equal(t, oldest.ID, claimed.ApplyID)
	})

	// Two applies hold the same number of drivers, so the older one goes first.
	t.Run("applies holding the same number of drivers go oldest first", func(t *testing.T) {
		store := newStore(t)
		older := seedHeldApply(t, store, 2, 2*time.Minute)
		seedHeldApply(t, store, 2, time.Minute)

		claimed := claimOne(t, store, storage.ClaimFewestHeldFirst())
		assert.Equal(t, older.ID, claimed.ApplyID)
	})

	// The ceiling shares the start arms' gate with a deployment's own cap, so
	// both bind together. The deployment runs two operations of one apply at
	// once. The oldest apply already runs two there and never starts its
	// waiting shard, while the other two take their turns fewest first.
	t.Run("the ceiling holds alongside a deployment's own cap", func(t *testing.T) {
		store := newStore(t)
		seedHeldApply(t, store, 2, 3*time.Minute)
		middle := seedHeldApply(t, store, 1, 2*time.Minute)
		newest := seedHeldApply(t, store, 0, time.Minute)
		deploymentCap := storage.CapDeploymentDrivers(storage.DeploymentDriverCap{Deployment: "region-a", Environment: "production", MaxDriversPerApply: 2})

		claimed := []int64{
			claimOne(t, store, deploymentCap, storage.ClaimFewestHeldFirst()).ApplyID,
			claimOne(t, store, deploymentCap, storage.ClaimFewestHeldFirst()).ApplyID,
		}
		assert.Equal(t, []int64{newest.ID, middle.ID}, claimed)
		none, err := store.ApplyOperations().FindNextApplyOperation(t.Context(), "driver-a", deploymentCap, storage.ClaimFewestHeldFirst())
		require.NoError(t, err)
		assert.Nil(t, none, "the oldest apply is at the deployment's cap")
	})

	// The ceiling also shares that gate with the one-copy-per-host gate. The
	// older apply copies a shard on host-a and has two more waiting, one on
	// host-a and one on host-b. The newer apply holds none and goes first. The
	// older apply then starts only its host-b shard, since host-a is busy.
	t.Run("the ceiling holds alongside one copy per host", func(t *testing.T) {
		ctx := t.Context()
		store := newStore(t)
		older := createQueueApply(t, store, "apply_held_placed", state.Apply.Running, false, 2*time.Minute)
		copying := insertPlacedOperation(t, store, older.ID, "shard-1", "host-a")
		_, err := store.db.ExecContext(ctx,
			"UPDATE apply_operations SET state = ?, lease_owner = 'holder', lease_token = 'holder-token', lease_acquired_at = NOW(), updated_at = NOW() WHERE id = ?",
			state.ApplyOperation.Running, copying)
		require.NoError(t, err)
		insertPlacedOperation(t, store, older.ID, "shard-2", "host-a")
		onHostB := insertPlacedOperation(t, store, older.ID, "shard-3", "host-b")
		newest := seedHeldApply(t, store, 0, time.Minute)

		assert.Equal(t, newest.ID, claimOne(t, store, storage.ClaimFewestHeldFirst()).ApplyID)
		assert.Equal(t, onHostB, claimOne(t, store, storage.ClaimFewestHeldFirst()).ID)
		none, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a", storage.ClaimFewestHeldFirst())
		require.NoError(t, err)
		assert.Nil(t, none, "host-a still runs the older apply's copy")
	})
}

// testFewestHeldFirstExemptions covers the claims that keep their oldest-first
// place whatever the apply holds, on both dialects, with the same cap.
func testFewestHeldFirstExemptions(t *testing.T, newStore func(*testing.T) *Storage) {
	// An operator cancels the oldest apply, which holds three drivers. The
	// cancel reaches it before the newer apply's shard starts, as it would
	// oldest first: delivering a stop or cancel takes no ceiling.
	t.Run("a cancel is delivered whatever the apply holds", func(t *testing.T) {
		store := newStore(t)
		busy := createQueueApply(t, store, "apply_held_cancelled", state.Apply.Stopped, false, 2*time.Minute)
		for _, shard := range []string{"shard-1", "shard-2", "shard-3"} {
			insertQueueOperation(t, store, busy, shard, state.ApplyOperation.Running, true)
		}
		stoppedID := insertQueueOperation(t, store, busy, "shard-4", state.ApplyOperation.Stopped, false)
		requestPendingControlOperation(t, store, busy.ID, storage.ControlOperationCancel)
		seedHeldApply(t, store, 0, time.Minute)

		claimed := claimOne(t, store, storage.ClaimFewestHeldFirst())
		assert.Equal(t, stoppedID, claimed.ID)
	})

	// An operator starts a stopped apply that still holds three drivers. Its
	// stopped shard resumes only after the newer apply, which holds none,
	// starts its shard: a resume starts work, so it waits its turn like a
	// first start.
	t.Run("a resumed shard takes its turn like a first start", func(t *testing.T) {
		store := newStore(t)
		resumed := createQueueApply(t, store, "apply_held_resumed", state.Apply.Stopped, false, 2*time.Minute)
		for _, shard := range []string{"shard-1", "shard-2", "shard-3"} {
			insertQueueOperation(t, store, resumed, shard, state.ApplyOperation.Running, true)
		}
		insertQueueOperation(t, store, resumed, "shard-4", state.ApplyOperation.Stopped, false)
		requestPendingControlOperation(t, store, resumed.ID, storage.ControlOperationStart)
		newest := seedHeldApply(t, store, 0, time.Minute)

		assert.Equal(t, []int64{newest.ID, resumed.ID}, claimApplyOrder(t, store, 2))
	})

	// A shard of an apply holding three drivers failed and waits to retry. The
	// retry starts its work again, so it waits its turn behind the newer
	// apply's shard, which holds none.
	t.Run("a retry takes its turn like a first start", func(t *testing.T) {
		store := newStore(t)
		retrying := createQueueApply(t, store, "apply_held_retrying", state.Apply.FailedRetryable, false, 2*time.Minute)
		for _, shard := range []string{"shard-1", "shard-2", "shard-3"} {
			insertQueueOperation(t, store, retrying, shard, state.ApplyOperation.Running, true)
		}
		insertQueueOperation(t, store, retrying, "shard-4", state.ApplyOperation.FailedRetryable, false)
		newest := seedHeldApply(t, store, 0, time.Minute)

		assert.Equal(t, []int64{newest.ID, retrying.ID}, claimApplyOrder(t, store, 2))
	})

	// The driver of one of an apply's shards died. Recovering that operation is
	// not a new start, so it keeps its place oldest first even though the apply
	// holds three drivers, ahead of a newer apply holding none and the newest
	// apply holding one.
	t.Run("an operation whose driver crashed is recovered whatever the apply holds", func(t *testing.T) {
		ctx := t.Context()
		store := newStore(t)
		crashed := createQueueApply(t, store, "apply_held_crashed", state.Apply.Running, false, 2*time.Minute)
		crashedID := insertQueueOperation(t, store, crashed, "shard-1", state.ApplyOperation.Running, true)
		backdateOperationLease(t, ctx, store, crashedID, 2*storage.ApplyLeaseStaleAfter)
		for _, shard := range []string{"shard-2", "shard-3", "shard-4"} {
			insertQueueOperation(t, store, crashed, shard, state.ApplyOperation.Running, true)
		}
		seedHeldApply(t, store, 0, time.Minute)
		seedHeldApply(t, store, 1, 30*time.Second)

		claimed := claimOne(t, store, storage.ClaimFewestHeldFirst())
		assert.Equal(t, crashedID, claimed.ID)
	})

	// An operator started the deferred deploy of an apply whose shards still
	// hold three drivers. Running that deploy carries out a person's command,
	// so it is not held behind the newer apply, which holds one driver and has
	// a shard waiting.
	t.Run("a deploy an operator started is not held back", func(t *testing.T) {
		store := newStore(t)
		deploying := createQueueApply(t, store, "apply_held_deploying", state.Apply.WaitingForDeploy, false, 2*time.Minute)
		for _, shard := range []string{"shard-1", "shard-2", "shard-3"} {
			insertQueueOperation(t, store, deploying, shard, state.ApplyOperation.Running, true)
		}
		insertQueueOperation(t, store, deploying, "shard-4", state.ApplyOperation.Running, false)
		requestPendingControlOperation(t, store, deploying.ID, storage.ControlOperationStart)
		seedHeldApply(t, store, 1, time.Minute)

		assert.Equal(t, deploying.ID, claimOne(t, store, storage.ClaimFewestHeldFirst()).ApplyID)
	})

	// The older apply defers its cutover, so its shards keep their drivers
	// until a person cuts it over, and it needs every shard running to get
	// there. It holds two drivers and has a shard waiting, and still gets the
	// freed driver ahead of a newer apply holding none and the newest apply
	// holding one.
	t.Run("an apply that defers its cutover is not held back", func(t *testing.T) {
		store := newStore(t)
		deferred := createQueueApply(t, store, "apply_held_deferred", state.Apply.Running, true, 2*time.Minute)
		insertQueueOperation(t, store, deferred, "shard-1", state.ApplyOperation.WaitingForCutover, true)
		insertQueueOperation(t, store, deferred, "shard-2", state.ApplyOperation.WaitingForCutover, true)
		waitingID := insertQueueOperation(t, store, deferred, "shard-3", state.ApplyOperation.Pending, false)
		seedHeldApply(t, store, 0, time.Minute)
		seedHeldApply(t, store, 1, 30*time.Second)

		claimed := claimOne(t, store, storage.ClaimFewestHeldFirst())
		assert.Equal(t, waitingID, claimed.ID)
	})
}

// claimOne claims one operation and requires that there was one to claim.
func claimOne(t *testing.T, store *Storage, opts ...storage.OperationClaimOption) *storage.ApplyOperation {
	t.Helper()
	claimed, err := store.ApplyOperations().FindNextApplyOperation(t.Context(), "driver-a", opts...)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	return claimed
}

// claimApplyOrder claims n operations with ClaimFewestHeldFirst and returns
// the apply each belongs to, in claim order.
func claimApplyOrder(t *testing.T, store *Storage, n int) []int64 {
	t.Helper()
	var order []int64
	for range n {
		order = append(order, claimOne(t, store, storage.ClaimFewestHeldFirst()).ApplyID)
	}
	return order
}

// seedHeldApply creates a running apply created age ago that holds held
// drivers, one running shard each, and has one shard waiting to start.
func seedHeldApply(t *testing.T, store *Storage, held int, age time.Duration) *storage.Apply {
	t.Helper()
	name := fmt.Sprintf("apply_held_%d_%s", held, age)
	apply := createQueueApply(t, store, name, state.Apply.Running, false, age)
	shards := []string{"shard-1", "shard-2", "shard-3", "shard-4"}
	for _, shard := range shards[:held] {
		insertQueueOperation(t, store, apply, shard, state.ApplyOperation.Running, true)
	}
	insertQueueOperation(t, store, apply, shards[held], state.ApplyOperation.Pending, false)
	return apply
}
