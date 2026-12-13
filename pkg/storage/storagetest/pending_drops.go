package storagetest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// TestPendingDrops runs the pending drop store's parity suite.
func TestPendingDrops(t *testing.T, h Harness) {
	// An apply admitted with three operations, two of which drop
	// `shop.orders` and one of which also drops `shop.refunds`, writes one
	// drop per table and one expected copy per operation that runs it. A
	// third operation, on another deployment, drops `audit.orders`, which is
	// a drop of its own because its schema differs. The ALTER writes
	// nothing, and a second task of one operation adds no copy.
	t.Run("AdmissionWritesOneDropPerTableAndOneCopyPerOperation", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		apply := pendingDropApply(t, store, "apply-pd-admit", state.Apply.Pending)
		groups := []*storage.ApplyOperationWithTasks{
			pendingDropGroup("primary", "db-a", "-80", dropTask(apply, "t-a1", "shop", "orders", state.Task.Pending), dropTask(apply, "t-a2", "shop", "orders", state.Task.Pending)),
			pendingDropGroup("primary", "db-b", "80-", dropTask(apply, "t-b1", "shop", "orders", state.Task.Pending), dropTask(apply, "t-b2", "shop", "refunds", state.Task.Pending)),
			pendingDropGroup("eu", "db-c", "", newTask(apply, "t-c1", "users", time.Now()), dropTask(apply, "t-c2", "audit", "orders", state.Task.Pending)),
		}
		applyID := createAdmitted(t, store, apply, groups)

		drops, err := store.PendingDrops().ListByApply(ctx, applyID)
		require.NoError(t, err)
		require.Len(t, drops, 3)
		audit, orders, refunds := drops[0], drops[1], drops[2]

		assert.Equal(t, engine.PendingDropID("apply-pd-admit", "shop", "orders"), orders.DropIdentifier)
		assert.Equal(t, "shop", orders.SchemaName)
		assert.Equal(t, "orders", orders.TableName)
		assert.Equal(t, applyID, orders.ApplyID)
		assert.Equal(t, "pd_db", orders.Database)
		assert.Equal(t, storage.DatabaseTypeMySQL, orders.DatabaseType)
		assert.Equal(t, "staging", orders.Environment)
		assert.Equal(t, storage.PendingDropRequestNone, orders.Request)
		assert.Empty(t, orders.LeaseToken)
		assert.Equal(t, engine.PendingDropID("apply-pd-admit", "shop", "refunds"), refunds.DropIdentifier)
		assert.Equal(t, engine.PendingDropID("apply-pd-admit", "audit", "orders"), audit.DropIdentifier)
		assert.NotEqual(t, orders.DropIdentifier, audit.DropIdentifier)

		copies, err := store.PendingDrops().ListTargets(ctx, orders.ID)
		require.NoError(t, err)
		require.Len(t, copies, 2, "two operations drop orders, so it has two copies")
		assert.Equal(t, [2]string{"db-a", "-80"}, [2]string{copies[0].Target, copies[0].OperationKey})
		assert.Equal(t, [2]string{"db-b", "80-"}, [2]string{copies[1].Target, copies[1].OperationKey})
		for _, c := range copies {
			assert.Equal(t, "primary", c.Deployment)
			assert.Equal(t, storage.PendingDropTargetExpected, c.State)
			assert.Empty(t, c.QuarantineTable)
			assert.Nil(t, c.QuarantinedAt)
		}

		copies, err = store.PendingDrops().ListTargets(ctx, refunds.ID)
		require.NoError(t, err)
		require.Len(t, copies, 1)
		assert.Equal(t, "db-b", copies[0].Target)

		copies, err = store.PendingDrops().ListTargets(ctx, audit.ID)
		require.NoError(t, err)
		require.Len(t, copies, 1)
		assert.Equal(t, [2]string{"eu", "db-c"}, [2]string{copies[0].Deployment, copies[0].Target})

		got, err := store.PendingDrops().Get(ctx, orders.DropIdentifier)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, orders.ID, got.ID)
		missing, err := store.PendingDrops().Get(ctx, "drop-0000000000000000")
		require.NoError(t, err)
		assert.Nil(t, missing)
	})

	// A data plane creates its own apply for a dispatched operation without
	// the admission flag, and that apply writes no drops: only the plane that
	// admits an apply drives its drops.
	t.Run("AnApplyNotAdmittedHereWritesNoDrops", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		apply := pendingDropApply(t, store, "apply-pd-dispatched", state.Apply.Pending)
		apply.RecordsPendingDrops = false
		applyID, err := store.Applies().CreateWithGroupedOperations(ctx, apply, []*storage.ApplyOperationWithTasks{
			pendingDropGroup("primary", "db-a", "", dropTask(apply, "t-a1", "shop", "orders", state.Task.Pending)),
		})
		require.NoError(t, err)
		drops, err := store.PendingDrops().ListByApply(ctx, applyID)
		require.NoError(t, err)
		assert.Empty(t, drops)
	})

	// The confirm arm takes a drop only once its apply is settled and the
	// drop's own DROP TABLE tasks are terminal. A pending, running, or
	// stopped apply is not settled; a settled apply whose drop task still
	// runs is not quiet.
	t.Run("ConfirmClaimWaitsForASettledApplyAndTerminalDropTasks", func(t *testing.T) {
		ctx := t.Context()
		cases := []struct {
			name       string
			applyState string
			taskState  string
			claimable  bool
		}{
			{name: "pending apply", applyState: state.Apply.Pending, taskState: state.Task.Pending},
			{name: "stopped apply", applyState: state.Apply.Stopped, taskState: state.Task.Stopped},
			{name: "failed apply with the drop task still running", applyState: state.Apply.Failed, taskState: state.Task.Running},
			{name: "completed apply", applyState: state.Apply.Completed, taskState: state.Task.Completed, claimable: true},
			{name: "failed apply with the drop task failed", applyState: state.Apply.Failed, taskState: state.Task.Failed, claimable: true},
			{name: "cancelled apply", applyState: state.Apply.Cancelled, taskState: state.Task.Cancelled, claimable: true},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				store := h.NewStorage(t)
				apply := pendingDropApply(t, store, "apply-pd-confirm", tc.applyState)
				createAdmitted(t, store, apply, []*storage.ApplyOperationWithTasks{
					pendingDropGroup("primary", "db-a", "", dropTask(apply, "t-a1", "shop", "orders", tc.taskState)),
				})
				claimed, err := store.PendingDrops().ClaimNext(ctx, "driver-1", storage.PendingDropArmConfirm, 0)
				require.NoError(t, err)
				if !tc.claimable {
					assert.Nil(t, claimed)
					return
				}
				require.NotNil(t, claimed)
				assert.Equal(t, engine.PendingDropID("apply-pd-confirm", "shop", "orders"), claimed.DropIdentifier)
				assert.Equal(t, "driver-1", claimed.LeaseOwner)
				assert.NotEmpty(t, claimed.LeaseToken)
			})
		}
	})

	// A drop whose every copy is past expected has nothing to confirm.
	t.Run("ConfirmClaimSkipsADropWithNoExpectedCopy", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		drop, copies := claimedSettledDrop(t, store, "apply-pd-none-expected")
		copies[0].State = storage.PendingDropTargetNeverMoved
		require.NoError(t, store.PendingDrops().UpdateTarget(ctx, drop, copies[0]))
		require.NoError(t, store.PendingDrops().Release(ctx, drop))

		claimed, err := store.PendingDrops().ClaimNext(ctx, "driver-2", storage.PendingDropArmConfirm, 0)
		require.NoError(t, err)
		assert.Nil(t, claimed)
	})

	// A claim takes the lowest claimable ID above after, so a pass that
	// passes each claimed ID as the next after reaches every drop once.
	t.Run("ClaimTakesTheLowestIDAboveAfter", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		first, _ := claimedSettledDrop(t, store, "apply-pd-after-1")
		second, _ := claimedSettledDrop(t, store, "apply-pd-after-2")
		require.Less(t, first.ID, second.ID)
		require.NoError(t, store.PendingDrops().Release(ctx, first))
		require.NoError(t, store.PendingDrops().Release(ctx, second))

		claimed, err := store.PendingDrops().ClaimNext(ctx, "driver-2", storage.PendingDropArmConfirm, first.ID)
		require.NoError(t, err)
		require.NotNil(t, claimed, "the drop above after is claimable")
		assert.Equal(t, second.ID, claimed.ID, "a claim passes over the drops at or below after")
		require.NoError(t, store.PendingDrops().Release(ctx, claimed))

		claimed, err = store.PendingDrops().ClaimNext(ctx, "driver-2", storage.PendingDropArmConfirm, second.ID)
		require.NoError(t, err)
		assert.Nil(t, claimed, "no drop is above the last one")

		claimed, err = store.PendingDrops().ClaimNext(ctx, "driver-2", storage.PendingDropArmConfirm, 0)
		require.NoError(t, err)
		require.NotNil(t, claimed)
		assert.Equal(t, first.ID, claimed.ID, "a new pass starts from the lowest ID")
	})

	// A live lease keeps a second driver off the drop; releasing it hands
	// the drop to the next claim.
	t.Run("ALiveLeaseKeepsOtherDriversOff", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		drop, _ := claimedSettledDrop(t, store, "apply-pd-lease")

		second, err := store.PendingDrops().ClaimNext(ctx, "driver-2", storage.PendingDropArmConfirm, 0)
		require.NoError(t, err)
		assert.Nil(t, second, "a held drop is not claimable")

		require.NoError(t, store.PendingDrops().Heartbeat(ctx, drop))
		require.NoError(t, store.PendingDrops().Release(ctx, drop))
		second, err = store.PendingDrops().ClaimNext(ctx, "driver-2", storage.PendingDropArmConfirm, 0)
		require.NoError(t, err)
		require.NotNil(t, second)
		assert.Equal(t, drop.ID, second.ID)
		assert.NotEqual(t, drop.LeaseToken, second.LeaseToken)

		// The first driver's lease is gone: its writes change nothing.
		require.ErrorIs(t, store.PendingDrops().Heartbeat(ctx, drop), storage.ErrPendingDropLeaseLost)
		copies, err := store.PendingDrops().ListTargets(ctx, drop.ID)
		require.NoError(t, err)
		copies[0].State = storage.PendingDropTargetMissing
		require.ErrorIs(t, store.PendingDrops().UpdateTarget(ctx, drop, copies[0]), storage.ErrPendingDropLeaseLost)
		require.NoError(t, store.PendingDrops().Release(ctx, drop), "releasing a lost lease leaves the new holder's lease alone")

		after, err := store.PendingDrops().ListTargets(ctx, drop.ID)
		require.NoError(t, err)
		assert.Equal(t, storage.PendingDropTargetExpected, after[0].State)
		held, err := store.PendingDrops().Get(ctx, drop.DropIdentifier)
		require.NoError(t, err)
		assert.Equal(t, second.LeaseToken, held.LeaseToken)
	})

	// Only the grouped create path records pending drops. Every other create
	// path refuses an apply that asks for them, and a dispatched plane's own
	// apply, which creates through CreateWithTasksAndOperations without the
	// flag, records none.
	t.Run("OnlyTheGroupedCreatePathRecordsPendingDrops", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		refusal := "pending drops are recorded only by CreateWithGroupedOperations"

		apply := pendingDropApply(t, store, "apply-pd-create", state.Apply.Pending)
		_, err := store.Applies().Create(ctx, apply)
		require.ErrorContains(t, err, refusal)

		apply = pendingDropApply(t, store, "apply-pd-create-tasks", state.Apply.Pending)
		_, err = store.Applies().CreateWithTasks(ctx, apply, []*storage.Task{dropTask(apply, "t-ct", "shop", "orders", state.Task.Pending)})
		require.ErrorContains(t, err, refusal)

		apply = pendingDropApply(t, store, "apply-pd-create-ops", state.Apply.Pending)
		tasks := []*storage.Task{dropTask(apply, "t-co", "shop", "orders", state.Task.Pending)}
		operations := []*storage.ApplyOperation{{Deployment: "primary", Target: "db-a", State: state.ApplyOperation.Pending}}
		_, err = store.Applies().CreateWithTasksAndOperations(ctx, apply, tasks, operations)
		require.ErrorContains(t, err, refusal)

		apply.RecordsPendingDrops = false
		applyID, err := store.Applies().CreateWithTasksAndOperations(ctx, apply, tasks, operations)
		require.NoError(t, err)
		drops, err := store.PendingDrops().ListByApply(ctx, applyID)
		require.NoError(t, err)
		assert.Empty(t, drops, "a dispatched plane's apply records no drops")
	})

	// The lease holder records a confirmed copy, and a write that changes
	// nothing is not mistaken for a lost lease.
	t.Run("UpdateTargetRecordsTheConfirmedCopy", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		drop, copies := claimedSettledDrop(t, store, "apply-pd-update")
		quarantinedAt := time.Now().UTC().Truncate(time.Second)
		copies[0].State = storage.PendingDropTargetQuarantined
		copies[0].SourceSchema = "shop_0"
		copies[0].QuarantineTable = "_20261210T010203Z_orders"
		copies[0].QuarantinedAt = &quarantinedAt
		copies[0].RetentionSeconds = 604800
		require.NoError(t, store.PendingDrops().UpdateTarget(ctx, drop, copies[0]))
		require.NoError(t, store.PendingDrops().UpdateTarget(ctx, drop, copies[0]), "an unchanged write keeps the lease")

		after, err := store.PendingDrops().ListTargets(ctx, drop.ID)
		require.NoError(t, err)
		require.Len(t, after, 1)
		assert.Equal(t, storage.PendingDropTargetQuarantined, after[0].State)
		assert.Equal(t, "shop_0", after[0].SourceSchema)
		assert.Equal(t, "_20261210T010203Z_orders", after[0].QuarantineTable)
		require.NotNil(t, after[0].QuarantinedAt)
		assert.WithinDuration(t, quarantinedAt, *after[0].QuarantinedAt, time.Second)
		assert.Equal(t, int64(604800), after[0].RetentionSeconds)
	})

	// A driver cannot write a copy that belongs to another drop.
	t.Run("UpdateTargetRefusesAnotherDropsCopy", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		apply := pendingDropApply(t, store, "apply-pd-foreign", state.Apply.Completed)
		createAdmitted(t, store, apply, []*storage.ApplyOperationWithTasks{
			pendingDropGroup("primary", "db-a", "", dropTask(apply, "t-a1", "shop", "orders", state.Task.Completed), dropTask(apply, "t-a2", "shop", "refunds", state.Task.Completed)),
		})
		drop, err := store.PendingDrops().ClaimNext(ctx, "driver-1", storage.PendingDropArmConfirm, 0)
		require.NoError(t, err)
		require.NotNil(t, drop)
		drops, err := store.PendingDrops().ListByApply(ctx, drop.ApplyID)
		require.NoError(t, err)
		require.Len(t, drops, 2)
		other := drops[1]
		if other.ID == drop.ID {
			other = drops[0]
		}
		foreign, err := store.PendingDrops().ListTargets(ctx, other.ID)
		require.NoError(t, err)
		foreign[0].State = storage.PendingDropTargetMissing
		err = store.PendingDrops().UpdateTarget(ctx, drop, foreign[0])
		require.Error(t, err)
		assert.NotErrorIs(t, err, storage.ErrPendingDropLeaseLost)
	})

	// The expiry arm claims a drop only for a quarantined copy that is due:
	// its retention passed by its quarantine time, or its deployment has not
	// reported a retention yet, and the wait after its last outcome passed.
	t.Run("ExpiryClaimTakesOnlyACopyThatIsDue", func(t *testing.T) {
		day := int64(24 * 60 * 60)
		for _, tc := range []struct {
			name      string
			age       time.Duration
			retention int64
			outcome   string
			outcomeAt time.Duration
			noTime    bool
			state     storage.PendingDropTargetState
			due       bool
		}{
			{name: "past retention", age: 8 * 24 * time.Hour, retention: 7 * day, due: true},
			{name: "within retention", age: 6 * 24 * time.Hour, retention: 7 * day},
			{name: "retention not reported yet", age: time.Hour, due: true},
			{name: "no quarantine time", age: 8 * 24 * time.Hour, retention: 7 * day, noTime: true},
			{name: "not quarantined", age: 8 * 24 * time.Hour, retention: 7 * day, state: storage.PendingDropTargetDropped},
			{name: "just refused as not expired", age: 8 * 24 * time.Hour, retention: 7 * day, outcome: "NOT_EXPIRED", outcomeAt: time.Minute},
			{name: "refused as not expired a poll ago", age: 8 * 24 * time.Hour, retention: 7 * day, outcome: "NOT_EXPIRED", outcomeAt: 10 * time.Minute, due: true},
			{name: "cleanup off within the backoff", age: 8 * 24 * time.Hour, retention: 7 * day, outcome: storage.PendingDropOutcomeCleanupOff, outcomeAt: time.Hour},
			{name: "cleanup off past the backoff", age: 8 * 24 * time.Hour, retention: 7 * day, outcome: storage.PendingDropOutcomeCleanupOff, outcomeAt: 7 * time.Hour, due: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				drop, copies := claimedSettledDrop(t, store, "apply-pd-expiry")
				now := time.Now().UTC()
				quarantinedAt := now.Add(-tc.age)
				target := copies[0]
				target.State = storage.PendingDropTargetQuarantined
				if tc.state != "" {
					target.State = tc.state
				}
				target.SourceSchema = "shop"
				target.QuarantineTable = "_20261203T140509Z_orders"
				if !tc.noTime {
					target.QuarantinedAt = &quarantinedAt
				}
				target.RetentionSeconds = tc.retention
				if tc.outcome != "" {
					outcomeAt := now.Add(-tc.outcomeAt)
					target.Outcome = tc.outcome
					target.OutcomeAt = &outcomeAt
				}
				require.NoError(t, store.PendingDrops().UpdateTarget(ctx, drop, target))
				require.NoError(t, store.PendingDrops().Release(ctx, drop))

				claimed, err := store.PendingDrops().ClaimNext(ctx, "driver-2", storage.PendingDropArmExpiry, 0)
				require.NoError(t, err)
				if tc.due {
					require.NotNil(t, claimed, "the copy is due, so its drop is claimable")
					assert.Equal(t, drop.ID, claimed.ID)
				} else {
					assert.Nil(t, claimed, "nothing is due")
				}
				assert.Equal(t, tc.due, target.ExpiryDue(now), "ExpiryDue states the claim's condition")
			})
		}
	})

	t.Run("UnreachableStorageReturnsErrors", func(t *testing.T) {
		ctx := t.Context()
		drops := h.NewUnreachableStorage(t).PendingDrops()
		_, err := drops.Get(ctx, "drop-0000000000000000")
		require.Error(t, err)
		_, err = drops.ListByApply(ctx, 1)
		require.Error(t, err)
		_, err = drops.ListTargets(ctx, 1)
		require.Error(t, err)
		_, err = drops.ClaimNext(ctx, "driver-1", storage.PendingDropArmConfirm, 0)
		require.Error(t, err)
		_, err = drops.ClaimNext(ctx, "driver-1", storage.PendingDropArmExpiry, 0)
		require.Error(t, err)
	})
}

// TestStalePendingDropLeaseIsTakenOver proves that a driver that stopped
// heartbeating gives its drop up: once backdate ages the drop's lease
// heartbeat past ApplyLeaseStaleAfter, a second driver claims it with a new
// token and the first driver's writes are refused. Aging the heartbeat takes
// raw SQL, which the storage interface cannot express, so each dialect suite
// runs this with its own backdate.
func TestStalePendingDropLeaseIsTakenOver(t *testing.T, store storage.Storage, backdate func(t *testing.T, pendingDropID int64)) {
	ctx := t.Context()
	drop, _ := claimedSettledDrop(t, store, "apply-pd-stale")

	second, err := store.PendingDrops().ClaimNext(ctx, "driver-2", storage.PendingDropArmConfirm, 0)
	require.NoError(t, err)
	require.Nil(t, second, "a fresh lease is not claimable")

	backdate(t, drop.ID)
	second, err = store.PendingDrops().ClaimNext(ctx, "driver-2", storage.PendingDropArmConfirm, 0)
	require.NoError(t, err)
	require.NotNil(t, second, "a stale lease is claimable")
	assert.Equal(t, drop.ID, second.ID)
	assert.Equal(t, "driver-2", second.LeaseOwner)
	assert.NotEqual(t, drop.LeaseToken, second.LeaseToken)

	require.ErrorIs(t, store.PendingDrops().Heartbeat(ctx, drop), storage.ErrPendingDropLeaseLost)
	held, err := store.PendingDrops().Get(ctx, drop.DropIdentifier)
	require.NoError(t, err)
	assert.Equal(t, second.LeaseToken, held.LeaseToken)

	third, err := store.PendingDrops().ClaimNext(ctx, "driver-3", storage.PendingDropArmConfirm, 0)
	require.NoError(t, err)
	assert.Nil(t, third, "the takeover stamps a fresh heartbeat")
}

// pendingDropApply returns an apply on a fresh lock, flagged as admitted on
// this plane.
func pendingDropApply(t *testing.T, store storage.Storage, applyID, applyState string) *storage.Apply {
	t.Helper()
	lock := CreateLock(t, store, "pd_db", storage.DatabaseTypeMySQL)
	return &storage.Apply{
		ApplyIdentifier:     applyID,
		LockID:              lock.ID,
		PlanID:              9800,
		Database:            lock.DatabaseName,
		DatabaseType:        lock.DatabaseType,
		Repository:          lock.Repository,
		PullRequest:         lock.PullRequest,
		Environment:         "staging",
		Deployment:          "primary",
		Engine:              storage.EngineForType(lock.DatabaseType),
		State:               applyState,
		RecordsPendingDrops: true,
	}
}

// pendingDropGroup returns one operation on target with its tasks.
func pendingDropGroup(deployment, target, operationKey string, tasks ...*storage.Task) *storage.ApplyOperationWithTasks {
	return &storage.ApplyOperationWithTasks{
		Operation: &storage.ApplyOperation{Deployment: deployment, Target: target, OperationKey: operationKey, State: state.ApplyOperation.Pending},
		Tasks:     tasks,
	}
}

// dropTask returns a DROP TABLE task for schema.table in taskState.
func dropTask(apply *storage.Apply, identifier, schema, table, taskState string) *storage.Task {
	task := newTask(apply, identifier, table, time.Now())
	task.Namespace = schema
	task.DDL = "DROP TABLE `" + table + "`"
	task.DDLAction = "drop"
	task.State = taskState
	return task
}

// createAdmitted stores apply with groups and returns its row ID.
func createAdmitted(t *testing.T, store storage.Storage, apply *storage.Apply, groups []*storage.ApplyOperationWithTasks) int64 {
	t.Helper()
	id, err := store.Applies().CreateWithGroupedOperations(t.Context(), apply, groups)
	require.NoError(t, err)
	return id
}

// claimedSettledDrop admits a completed apply that dropped one table on one
// target, claims the drop for the confirm arm, and returns it with its copies.
func claimedSettledDrop(t *testing.T, store storage.Storage, applyID string) (*storage.PendingDrop, []*storage.PendingDropTarget) {
	t.Helper()
	apply := pendingDropApply(t, store, applyID, state.Apply.Completed)
	createAdmitted(t, store, apply, []*storage.ApplyOperationWithTasks{
		pendingDropGroup("primary", "db-a", "", dropTask(apply, "t-"+applyID, "shop", "orders", state.Task.Completed)),
	})
	drop, err := store.PendingDrops().ClaimNext(t.Context(), "driver-1", storage.PendingDropArmConfirm, 0)
	require.NoError(t, err)
	require.NotNil(t, drop)
	copies, err := store.PendingDrops().ListTargets(t.Context(), drop.ID)
	require.NoError(t, err)
	require.Len(t, copies, 1)
	return drop, copies
}
