package storagetest

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// TestApplyOperations runs the behavioral parity suite for
// storage.ApplyOperationStore: ordered operation claims, operation- and
// apply-lease guarded writes, bulk pending-stop transitions, the deployment
// remote-apply invariant, and single-winner claim contention.
func TestApplyOperations(t *testing.T, h Harness) {
	createOperation := func(t *testing.T, store storage.Storage, applyID int64, deployment, operationKey string) int64 {
		t.Helper()
		id, err := store.ApplyOperations().Insert(t.Context(), &storage.ApplyOperation{
			ApplyID: applyID, Deployment: deployment, OperationKey: operationKey,
		})
		require.NoError(t, err)
		return id
	}

	// Insert_AlreadyConvergedRoundTrips verifies that an operation recorded as
	// a target that already held the change reads back marked, and that the
	// mark is refused on any row that is not completed work no driver started:
	// on such a row it would tell an operator a target already had the change
	// when work was still to run there, or did run.
	t.Run("Insert_AlreadyConvergedRoundTrips", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_converged_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_converged", 931)

		completedAt := time.Date(2026, 10, 7, 7, 0, 0, 0, time.UTC)
		convergedID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-a", State: state.ApplyOperation.Completed,
			CompletedAt: &completedAt, AlreadyConverged: true,
		})
		require.NoError(t, err)
		ranID := createOperation(t, store, apply.ID, "region-b", "")

		converged, err := store.ApplyOperations().Get(ctx, convergedID)
		require.NoError(t, err)
		require.NotNil(t, converged)
		assert.True(t, converged.AlreadyConverged)
		assert.Equal(t, state.ApplyOperation.Completed, converged.State)
		assert.Nil(t, converged.StartedAt)

		ran, err := store.ApplyOperations().Get(ctx, ranID)
		require.NoError(t, err)
		require.NotNil(t, ran)
		assert.False(t, ran.AlreadyConverged)

		_, err = store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-c", AlreadyConverged: true,
		})
		require.ErrorContains(t, err, "an already converged operation must be completed and never started")

		_, err = store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-d", State: state.ApplyOperation.Completed,
			StartedAt: &completedAt, CompletedAt: &completedAt, AlreadyConverged: true,
		})
		require.ErrorContains(t, err, "an already converged operation must be completed and never started")
	})

	// Insert_PlacementRoundTrips verifies that a row inserted with a placement
	// reads it back, on the row and in an apply's operation list, and that a
	// row inserted without one reads the empty placement that limits nothing.
	t.Run("Insert_PlacementRoundTrips", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_placement_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_placement", 933)

		placedID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "primary", OperationKey: "commerce/-80/orders", Placement: "host-a:3306",
		})
		require.NoError(t, err)
		unplacedID := createOperation(t, store, apply.ID, "region-b", "")

		placed, err := store.ApplyOperations().Get(ctx, placedID)
		require.NoError(t, err)
		require.NotNil(t, placed)
		assert.Equal(t, "host-a:3306", placed.Placement)

		unplaced, err := store.ApplyOperations().Get(ctx, unplacedID)
		require.NoError(t, err)
		require.NotNil(t, unplaced)
		assert.Empty(t, unplaced.Placement)

		listed, err := store.ApplyOperations().ListByApply(ctx, apply.ID)
		require.NoError(t, err)
		placements := map[int64]string{}
		for _, op := range listed {
			placements[op.ID] = op.Placement
		}
		assert.Equal(t, map[int64]string{placedID: "host-a:3306", unplacedID: ""}, placements)
	})

	// FindNextApplyOperation_OneCopyPerPlacement verifies, on every dialect,
	// that an apply copies one operation per placement at a time: of two
	// shards on one host and one on another, the driver cap's two claims go to
	// the two hosts, and the second shard on the first host waits.
	t.Run("FindNextApplyOperation_OneCopyPerPlacement", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_placement_claim_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_placement_claim", 934)

		hostA := map[int64]bool{}
		for _, key := range []string{"commerce/-40/orders", "commerce/40-80/orders"} {
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "region-a", OperationKey: key,
				OperationKind: storage.ApplyOperationKindWork, Placement: "host-a",
			})
			require.NoError(t, err)
			hostA[id] = true
		}
		hostB, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-a", OperationKey: "commerce/80-/orders",
			OperationKind: storage.ApplyOperationKindWork, Placement: "host-b",
		})
		require.NoError(t, err)

		placements := map[string]int{}
		claimedB := false
		var copyingOnA int64
		for range 3 {
			claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver")
			require.NoError(t, err)
			if claimed == nil {
				break
			}
			placements[claimed.Placement]++
			claimedB = claimedB || claimed.ID == hostB
			if claimed.Placement == "host-a" {
				assert.True(t, hostA[claimed.ID])
				copyingOnA = claimed.ID
			}
		}
		assert.Equal(t, map[string]int{"host-a": 1, "host-b": 1}, placements)
		assert.True(t, claimedB, "the shard on the idle host starts rather than waiting behind host-a")

		// A held deferred cutover leaves the operation running with its table
		// waiting for the operator, which frees host-a for its other shard.
		// host-b's shard finishes first so the driver cap has room.
		require.NotZero(t, copyingOnA)
		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, hostB))
		now := time.Now()
		_, err = store.Tasks().Create(ctx, &storage.Task{
			TaskIdentifier: "task_placement_parked", ApplyID: apply.ID, ApplyOperationID: &copyingOnA, PlanID: apply.PlanID,
			Database: apply.Database, DatabaseType: apply.DatabaseType, Environment: apply.Environment, Engine: apply.Engine,
			TableName: "orders", State: state.Task.WaitingForCutover, Options: []byte("{}"), CreatedAt: now, UpdatedAt: now,
		})
		require.NoError(t, err)
		next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver")
		require.NoError(t, err)
		require.NotNil(t, next, "the parked shard frees host-a")
		assert.True(t, hostA[next.ID])
		assert.NotEqual(t, copyingOnA, next.ID)
	})

	// FindNextApplyOperation_PlacementIsPerMember verifies that each rollout
	// member is scheduled against its own placements: under a parallel
	// rollout, two members whose plans name the same host, as a mirrored
	// member's plan carries the primary's, copy at once, whether they differ
	// by target or by deployment.
	t.Run("FindNextApplyOperation_PlacementIsPerMember", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_placement_member_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_placement_member", 935)

		insertOnHostA := func(deployment, target string) int64 {
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: deployment, Target: target, OperationKey: target + "/-80/orders",
				OperationKind: storage.ApplyOperationKindWork, Placement: "host-a",
				CutoverPolicy: storage.CutoverPolicyParallel,
			})
			require.NoError(t, err)
			return id
		}
		east := insertOnHostA("region-a", "us-east")
		west := insertOnHostA("region-a", "us-west")

		claimed := map[int64]bool{}
		for range 2 {
			op, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver")
			require.NoError(t, err)
			require.NotNil(t, op, "another target's copy on the same host does not hold this one back")
			claimed[op.ID] = true
		}
		assert.Equal(t, map[int64]bool{east: true, west: true}, claimed)

		// us-west finishes so the driver cap has room; us-east still copies.
		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, west))
		otherDeployment := insertOnHostA("region-b", "us-east")
		next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver")
		require.NoError(t, err)
		require.NotNil(t, next, "another deployment's copy on the same host does not hold this one back")
		assert.Equal(t, otherDeployment, next.ID)
	})

	// Insert_RolloutStepRoundTrips verifies that a row inserted with a table
	// step reads that step back, that a row of a member's whole change reads
	// step 0, and that a negative step is refused rather than stored as a
	// step that sorts before every other.
	t.Run("Insert_RolloutStepRoundTrips", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_step_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_step", 932)

		steppedID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "primary", Target: "orders-002", OperationKey: "orders-002/docks", RolloutStep: 2,
		})
		require.NoError(t, err)
		wholeID := createOperation(t, store, apply.ID, "region-b", "")

		stepped, err := store.ApplyOperations().Get(ctx, steppedID)
		require.NoError(t, err)
		require.NotNil(t, stepped)
		assert.Equal(t, 2, stepped.RolloutStep)

		listed, err := store.ApplyOperations().ListByApply(ctx, apply.ID)
		require.NoError(t, err)
		require.Len(t, listed, 2)
		steps := map[int64]int{}
		for _, op := range listed {
			steps[op.ID] = op.RolloutStep
		}
		assert.Equal(t, map[int64]int{steppedID: 2, wholeID: 0}, steps)

		_, err = store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "primary", Target: "orders-001", OperationKey: "orders-001/docks", RolloutStep: -1,
		})
		require.ErrorContains(t, err, "rollout step -1 is negative")
	})

	// GetLocked_ReadsWhatAClaimCommitted verifies the locked read answers with
	// the row as the last claim on it committed it, and nil for a row that
	// does not exist.
	t.Run("GetLocked_ReadsWhatAClaimCommitted", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_locked_read_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_locked_read", 933)
		id := createOperation(t, store, apply.ID, "region-a", "")

		unclaimed, err := store.ApplyOperations().GetLocked(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, unclaimed)
		assert.Equal(t, state.ApplyOperation.Pending, unclaimed.State)
		assert.Empty(t, unclaimed.LeaseOwner)

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.Equal(t, id, claimed.ID)

		got, err := store.ApplyOperations().GetLocked(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, state.ApplyOperation.Running, got.State)
		assert.Equal(t, "driver-a", got.LeaseOwner)
		assert.NotNil(t, got.StartedAt)

		missing, err := store.ApplyOperations().GetLocked(ctx, id+1000)
		require.NoError(t, err)
		assert.Nil(t, missing)
	})

	// FindNextApplyOperation_ClaimsInDeploymentOrder verifies the operation
	// ladder: a pending operation is claimed into running with a fresh lease,
	// and a later deployment remains blocked until its earlier sibling
	// completes.
	t.Run("FindNextApplyOperation_ClaimsInDeploymentOrder", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_order_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_order", 901)
		firstID := createOperation(t, store, apply.ID, "region-a", "schema")
		secondID := createOperation(t, store, apply.ID, "region-b", "schema")
		thirdID := createOperation(t, store, apply.ID, "region-c", "schema")

		first, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, first)
		assert.Equal(t, firstID, first.ID)
		assert.Equal(t, "region-a", first.Deployment)
		assert.Equal(t, state.ApplyOperation.Pending, first.State, "the claim returns the pre-transition state")
		assert.Equal(t, "driver-a", first.LeaseOwner)
		assert.NotEmpty(t, first.LeaseToken)

		blocked, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, blocked, "a later deployment waits for its earlier sibling")

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, firstID))
		second, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, second)
		assert.Equal(t, secondID, second.ID)
		assert.Equal(t, "region-b", second.Deployment)

		persisted, err := store.ApplyOperations().Get(ctx, secondID)
		require.NoError(t, err)
		require.NotNil(t, persisted)
		assert.Equal(t, state.ApplyOperation.Running, persisted.State)
		assert.NotNil(t, persisted.StartedAt)

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, secondID))
		third, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
		require.NoError(t, err)
		require.NotNil(t, third)
		assert.Equal(t, thirdID, third.ID)
		assert.Equal(t, "region-c", third.Deployment)
		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, thirdID))
		done, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-d")
		require.NoError(t, err)
		assert.Nil(t, done)
	})

	// FindNextApplyOperation_ShardFanOutClaimOrder verifies claim ordering
	// when several rows are claimable at once. A deployment's per-shard work
	// rows fan out — a later shard is claimable while an earlier one is still
	// running — so with two claimable siblings the claim must hand them out in
	// insertion order. The group_finalizer stays blocked
	// until every work sibling completes.
	t.Run("FindNextApplyOperation_ShardFanOutClaimOrder", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_shard_order_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_shard_order", 908)

		shardA, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-a", OperationKey: "commerce/-80/users", OperationKind: storage.ApplyOperationKindWork,
		})
		require.NoError(t, err)
		shardB, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-a", OperationKey: "commerce/80-/users", OperationKind: storage.ApplyOperationKindWork,
		})
		require.NoError(t, err)
		finalizerID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-a", OperationKey: "commerce/group_finalizer", OperationKind: storage.ApplyOperationKindGroupFinalizer,
		})
		require.NoError(t, err)

		first, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, first)
		assert.Equal(t, shardA, first.ID, "concurrently claimable siblings are handed out in insertion order")

		// Assert the finalizer's sibling gate while only one shard is occupied.
		// With both shards running the apply is at the default fan-out cap, and a
		// nil claim would prove nothing about the gate.
		blocked, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
		require.NoError(t, err)
		require.NotNil(t, blocked, "a sibling shard is claimable while the first still runs")
		assert.Equal(t, shardB, blocked.ID, "the finalizer waits for every work sibling, so the next claim is the second shard")
		assert.NotEqual(t, first.LeaseToken, blocked.LeaseToken, "each shard claim rotates its own lease")

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, shardA))

		stillBlocked, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
		require.NoError(t, err)
		assert.Nil(t, stillBlocked, "the finalizer waits for EVERY sibling, not just one")

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, shardB))

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		assert.Equal(t, finalizerID, claimed.ID)
		assert.Equal(t, storage.ApplyOperationKindGroupFinalizer, claimed.OperationKind)
	})

	// insertTargetMembers inserts one work operation per target of a single
	// deployment, the shape an environment-level targets list resolves to, and
	// returns their IDs in list order.
	insertTargetMembers := func(t *testing.T, store storage.Storage, applyID int64, cutoverPolicy, onFailure string, targets ...string) []int64 {
		t.Helper()
		ids := make([]int64, len(targets))
		for i, target := range targets {
			id, err := store.ApplyOperations().Insert(t.Context(), &storage.ApplyOperation{
				ApplyID: applyID, Deployment: "payments-a", Target: target,
				OperationKey:  storage.TargetOperationKey(target, ""),
				OperationKind: storage.ApplyOperationKindWork,
				CutoverPolicy: cutoverPolicy, OnFailure: onFailure,
			})
			require.NoError(t, err)
			ids[i] = id
		}
		return ids
	}

	// insertTableSteps inserts a rollout run table by table over targets, one
	// work row per (step, target) for steps tables, in (step, target) order as
	// the planner creates them, and returns the ids indexed [step-1][target].
	insertTableSteps := func(t *testing.T, store storage.Storage, applyID int64, cutoverPolicy, onFailure string, steps int, targets ...string) [][]int64 {
		t.Helper()
		ids := make([][]int64, steps)
		for step := 1; step <= steps; step++ {
			for _, target := range targets {
				id, err := store.ApplyOperations().Insert(t.Context(), &storage.ApplyOperation{
					ApplyID: applyID, Deployment: "payments-a", Target: target,
					OperationKey:  storage.TargetOperationKey(target, storage.RolloutStepOperationKey(step)),
					OperationKind: storage.ApplyOperationKindWork,
					CutoverPolicy: cutoverPolicy, OnFailure: onFailure, RolloutStep: step,
				})
				require.NoError(t, err)
				ids[step-1] = append(ids[step-1], id)
			}
		}
		return ids
	}

	// FindNextApplyOperation_TableStepWaitsForEveryTarget verifies the table-step
	// boundary under every cutover_policy. payments-001 has finished `stations`
	// and payments-002 has copied it and is parked for cutover, which a barrier
	// rollout would otherwise take as leave for later copies to start. Neither
	// target starts `docks` until payments-002's `stations` completes, and then
	// payments-001 starts it first.
	t.Run("FindNextApplyOperation_TableStepWaitsForEveryTarget", func(t *testing.T) {
		for _, policy := range []string{storage.CutoverPolicyRolling, storage.CutoverPolicyBarrier, storage.CutoverPolicyParallel} {
			t.Run(policy, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_table_step_"+policy, storage.DatabaseTypeMySQL)
				apply := CreateApply(t, store, lock, "apply_operation_table_step_"+policy, 933)
				ids := insertTableSteps(t, store, apply.ID, policy, storage.OnFailureHalt, 2, "payments-001", "payments-002")
				require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, ids[0][0]))
				require.NoError(t, store.ApplyOperations().UpdateState(ctx, ids[0][1], state.ApplyOperation.WaitingForCutover))

				held, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				assert.Nil(t, held, "no target starts docks while payments-002 has not finished stations")

				require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, ids[0][1]))
				next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				require.NotNil(t, next, "docks starts once every target finished stations")
				assert.Equal(t, ids[1][0], next.ID)
				assert.Equal(t, 2, next.RolloutStep)
			})
		}
	})

	// FindNextApplyOperation_FailedTableStepEndsTheRollout verifies that the
	// table-step boundary is strict under every on_failure. payments-001 failed
	// `stations`. Continue and a released pause still run `stations` on
	// payments-002, as they would run any later target, but once it completes
	// no target starts `docks`: the rollout never starts the next table on a
	// fleet missing the last one.
	t.Run("FindNextApplyOperation_FailedTableStepEndsTheRollout", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			policy    string
			onFailure string
			release   bool
		}{
			{name: "rolling_continue", policy: storage.CutoverPolicyRolling, onFailure: storage.OnFailureContinue},
			{name: "parallel_continue", policy: storage.CutoverPolicyParallel, onFailure: storage.OnFailureContinue},
			{name: "barrier_pause_released", policy: storage.CutoverPolicyBarrier, onFailure: storage.OnFailurePause, release: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_table_step_fail_"+tc.name, storage.DatabaseTypeMySQL)
				apply := CreateApply(t, store, lock, "apply_operation_table_step_fail_"+tc.name, 934)
				ids := insertTableSteps(t, store, apply.ID, tc.policy, tc.onFailure, 2, "payments-001", "payments-002")

				first, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				require.NotNil(t, first)
				require.Equal(t, ids[0][0], first.ID)
				require.NoError(t, store.ApplyOperations().MarkFailed(ctx, ids[0][0], "duplicate key name 'idx_stations_note'"))
				if tc.release {
					_, _, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
						ApplyID: apply.ID, Operation: storage.ControlOperationRelease, Status: storage.ControlRequestPending,
						RequestedBy: "operator-a", Metadata: []byte(`{}`),
					})
					require.NoError(t, err)
				}

				sameStep, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
				require.NoError(t, err)
				require.NotNil(t, sameStep, "%s runs stations on payments-002 past payments-001's failure", tc.name)
				assert.Equal(t, ids[0][1], sameStep.ID)
				require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, ids[0][1]))

				nextStep, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
				require.NoError(t, err)
				assert.Nil(t, nextStep, "no target starts docks after payments-001 failed stations")
			})
		}
	})

	// FindNextApplyOperation_RollingOrdersTargetsOfOneDeployment verifies that
	// the targets of one deployment are rollout members in their own right. A
	// rolling rollout over payments-001..003 starts one target at a time, in
	// list order, even though every target shares the deployment.
	t.Run("FindNextApplyOperation_RollingOrdersTargetsOfOneDeployment", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_target_rolling_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_target_rolling", 910)
		ids := insertTargetMembers(t, store, apply.ID, storage.CutoverPolicyRolling, storage.OnFailureHalt,
			"payments-001", "payments-002", "payments-003")

		for i, id := range ids {
			claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
			require.NoError(t, err)
			require.NotNil(t, claimed, "target %d is next in order", i+1)
			assert.Equal(t, id, claimed.ID)
			assert.Equal(t, fmt.Sprintf("payments-%03d", i+1), claimed.Target)

			blocked, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
			require.NoError(t, err)
			assert.Nil(t, blocked, "no later target starts while payments-%03d is still running", i+1)

			require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, id))
		}
	})

	// FindNextApplyOperation_OnFailureGatesLaterTargets verifies that on_failure
	// governs the targets of one deployment. When payments-001 fails, halt and
	// pause keep payments-002 and payments-003 from starting, an operator's
	// release lets a paused rollout go on to payments-002, and continue goes on
	// to it without one.
	t.Run("FindNextApplyOperation_OnFailureGatesLaterTargets", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			onFailure     string
			release       bool
			laterAdmitted bool
		}{
			{name: "halt", onFailure: storage.OnFailureHalt},
			{name: "pause", onFailure: storage.OnFailurePause},
			{name: "pause_released", onFailure: storage.OnFailurePause, release: true, laterAdmitted: true},
			{name: "continue", onFailure: storage.OnFailureContinue, laterAdmitted: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_target_failure_"+tc.name, storage.DatabaseTypeMySQL)
				apply := CreateApply(t, store, lock, "apply_operation_target_failure_"+tc.name, 911)
				ids := insertTargetMembers(t, store, apply.ID, storage.CutoverPolicyRolling, tc.onFailure,
					"payments-001", "payments-002", "payments-003")

				first, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				require.NotNil(t, first)
				require.Equal(t, ids[0], first.ID)
				require.NoError(t, store.ApplyOperations().MarkFailed(ctx, ids[0], "duplicate key name 'idx_orders_source'"))

				if tc.release {
					_, _, err := store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
						ApplyID:     apply.ID,
						Operation:   storage.ControlOperationRelease,
						Status:      storage.ControlRequestPending,
						RequestedBy: "operator-a",
						Metadata:    []byte(`{}`),
					})
					require.NoError(t, err)
				}

				next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
				require.NoError(t, err)
				if !tc.laterAdmitted {
					assert.Nil(t, next, "on_failure %s keeps every later target from starting after payments-001 failed", tc.onFailure)
					return
				}
				require.NotNil(t, next, "%s goes on to payments-002 after payments-001 failed", tc.name)
				assert.Equal(t, ids[1], next.ID)
				assert.Equal(t, "payments-002", next.Target)

				afterNext, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
				require.NoError(t, err)
				assert.Nil(t, afterNext, "payments-003 still waits for payments-002 under rolling")
			})
		}
	})

	// FindNextApplyOperation_FailedShardHoldsItsSiblingShards covers one target
	// whose change runs on three shards in parallel. The first shard to start
	// fails. Under halt, and under a pause nobody has released, neither other
	// shard starts: every shard runs the same change, so starting them repeats
	// the failure on each. A release lets a paused rollout go on to them, and
	// continue goes on without one.
	t.Run("FindNextApplyOperation_FailedShardHoldsItsSiblingShards", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			onFailure      string
			release        bool
			othersAdmitted bool
		}{
			{name: "halt", onFailure: storage.OnFailureHalt},
			{name: "pause", onFailure: storage.OnFailurePause},
			{name: "pause_released", onFailure: storage.OnFailurePause, release: true, othersAdmitted: true},
			{name: "continue", onFailure: storage.OnFailureContinue, othersAdmitted: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_shard_failure_"+tc.name, storage.DatabaseTypeMySQL)
				apply := CreateApply(t, store, lock, "apply_operation_shard_failure_"+tc.name, 912)
				shardIDs := map[int64]string{}
				for _, shard := range []string{"-40", "40-80", "80-"} {
					id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
						ApplyID: apply.ID, Deployment: "payments-a", Target: "payments-001",
						OperationKey:  storage.TargetOperationKey("payments-001", storage.ShardOperationKey("orders", shard, "orders")),
						OperationKind: storage.ApplyOperationKindWork,
						CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: tc.onFailure,
					})
					require.NoError(t, err)
					shardIDs[id] = shard
				}

				first, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				require.NotNil(t, first)
				require.NoError(t, store.ApplyOperations().MarkFailed(ctx, first.ID, "duplicate entry for key 'uk_orders_source'"))
				if tc.release {
					requestControl(t, store, apply.ID, storage.ControlOperationRelease)
				}

				next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
				require.NoError(t, err)
				if !tc.othersAdmitted {
					assert.Nil(t, next, "on_failure %s keeps every other shard from starting after shard %s failed", tc.onFailure, shardIDs[first.ID])
					return
				}
				require.NotNil(t, next, "%s goes on to another shard after shard %s failed", tc.name, shardIDs[first.ID])
				assert.NotEqual(t, first.ID, next.ID, "the failed shard is never claimed again")
				assert.Contains(t, shardIDs, next.ID)
			})
		}
	})

	// FailedSiblingHaltingOperation_HaltsTheRestOfTheTarget covers target
	// payments-001, whose change runs on three shards at once, beside target
	// payments-002 in the same deployment. Shard -40 of payments-001 fails.
	// Under halt, and under an on_failure value SchemaBot does not recognize,
	// the other two shards of payments-001 are halted by that failure and
	// name it, while payments-002's shard and the failed shard itself are not.
	// Continue goes on past the failure and pause waits for an operator to
	// release it, so neither halts work that is already running.
	t.Run("FailedSiblingHaltingOperation_HaltsTheRestOfTheTarget", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			onFailure string
			halts     bool
		}{
			{name: "halt", onFailure: storage.OnFailureHalt, halts: true},
			{name: "unrecognized", onFailure: "stop-everything", halts: true},
			{name: "pause", onFailure: storage.OnFailurePause},
			{name: "continue", onFailure: storage.OnFailureContinue},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_sibling_halt_"+tc.name, storage.DatabaseTypeMySQL)
				apply := CreateApply(t, store, lock, "apply_operation_sibling_halt_"+tc.name, 913)
				insert := func(target, shard string) int64 {
					id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
						ApplyID: apply.ID, Deployment: "payments-a", Target: target,
						OperationKey:  storage.TargetOperationKey(target, storage.ShardOperationKey("orders", shard, "orders")),
						OperationKind: storage.ApplyOperationKindWork,
						CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: tc.onFailure,
					})
					require.NoError(t, err)
					return id
				}
				failed := insert("payments-001", "-40")
				running := []int64{insert("payments-001", "40-80"), insert("payments-001", "80-")}
				otherTarget := insert("payments-002", "-40")

				for _, id := range append([]int64{failed, otherTarget}, running...) {
					halting, err := store.ApplyOperations().FailedSiblingHaltingOperation(ctx, apply.ID, id)
					require.NoError(t, err)
					assert.Nil(t, halting, "nothing halts operation %d before any shard fails", id)
				}

				require.NoError(t, store.ApplyOperations().MarkFailed(ctx, failed, "duplicate entry for key 'uk_orders_source'"))

				for _, id := range running {
					halting, err := store.ApplyOperations().FailedSiblingHaltingOperation(ctx, apply.ID, id)
					require.NoError(t, err)
					if !tc.halts {
						assert.Nil(t, halting, "on_failure %s halts no running shard after shard -40 failed", tc.onFailure)
						continue
					}
					require.NotNil(t, halting, "on_failure %s halts every other shard of payments-001 after shard -40 failed", tc.onFailure)
					assert.Equal(t, failed, halting.ID, "the halted shard names the shard that failed")
					assert.Equal(t, "payments-001", halting.Target)
					assert.Equal(t, state.ApplyOperation.Failed, halting.State)
				}
				for _, id := range []int64{failed, otherTarget} {
					halting, err := store.ApplyOperations().FailedSiblingHaltingOperation(ctx, apply.ID, id)
					require.NoError(t, err)
					assert.Nil(t, halting, "a failed shard halts the rest of its own target only, never itself or another target")
				}
			})
		}
	})

	// FindNextApplyOperation_ParallelStartsTargetsUpToCapAndCutsOverEachWhenReady
	// verifies a parallel rollout over the targets of one deployment. Copies
	// start without waiting on earlier targets, bounded by the per-apply driver
	// cap, so a third target queues until a slot frees. Each target cuts over
	// as soon as it is parked: payments-003 cuts over while payments-002,
	// earlier in the list, is still mid-cutover.
	t.Run("FindNextApplyOperation_ParallelStartsTargetsUpToCapAndCutsOverEachWhenReady", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_target_parallel_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_target_parallel", 912)
		require.GreaterOrEqual(t, storage.DefaultMaxDriversPerApply, 2,
			"the cutover half needs two targets parked behind the first")
		targets := make([]string, storage.DefaultMaxDriversPerApply+1)
		for i := range targets {
			targets[i] = fmt.Sprintf("payments-%03d", i+1)
		}
		ids := insertTargetMembers(t, store, apply.ID, storage.CutoverPolicyParallel, storage.OnFailureHalt, targets...)

		for i := range storage.DefaultMaxDriversPerApply {
			claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
			require.NoError(t, err)
			require.NotNil(t, claimed, "parallel starts %s while earlier targets still copy", targets[i])
			assert.Equal(t, ids[i], claimed.ID)
		}
		capped, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, capped, "the last target queues behind the per-apply driver cap")

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, ids[0]))
		last := len(ids) - 1
		queued, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, queued, "a freed driver slot starts the queued target")
		assert.Equal(t, ids[last], queued.ID)

		for _, id := range ids[1:] {
			require.NoError(t, store.ApplyOperations().UpdateState(ctx, id, state.ApplyOperation.WaitingForCutover))
		}
		for _, want := range ids[1:] {
			cutover, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-a")
			require.NoError(t, err)
			require.NotNil(t, cutover, "a parked target cuts over while an earlier one is mid-cutover")
			assert.Equal(t, want, cutover.ID, "parked targets are taken in list order")
		}
	})

	// FindNextApplyOperationCutover_CapsCutoversApartFromCopies verifies the
	// cutover claim's own fan-out cap. Under parallel, payments-001 through
	// payments-003 are parked at the cutover while two later targets hold the
	// apply's copy drivers. The parked targets do not wait behind those copies:
	// as many cut over at once as the per-apply cap allows, and the last one
	// cuts over as soon as one of them completes.
	t.Run("FindNextApplyOperationCutover_CapsCutoversApartFromCopies", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_cutover_cap_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_cutover_cap", 926)
		maxDrivers := storage.DefaultMaxDriversPerApply
		parked := make([]int64, maxDrivers+1)
		for i := range parked {
			target := fmt.Sprintf("payments-%03d", i+1)
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "payments-a", Target: target,
				OperationKey: storage.TargetOperationKey(target, ""), OperationKind: storage.ApplyOperationKindWork,
				State: state.ApplyOperation.WaitingForCutover, CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt,
			})
			require.NoError(t, err)
			parked[i] = id
		}
		copying := make([]string, maxDrivers)
		for i := range copying {
			copying[i] = fmt.Sprintf("payments-%03d", len(parked)+i+1)
		}
		insertTargetMembers(t, store, apply.ID, storage.CutoverPolicyParallel, storage.OnFailureHalt, copying...)
		for range copying {
			claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-copy")
			require.NoError(t, err)
			require.NotNil(t, claimed, "the later targets' copies take the apply's copy drivers")
		}

		for _, want := range parked[:maxDrivers] {
			cutover, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-cutover")
			require.NoError(t, err)
			require.NotNil(t, cutover, "a parked target cuts over while every copy driver is busy")
			assert.Equal(t, want, cutover.ID)
		}
		capped, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-cutover")
		require.NoError(t, err)
		assert.Nil(t, capped, "the last parked target waits while the apply is at its cutover cap")

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, parked[0]))
		last, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-cutover")
		require.NoError(t, err)
		require.NotNil(t, last, "a settled cutover frees a slot for the last parked target")
		assert.Equal(t, parked[maxDrivers], last.ID)
	})

	// FindNextApplyOperationCutover_CapsCutoversPerDeployment verifies that a
	// deployment with a lower cap than the server's is held to it at the
	// cutover too. Three targets of payments-a are parked; with payments-a
	// capped at one operation in staging, only one cuts over at a time, though
	// the server's cap would admit two, and the next one cuts over once it
	// completes.
	t.Run("FindNextApplyOperationCutover_CapsCutoversPerDeployment", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		require.Equal(t, 2, storage.DefaultMaxDriversPerApply, "the server's cap alone would admit a second cutover")
		lock := CreateLock(t, store, "operation_cutover_deployment_cap_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_cutover_deployment_cap", 927)
		parked := make([]int64, 3)
		for i := range parked {
			target := fmt.Sprintf("payments-%03d", i+1)
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "payments-a", Target: target,
				OperationKey: storage.TargetOperationKey(target, ""), OperationKind: storage.ApplyOperationKindWork,
				State: state.ApplyOperation.WaitingForCutover, CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt,
			})
			require.NoError(t, err)
			parked[i] = id
		}
		capPaymentsA := storage.CapDeploymentDrivers(storage.DeploymentDriverCap{
			Deployment: "payments-a", Environment: "staging", MaxDriversPerApply: 1,
		})

		first, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-cutover", capPaymentsA)
		require.NoError(t, err)
		require.NotNil(t, first, "the first parked target cuts over")
		assert.Equal(t, parked[0], first.ID)
		capped, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-cutover", capPaymentsA)
		require.NoError(t, err)
		assert.Nil(t, capped, "payments-a cuts over one operation at once, so the second parked target waits")

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, parked[0]))
		next, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-cutover", capPaymentsA)
		require.NoError(t, err)
		require.NotNil(t, next, "a settled cutover frees payments-a's one slot")
		assert.Equal(t, parked[1], next.ID)
	})

	// FindNextApplyOperationCutover_ConcurrentClaimsHoldTheCap verifies the
	// cutover cap is a hard bound under contention. Eight targets of a parallel
	// rollout are parked at the cutover, and eight drivers poll in the same
	// instant. However the claims interleave, no more of them start a cutover
	// than the per-apply cap allows, and the parked targets they leave stay
	// parked for the next poll.
	t.Run("FindNextApplyOperationCutover_ConcurrentClaimsHoldTheCap", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_cutover_contention_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_cutover_contention", 927)
		const drivers = 8
		for i := range drivers {
			target := fmt.Sprintf("payments-%03d", i+1)
			_, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "payments-a", Target: target,
				OperationKey: storage.TargetOperationKey(target, ""), OperationKind: storage.ApplyOperationKindWork,
				State: state.ApplyOperation.WaitingForCutover, CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt,
			})
			require.NoError(t, err)
		}

		start := make(chan struct{})
		results := make(chan *storage.ApplyOperation, drivers)
		errs := make(chan error, drivers)
		var wg sync.WaitGroup
		for i := range drivers {
			owner := fmt.Sprintf("driver-%d", i)
			wg.Go(func() {
				<-start
				claimed, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, owner)
				if err != nil {
					errs <- err
					return
				}
				if claimed != nil {
					results <- claimed
				}
			})
		}
		close(start)
		wg.Wait()
		close(results)
		close(errs)

		for err := range errs {
			require.NoError(t, err)
		}
		claimed := 0
		for range results {
			claimed++
		}
		assert.GreaterOrEqual(t, claimed, 1, "the claim that takes the parent apply admits its cutover")
		assert.LessOrEqual(t, claimed, storage.DefaultMaxDriversPerApply, "no more targets cut over at once than the cap allows")

		ops, err := store.ApplyOperations().ListByApply(ctx, apply.ID)
		require.NoError(t, err)
		cuttingOver, parked := 0, 0
		for _, op := range ops {
			switch op.State {
			case state.ApplyOperation.CuttingOver:
				cuttingOver++
			case state.ApplyOperation.WaitingForCutover:
				parked++
			}
		}
		assert.Equal(t, claimed, cuttingOver, "every admitted claim is the only way a target reaches cutting_over")
		assert.Equal(t, drivers-claimed, parked, "the targets not admitted stay parked")
	})

	// FindNextApplyOperation_ParallelFailureAdmission verifies that parallel
	// copy starts remain subject to on_failure. With payments-001 and payments-002
	// occupying both drivers, payments-003 queues. When payments-001 fails, halt
	// and unreleased pause keep payments-003 from starting despite the free slot;
	// continue and a released pause admit it. A stop before payments-003 started
	// uses the same gate, without preventing payments-002's already-started work
	// from resuming.
	t.Run("FindNextApplyOperation_ParallelFailureAdmission", func(t *testing.T) {
		for _, stopped := range []bool{false, true} {
			for _, tc := range []struct {
				name          string
				onFailure     string
				releaseStatus storage.ControlRequestStatus
				laterAdmitted bool
			}{
				{name: "halt", onFailure: storage.OnFailureHalt},
				{name: "unrecognized", onFailure: "unknown"},
				{name: "pause", onFailure: storage.OnFailurePause},
				{name: "pause_release_pending", onFailure: storage.OnFailurePause, releaseStatus: storage.ControlRequestPending, laterAdmitted: true},
				{name: "pause_release_completed", onFailure: storage.OnFailurePause, releaseStatus: storage.ControlRequestCompleted, laterAdmitted: true},
				{name: "pause_release_failed", onFailure: storage.OnFailurePause, releaseStatus: storage.ControlRequestFailed},
				{name: "continue", onFailure: storage.OnFailureContinue, laterAdmitted: true},
			} {
				t.Run(fmt.Sprintf("%s/stopped_%t", tc.name, stopped), func(t *testing.T) {
					ctx := t.Context()
					store := h.NewStorage(t)
					lock := CreateLock(t, store, "parallel_failure_admission_db", storage.DatabaseTypeMySQL)
					apply := CreateApply(t, store, lock, "apply_parallel_failure_admission", 926)
					require.Equal(t, 2, storage.DefaultMaxDriversPerApply, "the scenario fills two drivers before a third member queues")
					ids := insertTargetMembers(t, store, apply.ID, storage.CutoverPolicyParallel, tc.onFailure,
						"payments-001", "payments-002", "payments-003")
					for i, id := range ids[:2] {
						claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, fmt.Sprintf("driver-%d", i))
						require.NoError(t, err)
						require.NotNil(t, claimed, "parallel starts both copies without waiting for completion")
						require.Equal(t, id, claimed.ID)
					}
					capped, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
					require.NoError(t, err)
					require.Nil(t, capped, "payments-003 waits while both driver slots are occupied")
					require.NoError(t, store.ApplyOperations().MarkFailed(ctx, ids[0], "duplicate key name 'idx_orders_source'"))

					queuedState := state.ApplyOperation.Pending
					if stopped {
						moved, err := store.ApplyOperations().MarkPendingStoppedByApply(ctx, apply.ID)
						require.NoError(t, err)
						require.Equal(t, int64(1), moved, "stop catches only payments-003 before it started")
						require.NoError(t, store.ApplyOperations().UpdateState(ctx, ids[1], state.ApplyOperation.Stopped))
						requestControl(t, store, apply.ID, storage.ControlOperationStart)
						queuedState = state.ApplyOperation.Stopped
					}

					project := func(released bool) string {
						t.Helper()
						ops, err := store.ApplyOperations().ListByApply(ctx, apply.ID)
						require.NoError(t, err)
						rolloutOps := make([]state.RolloutOperation, len(ops))
						for i, op := range ops {
							rolloutOps[i] = op.RolloutOperation(released)
						}
						derived := state.DeriveRolloutApplyState(state.RolloutChildren(rolloutOps))
						swapped, err := store.Applies().UpdateDerivedState(ctx, apply.ID, apply.State, derived, "", nil, nil)
						require.NoError(t, err)
						require.True(t, swapped)
						apply.State = derived
						return derived
					}
					wantParent := state.Apply.RunningDegraded
					if tc.onFailure == storage.OnFailurePause {
						wantParent = state.Apply.Paused
					}
					require.Equal(t, wantParent, project(false), "the parent stays open while payments-002 still owns its target")

					if stopped {
						resumed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
						require.NoError(t, err)
						require.NotNil(t, resumed, "on_failure never blocks resuming work that already started")
						require.Equal(t, ids[1], resumed.ID)
					}
					if tc.releaseStatus != "" {
						requestControl(t, store, apply.ID, storage.ControlOperationRelease)
						switch tc.releaseStatus {
						case storage.ControlRequestCompleted:
							require.NoError(t, store.ControlRequests().CompletePending(ctx, apply.ID, storage.ControlOperationRelease))
						case storage.ControlRequestFailed:
							require.NoError(t, store.ControlRequests().FailPending(ctx, apply.ID, storage.ControlOperationRelease, "release refused"))
						}
						released := tc.releaseStatus != storage.ControlRequestFailed
						if released {
							wantParent = state.Apply.RunningDegraded
						}
						require.Equal(t, wantParent, project(released))
					}

					next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
					require.NoError(t, err)
					if tc.laterAdmitted {
						require.NotNil(t, next, "the policy admits payments-003 after payments-001 failed")
						assert.Equal(t, ids[2], next.ID)
						assert.Equal(t, queuedState, next.State, "the claim returns the pre-transition state")
					} else {
						assert.Nil(t, next, "a free driver slot does not override fail-closed admission")
						queued, err := store.ApplyOperations().Get(ctx, ids[2])
						require.NoError(t, err)
						require.NotNil(t, queued)
						assert.Equal(t, queuedState, queued.State)
						assert.Nil(t, queued.StartedAt)
					}
					sibling, err := store.ApplyOperations().Get(ctx, ids[1])
					require.NoError(t, err)
					require.NotNil(t, sibling)
					wantSibling := state.ApplyOperation.Running
					if stopped {
						wantSibling = state.ApplyOperation.Resuming
					}
					assert.Equal(t, wantSibling, sibling.State, "failure admission cancels no already-started work")
					assert.NotNil(t, sibling.StartedAt)
				})
			}
		}
	})

	// FindNextApplyOperation_DispatchedFailureAdmissionLeavesPolicyToDispatcher
	// verifies that the data plane does not re-gate a member already admitted by
	// its dispatcher. Even with the data plane's halt default and a failed earlier
	// member, a dispatched member starts or resumes after a stop caught it pending.
	t.Run("FindNextApplyOperation_DispatchedFailureAdmissionLeavesPolicyToDispatcher", func(t *testing.T) {
		for _, cutoverPolicy := range []string{storage.CutoverPolicyRolling, storage.CutoverPolicyParallel} {
			for _, stopped := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/stopped_%t", cutoverPolicy, stopped), func(t *testing.T) {
					ctx := t.Context()
					store := h.NewStorage(t)
					lock := CreateLock(t, store, "dispatched_failure_admission_db", storage.DatabaseTypeMySQL)
					apply := &storage.Apply{
						ApplyIdentifier: "apply_dispatched_failure_admission", LockID: lock.ID, PlanID: 927,
						Database: lock.DatabaseName, DatabaseType: lock.DatabaseType,
						Repository: lock.Repository, PullRequest: lock.PullRequest, Environment: "staging",
						Engine: storage.EngineSpirit, State: state.Apply.RunningDegraded,
						IdempotencyKey: "schemabot:v1:dispatched-failure-admission",
					}
					id, err := store.Applies().Create(ctx, apply)
					require.NoError(t, err)
					apply.ID = id
					ids := insertTargetMembers(t, store, apply.ID, cutoverPolicy, storage.OnFailureHalt,
						"payments-001", "payments-002")
					require.NoError(t, store.ApplyOperations().MarkFailed(ctx, ids[0], "duplicate key name"))
					if stopped {
						moved, err := store.ApplyOperations().MarkPendingStoppedByApply(ctx, apply.ID)
						require.NoError(t, err)
						require.Equal(t, int64(1), moved)
						requestControl(t, store, apply.ID, storage.ControlOperationStart)
					}

					next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
					require.NoError(t, err)
					require.NotNil(t, next, "the dispatcher already admitted payments-002")
					assert.Equal(t, ids[1], next.ID)
				})
			}
		}
	})

	// FindNextApplyOperation_RollingKeepsOneTargetsShardsTogether verifies that
	// ordering by member leaves one member's own copy starts unordered. Under rolling,
	// both shards of payments-001 start together, and payments-002's shards wait
	// until both have completed.
	t.Run("FindNextApplyOperation_RollingKeepsOneTargetsShardsTogether", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_target_shards_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_target_shards", 913)
		ids := map[string][]int64{}
		for _, target := range []string{"payments-001", "payments-002"} {
			for _, shard := range []string{"-80", "80-"} {
				id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
					ApplyID: apply.ID, Deployment: "payments-a", Target: target,
					OperationKey:  storage.TargetOperationKey(target, storage.ShardOperationKey("orders", shard, "orders")),
					OperationKind: storage.ApplyOperationKindWork,
					CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt,
				})
				require.NoError(t, err)
				ids[target] = append(ids[target], id)
			}
		}

		for _, want := range ids["payments-001"] {
			claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
			require.NoError(t, err)
			require.NotNil(t, claimed, "a target's shards start together")
			assert.Equal(t, want, claimed.ID)
		}
		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, ids["payments-001"][0]))
		blocked, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, blocked, "payments-002 waits for every shard of payments-001")

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, ids["payments-001"][1]))
		for _, want := range ids["payments-002"] {
			claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
			require.NoError(t, err)
			require.NotNil(t, claimed)
			assert.Equal(t, want, claimed.ID)
		}
	})

	// CutoverBlocker_FollowsDeploymentOrder verifies whose turn it is to cut
	// over across deployments. An earlier deployment holds a later one's
	// cutover until it has completed: copying, parked at its own cutover,
	// cutting over, in its revert window, or halted, it holds every later
	// cutover, and the blocker named is the earliest one holding it.
	t.Run("CutoverBlocker_FollowsDeploymentOrder", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "cutover_turn_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_cutover_turn", 911)
		insert := func(deployment, opState string) int64 {
			t.Helper()
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: deployment, State: opState, CutoverPolicy: storage.CutoverPolicyBarrier,
			})
			require.NoError(t, err)
			return id
		}
		euID := insert("eu", state.ApplyOperation.WaitingForCutover)
		usID := insert("us", state.ApplyOperation.WaitingForCutover)
		auID := insert("au", state.ApplyOperation.Running)

		requireBlocker := cutoverBlockerAsserter(t, store)
		requireBlocker(euID, 0, "the first deployment's cutover is never held")
		requireBlocker(usID, euID, "a parked earlier deployment holds the next cutover")
		requireBlocker(auID, euID, "the earliest deployment holding the turn is the one named")
		for _, opState := range []string{
			state.ApplyOperation.Running, state.ApplyOperation.CuttingOver, state.ApplyOperation.RevertWindow,
			state.ApplyOperation.Stopped, state.ApplyOperation.FailedRetryable, state.ApplyOperation.Cancelled, state.ApplyOperation.Reverted,
		} {
			require.NoError(t, store.ApplyOperations().UpdateState(ctx, euID, opState))
			requireBlocker(usID, euID, "an earlier deployment that is "+opState+" holds the next cutover")
		}

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, euID))
		requireBlocker(usID, 0, "a completed earlier deployment releases the turn")
		requireBlocker(auID, usID, "the turn passes one deployment at a time")
	})

	// CutoverBlocker_HeldOnlyByAnEarlierTargetThatHalted verifies when an
	// earlier target of the same deployment holds a later target's cutover.
	// Parked, copying, cutting over, in its revert window, or completed, it
	// holds nothing; stopped, retrying a failure, cancelled, or reverted, it
	// holds every later cutover, and the blocker named is the earliest one
	// holding it.
	t.Run("CutoverBlocker_HeldOnlyByAnEarlierTargetThatHalted", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "cutover_target_turn_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_cutover_target_turn", 929)
		insert := func(target, opState string) int64 {
			t.Helper()
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "shop", Target: target, OperationKey: target, State: opState, CutoverPolicy: storage.CutoverPolicyParallel,
			})
			require.NoError(t, err)
			return id
		}
		first := insert("shop-001", state.ApplyOperation.WaitingForCutover)
		second := insert("shop-002", state.ApplyOperation.WaitingForCutover)
		third := insert("shop-003", state.ApplyOperation.WaitingForCutover)

		requireBlocker := cutoverBlockerAsserter(t, store)
		requireBlocker(first, 0, "the first target's cutover is never held")
		requireBlocker(second, 0, "a parked earlier target does not hold the next cutover")
		for _, opState := range []string{state.ApplyOperation.Running, state.ApplyOperation.CuttingOver, state.ApplyOperation.RevertWindow} {
			require.NoError(t, store.ApplyOperations().UpdateState(ctx, first, opState))
			requireBlocker(second, 0, "an earlier target that is "+opState+" does not hold the next cutover")
		}
		for _, opState := range []string{state.ApplyOperation.Stopped, state.ApplyOperation.FailedRetryable, state.ApplyOperation.Cancelled, state.ApplyOperation.Reverted} {
			require.NoError(t, store.ApplyOperations().UpdateState(ctx, first, opState))
			requireBlocker(second, first, "an earlier target that is "+opState+" holds the next cutover")
			requireBlocker(third, first, "the earliest target holding the cutover is the one named")
		}

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, first))
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, second, state.ApplyOperation.Stopped))
		requireBlocker(second, 0, "a completed earlier target holds nothing")
		requireBlocker(third, second, "a later target's stop holds every cutover after it")
	})

	// CutoverBlocker_HeldByARetryTheDriveIsRidingOut verifies that a retry a
	// live drive rides out holds later cutovers of the same deployment.
	// shop-001's data plane parks its apply between recovery attempts while
	// its drive keeps its lease, so shop-001's operation row stays running and
	// only its task records the retry. That retry holds shop-002's cutover,
	// both the automatic claim and a requested one, exactly as a
	// failed_retryable row would; once shop-001's task resumes, shop-002 cuts
	// over while shop-001 is still copying.
	t.Run("CutoverBlocker_HeldByARetryTheDriveIsRidingOut", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "cutover_live_retry_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_cutover_live_retry", 928)
		insert := func(target, opState string) int64 {
			t.Helper()
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "shop", Target: target, OperationKey: target, State: opState,
				CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureHalt,
			})
			require.NoError(t, err)
			return id
		}
		firstID := insert("shop-001", state.ApplyOperation.Running)
		secondID := insert("shop-002", state.ApplyOperation.WaitingForCutover)
		firstTask := newTask(apply, "task_shop_001_live_retry", "orders", time.Now().UTC().Truncate(time.Second))
		firstTask.ApplyOperationID = &firstID
		firstTask.State = state.Task.FailedRetryable
		_, err := store.Tasks().Create(ctx, firstTask)
		require.NoError(t, err)

		blocker, err := store.ApplyOperations().CutoverBlocker(ctx, secondID)
		require.NoError(t, err)
		require.NotNil(t, blocker, "a retry recorded only on shop-001's task holds shop-002's requested cutover")
		assert.Equal(t, firstID, blocker.ID)
		assert.Equal(t, state.ApplyOperation.Running, blocker.State, "shop-001's row stays running while its drive rides out the retry")
		held, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-a")
		require.NoError(t, err)
		assert.Nil(t, held, "the automatic cutover claim is held by the same retry")

		resumed, err := store.Tasks().Get(ctx, firstTask.TaskIdentifier)
		require.NoError(t, err)
		require.NotNil(t, resumed)
		resumed.State = state.Task.Running
		require.NoError(t, store.Tasks().Update(ctx, resumed))
		blocker, err = store.ApplyOperations().CutoverBlocker(ctx, secondID)
		require.NoError(t, err)
		assert.Nil(t, blocker, "once shop-001's retry recovers, shop-001 still copying holds nothing")
		claimed, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed, "shop-002 cuts over once the retry ahead of it has recovered")
		assert.Equal(t, secondID, claimed.ID)
	})

	// CutoverBlocker_ShardSiblingsDoNotTakeTurns verifies that the shard work
	// rows of one deployment never hold each other's requested cutover. They
	// share the deployment's one data-plane apply, which a cutover addresses
	// as a whole, so only an earlier deployment can hold it.
	t.Run("CutoverBlocker_ShardSiblingsDoNotTakeTurns", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "cutover_turn_shard_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_cutover_turn_shard", 912)
		insert := func(deployment, operationKey, opState string) int64 {
			t.Helper()
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: deployment, OperationKey: operationKey, OperationKind: storage.ApplyOperationKindWork,
				State: opState, CutoverPolicy: storage.CutoverPolicyBarrier,
			})
			require.NoError(t, err)
			return id
		}
		copyingShard := insert("eu", "commerce/-80/users", state.ApplyOperation.Running)
		parkedShard := insert("eu", "commerce/80-/users", state.ApplyOperation.WaitingForCutover)
		laterDeployment := insert("us", "commerce/-80/users", state.ApplyOperation.WaitingForCutover)

		blocker, err := store.ApplyOperations().CutoverBlocker(ctx, parkedShard)
		require.NoError(t, err)
		assert.Nil(t, blocker, "a still-copying shard of the same deployment does not hold a parked shard's cutover")

		blocker, err = store.ApplyOperations().CutoverBlocker(ctx, laterDeployment)
		require.NoError(t, err)
		require.NotNil(t, blocker, "a later deployment waits for the earlier deployment's shards")
		assert.Equal(t, copyingShard, blocker.ID)

		require.NoError(t, store.ApplyOperations().UpdateState(ctx, copyingShard, state.ApplyOperation.Stopped))
		blocker, err = store.ApplyOperations().CutoverBlocker(ctx, parkedShard)
		require.NoError(t, err)
		assert.Nil(t, blocker, "a stopped shard of the same deployment does not hold a parked shard's requested cutover")

		blocker, err = store.ApplyOperations().CutoverBlocker(ctx, laterDeployment)
		require.NoError(t, err)
		require.NotNil(t, blocker, "a stopped shard of an earlier deployment still holds a later deployment's cutover")
		assert.Equal(t, copyingShard, blocker.ID)
		assert.Equal(t, "eu", blocker.Deployment)
	})

	// CutoverBlocker_TargetsOfOneDeploymentAreSeparateMembers verifies that the
	// targets of one deployment are separate members. Each target is its own
	// database with its own cutover, so an earlier target holds a later
	// target's cutover exactly as an earlier deployment would, once it has
	// halted, while the shards of one target never hold each other's requested
	// cutover.
	t.Run("CutoverBlocker_TargetsOfOneDeploymentAreSeparateMembers", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "cutover_turn_targets_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_cutover_turn_targets", 916)
		insert := func(target, operationKey, opState string) int64 {
			t.Helper()
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "primary", Target: target, OperationKey: operationKey,
				OperationKind: storage.ApplyOperationKindWork, State: opState, CutoverPolicy: storage.CutoverPolicyBarrier,
			})
			require.NoError(t, err)
			return id
		}
		copyingTarget := insert("orders-001", "orders-001", state.ApplyOperation.Running)
		parkedTarget := insert("orders-002", "orders-002/commerce/-80/users", state.ApplyOperation.WaitingForCutover)
		parkedShard := insert("orders-002", "orders-002/commerce/80-/users", state.ApplyOperation.WaitingForCutover)

		blocker, err := store.ApplyOperations().CutoverBlocker(ctx, parkedTarget)
		require.NoError(t, err)
		assert.Nil(t, blocker, "an earlier target that is still copying does not hold a later target's cutover")

		require.NoError(t, store.ApplyOperations().UpdateState(ctx, copyingTarget, state.ApplyOperation.Stopped))
		blocker, err = store.ApplyOperations().CutoverBlocker(ctx, parkedTarget)
		require.NoError(t, err)
		require.NotNil(t, blocker, "a stopped earlier target of the same deployment holds a later target's cutover")
		assert.Equal(t, copyingTarget, blocker.ID)
		assert.Equal(t, "orders-001", blocker.Target)

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, copyingTarget))
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, parkedTarget, state.ApplyOperation.Stopped))
		blocker, err = store.ApplyOperations().CutoverBlocker(ctx, parkedShard)
		require.NoError(t, err)
		assert.Nil(t, blocker, "a stopped shard of one target never holds another shard of the same target")
	})

	// CutoverBlocker_FailedSiblingFollowsOnFailure verifies that a
	// terminal-failed earlier deployment holds the turn exactly as the
	// automatic cutover claim holds it: under halt it always holds, under
	// continue it never does, and under pause it holds until a release latches
	// the rollout open.
	t.Run("CutoverBlocker_FailedSiblingFollowsOnFailure", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		seed := func(identifier, onFailure string, planID int64) (*storage.Apply, int64, int64) {
			t.Helper()
			lock := CreateLock(t, store, identifier+"_db", storage.DatabaseTypeMySQL)
			apply := CreateApply(t, store, lock, identifier, planID)
			failedID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "eu", State: state.ApplyOperation.Failed,
				CutoverPolicy: storage.CutoverPolicyBarrier, OnFailure: onFailure,
			})
			require.NoError(t, err)
			parkedID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "us", State: state.ApplyOperation.WaitingForCutover,
				CutoverPolicy: storage.CutoverPolicyBarrier, OnFailure: onFailure,
			})
			require.NoError(t, err)
			return apply, failedID, parkedID
		}

		_, haltFailed, haltParked := seed("apply_cutover_turn_halt", storage.OnFailureHalt, 913)
		blocker, err := store.ApplyOperations().CutoverBlocker(ctx, haltParked)
		require.NoError(t, err)
		require.NotNil(t, blocker, "under halt a failed earlier deployment holds the cutover")
		assert.Equal(t, haltFailed, blocker.ID)

		_, _, continueParked := seed("apply_cutover_turn_continue", storage.OnFailureContinue, 914)
		blocker, err = store.ApplyOperations().CutoverBlocker(ctx, continueParked)
		require.NoError(t, err)
		assert.Nil(t, blocker, "under continue a failed earlier deployment does not hold the cutover")

		pauseApply, pauseFailed, pauseParked := seed("apply_cutover_turn_pause", storage.OnFailurePause, 915)
		blocker, err = store.ApplyOperations().CutoverBlocker(ctx, pauseParked)
		require.NoError(t, err)
		require.NotNil(t, blocker, "under pause a failed earlier deployment holds the cutover until released")
		assert.Equal(t, pauseFailed, blocker.ID)
		_, _, err = store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
			ApplyID: pauseApply.ID, Operation: storage.ControlOperationRelease,
			Status: storage.ControlRequestPending, RequestedBy: "cli:alice",
		})
		require.NoError(t, err)
		blocker, err = store.ApplyOperations().CutoverBlocker(ctx, pauseParked)
		require.NoError(t, err)
		assert.Nil(t, blocker, "a release lets the cutover proceed past the failed deployment")
	})

	// FindNextApplyOperation_OrderedCutoverTakesEachShardWhenReady verifies
	// what stays ordered inside one rollout member. Under barrier and under
	// parallel, both shards of payments-001 start their copies together and
	// each cuts over as soon as it is parked: shard 80- does not wait while
	// shard -80 is mid-cutover. The target's finalizer waits until both shards
	// have completed.
	t.Run("FindNextApplyOperation_OrderedCutoverTakesEachShardWhenReady", func(t *testing.T) {
		for _, cutoverPolicy := range []string{storage.CutoverPolicyBarrier, storage.CutoverPolicyParallel} {
			t.Run(cutoverPolicy, func(t *testing.T) {
				testOneTargetsShardsCutOverWhenReady(t, h, cutoverPolicy)
			})
		}
	})

	// FindNextApplyOperation_FinalizerWaitsOnEarlierMembers verifies that a
	// finalizer is held by earlier rollout members the way a cutover is. A
	// VSchema-only rollout over region-a and region-b has one finalizer per
	// member and no work. While region-a's is running, region-b's does not
	// start when the two are separate deployments, under every policy; when
	// they are targets of one deployment, it starts without waiting under
	// barrier and parallel. Once region-a's fails, region-b's stays held under
	// halt, and under pause until an operator releases the rollout, so
	// region-b's VSchema never goes out behind a failed region-a. Under
	// continue it starts once region-a's has failed, and under every policy it
	// starts once region-a's completes.
	t.Run("FindNextApplyOperation_FinalizerWaitsOnEarlierMembers", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			cutoverPolicy string
			onFailure     string
			// earlierState is the state region-a's finalizer settles in before
			// region-b's is offered: running, failed or completed.
			earlierState string
			release      bool
			// targets makes region-a and region-b targets of one deployment
			// instead of two deployments.
			targets       bool
			laterAdmitted bool
		}{
			{name: "rolling_halt_failed", cutoverPolicy: storage.CutoverPolicyRolling, onFailure: storage.OnFailureHalt, earlierState: state.ApplyOperation.Failed},
			{name: "rolling_pause_failed", cutoverPolicy: storage.CutoverPolicyRolling, onFailure: storage.OnFailurePause, earlierState: state.ApplyOperation.Failed},
			{name: "rolling_pause_released", cutoverPolicy: storage.CutoverPolicyRolling, onFailure: storage.OnFailurePause, earlierState: state.ApplyOperation.Failed, release: true, laterAdmitted: true},
			{name: "rolling_continue_failed", cutoverPolicy: storage.CutoverPolicyRolling, onFailure: storage.OnFailureContinue, earlierState: state.ApplyOperation.Failed, laterAdmitted: true},
			{name: "barrier_halt_failed", cutoverPolicy: storage.CutoverPolicyBarrier, onFailure: storage.OnFailureHalt, earlierState: state.ApplyOperation.Failed},
			{name: "barrier_continue_failed", cutoverPolicy: storage.CutoverPolicyBarrier, onFailure: storage.OnFailureContinue, earlierState: state.ApplyOperation.Failed, laterAdmitted: true},
			{name: "parallel_halt_failed", cutoverPolicy: storage.CutoverPolicyParallel, onFailure: storage.OnFailureHalt, earlierState: state.ApplyOperation.Failed},
			{name: "parallel_continue_failed", cutoverPolicy: storage.CutoverPolicyParallel, onFailure: storage.OnFailureContinue, earlierState: state.ApplyOperation.Failed, laterAdmitted: true},
			{name: "barrier_halt_running", cutoverPolicy: storage.CutoverPolicyBarrier, onFailure: storage.OnFailureHalt, earlierState: state.ApplyOperation.Running},
			{name: "barrier_halt_running_targets", cutoverPolicy: storage.CutoverPolicyBarrier, onFailure: storage.OnFailureHalt, earlierState: state.ApplyOperation.Running, targets: true, laterAdmitted: true},
			{name: "barrier_pause_failed", cutoverPolicy: storage.CutoverPolicyBarrier, onFailure: storage.OnFailurePause, earlierState: state.ApplyOperation.Failed},
			{name: "barrier_pause_released", cutoverPolicy: storage.CutoverPolicyBarrier, onFailure: storage.OnFailurePause, earlierState: state.ApplyOperation.Failed, release: true, laterAdmitted: true},
			{name: "parallel_halt_running", cutoverPolicy: storage.CutoverPolicyParallel, onFailure: storage.OnFailureHalt, earlierState: state.ApplyOperation.Running},
			{name: "parallel_halt_running_targets", cutoverPolicy: storage.CutoverPolicyParallel, onFailure: storage.OnFailureHalt, earlierState: state.ApplyOperation.Running, targets: true, laterAdmitted: true},
			{name: "parallel_halt_failed_targets", cutoverPolicy: storage.CutoverPolicyParallel, onFailure: storage.OnFailureHalt, earlierState: state.ApplyOperation.Failed, targets: true},
			{name: "parallel_halt_completed", cutoverPolicy: storage.CutoverPolicyParallel, onFailure: storage.OnFailureHalt, earlierState: state.ApplyOperation.Completed, laterAdmitted: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_finalizer_order_"+tc.name, storage.DatabaseTypeVitess)
				apply := CreateApply(t, store, lock, "apply_operation_finalizer_order_"+tc.name, 915)
				ids := make([]int64, 0, 2)
				for _, member := range []string{"region-a", "region-b"} {
					op := &storage.ApplyOperation{
						ApplyID: apply.ID, Deployment: member,
						OperationKey:  "group_finalizer",
						OperationKind: storage.ApplyOperationKindGroupFinalizer,
						CutoverPolicy: tc.cutoverPolicy, OnFailure: tc.onFailure,
					}
					if tc.targets {
						op.Deployment, op.Target, op.OperationKey = "shop", member, member+"/group_finalizer"
					}
					id, err := store.ApplyOperations().Insert(ctx, op)
					require.NoError(t, err)
					ids = append(ids, id)
				}

				first, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				require.NotNil(t, first)
				require.Equal(t, ids[0], first.ID, "region-a's finalizer starts first")

				if tc.cutoverPolicy == storage.CutoverPolicyRolling || !tc.targets {
					held, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
					require.NoError(t, err)
					assert.Nil(t, held, "region-b's finalizer waits while region-a's is running")
				}

				switch tc.earlierState {
				case state.ApplyOperation.Failed:
					require.NoError(t, store.ApplyOperations().MarkFailed(ctx, ids[0], "vschema apply rejected"))
				case state.ApplyOperation.Completed:
					require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, ids[0]))
				}
				if tc.release {
					heldBeforeRelease, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
					require.NoError(t, err)
					require.Nil(t, heldBeforeRelease, "a paused rollout holds region-b until an operator releases it")
					_, _, err = store.ControlRequests().RequestPending(ctx, &storage.ApplyControlRequest{
						ApplyID:     apply.ID,
						Operation:   storage.ControlOperationRelease,
						Status:      storage.ControlRequestPending,
						RequestedBy: "operator-a",
						Metadata:    []byte(`{}`),
					})
					require.NoError(t, err)
				}

				next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
				require.NoError(t, err)
				if !tc.laterAdmitted {
					assert.Nil(t, next, "region-b's VSchema is never applied behind a failed region-a under %s/%s", tc.cutoverPolicy, tc.onFailure)
					return
				}
				require.NotNil(t, next, "%s admits region-b's finalizer", tc.name)
				assert.Equal(t, ids[1], next.ID)
			})
		}
	})

	// FindNextApplyOperation_BarrierStartsLaterCopyPastParkedMemberFinalizer
	// verifies that an earlier member's pending finalizer does not turn barrier
	// into rolling. payments-001 and payments-002 each have two shards of
	// orders and an orders finalizer. Once payments-001's shards park at the
	// barrier, payments-002's copies start even though payments-001's finalizer
	// is still pending. payments-002 does not wait for that finalizer at its
	// cutover either: once payments-001's shards have cut over, payments-002
	// cuts over while payments-001's finalizer is still pending.
	t.Run("FindNextApplyOperation_BarrierStartsLaterCopyPastParkedMemberFinalizer", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_barrier_finalizer_db", storage.DatabaseTypeVitess)
		apply := CreateApply(t, store, lock, "apply_operation_barrier_finalizer", 916)
		shards, finalizers := insertShardedMembers(t, store, apply.ID, storage.CutoverPolicyBarrier, storage.OnFailureHalt,
			"payments-001", "payments-002")

		for _, target := range []string{"payments-001", "payments-002"} {
			for _, want := range shards[target] {
				claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				require.NotNil(t, claimed, "%s's copies start while every earlier member is at the barrier", target)
				assert.Equal(t, want, claimed.ID)
				parkAtBarrier(t, store, claimed)
			}
		}
		idle, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, idle, "neither finalizer starts while its target's shards are parked")

		for _, want := range shards["payments-001"] {
			cutover, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-a")
			require.NoError(t, err)
			require.NotNil(t, cutover)
			assert.Equal(t, want, cutover.ID, "payments-001's shards are taken first, in list order")
			require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, want))
		}

		next, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, next, "payments-002 cuts over while payments-001's finalizer is pending")
		assert.Equal(t, shards["payments-002"][0], next.ID)

		finalizer, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, finalizer)
		assert.Equal(t, finalizers["payments-001"], finalizer.ID, "payments-001's finalizer starts once its shards complete")
	})

	// FindNextApplyOperation_BarrierNeverParksLaterCopyBehindOrphanedFinalizer
	// verifies what happens to payments-002 when shard -80 of payments-001
	// fails under barrier, either while copying or at its cutover, which leaves
	// payments-001's orders finalizer pending with nothing that will ever start
	// it. Under halt, and under pause until a release, payments-002 goes no
	// further than it already had: a copy that had not started stays pending,
	// and one parked at the barrier stays parked. Under continue and a released
	// pause, payments-002 goes all the way through: it copies, cuts over and
	// publishes its finalizer, so no copy sits parked behind a finalizer
	// nothing will run.
	t.Run("FindNextApplyOperation_BarrierNeverParksLaterCopyBehindOrphanedFinalizer", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			onFailure string
			release   bool
			// failAtCutover fails shard -80 of payments-001 at its cutover,
			// after payments-002's copies parked, instead of while copying.
			failAtCutover bool
			laterAdmitted bool
		}{
			{name: "copy_halt", onFailure: storage.OnFailureHalt},
			{name: "copy_pause", onFailure: storage.OnFailurePause},
			{name: "copy_pause_released", onFailure: storage.OnFailurePause, release: true, laterAdmitted: true},
			{name: "copy_continue", onFailure: storage.OnFailureContinue, laterAdmitted: true},
			{name: "cutover_halt", onFailure: storage.OnFailureHalt, failAtCutover: true},
			{name: "cutover_continue", onFailure: storage.OnFailureContinue, failAtCutover: true, laterAdmitted: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_orphaned_finalizer_"+tc.name, storage.DatabaseTypeVitess)
				apply := CreateApply(t, store, lock, "apply_operation_orphaned_finalizer_"+tc.name, 917)
				shards, finalizers := insertShardedMembers(t, store, apply.ID, storage.CutoverPolicyBarrier, tc.onFailure,
					"payments-001", "payments-002")
				failed, survivor := shards["payments-001"][0], shards["payments-001"][1]

				// Both shards of payments-001 start copying before either
				// finishes, as parallel shards do; a shard that has not started
				// never starts after its sibling fails under halt or pause.
				var started []*storage.ApplyOperation
				for _, want := range shards["payments-001"] {
					claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
					require.NoError(t, err)
					require.NotNil(t, claimed)
					require.Equal(t, want, claimed.ID)
					started = append(started, claimed)
				}
				for _, claimed := range started {
					if claimed.ID == failed && !tc.failAtCutover {
						require.NoError(t, store.ApplyOperations().MarkFailed(ctx, failed, "duplicate key name 'idx_orders_source'"))
						continue
					}
					parkAtBarrier(t, store, claimed)
				}
				if tc.failAtCutover {
					for _, want := range shards["payments-002"] {
						claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
						require.NoError(t, err)
						require.NotNil(t, claimed, "payments-002 copies while payments-001 is at the barrier")
						require.Equal(t, want, claimed.ID)
						parkAtBarrier(t, store, claimed)
					}
					cutover, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-a")
					require.NoError(t, err)
					require.NotNil(t, cutover)
					require.Equal(t, failed, cutover.ID)
					require.NoError(t, store.ApplyOperations().MarkFailed(ctx, failed, "cutover rename timed out"))
				}
				if tc.release {
					requestControl(t, store, apply.ID, storage.ControlOperationRelease)
				}

				if !tc.laterAdmitted {
					if tc.onFailure == storage.OnFailureHalt {
						// Under halt, a driver claims payments-001's parked
						// shard so it can cancel it (ST-10); the claim keeps
						// the shard parked and starts no copy.
						halted, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
						require.NoError(t, err)
						require.NotNil(t, halted, "the parked payments-001 shard is claimed to be cancelled under %s", tc.name)
						assert.Equal(t, survivor, halted.ID)
						assert.Equal(t, state.ApplyOperation.WaitingForCutover, halted.State)
					}
					copyStart, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
					require.NoError(t, err)
					assert.Nil(t, copyStart, "no payments-002 copy starts behind a failed payments-001 under %s", tc.name)
					cutover, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-b")
					require.NoError(t, err)
					assert.Nil(t, cutover, "nothing cuts over behind a failed payments-001 under %s", tc.name)
					return
				}

				if !tc.failAtCutover {
					for _, want := range shards["payments-002"] {
						claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
						require.NoError(t, err)
						require.NotNil(t, claimed, "%s goes on to payments-002's copies", tc.name)
						require.Equal(t, want, claimed.ID)
						parkAtBarrier(t, store, claimed)
					}
				}
				for _, want := range []int64{survivor, shards["payments-002"][0], shards["payments-002"][1]} {
					cutover, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-b")
					require.NoError(t, err)
					require.NotNil(t, cutover, "a parked copy is not held behind payments-001's orphaned finalizer under %s", tc.name)
					require.Equal(t, want, cutover.ID)
					require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, want))
				}
				finalizer, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
				require.NoError(t, err)
				require.NotNil(t, finalizer, "payments-002 publishes its finalizer under %s", tc.name)
				assert.Equal(t, finalizers["payments-002"], finalizer.ID)

				idle, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
				require.NoError(t, err)
				assert.Nil(t, idle, "payments-001's finalizer never starts: shard -80 of its work failed")
				orphan, err := store.ApplyOperations().Get(ctx, finalizers["payments-001"])
				require.NoError(t, err)
				require.NotNil(t, orphan)
				assert.Equal(t, state.ApplyOperation.Pending, orphan.State)
			})
		}
	})

	// FindNextApplyOperation_RollingPassesOrphanedFinalizer verifies the
	// orphaned-finalizer exemption under rolling, where a later member's copy
	// waits for every earlier row to complete. Shard -80 of payments-001
	// fails and shard 80- completes, which leaves payments-001's orders
	// finalizer pending with nothing that will ever start it. Under halt
	// payments-002 never starts. Under continue payments-002 copies and
	// publishes its finalizer, rather than waiting on payments-001's
	// finalizer to complete.
	t.Run("FindNextApplyOperation_RollingPassesOrphanedFinalizer", func(t *testing.T) {
		for _, tc := range []struct {
			onFailure     string
			laterAdmitted bool
		}{
			{onFailure: storage.OnFailureHalt},
			{onFailure: storage.OnFailureContinue, laterAdmitted: true},
		} {
			t.Run(tc.onFailure, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_rolling_orphan_"+tc.onFailure, storage.DatabaseTypeVitess)
				apply := CreateApply(t, store, lock, "apply_operation_rolling_orphan_"+tc.onFailure, 924)
				shards, finalizers := insertShardedMembers(t, store, apply.ID, storage.CutoverPolicyRolling, tc.onFailure,
					"payments-001", "payments-002")
				for _, want := range shards["payments-001"] {
					claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
					require.NoError(t, err)
					require.NotNil(t, claimed)
					require.Equal(t, want, claimed.ID)
				}
				require.NoError(t, store.ApplyOperations().MarkFailed(ctx, shards["payments-001"][0], "duplicate key name 'idx_orders_source'"))
				require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, shards["payments-001"][1]))

				if !tc.laterAdmitted {
					next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
					require.NoError(t, err)
					assert.Nil(t, next, "no payments-002 copy starts behind a failed payments-001 under halt")
					return
				}
				for _, want := range shards["payments-002"] {
					claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
					require.NoError(t, err)
					require.NotNil(t, claimed, "continue starts payments-002's copies past payments-001's orphaned finalizer")
					require.Equal(t, want, claimed.ID)
					require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, want))
				}
				finalizer, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
				require.NoError(t, err)
				require.NotNil(t, finalizer, "payments-002 publishes its finalizer under continue")
				assert.Equal(t, finalizers["payments-002"], finalizer.ID)
				idle, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
				require.NoError(t, err)
				assert.Nil(t, idle, "payments-001's finalizer never starts: shard -80 of its work failed")
			})
		}
	})

	// FindNextApplyOperation_FinalizerScopedToItsNamespace verifies that a
	// namespace's finalizer waits for, and is orphaned by, its own namespace's
	// work only. Target orders-001 of a targets list runs ns_0 and ns_1 under
	// rolling and continue. When one namespace's shard fails and the other's
	// completes, the surviving namespace's finalizer starts, orders-002 waits
	// for it to complete, and the failed namespace's finalizer never starts.
	// A single-target apply keys the same rows without the target, and its
	// surviving finalizer starts the same way.
	t.Run("FindNextApplyOperation_FinalizerScopedToItsNamespace", func(t *testing.T) {
		for _, shape := range []struct {
			name        string
			targetsList bool
		}{
			{name: "targets_list", targetsList: true},
			{name: "single_target"},
		} {
			for _, failing := range []string{"ns_0", "ns_1"} {
				t.Run(shape.name+"/"+failing+"_fails", func(t *testing.T) {
					ctx := t.Context()
					store := h.NewStorage(t)
					lock := CreateLock(t, store, "operation_finalizer_scope_db", storage.DatabaseTypeVitess)
					apply := CreateApply(t, store, lock, "apply_operation_finalizer_scope", 923)
					insert := func(target, scopedKey, kind string) int64 {
						t.Helper()
						key := scopedKey
						if shape.targetsList {
							key = storage.TargetOperationKey(target, scopedKey)
						}
						id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
							ApplyID: apply.ID, Deployment: "orders", Target: target, OperationKey: key, OperationKind: kind,
							CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureContinue,
						})
						require.NoError(t, err)
						return id
					}
					work := map[string]int64{}
					finalizers := map[string]int64{}
					for _, namespace := range []string{"ns_0", "ns_1"} {
						work[namespace] = insert("orders-001", storage.ShardOperationKey(namespace, "-80", "orders"), storage.ApplyOperationKindWork)
					}
					for _, namespace := range []string{"ns_0", "ns_1"} {
						finalizers[namespace] = insert("orders-001", namespace+storage.OperationKeyDelimiter+state.GroupFinalizerKeySegment, storage.ApplyOperationKindGroupFinalizer)
					}
					var laterTarget int64
					if shape.targetsList {
						laterTarget = insert("orders-002", storage.ShardOperationKey("ns_0", "-80", "orders"), storage.ApplyOperationKindWork)
					}
					succeeding := "ns_1"
					if failing == "ns_1" {
						succeeding = "ns_0"
					}

					for _, want := range []int64{work["ns_0"], work["ns_1"]} {
						claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
						require.NoError(t, err)
						require.NotNil(t, claimed)
						require.Equal(t, want, claimed.ID)
					}
					require.NoError(t, store.ApplyOperations().MarkFailed(ctx, work[failing], "duplicate key name 'idx_orders_source'"))
					require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, work[succeeding]))

					finalizer, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
					require.NoError(t, err)
					require.NotNil(t, finalizer, "%s's finalizer starts: its own work completed", succeeding)
					assert.Equal(t, finalizers[succeeding], finalizer.ID, "%s's failure neither blocks nor orphans %s's finalizer", failing, succeeding)

					held, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
					require.NoError(t, err)
					assert.Nil(t, held, "nothing else starts while %s's finalizer runs: %s's finalizer is dead and orders-002 waits under rolling", succeeding, failing)

					require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, finalizer.ID))
					next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
					require.NoError(t, err)
					if !shape.targetsList {
						assert.Nil(t, next, "%s's finalizer never starts: its own work failed", failing)
						return
					}
					require.NotNil(t, next, "orders-002 starts once orders-001's owed finalization completed")
					assert.Equal(t, laterTarget, next.ID)
					idle, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-d")
					require.NoError(t, err)
					assert.Nil(t, idle, "%s's finalizer never starts: its own work failed", failing)
				})
			}
		}
	})

	// Finalizer_ScopeComparesByteForByte verifies that a finalizer's scope
	// matches work keys byte-for-byte on every dialect, as
	// state.FinalizerFinalizesWork does, even where the storage collation
	// folds case and accents. Target orders-001 of a targets list has two
	// namespaces whose names differ only by case (or accent): one has shard
	// work, and the other has only a VSchema change, so only a finalizer.
	// When the shard fails, the other namespace's finalizer is still owed, and
	// it starts, because it neither waits for nor is orphaned by work in a
	// different namespace.
	t.Run("Finalizer_ScopeComparesByteForByte", func(t *testing.T) {
		for _, tc := range []struct {
			name, workNamespace, finalizerNamespace string
		}{
			{name: "case", workNamespace: "Orders", finalizerNamespace: "orders"},
			{name: "accent", workNamespace: "café", finalizerNamespace: "cafe"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "finalizer_scope_bytes_db", storage.DatabaseTypeVitess)
				apply := CreateApply(t, store, lock, "apply_finalizer_scope_bytes", 925)
				insert := func(target, scopedKey, kind string) int64 {
					t.Helper()
					id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
						ApplyID: apply.ID, Deployment: "orders", Target: target,
						OperationKey: storage.TargetOperationKey(target, scopedKey), OperationKind: kind,
						CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureContinue,
					})
					require.NoError(t, err)
					return id
				}
				work := insert("orders-001", storage.ShardOperationKey(tc.workNamespace, "-80", "orders"), storage.ApplyOperationKindWork)
				finalizer := insert("orders-001", tc.finalizerNamespace+storage.OperationKeyDelimiter+state.GroupFinalizerKeySegment, storage.ApplyOperationKindGroupFinalizer)
				require.NoError(t, store.ApplyOperations().MarkFailed(ctx, work, "duplicate key name 'idx_orders_source'"))

				claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				require.NotNil(t, claimed, "%s's finalizer does not wait for %s's work", tc.finalizerNamespace, tc.workNamespace)
				assert.Equal(t, finalizer, claimed.ID)
			})
		}
	})

	// FindNextApplyOperation_BarrierHoldsLaterCopyBehindUnsettledFinalizer
	// verifies which earlier finalizer states count as at the barrier. Both
	// shards of payments-001 have completed. While payments-001's finalizer is
	// running, payments-002's copy starts. Once that finalizer is failed,
	// failed_retryable or stopped, payments-002's copy stays pending under
	// halt, as it would behind work in the same state.
	t.Run("FindNextApplyOperation_BarrierHoldsLaterCopyBehindUnsettledFinalizer", func(t *testing.T) {
		for _, tc := range []struct {
			finalizerState string
			laterAdmitted  bool
		}{
			{finalizerState: state.ApplyOperation.Running, laterAdmitted: true},
			{finalizerState: state.ApplyOperation.Failed},
			{finalizerState: state.ApplyOperation.FailedRetryable},
			{finalizerState: state.ApplyOperation.Stopped},
		} {
			t.Run(tc.finalizerState, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_barrier_finalizer_state_"+tc.finalizerState, storage.DatabaseTypeVitess)
				apply := CreateApply(t, store, lock, "apply_operation_barrier_finalizer_state_"+tc.finalizerState, 918)
				shards, finalizers := insertShardedMembers(t, store, apply.ID, storage.CutoverPolicyBarrier, storage.OnFailureHalt,
					"payments-001", "payments-002")
				for _, id := range shards["payments-001"] {
					require.NoError(t, store.ApplyOperations().UpdateState(ctx, id, state.ApplyOperation.Completed))
				}
				require.NoError(t, store.ApplyOperations().UpdateState(ctx, finalizers["payments-001"], tc.finalizerState))

				next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				if !tc.laterAdmitted {
					assert.Nil(t, next, "payments-002's copy stays pending behind a %s payments-001 finalizer", tc.finalizerState)
					return
				}
				require.NotNil(t, next, "payments-002's copy starts while payments-001's finalizer is %s", tc.finalizerState)
				assert.Equal(t, shards["payments-002"][0], next.ID)
			})
		}
	})

	// FindNextApplyOperation_BarrierHoldsParkedCutoverBehindFailedFinalizer
	// verifies that payments-002, parked at the barrier, does not cut over or
	// publish once payments-001's finalizer has failed under halt, and does
	// both under continue.
	t.Run("FindNextApplyOperation_BarrierHoldsParkedCutoverBehindFailedFinalizer", func(t *testing.T) {
		for _, tc := range []struct {
			onFailure     string
			laterAdmitted bool
		}{
			{onFailure: storage.OnFailureHalt},
			{onFailure: storage.OnFailureContinue, laterAdmitted: true},
		} {
			t.Run(tc.onFailure, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_barrier_failed_finalizer_"+tc.onFailure, storage.DatabaseTypeVitess)
				apply := CreateApply(t, store, lock, "apply_operation_barrier_failed_finalizer_"+tc.onFailure, 919)
				shards, finalizers := insertShardedMembers(t, store, apply.ID, storage.CutoverPolicyBarrier, tc.onFailure,
					"payments-001", "payments-002")
				for _, id := range shards["payments-001"] {
					require.NoError(t, store.ApplyOperations().UpdateState(ctx, id, state.ApplyOperation.Completed))
				}
				require.NoError(t, store.ApplyOperations().MarkFailed(ctx, finalizers["payments-001"], "vschema apply rejected"))
				for _, id := range shards["payments-002"] {
					require.NoError(t, store.ApplyOperations().UpdateState(ctx, id, state.ApplyOperation.WaitingForCutover))
				}

				cutover, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-a")
				require.NoError(t, err)
				if !tc.laterAdmitted {
					assert.Nil(t, cutover, "payments-002 stays parked behind payments-001's failed finalizer under halt")
					finalizer, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
					require.NoError(t, err)
					assert.Nil(t, finalizer, "payments-002's finalizer does not start behind payments-001's failed finalizer under halt")
					return
				}
				require.NotNil(t, cutover, "continue lets payments-002 cut over past payments-001's failed finalizer")
				assert.Equal(t, shards["payments-002"][0], cutover.ID)
			})
		}
	})

	// FindNextApplyOperation_StartResumesStoppedFinalizerInOrder verifies that
	// stop and start do not reorder a finalizer. A stop moves a finalizer that
	// had not started to stopped. After start, region-b's finalizer stays
	// stopped while region-a's has failed, and resumes once region-a's has
	// completed; and payments-001's finalizer stays stopped until both of its
	// shards, resumed by the same start, have completed.
	t.Run("FindNextApplyOperation_StartResumesStoppedFinalizerInOrder", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			earlierFails  bool
			laterAdmitted bool
		}{
			{name: "earlier_failed", earlierFails: true},
			{name: "earlier_completed", laterAdmitted: true},
		} {
			t.Run("earlier_member_"+tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_restart_finalizer_"+tc.name, storage.DatabaseTypeVitess)
				apply := CreateApply(t, store, lock, "apply_operation_restart_finalizer_"+tc.name, 920)
				ids := make([]int64, 0, 2)
				for _, deployment := range []string{"region-a", "region-b"} {
					id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
						ApplyID: apply.ID, Deployment: deployment,
						OperationKey:  "group_finalizer",
						OperationKind: storage.ApplyOperationKindGroupFinalizer,
						CutoverPolicy: storage.CutoverPolicyBarrier, OnFailure: storage.OnFailureHalt,
					})
					require.NoError(t, err)
					ids = append(ids, id)
				}
				first, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				require.NotNil(t, first)
				require.Equal(t, ids[0], first.ID)
				stopped, err := store.ApplyOperations().MarkPendingStoppedByApply(ctx, apply.ID)
				require.NoError(t, err)
				require.Equal(t, int64(1), stopped, "the stop moves region-b's pending finalizer to stopped")
				if tc.earlierFails {
					require.NoError(t, store.ApplyOperations().MarkFailed(ctx, ids[0], "vschema apply rejected"))
				} else {
					require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, ids[0]))
				}
				requestControl(t, store, apply.ID, storage.ControlOperationStart)

				next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
				require.NoError(t, err)
				if !tc.laterAdmitted {
					assert.Nil(t, next, "start does not publish region-b's VSchema behind a failed region-a")
					return
				}
				require.NotNil(t, next, "start resumes region-b's finalizer once region-a's has completed")
				assert.Equal(t, ids[1], next.ID)
				assert.Equal(t, state.ApplyOperation.Stopped, next.State, "the claim returns the pre-transition state")
			})
		}

		t.Run("own_work", func(t *testing.T) {
			ctx := t.Context()
			store := h.NewStorage(t)
			lock := CreateLock(t, store, "operation_restart_finalizer_own_work", storage.DatabaseTypeVitess)
			apply := CreateApply(t, store, lock, "apply_operation_restart_finalizer_own_work", 921)
			shards, finalizers := insertShardedMembers(t, store, apply.ID, storage.CutoverPolicyBarrier, storage.OnFailureHalt,
				"payments-001")
			for _, want := range shards["payments-001"] {
				claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				require.NotNil(t, claimed)
				require.Equal(t, want, claimed.ID)
			}
			stopped, err := store.ApplyOperations().MarkPendingStoppedByApply(ctx, apply.ID)
			require.NoError(t, err)
			require.Equal(t, int64(1), stopped, "the stop moves the pending finalizer to stopped")
			for _, id := range shards["payments-001"] {
				require.NoError(t, store.ApplyOperations().UpdateState(ctx, id, state.ApplyOperation.Stopped))
			}
			requestControl(t, store, apply.ID, storage.ControlOperationStart)

			for _, want := range shards["payments-001"] {
				resumed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
				require.NoError(t, err)
				require.NotNil(t, resumed, "start resumes payments-001's shards")
				require.Equal(t, want, resumed.ID)
			}
			require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, shards["payments-001"][0]))
			early, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
			require.NoError(t, err)
			assert.Nil(t, early, "the finalizer stays stopped while shard 80- is still resuming")

			require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, shards["payments-001"][1]))
			finalizer, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
			require.NoError(t, err)
			require.NotNil(t, finalizer, "start resumes the finalizer once both shards have completed")
			assert.Equal(t, finalizers["payments-001"], finalizer.ID)
		})
	})

	// FindNextApplyOperation_StartResumesNeverStartedWorkInOrder verifies that
	// stop and start do not reorder a rolling rollout's work. region-a's copy
	// is running when the stop lands, so its drive stops it, and the stop
	// moves region-b's pending copy to stopped before it ever started. On
	// start region-a resumes at once, since it is recovering work it began.
	// region-b stays stopped while region-a is still copying, and once
	// region-a has failed under halt; it resumes once region-a has completed,
	// or has failed under continue.
	t.Run("FindNextApplyOperation_StartResumesNeverStartedWorkInOrder", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			onFailure      string
			earlierOutcome string
			laterAdmitted  bool
		}{
			{name: "earlier_still_copying", onFailure: storage.OnFailureHalt},
			{name: "earlier_completed", onFailure: storage.OnFailureHalt, earlierOutcome: state.ApplyOperation.Completed, laterAdmitted: true},
			{name: "earlier_failed_halt", onFailure: storage.OnFailureHalt, earlierOutcome: state.ApplyOperation.Failed},
			{name: "earlier_failed_continue", onFailure: storage.OnFailureContinue, earlierOutcome: state.ApplyOperation.Failed, laterAdmitted: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_restart_work_"+tc.name, storage.DatabaseTypeMySQL)
				apply := CreateApply(t, store, lock, "apply_operation_restart_work_"+tc.name, 922)
				ids := make([]int64, 0, 2)
				for _, deployment := range []string{"region-a", "region-b"} {
					id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
						ApplyID: apply.ID, Deployment: deployment,
						OperationKind: storage.ApplyOperationKindWork,
						CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: tc.onFailure,
					})
					require.NoError(t, err)
					ids = append(ids, id)
				}
				first, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				require.NotNil(t, first)
				require.Equal(t, ids[0], first.ID)
				stopped, err := store.ApplyOperations().MarkPendingStoppedByApply(ctx, apply.ID)
				require.NoError(t, err)
				require.Equal(t, int64(1), stopped, "the stop moves region-b's pending copy to stopped")
				require.NoError(t, store.ApplyOperations().UpdateState(ctx, ids[0], state.ApplyOperation.Stopped))
				requestControl(t, store, apply.ID, storage.ControlOperationStart)

				resumed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
				require.NoError(t, err)
				require.NotNil(t, resumed, "start resumes region-a's copy, which had started")
				require.Equal(t, ids[0], resumed.ID)
				switch tc.earlierOutcome {
				case state.ApplyOperation.Completed:
					require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, ids[0]))
				case state.ApplyOperation.Failed:
					require.NoError(t, store.ApplyOperations().MarkFailed(ctx, ids[0], "duplicate key name"))
				}

				next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-c")
				require.NoError(t, err)
				if !tc.laterAdmitted {
					assert.Nil(t, next, "start does not begin region-b's copy under %s", tc.name)
					return
				}
				require.NotNil(t, next, "start resumes region-b's copy under %s", tc.name)
				assert.Equal(t, ids[1], next.ID)
				assert.Equal(t, state.ApplyOperation.Stopped, next.State, "the claim returns the pre-transition state")
			})
		}

		// A row the stop caught before it started resumes only while its
		// parent apply is claimable, as a pending row starts only then: under
		// a stopped parent with a pending start it resumes, and under a parent
		// that has settled failed it stays stopped even with a start pending.
		for _, tc := range []struct {
			parentState string
			admitted    bool
		}{
			{parentState: state.Apply.Stopped, admitted: true},
			{parentState: state.Apply.Failed},
		} {
			t.Run("parent_"+tc.parentState, func(t *testing.T) {
				ctx := t.Context()
				store := h.NewStorage(t)
				lock := CreateLock(t, store, "operation_restart_work_parent_"+tc.parentState, storage.DatabaseTypeMySQL)
				apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_operation_restart_work_parent_"+tc.parentState, 923, tc.parentState, "staging")
				id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
					ApplyID: apply.ID, Deployment: "region-a",
					OperationKind: storage.ApplyOperationKindWork,
					CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt,
				})
				require.NoError(t, err)
				require.NoError(t, store.ApplyOperations().UpdateState(ctx, id, state.ApplyOperation.Stopped))
				requestControl(t, store, apply.ID, storage.ControlOperationStart)

				next, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
				require.NoError(t, err)
				if !tc.admitted {
					assert.Nil(t, next, "a row that never started does not resume under a %s parent", tc.parentState)
					return
				}
				require.NotNil(t, next, "a row that never started resumes under a %s parent with a pending start", tc.parentState)
				assert.Equal(t, id, next.ID)
			})
		}
	})

	// FindNextApplyOperation_CapsDriversPerApply verifies that one wide fan-out
	// cannot take the whole driver pool. A sharded apply with more claimable
	// shards than the cap allows occupies exactly the cap's worth of drivers, so
	// other databases' work still gets claimed while it runs.
	t.Run("FindNextApplyOperation_CapsDriversPerApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_cap_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_cap", 909)

		shards := storage.DefaultMaxDriversPerApply + 2
		for i := range shards {
			_, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "region-a",
				OperationKey:  fmt.Sprintf("commerce/shard-%d/users", i),
				OperationKind: storage.ApplyOperationKindWork,
			})
			require.NoError(t, err)
		}

		claimed := 0
		for range shards + 1 {
			got, claimErr := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
			require.NoError(t, claimErr)
			if got == nil {
				break
			}
			assert.Equal(t, apply.ID, got.ApplyID)
			claimed++
		}
		assert.Equal(t, storage.DefaultMaxDriversPerApply, claimed, "a wide apply occupies exactly the cap's worth of drivers, not every claimable shard")
	})

	// FindNextApplyOperation_CapsDriversPerDeployment verifies that a
	// deployment with a lower cap than the server's is held to it. A parallel
	// apply queues three shards on region-a ahead of one on region-b; with region-a
	// capped at one operation in staging, the second claim skips region-a's
	// older shards and takes region-b's. A cap given for another environment
	// does not bind this apply, so the same shards then claim up to the
	// server's cap.
	t.Run("FindNextApplyOperation_CapsDriversPerDeployment", func(t *testing.T) {
		require.Equal(t, 2, storage.DefaultMaxDriversPerApply, "the scenario fills the server's cap with one operation per deployment")
		seed := func(t *testing.T, store storage.Storage, name string) {
			t.Helper()
			lock := CreateLock(t, store, name+"_db", storage.DatabaseTypeMySQL)
			apply := CreateApply(t, store, lock, name, 910)
			for _, op := range []struct{ deployment, key string }{
				{"region-a", "commerce/-40/users"},
				{"region-a", "commerce/40-80/users"},
				{"region-a", "commerce/80-/users"},
				{"region-b", "commerce/-/users"},
			} {
				_, err := store.ApplyOperations().Insert(t.Context(), &storage.ApplyOperation{
					ApplyID: apply.ID, Deployment: op.deployment, OperationKey: op.key,
					OperationKind: storage.ApplyOperationKindWork,
					// parallel drops the copy-phase ordering between
					// deployments, so only the caps decide what starts.
					CutoverPolicy: storage.CutoverPolicyParallel,
				})
				require.NoError(t, err)
			}
		}
		claimAll := func(t *testing.T, store storage.Storage, opts ...storage.OperationClaimOption) []string {
			t.Helper()
			var claimed []string
			for range 5 {
				got, err := store.ApplyOperations().FindNextApplyOperation(t.Context(), "driver-a", opts...)
				require.NoError(t, err)
				if got == nil {
					break
				}
				claimed = append(claimed, got.Deployment+" "+got.OperationKey)
			}
			return claimed
		}

		t.Run("deployment cap binds its own environment", func(t *testing.T) {
			store := h.NewStorage(t)
			seed(t, store, "apply_deployment_cap")
			claimed := claimAll(t, store, storage.CapDeploymentDrivers(storage.DeploymentDriverCap{
				Deployment: "region-a", Environment: "staging", MaxDriversPerApply: 1,
			}))
			assert.Equal(t, []string{"region-a commerce/-40/users", "region-b commerce/-/users"}, claimed,
				"region-a runs one operation at once, so the next claim passes its queued shards for region-b's")
		})

		t.Run("deployment cap of another environment does not bind", func(t *testing.T) {
			store := h.NewStorage(t)
			seed(t, store, "apply_deployment_cap_other_env")
			claimed := claimAll(t, store, storage.CapDeploymentDrivers(storage.DeploymentDriverCap{
				Deployment: "region-a", Environment: "production", MaxDriversPerApply: 1,
			}))
			assert.Equal(t, []string{"region-a commerce/-40/users", "region-a commerce/40-80/users"}, claimed,
				"a staging apply is bounded by the server's cap alone when only production's region-a is capped")
		})

		// Every arm that starts work is capped, not only the first start: a
		// start after a stop, a deferred deploy, and a failed_retryable
		// redispatch each pass region-a's queued shards for region-b's once
		// region-a holds its one operation.
		for _, arm := range []struct {
			name       string
			key        string
			applyState string
			opState    string
			control    storage.ControlOperation
		}{
			{name: "start after a stop", key: "resume", applyState: state.Apply.Stopped, opState: state.ApplyOperation.Stopped, control: storage.ControlOperationStart},
			{name: "deferred deploy", key: "deploy", applyState: state.Apply.WaitingForDeploy, opState: state.ApplyOperation.Running, control: storage.ControlOperationStart},
			{name: "failed_retryable redispatch", key: "redispatch", applyState: state.Apply.FailedRetryable, opState: state.ApplyOperation.FailedRetryable},
		} {
			t.Run("deployment cap binds a "+arm.name, func(t *testing.T) {
				store := h.NewStorage(t)
				name := "apply_deployment_cap_" + arm.key
				lock := CreateLock(t, store, name+"_db", storage.DatabaseTypeMySQL)
				apply := CreateApplyWithStateAndEnv(t, store, lock, name, 910, arm.applyState, "staging")
				for _, op := range []struct{ deployment, key string }{
					{"region-a", "commerce/-40/users"},
					{"region-a", "commerce/40-80/users"},
					{"region-a", "commerce/80-/users"},
					{"region-b", "commerce/-/users"},
				} {
					_, err := store.ApplyOperations().Insert(t.Context(), &storage.ApplyOperation{
						ApplyID: apply.ID, Deployment: op.deployment, OperationKey: op.key,
						OperationKind: storage.ApplyOperationKindWork,
						CutoverPolicy: storage.CutoverPolicyParallel,
						State:         arm.opState,
					})
					require.NoError(t, err)
				}
				if arm.control != "" {
					requestControl(t, store, apply.ID, arm.control)
				}
				claimed := claimAll(t, store, storage.CapDeploymentDrivers(storage.DeploymentDriverCap{
					Deployment: "region-a", Environment: "staging", MaxDriversPerApply: 1,
				}))
				assert.Equal(t, []string{"region-a commerce/-40/users", "region-b commerce/-/users"}, claimed,
					"region-a runs one operation at once, so the next claim passes its queued shards for region-b's")
			})
		}
	})

	// FindNextApplyOperation_SkipDeferredCutoverWork verifies the claim a
	// driver reserved for everything but deferred-cutover work makes. It never
	// starts or recovers an operation of an apply deferring its cutover, so it
	// takes the regular apply's operation even though the deferred one queued
	// first, and leaves the deferred one to the other drivers. It still claims
	// a deferred operation to deliver a stop or cancel, since that ends the
	// work, including recovering a crashed drive of one with a stop pending.
	t.Run("FindNextApplyOperation_SkipDeferredCutoverWork", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		deferredApply := CreateApply(t, store, CreateLock(t, store, "operation_skip_deferred_db", storage.DatabaseTypeMySQL), "apply_operation_skip_deferred", 931)
		deferredApply.Options = []byte(`{"defer_cutover":true}`)
		require.NoError(t, store.Applies().Update(ctx, deferredApply))
		regularApply := CreateApply(t, store, CreateLock(t, store, "operation_skip_regular_db", storage.DatabaseTypeMySQL), "apply_operation_skip_regular", 932)

		insert := func(apply *storage.Apply) int64 {
			t.Helper()
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "region-a",
				OperationKey:  "commerce/-80/users",
				OperationKind: storage.ApplyOperationKindWork,
			})
			require.NoError(t, err)
			return id
		}
		deferredOp := insert(deferredApply)
		regularOp := insert(regularApply)

		claimSkipping := func() *storage.ApplyOperation {
			t.Helper()
			got, err := store.ApplyOperations().FindNextApplyOperation(ctx, "reserved-driver", storage.SkipDeferredCutoverWork())
			require.NoError(t, err)
			return got
		}
		claim := func() *storage.ApplyOperation {
			t.Helper()
			got, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
			require.NoError(t, err)
			return got
		}

		got := claimSkipping()
		require.NotNil(t, got, "the reserved driver takes the regular apply's operation")
		assert.Equal(t, regularOp, got.ID)
		assert.Nil(t, claimSkipping(), "the reserved driver does not start the deferred apply's operation")

		got = claim()
		require.NotNil(t, got, "any other driver starts the deferred apply's operation")
		assert.Equal(t, deferredOp, got.ID)

		released, err := store.ApplyOperations().ReleaseClaim(ctx, got.Lease())
		require.NoError(t, err)
		require.True(t, released)
		assert.Nil(t, claimSkipping(), "the reserved driver does not recover the deferred apply's stale operation")
		got = claim()
		require.NotNil(t, got, "any other driver recovers the deferred apply's stale operation")
		assert.Equal(t, deferredOp, got.ID)

		released, err = store.ApplyOperations().ReleaseClaim(ctx, got.Lease())
		require.NoError(t, err)
		require.True(t, released)
		requestControl(t, store, deferredApply.ID, storage.ControlOperationStop)
		got = claimSkipping()
		require.NotNil(t, got, "the reserved driver recovers the deferred apply's stale operation to deliver its pending stop")
		assert.Equal(t, deferredOp, got.ID)

		require.NoError(t, store.ApplyOperations().UpdateState(ctx, deferredOp, state.ApplyOperation.Stopped))
		requestControl(t, store, deferredApply.ID, storage.ControlOperationCancel)
		got = claimSkipping()
		require.NotNil(t, got, "the reserved driver still delivers a cancel to the deferred apply")
		assert.Equal(t, deferredOp, got.ID)
	})

	// FindNextApplyOperation_SkipDeferredCutoverWorkRecoversForStopOrCancel
	// verifies both arms that recover a crashed drive of an apply deferring its
	// cutover: the stale-active arm, and the failed_retryable arm's
	// crash-recovery branch. The reserved driver leaves each to the other
	// drivers until a stop or cancel is pending, then recovers it so the
	// request is delivered, for either request.
	t.Run("FindNextApplyOperation_SkipDeferredCutoverWorkRecoversForStopOrCancel", func(t *testing.T) {
		for _, arm := range []struct {
			name    string
			opState string
		}{
			{"stale active", state.ApplyOperation.Running},
			{"crashed retry", state.ApplyOperation.FailedRetryable},
		} {
			for _, request := range []storage.ControlOperation{storage.ControlOperationStop, storage.ControlOperationCancel} {
				t.Run(arm.name+" "+string(request), func(t *testing.T) {
					ctx := t.Context()
					store := h.NewStorage(t)

					// A running parent whose driver crashed: claimed, then
					// released, which backdates its heartbeat past the
					// staleness window.
					apply := CreateClaimedApply(t, store, CreateLock(t, store, "operation_deferred_recovery_db", storage.DatabaseTypeMySQL), "apply_operation_deferred_recovery", 941, "crashed-driver")
					apply.State = state.Apply.Running
					apply.Options = []byte(`{"defer_cutover":true}`)
					require.NoError(t, store.Applies().Update(ctx, apply))
					released, err := store.Applies().ReleaseClaim(ctx, apply.Lease())
					require.NoError(t, err)
					require.True(t, released)

					// Its operation, left in the arm's state by the crashed
					// drive and released the same way.
					opID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
						ApplyID: apply.ID, Deployment: "region-a",
						OperationKey:  "commerce/-80/users",
						OperationKind: storage.ApplyOperationKindWork,
					})
					require.NoError(t, err)
					crashed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "crashed-driver")
					require.NoError(t, err)
					require.NotNil(t, crashed, "the crashed driver had claimed the operation")
					require.Equal(t, opID, crashed.ID)
					require.NoError(t, store.ApplyOperations().UpdateState(ctx, opID, arm.opState))
					released, err = store.ApplyOperations().ReleaseClaim(ctx, crashed.Lease())
					require.NoError(t, err)
					require.True(t, released)

					claimSkipping := func() *storage.ApplyOperation {
						t.Helper()
						got, err := store.ApplyOperations().FindNextApplyOperation(ctx, "reserved-driver", storage.SkipDeferredCutoverWork())
						require.NoError(t, err)
						return got
					}
					assert.Nil(t, claimSkipping(), "the reserved driver leaves the crashed deferred drive to the other drivers")

					requestControl(t, store, apply.ID, request)
					got := claimSkipping()
					require.NotNil(t, got, "the reserved driver recovers the crashed deferred drive to deliver its pending %s", request)
					assert.Equal(t, opID, got.ID)
					assert.Equal(t, arm.opState, got.State, "recovery keeps the state the crashed drive left")
				})
			}
		}
	})

	// LeaseGuardsSingleAndJoinedWrites verifies both guarded DML shapes. An
	// operation lease fences a single-row write on the child token, while an
	// apply lease fences a joined child/parent write; stale holders lose
	// without changing state and current holders win.
	t.Run("LeaseGuardsSingleAndJoinedWrites", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		opLock := CreateLock(t, store, "operation_lease_db", storage.DatabaseTypeMySQL)
		opApply := CreateApply(t, store, opLock, "apply_operation_lease", 902)
		opID := createOperation(t, store, opApply.ID, "region-a", "schema")
		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "current-driver")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, opID, state.ApplyOperation.Pending))

		staleOpCtx := storage.WithOperationLease(ctx, storage.OperationLease{
			ApplyID: opApply.ID, OperationID: opID, Owner: "old-driver", Token: "stale-token",
		})
		ownedOpCtx := storage.WithOperationLease(ctx, storage.OperationLease{
			ApplyID: opApply.ID, OperationID: opID, Owner: claimed.LeaseOwner, Token: claimed.LeaseToken,
		})
		require.ErrorIs(t, store.ApplyOperations().UpdateState(staleOpCtx, opID, state.ApplyOperation.Running), storage.ErrApplyLeaseLost)
		operation, err := store.ApplyOperations().Get(ctx, opID)
		require.NoError(t, err)
		require.NotNil(t, operation)
		assert.Equal(t, state.ApplyOperation.Pending, operation.State)
		require.NoError(t, store.ApplyOperations().UpdateState(ownedOpCtx, opID, state.ApplyOperation.Running))
		operation, err = store.ApplyOperations().Get(ctx, opID)
		require.NoError(t, err)
		require.NotNil(t, operation)
		assert.Equal(t, state.ApplyOperation.Running, operation.State)

		applyLock := CreateLock(t, store, "apply_lease_operation_db", storage.DatabaseTypeMySQL)
		apply := CreateClaimedApply(t, store, applyLock, "apply_joined_lease", 903, "current-driver")
		joinedID := createOperation(t, store, apply.ID, "region-a", "schema")
		staleApplyCtx := storage.WithApplyLease(ctx, storage.ApplyLease{
			ApplyID: apply.ID, Owner: "old-driver", Token: "stale-token",
		})
		ownedApplyCtx := storage.WithApplyLease(ctx, storage.ApplyLease{
			ApplyID: apply.ID, Owner: apply.LeaseOwner, Token: apply.LeaseToken,
		})
		require.ErrorIs(t, store.ApplyOperations().MarkStarted(staleApplyCtx, joinedID), storage.ErrApplyLeaseLost)
		operation, err = store.ApplyOperations().Get(ctx, joinedID)
		require.NoError(t, err)
		require.NotNil(t, operation)
		assert.Equal(t, state.ApplyOperation.Pending, operation.State)
		assert.Nil(t, operation.StartedAt)
		require.NoError(t, store.ApplyOperations().MarkStarted(ownedApplyCtx, joinedID))
		operation, err = store.ApplyOperations().Get(ctx, joinedID)
		require.NoError(t, err)
		require.NotNil(t, operation)
		assert.Equal(t, state.ApplyOperation.Running, operation.State)
		assert.NotNil(t, operation.StartedAt)
	})

	// MarkFailedRetryable verifies the pause write records the failure reason
	// on a resumable row, leaving completed_at unset because the row is not
	// terminal, and that it takes the same lease fence as the other operation
	// writes: a holder whose lease was rotated away changes nothing.
	t.Run("MarkFailedRetryable", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_failed_retryable_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_failed_retryable", 912)
		opID := createOperation(t, store, apply.ID, "region-a", "commerce/group_finalizer")
		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "current-driver")
		require.NoError(t, err)
		require.NotNil(t, claimed)

		staleCtx := storage.WithOperationLease(ctx, storage.OperationLease{
			ApplyID: apply.ID, OperationID: opID, Owner: "old-driver", Token: "stale-token",
		})
		require.ErrorIs(t, store.ApplyOperations().MarkFailedRetryable(staleCtx, opID, "storage unavailable"), storage.ErrApplyLeaseLost)
		operation, err := store.ApplyOperations().Get(ctx, opID)
		require.NoError(t, err)
		require.NotNil(t, operation)
		assert.Equal(t, state.ApplyOperation.Running, operation.State, "a stale lease holder must not pause the row")
		assert.Empty(t, operation.ErrorMessage)

		ownedCtx := storage.WithOperationLease(ctx, storage.OperationLease{
			ApplyID: apply.ID, OperationID: opID, Owner: claimed.LeaseOwner, Token: claimed.LeaseToken,
		})
		require.NoError(t, store.ApplyOperations().MarkFailedRetryable(ownedCtx, opID, "storage unavailable"))
		operation, err = store.ApplyOperations().Get(ctx, opID)
		require.NoError(t, err)
		require.NotNil(t, operation)
		assert.Equal(t, state.ApplyOperation.FailedRetryable, operation.State)
		assert.Equal(t, "storage unavailable", operation.ErrorMessage)
		assert.Nil(t, operation.CompletedAt, "a resumable row carries no completion time")
		assert.False(t, state.IsApplyOperationTerminal(operation.State))

		require.NoError(t, store.ApplyOperations().MarkFailedRetryable(ownedCtx, opID, "storage unavailable"),
			"re-issuing the same pause is a no-op, not an error")

		err = store.ApplyOperations().MarkFailedRetryable(ctx, 999999, "storage unavailable")
		require.ErrorIs(t, err, storage.ErrApplyOperationNotFound)
	})

	// A pause for retry whose reason is past the column's width stores the
	// reason cut to fit, so the pause lands instead of being refused.
	t.Run("MarkFailedRetryable_StoresAnOverLongReasonCutToFit", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_failed_retryable_long_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_failed_retryable_long", 913)
		opID := createOperation(t, store, apply.ID, "region-a", "commerce/group_finalizer")
		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "current-driver")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		ownedCtx := storage.WithOperationLease(ctx, storage.OperationLease{
			ApplyID: apply.ID, OperationID: opID, Owner: claimed.LeaseOwner, Token: claimed.LeaseToken,
		})

		require.NoError(t, store.ApplyOperations().MarkFailedRetryable(ownedCtx, opID, overLongFailureMessage))
		operation, err := store.ApplyOperations().Get(ctx, opID)
		require.NoError(t, err)
		require.NotNil(t, operation)
		assert.Equal(t, state.ApplyOperation.FailedRetryable, operation.State)
		assertStoredMessage(t, overLongFailureMessageStored, operation.ErrorMessage, "the pause cuts the reason")
	})

	// ClearEngineResumeState verifies the clear removes both the context and
	// the metadata so a later read reports the state missing, takes the same
	// lease fence as the other operation writes, and is a no-op on a row whose
	// state is already absent.
	t.Run("ClearEngineResumeState", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_clear_resume_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_clear_resume", 913)
		opID := createOperation(t, store, apply.ID, "region-a", "commerce/group_finalizer")
		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "current-driver")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		ownedCtx := storage.WithOperationLease(ctx, storage.OperationLease{
			ApplyID: apply.ID, OperationID: opID, Owner: claimed.LeaseOwner, Token: claimed.LeaseToken,
		})
		require.NoError(t, store.ApplyOperations().SaveEngineResumeState(ownedCtx, opID, &storage.EngineResumeState{
			ApplyOperationID: opID, MigrationContext: "deploy-ns-0", Metadata: `{"handoff":"true"}`,
		}))

		staleCtx := storage.WithOperationLease(ctx, storage.OperationLease{
			ApplyID: apply.ID, OperationID: opID, Owner: "old-driver", Token: "stale-token",
		})
		require.ErrorIs(t, store.ApplyOperations().ClearEngineResumeState(staleCtx, opID), storage.ErrApplyLeaseLost)
		stored, err := store.ApplyOperations().GetEngineResumeState(ctx, opID)
		require.NoError(t, err, "a stale lease holder must not clear the state")
		assert.Equal(t, "deploy-ns-0", stored.MigrationContext)
		assert.JSONEq(t, `{"handoff":"true"}`, stored.Metadata)

		require.NoError(t, store.ApplyOperations().ClearEngineResumeState(ownedCtx, opID))
		_, err = store.ApplyOperations().GetEngineResumeState(ctx, opID)
		require.ErrorIs(t, err, storage.ErrEngineResumeStateNotFound, "a cleared row reads as never handed to the engine")
		operation, err := store.ApplyOperations().Get(ctx, opID)
		require.NoError(t, err)
		require.NotNil(t, operation)
		assert.Equal(t, state.ApplyOperation.Running, operation.State, "the clear touches only the resume state")

		require.NoError(t, store.ApplyOperations().ClearEngineResumeState(ownedCtx, opID),
			"clearing an already-cleared row is a no-op, not an error")

		err = store.ApplyOperations().ClearEngineResumeState(ctx, 999999)
		require.ErrorIs(t, err, storage.ErrApplyOperationNotFound)
	})

	// An operation row carries no terminal-state guard: the lease fence alone
	// decides who may write it. No peer can claim a terminal operation, so what
	// refuses a late write is the drive's end handing its lease back: after
	// that, a write under the old lease fails and the row stays terminal.
	t.Run("UpdateState_EndedDriveCannotWriteOverTerminalOperation", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_displaced_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_displaced", 908)
		opID := createOperation(t, store, apply.ID, "region-a", "schema")
		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		ownedCtx := storage.WithOperationLease(ctx, claimed.Lease())

		require.NoError(t, store.ApplyOperations().MarkFailed(ownedCtx, opID, "engine failed"))
		released, err := store.ApplyOperations().ReleaseFinishedClaim(ctx, claimed.Lease())
		require.NoError(t, err)
		require.True(t, released)

		require.ErrorIs(t, store.ApplyOperations().UpdateState(ownedCtx, opID, state.ApplyOperation.Running), storage.ErrApplyLeaseLost)
		operation, err := store.ApplyOperations().Get(ctx, opID)
		require.NoError(t, err)
		require.NotNil(t, operation)
		assert.Equal(t, state.ApplyOperation.Failed, operation.State, "a drive that has ended must not reopen a terminal operation")
	})

	// MarkPendingStoppedByApply verifies the bulk transition changes only
	// pending siblings, leaves running and terminal rows intact, preserves the
	// resumable stopped timestamp contract, and enforces the caller's lease.
	t.Run("MarkPendingStoppedByApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_stop_db", storage.DatabaseTypeMySQL)
		apply := CreateClaimedApply(t, store, lock, "apply_operation_stop", 904, "current-driver")
		pendingID := createOperation(t, store, apply.ID, "region-a", "pending")
		runningID := createOperation(t, store, apply.ID, "region-b", "running")
		completedID := createOperation(t, store, apply.ID, "region-c", "completed")
		failedID := createOperation(t, store, apply.ID, "region-d", "failed")
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, runningID, state.ApplyOperation.Running))
		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, completedID))
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, failedID, state.ApplyOperation.Failed))

		staleCtx := storage.WithApplyLease(ctx, storage.ApplyLease{ApplyID: apply.ID, Owner: "old-driver", Token: "stale-token"})
		_, err := store.ApplyOperations().MarkPendingStoppedByApply(staleCtx, apply.ID)
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost)

		ownedCtx := storage.WithApplyLease(ctx, storage.ApplyLease{ApplyID: apply.ID, Owner: apply.LeaseOwner, Token: apply.LeaseToken})
		changed, err := store.ApplyOperations().MarkPendingStoppedByApply(ownedCtx, apply.ID)
		require.NoError(t, err)
		assert.Equal(t, int64(1), changed)
		again, err := store.ApplyOperations().MarkPendingStoppedByApply(ownedCtx, apply.ID)
		require.NoError(t, err)
		assert.Zero(t, again)

		pending, err := store.ApplyOperations().Get(ctx, pendingID)
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, state.ApplyOperation.Stopped, pending.State)
		assert.Nil(t, pending.CompletedAt)
		running, err := store.ApplyOperations().Get(ctx, runningID)
		require.NoError(t, err)
		require.NotNil(t, running)
		assert.Equal(t, state.ApplyOperation.Running, running.State)
		completed, err := store.ApplyOperations().Get(ctx, completedID)
		require.NoError(t, err)
		require.NotNil(t, completed)
		assert.Equal(t, state.ApplyOperation.Completed, completed.State)
		failed, err := store.ApplyOperations().Get(ctx, failedID)
		require.NoError(t, err)
		require.NotNil(t, failed)
		assert.Equal(t, state.ApplyOperation.Failed, failed.State)
	})

	// MarkPendingCancelledByApply settles the siblings that never started,
	// pending ones and ones a stop reached while still pending, as cancelled
	// with completed_at stamped. It leaves running, terminal, and started
	// stopped rows intact, and fails closed for a driver whose operation lease
	// was rotated away.
	t.Run("MarkPendingCancelledByApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_cancel_pending_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_cancel_pending", 908)
		ownerID := createOperation(t, store, apply.ID, "region-a", "owner")
		pendingID := createOperation(t, store, apply.ID, "region-b", "pending")
		completedID := createOperation(t, store, apply.ID, "region-c", "completed")
		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, completedID))
		neverStartedStoppedID := createOperation(t, store, apply.ID, "region-d", "never-started-stopped")
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, neverStartedStoppedID, state.ApplyOperation.Stopped))
		startedStoppedID := createOperation(t, store, apply.ID, "region-e", "started-stopped")
		require.NoError(t, store.ApplyOperations().MarkStarted(ctx, startedStoppedID))
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, startedStoppedID, state.ApplyOperation.Stopped))

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "current-driver")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.Equal(t, ownerID, claimed.ID)
		lease := func(token string) storage.OperationLease {
			return storage.OperationLease{ApplyID: apply.ID, OperationID: ownerID, Owner: claimed.LeaseOwner, Token: token}
		}

		_, err = store.ApplyOperations().MarkPendingCancelledByApply(storage.WithOperationLease(ctx, lease("stale-token")), apply.ID)
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
		pending, err := store.ApplyOperations().Get(ctx, pendingID)
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, state.ApplyOperation.Pending, pending.State, "a displaced driver cancels nothing")

		ownedCtx := storage.WithOperationLease(ctx, lease(claimed.LeaseToken))
		changed, err := store.ApplyOperations().MarkPendingCancelledByApply(ownedCtx, apply.ID)
		require.NoError(t, err)
		assert.Equal(t, int64(2), changed, "the pending row and the stopped row that never started")
		again, err := store.ApplyOperations().MarkPendingCancelledByApply(ownedCtx, apply.ID)
		require.NoError(t, err)
		assert.Zero(t, again)

		pending, err = store.ApplyOperations().Get(ctx, pendingID)
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, state.ApplyOperation.Cancelled, pending.State)
		assert.NotNil(t, pending.CompletedAt, "cancelled is final, so completed_at is stamped")
		neverStartedStopped, err := store.ApplyOperations().Get(ctx, neverStartedStoppedID)
		require.NoError(t, err)
		require.NotNil(t, neverStartedStopped)
		assert.Equal(t, state.ApplyOperation.Cancelled, neverStartedStopped.State, "a stop that caught the row pending left nothing on its target")
		assert.NotNil(t, neverStartedStopped.CompletedAt)
		startedStopped, err := store.ApplyOperations().Get(ctx, startedStoppedID)
		require.NoError(t, err)
		require.NotNil(t, startedStopped)
		assert.Equal(t, state.ApplyOperation.Stopped, startedStopped.State, "a stopped row that started settles through the drive that delivers the cancel")
		owner, err := store.ApplyOperations().Get(ctx, ownerID)
		require.NoError(t, err)
		require.NotNil(t, owner)
		assert.Equal(t, state.ApplyOperation.Running, owner.State, "the operation under way settles through its own drive")
		completed, err := store.ApplyOperations().Get(ctx, completedID)
		require.NoError(t, err)
		require.NotNil(t, completed)
		assert.Equal(t, state.ApplyOperation.Completed, completed.State)
	})

	// MarkPendingStoppedByApply_OperationLease verifies a fan-out driver can
	// stop pending siblings through its live operation lease, while stale or
	// cross-apply lease claims fail closed.
	t.Run("MarkPendingStoppedByApply_OperationLease", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_stop_fanout_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_stop_fanout", 907)
		ownerID := createOperation(t, store, apply.ID, "region-a", "owner")
		pendingID := createOperation(t, store, apply.ID, "region-b", "pending")

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "current-driver")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.Equal(t, ownerID, claimed.ID)
		operationCtx := func(applyID int64, token string) storage.OperationLease {
			return storage.OperationLease{
				ApplyID: applyID, OperationID: ownerID, Owner: claimed.LeaseOwner, Token: token,
			}
		}

		_, err = store.ApplyOperations().MarkPendingStoppedByApply(
			storage.WithOperationLease(ctx, operationCtx(apply.ID, "stale-token")), apply.ID)
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
		pending, err := store.ApplyOperations().Get(ctx, pendingID)
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, state.ApplyOperation.Pending, pending.State)

		_, err = store.ApplyOperations().MarkPendingStoppedByApply(
			storage.WithOperationLease(ctx, operationCtx(apply.ID+1, claimed.LeaseToken)), apply.ID)
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost)

		ownedCtx := storage.WithOperationLease(ctx, operationCtx(apply.ID, claimed.LeaseToken))
		changed, err := store.ApplyOperations().MarkPendingStoppedByApply(ownedCtx, apply.ID)
		require.NoError(t, err)
		assert.Equal(t, int64(1), changed)
		pending, err = store.ApplyOperations().Get(ctx, pendingID)
		require.NoError(t, err)
		require.NotNil(t, pending)
		assert.Equal(t, state.ApplyOperation.Stopped, pending.State)
		owner, err := store.ApplyOperations().Get(ctx, ownerID)
		require.NoError(t, err)
		require.NotNil(t, owner)
		assert.Equal(t, state.ApplyOperation.Running, owner.State)
		again, err := store.ApplyOperations().MarkPendingStoppedByApply(ownedCtx, apply.ID)
		require.NoError(t, err)
		assert.Zero(t, again)
	})

	// RequeueNeverStartedForStartByApply verifies that a pending start puts
	// the rows a stop caught before they started back in the queue: stopped
	// rows that never started return to pending without completed_at, while
	// a stopped row that had started, a stopped row whose engine took up a
	// task, a running row, and a completed row stay as they are. The write needs a pending start, and does nothing while a
	// stop or a cancel is pending too, so a stop accepted after the start
	// keeps every row it stopped. A displaced driver requeues nothing.
	t.Run("RequeueNeverStartedForStartByApply", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_requeue_start_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_requeue_start", 909)
		ownerID := createOperation(t, store, apply.ID, "region-a", "owner")
		neverStartedID := createOperation(t, store, apply.ID, "region-b", "never-started-stopped")
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, neverStartedID, state.ApplyOperation.Stopped))
		startedStoppedID := createOperation(t, store, apply.ID, "region-c", "started-stopped")
		require.NoError(t, store.ApplyOperations().MarkStarted(ctx, startedStoppedID))
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, startedStoppedID, state.ApplyOperation.Stopped))
		completedID := createOperation(t, store, apply.ID, "region-d", "completed")
		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, completedID))
		// A start claims a stopped row without stamping started_at, so a row the
		// engine took up after such a claim shows it only through its tasks.
		engineTouchedID := createOperation(t, store, apply.ID, "region-e", "engine-touched-stopped")
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, engineTouchedID, state.ApplyOperation.Stopped))
		addTask := func(operationID int64, name, taskState string) {
			t.Helper()
			task := newTask(apply, "task_requeue_"+name, name, time.Now().UTC().Truncate(time.Second))
			task.ApplyOperationID = &operationID
			task.State = taskState
			_, err := store.Tasks().Create(ctx, task)
			require.NoError(t, err)
		}
		addTask(neverStartedID, "never_started", state.Task.Pending)
		addTask(engineTouchedID, "engine_touched", state.Task.Stopped)
		// A row the data plane already holds a remote apply for was dispatched,
		// whether or not a task mirrored the engine's work yet.
		dispatchedID := createOperation(t, store, apply.ID, "region-f", "dispatched-stopped")
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, dispatchedID, state.ApplyOperation.Stopped))
		require.NoError(t, store.ApplyOperations().SaveExternalID(ctx, apply.ID, dispatchedID, "remote-dispatched", "remote-operation-dispatched"))
		addTask(dispatchedID, "dispatched", state.Task.Pending)

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "current-driver")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.Equal(t, ownerID, claimed.ID)
		lease := func(token string) storage.OperationLease {
			return storage.OperationLease{ApplyID: apply.ID, OperationID: ownerID, Owner: claimed.LeaseOwner, Token: token}
		}
		ownedCtx := storage.WithOperationLease(ctx, lease(claimed.LeaseToken))
		requireNeverStartedState := func(want, msg string) {
			t.Helper()
			operation, err := store.ApplyOperations().Get(ctx, neverStartedID)
			require.NoError(t, err)
			require.NotNil(t, operation)
			assert.Equal(t, want, operation.State, msg)
		}

		changed, err := store.ApplyOperations().RequeueNeverStartedForStartByApply(ownedCtx, apply.ID)
		require.NoError(t, err)
		assert.Zero(t, changed, "without a pending start a stopped row stays stopped")
		requireNeverStartedState(state.ApplyOperation.Stopped, "without a pending start a stopped row stays stopped")

		requestControl(t, store, apply.ID, storage.ControlOperationStart)
		for _, blocking := range []storage.ControlOperation{storage.ControlOperationStop, storage.ControlOperationCancel} {
			requestControl(t, store, apply.ID, blocking)
			changed, err := store.ApplyOperations().RequeueNeverStartedForStartByApply(ownedCtx, apply.ID)
			require.NoError(t, err)
			assert.Zero(t, changed, "a pending %s keeps the rows it reached", blocking)
			requireNeverStartedState(state.ApplyOperation.Stopped, "a pending "+string(blocking)+" keeps the rows it reached")
			require.NoError(t, store.ControlRequests().CompletePending(ctx, apply.ID, blocking))
		}

		_, err = store.ApplyOperations().RequeueNeverStartedForStartByApply(storage.WithOperationLease(ctx, lease("stale-token")), apply.ID)
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
		requireNeverStartedState(state.ApplyOperation.Stopped, "a displaced driver requeues nothing")

		changed, err = store.ApplyOperations().RequeueNeverStartedForStartByApply(ownedCtx, apply.ID)
		require.NoError(t, err)
		assert.Equal(t, int64(1), changed, "only the stopped row that never started")
		again, err := store.ApplyOperations().RequeueNeverStartedForStartByApply(ownedCtx, apply.ID)
		require.NoError(t, err)
		assert.Zero(t, again)

		neverStarted, err := store.ApplyOperations().Get(ctx, neverStartedID)
		require.NoError(t, err)
		require.NotNil(t, neverStarted)
		assert.Equal(t, state.ApplyOperation.Pending, neverStarted.State, "queued work again once a start is pending")
		assert.Nil(t, neverStarted.StartedAt)
		assert.Nil(t, neverStarted.CompletedAt, "pending is not settled, so completed_at stays unset")
		startedStopped, err := store.ApplyOperations().Get(ctx, startedStoppedID)
		require.NoError(t, err)
		require.NotNil(t, startedStopped)
		assert.Equal(t, state.ApplyOperation.Stopped, startedStopped.State, "a stopped row that had started resumes through its own claim")
		owner, err := store.ApplyOperations().Get(ctx, ownerID)
		require.NoError(t, err)
		require.NotNil(t, owner)
		assert.Equal(t, state.ApplyOperation.Running, owner.State)
		completed, err := store.ApplyOperations().Get(ctx, completedID)
		require.NoError(t, err)
		require.NotNil(t, completed)
		assert.Equal(t, state.ApplyOperation.Completed, completed.State)
		engineTouched, err := store.ApplyOperations().Get(ctx, engineTouchedID)
		require.NoError(t, err)
		require.NotNil(t, engineTouched)
		assert.Nil(t, engineTouched.StartedAt)
		assert.Equal(t, state.ApplyOperation.Stopped, engineTouched.State, "a row whose engine took up a task resumes from its checkpoint, not from the queue")
		dispatched, err := store.ApplyOperations().Get(ctx, dispatchedID)
		require.NoError(t, err)
		require.NotNil(t, dispatched)
		assert.Equal(t, state.ApplyOperation.Stopped, dispatched.State, "a row with a remote apply resumes it rather than dispatching again")

		// A stop accepted after the requeue reaches the requeued row again:
		// it is pending, never started, and the stop's sweep stops it.
		require.NoError(t, store.ControlRequests().CompletePending(ctx, apply.ID, storage.ControlOperationStart))
		requestControl(t, store, apply.ID, storage.ControlOperationStop)
		restopped, err := store.ApplyOperations().MarkPendingStoppedByApply(ownedCtx, apply.ID)
		require.NoError(t, err)
		assert.Equal(t, int64(1), restopped, "only the requeued row is pending")
		requireNeverStartedState(state.ApplyOperation.Stopped, "a stop accepted after the requeue stops the requeued row")
	})

	// MarkStoppedNeverStarted verifies that returning an undispatched
	// operation to stopped clears the started_at its claim stamped, so the
	// row still reads as never started to a later requeue or cancel sweep.
	t.Run("MarkStoppedNeverStarted", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_stopped_never_started_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_stopped_never_started", 910)
		id := createOperation(t, store, apply.ID, "region-a", "undispatched")
		require.NoError(t, store.ApplyOperations().MarkStarted(ctx, id))
		started, err := store.ApplyOperations().Get(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, started)
		require.NotNil(t, started.StartedAt, "precondition: the claim stamped started_at")

		require.NoError(t, store.ApplyOperations().MarkStoppedNeverStarted(ctx, id))
		stopped, err := store.ApplyOperations().Get(ctx, id)
		require.NoError(t, err)
		require.NotNil(t, stopped)
		assert.Equal(t, state.ApplyOperation.Stopped, stopped.State)
		assert.Nil(t, stopped.StartedAt, "an operation that never dispatched reads as never started")
	})

	// ReturnUnstartedClaim verifies a claim the driver will not start is
	// undone: a pending claim goes back to pending with no started_at, so the
	// next claim starts it afresh rather than recovering it as running work;
	// a stopped claim goes back to stopped. A stale token changes nothing.
	t.Run("ReturnUnstartedClaim", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_return_unstarted_claim_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_return_unstarted_claim", 910)
		id := createOperation(t, store, apply.ID, "region-a", "schema")

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.Equal(t, id, claimed.ID)
		stale := claimed.Lease()
		stale.Token = "not-the-lease"
		returned, err := store.ApplyOperations().ReturnUnstartedClaim(ctx, stale, state.ApplyOperation.Pending)
		require.NoError(t, err)
		assert.False(t, returned, "a stale token returns nothing")

		returned, err = store.ApplyOperations().ReturnUnstartedClaim(ctx, claimed.Lease(), state.ApplyOperation.Pending)
		require.NoError(t, err)
		assert.True(t, returned)
		op, err := store.ApplyOperations().Get(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, state.ApplyOperation.Pending, op.State)
		assert.Nil(t, op.StartedAt, "the claim's started_at is cleared")
		assert.Empty(t, op.LeaseToken)

		reclaimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, reclaimed, "the returned operation is claimable again")
		assert.Equal(t, state.ApplyOperation.Pending, reclaimed.State, "it is claimed as one to start")

		require.NoError(t, store.ApplyOperations().UpdateState(storage.WithOperationLease(ctx, reclaimed.Lease()), id, state.ApplyOperation.Resuming))
		returned, err = store.ApplyOperations().ReturnUnstartedClaim(ctx, reclaimed.Lease(), state.ApplyOperation.Stopped)
		require.NoError(t, err)
		assert.True(t, returned)
		op, err = store.ApplyOperations().Get(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, state.ApplyOperation.Stopped, op.State)
		assert.Empty(t, op.LeaseToken)

		_, err = store.ApplyOperations().ReturnUnstartedClaim(ctx, reclaimed.Lease(), state.ApplyOperation.Running)
		require.Error(t, err, "a claim of running work started nothing to undo")
	})

	// ResumeRetryClaim verifies a driver holding the lease on a paused
	// operation moves it to running, and that the write is fenced on both the
	// lease token and the pause.
	t.Run("ResumeRetryClaim", func(t *testing.T) { testResumeRetryClaim(t, h) })

	// SkipOperations verifies a claim passes over the operations it is told to
	// skip, oldest first, and reaches the next one, and that the skipped one
	// is claimable again once the claim no longer lists it.
	t.Run("SkipOperations", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		heldLock := CreateLock(t, store, "operation_skip_held_db", storage.DatabaseTypeMySQL)
		heldApply := CreateApply(t, store, heldLock, "apply_operation_skip_held", 911)
		held := createOperation(t, store, heldApply.ID, "region-a", "schema")
		nextLock := CreateLock(t, store, "operation_skip_next_db", storage.DatabaseTypeMySQL)
		nextApply := CreateApply(t, store, nextLock, "apply_operation_skip_next", 912)
		next := createOperation(t, store, nextApply.ID, "region-a", "schema")

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a", storage.SkipOperations(held))
		require.NoError(t, err)
		require.NotNil(t, claimed)
		assert.Equal(t, next, claimed.ID, "the claim passes over the skipped operation")

		claimed, err = store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a", storage.SkipOperations(next))
		require.NoError(t, err)
		require.NotNil(t, claimed)
		assert.Equal(t, held, claimed.ID, "an operation no longer skipped is claimable")
	})

	// MarkResumedRunning verifies the resumed operation's move to running is a
	// compare-and-set on resuming under its own operation lease: it moves a
	// resuming row once, leaves a row in any other state alone, and fails
	// closed for a stale token or a lease on another operation.
	t.Run("MarkResumedRunning", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_resumed_running_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_resumed_running", 910)
		opID := createOperation(t, store, apply.ID, "region-a", "schema")
		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "current-driver")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.Equal(t, opID, claimed.ID)
		ownedCtx := storage.WithOperationLease(ctx, claimed.Lease())
		require.NoError(t, store.ApplyOperations().UpdateState(ownedCtx, opID, state.ApplyOperation.Resuming))
		requireState := func(want, msg string) {
			t.Helper()
			operation, err := store.ApplyOperations().Get(ctx, opID)
			require.NoError(t, err)
			require.NotNil(t, operation)
			assert.Equal(t, want, operation.State, msg)
		}

		stale := claimed.Lease()
		stale.Token = "stale-token"
		_, err = store.ApplyOperations().MarkResumedRunning(storage.WithOperationLease(ctx, stale), opID)
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
		otherOperation := claimed.Lease()
		otherOperation.OperationID = opID + 1
		_, err = store.ApplyOperations().MarkResumedRunning(storage.WithOperationLease(ctx, otherOperation), opID)
		require.ErrorIs(t, err, storage.ErrApplyLeaseLost)
		requireState(state.ApplyOperation.Resuming, "a lease that does not own the row moves nothing")

		promoted, err := store.ApplyOperations().MarkResumedRunning(ownedCtx, opID)
		require.NoError(t, err)
		assert.True(t, promoted)
		requireState(state.ApplyOperation.Running, "the owning driver moves a resuming row to running")
		promoted, err = store.ApplyOperations().MarkResumedRunning(ownedCtx, opID)
		require.NoError(t, err)
		assert.False(t, promoted, "a row that is already running is left alone")

		require.NoError(t, store.ApplyOperations().UpdateState(ownedCtx, opID, state.ApplyOperation.Stopped))
		promoted, err = store.ApplyOperations().MarkResumedRunning(ownedCtx, opID)
		require.NoError(t, err)
		assert.False(t, promoted)
		requireState(state.ApplyOperation.Stopped, "a row a drive settled after the resume is not reopened")
	})

	// SaveExternalID_EnforcesDeploymentInvariant verifies sibling operations
	// in one deployment share one remote apply ID, a different deployment is
	// independent, and a conflicting write fails without persisting its value.
	t.Run("SaveExternalID_EnforcesDeploymentInvariant", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_external_id_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_external_id", 905)
		_, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-a", OperationKey: "shard/-80", ExternalID: "remote-a",
		})
		require.NoError(t, err)
		siblingID := createOperation(t, store, apply.ID, "region-a", "shard/80-")
		otherID := createOperation(t, store, apply.ID, "region-b", "shard/-80")

		require.NoError(t, store.ApplyOperations().SaveExternalID(ctx, apply.ID, siblingID, "remote-a", ""))
		require.NoError(t, store.ApplyOperations().SaveExternalID(ctx, apply.ID, otherID, "remote-b", ""))
		err = store.ApplyOperations().SaveExternalID(ctx, apply.ID, siblingID, "remote-conflict", "")
		require.ErrorIs(t, err, storage.ErrRemoteApplyDeploymentIDConflict)

		sibling, err := store.ApplyOperations().Get(ctx, siblingID)
		require.NoError(t, err)
		require.NotNil(t, sibling)
		assert.Equal(t, "remote-a", sibling.ExternalID, "a refused write preserves the deployment's shared ID")
		other, err := store.ApplyOperations().Get(ctx, otherID)
		require.NoError(t, err)
		require.NotNil(t, other)
		assert.Equal(t, "remote-b", other.ExternalID)
	})

	// SaveExternalID_RecordsTheRemoteOperationInTheSameWrite verifies a
	// dispatch's remote apply id and remote operation id land together: an
	// operation never records its remote apply without the remote operation
	// its progress and cutover address. A write whose remote operation id
	// disagrees with the one already recorded is refused and writes neither.
	t.Run("SaveExternalID_RecordsTheRemoteOperationInTheSameWrite", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_external_operation_id_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_external_operation_id", 906)
		memberID := createOperation(t, store, apply.ID, "default", "payments-002")
		recordedID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-b", OperationKey: "payments-003", ExternalOperationID: "remote-operation-recorded",
		})
		require.NoError(t, err)

		require.NoError(t, store.ApplyOperations().SaveExternalID(ctx, apply.ID, memberID, "remote-default", "remote-operation-002"))
		member, err := store.ApplyOperations().Get(ctx, memberID)
		require.NoError(t, err)
		require.NotNil(t, member)
		assert.Equal(t, "remote-default", member.ExternalID)
		assert.Equal(t, "remote-operation-002", member.ExternalOperationID)

		err = store.ApplyOperations().SaveExternalID(ctx, apply.ID, recordedID, "remote-region-b", "remote-operation-other")
		require.ErrorContains(t, err, `"remote-operation-recorded"`)
		recorded, err := store.ApplyOperations().Get(ctx, recordedID)
		require.NoError(t, err)
		require.NotNil(t, recorded)
		assert.Empty(t, recorded.ExternalID, "a refused remote operation id must not leave its remote apply id behind")
		assert.Equal(t, "remote-operation-recorded", recorded.ExternalOperationID)
	})

	// ApplyIdentifierForRemoteApply_NamesTheApplyThisPlaneDispatched verifies the
	// correlation an operator depends on when another change holds their
	// database: the data plane names the holder by its own identifier, and this
	// turns it back into the handle the control-plane CLI accepts. Sibling
	// operations of one deployment share the remote apply, so the shared shape is
	// still one answer.
	t.Run("ApplyIdentifierForRemoteApply_NamesTheApplyThisPlaneDispatched", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_holder_lookup_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_holder_lookup", 921)
		first := createOperation(t, store, apply.ID, "region-a", "shard/-80")
		sibling := createOperation(t, store, apply.ID, "region-a", "shard/80-")
		require.NoError(t, store.ApplyOperations().SaveExternalID(ctx, apply.ID, first, "remote-holder", ""))
		require.NoError(t, store.ApplyOperations().SaveExternalID(ctx, apply.ID, sibling, "remote-holder", ""))

		identifier, err := store.ApplyOperations().ApplyIdentifierForRemoteApply(ctx, "remote-holder")
		require.NoError(t, err)
		assert.Equal(t, "apply_operation_holder_lookup", identifier)
	})

	// ApplyIdentifierForRemoteApply_NamesAWholeApplyDispatchedRemotely verifies
	// the correlation for an apply driven as one unit: its remote identifier is
	// recorded on the apply row, not on an operation, and still turns back into
	// this plane's handle.
	t.Run("ApplyIdentifierForRemoteApply_NamesAWholeApplyDispatchedRemotely", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "whole_apply_remote_lookup_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_whole_remote_lookup", 925)
		apply.ExternalID = "remote-whole-apply"
		require.NoError(t, store.Applies().Update(ctx, apply))

		identifier, err := store.ApplyOperations().ApplyIdentifierForRemoteApply(ctx, "remote-whole-apply")
		require.NoError(t, err)
		assert.Equal(t, "apply_whole_remote_lookup", identifier)
	})

	// ApplyIdentifierForRemoteApply_OffersNoHandleForWorkThisPlaneDidNotStart
	// verifies the empty answer stays empty. A remote apply this control plane
	// never dispatched belongs to a direct engine run or another control plane,
	// and an operation that recorded no remote identifier must not be matched by
	// a caller that has none either — both would name the wrong schema change.
	t.Run("ApplyIdentifierForRemoteApply_OffersNoHandleForWorkThisPlaneDidNotStart", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_holder_unknown_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_holder_unknown", 922)
		createOperation(t, store, apply.ID, "region-a", "shard/-80")

		identifier, err := store.ApplyOperations().ApplyIdentifierForRemoteApply(ctx, "remote-never-dispatched")
		require.NoError(t, err)
		assert.Empty(t, identifier)

		identifier, err = store.ApplyOperations().ApplyIdentifierForRemoteApply(ctx, "")
		require.NoError(t, err)
		assert.Empty(t, identifier, "an empty identifier correlates to nothing, not to every operation that recorded none")
	})

	// ApplyIdentifierForRemoteApply_RefusesToGuessBetweenTwoApplies verifies an
	// already-broken correlation is reported rather than resolved. One remote
	// apply belonging to two applies means the deployment invariant was violated
	// upstream, and naming either would send an operator to the wrong change.
	t.Run("ApplyIdentifierForRemoteApply_RefusesToGuessBetweenTwoApplies", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		firstLock := CreateLock(t, store, "operation_holder_ambiguous_db", storage.DatabaseTypeMySQL)
		secondLock := CreateLock(t, store, "operation_holder_ambiguous_other_db", storage.DatabaseTypeMySQL)
		first := CreateApply(t, store, firstLock, "apply_operation_holder_first", 923)
		second := CreateApply(t, store, secondLock, "apply_operation_holder_second", 924)
		firstOp := createOperation(t, store, first.ID, "region-a", "shard/-80")
		secondOp := createOperation(t, store, second.ID, "region-a", "shard/-80")
		require.NoError(t, store.ApplyOperations().SaveExternalID(ctx, first.ID, firstOp, "remote-shared", ""))
		require.NoError(t, store.ApplyOperations().SaveExternalID(ctx, second.ID, secondOp, "remote-shared", ""))

		identifier, err := store.ApplyOperations().ApplyIdentifierForRemoteApply(ctx, "remote-shared")
		require.ErrorIs(t, err, storage.ErrRemoteApplyDeploymentIDConflict)
		assert.Empty(t, identifier)
	})

	// FindNextApplyOperation_ConcurrentSingleWinner verifies contending drivers
	// cannot claim one pending operation more than once.
	t.Run("FindNextApplyOperation_ConcurrentSingleWinner", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_contention_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_contention", 906)
		opID := createOperation(t, store, apply.ID, "region-a", "schema")

		const drivers = 8
		start := make(chan struct{})
		results := make(chan *storage.ApplyOperation, drivers)
		errs := make(chan error, drivers)
		var wg sync.WaitGroup
		for i := range drivers {
			owner := fmt.Sprintf("driver-%d", i)
			wg.Go(func() {
				<-start
				claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, owner)
				if err != nil {
					errs <- err
					return
				}
				if claimed != nil {
					results <- claimed
				}
			})
		}
		close(start)
		wg.Wait()
		close(results)
		close(errs)

		for err := range errs {
			require.NoError(t, err)
		}
		claims := make([]*storage.ApplyOperation, 0, drivers)
		for claimed := range results {
			claims = append(claims, claimed)
		}
		require.Len(t, claims, 1)
		assert.Equal(t, opID, claims[0].ID)
		assert.NotEmpty(t, claims[0].LeaseToken)
	})

	// PlanIDRoundTrip verifies which plan each member of an apply executes. A
	// member planned together with its siblings stores no plan of its own and
	// resolves to the apply's plan, while a member planned against its own live
	// schema carries that plan on its row and keeps it across a claim.
	t.Run("PlanIDRoundTrip", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_plan_db", storage.DatabaseTypeMySQL)
		apply := CreateApply(t, store, lock, "apply_operation_plan", 910)

		sharedID := createOperation(t, store, apply.ID, "region-a", "schema")
		ownID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-b", OperationKey: "schema", PlanID: 911,
		})
		require.NoError(t, err)

		shared, err := store.ApplyOperations().Get(ctx, sharedID)
		require.NoError(t, err)
		require.NotNil(t, shared)
		assert.Zero(t, shared.PlanID, "a member planned with its siblings stores no plan of its own")
		sharedPlan, err := storage.PlanIDForOperation(apply, shared)
		require.NoError(t, err)
		assert.Equal(t, int64(910), sharedPlan)

		own, err := store.ApplyOperations().Get(ctx, ownID)
		require.NoError(t, err)
		require.NotNil(t, own)
		assert.Equal(t, int64(911), own.PlanID)
		ownPlan, err := storage.PlanIDForOperation(apply, own)
		require.NoError(t, err)
		assert.Equal(t, int64(911), ownPlan)

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		assert.Equal(t, sharedID, claimed.ID)
		assert.Zero(t, claimed.PlanID)
		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, sharedID))

		claimed, err = store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		assert.Equal(t, ownID, claimed.ID)
		assert.Equal(t, int64(911), claimed.PlanID, "a member's own plan survives the claim")
	})

	t.Run("FindNextApplyOperation_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.ApplyOperations().FindNextApplyOperation(t.Context(), "driver")
		require.Error(t, err)
	})

	// ListRecentTargets_DistinctTargetsOfOneType verifies that a data plane
	// learns every target it applied to for one database type: each
	// (database, environment, target) appears once however many operations
	// ran against it, settled applies count, and operations of another
	// database type or with no target are left out.
	t.Run("ListRecentTargets_DistinctTargetsOfOneType", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		insertTargeted := func(t *testing.T, applyID int64, deployment, target string) {
			t.Helper()
			_, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: applyID, Deployment: deployment, Target: target,
			})
			require.NoError(t, err)
		}

		orders := CreateLock(t, store, "orders", storage.DatabaseTypeVitess)
		ordersStaging := CreateApplyWithStateAndEnv(t, store, orders, "apply_orders_staging", 981, state.Apply.Completed, "staging")
		insertTargeted(t, ordersStaging.ID, "region-a", "orders-staging-a")
		insertTargeted(t, ordersStaging.ID, "region-b", "orders-staging-b")
		ordersRetry := CreateApplyWithStateAndEnv(t, store, orders, "apply_orders_staging_retry", 982, state.Apply.Failed, "staging")
		insertTargeted(t, ordersRetry.ID, "region-a", "orders-staging-a")
		ordersProduction := CreateApplyWithStateAndEnv(t, store, orders, "apply_orders_production", 983, state.Apply.Running, "production")
		insertTargeted(t, ordersProduction.ID, "region-a", "orders-production-a")
		insertTargeted(t, ordersProduction.ID, "region-c", "")

		billing := CreateLock(t, store, "billing", storage.DatabaseTypeMySQL)
		billingStaging := CreateApplyWithStateAndEnv(t, store, billing, "apply_billing_staging", 984, state.Apply.Completed, "staging")
		insertTargeted(t, billingStaging.ID, "region-a", "billing-staging-a")

		targets, err := store.ApplyOperations().ListRecentTargets(ctx, storage.DatabaseTypeVitess, 24*time.Hour)
		require.NoError(t, err)
		assert.Equal(t, []storage.AppliedTarget{
			{Database: "orders", Environment: "production", Target: "orders-production-a"},
			{Database: "orders", Environment: "staging", Target: "orders-staging-a"},
			{Database: "orders", Environment: "staging", Target: "orders-staging-b"},
		}, targets)

		mysqlTargets, err := store.ApplyOperations().ListRecentTargets(ctx, storage.DatabaseTypeMySQL, 24*time.Hour)
		require.NoError(t, err)
		assert.Equal(t, []storage.AppliedTarget{
			{Database: "billing", Environment: "staging", Target: "billing-staging-a"},
		}, mysqlTargets)

		// The cutoff is rendered in whole microseconds, so a lookback that
		// would truncate to an empty window is refused rather than narrowed.
		for _, lookback := range []time.Duration{0, 500 * time.Nanosecond} {
			_, err = store.ApplyOperations().ListRecentTargets(ctx, storage.DatabaseTypeVitess, lookback)
			require.ErrorContains(t, err, "lookback must be at least 1µs, got "+lookback.String())
		}
	})

	// ListRecentTargets_TuplesAreDistinctAndBytewiseOrdered verifies that
	// targets differing only by case are listed separately and that the
	// tuples come back in the same bytewise order on every dialect: a target
	// is a resolver key compared byte for byte, so a storage collation that
	// folds case must not merge two of them, and neither a case-folding nor
	// a locale collation may reorder them. Database names and environments
	// are stored folded to lowercase, so their variants differ by
	// punctuation, which bytewise order sorts '-' before '_' and those
	// collations sort the other way round.
	t.Run("ListRecentTargets_TuplesAreDistinctAndBytewiseOrdered", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		seed := func(t *testing.T, lock *storage.Lock, applyID string, planID int64, env string, targets ...string) {
			t.Helper()
			apply := CreateApplyWithStateAndEnv(t, store, lock, applyID, planID, state.Apply.Completed, env)
			for i, target := range targets {
				_, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
					ApplyID: apply.ID, Deployment: fmt.Sprintf("region-%d", i), Target: target,
				})
				require.NoError(t, err)
			}
		}

		ordersB := CreateLock(t, store, "orders-b", storage.DatabaseTypeVitess)
		seed(t, ordersB, "apply_orders_b_staging_b", 985, "staging-b", "orders-a", "orders-A", "orders-b", "orders_B")
		seed(t, ordersB, "apply_orders_b_staging_a", 986, "staging_a", "orders-a")
		ordersA := CreateLock(t, store, "orders_a", storage.DatabaseTypeVitess)
		seed(t, ordersA, "apply_orders_a_staging", 987, "staging", "orders-a")

		targets, err := store.ApplyOperations().ListRecentTargets(ctx, storage.DatabaseTypeVitess, 24*time.Hour)
		require.NoError(t, err)
		assert.Equal(t, []storage.AppliedTarget{
			{Database: "orders-b", Environment: "staging-b", Target: "orders-A"},
			{Database: "orders-b", Environment: "staging-b", Target: "orders-a"},
			{Database: "orders-b", Environment: "staging-b", Target: "orders-b"},
			{Database: "orders-b", Environment: "staging-b", Target: "orders_B"},
			{Database: "orders-b", Environment: "staging_a", Target: "orders-a"},
			{Database: "orders_a", Environment: "staging", Target: "orders-a"},
		}, targets)
	})

	t.Run("ListRecentTargets_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.ApplyOperations().ListRecentTargets(t.Context(), storage.DatabaseTypeVitess, time.Hour)
		require.Error(t, err)
	})

	// An interruption reaches both shards of an apply at once, as a data plane
	// restart does. Each shard spends one attempt of its own budget, so the
	// apply's attempt reads 1 rather than 2. When a shard fails again, it
	// spends its second attempt and the apply records 2.
	t.Run("FailedRetryableRedispatch_PerOperationBudget", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_redispatch_budget_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_operation_redispatch_budget", 914, state.Apply.FailedRetryable, "staging")
		shardIDs := map[int64]bool{}
		for _, shard := range []string{"-80", "80-"} {
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: apply.ID, Deployment: "region-a", OperationKey: shard, Target: shard,
				State: state.ApplyOperation.FailedRetryable, ErrorMessage: "data plane unavailable",
			})
			require.NoError(t, err)
			shardIDs[id] = true
		}

		var first *storage.ApplyOperation
		for range shardIDs {
			claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
			require.NoError(t, err)
			require.NotNil(t, claimed, "each shard is redispatched")
			assert.True(t, shardIDs[claimed.ID])
			assert.Equal(t, state.ApplyOperation.Running, claimed.State)
			assert.Equal(t, 1, claimed.Attempt)
			if first == nil {
				first = claimed
			}
		}

		reloaded, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, reloaded)
		assert.Equal(t, 1, reloaded.Attempt, "each shard spends its own budget, so the apply records the highest attempt, not their sum")

		ownedCtx := storage.WithOperationLease(ctx, first.Lease())
		require.NoError(t, store.ApplyOperations().MarkFailedRetryable(ownedCtx, first.ID, "data plane unavailable"))
		released, err := store.ApplyOperations().ReleaseFinishedClaim(ctx, first.Lease())
		require.NoError(t, err)
		require.True(t, released)

		again, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		require.NotNil(t, again, "a shard that failed again is redispatched again")
		assert.Equal(t, first.ID, again.ID)
		assert.Equal(t, 2, again.Attempt)

		reloaded, err = store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, reloaded)
		assert.Equal(t, 2, reloaded.Attempt, "the apply records the shard's second attempt")
	})

	// region-a halt-failed and region-b paused on a retryable failure, so the
	// projection holds the apply at running_degraded. Claiming region-b's row
	// is a deliberate retry: the row moves to running, spends one attempt of
	// its own budget, and the apply records that attempt. A second driver sees
	// a running row under a fresh lease and leaves it alone.
	t.Run("FailedRetryableRedispatch_DegradedRollout", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := CreateLock(t, store, "operation_redispatch_degraded_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_operation_redispatch_degraded", 914, state.Apply.RunningDegraded, "staging")
		_, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-a", State: state.ApplyOperation.Failed,
		})
		require.NoError(t, err)
		retryID, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: apply.ID, Deployment: "region-b", State: state.ApplyOperation.FailedRetryable, ErrorMessage: "data plane unavailable",
		})
		require.NoError(t, err)

		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed, "the paused deployment under a degraded rollout is redispatched")
		assert.Equal(t, retryID, claimed.ID)
		assert.Equal(t, state.ApplyOperation.Running, claimed.State)
		assert.Equal(t, 1, claimed.Attempt)

		reloaded, err := store.Applies().Get(ctx, apply.ID)
		require.NoError(t, err)
		require.NotNil(t, reloaded)
		assert.Equal(t, 1, reloaded.Attempt, "the apply records the deployment's attempt")

		second, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
		require.NoError(t, err)
		assert.Nil(t, second, "a running row under a fresh lease is not re-claimed")
	})

	// CountInProgress counts an operation still copying under an apply that
	// already failed, since its parent's state does not say the work ended.
	// Operations no driver holds, waiting or paused with no lease, and
	// finished ones are not in progress.
	t.Run("CountInProgress_CountsWorkUnderAFailedParent", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		count, err := store.ApplyOperations().CountInProgress(ctx)
		require.NoError(t, err)
		assert.Equal(t, 0, count, "an empty store has no operation in progress")

		lock := CreateLock(t, store, "operation_count_in_progress_db", storage.DatabaseTypeMySQL)
		apply := CreateApplyWithStateAndEnv(t, store, lock, "apply_operation_count_in_progress", 915, state.Apply.Failed, "staging")
		for deployment, opState := range map[string]string{
			"region-a": state.ApplyOperation.Running,
			"region-b": state.ApplyOperation.Pending,
			"region-c": state.ApplyOperation.FailedRetryable,
			"region-d": state.ApplyOperation.Completed,
			"region-e": state.ApplyOperation.Failed,
		} {
			_, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{ApplyID: apply.ID, Deployment: deployment, State: opState})
			require.NoError(t, err, "insert %s operation", opState)
		}

		count, err = store.ApplyOperations().CountInProgress(ctx)
		require.NoError(t, err)
		assert.Equal(t, 1, count, "only the running operation is in progress")
	})
}

// testOneTargetsShardsCutOverWhenReady seeds one target with two shards of
// orders and an orders finalizer under an ordered cutover policy, and checks
// that the shards copy together, each cuts over without waiting for the
// other, and that the finalizer waits for both.
func testOneTargetsShardsCutOverWhenReady(t *testing.T, h Harness, cutoverPolicy string) {
	t.Helper()
	ctx := t.Context()
	store := h.NewStorage(t)
	lock := CreateLock(t, store, "operation_target_shard_cutover_"+cutoverPolicy, storage.DatabaseTypeMySQL)
	apply := CreateApply(t, store, lock, "apply_operation_target_shard_cutover_"+cutoverPolicy, 914)
	const target = "payments-001"
	shards, finalizers := insertShardedMembers(t, store, apply.ID, cutoverPolicy, storage.OnFailureHalt, target)
	shardIDs, finalizerID := shards[target], finalizers[target]

	for _, want := range shardIDs {
		claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		require.NoError(t, err)
		require.NotNil(t, claimed, "one target's shards start their copies together")
		assert.Equal(t, want, claimed.ID)
	}
	for _, id := range shardIDs {
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, id, state.ApplyOperation.WaitingForCutover))
	}

	first, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-a")
	require.NoError(t, err)
	require.NotNil(t, first)
	assert.Equal(t, shardIDs[0], first.ID, "shard -80 cuts over first")

	second, err := store.ApplyOperations().FindNextApplyOperationCutover(ctx, "driver-b")
	require.NoError(t, err)
	require.NotNil(t, second, "shard 80- cuts over while shard -80 of the same target is mid-cutover")
	assert.Equal(t, shardIDs[1], second.ID)

	require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, shardIDs[0]))
	finalizerEarly, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-b")
	require.NoError(t, err)
	assert.Nil(t, finalizerEarly, "the finalizer waits while shard 80- has not completed")

	require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, shardIDs[1]))
	finalizer, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
	require.NoError(t, err)
	require.NotNil(t, finalizer, "the finalizer starts once all of its target's work has completed")
	assert.Equal(t, finalizerID, finalizer.ID)
}

// insertShardedMembers inserts, for each target of deployment payments-a, two
// shards of orders and then an orders finalizer, and returns each target's
// shard IDs in insertion order and its finalizer ID.
func insertShardedMembers(t *testing.T, store storage.Storage, applyID int64, cutoverPolicy, onFailure string, targets ...string) (map[string][]int64, map[string]int64) {
	t.Helper()
	ctx := t.Context()
	shards := map[string][]int64{}
	finalizers := map[string]int64{}
	for _, target := range targets {
		for _, shard := range []string{"-80", "80-"} {
			id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
				ApplyID: applyID, Deployment: "payments-a", Target: target,
				OperationKey:  storage.TargetOperationKey(target, storage.ShardOperationKey("orders", shard, "orders")),
				OperationKind: storage.ApplyOperationKindWork,
				CutoverPolicy: cutoverPolicy, OnFailure: onFailure,
			})
			require.NoError(t, err)
			shards[target] = append(shards[target], id)
		}
		id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{
			ApplyID: applyID, Deployment: "payments-a", Target: target,
			OperationKey:  storage.TargetOperationKey(target, "orders/group_finalizer"),
			OperationKind: storage.ApplyOperationKindGroupFinalizer,
			CutoverPolicy: cutoverPolicy, OnFailure: onFailure,
		})
		require.NoError(t, err)
		finalizers[target] = id
	}
	return shards, finalizers
}

// parkAtBarrier moves a claimed shard to waiting_for_cutover and releases its
// lease, as a copy drive does when it parks.
func parkAtBarrier(t *testing.T, store storage.Storage, claimed *storage.ApplyOperation) {
	t.Helper()
	require.NoError(t, store.ApplyOperations().UpdateState(t.Context(), claimed.ID, state.ApplyOperation.WaitingForCutover))
	released, err := store.ApplyOperations().ReleaseClaim(t.Context(), claimed.Lease())
	require.NoError(t, err)
	require.True(t, released)
}

// requestControl records a pending control request of the given operation for
// the apply, as an operator's command does.
func requestControl(t *testing.T, store storage.Storage, applyID int64, operation storage.ControlOperation) {
	t.Helper()
	_, _, err := store.ControlRequests().RequestPending(t.Context(), &storage.ApplyControlRequest{
		ApplyID:     applyID,
		Operation:   operation,
		Status:      storage.ControlRequestPending,
		RequestedBy: "operator-a",
		Metadata:    []byte(`{}`),
	})
	require.NoError(t, err)
}

// cutoverBlockerAsserter returns a check that operationID's cutover is held by
// wantBlockerID, or by nothing when wantBlockerID is zero.
func cutoverBlockerAsserter(t *testing.T, store storage.Storage) func(operationID, wantBlockerID int64, msg string) {
	t.Helper()
	return func(operationID, wantBlockerID int64, msg string) {
		t.Helper()
		blocker, err := store.ApplyOperations().CutoverBlocker(t.Context(), operationID)
		require.NoError(t, err)
		if wantBlockerID == 0 {
			assert.Nil(t, blocker, msg)
			return
		}
		require.NotNil(t, blocker, msg)
		assert.Equal(t, wantBlockerID, blocker.ID, msg)
	}
}
