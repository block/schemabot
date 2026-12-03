//go:build integration

package api

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
	"github.com/block/schemabot/pkg/tern"
)

// TestOperator_LockedParentRowSendsTheStartBackForAShortRetry covers a start
// whose parent claim lands while another transaction holds the parent's
// applies row, which is what a peer's locking scan over applies does for an
// instant. The parent claim skips the locked row and takes nothing. The driver
// must hand the operation back unstarted and claim again after a short backoff
// rather than wait for its next poll tick, and it must not wake peers for a
// start it has not made: their ladders would scan applies again and hold the
// same row against the retry.
func TestOperator_LockedParentRowSendsTheStartBackForAShortRetry(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	ctx := t.Context()
	db := openMatrixStorage(t)
	stor := mysqlstore.New(db)

	seed := seedGroupedApply(t, ctx, stor, multiOpSeed{
		applyIdentifier: "parent-row-locked",
		parentState:     state.Apply.Pending,
		cutoverPolicy:   storage.CutoverPolicyRolling,
		onFailure:       storage.OnFailureHalt,
		deployments:     []string{"region-a"},
		opState:         state.ApplyOperation.Pending,
		taskState:       state.Task.Pending,
	})

	op, err := stor.ApplyOperations().FindNextApplyOperation(ctx, "starting-driver")
	require.NoError(t, err)
	require.NotNil(t, op, "the pending operation must be claimable for the scenario")
	require.True(t, claimStartsOperation(op), "the claim must start the operation for the scenario")

	// Hold the parent's row the way a peer's locking scan does.
	lockTx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := lockTx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			t.Errorf("roll back the parent row lock: %v", err)
		}
	})
	var lockedID int64
	require.NoError(t, lockTx.QueryRowContext(ctx, "SELECT id FROM applies WHERE id = ? FOR UPDATE", seed.applyID).Scan(&lockedID))

	svc := newMatrixService(t, stor, map[string]tern.Client{})
	svc.operatorWake = make(chan struct{}, 4)
	outcome := svc.recoverSingleApplyOperation(ctx, 1, "starting-driver", op, op.Lease(), true)

	assert.Equal(t, claimContended, outcome, "a parent refused only by a held row must be claimed again shortly, not left to the next poll tick")
	assert.Empty(t, svc.operatorWake, "no peer may be woken for a start this driver did not make")

	persistedOp, err := stor.ApplyOperations().Get(ctx, op.ID)
	require.NoError(t, err)
	require.NotNil(t, persistedOp)
	assert.Equal(t, state.ApplyOperation.Pending, persistedOp.State, "the operation must go back unstarted")
	assert.Empty(t, persistedOp.LeaseOwner, "the operation must go back without a lease")
	assert.Empty(t, persistedOp.LeaseToken, "the operation must go back without a lease token")

	apply, err := stor.Applies().Get(ctx, seed.applyID)
	require.NoError(t, err)
	require.NotNil(t, apply)
	assert.Equal(t, state.Apply.Pending, apply.State, "the refused parent must stay pending")
	assert.Empty(t, apply.LeaseOwner, "the refused parent must stay unleased")

	require.NoError(t, lockTx.Rollback())

	retried, err := stor.ApplyOperations().FindNextApplyOperation(ctx, "starting-driver")
	require.NoError(t, err)
	require.NotNil(t, retried, "the retry must find the operation claimable once the row is free")
	assert.Equal(t, op.ID, retried.ID)
	parent, err := stor.Applies().ClaimApplyByID(ctx, seed.applyID, "starting-driver")
	require.NoError(t, err)
	require.NotNil(t, parent, "the retry's parent claim must succeed once the row is free")
	assert.Equal(t, "starting-driver", parent.LeaseOwner)
}

// TestOperator_LeasedParentSpendsThePass covers the other refusal: a peer holds
// the parent apply under a fresh lease. That lease lasts until the peer
// releases it or it goes stale, so a quick retry would only be refused again,
// and the driver hands the operation back and spends the pass.
func TestOperator_LeasedParentSpendsThePass(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	ctx := t.Context()
	db := openMatrixStorage(t)
	stor := mysqlstore.New(db)

	seed := seedGroupedApply(t, ctx, stor, multiOpSeed{
		applyIdentifier: "parent-leased",
		parentState:     state.Apply.Pending,
		cutoverPolicy:   storage.CutoverPolicyRolling,
		onFailure:       storage.OnFailureHalt,
		deployments:     []string{"region-a"},
		opState:         state.ApplyOperation.Pending,
		taskState:       state.Task.Pending,
	})

	op, err := stor.ApplyOperations().FindNextApplyOperation(ctx, "late-driver")
	require.NoError(t, err)
	require.NotNil(t, op, "the pending operation must be claimable for the scenario")

	peerParent, err := stor.Applies().ClaimApplyByID(ctx, seed.applyID, "peer-driver")
	require.NoError(t, err)
	require.NotNil(t, peerParent, "the peer must hold the parent lease for the scenario")

	svc := newMatrixService(t, stor, map[string]tern.Client{})
	outcome := svc.recoverSingleApplyOperation(ctx, 1, "late-driver", op, op.Lease(), true)
	assert.Equal(t, claimSpent, outcome, "a parent held under a lease must not be retried shortly")

	apply, err := stor.Applies().Get(ctx, seed.applyID)
	require.NoError(t, err)
	require.NotNil(t, apply)
	assert.Equal(t, "peer-driver", apply.LeaseOwner, "the peer keeps the parent lease")
}
