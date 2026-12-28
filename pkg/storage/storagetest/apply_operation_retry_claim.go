package storagetest

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// testResumeRetryClaim verifies a driver holding the lease on a paused
// operation moves it to running, and that the write is fenced on both the
// lease token and the pause.
func testResumeRetryClaim(t *testing.T, h Harness) {
	ctx := t.Context()
	store := h.NewStorage(t)
	lock := CreateLock(t, store, "operation_resume_retry_claim_db", storage.DatabaseTypeMySQL)
	apply := CreateApply(t, store, lock, "apply_operation_resume_retry_claim", 910)
	id, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{ApplyID: apply.ID, Deployment: "region-a", OperationKey: "schema"})
	require.NoError(t, err)

	claimed, err := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.Equal(t, id, claimed.ID)
	require.NoError(t, store.ApplyOperations().UpdateState(storage.WithOperationLease(ctx, claimed.Lease()), id, state.ApplyOperation.FailedRetryable))

	stale := claimed.Lease()
	stale.Token = "not-the-lease"
	resumed, err := store.ApplyOperations().ResumeRetryClaim(ctx, stale)
	require.NoError(t, err)
	assert.False(t, resumed, "a stale token moves nothing")

	resumed, err = store.ApplyOperations().ResumeRetryClaim(ctx, claimed.Lease())
	require.NoError(t, err)
	assert.True(t, resumed)
	op, err := store.ApplyOperations().Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, state.ApplyOperation.Running, op.State)
	assert.Equal(t, claimed.LeaseToken, op.LeaseToken, "the drive keeps its lease")

	resumed, err = store.ApplyOperations().ResumeRetryClaim(ctx, claimed.Lease())
	require.NoError(t, err)
	assert.False(t, resumed, "an operation that is not paused is left alone")
}
