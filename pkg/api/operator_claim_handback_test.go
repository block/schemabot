package api

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// claimHandBackOperationStore serves one pending operation through the claim
// and records how the driver hands the claim back. ListByApply fails when
// listErr is set, which is the first storage read after the claim.
type claimHandBackOperationStore struct {
	stubApplyOperationStore
	listErr      error
	claimedOp    storage.ApplyOperation
	returnedFrom []string
	released     []storage.OperationLease
}

func (s *claimHandBackOperationStore) FindNextApplyOperation(_ context.Context, owner string, _ ...storage.OperationClaimOption) (*storage.ApplyOperation, error) {
	op := s.claimedOp
	op.LeaseOwner = owner
	op.LeaseToken = "op-lease-token"
	op.StartsAttempt = true
	return &op, nil
}

func (s *claimHandBackOperationStore) ListByApply(context.Context, int64) ([]*storage.ApplyOperation, error) {
	if s.listErr != nil {
		return nil, s.listErr
	}
	op := s.claimedOp
	return []*storage.ApplyOperation{&op}, nil
}

// ReturnUnstartedClaim fails on a cancelled context, as a real storage write
// does, so a release that inherits the driver's cancellation never lands.
func (s *claimHandBackOperationStore) ReturnUnstartedClaim(ctx context.Context, _ storage.OperationLease, claimedFrom string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	s.returnedFrom = append(s.returnedFrom, claimedFrom)
	return true, nil
}

func (s *claimHandBackOperationStore) ReleaseClaim(_ context.Context, lease storage.OperationLease) (bool, error) {
	s.released = append(s.released, lease)
	return true, nil
}

// claimHandBackTaskStore fails the task read the drive-mode decision makes.
type claimHandBackTaskStore struct {
	storage.TaskStore
	err error
}

func (s *claimHandBackTaskStore) GetByApplyOperationID(context.Context, int64) ([]*storage.Task, error) {
	return nil, s.err
}

// A driver claims a pending operation, which moves the row to running under a
// fresh lease, and then fails to read the storage it needs to choose how to
// drive it. Nothing was dispatched, so the driver hands the claim back and the
// operation returns to pending for the next poll instead of sitting running
// under a fresh lease for a full staleness window.
func TestRecoverApplyOperation_StorageReadFailureHandsClaimBack(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	parent := &storage.Apply{
		ID:              7,
		ApplyIdentifier: "apply-claim-handback",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.Pending,
	}
	readErr := errors.New("connection reset")

	tests := []struct {
		name    string
		applies *unclaimableParentApplyStore
		listErr error
		tasks   storage.TaskStore
	}{
		{name: "operation set read fails", applies: &unclaimableParentApplyStore{apply: parent}, listErr: readErr},
		{name: "parent apply read fails", applies: &unclaimableParentApplyStore{getErr: readErr}},
		{name: "task read fails", applies: &unclaimableParentApplyStore{apply: parent}, tasks: &claimHandBackTaskStore{err: readErr}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opStore := &claimHandBackOperationStore{
				listErr: tt.listErr,
				claimedOp: storage.ApplyOperation{
					ID:         42,
					ApplyID:    7,
					Deployment: "west",
					State:      state.ApplyOperation.Pending,
				},
			}
			svc := New(&recoverTestStorage{applies: tt.applies, ops: opStore, tasks: tt.tasks},
				testServerConfig(), nil, logger)

			outcome := svc.recoverApplyOperation(t.Context(), 1, driverLeaseOwner(1), passExpectsWork)

			assert.Equal(t, claimSpent, outcome, "an undriven claim consumes the tick")
			assert.Equal(t, []string{state.ApplyOperation.Pending}, opStore.returnedFrom,
				"the claim must go back to pending so the first start stays eligible")
			assert.Empty(t, opStore.released,
				"a claim returned to its prior state needs no further release")
		})
	}
}

// A driver that cannot read the operation set while the drive is shutting down
// still hands the claim back, because the release does not depend on the
// cancelled driver context.
func TestRecoverApplyOperation_HandsClaimBackWhenDriverContextIsCancelled(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	opStore := &claimHandBackOperationStore{
		listErr: context.Canceled,
		claimedOp: storage.ApplyOperation{
			ID:         42,
			ApplyID:    7,
			Deployment: "west",
			State:      state.ApplyOperation.Pending,
		},
	}
	svc := New(&recoverTestStorage{applies: &unclaimableParentApplyStore{}, ops: opStore},
		testServerConfig(), nil, logger)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	outcome := svc.recoverApplyOperation(ctx, 1, driverLeaseOwner(1), passExpectsWork)

	require.Equal(t, claimSpent, outcome)
	assert.Equal(t, []string{state.ApplyOperation.Pending}, opStore.returnedFrom,
		"the claim must go back even though the driver context is cancelled")
}
