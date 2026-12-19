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
// listErr is set, which is the first storage read after the claim. The
// hand-back write fails with returnErr, or finds the token rotated when
// returnRefused is set. recoveryClaim models a crash-recovery claim, which
// does not start an attempt.
type claimHandBackOperationStore struct {
	stubApplyOperationStore
	listErr       error
	returnErr     error
	returnRefused bool
	recoveryClaim bool
	claimedOp     storage.ApplyOperation
	returnedFrom  []string
	released      []storage.OperationLease
}

func (s *claimHandBackOperationStore) FindNextApplyOperation(_ context.Context, owner string, _ ...storage.OperationClaimOption) (*storage.ApplyOperation, error) {
	op := s.claimedOp
	op.LeaseOwner = owner
	op.LeaseToken = "op-lease-token"
	op.StartsAttempt = !s.recoveryClaim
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
	if s.returnErr != nil {
		return false, s.returnErr
	}
	if s.returnRefused {
		return false, nil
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

// The hand-back depends on what the claim was and on whether the write lands.
// A pending or stopped claim that started an attempt returns to its prior
// state. A crash-recovery claim, or a return whose token already rotated, falls
// through to the plain lease release. A return that fails leaves the row alone,
// so it is retried once its lease goes stale.
func TestRecoverApplyOperation_HandBackOutcomes(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	wantLease := storage.OperationLease{ApplyID: 7, OperationID: 42, Owner: driverLeaseOwner(1), Token: "op-lease-token"}

	tests := []struct {
		name          string
		claimedFrom   string
		recoveryClaim bool
		returnErr     error
		returnRefused bool
		wantReturned  []string
		wantReleased  []storage.OperationLease
	}{
		{name: "stopped claim returns to stopped", claimedFrom: state.ApplyOperation.Stopped,
			wantReturned: []string{state.ApplyOperation.Stopped}},
		{name: "crash-recovery claim releases its lease", claimedFrom: state.ApplyOperation.Running, recoveryClaim: true,
			wantReleased: []storage.OperationLease{wantLease}},
		{name: "rotated token falls through to release", claimedFrom: state.ApplyOperation.Pending, returnRefused: true,
			wantReleased: []storage.OperationLease{wantLease}},
		{name: "failed return leaves the row for the stale lease", claimedFrom: state.ApplyOperation.Pending,
			returnErr: errors.New("connection reset")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opStore := &claimHandBackOperationStore{
				listErr:       errors.New("connection reset"),
				returnErr:     tt.returnErr,
				returnRefused: tt.returnRefused,
				recoveryClaim: tt.recoveryClaim,
				claimedOp: storage.ApplyOperation{
					ID:         42,
					ApplyID:    7,
					Deployment: "west",
					State:      tt.claimedFrom,
				},
			}
			svc := New(&recoverTestStorage{applies: &unclaimableParentApplyStore{}, ops: opStore},
				testServerConfig(), nil, logger)

			outcome := svc.recoverApplyOperation(t.Context(), 1, driverLeaseOwner(1), passExpectsWork)

			require.Equal(t, claimSpent, outcome)
			assert.Equal(t, tt.wantReturned, opStore.returnedFrom)
			assert.Equal(t, tt.wantReleased, opStore.released)
		})
	}
}

// reclaimableOperationStore lets a handed-back claim be claimed again, as the
// real claim query does for a pending row, and counts the claims.
type reclaimableOperationStore struct {
	claimHandBackOperationStore
	rowClaimable bool
	claims       int
}

func (s *reclaimableOperationStore) FindNextApplyOperation(ctx context.Context, owner string, opts ...storage.OperationClaimOption) (*storage.ApplyOperation, error) {
	if !s.rowClaimable {
		return nil, nil
	}
	s.rowClaimable = false
	s.claims++
	return s.claimHandBackOperationStore.FindNextApplyOperation(ctx, owner, opts...)
}

func (s *reclaimableOperationStore) ReturnUnstartedClaim(ctx context.Context, lease storage.OperationLease, claimedFrom string) (bool, error) {
	returned, err := s.claimHandBackOperationStore.ReturnUnstartedClaim(ctx, lease, claimedFrom)
	s.rowClaimable = returned
	return returned, err
}

// A driver whose task read keeps failing hands its claim back without waking a
// peer. A wake there would send the peer straight to the same claim and the
// same failure, so the pool would spin at storage speed. Without the wake, the
// next attempt waits for a poll.
func TestRecoverApplyOperation_TaskReadFailureWakesNoPeer(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	parent := &storage.Apply{
		ID:              7,
		ApplyIdentifier: "apply-claim-handback",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.Pending,
	}
	opStore := &reclaimableOperationStore{rowClaimable: true}
	opStore.claimedOp = storage.ApplyOperation{ID: 42, ApplyID: 7, Deployment: "west", State: state.ApplyOperation.Pending}
	svc := New(&recoverTestStorage{
		applies: &unclaimableParentApplyStore{apply: parent},
		ops:     opStore,
		tasks:   &claimHandBackTaskStore{err: errors.New("scan failed")},
	}, testServerConfig(), nil, logger)
	svc.operatorWake = make(chan struct{}, 1)

	// Driver 1 claims on its poll; each later driver runs only when the
	// previous one left a wake token, as an idle peer in the pool does.
	svc.recoverApplyOperation(t.Context(), 1, driverLeaseOwner(1), passExpectsWork)
	for driverID := 2; driverID <= 5 && len(svc.operatorWake) > 0; driverID++ {
		<-svc.operatorWake
		svc.recoverApplyOperation(t.Context(), driverID, driverLeaseOwner(driverID), passExpectsWork)
	}

	assert.Empty(t, svc.operatorWake, "a claim handed back must not leave a wake for a peer")
	assert.Equal(t, 1, opStore.claims, "no peer was woken to re-claim the handed-back row")
	assert.Equal(t, []string{state.ApplyOperation.Pending}, opStore.returnedFrom)
}
