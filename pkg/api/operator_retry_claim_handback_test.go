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

// retryClaimMissStore serves a claimed failed_retryable operation whose move to
// running does not land, and records the claim releases in order. Get answers
// from rows in turn and repeats the last one.
type retryClaimMissStore struct {
	stubApplyOperationStore
	resumeErr error
	rows      []storage.ApplyOperation
	reads     int
	events    *[]string
}

func (s *retryClaimMissStore) Get(context.Context, int64) (*storage.ApplyOperation, error) {
	row := s.rows[min(s.reads, len(s.rows)-1)]
	s.reads++
	return &row, nil
}

func (s *retryClaimMissStore) ResumeRetryClaim(context.Context, storage.OperationLease) (bool, error) {
	return false, s.resumeErr
}

func (s *retryClaimMissStore) ReleaseClaim(context.Context, storage.OperationLease) (bool, error) {
	*s.events = append(*s.events, "release operation")
	return true, nil
}

// retryClaimParentStore grants the parent claim and records its release in the
// same order log as the operation store.
type retryClaimParentStore struct {
	storage.ApplyStore
	events *[]string
}

func (s *retryClaimParentStore) ClaimApplyByID(_ context.Context, applyID int64, owner string) (*storage.Apply, error) {
	return &storage.Apply{
		ID:              applyID,
		ApplyIdentifier: "apply-retry-claim",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.Running,
		LeaseOwner:      owner,
		LeaseToken:      "apply-lease-token",
	}, nil
}

func (s *retryClaimParentStore) ReleaseClaim(context.Context, storage.ApplyLease) (bool, error) {
	*s.events = append(*s.events, "release parent")
	return true, nil
}

// retryClaimMiss is one way the move out of failed_retryable can miss, with the
// row a re-read finds afterwards and whether the driver still holds the
// operation lease it must hand back.
type retryClaimMiss struct {
	name        string
	resumeErr   error
	reread      storage.ApplyOperation
	owesRelease bool
}

func claimedRetry() storage.ApplyOperation {
	return storage.ApplyOperation{
		ID:         42,
		ApplyID:    7,
		Deployment: "west",
		State:      state.ApplyOperation.FailedRetryable,
		LeaseOwner: driverLeaseOwner(1),
		LeaseToken: "op-lease-token",
	}
}

func retryClaimMisses() []retryClaimMiss {
	stillHeld := claimedRetry()
	stillHeld.State = state.ApplyOperation.Running
	takenByPeer := claimedRetry()
	takenByPeer.LeaseOwner = "peer-driver"
	takenByPeer.LeaseToken = "peer-lease-token"
	return []retryClaimMiss{
		{name: "the move fails", resumeErr: errors.New("connection reset"), reread: claimedRetry(), owesRelease: true},
		{name: "the row left failed_retryable under this lease", reread: stillHeld, owesRelease: true},
		{name: "a peer took the lease", reread: takenByPeer},
	}
}

// A retry driven under its parent's lease is re-claimed, but its move out of
// failed_retryable does not land, so the driver drives nothing. It hands back
// the parent claim first and then the operation lease it still holds, so the
// operation is never claimable while this driver keeps a fresh parent lease. A
// lease a peer took is the peer's, so only the parent goes back.
func TestRecoverSingleApplyOperation_RetryClaimMissHandsBackWhatTheDriverHolds(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	for _, miss := range retryClaimMisses() {
		t.Run(miss.name, func(t *testing.T) {
			var events []string
			ops := &retryClaimMissStore{resumeErr: miss.resumeErr, rows: []storage.ApplyOperation{claimedRetry(), miss.reread}, events: &events}
			svc := New(&recoverTestStorage{applies: &retryClaimParentStore{events: &events}, ops: ops}, testServerConfig(), nil, logger)
			op := claimedRetry()

			outcome := svc.recoverSingleApplyOperation(t.Context(), 1, driverLeaseOwner(1), &op, op.Lease())

			assert.Equal(t, claimSpent, outcome)
			want := []string{"release parent"}
			if miss.owesRelease {
				want = append(want, "release operation")
			}
			assert.Equal(t, want, events)
		})
	}
}

// A rollout member re-leased after its driver crashed misses the same move. The
// parent projection does not run, and the driver hands back the operation lease
// only while it still holds it. A lease a peer took reads as lost.
func TestProjectParentBeforeOperationDrive_RetryClaimMissHandsBackWhatTheDriverHolds(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	for _, miss := range retryClaimMisses() {
		t.Run(miss.name, func(t *testing.T) {
			var events []string
			ops := &retryClaimMissStore{resumeErr: miss.resumeErr, rows: []storage.ApplyOperation{miss.reread}, events: &events}
			svc := New(&recoverTestStorage{ops: ops}, testServerConfig(), nil, logger)
			op := claimedRetry()

			_, err := svc.projectParentBeforeOperationDrive(t.Context(), 1, &op, &storage.Apply{ID: 7, ApplyIdentifier: "apply-retry-claim"})

			require.Error(t, err)
			if miss.owesRelease {
				assert.Equal(t, []string{"release operation"}, events)
				assert.NotErrorIs(t, err, storage.ErrApplyLeaseLost)
				return
			}
			assert.Empty(t, events)
			assert.ErrorIs(t, err, storage.ErrApplyLeaseLost)
		})
	}
}
