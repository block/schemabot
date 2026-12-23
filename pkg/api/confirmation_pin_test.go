package api

import (
	"context"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// TestPinConfirmationWritesOnlyOverTheLockObserved shows what the pin asks
// storage to write for each lock a caller can have observed: a free lock is
// acquired, an observed lock is moved only from its row and pending plan, and
// an observed lock with neither is refused without a write, since it cannot be
// told from a free one.
func TestPinConfirmationWritesOnlyOverTheLockObserved(t *testing.T) {
	pin := ConfirmationPin{Database: "orders", DatabaseType: "mysql", Repository: "acme/app", PullRequest: 7, PlanID: "plan_new"}
	written := func(id int64) *storage.Lock {
		return &storage.Lock{ID: id, DatabaseName: "orders", DatabaseType: "mysql", Owner: "acme/app#7",
			Repository: "acme/app", PullRequest: 7, PendingPlanID: "plan_new"}
	}
	for _, tc := range []struct {
		name         string
		observed     *storage.Lock
		wantWrite    *storage.Lock
		wantObserved string
	}{
		{name: "free lock", wantWrite: written(0)},
		{name: "pinned row", observed: &storage.Lock{ID: 3, PendingPlanID: "plan_old"}, wantWrite: written(3), wantObserved: "plan_old"},
		{name: "pending plan only", observed: &storage.Lock{PendingPlanID: "plan_old"}, wantWrite: written(0), wantObserved: "plan_old"},
		{name: "nothing to move", observed: &storage.Lock{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			locks := &pinRecordingLockStore{}
			svc := New(&mockStorageWithApplyStores{locks: locks}, &ServerConfig{}, nil, slog.New(slog.DiscardHandler))
			got, err := svc.PinConfirmation(t.Context(), pin, tc.observed)
			if tc.wantWrite == nil {
				require.ErrorContains(t, err, "carries no pending confirmation to move")
				assert.Nil(t, locks.written)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantWrite, locks.written)
			assert.Equal(t, tc.wantObserved, locks.observedPlanID)
			assert.Same(t, locks.written, got)
		})
	}
}

type pinRecordingLockStore struct {
	storage.LockStore
	written        *storage.Lock
	observedPlanID string
}

func (s *pinRecordingLockStore) AcquireIfPendingPlanID(_ context.Context, lock *storage.Lock, observedPlanID string) error {
	s.written, s.observedPlanID = lock, observedPlanID
	return nil
}
