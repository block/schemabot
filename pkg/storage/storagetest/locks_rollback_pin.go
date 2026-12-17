package storagetest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// observedLock is the lock a caller read, which a pin withdrawal matches on
// database, owner and pending plan.
func observedLock(database, owner, pendingPlanID string) *storage.Lock {
	return &storage.Lock{
		DatabaseName:  database,
		DatabaseType:  storage.DatabaseTypeMySQL,
		Owner:         owner,
		PendingPlanID: pendingPlanID,
	}
}

// testRollbackPinWithdrawalLeaseMoved pins that a rollback pin's withdrawal
// for a durable delivery applies only while the delivery still carries the
// lease token the withdrawing attempt claimed it under. A driver that claimed
// the delivery since owns the recorded pin, so the displaced attempt's
// withdrawal changes nothing and reports the lost lease.
func testRollbackPinWithdrawalLeaseMoved(t *testing.T, h Harness) {
	ctx := t.Context()
	const owner = "org/repo#123"
	for _, w := range []struct {
		name string
		run  func(store storage.Storage, database, pin string, lease *storage.WebhookEventLease) (bool, error)
		// releasesLock is true when a successful withdrawal deletes the
		// lock, and false when the owner keeps it with the pin cleared.
		releasesLock bool
	}{
		{name: "ClearPendingPlanID", run: func(store storage.Storage, database, pin string, lease *storage.WebhookEventLease) (bool, error) {
			return store.Locks().ClearPendingPlanID(ctx, observedLock(database, owner, pin), lease)
		}},
		{name: "ReleaseUnconsumedRollbackPin", releasesLock: true, run: func(store storage.Storage, database, pin string, lease *storage.WebhookEventLease) (bool, error) {
			return store.Locks().ReleaseUnconsumedRollbackPin(ctx, observedLock(database, owner, pin), lease)
		}},
	} {
		t.Run(w.name, func(t *testing.T) {
			store := h.NewStorage(t)
			const database = "withdraw_lease_db"
			const pin = storage.RollbackPendingPlanPrefix + "lease_plan"
			require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
				DatabaseName:  database,
				DatabaseType:  storage.DatabaseTypeMySQL,
				Repository:    "org/repo",
				PullRequest:   123,
				Owner:         owner,
				PendingPlanID: pin,
			}))
			inserted, err := store.WebhookEvents().Create(ctx, &storage.WebhookEvent{
				DeliveryID:  "delivery-withdraw-lease",
				Event:       "issue_comment",
				Action:      "created",
				Repository:  "org/repo",
				PullRequest: 123,
				Payload:     []byte(`{}`),
			})
			require.NoError(t, err)
			require.True(t, inserted)
			first, err := store.WebhookEvents().FindNext(ctx, "driver-a", time.Minute)
			require.NoError(t, err)
			require.NotNil(t, first)
			held := &storage.WebhookEventLease{ID: first.ID, Token: first.LeaseToken}

			// Another driver claims the delivery after the first attempt's
			// last heartbeat and before its withdrawal.
			require.NoError(t, store.WebhookEvents().Release(ctx, first.ID, first.LeaseToken))
			second, err := store.WebhookEvents().FindNext(ctx, "driver-b", time.Minute)
			require.NoError(t, err)
			require.NotNil(t, second)
			require.Equal(t, first.ID, second.ID)
			require.NotEqual(t, first.LeaseToken, second.LeaseToken)

			withdrawn, err := w.run(store, database, pin, held)
			require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
			assert.False(t, withdrawn)
			stored, err := store.Locks().Get(ctx, database, storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			require.NotNil(t, stored, "the lock stays held")
			assert.Equal(t, pin, stored.PendingPlanID, "the pin the delivery's holder resumes from stays")

			// A delivery row that is gone holds no lease either.
			withdrawn, err = w.run(store, database, pin, &storage.WebhookEventLease{ID: second.ID + 1000, Token: second.LeaseToken})
			require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
			assert.False(t, withdrawn)

			// The attempt that holds the delivery withdraws the pin.
			withdrawn, err = w.run(store, database, pin, &storage.WebhookEventLease{ID: second.ID, Token: second.LeaseToken})
			require.NoError(t, err)
			assert.True(t, withdrawn)
			stored, err = store.Locks().Get(ctx, database, storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			if w.releasesLock {
				assert.Nil(t, stored, "the lock is released")
			} else {
				require.NotNil(t, stored, "the owner keeps the lock")
				assert.Empty(t, stored.PendingPlanID, "the pin is cleared")
			}
		})
	}
}
