package storagetest

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// TestWebhookStuckSweepHandsEachRowToOneSweep pins what the stuck-processing
// sweep hands back to its caller. It returns the rows it terminated as stored,
// so a caller can answer a command that would otherwise never hear back, and
// two sweeps running at once never both receive the same row. Implementations
// call it beside Run, since a row answered twice is a command answered twice.
func TestWebhookStuckSweepHandsEachRowToOneSweep(t *testing.T, h Harness) {
	t.Run("ReturnsTheTerminatedRowAsStored", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		driveWebhookEventToStuck(t, store, "stuck-command")

		terminated, err := store.WebhookEvents().TerminateStuckProcessing(ctx, "reconciler sweep")
		require.NoError(t, err)
		require.Len(t, terminated, 1)
		assert.Equal(t, "stuck-command", terminated[0].DeliveryID)
		assert.Equal(t, "issue_comment", terminated[0].Event)
		assert.Equal(t, "block/example", terminated[0].Repository)
		assert.Equal(t, 123, terminated[0].PullRequest)
		assert.JSONEq(t, `{"action":"created"}`, string(terminated[0].Payload))
	})

	t.Run("ConcurrentSweepsReturnEachRowOnce", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		deliveries := []string{"stuck-a", "stuck-b", "stuck-c", "stuck-d"}
		for _, deliveryID := range deliveries {
			driveWebhookEventToStuck(t, store, deliveryID)
		}

		const sweepers = 4
		results := make([][]*storage.WebhookEvent, sweepers)
		errs := make([]error, sweepers)
		var wg sync.WaitGroup
		for i := range sweepers {
			wg.Go(func() {
				results[i], errs[i] = store.WebhookEvents().TerminateStuckProcessing(ctx, "reconciler sweep")
			})
		}
		wg.Wait()

		returned := make(map[string]int)
		for i := range sweepers {
			require.NoError(t, errs[i])
			for _, event := range results[i] {
				returned[event.DeliveryID]++
			}
		}
		want := make(map[string]int, len(deliveries))
		for _, deliveryID := range deliveries {
			want[deliveryID] = 1
		}
		assert.Equal(t, want, returned, "each stuck row is returned to exactly one sweep")
	})
}

// driveWebhookEventToStuck stores a PR comment delivery and drives it to the
// shape a hard-killed driver leaves: claimed through its last attempt with a
// lease that has since expired. It waits for the lease to expire, and must run
// while the delivery is the only claimable row.
func driveWebhookEventToStuck(t *testing.T, store storage.Storage, deliveryID string) {
	t.Helper()
	ctx := t.Context()
	inserted, err := store.WebhookEvents().Create(ctx, &storage.WebhookEvent{
		DeliveryID:  deliveryID,
		Event:       "issue_comment",
		Action:      "created",
		Repository:  "block/example",
		PullRequest: 123,
		TenantID:    "456",
		Payload:     []byte(`{"action":"created"}`),
	})
	require.NoError(t, err)
	require.True(t, inserted)

	past := time.Now().UTC().Add(-time.Hour)
	for range storage.MaxWebhookEventAttempts - 1 {
		claimed, err := store.WebhookEvents().FindNext(ctx, "driver-a", time.Minute)
		require.NoError(t, err)
		require.NotNil(t, claimed)
		require.Equal(t, deliveryID, claimed.DeliveryID)
		require.NoError(t, store.WebhookEvents().MarkFailed(ctx, claimed.ID, claimed.LeaseToken, "attempt failed", &past))
	}
	before, err := store.WebhookEvents().InboxStats(ctx)
	require.NoError(t, err)
	claimed, err := store.WebhookEvents().FindNext(ctx, "driver-a", time.Millisecond)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.Equal(t, deliveryID, claimed.DeliveryID)
	require.Equal(t, storage.MaxWebhookEventAttempts, claimed.Attempts)

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		stats, statsErr := store.WebhookEvents().InboxStats(ctx)
		if !assert.NoError(collect, statsErr) {
			return
		}
		assert.Greater(collect, stats.StuckProcessing, before.StuckProcessing, "this delivery's lease has expired")
	}, pollDeadline, pollInterval)
}
