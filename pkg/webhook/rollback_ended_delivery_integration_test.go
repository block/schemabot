//go:build integration

// A rollback delivery that ends before its plan comment is recorded as posted
// leaves nobody who was shown the plan, so its pin does not outlive it.

package webhook

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// leaveUnpostedRollbackPin runs a first attempt that pins and records its
// rollback plan and then stops before the plan comment is posted, as a driver
// that loses its lease does. It returns the delivery claimed again for the
// next attempt.
func (f *rollbackRedriveFixture) leaveUnpostedRollbackPin(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	f.events.postingMarkErr = storage.ErrWebhookEventLeaseLost
	first := f.claim(t)
	retry, err := f.rollback(t, first)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	require.True(t, retry)
	progress := f.progress(t)
	require.NotNil(t, progress)
	require.Nil(t, progress.CommentPostedAt, "the plan comment was never recorded as posted")
	lock := f.lock(t)
	require.NotNil(t, lock)
	require.Equal(t, rollbackPendingPlanID(progress.PlanID), lock.PendingPlanID, "the plan is pinned")
	return f.redrive(t, first)
}

// requireEndedDeliveryPinWithdrawn checks that the delivery's pin is gone, the
// PR still holds the lock, and a rollback-confirm runs nothing.
func (f *rollbackRedriveFixture) requireEndedDeliveryPinWithdrawn(t *testing.T) {
	t.Helper()
	lock := f.lock(t)
	require.NotNil(t, lock, "the lock stays held")
	assert.Equal(t, rollbackRedriveOwner, lock.Owner)
	assert.Empty(t, lock.PendingPlanID, "the pin of a plan nobody was shown is withdrawn")

	confirm := CommandResult{Action: action.RollbackConfirm, Environment: "staging", AllowUnsafe: true}
	retry, err := f.h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", confirm)
	require.NoError(t, err)
	assert.False(t, retry)
	body := awaitCommentContaining(t, f.result, "No Lock Found")
	assert.Contains(t, body, "`schemabot unlock`", "the answer says how to release the lock the PR still holds")
	applies, err := f.svc.Storage().Applies().GetByDatabase(t.Context(), f.dbName, "mysql", "staging")
	require.NoError(t, err)
	for _, a := range applies {
		assert.False(t, a.IsRollback(), "rollback-confirm must not run a plan nobody was shown, got apply %s", a.ApplyIdentifier)
	}
}

// A rollback delivery pins its plan and then fails on every later attempt, so
// its plan comment never posts, and the driver ends it at the attempt cap. The
// commenter is told the command failed, never shown the plan, so a
// rollback-confirm, with or without --allow-unsafe, must not run it: the pin is
// withdrawn and the PR keeps its lock (RV-3).
func TestE2ERollbackDeliveryEndedAtTheAttemptCapWithdrawsThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_ended_cap")
	f.h.durableWebhookDispatch = true
	last := f.leaveUnpostedRollbackPin(t)
	last.Attempts = maxDurableWebhookAttempts
	f.h.durableWebhookProcessOverride = func(_ context.Context, _ *storage.WebhookEvent) (bool, error) {
		return true, errors.New("rollback command load recorded plan: storage unavailable")
	}

	f.h.driveClaimedDurableWebhook(t.Context(), 0, f.events, last)

	ended, err := f.events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, f.deliveryID)
	require.NoError(t, err)
	require.NotNil(t, ended)
	require.Equal(t, storage.WebhookEventFailed, ended.State, "the delivery ended")
	f.requireEndedDeliveryPinWithdrawn(t)
}

// A rollback delivery ends at the attempt cap after its plan comment was
// recorded as posted, or after rollback-confirm started its apply from the plan.
// The commenter was shown the plan in the first case and its apply holds the pin
// in the second, so the pin stays for the confirms that find it (RV-3, ST-2).
func TestE2ERollbackDeliveryEndedAfterThePlanWasShownOrConfirmedKeepsThePin(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dbName    string
		confirmed bool
	}{
		{name: "the plan comment was posted", dbName: "webhook_rb_ended_posted"},
		{name: "rollback-confirm started the plan", dbName: "webhook_rb_ended_confirmed", confirmed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRollbackRedriveFixture(t, tc.dbName)
			f.h.durableWebhookDispatch = true
			var last *storage.WebhookEvent
			if tc.confirmed {
				last = f.leaveUnpostedRollbackPin(t)
				confirm := CommandResult{Action: action.RollbackConfirm, Environment: "staging", AllowUnsafe: true}
				retry, err := f.h.rollbackConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", 12345, "testuser", confirm)
				require.NoError(t, err)
				require.False(t, retry)
				requireSingleRollbackApply(t, f.svc, f.dbName)
			} else {
				first, _ := f.firstAttemptPosts(t)
				last = f.redrive(t, first)
			}
			pinned := f.lock(t)
			require.NotNil(t, pinned)
			last.Attempts = maxDurableWebhookAttempts
			f.h.durableWebhookProcessOverride = func(_ context.Context, _ *storage.WebhookEvent) (bool, error) {
				return true, errors.New("rollback command load recorded plan: storage unavailable")
			}

			f.h.driveClaimedDurableWebhook(t.Context(), 0, f.events, last)

			lock := f.lock(t)
			require.NotNil(t, lock)
			assert.Equal(t, pinned.PendingPlanID, lock.PendingPlanID, "the pin stays")
		})
	}
}

// A rollback delivery ends with its plan comment unposted, and a GitHub
// Redeliver reopens the row before the cleanup reads it. The row's progress
// now belongs to the new attempt, whose pin waits for its own plan comment, so
// the cleanup for the ended receipt leaves the pin alone.
func TestE2ERollbackDeliveryReopenedBeforeTheCleanupKeepsThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_ended_reopened")
	ended := f.leaveUnpostedRollbackPin(t)
	pinned := f.lock(t)
	require.NotNil(t, pinned)
	_, err := f.schemabot.ExecContext(t.Context(), `
		UPDATE webhook_events
		SET state = ?, reopens = reopens + 1, received_at = received_at + INTERVAL 1 SECOND,
			command_plan_received_at = received_at
		WHERE delivery_id = ?`, storage.WebhookEventProcessing, f.deliveryID)
	require.NoError(t, err)
	require.NotNil(t, f.progress(t), "the reopened receipt carries the pinned plan")

	f.h.withdrawEndedRollbackPin(t.Context(), f.events, ended)

	lock := f.lock(t)
	require.NotNil(t, lock)
	assert.Equal(t, pinned.PendingPlanID, lock.PendingPlanID, "the new attempt's pin stays")
}

// A driver dies on a rollback delivery's last attempt, so the reconciler's
// stuck-processing sweep ends it. The plan comment never posted, so the pin is
// withdrawn as it is when the driver ends the delivery itself (RV-3).
func TestE2ERollbackDeliverySweptAtTheAttemptCapWithdrawsThePin(t *testing.T) {
	f := newRollbackRedriveFixture(t, "webhook_rb_ended_swept")
	f.leaveUnpostedRollbackPin(t)
	_, err := f.schemabot.ExecContext(t.Context(), `
		UPDATE webhook_events
		SET attempts = ?, lease_expires_at = NOW(6) - INTERVAL 1 MINUTE
		WHERE delivery_id = ?`, maxDurableWebhookAttempts, f.deliveryID)
	require.NoError(t, err)

	f.h.terminateStuckWebhookEvents(t.Context(), f.events)

	ended, err := f.events.GetByDeliveryID(t.Context(), storage.ProviderGitHub, f.deliveryID)
	require.NoError(t, err)
	require.NotNil(t, ended)
	require.Equal(t, storage.WebhookEventFailed, ended.State, "the sweep ended the delivery")
	f.requireEndedDeliveryPinWithdrawn(t)
}
