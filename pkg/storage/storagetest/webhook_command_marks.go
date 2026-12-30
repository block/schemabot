package storagetest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// OlderReleaseWrite runs a statement, with ? placeholders, straight against
// the harness's database, as a release that knows only some of a table's
// columns writes it.
type OlderReleaseWrite func(t *testing.T, query string, args ...any)

// TestWebhookCommandMarksBoundToPlan pins that a delivery's comment kind and
// hand-over are returned only for the plan they were written for. A release
// that does not know the columns binding a mark to its plan still drives
// deliveries during a roll or after a rollback, and it rewrites the plan and
// writes the marks without them, so the store must not show a mark from one
// plan as a mark of another, or a mark whose plan it cannot tell.
// Implementations call it beside Run, with a writer for that older release.
func TestWebhookCommandMarksBoundToPlan(t *testing.T, h Harness, olderRelease OlderReleaseWrite) {
	planP1 := storage.WebhookCommandPlan{PlanID: "plan-p1", LockOwner: "block/example#123"}

	// Both marks round-trip for the plan they were written for, across a
	// later claim of the delivery.
	t.Run("MarksReadBackForThePlanTheyWereWrittenFor", func(t *testing.T) {
		store := h.NewStorage(t)
		claimed := claimWithMarksForPlan(t, store, "delivery-marks-own-plan", planP1)

		past := time.Now().UTC().Add(-time.Hour)
		require.NoError(t, store.WebhookEvents().MarkFailed(t.Context(), claimed.ID, claimed.LeaseToken, "re-drive", &past))
		reclaimed := claimWebhookCommand(t, store, "delivery-marks-own-plan")
		progress := reclaimed.CommandProgress
		require.NotNil(t, progress)
		assert.Equal(t, planP1, progress.WebhookCommandPlan)
		assert.Equal(t, storage.WebhookCommandCommentAutomaticApply, progress.CommentKind)
		assert.NotNil(t, progress.HandedOverAt)
	})

	// An older release re-plans the delivery as P2 and records it the way it
	// knows, clearing the comment progress but not the kind or the hand-over
	// written for P1. Neither is returned for P2, and the marks this release
	// writes for P2 are.
	t.Run("APlanRewriteThatLeavesTheMarksHidesThem", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		claimed := claimWithMarksForPlan(t, store, "delivery-marks-rewritten", planP1)

		olderRelease(t, `UPDATE webhook_events
			SET command_plan_id = ?, command_lock_owner = ?, command_plan_received_at = received_at,
				command_comment_posting_at = NOW(), command_comment_posted_at = NOW(), command_comment_id = ?
			WHERE id = ?`, "plan-p2", planP1.LockOwner, 4343, claimed.ID)
		progress := webhookCommandProgress(t, store, "delivery-marks-rewritten")
		require.NotNil(t, progress)
		assert.Equal(t, "plan-p2", progress.PlanID)
		assert.NotNil(t, progress.CommentPostedAt, "the older release's own post is returned")
		assert.Equal(t, int64(4343), progress.CommentID)
		assert.Empty(t, progress.CommentKind, "the kind written for P1 is not P2's kind")
		assert.Nil(t, progress.HandedOverAt, "the hand-over written for P1 is not P2's hand-over")

		require.NoError(t, store.WebhookEvents().MarkCommandCommentPosting(ctx, claimed.ID, claimed.LeaseToken, storage.WebhookCommandCommentPendingConfirmation))
		progress = webhookCommandProgress(t, store, "delivery-marks-rewritten")
		require.NotNil(t, progress)
		assert.Equal(t, storage.WebhookCommandCommentPendingConfirmation, progress.CommentKind, "a kind written for P2 is returned")
		assert.Nil(t, progress.HandedOverAt, "marking the post does not bind the hand-over")

		require.NoError(t, store.WebhookEvents().MarkCommandHandedOver(ctx, claimed.ID, claimed.LeaseToken))
		progress = webhookCommandProgress(t, store, "delivery-marks-rewritten")
		require.NotNil(t, progress)
		assert.NotNil(t, progress.HandedOverAt, "a hand-over written for P2 is returned")
	})

	// An older release that records the kind and the hand-over, but not the
	// plan each was written for, marks a plan this release recorded. The
	// store cannot tell which plan those marks describe, so it returns
	// neither.
	t.Run("AMarkWithNoBoundPlanReadsAsUnset", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		claimed := claimNewWebhookCommand(t, store, "delivery-marks-unbound")
		require.NoError(t, store.WebhookEvents().RecordCommandPlan(ctx, claimed.ID, claimed.LeaseToken, planP1))

		olderRelease(t, `UPDATE webhook_events
			SET command_comment_posting_at = NOW(), command_comment_kind = ?, command_handed_over_at = NOW()
			WHERE id = ?`, string(storage.WebhookCommandCommentAutomaticApply), claimed.ID)
		progress := webhookCommandProgress(t, store, "delivery-marks-unbound")
		require.NotNil(t, progress)
		assert.Equal(t, planP1, progress.WebhookCommandPlan)
		assert.NotNil(t, progress.CommentPostingAt, "the older release's posting mark is returned")
		assert.Empty(t, progress.CommentKind, "a kind with no plan beside it is not returned")
		assert.Nil(t, progress.HandedOverAt, "a hand-over with no plan beside it is not returned")
	})
}

// claimNewWebhookCommand stores a new PR comment delivery and claims it.
func claimNewWebhookCommand(t *testing.T, store storage.Storage, deliveryID string) *storage.WebhookEvent {
	t.Helper()
	inserted, err := store.WebhookEvents().Create(t.Context(), &storage.WebhookEvent{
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
	return claimWebhookCommand(t, store, deliveryID)
}

// claimWebhookCommand claims the next delivery and checks it is deliveryID.
func claimWebhookCommand(t *testing.T, store storage.Storage, deliveryID string) *storage.WebhookEvent {
	t.Helper()
	claimed, err := store.WebhookEvents().FindNext(t.Context(), "driver-a", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.Equal(t, deliveryID, claimed.DeliveryID)
	return claimed
}

// claimWithMarksForPlan claims a new delivery, records plan on it, and marks
// an automatic apply's comment as posting and the plan as handed over.
func claimWithMarksForPlan(t *testing.T, store storage.Storage, deliveryID string, plan storage.WebhookCommandPlan) *storage.WebhookEvent {
	t.Helper()
	ctx := t.Context()
	events := store.WebhookEvents()
	claimed := claimNewWebhookCommand(t, store, deliveryID)
	require.NoError(t, events.RecordCommandPlan(ctx, claimed.ID, claimed.LeaseToken, plan))
	require.NoError(t, events.MarkCommandCommentPosting(ctx, claimed.ID, claimed.LeaseToken, storage.WebhookCommandCommentAutomaticApply))
	require.NoError(t, events.MarkCommandHandedOver(ctx, claimed.ID, claimed.LeaseToken))
	return claimed
}

func webhookCommandProgress(t *testing.T, store storage.Storage, deliveryID string) *storage.WebhookCommandProgress {
	t.Helper()
	event, err := store.WebhookEvents().GetByDeliveryID(t.Context(), storage.ProviderGitHub, deliveryID)
	require.NoError(t, err)
	require.NotNil(t, event)
	return event.CommandProgress
}
