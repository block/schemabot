package storagetest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// TestArtifactReleases runs the behavioral parity suite for
// storage.ArtifactReleaseStore.
func TestArtifactReleases(t *testing.T, h Harness) {
	helper := storage.ReleaseConstraint{
		Table:      "public.orders",
		Name:       "orders_note_not_null",
		Definition: "CHECK ((note IS NOT NULL)) NOT VALID",
		Effect:     "rejects writes that break CHECK (note IS NOT NULL)",
		Removal:    `ALTER TABLE "public"."orders" DROP CONSTRAINT "orders_note_not_null"`,
	}
	pending := func(applyID, operationID int64) *storage.ArtifactRelease {
		return &storage.ArtifactRelease{
			ApplyID: applyID, ApplyOperationID: operationID, Deployment: "primary", Outcome: "cancelled",
			Remaining: []storage.ReleaseConstraint{helper}, LastError: "lock timeout",
		}
	}

	// The first release of an operation that left a constraint is due at
	// once with no delay and carries what it left. A second first release
	// of the same operation keeps the one already recorded, and another
	// operation of the same apply has its own.
	t.Run("RecordPendingKeepsOneReleasePerOperation", func(t *testing.T) {
		ctx := t.Context()
		releases := h.NewStorage(t).ArtifactReleases()

		recorded, err := releases.RecordPending(ctx, pending(41, 3), 0)
		require.NoError(t, err)
		assert.True(t, recorded)
		again := pending(41, 3)
		again.LastError = "a second cancel"
		recorded, err = releases.RecordPending(ctx, again, 0)
		require.NoError(t, err)
		assert.False(t, recorded, "the operation already has a release")
		sibling := pending(41, 4)
		sibling.Deployment = "replica-set-2"
		recorded, err = releases.RecordPending(ctx, sibling, time.Hour)
		require.NoError(t, err)
		assert.True(t, recorded, "a sibling operation records its own release")

		list, err := releases.ListByApply(ctx, 41)
		require.NoError(t, err)
		require.Len(t, list, 2)
		assert.Equal(t, int64(3), list[0].ApplyOperationID)
		assert.Equal(t, "primary", list[0].Deployment)
		assert.Equal(t, "lock timeout", list[0].LastError, "the second first release changed nothing")
		assert.Equal(t, []storage.ReleaseConstraint{helper}, list[0].Remaining)
		assert.Equal(t, 1, list[0].Attempts)
		assert.Equal(t, storage.ArtifactReleasePending, list[0].Status)
		assert.Nil(t, list[0].CompletedAt)
		assert.Equal(t, int64(4), list[1].ApplyOperationID)
		assert.Equal(t, "replica-set-2", list[1].Deployment)

		claimed, err := releases.ClaimNext(ctx, time.Minute)
		require.NoError(t, err)
		require.NotNil(t, claimed)
		assert.Equal(t, int64(3), claimed.ApplyOperationID, "the sibling is not due for an hour")
		assert.NotEmpty(t, claimed.ClaimToken)
	})

	// ClaimNext hands out each due release once, the longest due first, and
	// holds it out of the next claim. A retry's outcome moves the next
	// attempt and ends the claim.
	t.Run("ClaimNextHoldsWhatItClaims", func(t *testing.T) {
		ctx := t.Context()
		releases := h.NewStorage(t).ArtifactReleases()
		for _, applyID := range []int64{7, 5, 6} {
			_, err := releases.RecordPending(ctx, pending(applyID, 0), 0)
			require.NoError(t, err)
		}

		var claimed []*storage.ArtifactRelease
		for range 3 {
			release, err := releases.ClaimNext(ctx, time.Hour)
			require.NoError(t, err)
			require.NotNil(t, release)
			claimed = append(claimed, release)
		}
		assert.ElementsMatch(t, []int64{5, 6, 7}, []int64{claimed[0].ApplyID, claimed[1].ApplyID, claimed[2].ApplyID})
		none, err := releases.ClaimNext(ctx, time.Hour)
		require.NoError(t, err)
		assert.Nil(t, none, "every release is held by a claim")

		left := []storage.ReleaseConstraint{helper}
		changed, err := releases.RecordRetry(ctx, claimed[0], left, "lock timeout again", 0)
		require.NoError(t, err)
		assert.True(t, changed)
		again, err := releases.ClaimNext(ctx, time.Hour)
		require.NoError(t, err)
		require.NotNil(t, again, "a retry's outcome sets when it is next due")
		assert.Equal(t, claimed[0].ApplyID, again.ApplyID)
		assert.Equal(t, 2, again.Attempts)
		assert.Equal(t, "lock timeout again", again.LastError)
		assert.NotEqual(t, claimed[0].ClaimToken, again.ClaimToken)

		_, err = releases.ClaimNext(ctx, 0)
		require.Error(t, err)
	})

	// A retry whose claim was replaced, because its hold passed and another
	// instance claimed the release, records nothing: it can neither reopen
	// nor settle a release the newer claim owns.
	t.Run("AStaleClaimWritesNothing", func(t *testing.T) {
		ctx := t.Context()
		releases := h.NewStorage(t).ArtifactReleases()
		_, err := releases.RecordPending(ctx, pending(21, 0), 0)
		require.NoError(t, err)

		stale, err := releases.ClaimNext(ctx, time.Microsecond)
		require.NoError(t, err)
		require.NotNil(t, stale)
		var current *storage.ArtifactRelease
		require.Eventually(t, func() bool {
			current, err = releases.ClaimNext(ctx, time.Hour)
			require.NoError(t, err)
			return current != nil
		}, 10*time.Second, 10*time.Millisecond, "the stale claim's hold passes")

		changed, err := releases.Settle(ctx, current, storage.ArtifactReleaseCompleted, "")
		require.NoError(t, err)
		assert.True(t, changed)
		changed, err = releases.RecordRetry(ctx, stale, []storage.ReleaseConstraint{helper}, "lock timeout", 0)
		require.NoError(t, err)
		assert.False(t, changed, "the stale claim cannot reopen the completed release")
		changed, err = releases.Settle(ctx, stale, storage.ArtifactReleaseAbandoned, "stale")
		require.NoError(t, err)
		assert.False(t, changed)

		list, err := releases.ListByApply(ctx, 21)
		require.NoError(t, err)
		require.Len(t, list, 1)
		assert.Equal(t, storage.ArtifactReleaseCompleted, list[0].Status)

		require.Error(t, func() error {
			_, err := releases.Settle(ctx, pending(21, 0), storage.ArtifactReleaseCompleted, "")
			return err
		}(), "only a claimed release can be settled")
	})

	// A completed release clears what it left and leaves the due list; an
	// abandoned one keeps naming the constraints for the operator.
	t.Run("SettleEndsAPendingRelease", func(t *testing.T) {
		ctx := t.Context()
		releases := h.NewStorage(t).ArtifactReleases()
		for _, applyID := range []int64{11, 12} {
			_, err := releases.RecordPending(ctx, pending(applyID, 0), 0)
			require.NoError(t, err)
		}
		first, err := releases.ClaimNext(ctx, time.Hour)
		require.NoError(t, err)
		require.NotNil(t, first)
		second, err := releases.ClaimNext(ctx, time.Hour)
		require.NoError(t, err)
		require.NotNil(t, second)
		completedID, abandonedID := first.ApplyID, second.ApplyID

		changed, err := releases.Settle(ctx, first, storage.ArtifactReleaseCompleted, "")
		require.NoError(t, err)
		assert.True(t, changed)
		changed, err = releases.Settle(ctx, second, storage.ArtifactReleaseAbandoned, "apply_later planned against the target")
		require.NoError(t, err)
		assert.True(t, changed)
		changed, err = releases.Settle(ctx, second, storage.ArtifactReleaseCompleted, "")
		require.NoError(t, err)
		assert.False(t, changed, "an abandoned release stays abandoned")
		_, err = releases.Settle(ctx, first, storage.ArtifactReleasePending, "")
		require.Error(t, err, "pending is not a settled status")

		none, err := releases.ClaimNext(ctx, time.Minute)
		require.NoError(t, err)
		assert.Nil(t, none)

		completed, err := releases.ListByApply(ctx, completedID)
		require.NoError(t, err)
		require.Len(t, completed, 1)
		assert.Equal(t, storage.ArtifactReleaseCompleted, completed[0].Status)
		assert.Empty(t, completed[0].Remaining)
		assert.NotNil(t, completed[0].CompletedAt)
		assert.Empty(t, completed[0].ClaimToken)

		abandoned, err := releases.ListByApply(ctx, abandonedID)
		require.NoError(t, err)
		require.Len(t, abandoned, 1)
		assert.Equal(t, storage.ArtifactReleaseAbandoned, abandoned[0].Status)
		assert.Equal(t, []storage.ReleaseConstraint{helper}, abandoned[0].Remaining)
		assert.Equal(t, "apply_later planned against the target", abandoned[0].LastError)
	})

	t.Run("ListByApplyWithoutReleasesIsEmpty", func(t *testing.T) {
		list, err := h.NewStorage(t).ArtifactReleases().ListByApply(t.Context(), 999)
		require.NoError(t, err)
		assert.Empty(t, list)
	})

	t.Run("RecordPendingRequiresApplyAndOutcome", func(t *testing.T) {
		releases := h.NewStorage(t).ArtifactReleases()
		_, err := releases.RecordPending(t.Context(), &storage.ArtifactRelease{Outcome: "cancelled"}, 0)
		require.Error(t, err)
		_, err = releases.RecordPending(t.Context(), &storage.ArtifactRelease{ApplyID: 1}, 0)
		require.Error(t, err)
		_, err = releases.RecordPending(t.Context(), &storage.ArtifactRelease{ApplyID: 1, Outcome: "cancelled"}, -time.Second)
		require.Error(t, err)
	})
}
