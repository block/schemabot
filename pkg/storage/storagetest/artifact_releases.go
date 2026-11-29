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
		Table:   "public.orders",
		Name:    "orders_note_not_null",
		Effect:  "rejects writes that break CHECK (note IS NOT NULL)",
		Removal: `ALTER TABLE "public"."orders" DROP CONSTRAINT "orders_note_not_null"`,
	}

	// A release that left a constraint is due at once with no delay and
	// carries what it left. A second attempt counts and replaces it, and its
	// delay takes it out of the due list until then.
	t.Run("RecordPendingCountsAttemptsAndDelaysTheNext", func(t *testing.T) {
		ctx := t.Context()
		releases := h.NewStorage(t).ArtifactReleases()

		require.NoError(t, releases.RecordPending(ctx, &storage.ArtifactRelease{
			ApplyID: 41, Outcome: "cancelled", Remaining: []storage.ReleaseConstraint{helper}, LastError: "lock timeout",
		}, 0))

		due, err := releases.ClaimDue(ctx, 10, time.Minute)
		require.NoError(t, err)
		require.Len(t, due, 1)
		assert.Equal(t, int64(41), due[0].ApplyID)
		assert.Equal(t, "cancelled", due[0].Outcome)
		assert.Equal(t, storage.ArtifactReleasePending, due[0].Status)
		assert.Equal(t, []storage.ReleaseConstraint{helper}, due[0].Remaining)
		assert.Equal(t, 1, due[0].Attempts)
		assert.Equal(t, "lock timeout", due[0].LastError)
		assert.Nil(t, due[0].CompletedAt)

		require.NoError(t, releases.RecordPending(ctx, &storage.ArtifactRelease{
			ApplyID: 41, Outcome: "cancelled", Remaining: []storage.ReleaseConstraint{helper}, LastError: "lock timeout again",
		}, time.Hour))

		due, err = releases.ClaimDue(ctx, 10, time.Minute)
		require.NoError(t, err)
		assert.Empty(t, due, "the next attempt is an hour away")

		release, err := releases.Get(ctx, 41)
		require.NoError(t, err)
		require.NotNil(t, release)
		assert.Equal(t, 2, release.Attempts)
		assert.Equal(t, "lock timeout again", release.LastError)
		assert.True(t, release.NextAttemptAt.After(release.UpdatedAt), "the next attempt is after the last one")
	})

	// ClaimDue returns up to its limit, and holds what it returned out of
	// the next claim, so a release is retried by one caller at a time. A
	// retry that records its next attempt makes it due on that schedule
	// instead.
	t.Run("ClaimDueHoldsWhatItClaims", func(t *testing.T) {
		ctx := t.Context()
		releases := h.NewStorage(t).ArtifactReleases()
		for _, applyID := range []int64{7, 5, 6} {
			require.NoError(t, releases.RecordPending(ctx, &storage.ArtifactRelease{
				ApplyID: applyID, Outcome: "cancelled", Remaining: []storage.ReleaseConstraint{helper},
			}, 0))
		}

		first, err := releases.ClaimDue(ctx, 2, time.Hour)
		require.NoError(t, err)
		require.Len(t, first, 2)
		second, err := releases.ClaimDue(ctx, 2, time.Hour)
		require.NoError(t, err)
		require.Len(t, second, 1, "the next claim gets only the release the first left")
		claimed := []int64{first[0].ApplyID, first[1].ApplyID, second[0].ApplyID}
		assert.ElementsMatch(t, []int64{5, 6, 7}, claimed)
		third, err := releases.ClaimDue(ctx, 2, time.Hour)
		require.NoError(t, err)
		assert.Empty(t, third, "every release is held by a claim")

		require.NoError(t, releases.RecordPending(ctx, &storage.ArtifactRelease{
			ApplyID: second[0].ApplyID, Outcome: "cancelled", Remaining: []storage.ReleaseConstraint{helper},
		}, 0))
		again, err := releases.ClaimDue(ctx, 2, time.Hour)
		require.NoError(t, err)
		require.Len(t, again, 1, "a retry that records its next attempt sets when it is due")
		assert.Equal(t, second[0].ApplyID, again[0].ApplyID)

		_, err = releases.ClaimDue(ctx, 0, time.Hour)
		require.Error(t, err)
		_, err = releases.ClaimDue(ctx, 2, 0)
		require.Error(t, err)
	})

	// A completed release clears what it left and leaves the due list; an
	// abandoned one keeps naming the constraints for the operator. Settling
	// a row that is no longer pending changes nothing.
	t.Run("SettleEndsAPendingRelease", func(t *testing.T) {
		ctx := t.Context()
		releases := h.NewStorage(t).ArtifactReleases()
		for _, applyID := range []int64{11, 12} {
			require.NoError(t, releases.RecordPending(ctx, &storage.ArtifactRelease{
				ApplyID: applyID, Outcome: "cancelled", Remaining: []storage.ReleaseConstraint{helper},
			}, 0))
		}

		changed, err := releases.Settle(ctx, 11, storage.ArtifactReleaseCompleted, "")
		require.NoError(t, err)
		assert.True(t, changed)
		changed, err = releases.Settle(ctx, 12, storage.ArtifactReleaseAbandoned, "apply_later planned against the target")
		require.NoError(t, err)
		assert.True(t, changed)
		changed, err = releases.Settle(ctx, 12, storage.ArtifactReleaseCompleted, "")
		require.NoError(t, err)
		assert.False(t, changed, "an abandoned release stays abandoned")

		due, err := releases.ClaimDue(ctx, 10, time.Minute)
		require.NoError(t, err)
		assert.Empty(t, due)

		completed, err := releases.Get(ctx, 11)
		require.NoError(t, err)
		assert.Equal(t, storage.ArtifactReleaseCompleted, completed.Status)
		assert.Empty(t, completed.Remaining)
		assert.NotNil(t, completed.CompletedAt)

		abandoned, err := releases.Get(ctx, 12)
		require.NoError(t, err)
		assert.Equal(t, storage.ArtifactReleaseAbandoned, abandoned.Status)
		assert.Equal(t, []storage.ReleaseConstraint{helper}, abandoned.Remaining)
		assert.Equal(t, "apply_later planned against the target", abandoned.LastError)

		_, err = releases.Settle(ctx, 11, storage.ArtifactReleasePending, "")
		require.Error(t, err, "pending is not a settled status")
	})

	t.Run("GetMissingIsNil", func(t *testing.T) {
		release, err := h.NewStorage(t).ArtifactReleases().Get(t.Context(), 999)
		require.NoError(t, err)
		assert.Nil(t, release)
	})

	t.Run("RecordPendingRequiresApplyAndOutcome", func(t *testing.T) {
		releases := h.NewStorage(t).ArtifactReleases()
		require.Error(t, releases.RecordPending(t.Context(), &storage.ArtifactRelease{Outcome: "cancelled"}, 0))
		require.Error(t, releases.RecordPending(t.Context(), &storage.ArtifactRelease{ApplyID: 1}, 0))
		require.Error(t, releases.RecordPending(t.Context(), &storage.ArtifactRelease{ApplyID: 1, Outcome: "cancelled"}, -time.Second))
	})
}
