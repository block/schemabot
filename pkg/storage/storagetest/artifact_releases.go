package storagetest

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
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
		assert.Equal(t, "cancelled", again.Outcome, "a retry keeps any outcome other than expired")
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
		found := helper
		found.Name = "orders_total_check"
		second.Remaining = append(second.Remaining, found)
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
		assert.Equal(t, []storage.ReleaseConstraint{helper, found}, abandoned[0].Remaining,
			"an abandoned release keeps what it left, with what its last release found")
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

	t.Run("Owed", func(t *testing.T) { TestOwedArtifactReleases(t, h) })
}

// TestOwedArtifactReleases runs the parity suite for the artifact releases an
// expiry owes, which the expiry's transaction records and ClaimOwed claims.
func TestOwedArtifactReleases(t *testing.T, h Harness) {
	t.Run("ExpiryRecordsTheReleaseItOwes", func(t *testing.T) { testExpiryRecordsTheReleaseItOwes(t, h) })
	t.Run("ExpiryKeepsARecordedRelease", func(t *testing.T) { testExpiryKeepsARecordedRelease(t, h) })
	t.Run("ClaimOwedClaimsOnlyAnUninspectedRow", func(t *testing.T) { testClaimOwedClaimsOnlyAnUninspectedRow(t, h) })
}

// owedReleaseHelper is the constraint a failed release leaves behind in the
// owed-release tests.
func owedReleaseHelper() storage.ReleaseConstraint {
	return storage.ReleaseConstraint{
		Table:      "public.orders",
		Name:       "orders_note_not_null",
		Definition: "CHECK ((note IS NOT NULL)) NOT VALID",
		Effect:     "rejects writes that break CHECK (note IS NOT NULL)",
		Removal:    `ALTER TABLE "public"."orders" DROP CONSTRAINT "orders_note_not_null"`,
	}
}

// testExpiryRecordsTheReleaseItOwes checks that the expiry that settles an
// apply failed records, in the same transaction, the release its failed task
// owes: one pending row for the apply, due after the grace, naming no
// constraint because nothing has looked at the target. An apply whose tasks
// never started owes nothing.
func testExpiryRecordsTheReleaseItOwes(t *testing.T, h Harness) {
	ctx := t.Context()
	store := h.NewStorage(t)
	lock := CreateLock(t, store, "owed_release_db", storage.DatabaseTypeMySQL)
	owing := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_owed_release", 9601, state.Apply.FailedRetryable, "staging", "primary")
	idleLock := CreateLock(t, store, "owed_nothing_db", storage.DatabaseTypeMySQL)
	idle := CreateApplyWithStateEnvDeployment(t, store, idleLock, "apply_owed_nothing", 9602, state.Apply.FailedRetryable, "staging", "primary")
	now := time.Now().UTC().Truncate(time.Second)
	failing := newTask(owing, "task_owed_failing", "users", now)
	failing.State = state.Task.FailedRetryable
	for _, task := range []*storage.Task{failing, newTask(owing, "task_owed_pending", "orders", now), newTask(idle, "task_owed_idle", "users", now)} {
		_, err := store.Tasks().Create(ctx, task)
		require.NoError(t, err)
	}
	exhaustRetryBudget(t, store, owing)
	exhaustRetryBudget(t, store, idle)

	expired, err := store.Applies().ExpireRetryable(ctx, endedOperationStopTypes, 10)
	require.NoError(t, err)
	require.Len(t, expired, 2)

	owed, err := store.ArtifactReleases().ListByApply(ctx, owing.ID)
	require.NoError(t, err)
	require.Len(t, owed, 1)
	assert.Zero(t, owed[0].ApplyOperationID)
	assert.Equal(t, "primary", owed[0].Deployment)
	assert.Equal(t, storage.ArtifactReleaseOutcomeExpired, owed[0].Outcome)
	assert.Equal(t, storage.ArtifactReleasePending, owed[0].Status)
	assert.Zero(t, owed[0].Attempts)
	assert.Empty(t, owed[0].Remaining)
	assert.True(t, owed[0].AwaitsFirstInspection())
	assert.True(t, owed[0].NextAttemptAt.After(time.Now().Add(storage.ExpiredReleaseGrace-time.Minute)), "the retry pass leaves the row for its grace")
	due, err := store.ArtifactReleases().ClaimNext(ctx, time.Minute)
	require.NoError(t, err)
	assert.Nil(t, due, "the owed row is not due before its grace passes")

	idleRows, err := store.ArtifactReleases().ListByApply(ctx, idle.ID)
	require.NoError(t, err)
	assert.Empty(t, idleRows, "the expiry cancels a task that never started, so the apply failed nothing and owes nothing")
}

// testExpiryKeepsARecordedRelease checks that a release another path already
// recorded for the operation is kept, and the expiry still settles the apply.
func testExpiryKeepsARecordedRelease(t *testing.T, h Harness) {
	helper := owedReleaseHelper()
	ctx := t.Context()
	store := h.NewStorage(t)
	lock := CreateLock(t, store, "owed_kept_db", storage.DatabaseTypeMySQL)
	apply := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_owed_kept", 9603, state.Apply.FailedRetryable, "staging", "primary")
	failing := newTask(apply, "task_owed_kept", "users", time.Now().UTC().Truncate(time.Second))
	failing.State = state.Task.FailedRetryable
	_, err := store.Tasks().Create(ctx, failing)
	require.NoError(t, err)
	recorded, err := store.ArtifactReleases().RecordPending(ctx, &storage.ArtifactRelease{
		ApplyID: apply.ID, Deployment: "primary", Outcome: "cancelled",
		Remaining: []storage.ReleaseConstraint{helper}, LastError: "lock timeout",
	}, 0)
	require.NoError(t, err)
	require.True(t, recorded)
	exhaustRetryBudget(t, store, apply)

	expired, err := store.Applies().ExpireRetryable(ctx, endedOperationStopTypes, 10)
	require.NoError(t, err)
	require.Len(t, expired, 1)

	list, err := store.ArtifactReleases().ListByApply(ctx, apply.ID)
	require.NoError(t, err)
	require.Len(t, list, 1)
	assert.Equal(t, "cancelled", list[0].Outcome, "the release already recorded is the one that stays")
	assert.Equal(t, []storage.ReleaseConstraint{helper}, list[0].Remaining)
}

// testClaimOwedClaimsOnlyAnUninspectedRow checks that ClaimOwed claims the row
// an expiry owes at once, ignoring its grace, and only while nothing has
// looked at the target: a held claim, a row that was retried, and an
// operation with no row all claim nothing.
func testClaimOwedClaimsOnlyAnUninspectedRow(t *testing.T, h Harness) {
	helper := owedReleaseHelper()
	ctx := t.Context()
	store := h.NewStorage(t)
	releases := store.ArtifactReleases()
	lock := CreateLock(t, store, "claim_owed_db", storage.DatabaseTypeMySQL)
	apply := CreateApplyWithStateEnvDeployment(t, store, lock, "apply_claim_owed", 9604, state.Apply.FailedRetryable, "staging", "primary")
	failing := newTask(apply, "task_claim_owed", "users", time.Now().UTC().Truncate(time.Second))
	failing.State = state.Task.FailedRetryable
	_, err := store.Tasks().Create(ctx, failing)
	require.NoError(t, err)
	exhaustRetryBudget(t, store, apply)
	expired, err := store.Applies().ExpireRetryable(ctx, endedOperationStopTypes, 10)
	require.NoError(t, err)
	require.Len(t, expired, 1)

	none, err := releases.ClaimOwed(ctx, apply.ID, 3, time.Hour)
	require.NoError(t, err)
	assert.Nil(t, none, "another operation has no owed row")
	claimed, err := releases.ClaimOwed(ctx, apply.ID, 0, time.Hour)
	require.NoError(t, err)
	require.NotNil(t, claimed, "the grace does not hold back the process that expired the apply")
	assert.NotEmpty(t, claimed.ClaimToken)
	assert.Equal(t, "primary", claimed.Deployment)
	held, err := releases.ClaimOwed(ctx, apply.ID, 0, time.Hour)
	require.NoError(t, err)
	assert.Nil(t, held, "a claim that is still held is not taken twice")

	changed, err := releases.RecordRetry(ctx, claimed, []storage.ReleaseConstraint{helper}, "lock timeout", 0)
	require.NoError(t, err)
	require.True(t, changed)
	retried, err := releases.ListByApply(ctx, apply.ID)
	require.NoError(t, err)
	require.Len(t, retried, 1)
	assert.Equal(t, storage.ArtifactReleaseOutcomeFailed, retried[0].Outcome,
		"once inspected, the row is the failed apply's release, which every instance retries")
	assert.False(t, retried[0].AwaitsFirstInspection())
	inspected, err := releases.ClaimOwed(ctx, apply.ID, 0, time.Hour)
	require.NoError(t, err)
	assert.Nil(t, inspected, "a release that was looked at once is an ordinary retry, which the retry pass owns")
	_, err = releases.ClaimOwed(ctx, apply.ID, 0, 0)
	require.Error(t, err)
}

// exhaustRetryBudget spends the apply's recovery attempts through the storage
// interface, so the expiry finds its retry budget spent, and leaves it
// failed_retryable with no lease.
func exhaustRetryBudget(t *testing.T, store storage.Storage, apply *storage.Apply) {
	t.Helper()
	ctx := t.Context()
	for range storage.MaxRecoveryAttempts {
		claimed, err := store.Applies().ClaimApplyByID(ctx, apply.ID, "test-driver")
		require.NoError(t, err)
		require.NotNil(t, claimed)
		lease := storage.ApplyLease{ApplyID: claimed.ID, Owner: claimed.LeaseOwner, Token: claimed.LeaseToken}
		claimed.State = state.Apply.FailedRetryable
		require.NoError(t, store.Applies().Update(storage.WithApplyLease(ctx, lease), claimed))
		released, err := store.Applies().ReleaseClaim(ctx, lease)
		require.NoError(t, err)
		require.True(t, released)
	}
}
