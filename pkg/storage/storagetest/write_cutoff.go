package storagetest

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// TestWriteCutoff runs the behavioral parity suite for storage.WriteCutoff:
// lock and check rows written before the call stamp updated_at before the
// cutoff, and rows written or rewritten after it returns stamp updated_at at
// or after it, however soon after the call they are written.
func TestWriteCutoff(t *testing.T, h Harness) {
	planCheck := func(database string, checkRunID int64) *storage.Check {
		return &storage.Check{
			Repository: "org/repo", PullRequest: 123, HeadSHA: "abc123",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: database,
			CheckRunID: checkRunID, HasChanges: true, Status: "completed", Conclusion: "action_required",
		}
	}

	t.Run("SplitsWritesBeforeAndAfterTheCall", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		require.NoError(t, store.Checks().Upsert(ctx, planCheck("before_db", 1)))
		require.NoError(t, store.Checks().Upsert(ctx, planCheck("rewritten_db", 2)))
		CreateLockWithPR(t, store, "before_db", storage.DatabaseTypeMySQL, "org/repo", 123)
		CreateLockWithPR(t, store, "repinned_db", storage.DatabaseTypeMySQL, "org/repo", 123)

		cutoff, err := store.WriteCutoff(ctx)
		require.NoError(t, err)

		require.NoError(t, store.Checks().Upsert(ctx, planCheck("after_db", 3)))
		require.NoError(t, store.Checks().Upsert(ctx, planCheck("rewritten_db", 4)))
		CreateLockWithPR(t, store, "after_db", storage.DatabaseTypeMySQL, "org/repo", 123)
		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName: "repinned_db", DatabaseType: storage.DatabaseTypeMySQL,
			Repository: "org/repo", PullRequest: 123, Owner: "testuser", PendingPlanID: "plan-after-cutoff",
		}))

		checks, err := store.Checks().GetByPR(ctx, "org/repo", 123)
		require.NoError(t, err)
		require.Len(t, checks, 3)
		for _, check := range checks {
			if check.DatabaseName == "before_db" {
				assert.True(t, check.UpdatedAt.Before(cutoff), "check %s written before the cutoff: updated_at %s, cutoff %s", check.DatabaseName, check.UpdatedAt, cutoff)
				continue
			}
			assert.False(t, check.UpdatedAt.Before(cutoff), "check %s written after the cutoff: updated_at %s, cutoff %s", check.DatabaseName, check.UpdatedAt, cutoff)
		}

		locks, err := store.Locks().GetByPR(ctx, "org/repo", 123)
		require.NoError(t, err)
		require.Len(t, locks, 3)
		for _, lock := range locks {
			if lock.DatabaseName == "before_db" {
				assert.True(t, lock.UpdatedAt.Before(cutoff), "lock %s written before the cutoff: updated_at %s, cutoff %s", lock.DatabaseName, lock.UpdatedAt, cutoff)
				continue
			}
			assert.False(t, lock.UpdatedAt.Before(cutoff), "lock %s written after the cutoff: updated_at %s, cutoff %s", lock.DatabaseName, lock.UpdatedAt, cutoff)
		}
	})

	t.Run("DBError", func(t *testing.T) {
		_, err := h.NewUnreachableStorage(t).WriteCutoff(t.Context())
		require.Error(t, err)
	})
}
