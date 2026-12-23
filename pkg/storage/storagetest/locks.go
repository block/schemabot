package storagetest

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// TestLocks runs the behavioral parity suite for storage.LockStore.
//
// Timestamp-advance assertions (Update bumping updated_at, Acquire refresh
// bumping updated_at) are intentionally absent: proving a timestamp moved
// requires backdating the stored row via SQL, which is dialect-specific and
// lives in each implementation's own integration tests.
func TestLocks(t *testing.T, h Harness) {
	t.Run("CanonicalIdentityKey", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := &storage.Lock{
			DatabaseName:  "Orders_DB",
			DatabaseType:  "MySQL",
			Repository:    "Org/Repo",
			PullRequest:   42,
			Owner:         "Org/Repo#42",
			PendingPlanID: "plan-1",
		}
		require.NoError(t, store.Locks().Acquire(ctx, lock))

		stored, err := store.Locks().Get(ctx, "ORDERS_DB", "MYSQL")
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "orders_db", stored.DatabaseName)
		assert.Equal(t, "mysql", stored.DatabaseType)
		assert.Equal(t, "org/repo", stored.Repository)
		assert.Equal(t, "Org/Repo#42", stored.Owner)

		locks, err := store.Locks().GetByPR(ctx, "ORG/REPO", 42)
		require.NoError(t, err)
		require.Len(t, locks, 1)

		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName: "orders_db", DatabaseType: "mysql",
			Repository: "org/repo", PullRequest: 42,
			Owner: "Org/Repo#42",
		}))
		require.ErrorIs(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName: "ORDERS_DB", DatabaseType: "MYSQL",
			Repository: "ORG/REPO", PullRequest: 42,
			Owner: "org/repo#42",
		}), storage.ErrLockHeld)
		require.ErrorIs(t, store.Locks().Release(ctx, "ORDERS_DB", "MYSQL", "org/repo#42"), storage.ErrLockNotOwned)
		require.ErrorIs(t, store.Locks().Update(ctx, &storage.Lock{
			DatabaseName: "ORDERS_DB", DatabaseType: "MYSQL",
			Owner: "org/repo#42",
		}), storage.ErrLockNotOwned)

		released, err := store.Locks().ReleaseIfPendingPlanID(ctx, "ORDERS_DB", "MYSQL", "org/repo#42", "plan-1")
		require.NoError(t, err)
		assert.False(t, released)

		released, err = store.Locks().ReleaseIfPendingPlanID(ctx, "ORDERS_DB", "MYSQL", "Org/Repo#42", "plan-1")
		require.NoError(t, err)
		assert.True(t, released)
	})

	t.Run("Acquire", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := &storage.Lock{
			DatabaseName: "acquire_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Repository:   "org/repo",
			PullRequest:  123,
			Owner:        "owner-a",
		}
		require.NoError(t, store.Locks().Acquire(ctx, lock))

		// Same-owner re-acquire is idempotent: staging and production
		// apply-confirms for the same PR share the lock key and both succeed.
		require.NoError(t, store.Locks().Acquire(ctx, lock))

		// A different owner must be rejected while the lock is held — even
		// from another repository, since the lock key is (database, type)
		// and nothing else.
		other := &storage.Lock{
			DatabaseName: "acquire_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Repository:   "org/other-repo",
			PullRequest:  456,
			Owner:        "owner-b",
		}
		require.ErrorIs(t, store.Locks().Acquire(ctx, other), storage.ErrLockHeld)

		// The stored row still belongs to the original owner.
		stored, err := store.Locks().Get(ctx, "acquire_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "owner-a", stored.Owner)
		assert.Equal(t, 123, stored.PullRequest)
	})

	t.Run("Acquire_SameOwnerRefreshesPendingPlanID", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := &storage.Lock{
			DatabaseName:  "refresh_db",
			DatabaseType:  storage.DatabaseTypeMySQL,
			Repository:    "org/repo",
			PullRequest:   123,
			Owner:         "owner-a",
			PendingPlanID: "plan-1",
		}
		require.NoError(t, store.Locks().Acquire(ctx, lock))

		// A re-acquire carrying a new pending plan overwrites the stored one:
		// the latest apply or rollback attempt's confirmation plan must be the
		// one the corresponding confirm command loads.
		refresh := &storage.Lock{
			DatabaseName:  "refresh_db",
			DatabaseType:  storage.DatabaseTypeMySQL,
			Repository:    "org/repo",
			PullRequest:   123,
			Owner:         "owner-a",
			PendingPlanID: "plan-2",
		}
		require.NoError(t, store.Locks().Acquire(ctx, refresh))

		stored, err := store.Locks().Get(ctx, "refresh_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "plan-2", stored.PendingPlanID)

		// A re-acquire with an empty pending plan (CLI path) leaves the stored
		// value intact.
		empty := &storage.Lock{
			DatabaseName: "refresh_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Repository:   "org/repo",
			PullRequest:  123,
			Owner:        "owner-a",
		}
		require.NoError(t, store.Locks().Acquire(ctx, empty))

		stored, err = store.Locks().Get(ctx, "refresh_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "plan-2", stored.PendingPlanID)

		// A re-acquire whose pending plan already matches the stored value
		// succeeds as a read-side no-op: the store sees the match and skips
		// the write. (The write-side race — a concurrent same-owner caller
		// storing the same plan between this caller's read and its write —
		// depends on the dialect's rows-affected semantics and lives in each
		// implementation's own integration tests.)
		require.NoError(t, store.Locks().Acquire(ctx, refresh))

		stored, err = store.Locks().Get(ctx, "refresh_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "plan-2", stored.PendingPlanID)
		assert.Equal(t, "owner-a", stored.Owner)
	})

	// The disclosure record says what the comment behind the pending
	// confirmation told the operator about an unfinished copy on the target,
	// so it is only ever true of the plan it was stored with. It therefore
	// moves with the plan on every refresh — including back to false when the
	// newer comment discloses nothing — and stays put when a caller supplies
	// no plan at all.
	t.Run("Acquire_DisclosureTravelsWithPendingPlan", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		disclosedCopies := []storage.DisclosedCopy{
			{Namespace: "app", Tables: []string{"events"}, Statement: "ALTER TABLE `events` ADD INDEX `idx_actor_id` (`actor_id`)"},
			{Target: "eu", Namespace: "app", Tables: []string{"events", "orders"}},
		}

		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName:    "disclosure_db",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Repository:      "org/repo",
			PullRequest:     123,
			Owner:           "owner-a",
			PendingPlanID:   "plan-1",
			DisclosedCopies: disclosedCopies,
		}))

		stored, err := store.Locks().Get(ctx, "disclosure_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "plan-1", stored.PendingPlanID)
		assert.Equal(t, disclosedCopies, stored.DisclosedCopies,
			"the copies the comment named, each on its target, are the consent")
		assert.True(t, stored.DisclosedCopyDiscard, "a build that reads only the flag still sees the primary target's copy")

		// The same plan posted again with only another target's copy disclosed:
		// the record follows the new disclosure though the plan is unchanged,
		// and the flag drops, since a build that reads only the flag reads it as
		// consent to discard the primary target's copies.
		memberOnly := []storage.DisclosedCopy{{Target: "eu/payments-002", Namespace: "app", Tables: []string{"events"}}}
		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName:    "disclosure_db",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Repository:      "org/repo",
			PullRequest:     123,
			Owner:           "owner-a",
			PendingPlanID:   "plan-1",
			DisclosedCopies: memberOnly,
		}))

		stored, err = store.Locks().Get(ctx, "disclosure_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "plan-1", stored.PendingPlanID)
		assert.Equal(t, memberOnly, stored.DisclosedCopies, "the same plan re-posted carries the disclosure it was posted with")
		assert.False(t, stored.DisclosedCopyDiscard, "another target's copy is never consent for the primary target's")

		// A later apply re-plans against a target whose copy is gone and posts
		// a comment that discloses nothing. The record must follow that
		// comment, or the gate stays disarmed against a disclosure the
		// operator was never shown.
		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName:  "disclosure_db",
			DatabaseType:  storage.DatabaseTypeMySQL,
			Repository:    "org/repo",
			PullRequest:   123,
			Owner:         "owner-a",
			PendingPlanID: "plan-2",
		}))

		stored, err = store.Locks().Get(ctx, "disclosure_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "plan-2", stored.PendingPlanID)
		assert.Empty(t, stored.DisclosedCopies,
			"the disclosure must describe the plan apply-confirm loads, not an older one")
		assert.False(t, stored.DisclosedCopyDiscard)

		// A re-acquire with no plan (rollback, CLI) changes neither.
		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName:    "disclosure_db",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Repository:      "org/repo",
			PullRequest:     123,
			Owner:           "owner-a",
			DisclosedCopies: disclosedCopies,
		}))

		stored, err = store.Locks().Get(ctx, "disclosure_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "plan-2", stored.PendingPlanID)
		assert.Empty(t, stored.DisclosedCopies)
		assert.False(t, stored.DisclosedCopyDiscard)
	})

	// The acquirer is who a lock row belongs to for authorization, so it is
	// read back by every lock read, and it is a property of the row: nothing
	// short of releasing the lock and acquiring a new one changes it, which is
	// what lets a reader pin the acquirer it checked by the lock's ID.
	t.Run("Acquire_RecordsAcquirer", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		created := &storage.Lock{
			DatabaseName: "acquirer_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Repository:   "org/repo",
			Owner:        "cli:bob@laptop",
			Acquirer: &storage.LockAcquirer{
				Subject:        "bob@example.com",
				OperatorGroups: []string{"orders-oncall", "orders-operators"},
			},
		}
		require.NoError(t, store.Locks().Acquire(ctx, created))
		want := &storage.LockAcquirer{
			Subject:        "bob@example.com",
			OperatorGroups: []string{"orders-oncall", "orders-operators"},
		}

		stored, err := store.Locks().Get(ctx, "acquirer_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, want, stored.Acquirer)
		assert.Equal(t, stored.ID, created.ID, "the acquire that creates the row reports the row's ID")

		listed, err := store.Locks().List(ctx)
		require.NoError(t, err)
		require.Len(t, listed, 1)
		assert.Equal(t, want, listed[0].Acquirer)

		byPR, err := store.Locks().GetByPR(ctx, "org/repo", 0)
		require.NoError(t, err)
		require.Len(t, byPR, 1)
		assert.Equal(t, want, byPR[0].Acquirer)

		// A same-owner re-acquire by somebody else, carrying a new pending
		// plan, refreshes the plan and leaves the acquirer as recorded. It
		// creates no row, so it reports no ID.
		reacquire := &storage.Lock{
			DatabaseName:  "acquirer_db",
			DatabaseType:  storage.DatabaseTypeMySQL,
			Repository:    "org/repo",
			Owner:         "cli:bob@laptop",
			PendingPlanID: "plan-2",
			Acquirer:      &storage.LockAcquirer{Subject: "mallory@example.com", OperatorGroups: []string{"other-team"}},
		}
		require.NoError(t, store.Locks().Acquire(ctx, reacquire))
		assert.Zero(t, reacquire.ID, "a re-acquire of a held lock creates no row and reports no ID")
		refreshed, err := store.Locks().Get(ctx, "acquirer_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, refreshed)
		assert.Equal(t, "plan-2", refreshed.PendingPlanID)
		assert.Equal(t, stored.ID, refreshed.ID)
		assert.Equal(t, want, refreshed.Acquirer, "a re-acquire must not change who the lock row belongs to")

		// Only a new lock row carries a new acquirer, and it is a new ID.
		require.NoError(t, store.Locks().Release(ctx, "acquirer_db", storage.DatabaseTypeMySQL, "cli:bob@laptop"))
		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName: "acquirer_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Repository:   "org/repo",
			Owner:        "cli:carol@desktop",
			Acquirer:     &storage.LockAcquirer{Subject: "carol@example.com", OperatorGroups: []string{"orders-operators"}},
		}))
		reacquired, err := store.Locks().Get(ctx, "acquirer_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, reacquired)
		assert.NotEqual(t, stored.ID, reacquired.ID)
		assert.Equal(t, &storage.LockAcquirer{Subject: "carol@example.com", OperatorGroups: []string{"orders-operators"}},
			reacquired.Acquirer)
	})

	// A verified caller who holds none of the database's operator groups is
	// still a recorded acquirer, and must read back as one: "recorded, shares
	// a grant with no operator" and "never recorded" are different answers.
	t.Run("Acquire_RecordsAcquirerWithoutOperatorGroups", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName: "admin_acquirer_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Repository:   "org/repo",
			Owner:        "cli:alice@laptop",
			Acquirer:     &storage.LockAcquirer{Subject: "alice@example.com"},
		}))

		stored, err := store.Locks().Get(ctx, "admin_acquirer_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		require.NotNil(t, stored.Acquirer)
		assert.Equal(t, "alice@example.com", stored.Acquirer.Subject)
		assert.Empty(t, stored.Acquirer.OperatorGroups)
	})

	// Locks taken without a verified caller behind them (a PR's apply) record
	// no acquirer at all.
	t.Run("Acquire_WithoutAcquirer", func(t *testing.T) {
		store := h.NewStorage(t)

		stored := CreateLock(t, store, "no_acquirer_db", storage.DatabaseTypeMySQL)
		require.NotNil(t, stored)
		assert.Nil(t, stored.Acquirer)
	})

	// An acquirer that names nobody is a caller bug, not an unrecorded
	// acquirer: storing it would be indistinguishable from a real identity
	// with an empty name, so the acquire is refused and nothing is written.
	t.Run("Acquire_RejectsAcquirerWithoutSubject", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		err := store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName: "nameless_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Repository:   "org/repo",
			Owner:        "cli:someone@laptop",
			Acquirer:     &storage.LockAcquirer{OperatorGroups: []string{"orders-operators"}},
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "names no subject")

		stored, err := store.Locks().Get(ctx, "nameless_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.Nil(t, stored)
	})

	t.Run("Release", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		CreateLock(t, store, "release_db", storage.DatabaseTypeMySQL)

		// A non-owner cannot release, and the lock survives the attempt.
		err := store.Locks().Release(ctx, "release_db", storage.DatabaseTypeMySQL, "intruder")
		require.ErrorIs(t, err, storage.ErrLockNotOwned)

		stored, err := store.Locks().Get(ctx, "release_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "testuser", stored.Owner)

		// The owner releases successfully.
		require.NoError(t, store.Locks().Release(ctx, "release_db", storage.DatabaseTypeMySQL, "testuser"))

		// Releasing an already-released lock reports it missing.
		err = store.Locks().Release(ctx, "release_db", storage.DatabaseTypeMySQL, "testuser")
		require.ErrorIs(t, err, storage.ErrLockNotFound)
	})

	t.Run("Release_Isolation", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// The lock key is (database name, database type): releasing one target
		// must not touch locks that share only the name or only the type.
		CreateLock(t, store, "iso_db1", storage.DatabaseTypeVitess)
		CreateLock(t, store, "iso_db2", storage.DatabaseTypeVitess)
		CreateLock(t, store, "iso_db1", storage.DatabaseTypeMySQL)
		CreateLock(t, store, "iso_db3", storage.DatabaseTypeVitess)

		require.NoError(t, store.Locks().Release(ctx, "iso_db1", storage.DatabaseTypeVitess, "testuser"))

		remaining, err := store.Locks().List(ctx)
		require.NoError(t, err)
		require.Len(t, remaining, 3)

		released, err := store.Locks().Get(ctx, "iso_db1", storage.DatabaseTypeVitess)
		require.NoError(t, err)
		assert.Nil(t, released)

		sameName, err := store.Locks().Get(ctx, "iso_db1", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.NotNil(t, sameName)
	})

	// A release pinned to a lock row deletes that row and nothing else: the
	// caller authorized it against what that row records, so a wrong owner,
	// another database's row, or an already-released lock leave the stored
	// state untouched and each report their own cause.
	t.Run("ReleaseByID", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		held := CreateLock(t, store, "pinned_db", storage.DatabaseTypeMySQL)
		other := CreateLock(t, store, "pinned_other_db", storage.DatabaseTypeMySQL)

		err := store.Locks().ReleaseByID(ctx, held.ID, "pinned_db", storage.DatabaseTypeMySQL, "intruder", "")
		require.ErrorIs(t, err, storage.ErrLockNotOwned)
		err = store.Locks().ReleaseByID(ctx, held.ID, "pinned_db", storage.DatabaseTypeMySQL, "TestUser", "")
		require.ErrorIs(t, err, storage.ErrLockNotOwned, "the owner compares byte-exact, as in Release")

		// Another row's ID never releases this database's lock.
		err = store.Locks().ReleaseByID(ctx, other.ID, "pinned_db", storage.DatabaseTypeMySQL, "testuser", "")
		require.ErrorIs(t, err, storage.ErrLockReplaced)

		stored, err := store.Locks().Get(ctx, "pinned_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored, "a refused pinned release must leave the lock held")
		assert.Equal(t, held.ID, stored.ID)
		otherStored, err := store.Locks().Get(ctx, "pinned_other_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, otherStored, "a pinned release must not touch another database's lock")

		require.NoError(t, store.Locks().ReleaseByID(ctx, held.ID, "PINNED_DB", "MYSQL", "testuser", ""))
		stored, err = store.Locks().Get(ctx, "pinned_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.Nil(t, stored)

		err = store.Locks().ReleaseByID(ctx, held.ID, "pinned_db", storage.DatabaseTypeMySQL, "testuser", "")
		require.ErrorIs(t, err, storage.ErrLockNotFound)
	})

	// The lock a caller checked is released, and a different caller acquires
	// the key before the caller's release runs. The release is pinned to the
	// row it checked, so it reports the replacement and the new lock stays
	// held, even when the new holder reuses the same owner string.
	t.Run("ReleaseByID_LockReplacedAfterRead", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName: "replaced_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Owner:        "cli:shared@host",
			Acquirer:     &storage.LockAcquirer{Subject: "bob@example.com", OperatorGroups: []string{"orders-operators"}},
		}))
		checked, err := store.Locks().Get(ctx, "replaced_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, checked)

		require.NoError(t, store.Locks().ForceRelease(ctx, "replaced_db", storage.DatabaseTypeMySQL))
		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName: "replaced_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Owner:        "cli:shared@host",
			Acquirer:     &storage.LockAcquirer{Subject: "erin@example.com", OperatorGroups: []string{"payments-operators"}},
		}))

		err = store.Locks().ReleaseByID(ctx, checked.ID, "replaced_db", storage.DatabaseTypeMySQL, "cli:shared@host", "")
		require.ErrorIs(t, err, storage.ErrLockReplaced)

		current, err := store.Locks().Get(ctx, "replaced_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, current, "the new lock must survive a release pinned to the one it replaced")
		assert.NotEqual(t, checked.ID, current.ID)
		assert.Equal(t, &storage.LockAcquirer{Subject: "erin@example.com", OperatorGroups: []string{"payments-operators"}},
			current.Acquirer)
	})

	// The owner acquires the lock it already holds again for a new plan after
	// the caller read it. The row keeps its ID, so the release is also pinned to
	// the plan it read, and the lock protecting the new plan stays held.
	t.Run("ReleaseByID_ReacquiredForNewPlanAfterRead", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := &storage.Lock{DatabaseName: "reacquired_db", DatabaseType: storage.DatabaseTypeMySQL, Owner: "org/repo#42", PendingPlanID: "plan-1"}
		require.NoError(t, store.Locks().Acquire(ctx, lock))
		checked, err := store.Locks().Get(ctx, "reacquired_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, checked)

		lock.PendingPlanID = "plan-2"
		require.NoError(t, store.Locks().Acquire(ctx, lock))

		err = store.Locks().ReleaseByID(ctx, checked.ID, "reacquired_db", storage.DatabaseTypeMySQL, "org/repo#42", "plan-1")
		require.ErrorIs(t, err, storage.ErrLockIntentChanged)
		current, err := store.Locks().Get(ctx, "reacquired_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, current, "the lock acquired again for a new plan must stay held")
		assert.Equal(t, checked.ID, current.ID)
		assert.Equal(t, "plan-2", current.PendingPlanID)

		err = store.Locks().ReleaseByID(ctx, current.ID, "reacquired_db", storage.DatabaseTypeMySQL, "org/repo#42", "PLAN-2")
		require.ErrorIs(t, err, storage.ErrLockIntentChanged, "the pending plan compares byte-exact")
		current, err = store.Locks().Get(ctx, "reacquired_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, current, "a differently cased plan ID must not release the lock")
		assert.Equal(t, "plan-2", current.PendingPlanID)
	})

	// An apply that has not finished records the lock row it runs under, so a
	// release that checks for it keeps the lock and names the apply. Once the
	// apply reaches a terminal state the same release deletes the row.
	t.Run("ReleaseByIDIfUnused_KeptWhileApplyRecordsRow", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		held := CreateLock(t, store, "in_use_db", storage.DatabaseTypeMySQL)
		CreateApplyWithStateAndEnv(t, store, held, "apply_in_use_finished", 1, state.Apply.Completed, "staging")
		running := CreateApplyWithStateAndEnv(t, store, held, "apply_in_use_running", 2, state.Apply.Running, "production")

		err := store.Locks().ReleaseByIDIfUnused(ctx, held.ID, "in_use_db", storage.DatabaseTypeMySQL, "testuser", "")
		require.ErrorIs(t, err, storage.ErrLockInUse)
		var inUse *storage.LockInUseError
		require.ErrorAs(t, err, &inUse)
		assert.Equal(t, held.ID, inUse.LockID)
		assert.Equal(t, "apply_in_use_running", inUse.Apply.ApplyIdentifier)
		assert.Equal(t, state.Apply.Running, inUse.Apply.State)
		assert.Equal(t, "production", inUse.Apply.Environment)

		stored, err := store.Locks().Get(ctx, "in_use_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored, "a lock an unfinished apply records must stay held")
		assert.Equal(t, held.ID, stored.ID)

		running.State = state.Apply.Stopped
		require.NoError(t, store.Applies().Update(ctx, running))
		err = store.Locks().ReleaseByIDIfUnused(ctx, held.ID, "in_use_db", storage.DatabaseTypeMySQL, "testuser", "")
		require.ErrorAs(t, err, &inUse, "a stopped apply can be resumed under its lock, so it keeps the lock")
		assert.Equal(t, "apply_in_use_running", inUse.Apply.ApplyIdentifier)
		assert.Equal(t, state.Apply.Stopped, inUse.Apply.State)

		running.State = state.Apply.Completed
		require.NoError(t, store.Applies().Update(ctx, running))
		require.NoError(t, store.Locks().ReleaseByIDIfUnused(ctx, held.ID, "IN_USE_DB", "MYSQL", "testuser", ""))
		stored, err = store.Locks().Get(ctx, "in_use_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.Nil(t, stored, "the lock is released once every apply recording it is terminal")
	})

	// A rollout records failed after one deployment fails while another
	// deployment's operation is still running. That operation is still being
	// driven and can reopen the rollout, so the lock it runs under stays held
	// until the operation settles.
	t.Run("ReleaseByIDIfUnused_KeptWhileAnOperationRuns", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		held := CreateLock(t, store, "op_in_use_db", storage.DatabaseTypeMySQL)
		rollout := CreateApplyWithStateAndEnv(t, store, held, "apply_failed_with_running_op", 1, state.Apply.Pending, "production")
		failedOp, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{ApplyID: rollout.ID, Deployment: "region-a", OperationKey: "schema"})
		require.NoError(t, err)
		runningOp, err := store.ApplyOperations().Insert(ctx, &storage.ApplyOperation{ApplyID: rollout.ID, Deployment: "region-b", OperationKey: "schema"})
		require.NoError(t, err)
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, failedOp, state.ApplyOperation.Failed))
		require.NoError(t, store.ApplyOperations().UpdateState(ctx, runningOp, state.ApplyOperation.Running))
		rollout.State = state.Apply.Failed
		require.NoError(t, store.Applies().Update(ctx, rollout))

		err = store.Locks().ReleaseByIDIfUnused(ctx, held.ID, "op_in_use_db", storage.DatabaseTypeMySQL, "testuser", "")
		var inUse *storage.LockInUseError
		require.ErrorAs(t, err, &inUse, "a running operation keeps the lock its failed parent recorded")
		assert.Equal(t, "apply_failed_with_running_op", inUse.Apply.ApplyIdentifier)
		assert.Equal(t, state.Apply.Failed, inUse.Apply.State)

		require.NoError(t, store.ApplyOperations().MarkCompleted(ctx, runningOp))
		require.NoError(t, store.Locks().ReleaseByIDIfUnused(ctx, held.ID, "op_in_use_db", storage.DatabaseTypeMySQL, "testuser", ""),
			"the lock is released once no operation of the failed parent is in progress")
		stored, err := store.Locks().Get(ctx, "op_in_use_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.Nil(t, stored)
	})

	// Only applies that record the lock row keep it. An apply still running
	// under an older row of the same database, left behind when that row was
	// force released, does not keep the row its database was locked under
	// since.
	t.Run("ReleaseByIDIfUnused_ApplyOnOlderRowDoesNotKeepLock", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		old := CreateLock(t, store, "older_row_db", storage.DatabaseTypeMySQL)
		CreateApplyWithStateAndEnv(t, store, old, "apply_on_older_row", 1, state.Apply.Running, "production")
		require.NoError(t, store.Locks().ForceRelease(ctx, "older_row_db", storage.DatabaseTypeMySQL))
		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{DatabaseName: "older_row_db", DatabaseType: storage.DatabaseTypeMySQL, Owner: "testuser"}))
		current, err := store.Locks().Get(ctx, "older_row_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, current)
		require.NotEqual(t, old.ID, current.ID)

		require.NoError(t, store.Locks().ReleaseByIDIfUnused(ctx, current.ID, "older_row_db", storage.DatabaseTypeMySQL, "testuser", ""))
		stored, err := store.Locks().Get(ctx, "older_row_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.Nil(t, stored)
	})

	// A lock no apply records is released, and an unfinished apply under
	// another database's lock row does not keep it.
	t.Run("ReleaseByIDIfUnused_ReleasesWhenNoApplyRecordsRow", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		held := CreateLock(t, store, "unused_db", storage.DatabaseTypeMySQL)
		other := CreateLock(t, store, "unused_other_db", storage.DatabaseTypeMySQL)
		CreateApplyWithStateAndEnv(t, store, other, "apply_on_other_lock", 1, state.Apply.Running, "staging")

		require.NoError(t, store.Locks().ReleaseByIDIfUnused(ctx, held.ID, "unused_db", storage.DatabaseTypeMySQL, "testuser", ""))
		stored, err := store.Locks().Get(ctx, "unused_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.Nil(t, stored)
		otherStored, err := store.Locks().Get(ctx, "unused_other_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, otherStored, "a release must not touch another database's lock")
		assert.Equal(t, other.ID, otherStored.ID)

		err = store.Locks().ReleaseByIDIfUnused(ctx, held.ID, "unused_db", storage.DatabaseTypeMySQL, "testuser", "")
		require.ErrorIs(t, err, storage.ErrLockNotFound)
	})

	// The lock a caller checked is released and acquired again under the same
	// owner, so a new row holds it. A release pinned to the checked row
	// reports the replacement and leaves the new row held. A wrong owner or
	// pending plan on the current row is refused the way ReleaseByID refuses it.
	t.Run("ReleaseByIDIfUnused_RowNoLongerHoldsLock", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lock := &storage.Lock{DatabaseName: "unused_replaced_db", DatabaseType: storage.DatabaseTypeMySQL, Owner: "org/repo#42", PendingPlanID: "plan-1"}
		require.NoError(t, store.Locks().Acquire(ctx, lock))
		checked, err := store.Locks().Get(ctx, "unused_replaced_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, checked)

		require.NoError(t, store.Locks().ForceRelease(ctx, "unused_replaced_db", storage.DatabaseTypeMySQL))
		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{DatabaseName: "unused_replaced_db", DatabaseType: storage.DatabaseTypeMySQL, Owner: "org/repo#42", PendingPlanID: "plan-1"}))

		err = store.Locks().ReleaseByIDIfUnused(ctx, checked.ID, "unused_replaced_db", storage.DatabaseTypeMySQL, "org/repo#42", "plan-1")
		require.ErrorIs(t, err, storage.ErrLockReplaced)
		current, err := store.Locks().Get(ctx, "unused_replaced_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, current, "the new lock must survive a release pinned to the one it replaced")
		assert.NotEqual(t, checked.ID, current.ID)

		err = store.Locks().ReleaseByIDIfUnused(ctx, current.ID, "unused_replaced_db", storage.DatabaseTypeMySQL, "org/repo#43", "plan-1")
		require.ErrorIs(t, err, storage.ErrLockNotOwned)
		err = store.Locks().ReleaseByIDIfUnused(ctx, current.ID, "unused_replaced_db", storage.DatabaseTypeMySQL, "org/repo#42", "plan-2")
		require.ErrorIs(t, err, storage.ErrLockIntentChanged)
		stillHeld, err := store.Locks().Get(ctx, "unused_replaced_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stillHeld)
		assert.Equal(t, current.ID, stillHeld.ID)
	})

	// An apply that records a lock row is created only while that row still
	// holds the lock. Once the row is released the create refuses with
	// ErrLockNotFound, and once a new row holds the lock it refuses with
	// ErrLockReplaced; neither stores an apply. An apply that records no lock
	// is not tied to any row.
	t.Run("ApplyCreate_RefusedOnceRecordedLockRowIsGone", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		checked := CreateLock(t, store, "pinned_lock_db", storage.DatabaseTypeMySQL)
		CreateApplyWithStateAndEnv(t, store, checked, "apply_on_held_lock", 1, state.Apply.Completed, "staging")

		require.NoError(t, store.Locks().ForceRelease(ctx, "pinned_lock_db", storage.DatabaseTypeMySQL))
		_, err := store.Applies().Create(ctx, &storage.Apply{
			ApplyIdentifier: "apply_on_released_lock",
			LockID:          checked.ID,
			PlanID:          2,
			Database:        "pinned_lock_db",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Environment:     "staging",
			Engine:          storage.EngineForType(storage.DatabaseTypeMySQL),
			State:           state.Apply.Pending,
		})
		require.ErrorIs(t, err, storage.ErrLockNotFound)
		stored, err := store.Applies().GetByApplyIdentifier(ctx, "apply_on_released_lock")
		require.NoError(t, err)
		assert.Nil(t, stored, "an apply refused for a released lock must not be stored")

		current := CreateLock(t, store, "pinned_lock_db", storage.DatabaseTypeMySQL)
		require.NotEqual(t, checked.ID, current.ID)
		replacedApply := &storage.Apply{
			ApplyIdentifier: "apply_on_replaced_lock",
			LockID:          checked.ID,
			PlanID:          3,
			Database:        "pinned_lock_db",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Environment:     "staging",
			Deployment:      "default",
			Engine:          storage.EngineForType(storage.DatabaseTypeMySQL),
			State:           state.Apply.Pending,
		}
		_, err = store.Applies().CreateWithTasksAndOperations(ctx, replacedApply,
			[]*storage.Task{newTask(replacedApply, "task_apply_on_replaced_lock", "users", time.Now())},
			[]*storage.ApplyOperation{{Deployment: "default", OperationKey: "default", State: state.ApplyOperation.Pending}})
		require.ErrorIs(t, err, storage.ErrLockReplaced)
		stored, err = store.Applies().GetByApplyIdentifier(ctx, "apply_on_replaced_lock")
		require.NoError(t, err)
		assert.Nil(t, stored, "an apply refused for a replaced lock must not be stored")

		CreateApplyWithStateAndEnv(t, store, current, "apply_on_current_lock", 4, state.Apply.Pending, "staging")
		CreateApplyWithStateAndEnv(t, store, &storage.Lock{DatabaseName: "pinned_lock_db", DatabaseType: storage.DatabaseTypeMySQL},
			"apply_without_lock", 5, state.Apply.Pending, "production")
	})

	t.Run("ReleaseIfPendingPlanID", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := &storage.Lock{
			DatabaseName:  "plan_release_db",
			DatabaseType:  storage.DatabaseTypeMySQL,
			Repository:    "org/repo",
			PullRequest:   123,
			Owner:         "owner-a",
			PendingPlanID: "plan-1",
		}
		require.NoError(t, store.Locks().Acquire(ctx, lock))

		// A stale caller whose observed pending plan no longer matches must
		// not release: a superseding apply or rollback intent stays intact.
		released, err := store.Locks().ReleaseIfPendingPlanID(ctx, "plan_release_db", storage.DatabaseTypeMySQL, "owner-a", "plan-stale")
		require.NoError(t, err)
		assert.False(t, released)

		// A matching owner with the wrong observed plan is the same no-op as a
		// wrong owner with the right plan.
		released, err = store.Locks().ReleaseIfPendingPlanID(ctx, "plan_release_db", storage.DatabaseTypeMySQL, "intruder", "plan-1")
		require.NoError(t, err)
		assert.False(t, released)

		stored, err := store.Locks().Get(ctx, "plan_release_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)

		// Owner and pending plan both match: the lock is released.
		released, err = store.Locks().ReleaseIfPendingPlanID(ctx, "plan_release_db", storage.DatabaseTypeMySQL, "owner-a", "plan-1")
		require.NoError(t, err)
		assert.True(t, released)

		stored, err = store.Locks().Get(ctx, "plan_release_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.Nil(t, stored)
	})

	t.Run("ClearPendingPlanID", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := &storage.Lock{
			DatabaseName:    "plan_clear_db",
			DatabaseType:    storage.DatabaseTypeMySQL,
			Repository:      "org/repo",
			PullRequest:     123,
			Owner:           "owner-a",
			PendingPlanID:   "rollback:plan-1",
			DisclosedCopies: []storage.DisclosedCopy{{Namespace: "app", Tables: []string{"events"}}},
		}
		require.NoError(t, store.Locks().Acquire(ctx, lock))

		// A stale observed plan, another owner, or an empty plan never clears:
		// a newer intent pinned since stays intact.
		for _, tc := range []struct{ owner, plan string }{
			{"owner-a", "rollback:plan-stale"},
			{"intruder", "rollback:plan-1"},
			{"owner-a", ""},
		} {
			cleared, err := store.Locks().ClearPendingPlanID(ctx, observedLock("plan_clear_db", tc.owner, tc.plan), nil)
			require.NoError(t, err)
			assert.False(t, cleared, "owner %q plan %q", tc.owner, tc.plan)
		}
		stored, err := store.Locks().Get(ctx, "plan_clear_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "rollback:plan-1", stored.PendingPlanID)
		assert.True(t, stored.DisclosedCopyDiscard)
		assert.Len(t, stored.DisclosedCopies, 1)

		// Owner and pending plan both match: the plan and its disclosure
		// record are withdrawn, and the owner keeps the lock.
		cleared, err := store.Locks().ClearPendingPlanID(ctx, observedLock("plan_clear_db", "owner-a", "rollback:plan-1"), nil)
		require.NoError(t, err)
		assert.True(t, cleared)
		stored, err = store.Locks().Get(ctx, "plan_clear_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "owner-a", stored.Owner)
		assert.Empty(t, stored.PendingPlanID)
		assert.False(t, stored.DisclosedCopyDiscard)
		assert.Empty(t, stored.DisclosedCopies)
	})

	// A rollback pin is taken back only while no apply was stored from its plan:
	// the apply ran from the pin, and a later confirm finds the apply through it.
	t.Run("RollbackPinWithdrawalRefusedOncePlanConsumed", func(t *testing.T) {
		ctx := t.Context()
		const owner = "org/repo#123"
		type withdrawal struct {
			name string
			run  func(store storage.Storage, database, owner, pin string) (bool, error)
			// releasesLock is true when a successful withdrawal deletes the
			// lock, and false when the owner keeps it with the pin cleared.
			releasesLock bool
		}
		for _, w := range []withdrawal{
			{name: "ClearPendingPlanID", releasesLock: false, run: func(store storage.Storage, database, owner, pin string) (bool, error) {
				return store.Locks().ClearPendingPlanID(ctx, observedLock(database, owner, pin), nil)
			}},
			{name: "ReleaseUnconsumedRollbackPin", releasesLock: true, run: func(store storage.Storage, database, owner, pin string) (bool, error) {
				return store.Locks().ReleaseUnconsumedRollbackPin(ctx, observedLock(database, owner, pin), nil)
			}},
		} {
			t.Run(w.name, func(t *testing.T) {
				store := h.NewStorage(t)
				pinRollback := func(database, planIdentifier string) (pin string, planID int64) {
					t.Helper()
					planID, err := store.Plans().Create(ctx, &storage.Plan{
						PlanIdentifier: planIdentifier,
						Database:       database,
						DatabaseType:   storage.DatabaseTypeMySQL,
						Deployment:     "default",
						Repository:     "org/repo",
						PullRequest:    123,
						Environment:    "staging",
						HeadSHA:        "sha_head",
						CreatedAt:      time.Now().UTC().Truncate(time.Second),
					})
					require.NoError(t, err)
					pin = storage.RollbackPendingPlanPrefix + planIdentifier
					require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
						DatabaseName:    database,
						DatabaseType:    storage.DatabaseTypeMySQL,
						Repository:      "org/repo",
						PullRequest:     123,
						Owner:           owner,
						PendingPlanID:   pin,
						DisclosedCopies: []storage.DisclosedCopy{{Namespace: "app", Tables: []string{"events"}}},
					}))
					return pin, planID
				}

				// No apply was stored from the plan: the withdrawal goes through.
				pin, _ := pinRollback("withdraw_unconsumed_db", "unconsumed_plan")
				withdrawn, err := w.run(store, "withdraw_unconsumed_db", owner, pin)
				require.NoError(t, err)
				assert.True(t, withdrawn)
				stored, err := store.Locks().Get(ctx, "withdraw_unconsumed_db", storage.DatabaseTypeMySQL)
				require.NoError(t, err)
				if w.releasesLock {
					assert.Nil(t, stored, "the lock is released")
				} else {
					require.NotNil(t, stored, "the owner keeps the lock")
					assert.Empty(t, stored.PendingPlanID, "the pin is cleared")
				}

				// An apply was stored from the plan, in any state: the withdrawal
				// is refused, names the apply, and leaves the lock and pin as they
				// are, with the disclosure record the pin carries.
				pin, planID := pinRollback("withdraw_consumed_db", "consumed_plan")
				applyID, err := store.Applies().Create(ctx, &storage.Apply{
					ApplyIdentifier:       "apply_from_consumed_plan",
					ExpectedLockOwner:     owner,
					ExpectedPendingPlanID: pin,
					PlanID:                planID,
					Database:              "withdraw_consumed_db",
					DatabaseType:          storage.DatabaseTypeMySQL,
					Repository:            "org/repo",
					PullRequest:           123,
					Environment:           "staging",
					Deployment:            "default",
					Engine:                storage.EngineSpirit,
					State:                 state.Apply.Pending,
				})
				require.NoError(t, err)
				for _, applyState := range []string{state.Apply.Pending, state.Apply.Completed} {
					apply, err := store.Applies().Get(ctx, applyID)
					require.NoError(t, err)
					require.NotNil(t, apply)
					apply.State = applyState
					require.NoError(t, store.Applies().Update(ctx, apply))

					withdrawn, err = w.run(store, "withdraw_consumed_db", owner, pin)
					require.ErrorIs(t, err, storage.ErrRollbackPlanAlreadyApplied, "apply state %s", applyState)
					assert.Contains(t, err.Error(), "apply_from_consumed_plan")
					assert.False(t, withdrawn)
					stored, err = store.Locks().Get(ctx, "withdraw_consumed_db", storage.DatabaseTypeMySQL)
					require.NoError(t, err)
					require.NotNil(t, stored, "the lock stays held")
					assert.Equal(t, pin, stored.PendingPlanID, "the pin the apply ran from stays")
					assert.Len(t, stored.DisclosedCopies, 1, "the disclosure record stays")
				}

				// A caller whose observed pin no longer matches is a no-op, as
				// for every pin-conditional write, whether or not its plan ran.
				for _, stale := range []string{storage.RollbackPendingPlanPrefix + "stale_plan", storage.RollbackPendingPlanPrefix + "unconsumed_plan"} {
					withdrawn, err = w.run(store, "withdraw_consumed_db", owner, stale)
					require.NoError(t, err, "stale pin %s", stale)
					assert.False(t, withdrawn, "stale pin %s", stale)
				}

				// Another owner's withdrawal of an unconsumed pin is a no-op too:
				// the owner keeps its lock and its pin.
				pin, _ = pinRollback("withdraw_wrong_owner_db", "wrong_owner_plan")
				withdrawn, err = w.run(store, "withdraw_wrong_owner_db", "org/repo#999", pin)
				require.NoError(t, err)
				assert.False(t, withdrawn)
				stored, err = store.Locks().Get(ctx, "withdraw_wrong_owner_db", storage.DatabaseTypeMySQL)
				require.NoError(t, err)
				require.NotNil(t, stored, "the owner keeps the lock")
				assert.Equal(t, owner, stored.Owner)
				assert.Equal(t, pin, stored.PendingPlanID, "the pin stays")
			})
		}
	})

	t.Run("RollbackPinWithdrawalLeaseMoved", func(t *testing.T) { testRollbackPinWithdrawalLeaseMoved(t, h) })
	t.Run("RollbackPinWithdrawalRecordUncertain", func(t *testing.T) { testRollbackPinWithdrawalRecordUncertain(t, h) })

	t.Run("AcquireIfPendingPlanID", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lockPinned := func(pendingPlanID string) *storage.Lock {
			return &storage.Lock{
				DatabaseName:  "plan_acquire_db",
				DatabaseType:  storage.DatabaseTypeMySQL,
				Repository:    "org/repo",
				PullRequest:   123,
				Owner:         "owner-a",
				PendingPlanID: pendingPlanID,
			}
		}
		storedPin := func() string {
			stored, err := store.Locks().Get(ctx, "plan_acquire_db", storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			require.NotNil(t, stored)
			return stored.PendingPlanID
		}

		// A caller that observed a pin finds no lock: the intent it planned
		// against was released, so it must not claim the key as if unheld.
		err := store.Locks().AcquireIfPendingPlanID(ctx, lockPinned("plan-1"), "plan-stale")
		require.ErrorIs(t, err, storage.ErrLockIntentChanged)
		stored, err := store.Locks().Get(ctx, "plan_acquire_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.Nil(t, stored, "a refused acquire must not create the lock")

		// A caller that observed no lock claims a free key.
		require.NoError(t, store.Locks().AcquireIfPendingPlanID(ctx, lockPinned("plan-1"), ""))
		assert.Equal(t, "plan-1", storedPin())

		// The same owner pinned a newer intent since the caller looked: the
		// acquire is refused and that pin stays.
		err = store.Locks().AcquireIfPendingPlanID(ctx, lockPinned("plan-2"), "")
		require.ErrorIs(t, err, storage.ErrLockIntentChanged)
		assert.Equal(t, "plan-1", storedPin(), "a refused acquire must leave the newer pin in place")

		err = store.Locks().AcquireIfPendingPlanID(ctx, lockPinned("plan-2"), "plan-stale")
		require.ErrorIs(t, err, storage.ErrLockIntentChanged)
		assert.Equal(t, "plan-1", storedPin())

		// The caller observed the pin the lock still carries: it replaces it.
		require.NoError(t, store.Locks().AcquireIfPendingPlanID(ctx, lockPinned("plan-2"), "plan-1"))
		assert.Equal(t, "plan-2", storedPin())

		// Another owner's lock is a held lock, whatever pin was observed.
		other := lockPinned("plan-3")
		other.Owner = "owner-b"
		require.ErrorIs(t, store.Locks().AcquireIfPendingPlanID(ctx, other, "plan-2"), storage.ErrLockHeld)
		require.ErrorIs(t, store.Locks().AcquireIfPendingPlanID(ctx, other, ""), storage.ErrLockHeld)
		assert.Equal(t, "plan-2", storedPin())

		// A re-pin onto a plan whose comment disclosed a discarded copy moves
		// the disclosure record with the pin it describes.
		disclosing := lockPinned("plan-3")
		disclosing.DisclosedCopies = []storage.DisclosedCopy{{Target: "eu", Namespace: "app", Tables: []string{"events"}}}
		require.NoError(t, store.Locks().AcquireIfPendingPlanID(ctx, disclosing, "plan-2"))
		stored, err = store.Locks().Get(ctx, "plan_acquire_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "plan-3", stored.PendingPlanID)
		assert.False(t, stored.DisclosedCopyDiscard, "only another target's copy was disclosed")
		assert.Equal(t, disclosing.DisclosedCopies, stored.DisclosedCopies)

		// A rollback pinned the lock after the caller read plan-3: the re-pin
		// is refused and the rollback's pin keeps its own disclosure record.
		require.NoError(t, store.Locks().Acquire(ctx, lockPinned("rollback:plan-rb")))
		err = store.Locks().AcquireIfPendingPlanID(ctx, disclosing, "plan-3")
		require.ErrorIs(t, err, storage.ErrLockIntentChanged)
		stored, err = store.Locks().Get(ctx, "plan_acquire_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "rollback:plan-rb", stored.PendingPlanID, "a refused re-pin must leave the rollback's pin in place")
		assert.False(t, stored.DisclosedCopyDiscard, "a refused re-pin must not record a disclosure on the rollback's pin")
		assert.Empty(t, stored.DisclosedCopies, "a refused re-pin must not record a disclosure on the rollback's pin")
	})

	t.Run("AcquireIfPendingPlanID re-pins only the observed row", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)
		lockOn := func(id int64, pendingPlanID string) *storage.Lock {
			return &storage.Lock{
				ID:            id,
				DatabaseName:  "observed_row_db",
				DatabaseType:  storage.DatabaseTypeMySQL,
				Repository:    "org/repo",
				PullRequest:   123,
				Owner:         "owner-a",
				PendingPlanID: pendingPlanID,
			}
		}
		get := func() *storage.Lock {
			stored, err := store.Locks().Get(ctx, "observed_row_db", storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			return stored
		}
		require.NoError(t, store.Locks().Acquire(ctx, lockOn(0, "")))
		row := get()
		require.NotNil(t, row)

		// The observed row is re-pinned in place.
		require.NoError(t, store.Locks().AcquireIfPendingPlanID(ctx, lockOn(row.ID, "plan-1"), ""))
		stored := get()
		require.NotNil(t, stored)
		assert.Equal(t, row.ID, stored.ID)
		assert.Equal(t, "plan-1", stored.PendingPlanID)

		// The observed row was released: the acquire re-creates nothing, even
		// though the caller observed no pin.
		require.NoError(t, store.Locks().ForceRelease(ctx, "observed_row_db", storage.DatabaseTypeMySQL))
		err := store.Locks().AcquireIfPendingPlanID(ctx, lockOn(row.ID, "plan-2"), "")
		require.ErrorIs(t, err, storage.ErrLockIntentChanged)
		assert.Nil(t, get(), "a released row must not be re-created")

		// The owner claimed the key again as a new row: the caller's row is
		// gone, so the new row is left as it is.
		require.NoError(t, store.Locks().Acquire(ctx, lockOn(0, "")))
		err = store.Locks().AcquireIfPendingPlanID(ctx, lockOn(row.ID, "plan-2"), "")
		require.ErrorIs(t, err, storage.ErrLockIntentChanged)
		stored = get()
		require.NotNil(t, stored)
		assert.NotEqual(t, row.ID, stored.ID)
		assert.Empty(t, stored.PendingPlanID, "the newer row keeps its own pin")
	})

	t.Run("ForceRelease", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		CreateLock(t, store, "force_db", storage.DatabaseTypeMySQL)

		// Admin override releases regardless of owner.
		require.NoError(t, store.Locks().ForceRelease(ctx, "force_db", storage.DatabaseTypeMySQL))

		stored, err := store.Locks().Get(ctx, "force_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.Nil(t, stored)

		// Force-releasing a lock that does not exist reports it missing.
		err = store.Locks().ForceRelease(ctx, "force_db", storage.DatabaseTypeMySQL)
		require.ErrorIs(t, err, storage.ErrLockNotFound)
	})

	// A forced release pinned to a lock row deletes that row whoever owns it and
	// nothing else: a different row holding the key, another database's row, or
	// no lock at all leave the stored state untouched and each report their own
	// cause.
	t.Run("ForceReleaseByID", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		held := CreateLock(t, store, "force_by_id_db", storage.DatabaseTypeMySQL)
		other := CreateLock(t, store, "force_by_id_other_db", storage.DatabaseTypeMySQL)

		// Another row's ID never releases this database's lock, and the error
		// names the row that holds it.
		err := store.Locks().ForceReleaseByID(ctx, other.ID, "force_by_id_db", storage.DatabaseTypeMySQL)
		require.ErrorIs(t, err, storage.ErrLockReplaced)
		replaced, ok := errors.AsType[*storage.LockReplacedError](err)
		require.True(t, ok, "the error must be a *LockReplacedError")
		assert.Equal(t, other.ID, replaced.LockID)
		assert.Equal(t, held.ID, replaced.HeldLockID)
		assert.Equal(t, held.Owner, replaced.HeldOwner)

		stored, err := store.Locks().Get(ctx, "force_by_id_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored, "a refused pinned force release must leave the lock held")
		assert.Equal(t, held.ID, stored.ID)
		otherStored, err := store.Locks().Get(ctx, "force_by_id_other_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, otherStored, "a pinned force release must not touch another database's lock")

		// The row it names is released whatever its owner, and the lookup folds
		// the key as every other lock write does.
		require.NoError(t, store.Locks().ForceReleaseByID(ctx, held.ID, "FORCE_BY_ID_DB", "MYSQL"))
		stored, err = store.Locks().Get(ctx, "force_by_id_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		assert.Nil(t, stored)
		otherStored, err = store.Locks().Get(ctx, "force_by_id_other_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, otherStored, "a pinned force release must not touch another database's lock")

		err = store.Locks().ForceReleaseByID(ctx, held.ID, "force_by_id_db", storage.DatabaseTypeMySQL)
		require.ErrorIs(t, err, storage.ErrLockNotFound)
		assert.NotErrorIs(t, err, storage.ErrLockReplaced)
	})

	// The lock an administrator was shown is released and another owner takes
	// the key before the forced release runs. The release is pinned to the row
	// it was shown, so the new lock stays held.
	t.Run("ForceReleaseByID_LockReplacedAfterShown", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		shown := CreateLock(t, store, "force_replaced_db", storage.DatabaseTypeMySQL)
		require.NoError(t, store.Locks().ForceRelease(ctx, "force_replaced_db", storage.DatabaseTypeMySQL))
		require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
			DatabaseName: "force_replaced_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Owner:        "other-owner",
		}))

		releaseErr := store.Locks().ForceReleaseByID(ctx, shown.ID, "force_replaced_db", storage.DatabaseTypeMySQL)
		require.ErrorIs(t, releaseErr, storage.ErrLockReplaced)

		current, err := store.Locks().Get(ctx, "force_replaced_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, current, "the new lock must survive a force release pinned to the one it replaced")
		assert.NotEqual(t, shown.ID, current.ID)
		assert.Equal(t, "other-owner", current.Owner)
		replaced, ok := errors.AsType[*storage.LockReplacedError](releaseErr)
		require.True(t, ok)
		assert.Equal(t, current.ID, replaced.HeldLockID)
		assert.Equal(t, "other-owner", replaced.HeldOwner)
	})

	// The same owner releases the lock it was shown and takes it again before
	// the forced release runs. The retake is a new row, so the release pinned
	// to the old one leaves it held.
	t.Run("ForceReleaseByID_LockRetakenBySameOwner", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		shown := CreateLock(t, store, "force_retaken_db", storage.DatabaseTypeMySQL)
		require.NoError(t, store.Locks().Release(ctx, "force_retaken_db", storage.DatabaseTypeMySQL, shown.Owner))
		retaken := CreateLock(t, store, "force_retaken_db", storage.DatabaseTypeMySQL)
		require.Equal(t, shown.Owner, retaken.Owner)
		require.NotEqual(t, shown.ID, retaken.ID, "a retaken lock is a new row")

		releaseErr := store.Locks().ForceReleaseByID(ctx, shown.ID, "force_retaken_db", storage.DatabaseTypeMySQL)
		require.ErrorIs(t, releaseErr, storage.ErrLockReplaced)

		current, err := store.Locks().Get(ctx, "force_retaken_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, current, "the retaken lock must survive a force release pinned to the row it replaced")
		assert.Equal(t, retaken.ID, current.ID)
	})

	t.Run("Get", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// Missing lock is nil, not an error.
		stored, err := store.Locks().Get(ctx, "get_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.Nil(t, stored)

		lock := &storage.Lock{
			DatabaseName:  "get_db",
			DatabaseType:  storage.DatabaseTypeMySQL,
			Repository:    "org/repo",
			PullRequest:   321,
			Owner:         "owner-a",
			PendingPlanID: "plan-9",
		}
		require.NoError(t, store.Locks().Acquire(ctx, lock))

		stored, err = store.Locks().Get(ctx, "get_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Positive(t, stored.ID)
		assert.Equal(t, "get_db", stored.DatabaseName)
		assert.Equal(t, storage.DatabaseTypeMySQL, stored.DatabaseType)
		assert.Equal(t, "org/repo", stored.Repository)
		assert.Equal(t, 321, stored.PullRequest)
		assert.Equal(t, "owner-a", stored.Owner)
		assert.Equal(t, "plan-9", stored.PendingPlanID)
		assert.False(t, stored.CreatedAt.IsZero())
		assert.False(t, stored.UpdatedAt.IsZero())
	})

	t.Run("List", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// Empty store lists no locks.
		locks, err := store.Locks().List(ctx)
		require.NoError(t, err)
		require.Empty(t, locks)

		CreateLock(t, store, "list_db1", storage.DatabaseTypeMySQL)
		CreateLock(t, store, "list_db2", storage.DatabaseTypeVitess)
		CreateLock(t, store, "list_db3", storage.DatabaseTypeMySQL)

		locks, err = store.Locks().List(ctx)
		require.NoError(t, err)
		require.Len(t, locks, 3)

		names := make(map[string]bool, len(locks))
		for _, l := range locks {
			names[l.DatabaseName] = true
		}
		assert.True(t, names["list_db1"])
		assert.True(t, names["list_db2"])
		assert.True(t, names["list_db3"])
	})

	t.Run("GetByPR", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		// No locks for the PR yet.
		locks, err := store.Locks().GetByPR(ctx, "org/repo", 123)
		require.NoError(t, err)
		require.Empty(t, locks)

		// Three locks for PR 123, one for PR 456, one for another repository
		// with the same PR number.
		CreateLockWithPR(t, store, "pr_db1", storage.DatabaseTypeMySQL, "org/repo", 123)
		CreateLockWithPR(t, store, "pr_db2", storage.DatabaseTypeVitess, "org/repo", 123)
		CreateLockWithPR(t, store, "pr_db3", storage.DatabaseTypeMySQL, "org/repo", 123)
		CreateLockWithPR(t, store, "pr_db4", storage.DatabaseTypeMySQL, "org/repo", 456)
		CreateLockWithPR(t, store, "pr_db5", storage.DatabaseTypeMySQL, "org/other", 123)

		locks, err = store.Locks().GetByPR(ctx, "org/repo", 123)
		require.NoError(t, err)
		require.Len(t, locks, 3)
		for _, l := range locks {
			assert.Equal(t, "org/repo", l.Repository)
			assert.Equal(t, 123, l.PullRequest)
		}

		locks, err = store.Locks().GetByPR(ctx, "org/repo", 456)
		require.NoError(t, err)
		require.Len(t, locks, 1)
		assert.Equal(t, "pr_db4", locks[0].DatabaseName)
	})

	t.Run("Update", func(t *testing.T) {
		ctx := t.Context()
		store := h.NewStorage(t)

		lock := CreateLock(t, store, "update_db", storage.DatabaseTypeMySQL)

		// Touching an existing lock as its owner succeeds and keeps the row
		// intact.
		require.NoError(t, store.Locks().Update(ctx, lock))

		stored, err := store.Locks().Get(ctx, "update_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "testuser", stored.Owner)

		// The touch is owner-scoped: a caller whose lock was re-acquired by
		// somebody else must not refresh the new owner's row.
		intruder := &storage.Lock{
			DatabaseName: "update_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Owner:        "other-owner",
		}
		require.ErrorIs(t, store.Locks().Update(ctx, intruder), storage.ErrLockNotOwned)

		stored, err = store.Locks().Get(ctx, "update_db", storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "testuser", stored.Owner, "a refused touch must not change ownership")

		// Touching a lock that does not exist reports it missing.
		missing := &storage.Lock{
			DatabaseName: "update_missing_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Owner:        "testuser",
		}
		require.ErrorIs(t, store.Locks().Update(ctx, missing), storage.ErrLockNotFound)
	})

	t.Run("Acquire_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		err := store.Locks().Acquire(t.Context(), &storage.Lock{
			DatabaseName: "err_db",
			DatabaseType: storage.DatabaseTypeMySQL,
			Repository:   "org/repo",
			PullRequest:  1,
			Owner:        "owner-a",
		})
		require.Error(t, err)
	})

	t.Run("Release_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		err := store.Locks().Release(t.Context(), "err_db", storage.DatabaseTypeMySQL, "owner-a")
		require.Error(t, err)
	})

	t.Run("ReleaseByID_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		err := store.Locks().ReleaseByID(t.Context(), 1, "err_db", storage.DatabaseTypeMySQL, "owner-a", "")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "release lock row 1 for err_db/mysql")
	})

	t.Run("ReleaseByIDIfUnused_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		err := store.Locks().ReleaseByIDIfUnused(t.Context(), 1, "err_db", storage.DatabaseTypeMySQL, "owner-a", "")
		require.Error(t, err)
		require.NotErrorIs(t, err, storage.ErrLockNotFound)
		require.NotErrorIs(t, err, storage.ErrLockInUse)
		assert.Contains(t, err.Error(), "release unused lock row 1 for err_db/mysql")
	})

	t.Run("ReleaseIfPendingPlanID_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Locks().ReleaseIfPendingPlanID(t.Context(), "err_db", storage.DatabaseTypeMySQL, "owner-a", "plan-1")
		require.Error(t, err)
	})

	t.Run("ClearPendingPlanID_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Locks().ClearPendingPlanID(t.Context(), observedLock("err_db", "owner-a", "plan-1"), nil)
		require.Error(t, err)
	})

	t.Run("ForceRelease_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		err := store.Locks().ForceRelease(t.Context(), "err_db", storage.DatabaseTypeMySQL)
		require.Error(t, err)
	})

	t.Run("ForceReleaseByID_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		err := store.Locks().ForceReleaseByID(t.Context(), 1, "err_db", storage.DatabaseTypeMySQL)
		require.Error(t, err)
		require.NotErrorIs(t, err, storage.ErrLockNotFound)
		require.NotErrorIs(t, err, storage.ErrLockReplaced)
		assert.Contains(t, err.Error(), "force release lock row 1 for err_db/mysql")
	})

	t.Run("Get_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Locks().Get(t.Context(), "err_db", storage.DatabaseTypeMySQL)
		require.Error(t, err)
	})

	t.Run("List_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Locks().List(t.Context())
		require.Error(t, err)
	})

	t.Run("GetByPR_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		_, err := store.Locks().GetByPR(t.Context(), "org/repo", 1)
		require.Error(t, err)
	})

	t.Run("Update_DBError", func(t *testing.T) {
		store := h.NewUnreachableStorage(t)
		err := store.Locks().Update(t.Context(), &storage.Lock{
			DatabaseName: "err_db",
			DatabaseType: storage.DatabaseTypeMySQL,
		})
		require.Error(t, err)
	})
}
