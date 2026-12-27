//go:build integration

package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// TestLockStore_RollbackPinWithdrawalWaitsForApplyCreate runs the withdrawal
// and apply create race against MySQL; TestPostgresStorageParity runs the same
// scenario against PostgreSQL.
func TestLockStore_RollbackPinWithdrawalWaitsForApplyCreate(t *testing.T) {
	testRollbackPinWithdrawalWaitsForApplyCreate(t, func(t *testing.T) *Storage {
		t.Helper()
		clearTables(t)
		return NewMySQL(testDB)
	}, mysqlLockWaiter(testDB))
}

// TestLockStore_RollbackPinWithdrawalWaitsForDeliveryClaim runs the withdrawal
// and delivery claim race against MySQL; TestPostgresStorageParity runs the
// same scenario against PostgreSQL.
func TestLockStore_RollbackPinWithdrawalWaitsForDeliveryClaim(t *testing.T) {
	testRollbackPinWithdrawalWaitsForDeliveryClaim(t, func(t *testing.T) *Storage {
		t.Helper()
		clearTables(t)
		return NewMySQL(testDB)
	}, mysqlLockWaiter(testDB))
}

// testRollbackPinWithdrawalWaitsForDeliveryClaim pins that a lease-fenced
// withdrawal of a rollback pin waits on a claim of its delivery that has not
// committed. Once the claim commits, the withdrawal sees the new token and
// leaves the pin, rather than deciding against a snapshot taken before the
// claim.
func testRollbackPinWithdrawalWaitsForDeliveryClaim(t *testing.T, newStore func(t *testing.T) *Storage, rowWaiting lockWaiter) {
	store := newStore(t)
	ctx := t.Context()
	seedRollbackPin(ctx, t, store)
	_, err := store.WebhookEvents().Create(ctx, &storage.WebhookEvent{DeliveryID: "claim-race", Event: "issue_comment",
		Action: "created", Repository: "org/repo", PullRequest: 42, Payload: []byte(`{}`)})
	require.NoError(t, err)
	held, err := store.WebhookEvents().FindNext(ctx, "driver-a", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, held)

	err = writeDuringUncommittedSteal(t, store, rowWaiting, "FROM webhook_events",
		func() error {
			_, err := store.Locks().ReleaseUnconsumedRollbackPin(ctx, withdrawRaceObservedLock(),
				&storage.WebhookEventLease{ID: held.ID, Token: held.LeaseToken})
			return err
		},
		"UPDATE webhook_events SET lease_token = 'other' WHERE id = ?", held.ID)
	require.ErrorIs(t, err, storage.ErrWebhookEventLeaseLost)
	lock, err := store.Locks().Get(ctx, withdrawRaceDatabase, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.NotNil(t, lock, "the lock stays held")
	assert.Equal(t, withdrawRacePin, lock.PendingPlanID)
}

// TestLockStore_ApplyCreateWaitsForRollbackPinWithdrawal runs the other order
// of that race against MySQL; TestPostgresStorageParity runs it against
// PostgreSQL.
func TestLockStore_ApplyCreateWaitsForRollbackPinWithdrawal(t *testing.T) {
	testApplyCreateWaitsForRollbackPinWithdrawal(t, func(t *testing.T) *Storage {
		t.Helper()
		clearTables(t)
		return NewMySQL(testDB)
	}, mysqlLockWaiter(testDB))
}

// testRollbackPinWithdrawalWaitsForApplyCreate pins the serialization between
// the withdrawal of a rollback pin and the rollback-confirm that stores an
// apply from the pinned plan. The apply create has locked the lock row to
// verify its lock intent and written its apply, but has not committed. The
// withdrawal waits on the lock row, and once the create commits it sees the
// apply and leaves the pin and the lock as they are, instead of clearing the
// pin the apply ran from.
func testRollbackPinWithdrawalWaitsForApplyCreate(t *testing.T, newStore func(t *testing.T) *Storage, rowWaiting lockWaiter) {
	const (
		database = withdrawRaceDatabase
		owner    = withdrawRaceOwner
		pin      = withdrawRacePin
	)
	withdrawals := []struct {
		name     string
		withdraw func(ctx context.Context, store *Storage) (bool, error)
	}{
		{"ClearPendingPlanID", func(ctx context.Context, store *Storage) (bool, error) {
			return store.Locks().ClearPendingPlanID(ctx, withdrawRaceObservedLock(), nil)
		}},
		{"ReleaseUnconsumedRollbackPin", func(ctx context.Context, store *Storage) (bool, error) {
			return store.Locks().ReleaseUnconsumedRollbackPin(ctx, withdrawRaceObservedLock(), nil)
		}},
	}
	for _, tc := range withdrawals {
		t.Run(tc.name, func(t *testing.T) {
			// The bounded waits below do not cover a database call that
			// stalls, so every call shares the race deadline too.
			ctx, cancel := context.WithTimeout(t.Context(), startTakeoverRaceDeadline)
			defer cancel()
			store := newStore(t)
			planID, held := seedRollbackPin(ctx, t, store)

			create, err := store.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
			require.NoError(t, err)
			t.Cleanup(func() {
				err := create.Rollback()
				if errors.Is(err, sql.ErrTxDone) || errors.Is(err, context.Canceled) {
					return
				}
				assert.NoError(t, err, "roll back the apply create")
			})
			apply := &storage.Apply{
				ApplyIdentifier:       "apply_withdraw_race",
				Database:              database,
				DatabaseType:          storage.DatabaseTypeMySQL,
				ExpectedLockOwner:     owner,
				ExpectedPendingPlanID: pin,
			}
			require.NoError(t, verifyExpectedLockIntent(ctx, create, apply), "the apply create locks the lock row")
			require.Equal(t, held.ID, apply.LockID)
			_, err = create.ExecContext(ctx, `
				INSERT INTO applies (
					apply_identifier, lock_id, plan_id, database_name, database_type,
					repository, pull_request, environment, engine, state, error_message, options
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			`, apply.ApplyIdentifier, apply.LockID, planID, apply.Database, apply.DatabaseType,
				"org/repo", 42, "staging", storage.EngineForType(apply.DatabaseType), state.Apply.Pending, "", "{}")
			require.NoError(t, err)

			type outcome struct {
				withdrawn bool
				err       error
			}
			withdrawn := make(chan outcome, 1)
			go func() {
				ok, err := tc.withdraw(ctx, store)
				withdrawn <- outcome{ok, err}
			}()
			require.Eventually(t, func() bool { return rowWaiting(t, "FROM locks") },
				startTakeoverRaceDeadline, 20*time.Millisecond, "the withdrawal waits on the lock row the apply create holds")
			select {
			case got := <-withdrawn:
				require.FailNow(t, "the withdrawal decided while an apply create held the lock row", "withdrawn = %v, err = %v", got.withdrawn, got.err)
			default:
			}

			require.NoError(t, create.Commit())
			select {
			case got := <-withdrawn:
				assert.False(t, got.withdrawn)
				require.ErrorIs(t, got.err, storage.ErrRollbackPlanAlreadyApplied, "the withdrawal sees the apply committed while it waited")
				assert.Contains(t, got.err.Error(), "apply_withdraw_race")
			case <-time.After(startTakeoverRaceDeadline):
				require.FailNow(t, "the withdrawal did not finish after the apply create committed")
			}

			current, err := store.Locks().Get(ctx, database, storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			require.NotNil(t, current, "the lock the apply runs under stays held")
			assert.Equal(t, held.ID, current.ID)
			assert.Equal(t, pin, current.PendingPlanID, "the pin the apply ran from stays")
		})
	}
}

const (
	withdrawRaceDatabase = "withdraw_race_db"
	withdrawRaceOwner    = "org/repo#42"
	withdrawRacePin      = storage.RollbackPendingPlanPrefix + "withdraw_race_plan"
)

// withdrawRaceObservedLock is the lock the withdrawals in the race tests were
// made against.
func withdrawRaceObservedLock() *storage.Lock {
	return &storage.Lock{
		DatabaseName:  withdrawRaceDatabase,
		DatabaseType:  storage.DatabaseTypeMySQL,
		Owner:         withdrawRaceOwner,
		PendingPlanID: withdrawRacePin,
	}
}

// seedRollbackPin stores the rollback plan the race tests pin and a lock that
// pins it, and returns the plan's row ID and the lock.
func seedRollbackPin(ctx context.Context, t *testing.T, store *Storage) (int64, *storage.Lock) {
	t.Helper()
	planID, err := store.Plans().Create(ctx, &storage.Plan{
		PlanIdentifier: "withdraw_race_plan",
		Database:       withdrawRaceDatabase,
		DatabaseType:   storage.DatabaseTypeMySQL,
		Deployment:     "default",
		Repository:     "org/repo",
		PullRequest:    42,
		Environment:    "staging",
		HeadSHA:        "sha_head",
		CreatedAt:      time.Now().UTC().Truncate(time.Second),
	})
	require.NoError(t, err)
	require.NoError(t, store.Locks().Acquire(ctx, &storage.Lock{
		DatabaseName:  withdrawRaceDatabase,
		DatabaseType:  storage.DatabaseTypeMySQL,
		Repository:    "org/repo",
		PullRequest:   42,
		Owner:         withdrawRaceOwner,
		PendingPlanID: withdrawRacePin,
	}))
	held, err := store.Locks().Get(ctx, withdrawRaceDatabase, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.NotNil(t, held)
	return planID, held
}

// testApplyCreateWaitsForRollbackPinWithdrawal is the other order of the race
// above. The withdrawal has locked the lock row, found no apply from the
// pinned plan, and written its change, but has not committed. A
// rollback-confirm's apply create waits on the lock row, and once the
// withdrawal commits it refuses with ErrLockIntentChanged and stores no apply,
// so no rollback runs from a pin that was taken back. Each case runs the write
// ReleaseUnconsumedRollbackPin or ClearPendingPlanID makes, held open so the
// create can queue behind it.
func testApplyCreateWaitsForRollbackPinWithdrawal(t *testing.T, newStore func(t *testing.T) *Storage, rowWaiting lockWaiter) {
	withdrawals := []struct {
		name     string
		write    func(ctx context.Context, tx *rebindTx, lockID int64) error
		wantKept bool
	}{
		{name: "the lock is released", write: releaseRollbackPinLock},
		{name: "the pin is cleared", wantKept: true, write: clearRollbackPin},
	}
	for _, tc := range withdrawals {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), startTakeoverRaceDeadline)
			defer cancel()
			store := newStore(t)
			planID, held := seedRollbackPin(ctx, t, store)

			written := make(chan struct{})
			proceed := make(chan struct{})
			withdrawn := make(chan error, 1)
			go func() {
				_, err := store.locks.withdrawUnconsumedRollbackPin(ctx, "withdraw rollback pin in race test",
					withdrawRaceObservedLock(), nil,
					func(ctx context.Context, tx *rebindTx, lockID int64) error {
						if err := tc.write(ctx, tx, lockID); err != nil {
							return err
						}
						close(written)
						select {
						case <-proceed:
							return nil
						case <-ctx.Done():
							return ctx.Err()
						}
					})
				withdrawn <- err
			}()
			select {
			case <-written:
			case err := <-withdrawn:
				require.FailNow(t, "the withdrawal ended before writing", "err = %v", err)
			}

			created := make(chan error, 1)
			go func() {
				_, err := store.Applies().CreateWithTasks(ctx, &storage.Apply{
					ApplyIdentifier:       "apply_after_withdrawal",
					LockID:                held.ID,
					PlanID:                planID,
					Database:              withdrawRaceDatabase,
					DatabaseType:          storage.DatabaseTypeMySQL,
					Repository:            "org/repo",
					PullRequest:           42,
					Environment:           "staging",
					Engine:                storage.EngineForType(storage.DatabaseTypeMySQL),
					State:                 state.Apply.Pending,
					ExpectedLockOwner:     withdrawRaceOwner,
					ExpectedPendingPlanID: withdrawRacePin,
				}, nil)
				created <- err
			}()
			// The lock intent check is the create's only locks read that
			// filters on the owner after the database key.
			require.Eventually(t, func() bool { return rowWaiting(t, "WHERE database_name = % AND owner = ") },
				startTakeoverRaceDeadline, 20*time.Millisecond, "the apply create waits on the lock row the withdrawal holds")
			select {
			case err := <-created:
				require.FailNow(t, "the apply create finished while the withdrawal held the lock row", "err = %v", err)
			default:
			}

			close(proceed)
			select {
			case err := <-withdrawn:
				require.NoError(t, err)
			case <-time.After(startTakeoverRaceDeadline):
				require.FailNow(t, "the withdrawal did not commit")
			}
			select {
			case err := <-created:
				require.ErrorIs(t, err, storage.ErrLockIntentChanged, "the apply create finds the pin it confirmed withdrawn")
			case <-time.After(startTakeoverRaceDeadline):
				require.FailNow(t, "the apply create did not finish after the withdrawal committed")
			}

			var applies int
			require.NoError(t, store.db.QueryRowContext(ctx,
				`SELECT COUNT(*) FROM applies WHERE apply_identifier = ?`, "apply_after_withdrawal").Scan(&applies))
			assert.Zero(t, applies, "no rollback runs from the withdrawn pin")
			current, err := store.Locks().Get(ctx, withdrawRaceDatabase, storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			if tc.wantKept {
				require.NotNil(t, current)
				assert.Empty(t, current.PendingPlanID)
			} else {
				assert.Nil(t, current)
			}
		})
	}
}
