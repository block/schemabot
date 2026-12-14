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

// testRollbackPinWithdrawalWaitsForApplyCreate pins the serialization between
// the withdrawal of a rollback pin and the rollback-confirm that stores an
// apply from the pinned plan. The apply create has locked the lock row to
// verify its lock intent and written its apply, but has not committed. The
// withdrawal waits on the lock row, and once the create commits it sees the
// apply and leaves the pin and the lock as they are, instead of clearing the
// pin the apply ran from.
func testRollbackPinWithdrawalWaitsForApplyCreate(t *testing.T, newStore func(t *testing.T) *Storage, rowWaiting lockWaiter) {
	const (
		database = "withdraw_race_db"
		owner    = "org/repo#42"
		pin      = storage.RollbackPendingPlanPrefix + "withdraw_race_plan"
	)
	withdrawals := []struct {
		name     string
		withdraw func(ctx context.Context, store *Storage) (bool, error)
	}{
		{"ClearPendingPlanID", func(ctx context.Context, store *Storage) (bool, error) {
			return store.Locks().ClearPendingPlanID(ctx, database, storage.DatabaseTypeMySQL, owner, pin)
		}},
		{"ReleaseUnconsumedRollbackPin", func(ctx context.Context, store *Storage) (bool, error) {
			return store.Locks().ReleaseUnconsumedRollbackPin(ctx, database, storage.DatabaseTypeMySQL, owner, pin)
		}},
	}
	for _, tc := range withdrawals {
		t.Run(tc.name, func(t *testing.T) {
			// The bounded waits below do not cover a database call that
			// stalls, so every call shares the race deadline too.
			ctx, cancel := context.WithTimeout(t.Context(), startTakeoverRaceDeadline)
			defer cancel()
			store := newStore(t)
			planID, err := store.Plans().Create(ctx, &storage.Plan{
				PlanIdentifier: "withdraw_race_plan",
				Database:       database,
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
				DatabaseName:  database,
				DatabaseType:  storage.DatabaseTypeMySQL,
				Repository:    "org/repo",
				PullRequest:   42,
				Owner:         owner,
				PendingPlanID: pin,
			}))
			held, err := store.Locks().Get(ctx, database, storage.DatabaseTypeMySQL)
			require.NoError(t, err)
			require.NotNil(t, held)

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
