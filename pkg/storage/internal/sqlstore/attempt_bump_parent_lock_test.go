//go:build integration

package sqlstore

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A retry sweep has moved a failed_retryable apply to failed but has not
// committed when a driver claims one of its failed_retryable operations. The
// claim read the apply as failed_retryable from its snapshot and picked the
// operation. The attempt bump that follows must still wait for the sweep and
// then see the apply as failed, so it spends no attempt. On MySQL the bump's
// join locks the apply row and waits. PostgreSQL has to lock the row
// explicitly, or the claim records an attempt that a redispatch of an expired
// apply never earned and a later redispatch carries it into applies.attempt.
func TestPostgresAttemptBumpWaitsForTheParentApplyRow(t *testing.T) {
	db, fixtureDB, _ := startStoragePostgres(t, "attempt_bump_parent_lock")
	applyPostgresTestSchema(t, fixtureDB)
	store := NewPostgres(db)
	ctx := t.Context()

	lock := createTestLock(t, store, "attempt_bump_db", storage.DatabaseTypePostgres)
	apply := createTestApplyWithStateAndEnv(t, store, lock, "apply_attempt_bump", 1, state.Apply.FailedRetryable, "staging")
	setApplyAttempt(t, store, apply.ID, state.Apply.FailedRetryable, 0, 0)
	operationID := insertOperationAtAttempt(t, store, apply, "region-a", state.ApplyOperation.FailedRetryable, 0, 0)

	sweepTx, err := store.db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = sweepTx.Rollback() })
	_, err = sweepTx.ExecContext(ctx, `UPDATE applies SET state = ? WHERE id = ?`, state.Apply.Failed, apply.ID)
	require.NoError(t, err)

	claimed := make(chan error, 1)
	go func() {
		_, claimErr := store.ApplyOperations().FindNextApplyOperation(ctx, "driver-a")
		claimed <- claimErr
	}()

	// The claim either waits on the apply row for the sweep or runs to the end
	// without waiting. Both leave it to finish once the sweep commits.
	deadline := time.Now().Add(leaseStealRaceDeadline)
	for len(claimed) == 0 && !claimWaitsOnARowLock(t, db) {
		require.True(t, time.Now().Before(deadline), "the claim neither finished nor waited on the apply row")
		time.Sleep(10 * time.Millisecond)
	}
	require.NoError(t, sweepTx.Commit())
	select {
	case err := <-claimed:
		require.NoError(t, err)
	case <-time.After(leaseStealRaceDeadline):
		require.FailNow(t, "the claim did not return after the sweep committed")
	}

	var attempt int
	require.NoError(t, store.db.QueryRowContext(ctx, `SELECT attempt FROM apply_operations WHERE id = ?`, operationID).Scan(&attempt))
	assert.Equal(t, 0, attempt, "an operation claimed under an apply the sweep failed spends no attempt")
}

// claimWaitsOnARowLock reports whether any session of the test database is
// blocked on a row lock. The claim is the only session that can be.
func claimWaitsOnARowLock(t *testing.T, db *sql.DB) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), leaseFenceProbeDeadline)
	defer cancel()
	var waiting int
	require.NoError(t, db.QueryRowContext(ctx, `
		SELECT count(*) FROM pg_stat_activity
		WHERE wait_event_type = 'Lock' AND datname = current_database()
	`).Scan(&waiting))
	return waiting > 0
}
