//go:build integration

package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/block/spirit/pkg/dbconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/namedlock"
)

// failingReleaseLocker takes the lock like MySQL does, but its release fails
// without releasing anything.
type failingReleaseLocker struct {
	namedlock.MySQL
}

func (failingReleaseLocker) Release(context.Context, *sql.Conn, string) (bool, error) {
	return false, errors.New("release failed")
}

// A release that fails leaves the lock on its session. The connection is
// discarded rather than returned to the pool, so the session ends and the
// next cleaner can take the lock.
func TestAFailedReleaseFreesTheLockWithItsSession(t *testing.T) {
	db := setupQuarantineTest(t)
	locker := failingReleaseLocker{}

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	acquired, err := locker.Acquire(t.Context(), conn, serverLockName, 0)
	require.NoError(t, err)
	require.True(t, acquired)

	releaseServerLock(t.Context(), slog.Default(), conn, locker, serverLockName, "operation", "test")
	closeLockConn(slog.Default(), conn)

	deadline := time.Now().Add(operationDeadline)
	for {
		var free sql.NullInt64
		require.NoError(t, db.QueryRowContext(t.Context(), "SELECT IS_FREE_LOCK(?)", serverLockName).Scan(&free))
		if free.Valid && free.Int64 == 1 {
			break
		}
		require.True(t, time.Now().Before(deadline), "the cleanup lock is still held after its session was discarded")
		time.Sleep(50 * time.Millisecond)
	}
}

// When a cancelled statement's session cannot be confirmed stopped, the
// error names the session and says the statement may still be running, so
// the caller reports work that may still hold the target.
func TestACancelledStatementWhoseKillFailsSaysItMayStillRun(t *testing.T) {
	original := killLockedSession
	killLockedSession = func(context.Context, *sql.DB, int) error { return errors.New("kill failed") }
	t.Cleanup(func() { killLockedSession = original })
	db := setupQuarantineTest(t)

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer closeLockConn(slog.Default(), conn)
	session, err := newLockedSession(t.Context(), db, conn, slog.Default())
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err = session.exec(ctx, "DO SLEEP(2)")

	var cancelled *dbconn.CancelledStatementError
	require.ErrorAs(t, err, &cancelled)
	assert.Equal(t, session.connID, cancelled.ConnID)
	require.ErrorIs(t, err, dbconn.ErrCancelledStatementMayStillRun)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
