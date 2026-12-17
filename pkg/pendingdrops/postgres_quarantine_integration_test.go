//go:build integration

package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/testutil"
)

// pgMoveNow is when every PostgreSQL move in these tests is stamped.
var pgMoveNow = time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)

// postgresMoveIntent names the move of public.<table> by apply-drop into its
// first quarantine schema name, the way a PostgreSQL DROP names it.
func postgresMoveIntent(table string) QuarantinedTable {
	return QuarantinedTable{
		SchemaName:       "public",
		TableName:        table,
		QuarantineSchema: QuarantineSchemaName("public", table, pgMoveNow, 0),
		QuarantineTable:  table,
		DropID:           engine.PendingDropID("apply-drop", "public", table),
	}
}

// A PostgreSQL DROP of public.orders runs under the database's cleanup lock.
// Its intent lands in the quarantine log with the drop it belongs to before
// the move runs, and the log, which the move creates, has every column the
// MySQL log has.
func TestQuarantinePostgresRecordsTheIntentBeforeTheMove(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_move")
	intent := postgresMoveIntent("orders")

	var recordedBeforeMove string
	require.NoError(t, QuarantinePostgres(t.Context(), db, slog.Default(), "apply-drop", intent, pgMoveNow, func(ctx context.Context) error {
		return db.QueryRowContext(ctx, "SELECT drop_identifier FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1",
			intent.QuarantineSchema).Scan(&recordedBeforeMove)
	}))
	assert.Equal(t, intent.DropID, recordedBeforeMove, "the intent names its drop before the move runs")

	var status string
	var recorded bool
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT status, recorded FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1",
		intent.QuarantineSchema).Scan(&status, &recorded))
	assert.Equal(t, statusQuarantined, status)
	assert.False(t, recorded, "no control plane has recorded the copy yet")
}

// A settle fenced the move of public.orders for its drop before the move
// started: the apply that owned it had already settled. The move runs
// nothing and is refused, so the table stays where it is.
func TestQuarantinePostgresRefusesAFencedMove(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_fence")
	intent := postgresMoveIntent("orders")
	require.NoError(t, RecordPostgresQuarantine(t.Context(), db, slog.Default(), "apply-other", postgresMoveIntent("customers"), pgMoveNow))
	fence := QuarantineSchemaName("public", "orders", pgMoveNow.Add(-time.Minute), 0)
	_, err := db.ExecContext(t.Context(),
		"INSERT INTO _pending_drops.schemabot_quarantine_log (quarantine_schema, source_schema, source_table, apply_identifier, quarantined_at, drop_identifier, status)"+
			" VALUES ($1, 'public', 'orders', '', $2, $3, $4)",
		fence, pgMoveNow, intent.DropID, statusFenced)
	require.NoError(t, err)

	moved := false
	err = QuarantinePostgres(t.Context(), db, slog.Default(), "apply-drop", intent, pgMoveNow, func(context.Context) error {
		moved = true
		return nil
	})
	require.ErrorIs(t, err, ErrMoveFenced)
	refused, ok := errors.AsType[*RefusedError](err)
	require.True(t, ok)
	assert.Equal(t, fence, refused.Copy.Schema, "the refusal names the fence")
	assert.False(t, moved, "a fenced move runs nothing")
	assert.Equal(t, 0, countRecords(t, db, intent.QuarantineSchema), "a fenced move records no intent")
}

// A drop, restore or settle holds the database's cleanup lock past how long
// a move waits. The move is refused as a cleanup that is running, runs nothing, and
// records no intent.
func TestQuarantinePostgresWaitsForTheCleanupLock(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_lock")
	original := moveLockWait
	moveLockWait = 100 * time.Millisecond
	t.Cleanup(func() { moveLockWait = original })

	require.NoError(t, RecordPostgresQuarantine(t.Context(), db, slog.Default(), "apply-other", postgresMoveIntent("customers"), pgMoveNow),
		"an earlier move creates the log")
	holder, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(holder)
	acquired, err := namedlock.Postgres{}.Acquire(t.Context(), holder, serverLockName, 0)
	require.NoError(t, err)
	require.True(t, acquired)

	intent := postgresMoveIntent("orders")
	moved := false
	err = QuarantinePostgres(t.Context(), db, slog.Default(), "apply-drop", intent, pgMoveNow, func(context.Context) error {
		moved = true
		return nil
	})
	require.ErrorIs(t, err, ErrCleanupRunning)
	assert.False(t, moved, "a move that cannot take the lock runs nothing")
	assert.Equal(t, 0, countRecords(t, db, intent.QuarantineSchema))
}

// A quarantine log written by a release before drop identifiers, statuses and
// the recorded mark holds one record. The next move adds the columns and the
// drop identifier index, and gives the old record the drop identifier its own
// columns derive, so the copy it names is restorable by drop ID like any
// other.
func TestQuarantinePostgresUpgradesALogWrittenBeforeDropIdentifiers(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_upgrade")
	oldSchema := QuarantineSchemaName("public", "legacy_users", pgMoveNow.Add(-time.Hour), 0)
	_, err := db.ExecContext(t.Context(), `
		CREATE SCHEMA _pending_drops;
		CREATE TABLE _pending_drops.schemabot_quarantine_log (
		  quarantine_schema text PRIMARY KEY,
		  source_schema text NOT NULL,
		  source_table text NOT NULL,
		  apply_identifier text NOT NULL,
		  quarantined_at timestamptz NOT NULL)`)
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(),
		"INSERT INTO _pending_drops.schemabot_quarantine_log VALUES ($1, 'public', 'legacy_users', 'apply-old', $2)", oldSchema, pgMoveNow)
	require.NoError(t, err)

	require.NoError(t, RecordPostgresQuarantine(t.Context(), db, slog.Default(), "apply-drop", postgresMoveIntent("orders"), pgMoveNow))

	var dropID, status string
	var recorded bool
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT drop_identifier, status, recorded FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1",
		oldSchema).Scan(&dropID, &status, &recorded))
	assert.Equal(t, engine.PendingDropID("apply-old", "public", "legacy_users"), dropID)
	assert.Equal(t, statusQuarantined, status)
	assert.False(t, recorded)
	var indexed bool
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_indexes WHERE schemaname = '_pending_drops' AND indexname = $1)",
		postgresDropIdentifierIndex).Scan(&indexed))
	assert.True(t, indexed, "the drop identifier is indexed")
}

// countRecords counts the quarantine log records of a quarantine schema.
func countRecords(t *testing.T, db *sql.DB, quarantineSchema string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT count(*) FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1", quarantineSchema).Scan(&n))
	return n
}

// The session holding the cleanup lock ends while a move runs on another
// connection, as an idle_session_timeout or an operator's
// pg_terminate_backend would end it. The keepalive finds the lock gone and
// cancels the move, and the lock is free for the next caller.
func TestQuarantinePostgresCancelsTheMoveWhenItsLockIsLost(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_lock_lost")
	keepalive := postgresLockKeepalive
	postgresLockKeepalive = 100 * time.Millisecond
	t.Cleanup(func() { postgresLockKeepalive = keepalive })

	err := QuarantinePostgres(t.Context(), db, slog.Default(), "apply-drop", postgresMoveIntent("orders"), pgMoveNow, func(ctx context.Context) error {
		var terminated int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM (
			SELECT pg_terminate_backend(pid) FROM pg_catalog.pg_locks
			WHERE locktype = 'advisory' AND granted AND pid <> pg_backend_pid()
			  AND database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())) AS t`).Scan(&terminated); err != nil {
			return err
		}
		if terminated != 1 {
			return errors.New("the test found no session holding the cleanup lock to end")
		}
		select {
		case <-ctx.Done():
			return context.Cause(ctx)
		case <-time.After(pgLockLostDeadline):
			return errors.New("the move ran on after its cleanup lock was lost")
		}
	})
	require.ErrorIs(t, err, ErrCleanupLockLost)

	conn, release, err := takePostgresLock(t.Context(), db, slog.Default(), 0, "take the lock after it was lost")
	require.NoError(t, err, "the ended session freed the lock")
	require.NotNil(t, conn)
	release()
}

// The session holding the cleanup lock ends while a move runs, and the move
// returns before the keepalive's next check. The last check, made once the
// move returns, still finds the lock gone: a move that failed reports the
// lost lock with its own error, and one that committed is reported with a
// warning instead of passing as a move that ran under its lock.
func TestQuarantinePostgresChecksTheLockOnceTheMoveReturns(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_lock_last_check")
	keepalive := postgresLockKeepalive
	postgresLockKeepalive = time.Hour
	t.Cleanup(func() { postgresLockKeepalive = keepalive })

	endLockSession := func(ctx context.Context) error {
		var terminated int
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM (
			SELECT pg_terminate_backend(pid, 5000) FROM pg_catalog.pg_locks
			WHERE locktype = 'advisory' AND granted AND pid <> pg_backend_pid()
			  AND database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = current_database())) AS t`).Scan(&terminated); err != nil {
			return err
		}
		if terminated != 1 {
			return errors.New("the test found no session holding the cleanup lock to end")
		}
		return nil
	}

	t.Run("a failed move", func(t *testing.T) {
		moveFailed := errors.New("the move failed")
		err := QuarantinePostgres(t.Context(), db, slog.Default(), "apply-drop", postgresMoveIntent("orders"), pgMoveNow, func(ctx context.Context) error {
			if err := endLockSession(ctx); err != nil {
				return err
			}
			return moveFailed
		})
		require.ErrorIs(t, err, ErrCleanupLockLost)
		require.ErrorIs(t, err, moveFailed)
	})

	t.Run("a committed move", func(t *testing.T) {
		var logs strings.Builder
		logger := slog.New(slog.NewTextHandler(&logs, nil))
		err := QuarantinePostgres(t.Context(), db, logger, "apply-drop", postgresMoveIntent("payments"), pgMoveNow, endLockSession)
		require.NoError(t, err, "a move that committed landed whole")
		assert.Contains(t, logs.String(), "the cleanup lock was lost while a move ran, and the move committed anyway")
	})
}

// pgLockLostDeadline bounds how long a test waits for a lost lock to cancel
// the work it guards.
const pgLockLostDeadline = 30 * time.Second
