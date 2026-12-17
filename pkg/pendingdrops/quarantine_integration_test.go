//go:build integration

package pendingdrops

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/namedlock"
)

// operationDeadline bounds each operation a test waits on.
const operationDeadline = 30 * time.Second

// moveIntent names the move of schema.table for apply-drop, stamped now, the
// way a DROP phase names it before it records and renames.
func moveIntent(t *testing.T, schema, table string, now time.Time) []QuarantinedTable {
	t.Helper()
	moved, err := Destinations([]TableMove{{SchemaName: schema, TableName: table}}, now)
	require.NoError(t, err)
	moved[0].DropID = engine.PendingDropID("apply-drop", schema, table)
	return moved
}

// createMoveSource creates schema.table for a move to quarantine.
func createMoveSource(t *testing.T, db *sql.DB, schema, table string) {
	t.Helper()
	createRestoreSchema(t, db, schema)
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT PRIMARY KEY)", schema, table))
	require.NoError(t, err)
}

// A move a final settle fenced before it started renames nothing: the source
// table stays where it is and no copy lands, whether the settle wrote the
// fence or marked an intent an earlier attempt left.
func TestAFencedMoveRenamesNothing(t *testing.T) {
	t.Run("a fence the settle wrote", func(t *testing.T) {
		db := setupQuarantineTest(t)
		createMoveSource(t, db, "fence_written", "fence_orders")
		moved := moveIntent(t, "fence_written", "fence_orders", time.Now().UTC())
		settled, err := Settle(t.Context(), db, slog.Default(), settleRequest("fence_written", "fence_orders", moved[0].DropID, SettleFinal))
		require.NoError(t, err)
		require.True(t, settled.Fenced)

		_, err = Quarantine(t.Context(), db, slog.Default(), "apply-drop", moved, time.Now().UTC())
		require.ErrorIs(t, err, ErrMoveFenced)
		assert.True(t, tableExists(t, db, "fence_written", "fence_orders"), "the source table stays")
		assert.False(t, tableExists(t, db, Database, moved[0].QuarantineTable), "no copy lands")
		assert.Len(t, moveRecords(t, db, "fence_written", "fence_orders", moved[0].DropID), 1, "the move records no intent beside the fence")
	})

	t.Run("an intent a final settle fenced", func(t *testing.T) {
		db := setupQuarantineTest(t)
		dropID, _ := writeMoveIntent(t, db, "fence_intent", "fence_orders")
		settled, err := Settle(t.Context(), db, slog.Default(), settleRequest("fence_intent", "fence_orders", dropID, SettleFinal))
		require.NoError(t, err)
		require.True(t, settled.Fenced)

		replay := moveIntent(t, "fence_intent", "fence_orders", time.Now().UTC().Add(time.Second))
		_, err = Quarantine(t.Context(), db, slog.Default(), "apply-drop", replay, time.Now().UTC())
		require.ErrorIs(t, err, ErrMoveFenced, "a restarted data plane cannot rename after its apply settled")
		assert.True(t, tableExists(t, db, "fence_intent", "fence_orders"), "the source table stays")
		assert.False(t, tableExists(t, db, Database, replay[0].QuarantineTable), "no copy lands")
	})
}

// A move that cannot take the cleanup lock records no intent and renames
// nothing.
func TestAMoveWaitsForTheCleanupLock(t *testing.T) {
	original := moveLockWait
	moveLockWait = 100 * time.Millisecond
	t.Cleanup(func() { moveLockWait = original })
	db := setupQuarantineTest(t)
	createMoveSource(t, db, "move_locked", "move_orders")

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	acquired, err := namedlock.MySQL{}.Acquire(t.Context(), conn, serverLockName, 0)
	require.NoError(t, err)
	require.True(t, acquired, "a cleanup pass holds the lock")

	moved := moveIntent(t, "move_locked", "move_orders", time.Now().UTC())
	_, err = Quarantine(t.Context(), db, slog.Default(), "apply-drop", moved, time.Now().UTC())
	require.ErrorIs(t, err, ErrCleanupRunning)
	assert.True(t, tableExists(t, db, "move_locked", "move_orders"), "the source table stays")
	assert.False(t, tableExists(t, db, Database, LogTable), "no intent is recorded")
}

// A move holds the cleanup lock until its rename has ended. A settle that runs
// while the rename waits on a metadata lock cannot take the lock, so it never
// reads the source present and the copy absent mid-rename; once the rename
// lands, the settle records the copy.
func TestASettleWaitsOutARenameInFlight(t *testing.T) {
	original := restoreLockWait
	restoreLockWait = 200 * time.Millisecond
	t.Cleanup(func() { restoreLockWait = original })
	db := setupQuarantineTest(t)
	createMoveSource(t, db, "move_inflight", "move_orders")

	reader, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(reader)
	_, err = reader.ExecContext(t.Context(), "BEGIN")
	require.NoError(t, err)
	_, err = reader.ExecContext(t.Context(), "SELECT * FROM `move_inflight`.`move_orders`")
	require.NoError(t, err, "an open transaction holds a metadata lock on the source table")

	moved := moveIntent(t, "move_inflight", "move_orders", time.Now().UTC())
	// The move runs on a context the test bounds and cancels when it ends,
	// and the test waits for it, so a failed assertion never leaves it
	// holding the cleanup lock.
	moveCtx, cancelMove := context.WithTimeout(t.Context(), operationDeadline)
	done := make(chan error, 1)
	finished := make(chan struct{})
	t.Cleanup(func() {
		cancelMove()
		<-finished
	})
	go func() {
		defer close(finished)
		_, err := Quarantine(moveCtx, db, slog.Default(), "apply-drop", moved, time.Now().UTC())
		done <- err
	}()
	waitForRenameWaiting(t, db)

	_, err = Settle(t.Context(), db, slog.Default(), settleRequest("move_inflight", "move_orders", moved[0].DropID, SettleResume))
	require.ErrorIs(t, err, ErrCleanupRunning, "the move holds the lock while its rename waits")

	_, err = reader.ExecContext(t.Context(), "COMMIT")
	require.NoError(t, err)
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(operationDeadline):
		t.Fatal("the move did not finish after the metadata lock was released")
	}

	settled, err := Settle(t.Context(), db, slog.Default(), settleRequest("move_inflight", "move_orders", moved[0].DropID, SettleResume))
	require.NoError(t, err)
	assert.Equal(t, SettleMoved, settled.Outcome)
	assert.Equal(t, moved[0].QuarantineTable, settled.Copy.Table)
}

// waitForRenameWaiting waits until a RENAME TABLE is waiting on a metadata
// lock.
func waitForRenameWaiting(t *testing.T, db *sql.DB) {
	t.Helper()
	deadline := time.Now().Add(operationDeadline)
	for time.Now().Before(deadline) {
		var waiting int
		require.NoError(t, db.QueryRowContext(t.Context(),
			"SELECT COUNT(*) FROM information_schema.processlist WHERE info LIKE 'RENAME TABLE%' AND state LIKE 'Waiting for table metadata lock%'").Scan(&waiting))
		if waiting > 0 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no RENAME TABLE waited on a metadata lock")
}

// A move whose rename waits on a metadata lock that never comes gives up after
// its bounded wait instead of holding the server's cleanup lock with it. The
// table stays where it was, the move's intent stays recorded for a settle to
// resolve, and the next caller takes the cleanup lock straight away.
func TestAMoveGivesUpARenameThatWaitsTooLong(t *testing.T) {
	original := moveRenameLockWait
	moveRenameLockWait = time.Second
	t.Cleanup(func() { moveRenameLockWait = original })
	db := setupQuarantineTest(t)
	createMoveSource(t, db, "move_stuck", "move_orders")

	reader, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(reader)
	_, err = reader.ExecContext(t.Context(), "BEGIN")
	require.NoError(t, err)
	_, err = reader.ExecContext(t.Context(), "SELECT * FROM `move_stuck`.`move_orders`")
	require.NoError(t, err, "an open transaction holds a metadata lock on the source table")
	defer func() {
		_, err := reader.ExecContext(t.Context(), "ROLLBACK")
		assert.NoError(t, err)
	}()

	moved := moveIntent(t, "move_stuck", "move_orders", time.Now().UTC())
	recorded, err := Quarantine(t.Context(), db, slog.Default(), "apply-drop", moved, time.Now().UTC())
	require.ErrorContains(t, err, "Lock wait timeout exceeded")
	require.Len(t, recorded, 1, "the intent was recorded before the rename")
	assert.True(t, tableExists(t, db, "move_stuck", "move_orders"), "the source table stays")
	assert.False(t, tableExists(t, db, Database, moved[0].QuarantineTable), "nothing was moved")

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	acquired, err := namedlock.MySQL{}.Acquire(t.Context(), conn, serverLockName, 0)
	require.NoError(t, err)
	assert.True(t, acquired, "the move freed the cleanup lock")
	_, err = namedlock.MySQL{}.Release(t.Context(), conn, serverLockName)
	require.NoError(t, err)
}
