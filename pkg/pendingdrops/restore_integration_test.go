//go:build integration

package pendingdrops

import (
	"database/sql"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/namedlock"
)

// quarantineTestTable creates testdb.<table> holding one row and quarantines it
// the way a DROP phase does: record, then rename. It returns the request that
// restores it.
func quarantineTestTable(t *testing.T, db *sql.DB, table string) RestoreRequest {
	t.Helper()
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("DROP TABLE IF EXISTS `testdb`.`%s`", table))
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `testdb`.`%s` (id INT PRIMARY KEY, note VARCHAR(20))", table))
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), fmt.Sprintf("INSERT INTO `testdb`.`%s` VALUES (7, 'kept')", table))
	require.NoError(t, err)

	now := time.Now().UTC()
	moved, err := Destinations([]TableMove{{SchemaName: "testdb", TableName: table}}, now)
	require.NoError(t, err)
	recorded := recordQuarantines(t, db, "apply-restore", moved, now)
	require.NoError(t, MoveTablesTo(t.Context(), db, slog.Default(), moved))
	return RestoreRequest{
		Database: "shop", Environment: "staging", Table: moved[0].QuarantineTable,
		SourceSchema: "testdb", SourceTable: table, ApplyIdentifier: "apply-restore", DropID: recorded[0].DropID,
	}
}

func tableExists(t *testing.T, db *sql.DB, schema, table string) bool {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?", schema, table).Scan(&n))
	return n > 0
}

func logRecordExists(t *testing.T, db *sql.DB, quarantineTable string) bool {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", quarantineTable).Scan(&n))
	return n > 0
}

// An operator restores a dropped table from the quarantine. The table comes
// back under its own name with its rows, and its quarantine log record goes,
// so the quarantine no longer lists it.
func TestRestoreRenamesTheCopyBackWithItsRows(t *testing.T) {
	db := setupCleanerTest(t)
	req := quarantineTestTable(t, db, "restore_orders")

	result, err := Restore(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	assert.Equal(t, req.Table, result.Copy.Table)
	assert.Equal(t, "restore_orders", result.Copy.SourceTable)
	assert.Equal(t, "apply-restore", result.Copy.ApplyIdentifier)
	assert.False(t, result.LogRecordKept)

	var note string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT note FROM `testdb`.`restore_orders` WHERE id = 7").Scan(&note))
	assert.Equal(t, "kept", note, "the restored table keeps its rows")
	assert.False(t, tableExists(t, db, Database, req.Table), "the copy left the quarantine")
	assert.False(t, logRecordExists(t, db, req.Table), "the record of the restored copy is deleted")

	copies, err := List(t.Context(), db)
	require.NoError(t, err)
	assert.Empty(t, copies)
}

// A restore refuses, and changes nothing, whenever renaming the copy back
// would be unsafe or would not give the operator the table they asked for.
func TestRestoreRefusals(t *testing.T) {
	t.Run("a table already holds the source name", func(t *testing.T) {
		db := setupCleanerTest(t)
		req := quarantineTestTable(t, db, "restore_users")
		_, err := db.ExecContext(t.Context(), "CREATE TABLE `testdb`.`restore_users` (id INT PRIMARY KEY)")
		require.NoError(t, err, "a plan re-created the table empty")

		_, err = Restore(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrSourceTableExists)
		assert.True(t, tableExists(t, db, Database, req.Table), "the copy stays quarantined")
		assert.True(t, logRecordExists(t, db, req.Table), "its record stays")
	})

	t.Run("the copy is not in the quarantine", func(t *testing.T) {
		db := setupCleanerTest(t)
		req := quarantineTestTable(t, db, "restore_gone")
		_, err := db.ExecContext(t.Context(), fmt.Sprintf("DROP TABLE `%s`.`%s`", Database, req.Table))
		require.NoError(t, err, "the cleaner dropped the copy")

		_, err = Restore(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrCopyNotFound)
		assert.False(t, tableExists(t, db, "testdb", "restore_gone"))
	})

	t.Run("the copy has no record", func(t *testing.T) {
		db := setupCleanerTest(t)
		name := createQuarantinedTable(t, db, "_restore_new", time.Now().UTC())

		_, err := Restore(t.Context(), db, slog.Default(), RestoreRequest{
			Database: "shop", Environment: "staging", Table: name, SourceSchema: "testdb", SourceTable: "_restore_new",
		})
		require.ErrorIs(t, err, ErrCopyNotRecorded)
		assert.True(t, tableExists(t, db, Database, name))
	})

	t.Run("the record names another source", func(t *testing.T) {
		db := setupCleanerTest(t)
		req := quarantineTestTable(t, db, "restore_items")
		req.SourceTable = "restore_other"

		_, err := Restore(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrRecordChanged)
		assert.False(t, tableExists(t, db, "testdb", "restore_other"))
		assert.True(t, tableExists(t, db, Database, req.Table))
	})

	t.Run("the copy is what a cancelled schema change left", func(t *testing.T) {
		db := setupCleanerTest(t)
		_, err := db.ExecContext(t.Context(), "CREATE TABLE `testdb`.`_restore_cancel_new` (id INT PRIMARY KEY)")
		require.NoError(t, err)
		now := time.Now().UTC()
		moved, err := Destinations([]TableMove{{SchemaName: "testdb", TableName: "_restore_cancel_new"}}, now)
		require.NoError(t, err)
		_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-cancelled", ReasonCancel, moved, now)
		require.NoError(t, err)
		require.NoError(t, MoveTablesTo(t.Context(), db, slog.Default(), moved))

		copies, err := List(t.Context(), db)
		require.NoError(t, err)
		require.Len(t, copies, 1)
		assert.Equal(t, ReasonCancel, copies[0].Reason, "the list says a cancelled change left the copy")
		assert.Equal(t, "apply-cancelled", copies[0].ApplyIdentifier)

		_, err = Restore(t.Context(), db, slog.Default(), RestoreRequest{
			Database: "shop", Environment: "staging", Table: moved[0].QuarantineTable,
			SourceSchema: "testdb", SourceTable: "_restore_cancel_new", ApplyIdentifier: "apply-cancelled",
		})
		require.ErrorIs(t, err, ErrCancelledCopy)
		assert.True(t, tableExists(t, db, Database, moved[0].QuarantineTable), "the copy stays quarantined")
		assert.False(t, tableExists(t, db, "testdb", "_restore_cancel_new"))
		assert.True(t, logRecordExists(t, db, moved[0].QuarantineTable), "its record stays")
	})

	t.Run("the record holds another drop ID", func(t *testing.T) {
		db := setupCleanerTest(t)
		req := quarantineTestTable(t, db, "restore_reissued")
		req.DropID = "drop-0000000000000000"

		_, err := Restore(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrRecordChanged)
		assert.True(t, tableExists(t, db, Database, req.Table), "the copy stays quarantined")
		assert.False(t, tableExists(t, db, "testdb", "restore_reissued"))
	})

	t.Run("the source schema is gone", func(t *testing.T) {
		db := setupCleanerTest(t)
		_, err := db.ExecContext(t.Context(), "CREATE DATABASE IF NOT EXISTS `restore_gone_schema`")
		require.NoError(t, err)
		now := time.Now().UTC()
		moved, err := Destinations([]TableMove{{SchemaName: "restore_gone_schema", TableName: "t"}}, now)
		require.NoError(t, err)
		recordQuarantines(t, db, "apply-restore", moved, now)
		_, err = db.ExecContext(t.Context(), "CREATE TABLE `restore_gone_schema`.`t` (id INT PRIMARY KEY)")
		require.NoError(t, err)
		require.NoError(t, MoveTablesTo(t.Context(), db, slog.Default(), moved))
		_, err = db.ExecContext(t.Context(), "DROP DATABASE `restore_gone_schema`")
		require.NoError(t, err)

		_, err = Restore(t.Context(), db, slog.Default(), RestoreRequest{
			Database: "shop", Environment: "staging", Table: moved[0].QuarantineTable,
			SourceSchema: "restore_gone_schema", SourceTable: "t", ApplyIdentifier: "apply-restore",
		})
		require.ErrorIs(t, err, ErrSourceSchemaMissing)
		assert.True(t, tableExists(t, db, Database, moved[0].QuarantineTable))
	})

	t.Run("a cleanup pass holds the lock", func(t *testing.T) {
		original := restoreLockWait
		restoreLockWait = 100 * time.Millisecond
		t.Cleanup(func() { restoreLockWait = original })
		db := setupCleanerTest(t)
		req := quarantineTestTable(t, db, "restore_locked")

		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer utils.CloseAndLog(conn)
		lockName := targetLockName(Target{Database: req.Database, Environment: req.Environment})
		acquired, err := namedlock.MySQL{}.Acquire(t.Context(), conn, lockName, 0)
		require.NoError(t, err)
		require.True(t, acquired, "the cleaner holds the lock")

		_, err = Restore(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrCleanupRunning)
		assert.True(t, tableExists(t, db, Database, req.Table))
		assert.False(t, tableExists(t, db, "testdb", "restore_locked"))
	})
}
