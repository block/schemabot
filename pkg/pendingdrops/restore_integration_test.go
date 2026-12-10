//go:build integration

package pendingdrops

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/namedlock"
)

// quarantineDrop creates table, holding one row, in each schema and
// quarantines them the way the DROP phase of one apply does on a server that
// holds several targets' schemas: record, then rename, with every copy given
// the drop ID of that apply's table. It returns the drop ID and each copy's
// name by source schema.
func quarantineDrop(t *testing.T, db *sql.DB, table string, schemas ...string) (string, map[string]string) {
	t.Helper()
	dropID := engine.PendingDropID("apply-restore", "shop", table)
	moves := make([]TableMove, 0, len(schemas))
	for _, schema := range schemas {
		createRestoreSchema(t, db, schema)
		_, err := db.ExecContext(t.Context(), fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`%s`", schema, table))
		require.NoError(t, err)
		_, err = db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT PRIMARY KEY, note VARCHAR(64))", schema, table))
		require.NoError(t, err)
		_, err = db.ExecContext(t.Context(), fmt.Sprintf("INSERT INTO `%s`.`%s` VALUES (7, 'kept in %s')", schema, table, schema))
		require.NoError(t, err)
		moves = append(moves, TableMove{SchemaName: schema, TableName: table})
	}
	now := time.Now().UTC()
	moved, err := Destinations(moves, now)
	require.NoError(t, err)
	for i := range moved {
		moved[i].DropID = dropID
	}
	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-restore", moved, now)
	require.NoError(t, err)
	require.NoError(t, MoveTablesTo(t.Context(), db, slog.Default(), moved))
	copies := make(map[string]string, len(moved))
	for _, copied := range moved {
		copies[copied.SchemaName] = copied.QuarantineTable
	}
	return dropID, copies
}

// createRestoreSchema creates a source schema a test drops tables from, and
// drops it when the test ends.
func createRestoreSchema(t *testing.T, db *sql.DB, schema string) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", schema))
	require.NoError(t, err)
	if schema == "testdb" {
		return
	}
	t.Cleanup(func() {
		_, err := db.ExecContext(context.WithoutCancel(t.Context()), fmt.Sprintf("DROP DATABASE IF EXISTS `%s`", schema))
		assert.NoError(t, err)
	})
}

func restoreRequest(dropID string) RestoreRequest {
	return RestoreRequest{Database: "shop", Environment: "staging", DropID: dropID}
}

// checkThenRestore checks the drop the way a caller does, then restores the
// copies the check returned.
func checkThenRestore(t *testing.T, db *sql.DB, req RestoreRequest) (*RestoreResult, error) {
	t.Helper()
	req.CheckOnly = true
	checked, err := Restore(t.Context(), db, slog.Default(), req)
	if err != nil {
		return nil, err
	}
	req.CheckOnly = false
	req.Tables = copyTables(checked.Copies)
	return Restore(t.Context(), db, slog.Default(), req)
}

func copyTables(copies []Copy) []string {
	tables := make([]string, 0, len(copies))
	for _, copied := range copies {
		tables = append(tables, copied.Table)
	}
	return tables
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

func restoredNote(t *testing.T, db *sql.DB, schema, table string) string {
	t.Helper()
	var note string
	require.NoError(t, db.QueryRowContext(t.Context(), fmt.Sprintf("SELECT note FROM `%s`.`%s` WHERE id = 7", schema, table)).Scan(&note))
	return note
}

// refusedCopy returns the copy a refusal is about.
func refusedCopy(t *testing.T, err error) Copy {
	t.Helper()
	var refused *RefusedError
	require.ErrorAs(t, err, &refused)
	return refused.Copy
}

// An operator restores a drop on a server that holds two targets' schemas.
// The check lists both copies and changes nothing. The restore then brings
// both tables back under their own names with their rows, and deletes their
// quarantine log records, so the quarantine no longer lists them.
func TestRestoreChecksThenRenamesEveryCopyOfTheDrop(t *testing.T) {
	db := setupCleanerTest(t)
	dropID, copies := quarantineDrop(t, db, "restore_orders", "restore_eu", "restore_us")

	checked, err := Restore(t.Context(), db, slog.Default(), RestoreRequest{Database: "shop", Environment: "staging", DropID: dropID, CheckOnly: true})
	require.NoError(t, err)
	require.Len(t, checked.Copies, 2)
	assert.ElementsMatch(t, []string{copies["restore_eu"], copies["restore_us"]}, copyTables(checked.Copies))
	for _, copied := range checked.Copies {
		assert.Equal(t, dropID, copied.DropID)
		assert.Equal(t, "restore_orders", copied.SourceTable)
		assert.Equal(t, "apply-restore", copied.ApplyIdentifier)
		assert.True(t, tableExists(t, db, Database, copied.Table), "a check renames nothing")
	}

	req := restoreRequest(dropID)
	req.Tables = copyTables(checked.Copies)
	result, err := Restore(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	assert.False(t, result.Incomplete)
	assert.Empty(t, result.LogRecordsKept)
	assert.ElementsMatch(t, req.Tables, copyTables(result.Copies))
	for schema, table := range copies {
		assert.Equal(t, "kept in "+schema, restoredNote(t, db, schema, "restore_orders"), "the restored table keeps its rows")
		assert.False(t, tableExists(t, db, Database, table), "the copy left the quarantine")
		assert.False(t, logRecordExists(t, db, table), "the record of the restored copy is deleted")
	}
	listed, err := List(t.Context(), db)
	require.NoError(t, err)
	assert.Empty(t, listed)
}

// A target with schema overrides restores only into the schemas it serves. A
// copy of the same drop from another target's schema on the same server is
// left for that target's restore.
func TestRestoreLeavesCopiesFromSchemasItDoesNotCover(t *testing.T) {
	db := setupCleanerTest(t)
	dropID, copies := quarantineDrop(t, db, "restore_items", "restore_eu", "restore_us")

	req := restoreRequest(dropID)
	req.Schemas = []string{"restore_eu"}
	result, err := checkThenRestore(t, db, req)
	require.NoError(t, err)
	assert.Equal(t, []string{copies["restore_eu"]}, copyTables(result.Copies))
	assert.True(t, tableExists(t, db, "restore_eu", "restore_items"))
	assert.False(t, tableExists(t, db, "restore_us", "restore_items"))
	assert.True(t, tableExists(t, db, Database, copies["restore_us"]), "the other target's copy stays quarantined")
	assert.True(t, logRecordExists(t, db, copies["restore_us"]))
}

// A restore refuses, and changes nothing on any schema, whenever renaming one
// copy back would be unsafe or would not give the operator the tables they
// checked.
func TestRestoreRefusals(t *testing.T) {
	t.Run("a table already holds a source name", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, copies := quarantineDrop(t, db, "restore_users", "restore_eu", "restore_us")
		_, err := db.ExecContext(t.Context(), "CREATE TABLE `restore_us`.`restore_users` (id INT PRIMARY KEY)")
		require.NoError(t, err, "a plan re-created the table empty on one target")

		_, err = checkThenRestore(t, db, restoreRequest(dropID))
		require.ErrorIs(t, err, ErrSourceTableExists)
		assert.Equal(t, copies["restore_us"], refusedCopy(t, err).Table)
		assert.False(t, tableExists(t, db, "restore_eu", "restore_users"), "the other copy is not restored either")
		for _, table := range copies {
			assert.True(t, tableExists(t, db, Database, table), "the copies stay quarantined")
			assert.True(t, logRecordExists(t, db, table), "their records stay")
		}
	})

	t.Run("the server holds no copy of the drop", func(t *testing.T) {
		db := setupCleanerTest(t)
		quarantineDrop(t, db, "restore_kept", "testdb")

		_, err := checkThenRestore(t, db, restoreRequest(engine.PendingDropID("apply-other", "shop", "restore_kept")))
		require.ErrorIs(t, err, ErrCopyNotFound)
		assert.Empty(t, refusedCopy(t, err).Table)
		assert.False(t, tableExists(t, db, "testdb", "restore_kept"))
	})

	t.Run("the copies are not the ones checked", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, copies := quarantineDrop(t, db, "restore_lines", "restore_eu", "restore_us")

		req := restoreRequest(dropID)
		req.Tables = []string{copies["restore_eu"]}
		_, err := Restore(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrCopyChanged, "a copy no check saw")
		assert.Equal(t, copies["restore_us"], refusedCopy(t, err).Table)

		req.Tables = []string{copies["restore_eu"], copies["restore_us"], "20261208143022123_restore_lines"}
		_, err = Restore(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrCopyChanged, "a checked copy that is gone")

		assert.False(t, tableExists(t, db, "restore_eu", "restore_lines"))
		assert.False(t, tableExists(t, db, "restore_us", "restore_lines"))
	})

	t.Run("one schema holds two copies of the drop", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, _ := quarantineDrop(t, db, "restore_twice", "testdb")
		// An earlier attempt of the same apply quarantined the table too.
		earlier := time.Now().UTC().Add(-time.Hour)
		name := createQuarantinedTable(t, db, "restore_twice", earlier)
		_, err := RecordQuarantines(t.Context(), db, slog.Default(), "apply-restore", []QuarantinedTable{{
			SchemaName: "testdb", TableName: "restore_twice", QuarantineTable: name, DropID: dropID,
		}}, earlier)
		require.NoError(t, err)

		_, err = checkThenRestore(t, db, restoreRequest(dropID))
		require.ErrorIs(t, err, ErrDuplicateCopies)
		assert.Equal(t, "testdb", refusedCopy(t, err).SourceSchema)
		assert.False(t, tableExists(t, db, "testdb", "restore_twice"))
	})

	t.Run("a source schema is gone", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, copies := quarantineDrop(t, db, "restore_t", "restore_gone_schema")
		_, err := db.ExecContext(t.Context(), "DROP DATABASE `restore_gone_schema`")
		require.NoError(t, err)

		_, err = checkThenRestore(t, db, restoreRequest(dropID))
		require.ErrorIs(t, err, ErrSourceSchemaMissing)
		assert.Equal(t, copies["restore_gone_schema"], refusedCopy(t, err).Table)
		assert.True(t, tableExists(t, db, Database, copies["restore_gone_schema"]))
	})

	t.Run("a cleanup pass holds the lock", func(t *testing.T) {
		original := restoreLockWait
		restoreLockWait = 100 * time.Millisecond
		t.Cleanup(func() { restoreLockWait = original })
		db := setupCleanerTest(t)
		dropID, _ := quarantineDrop(t, db, "restore_locked", "testdb")
		req := restoreRequest(dropID)

		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer utils.CloseAndLog(conn)
		lockName := targetLockName(Target{Database: req.Database, Environment: req.Environment})
		acquired, err := namedlock.MySQL{}.Acquire(t.Context(), conn, lockName, 0)
		require.NoError(t, err)
		require.True(t, acquired, "the cleaner holds the lock")

		req.CheckOnly = true
		_, err = Restore(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrCleanupRunning)
		assert.False(t, tableExists(t, db, "testdb", "restore_locked"))
	})
}

// A rename that fails after the checks passed leaves the copies already
// renamed restored and the rest quarantined, and says which one failed. A
// retry checks and restores what is left.
func TestRestoreStopsAtAFailedRenameAndARetryFinishes(t *testing.T) {
	db := setupCleanerTest(t)
	dropID, copies := quarantineDrop(t, db, "restore_halves", "restore_eu", "restore_us")
	tables := slices.Sorted(func(yield func(string) bool) {
		for _, table := range copies {
			if !yield(table) {
				return
			}
		}
	})
	first, last := tables[0], tables[1]

	// A reader holding the last copy open keeps its rename waiting on the
	// table's metadata lock until the restore's deadline kills it.
	reader, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(reader)
	_, err = reader.ExecContext(t.Context(), "BEGIN")
	require.NoError(t, err)
	_, err = reader.ExecContext(t.Context(), fmt.Sprintf("SELECT * FROM `%s`.`%s`", Database, last))
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	req := restoreRequest(dropID)
	req.Tables = tables
	result, err := Restore(ctx, db, slog.Default(), req)
	require.Error(t, err)
	require.NotNil(t, result)
	assert.True(t, result.Incomplete)
	assert.Equal(t, last, result.Failed.Table)
	assert.Equal(t, []string{first}, copyTables(result.Copies))
	assert.False(t, tableExists(t, db, Database, first), "the first copy stays restored")
	assert.True(t, tableExists(t, db, Database, last), "the last copy stays quarantined")
	assert.True(t, logRecordExists(t, db, last))

	_, err = reader.ExecContext(t.Context(), "ROLLBACK")
	require.NoError(t, err)
	retried, err := checkThenRestore(t, db, restoreRequest(dropID))
	require.NoError(t, err)
	assert.Equal(t, []string{last}, copyTables(retried.Copies))
	for schema := range copies {
		assert.True(t, tableExists(t, db, schema, "restore_halves"))
	}
}

// Every target that reaches one server reports the same identity for it, so
// a caller restoring across targets can tell when two of them share it.
func TestServerIdentityIsTheSameThroughEveryConnection(t *testing.T) {
	db := setupCleanerTest(t)
	first, err := ServerIdentity(t.Context(), db)
	require.NoError(t, err)
	require.NotEmpty(t, first)
	other, err := sql.Open("block-mysql", sharedDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(other)
	second, err := ServerIdentity(t.Context(), other)
	require.NoError(t, err)
	assert.Equal(t, first, second)
}
