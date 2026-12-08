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

const testRetention = 7 * 24 * time.Hour

// cleanupLockHolder is another session holding one of the locks a drop or
// restore takes.
type cleanupLockHolder struct {
	name     string
	lockName func(database, environment string) string
}

// cleanupLockHolders are the two holders a drop or restore must wait out: a
// drop or restore that came through another database of the server, and a
// drop or restore through the same database, which a SchemaBot version that
// reaps from a background cleaner also takes.
func cleanupLockHolders() []cleanupLockHolder {
	return []cleanupLockHolder{
		{"another database holds the server lock", func(string, string) string { return ServerLockName }},
		{"another drop holds the database's lock", targetLockName},
	}
}

func shortenCleanupLockWait(t *testing.T) {
	t.Helper()
	original := cleanupLockWait
	cleanupLockWait = 100 * time.Millisecond
	t.Cleanup(func() { cleanupLockWait = original })
}

// holdLock takes the named lock on a session of its own for the rest of the
// test.
func holdLock(t *testing.T, db *sql.DB, name string) {
	t.Helper()
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(conn) })
	acquired, err := namedlock.MySQL{}.Acquire(t.Context(), conn, name, 0)
	require.NoError(t, err)
	require.True(t, acquired, "the other session holds %s", name)
}

// dropRequestFor is the request that drops the copy req restores.
func dropRequestFor(req RestoreRequest) DropRequest {
	return DropRequest{Database: req.Database, Environment: req.Environment, Table: req.Table, DropID: req.DropID, Retention: testRetention}
}

// An expired copy is dropped with its log record, and the drop deletes the
// record of a copy whose rename never landed once that record is past
// retention too.
func TestDropDropsAnExpiredCopyAndItsRecord(t *testing.T) {
	db := setupPendingDropsTest(t)
	expired := time.Now().UTC().Add(-testRetention - time.Hour)
	req := quarantineTestTableAt(t, db, "drop_expired", expired)
	unlanded := recordQuarantine(t, db, "apply-unlanded", "drop_unlanded", expired.Add(-time.Minute))

	result, err := Drop(t.Context(), db, slog.Default(), dropRequestFor(req))
	require.NoError(t, err)
	assert.Equal(t, req.Table, result.Copy.Table)
	assert.Equal(t, req.DropID, result.Copy.DropID)
	assert.Equal(t, "testdb", result.Copy.SourceSchema)
	assert.Equal(t, "drop_expired", result.Copy.SourceTable)
	assert.Equal(t, "apply-restore", result.Copy.ApplyIdentifier)
	assert.False(t, result.LogRecordKept)
	assert.Equal(t, 1, result.PrunedRecords, "the record of the copy whose rename never landed is deleted")
	assert.False(t, tableExists(t, db, Database, req.Table), "the copy is dropped")
	assert.False(t, logRecordExists(t, db, req.Table), "its record is deleted")
	assert.False(t, logRecordExists(t, db, unlanded))
}

// A copy the log has no record of is dropped once it expires, as the cleaner
// drops it, when the request names no drop ID.
func TestDropDropsAnExpiredUnrecordedCopy(t *testing.T) {
	db := setupPendingDropsTest(t)
	name := createQuarantinedTable(t, db, "drop_unrecorded", time.Now().UTC().Add(-testRetention-time.Hour))

	result, err := Drop(t.Context(), db, slog.Default(), DropRequest{
		Database: "shop", Environment: "staging", Table: name, Retention: testRetention,
	})
	require.NoError(t, err)
	assert.Empty(t, result.Copy.DropID)
	assert.Empty(t, result.Copy.SourceTable)
	assert.False(t, tableExists(t, db, Database, name))
}

// makeQuarantineLogReadOnly replaces the quarantine log with a view over the
// same records that refuses deletes, as a log the account can read but not
// write does.
func makeQuarantineLogReadOnly(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, stmt := range []string{
		fmt.Sprintf("RENAME TABLE `%s`.`%s` TO `%s`.`log_base`", Database, LogTable, Database),
		fmt.Sprintf("CREATE VIEW `%s`.`%s` AS SELECT DISTINCT * FROM `%s`.`log_base`", Database, LogTable, Database),
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
}

// A drop that can read the quarantine log but not write it still drops the
// expired copy, and reports that the copy's record was kept so the caller can
// say a later drop deletes it.
func TestDropReportsALogRecordItCannotDelete(t *testing.T) {
	db := setupPendingDropsTest(t)
	req := quarantineTestTableAt(t, db, "drop_read_only_log", time.Now().UTC().Add(-testRetention-time.Hour))
	makeQuarantineLogReadOnly(t, db)

	result, err := Drop(t.Context(), db, slog.Default(), dropRequestFor(req))
	require.NoError(t, err)
	assert.True(t, result.LogRecordKept)
	assert.False(t, tableExists(t, db, Database, req.Table), "the copy is still dropped")
	assert.True(t, logRecordExists(t, db, req.Table), "the record the drop could not delete is still there")
}

// Every refusal leaves the copy and its record where they are.
func TestDropRefusals(t *testing.T) {
	t.Run("the copy is gone", func(t *testing.T) {
		db := setupPendingDropsTest(t)
		_, err := Drop(t.Context(), db, slog.Default(), DropRequest{
			Database: "shop", Environment: "staging", Table: TableName("testdb", "drop_gone", time.Now().UTC().Add(-testRetention-time.Hour)), Retention: testRetention,
		})
		require.ErrorIs(t, err, ErrCopyNotFound)
	})

	t.Run("the record holds another drop ID", func(t *testing.T) {
		db := setupPendingDropsTest(t)
		req := dropRequestFor(quarantineTestTableAt(t, db, "drop_reissued", time.Now().UTC().Add(-testRetention-time.Hour)))
		req.DropID = "drop-0000000000000000"

		_, err := Drop(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrRecordChanged)
		assert.True(t, tableExists(t, db, Database, req.Table))
		assert.True(t, logRecordExists(t, db, req.Table))
	})

	t.Run("an unrecorded copy is named with a drop ID", func(t *testing.T) {
		db := setupPendingDropsTest(t)
		name := createQuarantinedTable(t, db, "drop_unrecorded_id", time.Now().UTC().Add(-testRetention-time.Hour))

		_, err := Drop(t.Context(), db, slog.Default(), DropRequest{
			Database: "shop", Environment: "staging", Table: name, DropID: "drop-3e9b0c7d21a4f586", Retention: testRetention,
		})
		require.ErrorIs(t, err, ErrRecordChanged)
		assert.True(t, tableExists(t, db, Database, name))
	})

	t.Run("the copy is younger than the retention", func(t *testing.T) {
		db := setupPendingDropsTest(t)
		req := dropRequestFor(quarantineTestTableAt(t, db, "drop_young", time.Now().UTC().Add(-testRetention+time.Hour)))

		_, err := Drop(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, ErrCopyNotExpired)
		assert.True(t, tableExists(t, db, Database, req.Table))
		assert.True(t, logRecordExists(t, db, req.Table))
	})

	t.Run("the copy's name has no quarantine time", func(t *testing.T) {
		db := setupPendingDropsTest(t)
		createUnparseableQuarantineTable(t, db, "hand_moved_orders")

		_, err := Drop(t.Context(), db, slog.Default(), DropRequest{
			Database: "shop", Environment: "staging", Table: "hand_moved_orders", Retention: testRetention,
		})
		require.ErrorIs(t, err, ErrCopyAgeUnknown)
		assert.True(t, tableExists(t, db, Database, "hand_moved_orders"))
	})

	for _, held := range cleanupLockHolders() {
		t.Run(held.name, func(t *testing.T) {
			shortenCleanupLockWait(t)
			db := setupPendingDropsTest(t)
			req := dropRequestFor(quarantineTestTableAt(t, db, "drop_locked", time.Now().UTC().Add(-testRetention-time.Hour)))
			holdLock(t, db, held.lockName(req.Database, req.Environment))

			_, err := Drop(t.Context(), db, slog.Default(), req)
			require.ErrorIs(t, err, ErrCleanupRunning)
			assert.True(t, tableExists(t, db, Database, req.Table))
			assert.True(t, logRecordExists(t, db, req.Table))
		})
	}
}
