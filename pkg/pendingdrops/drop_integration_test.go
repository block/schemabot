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

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/namedlock"
)

// dropRetention is the retention the drop tests run under. Copies made a day
// ago are past it and copies made now are not.
const dropRetention = time.Hour

// quarantineRecordedCopy creates schema.table, quarantines it the way a DROP
// phase does with the copy named for at, and marks its record recorded the way
// a control plane's settle does. It returns the drop ID and the copy's name.
func quarantineRecordedCopy(t *testing.T, db *sql.DB, schema, table string, at time.Time) (string, string) {
	t.Helper()
	dropID, name := quarantineCopyAt(t, db, schema, table, at)
	_, err := db.ExecContext(t.Context(),
		"UPDATE `"+Database+"`.`"+LogTable+"` SET `"+recordedColumn+"` = 1 WHERE quarantine_table = ?", name)
	require.NoError(t, err)
	return dropID, name
}

// quarantineCopyAt quarantines schema.table with the copy named for at and
// leaves its record unrecorded.
func quarantineCopyAt(t *testing.T, db *sql.DB, schema, table string, at time.Time) (string, string) {
	t.Helper()
	createRestoreSchema(t, db, schema)
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT PRIMARY KEY)", schema, table))
	require.NoError(t, err)
	dropID := engine.PendingDropID("apply-drop", schema, table)
	moved, err := Destinations([]TableMove{{SchemaName: schema, TableName: table}}, at)
	require.NoError(t, err)
	moved[0].DropID = dropID
	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-drop", moved, at)
	require.NoError(t, err)
	require.NoError(t, MoveTablesTo(t.Context(), db, slog.Default(), moved))
	return dropID, moved[0].QuarantineTable
}

func dropRequest(schema, table, dropID string) DropRequest {
	return DropRequest{
		Database:     "shop",
		Environment:  "staging",
		SourceSchema: schema,
		Table:        table,
		DropID:       dropID,
		Retention:    dropRetention,
		Cleanup:      CleanupDrops,
	}
}

func dayAgo() time.Time { return time.Now().UTC().Add(-24 * time.Hour) }

// An expired copy a control plane recorded is dropped, and its record says so,
// so a retry after a lost response learns the drop landed instead of finding
// no copy.
func TestDropRemovesAnExpiredRecordedCopy(t *testing.T) {
	db := setupCleanerTest(t)
	dropID, name := quarantineRecordedCopy(t, db, "drop_eu", "drop_users", dayAgo())

	result, err := Drop(t.Context(), db, slog.Default(), dropRequest("drop_eu", name, dropID))
	require.NoError(t, err)
	assert.False(t, result.AlreadyDropped)
	assert.False(t, result.LogRecordKept)
	assert.Equal(t, name, result.Copy.Table)
	assert.Equal(t, "drop_eu", result.Copy.SourceSchema)
	assert.Equal(t, "drop_users", result.Copy.SourceTable)
	assert.Equal(t, "apply-drop", result.Copy.ApplyIdentifier)
	assert.Equal(t, dropID, result.Copy.DropID)
	assert.False(t, tableExists(t, db, Database, name))
	assert.Equal(t, statusDropped, recordedStatus(t, db, name))

	retry, err := Drop(t.Context(), db, slog.Default(), dropRequest("drop_eu", name, dropID))
	require.NoError(t, err)
	assert.True(t, retry.AlreadyDropped)
	assert.Equal(t, name, retry.Copy.Table)
}

// A crash can fall between a drop's statements. A record that says dropping
// with its copy gone is a drop that landed, which a retry marks dropped. One
// that says dropping with its copy present is a drop that never ran, which a
// retry carries out.
func TestDropFinishesADropACrashInterrupted(t *testing.T) {
	t.Run("the drop landed before its mark", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineRecordedCopy(t, db, "drop_crash_landed", "drop_users", dayAgo())
		_, err := db.ExecContext(t.Context(), "UPDATE `"+Database+"`.`"+LogTable+"` SET "+statusColumn+" = ? WHERE quarantine_table = ?", statusDropping, name)
		require.NoError(t, err)
		_, err = db.ExecContext(t.Context(), fmt.Sprintf("DROP TABLE `%s`.`%s`", Database, name))
		require.NoError(t, err)

		result, err := Drop(t.Context(), db, slog.Default(), dropRequest("drop_crash_landed", name, dropID))
		require.NoError(t, err)
		assert.True(t, result.AlreadyDropped)
		assert.Equal(t, statusDropped, recordedStatus(t, db, name))
	})

	t.Run("the drop never ran", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineRecordedCopy(t, db, "drop_crash_pending", "drop_users", dayAgo())
		_, err := db.ExecContext(t.Context(), "UPDATE `"+Database+"`.`"+LogTable+"` SET "+statusColumn+" = ? WHERE quarantine_table = ?", statusDropping, name)
		require.NoError(t, err)

		result, err := Drop(t.Context(), db, slog.Default(), dropRequest("drop_crash_pending", name, dropID))
		require.NoError(t, err)
		assert.False(t, result.AlreadyDropped)
		assert.False(t, tableExists(t, db, Database, name))
		assert.Equal(t, statusDropped, recordedStatus(t, db, name))
	})
}

// Every refusal leaves the copy and its record as they were.
func TestDropRefusals(t *testing.T) {
	refused := func(t *testing.T, db *sql.DB, req DropRequest, want error) {
		t.Helper()
		result, err := Drop(t.Context(), db, slog.Default(), req)
		require.ErrorIs(t, err, want)
		assert.Nil(t, result)
	}
	keptQuarantined := func(t *testing.T, db *sql.DB, name string) {
		t.Helper()
		assert.True(t, tableExists(t, db, Database, name), "the copy stays")
		assert.Equal(t, statusQuarantined, recordedStatus(t, db, name), "its record is unchanged")
	}

	t.Run("the quarantine holds no such copy", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineRecordedCopy(t, db, "drop_gone", "drop_users", dayAgo())
		_, err := db.ExecContext(t.Context(), fmt.Sprintf("DROP TABLE `%s`.`%s`", Database, name))
		require.NoError(t, err, "something outside SchemaBot dropped the copy")
		refused(t, db, dropRequest("drop_gone", name, dropID), ErrCopyNotFound)
		assert.Equal(t, statusQuarantined, recordedStatus(t, db, name))
	})

	t.Run("no control plane recorded the copy", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineCopyAt(t, db, "drop_unrecorded", "drop_users", dayAgo())
		refused(t, db, dropRequest("drop_unrecorded", name, dropID), ErrRecordChanged)
		keptQuarantined(t, db, name)
	})

	t.Run("the log records another drop", func(t *testing.T) {
		db := setupCleanerTest(t)
		_, name := quarantineRecordedCopy(t, db, "drop_other", "drop_users", dayAgo())
		refused(t, db, dropRequest("drop_other", name, engine.PendingDropID("another-apply", "drop_other", "drop_users")), ErrRecordChanged)
		keptQuarantined(t, db, name)
	})

	t.Run("the log records another source schema", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineRecordedCopy(t, db, "drop_schema", "drop_users", dayAgo())
		refused(t, db, dropRequest("drop_elsewhere", name, dropID), ErrRecordChanged)
		keptQuarantined(t, db, name)
	})

	t.Run("a restore marked the record", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineRecordedCopy(t, db, "drop_restoring", "drop_users", dayAgo())
		_, err := db.ExecContext(t.Context(), "UPDATE `"+Database+"`.`"+LogTable+"` SET "+statusColumn+" = ? WHERE quarantine_table = ?", statusRestoring, name)
		require.NoError(t, err)
		refused(t, db, dropRequest("drop_restoring", name, dropID), ErrRecordChanged)
		assert.True(t, tableExists(t, db, Database, name))
		assert.Equal(t, statusRestoring, recordedStatus(t, db, name))
	})

	t.Run("the log has no record of the copy", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineRecordedCopy(t, db, "drop_unlogged", "drop_users", dayAgo())
		_, err := db.ExecContext(t.Context(), "DELETE FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", name)
		require.NoError(t, err)
		refused(t, db, dropRequest("drop_unlogged", name, dropID), ErrRecordChanged)
		assert.True(t, tableExists(t, db, Database, name))
	})

	t.Run("the copy's name carries no quarantine time", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineRecordedCopy(t, db, "drop_ageless", "drop_users", dayAgo())
		const ageless = "manual_drop_users"
		_, err := db.ExecContext(t.Context(), fmt.Sprintf("RENAME TABLE `%s`.`%s` TO `%s`.`%s`", Database, name, Database, ageless))
		require.NoError(t, err)
		_, err = db.ExecContext(t.Context(), "UPDATE `"+Database+"`.`"+LogTable+"` SET quarantine_table = ? WHERE quarantine_table = ?", ageless, name)
		require.NoError(t, err)
		refused(t, db, dropRequest("drop_ageless", ageless, dropID), ErrCopyAgeUnknown)
		keptQuarantined(t, db, ageless)
	})

	t.Run("the copy has not passed its retention", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineRecordedCopy(t, db, "drop_young", "drop_users", time.Now().UTC())
		refused(t, db, dropRequest("drop_young", name, dropID), ErrCopyNotExpired)
		keptQuarantined(t, db, name)
	})

	for _, mode := range []struct {
		name    string
		cleanup CleanupMode
		want    error
	}{
		{"cleanup is off", CleanupOff, ErrCleanupOff},
		{"cleanup is a dry run", CleanupDryRun, ErrCleanupDryRun},
		{"the deployment reports no cleanup", CleanupUnreported, ErrCleanupOff},
	} {
		t.Run(mode.name, func(t *testing.T) {
			db := setupCleanerTest(t)
			dropID, name := quarantineRecordedCopy(t, db, "drop_policy", "drop_users", dayAgo())
			req := dropRequest("drop_policy", name, dropID)
			req.Cleanup = mode.cleanup
			refused(t, db, req, mode.want)
			keptQuarantined(t, db, name)
		})
	}

	t.Run("a cleanup pass holds the lock", func(t *testing.T) {
		original := restoreLockWait
		restoreLockWait = 100 * time.Millisecond
		t.Cleanup(func() { restoreLockWait = original })
		db := setupCleanerTest(t)
		dropID, name := quarantineRecordedCopy(t, db, "drop_locked", "drop_users", dayAgo())

		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer utils.CloseAndLog(conn)
		acquired, err := namedlock.MySQL{}.Acquire(t.Context(), conn, serverLockName, 0)
		require.NoError(t, err)
		require.True(t, acquired, "a restore holds the lock")

		refused(t, db, dropRequest("drop_locked", name, dropID), ErrCleanupRunning)
		keptQuarantined(t, db, name)
	})
}
