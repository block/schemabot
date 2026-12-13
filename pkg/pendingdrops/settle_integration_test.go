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

func settleRequest(schema, table, dropID string, mode SettleMode) SettleRequest {
	return SettleRequest{
		Database:     "shop",
		Environment:  "staging",
		SourceSchema: schema,
		SourceTable:  table,
		DropID:       dropID,
		Mode:         mode,
	}
}

// writeMoveIntent creates schema.table and writes the log record a move
// writes before its rename, without renaming, as a move that crashed between
// the two leaves it. It returns the drop ID and the copy's name.
func writeMoveIntent(t *testing.T, db *sql.DB, schema, table string) (string, string) {
	t.Helper()
	createRestoreSchema(t, db, schema)
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT PRIMARY KEY)", schema, table))
	require.NoError(t, err)
	dropID := engine.PendingDropID("apply-drop", schema, table)
	now := time.Now().UTC()
	moved, err := Destinations([]TableMove{{SchemaName: schema, TableName: table}}, now)
	require.NoError(t, err)
	moved[0].DropID = dropID
	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-drop", moved, now)
	require.NoError(t, err)
	return dropID, moved[0].QuarantineTable
}

func recordedMark(t *testing.T, db *sql.DB, quarantineTable string) bool {
	t.Helper()
	var marked int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT `"+recordedColumn+"` FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", quarantineTable).Scan(&marked))
	return marked == 1
}

// moveRecords returns the status of each log record of the move, by copy name.
func moveRecords(t *testing.T, db *sql.DB, schema, table, dropID string) map[string]string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(),
		"SELECT quarantine_table, "+statusColumn+" FROM `"+Database+"`.`"+LogTable+"` WHERE "+dropIdentifierColumn+" = ? AND source_schema = ? AND source_table = ?",
		dropID, schema, table)
	require.NoError(t, err)
	defer utils.CloseAndLog(rows)
	records := map[string]string{}
	for rows.Next() {
		var name, status string
		require.NoError(t, rows.Scan(&name, &status))
		records[name] = status
	}
	require.NoError(t, rows.Err())
	return records
}

// A move that landed settles as moved, in either mode, and its record is
// marked recorded so every cleaner leaves the copy to the control plane. A
// second settle reads the same.
func TestSettleRecordsAMoveThatLanded(t *testing.T) {
	for _, mode := range []SettleMode{SettleResume, SettleFinal} {
		t.Run(mode.String(), func(t *testing.T) {
			db := setupCleanerTest(t)
			at := dayAgo()
			dropID, name := quarantineCopyAt(t, db, "settle_eu", "settle_orders", at)
			require.False(t, recordedMark(t, db, name))

			for range 2 {
				result, err := Settle(t.Context(), db, slog.Default(), settleRequest("settle_eu", "settle_orders", dropID, mode))
				require.NoError(t, err)
				assert.Equal(t, SettleMoved, result.Outcome)
				assert.False(t, result.Fenced)
				assert.Equal(t, name, result.Copy.Table)
				assert.Equal(t, "settle_eu", result.Copy.SourceSchema)
				assert.Equal(t, "settle_orders", result.Copy.SourceTable)
				assert.Equal(t, "apply-drop", result.Copy.ApplyIdentifier)
				assert.Equal(t, dropID, result.Copy.DropID)
				assert.WithinDuration(t, at, result.Copy.QuarantinedAt, time.Millisecond)
				assert.True(t, recordedMark(t, db, name), "the landed copy is recorded")
				assert.Equal(t, statusQuarantined, recordedStatus(t, db, name))
			}
		})
	}
}

// A move that crashed after writing its intent and before its rename left the
// source table in place. A resume, which a live apply's replay follows, leaves
// the intent for the replay. A final settle fences it, so a data plane that
// restarts the move renames nothing, and a second final settle finds the
// fence already there.
func TestSettleFencesAnIntentThatNeverRanOnlyWhenFinal(t *testing.T) {
	db := setupCleanerTest(t)
	dropID, name := writeMoveIntent(t, db, "settle_intent", "settle_orders")

	resumed, err := Settle(t.Context(), db, slog.Default(), settleRequest("settle_intent", "settle_orders", dropID, SettleResume))
	require.NoError(t, err)
	assert.Equal(t, SettleNeverMoved, resumed.Outcome)
	assert.False(t, resumed.Fenced)
	assert.Equal(t, statusQuarantined, recordedStatus(t, db, name), "a resume writes no fence")

	final, err := Settle(t.Context(), db, slog.Default(), settleRequest("settle_intent", "settle_orders", dropID, SettleFinal))
	require.NoError(t, err)
	assert.Equal(t, SettleNeverMoved, final.Outcome)
	assert.True(t, final.Fenced)
	assert.Equal(t, statusFenced, recordedStatus(t, db, name), "a final settle fences the intent")
	assert.True(t, tableExists(t, db, "settle_intent", "settle_orders"), "the source table never left")

	again, err := Settle(t.Context(), db, slog.Default(), settleRequest("settle_intent", "settle_orders", dropID, SettleFinal))
	require.NoError(t, err)
	assert.Equal(t, SettleNeverMoved, again.Outcome)
	assert.False(t, again.Fenced, "the fence was already there")
}

// A move that has not started has no record. A final settle writes a fenced
// record under the drop ID and source table, so the move finds it when it
// starts; a resume writes nothing. The fence is named for the server's UTC
// clock even when the DSN reads DATETIME values in another zone.
func TestSettleWritesAFenceForAMoveThatHasNotStarted(t *testing.T) {
	setupCleanerTest(t)
	db := openInZone(t, "Asia/Manila")
	createRestoreSchema(t, db, "settle_unstarted")
	_, err := db.ExecContext(t.Context(), "CREATE TABLE `settle_unstarted`.`settle_orders` (id INT PRIMARY KEY)")
	require.NoError(t, err)
	dropID := engine.PendingDropID("apply-drop", "settle_unstarted", "settle_orders")

	resumed, err := Settle(t.Context(), db, slog.Default(), settleRequest("settle_unstarted", "settle_orders", dropID, SettleResume))
	require.NoError(t, err)
	assert.Equal(t, SettleNeverMoved, resumed.Outcome)
	assert.False(t, resumed.Fenced)
	assert.False(t, tableExists(t, db, Database, LogTable), "a resume creates no log")

	final, err := Settle(t.Context(), db, slog.Default(), settleRequest("settle_unstarted", "settle_orders", dropID, SettleFinal))
	require.NoError(t, err)
	assert.Equal(t, SettleNeverMoved, final.Outcome)
	assert.True(t, final.Fenced)
	records := moveRecords(t, db, "settle_unstarted", "settle_orders", dropID)
	require.Len(t, records, 1, "one fence for the move")
	for name, status := range records {
		assert.Equal(t, statusFenced, status)
		at, ok := ParseTimestamp(name)
		assert.True(t, ok, "the fence is named the way a move names its copy: %s", name)
		assert.WithinDuration(t, time.Now().UTC(), at, time.Minute, "the fence is named for the server's UTC clock, whatever zone the DSN reads DATETIME values in")
		assert.False(t, tableExists(t, db, Database, name), "a fence is no copy")
	}

	again, err := Settle(t.Context(), db, slog.Default(), settleRequest("settle_unstarted", "settle_orders", dropID, SettleFinal))
	require.NoError(t, err)
	assert.False(t, again.Fenced)
	assert.Len(t, moveRecords(t, db, "settle_unstarted", "settle_orders", dropID), 1, "a second final settle writes no second fence")
}

// A move whose copy and source table are both gone was removed outside
// SchemaBot, and settles as missing without fencing.
func TestSettleReportsACopyRemovedOutsideSchemaBotMissing(t *testing.T) {
	db := setupCleanerTest(t)
	dropID, name := quarantineCopyAt(t, db, "settle_gone", "settle_orders", dayAgo())
	_, err := db.ExecContext(t.Context(), "DROP TABLE `"+Database+"`.`"+name+"`")
	require.NoError(t, err)

	result, err := Settle(t.Context(), db, slog.Default(), settleRequest("settle_gone", "settle_orders", dropID, SettleFinal))
	require.NoError(t, err)
	assert.Equal(t, SettleMissing, result.Outcome)
	assert.False(t, result.Fenced)
	assert.Equal(t, statusQuarantined, recordedStatus(t, db, name))
}

// A settle refuses, changing nothing, when there is no move left to settle or
// the server lock is held.
func TestSettleRefusals(t *testing.T) {
	settleRefused := func(t *testing.T, db *sql.DB, req SettleRequest, reason error) {
		t.Helper()
		_, err := Settle(t.Context(), db, slog.Default(), req)
		require.Error(t, err)
		var refused *RefusedError
		require.ErrorAs(t, err, &refused)
		assert.ErrorIs(t, refused.Reason, reason)
	}

	t.Run("a drop has marked the landed copy", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineRecordedCopy(t, db, "settle_dropping", "settle_orders", dayAgo())
		_, err := db.ExecContext(t.Context(), "UPDATE `"+Database+"`.`"+LogTable+"` SET "+statusColumn+" = ? WHERE quarantine_table = ?", statusDropping, name)
		require.NoError(t, err)

		settleRefused(t, db, settleRequest("settle_dropping", "settle_orders", dropID, SettleFinal), ErrRecordChanged)
		assert.Equal(t, statusDropping, recordedStatus(t, db, name))
	})

	t.Run("a restore moved the copy back", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineCopyAt(t, db, "settle_restored", "settle_orders", dayAgo())
		_, err := db.ExecContext(t.Context(), "RENAME TABLE `"+Database+"`.`"+name+"` TO `settle_restored`.`settle_orders`")
		require.NoError(t, err)
		_, err = db.ExecContext(t.Context(), "UPDATE `"+Database+"`.`"+LogTable+"` SET "+statusColumn+" = ? WHERE quarantine_table = ?", statusRestored, name)
		require.NoError(t, err)

		settleRefused(t, db, settleRequest("settle_restored", "settle_orders", dropID, SettleFinal), ErrRecordChanged)
		assert.Equal(t, statusRestored, recordedStatus(t, db, name), "no fence over a restored copy")
	})

	t.Run("a cleanup pass holds the lock", func(t *testing.T) {
		original := restoreLockWait
		restoreLockWait = 100 * time.Millisecond
		t.Cleanup(func() { restoreLockWait = original })
		db := setupCleanerTest(t)
		dropID, name := writeMoveIntent(t, db, "settle_locked", "settle_orders")

		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer utils.CloseAndLog(conn)
		acquired, err := namedlock.MySQL{}.Acquire(t.Context(), conn, serverLockName, 0)
		require.NoError(t, err)
		require.True(t, acquired, "a restore holds the lock")

		settleRefused(t, db, settleRequest("settle_locked", "settle_orders", dropID, SettleFinal), ErrCleanupRunning)
		assert.Equal(t, statusQuarantined, recordedStatus(t, db, name), "nothing is fenced while the lock is held")
	})
}
