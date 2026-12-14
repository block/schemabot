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

func settleRequest(schema, table, dropID string, mode SettleMode) SettleRequest {
	return SettleRequest{
		Database:     "shop",
		Environment:  "staging",
		SourceSchema: schema,
		SourceTable:  table,
		DropID:       dropID,
		Mode:         mode,
		Record:       true,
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

// A caller whose plane does not expire recorded copies settles a landed move
// without marking it, so every cleaner keeps expiring the copy.
func TestSettleLeavesALandedCopyUnmarkedWhenNotAskedToRecordIt(t *testing.T) {
	db := setupCleanerTest(t)
	dropID, name := quarantineCopyAt(t, db, "settle_eu", "settle_orders", dayAgo())
	req := settleRequest("settle_eu", "settle_orders", dropID, SettleResume)
	req.Record = false

	result, err := Settle(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	assert.Equal(t, SettleMoved, result.Outcome)
	assert.Equal(t, name, result.Copy.Table)
	assert.Equal(t, dropID, result.Copy.DropID)
	assert.False(t, recordedMark(t, db, name), "the copy stays with the cleaners")
	assert.Equal(t, statusQuarantined, recordedStatus(t, db, name))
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

// A caller that pins the server it expects settles only there. A target that
// reaches another server is refused before anything is read or written, so
// no fence lands on it, and the server it expected is the one that fences.
func TestSettleRefusesAnotherServerThanExpected(t *testing.T) {
	db := setupCleanerTest(t)
	createRestoreSchema(t, db, "settle_pinned")
	_, err := db.ExecContext(t.Context(), "CREATE TABLE `settle_pinned`.`settle_orders` (id INT PRIMARY KEY)")
	require.NoError(t, err)
	dropID := engine.PendingDropID("apply-drop", "settle_pinned", "settle_orders")
	identity, err := ServerIdentity(t.Context(), db)
	require.NoError(t, err)

	req := settleRequest("settle_pinned", "settle_orders", dropID, SettleFinal)
	req.ExpectedServerIdentity = "00000000-0000-0000-0000-000000000000"
	result, err := Settle(t.Context(), db, slog.Default(), req)
	require.ErrorIs(t, err, ErrServerChanged)
	assert.Nil(t, result)
	assert.False(t, tableExists(t, db, Database, LogTable), "a refused settle writes no fence")

	req.ExpectedServerIdentity = identity
	result, err = Settle(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	assert.Equal(t, SettleNeverMoved, result.Outcome)
	assert.True(t, result.Fenced)
	assert.Len(t, moveRecords(t, db, "settle_pinned", "settle_orders", dropID), 1, "the expected server fences the move")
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

// waitForMetadataLockWait waits until a statement containing fragment is
// queued for a metadata lock on the server.
func waitForMetadataLockWait(t *testing.T, db *sql.DB, fragment string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := db.QueryRowContext(t.Context(),
			"SELECT COUNT(*) FROM information_schema.processlist WHERE state = 'Waiting for table metadata lock' AND info LIKE ?",
			"%"+fragment+"%").Scan(&waiting)
		return err == nil && waiting > 0
	}, 10*time.Second, 20*time.Millisecond, "a statement containing %q waits for a metadata lock", fragment)
}

// queueMoveRename queues the move's rename of schema.table to the copy name
// behind a transaction that has read the source table, so the rename waits
// until the transaction ends. It returns the transaction and the rename's
// result.
func queueMoveRename(t *testing.T, db *sql.DB, schema, table, name string) (*sql.Tx, <-chan error) {
	t.Helper()
	holder, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(holder) })
	tx, err := holder.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	rows, err := tx.QueryContext(t.Context(), "SELECT id FROM `"+schema+"`.`"+table+"`")
	require.NoError(t, err)
	require.NoError(t, rows.Close())

	renamed := make(chan error, 1)
	go func() {
		_, err := db.ExecContext(t.Context(), "RENAME TABLE `"+schema+"`.`"+table+"` TO `"+Database+"`.`"+name+"`")
		renamed <- err
	}()
	waitForMetadataLockWait(t, db, "RENAME TABLE `"+schema+"`")
	return tx, renamed
}

// A settle whose probe of the source waits behind a rename that never lands
// ends when its caller gives up: the settle kills the session holding the
// server's cleanup lock instead of leaving it waiting, so a restore, drop or
// cleaner can take the lock as soon as the settle returns.
func TestACancelledSettleFreesTheCleanupLock(t *testing.T) {
	db := setupCleanerTest(t)
	const schema, table = "0settle_stuck", "settle_orders"
	dropID, name := writeMoveIntent(t, db, schema, table)
	tx, _ := queueMoveRename(t, db, schema, table, name)
	defer func() { require.NoError(t, tx.Rollback()) }()

	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	result, err := Settle(ctx, db, slog.Default(), settleRequest(schema, table, dropID, SettleFinal))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Nil(t, result)

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	acquired, err := namedlock.MySQL{}.Acquire(t.Context(), conn, serverLockName, time.Second)
	require.NoError(t, err)
	assert.True(t, acquired, "the cancelled settle left the cleanup lock free")
	_, err = namedlock.MySQL{}.Release(t.Context(), conn, serverLockName)
	require.NoError(t, err)
}

// A move's rename can still be queued on the server when a final settle
// starts, here behind a transaction that has read the source table. The
// settle finds no copy at first, then probes the source, which waits behind
// the queued rename. Once the rename lands the settle reads the copies again
// and records the copy, instead of reading the source as gone and the move
// as missing and leaving the copy unrecorded for a cleaner to drop. The
// source schema sorts before the quarantine's, so the rename holds no lock on
// the copy's name while it waits, which is what lets the first read miss it.
func TestSettleRecordsACopyWhoseRenameWasQueued(t *testing.T) {
	db := setupCleanerTest(t)
	const schema, table = "0settle_queued", "settle_orders"
	dropID, name := writeMoveIntent(t, db, schema, table)

	tx, renamed := queueMoveRename(t, db, schema, table, name)

	type settled struct {
		result *SettleResult
		err    error
	}
	done := make(chan settled, 1)
	go func() {
		result, err := Settle(t.Context(), db, slog.Default(), settleRequest(schema, table, dropID, SettleFinal))
		done <- settled{result, err}
	}()
	waitForMetadataLockWait(t, db, "FROM `"+schema+"`.`"+table+"` LIMIT 0")
	require.NoError(t, tx.Commit())

	select {
	case err := <-renamed:
		require.NoError(t, err)
	case <-time.After(cleanerTestDeadline):
		require.FailNow(t, "the queued rename never landed")
	}
	var out settled
	select {
	case out = <-done:
	case <-time.After(cleanerTestDeadline):
		require.FailNow(t, "the settle never returned")
	}
	require.NoError(t, out.err)
	assert.Equal(t, SettleMoved, out.result.Outcome)
	assert.False(t, out.result.Fenced)
	assert.Equal(t, name, out.result.Copy.Table)
	assert.True(t, recordedMark(t, db, name), "the copy the queued rename made is recorded")
	assert.Equal(t, statusQuarantined, recordedStatus(t, db, name))
}

// A move records its intent without the cleanup lock, so an attempt can
// record and rename while a settle waits on its probe of the source. The
// settle reads the log again after the probe, so it records that attempt's
// copy instead of judging by the records it read first: with an earlier
// attempt's record it would report the move missing, and with none a final
// settle would write a fence beside the landed copy.
func TestSettleRecordsACopyWhoseIntentWasWrittenDuringItsProbe(t *testing.T) {
	for _, tc := range []struct {
		name    string
		schema  string
		earlier bool
	}{
		{name: "an earlier attempt left a record", schema: "0settle_late_earlier", earlier: true},
		{name: "no record before the probe", schema: "0settle_late_none"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := setupCleanerTest(t)
			const table = "settle_orders"
			createRestoreSchema(t, db, tc.schema)
			_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT PRIMARY KEY)", tc.schema, table))
			require.NoError(t, err)
			dropID := engine.PendingDropID("apply-drop", tc.schema, table)
			attempt := func(at time.Time) []QuarantinedTable {
				moved, err := Destinations([]TableMove{{SchemaName: tc.schema, TableName: table}}, at)
				require.NoError(t, err)
				moved[0].DropID = dropID
				return moved
			}
			require.NoError(t, ensureLogTable(t.Context(), poolSession{db: db, logger: slog.Default()}, slog.Default()))
			var first string
			if tc.earlier {
				at := time.Now().UTC().Add(-time.Minute)
				earlier := attempt(at)
				_, err := RecordQuarantines(t.Context(), db, slog.Default(), "apply-drop", earlier, at)
				require.NoError(t, err)
				first = earlier[0].QuarantineTable
			}
			now := time.Now().UTC()
			later := attempt(now)
			tx, renamed := queueMoveRename(t, db, tc.schema, table, later[0].QuarantineTable)

			type settled struct {
				result *SettleResult
				err    error
			}
			done := make(chan settled, 1)
			go func() {
				result, err := Settle(t.Context(), db, slog.Default(), settleRequest(tc.schema, table, dropID, SettleFinal))
				done <- settled{result, err}
			}()
			waitForMetadataLockWait(t, db, "FROM `"+tc.schema+"`.`"+table+"` LIMIT 0")
			// The intent is inserted as RecordQuarantines inserts it, without
			// its CREATE DATABASE IF NOT EXISTS, which would queue behind the
			// rename's lock on the pending drops database.
			_, err = db.ExecContext(t.Context(), "INSERT INTO `"+Database+"`.`"+LogTable+"` (quarantine_table, source_schema, source_table, apply_identifier, quarantined_at, "+dropIdentifierColumn+") VALUES (?, ?, ?, ?, ?, ?)",
				later[0].QuarantineTable, tc.schema, table, "apply-drop", now, dropID)
			require.NoError(t, err)
			require.NoError(t, tx.Commit())

			select {
			case err := <-renamed:
				require.NoError(t, err)
			case <-time.After(cleanerTestDeadline):
				require.FailNow(t, "the queued rename never landed")
			}
			var out settled
			select {
			case out = <-done:
			case <-time.After(cleanerTestDeadline):
				require.FailNow(t, "the settle never returned")
			}
			require.NoError(t, out.err)
			assert.Equal(t, SettleMoved, out.result.Outcome)
			assert.False(t, out.result.Fenced)
			assert.Equal(t, later[0].QuarantineTable, out.result.Copy.Table)
			assert.True(t, recordedMark(t, db, later[0].QuarantineTable), "the copy the later attempt made is recorded")
			records := moveRecords(t, db, tc.schema, table, dropID)
			for name, status := range records {
				assert.NotEqual(t, statusFenced, status, "no fence is written beside the landed copy: %s", name)
			}
			if tc.earlier {
				assert.Equal(t, statusQuarantined, records[first], "the earlier attempt's record is left as it was")
				assert.Len(t, records, 2)
			} else {
				assert.Len(t, records, 1)
			}
		})
	}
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

	t.Run("another copy of the drop was restored", func(t *testing.T) {
		db := setupCleanerTest(t)
		dropID, name := quarantineCopyAt(t, db, "settle_mixed", "settle_orders", dayAgo())
		earlier, err := Destinations([]TableMove{{SchemaName: "settle_mixed", TableName: "settle_orders"}}, dayAgo().Add(-time.Hour))
		require.NoError(t, err)
		_, err = db.ExecContext(t.Context(),
			"INSERT INTO `"+Database+"`.`"+LogTable+"` (quarantine_table, source_schema, source_table, apply_identifier, quarantined_at, "+
				dropIdentifierColumn+", "+statusColumn+") VALUES (?, 'settle_mixed', 'settle_orders', 'apply-drop', ?, ?, ?)",
			earlier[0].QuarantineTable, dayAgo().Add(-time.Hour), dropID, statusRestored)
		require.NoError(t, err)

		settleRefused(t, db, settleRequest("settle_mixed", "settle_orders", dropID, SettleFinal), ErrRecordChanged)
		assert.False(t, recordedMark(t, db, name), "no copy of a drop something acted on is recorded")
		assert.Equal(t, statusQuarantined, recordedStatus(t, db, name))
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

// A settle reads the copy itself, so a copy the account cannot read is an
// error, not a copy that is gone: the settle reports neither missing nor a
// fence, and records nothing.
func TestSettleFailsOnACopyItCannotRead(t *testing.T) {
	db := setupCleanerTest(t)
	dropID, name := quarantineCopyAt(t, db, "settle_hidden", "settle_orders", dayAgo())
	limited, err := sql.Open("block-mysql", mysqlUserDSN(t, db, "pending_drops_settle_blind",
		"GRANT SELECT ON `testdb`.* TO %s",
		"GRANT SELECT ON `settle_hidden`.* TO %s",
		"GRANT SELECT, INSERT, UPDATE ON `"+Database+"`.`"+LogTable+"` TO %s"))
	require.NoError(t, err)
	defer utils.CloseAndLog(limited)

	result, err := Settle(t.Context(), limited, slog.Default(), settleRequest("settle_hidden", "settle_orders", dropID, SettleFinal))
	require.Error(t, err)
	assert.Nil(t, result)
	assert.Contains(t, err.Error(), name, "the error names the copy it could not read")
	assert.False(t, recordedMark(t, db, name))
	assert.Equal(t, statusQuarantined, recordedStatus(t, db, name), "no fence over a copy the settle could not read")
}

// A fence has no copy to age out, so a cleanup pass past retention keeps it,
// on both paths a settle writes one: the intent of a move that crashed before
// its rename, and the record written for a move that never started. The same
// pass prunes the intent nothing fenced, so the fences stay by their status.
func TestCleanerKeepsFencesPastRetention(t *testing.T) {
	db := setupCleanerTest(t)
	intentDrop, intent := writeMoveIntent(t, db, "fence_intent", "orders")
	_, err := Settle(t.Context(), db, slog.Default(), settleRequest("fence_intent", "orders", intentDrop, SettleFinal))
	require.NoError(t, err)
	createRestoreSchema(t, db, "fence_unstarted")
	_, err = db.ExecContext(t.Context(), "CREATE TABLE `fence_unstarted`.`orders` (id INT PRIMARY KEY)")
	require.NoError(t, err)
	unstartedDrop := engine.PendingDropID("apply-drop", "fence_unstarted", "orders")
	_, err = Settle(t.Context(), db, slog.Default(), settleRequest("fence_unstarted", "orders", unstartedDrop, SettleFinal))
	require.NoError(t, err)
	unfencedDrop, _ := writeMoveIntent(t, db, "fence_none", "orders")

	cleaner := testCleaner(t, DefaultRetention, false)
	cleaner.nowFunc = func() time.Time { return time.Now().Add(2 * DefaultRetention) }
	require.NoError(t, cleaner.Run(t.Context()))

	assert.Equal(t, map[string]string{intent: statusFenced}, moveRecords(t, db, "fence_intent", "orders", intentDrop), "the fenced intent stays")
	unstarted := moveRecords(t, db, "fence_unstarted", "orders", unstartedDrop)
	require.Len(t, unstarted, 1, "the fence of the move that never started stays")
	for _, status := range unstarted {
		assert.Equal(t, statusFenced, status)
	}
	assert.Empty(t, moveRecords(t, db, "fence_none", "orders", unfencedDrop), "the pass prunes an unfenced intent past retention")
}
