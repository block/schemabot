//go:build integration

package pendingdrops

import (
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/namedlock"
)

func pruneRequest(records ...PruneRecord) PruneRequest {
	return PruneRequest{Database: "shop", Environment: "staging", Records: records, Cleanup: CleanupDrops}
}

// setRecord sets a log record's status and recorded mark, the way a restore,
// drop or settle leaves it.
func setRecord(t *testing.T, db *sql.DB, name, status string, recorded bool) {
	t.Helper()
	mark := 0
	if recorded {
		mark = 1
	}
	_, err := db.ExecContext(t.Context(),
		"UPDATE `"+Database+"`.`"+LogTable+"` SET "+statusColumn+" = ?, `"+recordedColumn+"` = ? WHERE quarantine_table = ?",
		status, mark, name)
	require.NoError(t, err)
}

// removeCopy drops a copy without touching its record, as a restore that
// renamed it back or a drop that removed it leaves the quarantine.
func removeCopy(t *testing.T, db *sql.DB, name string) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("DROP TABLE `%s`.`%s`", Database, name))
	require.NoError(t, err)
}

func logHasRecord(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var count int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", name).Scan(&count))
	return count == 1
}

func outcomes(result *PruneResult) map[string]PruneOutcome {
	out := map[string]PruneOutcome{}
	for _, r := range result.Records {
		out[r.Record.Table] = r.Outcome
	}
	return out
}

// A control plane prunes the records of copies it has finished with: one a
// drop removed, one a restore moved back, and one whose copy is gone with its
// record still saying quarantined. A copy still in the quarantine keeps its
// record, so a later restore or drop can still read it. A retry after a lost
// response finds the deleted records already gone.
func TestPruneDeletesTheRecordsOfFinishedCopies(t *testing.T) {
	db := setupQuarantineTest(t)
	droppedID, dropped := quarantineRecordedCopy(t, db, "prune_dropped", "orders", dayAgo())
	_, err := Drop(t.Context(), db, slog.Default(), dropRequest("prune_dropped", dropped, droppedID))
	require.NoError(t, err)
	restoredID, restored := quarantineRecordedCopy(t, db, "prune_restored", "orders", dayAgo())
	removeCopy(t, db, restored)
	setRecord(t, db, restored, statusRestored, true)
	goneID, gone := quarantineRecordedCopy(t, db, "prune_gone", "orders", dayAgo())
	removeCopy(t, db, gone)
	heldID, held := quarantineRecordedCopy(t, db, "prune_held", "orders", dayAgo())

	records := []PruneRecord{
		{Table: dropped, DropID: droppedID},
		{Table: restored, DropID: restoredID},
		{Table: gone, DropID: goneID},
		{Table: held, DropID: heldID},
		{Table: "20260101000000_never_recorded", DropID: "drop-0000000000000000"},
	}
	result, err := Prune(t.Context(), db, slog.Default(), pruneRequest(records...))
	require.NoError(t, err)
	require.Len(t, result.Records, len(records))
	assert.Equal(t, map[string]PruneOutcome{
		dropped:                         PruneDeleted,
		restored:                        PruneDeleted,
		gone:                            PruneDeleted,
		held:                            PruneKept,
		"20260101000000_never_recorded": PruneAlreadyGone,
	}, outcomes(result))
	assert.ErrorIs(t, result.Records[3].Reason, ErrCopyStillPresent)
	assert.False(t, logHasRecord(t, db, dropped))
	assert.False(t, logHasRecord(t, db, restored))
	assert.False(t, logHasRecord(t, db, gone))
	assert.True(t, logHasRecord(t, db, held), "a copy still present keeps its record")
	assert.True(t, tableExists(t, db, Database, held), "a prune never drops a copy")

	again, err := Prune(t.Context(), db, slog.Default(), pruneRequest(records[:3]...))
	require.NoError(t, err)
	for _, r := range again.Records {
		assert.Equal(t, PruneAlreadyGone, r.Outcome, r.Record.Table)
	}
}

// A request can name a copy in another case than the log stores it, since the
// log compares names without case. On a server whose table names are case
// sensitive, the prune checks the copy under the log's spelling, so a copy
// still present keeps its record however the request spells it.
func TestPruneChecksTheCopyUnderTheLogsSpelling(t *testing.T) {
	db := setupQuarantineTest(t)
	var lowerCase int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT @@lower_case_table_names").Scan(&lowerCase))
	heldID, held := quarantineRecordedCopy(t, db, "prune_case", "orders", dayAgo())
	respelled := strings.ToUpper(held)
	require.NotEqual(t, held, respelled)

	result, err := Prune(t.Context(), db, slog.Default(), pruneRequest(PruneRecord{Table: respelled, DropID: heldID}))
	require.NoError(t, err)
	require.Len(t, result.Records, 1)
	assert.Equal(t, PruneKept, result.Records[0].Outcome, "lower_case_table_names=%d", lowerCase)
	assert.ErrorIs(t, result.Records[0].Reason, ErrCopyStillPresent)
	assert.ErrorContains(t, result.Records[0].Reason, held)
	assert.True(t, logHasRecord(t, db, held), "a copy still present keeps its record")

	removeCopy(t, db, held)
	result, err = Prune(t.Context(), db, slog.Default(), pruneRequest(PruneRecord{Table: respelled, DropID: heldID}))
	require.NoError(t, err)
	require.Len(t, result.Records, 1)
	assert.Equal(t, PruneDeleted, result.Records[0].Outcome)
	assert.False(t, logHasRecord(t, db, held))
}

// A prune keeps every record it may not delete, whatever its copy's state: one
// naming another drop, one no control plane recorded, a restore's mark that a
// crashed restore needs, and a fence, which keeps a redelivered move from
// renaming anything.
func TestPruneKeepsRecordsItMayNotDelete(t *testing.T) {
	db := setupQuarantineTest(t)
	_, other := quarantineRecordedCopy(t, db, "prune_other", "orders", dayAgo())
	removeCopy(t, db, other)
	_, unrecorded := quarantineCopyAt(t, db, "prune_unrecorded", "orders", dayAgo())
	removeCopy(t, db, unrecorded)
	restoringID, restoring := quarantineRecordedCopy(t, db, "prune_restoring", "orders", dayAgo())
	removeCopy(t, db, restoring)
	setRecord(t, db, restoring, statusRestoring, true)
	fenceID, fence := writeMoveIntent(t, db, "prune_fence", "orders")
	settled, err := Settle(t.Context(), db, slog.Default(), settleRequest("prune_fence", "orders", fenceID, SettleFinal))
	require.NoError(t, err)
	require.True(t, settled.Fenced)
	setRecord(t, db, fence, statusFenced, true)

	var unrecordedDropID string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT "+dropIdentifierColumn+" FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", unrecorded).Scan(&unrecordedDropID))

	records := []PruneRecord{
		{Table: other, DropID: "drop-ffffffffffffffff"},
		{Table: unrecorded, DropID: unrecordedDropID},
		{Table: restoring, DropID: restoringID},
		{Table: fence, DropID: fenceID},
	}
	result, err := Prune(t.Context(), db, slog.Default(), pruneRequest(records...))
	require.NoError(t, err)
	require.Len(t, result.Records, len(records))
	for _, r := range result.Records {
		assert.Equal(t, PruneKept, r.Outcome, r.Record.Table)
		assert.ErrorIs(t, r.Reason, ErrRecordChanged, r.Record.Table)
		assert.True(t, logHasRecord(t, db, r.Record.Table), r.Record.Table)
	}
}

// A server with no quarantine log holds no record a control plane recorded,
// so every record a prune names is already gone, and the prune creates no
// log.
func TestPruneOnAServerWithoutALog(t *testing.T) {
	db := setupQuarantineTest(t)
	result, err := Prune(t.Context(), db, slog.Default(), pruneRequest(PruneRecord{Table: "20260101000000_orders", DropID: "drop-0000000000000001"}))
	require.NoError(t, err)
	require.Len(t, result.Records, 1)
	assert.Equal(t, PruneAlreadyGone, result.Records[0].Outcome)
	assert.False(t, tableExists(t, db, Database, LogTable))
}

// A prune that a deployment's cleanup does not allow, or that meets the
// server lock held, is refused as a whole and deletes nothing. A request that
// names no record, too many, or a record without its drop is rejected.
func TestPruneRefusals(t *testing.T) {
	db := setupQuarantineTest(t)
	dropID, name := quarantineRecordedCopy(t, db, "prune_refused", "orders", dayAgo())
	removeCopy(t, db, name)
	record := PruneRecord{Table: name, DropID: dropID}

	for _, tc := range []struct {
		cleanup CleanupMode
		reason  error
	}{
		{CleanupOff, ErrCleanupOff},
		{CleanupDryRun, ErrCleanupDryRun},
		{CleanupUnreported, ErrCleanupOff},
	} {
		req := pruneRequest(record)
		req.Cleanup = tc.cleanup
		_, err := Prune(t.Context(), db, slog.Default(), req)
		var refused *RefusedError
		require.ErrorAs(t, err, &refused)
		assert.ErrorIs(t, err, tc.reason)
		assert.True(t, logHasRecord(t, db, name))
	}

	t.Run("the cleanup lock is held", func(t *testing.T) {
		original := restoreLockWait
		restoreLockWait = 100 * time.Millisecond
		t.Cleanup(func() { restoreLockWait = original })
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer utils.CloseAndLog(conn)
		acquired, err := namedlock.MySQL{}.Acquire(t.Context(), conn, serverLockName, 0)
		require.NoError(t, err)
		require.True(t, acquired)
		defer func() {
			_, err := namedlock.MySQL{}.Release(t.Context(), conn, serverLockName)
			assert.NoError(t, err)
		}()

		_, err = Prune(t.Context(), db, slog.Default(), pruneRequest(record))
		require.ErrorIs(t, err, ErrCleanupRunning)
		assert.True(t, logHasRecord(t, db, name))
	})

	t.Run("invalid requests", func(t *testing.T) {
		tooMany := make([]PruneRecord, MaxPruneRecords+1)
		for i := range tooMany {
			tooMany[i] = record
		}
		for label, req := range map[string]PruneRequest{
			"no records":   pruneRequest(),
			"too many":     pruneRequest(tooMany...),
			"no drop":      pruneRequest(PruneRecord{Table: name}),
			"no copy name": pruneRequest(PruneRecord{DropID: dropID}),
		} {
			_, err := Prune(t.Context(), db, slog.Default(), req)
			assert.Error(t, err, label)
			var refused *RefusedError
			assert.NotErrorAs(t, err, &refused, label)
		}
	})
}

// A record that changes between the prune's read and its guarded delete
// matches no row. The prune reads it again and keeps a record that changed,
// for its reason, and reports one that went away as gone, instead of
// reporting either as deleted while the log may still hold it.
func TestPruneReportsADeleteThatMatchedNoRow(t *testing.T) {
	db := setupQuarantineTest(t)
	changedID, changed := quarantineRecordedCopy(t, db, "prune_changed", "orders", dayAgo())
	removeCopy(t, db, changed)
	setRecord(t, db, changed, statusRestoring, true)
	goneID, gone := quarantineRecordedCopy(t, db, "prune_vanished", "orders", dayAgo())
	removeCopy(t, db, gone)
	_, err := db.ExecContext(t.Context(), "DELETE FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", gone)
	require.NoError(t, err)

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	session, err := newLockedSession(t.Context(), db, conn, slog.Default())
	require.NoError(t, err)

	changedRecord := PruneRecord{Table: changed, DropID: changedID}
	read := &pruneRecordRow{copied: Copy{Table: changed}, dropID: changedID, status: statusQuarantined, recorded: true}
	pruned, err := prunedNothing(t.Context(), mysqlQuarantine{session: session}, slog.Default(), changedRecord, read, nil)
	require.NoError(t, err)
	assert.Equal(t, PruneKept, pruned.Outcome)
	require.ErrorIs(t, pruned.Reason, ErrRecordChanged)
	assert.Contains(t, pruned.Reason.Error(), "read "+statusQuarantined)
	assert.True(t, logHasRecord(t, db, changed), "the changed record stays in the log")

	goneRecord := PruneRecord{Table: gone, DropID: goneID}
	read = &pruneRecordRow{copied: Copy{Table: gone}, dropID: goneID, status: statusQuarantined, recorded: true}
	pruned, err = prunedNothing(t.Context(), mysqlQuarantine{session: session}, slog.Default(), goneRecord, read, nil)
	require.NoError(t, err)
	assert.Equal(t, PruneAlreadyGone, pruned.Outcome)
	assert.NoError(t, pruned.Reason)
}
