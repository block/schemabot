//go:build integration

package pendingdrops

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordQuarantines records that applyIdentifier is moving each table in moved,
// and returns moved with each drop identifier set.
func recordQuarantines(t *testing.T, db *sql.DB, applyIdentifier string, moved []QuarantinedTable, now time.Time) []QuarantinedTable {
	t.Helper()
	recorded, err := RecordQuarantines(t.Context(), db, slog.Default(), applyIdentifier, ReasonDrop, moved, now)
	require.NoError(t, err)
	return recorded
}

// recordedReason reads the reason the quarantine log records for the copy
// named name.
func recordedReason(t *testing.T, db *sql.DB, name string) string {
	t.Helper()
	var reason string
	err := db.QueryRowContext(t.Context(),
		fmt.Sprintf("SELECT reason FROM `%s`.`%s` WHERE quarantine_table = ?", Database, LogTable), name).Scan(&reason)
	require.NoError(t, err, "read the reason of %s", name)
	return reason
}

// recordQuarantine records that applyIdentifier quarantined testdb.table as the
// copy named for quarantinedAt, and returns that copy's name.
func recordQuarantine(t *testing.T, db *sql.DB, applyIdentifier, table string, quarantinedAt time.Time) string {
	t.Helper()
	moved, err := Destinations([]TableMove{{SchemaName: "testdb", TableName: table}}, quarantinedAt)
	require.NoError(t, err)
	recordQuarantines(t, db, applyIdentifier, moved, quarantinedAt)
	return moved[0].QuarantineTable
}

func recordedNames(t *testing.T, db *sql.DB, applyIdentifier, table string) []string {
	t.Helper()
	recorded, err := RecordedQuarantines(t.Context(), db, applyIdentifier, "testdb", table)
	require.NoError(t, err)
	names := make([]string, 0, len(recorded))
	for _, r := range recorded {
		names = append(names, r.QuarantineTable)
	}
	return names
}

// An apply quarantines `orders` twice, the second time on a replay that chose a
// new destination, and another apply quarantines a table of the same name. The
// log answers for the apply that asks: both of its destinations, oldest first,
// and none of the other apply's.
func TestQuarantineLogAnswersForTheApplyThatAsks(t *testing.T) {
	db := setupPendingDropsTest(t)
	now := time.Now()

	assert.Empty(t, recordedNames(t, db, "apply-a", "orders"), "a target with no log has no records")

	first := recordQuarantine(t, db, "apply-a", "orders", now.Add(-time.Minute))
	second := recordQuarantine(t, db, "apply-a", "orders", now)
	recordQuarantine(t, db, "apply-b", "orders", now.Add(time.Second))
	recordQuarantine(t, db, "apply-a", "customers", now)

	assert.Equal(t, []string{first, second}, recordedNames(t, db, "apply-a", "orders"))
	assert.Empty(t, recordedNames(t, db, "apply-c", "orders"))
	assert.Empty(t, recordedNames(t, db, "apply-a", "Orders"), "source names compare exactly")
}

// An apply that could not tell whether its records landed writes them again
// and ends with one record per copy. A copy already recorded for another apply,
// or for another source table, is refused rather than overwritten, and the
// record it already has is kept.
func TestQuarantineLogAcceptsARepeatAndRefusesAnotherOwner(t *testing.T) {
	db := setupPendingDropsTest(t)
	now := time.Now()
	moved, err := Destinations([]TableMove{
		{SchemaName: "testdb", TableName: "orders"},
		{SchemaName: "testdb", TableName: "customers"},
	}, now)
	require.NoError(t, err)

	first := recordQuarantines(t, db, "apply-a", moved, now)
	again := recordQuarantines(t, db, "apply-a", moved, now)
	require.Len(t, first, 2)
	assert.Regexp(t, `^drop-[0-9a-f]{16}$`, first[0].DropID)
	assert.NotEqual(t, first[0].DropID, first[1].DropID, "each copy gets its own drop identifier")
	assert.Equal(t, first, again, "a repeat keeps the drop identifiers the first attempt minted")
	assert.Equal(t, []string{moved[0].QuarantineTable}, recordedNames(t, db, "apply-a", "orders"))
	assert.Equal(t, []string{moved[1].QuarantineTable}, recordedNames(t, db, "apply-a", "customers"))

	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-b", ReasonDrop, moved, now)
	require.Error(t, err)
	assert.Contains(t, err.Error(), moved[0].QuarantineTable)
	assert.Contains(t, err.Error(), "apply-a")
	assert.Empty(t, recordedNames(t, db, "apply-b", "orders"))

	otherSource := []QuarantinedTable{{SchemaName: "testdb", TableName: "invoices", QuarantineSchema: Database, QuarantineTable: moved[0].QuarantineTable}}
	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-a", ReasonDrop, otherSource, now)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "testdb.orders")
	assert.Empty(t, recordedNames(t, db, "apply-a", "invoices"))
	assert.Equal(t, []string{moved[0].QuarantineTable}, recordedNames(t, db, "apply-a", "orders"), "the existing record is untouched")
}

// A server quarantined a table before drop identifiers existed, so its log has
// no drop identifier column. The list and a restore still read that log, and
// the next quarantine adds the column, gives its own copy an identifier, and
// leaves the earlier record without one.
func TestQuarantineLogWrittenBeforeDropIdentifiersExisted(t *testing.T) {
	db := setupPendingDropsTest(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	_, err := db.ExecContext(t.Context(), "CREATE DATABASE `"+Database+"`")
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), "CREATE TABLE `"+Database+"`.`"+LogTable+"` ("+
		"`quarantine_table` varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_as_ci NOT NULL, "+
		"`source_schema` varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, "+
		"`source_table` varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, "+
		"`apply_identifier` varchar(255) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL, "+
		"`quarantined_at` datetime(3) NOT NULL, "+
		"PRIMARY KEY (`quarantine_table`), "+
		"KEY `idx_apply_source` (`apply_identifier`, `source_schema`, `source_table`)"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
	require.NoError(t, err, "create a quarantine log without drop identifiers")
	earlier := TableName("testdb", "orders", now.Add(-time.Hour))
	_, err = db.ExecContext(t.Context(), "INSERT INTO `"+Database+"`.`"+LogTable+"` VALUES (?, 'testdb', 'orders', 'apply-old', ?)", earlier, now.Add(-time.Hour))
	require.NoError(t, err)
	createRecordedCopy(t, db, earlier)

	copies, err := List(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, copies, 1)
	assert.Equal(t, Copy{Table: earlier, Reason: ReasonDrop, QuarantinedAt: now.Add(-time.Hour), SourceSchema: "testdb", SourceTable: "orders", ApplyIdentifier: "apply-old"},
		withoutSize(copies[0]), "a record written before drop identifiers is listed without one, as a drop")

	moved, err := Destinations([]TableMove{{SchemaName: "testdb", TableName: "customers"}}, now)
	require.NoError(t, err)
	recorded := recordQuarantines(t, db, "apply-new", moved, now)
	require.Len(t, recorded, 1)
	assert.Regexp(t, `^drop-[0-9a-f]{16}$`, recorded[0].DropID)
	assert.Equal(t, recorded[0].DropID, recordedDropID(t, db, moved[0].QuarantineTable))
	assert.Empty(t, recordedDropID(t, db, earlier), "the earlier record keeps no drop identifier")
	assert.Equal(t, ReasonDrop, recordedReason(t, db, earlier), "a drop was the only move the log recorded before reasons existed")
	assert.Equal(t, ReasonDrop, recordedReason(t, db, moved[0].QuarantineTable))

	result, err := Restore(t.Context(), db, slog.Default(), RestoreRequest{
		Database: "testdb", Environment: "staging", Table: earlier,
		SourceSchema: "testdb", SourceTable: "orders", ApplyIdentifier: "apply-old",
	})
	require.NoError(t, err, "a copy recorded before drop identifiers is restored by its table name")
	assert.Empty(t, result.Copy.DropID)
}

// One DROP TABLE names `cafe` and `café`, two tables MySQL keeps apart. The
// log keeps their records apart as well, so the quarantine moves both, while a
// destination that differs from a recorded one only by case is still the same
// copy, as it is on a server that folds table names.
func TestQuarantineLogTellsDestinationsApartAsMySQLDoes(t *testing.T) {
	db := setupPendingDropsTest(t)
	now := time.Now()
	moved, err := Destinations([]TableMove{
		{SchemaName: "testdb", TableName: "cafe"},
		{SchemaName: "testdb", TableName: "café"},
	}, now)
	require.NoError(t, err)
	require.NotEqual(t, moved[0].QuarantineTable, moved[1].QuarantineTable)

	recordQuarantines(t, db, "apply-a", moved, now)
	assert.Equal(t, []string{moved[0].QuarantineTable}, recordedNames(t, db, "apply-a", "cafe"))
	assert.Equal(t, []string{moved[1].QuarantineTable}, recordedNames(t, db, "apply-a", "café"))

	for _, stmt := range []string{
		"CREATE TABLE `testdb`.`cafe` (id INT)",
		"CREATE TABLE `testdb`.`café` (id INT)",
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	t.Cleanup(func() {
		_, err := db.ExecContext(context.WithoutCancel(t.Context()), "DROP TABLE IF EXISTS `testdb`.`cafe`, `testdb`.`café`")
		assert.NoError(t, err, "drop accent tables")
	})
	require.NoError(t, MoveTablesTo(t.Context(), db, slog.Default(), moved))
	assert.Contains(t, quarantinedTables(t, db), moved[0].QuarantineTable)
	assert.Contains(t, quarantinedTables(t, db), moved[1].QuarantineTable)

	folded := []QuarantinedTable{{SchemaName: "testdb", TableName: "cafe", QuarantineSchema: Database, QuarantineTable: strings.ToUpper(moved[0].QuarantineTable)}}
	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-b", ReasonDrop, folded, now)
	require.Error(t, err, "a destination differing only by case is the recorded copy")
	assert.Contains(t, err.Error(), "apply-a")
}

// A resume reads the quarantine log with whatever credentials it has. A target
// with no pending drops database, or one without the log, has no records. A
// log the account cannot read is an error, never an empty log: taking it for
// empty would let a DROP TABLE IF EXISTS of a table this apply already moved
// report the drop done without finding its copy.
func TestRecordedQuarantinesDistinguishesNoLogFromAnUnreadableOne(t *testing.T) {
	db := setupPendingDropsTest(t)

	t.Run("no pending drops database", func(t *testing.T) {
		assert.Empty(t, recordedNames(t, db, "apply-a", "orders"))
	})

	t.Run("pending drops database without the log", func(t *testing.T) {
		_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE DATABASE `%s`", Database))
		require.NoError(t, err)
		assert.Empty(t, recordedNames(t, db, "apply-a", "orders"))
	})

	t.Run("a log the account cannot read", func(t *testing.T) {
		recordQuarantine(t, db, "apply-a", "orders", time.Now())

		const user, password = "pending_drops_blind", "no-pending-drops-pw"
		_, err := db.ExecContext(t.Context(), "CREATE USER IF NOT EXISTS '"+user+"'@'%' IDENTIFIED BY '"+password+"'")
		require.NoError(t, err, "create user without pending drops access")
		t.Cleanup(func() {
			_, err := db.ExecContext(context.WithoutCancel(t.Context()), "DROP USER IF EXISTS '"+user+"'@'%'")
			assert.NoError(t, err, "drop user without pending drops access")
		})
		_, err = db.ExecContext(t.Context(), "GRANT SELECT ON `testdb`.* TO '"+user+"'@'%'")
		require.NoError(t, err, "grant select on testdb")

		cfg, err := mysql.ParseDSN(sharedDSN)
		require.NoError(t, err)
		cfg.User, cfg.Passwd = user, password
		limited, err := sql.Open("block-mysql", cfg.FormatDSN())
		require.NoError(t, err)
		t.Cleanup(func() { utils.CloseAndLog(limited) })
		require.NoError(t, limited.PingContext(t.Context()))

		recorded, err := RecordedQuarantines(t.Context(), limited, "apply-a", "testdb", "orders")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read recorded quarantines of testdb.orders for apply apply-a")
		assert.Empty(t, recorded)
	})
}
