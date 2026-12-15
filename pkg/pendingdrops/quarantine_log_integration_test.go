//go:build integration

package pendingdrops

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/block/mysql"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// recordQuarantines records that applyIdentifier is moving each table in moved,
// each under the drop identifier the apply derives for it, and returns moved
// with each drop identifier as recorded.
func recordQuarantines(t *testing.T, db *sql.DB, applyIdentifier string, moved []QuarantinedTable, now time.Time) []QuarantinedTable {
	t.Helper()
	recorded, err := RecordQuarantines(t.Context(), db, slog.Default(), applyIdentifier, withDropIDs(applyIdentifier, moved), now)
	require.NoError(t, err)
	return recorded
}

// withDropIDs returns moved with each table's drop identifier derived from
// applyIdentifier, as an engine sets it before recording the quarantine.
func withDropIDs(applyIdentifier string, moved []QuarantinedTable) []QuarantinedTable {
	identified := slices.Clone(moved)
	for i := range identified {
		identified[i].DropID = engine.PendingDropID(applyIdentifier, identified[i].SchemaName, identified[i].TableName)
	}
	return identified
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
	db := setupCleanerTest(t)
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
	db := setupCleanerTest(t)
	now := time.Now()
	moved, err := Destinations([]TableMove{
		{SchemaName: "testdb", TableName: "orders"},
		{SchemaName: "testdb", TableName: "customers"},
	}, now)
	require.NoError(t, err)

	first := recordQuarantines(t, db, "apply-a", moved, now)
	again := recordQuarantines(t, db, "apply-a", moved, now)
	require.Len(t, first, 2)
	assert.Equal(t, engine.PendingDropID("apply-a", "testdb", "orders"), first[0].DropID, "the record carries the identifier the apply derived")
	assert.Equal(t, engine.PendingDropID("apply-a", "testdb", "customers"), first[1].DropID)
	assert.Equal(t, first, again, "a repeat keeps the drop identifiers the first attempt recorded")
	assert.Equal(t, []string{moved[0].QuarantineTable}, recordedNames(t, db, "apply-a", "orders"))
	assert.Equal(t, []string{moved[1].QuarantineTable}, recordedNames(t, db, "apply-a", "customers"))

	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-b", withDropIDs("apply-b", moved), now)
	require.Error(t, err)
	assert.Contains(t, err.Error(), moved[0].QuarantineTable)
	assert.Contains(t, err.Error(), "apply-a")
	assert.Empty(t, recordedNames(t, db, "apply-b", "orders"))

	otherSource := []QuarantinedTable{{SchemaName: "testdb", TableName: "invoices", QuarantineSchema: Database, QuarantineTable: moved[0].QuarantineTable}}
	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-a", withDropIDs("apply-a", otherSource), now)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "testdb.orders")
	assert.Empty(t, recordedNames(t, db, "apply-a", "invoices"))
	assert.Equal(t, []string{moved[0].QuarantineTable}, recordedNames(t, db, "apply-a", "orders"), "the existing record is untouched")
}

// A server quarantined a table before drop identifiers existed, so its log has
// no drop identifier column. The list still reads that log, and the next
// quarantine adds the column, records its own copy under the identifier its
// apply derived, and gives the earlier record the identifier its own apply
// would have derived, so that copy can be restored by the drop's ID as well.
func TestQuarantineLogWrittenBeforeDropIdentifiersExisted(t *testing.T) {
	db := setupCleanerTest(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	earlier := recordBeforeDropIdentifiers(t, db, "orders", now.Add(-time.Hour))

	copies, err := List(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, copies, 1)
	assert.Equal(t, Copy{Table: earlier, QuarantinedAt: now.Add(-time.Hour), SourceSchema: "testdb", SourceTable: "orders", ApplyIdentifier: "apply-old"},
		withoutSize(copies[0]), "a record written before drop identifiers is listed without one")

	moved, err := Destinations([]TableMove{{SchemaName: "testdb", TableName: "customers"}}, now)
	require.NoError(t, err)
	recorded := recordQuarantines(t, db, "apply-new", moved, now)
	require.Len(t, recorded, 1)
	assert.Equal(t, engine.PendingDropID("apply-new", "testdb", "customers"), recorded[0].DropID)
	assert.Equal(t, recorded[0].DropID, recordedDropID(t, db, moved[0].QuarantineTable))
	earlierID := recordedDropID(t, db, earlier)
	assert.Equal(t, engine.PendingDropID("apply-old", "testdb", "orders"), earlierID,
		"the earlier record gets the identifier its apply would have derived")

	again := recordQuarantines(t, db, "apply-new", moved, now)
	assert.Equal(t, recorded, again, "the next write keeps the identifiers already recorded")
	assert.Equal(t, earlierID, recordedDropID(t, db, earlier))
}

// Two targets of one apply share a server under physical schemas of their
// own, so the server holds a copy of the same drop for each. Both record the
// one drop ID, and neither record displaces the other.
func TestQuarantineLogKeepsOneDropsCopyForEachSchemaOnAServer(t *testing.T) {
	db := setupCleanerTest(t)
	now := time.Now()
	dropID := engine.PendingDropID("apply-control", "bikeshare", "orders")
	moved, err := Destinations([]TableMove{
		{SchemaName: "bikeshare_eu_qa", TableName: "orders"},
		{SchemaName: "bikeshare_us_qa", TableName: "orders"},
	}, now)
	require.NoError(t, err)
	for i := range moved {
		moved[i].DropID = dropID
	}

	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-eu", moved[:1], now)
	require.NoError(t, err)
	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-us", moved[1:], now)
	require.NoError(t, err)
	assert.Equal(t, dropID, recordedDropID(t, db, moved[0].QuarantineTable))
	assert.Equal(t, dropID, recordedDropID(t, db, moved[1].QuarantineTable))
}

// recordBeforeDropIdentifiers creates a quarantine log as it was before drop
// identifiers existed, with a record of apply-old quarantining testdb.table at
// quarantinedAt and the copy it names, and returns the copy's name.
func recordBeforeDropIdentifiers(t *testing.T, db *sql.DB, table string, quarantinedAt time.Time) string {
	t.Helper()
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
	name := TableName("testdb", table, quarantinedAt)
	_, err = db.ExecContext(t.Context(), "INSERT INTO `"+Database+"`.`"+LogTable+"` VALUES (?, 'testdb', ?, 'apply-old', ?)", name, table, quarantinedAt)
	require.NoError(t, err)
	createRecordedCopy(t, db, name)
	return name
}

// One DROP TABLE names `cafe` and `café`, two tables MySQL keeps apart. The
// log keeps their records apart as well, so the quarantine moves both, while a
// destination that differs from a recorded one only by case is still the same
// copy, as it is on a server that folds table names.
func TestQuarantineLogTellsDestinationsApartAsMySQLDoes(t *testing.T) {
	db := setupCleanerTest(t)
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
	_, err = Quarantine(t.Context(), db, slog.Default(), "", moved, now)
	require.NoError(t, err)
	assert.Contains(t, quarantinedTables(t, db), moved[0].QuarantineTable)
	assert.Contains(t, quarantinedTables(t, db), moved[1].QuarantineTable)

	folded := []QuarantinedTable{{SchemaName: "testdb", TableName: "cafe", QuarantineSchema: Database, QuarantineTable: strings.ToUpper(moved[0].QuarantineTable)}}
	_, err = RecordQuarantines(t.Context(), db, slog.Default(), "apply-b", withDropIDs("apply-b", folded), now)
	require.Error(t, err, "a destination differing only by case is the recorded copy")
	assert.Contains(t, err.Error(), "apply-a")
}

// A resume reads the quarantine log with whatever credentials it has. A target
// with no pending drops database, or one without the log, has no records. A
// log the account cannot read is an error, never an empty log: taking it for
// empty would let a DROP TABLE IF EXISTS of a table this apply already moved
// report the drop done without finding its copy.
func TestRecordedQuarantinesDistinguishesNoLogFromAnUnreadableOne(t *testing.T) {
	db := setupCleanerTest(t)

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

		limited, err := sql.Open("block-mysql", mysqlUserDSN(t, db, "pending_drops_blind", "GRANT SELECT ON `testdb`.* TO %s"))
		require.NoError(t, err)
		t.Cleanup(func() { utils.CloseAndLog(limited) })
		require.NoError(t, limited.PingContext(t.Context()))

		recorded, err := RecordedQuarantines(t.Context(), limited, "apply-a", "testdb", "orders")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read recorded quarantines of testdb.orders for apply apply-a")
		assert.Empty(t, recorded)
	})
}

// mysqlUserDSN creates a user holding only grants, each a GRANT statement
// with %s where the account goes, and returns a DSN that connects as it. The
// user is dropped when the test ends.
func mysqlUserDSN(t *testing.T, db *sql.DB, user string, grants ...string) string {
	t.Helper()
	const password = "pending-drops-test-pw"
	account := "'" + user + "'@'%'"
	_, err := db.ExecContext(t.Context(), "CREATE USER IF NOT EXISTS "+account+" IDENTIFIED BY '"+password+"'")
	require.NoError(t, err, "create user %s", user)
	t.Cleanup(func() {
		_, err := db.ExecContext(context.WithoutCancel(t.Context()), "DROP USER IF EXISTS "+account)
		assert.NoError(t, err, "drop user %s", user)
	})
	for _, grant := range grants {
		stmt := fmt.Sprintf(grant, account)
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	cfg, err := mysql.ParseDSN(sharedDSN)
	require.NoError(t, err)
	cfg.User, cfg.Passwd = user, password
	return cfg.FormatDSN()
}

// A cleaner account may drop an expired copy without any access to the
// quarantine log, so the listing of pending drops does not show the log. The
// log still marks the copy recorded, so the pass reads the log anyway, fails
// on the denied read, and drops nothing.
func TestCleaner_StopsWhenItCannotSeeTheQuarantineLog(t *testing.T) {
	db := setupCleanerTest(t)
	old := time.Now().Add(-8 * 24 * time.Hour)
	recordedCopy := recordQuarantine(t, db, "apply-a", "orders", old)
	createRecordedCopy(t, db, recordedCopy)
	markRecorded(t, db, recordedCopy)
	dsn := mysqlUserDSN(t, db, "pending_drops_no_log",
		"GRANT SELECT ON `testdb`.* TO %s",
		"GRANT SELECT, DROP ON `"+Database+"`.`"+recordedCopy+"` TO %s")
	cleaner := NewCleaner([]Target{{Database: "testdb", Environment: "staging", DSN: dsn, Locker: namedlock.MySQL{}}},
		DefaultRetention, false, slog.Default())

	err := cleaner.Run(t.Context())

	require.Error(t, err)
	assert.Contains(t, err.Error(), "read the recorded copies in "+Database+"."+LogTable)
	assert.Contains(t, quarantinedTables(t, db), recordedCopy, "a recorded copy is never dropped")
}

// A log missing its quarantine_table column is damaged, not merely older than
// the recorded mark, though reading the mark fails the same way on both. The
// pass stops before any drop instead of reading the damaged log as one with
// nothing recorded.
func TestCleaner_StopsOnALogMissingItsNameColumn(t *testing.T) {
	db := setupCleanerTest(t)
	expired := recordBeforeDropIdentifiers(t, db, "orders", time.Now().Add(-8*24*time.Hour))
	_, err := db.ExecContext(t.Context(), "ALTER TABLE `"+Database+"`.`"+LogTable+"` RENAME COLUMN `quarantine_table` TO `copy_name`")
	require.NoError(t, err)

	err = testCleaner(t, DefaultRetention, false).Run(t.Context())

	require.Error(t, err)
	assert.Contains(t, err.Error(), "its quarantine_table column cannot be read")
	assert.Contains(t, quarantinedTables(t, db), expired, "nothing is dropped")
}

// A quarantine log the cleaner cannot read stops the pass before any drop,
// under its own reason: the log marks the copies a control plane records,
// and a cleaner that cannot read the marks cannot tell which copies are its
// to drop.
func TestCleaner_ReportsAQuarantineLogItCannotRead(t *testing.T) {
	db := setupCleanerTest(t)
	expired := createQuarantinedTable(t, db, "old_orders", time.Now().Add(-8*24*time.Hour))
	breakQuarantineLog(t, db)
	reader := newManualMetricReader(t)

	err := testCleaner(t, DefaultRetention, false).Run(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "read the recorded copies in "+Database+"."+LogTable)
	assert.Equal(t, map[string]string{"testdb": "log_error"}, cleanupErrorReasonsByDatabase(t, reader))
	assert.Contains(t, quarantinedTables(t, db), expired, "nothing is dropped")
}

// logViewColumns are the quarantine log columns the views built by
// makeQuarantineLogReadOnly and makeQuarantineLogWritable expose.
const logViewColumns = "quarantine_table, apply_identifier, source_schema, source_table, " + dropIdentifierColumn + ", " + statusColumn + ", " + recordedColumn

// makeQuarantineLogReadOnly replaces the quarantine log with a view that lists
// the given records but refuses deletes, as a log the account can read but not
// write does.
func makeQuarantineLogReadOnly(t *testing.T, db *sql.DB, records ...string) {
	t.Helper()
	for _, stmt := range []string{
		fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", Database),
		fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`%s`", Database, LogTable),
		fmt.Sprintf("CREATE TABLE `%s`.`log_base` (quarantine_table varchar(64) NOT NULL, apply_identifier varchar(255) NOT NULL, "+
			"source_schema varchar(64) NOT NULL, source_table varchar(64) NOT NULL, %s varchar(64) NOT NULL, %s %s, %s %s)",
			Database, dropIdentifierColumn, statusColumn, statusColumnType, recordedColumn, recordedColumnType),
		fmt.Sprintf("CREATE VIEW `%s`.`%s` AS SELECT DISTINCT %s FROM `%s`.`log_base`", Database, LogTable, logViewColumns, Database),
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	for _, name := range records {
		_, err := db.ExecContext(t.Context(),
			fmt.Sprintf("INSERT INTO `%s`.`log_base` (quarantine_table, apply_identifier, source_schema, source_table, %s) VALUES (?, 'apply-old', 'testdb', ?, ?)",
				Database, dropIdentifierColumn),
			name, name, engine.PendingDropID("apply-old", "testdb", name))
		require.NoError(t, err)
	}
}

// makeQuarantineLogWritable replaces the read-only quarantine log built by
// makeQuarantineLogReadOnly with a view over the same records that accepts
// deletes, as when the account is given write access to the log.
func makeQuarantineLogWritable(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.ExecContext(t.Context(),
		fmt.Sprintf("CREATE OR REPLACE VIEW `%s`.`%s` AS SELECT %s FROM `%s`.`log_base`", Database, LogTable, logViewColumns, Database))
	require.NoError(t, err, "make the quarantine log writable")
}

// quarantineLogRecords returns the copies the quarantine log lists.
func quarantineLogRecords(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(),
		fmt.Sprintf("SELECT quarantine_table FROM `%s`.`%s` ORDER BY quarantine_table", Database, LogTable))
	require.NoError(t, err, "read the quarantine log")
	defer utils.CloseAndLog(rows)

	var names []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name), "scan quarantine log record")
		names = append(names, name)
	}
	require.NoError(t, rows.Err(), "iterate quarantine log records")
	return names
}

// A pass drops an expired copy and then cannot delete that copy's quarantine
// log record, because it can read the log but not write it. The pass fails
// under log_error, naming the record in its error and in its log, and the
// record stays. Once the log can be written, the next pass deletes the record
// and drops nothing more.
func TestCleaner_ReportsALogRecordItCannotDelete(t *testing.T) {
	db := setupCleanerTest(t)
	ctx := boundedContext(t)
	expired := createQuarantinedTable(t, db, "old_orders", time.Now().Add(-8*24*time.Hour))
	makeQuarantineLogReadOnly(t, db, expired)
	reader := newManualMetricReader(t)
	var logs bytes.Buffer
	cleaner := testCleanerLoggingTo(t, &logs, DefaultRetention, false)

	err := cleaner.Run(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "prune "+Database+"."+LogTable)
	assert.Contains(t, err.Error(), "delete log record of "+expired)
	assert.Equal(t, map[string]string{"testdb": "log_error"}, cleanupErrorReasonsByDatabase(t, reader))
	assert.NotContains(t, quarantinedTables(t, db), expired, "the copy is still dropped")
	assert.Equal(t, int64(1), counterTotal(t, reader, "schemabot.pending_drops.cleanup_dropped_total"))
	assert.Equal(t, []string{expired}, quarantineLogRecords(t, db), "the record the pass could not delete is still there")
	assert.Contains(t, logs.String(), "could not delete the quarantine log record of a copy that is gone")
	assert.Contains(t, logs.String(), "quarantine_table="+expired)

	makeQuarantineLogWritable(t, db)
	require.NoError(t, cleaner.Run(ctx))
	assert.Empty(t, quarantineLogRecords(t, db), "a later pass that can write the log deletes the record")
	assert.Equal(t, int64(1), counterTotal(t, reader, "schemabot.pending_drops.cleanup_dropped_total"), "the later pass drops nothing more")
}

// The quarantine log lives in the pending drops database beside the copies it
// describes. The cleaner never drops it or reports it unparseable, deletes the
// record of a copy once that copy is gone and past retention, whether the
// cleaner dropped it or its RENAME never landed, and keeps every record whose
// copy still exists or is still within retention. A dry run deletes nothing
// and reports the records a live pass would delete.
func TestCleaner_KeepsTheQuarantineLogInStepWithTheCopies(t *testing.T) {
	now := time.Now()
	old := now.Add(-8 * 24 * time.Hour)

	seed := func(t *testing.T) (*sql.DB, map[string]string) {
		db := setupCleanerTest(t)
		names := map[string]string{
			"expired copy":       createQuarantinedTable(t, db, "old_orders", old),
			"fresh copy":         createQuarantinedTable(t, db, "new_orders", now),
			"expired, no copy":   recordQuarantine(t, db, "apply-a", "never_moved", old),
			"fresh, no copy yet": recordQuarantine(t, db, "apply-a", "moving", now),
		}
		recordQuarantines(t, db, "apply-a", []QuarantinedTable{
			{SchemaName: "testdb", TableName: "old_orders", QuarantineSchema: Database, QuarantineTable: names["expired copy"]},
			{SchemaName: "testdb", TableName: "new_orders", QuarantineSchema: Database, QuarantineTable: names["fresh copy"]},
		}, now)
		return db, names
	}
	logged := func(t *testing.T, db *sql.DB) []string {
		var names []string
		for _, table := range []string{"old_orders", "new_orders", "never_moved", "moving"} {
			names = append(names, recordedNames(t, db, "apply-a", table)...)
		}
		return names
	}

	t.Run("a cleaning pass", func(t *testing.T) {
		db, names := seed(t)
		reader := newManualMetricReader(t)
		require.NoError(t, testCleaner(t, DefaultRetention, false).Run(t.Context()))

		assert.Contains(t, quarantinedTables(t, db), LogTable, "the log is never dropped")
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(t.Context(), &rm))
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				assert.NotEqual(t, "schemabot.pending_drops.cleanup_skipped_total", m.Name, "the log is not reported as an unparseable quarantine")
			}
		}
		assert.Empty(t, cleanupErrorReasonsByDatabase(t, reader))
		assert.ElementsMatch(t, []string{names["fresh copy"], names["fresh, no copy yet"]}, logged(t, db))
	})

	t.Run("a dry run", func(t *testing.T) {
		db, names := seed(t)
		var logs bytes.Buffer
		require.NoError(t, testCleanerLoggingTo(t, &logs, DefaultRetention, true).Run(t.Context()))

		assert.ElementsMatch(t, []string{names["expired copy"], names["fresh copy"], names["expired, no copy"], names["fresh, no copy yet"]}, logged(t, db))
		assert.Contains(t, logs.String(), "would_prune_log_records=1")
		assert.Contains(t, logs.String(), "quarantine_table="+names["expired, no copy"], "the record a live pass would delete is named")
		assert.NotContains(t, logs.String(), "quarantine_table="+names["expired copy"], "a copy a dry run leaves in place keeps its record")
	})
}

// markRecorded marks the log record of the copy named quarantineTable as one
// a control plane records.
func markRecorded(t *testing.T, db *sql.DB, quarantineTable string) {
	t.Helper()
	result, err := db.ExecContext(t.Context(),
		"UPDATE `"+Database+"`.`"+LogTable+"` SET `"+recordedColumn+"` = 1 WHERE quarantine_table = ?", quarantineTable)
	require.NoError(t, err)
	affected, err := result.RowsAffected()
	require.NoError(t, err)
	require.Equal(t, int64(1), affected, "mark %s recorded", quarantineTable)
}

// A control plane records two expired copies: one still in pending drops,
// and one its drop driver has already dropped, whose record waits for the
// driver to prune it. A third expired copy predates the rows. The cleaner
// drops only the third and deletes no record of the first two, so a copy one
// deployment records is never dropped by another deployment's cleaner.
func TestCleaner_LeavesTheCopiesAControlPlaneRecords(t *testing.T) {
	db := setupCleanerTest(t)
	old := time.Now().Add(-8 * 24 * time.Hour)
	recordedCopy := createQuarantinedTable(t, db, "orders", old)
	unrecordedCopy := createQuarantinedTable(t, db, "customers", old)
	recordQuarantines(t, db, "apply-a", []QuarantinedTable{
		{SchemaName: "testdb", TableName: "orders", QuarantineSchema: Database, QuarantineTable: recordedCopy},
		{SchemaName: "testdb", TableName: "customers", QuarantineSchema: Database, QuarantineTable: unrecordedCopy},
	}, old)
	droppedByDriver := recordQuarantine(t, db, "apply-a", "invoices", old)
	markRecorded(t, db, recordedCopy)
	markRecorded(t, db, droppedByDriver)

	var logs bytes.Buffer
	require.NoError(t, testCleanerLoggingTo(t, &logs, DefaultRetention, false).Run(t.Context()))

	tables := quarantinedTables(t, db)
	assert.Contains(t, tables, recordedCopy, "a recorded copy is the drop driver's to expire")
	assert.NotContains(t, tables, unrecordedCopy, "a copy that predates the rows is still the cleaner's")
	assert.Equal(t, []string{recordedCopy}, recordedNames(t, db, "apply-a", "orders"))
	assert.Equal(t, []string{droppedByDriver}, recordedNames(t, db, "apply-a", "invoices"), "the record of a recorded copy is the drop driver's to prune")
	assert.Empty(t, recordedNames(t, db, "apply-a", "customers"))
	assert.Contains(t, logs.String(), "skipped_recorded=1")
}

// A control plane marks a record after the pass read the log, so the pass
// holds it as unrecorded. The prune deletes the record of an unrecorded copy
// that is gone and keeps the record the control plane marked, because each
// delete re-checks the mark on the row.
func TestCleaner_PruneKeepsARecordMarkedAfterThePassReadTheLog(t *testing.T) {
	db := setupCleanerTest(t)
	old := time.Now().Add(-8 * 24 * time.Hour)
	markedLate := recordQuarantine(t, db, "apply-a", "orders", old)
	unrecorded := recordQuarantine(t, db, "apply-a", "customers", old)
	markRecorded(t, db, markedLate)
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	target := Target{Database: "testdb", Environment: "staging", DSN: sharedDSN, Locker: namedlock.MySQL{}}

	pruned, err := testCleaner(t, DefaultRetention, false).pruneQuarantineLog(t.Context(), conn, target, true, true, nil, map[string]struct{}{}, time.Now().Add(-DefaultRetention))

	require.NoError(t, err)
	assert.Equal(t, 1, pruned)
	assert.Equal(t, []string{markedLate}, recordedNames(t, db, "apply-a", "orders"), "a recorded copy's record is the drop driver's to prune")
	assert.Empty(t, recordedNames(t, db, "apply-a", "customers"), "the record of %s is the cleaner's to prune", unrecorded)
}

// A log written before the recorded mark existed marks nothing, so the
// cleaner drops its expired copy as it always has, and the pass adds the mark
// to the log.
func TestCleaner_ReadsALogWrittenBeforeTheRecordedMark(t *testing.T) {
	db := setupCleanerTest(t)
	expired := recordBeforeDropIdentifiers(t, db, "orders", time.Now().Add(-8*24*time.Hour))

	require.NoError(t, testCleaner(t, DefaultRetention, false).Run(t.Context()))

	assert.NotContains(t, quarantinedTables(t, db), expired)
	has, err := logHasColumn(t.Context(), db, recordedColumn)
	require.NoError(t, err)
	assert.True(t, has, "the pass adds the recorded mark")
}
