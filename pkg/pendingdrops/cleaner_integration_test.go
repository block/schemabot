//go:build integration

package pendingdrops

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/testutil"

	_ "github.com/block/mysql"
)

var sharedDSN string

func TestMain(m *testing.M) {
	ctx := context.Background()

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testutil.MySQLContainerRequest("mysql:8.0", "testdb"),
		Started:          true,
	})
	if err != nil {
		log.Fatalf("start mysql container: %v", err)
	}

	sharedDSN, err = testutil.MySQLDSN(ctx, container, "testdb", "parseTime=true")
	if err != nil {
		log.Fatalf("build mysql dsn: %v", err)
	}

	// The PostgreSQL cleaner tests share one server, started on first use.
	code := testutil.RunWithSharedPostgres(m)

	if err := container.Terminate(ctx); err != nil {
		log.Printf("terminate mysql container: %v", err)
	}
	os.Exit(code)
}

func setupCleanerTest(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("block-mysql", sharedDSN)
	require.NoError(t, err, "connect to mysql")
	t.Cleanup(func() { utils.CloseAndLog(db) })
	require.NoError(t, testutil.PingMySQL(t.Context(), db), "reach mysql")

	_, err = db.ExecContext(t.Context(), fmt.Sprintf("DROP DATABASE IF EXISTS `%s`", Database))
	require.NoError(t, err, "reset quarantine database")
	return db
}

// createQuarantinedTable creates a table in the quarantine database named as
// if it was quarantined at the given time.
func createQuarantinedTable(t *testing.T, db *sql.DB, table string, quarantinedAt time.Time) string {
	t.Helper()
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", Database))
	require.NoError(t, err, "create quarantine database")

	name := TableName("testdb", table, quarantinedAt)
	_, err = db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT)", Database, name))
	require.NoError(t, err, "create quarantined table")
	return name
}

// createUnparseableQuarantineTable creates a table in the quarantine database
// whose name carries no timestamp prefix.
func createUnparseableQuarantineTable(t *testing.T, db *sql.DB, name string) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", Database))
	require.NoError(t, err, "create quarantine database")
	_, err = db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT)", Database, name))
	require.NoError(t, err, "create unparseable quarantined table")
}

func quarantinedTables(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(),
		"SELECT table_name FROM information_schema.tables WHERE table_schema = ? ORDER BY table_name",
		Database)
	require.NoError(t, err, "query quarantined tables")
	defer utils.CloseAndLog(rows)

	var tables []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name), "scan table name")
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err(), "iterate quarantined tables")
	return tables
}

func testCleaner(t *testing.T, retention time.Duration, dryRun bool) *Cleaner {
	t.Helper()
	return testCleanerLoggingTo(t, os.Stdout, retention, dryRun)
}

// testCleanerLoggingTo builds a cleaner over the shared target whose logs go
// to logs, for tests that assert on what a pass reports.
func testCleanerLoggingTo(t *testing.T, logs io.Writer, retention time.Duration, dryRun bool) *Cleaner {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	targets := []Target{{Database: "testdb", Environment: "staging", DSN: sharedDSN, Locker: namedlock.MySQL{}}}
	return NewCleaner(targets, retention, dryRun, logger)
}

// breakQuarantineLog replaces the quarantine log with a view over a base table
// that no longer exists, so the log is listed but cannot be read.
func breakQuarantineLog(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, stmt := range []string{
		fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", Database),
		fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`%s`", Database, LogTable),
		fmt.Sprintf("CREATE TABLE `%s`.`log_base` (quarantine_table varchar(64) NOT NULL)", Database),
		fmt.Sprintf("CREATE VIEW `%s`.`%s` AS SELECT quarantine_table FROM `%s`.`log_base`", Database, LogTable, Database),
		fmt.Sprintf("DROP TABLE `%s`.`log_base`", Database),
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
}

// createUndroppableQuarantinedTable creates an expired copy that a child table
// references, so the cleaner's DROP of it fails.
func createUndroppableQuarantinedTable(t *testing.T, db *sql.DB, table string, quarantinedAt time.Time) string {
	t.Helper()
	expired := createQuarantinedTable(t, db, table, quarantinedAt)
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("ALTER TABLE `%s`.`%s` ADD PRIMARY KEY (id)", Database, expired))
	require.NoError(t, err, "add parent primary key")
	_, err = db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`child_table` (id INT PRIMARY KEY, parent_id INT, CONSTRAINT fk_pending_parent FOREIGN KEY (parent_id) REFERENCES `%s`.`%s` (id))", Database, Database, expired))
	require.NoError(t, err, "create referencing child table")
	t.Cleanup(func() {
		_, cleanupErr := db.ExecContext(context.WithoutCancel(t.Context()), fmt.Sprintf("DROP TABLE IF EXISTS `%s`.`child_table`", Database))
		require.NoError(t, cleanupErr, "drop child table")
	})
	return expired
}

// The cleaner drops quarantined tables older than the retention period and
// keeps fresh ones, so an accidental drop stays recoverable for the full
// retention window while expired tables are reclaimed.
func TestCleaner_DropsExpiredKeepsFresh(t *testing.T) {
	db := setupCleanerTest(t)

	now := time.Now()
	expired := createQuarantinedTable(t, db, "old_table", now.Add(-8*24*time.Hour))
	fresh := createQuarantinedTable(t, db, "new_table", now.Add(-1*24*time.Hour))

	cleaner := testCleaner(t, DefaultRetention, false)
	require.NoError(t, cleaner.Run(t.Context()))

	remaining := quarantinedTables(t, db)
	assert.NotContains(t, remaining, expired, "expired table should be dropped")
	assert.Contains(t, remaining, fresh, "fresh table should be kept")
}

// Tables whose names carry no valid timestamp prefix are never dropped: their
// age is unknown, so deleting them could destroy data that was quarantined
// recently or placed there manually.
func TestCleaner_NeverDropsUnparseableNames(t *testing.T) {
	db := setupCleanerTest(t)

	createUnparseableQuarantineTable(t, db, "manually_parked_table")

	cleaner := testCleaner(t, DefaultRetention, false)
	require.NoError(t, cleaner.Run(t.Context()))

	remaining := quarantinedTables(t, db)
	assert.Contains(t, remaining, "manually_parked_table")
}

// Dry-run mode reports expired tables without dropping them so operators can
// preview a retention change safely.
func TestCleaner_DryRunDropsNothing(t *testing.T) {
	db := setupCleanerTest(t)

	expired := createQuarantinedTable(t, db, "old_table", time.Now().Add(-30*24*time.Hour))

	cleaner := testCleaner(t, DefaultRetention, true)
	require.NoError(t, cleaner.Run(t.Context()))

	remaining := quarantinedTables(t, db)
	assert.Contains(t, remaining, expired, "dry run must not drop tables")
}

// A server quarantined tables before drop identifiers existed and no apply
// has written to its log since. One record's copy is gone, and another was
// written with no apply identifier. The next cleanup pass prunes the record
// whose copy is gone and past retention, then gives each remaining record the identifier its
// own columns derive, so the copy can be restored by the ID of the drop that
// moved it. A dry run leaves the log as it is.
func TestCleaner_GivesRecordsWrittenBeforeDropIdentifiersTheIDTheirColumnsDerive(t *testing.T) {
	db := setupCleanerTest(t)
	now := time.Now().UTC().Truncate(time.Millisecond)
	earlier := recordBeforeDropIdentifiers(t, db, "orders", now.Add(-time.Hour))
	goneAt := now.Add(-8 * 24 * time.Hour)
	gone := TableName("testdb", "customers", goneAt)
	unattributedAt := now.Add(-3 * time.Hour)
	unattributed := TableName("testdb", "invoices", unattributedAt)
	for _, record := range []struct {
		name, table, apply string
		at                 time.Time
	}{
		{gone, "customers", "apply-old", goneAt},
		{unattributed, "invoices", "", unattributedAt},
	} {
		_, err := db.ExecContext(t.Context(), "INSERT INTO `"+Database+"`.`"+LogTable+"` VALUES (?, 'testdb', ?, ?, ?)",
			record.name, record.table, record.apply, record.at)
		require.NoError(t, err, "record %s before drop identifiers", record.name)
	}
	createRecordedCopy(t, db, unattributed)

	require.NoError(t, testCleaner(t, DefaultRetention, true).Run(t.Context()))
	hasDropID, err := logHasDropIdentifier(t.Context(), db)
	require.NoError(t, err)
	assert.False(t, hasDropID, "a dry run does not change the log")

	require.NoError(t, testCleaner(t, DefaultRetention, false).Run(t.Context()))
	assert.Equal(t, engine.PendingDropID("apply-old", "testdb", "orders"), recordedDropID(t, db, earlier),
		"the record gets the identifier its apply derives on every target")
	assert.Equal(t, engine.PendingDropID(unattributed, "testdb", "invoices"), recordedDropID(t, db, unattributed),
		"a record with no apply derives its identifier from its own copy")
	assert.ElementsMatch(t, []string{earlier, unattributed}, quarantineLogRecords(t, db),
		"the record whose copy is gone is pruned")
	assert.Contains(t, quarantinedTables(t, db), earlier, "the copy is kept until it expires")
}

// A target without a quarantine database is a no-op, so the cleaner is safe to
// run against databases that never had a schema change drop a table.
func TestCleaner_NoQuarantineDatabase(t *testing.T) {
	db := setupCleanerTest(t)

	cleaner := testCleaner(t, DefaultRetention, false)
	require.NoError(t, cleaner.Run(t.Context()))

	var dbCount int
	err := db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = ?", Database).Scan(&dbCount)
	require.NoError(t, err)
	assert.Equal(t, 0, dbCount, "cleaner must not create the quarantine database")
}

// A custom retention shorter than the default is honored.
func TestCleaner_CustomRetention(t *testing.T) {
	db := setupCleanerTest(t)

	now := time.Now()
	expired := createQuarantinedTable(t, db, "two_days_old", now.Add(-2*24*time.Hour))
	fresh := createQuarantinedTable(t, db, "hours_old", now.Add(-2*time.Hour))

	cleaner := testCleaner(t, 24*time.Hour, false)
	require.NoError(t, cleaner.Run(t.Context()))

	remaining := quarantinedTables(t, db)
	assert.NotContains(t, remaining, expired)
	assert.Contains(t, remaining, fresh)
}

// A table-level cleanup failure is surfaced to the caller while the table
// remains quarantined for the next cleanup pass, its quarantine log record
// with it.
func TestCleaner_DropFailureReturnsError(t *testing.T) {
	db := setupCleanerTest(t)

	quarantinedAt := time.Now().Add(-8 * 24 * time.Hour)
	expired := createUndroppableQuarantinedTable(t, db, "parent_table", quarantinedAt)
	recordQuarantines(t, db, "apply-a", []QuarantinedTable{
		{SchemaName: "testdb", TableName: "parent_table", QuarantineSchema: Database, QuarantineTable: expired},
	}, quarantinedAt)

	cleaner := testCleaner(t, DefaultRetention, false)
	require.Error(t, cleaner.Run(t.Context()))

	remaining := quarantinedTables(t, db)
	assert.Contains(t, remaining, expired, "failed drop should remain quarantined")
	recorded, err := RecordedQuarantines(t.Context(), db, "apply-a", "testdb", "parent_table")
	require.NoError(t, err)
	require.Len(t, recorded, 1, "the record of a copy that is still there is kept")
	assert.Equal(t, expired, recorded[0].QuarantineTable)
}

// stuckReleaseLocker takes and reports the lock through the real MySQL locker
// but never answers a release, as a release sent down a half-open connection
// is never answered. The lock is therefore still held on the pass's session
// when the release gives up, and only the pass closing its pool frees it.
type stuckReleaseLocker struct {
	namedlock.MySQL
}

func (stuckReleaseLocker) Release(ctx context.Context, _ *sql.Conn, _ string) (bool, error) {
	<-ctx.Done()
	return false, ctx.Err()
}

// A pass whose release is never answered ends at the release bound rather
// than pinning the cleaner, and the server frees the cleanup lock once the
// pass has closed its pool, so the next pass on this target can take it.
func TestCleaner_PassEndsWhenTheReleaseIsNeverAnswered(t *testing.T) {
	previous := lockReleaseTimeout
	lockReleaseTimeout = 200 * time.Millisecond
	t.Cleanup(func() { lockReleaseTimeout = previous })
	db := setupCleanerTest(t)

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	target := Target{Database: "testdb", Environment: "staging", DSN: sharedDSN, Locker: stuckReleaseLocker{}}
	cleaner := NewCleaner([]Target{target}, DefaultRetention, false, logger)

	done := make(chan error, 1)
	go func() { done <- cleaner.Run(t.Context()) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("the cleanup pass did not end at the release bound")
	}
	assert.Contains(t, logs.String(), "failed to release pending drops cleanup lock")
	assert.Contains(t, logs.String(), context.DeadlineExceeded.Error())

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	require.Eventually(t, func() bool {
		acquired, err := namedlock.MySQL{}.Acquire(t.Context(), conn, targetLockName(target), 0)
		return err == nil && acquired
	}, 10*time.Second, 100*time.Millisecond, "the cleanup lock must be free once the pass has closed its pool")
}

// counterTotal collects the named counter and returns the sum of its
// datapoints, or zero when nothing was counted.
func counterTotal(t *testing.T, reader *sdkmetric.ManualReader, name string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.Truef(t, ok, "%s must be an int64 sum", name)
			for _, dp := range sum.DataPoints {
				total += dp.Value
			}
		}
	}
	return total
}

// cleanerTestDeadline bounds a cleanup pass and the lock calls around it in a
// test, so a target that stops answering fails the test with a deadline error
// instead of holding the package until the test binary's own timeout.
const cleanerTestDeadline = 30 * time.Second

// boundedContext returns the test's context with cleanerTestDeadline on it.
func boundedContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), cleanerTestDeadline)
	t.Cleanup(cancel)
	return ctx
}

// waitRecordingLocker is the real MySQL locker that also records how long each
// Acquire was told to wait for the lock.
type waitRecordingLocker struct {
	namedlock.MySQL
	waits []time.Duration
}

func (l *waitRecordingLocker) Acquire(ctx context.Context, conn *sql.Conn, name string, wait time.Duration) (bool, error) {
	l.waits = append(l.waits, wait)
	return l.MySQL.Acquire(ctx, conn, name, wait)
}

// Two SchemaBot instances clean the same target. While one holds the cleanup
// lock, the other skips the target for this pass without waiting for the lock:
// it drops no copy, deletes no quarantine log record, reports no error, and
// logs and counts the skip, so two passes never race to clean the same target.
// Once the lock is free, the next pass drops the expired copy and deletes the
// record of a copy that is gone.
func TestCleaner_SkipsATargetAnotherInstanceIsCleaning(t *testing.T) {
	db := setupCleanerTest(t)
	ctx := boundedContext(t)
	old := time.Now().Add(-8 * 24 * time.Hour)
	expired := createQuarantinedTable(t, db, "old_orders", old)
	gone := recordQuarantine(t, db, "apply-a", "never_moved", old)

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	locker := &waitRecordingLocker{}
	target := Target{Database: "testdb", Environment: "staging", DSN: sharedDSN, Locker: locker}
	cleaner := NewCleaner([]Target{target}, DefaultRetention, false, logger)
	lockName := targetLockName(target)

	otherInstance, err := db.Conn(ctx)
	require.NoError(t, err)
	defer utils.CloseAndLog(otherInstance)
	acquired, err := namedlock.MySQL{}.Acquire(ctx, otherInstance, lockName, 0)
	require.NoError(t, err)
	require.True(t, acquired, "the other instance must hold the cleanup lock")

	reader := newManualMetricReader(t)
	require.NoError(t, cleaner.Run(ctx))

	assert.Contains(t, quarantinedTables(t, db), expired, "a skipped pass drops nothing")
	assert.Equal(t, []string{gone}, recordedNames(t, db, "apply-a", "never_moved"), "a skipped pass deletes no log record")
	assert.Equal(t, int64(1), counterTotal(t, reader, "schemabot.pending_drops.cleanup_lock_skipped_total"))
	assert.Empty(t, cleanupErrorReasonsByDatabase(t, reader), "a skipped pass is not a failure")
	assert.Contains(t, logs.String(), "pending drops cleanup skipped: another instance holds the cleanup lock")
	assert.Contains(t, logs.String(), "lock_name="+lockName)

	released, err := namedlock.MySQL{}.Release(ctx, otherInstance, lockName)
	require.NoError(t, err)
	require.True(t, released)
	require.NoError(t, cleaner.Run(ctx))
	assert.NotContains(t, quarantinedTables(t, db), expired, "the next pass with the lock free drops the expired copy")
	assert.Empty(t, recordedNames(t, db, "apply-a", "never_moved"), "the next pass with the lock free deletes the record of the copy that is gone")
	assert.Equal(t, []time.Duration{0, 0}, locker.waits, "a pass never waits for the cleanup lock")
}

// failingAcquireLocker is the real MySQL locker except that taking the lock
// fails, as it does when the target rejects the lock call.
type failingAcquireLocker struct {
	namedlock.MySQL
}

func (failingAcquireLocker) Acquire(context.Context, *sql.Conn, string, time.Duration) (bool, error) {
	return false, errors.New("lock call rejected by the target")
}

// A pass that cannot tell whether it holds the cleanup lock must not clean:
// it fails the target under target_error and leaves every copy in place for
// the next pass.
func TestCleaner_FailsATargetWhoseLockCannotBeTaken(t *testing.T) {
	db := setupCleanerTest(t)
	expired := createQuarantinedTable(t, db, "old_orders", time.Now().Add(-8*24*time.Hour))

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	target := Target{Database: "testdb", Environment: "staging", DSN: sharedDSN, Locker: failingAcquireLocker{}}
	cleaner := NewCleaner([]Target{target}, DefaultRetention, false, logger)
	reader := newManualMetricReader(t)

	err := cleaner.Run(boundedContext(t))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "acquire advisory lock on testdb/staging")
	assert.Contains(t, err.Error(), "lock call rejected by the target")
	assert.Equal(t, map[string]string{"testdb": "target_error"}, cleanupErrorReasonsByDatabase(t, reader))
	assert.Contains(t, quarantinedTables(t, db), expired, "a pass without the lock drops nothing")
}

// An unreachable target fails the pass with an error but does not panic; the
// failed target is retried on the next pass.
func TestCleaner_UnreachableTargetReturnsError(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	targets := []Target{{Database: "downdb", Environment: "staging", DSN: "root:wrong@tcp(127.0.0.1:1)/missing?timeout=2s", Locker: namedlock.MySQL{}}}
	cleaner := NewCleaner(targets, DefaultRetention, false, logger)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.Error(t, cleaner.Run(ctx))
}
