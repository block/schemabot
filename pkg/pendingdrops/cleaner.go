package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/postgresconn"
)

// serverLockName is the cleanup lock, one name for the whole server. The
// pending drops database belongs to the server, not to any one SchemaBot
// database, and a cleaner for one database drops every expired copy in it, so
// every cleaner and every restore on the server takes this one lock. A MySQL
// named lock is held across the whole server, so the name needs no server in
// it.
const serverLockName = "schemabot_pending_drops"

// Target is one database the cleaner inspects. The DSN must be resolved
// (no secret references) and reachable from this process.
type Target struct {
	// Database is the SchemaBot database name, used for logs and metrics.
	Database string

	// Environment is the SchemaBot environment name, used for logs and metrics.
	Environment string

	// DSN is the resolved connection string for the target.
	DSN string

	// Postgres marks a PostgreSQL target, whose quarantined tables each sit
	// in a schema of their own (QuarantineSchemaName). Otherwise the target
	// is MySQL, with its quarantined tables in the _pending_drops database.
	Postgres bool

	// Locker is the advisory-lock implementation for this target's engine,
	// used to serialize cleanup across SchemaBot instances with a
	// session-scoped lock held on the pinned target connection. The producer
	// chooses it per target because one cleanup pass can span heterogeneous
	// engines. A target without a locker fails closed rather than assuming
	// MySQL semantics.
	Locker namedlock.Locker
}

// Cleaner permanently drops quarantined tables from _pending_drops once they
// are older than the retention period. Tables whose names do not carry a
// valid timestamp prefix are never dropped because their age is unknown.
type Cleaner struct {
	targets   []Target
	retention time.Duration
	dryRun    bool
	logger    *slog.Logger

	// nowFunc is overridable for testing.
	nowFunc func() time.Time
}

// NewCleaner creates a Cleaner for the given targets. When dryRun is true,
// the cleaner logs the tables it would drop without dropping them.
func NewCleaner(targets []Target, retention time.Duration, dryRun bool, logger *slog.Logger) *Cleaner {
	if retention <= 0 {
		retention = DefaultRetention
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Cleaner{
		targets:   targets,
		retention: retention,
		dryRun:    dryRun,
		logger:    logger,
		nowFunc:   time.Now,
	}
}

// Run performs one cleanup pass over every target. Targets are independent:
// a failure on one target is logged and counted, and the pass continues with
// the remaining targets. The last error is returned so callers can surface
// that the pass was incomplete.
func (c *Cleaner) Run(ctx context.Context) error {
	var lastErr error
	for _, target := range c.targets {
		if err := c.cleanTarget(ctx, target); err != nil {
			c.logger.Error("pending drops cleanup failed for target; continuing with remaining targets",
				"database", target.Database,
				"environment", target.Environment,
				"error", err,
			)
			lastErr = err
		}
	}
	return lastErr
}

// cleanTarget connects to one target, serializes against other SchemaBot
// instances with an advisory lock, and drops expired quarantined tables.
func (c *Cleaner) cleanTarget(ctx context.Context, target Target) error {
	// A missing locker is a producer wiring bug, not a connectivity failure:
	// it fails every pass until the producer is fixed, so it gets its own
	// metric reason instead of blending into transient target errors.
	if target.Locker == nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "locker_missing")
		return fmt.Errorf("target %s/%s has no advisory locker; cleanup cannot serialize across instances without one", target.Database, target.Environment)
	}

	open := func(dsn string) (*sql.DB, error) { return mysqlconn.Open(dsn) }
	if target.Postgres {
		open = func(dsn string) (*sql.DB, error) { return postgresconn.Open(dsn) }
	}
	db, err := open(target.DSN)
	if err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "target_error")
		return fmt.Errorf("open target %s/%s: %w", target.Database, target.Environment, err)
	}
	defer utils.CloseAndLog(db)

	if err := db.PingContext(ctx); err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "target_error")
		return fmt.Errorf("ping target %s/%s: %w", target.Database, target.Environment, err)
	}
	if target.Postgres {
		// A PostgreSQL advisory lock holds only while the connection keeps
		// one server session, which a transaction-mode pooler breaks; the
		// pass refuses to run without the exclusion rather than race another
		// instance's pass.
		if err := (namedlock.Postgres{}).VerifySessionAffinity(ctx, db); err != nil {
			metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "target_error")
			return fmt.Errorf("verify target %s/%s keeps one session per connection for the cleanup lock: %w", target.Database, target.Environment, err)
		}
	}

	// The advisory lock is session-scoped, so hold one connection for the
	// whole pass.
	conn, err := db.Conn(ctx)
	if err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "target_error")
		return fmt.Errorf("acquire connection for %s/%s: %w", target.Database, target.Environment, err)
	}
	defer utils.CloseAndLog(conn)

	lockName := serverLockName
	acquired, err := target.Locker.Acquire(ctx, conn, lockName, 0)
	if err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "target_error")
		return fmt.Errorf("acquire advisory lock on %s/%s: %w", target.Database, target.Environment, err)
	}
	if !acquired {
		c.logger.Info("pending drops cleanup skipped: another instance holds the cleanup lock",
			"database", target.Database,
			"environment", target.Environment,
			"lock_name", lockName,
		)
		metrics.RecordPendingDropsCleanupLockSkipped(ctx, target.Database, target.Environment)
		return nil
	}
	defer c.releaseCleanupLock(ctx, target, conn, lockName)

	if target.Postgres {
		return c.cleanPostgresTarget(ctx, target, conn)
	}
	return c.cleanMySQLTarget(ctx, target, db, conn)
}

// cleanMySQLTarget drops the expired quarantined tables in a MySQL target's
// _pending_drops database and prunes its quarantine log, on a connection
// that holds the cleanup lock. The log's upgrade runs on db, the pool, since a
// statement it kills on cancel needs a second connection to kill it from.
func (c *Cleaner) cleanMySQLTarget(ctx context.Context, target Target, db *sql.DB, conn *sql.Conn) error {
	exists, err := pendingDropsDatabaseExists(ctx, conn)
	if err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "target_error")
		return fmt.Errorf("check %s database on %s/%s: %w", Database, target.Database, target.Environment, err)
	}
	if !exists {
		c.logger.Debug("pending drops cleanup: no quarantine database on target, nothing to clean",
			"database", target.Database,
			"environment", target.Environment,
		)
		return nil
	}

	tables, err := listPendingDropTables(ctx, conn)
	if err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "target_error")
		return fmt.Errorf("list %s tables on %s/%s: %w", Database, target.Database, target.Environment, err)
	}

	// The quarantine log records which apply moved each table here; it is
	// not a quarantined table and is never dropped. It also marks the copies
	// a control plane records, which no cleaner drops, so a log that cannot
	// be read stops the pass before any drop. The log is read whether or not
	// the listing shows it, since the listing hides a table the account
	// cannot access, and a log hidden that way still marks copies.
	hasLog := slices.Contains(tables, LogTable)
	recorded, logHasMark, err := recordedCopies(ctx, conn, c.logger)
	if err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "log_error")
		return fmt.Errorf("read the recorded copies in %s.%s on %s/%s before dropping anything: %w", Database, LogTable, target.Database, target.Environment, err)
	}

	now := c.nowFunc()
	cutoff := now.Add(-c.retention)
	var dropped, wouldDrop, kept, skipped, skippedRecorded int
	var dropErr error
	remaining := make([]string, 0, len(tables))

	for _, tableName := range tables {
		if tableName == LogTable {
			continue
		}
		if isRecorded(recorded, tableName) {
			c.logger.Debug("pending drops cleanup: a control plane records this copy and expires it, so the cleaner leaves it",
				"database", target.Database,
				"environment", target.Environment,
				"table", tableName,
			)
			remaining = append(remaining, tableName)
			skippedRecorded++
			continue
		}
		quarantinedAt, ok := ParseTimestamp(tableName)
		if !ok {
			c.logger.Warn("pending drops cleanup: table name has no valid timestamp prefix, table will never be auto-dropped",
				"database", target.Database,
				"environment", target.Environment,
				"table", tableName,
			)
			metrics.RecordPendingDropsCleanupSkipped(ctx, target.Database, target.Environment)
			remaining = append(remaining, tableName)
			skipped++
			continue
		}
		if !quarantinedAt.Before(cutoff) {
			remaining = append(remaining, tableName)
			kept++
			continue
		}

		age := now.Sub(quarantinedAt).Round(time.Hour)
		if c.dryRun {
			c.logger.Info("pending drops cleanup dry run: table would be dropped",
				"database", target.Database,
				"environment", target.Environment,
				"table", tableName,
				"age", age,
			)
			remaining = append(remaining, tableName)
			wouldDrop++
			continue
		}

		dropSQL := fmt.Sprintf("DROP TABLE IF EXISTS %s.%s", quoteIdentifier(Database), quoteIdentifier(tableName))
		if _, err := conn.ExecContext(ctx, dropSQL); err != nil {
			c.logger.Error("pending drops cleanup: drop failed, table remains quarantined until the next pass",
				"database", target.Database,
				"environment", target.Environment,
				"table", tableName,
				"error", err,
			)
			metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "drop_error")
			remaining = append(remaining, tableName)
			dropErr = err
			continue
		}
		c.logger.Info("pending drops cleanup: dropped expired quarantined table",
			"database", target.Database,
			"environment", target.Environment,
			"table", tableName,
			"age", age,
		)
		metrics.RecordPendingDropsCleanupDropped(ctx, target.Database, target.Environment)
		dropped++
	}

	prunedRecords, logErr := c.pruneQuarantineLog(ctx, conn, target, hasLog, logHasMark, remaining, recorded, cutoff)

	// A log no apply has written since drop identifiers existed still names
	// its copies by table only, so the pass gives each record an identifier,
	// which is what a restore takes. It runs after the prune, so a record
	// whose copy is gone is not identified first. A dry run changes nothing
	// on the target.
	var upgradeErr error
	if hasLog && !c.dryRun {
		upgradeErr = upgradeLog(ctx, poolSession{db: db, logger: c.logger}, c.logger)
	}

	attrs := []any{
		"database", target.Database,
		"environment", target.Environment,
		"dry_run", c.dryRun,
		"kept", kept,
		"skipped_unparseable", skipped,
		"skipped_recorded", skippedRecorded,
	}
	if c.dryRun {
		attrs = append(attrs, "would_drop", wouldDrop, "would_prune_log_records", prunedRecords)
	} else {
		attrs = append(attrs, "dropped", dropped, "pruned_log_records", prunedRecords)
	}
	c.logger.Info("pending drops cleanup pass complete", attrs...)

	// Both causes are kept: a pass that could neither drop a copy nor read
	// the log has two things for an operator to look at.
	var errs []error
	if dropErr != nil {
		errs = append(errs, fmt.Errorf("drop expired pending drops tables on %s/%s: %w", target.Database, target.Environment, dropErr))
	}
	if upgradeErr != nil {
		errs = append(errs, fmt.Errorf("give the %s.%s records on %s/%s drop identifiers: %w", Database, LogTable, target.Database, target.Environment, upgradeErr))
	}
	if logErr != nil {
		errs = append(errs, fmt.Errorf("prune %s.%s on %s/%s: %w", Database, LogTable, target.Database, target.Environment, logErr))
	}
	return errors.Join(errs...)
}

// lockReleaseTimeout bounds how long a pass may spend releasing its cleanup
// lock. A release stuck on a half-open connection would otherwise never
// return, and the pass's own context may already be cancelled by the time
// the release runs.
//
// The bound ends this instance's wait, not the lock. The pinned connection
// is closed with the pass's pool, and a server that never sees that close
// keeps the lock with its old session until it notices the session is gone.
//
// A variable so tests can shorten it.
var lockReleaseTimeout = 5 * time.Second

// releaseCleanupLock releases the advisory lock held on conn's session within
// lockReleaseTimeout. It runs after the pass's context may have been
// cancelled, so it does not inherit that cancellation. A release that fails,
// times out, or reports the lock was not held is logged, not returned: the
// pass's outcome is already decided, and the pinned connection is closed with
// the pass's pool either way, which releases the lock server-side.
func (c *Cleaner) releaseCleanupLock(ctx context.Context, target Target, conn *sql.Conn, lockName string) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lockReleaseTimeout)
	defer cancel()

	released, err := target.Locker.Release(releaseCtx, conn, lockName)
	switch {
	case err != nil:
		c.logger.Warn("failed to release pending drops cleanup lock; the lock releases when the session closes",
			"database", target.Database,
			"environment", target.Environment,
			"lock_name", lockName,
			"error", err,
		)
	case !released:
		c.logger.Warn("pending drops cleanup lock was no longer held at release; another instance may have run concurrently against this target",
			"database", target.Database,
			"environment", target.Environment,
			"lock_name", lockName,
		)
	}
}

// pruneQuarantineLog deletes the quarantine log records of copies past
// retention that no longer exist: copies this or an earlier pass dropped, and
// copies whose RENAME never landed. remaining lists the pending drops tables
// still present after this pass, and recorded the copies a control plane
// records, whose records stay for the driver that expires them. When the log
// has the recorded mark, each delete also requires the record to be
// unrecorded, so a record marked after the pass read the log is never
// deleted, and when it has the status, not a fence, which a settle may have
// written since. A dry run reports how many records it would delete and deletes
// none, and a target with no log has nothing to prune.
func (c *Cleaner) pruneQuarantineLog(ctx context.Context, conn *sql.Conn, target Target, hasLog, logHasMark bool, remaining []string, recorded map[string]struct{}, cutoff time.Time) (int, error) {
	if !hasLog {
		return 0, nil
	}
	expired, logHasStatus, err := expiredLogRecords(ctx, conn, remaining, recorded, cutoff)
	if err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "log_error")
		return 0, err
	}
	if c.dryRun {
		for _, name := range expired {
			c.logger.Info("pending drops cleanup dry run: quarantine log record of a copy that is gone would be deleted",
				"database", target.Database,
				"environment", target.Environment,
				"quarantine_table", name,
			)
		}
		return len(expired), nil
	}
	deleteSQL := "DELETE FROM `" + Database + "`.`" + LogTable + "` WHERE quarantine_table = ?"
	if logHasMark {
		deleteSQL += " AND `" + recordedColumn + "` = 0"
	}
	if logHasStatus {
		deleteSQL += " AND `" + statusColumn + "` <> '" + statusFenced + "'"
	}
	pruned := 0
	for _, name := range expired {
		result, err := conn.ExecContext(ctx, deleteSQL, name)
		if err != nil {
			c.logger.Error("pending drops cleanup: could not delete the quarantine log record of a copy that is gone; it is deleted on a later pass",
				"database", target.Database,
				"environment", target.Environment,
				"quarantine_table", name,
				"error", err,
			)
			metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "log_error")
			return pruned, fmt.Errorf("delete log record of %s: %w", name, err)
		}
		deleted, err := result.RowsAffected()
		if err != nil {
			return pruned, fmt.Errorf("count the deleted log record of %s: %w", name, err)
		}
		if deleted == 0 {
			c.logger.Info("pending drops cleanup: deleted no quarantine log record for a copy that is gone, because a control plane recorded it after this pass read the log or the record was already deleted",
				"database", target.Database,
				"environment", target.Environment,
				"quarantine_table", name,
			)
			continue
		}
		pruned++
	}
	return pruned, nil
}

func pendingDropsDatabaseExists(ctx context.Context, conn *sql.Conn) (bool, error) {
	var count int
	err := conn.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = ?",
		Database).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("query information_schema.schemata: %w", err)
	}
	return count > 0, nil
}

func listPendingDropTables(ctx context.Context, conn *sql.Conn) ([]string, error) {
	rows, err := conn.QueryContext(ctx,
		"SELECT table_name FROM information_schema.tables WHERE table_schema = ?",
		Database)
	if err != nil {
		return nil, fmt.Errorf("query information_schema.tables: %w", err)
	}
	defer utils.CloseAndLog(rows)

	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan table name: %w", err)
		}
		tables = append(tables, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate table names: %w", err)
	}
	return tables, nil
}
