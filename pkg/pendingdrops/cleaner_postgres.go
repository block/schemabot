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
	"github.com/jackc/pgx/v5"

	"github.com/block/schemabot/pkg/metrics"
)

// postgresDropLockTimeout bounds how long one drop waits for a lock. A
// quarantined table has no regular readers, so a drop that waits names a
// session an operator should look at; the table stays for the next pass
// rather than queue ahead of that session.
const postgresDropLockTimeout = "5s"

// ErrQuarantineSchemaHoldsOtherObjects means a quarantine schema holds more
// than the one table a quarantine puts there, so the cleaner leaves it.
var ErrQuarantineSchemaHoldsOtherObjects = errors.New("the quarantine schema holds objects other than its quarantined table")

// cleanPostgresTarget drops the expired quarantine schemas on a PostgreSQL
// target and prunes its quarantine log, on a connection that holds the
// cleanup lock. Each quarantine schema holds one table, with its indexes and
// owned sequences, and is dropped with it as dropQuarantineSchema describes.
//
// A schema is dropped only when the quarantine log records it. The prefix
// sits in the same namespace as the application's own schemas, so a name
// alone does not prove SchemaBot made the schema; the record, written before
// every move, does. A log that cannot be read stops the pass before any drop.
func (c *Cleaner) cleanPostgresTarget(ctx context.Context, target Target, conn *sql.Conn) error {
	schemas, err := listQuarantineSchemas(ctx, conn)
	if err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "target_error")
		return fmt.Errorf("list quarantine schemas on %s/%s: %w", target.Database, target.Environment, err)
	}
	logged, err := c.readPostgresQuarantineLog(ctx, conn, target)
	if err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "log_error")
		return fmt.Errorf("read the quarantine log on %s/%s before dropping anything: %w", target.Database, target.Environment, err)
	}

	now := c.nowFunc()
	cutoff := now.Add(-c.retention)
	var dropped, wouldDrop, kept, skipped, unrecorded, skippedRecorded int
	var dropErrs []error
	remaining := make([]string, 0, len(schemas))

	for _, schemaName := range schemas {
		if logged.isRecorded(schemaName) {
			c.logger.Debug("pending drops cleanup: a control plane records this quarantine schema and expires it, so the cleaner leaves it",
				"database", target.Database,
				"environment", target.Environment,
				"schema", schemaName,
			)
			remaining = append(remaining, schemaName)
			skippedRecorded++
			continue
		}
		quarantinedAt, ok := ParseQuarantineSchemaTimestamp(schemaName)
		if !ok {
			c.logger.Warn("pending drops cleanup: schema name has no valid timestamp prefix, schema will never be auto-dropped",
				"database", target.Database,
				"environment", target.Environment,
				"schema", schemaName,
			)
			metrics.RecordPendingDropsCleanupSkipped(ctx, target.Database, target.Environment)
			remaining = append(remaining, schemaName)
			skipped++
			continue
		}
		if !quarantinedAt.Before(cutoff) {
			remaining = append(remaining, schemaName)
			kept++
			continue
		}
		if !slices.Contains(logged.names, schemaName) {
			c.logger.Warn("pending drops cleanup: expired quarantine schema has no quarantine log record, so SchemaBot did not make it and will never auto-drop it",
				"database", target.Database,
				"environment", target.Environment,
				"schema", schemaName,
			)
			metrics.RecordPendingDropsCleanupSkipped(ctx, target.Database, target.Environment)
			remaining = append(remaining, schemaName)
			unrecorded++
			continue
		}

		age := now.Sub(quarantinedAt).Round(time.Hour)
		if c.dryRun {
			c.logger.Info("pending drops cleanup dry run: quarantine schema would be dropped",
				"database", target.Database,
				"environment", target.Environment,
				"schema", schemaName,
				"age", age,
			)
			remaining = append(remaining, schemaName)
			wouldDrop++
			continue
		}

		if err := dropQuarantineSchema(ctx, conn, c.logger, target, schemaName); err != nil {
			c.logger.Error("pending drops cleanup: drop failed, schema remains quarantined until the next pass",
				"database", target.Database,
				"environment", target.Environment,
				"schema", schemaName,
				"error", err,
			)
			metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "drop_error")
			remaining = append(remaining, schemaName)
			dropErrs = append(dropErrs, err)
			continue
		}
		c.logger.Info("pending drops cleanup: dropped expired quarantine schema",
			"database", target.Database,
			"environment", target.Environment,
			"schema", schemaName,
			"age", age,
		)
		metrics.RecordPendingDropsCleanupDropped(ctx, target.Database, target.Environment)
		dropped++
	}

	prunedRecords, logErr := c.prunePostgresQuarantineLog(ctx, conn, target, logged, remaining, cutoff)

	attrs := []any{
		"database", target.Database,
		"environment", target.Environment,
		"dry_run", c.dryRun,
		"kept", kept,
		"skipped_unparseable", skipped,
		"skipped_unrecorded", unrecorded,
		"skipped_recorded", skippedRecorded,
	}
	if c.dryRun {
		attrs = append(attrs, "would_drop", wouldDrop, "would_prune_log_records", prunedRecords)
	} else {
		attrs = append(attrs, "dropped", dropped, "pruned_log_records", prunedRecords)
	}
	c.logger.Info("pending drops cleanup pass complete", attrs...)

	var errs []error
	if dropErr := errors.Join(dropErrs...); dropErr != nil {
		errs = append(errs, fmt.Errorf("drop expired quarantine schemas on %s/%s: %w", target.Database, target.Environment, dropErr))
	}
	if logErr != nil {
		errs = append(errs, fmt.Errorf("prune %s.%s on %s/%s: %w", Database, LogTable, target.Database, target.Environment, logErr))
	}
	return errors.Join(errs...)
}

// dropQuarantineSchema drops one quarantine schema and the table in it, in
// one transaction and without CASCADE, so the server refuses rather than
// remove anything the quarantine did not put there. DROP TABLE takes the
// table's indexes and owned sequences with it and is refused when a view or
// another table's foreign key now depends on the table; DROP SCHEMA is then
// refused when anything else remains in the schema. A schema holding more
// than one table is left untouched (ErrQuarantineSchemaHoldsOtherObjects).
func dropQuarantineSchema(ctx context.Context, conn *sql.Conn, logger *slog.Logger, target Target, schemaName string) error {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin drop of quarantine schema %s: %w", schemaName, err)
	}
	committed := false
	defer func() {
		if !committed {
			if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
				logger.Warn("pending drops cleanup: rollback of a failed schema drop failed; the session closes with the pass, which ends the transaction",
					"database", target.Database, "environment", target.Environment, "schema", schemaName, "error", err)
			}
		}
	}()
	if _, err := tx.ExecContext(ctx, "SET LOCAL lock_timeout = '"+postgresDropLockTimeout+"'"); err != nil {
		return fmt.Errorf("bound lock wait for drop of quarantine schema %s: %w", schemaName, err)
	}
	tables, err := quarantineSchemaTables(ctx, tx, schemaName)
	if err != nil {
		return err
	}
	if len(tables) > 1 {
		return fmt.Errorf("%w: schema %s holds tables %v", ErrQuarantineSchemaHoldsOtherObjects, schemaName, tables)
	}
	for _, table := range tables {
		if _, err := tx.ExecContext(ctx, "DROP TABLE "+pgx.Identifier{schemaName, table}.Sanitize()); err != nil {
			return fmt.Errorf("drop quarantined table %s.%s: %w", schemaName, table, err)
		}
	}
	if _, err := tx.ExecContext(ctx, "DROP SCHEMA "+pgx.Identifier{schemaName}.Sanitize()); err != nil {
		return fmt.Errorf("drop quarantine schema %s: %w", schemaName, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit drop of quarantine schema %s: %w", schemaName, err)
	}
	committed = true
	return nil
}

// quarantineSchemaTables lists the ordinary and partitioned tables in a
// quarantine schema that are not partitions, in name order.
func quarantineSchemaTables(ctx context.Context, tx *sql.Tx, schemaName string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, `
SELECT c.relname
FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
WHERE n.nspname OPERATOR(pg_catalog.=) $1
  AND c.relkind OPERATOR(pg_catalog.=) ANY (ARRAY['r', 'p']::"char"[])
  AND NOT c.relispartition
ORDER BY c.relname`, schemaName)
	if err != nil {
		return nil, fmt.Errorf("list the tables in quarantine schema %s: %w", schemaName, err)
	}
	defer utils.CloseAndLog(rows)
	var tables []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan a table in quarantine schema %s: %w", schemaName, err)
		}
		tables = append(tables, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate the tables in quarantine schema %s: %w", schemaName, err)
	}
	return tables, nil
}

// listQuarantineSchemas lists the schemas whose names start with
// QuarantineSchemaPrefix. The prefix is matched with starts_with, not LIKE,
// since the underscores in it are LIKE wildcards.
func listQuarantineSchemas(ctx context.Context, conn *sql.Conn) ([]string, error) {
	rows, err := conn.QueryContext(ctx,
		"SELECT nspname FROM pg_catalog.pg_namespace WHERE pg_catalog.starts_with(nspname, $1) ORDER BY nspname",
		QuarantineSchemaPrefix)
	if err != nil {
		return nil, fmt.Errorf("query pg_namespace: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var schemas []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan schema name: %w", err)
		}
		schemas = append(schemas, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate schema names: %w", err)
	}
	return schemas, nil
}

// postgresLog is what a PostgreSQL quarantine log holds: every quarantine
// schema it has a record of, and those a control plane records.
type postgresLog struct {
	names    []string
	recorded map[string]struct{}
	// hasMark reports whether the log has the recorded mark. A log created
	// before the mark existed records nothing.
	hasMark bool
}

// isRecorded reports whether a control plane records the quarantine schema
// named name.
func (l postgresLog) isRecorded(name string) bool {
	_, ok := l.recorded[name]
	return ok
}

// unrecordedNames returns the quarantine schemas the log has a record of that
// no control plane records. Only their records are the cleaner's to prune.
func (l postgresLog) unrecordedNames() []string {
	var names []string
	for _, name := range l.names {
		if !l.isRecorded(name) {
			names = append(names, name)
		}
	}
	return names
}

// readPostgresQuarantineLog returns the quarantine schemas a target's
// quarantine log records. A target with no log records none, so the cleaner
// drops nothing there.
func (c *Cleaner) readPostgresQuarantineLog(ctx context.Context, conn *sql.Conn, target Target) (postgresLog, error) {
	logTable := pgx.Identifier{Database, LogTable}.Sanitize()
	var hasLog bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_catalog.to_regclass($1) IS NOT NULL", logTable).Scan(&hasLog); err != nil {
		return postgresLog{}, fmt.Errorf("check for %s: %w", logTable, err)
	}
	if !hasLog {
		c.logger.Debug("pending drops cleanup: no quarantine log on target, so no quarantine schema there is SchemaBot's to drop",
			"database", target.Database,
			"environment", target.Environment,
		)
		return postgresLog{}, nil
	}
	return postgresLogRecords(ctx, conn, logTable)
}

// prunePostgresQuarantineLog deletes the log records of quarantine schemas
// past retention that no longer exist, as pruneQuarantineLog does on MySQL.
// logged is what the log held at the start of the pass, and only its records
// no control plane records are the cleaner's to prune. remaining lists the
// quarantine schemas still present after the pass. When the log has the
// recorded mark, each delete also requires the record to be unrecorded, so a
// record marked after the pass read the log is never deleted.
func (c *Cleaner) prunePostgresQuarantineLog(ctx context.Context, conn *sql.Conn, target Target, logged postgresLog, remaining []string, cutoff time.Time) (int, error) {
	logTable := pgx.Identifier{Database, LogTable}.Sanitize()
	expired := prunableLogRecords(logged.unrecordedNames(), remaining, cutoff, ParseQuarantineSchemaTimestamp)
	if c.dryRun {
		for _, name := range expired {
			c.logger.Info("pending drops cleanup dry run: quarantine log record of a schema that is gone would be deleted",
				"database", target.Database,
				"environment", target.Environment,
				"quarantine_schema", name,
			)
		}
		return len(expired), nil
	}
	deleteSQL := "DELETE FROM " + logTable + " WHERE quarantine_schema = $1"
	if logged.hasMark {
		deleteSQL += " AND NOT " + recordedColumn
	}
	pruned := 0
	for _, name := range expired {
		result, err := conn.ExecContext(ctx, deleteSQL, name)
		if err != nil {
			c.logger.Error("pending drops cleanup: could not delete the quarantine log record of a schema that is gone; it is deleted on a later pass",
				"database", target.Database,
				"environment", target.Environment,
				"quarantine_schema", name,
				"error", err,
			)
			metrics.RecordPendingDropsCleanupError(ctx, target.Database, target.Environment, "log_error")
			return pruned, fmt.Errorf("delete log record of schema %s: %w", name, err)
		}
		deleted, err := result.RowsAffected()
		if err != nil {
			return pruned, fmt.Errorf("count the deleted log record of schema %s: %w", name, err)
		}
		if deleted == 0 {
			c.logger.Info("pending drops cleanup: deleted no quarantine log record for a schema that is gone, because a control plane recorded it after this pass read the log or the record was already deleted",
				"database", target.Database,
				"environment", target.Environment,
				"quarantine_schema", name,
			)
			continue
		}
		pruned++
	}
	return pruned, nil
}

// postgresLogRecords reads every record in the log. A log created before the
// recorded mark existed reads every record as not recorded.
func postgresLogRecords(ctx context.Context, conn *sql.Conn, logTable string) (postgresLog, error) {
	var hasRecorded bool
	if err := conn.QueryRowContext(ctx, postgresLogHasRecordedSQL, Database, LogTable, recordedColumn).Scan(&hasRecorded); err != nil {
		return postgresLog{}, fmt.Errorf("look up the %s column of %s: %w", recordedColumn, logTable, err)
	}
	recordedSelect := "false"
	if hasRecorded {
		recordedSelect = recordedColumn
	}
	rows, err := conn.QueryContext(ctx, "SELECT quarantine_schema, "+recordedSelect+" FROM "+logTable)
	if err != nil {
		return postgresLog{}, fmt.Errorf("read %s: %w", logTable, err)
	}
	defer utils.CloseAndLog(rows)
	logged := postgresLog{recorded: map[string]struct{}{}, hasMark: hasRecorded}
	for rows.Next() {
		var name string
		var recorded bool
		if err := rows.Scan(&name, &recorded); err != nil {
			return postgresLog{}, fmt.Errorf("scan %s record: %w", logTable, err)
		}
		logged.names = append(logged.names, name)
		if recorded {
			logged.recorded[name] = struct{}{}
		}
	}
	if err := rows.Err(); err != nil {
		return postgresLog{}, fmt.Errorf("iterate %s: %w", logTable, err)
	}
	return logged, nil
}
