package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DropPostgres drops one expired copy from a PostgreSQL database's quarantine,
// as Drop does on MySQL: it refuses the same states with the same reasons,
// and holds the database's cleanup lock throughout, so no restore can move
// the copy back between the checks and the drop. req.QuarantineSchema names
// the copy's quarantine schema and req.Table its table there.
//
// PostgreSQL drops the table, drops its quarantine schema and marks the
// record dropped in one transaction, so a record never says dropping: the
// drop and its mark land together or not at all. A schema that now holds
// anything besides the copy is refused with
// ErrQuarantineSchemaHoldsOtherObjects, and a copy another object depends on
// with ErrCopyHasDependents, so a drop never removes an object the
// quarantine did not put there.
//
// A PostgreSQL target reports no server identity, so a request that expects
// one is refused with ErrServerChanged rather than dropped on a server
// nothing confirmed.
func DropPostgres(ctx context.Context, db *sql.DB, logger *slog.Logger, req DropRequest) (*DropResult, error) {
	if req.QuarantineSchema == "" {
		return nil, fmt.Errorf("drop pending drop %s: quarantine schema is required", req.Table)
	}
	if err := checkDropRequest(req); err != nil {
		return nil, err
	}
	q, release, err := lockPostgresQuarantine(ctx, db, logger, restoreLockWait, "drop "+req.copyName(), req.ExpectedServerIdentity, dropAttrs(req)...)
	if err != nil {
		return nil, err
	}
	defer release()
	return dropUnderLock(ctx, logger, req, q)
}

// readPostgresDropRecord reads the quarantine log's record of the copy's
// schema. It returns nil when the database has no log, the log has no record
// of the schema, or the log predates the columns that say whether a control
// plane recorded a copy. It adds no column: a drop changes only the record of
// the copy it names.
func readPostgresDropRecord(ctx context.Context, s postgresSession, logger *slog.Logger, req DropRequest) (*dropRecord, error) {
	hasLog, err := postgresHasLog(ctx, s)
	if err != nil {
		return nil, err
	}
	if !hasLog {
		logger.Info("pending drops: the database has no quarantine log, so it records no copy to drop",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_schema", req.QuarantineSchema)
		return nil, nil
	}
	for _, column := range []string{dropIdentifierColumn, statusColumn, recordedColumn} {
		has, err := postgresLogHasColumn(ctx, s, column)
		if err != nil {
			return nil, fmt.Errorf("check the quarantine log's columns to drop %s: %w", req.copyName(), err)
		}
		if !has {
			logger.Info("pending drops: the quarantine log predates recorded copies, so it records no copy a control plane could have recorded",
				"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_schema", req.QuarantineSchema, "missing_column", column)
			return nil, nil
		}
	}
	var (
		record dropRecord
		dropID sql.NullString
	)
	err = s.QueryRowContext(ctx,
		"SELECT quarantine_schema, source_schema, source_table, apply_identifier, "+
			dropIdentifierColumn+", "+statusColumn+", "+recordedColumn+" FROM "+postgresLogTable+" WHERE quarantine_schema = $1",
		req.QuarantineSchema).Scan(&record.copied.Schema, &record.copied.SourceSchema, &record.copied.SourceTable, &record.copied.ApplyIdentifier,
		&dropID, &record.status, &record.recorded)
	if errors.Is(err, sql.ErrNoRows) {
		logger.Info("pending drops: the quarantine log has no record of the copy to drop",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_schema", req.QuarantineSchema)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the %s.%s record of schema %s: %w", Database, LogTable, req.QuarantineSchema, err)
	}
	// The copy keeps its source table's name in its quarantine schema.
	record.copied.Table = record.copied.SourceTable
	if quarantinedAt, ok := ParseQuarantineSchemaTimestamp(record.copied.Schema); ok {
		record.copied.QuarantinedAt = quarantinedAt
	}
	record.copied.DropID = dropID.String
	return &record, nil
}

// postgresDropLockTimeout bounds how long one drop or restore waits for a
// lock. A quarantined table has no regular readers, so a wait names a session
// an operator should look at, and the copy stays as it is rather than queue
// ahead of that session.
const postgresDropLockTimeout = "5s"

// ErrQuarantineSchemaHoldsOtherObjects means a quarantine schema holds more
// than the one table a quarantine puts there, so it is left as it is.
var ErrQuarantineSchemaHoldsOtherObjects = errors.New("the quarantine schema holds objects other than its quarantined table")

// ErrCopyHasDependents means another object, such as a view, depends on a
// quarantined copy, so dropping it would remove or break that object.
var ErrCopyHasDependents = errors.New("another object depends on the quarantined copy")

// sqlstateDependentObjectsStillExist is what a DROP without CASCADE returns
// when another object depends on what it drops.
const sqlstateDependentObjectsStillExist = "2BP01"

// hasDependentObjects reports whether err is a DROP refused because another
// object depends on what it drops.
func hasDependentObjects(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && pgErr.Code == sqlstateDependentObjectsStillExist
}

// dropPostgresCopy drops the copy, its quarantine schema, and marks its
// record dropped, in one transaction on the session that holds the cleanup
// lock. The mark changes the record only while it still names the drop, so a
// record another writer changed rolls the drop back. Lock waits are bounded,
// so a drop behind a long reader of the copy fails instead of queuing every
// later query on the table behind it.
func dropPostgresCopy(ctx context.Context, conn *sql.Conn, logger *slog.Logger, req DropRequest, copied Copy) (err error) {
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin the drop of %s: %w", req.copyName(), err)
	}
	defer func() {
		if err == nil {
			return
		}
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			logger.Warn("pending drops: could not roll back a failed drop; the transaction ends when the connection that holds the cleanup lock closes",
				"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_schema", req.QuarantineSchema, "error", rollbackErr)
		}
	}()
	if _, err := tx.ExecContext(ctx, "SET LOCAL lock_timeout = '"+postgresDropLockTimeout+"'"); err != nil {
		return fmt.Errorf("bound the lock wait of the drop of %s: %w", req.copyName(), err)
	}
	// Every statement here names its schema, so the search path only decides
	// how a refusal names the objects that depend on the copy: with pg_catalog
	// alone on it, each name carries its schema, as the list shows it.
	if _, err := tx.ExecContext(ctx, "SET LOCAL search_path = pg_catalog"); err != nil {
		return fmt.Errorf("qualify the names of what depends on %s: %w", req.copyName(), err)
	}
	tables, err := quarantineSchemaTables(ctx, tx, req.QuarantineSchema)
	if err != nil {
		return err
	}
	if len(tables) != 1 || tables[0] != req.Table {
		return fmt.Errorf("drop %s: schema %s holds tables %v: %w", req.copyName(), req.QuarantineSchema, tables,
			&RefusedError{Copy: copied, Reason: ErrQuarantineSchemaHoldsOtherObjects})
	}
	// The dependents are read before the DROP, so a copy something still
	// depends on is refused without the DROP's dependency walk, which locks
	// each dependent, such as a live view, while it waits to fail. A dependent
	// created after this read still fails the DROP below.
	if err := refuseCopyWithDependents(ctx, tx, req, copied); err != nil {
		return err
	}
	// A plain DROP TABLE, not IF EXISTS: the copy was found under the lock,
	// so a copy gone by now is an error to surface, not a drop to report.
	// Neither drop cascades: an object that depends on the copy, or any
	// object besides it in its schema, fails the drop, which is refused.
	if _, err := tx.ExecContext(ctx, "DROP TABLE "+pgx.Identifier{req.QuarantineSchema, req.Table}.Sanitize()); err != nil {
		if hasDependentObjects(err) {
			return fmt.Errorf("drop %s: another object depends on it: %w: %w", req.copyName(), &RefusedError{Copy: copied, Reason: ErrCopyHasDependents}, err)
		}
		return fmt.Errorf("drop %s: %w", req.copyName(), err)
	}
	if _, err := tx.ExecContext(ctx, "DROP SCHEMA "+pgx.Identifier{req.QuarantineSchema}.Sanitize()); err != nil {
		if hasDependentObjects(err) {
			return fmt.Errorf("drop quarantine schema %s: it holds objects besides %s: %w: %w", req.QuarantineSchema, req.Table,
				&RefusedError{Copy: copied, Reason: ErrQuarantineSchemaHoldsOtherObjects}, err)
		}
		return fmt.Errorf("drop quarantine schema %s: %w", req.QuarantineSchema, err)
	}
	if err := markPostgresDropped(ctx, tx, req); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit the drop of %s: %w", req.copyName(), err)
	}
	return nil
}

// refuseCopyWithDependents refuses the drop when another object depends on
// the copy, naming those objects, as the list names them.
func refuseCopyWithDependents(ctx context.Context, s postgresSession, req DropRequest, copied Copy) error {
	var oid, rowType uint32
	err := s.QueryRowContext(ctx,
		"SELECT c.oid, c.reltype FROM pg_catalog.pg_class AS c WHERE c.oid OPERATOR(pg_catalog.=) pg_catalog.to_regclass($1)",
		pgx.Identifier{req.QuarantineSchema, req.Table}.Sanitize()).Scan(&oid, &rowType)
	if err != nil {
		return fmt.Errorf("find %s in the catalog: %w", req.copyName(), err)
	}
	dependents, err := postgresObjectNames(ctx, s, postgresDependentsQuery, oid, rowType)
	if err != nil {
		return fmt.Errorf("read the objects that depend on %s: %w", req.copyName(), err)
	}
	if len(dependents) > 0 {
		return fmt.Errorf("drop %s: objects depend on it: %s: %w", req.copyName(), strings.Join(dependents, ", "),
			&RefusedError{Copy: copied, Reason: ErrCopyHasDependents})
	}
	return nil
}

// markPostgresDropped marks the record of the copy dropped, only while the
// record still names the drop, so the drop never lands with a record that no
// longer names it.
func markPostgresDropped(ctx context.Context, s postgresSession, req DropRequest) error {
	var marked int
	err := s.QueryRowContext(ctx,
		"UPDATE "+postgresLogTable+" SET "+statusColumn+" = $1 WHERE quarantine_schema = $2 AND "+dropIdentifierColumn+" = $3 RETURNING 1",
		statusDropped, req.QuarantineSchema, req.DropID).Scan(&marked)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("mark the %s.%s record of schema %s dropped: the log no longer records drop %s for it: %w",
			Database, LogTable, req.QuarantineSchema, req.DropID, &RefusedError{Reason: ErrRecordChanged})
	}
	if err != nil {
		return fmt.Errorf("mark the %s.%s record of schema %s dropped: %w", Database, LogTable, req.QuarantineSchema, err)
	}
	return nil
}

// postgresHasLog reports whether the database has a quarantine log.
func postgresHasLog(ctx context.Context, s postgresSession) (bool, error) {
	var hasLog bool
	if err := s.QueryRowContext(ctx, "SELECT pg_catalog.to_regclass($1) IS NOT NULL", postgresLogTable).Scan(&hasLog); err != nil {
		return false, fmt.Errorf("check for %s.%s: %w", Database, LogTable, err)
	}
	return hasLog, nil
}

// postgresHasTable reports whether schema holds a table named table. It reads
// the catalog, which every role can read, so a table the role cannot access
// is still found.
func postgresHasTable(ctx context.Context, s postgresSession, schema, table string) (bool, error) {
	var present bool
	if err := s.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
WHERE n.nspname OPERATOR(pg_catalog.=) $1 AND c.relname OPERATOR(pg_catalog.=) $2
  AND c.relkind OPERATOR(pg_catalog.=) ANY (ARRAY['r', 'p']::"char"[]))`, schema, table).Scan(&present); err != nil {
		return false, fmt.Errorf("look up %s.%s: %w", schema, table, err)
	}
	return present, nil
}

// postgresClock reads the server's clock at the moment of the read, not at
// the start of a transaction, in UTC.
func postgresClock(ctx context.Context, s postgresSession) (time.Time, error) {
	var now time.Time
	if err := s.QueryRowContext(ctx, "SELECT pg_catalog.clock_timestamp()").Scan(&now); err != nil {
		return time.Time{}, fmt.Errorf("read the server's clock: %w", err)
	}
	return now.UTC(), nil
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
