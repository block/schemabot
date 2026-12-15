package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
)

// RestorePostgres moves the copies of a drop in the request's schemas back to
// the tables the quarantine log records they came from, as Restore does on
// MySQL: it refuses the same states with the same reasons, and holds the
// database's cleanup lock throughout, so no drop or cleanup pass can remove a
// copy between the checks and the moves. Each copy is named by its
// quarantine schema, which req.QuarantineSchemas lists for a restore.
//
// PostgreSQL checks every copy, moves each one back, drops each emptied
// quarantine schema and marks each record restored in one transaction, so a
// restore lands whole or not at all. A record never says restoring, and the
// result is never Incomplete and keeps no log record unmarked. Since the mark
// runs in that transaction, a record another writer changed after the checks
// refuses the restore with ErrRecordChanged, a reason MySQL's restore, which
// marks after it moves, never returns.
//
// It does not know about applies. A caller must make sure no apply on the
// database can run while it restores, because a DROP phase that resumes
// afterwards would drop the restored table again.
func RestorePostgres(ctx context.Context, db *sql.DB, logger *slog.Logger, req RestoreRequest) (*RestoreResult, error) {
	if req.DropID == "" {
		return nil, errors.New("restore pending drop: drop identifier is required")
	}
	q, release, err := lockPostgresQuarantine(ctx, db, logger, restoreLockWait, "restore "+req.DropID, "", restoreRequestAttrs(req)...)
	if err != nil {
		return nil, err
	}
	defer release()

	if !req.CheckOnly {
		if err := upgradePostgresLogToMark(ctx, q.session, logger, req); err != nil {
			return nil, err
		}
	}
	tx, err := q.conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin the restore of %s: %w", req.DropID, err)
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			logger.Warn("pending drops: could not roll back a restore that did not commit; the transaction ends when the connection that holds the cleanup lock closes",
				"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "error", err)
		}
	}()
	// Lock waits are bounded, so a move behind a long reader of the copy
	// fails instead of queuing every later query on the table behind it.
	if _, err := tx.ExecContext(ctx, "SET LOCAL lock_timeout = '"+postgresDropLockTimeout+"'"); err != nil {
		return nil, fmt.Errorf("bound the lock wait of the restore of %s: %w", req.DropID, err)
	}
	copies, landed, err := checkRestorable(ctx, logger, req, q.inTx(tx))
	if err != nil {
		return nil, err
	}
	if req.CheckOnly {
		return &RestoreResult{Copies: copies, AlreadyRestored: landed.copies}, nil
	}
	var keptSchemas []Copy
	for _, copied := range copies {
		keptSchema, err := restorePostgresCopy(ctx, tx, req, copied)
		if err != nil {
			return nil, err
		}
		if keptSchema {
			keptSchemas = append(keptSchemas, copied)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit the restore of %s: %w", req.DropID, err)
	}
	committed = true
	for _, copied := range copies {
		logger.Info("pending drops: restored a quarantined table",
			"database", req.Database,
			"environment", req.Environment,
			"drop_id", req.DropID,
			"quarantine_schema", copied.Schema,
			"source_schema", copied.SourceSchema,
			"source_table", copied.SourceTable,
			"apply_id", copied.ApplyIdentifier,
		)
	}
	for _, copied := range keptSchemas {
		logger.Warn("pending drops: kept a quarantine schema after restoring its copy, because it holds objects the quarantine did not put there",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID,
			"quarantine_schema", copied.Schema, "source_schema", copied.SourceSchema, "source_table", copied.SourceTable)
	}
	return &RestoreResult{Copies: copies, AlreadyRestored: landed.copies}, nil
}

// upgradePostgresLogToMark adds the columns a restore marks to a quarantine
// log created before they existed. A database with no log has no record to
// mark, and gets none.
func upgradePostgresLogToMark(ctx context.Context, s postgresSession, logger *slog.Logger, req RestoreRequest) error {
	hasLog, err := postgresHasLog(ctx, s)
	if err != nil {
		return err
	}
	if !hasLog {
		logger.Info("pending drops: the database has no quarantine log, so the restore has no record to mark",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID)
		return nil
	}
	if err := ensurePostgresLog(ctx, s, logger); err != nil {
		return fmt.Errorf("upgrade the quarantine log to restore %s: %w", req.DropID, err)
	}
	return nil
}

// readPostgresRestoreRecords reads the records of the drop a restore marked
// restored. A restore moves and marks in one transaction, so a record says
// restored only once its move landed, and none says restoring.
func readPostgresRestoreRecords(ctx context.Context, s postgresSession, logger *slog.Logger, req RestoreRequest) ([]restoreRecord, error) {
	hasLog, err := postgresHasLog(ctx, s)
	if err != nil {
		return nil, err
	}
	if !hasLog {
		logger.Debug("pending drops: the database has no quarantine log, so no restore has marked a record",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID)
		return nil, nil
	}
	for _, column := range []string{dropIdentifierColumn, statusColumn} {
		has, err := postgresLogHasColumn(ctx, s, column)
		if err != nil {
			return nil, fmt.Errorf("check the quarantine log's columns to restore %s: %w", req.DropID, err)
		}
		if !has {
			logger.Debug("pending drops: the quarantine log predates restore marks, so no restore has marked a record",
				"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "missing_column", column)
			return nil, nil
		}
	}
	rows, err := s.QueryContext(ctx,
		"SELECT quarantine_schema, source_schema, source_table, apply_identifier, "+statusColumn+" FROM "+postgresLogTable+
			" WHERE "+dropIdentifierColumn+" = $1 AND "+statusColumn+" = $2 ORDER BY quarantine_schema",
		req.DropID, statusRestored)
	if err != nil {
		return nil, fmt.Errorf("read the restored records of %s: %w", req.DropID, err)
	}
	defer closeRows(logger, rows)
	var records []restoreRecord
	for rows.Next() {
		var record restoreRecord
		if err := rows.Scan(&record.copied.Schema, &record.copied.SourceSchema, &record.copied.SourceTable,
			&record.copied.ApplyIdentifier, &record.state); err != nil {
			return nil, fmt.Errorf("scan a restored record of %s: %w", req.DropID, err)
		}
		// The copy keeps its source table's name in its quarantine schema.
		record.copied.Table = record.copied.SourceTable
		record.copied.DropID = req.DropID
		if quarantinedAt, ok := ParseQuarantineSchemaTimestamp(record.copied.Schema); ok {
			record.copied.QuarantinedAt = quarantinedAt
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the restored records of %s: %w", req.DropID, err)
	}
	return records, nil
}

// restorePostgresCopy moves one copy back to its source schema, drops its
// emptied quarantine schema, and marks its record restored, in the restore's
// transaction. The table keeps its name, which is its source's, and its
// indexes, constraints and owned sequences move with it. The mark changes the
// record only while it still names the drop, so a record another writer
// changed rolls the whole restore back. It reports whether the quarantine
// schema was kept because it holds other objects, which the caller logs once
// the restore commits.
func restorePostgresCopy(ctx context.Context, tx *sql.Tx, req RestoreRequest, copied Copy) (keptSchema bool, err error) {
	// ALTER TABLE ... SET SCHEMA refuses on its own when the source schema
	// holds a relation of the name, so a table created after the check fails
	// the restore instead of being replaced.
	if _, err := tx.ExecContext(ctx, "ALTER TABLE "+pgx.Identifier{copied.Schema, copied.Table}.Sanitize()+
		" SET SCHEMA "+pgx.Identifier{copied.SourceSchema}.Sanitize()); err != nil {
		return false, fmt.Errorf("move %s.%s back to %s.%s: %w", copied.Schema, copied.Table, copied.SourceSchema, copied.SourceTable, err)
	}
	keptSchema, err = dropEmptiedQuarantineSchema(ctx, tx, copied)
	if err != nil {
		return false, err
	}
	var marked int
	err = tx.QueryRowContext(ctx,
		"UPDATE "+postgresLogTable+" SET "+statusColumn+" = $1 WHERE quarantine_schema = $2 AND "+dropIdentifierColumn+" = $3 RETURNING 1",
		statusRestored, copied.Schema, req.DropID).Scan(&marked)
	if errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("mark the %s.%s record of schema %s restored: the log no longer records drop %s for it: %w",
			Database, LogTable, copied.Schema, req.DropID, &RefusedError{Copy: copied, Reason: ErrRecordChanged})
	}
	if err != nil {
		return false, fmt.Errorf("mark the %s.%s record of schema %s restored: %w", Database, LogTable, copied.Schema, err)
	}
	return keptSchema, nil
}

// dropEmptiedQuarantineSchema drops a copy's quarantine schema once the copy
// has moved out. The drop does not cascade, and runs under a savepoint: a
// schema that still holds an object the quarantine did not put there is
// kept, with that object, and the restore goes on, since the copy is already
// back where it came from. It reports whether the schema was kept.
func dropEmptiedQuarantineSchema(ctx context.Context, tx *sql.Tx, copied Copy) (kept bool, err error) {
	if _, err := tx.ExecContext(ctx, "SAVEPOINT pending_drops_restore_schema"); err != nil {
		return false, fmt.Errorf("mark a savepoint before dropping quarantine schema %s: %w", copied.Schema, err)
	}
	_, dropErr := tx.ExecContext(ctx, "DROP SCHEMA "+pgx.Identifier{copied.Schema}.Sanitize())
	switch {
	case dropErr == nil:
	case hasDependentObjects(dropErr):
		if _, err := tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT pending_drops_restore_schema"); err != nil {
			return false, fmt.Errorf("keep quarantine schema %s, which holds other objects: %w", copied.Schema, err)
		}
		kept = true
	default:
		return false, fmt.Errorf("drop quarantine schema %s after moving its copy back: %w", copied.Schema, dropErr)
	}
	if _, err := tx.ExecContext(ctx, "RELEASE SAVEPOINT pending_drops_restore_schema"); err != nil {
		return false, fmt.Errorf("release the savepoint after dropping quarantine schema %s: %w", copied.Schema, err)
	}
	return kept, nil
}

// postgresNameTaken returns the object in the copy's source schema whose name
// the copy needs, as "relation <schema>.<name>" or "type <schema>.<name>", or
// "" when the copy can move back. ALTER TABLE ... SET SCHEMA moves the table
// with its indexes, its owned sequences, and its row type and that type's
// array type, and refuses if the source schema holds any of their names: a
// relation of any kind under the table's, an index's or a sequence's name,
// or a type, such as an enum, under a type's.
func postgresNameTaken(ctx context.Context, s postgresSession, copied Copy) (string, error) {
	var kind, name string
	err := s.QueryRowContext(ctx, `WITH copy AS (
	SELECT c.oid, c.reltype FROM pg_catalog.pg_class AS c
	JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
	WHERE n.nspname OPERATOR(pg_catalog.=) $1 AND c.relname OPERATOR(pg_catalog.=) $2
), moving_relations AS (
	SELECT c.relname FROM pg_catalog.pg_class AS c JOIN copy ON c.oid OPERATOR(pg_catalog.=) copy.oid
	UNION ALL
	SELECT i.relname FROM pg_catalog.pg_index AS x
	JOIN copy ON x.indrelid OPERATOR(pg_catalog.=) copy.oid
	JOIN pg_catalog.pg_class AS i ON i.oid OPERATOR(pg_catalog.=) x.indexrelid
	UNION ALL
	SELECT q.relname FROM pg_catalog.pg_depend AS d
	JOIN copy ON d.refobjid OPERATOR(pg_catalog.=) copy.oid
	JOIN pg_catalog.pg_class AS q ON q.oid OPERATOR(pg_catalog.=) d.objid
	WHERE d.classid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
	  AND d.refclassid OPERATOR(pg_catalog.=) 'pg_catalog.pg_class'::pg_catalog.regclass
	  AND (d.deptype OPERATOR(pg_catalog.=) 'a' OR d.deptype OPERATOR(pg_catalog.=) 'i')
	  AND q.relkind OPERATOR(pg_catalog.=) 'S'
), moving_types AS (
	SELECT t.typname FROM pg_catalog.pg_type AS t JOIN copy ON t.oid OPERATOR(pg_catalog.=) copy.reltype
	UNION ALL
	SELECT a.typname FROM pg_catalog.pg_type AS t
	JOIN copy ON t.oid OPERATOR(pg_catalog.=) copy.reltype
	JOIN pg_catalog.pg_type AS a ON a.oid OPERATOR(pg_catalog.=) t.typarray
)
SELECT 'relation', c.relname FROM pg_catalog.pg_class AS c
JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) c.relnamespace
JOIN moving_relations AS m ON m.relname OPERATOR(pg_catalog.=) c.relname
WHERE n.nspname OPERATOR(pg_catalog.=) $3
UNION ALL
SELECT 'type', t.typname FROM pg_catalog.pg_type AS t
JOIN pg_catalog.pg_namespace AS n ON n.oid OPERATOR(pg_catalog.=) t.typnamespace
JOIN moving_types AS m ON m.typname OPERATOR(pg_catalog.=) t.typname
WHERE n.nspname OPERATOR(pg_catalog.=) $3
ORDER BY 1, 2
LIMIT 1`, copied.Schema, copied.Table, copied.SourceSchema).Scan(&kind, &name)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("look up the names %s.%s needs in schema %s: %w", copied.Schema, copied.Table, copied.SourceSchema, err)
	}
	return fmt.Sprintf("%s %s.%s", kind, copied.SourceSchema, name), nil
}
