package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/block/spirit/pkg/utils"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// The SQLSTATEs a probe of a missing table returns: the table does not
// exist, or its schema does not.
const (
	sqlstateUndefinedTable    = "42P01"
	sqlstateInvalidSchemaName = "3F000"
)

// SettlePostgres reads what became of one table's move into a PostgreSQL
// database's quarantine, under the database's cleanup lock, and concludes
// what Settle concludes on MySQL for the same state: the decisions are
// settleUnderLock's for both. A PostgreSQL target reports no server
// identity, so a request that expects one is refused with ErrServerChanged.
func SettlePostgres(ctx context.Context, db *sql.DB, logger *slog.Logger, req SettleRequest) (*SettleResult, error) {
	if err := validateSettleRequest(req); err != nil {
		return nil, err
	}
	q, release, err := lockPostgresQuarantine(ctx, db, logger, restoreLockWait, settleOperation(req), req.ExpectedServerIdentity, settleAttrs(req)...)
	if err != nil {
		return nil, err
	}
	defer release()
	return settleUnderLock(ctx, logger, req, q)
}

// PrunePostgres deletes the quarantine log records of PostgreSQL copies a
// control plane has finished with, under the database's cleanup lock. It
// keeps and deletes the same records for the same reasons as Prune does on
// MySQL: the decisions are pruneUnderLock's for both. Each record names its
// copy's quarantine schema, which is what the PostgreSQL log keys a record
// by.
func PrunePostgres(ctx context.Context, db *sql.DB, logger *slog.Logger, req PruneRequest) (*PruneResult, error) {
	if err := validatePruneRequest(req); err != nil {
		return nil, err
	}
	for i, record := range req.Records {
		if record.Schema == "" {
			return nil, fmt.Errorf("prune pending drop records: record %d, %s: quarantine schema is required", i, record.Table)
		}
	}
	if err := checkCleanupPrunes(req); err != nil {
		return nil, err
	}
	q, release, err := lockPostgresQuarantine(ctx, db, logger, restoreLockWait, pruneOperation(req), "", pruneAttrs(req)...)
	if err != nil {
		return nil, err
	}
	defer release()
	return pruneUnderLock(ctx, logger, req, q)
}

func (p postgresQuarantine) settleRecords(ctx context.Context, logger *slog.Logger, req SettleRequest) ([]settleRecord, error) {
	hasLog, err := postgresHasLog(ctx, p.session)
	if err != nil {
		return nil, err
	}
	if !hasLog {
		logger.Info("pending drops: the database has no quarantine log, so the move wrote no intent", settleAttrs(req)...)
		return nil, nil
	}
	if err := ensurePostgresLog(ctx, p.session, logger); err != nil {
		return nil, fmt.Errorf("upgrade the quarantine log to settle the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	rows, err := p.session.QueryContext(ctx,
		"SELECT quarantine_schema, apply_identifier, "+statusColumn+" FROM "+postgresLogTable+
			" WHERE "+dropIdentifierColumn+" = $1 AND source_schema = $2 AND source_table = $3 ORDER BY quarantine_schema",
		req.DropID, req.SourceSchema, req.SourceTable)
	if err != nil {
		return nil, fmt.Errorf("read the %s.%s records of the move of %s.%s: %w", Database, LogTable, req.SourceSchema, req.SourceTable, err)
	}
	defer utils.CloseAndLog(rows)
	var records []settleRecord
	for rows.Next() {
		record := settleRecord{copied: Copy{Table: req.SourceTable, DropID: req.DropID, SourceSchema: req.SourceSchema, SourceTable: req.SourceTable}}
		if err := rows.Scan(&record.copied.Schema, &record.copied.ApplyIdentifier, &record.status); err != nil {
			return nil, fmt.Errorf("scan a %s.%s record of the move of %s.%s: %w", Database, LogTable, req.SourceSchema, req.SourceTable, err)
		}
		if quarantinedAt, ok := ParseQuarantineSchemaTimestamp(record.copied.Schema); ok {
			record.copied.QuarantinedAt = quarantinedAt
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the %s.%s records of the move of %s.%s: %w", Database, LogTable, req.SourceSchema, req.SourceTable, err)
	}
	return records, nil
}

// sourcePresent probes the source table itself rather than the catalog. A
// move still in flight holds an exclusive lock on the table until it commits
// or rolls back, so the probe waits for it, and then finds the table moved or
// still in place.
func (p postgresQuarantine) sourcePresent(ctx context.Context, schema, table string) (bool, error) {
	var probe int
	err := p.session.QueryRowContext(ctx, "SELECT 1 FROM "+pgx.Identifier{schema, table}.Sanitize()+" LIMIT 0").Scan(&probe)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return true, nil
	case isMissingPostgresTable(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("look up %s.%s: %w", schema, table, err)
	}
	return true, nil
}

// isMissingPostgresTable reports whether err is a probe of a table that does
// not exist. Any other error, a denied read among them, is not.
func isMissingPostgresTable(err error) bool {
	pgErr, ok := errors.AsType[*pgconn.PgError](err)
	return ok && (pgErr.Code == sqlstateUndefinedTable || pgErr.Code == sqlstateInvalidSchemaName)
}

// markRecorded marks the record recorded while it still names the move as
// quarantined. PostgreSQL counts every row an UPDATE matches, marked before
// or not, so one row is the mark landing and none is a record that changed.
func (p postgresQuarantine) markRecorded(ctx context.Context, req SettleRequest, record settleRecord) error {
	result, err := p.session.ExecContext(ctx,
		"UPDATE "+postgresLogTable+" SET "+recordedColumn+" = true WHERE quarantine_schema = $1 AND "+dropIdentifierColumn+" = $2 AND "+statusColumn+" = $3",
		record.copied.Schema, req.DropID, statusQuarantined)
	if err != nil {
		return fmt.Errorf("mark the %s.%s record of schema %s recorded: %w", Database, LogTable, record.copied.Schema, err)
	}
	matched, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read the rows the recorded mark of schema %s matched: %w", record.copied.Schema, err)
	}
	if matched == 0 {
		return fmt.Errorf("settle the move of %s.%s: the log no longer records its copy %s as quarantined: %w",
			req.SourceSchema, req.SourceTable, record.copied.name(), &RefusedError{Copy: record.copied, Reason: ErrRecordChanged})
	}
	return nil
}

// fence marks each intent the move wrote fenced, so a data plane that
// restarts the move finds it. A move with no intent gets a fenced record of
// its own, named the way the move would name its quarantine schema, so the
// next move of the drop ID and source table finds it.
func (p postgresQuarantine) fence(ctx context.Context, logger *slog.Logger, req SettleRequest, records []settleRecord) error {
	if len(records) > 0 {
		// Every record was read quarantined under the lock, so the fence must
		// change each one. Fewer means the log changed under the lock, and
		// the move is not reported fenced.
		result, err := p.session.ExecContext(ctx,
			"UPDATE "+postgresLogTable+" SET "+statusColumn+" = $1 WHERE "+dropIdentifierColumn+" = $2 AND source_schema = $3 AND source_table = $4 AND "+statusColumn+" = $5",
			statusFenced, req.DropID, req.SourceSchema, req.SourceTable, statusQuarantined)
		if err != nil {
			return fmt.Errorf("fence the %s.%s records of the move of %s.%s: %w", Database, LogTable, req.SourceSchema, req.SourceTable, err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("read the rows the fence of the move of %s.%s changed: %w", req.SourceSchema, req.SourceTable, err)
		}
		if affected != int64(len(records)) {
			return fmt.Errorf("fence the move of %s.%s: fenced %d of its %d records: %w",
				req.SourceSchema, req.SourceTable, affected, len(records), &RefusedError{Reason: ErrRecordChanged})
		}
		return nil
	}
	if err := ensurePostgresLog(ctx, p.session, logger); err != nil {
		return fmt.Errorf("create the quarantine log to fence the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	now, err := postgresClock(ctx, p.session)
	if err != nil {
		return fmt.Errorf("fence the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	if _, err := p.session.ExecContext(ctx,
		"INSERT INTO "+postgresLogTable+" (quarantine_schema, source_schema, source_table, apply_identifier, quarantined_at, "+
			dropIdentifierColumn+", "+statusColumn+") VALUES ($1, $2, $3, '', $4, $5, $6)",
		QuarantineSchemaName(req.SourceSchema, req.SourceTable, now, 0), req.SourceSchema, req.SourceTable, now, req.DropID, statusFenced); err != nil {
		return fmt.Errorf("write the fence of the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	return nil
}

func (p postgresQuarantine) logReadyForPrune(ctx context.Context, logger *slog.Logger, req PruneRequest) (bool, error) {
	hasLog, err := postgresHasLog(ctx, p.session)
	if err != nil {
		return false, err
	}
	if !hasLog {
		logger.Info("pending drops: the database has no quarantine log, so every record to prune is already gone",
			"database", req.Database, "environment", req.Environment, "records", len(req.Records))
		return false, nil
	}
	for _, column := range []string{dropIdentifierColumn, statusColumn, recordedColumn} {
		has, err := postgresLogHasColumn(ctx, p.session, column)
		if err != nil {
			return false, fmt.Errorf("check the quarantine log's columns to prune its records: %w", err)
		}
		if !has {
			logger.Info("pending drops: the quarantine log predates recorded copies, so it holds no record a control plane recorded",
				"database", req.Database, "environment", req.Environment, "records", len(req.Records), "missing_column", column)
			return false, nil
		}
	}
	return true, nil
}

// readPruneRecord reads the record of the copy's quarantine schema. The copy
// keeps its source table's name, so the record's source table names it.
func (p postgresQuarantine) readPruneRecord(ctx context.Context, record PruneRecord) (*pruneRecordRow, error) {
	var (
		row    pruneRecordRow
		dropID sql.NullString
	)
	err := p.session.QueryRowContext(ctx,
		"SELECT quarantine_schema, source_table, "+dropIdentifierColumn+", "+statusColumn+", "+recordedColumn+" FROM "+postgresLogTable+" WHERE quarantine_schema = $1",
		record.Schema).Scan(&row.copied.Schema, &row.copied.Table, &dropID, &row.status, &row.recorded)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the %s.%s record of schema %s: %w", Database, LogTable, record.Schema, err)
	}
	row.dropID = dropID.String
	return &row, nil
}

func (p postgresQuarantine) deletePruneRecord(ctx context.Context, record PruneRecord, row *pruneRecordRow) (bool, error) {
	deleted, err := p.session.ExecContext(ctx,
		"DELETE FROM "+postgresLogTable+" WHERE quarantine_schema = $1 AND "+dropIdentifierColumn+" = $2 AND "+statusColumn+" = $3 AND "+recordedColumn,
		row.copied.Schema, record.DropID, row.status)
	if err != nil {
		return false, fmt.Errorf("delete the %s.%s record of schema %s: %w", Database, LogTable, row.copied.Schema, err)
	}
	rows, err := deleted.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count the %s.%s records of schema %s the prune deleted: %w", Database, LogTable, row.copied.Schema, err)
	}
	return rows > 0, nil
}
