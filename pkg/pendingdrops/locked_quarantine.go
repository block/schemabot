package pendingdrops

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
)

// lockedQuarantine is what an operation on the quarantine reads and writes,
// on a session that holds the cleanup lock, in the dialect of the target.
// The decisions are made once, in the shared code that takes a
// lockedQuarantine, and each engine supplies only the statements, so a MySQL
// and a PostgreSQL quarantine in the same state are treated the same way.
type lockedQuarantine interface {
	// copyPresent reports whether the copy is in the quarantine.
	copyPresent(ctx context.Context, copied Copy) (bool, error)
	// quarantinedAt returns the time the copy's quarantine name carries, and
	// false for a name that carries none.
	quarantinedAt(copied Copy) (time.Time, bool)
	// clock reads the server's clock.
	clock(ctx context.Context) (time.Time, error)

	// settleRecords reads every quarantine log record of the move the
	// request names, after adding any column a log created before it lacks.
	// It returns none when the target has no log.
	settleRecords(ctx context.Context, logger *slog.Logger, req SettleRequest) ([]settleRecord, error)
	// sourcePresent reports whether the source table exists, waiting for a
	// move in flight on it to end.
	sourcePresent(ctx context.Context, schema, table string) (bool, error)
	// markRecorded marks the record of a landed move recorded, and refuses
	// with ErrRecordChanged when the record no longer names the move as
	// quarantined.
	markRecorded(ctx context.Context, req SettleRequest, record settleRecord) error
	// fence fences a move that has not run: it marks each of records fenced,
	// or writes one fenced record when there are none.
	fence(ctx context.Context, logger *slog.Logger, req SettleRequest, records []settleRecord) error

	// logReadyForPrune reports whether the target has a quarantine log with
	// the columns that say which drop a record belongs to and whether a
	// control plane recorded it.
	logReadyForPrune(ctx context.Context, logger *slog.Logger, req PruneRequest) (bool, error)
	// readPruneRecord reads the log's record of the copy, or nil when it has
	// none.
	readPruneRecord(ctx context.Context, record PruneRecord) (*pruneRecordRow, error)
	// deletePruneRecord deletes the record only while it still says what row
	// read, and reports whether it did.
	deletePruneRecord(ctx context.Context, record PruneRecord, row *pruneRecordRow) (bool, error)

	// dropRecord reads the log's record of the copy the drop names. It
	// returns nil when the target has no log, the log has no record of the
	// copy, or the log predates the columns that say whether a control plane
	// recorded a copy. It adds no column: a drop changes only the record of
	// the copy it names.
	dropRecord(ctx context.Context, logger *slog.Logger, req DropRequest) (*dropRecord, error)
	// markDropped marks the record of a copy dropped, only while the record
	// still names the drop.
	markDropped(ctx context.Context, req DropRequest) error
	// dropCopy drops the copy and marks its record dropped. It reports
	// logRecordKept when the copy is gone but its record could not be
	// marked, which a later drop reads the same.
	dropCopy(ctx context.Context, logger *slog.Logger, req DropRequest, copied Copy) (logRecordKept bool, err error)

	// list lists the quarantine's copies with the sources the log records
	// for them, newest first.
	list(ctx context.Context) ([]Copy, error)
	// restoreRecords reads the log's records of the drop that a restore
	// marked restoring or restored.
	restoreRecords(ctx context.Context, logger *slog.Logger, req RestoreRequest) ([]restoreRecord, error)
	// schemaPresent reports whether the server has the schema.
	schemaPresent(ctx context.Context, schema string) (bool, error)
	// nameTaken returns the object in the copy's source schema whose name
	// moving the copy back would collide with, or "" if there is none.
	nameTaken(ctx context.Context, copied Copy) (string, error)
	// checkedName is the name a restore check reports a copy by, as the
	// server compares names.
	checkedName(copied Copy) string
	// checkedNames are the names of the copies the request's check
	// returned, as the server compares names.
	checkedNames(req RestoreRequest) []string
}

// mysqlQuarantine is the MySQL quarantine: one pending drops database for the
// server, with every copy a table in it.
type mysqlQuarantine struct {
	session *lockedSession
}

// lockMySQLQuarantine takes the server's cleanup lock, as takeServerLock
// does, and returns the quarantine on the lock's session with its release. A
// server other than the one expectedServer names, when it names one, is
// refused with ErrServerChanged before anything is read. attrs name the work
// the lock guards in the release's log.
func lockMySQLQuarantine(ctx context.Context, db *sql.DB, logger *slog.Logger, wait time.Duration, operation, expectedServer string, attrs ...any) (mysqlQuarantine, func(), error) {
	session, release, err := takeServerLock(ctx, db, logger, wait, operation, attrs...)
	if err != nil {
		return mysqlQuarantine{}, nil, err
	}
	if err := checkServer(ctx, session, expectedServer, operation); err != nil {
		release()
		return mysqlQuarantine{}, nil, err
	}
	return mysqlQuarantine{session: session}, release, nil
}

func (m mysqlQuarantine) copyPresent(ctx context.Context, copied Copy) (bool, error) {
	return serverHasTable(ctx, m.session, Database, copied.Table)
}

// quarantinedAt reads the time from the copy's table name, which carries it.
func (m mysqlQuarantine) quarantinedAt(copied Copy) (time.Time, bool) {
	return ParseTimestamp(copied.Table)
}

func (m mysqlQuarantine) clock(ctx context.Context) (time.Time, error) {
	return serverClock(ctx, m.session)
}

func (m mysqlQuarantine) dropRecord(ctx context.Context, logger *slog.Logger, req DropRequest) (*dropRecord, error) {
	return readDropRecord(ctx, m.session, logger, req)
}

func (m mysqlQuarantine) markDropped(ctx context.Context, req DropRequest) error {
	return markDropState(ctx, m.session, req, statusDropped)
}

// dropCopy marks the record dropping, drops the table, and marks the record
// dropped. MySQL commits a DROP TABLE on its own, so the marks around it say
// whether a drop that a crash interrupted landed.
func (m mysqlQuarantine) dropCopy(ctx context.Context, logger *slog.Logger, req DropRequest, _ Copy) (bool, error) {
	if err := markDropState(ctx, m.session, req, statusDropping); err != nil {
		return false, fmt.Errorf("mark the record of %s dropping: %w", req.copyName(), err)
	}
	// A plain DROP TABLE, not IF EXISTS: the copy was found under the lock,
	// so a copy gone by now is an error to surface, not a drop to report.
	if err := m.session.exec(ctx, "DROP TABLE %n.%n", Database, req.Table); err != nil {
		return false, fmt.Errorf("drop %s: %w", req.copyName(), err)
	}
	if err := markDropState(ctx, m.session, req, statusDropped); err != nil {
		logger.Warn("pending drops: dropped a table but could not mark its quarantine log record dropped; it still says dropping, which a later drop reads the same",
			append(dropAttrs(req), "error", err)...)
		return true, nil
	}
	return false, nil
}

func (m mysqlQuarantine) settleRecords(ctx context.Context, logger *slog.Logger, req SettleRequest) ([]settleRecord, error) {
	return readSettleRecords(ctx, m.session, logger, req)
}

// sourcePresent probes the source table itself. A RENAME the server still has
// queued holds the source's metadata lock, so the probe waits for it.
func (m mysqlQuarantine) sourcePresent(ctx context.Context, schema, table string) (bool, error) {
	return serverHasTable(ctx, m.session, schema, table)
}

func (m mysqlQuarantine) markRecorded(ctx context.Context, req SettleRequest, record settleRecord) error {
	result, err := m.session.execResult(ctx,
		"UPDATE %n.%n SET `"+recordedColumn+"` = 1 WHERE quarantine_table = %? AND "+dropIdentifierColumn+" = %? AND "+statusColumn+" = %?",
		Database, LogTable, record.copied.Table, req.DropID, statusQuarantined)
	if err != nil {
		return fmt.Errorf("mark the %s.%s record of %s recorded: %w", Database, LogTable, record.copied.Table, err)
	}
	return checkRecordedMarkLanded(ctx, m.session, req, record, result)
}

func (m mysqlQuarantine) fence(ctx context.Context, logger *slog.Logger, req SettleRequest, records []settleRecord) error {
	return fenceMove(ctx, m.session, logger, req, records)
}

func (m mysqlQuarantine) deletePruneRecord(ctx context.Context, record PruneRecord, row *pruneRecordRow) (bool, error) {
	deleted, err := m.session.execResult(ctx,
		"DELETE FROM %n.%n WHERE quarantine_table = %? AND "+dropIdentifierColumn+" = %? AND "+statusColumn+" = %? AND `"+recordedColumn+"` = 1",
		Database, LogTable, row.copied.Table, record.DropID, row.status)
	if err != nil {
		return false, fmt.Errorf("delete the %s.%s record of %s: %w", Database, LogTable, row.copied.Table, err)
	}
	rows, err := deleted.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count the %s.%s records of %s the prune deleted: %w", Database, LogTable, row.copied.Table, err)
	}
	return rows > 0, nil
}

func (m mysqlQuarantine) list(ctx context.Context) ([]Copy, error) {
	return listMySQL(ctx, m.session)
}

func (m mysqlQuarantine) restoreRecords(ctx context.Context, logger *slog.Logger, req RestoreRequest) ([]restoreRecord, error) {
	return readRestoreRecords(ctx, m.session, logger, req)
}

func (m mysqlQuarantine) schemaPresent(ctx context.Context, schema string) (bool, error) {
	var found int
	if err := m.session.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = ?", schema).Scan(&found); err != nil {
		return false, fmt.Errorf("look up schema %s: %w", schema, err)
	}
	return found > 0, nil
}

// nameTaken probes the table itself: RENAME TABLE refuses a name any table
// or view of the schema holds. A MySQL index's name belongs to its table, so
// the table's name is the only one the copy needs.
func (m mysqlQuarantine) nameTaken(ctx context.Context, copied Copy) (string, error) {
	taken, err := serverHasTable(ctx, m.session, copied.SourceSchema, copied.SourceTable)
	if err != nil || !taken {
		return "", err
	}
	return fmt.Sprintf("table %s.%s", copied.SourceSchema, copied.SourceTable), nil
}

// checkedName is the copy's table name, folded: MySQL may fold table names,
// so a check and a restore compare them without case.
func (m mysqlQuarantine) checkedName(copied Copy) string {
	return strings.ToLower(copied.Table)
}

func (m mysqlQuarantine) checkedNames(req RestoreRequest) []string {
	names := make([]string, 0, len(req.Tables))
	for _, table := range req.Tables {
		names = append(names, strings.ToLower(table))
	}
	return names
}

// postgresQuarantine is a PostgreSQL database's quarantine: each copy keeps
// its source table's name in a quarantine schema of its own, and the log
// keys each record by that schema.
type postgresQuarantine struct {
	// conn holds the cleanup lock, and begins the transactions a drop and a
	// restore run in.
	conn *sql.Conn
	// session runs every statement: conn itself, or a transaction begun on
	// it.
	session postgresSession
}

// inTx returns the quarantine with its statements run in tx, a transaction
// begun on the connection that holds the lock.
func (p postgresQuarantine) inTx(tx *sql.Tx) postgresQuarantine {
	p.session = tx
	return p
}

// lockPostgresQuarantine takes the database's cleanup lock and returns the
// quarantine on the lock's session with its release. A PostgreSQL target
// reports no server identity, so a caller that expects one is refused with
// ErrServerChanged before anything is locked. attrs name the work the lock
// guards in the release's log.
func lockPostgresQuarantine(ctx context.Context, db *sql.DB, logger *slog.Logger, wait time.Duration, operation, expectedServer string, attrs ...any) (postgresQuarantine, func(), error) {
	if expectedServer != "" {
		return postgresQuarantine{}, nil, fmt.Errorf("%s: expected server %s, and a PostgreSQL target reports no server identity to confirm it: %w",
			operation, expectedServer, &RefusedError{Reason: ErrServerChanged})
	}
	conn, release, err := takePostgresLock(ctx, db, logger, wait, operation, attrs...)
	if err != nil {
		return postgresQuarantine{}, nil, err
	}
	return postgresQuarantine{conn: conn, session: conn}, release, nil
}

func (p postgresQuarantine) copyPresent(ctx context.Context, copied Copy) (bool, error) {
	return postgresHasTable(ctx, p.session, copied.Schema, copied.Table)
}

// quarantinedAt reads the time from the copy's quarantine schema name, which
// carries it: the table keeps its source's name.
func (p postgresQuarantine) quarantinedAt(copied Copy) (time.Time, bool) {
	return ParseQuarantineSchemaTimestamp(copied.Schema)
}

func (p postgresQuarantine) clock(ctx context.Context) (time.Time, error) {
	return postgresClock(ctx, p.session)
}

func (p postgresQuarantine) dropRecord(ctx context.Context, logger *slog.Logger, req DropRequest) (*dropRecord, error) {
	return readPostgresDropRecord(ctx, p.session, logger, req)
}

func (p postgresQuarantine) markDropped(ctx context.Context, req DropRequest) error {
	return markPostgresDropped(ctx, p.session, req)
}

// dropCopy drops the copy, its schema and marks its record in one
// transaction, so the record is never left saying dropping.
func (p postgresQuarantine) dropCopy(ctx context.Context, logger *slog.Logger, req DropRequest, copied Copy) (bool, error) {
	return false, dropPostgresCopy(ctx, p.conn, logger, req, copied)
}

func (p postgresQuarantine) list(ctx context.Context) ([]Copy, error) {
	return listPostgres(ctx, p.session)
}

func (p postgresQuarantine) restoreRecords(ctx context.Context, logger *slog.Logger, req RestoreRequest) ([]restoreRecord, error) {
	return readPostgresRestoreRecords(ctx, p.session, logger, req)
}

func (p postgresQuarantine) schemaPresent(ctx context.Context, schema string) (bool, error) {
	var found bool
	if err := p.session.QueryRowContext(ctx, "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname OPERATOR(pg_catalog.=) $1)",
		schema).Scan(&found); err != nil {
		return false, fmt.Errorf("look up schema %s: %w", schema, err)
	}
	return found, nil
}

func (p postgresQuarantine) nameTaken(ctx context.Context, copied Copy) (string, error) {
	return postgresNameTaken(ctx, p.session, copied)
}

// checkedName is the copy's quarantine schema, which names a PostgreSQL copy:
// the table keeps its source's name. The server compares names exactly.
func (p postgresQuarantine) checkedName(copied Copy) string {
	return copied.Schema
}

func (p postgresQuarantine) checkedNames(req RestoreRequest) []string {
	return slices.Clone(req.QuarantineSchemas)
}
