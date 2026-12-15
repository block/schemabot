package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/block/schemabot/pkg/namedlock"
)

// ErrQuarantineNameTaken means the PostgreSQL quarantine log already records
// the quarantine schema name for another apply or another source table. The
// caller asks QuarantineSchemaName for its next attempt and records that.
var ErrQuarantineNameTaken = errors.New("the quarantine schema name is already recorded for another table")

// postgresLogTable is the PostgreSQL quarantine log, quoted for SQL.
var postgresLogTable = pgx.Identifier{Database, LogTable}.Sanitize()

// createPostgresLogTableSQL creates the PostgreSQL quarantine log. It lives
// in the _pending_drops schema, which holds nothing else: each quarantined
// table has a schema of its own (QuarantineSchemaName), and the log's schema
// name lacks the trailing underscore of QuarantineSchemaPrefix, so it is never
// taken for a quarantine. Its columns mean what the MySQL
// log's do: the drop identifier names the drop the copy belongs to, the
// status says whether a restore, a drop or a fence acted on the record, and
// the recorded mark says a control plane recorded the copy.
var createPostgresLogTableSQL = "CREATE TABLE IF NOT EXISTS " + postgresLogTable + ` (
  quarantine_schema text PRIMARY KEY,
  source_schema text NOT NULL,
  source_table text NOT NULL,
  apply_identifier text NOT NULL,
  quarantined_at timestamptz NOT NULL,
  ` + dropIdentifierColumn + ` text,
  ` + statusColumn + ` text NOT NULL DEFAULT '` + statusQuarantined + `',
  ` + recordedColumn + ` boolean NOT NULL DEFAULT false
)`

// postgresDropIdentifierIndex indexes the drop identifier, which every
// restore, settle and drop looks records up by.
const postgresDropIdentifierIndex = "schemabot_quarantine_log_drop_identifier"

// postgresLogColumns are the columns a log created before them gains on its
// next write, each with the definition it is added with. A constant default
// makes each one a catalog change, with no rewrite of the log.
var postgresLogColumns = []struct{ name, definition string }{
	{dropIdentifierColumn, "text"},
	{statusColumn, "text NOT NULL DEFAULT '" + statusQuarantined + "'"},
	{recordedColumn, "boolean NOT NULL DEFAULT false"},
}

// sqlstateUniqueViolation is what CREATE SCHEMA or CREATE TABLE IF NOT
// EXISTS returns when a concurrent session creates the same object between
// its existence check and its catalog insert. The object then exists, which
// is all the caller asked for.
const sqlstateUniqueViolation = "23505"

// postgresSession is the part of *sql.Conn the PostgreSQL log writers use.
type postgresSession interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// QuarantinePostgres moves one table into its quarantine schema under the
// database's cleanup lock, the one every restore, drop, prune and settle on
// the database takes. It holds the lock from before it writes the move's
// intent until move has returned, so a settle waits out a move in flight
// instead of reading the source present and the copy absent. PostgreSQL
// scopes an advisory lock to its database, which is also the scope of the
// quarantine: each database holds its own quarantine schemas and log.
//
// When applyIdentifier names an apply, the intent is recorded first, with the
// drop identifier table carries, and a move a settle has fenced runs nothing:
// it is refused with ErrMoveFenced. A name the log already gives another
// table is refused with ErrQuarantineNameTaken, and the caller tries the next
// name. With no apply, move runs with no record and no fence to honor. The
// intent is written before the move, not after it returns: a move whose
// commit outcome the caller never learns may have landed, and the record is
// what says which apply put the table there.
//
// db must reach one server session per connection, which the lock needs; a
// transaction-mode pooler is refused before anything is written. db's
// connections should be the lock's own, not the pool move runs on: the lock
// holds one for the whole move, and a release that fails closes it to end
// its session, which a connection borrowed from another pool cannot do.
func QuarantinePostgres(ctx context.Context, db *sql.DB, logger *slog.Logger, applyIdentifier string, table QuarantinedTable, now time.Time, move func(context.Context) error) error {
	if applyIdentifier != "" && table.DropID == "" {
		return fmt.Errorf("move %s.%s into pending drops for apply %s: the move names no drop", table.SchemaName, table.TableName, applyIdentifier)
	}
	conn, release, err := takePostgresLock(ctx, db, logger, moveLockWait, "move a table into pending drops",
		"apply_id", applyIdentifier, "source_schema", table.SchemaName, "source_table", table.TableName, "quarantine_schema", table.QuarantineSchema, "quarantine_table", table.QuarantineTable)
	if err != nil {
		return err
	}
	defer release()

	if applyIdentifier != "" {
		if err := recordPostgresIntent(ctx, conn, logger, applyIdentifier, table, now); err != nil {
			return fmt.Errorf("record which apply quarantines %s.%s before moving it: %w", table.SchemaName, table.TableName, err)
		}
	}
	// The move runs on another connection while the lock's session sits idle,
	// so nothing on the move's connection notices that session ending. The
	// move runs under a context the keepalive cancels when the lock is lost.
	moveCtx, unbind := bindPostgresLock(ctx, logger, conn, fmt.Sprintf("move %s.%s into schema %s", table.SchemaName, table.TableName, table.QuarantineSchema))
	err = move(moveCtx)
	lost := unbind()
	if lost == nil {
		return err
	}
	if err != nil {
		return fmt.Errorf("%w (move: %w)", lost, err)
	}
	// A move is one transaction, so one that committed landed whole. The lock
	// only kept a settle from reading it in flight, and a settle that ran
	// while the lock was gone waited on the table, which the move held.
	logger.Warn("pending drops: the cleanup lock was lost while a move ran, and the move committed anyway",
		"source_schema", table.SchemaName, "source_table", table.TableName, "quarantine_schema", table.QuarantineSchema,
		"apply_id", applyIdentifier, "error", lost)
	return nil
}

// postgresLockKeepalive is how often a move confirms the cleanup lock it runs
// under. It also keeps the lock's session from sitting idle long enough for
// an idle_session_timeout to end it.
var postgresLockKeepalive = 5 * time.Second

// ErrCleanupLockLost means the session holding the cleanup lock ended or no
// longer holds the lock while the work it guards was running.
var ErrCleanupLockLost = errors.New("the pending drops cleanup lock was lost")

// bindPostgresLock returns a context derived from ctx that is cancelled, with
// a cause wrapping ErrCleanupLockLost, once conn's session can no longer show
// it holds the cleanup lock. The returned stop ends the keepalive, cancels the
// context, and confirms the lock one last time, so work that returns between
// two keepalive checks is still checked against the lock it ran under. stop
// returns the cause wrapping ErrCleanupLockLost if the lock was lost, and nil
// if the session still holds it. Nothing else may use conn until stop returns.
func bindPostgresLock(ctx context.Context, logger *slog.Logger, conn *sql.Conn, operation string) (context.Context, func() error) {
	// A check runs on a context of its own, so stopping the keepalive never
	// cuts off a check in flight, which would break conn and leave the
	// release to fail on it.
	checkBase := context.WithoutCancel(ctx)
	ctx, cancel := context.WithCancelCause(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		ticker := time.NewTicker(postgresLockKeepalive)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			if lost := confirmPostgresLock(checkBase, logger, conn, operation); lost != nil {
				cancel(lost)
				return
			}
		}
	})
	return ctx, func() error {
		cancel(nil)
		wg.Wait()
		if lost := context.Cause(ctx); errors.Is(lost, ErrCleanupLockLost) {
			return lost
		}
		return confirmPostgresLock(checkBase, logger, conn, operation)
	}
}

// confirmPostgresLock returns nil if conn's session still holds the cleanup
// lock, and an error wrapping ErrCleanupLockLost if it does not or cannot show
// that it does.
func confirmPostgresLock(ctx context.Context, logger *slog.Logger, conn *sql.Conn, operation string) error {
	checkCtx, cancelCheck := context.WithTimeout(ctx, postgresLockKeepalive)
	defer cancelCheck()
	held, err := namedlock.Postgres{}.HeldBySession(checkCtx, conn, serverLockName)
	if err != nil {
		logger.Error("pending drops: could not confirm the cleanup lock; the work it guards is treated as having lost it",
			"operation", operation, "lock_name", serverLockName, "error", err)
		return fmt.Errorf("%s: confirm the cleanup lock %s: %w: %w", operation, serverLockName, ErrCleanupLockLost, err)
	}
	if !held {
		logger.Error("pending drops: the cleanup lock's session no longer holds it; the work it guards is treated as having lost it",
			"operation", operation, "lock_name", serverLockName)
		return fmt.Errorf("%s: the session no longer holds the cleanup lock %s: %w", operation, serverLockName, ErrCleanupLockLost)
	}
	return nil
}

// RecordPostgresQuarantine records, under the database's cleanup lock, that
// the apply named applyIdentifier is moving table into its quarantine schema,
// as QuarantinePostgres records it, and moves nothing. Its hold of the lock
// ends when it returns, so it must never be paired with a move: a settle
// could run between the record and the move and read the move as never run.
// A move goes through QuarantinePostgres. This records an attempt whose move
// SchemaBot does not run itself, such as an earlier attempt's move a test
// replays.
func RecordPostgresQuarantine(ctx context.Context, db *sql.DB, logger *slog.Logger, applyIdentifier string, table QuarantinedTable, now time.Time) error {
	if applyIdentifier == "" {
		return errors.New("record quarantine: apply identifier is required")
	}
	return QuarantinePostgres(ctx, db, logger, applyIdentifier, table, now, func(context.Context) error { return nil })
}

// takePostgresLock takes the database's cleanup lock on a connection of its
// own, waiting up to wait, and returns the connection with a release that
// frees the lock and the connection. A lock another session still holds
// after wait is refused with ErrCleanupRunning. attrs name the work the lock
// guards in the release's log.
func takePostgresLock(ctx context.Context, db *sql.DB, logger *slog.Logger, wait time.Duration, operation string, attrs ...any) (*sql.Conn, func(), error) {
	locker := namedlock.Postgres{}
	if err := locker.VerifySessionAffinity(ctx, db); err != nil {
		return nil, nil, fmt.Errorf("%s: verify the target keeps one session per connection for the cleanup lock: %w", operation, err)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("acquire connection to %s: %w", operation, err)
	}
	acquired, err := locker.Acquire(ctx, conn, serverLockName, wait)
	if err != nil {
		closeLockConn(logger, conn)
		return nil, nil, fmt.Errorf("acquire pending drops cleanup lock %s to %s: %w", serverLockName, operation, err)
	}
	if !acquired {
		closeLockConn(logger, conn)
		return nil, nil, fmt.Errorf("%s after waiting %s for the cleanup lock %s: %w", operation, wait, serverLockName, &RefusedError{Reason: ErrCleanupRunning})
	}
	release := func() {
		releaseServerLock(ctx, logger, conn, locker, serverLockName, append([]any{"operation", operation}, attrs...)...)
		closeLockConn(logger, conn)
	}
	return conn, release, nil
}

// recordPostgresIntent records in the quarantine log that the apply named
// applyIdentifier is moving table into its quarantine schema, after checking
// no settle has fenced the move. It creates the log when it is missing.
//
// Recording the same quarantine again for the same apply and source is
// accepted, so a retry after an ambiguous failure converges on one record. A
// name already recorded for another apply or source returns
// ErrQuarantineNameTaken.
func recordPostgresIntent(ctx context.Context, s postgresSession, logger *slog.Logger, applyIdentifier string, table QuarantinedTable, now time.Time) error {
	if err := ensurePostgresLog(ctx, s, logger); err != nil {
		return err
	}
	if err := checkPostgresFence(ctx, s, table); err != nil {
		return err
	}
	result, err := s.ExecContext(ctx, "INSERT INTO "+postgresLogTable+
		" (quarantine_schema, source_schema, source_table, apply_identifier, quarantined_at, "+dropIdentifierColumn+")"+
		" VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (quarantine_schema) DO NOTHING",
		table.QuarantineSchema, table.SchemaName, table.TableName, applyIdentifier, now.UTC(), table.DropID)
	if err != nil {
		return fmt.Errorf("record quarantine of %s.%s as schema %s for apply %s: %w",
			table.SchemaName, table.TableName, table.QuarantineSchema, applyIdentifier, err)
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read whether the quarantine of %s.%s as schema %s was recorded: %w", table.SchemaName, table.TableName, table.QuarantineSchema, err)
	}
	if inserted == 1 {
		return nil
	}
	var recordedSchema, recordedTable, recordedApply string
	if err := s.QueryRowContext(ctx, "SELECT source_schema, source_table, apply_identifier FROM "+postgresLogTable+" WHERE quarantine_schema = $1",
		table.QuarantineSchema).Scan(&recordedSchema, &recordedTable, &recordedApply); err != nil {
		return fmt.Errorf("read quarantine log record of schema %s: %w", table.QuarantineSchema, err)
	}
	if recordedSchema != table.SchemaName || recordedTable != table.TableName || recordedApply != applyIdentifier {
		return fmt.Errorf("%w: schema %s is recorded as the quarantine of %s.%s by apply %s",
			ErrQuarantineNameTaken, table.QuarantineSchema, recordedSchema, recordedTable, recordedApply)
	}
	return nil
}

// checkPostgresFence refuses a move whose drop a settle has fenced for its
// source table.
func checkPostgresFence(ctx context.Context, s postgresSession, table QuarantinedTable) error {
	var fence string
	err := s.QueryRowContext(ctx, "SELECT quarantine_schema FROM "+postgresLogTable+
		" WHERE "+dropIdentifierColumn+" = $1 AND source_schema = $2 AND source_table = $3 AND "+statusColumn+" = $4 LIMIT 1",
		table.DropID, table.SchemaName, table.TableName, statusFenced).Scan(&fence)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("look for a fence on the move of %s.%s: %w", table.SchemaName, table.TableName, err)
	}
	return fmt.Errorf("move %s.%s into pending drops: %w", table.SchemaName, table.TableName, &RefusedError{
		Copy:   Copy{Schema: fence, Table: table.TableName, DropID: table.DropID, SourceSchema: table.SchemaName, SourceTable: table.TableName},
		Reason: ErrMoveFenced,
	})
}

// ensurePostgresLog creates the _pending_drops schema and the quarantine log
// when they are missing, adds every column and index a log created before
// them lacks, and gives every record that has no drop identifier the one its
// columns derive. It reads the catalog first, so a log that is current is not
// locked by an ALTER on every move.
func ensurePostgresLog(ctx context.Context, s postgresSession, logger *slog.Logger) error {
	if err := execTolerantOfConcurrentCreate(ctx, s, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{Database}.Sanitize()); err != nil {
		return fmt.Errorf("create schema %s: %w", Database, err)
	}
	if err := execTolerantOfConcurrentCreate(ctx, s, createPostgresLogTableSQL); err != nil {
		return fmt.Errorf("create %s.%s: %w", Database, LogTable, err)
	}
	for _, column := range postgresLogColumns {
		if err := addMissingPostgresLogColumn(ctx, s, logger, column.name, column.definition); err != nil {
			return err
		}
	}
	if err := addMissingPostgresLogIndex(ctx, s, logger); err != nil {
		return err
	}
	return identifyUnidentifiedPostgresRecords(ctx, s, logger)
}

// addMissingPostgresLogColumn adds column to a log that lacks it.
func addMissingPostgresLogColumn(ctx context.Context, s postgresSession, logger *slog.Logger, column, definition string) error {
	has, err := postgresLogHasColumn(ctx, s, column)
	if err != nil {
		return err
	}
	if has {
		return nil
	}
	if _, err := s.ExecContext(ctx, "ALTER TABLE "+postgresLogTable+" ADD COLUMN IF NOT EXISTS "+column+" "+definition); err != nil {
		return fmt.Errorf("add %s to %s.%s: %w", column, Database, LogTable, err)
	}
	logger.Info("pending drops: added a column to a PostgreSQL quarantine log created before it existed",
		"quarantine_log", Database+"."+LogTable, "column", column)
	return nil
}

// postgresLogHasColumn reports whether the PostgreSQL log has column. It
// reads the catalog rather than information_schema, which hides a column the
// role cannot access: a column a writer cannot read must fail the write, not
// be taken for absent.
func postgresLogHasColumn(ctx context.Context, q postgresSession, column string) (bool, error) {
	var has bool
	if err := q.QueryRowContext(ctx, postgresLogHasColumnSQL, Database, LogTable, column).Scan(&has); err != nil {
		return false, fmt.Errorf("look up the %s column of %s.%s: %w", column, Database, LogTable, err)
	}
	return has, nil
}

const postgresLogHasColumnSQL = "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a" +
	" JOIN pg_catalog.pg_class c ON c.oid = a.attrelid" +
	" JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace" +
	" WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3 AND a.attnum > 0 AND NOT a.attisdropped)"

// addMissingPostgresLogIndex indexes the drop identifier of a log created
// before the index existed.
func addMissingPostgresLogIndex(ctx context.Context, s postgresSession, logger *slog.Logger) error {
	var has bool
	if err := s.QueryRowContext(ctx,
		"SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_indexes WHERE schemaname = $1 AND indexname = $2)",
		Database, postgresDropIdentifierIndex).Scan(&has); err != nil {
		return fmt.Errorf("look up index %s on %s.%s: %w", postgresDropIdentifierIndex, Database, LogTable, err)
	}
	if has {
		return nil
	}
	if err := execTolerantOfConcurrentCreate(ctx, s, "CREATE INDEX IF NOT EXISTS "+pgx.Identifier{postgresDropIdentifierIndex}.Sanitize()+
		" ON "+postgresLogTable+" ("+dropIdentifierColumn+")"); err != nil {
		return fmt.Errorf("index the %s column of %s.%s: %w", dropIdentifierColumn, Database, LogTable, err)
	}
	logger.Info("pending drops: indexed the drop identifier of a PostgreSQL quarantine log created before the index existed",
		"quarantine_log", Database+"."+LogTable, "index", postgresDropIdentifierIndex)
	return nil
}

// identifyUnidentifiedPostgresRecords gives each record written before drop
// identifiers existed the identifier its own columns derive, the same one
// every apply records (engine.PendingDropID), so a copy is restorable by the
// ID of the drop that moved it. The update only fills an identifier that is
// still empty, and two writers that race on one record derive the same
// identifier, so the record ends with one ID.
func identifyUnidentifiedPostgresRecords(ctx context.Context, s postgresSession, logger *slog.Logger) error {
	rows, err := s.QueryContext(ctx,
		"SELECT quarantine_schema, apply_identifier, source_schema, source_table FROM "+postgresLogTable+" WHERE "+dropIdentifierColumn+" IS NULL")
	if err != nil {
		return fmt.Errorf("read the %s.%s records without a drop identifier: %w", Database, LogTable, err)
	}
	var unidentified []unidentifiedRecord
	for rows.Next() {
		var record unidentifiedRecord
		if err := rows.Scan(&record.quarantineTable, &record.applyIdentifier, &record.sourceSchema, &record.sourceTable); err != nil {
			closeRows(logger, rows)
			return fmt.Errorf("scan a %s.%s record without a drop identifier: %w", Database, LogTable, err)
		}
		unidentified = append(unidentified, record)
	}
	if err := rows.Err(); err != nil {
		closeRows(logger, rows)
		return fmt.Errorf("read the %s.%s records without a drop identifier: %w", Database, LogTable, err)
	}
	closeRows(logger, rows)
	for _, record := range unidentified {
		dropID := record.dropID()
		if _, err := s.ExecContext(ctx,
			"UPDATE "+postgresLogTable+" SET "+dropIdentifierColumn+" = $1 WHERE quarantine_schema = $2 AND "+dropIdentifierColumn+" IS NULL",
			dropID, record.quarantineTable); err != nil {
			return fmt.Errorf("give the %s.%s record of schema %s a drop identifier: %w", Database, LogTable, record.quarantineTable, err)
		}
		logger.Info("pending drops: gave a PostgreSQL quarantine log record written before drop identifiers the one its columns derive",
			"quarantine_log", Database+"."+LogTable, "quarantine_schema", record.quarantineTable, "drop_id", dropID)
	}
	return nil
}

// closeRows closes rows, logging a failure: by then the rows have been read
// or the read has already failed, so the close decides nothing.
func closeRows(logger *slog.Logger, rows *sql.Rows) {
	if err := rows.Close(); err != nil {
		logger.Warn("pending drops: could not close the rows of a quarantine log read", "error", err)
	}
}

func execTolerantOfConcurrentCreate(ctx context.Context, s postgresSession, stmt string) error {
	_, err := s.ExecContext(ctx, stmt)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == sqlstateUniqueViolation {
		return nil
	}
	return err
}
