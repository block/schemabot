package pendingdrops

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrQuarantineNameTaken means the PostgreSQL quarantine log already records
// the quarantine schema name for another apply or another source table. The
// caller asks QuarantineSchemaName for its next attempt and records that.
var ErrQuarantineNameTaken = errors.New("the quarantine schema name is already recorded for another table")

// createPostgresLogTableSQL creates the PostgreSQL quarantine log. It lives
// in the _pending_drops schema, which holds nothing else: each quarantined
// table has a schema of its own (QuarantineSchemaName), and the log's schema
// name lacks the trailing underscore of QuarantineSchemaPrefix, so the
// cleaner never takes it for a quarantine.
var createPostgresLogTableSQL = "CREATE TABLE IF NOT EXISTS " + pgx.Identifier{Database, LogTable}.Sanitize() + ` (
  quarantine_schema text PRIMARY KEY,
  source_schema text NOT NULL,
  source_table text NOT NULL,
  apply_identifier text NOT NULL,
  quarantined_at timestamptz NOT NULL,
  recorded boolean NOT NULL DEFAULT false
)`

// addPostgresRecordedSQL adds the recorded mark (see recordedColumn) to a
// PostgreSQL log created before it existed. A constant default makes it a
// catalog change, with no rewrite of the log.
var addPostgresRecordedSQL = "ALTER TABLE " + pgx.Identifier{Database, LogTable}.Sanitize() +
	" ADD COLUMN IF NOT EXISTS " + recordedColumn + " boolean NOT NULL DEFAULT false"

// sqlstateUniqueViolation is what CREATE SCHEMA or CREATE TABLE IF NOT
// EXISTS returns when a concurrent session creates the same object between
// its existence check and its catalog insert. The object then exists, which
// is all the caller asked for.
const sqlstateUniqueViolation = "23505"

// RecordPostgresQuarantine records in the target's quarantine log that the
// apply named applyIdentifier is moving table into its quarantine schema. It
// creates the _pending_drops schema and the log when they are missing.
//
// Record before the move, for the reason RecordQuarantines gives: a move
// whose COMMIT outcome is unknown may have landed, and the record is what
// says which apply put the table there. A record whose move never landed
// names a schema that does not exist, which the cleaner prunes once its
// retention has passed.
//
// Recording the same quarantine again for the same apply and source is
// accepted, so a retry after an ambiguous failure converges on one record. A
// name already recorded for another apply or source returns
// ErrQuarantineNameTaken.
func RecordPostgresQuarantine(ctx context.Context, pool *pgxpool.Pool, applyIdentifier string, table QuarantinedTable, now time.Time) error {
	if applyIdentifier == "" {
		return errors.New("record quarantine: apply identifier is required")
	}
	if err := execTolerantOfConcurrentCreate(ctx, pool, "CREATE SCHEMA IF NOT EXISTS "+pgx.Identifier{Database}.Sanitize()); err != nil {
		return fmt.Errorf("create schema %s: %w", Database, err)
	}
	if err := execTolerantOfConcurrentCreate(ctx, pool, createPostgresLogTableSQL); err != nil {
		return fmt.Errorf("create %s.%s: %w", Database, LogTable, err)
	}
	if err := addPostgresRecordedColumn(ctx, pool); err != nil {
		return err
	}
	logTable := pgx.Identifier{Database, LogTable}.Sanitize()
	tag, err := pool.Exec(ctx, "INSERT INTO "+logTable+
		" (quarantine_schema, source_schema, source_table, apply_identifier, quarantined_at) VALUES ($1, $2, $3, $4, $5)"+
		" ON CONFLICT (quarantine_schema) DO NOTHING",
		table.QuarantineSchema, table.SchemaName, table.TableName, applyIdentifier, now.UTC())
	if err != nil {
		return fmt.Errorf("record quarantine of %s.%s as schema %s for apply %s: %w",
			table.SchemaName, table.TableName, table.QuarantineSchema, applyIdentifier, err)
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var recordedSchema, recordedTable, recordedApply string
	if err := pool.QueryRow(ctx, "SELECT source_schema, source_table, apply_identifier FROM "+logTable+" WHERE quarantine_schema = $1",
		table.QuarantineSchema).Scan(&recordedSchema, &recordedTable, &recordedApply); err != nil {
		return fmt.Errorf("read quarantine log record of schema %s: %w", table.QuarantineSchema, err)
	}
	if recordedSchema != table.SchemaName || recordedTable != table.TableName || recordedApply != applyIdentifier {
		return fmt.Errorf("%w: schema %s is recorded as the quarantine of %s.%s by apply %s",
			ErrQuarantineNameTaken, table.QuarantineSchema, recordedSchema, recordedTable, recordedApply)
	}
	return nil
}

// addPostgresRecordedColumn adds the recorded mark to a log that lacks it. It
// looks first, so a log that has it is not locked by an ALTER on every move.
func addPostgresRecordedColumn(ctx context.Context, pool *pgxpool.Pool) error {
	var has bool
	if err := pool.QueryRow(ctx, postgresLogHasRecordedSQL, Database, LogTable, recordedColumn).Scan(&has); err != nil {
		return fmt.Errorf("look up the %s column of %s.%s: %w", recordedColumn, Database, LogTable, err)
	}
	if has {
		return nil
	}
	if _, err := pool.Exec(ctx, addPostgresRecordedSQL); err != nil {
		return fmt.Errorf("add %s to %s.%s: %w", recordedColumn, Database, LogTable, err)
	}
	return nil
}

// postgresLogHasRecordedSQL reports whether the PostgreSQL log has the
// recorded mark. It reads the catalog rather than information_schema, which
// hides a column the role cannot access: a mark the cleaner cannot read must
// fail the read of the log, not be taken for absent.
const postgresLogHasRecordedSQL = "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_attribute a" +
	" JOIN pg_catalog.pg_class c ON c.oid = a.attrelid" +
	" JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace" +
	" WHERE n.nspname = $1 AND c.relname = $2 AND a.attname = $3 AND a.attnum > 0 AND NOT a.attisdropped)"

func execTolerantOfConcurrentCreate(ctx context.Context, pool *pgxpool.Pool, sql string) error {
	_, err := pool.Exec(ctx, sql)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == sqlstateUniqueViolation {
		return nil
	}
	return err
}
