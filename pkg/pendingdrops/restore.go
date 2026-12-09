package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/namedlock"
)

// restoreLockWait is how long a restore waits for a cleanup pass on the same
// database and environment to finish before refusing. A pass is a few
// metadata statements, so waiting longer means the cleaner is stuck rather
// than busy. Tests shorten it.
var restoreLockWait = 10 * time.Second

// Restore refusals. Each is a state of the target that makes the rename
// unsafe or impossible, so nothing was changed when one is returned.
var (
	// ErrCopyNotFound means the pending drops database holds no table by
	// that name: it was dropped by the cleaner, restored already, or never
	// existed.
	ErrCopyNotFound = errors.New("no such table in the pending drops database")
	// ErrCopyNotRecorded means the quarantine log has no record of the copy,
	// so its source is unknown and it is not restored automatically.
	ErrCopyNotRecorded = errors.New("the quarantine log has no record of the table")
	// ErrRecordChanged means the copy's record no longer names the source
	// and apply the caller expected.
	ErrRecordChanged = errors.New("the quarantine log record of the table changed")
	// ErrSourceSchemaMissing means the schema the copy came from is gone.
	ErrSourceSchemaMissing = errors.New("the source schema does not exist")
	// ErrSourceTableExists means a table already holds the source name, so
	// the rename would fail and the existing table must be dealt with first.
	ErrSourceTableExists = errors.New("a table with the source name already exists")
	// ErrCancelledCopy means the copy is what a cancelled schema change left,
	// not a dropped table, so there is no table to restore it to.
	ErrCancelledCopy = errors.New("the copy is what a cancelled schema change left")
	// ErrCleanupRunning means a cleanup pass held the database's cleanup lock
	// for the whole wait.
	ErrCleanupRunning = errors.New("a pending drops cleanup pass is running")
)

// RestoreRequest names the copy to restore and what the caller expects its
// quarantine log record to say. The record is checked again under the cleanup
// lock, so a caller that decided from an earlier List restores only the copy
// it saw.
type RestoreRequest struct {
	// Database and Environment are the SchemaBot database and environment
	// whose cleanup lock the restore takes.
	Database    string
	Environment string
	// Table is the copy's name in the pending drops database.
	Table string
	// SourceSchema, SourceTable, and ApplyIdentifier are the record the
	// caller expects the quarantine log to hold for the copy.
	SourceSchema    string
	SourceTable     string
	ApplyIdentifier string
	// DropID is the drop ID the caller read for the copy. When set, the
	// restore is refused unless the record holds it, so a copy named by ID is
	// never confused with a later record under the same table name.
	DropID string
}

// RestoreResult reports a completed restore.
type RestoreResult struct {
	// Copy is the copy as it was before the rename.
	Copy Copy
	// LogRecordKept is true when the rename landed but the quarantine log
	// record could not be deleted. The table is restored; the cleaner deletes
	// the record once it is past retention.
	LogRecordKept bool
}

// Restore renames a quarantined copy back to the table the quarantine log
// records it came from, and deletes the record. It holds the database's
// cleanup lock throughout, so a cleanup pass cannot drop the copy between the
// checks and the rename, and it refuses, changing nothing, when the copy is
// missing or unrecorded, its record is not the one expected, the source schema
// is gone, or a table already holds the source name.
//
// It does not know about applies. A caller must make sure no apply on the
// database can run while it restores, because a DROP phase that resumes
// afterwards would drop the restored table again.
func Restore(ctx context.Context, db *sql.DB, logger *slog.Logger, req RestoreRequest) (*RestoreResult, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire connection to restore %s: %w", req.Table, err)
	}
	defer utils.CloseAndLog(conn)

	locker := namedlock.MySQL{}
	lockName := targetLockName(Target{Database: req.Database, Environment: req.Environment})
	acquired, err := locker.Acquire(ctx, conn, lockName, restoreLockWait)
	if err != nil {
		return nil, fmt.Errorf("acquire pending drops cleanup lock %s to restore %s: %w", lockName, req.Table, err)
	}
	if !acquired {
		return nil, fmt.Errorf("restore %s after waiting %s for the cleanup lock %s: %w", req.Table, restoreLockWait, lockName, ErrCleanupRunning)
	}
	defer releaseRestoreLock(ctx, logger, conn, locker, lockName, req)

	copied, err := checkRestorable(ctx, conn, req)
	if err != nil {
		return nil, err
	}

	// RENAME TABLE refuses on its own when the destination exists, so a table
	// created after the check fails the rename instead of being replaced.
	if err := dbconn.ExecKillOnCancel(ctx, db, logger, "RENAME TABLE %n.%n TO %n.%n",
		Database, copied.Table, req.SourceSchema, req.SourceTable); err != nil {
		return nil, fmt.Errorf("rename %s.%s back to %s.%s: %w", Database, copied.Table, req.SourceSchema, req.SourceTable, err)
	}
	logger.Info("pending drops: restored a quarantined table",
		"database", req.Database,
		"environment", req.Environment,
		"quarantine_table", copied.Table,
		"source_schema", req.SourceSchema,
		"source_table", req.SourceTable,
		"apply_id", req.ApplyIdentifier,
	)

	result := &RestoreResult{Copy: copied}
	if _, err := conn.ExecContext(ctx, "DELETE FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", copied.Table); err != nil {
		logger.Warn("pending drops: restored a table but could not delete its quarantine log record; the cleaner deletes it after retention",
			"database", req.Database,
			"environment", req.Environment,
			"quarantine_table", copied.Table,
			"error", err,
		)
		result.LogRecordKept = true
	}
	return result, nil
}

// checkRestorable reads the copy and its record under the cleanup lock and
// returns the copy when every precondition of a restore holds.
func checkRestorable(ctx context.Context, conn *sql.Conn, req RestoreRequest) (Copy, error) {
	copied := Copy{}
	err := conn.QueryRowContext(ctx,
		"SELECT table_name, COALESCE(table_rows, 0), COALESCE(data_length, 0) + COALESCE(index_length, 0) "+
			"FROM information_schema.tables WHERE table_schema = ? AND table_name = ? AND table_name <> ?",
		Database, req.Table, LogTable).Scan(&copied.Table, &copied.Rows, &copied.Bytes)
	if errors.Is(err, sql.ErrNoRows) {
		return Copy{}, fmt.Errorf("restore %s.%s: %w", Database, req.Table, ErrCopyNotFound)
	}
	if err != nil {
		return Copy{}, fmt.Errorf("look up %s.%s: %w", Database, req.Table, err)
	}
	if quarantinedAt, ok := ParseTimestamp(copied.Table); ok {
		copied.QuarantinedAt = quarantinedAt
	}

	hasDropID, err := logHasDropIdentifier(ctx, conn)
	if err != nil {
		return Copy{}, err
	}
	var recordedSchema, recordedTable, recordedApply, recordedReason string
	var recordedDropID sql.NullString
	err = conn.QueryRowContext(ctx,
		"SELECT source_schema, source_table, apply_identifier, "+dropIdentifierSelect(hasDropID)+", "+reasonSelect(hasDropID)+
			" FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?",
		copied.Table).Scan(&recordedSchema, &recordedTable, &recordedApply, &recordedDropID, &recordedReason)
	if isMissingLog(err) || errors.Is(err, sql.ErrNoRows) {
		return Copy{}, fmt.Errorf("restore %s.%s: %w", Database, copied.Table, ErrCopyNotRecorded)
	}
	if err != nil {
		return Copy{}, fmt.Errorf("read the quarantine log record of %s: %w", copied.Table, err)
	}
	copied.SourceSchema, copied.SourceTable, copied.ApplyIdentifier = recordedSchema, recordedTable, recordedApply
	copied.DropID = recordedDropID.String
	copied.Reason = recordedReason
	if recordedSchema != req.SourceSchema || recordedTable != req.SourceTable || recordedApply != req.ApplyIdentifier {
		return Copy{}, fmt.Errorf("restore %s: expected the quarantine of %s.%s by apply %s, the log records %s.%s by apply %s: %w",
			copied.Table, req.SourceSchema, req.SourceTable, req.ApplyIdentifier, recordedSchema, recordedTable, recordedApply, ErrRecordChanged)
	}
	if req.DropID != "" && recordedDropID.String != req.DropID {
		return Copy{}, fmt.Errorf("restore %s: expected drop ID %s, the log records %q: %w",
			copied.Table, req.DropID, recordedDropID.String, ErrRecordChanged)
	}
	if recordedReason == ReasonCancel {
		return Copy{}, fmt.Errorf("restore %s: apply %s moved it when it cancelled: %w", copied.Table, recordedApply, ErrCancelledCopy)
	}

	var found int
	err = conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = ?", req.SourceSchema).Scan(&found)
	if err != nil {
		return Copy{}, fmt.Errorf("look up schema %s: %w", req.SourceSchema, err)
	}
	if found == 0 {
		return Copy{}, fmt.Errorf("restore %s to %s.%s: %w", copied.Table, req.SourceSchema, req.SourceTable, ErrSourceSchemaMissing)
	}
	err = conn.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
		req.SourceSchema, req.SourceTable).Scan(&found)
	if err != nil {
		return Copy{}, fmt.Errorf("look up %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	if found > 0 {
		return Copy{}, fmt.Errorf("restore %s to %s.%s: %w", copied.Table, req.SourceSchema, req.SourceTable, ErrSourceTableExists)
	}
	return copied, nil
}

func releaseRestoreLock(ctx context.Context, logger *slog.Logger, conn *sql.Conn, locker namedlock.Locker, lockName string, req RestoreRequest) {
	// Release on a context that outlives a cancelled request, so the lock is
	// not left held on a pooled session.
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restoreLockWait)
	defer cancel()
	released, err := locker.Release(releaseCtx, conn, lockName)
	switch {
	case err != nil:
		logger.Warn("pending drops: could not release the cleanup lock after a restore; it is freed when the connection closes",
			"database", req.Database, "environment", req.Environment, "lock_name", lockName, "error", err)
	case !released:
		logger.Warn("pending drops: the cleanup lock was not held at release after a restore",
			"database", req.Database, "environment", req.Environment, "lock_name", lockName)
	}
}
