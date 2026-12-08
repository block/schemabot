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
)

// Drop refusals besides the ones Restore shares. Each leaves the copy where it
// is.
var (
	// ErrCopyAgeUnknown means the copy's name carries no quarantine time, so
	// its age is unknown and it is never dropped automatically.
	ErrCopyAgeUnknown = errors.New("the table's name carries no quarantine time")
	// ErrCopyNotExpired means the copy is younger than the retention.
	ErrCopyNotExpired = errors.New("the table is younger than the retention")
)

// dropNow is the clock a drop measures a copy's age by. Tests replace it.
var dropNow = time.Now

// DropRequest names an expired copy to drop for good and the drop ID the caller
// read for it.
type DropRequest struct {
	// Database and Environment are the SchemaBot database and environment the
	// request came through, which scope the per-database cleanup lock.
	Database    string
	Environment string
	// Table is the copy's name in the pending drops database.
	Table string
	// DropID is the drop ID the caller read for the copy, empty for a copy
	// recorded before drop IDs existed or not recorded at all. The drop is
	// refused unless the log records the same.
	DropID string
	// Retention is how long the deployment keeps a copy. A copy younger than
	// it by this process's clock is refused.
	Retention time.Duration
}

// DropResult reports a completed drop.
type DropResult struct {
	// Copy is the copy as it was before the drop.
	Copy Copy
	// LogRecordKept is true when the copy was dropped but its log record
	// could not be deleted. A later drop on the server deletes it.
	LogRecordKept bool
	// PrunedRecords counts the log records of copies already gone that the
	// drop deleted.
	PrunedRecords int
}

// Drop permanently drops one quarantined copy whose retention has passed, and
// deletes its log record. It holds the cleanup lock throughout, so no restore
// or other drop runs between the checks and the drop, and it refuses, changing
// nothing, when the copy is gone, its record does not carry the drop ID the
// caller read, its name has no quarantine time, or it is younger than the
// retention by this process's clock. The caller decides which copies are due;
// these checks make sure that decision can only delay a drop.
//
// Under the same lock it deletes the log records of copies already gone and
// past retention, such as a record whose rename never landed.
func Drop(ctx context.Context, db *sql.DB, logger *slog.Logger, req DropRequest) (*DropResult, error) {
	if req.Table == "" || req.Table == LogTable {
		return nil, fmt.Errorf("drop pending drop: %q is not a quarantined table", req.Table)
	}
	if req.Retention <= 0 {
		return nil, fmt.Errorf("drop %s: retention %s is not positive", req.Table, req.Retention)
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire connection to drop %s: %w", req.Table, err)
	}
	defer utils.CloseAndLog(conn)

	locks, err := acquireCleanupLocks(ctx, logger, conn, req.Database, req.Environment)
	if err != nil {
		return nil, fmt.Errorf("drop %s: %w", req.Table, err)
	}
	defer locks.release(ctx, logger, req.Database, req.Environment)

	now := dropNow()
	copied, recorded, err := checkDroppable(ctx, conn, req, now)
	if err != nil {
		return nil, err
	}
	if err := dbconn.ExecKillOnCancel(ctx, db, logger, "DROP TABLE %n.%n", Database, copied.Table); err != nil {
		return nil, fmt.Errorf("drop %s.%s: %w", Database, copied.Table, err)
	}
	attrs := []any{
		"database", req.Database,
		"environment", req.Environment,
		"quarantine_table", copied.Table,
		"drop_id", copied.DropID,
		"source_schema", copied.SourceSchema,
		"source_table", copied.SourceTable,
		"apply_id", copied.ApplyIdentifier,
		"age", now.Sub(copied.QuarantinedAt).Round(time.Hour),
	}
	logger.Info("pending drops: dropped an expired quarantined table", attrs...)

	result := &DropResult{Copy: copied}
	if recorded {
		if _, err := conn.ExecContext(ctx, "DELETE FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", copied.Table); err != nil {
			logger.Warn("pending drops: dropped a table but could not delete its quarantine log record; a later drop on the server deletes it",
				append(attrs, "error", err)...)
			result.LogRecordKept = true
		}
	}
	pruned, err := pruneGoneRecords(ctx, conn, now.Add(-req.Retention))
	result.PrunedRecords = pruned
	if err != nil {
		logger.Warn("pending drops: could not delete the log records of copies already gone; a later drop on the server deletes them",
			append(attrs, "pruned", pruned, "error", err)...)
	}
	return result, nil
}

// checkDroppable reads the copy and its record under the cleanup lock and
// returns the copy, and whether the log records it, when every precondition of
// a drop holds.
func checkDroppable(ctx context.Context, conn *sql.Conn, req DropRequest, now time.Time) (Copy, bool, error) {
	copied := Copy{}
	err := conn.QueryRowContext(ctx,
		"SELECT table_name, COALESCE(table_rows, 0), COALESCE(data_length, 0) + COALESCE(index_length, 0) "+
			"FROM information_schema.tables WHERE table_schema = ? AND table_name = ? AND table_name <> ?",
		Database, req.Table, LogTable).Scan(&copied.Table, &copied.Rows, &copied.Bytes)
	if errors.Is(err, sql.ErrNoRows) {
		return Copy{}, false, fmt.Errorf("drop %s.%s: %w", Database, req.Table, ErrCopyNotFound)
	}
	if err != nil {
		return Copy{}, false, fmt.Errorf("look up %s.%s: %w", Database, req.Table, err)
	}

	hasDropID, err := logHasDropIdentifier(ctx, conn)
	if err != nil {
		return Copy{}, false, err
	}
	var recordedDropID sql.NullString
	recorded := true
	err = conn.QueryRowContext(ctx,
		"SELECT source_schema, source_table, apply_identifier, "+dropIdentifierSelect(hasDropID)+", "+reasonSelect(hasDropID)+
			" FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?",
		copied.Table).Scan(&copied.SourceSchema, &copied.SourceTable, &copied.ApplyIdentifier, &recordedDropID, &copied.Reason)
	switch {
	case isMissingLog(err) || errors.Is(err, sql.ErrNoRows):
		recorded = false
	case err != nil:
		return Copy{}, false, fmt.Errorf("read the quarantine log record of %s: %w", copied.Table, err)
	}
	copied.DropID = recordedDropID.String
	if copied.DropID != req.DropID {
		return Copy{}, false, fmt.Errorf("drop %s: expected drop ID %q, the log records %q: %w",
			copied.Table, req.DropID, copied.DropID, ErrRecordChanged)
	}

	quarantinedAt, ok := ParseTimestamp(copied.Table)
	if !ok {
		return Copy{}, false, fmt.Errorf("drop %s: %w", copied.Table, ErrCopyAgeUnknown)
	}
	copied.QuarantinedAt = quarantinedAt
	if expiresAt := quarantinedAt.Add(req.Retention); now.Before(expiresAt) {
		return Copy{}, false, fmt.Errorf("drop %s: it expires at %s under a retention of %s: %w",
			copied.Table, expiresAt.UTC().Format(time.RFC3339), req.Retention, ErrCopyNotExpired)
	}
	return copied, recorded, nil
}

// pruneGoneRecords deletes the log records of copies that are gone and were
// quarantined before cutoff, and returns how many it deleted.
func pruneGoneRecords(ctx context.Context, conn *sql.Conn, cutoff time.Time) (int, error) {
	tables, err := listPendingDropTables(ctx, conn)
	if err != nil {
		return 0, err
	}
	remaining := make([]string, 0, len(tables))
	for _, name := range tables {
		if name != LogTable {
			remaining = append(remaining, name)
		}
	}
	expired, err := expiredLogRecords(ctx, conn, remaining, cutoff)
	if err != nil {
		return 0, err
	}
	pruned := 0
	for _, name := range expired {
		if _, err := conn.ExecContext(ctx, "DELETE FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", name); err != nil {
			return pruned, fmt.Errorf("delete the log record of %s: %w", name, err)
		}
		pruned++
	}
	return pruned, nil
}

// listPendingDropTables returns every table in the pending drops database, the
// quarantine log included.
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
