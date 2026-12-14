package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/namedlock"
)

// MaxPruneRecords is the most records one prune names, so one call holds the
// server lock for a bounded time.
const MaxPruneRecords = 500

// ErrCopyStillPresent means a record's copy is still in the pending drops
// database and no restore or drop has finished with it, so its record is
// what a later restore or drop reads.
var ErrCopyStillPresent = errors.New("the copy is still in the pending drops database")

// PruneRequest names the records a control plane has finished with: each
// copy's own target row is final and settled more than its deployment's
// retention ago.
type PruneRequest struct {
	// Database and Environment are the SchemaBot database and environment
	// the prune is for, which its logs name.
	Database    string
	Environment string
	// Records names each record by its copy and the drop it belongs to.
	Records []PruneRecord
	// Cleanup is what the deployment does with an expired copy. A prune runs
	// only where a drop would, so a deployment that keeps its copies keeps
	// their records too.
	Cleanup CleanupMode
}

// PruneRecord names one record of the quarantine log.
type PruneRecord struct {
	// Table is the copy's name in the pending drops database, and DropID the
	// drop the caller expects it to belong to.
	Table  string
	DropID string
}

// PruneOutcome is what a prune did with one record.
type PruneOutcome int

const (
	// PruneDeleted is a record the prune deleted.
	PruneDeleted PruneOutcome = iota + 1
	// PruneAlreadyGone is a record the log no longer holds, as a retry after
	// a lost response finds.
	PruneAlreadyGone
	// PruneKept is a record the prune left, for its reason.
	PruneKept
)

func (o PruneOutcome) String() string {
	switch o {
	case PruneDeleted:
		return "deleted"
	case PruneAlreadyGone:
		return "already_gone"
	case PruneKept:
		return "kept"
	default:
		return fmt.Sprintf("unknown(%d)", int(o))
	}
}

// PrunedRecord is what a prune did with one record it was asked about.
type PrunedRecord struct {
	Record  PruneRecord
	Outcome PruneOutcome
	// Reason says why a kept record was kept: ErrRecordChanged or
	// ErrCopyStillPresent, wrapped with what the prune found.
	Reason error
}

// PruneResult reports each record in the order the request named them.
type PruneResult struct {
	Records []PrunedRecord
}

// pruneRecordRow is the quarantine log's record of a copy a prune names.
type pruneRecordRow struct {
	// table is the copy's name as the log stores it. The log compares names
	// without case, so a request can find a record under another spelling;
	// the presence check and the delete use this one, the copy's real name.
	table    string
	dropID   string
	status   string
	recorded bool
}

// Prune deletes the quarantine log records of copies a control plane has
// finished with. It deletes a record only when it names the caller's drop, a
// control plane recorded it, and a restore or drop finished with its copy or
// the copy is gone. It never deletes a fence, which keeps a move that is
// redelivered later from renaming anything, nor a record a restore has marked
// restoring, which a crashed restore needs to recognize its copy. It holds the
// server lock throughout, the one every move, restore, drop, settle and
// cleaner on the server takes, so no rename in flight loses its record. It
// refuses as a whole, changing nothing, when the deployment's cleanup is not
// drops or the lock is held. When it fails part-way, it returns the records
// it finished with the error: their outcomes are final, and the records
// after them are untouched and safe to name again.
func Prune(ctx context.Context, db *sql.DB, logger *slog.Logger, req PruneRequest) (*PruneResult, error) {
	if err := validatePruneRequest(req); err != nil {
		return nil, err
	}
	if err := checkCleanupPrunes(req); err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire connection to prune %d quarantine log records: %w", len(req.Records), err)
	}
	defer closeLockConn(logger, conn)

	locker := namedlock.MySQL{}
	acquired, err := locker.Acquire(ctx, conn, serverLockName, restoreLockWait)
	if err != nil {
		return nil, fmt.Errorf("acquire pending drops cleanup lock %s to prune quarantine log records: %w", serverLockName, err)
	}
	if !acquired {
		return nil, fmt.Errorf("prune quarantine log records after waiting %s for the cleanup lock %s: %w",
			restoreLockWait, serverLockName, &RefusedError{Reason: ErrCleanupRunning})
	}
	defer releaseServerLock(ctx, logger, conn, locker, serverLockName,
		"operation", "prune", "database", req.Database, "environment", req.Environment, "records", len(req.Records))
	session, err := newLockedSession(ctx, db, conn, logger)
	if err != nil {
		return nil, fmt.Errorf("prune quarantine log records: %w", err)
	}

	ready, err := logReadyForPrune(ctx, session, logger, req)
	if err != nil {
		return nil, err
	}
	result := &PruneResult{Records: make([]PrunedRecord, 0, len(req.Records))}
	for _, record := range req.Records {
		if !ready {
			result.Records = append(result.Records, PrunedRecord{Record: record, Outcome: PruneAlreadyGone})
			continue
		}
		pruned, err := pruneOne(ctx, session, logger, req, record)
		if err != nil {
			return result, err
		}
		result.Records = append(result.Records, pruned)
	}
	return result, nil
}

// validatePruneRequest rejects a request that names no record, more than
// MaxPruneRecords, or a record without its copy or drop.
func validatePruneRequest(req PruneRequest) error {
	switch {
	case len(req.Records) == 0:
		return errors.New("prune pending drop records: at least one record is required")
	case len(req.Records) > MaxPruneRecords:
		return fmt.Errorf("prune pending drop records: %d records named, at most %d are allowed", len(req.Records), MaxPruneRecords)
	}
	for i, record := range req.Records {
		switch {
		case record.Table == "":
			return fmt.Errorf("prune pending drop records: record %d: quarantine table is required", i)
		case record.DropID == "":
			return fmt.Errorf("prune pending drop records: record %d, %s.%s: drop identifier is required", i, Database, record.Table)
		}
	}
	return nil
}

// checkCleanupPrunes refuses a prune where the deployment's cleanup is not
// drops, as a drop is refused.
func checkCleanupPrunes(req PruneRequest) error {
	switch req.Cleanup {
	case CleanupDrops:
		return nil
	case CleanupDryRun:
		return fmt.Errorf("prune quarantine log records: %w", &RefusedError{Reason: ErrCleanupDryRun})
	case CleanupOff:
		return fmt.Errorf("prune quarantine log records: %w", &RefusedError{Reason: ErrCleanupOff})
	default:
		return fmt.Errorf("prune quarantine log records: the deployment reports no cleanup: %w", &RefusedError{Reason: ErrCleanupOff})
	}
}

// logReadyForPrune reports whether the server has a quarantine log with the
// columns that say which drop a record belongs to and whether a control
// plane recorded it. A server without one holds no record a control plane
// recorded, so every record the caller names is already gone. It reads the
// log as it is and adds no column.
func logReadyForPrune(ctx context.Context, session *lockedSession, logger *slog.Logger, req PruneRequest) (bool, error) {
	hasLog, err := serverHasTable(ctx, session, Database, LogTable)
	if err != nil {
		return false, err
	}
	if !hasLog {
		logger.Info("pending drops: the server has no quarantine log, so every record to prune is already gone",
			"database", req.Database, "environment", req.Environment, "records", len(req.Records))
		return false, nil
	}
	missing, err := missingOwnershipColumn(ctx, session)
	if err != nil {
		return false, fmt.Errorf("check the quarantine log's columns to prune its records: %w", err)
	}
	if missing != "" {
		logger.Info("pending drops: the quarantine log predates recorded copies, so it holds no record a control plane recorded",
			"database", req.Database, "environment", req.Environment, "records", len(req.Records), "missing_column", missing)
		return false, nil
	}
	return true, nil
}

// pruneOne deletes one record when it may, and says why when it may not.
func pruneOne(ctx context.Context, session *lockedSession, logger *slog.Logger, req PruneRequest, record PruneRecord) (PrunedRecord, error) {
	attrs := []any{"database", req.Database, "environment", req.Environment, "drop_id", record.DropID, "quarantine_table", record.Table}
	row, err := readPruneRecord(ctx, session, record)
	if err != nil {
		return PrunedRecord{}, err
	}
	if row == nil {
		logger.Info("pending drops: the quarantine log no longer holds the record to prune", attrs...)
		return PrunedRecord{Record: record, Outcome: PruneAlreadyGone}, nil
	}
	if reason := recordNotPrunable(record, row); reason != nil {
		logger.Warn("pending drops: kept a quarantine log record a prune named", append(attrs, "status", row.status, "reason", reason)...)
		return PrunedRecord{Record: record, Outcome: PruneKept, Reason: reason}, nil
	}
	if row.status == statusQuarantined || row.status == statusDropping {
		present, err := serverHasTable(ctx, session, Database, row.table)
		if err != nil {
			return PrunedRecord{}, err
		}
		if present {
			reason := fmt.Errorf("%s.%s is still present and its record says %s: %w", Database, row.table, row.status, ErrCopyStillPresent)
			logger.Warn("pending drops: kept a quarantine log record a prune named, because its copy is still present", append(attrs, "status", row.status)...)
			return PrunedRecord{Record: record, Outcome: PruneKept, Reason: reason}, nil
		}
	}
	// The status read above guards the delete, so a record the lock holder
	// itself changed since is not deleted on a stale read.
	deleted, err := session.execResult(ctx,
		"DELETE FROM %n.%n WHERE quarantine_table = %? AND "+dropIdentifierColumn+" = %? AND "+statusColumn+" = %? AND `"+recordedColumn+"` = 1",
		Database, LogTable, row.table, record.DropID, row.status)
	if err != nil {
		return PrunedRecord{}, fmt.Errorf("delete the %s.%s record of %s: %w", Database, LogTable, row.table, err)
	}
	rows, err := deleted.RowsAffected()
	if err != nil {
		return PrunedRecord{}, fmt.Errorf("count the %s.%s records of %s the prune deleted: %w", Database, LogTable, row.table, err)
	}
	if rows == 0 {
		return prunedNothing(ctx, session, logger, record, row, attrs)
	}
	logger.Info("pending drops: pruned a quarantine log record", append(attrs, "status", row.status)...)
	return PrunedRecord{Record: record, Outcome: PruneDeleted}, nil
}

// prunedNothing reports a record whose guarded delete matched no row: the
// record changed between the read and the delete. It reads the record again,
// so a record that is gone reads as gone and one that changed is kept for
// its reason, never reported as deleted while it stays in the log.
func prunedNothing(ctx context.Context, session *lockedSession, logger *slog.Logger, record PruneRecord, read *pruneRecordRow, attrs []any) (PrunedRecord, error) {
	row, err := readPruneRecord(ctx, session, record)
	if err != nil {
		return PrunedRecord{}, err
	}
	if row == nil {
		logger.Info("pending drops: the quarantine log record to prune went away before its delete", attrs...)
		return PrunedRecord{Record: record, Outcome: PruneAlreadyGone}, nil
	}
	reason := fmt.Errorf("the record of %s.%s read %s and recorded, and changed before the prune deleted it: %w",
		Database, read.table, read.status, ErrRecordChanged)
	logger.Warn("pending drops: kept a quarantine log record a prune named, because it changed before its delete",
		append(attrs, "read_status", read.status, "status", row.status)...)
	return PrunedRecord{Record: record, Outcome: PruneKept, Reason: reason}, nil
}

// readPruneRecord reads the log's record of the copy, or nil when it has
// none.
func readPruneRecord(ctx context.Context, q rowQuerier, record PruneRecord) (*pruneRecordRow, error) {
	var (
		row    pruneRecordRow
		dropID sql.NullString
		marked int
	)
	err := q.QueryRowContext(ctx,
		"SELECT quarantine_table, "+dropIdentifierColumn+", "+statusColumn+", `"+recordedColumn+"` FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?",
		record.Table).Scan(&row.table, &dropID, &row.status, &marked)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the %s.%s record of %s: %w", Database, LogTable, record.Table, err)
	}
	row.dropID = dropID.String
	row.recorded = marked == 1
	return &row, nil
}

// recordNotPrunable returns why a record may not be deleted whatever its
// copy's state: it names another drop, no control plane recorded it, or it is
// a fence or a restore's mark. It returns nil for a record a restore or drop
// finished with, or one whose copy decides.
func recordNotPrunable(record PruneRecord, row *pruneRecordRow) error {
	switch {
	case row.dropID != record.DropID:
		return fmt.Errorf("the log records %s.%s for drop %q, the request names drop %q: %w", Database, record.Table, row.dropID, record.DropID, ErrRecordChanged)
	case !row.recorded:
		return fmt.Errorf("no control plane recorded %s.%s: %w", Database, record.Table, ErrRecordChanged)
	}
	switch row.status {
	case statusRestored, statusDropped, statusQuarantined, statusDropping:
		return nil
	case statusFenced:
		return fmt.Errorf("the record of %s.%s is a fence, which is never pruned: %w", Database, record.Table, ErrRecordChanged)
	default:
		return fmt.Errorf("the log records %s.%s %s: %w", Database, record.Table, row.status, ErrRecordChanged)
	}
}
