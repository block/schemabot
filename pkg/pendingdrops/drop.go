package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/block/spirit/pkg/dbconn/sqlescape"

	"github.com/block/schemabot/pkg/namedlock"
)

// The statuses an expiry moves a record through, after statusQuarantined.
const (
	// statusDropping is set before the DROP TABLE. A record that still says
	// dropping when its copy is gone is a drop that landed before its mark.
	statusDropping = "dropping"
	// statusDropped is set after the DROP TABLE.
	statusDropped = "dropped"
)

// Drop refusals. Each is a state of the copy or of the deployment that makes
// dropping it unsafe, found before the DROP TABLE, so nothing was changed
// when one is returned. ErrCopyNotFound and ErrCleanupRunning are shared with
// Restore.
var (
	// ErrRecordChanged means the quarantine log does not record the copy as
	// the caller expects: no record, another drop, another source schema, a
	// record no control plane marked recorded, or one a restore has marked.
	ErrRecordChanged = errors.New("the quarantine log no longer records the copy as expected")
	// ErrCopyAgeUnknown means the copy's name carries no quarantine time, so
	// its age cannot be told and it is never dropped automatically.
	ErrCopyAgeUnknown = errors.New("the copy's name carries no quarantine time")
	// ErrCopyNotExpired means the copy is younger than the retention, by the
	// server's clock.
	ErrCopyNotExpired = errors.New("the copy has not passed its retention")
	// ErrCleanupOff means the deployment drops no expired copy.
	ErrCleanupOff = errors.New("pending drops cleanup is off for this deployment")
	// ErrCleanupDryRun means the deployment logs expired copies and keeps
	// them.
	ErrCleanupDryRun = errors.New("pending drops cleanup is a dry run for this deployment")
	// ErrServerChanged means the target reached a server other than the one
	// the caller expects to hold the copy or the move.
	ErrServerChanged = errors.New("the target reached a server other than the expected one")
	// ErrCopyRestored means the copy is gone because a restore renamed it
	// back to its source, as the quarantine log records.
	ErrCopyRestored = errors.New("a restore renamed the copy back to its source")
)

// CleanupMode is what a deployment does with a copy once its retention
// expires.
type CleanupMode int

const (
	// CleanupUnreported is a deployment that does not say, which drops
	// nothing.
	CleanupUnreported CleanupMode = iota
	// CleanupDrops drops expired copies.
	CleanupDrops
	// CleanupDryRun logs expired copies and keeps them.
	CleanupDryRun
	// CleanupOff drops nothing.
	CleanupOff
)

// DropRequest names the expired copy to drop and the policy that governs it.
type DropRequest struct {
	// Database and Environment are the SchemaBot database and environment
	// the drop is for, which its logs name.
	Database    string
	Environment string
	// SourceSchema is the schema the copy came from, as the move reported it.
	SourceSchema string
	// Table is the copy's name in the pending drops database. A PostgreSQL
	// copy keeps its source table's name in a quarantine schema of its own,
	// which QuarantineSchema names, and the schema is what tells the copies
	// of one table apart.
	Table            string
	QuarantineSchema string
	// DropID names the drop the caller expects the copy to belong to.
	DropID string
	// Retention is how long the deployment keeps a copy.
	Retention time.Duration
	// Cleanup is what the deployment does with an expired copy. Only
	// CleanupDrops drops one.
	Cleanup CleanupMode
	// ExpectedServerIdentity, when set, is the server identity the caller
	// expects the copy's server to have. The drop refuses on any other
	// server, checked on the connection that holds the cleanup lock.
	ExpectedServerIdentity string
}

// copyName names the copy the request is about, the way the logs and
// refusals name it.
func (r DropRequest) copyName() string {
	if r.QuarantineSchema != "" {
		return r.QuarantineSchema + "." + r.Table
	}
	return Database + "." + r.Table
}

// DropResult reports what a drop did.
type DropResult struct {
	// Copy is the copy, as the quarantine log records it.
	Copy Copy
	// AlreadyDropped is true when an earlier drop removed the copy and its
	// record says so, as a retry after a lost response or a crash finds.
	AlreadyDropped bool
	// LogRecordKept is true when the copy was dropped and its record could
	// not be marked dropped. It still says dropping, which a later drop reads
	// the same.
	LogRecordKept bool
}

// dropRecord is the quarantine log's record of the copy a drop names.
type dropRecord struct {
	copied   Copy
	status   string
	recorded bool
}

// Drop drops one expired copy from the pending drops database. It marks the
// copy's record dropping before the DROP TABLE and dropped after, so a record
// whose copy is gone says whether a drop removed it. It holds the server's
// server lock throughout, the one every move, restore and settle on the
// server takes, so no restore can rename the copy back between the checks and the
// drop. It refuses, changing nothing, when the deployment's cleanup is not
// drops, the quarantine holds no such copy, the log does not record it as
// the caller's recorded copy of the drop, its name carries no quarantine time,
// or it is younger than the retention by the server's clock. It also refuses
// when the caller expects another server than the one the lock is held on.
func Drop(ctx context.Context, db *sql.DB, logger *slog.Logger, req DropRequest) (*DropResult, error) {
	if err := validateDropRequest(req); err != nil {
		return nil, err
	}
	// Cleanup is checked before retention, so a deployment that drops
	// nothing is refused as such even when it reports no retention.
	if err := checkCleanupDrops(req); err != nil {
		return nil, err
	}
	if err := validateDropRetention(req); err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire connection to drop %s.%s: %w", Database, req.Table, err)
	}
	defer closeLockConn(logger, conn)

	locker := namedlock.MySQL{}
	lockName := serverLockName
	acquired, err := locker.Acquire(ctx, conn, lockName, restoreLockWait)
	if err != nil {
		return nil, fmt.Errorf("acquire pending drops cleanup lock %s to drop %s.%s: %w", lockName, Database, req.Table, err)
	}
	if !acquired {
		return nil, fmt.Errorf("drop %s.%s after waiting %s for the cleanup lock %s: %w", Database, req.Table, restoreLockWait, lockName, &RefusedError{Reason: ErrCleanupRunning})
	}
	defer releaseDropLock(ctx, logger, conn, locker, lockName, req)
	if err := checkServer(ctx, conn, req.ExpectedServerIdentity, fmt.Sprintf("drop %s.%s", Database, req.Table)); err != nil {
		return nil, err
	}
	session, err := newLockedSession(ctx, db, conn, logger)
	if err != nil {
		return nil, fmt.Errorf("drop %s.%s: %w", Database, req.Table, err)
	}

	record, err := readDropRecord(ctx, session, logger, req)
	if err != nil {
		return nil, err
	}
	present, err := serverHasTable(ctx, session, Database, req.Table)
	if err != nil {
		return nil, err
	}
	if !present {
		return copyGone(ctx, logger, req, record, func(ctx context.Context) error {
			return markDropState(ctx, session, req, statusDropped)
		})
	}
	quarantinedAt, aged := ParseTimestamp(req.Table)
	if err := checkDroppable(ctx, req, record, quarantinedAt, aged, func(ctx context.Context) (time.Time, error) {
		return serverClock(ctx, session)
	}); err != nil {
		return nil, err
	}

	result := &DropResult{Copy: record.copied}
	if err := markDropState(ctx, session, req, statusDropping); err != nil {
		return nil, fmt.Errorf("mark the record of %s.%s dropping: %w", Database, req.Table, err)
	}
	// A plain DROP TABLE, not IF EXISTS: the copy was found under the lock,
	// so a copy gone by now is an error to surface, not a drop to report.
	if err := session.exec(ctx, "DROP TABLE %n.%n", Database, req.Table); err != nil {
		return nil, fmt.Errorf("drop %s.%s: %w", Database, req.Table, err)
	}
	logger.Info("pending drops: dropped an expired quarantined table",
		"database", req.Database,
		"environment", req.Environment,
		"drop_id", req.DropID,
		"quarantine_table", req.Table,
		"source_schema", record.copied.SourceSchema,
		"source_table", record.copied.SourceTable,
		"apply_id", record.copied.ApplyIdentifier,
		"retention", req.Retention,
	)
	if err := markDropState(ctx, session, req, statusDropped); err != nil {
		logger.Warn("pending drops: dropped a table but could not mark its quarantine log record dropped; it still says dropping, which a later drop reads the same",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_table", req.Table, "error", err)
		result.LogRecordKept = true
	}
	return result, nil
}

// validateDropRequest rejects a request that does not name one copy.
func validateDropRequest(req DropRequest) error {
	switch {
	case req.Table == "":
		return errors.New("drop pending drop: quarantine table is required")
	case req.DropID == "":
		return fmt.Errorf("drop pending drop %s.%s: drop identifier is required", Database, req.Table)
	case req.SourceSchema == "":
		return fmt.Errorf("drop pending drop %s.%s: source schema is required", Database, req.Table)
	}
	return nil
}

// validateDropRetention rejects a request that carries no retention to tell
// the copy's age against.
func validateDropRetention(req DropRequest) error {
	if req.Retention <= 0 {
		return fmt.Errorf("drop pending drop %s: a positive retention is required, got %s", req.copyName(), req.Retention)
	}
	return nil
}

// checkServer refuses an operation whose caller expects another server than
// the one conn reached. It runs under the cleanup lock, before anything is
// read or changed, and expected names no server when it is empty.
func checkServer(ctx context.Context, conn rowQuerier, expected, operation string) error {
	if expected == "" {
		return nil
	}
	var identity string
	if err := conn.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&identity); err != nil {
		return fmt.Errorf("read the server identity to %s: %w", operation, err)
	}
	if identity != expected {
		return fmt.Errorf("%s: expected server %s, reached %s: %w", operation, expected, identity, &RefusedError{Reason: ErrServerChanged})
	}
	return nil
}

// checkCleanupDrops refuses a drop the deployment's cleanup does not allow.
// An unreported cleanup drops nothing, so it is refused as off.
func checkCleanupDrops(req DropRequest) error {
	switch req.Cleanup {
	case CleanupDrops:
		return nil
	case CleanupDryRun:
		return fmt.Errorf("drop %s: %w", req.copyName(), &RefusedError{Reason: ErrCleanupDryRun})
	case CleanupOff:
		return fmt.Errorf("drop %s: %w", req.copyName(), &RefusedError{Reason: ErrCleanupOff})
	default:
		return fmt.Errorf("drop %s: the deployment reports no cleanup: %w", req.copyName(), &RefusedError{Reason: ErrCleanupOff})
	}
}

// readDropRecord reads the quarantine log's record of the copy. It returns
// nil when the server has no log, the log has no record of the copy, or the
// log predates the columns that say whether a control plane recorded a copy.
// It reads the log as it is and adds no column: a drop changes only the
// record of the copy it names.
func readDropRecord(ctx context.Context, q rowQuerier, logger *slog.Logger, req DropRequest) (*dropRecord, error) {
	hasLog, err := serverHasTable(ctx, q, Database, LogTable)
	if err != nil {
		return nil, err
	}
	if !hasLog {
		logger.Info("pending drops: the server has no quarantine log, so it records no copy to drop",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_table", req.Table)
		return nil, nil
	}
	missing, err := missingOwnershipColumn(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("check the quarantine log's columns to drop %s.%s: %w", Database, req.Table, err)
	}
	if missing != "" {
		logger.Info("pending drops: the quarantine log predates recorded copies, so it records no copy a control plane could have recorded",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_table", req.Table, "missing_column", missing)
		return nil, nil
	}
	var (
		record dropRecord
		dropID sql.NullString
		marked int
	)
	err = q.QueryRowContext(ctx,
		"SELECT quarantine_table, source_schema, source_table, apply_identifier, "+
			dropIdentifierColumn+", "+statusColumn+", `"+recordedColumn+"` FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?",
		req.Table).Scan(&record.copied.Table, &record.copied.SourceSchema, &record.copied.SourceTable, &record.copied.ApplyIdentifier,
		&dropID, &record.status, &marked)
	if errors.Is(err, sql.ErrNoRows) {
		logger.Info("pending drops: the quarantine log has no record of the copy to drop",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_table", req.Table)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the %s.%s record of %s: %w", Database, LogTable, req.Table, err)
	}
	if quarantinedAt, ok := ParseTimestamp(record.copied.Table); ok {
		record.copied.QuarantinedAt = quarantinedAt
	}
	record.copied.DropID = dropID.String
	record.recorded = marked == 1
	return &record, nil
}

// copyGone answers a drop whose copy is no longer in the pending drops
// database: a retry of a drop that landed when the record says so, a refusal
// that names the restore when one renamed the copy back, and a refusal
// otherwise. markDropped marks the record of a drop that landed before its
// mark.
func copyGone(ctx context.Context, logger *slog.Logger, req DropRequest, record *dropRecord, markDropped func(context.Context) error) (*DropResult, error) {
	if restoreLanded(req, record) {
		return nil, fmt.Errorf("drop %s: %w", req.copyName(), &RefusedError{Reason: ErrCopyRestored})
	}
	if !dropLanded(req, record) {
		return nil, fmt.Errorf("drop %s: %w", req.copyName(), &RefusedError{Reason: ErrCopyNotFound})
	}
	attrs := []any{"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_table", req.Table}
	if req.QuarantineSchema != "" {
		attrs = append(attrs, "quarantine_schema", req.QuarantineSchema)
	}
	result := &DropResult{Copy: record.copied, AlreadyDropped: true}
	if record.status == statusDropping {
		// The drop landed and the mark after it did not, so it is made now.
		if err := markDropped(ctx); err != nil {
			logger.Warn("pending drops: could not mark a quarantine log record dropped after its drop landed; a later drop reads it the same",
				append(attrs, "error", err)...)
			result.LogRecordKept = true
		}
	}
	logger.Info("pending drops: an earlier drop already removed the copy", attrs...)
	return result, nil
}

// dropLanded reports whether the record of a copy that is gone says a drop
// of the caller's copy removed it.
func dropLanded(req DropRequest, record *dropRecord) bool {
	if record == nil || !recordMatches(req, record) {
		return false
	}
	return record.status == statusDropping || record.status == statusDropped
}

// restoreLanded reports whether the record says a restore renamed the copy
// back. A record still restoring with its copy gone is one whose rename
// landed and whose mark after it did not.
func restoreLanded(req DropRequest, record *dropRecord) bool {
	if record == nil || !recordMatches(req, record) {
		return false
	}
	return record.status == statusRestoring || record.status == statusRestored
}

// recordMatches reports whether the record names the caller's drop, the
// source schema the move reported and the table the request names.
func recordMatches(req DropRequest, record *dropRecord) bool {
	return record.copied.DropID == req.DropID && record.copied.SourceSchema == req.SourceSchema && recordNamesTable(req, record)
}

// recordNamesTable reports whether the record is of the table the request
// names. A MySQL record is read by its copy's name, so it always is. A
// PostgreSQL record is read by its quarantine schema, and only the table
// that keeps the source's name is its copy: any other table in the schema
// is not one the log recorded.
func recordNamesTable(req DropRequest, record *dropRecord) bool {
	if req.QuarantineSchema == "" {
		return true
	}
	return record.copied.Table == req.Table
}

// checkDroppable refuses a copy that is present but that the log does not
// record as the caller's recorded copy, or that has not expired by the
// server's clock. quarantinedAt is the time the copy's name carries, and aged
// is false for a name that carries none.
func checkDroppable(ctx context.Context, req DropRequest, record *dropRecord, quarantinedAt time.Time, aged bool, clock func(context.Context) (time.Time, error)) error {
	if err := checkRecordForDrop(req, record); err != nil {
		return err
	}
	if !aged {
		return fmt.Errorf("drop %s: %w", req.copyName(), &RefusedError{Copy: record.copied, Reason: ErrCopyAgeUnknown})
	}
	now, err := clock(ctx)
	if err != nil {
		return fmt.Errorf("drop %s: %w", req.copyName(), err)
	}
	expiresAt := quarantinedAt.Add(req.Retention)
	if !expiresAt.Before(now) {
		return fmt.Errorf("drop %s: expires at %s, the server's clock reads %s: %w",
			req.copyName(), expiresAt.Format(time.RFC3339), now.Format(time.RFC3339),
			&RefusedError{Copy: record.copied, Reason: ErrCopyNotExpired})
	}
	return nil
}

// checkRecordForDrop refuses a copy whose record is missing, names another
// drop or source schema, was never marked recorded by a control plane, or is
// in a restore's hands. A record still saying dropping is a drop that never
// ran, which a retry carries out.
func checkRecordForDrop(req DropRequest, record *dropRecord) error {
	if record == nil {
		return fmt.Errorf("drop %s: the quarantine log has no record of it: %w", req.copyName(), &RefusedError{Reason: ErrRecordChanged})
	}
	if !recordNamesTable(req, record) {
		return fmt.Errorf("drop %s: the log records schema %s as the copy of table %s: %w",
			req.copyName(), req.QuarantineSchema, record.copied.Table, &RefusedError{Copy: record.copied, Reason: ErrRecordChanged})
	}
	if !recordMatches(req, record) {
		return fmt.Errorf("drop %s: the log records drop %s from schema %s, the request names drop %s from schema %s: %w",
			req.copyName(), record.copied.DropID, record.copied.SourceSchema, req.DropID, req.SourceSchema,
			&RefusedError{Copy: record.copied, Reason: ErrRecordChanged})
	}
	if !record.recorded {
		return fmt.Errorf("drop %s: no control plane recorded the copy: %w", req.copyName(), &RefusedError{Copy: record.copied, Reason: ErrRecordChanged})
	}
	if record.status != statusQuarantined && record.status != statusDropping {
		return fmt.Errorf("drop %s: the log records it %s: %w", req.copyName(), record.status, &RefusedError{Copy: record.copied, Reason: ErrRecordChanged})
	}
	return nil
}

// markDropState sets the status of the record of the copy the drop names,
// only while the record still names the drop. A write that changes no row
// is a mark only when the record already says state, as a drop resumed after
// a crash finds it. Otherwise the record no longer names the drop and the
// mark fails, so the DROP never runs without its record saying dropping.
func markDropState(ctx context.Context, session *lockedSession, req DropRequest, state string) error {
	result, err := session.execResult(ctx,
		"UPDATE %n.%n SET "+statusColumn+" = %? WHERE quarantine_table = %? AND "+dropIdentifierColumn+" = %?",
		Database, LogTable, state, req.Table, req.DropID)
	if err != nil {
		return fmt.Errorf("mark the %s.%s record of %s %s: %w", Database, LogTable, req.Table, state, err)
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read the result of marking the %s.%s record of %s %s: %w", Database, LogTable, req.Table, state, err)
	}
	if changed > 0 {
		return nil
	}
	query, err := sqlescape.EscapeSQL("SELECT "+statusColumn+" FROM %n.%n WHERE quarantine_table = %? AND "+dropIdentifierColumn+" = %?",
		Database, LogTable, req.Table, req.DropID)
	if err != nil {
		return fmt.Errorf("format the read of the %s.%s record of %s: %w", Database, LogTable, req.Table, err)
	}
	var current string
	err = session.QueryRowContext(ctx, query).Scan(&current)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("mark the %s.%s record of %s %s: the log no longer records drop %s for it: %w",
			Database, LogTable, req.Table, state, req.DropID, &RefusedError{Reason: ErrRecordChanged})
	}
	if err != nil {
		return fmt.Errorf("read the %s.%s record of %s after marking it %s: %w", Database, LogTable, req.Table, state, err)
	}
	if current != state {
		return fmt.Errorf("mark the %s.%s record of %s %s: the record says %s: %w",
			Database, LogTable, req.Table, state, current, &RefusedError{Reason: ErrRecordChanged})
	}
	return nil
}

func releaseDropLock(ctx context.Context, logger *slog.Logger, conn *sql.Conn, locker namedlock.Locker, lockName string, req DropRequest) {
	releaseServerLock(ctx, logger, conn, locker, lockName,
		"operation", "drop", "database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_table", req.Table)
}
