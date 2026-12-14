package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/namedlock"
)

// statusFenced is a record that says the move of its drop ID and source table
// must not run: the apply that owned it settled before the move started, or
// after its intent was written and before its rename ran.
const statusFenced = "fenced"

// SettleMode says what a settle may conclude about a move that has not run.
type SettleMode int

const (
	// SettleResume is the read a driver that takes over a live apply makes.
	// It writes no fence, because the apply's replay still owns the move.
	SettleResume SettleMode = iota + 1
	// SettleFinal is the read an apply makes before it settles, or that
	// settles a move after its apply did. It fences a move that has not run.
	// A fence covers only a move that starts after it and reads the log.
	SettleFinal
)

func (m SettleMode) String() string {
	switch m {
	case SettleResume:
		return "resume"
	case SettleFinal:
		return "final"
	default:
		return fmt.Sprintf("unknown(%d)", int(m))
	}
}

// SettleOutcome is what a settle concluded about a move.
type SettleOutcome int

const (
	// SettleMoved is a move that landed: the copy is in the quarantine, and
	// its record is now marked recorded.
	SettleMoved SettleOutcome = iota + 1
	// SettleNeverMoved is a move whose rename never ran: the source table is
	// where it was, or the move was fenced before it started.
	SettleNeverMoved
	// SettleMissing is a move whose copy and source table are both gone,
	// removed outside SchemaBot.
	SettleMissing
)

func (o SettleOutcome) String() string {
	switch o {
	case SettleMoved:
		return "moved"
	case SettleNeverMoved:
		return "never_moved"
	case SettleMissing:
		return "missing"
	default:
		return fmt.Sprintf("unknown(%d)", int(o))
	}
}

// SettleRequest names one table's move by the drop that made it.
type SettleRequest struct {
	// Database and Environment are the database and environment the settle is
	// authorized against, for its logs.
	Database    string
	Environment string
	// SourceSchema and SourceTable name the table the move took, as the move
	// reported it, and DropID the drop it belonged to.
	SourceSchema string
	SourceTable  string
	DropID       string
	Mode         SettleMode
	// Record marks the record of a move that landed recorded, so every
	// cleaner leaves its copy to the caller. Only a caller whose plane expires
	// recorded copies sets it: a marked copy that nothing expires stays in the
	// quarantine forever.
	Record bool
	// ExpectedServerIdentity, when set, is the server identity the caller
	// expects the move's server to have. The settle is refused with
	// ErrServerChanged, changing nothing, when it reaches another server.
	ExpectedServerIdentity string
}

// SettleResult is what a settle concluded.
type SettleResult struct {
	Outcome SettleOutcome
	// Copy is the copy a landed move made, as the quarantine log records it.
	// It is zero for any other outcome.
	Copy Copy
	// Fenced reports that this settle wrote or marked the fence. A fence
	// covers only a move that starts after it and checks the log: a rename
	// the server already had queued, or one from a move that does not read
	// the fence, can still land.
	Fenced bool
}

// settleRecord is one quarantine log record of the move a settle names.
type settleRecord struct {
	copied Copy
	status string
}

// Settle reads what became of one table's move, under the server's cleanup
// lock, the one every cleaner, restore and drop on the server takes. A move
// that landed has its record marked recorded when the request asks, so every
// cleaner leaves its copy to the control plane that now holds a row for it.
// In final mode, a move
// that has not run is fenced: its records are marked fenced, or one fenced
// record is written when the log has none. A fence covers only a move that
// starts after it and reads the log.
func Settle(ctx context.Context, db *sql.DB, logger *slog.Logger, req SettleRequest) (*SettleResult, error) {
	if err := validateSettleRequest(req); err != nil {
		return nil, err
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire connection to settle the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	defer closeLockConn(logger, conn)

	locker := namedlock.MySQL{}
	acquired, err := locker.Acquire(ctx, conn, serverLockName, restoreLockWait)
	if err != nil {
		return nil, fmt.Errorf("acquire pending drops cleanup lock %s to settle the move of %s.%s: %w", serverLockName, req.SourceSchema, req.SourceTable, err)
	}
	if !acquired {
		return nil, fmt.Errorf("settle the move of %s.%s after waiting %s for the cleanup lock %s: %w",
			req.SourceSchema, req.SourceTable, restoreLockWait, serverLockName, &RefusedError{Reason: ErrCleanupRunning})
	}
	defer releaseSettleLock(ctx, logger, conn, locker, req)
	if err := checkServer(ctx, conn, req.ExpectedServerIdentity, fmt.Sprintf("settle the move of %s.%s", req.SourceSchema, req.SourceTable)); err != nil {
		return nil, err
	}
	session, err := newLockedSession(ctx, db, conn, logger)
	if err != nil {
		return nil, fmt.Errorf("settle the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}

	records, err := readUnactedRecords(ctx, session, logger, req)
	if err != nil {
		return nil, err
	}
	landed, err := landedCopy(ctx, session, req, records)
	if err != nil {
		return nil, err
	}
	if landed != nil {
		return settleLanded(ctx, session, logger, req, *landed)
	}
	if fenced(records) {
		logSettle(logger, req, "pending drops: the move was fenced before it started", SettleNeverMoved)
		return &SettleResult{Outcome: SettleNeverMoved}, nil
	}
	// The source is probed before the log and the copies are read again. A
	// rename the server still has queued holds the source's metadata lock, so
	// the probe waits for it, and once it lands the second read finds its
	// copy. A move records its intent without the cleanup lock, so the log is
	// read again too: an attempt that recorded and renamed while the probe
	// waited has a record the first read did not see. RENAME TABLE is atomic,
	// so a source gone with no copy after the probe is a table removed outside
	// SchemaBot, never a move still landing.
	sourcePresent, err := serverHasTable(ctx, session, req.SourceSchema, req.SourceTable)
	if err != nil {
		return nil, err
	}
	records, err = readUnactedRecords(ctx, session, logger, req)
	if err != nil {
		return nil, err
	}
	landed, err = landedCopy(ctx, session, req, records)
	if err != nil {
		return nil, err
	}
	if landed != nil {
		return settleLanded(ctx, session, logger, req, *landed)
	}
	if !sourcePresent && len(records) > 0 {
		logSettle(logger, req, "pending drops: the move's copy and source table are both gone, removed outside SchemaBot", SettleMissing)
		return &SettleResult{Outcome: SettleMissing}, nil
	}
	if req.Mode == SettleResume {
		logSettle(logger, req, "pending drops: the move's rename has not run; the apply's replay still owns it", SettleNeverMoved)
		return &SettleResult{Outcome: SettleNeverMoved}, nil
	}
	if err := fenceMove(ctx, session, logger, req, records); err != nil {
		return nil, err
	}
	logSettle(logger, req, "pending drops: fenced a move whose rename has not run", SettleNeverMoved)
	return &SettleResult{Outcome: SettleNeverMoved, Fenced: true}, nil
}

// validateSettleRequest rejects a request that does not name one move.
func validateSettleRequest(req SettleRequest) error {
	switch {
	case req.SourceSchema == "":
		return errors.New("settle pending drop: source schema is required")
	case req.SourceTable == "":
		return fmt.Errorf("settle pending drop from %s: source table is required", req.SourceSchema)
	case req.DropID == "":
		return fmt.Errorf("settle pending drop of %s.%s: drop identifier is required", req.SourceSchema, req.SourceTable)
	case req.Mode != SettleResume && req.Mode != SettleFinal:
		return fmt.Errorf("settle pending drop of %s.%s: mode %s is not resume or final", req.SourceSchema, req.SourceTable, req.Mode)
	}
	return nil
}

// readUnactedRecords reads every quarantine log record of the move, and
// refuses the settle, changing nothing, when a restore or drop has acted on a
// copy of it.
func readUnactedRecords(ctx context.Context, session *lockedSession, logger *slog.Logger, req SettleRequest) ([]settleRecord, error) {
	records, err := readSettleRecords(ctx, session, logger, req)
	if err != nil {
		return nil, err
	}
	if record := actedOn(records); record != nil {
		return nil, fmt.Errorf("settle the move of %s.%s: the log records its copy %s %s: %w",
			req.SourceSchema, req.SourceTable, record.copied.Table, record.status, &RefusedError{Copy: record.copied, Reason: ErrRecordChanged})
	}
	return records, nil
}

// readSettleRecords reads every quarantine log record of the move, after
// adding any column a log created before it lacks. Each attempt of an apply
// records its own destination under one drop ID, so a move can have several.
// It returns none when the server has no log.
func readSettleRecords(ctx context.Context, session *lockedSession, logger *slog.Logger, req SettleRequest) ([]settleRecord, error) {
	hasLog, err := serverHasTable(ctx, session, Database, LogTable)
	if err != nil {
		return nil, err
	}
	if !hasLog {
		logger.Info("pending drops: the server has no quarantine log, so the move wrote no intent",
			settleAttrs(req)...)
		return nil, nil
	}
	if err := upgradeLog(ctx, session, logger); err != nil {
		return nil, fmt.Errorf("upgrade the quarantine log to settle the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	rows, err := session.QueryContext(ctx,
		"SELECT quarantine_table, apply_identifier, "+statusColumn+" FROM `"+Database+"`.`"+LogTable+"` "+
			"WHERE "+dropIdentifierColumn+" = ? AND source_schema = ? AND source_table = ? ORDER BY quarantine_table",
		req.DropID, req.SourceSchema, req.SourceTable)
	if err != nil {
		return nil, fmt.Errorf("read the %s.%s records of the move of %s.%s: %w", Database, LogTable, req.SourceSchema, req.SourceTable, err)
	}
	defer utils.CloseAndLog(rows)
	var records []settleRecord
	for rows.Next() {
		record := settleRecord{copied: Copy{DropID: req.DropID, SourceSchema: req.SourceSchema, SourceTable: req.SourceTable}}
		if err := rows.Scan(&record.copied.Table, &record.copied.ApplyIdentifier, &record.status); err != nil {
			return nil, fmt.Errorf("scan a %s.%s record of the move of %s.%s: %w", Database, LogTable, req.SourceSchema, req.SourceTable, err)
		}
		if quarantinedAt, ok := ParseTimestamp(record.copied.Table); ok {
			record.copied.QuarantinedAt = quarantinedAt
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the %s.%s records of the move of %s.%s: %w", Database, LogTable, req.SourceSchema, req.SourceTable, err)
	}
	return records, nil
}

// landedCopy returns the record whose copy is in the quarantine, or nil when
// none is. A schema holds at most one copy of a drop, so two copies refuse
// the settle rather than pick one. A copy whose record a restore or drop has
// since marked is refused too: the move was settled before, and something
// has acted on its copy since.
func landedCopy(ctx context.Context, q rowQuerier, req SettleRequest, records []settleRecord) (*settleRecord, error) {
	var landed []settleRecord
	for _, record := range records {
		present, err := serverHasTable(ctx, q, Database, record.copied.Table)
		if err != nil {
			return nil, err
		}
		if present {
			landed = append(landed, record)
		}
	}
	switch {
	case len(landed) == 0:
		return nil, nil
	case len(landed) > 1:
		names := make([]string, 0, len(landed))
		for _, record := range landed {
			names = append(names, record.copied.Table)
		}
		return nil, fmt.Errorf("settle the move of %s.%s: the quarantine holds %d copies of drop %s (%s): %w",
			req.SourceSchema, req.SourceTable, len(landed), req.DropID, strings.Join(names, ", "), &RefusedError{Reason: ErrRecordChanged})
	}
	record := landed[0]
	if record.status != statusQuarantined {
		return nil, fmt.Errorf("settle the move of %s.%s: the log records its copy %s %s: %w",
			req.SourceSchema, req.SourceTable, record.copied.Table, record.status, &RefusedError{Copy: record.copied, Reason: ErrRecordChanged})
	}
	return &record, nil
}

// settleLanded marks the record of a landed move recorded when the request
// asks, so every cleaner leaves its copy to the control plane.
func settleLanded(ctx context.Context, session *lockedSession, logger *slog.Logger, req SettleRequest, record settleRecord) (*SettleResult, error) {
	if !req.Record {
		logger.Info("pending drops: settled a move that landed; its copy is left to the cleaners, since the caller does not expire recorded copies",
			append(settleAttrs(req), "quarantine_table", record.copied.Table, "apply_id", record.copied.ApplyIdentifier)...)
		return &SettleResult{Outcome: SettleMoved, Copy: record.copied}, nil
	}
	result, err := session.execResult(ctx,
		"UPDATE %n.%n SET `"+recordedColumn+"` = 1 WHERE quarantine_table = %? AND "+dropIdentifierColumn+" = %? AND "+statusColumn+" = %?",
		Database, LogTable, record.copied.Table, req.DropID, statusQuarantined)
	if err != nil {
		return nil, fmt.Errorf("mark the %s.%s record of %s recorded: %w", Database, LogTable, record.copied.Table, err)
	}
	if err := checkRecordedMarkLanded(ctx, session, req, record, result); err != nil {
		return nil, err
	}
	logger.Info("pending drops: settled a move that landed; its copy is recorded",
		append(settleAttrs(req), "quarantine_table", record.copied.Table, "apply_id", record.copied.ApplyIdentifier)...)
	return &SettleResult{Outcome: SettleMoved, Copy: record.copied}, nil
}

// checkRecordedMarkLanded confirms the recorded mark is on the copy's record.
// MySQL counts only the rows a write changes, so a record a settle already
// marked reports none; it is read back, and anything but a quarantined record
// marked recorded refuses the settle.
func checkRecordedMarkLanded(ctx context.Context, session *lockedSession, req SettleRequest, record settleRecord, result sql.Result) error {
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read the rows the recorded mark of %s.%s changed: %w", Database, record.copied.Table, err)
	}
	if affected > 0 {
		return nil
	}
	var marked int
	var status string
	err = session.QueryRowContext(ctx,
		"SELECT `"+recordedColumn+"`, "+statusColumn+" FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ? AND "+dropIdentifierColumn+" = ?",
		record.copied.Table, req.DropID).Scan(&marked, &status)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("settle the move of %s.%s: the log no longer records its copy %s: %w",
			req.SourceSchema, req.SourceTable, record.copied.Table, &RefusedError{Copy: record.copied, Reason: ErrRecordChanged})
	}
	if err != nil {
		return fmt.Errorf("read back the %s.%s record of %s: %w", Database, LogTable, record.copied.Table, err)
	}
	if marked != 1 || status != statusQuarantined {
		return fmt.Errorf("settle the move of %s.%s: the log records its copy %s %s, recorded %d: %w",
			req.SourceSchema, req.SourceTable, record.copied.Table, status, marked, &RefusedError{Copy: record.copied, Reason: ErrRecordChanged})
	}
	return nil
}

// actedOn returns a record a restore or drop has marked, or nil. Such a
// record is a move that landed and was settled before, whose copy something
// has acted on since, so there is no move left to settle. It is checked
// before any landed copy is marked, so a drop with one record acted on never
// has another of its copies recorded.
func actedOn(records []settleRecord) *settleRecord {
	for i, record := range records {
		if record.status != statusQuarantined && record.status != statusFenced {
			return &records[i]
		}
	}
	return nil
}

// fenced reports whether any record of the move is a fence.
func fenced(records []settleRecord) bool {
	for _, record := range records {
		if record.status == statusFenced {
			return true
		}
	}
	return false
}

// fenceMove fences a move that has not run. Each intent the move wrote is
// marked fenced, so a data plane that restarts the move finds it. A move
// with no intent gets a fenced record of its own, named the way a move would
// name its copy, so the next move of the drop ID and source table finds it.
func fenceMove(ctx context.Context, session *lockedSession, logger *slog.Logger, req SettleRequest, records []settleRecord) error {
	if len(records) > 0 {
		// Every record was read quarantined under the lock, so the fence must
		// change each one. Fewer means the log changed under the lock, and
		// the move is not reported fenced.
		result, err := session.execResult(ctx,
			"UPDATE %n.%n SET "+statusColumn+" = %? WHERE "+dropIdentifierColumn+" = %? AND source_schema = %? AND source_table = %? AND "+statusColumn+" = %?",
			Database, LogTable, statusFenced, req.DropID, req.SourceSchema, req.SourceTable, statusQuarantined)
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
	if err := ensureLogTable(ctx, session, logger); err != nil {
		return fmt.Errorf("create the quarantine log to fence the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	now, err := serverClock(ctx, session)
	if err != nil {
		return fmt.Errorf("fence the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	names, err := Destinations([]TableMove{{SchemaName: req.SourceSchema, TableName: req.SourceTable}}, now)
	if err != nil {
		return fmt.Errorf("name the fence of the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	if err := session.exec(ctx,
		"INSERT INTO %n.%n (quarantine_table, source_schema, source_table, apply_identifier, quarantined_at, "+
			dropIdentifierColumn+", "+statusColumn+") VALUES (%?, %?, %?, '', %?, %?, %?)",
		Database, LogTable, names[0].QuarantineTable, req.SourceSchema, req.SourceTable, now, req.DropID, statusFenced); err != nil {
		return fmt.Errorf("write the fence of the move of %s.%s: %w", req.SourceSchema, req.SourceTable, err)
	}
	return nil
}

func settleAttrs(req SettleRequest) []any {
	return []any{
		"database", req.Database,
		"environment", req.Environment,
		"drop_id", req.DropID,
		"source_schema", req.SourceSchema,
		"source_table", req.SourceTable,
		"mode", req.Mode.String(),
	}
}

func logSettle(logger *slog.Logger, req SettleRequest, msg string, outcome SettleOutcome) {
	logger.Info(msg, append(settleAttrs(req), "outcome", outcome.String())...)
}

func releaseSettleLock(ctx context.Context, logger *slog.Logger, conn *sql.Conn, locker namedlock.Locker, req SettleRequest) {
	releaseServerLock(ctx, logger, conn, locker, serverLockName, append(settleAttrs(req), "operation", "settle")...)
}
