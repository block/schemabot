package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/utils"
)

// restoreLockWait is how long a restore waits for another pending drops
// operation on the same server to finish before refusing. Each is a few
// metadata statements, so waiting longer means the holder is stuck rather than
// busy. Tests shorten it.
var restoreLockWait = 10 * time.Second

// Restore refusals. Each is a state of the target that makes a rename unsafe
// or impossible, found before any rename, so nothing was changed when one is
// returned.
var (
	// ErrCopyNotFound means the server holds no copy of the drop in the
	// schemas the caller may restore into: it expired and was dropped, it was
	// restored already, or the drop never reached this server.
	ErrCopyNotFound = errors.New("no copy of the drop is in the pending drops database")
	// ErrCopyChanged means a copy the caller checked is no longer a copy of
	// the drop, or the drop has a copy the caller did not check.
	ErrCopyChanged = errors.New("the copies of the drop changed since they were checked")
	// ErrDuplicateCopies means one schema holds two copies of the drop, so
	// which one to restore is not known.
	ErrDuplicateCopies = errors.New("the schema holds more than one copy of the drop")
	// ErrSourceSchemaMissing means the schema a copy came from is gone.
	ErrSourceSchemaMissing = errors.New("the source schema does not exist")
	// ErrSourceTableExists means the source schema already holds a name the
	// copy needs to move back, its own or one that moves with it, so the move
	// would fail and the object holding the name must be dealt with first.
	ErrSourceTableExists = errors.New("the source schema already holds a name the restored table needs")
	// ErrCleanupRunning means another pending drops operation held the
	// server lock for the whole wait.
	ErrCleanupRunning = errors.New("another pending drops operation holds the server lock")
)

// RefusedError is a restore refusal and the copy it is about, when it is
// about one.
type RefusedError struct {
	// Copy is the copy the refusal is about. It is zero for a refusal about
	// the drop as a whole, such as ErrCopyNotFound or ErrCleanupRunning.
	Copy Copy
	// Reason is one of the refusals above.
	Reason error
}

func (e *RefusedError) Error() string {
	if e.Copy.Table == "" {
		return e.Reason.Error()
	}
	// A PostgreSQL copy is in a quarantine schema of its own, and a MySQL
	// copy in the pending drops database.
	schema := e.Copy.Schema
	if schema == "" {
		schema = Database
	}
	return fmt.Sprintf("%s.%s, copy of %s.%s: %s", schema, e.Copy.Table, e.Copy.SourceSchema, e.Copy.SourceTable, e.Reason)
}

func (e *RefusedError) Unwrap() error { return e.Reason }

// RestoreRequest names the drop to restore and where on the server it may
// be restored.
type RestoreRequest struct {
	// Database and Environment are the SchemaBot database and environment
	// the restore is for, which its logs name.
	Database    string
	Environment string
	// DropID names the drop.
	DropID string
	// Schemas are the source schemas the caller may restore into. A copy of
	// the drop from any other schema is left where it is. Empty means any.
	Schemas []string
	// CheckOnly checks every copy the restore would rename and renames none.
	CheckOnly bool
	// Tables are the copies a check returned, which the restore renames. A
	// restore refuses, changing nothing, unless they are exactly the copies
	// of the drop in Schemas, so it renames only what was checked. Ignored
	// when CheckOnly.
	Tables []string
	// QuarantineSchemas are the quarantine schemas of the PostgreSQL copies a
	// check returned, which name each copy as Tables names a MySQL one: a
	// PostgreSQL copy keeps its source table's name, so its table alone does
	// not tell two copies apart. RestorePostgres reads these, not Tables.
	QuarantineSchemas []string
}

// RestoreResult reports the copies a restore checked or renamed.
type RestoreResult struct {
	// Copies are the copies of the drop in the request's schemas, as they
	// were before any rename. A check lists the copies a restore would
	// rename. A restore lists the ones it renamed: all of them, unless
	// Incomplete.
	Copies []Copy
	// Incomplete is true when a rename failed after the checks passed. The
	// copies already renamed stay restored, since renaming back is the safe
	// direction, and the rest stay in pending drops for a retry.
	Incomplete bool
	// Failed is the copy whose rename failed, when Incomplete.
	Failed Copy
	// LogRecordsKept names the restored copies whose quarantine log records
	// could not be marked restored. Those tables are restored, their records
	// still say restoring, which a later restore reads as restored.
	LogRecordsKept []string
	// AlreadyRestored are the copies of the drop in the request's schemas
	// that an earlier restore renamed back: the copy is gone and its record
	// says so. A retry after a lost response or a crash between a rename and
	// its mark reports them here, so it can tell them from copies a drop
	// removed, which leave ErrCopyNotFound.
	AlreadyRestored []Copy
}

// Restore renames the copies of a drop in the request's schemas back to the
// tables the quarantine log records they came from. It marks each record
// restoring before the rename and restored after, so a record whose copy is
// gone says whether a restore moved it. It holds the server's cleanup lock
// throughout, the one every drop on the server takes, so no drop can remove a
// copy between the checks and the renames. It checks every copy
// before it renames any, and refuses, changing nothing, when the server holds
// no copy and no record of a restore, a schema holds two, the copies are not
// the ones the caller checked, a source schema is gone, or a table already
// holds a source name.
//
// It does not know about applies. A caller must make sure no apply on the
// database can run while it restores, because a DROP phase that resumes
// afterwards would drop the restored table again.
func Restore(ctx context.Context, db *sql.DB, logger *slog.Logger, req RestoreRequest) (*RestoreResult, error) {
	if req.DropID == "" {
		return nil, errors.New("restore pending drop: drop identifier is required")
	}
	q, release, err := lockMySQLQuarantine(ctx, db, logger, restoreLockWait, "restore "+req.DropID, "", restoreRequestAttrs(req)...)
	if err != nil {
		return nil, err
	}
	defer release()

	if !req.CheckOnly {
		if err := upgradeLogToMark(ctx, db, logger, req); err != nil {
			return nil, err
		}
	}
	copies, landed, err := checkRestorable(ctx, logger, req, q)
	if err != nil {
		return nil, err
	}
	if req.CheckOnly {
		return &RestoreResult{Copies: copies, AlreadyRestored: landed.copies}, nil
	}

	result := &RestoreResult{AlreadyRestored: landed.copies}
	for _, table := range landed.unmarked {
		// The rename landed and the mark after it did not, so it is made now.
		// A failure leaves the record saying restoring, which reads the same.
		if err := markRestoreState(ctx, db, logger, table, statusRestored); err != nil {
			logger.Warn("pending drops: could not mark a quarantine log record restored after its rename landed; a later restore reads it the same",
				"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "quarantine_table", table, "error", err)
		}
	}
	for _, copied := range copies {
		if err := markRestoreState(ctx, db, logger, copied.Table, statusRestoring); err != nil {
			result.Incomplete = true
			result.Failed = copied
			return result, fmt.Errorf("mark the record of %s.%s restoring: %w", Database, copied.Table, err)
		}
		// RENAME TABLE refuses on its own when the destination exists, so a
		// table created after the check fails the rename instead of being
		// replaced.
		if err := dbconn.ExecKillOnCancel(ctx, db, logger, "RENAME TABLE %n.%n TO %n.%n",
			Database, copied.Table, copied.SourceSchema, copied.SourceTable); err != nil {
			result.Incomplete = true
			result.Failed = copied
			return result, fmt.Errorf("rename %s.%s back to %s.%s: %w", Database, copied.Table, copied.SourceSchema, copied.SourceTable, err)
		}
		logger.Info("pending drops: restored a quarantined table",
			"database", req.Database,
			"environment", req.Environment,
			"drop_id", req.DropID,
			"quarantine_table", copied.Table,
			"source_schema", copied.SourceSchema,
			"source_table", copied.SourceTable,
			"apply_id", copied.ApplyIdentifier,
		)
		result.Copies = append(result.Copies, copied)
		if err := markRestoreState(ctx, db, logger, copied.Table, statusRestored); err != nil {
			logger.Warn("pending drops: restored a table but could not mark its quarantine log record restored; it still says restoring, which a later restore reads the same",
				"database", req.Database,
				"environment", req.Environment,
				"drop_id", req.DropID,
				"quarantine_table", copied.Table,
				"error", err,
			)
			result.LogRecordsKept = append(result.LogRecordsKept, copied.Table)
		}
	}
	return result, nil
}

// checkRestorable reads the drop's copies on q, whose session holds the
// cleanup lock, and returns the ones in the request's schemas when every
// precondition of moving each back holds, with the copies an earlier restore
// already moved back. Both engines check through it, so they refuse the same
// restores for the same reasons.
func checkRestorable(ctx context.Context, logger *slog.Logger, req RestoreRequest, q lockedQuarantine) ([]Copy, landedRestores, error) {
	all, err := q.list(ctx)
	if err != nil {
		return nil, landedRestores{}, fmt.Errorf("list the copies of %s: %w", req.DropID, err)
	}
	var copies []Copy
	for _, copied := range all {
		if copied.DropID != req.DropID {
			continue
		}
		if !restoreCovers(req, copied.SourceSchema) {
			logger.Info("pending drops: leaving a copy of the drop from a schema this restore does not cover",
				append(restoreAttrs(req, copied), "schemas", req.Schemas)...)
			continue
		}
		copies = append(copies, copied)
	}
	landed, err := restoredCopies(ctx, logger, req, q)
	if err != nil {
		return nil, landedRestores{}, err
	}
	if len(copies) == 0 && len(landed.copies) == 0 {
		return nil, landedRestores{}, fmt.Errorf("restore %s: %w", req.DropID, &RefusedError{Reason: ErrCopyNotFound})
	}
	slices.SortFunc(copies, func(a, b Copy) int { return strings.Compare(q.checkedName(a), q.checkedName(b)) })

	if duplicate, found := secondCopyInASchema(copies); found {
		return nil, landedRestores{}, fmt.Errorf("restore %s: %w", req.DropID, &RefusedError{Copy: duplicate, Reason: ErrDuplicateCopies})
	}
	if !req.CheckOnly {
		if err := checkSameCopies(req, q, copies, landed.copies); err != nil {
			return nil, landedRestores{}, err
		}
	}

	for _, copied := range copies {
		found, err := q.schemaPresent(ctx, copied.SourceSchema)
		if err != nil {
			return nil, landedRestores{}, err
		}
		if !found {
			return nil, landedRestores{}, fmt.Errorf("restore %s: %w", req.DropID, &RefusedError{Copy: copied, Reason: ErrSourceSchemaMissing})
		}
		taken, err := q.nameTaken(ctx, copied)
		if err != nil {
			return nil, landedRestores{}, err
		}
		if taken != "" {
			return nil, landedRestores{}, fmt.Errorf("restore %s: %w", req.DropID,
				&RefusedError{Copy: copied, Reason: fmt.Errorf("%w: %s", ErrSourceTableExists, taken)})
		}
	}
	return copies, landed, nil
}

// restoreRequestAttrs are the log attributes that name a restore.
func restoreRequestAttrs(req RestoreRequest) []any {
	return []any{"database", req.Database, "environment", req.Environment, "drop_id", req.DropID}
}

// restoreAttrs are the log attributes that name the restore and one copy.
func restoreAttrs(req RestoreRequest, copied Copy) []any {
	return append(append(restoreRequestAttrs(req), "source_schema", copied.SourceSchema), copyAttrs(copied)...)
}

// restoreCovers reports whether the restore may write into schema.
func restoreCovers(req RestoreRequest, schema string) bool {
	return len(req.Schemas) == 0 || slices.Contains(req.Schemas, schema)
}

// secondCopyInASchema returns a copy from a schema another copy of the drop
// also came from, whatever order the copies are in, so a stale copy an
// earlier attempt of the apply left is never the one restored.
func secondCopyInASchema(copies []Copy) (Copy, bool) {
	seen := make(map[string]bool, len(copies))
	for _, copied := range copies {
		if seen[copied.SourceSchema] {
			return copied, true
		}
		seen[copied.SourceSchema] = true
	}
	return Copy{}, false
}

// landedRestores are the copies of a drop an earlier restore renamed back.
type landedRestores struct {
	copies []Copy
	// unmarked are the quarantine tables of the ones whose records still say
	// restoring: the rename landed and the mark after it did not.
	unmarked []string
}

// restoreRecord is a log record of the drop that a restore marked, with the
// status it was marked.
type restoreRecord struct {
	copied Copy
	state  string
}

// restoredCopies returns the copies of the drop whose move back landed: a
// record marked restored, or one still marked restoring whose copy is gone
// and whose source table is back. A record whose copy is still quarantined
// is a move that did not land, and the copy is listed for the restore to
// move back.
func restoredCopies(ctx context.Context, logger *slog.Logger, req RestoreRequest, q lockedQuarantine) (landedRestores, error) {
	records, err := q.restoreRecords(ctx, logger, req)
	if err != nil {
		return landedRestores{}, err
	}
	var landed landedRestores
	for _, record := range records {
		attrs := append(restoreAttrs(req, record.copied), "status", record.state)
		if !restoreCovers(req, record.copied.SourceSchema) {
			logger.Debug("pending drops: leaving a restored record from a schema this restore does not cover", attrs...)
			continue
		}
		copyThere, err := q.copyPresent(ctx, record.copied)
		if err != nil {
			return landedRestores{}, err
		}
		if copyThere {
			logger.Info("pending drops: a record says the copy was moved back but it is still quarantined, so the move did not land", attrs...)
			continue
		}
		if record.state == statusRestored {
			landed.copies = append(landed.copies, record.copied)
			continue
		}
		sourceBack, err := q.sourcePresent(ctx, record.copied.SourceSchema, record.copied.SourceTable)
		if err != nil {
			return landedRestores{}, err
		}
		if !sourceBack {
			logger.Warn("pending drops: a record says restoring, but its copy is gone and its source table is not back, so the copy was lost outside a restore", attrs...)
			continue
		}
		landed.copies = append(landed.copies, record.copied)
		landed.unmarked = append(landed.unmarked, record.copied.Table)
	}
	return landed, nil
}

// readRestoreRecords reads the records of the drop a restore marked restoring
// or restored. A log from before statuses has none.
func readRestoreRecords(ctx context.Context, s logReader, logger *slog.Logger, req RestoreRequest) ([]restoreRecord, error) {
	hasStatus, err := logHasColumn(ctx, s, statusColumn)
	if err != nil {
		return nil, err
	}
	if !hasStatus {
		logger.Debug("pending drops: the quarantine log has no statuses, so no restore has marked a record",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID)
		return nil, nil
	}
	rows, err := s.QueryContext(ctx,
		"SELECT quarantine_table, source_schema, source_table, apply_identifier, quarantined_at, "+statusColumn+
			" FROM `"+Database+"`.`"+LogTable+"` WHERE "+dropIdentifierColumn+" = ? AND "+statusColumn+" IN (?, ?) ORDER BY quarantine_table",
		req.DropID, statusRestoring, statusRestored)
	if err != nil {
		return nil, fmt.Errorf("read the restored records of %s: %w", req.DropID, err)
	}
	defer utils.CloseAndLog(rows)
	var records []restoreRecord
	for rows.Next() {
		var record restoreRecord
		if err := rows.Scan(&record.copied.Table, &record.copied.SourceSchema, &record.copied.SourceTable,
			&record.copied.ApplyIdentifier, &record.copied.QuarantinedAt, &record.state); err != nil {
			return nil, fmt.Errorf("scan a restored record of %s: %w", req.DropID, err)
		}
		record.copied.DropID = req.DropID
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the restored records of %s: %w", req.DropID, err)
	}
	return records, nil
}

// upgradeLogToMark adds the columns a restore marks to a quarantine log
// created before they existed, so the restore can mark each record it renames
// back. A server with no log has no record to mark.
func upgradeLogToMark(ctx context.Context, db *sql.DB, logger *slog.Logger, req RestoreRequest) error {
	hasLog, err := serverHasTable(ctx, db, Database, LogTable)
	if err != nil {
		return err
	}
	if !hasLog {
		logger.Info("pending drops: the server has no quarantine log, so the restore has no record to mark",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID)
		return nil
	}
	if err := upgradeLog(ctx, poolSession{db: db, logger: logger}, logger); err != nil {
		return fmt.Errorf("upgrade the quarantine log to restore %s: %w", req.DropID, err)
	}
	return nil
}

// markRestoreState sets the status of the record of the copy named
// table.
func markRestoreState(ctx context.Context, db *sql.DB, logger *slog.Logger, table, state string) error {
	if err := dbconn.ExecKillOnCancel(ctx, db, logger,
		"UPDATE %n.%n SET "+statusColumn+" = %? WHERE quarantine_table = %?",
		Database, LogTable, state, table); err != nil {
		return fmt.Errorf("mark the %s.%s record of %s %s: %w", Database, LogTable, table, state, err)
	}
	return nil
}

// serverHasTable reports whether schema.table exists on the server. It reads
// the table itself rather than information_schema, which hides a table the
// account cannot access: only the server saying the table or its database
// does not exist reads as absent, and any other error, a denied read among
// them, is returned.
func serverHasTable(ctx context.Context, q rowQuerier, schema, table string) (bool, error) {
	var probe int
	err := q.QueryRowContext(ctx, "SELECT 1 FROM "+quoteIdentifier(schema)+"."+quoteIdentifier(table)+" LIMIT 0").Scan(&probe)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return true, nil
	case isMissingTable(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("look up %s.%s: %w", schema, table, err)
	}
	return true, nil
}

// checkSameCopies refuses a restore whose checked copies are not the drop's
// copies now, so it never moves a copy no check saw. Every copy still
// quarantined must have been checked, and every checked copy must still be
// quarantined or already restored, which a retry of a restore that moved
// some of them finds. Names compare as the server compares them.
func checkSameCopies(req RestoreRequest, q lockedQuarantine, copies, landed []Copy) error {
	checked := q.checkedNames(req)
	slices.Sort(checked)
	known := make([]string, 0, len(copies)+len(landed))
	for _, copied := range copies {
		if !slices.Contains(checked, q.checkedName(copied)) {
			return fmt.Errorf("restore %s: checked %v: %w", req.DropID, checked, &RefusedError{Copy: copied, Reason: ErrCopyChanged})
		}
		known = append(known, q.checkedName(copied))
	}
	for _, copied := range landed {
		known = append(known, q.checkedName(copied))
	}
	for _, name := range checked {
		if !slices.Contains(known, name) {
			slices.Sort(known)
			return fmt.Errorf("restore %s: checked %v, the drop's copies are now %v: %w", req.DropID, checked, known, &RefusedError{Reason: ErrCopyChanged})
		}
	}
	return nil
}

// ServerIdentity returns the identity of the server db reaches, the same
// through every DSN that reaches it, so a caller that reaches one server
// through two targets can tell.
func ServerIdentity(ctx context.Context, db *sql.DB) (string, error) {
	var identity string
	if err := db.QueryRowContext(ctx, "SELECT @@server_uuid").Scan(&identity); err != nil {
		return "", fmt.Errorf("read the server identity: %w", err)
	}
	return identity, nil
}
