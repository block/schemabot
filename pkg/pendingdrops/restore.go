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

	"github.com/block/schemabot/pkg/namedlock"
)

// restoreLockWait is how long a restore waits for a cleanup pass on the same
// database and environment to finish before refusing. A pass is a few
// metadata statements, so waiting longer means the cleaner is stuck rather
// than busy. Tests shorten it.
var restoreLockWait = 10 * time.Second

// Restore refusals. Each is a state of the target that makes a rename unsafe
// or impossible, found before any rename, so nothing was changed when one is
// returned.
var (
	// ErrCopyNotFound means the server holds no copy of the drop in the
	// schemas the caller may restore into: the cleaner dropped it, it was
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
	// ErrSourceTableExists means a table already holds a copy's source name,
	// so the rename would fail and the existing table must be dealt with
	// first.
	ErrSourceTableExists = errors.New("a table with the source name already exists")
	// ErrCleanupRunning means a cleanup pass held the database's cleanup lock
	// for the whole wait.
	ErrCleanupRunning = errors.New("a pending drops cleanup pass is running")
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
	return fmt.Sprintf("%s.%s, copy of %s.%s: %s", Database, e.Copy.Table, e.Copy.SourceSchema, e.Copy.SourceTable, e.Reason)
}

func (e *RefusedError) Unwrap() error { return e.Reason }

// RestoreRequest names the drop to restore and where on the server it may
// be restored.
type RestoreRequest struct {
	// Database and Environment are the SchemaBot database and environment
	// whose cleanup lock the restore takes.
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
	// could not be deleted. Those tables are restored, and the cleaner
	// deletes the records once they are past retention.
	LogRecordsKept []string
}

// Restore renames the copies of a drop in the request's schemas back to the
// tables the quarantine log records they came from, and deletes their records.
// It holds the database's cleanup lock throughout, so a cleanup pass cannot
// drop a copy between the checks and the renames. It checks every copy before
// it renames any, and refuses, changing nothing, when the server holds no
// copy, a schema holds two, the copies are not the ones the caller checked, a
// source schema is gone, or a table already holds a source name.
//
// It does not know about applies. A caller must make sure no apply on the
// database can run while it restores, because a DROP phase that resumes
// afterwards would drop the restored table again.
func Restore(ctx context.Context, db *sql.DB, logger *slog.Logger, req RestoreRequest) (*RestoreResult, error) {
	if req.DropID == "" {
		return nil, errors.New("restore pending drop: drop identifier is required")
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire connection to restore %s: %w", req.DropID, err)
	}
	defer utils.CloseAndLog(conn)

	locker := namedlock.MySQL{}
	lockName := targetLockName(Target{Database: req.Database, Environment: req.Environment})
	acquired, err := locker.Acquire(ctx, conn, lockName, restoreLockWait)
	if err != nil {
		return nil, fmt.Errorf("acquire pending drops cleanup lock %s to restore %s: %w", lockName, req.DropID, err)
	}
	if !acquired {
		return nil, fmt.Errorf("restore %s after waiting %s for the cleanup lock %s: %w", req.DropID, restoreLockWait, lockName, &RefusedError{Reason: ErrCleanupRunning})
	}
	defer releaseRestoreLock(ctx, logger, conn, locker, lockName, req)

	copies, err := checkRestorable(ctx, db, logger, req)
	if err != nil {
		return nil, err
	}
	if req.CheckOnly {
		return &RestoreResult{Copies: copies}, nil
	}

	result := &RestoreResult{}
	for _, copied := range copies {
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
		if _, err := conn.ExecContext(ctx, "DELETE FROM `"+Database+"`.`"+LogTable+"` WHERE quarantine_table = ?", copied.Table); err != nil {
			logger.Warn("pending drops: restored a table but could not delete its quarantine log record; the cleaner deletes it after retention",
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

// checkRestorable reads the drop's copies under the cleanup lock and returns
// the ones in the request's schemas when every precondition of renaming each
// back holds.
func checkRestorable(ctx context.Context, db *sql.DB, logger *slog.Logger, req RestoreRequest) ([]Copy, error) {
	all, err := List(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("list the copies of %s: %w", req.DropID, err)
	}
	var copies []Copy
	for _, copied := range all {
		if copied.DropID != req.DropID {
			continue
		}
		if len(req.Schemas) > 0 && !slices.Contains(req.Schemas, copied.SourceSchema) {
			logger.Info("pending drops: leaving a copy of the drop from a schema this restore does not cover",
				"database", req.Database, "environment", req.Environment, "drop_id", req.DropID,
				"quarantine_table", copied.Table, "source_schema", copied.SourceSchema, "schemas", req.Schemas)
			continue
		}
		copies = append(copies, copied)
	}
	if len(copies) == 0 {
		return nil, fmt.Errorf("restore %s: %w", req.DropID, &RefusedError{Reason: ErrCopyNotFound})
	}
	slices.SortFunc(copies, func(a, b Copy) int { return strings.Compare(a.Table, b.Table) })

	for i := 1; i < len(copies); i++ {
		if copies[i].SourceSchema == copies[i-1].SourceSchema {
			return nil, fmt.Errorf("restore %s: %w", req.DropID, &RefusedError{Copy: copies[i], Reason: ErrDuplicateCopies})
		}
	}
	if !req.CheckOnly {
		if err := checkSameCopies(req, copies); err != nil {
			return nil, err
		}
	}

	for _, copied := range copies {
		var found int
		err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = ?", copied.SourceSchema).Scan(&found)
		if err != nil {
			return nil, fmt.Errorf("look up schema %s: %w", copied.SourceSchema, err)
		}
		if found == 0 {
			return nil, fmt.Errorf("restore %s: %w", req.DropID, &RefusedError{Copy: copied, Reason: ErrSourceSchemaMissing})
		}
		err = db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
			copied.SourceSchema, copied.SourceTable).Scan(&found)
		if err != nil {
			return nil, fmt.Errorf("look up %s.%s: %w", copied.SourceSchema, copied.SourceTable, err)
		}
		if found > 0 {
			return nil, fmt.Errorf("restore %s: %w", req.DropID, &RefusedError{Copy: copied, Reason: ErrSourceTableExists})
		}
	}
	return copies, nil
}

// checkSameCopies refuses a restore whose checked copies are not exactly the
// drop's copies now, so it never renames a copy no check saw.
func checkSameCopies(req RestoreRequest, copies []Copy) error {
	now := make([]string, 0, len(copies))
	for _, copied := range copies {
		now = append(now, strings.ToLower(copied.Table))
	}
	slices.Sort(now)
	checked := make([]string, 0, len(req.Tables))
	for _, table := range req.Tables {
		checked = append(checked, strings.ToLower(table))
	}
	slices.Sort(checked)
	if slices.Equal(now, checked) {
		return nil
	}
	for _, copied := range copies {
		if !slices.Contains(checked, strings.ToLower(copied.Table)) {
			return fmt.Errorf("restore %s: checked %v: %w", req.DropID, req.Tables, &RefusedError{Copy: copied, Reason: ErrCopyChanged})
		}
	}
	return fmt.Errorf("restore %s: checked %v, the drop's copies are now %v: %w", req.DropID, req.Tables, now, &RefusedError{Reason: ErrCopyChanged})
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
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "lock_name", lockName, "error", err)
	case !released:
		logger.Warn("pending drops: the cleanup lock was not held at release after a restore",
			"database", req.Database, "environment", req.Environment, "drop_id", req.DropID, "lock_name", lockName)
	}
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
