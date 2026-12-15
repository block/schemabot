package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/namedlock"
)

// ErrMoveFenced means a settle fenced the move before it started: the apply
// it belonged to has settled, so the move renames nothing.
var ErrMoveFenced = errors.New("the move was fenced: its apply settled before it started")

// moveLockWait is how long a move waits for the server lock. An older
// release's cleaner holds the lock while it drops every expired copy on the
// server, which can take longer than a restore or a drop is willing to wait,
// and a move that gives up fails the schema change, so a move waits longer
// than they do.
var moveLockWait = 5 * time.Minute

// Quarantine moves each table in moved into the pending drops database under
// the server lock, the one every restore, drop and settle on the server
// takes. It holds the lock from before it writes the move's
// intent until the RENAME TABLE has ended, so a settle waits out a rename in
// flight instead of reading the source present and the copy absent.
//
// When applyIdentifier names an apply, the intent is recorded first, as
// RecordQuarantines records it, and a move a settle has fenced renames
// nothing: it is refused with ErrMoveFenced. With no apply, the tables are
// renamed with no record and no fence to honor. The intent is written before
// the RENAME, not after it returns: a RENAME a stopped schema change abandoned
// can still land on the server, and a record written only on success would
// leave that copy unexplained.
//
// It returns moved with each table's drop identifier as recorded, also when
// the rename fails after the intent was recorded, so the caller can tell
// which copies its intent names.
func Quarantine(ctx context.Context, db *sql.DB, logger *slog.Logger, applyIdentifier string, moved []QuarantinedTable, now time.Time) ([]QuarantinedTable, error) {
	if len(moved) == 0 {
		return nil, nil
	}
	if applyIdentifier != "" {
		if err := validateIntents(applyIdentifier, moved); err != nil {
			return nil, err
		}
	}
	session, release, err := takeServerLock(ctx, db, logger, moveLockWait, "move tables into pending drops", moveAttrs(applyIdentifier, moved)...)
	if err != nil {
		return nil, err
	}
	defer release()

	recorded := moved
	if applyIdentifier != "" {
		recorded, err = recordIntents(ctx, session, logger, applyIdentifier, moved, now)
		if err != nil {
			return nil, fmt.Errorf("record which apply quarantines the tables before moving them: %w", err)
		}
	}
	if err := moveTablesTo(ctx, session, recorded); err != nil {
		return recorded, err
	}
	return recorded, nil
}

// checkFences refuses a move whose drop a settle has fenced for any of its
// source tables.
func checkFences(ctx context.Context, q rowQuerier, moved []QuarantinedTable) error {
	for _, table := range moved {
		var fence string
		err := q.QueryRowContext(ctx,
			"SELECT quarantine_table FROM `"+Database+"`.`"+LogTable+"` WHERE "+dropIdentifierColumn+" = ? AND source_schema = ? AND source_table = ? AND "+statusColumn+" = ? LIMIT 1",
			table.DropID, table.SchemaName, table.TableName, statusFenced).Scan(&fence)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return fmt.Errorf("look for a fence on the move of %s.%s: %w", table.SchemaName, table.TableName, err)
		}
		return fmt.Errorf("move %s.%s into pending drops: %w", table.SchemaName, table.TableName, &RefusedError{
			Copy:   Copy{Table: fence, DropID: table.DropID, SourceSchema: table.SchemaName, SourceTable: table.TableName},
			Reason: ErrMoveFenced,
		})
	}
	return nil
}

// takeServerLock takes the server lock on a connection of its own, waiting up
// to wait, and returns the locked session with a release that frees the lock
// and the connection. A lock another caller still holds after wait is refused
// with ErrCleanupRunning. attrs name the work the lock guards in the
// release's log.
func takeServerLock(ctx context.Context, db *sql.DB, logger *slog.Logger, wait time.Duration, operation string, attrs ...any) (*lockedSession, func(), error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("acquire connection to %s: %w", operation, err)
	}
	locker := namedlock.MySQL{}
	acquired, err := locker.Acquire(ctx, conn, serverLockName, wait)
	if err != nil {
		utils.CloseAndLog(conn)
		return nil, nil, fmt.Errorf("acquire pending drops cleanup lock %s to %s: %w", serverLockName, operation, err)
	}
	if !acquired {
		utils.CloseAndLog(conn)
		return nil, nil, fmt.Errorf("%s after waiting %s for the cleanup lock %s: %w", operation, wait, serverLockName, &RefusedError{Reason: ErrCleanupRunning})
	}
	release := func() {
		releaseServerLock(ctx, logger, conn, locker, serverLockName, append([]any{"operation", operation}, attrs...)...)
		closeLockConn(logger, conn)
	}
	session, err := newLockedSession(ctx, db, conn, logger)
	if err != nil {
		release()
		return nil, nil, fmt.Errorf("%s: %w", operation, err)
	}
	return session, release, nil
}

// moveAttrs are the log attributes that name a batch of moves: the apply
// that asked for them and the copies they make.
func moveAttrs(applyIdentifier string, moved []QuarantinedTable) []any {
	tables := make([]string, 0, len(moved))
	for _, table := range moved {
		tables = append(tables, table.QuarantineTable)
	}
	return []any{"apply_id", applyIdentifier, "quarantine_tables", tables}
}
