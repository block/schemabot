package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/dbconn/sqlescape"
)

// serverClockLayout is how serverClock asks the server to write its clock.
const serverClockLayout = "2006-01-02 15:04:05.000"

// lockedSession is the session that holds the server's cleanup lock. Every
// check and write a cleaner makes under the lock runs on it, so none of them
// runs on a session the lock does not cover: when the session ends, its lock
// and its statement end together, and no other cleaner can take the lock
// while a statement of this one still runs.
//
// The pool is used only to kill the session when the caller cancels a
// statement. Spirit's dbconn.ExecKillOnCancel does that for a session it
// takes from the pool itself; a variant that runs on a session the caller
// holds would retire exec.
type lockedSession struct {
	db     *sql.DB
	conn   *sql.Conn
	connID int
	logger *slog.Logger
}

// newLockedSession wraps conn, which holds the cleanup lock, after reading
// the session ID a cancelled statement's kill needs. It bounds how long any
// statement on the session waits for a metadata lock: a probe that opens a
// table queues behind a pending ALTER or RENAME, and a query has no kill on
// cancel, so without the bound a cancelled caller could leave the session
// holding the server's lock, which every cleaner, restore and drop waits on,
// for the server's default lock wait.
func newLockedSession(ctx context.Context, db *sql.DB, conn *sql.Conn, logger *slog.Logger) (*lockedSession, error) {
	var connID int
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connID); err != nil {
		return nil, fmt.Errorf("read the session ID of the connection that holds the pending drops cleanup lock: %w", err)
	}
	if _, err := conn.ExecContext(ctx, "SET SESSION lock_wait_timeout = ?", lockedSessionLockWaitSeconds()); err != nil {
		return nil, fmt.Errorf("bound the metadata lock wait of the session that holds the pending drops cleanup lock: %w", err)
	}
	return &lockedSession{db: db, conn: conn, connID: connID, logger: logger}, nil
}

// resetLockWait puts the session's metadata lock wait back to the server's
// default before the connection returns to its pool, so no other caller of
// the pool inherits the bound. A failure is logged: the bound only shortens a
// later statement's wait, and it ends when the connection closes.
func (s *lockedSession) resetLockWait(ctx context.Context) {
	resetCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restoreLockWait)
	defer cancel()
	if _, err := s.conn.ExecContext(resetCtx, "SET SESSION lock_wait_timeout = DEFAULT"); err != nil {
		s.logger.Warn("pending drops: could not reset the metadata lock wait of the session that held the cleanup lock; it keeps the bound until the connection closes",
			"pid", s.connID, "error", err)
	}
}

// lockedSessionLockWaitSeconds is the metadata lock wait of the session that
// holds the cleanup lock: as long as a caller waits for that lock, and never
// under the server's one-second minimum.
func lockedSessionLockWaitSeconds() int {
	return max(1, int(math.Ceil(restoreLockWait.Seconds())))
}

// logSession runs the quarantine log's statements on one connection or on
// the pool. A cleaner that holds the cleanup lock passes its lockedSession; a
// writer that takes no lock, such as a move recording its intent, passes a
// poolSession.
type logSession interface {
	rowQuerier
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	exec(ctx context.Context, stmt string, args ...any) error
}

// poolSession runs each statement on a session of its own from the pool,
// ending a cancelled one with dbconn.ExecKillOnCancel.
type poolSession struct {
	db     *sql.DB
	logger *slog.Logger
}

func (p poolSession) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return p.db.QueryRowContext(ctx, query, args...)
}

func (p poolSession) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return p.db.QueryContext(ctx, query, args...)
}

func (p poolSession) exec(ctx context.Context, stmt string, args ...any) error {
	return dbconn.ExecKillOnCancel(ctx, p.db, p.logger, stmt, args...)
}

// QueryRowContext runs a query on the locked session.
func (s *lockedSession) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return s.conn.QueryRowContext(ctx, query, args...)
}

// QueryContext runs a query on the locked session.
func (s *lockedSession) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return s.conn.QueryContext(ctx, query, args...)
}

// exec runs a statement on the locked session, formatted the way
// dbconn.ExecKillOnCancel formats one. When the caller cancels it, the Go
// MySQL driver closes the socket but MySQL keeps running the statement, so
// exec kills the session and waits for it to exit before returning. The
// statement then has either finished or been rolled back, and nothing it
// started takes effect after the caller gave up. Killing the session also
// frees the lock, which the caller's release then finds not held.
func (s *lockedSession) exec(ctx context.Context, stmt string, args ...any) error {
	_, err := s.execResult(ctx, stmt, args...)
	return err
}

// execResult runs a statement as exec does and returns its result, for a
// caller that must check what the statement changed.
func (s *lockedSession) execResult(ctx context.Context, stmt string, args ...any) (sql.Result, error) {
	query, err := sqlescape.EscapeSQL(stmt, args...)
	if err != nil {
		return nil, fmt.Errorf("format a pending drops statement: %w", err)
	}
	result, err := s.conn.ExecContext(ctx, query)
	if err == nil || ctx.Err() == nil {
		return result, err
	}
	err = errors.Join(err, ctx.Err())
	killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restoreLockWait)
	defer cancel()
	if killErr := dbconn.KillSessionAndWait(killCtx, s.db, s.connID); killErr != nil {
		s.logger.Error("pending drops: a cancelled statement may still be running, because its session could not be confirmed stopped",
			"pid", s.connID, "error", err, "kill_error", killErr)
		return nil, errors.Join(err, fmt.Errorf("kill session %d of the cancelled statement: %w", s.connID, killErr))
	}
	s.logger.Info("pending drops: killed the session of a cancelled statement, so it cannot take effect after the caller stopped",
		"pid", s.connID)
	return nil, err
}

// serverClock reads the server's UTC clock. The server writes it as text,
// which is parsed as UTC: scanning UTC_TIMESTAMP into a time.Time would read
// it in the DSN's loc, which shifts it by that zone's offset whenever loc is
// not UTC.
func serverClock(ctx context.Context, q rowQuerier) (time.Time, error) {
	var text string
	if err := q.QueryRowContext(ctx, "SELECT CAST(UTC_TIMESTAMP(3) AS CHAR)").Scan(&text); err != nil {
		return time.Time{}, fmt.Errorf("read the server's clock: %w", err)
	}
	now, err := time.ParseInLocation(serverClockLayout, text, time.UTC)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse the server's clock %q: %w", text, err)
	}
	return now, nil
}

// missingOwnershipColumn names the first column the quarantine log lacks of
// those that say which drop a record belongs to, what has happened to it, and
// whether a control plane recorded it, or "" when it has all of them. A log
// created before they existed records no copy a control plane recorded.
func missingOwnershipColumn(ctx context.Context, q rowQuerier) (string, error) {
	for _, column := range []string{dropIdentifierColumn, statusColumn, recordedColumn} {
		has, err := logHasColumn(ctx, q, column)
		if err != nil {
			return "", err
		}
		if !has {
			return column, nil
		}
	}
	return "", nil
}
