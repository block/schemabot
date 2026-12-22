package pendingdrops

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/block/spirit/pkg/dbconn"
	"github.com/block/spirit/pkg/dbconn/sqlescape"

	"github.com/block/schemabot/pkg/namedlock"
)

// killLockedSession kills the session of a cancelled statement and waits for
// it to exit. A variable so tests can make the kill fail.
var killLockedSession = dbconn.KillSessionAndWait

// afterCancel arms a function to run once a context ends. A variable so tests
// can hold the function back, as the runtime may until after stop runs.
var afterCancel = context.AfterFunc

// serverClockLayout is how serverClock asks the server to write its clock.
const serverClockLayout = "2006-01-02 15:04:05.000"

// lockedSession is the session that holds the server lock. Every check and
// write a caller makes under the lock runs on it, so none of them runs on a
// session the lock does not cover: when the session ends, its lock and its
// statement end together, and no other caller can take the lock while a
// statement of this one still runs.
//
// The pool is used only to kill the session when the caller cancels a
// statement. Spirit's dbconn.ExecKillOnCancel does that for a session it
// takes from the pool itself; a variant that runs on a session the caller
// holds would retire exec and killOnCancel.
type lockedSession struct {
	db     *sql.DB
	conn   *sql.Conn
	connID int
	logger *slog.Logger
}

// newLockedSession wraps conn, which holds the cleanup lock, after reading
// the session ID a cancelled statement's kill needs.
func newLockedSession(ctx context.Context, db *sql.DB, conn *sql.Conn, logger *slog.Logger) (*lockedSession, error) {
	var connID int
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID()").Scan(&connID); err != nil {
		return nil, fmt.Errorf("read the session ID of the connection that holds the pending drops cleanup lock: %w", err)
	}
	return &lockedSession{db: db, conn: conn, connID: connID, logger: logger}, nil
}

// logSession runs the quarantine log's statements on one connection or on
// the pool. A caller that holds the server lock passes its lockedSession; a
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

// QueryRowContext runs a query on the locked session, killing the session if
// the caller cancels the query before the server answers it.
func (s *lockedSession) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	stop := s.killOnCancel(ctx)
	defer stop()
	return s.conn.QueryRowContext(ctx, query, args...)
}

// QueryContext runs a query on the locked session, killing the session if the
// caller cancels the query before the server answers it.
func (s *lockedSession) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	stop := s.killOnCancel(ctx)
	defer stop()
	return s.conn.QueryContext(ctx, query, args...)
}

// killOnCancel kills the session if ctx ends before the returned stop is
// called. Stop waits for a kill already under way to finish, and kills the
// session itself when ctx has ended but the kill has not started. A query that
// opens a table waits for its metadata lock, for instance behind a queued
// RENAME, and MySQL keeps it waiting after the Go MySQL driver closes the
// socket of a cancelled query. Without the kill, a caller that gave up would
// leave the session holding the server lock, which every move, restore and
// drop waits on, for as long as the query waits. A kill that
// races a query finishing ends the session all the same: the caller's context
// has ended, so its next statement fails instead of running without the lock.
func (s *lockedSession) killOnCancel(ctx context.Context) (stop func()) {
	kill := func() {
		if err := s.kill(ctx, ctx.Err()); err != nil {
			s.logger.Error("pending drops: a cancelled query may still hold the cleanup lock, because its session could not be confirmed stopped",
				"pid", s.connID, "error", err)
		}
	}
	killed := make(chan struct{})
	stopKill := afterCancel(ctx, func() {
		defer close(killed)
		kill()
	})
	return func() {
		switch {
		case !stopKill():
			<-killed
		case ctx.Err() != nil:
			// ctx ends before its after-funcs start, so the Go MySQL driver
			// can return the cancelled query and stop can run in between.
			// The session still has to end.
			kill()
		}
	}
}

// withLockWait runs fn with the session's metadata lock wait bounded to wait,
// rounded up to MySQL's one-second minimum, and puts the server's default
// back afterwards, so no later statement on the session or the connection's
// next user inherits the bound. A failed reset is logged rather than
// returned: fn's statement has already run, and the bound ends when the
// connection closes.
func (s *lockedSession) withLockWait(ctx context.Context, wait time.Duration, fn func() error) error {
	seconds := max(1, int(math.Ceil(wait.Seconds())))
	if err := s.exec(ctx, "SET SESSION lock_wait_timeout = %?", seconds); err != nil {
		return fmt.Errorf("bound the metadata lock wait of the session that holds the pending drops cleanup lock to %ds: %w", seconds, err)
	}
	defer func() {
		resetCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restoreLockWait)
		defer cancel()
		if _, err := s.conn.ExecContext(resetCtx, "SET SESSION lock_wait_timeout = DEFAULT"); err != nil {
			s.logger.Warn("pending drops: could not reset the metadata lock wait of the session that holds the cleanup lock; it keeps the bound until the connection closes",
				"pid", s.connID, "lock_wait_seconds", seconds, "error", err)
		}
	}()
	return fn()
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
	if killErr := s.kill(ctx, err); killErr != nil {
		s.logger.Error("pending drops: a cancelled statement may still be running, because its session could not be confirmed stopped",
			"pid", s.connID, "error", killErr)
		return nil, killErr
	}
	return nil, err
}

// kill ends the session of a statement the caller cancelled with cause, and
// waits for it to exit. The statement then has either finished or been
// rolled back, and the session's cleanup lock is free.
func (s *lockedSession) kill(ctx context.Context, cause error) error {
	killCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restoreLockWait)
	defer cancel()
	if err := killLockedSession(killCtx, s.db, s.connID); err != nil {
		// The error names the session, as Spirit's own executor does, so a
		// caller can report work that may still hold the target.
		return &dbconn.CancelledStatementError{ConnID: s.connID,
			Err: errors.Join(cause, fmt.Errorf("kill session %d of the cancelled statement: %w", s.connID, err))}
	}
	s.logger.Info("pending drops: killed the session of a cancelled statement, so it cannot take effect after the caller stopped",
		"pid", s.connID, "cause", cause)
	return nil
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

// releaseServerLock releases the cleanup lock on conn, on a context that outlives a
// cancelled caller. A release that fails leaves the session possibly holding
// the lock, and closing a pooled connection would only return that session
// to the pool with the lock still on it, so the connection is discarded: its
// session ends, and the lock with it. Nothing is returned, because the
// operation's outcome is already decided; attrs name it in the logs.
func releaseServerLock(ctx context.Context, logger *slog.Logger, conn *sql.Conn, locker namedlock.Locker, attrs ...any) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restoreLockWait)
	defer cancel()
	released, err := locker.Release(releaseCtx, conn, serverLockName)
	attrs = append(attrs, "lock_name", serverLockName)
	switch {
	case err != nil:
		if discardErr := discardSession(conn); discardErr != nil {
			logger.Error("pending drops: could not release the cleanup lock or discard its connection; the lock is freed when the connection closes",
				append(attrs, "error", err, "discard_error", discardErr)...)
			return
		}
		logger.Warn("pending drops: could not release the cleanup lock, so its connection was discarded, which ends the session and frees the lock",
			append(attrs, "error", err)...)
	case !released:
		logger.Warn("pending drops: the cleanup lock was not held at release", attrs...)
	}
}

// discardSession takes conn out of the pool and closes it, which ends its
// session on the server.
func discardSession(conn *sql.Conn) error {
	err := conn.Raw(func(any) error { return driver.ErrBadConn })
	if errors.Is(err, driver.ErrBadConn) {
		// The sentinel this injects to mark the connection bad: the pool has
		// closed it as asked.
		return nil
	}
	return err
}

// closeLockConn closes conn, which held the server lock. A connection that a
// failed release discarded is already closed, which is not an error.
func closeLockConn(logger *slog.Logger, conn *sql.Conn) {
	if err := conn.Close(); err != nil && !errors.Is(err, sql.ErrConnDone) {
		logger.Error("pending drops: could not close the connection that held the cleanup lock", "error", err)
	}
}
