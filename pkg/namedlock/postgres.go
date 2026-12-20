package namedlock

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// lockNotAvailable is the PostgreSQL SQLSTATE reported when lock_timeout
// elapses before the requested lock is granted.
const lockNotAvailable = "55P03"

// undoAcquireUnlockTimeout bounds the best-effort pg_advisory_unlock issued
// when an acquire fails after the advisory lock may already have been
// granted, so undoing the acquisition cannot hang on a session whose state is
// already suspect.
const undoAcquireUnlockTimeout = 5 * time.Second

// acquireStatementMargin is how far the statement_timeout of a bounded
// acquire outlasts its lock_timeout, so the wait ends on lock_timeout, never
// on a shorter statement_timeout the session carries.
const acquireStatementMargin = 5 * time.Second

// Postgres implements Locker with PostgreSQL session-level advisory locks
// (pg_advisory_lock / pg_advisory_unlock). Like MySQL's GET_LOCK, the lock is
// bound to the connection's session, so callers must pass the same *sql.Conn
// to Acquire and Release and keep it open for as long as the lock is held.
//
// That binding is a property of the connection, not of this type: it holds
// against a PostgreSQL server, and against a pooler that gives a client its
// own server session for the connection's lifetime, and it does not hold
// behind a transaction-mode pooler, which rebinds the backend per transaction
// and leaves the lock on a session the client no longer reaches. Callers that
// depend on the lock for mutual exclusion prove the binding with
// VerifySessionAffinity before relying on it.
//
// Advisory locks are keyed by int64, so name is hashed into the key (see
// advisoryLockKey). A hash collision between two distinct names makes them
// contend on the same lock — extra serialization, never lost mutual
// exclusion.
//
// The key is scoped to the database the session is connected to, unlike
// MySQL's server-wide lock names: the same name taken against two databases
// of one server is two locks here and one lock there. Anything that reports a
// holder to an operator has to say which, since only one of the two can say
// that the holder is working on the database it named.
//
// Connections must use the pgx driver: the bounded-wait path inspects the
// driver's typed error to distinguish an elapsed wait from a real failure.
type Postgres struct{}

var _ Locker = Postgres{}

// Acquire takes the advisory lock for name, waiting up to wait for it. A zero
// wait attempts the lock without waiting (pg_try_advisory_lock). A positive
// wait is enforced server-side by a lock_timeout scoped to a transaction
// around pg_advisory_lock, with a statement_timeout scoped the same way that
// outlasts it, so a session's own shorter statement_timeout cannot end the
// wait early: set_config(..., is_local => true) reverts both timeouts at
// transaction end — including the abort when the wait elapses — so
// it can never leak into later statements on the connection, while the
// session-level advisory lock itself survives the commit and is held until
// Release or until the session ends. Sub-millisecond waits round up to the next
// millisecond. A negative wait is rejected rather than passed through,
// mirroring the MySQL implementation.
func (Postgres) Acquire(ctx context.Context, conn *sql.Conn, name string, wait time.Duration) (bool, error) {
	if wait < 0 {
		return false, fmt.Errorf("acquire named lock %q: negative wait %s", name, wait)
	}
	key := advisoryLockKey(name)

	if wait == 0 {
		var acquired bool
		if err := conn.QueryRowContext(ctx, "SELECT pg_try_advisory_lock($1)", key).Scan(&acquired); err != nil {
			return false, fmt.Errorf("acquire named lock %q: %w", name, err)
		}
		return acquired, nil
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("acquire named lock %q: begin lock_timeout transaction: %w", name, err)
	}
	waitMillis := int64((wait + time.Millisecond - 1) / time.Millisecond)
	if _, err := tx.ExecContext(ctx, "SELECT set_config('lock_timeout', $1, true)", strconv.FormatInt(waitMillis, 10)); err != nil {
		return false, rollbackAfter(tx, fmt.Errorf("acquire named lock %q: set lock_timeout: %w", name, err))
	}
	statementMillis := waitMillis + acquireStatementMargin.Milliseconds()
	if _, err := tx.ExecContext(ctx, "SELECT set_config('statement_timeout', $1, true)", strconv.FormatInt(statementMillis, 10)); err != nil {
		return false, rollbackAfter(tx, fmt.Errorf("acquire named lock %q: set statement_timeout: %w", name, err))
	}
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_lock($1)", key); err != nil {
		if isLockNotAvailable(err) {
			// The wait elapsed and aborted the transaction; roll it back so
			// the connection is usable for a retry.
			if rbErr := tx.Rollback(); rbErr != nil {
				return false, fmt.Errorf("acquire named lock %q: rollback after lock wait elapsed: %w", name, rbErr)
			}
			return false, nil
		}
		// A cancellation can race the grant: the server may have granted the
		// lock even though the statement returned an error, so undo the
		// acquisition after the rollback.
		return false, undoAcquire(ctx, conn, key, rollbackAfter(tx, fmt.Errorf("acquire named lock %q: %w", name, err)))
	}
	if err := tx.Commit(); err != nil {
		// The commit only ends the transaction that scoped lock_timeout — the
		// session-level advisory lock is already granted and survives the
		// failed commit, so reporting failure without undoing it would let a
		// pooled connection carry the lock on an idle session where nothing
		// can ever release it.
		return false, undoAcquire(ctx, conn, key, fmt.Errorf("acquire named lock %q: commit lock_timeout transaction: %w", name, err))
	}
	return true, nil
}

// Release runs pg_advisory_unlock for name. It returns true when this session
// held the lock and false when it did not (the server also emits a warning in
// that case, not an error), which maps directly onto released.
//
// A caller that believed it held the lock must treat false as a lost-ownership
// signal rather than as a routine answer: the lock is either still held on a
// session this connection no longer reaches, or it was never taken on the
// session the acquire reported.
func (Postgres) Release(ctx context.Context, conn *sql.Conn, name string) (bool, error) {
	var released bool
	if err := conn.QueryRowContext(ctx, "SELECT pg_advisory_unlock($1)", advisoryLockKey(name)).Scan(&released); err != nil {
		return false, fmt.Errorf("release named lock %q: %w", name, err)
	}
	return released, nil
}

// HeldBySession reports whether conn's own session holds the lock for name.
// A caller that holds the lock while other connections do the work it
// protects confirms it with this, since nothing else tells it the session
// ended and took the lock with it.
func (Postgres) HeldBySession(ctx context.Context, conn *sql.Conn, name string) (bool, error) {
	held, err := sessionHoldsAdvisoryLock(ctx, conn, advisoryLockKey(name))
	if err != nil {
		return false, fmt.Errorf("check whether this session holds named lock %q: %w", name, err)
	}
	return held, nil
}

// HeldByAnySession reads pg_locks for the advisory key name hashes to. Unlike
// the session-scoped probe this shares its query shape with, it does not
// restrict to the current backend: the holder is expected to be some other
// instance entirely.
//
// The read is scoped to the current database, matching the scope the lock
// itself has. Dropping that filter would report a convergence of an unrelated
// database on the same cluster as a convergence of this one, and the caller
// that renders the answer suppresses its "may be another database" caveat on
// this dialect precisely because the lock cannot mean that here.
func (Postgres) HeldByAnySession(ctx context.Context, conn *sql.Conn, name string) (bool, error) {
	classID, objID := advisoryLockCatalogKey(advisoryLockKey(name))
	const query = `SELECT EXISTS (
		SELECT 1 FROM pg_locks
		WHERE locktype = 'advisory'
		  AND granted
		  AND objsubid = 1
		  AND classid::bigint = $1
		  AND objid::bigint = $2
		  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
	)`
	var held bool
	if err := conn.QueryRowContext(ctx, query, classID, objID).Scan(&held); err != nil {
		return false, fmt.Errorf("check whether named lock %q is held: %w", name, err)
	}
	return held, nil
}

// advisoryLockKey hashes name into the int64 key space of PostgreSQL advisory
// locks, reinterpreting the first eight bytes of sha256(name) as a big-endian
// two's-complement int64. The derivation must stay stable across releases:
// pods running different binary versions coordinate through these keys during
// a rolling deploy, so changing the hash would silently break mutual exclusion
// between them.
func advisoryLockKey(name string) int64 {
	sum := sha256.Sum256([]byte(name))
	return int64(binary.BigEndian.Uint64(sum[:8]))
}

// undoAcquire releases the advisory lock for key that may have been granted
// before err interrupted the acquire, preserving the contract that a failed
// Acquire leaves the lock unheld — otherwise a pooled connection would carry
// the lock on an idle session where nothing can ever release it. The unlock
// is issued on a fresh bounded context because the likely cause of the
// failure is ctx itself being cancelled; unlocking a lock that was never
// granted is a safe no-op. If the unlock also fails, the connection is marked
// bad so the pool destroys it — ending the session server-side drops the lock
// with it. err is always returned, with any unlock failure folded in.
func undoAcquire(ctx context.Context, conn *sql.Conn, key int64, err error) error {
	unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), undoAcquireUnlockTimeout)
	defer cancel()
	if _, unlockErr := conn.ExecContext(unlockCtx, "SELECT pg_advisory_unlock($1)", key); unlockErr != nil {
		if discardErr := discardConn(conn); discardErr != nil {
			return fmt.Errorf("%w (unlock: %w, discard connection: %w)", err, unlockErr, discardErr)
		}
		return fmt.Errorf("%w (unlock: %w, and the connection was discarded)", err, unlockErr)
	}
	return err
}

// isLockNotAvailable reports whether err is the server-side lock_timeout
// expiry, meaning the bounded wait elapsed without the lock being granted.
func isLockNotAvailable(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == lockNotAvailable
}

// rollbackAfter rolls tx back after err and folds a rollback failure into the
// returned error, so a connection left inside an aborted transaction is not
// reported as only the original failure.
func rollbackAfter(tx *sql.Tx, err error) error {
	if rbErr := tx.Rollback(); rbErr != nil {
		return fmt.Errorf("%w (rollback: %w)", err, rbErr)
	}
	return err
}
