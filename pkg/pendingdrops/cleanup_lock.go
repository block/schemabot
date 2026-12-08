package pendingdrops

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"log/slog"
	"time"

	"github.com/block/schemabot/pkg/namedlock"
)

// ServerLockName is the cleanup lock every drop and every restore takes,
// whichever database it came through. MySQL scopes a named lock to the server,
// so one fixed name serializes everything that changes the server's pending
// drops database.
const ServerLockName = "schemabot_pending_drops"

// cleanupLockWait is how long a drop or restore waits for the cleanup lock
// before refusing. Everything that holds it runs a few metadata statements, so
// waiting longer means a holder is stuck rather than busy. Tests shorten it.
var cleanupLockWait = 10 * time.Second

// cleanupLocks are the advisory locks a drop or restore holds on its pinned
// connection. Besides the server lock it takes a per-database lock, which is
// the lock a SchemaBot version that reaps from a background cleaner takes, so a
// drop or restore also serializes with that version while a rollout replaces it.
type cleanupLocks struct {
	conn   *sql.Conn
	locker namedlock.Locker
	held   []string
}

// acquireCleanupLocks takes the server lock, then the database's lock,
// always in that order so two holders never wait on each other. It fails with
// ErrCleanupRunning when either stays held for the whole wait, releasing any it
// took.
func acquireCleanupLocks(ctx context.Context, logger *slog.Logger, conn *sql.Conn, database, environment string) (*cleanupLocks, error) {
	locks := &cleanupLocks{conn: conn, locker: namedlock.MySQL{}}
	for _, name := range []string{ServerLockName, targetLockName(database, environment)} {
		acquired, err := locks.locker.Acquire(ctx, conn, name, cleanupLockWait)
		if err != nil {
			locks.release(ctx, logger, database, environment)
			return nil, fmt.Errorf("acquire pending drops cleanup lock %s: %w", name, err)
		}
		if !acquired {
			locks.release(ctx, logger, database, environment)
			return nil, fmt.Errorf("wait %s for the pending drops cleanup lock %s: %w", cleanupLockWait, name, ErrCleanupRunning)
		}
		locks.held = append(locks.held, name)
	}
	return locks, nil
}

// release frees the held locks in the reverse order they were taken, on a
// context that outlives a cancelled request so no lock is left held on a pooled
// session. A failed release is logged: the lock is freed when the connection
// closes either way.
func (l *cleanupLocks) release(ctx context.Context, logger *slog.Logger, database, environment string) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupLockWait)
	defer cancel()
	for i := len(l.held) - 1; i >= 0; i-- {
		name := l.held[i]
		released, err := l.locker.Release(releaseCtx, l.conn, name)
		switch {
		case err != nil:
			logger.Warn("pending drops: could not release a cleanup lock; it is freed when the connection closes",
				"database", database, "environment", environment, "lock_name", name, "error", err)
		case !released:
			logger.Warn("pending drops: a cleanup lock was not held at release",
				"database", database, "environment", environment, "lock_name", name)
		}
	}
	l.held = nil
}

const (
	lockNamePrefix = "schemabot_pending_drops_"
	lockHashLen    = 16
)

// targetLockName is the per-database cleanup lock. It hashes the database and
// environment so any name fits MySQL's lock name limit.
func targetLockName(database, environment string) string {
	sum := sha256.Sum256([]byte(database + "\x00" + environment))
	return lockNamePrefix + hex.EncodeToString(sum[:])[:lockHashLen]
}
