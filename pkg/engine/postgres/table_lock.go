package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"time"

	"github.com/block/pg-sprite/pkg/dbconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// tableLockReleaseBound caps how long an ending drive waits to release its
// table lock. The release is one statement on the lock's own session, and a
// release that does not finish still ends the lock, because closing the
// session it rides on releases every lock that session holds.
const tableLockReleaseBound = 10 * time.Second

// applyApplicationName is the application_name of every session an apply's
// drive opens on the target. It names the apply, so an apply from another
// SchemaBot refused on the same table is told which apply holds it, and an
// operator reading pg_stat_activity can tell SchemaBot's sessions apart.
func applyApplicationName(applyIdentifier string) string {
	if applyIdentifier == "" {
		return "schemabot"
	}
	return "schemabot " + applyIdentifier
}

// schemabotHolderPattern recognizes the application_name another SchemaBot
// apply's session reports, capturing its apply identifier. Only a name in
// this exact shape is rendered in a refusal: the holder's application_name
// is set by whatever client holds the lock, so anything else is described
// by its backend alone.
var schemabotHolderPattern = regexp.MustCompile(`^schemabot (apply-[A-Za-z0-9_.-]{1,48})$`)

// tableLockedError refuses an apply whose table another session is
// changing: that session holds pg-sprite's per-table lock on it, as every
// SchemaBot apply and every pg-sprite run holds while it changes a table.
// Two SchemaBot instances with separate storage each hold their own apply
// lock, so the table lock on the target is the only thing they share.
type tableLockedError struct {
	namespace string
	table     string
	holder    dbconn.TableLockHolder
	err       error
}

func (e *tableLockedError) Error() string {
	return fmt.Sprintf("%s is changing table %s.%s on the database, so this apply did not start",
		describeTableLockHolder(e.holder), e.namespace, e.table)
}

func (e *tableLockedError) Unwrap() error { return e.err }

// describeTableLockHolder names the session holding a table lock: another
// SchemaBot apply by its identifier, or any other session by its backend.
func describeTableLockHolder(holder dbconn.TableLockHolder) string {
	if m := schemabotHolderPattern.FindStringSubmatch(holder.ApplicationName); m != nil {
		return fmt.Sprintf("another SchemaBot apply (%s)", m[1])
	}
	if holder.PID != 0 {
		return fmt.Sprintf("another session (backend %d)", holder.PID)
	}
	return "another session"
}

// lockApplyTable takes pg-sprite's per-table session lock on the table the
// change alters and holds it for the rest of the drive, so no other apply,
// from this SchemaBot or another, changes the table at the same time. The
// lock never waits: a held lock refuses the apply with a tableLockedError
// naming the holder.
func lockApplyTable(ctx context.Context, cfg dbconn.Config, change nativeApply, logger *slog.Logger) (*dbconn.TableLockSession, error) {
	lock, err := dbconn.AcquireTableLock(ctx, cfg, change.namespace, change.table)
	if err != nil {
		if heldErr, held := errors.AsType[*dbconn.TableLockHeldError](err); held {
			return nil, refuseHeldTable(change, heldErr, err, logger)
		}
		return nil, fmt.Errorf("take the table lock on %q.%q: %w", change.namespace, change.table, err)
	}
	logger.Info("PostgreSQL apply holds the table lock",
		"namespace", change.namespace, "table", change.table, "lock_backend_pid", lock.BackendPID())
	return lock, nil
}

// refuseHeldTable turns pg-sprite's held-lock refusal into the apply's
// refusal, which names the holder. The drive's own lock and the lock a
// pg-sprite step takes for itself are the same lock, so both refuse the same
// way.
func refuseHeldTable(change nativeApply, heldErr *dbconn.TableLockHeldError, err error, logger *slog.Logger) error {
	logger.Warn("PostgreSQL apply refused: another session holds the table lock",
		"namespace", change.namespace, "table", change.table,
		"holder_pid", heldErr.Holder.PID, "holder_application_name", heldErr.Holder.ApplicationName,
		"holder_backend_start", heldErr.Holder.BackendStart, "error", err)
	return &tableLockedError{namespace: change.namespace, table: change.table, holder: heldErr.Holder, err: err}
}

// confirmApplyTableLock asks the server the work pool reaches whether the
// drive's lock session holds the table there. The lock session and the pool
// are dialled separately from one DSN, which must name a single writer. A
// pool that reached a different server than the lock session would run its
// DDL outside the lock, so the apply stops before any DDL when the work's
// server does not show the lock granted to the drive's own session. A later
// dial cannot move the work to another writer while the lock session holds
// on: losing the original writer ends the lock session too, and the lost
// lock cancels the work.
func confirmApplyTableLock(ctx context.Context, lock *dbconn.TableLockSession, pool *pgxpool.Pool, change nativeApply, logger *slog.Logger) error {
	err := lock.Confirm(ctx, pool)
	if err == nil {
		return nil
	}
	if heldErr, held := errors.AsType[*dbconn.TableLockHeldError](err); held {
		return refuseHeldTable(change, heldErr, err, logger)
	}
	logger.Error("PostgreSQL apply stopped before any DDL: the server its work connects to does not show the drive's table lock",
		"namespace", change.namespace, "table", change.table, "lock_backend_pid", lock.BackendPID(), "error", err)
	return fmt.Errorf("confirm the apply's lock on table %q.%q from its work connection: %w", change.namespace, change.table, err)
}

// lockLossOutcome decides what the drive reports once its table lock is
// lost. A loss while the work runs cancels the statements in flight, so the
// work's error is reported as caused by the loss. When the work returned
// success, every statement had committed before the cancellation reached
// it: the change is on the target, and reporting a failure would send the
// retry to replay committed DDL. That success stands, and a warning records
// that the drive no longer held the table when it finished. PostgreSQL's own
// table locks still kept another apply's statements from running alongside
// the committed ones.
func lockLossOutcome(workErr, lostErr error, change nativeApply, logger *slog.Logger) error {
	if lostErr == nil {
		return workErr
	}
	if workErr == nil {
		logger.Warn("PostgreSQL apply committed its change, but its table lock was lost before the drive finished; the change stands",
			"namespace", change.namespace, "table", change.table, "lock_error", lostErr)
		return nil
	}
	logger.Error("PostgreSQL apply lost its table lock; the change was cancelled",
		"namespace", change.namespace, "table", change.table, "error", workErr, "lock_error", lostErr)
	return fmt.Errorf("the apply's lock on table %q.%q was lost: %w", change.namespace, change.table, errors.Join(lostErr, workErr))
}

// releaseApplyTable releases the table lock when the drive ends, on a
// context detached from the drive's own, which may already be cancelled.
func releaseApplyTable(ctx context.Context, lock *dbconn.TableLockSession, change nativeApply, logger *slog.Logger) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), tableLockReleaseBound)
	defer cancel()
	if err := lock.Release(releaseCtx); err != nil {
		logger.Warn("PostgreSQL apply could not release its table lock cleanly; closing the lock session released it",
			"namespace", change.namespace, "table", change.table, "lock_backend_pid", lock.BackendPID(), "error", err)
		return
	}
	logger.Info("PostgreSQL apply released the table lock",
		"namespace", change.namespace, "table", change.table)
}
