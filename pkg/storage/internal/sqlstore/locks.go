// locks.go implements LockStore for database-level deployment locks.
// Locks prevent concurrent schema changes to the same database.
package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
)

// lockColumns lists all columns for SELECT queries.
const lockColumns = `id, database_name, database_type, repository, pull_request, owner,
	pending_plan_id, disclosed_copy_discard, disclosed_copies, acquired_by, acquired_by_operator_groups, created_at, updated_at`

// lockStore implements storage.LockStore using MySQL.
type lockStore struct {
	db         *rebindDB
	dialect    Dialect
	identity   identityInserter
	classifier ErrorClassifier
}

func canonicalizeLock(lock *storage.Lock) {
	if lock == nil {
		return
	}
	lock.DatabaseName = storage.CanonicalKey(lock.DatabaseName)
	lock.DatabaseType = storage.CanonicalKey(lock.DatabaseType)
	lock.Repository = storage.CanonicalKey(lock.Repository)
}

// Acquire attempts to acquire a lock. Returns ErrLockHeld if held by another owner.
// Acquiring a lock the same owner already holds is a success (idempotent): two
// concurrent applies for the same PR and database (e.g. staging and production
// apply-confirms) share the same owner and lock key, so both must succeed. A
// non-empty lock.PendingPlanID then overwrites the stored one — the latest apply
// or rollback attempt's confirmation plan must be the one the corresponding
// confirm command loads, and its disclosure record travels with it. A re-acquire
// that passes an empty PendingPlanID (CLI) leaves the existing values intact.
// A re-acquire never changes the recorded acquirer: only the insert that
// creates the row writes it. That insert also sets lock.ID to the new row's
// ID; a re-acquire leaves lock.ID as passed, so a caller that passes a new
// Lock reads back a zero ID when the owner already held the lock.
func (s *lockStore) Acquire(ctx context.Context, lock *storage.Lock) error {
	return s.acquire(ctx, lock, nil)
}

// AcquireIfPendingPlanID acquires like Acquire, but only while the lock is
// still in the state the caller observed: free when observedPendingPlanID is
// empty, or held by the same owner with observedPendingPlanID as its pending
// plan. Any other same-owner state is a newer intent that a concurrent command
// pinned since the caller looked, so the acquire returns ErrLockIntentChanged
// and leaves that pin alone rather than overwriting it. A lock released since
// a non-empty pin was observed is an intent change too: the pin the caller
// planned against is gone, and the acquire re-creates nothing. A non-zero
// lock.ID names the row the caller observed, and only that row is re-pinned.
func (s *lockStore) AcquireIfPendingPlanID(ctx context.Context, lock *storage.Lock, observedPendingPlanID string) error {
	return s.acquire(ctx, lock, &observedPendingPlanID)
}

// acquire claims the lock, retrying transient conflicts. A nil observed pin
// acquires unconditionally; a non-nil one is the pending plan the caller
// observed and the claim must find the lock still in that state.
func (s *lockStore) acquire(ctx context.Context, lock *storage.Lock, observedPendingPlanID *string) error {
	canonicalizeLock(lock)
	acquirer, err := encodeLockAcquirer(lock)
	if err != nil {
		return err
	}
	op := fmt.Sprintf("acquire lock for %s/%s owner=%s", lock.DatabaseName, lock.DatabaseType, lock.Owner)
	return withLockRetry(ctx, s.classifier, op, func() error {
		return s.acquireOnce(ctx, lock, acquirer, observedPendingPlanID)
	})
}

// acquireOnce performs a single claim attempt. Concurrent same-owner callers
// racing to claim the same key can hit a transient InnoDB lock conflict on the
// INSERT below; acquire retries those. acquire canonicalizes the lock and
// encodes its acquirer first.
func (s *lockStore) acquireOnce(ctx context.Context, lock *storage.Lock, acquirer lockAcquirerColumns, observedPendingPlanID *string) error {
	existing, err := s.Get(ctx, lock.DatabaseName, lock.DatabaseType)
	if err != nil {
		return fmt.Errorf("read existing lock for %s/%s: %w", lock.DatabaseName, lock.DatabaseType, err)
	}
	if observedPendingPlanID != nil && lock.ID != 0 {
		return s.repinObservedRow(ctx, lock, existing, observedPendingPlanID)
	}

	if existing != nil {
		if existing.Owner != lock.Owner {
			return storage.ErrLockHeld
		}
		err := s.refreshPendingConfirmation(ctx, lock, existing, observedPendingPlanID)
		if !errors.Is(err, storage.ErrLockNotFound) {
			return err
		}
		// The owner's lock was released between the read and the refresh. The
		// caller observed no pin, so a free key is the state it asked for:
		// claim it below. (A caller that observed a pin learns of the release
		// as an intent change from the refresh and never reaches here.)
	}

	// The caller observed a pin it still expects to hold; the lock is gone
	// instead, so its intent was released or replaced since.
	if observedPendingPlanID != nil && *observedPendingPlanID != "" {
		return storage.ErrLockIntentChanged
	}

	// No lock yet — try to claim it. The UNIQUE(database_name, database_type)
	// constraint makes the INSERT the arbiter when two callers race past the
	// Get above. The INSERT loser sees a duplicate-key error, not a held lock:
	// re-read and treat a same-owner winner as success.
	inserted, err := s.insertLock(ctx, lock, acquirer)
	if err != nil {
		return err
	}
	if inserted {
		return nil
	}
	winner, err := s.readInsertRaceWinner(ctx, lock)
	if err != nil {
		return err
	}
	if winner == nil {
		// The winner released the lock between the duplicate-key error and the
		// read. This caller observed no pin, so a free key is the state it asked
		// for: claim it once more. Only once per attempt (withLockRetry restarts
		// the attempt from the Get on a retryable conflict), so a key that keeps
		// changing hands reports ErrLockHeld below instead of racing without
		// bound.
		inserted, err = s.insertLock(ctx, lock, acquirer)
		if err != nil {
			return err
		}
		if inserted {
			return nil
		}
		winner, err = s.readInsertRaceWinner(ctx, lock)
		if err != nil {
			return err
		}
	}
	if winner == nil {
		slog.Warn("lock key was released twice during acquire; returning lock held although no row exists",
			"database", lock.DatabaseName, "database_type", lock.DatabaseType,
			"repository", lock.Repository, "pull_request", lock.PullRequest, "owner", lock.Owner)
		return storage.ErrLockHeld
	}
	if winner.Owner != lock.Owner {
		return storage.ErrLockHeld
	}
	return s.refreshPendingConfirmation(ctx, lock, winner, observedPendingPlanID)
}

// insertLock creates the lock row and sets lock.ID to it. It reports
// inserted=false with a nil error when another caller's row already holds the
// key, which the caller resolves by reading that row.
func (s *lockStore) insertLock(ctx context.Context, lock *storage.Lock, acquirer lockAcquirerColumns) (inserted bool, err error) {
	disclosed, err := encodeDisclosedCopies(lock)
	if err != nil {
		return false, err
	}
	id, err := s.identity.InsertID(ctx, s.db, `
		INSERT INTO locks (database_name, database_type, repository, pull_request, owner, pending_plan_id, disclosed_copy_discard,
			disclosed_copies, acquired_by, acquired_by_operator_groups)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`, lock.DatabaseName, lock.DatabaseType, lock.Repository, lock.PullRequest, lock.Owner, lock.PendingPlanID, storage.DisclosesPrimaryCopy(lock.DisclosedCopies),
		disclosed, acquirer.subject, acquirer.operatorGroups)
	if err == nil {
		lock.ID = id
		return true, nil
	}
	if s.classifier.IsDuplicateKey(err) {
		return false, nil
	}
	return false, fmt.Errorf("insert lock for %s/%s owner=%s: %w",
		lock.DatabaseName, lock.DatabaseType, lock.Owner, err)
}

// readInsertRaceWinner reads the row that beat this caller's INSERT; nil means
// the winner has released it since.
func (s *lockStore) readInsertRaceWinner(ctx context.Context, lock *storage.Lock) (*storage.Lock, error) {
	winner, err := s.Get(ctx, lock.DatabaseName, lock.DatabaseType)
	if err != nil {
		return nil, fmt.Errorf("read lock after insert race for %s/%s: %w",
			lock.DatabaseName, lock.DatabaseType, err)
	}
	return winner, nil
}

// encodeDisclosedCopies renders the disclosed_copies column: NULL when the
// confirmation disclosed no discard, else the copies as a JSON array.
func encodeDisclosedCopies(lock *storage.Lock) (any, error) {
	if len(lock.DisclosedCopies) == 0 {
		return nil, nil
	}
	encoded, err := json.Marshal(lock.DisclosedCopies)
	if err != nil {
		return nil, fmt.Errorf("marshal disclosed copies for lock %s/%s owner=%s: %w",
			lock.DatabaseName, lock.DatabaseType, lock.Owner, err)
	}
	return string(encoded), nil
}

// lockAcquirerColumns holds the insert values of the acquired_by and
// acquired_by_operator_groups columns; a nil value is written as NULL.
type lockAcquirerColumns struct {
	subject        any
	operatorGroups any
}

// encodeLockAcquirer renders the acquirer columns for a lock insert: both NULL
// when no verified caller was behind the acquire, else the subject and the
// operator groups as a JSON array — an empty array, never NULL, when the
// caller held none — so a recorded acquirer is always distinguishable from an
// unrecorded one.
func encodeLockAcquirer(lock *storage.Lock) (lockAcquirerColumns, error) {
	if lock.Acquirer == nil {
		return lockAcquirerColumns{}, nil
	}
	if lock.Acquirer.Subject == "" {
		return lockAcquirerColumns{}, fmt.Errorf("lock acquirer for %s/%s owner=%s names no subject",
			lock.DatabaseName, lock.DatabaseType, lock.Owner)
	}
	groups := lock.Acquirer.OperatorGroups
	if groups == nil {
		groups = []string{}
	}
	encoded, err := json.Marshal(groups)
	if err != nil {
		return lockAcquirerColumns{}, fmt.Errorf("marshal lock acquirer operator groups for %s/%s owner=%s: %w",
			lock.DatabaseName, lock.DatabaseType, lock.Owner, err)
	}
	return lockAcquirerColumns{subject: lock.Acquirer.Subject, operatorGroups: string(encoded)}, nil
}

// samePendingConfirmation reports whether stored already pins the confirmation
// lock describes: the same plan, disclosing the same copies.
func samePendingConfirmation(lock, stored *storage.Lock) bool {
	return lock.PendingPlanID == stored.PendingPlanID &&
		slices.EqualFunc(lock.DisclosedCopies, stored.DisclosedCopies, storage.DisclosedCopy.Equal)
}

// repinObservedRow re-pins the lock row the caller observed, named by
// lock.ID, and nothing else. The caller holds that row, so a lock released
// since, by an unlock or a merge, is an intent change and is never re-created:
// re-creating it would undo the release.
func (s *lockStore) repinObservedRow(ctx context.Context, lock, existing *storage.Lock, observedPendingPlanID *string) error {
	if existing == nil {
		return storage.ErrLockIntentChanged
	}
	if existing.Owner != lock.Owner {
		return storage.ErrLockHeld
	}
	if existing.ID != lock.ID {
		return storage.ErrLockIntentChanged
	}
	err := s.refreshPendingConfirmation(ctx, lock, existing, observedPendingPlanID)
	if errors.Is(err, storage.ErrLockNotFound) {
		return storage.ErrLockIntentChanged
	}
	return err
}

// refreshPendingConfirmation overwrites the stored confirmation plan reference,
// and the disclosure record that describes it, when the caller supplied a new
// plan (an apply re-run posts a new confirmation plan) or the same plan with
// different copies disclosed. Both move in one statement so the record can never
// describe a plan other than the one the confirm command will load. The copies
// are compared, not assumed from the plan ID: another target's copies come from
// the rollout round, not from the plan, so the same plan can be posted with a
// different disclosure.
//
// The UPDATE is owner-scoped: it only changes the row while this owner still
// holds the lock. A conditional acquire also scopes it to the pending plan the
// caller observed, so the write itself, not only the read before it, refuses
// to replace an intent pinned in between.
//
// RowsAffected==0 is ambiguous and must not be read as "the owner predicate no
// longer matched". Under MySQL's default changed-rows semantics, a matched row
// reports zero affected rows when the stored value already equals the new value —
// which happens when a concurrent same-owner caller set the same pending_plan_id
// between this caller's read and its write. The owner still holds the lock in that
// case, so the refresh has succeeded. To distinguish that from a genuine ownership
// or intent change, re-read the lock and branch on its actual state.
// acquire canonicalizes the lock before reaching this helper.
func (s *lockStore) refreshPendingConfirmation(ctx context.Context, lock, existing *storage.Lock, observedPendingPlanID *string) error {
	if observedPendingPlanID != nil && existing.PendingPlanID != *observedPendingPlanID {
		return storage.ErrLockIntentChanged
	}
	if lock.PendingPlanID == "" || samePendingConfirmation(lock, existing) {
		return nil
	}
	disclosed, err := encodeDisclosedCopies(lock)
	if err != nil {
		return err
	}
	query := `
		UPDATE locks
		SET pending_plan_id = ?, disclosed_copy_discard = ?, disclosed_copies = ?, updated_at = NOW()
		WHERE database_name = ? AND database_type = ? AND ` + s.dialect.BinaryEquals("owner")
	args := []any{lock.PendingPlanID, storage.DisclosesPrimaryCopy(lock.DisclosedCopies), disclosed, lock.DatabaseName, lock.DatabaseType, lock.Owner}
	if observedPendingPlanID != nil {
		query += ` AND pending_plan_id = ?`
		args = append(args, *observedPendingPlanID)
	}
	rowID := observedRowID(lock, observedPendingPlanID)
	if rowID != 0 {
		query += ` AND id = ?`
		args = append(args, rowID)
	}
	result, err := s.db.ExecContext(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("refresh pending confirmation for %s/%s owner=%s: %w",
			lock.DatabaseName, lock.DatabaseType, lock.Owner, err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected refreshing pending confirmation for %s/%s owner=%s: %w",
			lock.DatabaseName, lock.DatabaseType, lock.Owner, err)
	}
	if rowsAffected > 0 {
		return nil
	}
	return s.unrefreshedPendingConfirmation(ctx, lock, observedPendingPlanID, rowID)
}

// observedRowID is the lock row a conditional acquire re-pins, or zero when
// the acquire is unconditional or names no row.
func observedRowID(lock *storage.Lock, observedPendingPlanID *string) int64 {
	if observedPendingPlanID == nil {
		return 0
	}
	return lock.ID
}

// releasedSinceRead is the answer to a refresh that found the lock released
// since it was read.
func releasedSinceRead(observedPendingPlanID *string) error {
	if observedPendingPlanID != nil && *observedPendingPlanID != "" {
		// The caller observed a pin it still expected to hold, and the lock
		// was released since: the same intent change acquireOnce reports
		// when it finds the lock already gone.
		return storage.ErrLockIntentChanged
	}
	// The lock was released since the read and the caller observed no pin;
	// acquireOnce reads this as a free key to claim.
	return storage.ErrLockNotFound
}

// unrefreshedPendingConfirmation tells why a pending confirmation refresh
// affected no rows: the lock was released, another owner or another row holds
// it, another intent was pinned since, or it already carries this
// confirmation.
func (s *lockStore) unrefreshedPendingConfirmation(ctx context.Context, lock *storage.Lock, observedPendingPlanID *string, rowID int64) error {
	current, getErr := s.Get(ctx, lock.DatabaseName, lock.DatabaseType)
	if getErr != nil {
		return fmt.Errorf("read lock after pending confirmation refresh affected no rows for %s/%s owner=%s: %w",
			lock.DatabaseName, lock.DatabaseType, lock.Owner, getErr)
	}
	if current == nil {
		return releasedSinceRead(observedPendingPlanID)
	}
	if current.Owner != lock.Owner {
		return storage.ErrLockHeld
	}
	if rowID != 0 && current.ID != rowID {
		// The row the caller observed was released and the key claimed again.
		return storage.ErrLockIntentChanged
	}
	if samePendingConfirmation(lock, current) {
		// The caller still owns the lock; the UPDATE affected no rows only because
		// the stored value already matched, so the refresh is satisfied.
		return nil
	}
	if observedPendingPlanID != nil {
		// The owner predicate matched but the observed pin did not: a concurrent
		// same-owner command replaced the intent this caller planned against.
		return storage.ErrLockIntentChanged
	}
	return nil
}

// Release releases a lock. Only succeeds if caller is the owner.
func (s *lockStore) Release(ctx context.Context, database, dbType, owner string) error {
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	result, err := s.db.ExecContext(ctx, `
		DELETE FROM locks
		WHERE database_name = ? AND database_type = ? AND `+s.dialect.BinaryEquals("owner")+`
	`, database, dbType, owner)
	if err != nil {
		return fmt.Errorf("release lock for %s/%s owner=%s: %w", database, dbType, owner, err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected releasing lock for %s/%s owner=%s: %w", database, dbType, owner, err)
	}
	if rowsAffected == 0 {
		// Check if lock exists at all
		existing, err := s.Get(ctx, database, dbType)
		if err != nil {
			return fmt.Errorf("read lock after release affected no rows for %s/%s owner=%s: %w",
				database, dbType, owner, err)
		}
		if existing == nil {
			return storage.ErrLockNotFound
		}
		// Lock exists but not owned by caller
		return storage.ErrLockNotOwned
	}
	return nil
}

// ReleaseByID deletes the lock only while the row the caller read still holds
// it for the pending plan the caller read. The row ID pins everything only the
// insert writes, the acquirer included; the pending plan pins the one thing a
// same-owner acquire rewrites in place. A caller that authorized against the
// row it read therefore cannot delete a lock acquired, or acquired again for a
// new plan, after that read. When nothing is deleted the lock is re-read, so
// the caller learns whether it is gone, held by a new row, held under another
// owner, or held for another plan.
func (s *lockStore) ReleaseByID(ctx context.Context, id int64, database, dbType, owner, pendingPlanID string) error {
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	result, err := s.db.ExecContext(ctx, `
		DELETE FROM locks
		WHERE id = ? AND database_name = ? AND database_type = ? AND `+s.dialect.BinaryEquals("owner")+` AND `+s.dialect.BinaryEquals("pending_plan_id")+`
	`, id, database, dbType, owner, pendingPlanID)
	if err != nil {
		return fmt.Errorf("release lock row %d for %s/%s owner=%s: %w", id, database, dbType, owner, err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected releasing lock row %d for %s/%s owner=%s: %w",
			id, database, dbType, owner, err)
	}
	if rowsAffected > 0 {
		return nil
	}
	return s.unmatchedPinnedReleaseCause(ctx, id, database, dbType, owner)
}

// unmatchedPinnedReleaseCause re-reads the lock after a release pinned to row
// id matched nothing, and returns why: ErrLockNotFound when no lock is held,
// ErrLockReplaced when a different row holds it, ErrLockNotOwned when the row
// is held under another owner, and ErrLockIntentChanged when it now carries
// another pending plan.
func (s *lockStore) unmatchedPinnedReleaseCause(ctx context.Context, id int64, database, dbType, owner string) error {
	current, err := s.Get(ctx, database, dbType)
	if err != nil {
		return fmt.Errorf("read lock after release of row %d affected no rows for %s/%s owner=%s: %w",
			id, database, dbType, owner, err)
	}
	if current == nil {
		return storage.ErrLockNotFound
	}
	if current.ID != id {
		return storage.ErrLockReplaced
	}
	if current.Owner != owner {
		return storage.ErrLockNotOwned
	}
	return storage.ErrLockIntentChanged
}

// pinnedLockRowRefusal compares the lock row held for a database with the row
// a pinned release read, and returns nil when it is the same row ID still under
// the same owner and pending plan. Otherwise it returns why not:
// ErrLockReplaced for a different row, ErrLockNotOwned for another owner, and
// ErrLockIntentChanged for another pending plan. Owner and pending plan
// compare byte-exact, as ReleaseByID's delete predicate does.
func pinnedLockRowRefusal(held *storage.Lock, id int64, owner, pendingPlanID string) error {
	switch {
	case held.ID != id:
		return storage.ErrLockReplaced
	case held.Owner != owner:
		return storage.ErrLockNotOwned
	case held.PendingPlanID != pendingPlanID:
		return storage.ErrLockIntentChanged
	}
	return nil
}

// ReleaseByIDIfUnused deletes the lock row ReleaseByID would, but decides
// under that row's lock whether an apply still records it. An apply create
// that locks the row to verify its lock intent therefore either committed
// before this transaction read the applies, and is seen, or waits for this
// transaction and then finds the row gone. The applies are read without
// locking them, so the release never holds a lock row while waiting on an
// apply row.
//
// The row is locked by its database key, the way the apply create's lock
// intent check and the other lock writers reach it, and only then compared
// with the row the caller read. Locking it by row ID instead would take the
// row's index entries in the opposite order from the create, and on MySQL two
// transactions each holding one entry while waiting for the other deadlock:
// whichever is chosen to fail returns a deadlock error instead of the outcome
// the race actually had.
func (s *lockStore) ReleaseByIDIfUnused(ctx context.Context, id int64, database, dbType, owner, pendingPlanID string) error {
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	op := fmt.Sprintf("release unused lock row %d for %s/%s owner=%s", id, database, dbType, owner)

	// Read committed, so the applies read after the row lock is granted sees
	// every apply committed while this transaction waited for it.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return fmt.Errorf("begin %s: %w", op, err)
	}
	defer rollbackTx(ctx, tx, op)

	var locked storage.Lock
	err = tx.QueryRowContext(ctx, `
		SELECT id, owner, pending_plan_id FROM locks
		WHERE database_name = ? AND database_type = ?
		FOR UPDATE
	`, database, dbType).Scan(&locked.ID, &locked.Owner, &locked.PendingPlanID)
	// The refusal is read from the row this transaction locked, while it still
	// holds it, so the cause names the row that was refused rather than one a
	// writer put in place after the rollback.
	if errors.Is(err, sql.ErrNoRows) {
		return storage.ErrLockNotFound
	}
	if err != nil {
		return fmt.Errorf("lock row for %s: %w", op, err)
	}
	if refusal := pinnedLockRowRefusal(&locked, id, owner, pendingPlanID); refusal != nil {
		return refusal
	}

	// Unsettled, not merely non-terminal: a stopped apply is terminal but can
	// be resumed under the lock it recorded, so it still uses the lock. A
	// terminal parent with an operation still in progress uses it too: that
	// operation is still being driven and its drive can reopen the parent
	// (OW-5, ST-1), as checkNoInProgressRolloutForTargets holds for targets.
	statePredicate, stateArgs := unsettledApplyStatePredicate("a.state")
	inProgress, inProgressArgs := operationInProgressPredicate(s.dialect, "busy")
	args := append([]any{id}, stateArgs...)
	args = append(args, inProgressArgs...)
	holder, err := scanApply(tx.QueryRowContext(ctx, `
		SELECT `+applyColumnsForApplyAlias+`
		FROM applies a
		WHERE a.lock_id = ? AND (`+statePredicate+` OR EXISTS (
			SELECT 1 FROM apply_operations busy
			WHERE busy.apply_id = a.id AND `+inProgress+`
		))
		ORDER BY a.created_at DESC, a.id DESC
		LIMIT 1
	`, args...))
	if err != nil {
		return fmt.Errorf("read applies recording the lock for %s: %w", op, err)
	}
	if holder != nil {
		return &storage.LockInUseError{LockID: id, Apply: holder}
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM locks WHERE id = ?`, id); err != nil {
		return fmt.Errorf("delete row for %s: %w", op, err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit %s: %w", op, err)
	}
	return nil
}

// ReleaseIfPendingPlanID atomically releases only the lock intent the caller
// observed. Same-owner commands can replace pending_plan_id (for example, an
// apply lock can become a rollback lock), so owner-only release is insufficient
// after a network call or other long-running operation.
func (s *lockStore) ReleaseIfPendingPlanID(ctx context.Context, database, dbType, owner, pendingPlanID string) (bool, error) {
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	result, err := s.db.ExecContext(ctx, `
		DELETE FROM locks
		WHERE database_name = ? AND database_type = ? AND `+s.dialect.BinaryEquals("owner")+` AND pending_plan_id = ?
	`, database, dbType, owner, pendingPlanID)
	if err != nil {
		return false, fmt.Errorf("release lock for %s/%s owner=%s pending plan %s: %w",
			database, dbType, owner, pendingPlanID, err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read rows affected releasing lock for %s/%s owner=%s pending plan %s: %w",
			database, dbType, owner, pendingPlanID, err)
	}
	return rowsAffected > 0, nil
}

// ReleaseUnconsumedRollbackPin releases a lock only while its owner and its
// rollback pin still match and no apply was stored from the pinned plan. The
// decision is made under the lock row's lock, so a rollback-confirm that stores
// its apply from the plan either commits first and makes this refuse with
// ErrRollbackPlanAlreadyApplied, or waits and then finds the lock gone. A
// mismatched owner or pin is a no-op, as for ReleaseIfPendingPlanID. A non-nil
// lease also requires the webhook delivery to still carry its lease token.
func (s *lockStore) ReleaseUnconsumedRollbackPin(ctx context.Context, observed *storage.Lock, lease *storage.WebhookEventLease) (bool, error) {
	op := fmt.Sprintf("release unconsumed rollback pin %s on lock %s/%s owner=%s", observed.PendingPlanID, observed.DatabaseName, observed.DatabaseType, observed.Owner)
	return s.withdrawUnconsumedRollbackPin(ctx, op, observed, lease, releaseRollbackPinLock)
}

// releaseRollbackPinLock is ReleaseUnconsumedRollbackPin's write: it deletes
// the lock row withdrawUnconsumedRollbackPin locked.
func releaseRollbackPinLock(ctx context.Context, tx *rebindTx, lockID int64) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM locks WHERE id = ?`, lockID); err != nil {
		return fmt.Errorf("delete lock row %d: %w", lockID, err)
	}
	return nil
}

// clearRollbackPin is ClearPendingPlanID's write for a rollback pin: it clears
// the pin, and the copies disclosed with it, on the lock row
// withdrawUnconsumedRollbackPin locked, keeping the owner's hold.
func clearRollbackPin(ctx context.Context, tx *rebindTx, lockID int64) error {
	if _, err := tx.ExecContext(ctx, `
		UPDATE locks
		SET pending_plan_id = '', disclosed_copy_discard = ?, disclosed_copies = NULL, updated_at = NOW()
		WHERE id = ?
	`, false, lockID); err != nil {
		return fmt.Errorf("clear pending plan on lock row %d: %w", lockID, err)
	}
	return nil
}

// ClearPendingPlanID withdraws the pending plan the caller observed while
// keeping the owner's hold. Like ReleaseIfPendingPlanID it is conditional on
// both owner and pending plan, so a same-owner command that pinned a newer
// intent in between is left alone. A rollback pin is also refused with
// ErrRollbackPlanAlreadyApplied once an apply was stored from its plan, decided
// under the lock row's lock as in ReleaseUnconsumedRollbackPin. Any other
// pending plan is cleared in one statement whose WHERE clause requires a
// non-empty pending plan that differs from the cleared value, so a matched row
// always changes and RowsAffected is unambiguous. A rollback pin's withdrawal
// is also conditional on a non-nil lease, as for ReleaseUnconsumedRollbackPin.
func (s *lockStore) ClearPendingPlanID(ctx context.Context, observed *storage.Lock, lease *storage.WebhookEventLease) (bool, error) {
	pendingPlanID, owner := observed.PendingPlanID, observed.Owner
	if pendingPlanID == "" {
		return false, nil
	}
	if strings.HasPrefix(pendingPlanID, storage.RollbackPendingPlanPrefix) {
		op := fmt.Sprintf("clear unconsumed rollback pin %s on lock %s/%s owner=%s", pendingPlanID, observed.DatabaseName, observed.DatabaseType, owner)
		return s.withdrawUnconsumedRollbackPin(ctx, op, observed, lease, clearRollbackPin)
	}
	database := storage.CanonicalKey(observed.DatabaseName)
	dbType := storage.CanonicalKey(observed.DatabaseType)
	result, err := s.db.ExecContext(ctx, `
		UPDATE locks
		SET pending_plan_id = '', disclosed_copy_discard = ?, disclosed_copies = NULL, updated_at = NOW()
		WHERE database_name = ? AND database_type = ? AND `+s.dialect.BinaryEquals("owner")+` AND pending_plan_id = ?
	`, false, database, dbType, owner, pendingPlanID)
	if err != nil {
		return false, fmt.Errorf("clear pending plan %s on lock %s/%s owner=%s: %w", pendingPlanID, database, dbType, owner, err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("read rows affected clearing pending plan %s on lock %s/%s owner=%s: %w", pendingPlanID, database, dbType, owner, err)
	}
	return rowsAffected > 0, nil
}

// withdrawUnconsumedRollbackPin runs write on the lock row that holds the
// pending plan of the observed lock under its owner, only while no apply was
// stored from the rollback plan the pin names. It reports false, without
// writing, when no row matches the owner and pin, and returns
// ErrRollbackPlanAlreadyApplied, wrapping the apply that consumed the plan,
// when one exists. A non-nil lease must still be the lease token of its webhook
// delivery, or it returns ErrWebhookEventLeaseLost without writing.
//
// The row is locked by its database key, the way an apply create's lock intent
// check reaches it, before the applies are read. A create that locked the row
// first has committed its apply by the time this transaction is granted the
// lock; one that waits for this transaction finds the pin gone and stores
// nothing. The transaction reads committed, so the applies read after the lock
// is granted include every apply committed while it waited. Further conditions
// on the withdrawal belong in the row predicate and the checks below it.
//
// The delivery's lease is checked after the lock row is locked and held until
// the commit, through the dialect's lease fence. A claim of the delivery that
// committed first fails the check. A claim that runs while the withdrawal
// holds the delivery row skips the delivery, since claims select with SKIP
// LOCKED, and takes it on a later poll, after the withdrawal commits. A
// delivery claimed since the caller's last heartbeat therefore never has its
// pin taken back by the attempt it displaced.
func (s *lockStore) withdrawUnconsumedRollbackPin(ctx context.Context, op string, observed *storage.Lock,
	lease *storage.WebhookEventLease, write func(ctx context.Context, tx *rebindTx, lockID int64) error) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, fmt.Errorf("begin %s: %w", op, err)
	}
	defer rollbackTx(ctx, tx, op)

	lockID, err := s.lockPinnedRow(ctx, tx, op, observed)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}

	if err := s.checkPinWithdrawable(ctx, tx, op, observed.PendingPlanID, lease); err != nil {
		return false, err
	}

	if err := write(ctx, tx, lockID); err != nil {
		return false, fmt.Errorf("%s: %w", op, err)
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit %s: %w", op, err)
	}
	return true, nil
}

// lockPinnedRow locks, and returns the ID of, the lock row that holds the
// observed lock's pending plan under its owner. It returns sql.ErrNoRows when
// no row does.
func (s *lockStore) lockPinnedRow(ctx context.Context, tx *rebindTx, op string, observed *storage.Lock) (int64, error) {
	var lockID int64
	err := tx.QueryRowContext(ctx, `
		SELECT id FROM locks
		WHERE database_name = ? AND database_type = ? AND `+s.dialect.BinaryEquals("owner")+` AND `+s.dialect.BinaryEquals("pending_plan_id")+`
		FOR UPDATE
	`, storage.CanonicalKey(observed.DatabaseName), storage.CanonicalKey(observed.DatabaseType), observed.Owner, observed.PendingPlanID).Scan(&lockID)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, err
	}
	if err != nil {
		return 0, fmt.Errorf("lock row for %s: %w", op, err)
	}
	return lockID, nil
}

// checkPinWithdrawable refuses the withdrawal of the rollback pin
// pendingPlanID unless the caller still holds its webhook delivery lease, when
// it names one, and no apply was stored from the pinned plan. The lease check
// comes first, so an attempt that lost the delivery reports that rather than
// the plan having run.
func (s *lockStore) checkPinWithdrawable(ctx context.Context, tx *rebindTx, op, pendingPlanID string, lease *storage.WebhookEventLease) error {
	if lease != nil {
		if err := s.holdWebhookEventLease(ctx, tx, lease, pendingPlanID); err != nil {
			return fmt.Errorf("%s: %w", op, err)
		}
	}
	return refuseConsumedRollbackPin(ctx, tx, op, pendingPlanID)
}

// deliveryRecordsPin locks the webhook delivery's row and reports whether it
// records the plan the rollback pin pendingPlanID names. The locking read
// waits for an in-flight write to the row, so a record whose answer was lost
// is seen once it commits.
func deliveryRecordsPin(ctx context.Context, tx *rebindTx, deliveryID int64, pendingPlanID string) (bool, error) {
	var recorded sql.NullString
	err := tx.QueryRowContext(ctx, `SELECT command_plan_id FROM webhook_events WHERE id = ? FOR UPDATE`, deliveryID).Scan(&recorded)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read recorded plan of webhook event %d: %w", deliveryID, err)
	}
	return recorded.String == strings.TrimPrefix(pendingPlanID, storage.RollbackPendingPlanPrefix), nil
}

// refuseConsumedRollbackPin returns ErrRollbackPlanAlreadyApplied, naming the
// apply, when an apply was stored from the rollback plan pendingPlanID pins.
func refuseConsumedRollbackPin(ctx context.Context, tx *rebindTx, op, pendingPlanID string) error {
	planIdentifier := strings.TrimPrefix(pendingPlanID, storage.RollbackPendingPlanPrefix)
	var consumer string
	err := tx.QueryRowContext(ctx, `
		SELECT a.apply_identifier
		FROM applies a
		JOIN plans p ON p.id = a.plan_id
		WHERE p.plan_identifier = ?
		ORDER BY a.id
		LIMIT 1
	`, planIdentifier).Scan(&consumer)
	if err == nil {
		return fmt.Errorf("%s: rollback plan %s already ran as apply %s: %w", op, planIdentifier, consumer, storage.ErrRollbackPlanAlreadyApplied)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read applies from rollback plan for %s: %w", op, err)
	}
	return nil
}

// holdWebhookEventLease locks the webhook delivery's row while checking that it
// still carries the lease token, so the check holds until tx ends. It returns
// ErrWebhookEventLeaseLost when the delivery was claimed under another token or
// no longer exists, except that a lease with RecordUncertain gives way only
// when the delivery records the pin pendingPlanID names.
func (s *lockStore) holdWebhookEventLease(ctx context.Context, tx *rebindTx, lease *storage.WebhookEventLease, pendingPlanID string) error {
	if lease.Token == "" {
		return errors.New("webhook event lease token is required")
	}
	var id int64
	err := tx.QueryRowContext(ctx, `
		SELECT w.id FROM webhook_events w
		WHERE w.id = ? AND `+s.dialect.LeaseSourceFence("webhook_events", "w", "id", "lease_token"),
		lease.ID, lease.Token).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		if !lease.RecordUncertain {
			return fmt.Errorf("webhook event %d: %w", lease.ID, storage.ErrWebhookEventLeaseLost)
		}
		recorded, readErr := deliveryRecordsPin(ctx, tx, lease.ID, pendingPlanID)
		if readErr != nil {
			return readErr
		}
		if recorded {
			return fmt.Errorf("webhook event %d records pin %s: %w", lease.ID, pendingPlanID, storage.ErrWebhookEventLeaseLost)
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("check lease of webhook event %d: %w", lease.ID, err)
	}
	return nil
}

// ForceRelease releases a lock regardless of owner (admin override).
func (s *lockStore) ForceRelease(ctx context.Context, database, dbType string) error {
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	result, err := s.db.ExecContext(ctx, `
		DELETE FROM locks
		WHERE database_name = ? AND database_type = ?
	`, database, dbType)
	if err != nil {
		return fmt.Errorf("force release lock for %s/%s: %w", database, dbType, err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected force releasing lock for %s/%s: %w", database, dbType, err)
	}
	if rowsAffected == 0 {
		return storage.ErrLockNotFound
	}
	return nil
}

// ForceReleaseByID releases a lock regardless of owner, but only while the row
// with the given ID still holds it, so an administrator who was shown one lock
// cannot delete a different lock taken since. When nothing is deleted the lock
// is re-read, so the caller learns whether none is held (ErrLockNotFound) or a
// different row holds it (a *LockReplacedError, which matches ErrLockReplaced
// and names that row).
func (s *lockStore) ForceReleaseByID(ctx context.Context, id int64, database, dbType string) error {
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	result, err := s.db.ExecContext(ctx, `
		DELETE FROM locks
		WHERE database_name = ? AND database_type = ? AND id = ?
	`, database, dbType, id)
	if err != nil {
		return fmt.Errorf("force release lock row %d for %s/%s: %w", id, database, dbType, err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected force releasing lock row %d for %s/%s: %w", id, database, dbType, err)
	}
	if rowsAffected > 0 {
		return nil
	}

	current, err := s.Get(ctx, database, dbType)
	if err != nil {
		return fmt.Errorf("read lock after force release of row %d affected no rows for %s/%s: %w",
			id, database, dbType, err)
	}
	if current == nil {
		return storage.ErrLockNotFound
	}
	return &storage.LockReplacedError{LockID: id, HeldLockID: current.ID, HeldOwner: current.Owner}
}

// Get returns a lock by database name and type, or nil if not found.
func (s *lockStore) Get(ctx context.Context, database, dbType string) (*storage.Lock, error) {
	database = storage.CanonicalKey(database)
	dbType = storage.CanonicalKey(dbType)
	row := s.db.QueryRowContext(ctx, `
		SELECT `+lockColumns+`
		FROM locks
		WHERE database_name = ? AND database_type = ?
	`, database, dbType)

	lock, err := scanLock(row)
	if err != nil {
		return nil, fmt.Errorf("get lock for %s/%s: %w", database, dbType, err)
	}
	return lock, nil
}

// List returns all active locks.
func (s *lockStore) List(ctx context.Context) ([]*storage.Lock, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+lockColumns+`
		FROM locks
		ORDER BY created_at DESC
	`)
	if err != nil {
		return nil, fmt.Errorf("query all locks: %w", err)
	}
	defer utils.CloseAndLog(rows)

	locks, err := scanRows(rows, scanLockInto)
	if err != nil {
		return nil, fmt.Errorf("read all locks: %w", err)
	}
	return locks, nil
}

// Update touches updated_at to mark lock liveness. The touch is owner-scoped,
// like every other lock mutator: a process whose lock was force-released and
// re-acquired by another owner must not keep the new owner's row looking
// alive, so it gets ErrLockNotOwned instead of a silent success.
//
// RowsAffected==0 is ambiguous and must not be read as "the lock does not
// exist". Under MySQL's default changed-rows semantics, a matched row reports
// zero affected rows when updated_at already equals NOW() — which happens when
// Update runs twice within the same one-second DATETIME tick. The lock still
// exists in that case, so the touch has succeeded. To distinguish that from a
// genuinely missing lock or an ownership change, re-read the row and return
// ErrLockNotFound when it is gone or ErrLockNotOwned when another owner holds
// it.
func (s *lockStore) Update(ctx context.Context, lock *storage.Lock) error {
	canonicalizeLock(lock)
	result, err := s.db.ExecContext(ctx, `
		UPDATE locks
		SET updated_at = NOW()
		WHERE database_name = ? AND database_type = ? AND `+s.dialect.BinaryEquals("owner")+`
	`, lock.DatabaseName, lock.DatabaseType, lock.Owner)
	if err != nil {
		return fmt.Errorf("touch lock for %s/%s: %w", lock.DatabaseName, lock.DatabaseType, err)
	}
	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read rows affected touching lock for %s/%s: %w",
			lock.DatabaseName, lock.DatabaseType, err)
	}
	if rowsAffected > 0 {
		return nil
	}

	current, getErr := s.Get(ctx, lock.DatabaseName, lock.DatabaseType)
	if getErr != nil {
		return fmt.Errorf("read lock after touch affected no rows for %s/%s: %w",
			lock.DatabaseName, lock.DatabaseType, getErr)
	}
	if current == nil {
		return storage.ErrLockNotFound
	}
	if current.Owner != lock.Owner {
		return storage.ErrLockNotOwned
	}
	return nil
}

// GetByPR returns all locks associated with a PR.
func (s *lockStore) GetByPR(ctx context.Context, repo string, pr int) ([]*storage.Lock, error) {
	repo = storage.CanonicalKey(repo)
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+lockColumns+`
		FROM locks
		WHERE repository = ? AND pull_request = ?
	`, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("query locks for %s#%d: %w", repo, pr, err)
	}
	defer utils.CloseAndLog(rows)

	locks, err := scanRows(rows, scanLockInto)
	if err != nil {
		return nil, fmt.Errorf("read locks for %s#%d: %w", repo, pr, err)
	}
	return locks, nil
}

// scanLock scans a single lock row, returning nil if not found.
func scanLock(row *sql.Row) (*storage.Lock, error) {
	lock, err := scanLockInto(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return lock, err
}

// scanLockInto scans lock data from any scanner (Row or Rows).
func scanLockInto(s scanner) (*storage.Lock, error) {
	var lock storage.Lock
	var acquiredBy sql.NullString
	var acquiredByGroups []byte
	var disclosedCopies []byte

	err := s.Scan(
		&lock.ID, &lock.DatabaseName, &lock.DatabaseType,
		&lock.Repository, &lock.PullRequest, &lock.Owner,
		&lock.PendingPlanID, &lock.DisclosedCopyDiscard, &disclosedCopies,
		&acquiredBy, &acquiredByGroups,
		&lock.CreatedAt, &lock.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("scan lock row: %w", err)
	}

	if len(disclosedCopies) > 0 {
		if err := json.Unmarshal(disclosedCopies, &lock.DisclosedCopies); err != nil {
			return nil, fmt.Errorf("unmarshal disclosed_copies for lock %s/%s owner=%s: %w",
				lock.DatabaseName, lock.DatabaseType, lock.Owner, err)
		}
	}

	acquirer, err := lockAcquirerFromColumns(&lock, acquiredBy, acquiredByGroups)
	if err != nil {
		return nil, err
	}
	lock.Acquirer = acquirer
	return &lock, nil
}

// lockAcquirerFromColumns rebuilds the acquirer from its stored columns. A row
// carrying operator groups but no subject was not written by
// encodeLockAcquirer, so it is reported rather than read as either answer.
func lockAcquirerFromColumns(lock *storage.Lock, acquiredBy sql.NullString, acquiredByGroups []byte) (*storage.LockAcquirer, error) {
	if !acquiredBy.Valid {
		if len(acquiredByGroups) > 0 {
			return nil, fmt.Errorf("lock %s/%s owner=%s records acquirer operator groups without an acquirer",
				lock.DatabaseName, lock.DatabaseType, lock.Owner)
		}
		return nil, nil
	}
	acquirer := &storage.LockAcquirer{Subject: acquiredBy.String}
	if len(acquiredByGroups) > 0 {
		if err := json.Unmarshal(acquiredByGroups, &acquirer.OperatorGroups); err != nil {
			return nil, fmt.Errorf("unmarshal acquired_by_operator_groups for lock %s/%s owner=%s: %w",
				lock.DatabaseName, lock.DatabaseType, lock.Owner, err)
		}
	}
	return acquirer, nil
}
