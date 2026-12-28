// artifact_releases.go implements ArtifactReleaseStore, the artifact releases
// that left a constraint on a live table.
package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
)

const artifactReleaseColumns = `apply_id, apply_operation_id, deployment, outcome, status, remaining, attempts, last_error,
	claim_token, next_attempt_at, completed_at, created_at, updated_at`

// artifactReleaseStore implements storage.ArtifactReleaseStore.
type artifactReleaseStore struct {
	db         *rebindDB
	dialect    Dialect
	locker     namedlock.Locker
	classifier ErrorClassifier
}

// artifactReleaseRetryLockName elects the one instance that claims an
// artifact release due a retry at a time. Instance-wide because the claim
// scans every target's releases.
const artifactReleaseRetryLockName = "schemabot_artifact_release_retry"

var artifactReleaseRetrySweep = strandedSweep{
	lockName: artifactReleaseRetryLockName,
	busy:     storage.ErrArtifactReleaseRetryBusy,
	subject:  "artifact releases due a retry",
}

// RecordPending inserts the operation's first pending release. A row the
// operation already has is kept as it is.
func (s *artifactReleaseStore) RecordPending(ctx context.Context, release *storage.ArtifactRelease, retryAfter time.Duration) (bool, error) {
	if release == nil || release.ApplyID == 0 {
		return false, fmt.Errorf("record pending artifact release: apply ID is required")
	}
	if release.Outcome == "" {
		return false, fmt.Errorf("record pending artifact release for apply %d: outcome is required", release.ApplyID)
	}
	if retryAfter < 0 {
		return false, fmt.Errorf("record pending artifact release for apply %d: retry delay %s is negative", release.ApplyID, retryAfter)
	}
	remaining, err := encodeReleaseConstraints(release.ApplyID, release.Remaining)
	if err != nil {
		return false, err
	}
	now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
	next := s.nextAttempt(retryAfter)
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO artifact_releases (apply_id, apply_operation_id, deployment, outcome, status, remaining, attempts, last_error, next_attempt_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, 1, ?, `+next+`, `+now+`)`,
		release.ApplyID, release.ApplyOperationID, release.Deployment, release.Outcome, storage.ArtifactReleasePending, remaining, nullString(release.LastError),
	)
	if s.classifier.IsDuplicateKey(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("record pending artifact release for apply %d operation %d: %w", release.ApplyID, release.ApplyOperationID, err)
	}
	return true, nil
}

// RecordRetry records the claimed retry's outcome while its claim still holds.
func (s *artifactReleaseStore) RecordRetry(ctx context.Context, claimed *storage.ArtifactRelease, remaining []storage.ReleaseConstraint, lastError string, retryAfter time.Duration) (bool, error) {
	if err := requireClaim(claimed, "record the retry of"); err != nil {
		return false, err
	}
	if retryAfter < 0 {
		return false, fmt.Errorf("record artifact release retry for apply %d operation %d: retry delay %s is negative", claimed.ApplyID, claimed.ApplyOperationID, retryAfter)
	}
	encoded, err := encodeReleaseConstraints(claimed.ApplyID, remaining)
	if err != nil {
		return false, err
	}
	now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
	// A retry follows a release that inspected the target, so an expired
	// row's outcome becomes the failed apply's: from here on it is that
	// release's retry, which every instance, older ones included, re-runs
	// and shows as a failed schema change's.
	res, err := s.db.ExecContext(ctx, `
		UPDATE artifact_releases
		SET remaining = ?, attempts = attempts + 1, last_error = ?, claim_token = NULL,
			outcome = CASE WHEN outcome = ? THEN ? ELSE outcome END,
			next_attempt_at = `+s.nextAttempt(retryAfter)+`, updated_at = `+now+`
		WHERE apply_id = ? AND apply_operation_id = ? AND status = ? AND claim_token = ?`,
		encoded, nullString(lastError), storage.ArtifactReleaseOutcomeExpired, storage.ArtifactReleaseOutcomeFailed,
		claimed.ApplyID, claimed.ApplyOperationID, storage.ArtifactReleasePending, claimed.ClaimToken)
	if err != nil {
		return false, fmt.Errorf("record artifact release retry for apply %d operation %d: %w", claimed.ApplyID, claimed.ApplyOperationID, err)
	}
	return rowsChanged(res, claimed, "retried")
}

// Settle moves the claimed pending row to status while its claim still holds.
func (s *artifactReleaseStore) Settle(ctx context.Context, claimed *storage.ArtifactRelease, status storage.ArtifactReleaseStatus, reason string) (bool, error) {
	if err := requireClaim(claimed, "settle"); err != nil {
		return false, err
	}
	// A completed release left nothing. An abandoned one keeps the claimed
	// row's constraints, which the caller may have extended with ones its
	// release found before it stopped.
	var remaining []storage.ReleaseConstraint
	switch status {
	case storage.ArtifactReleaseCompleted:
	case storage.ArtifactReleaseAbandoned:
		remaining = claimed.Remaining
	default:
		return false, fmt.Errorf("settle artifact release for apply %d operation %d: status %q is not a settled status", claimed.ApplyID, claimed.ApplyOperationID, status)
	}
	encoded, err := encodeReleaseConstraints(claimed.ApplyID, remaining)
	if err != nil {
		return false, err
	}
	now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
	res, err := s.db.ExecContext(ctx, `
		UPDATE artifact_releases
		SET status = ?, remaining = ?, last_error = ?, claim_token = NULL, completed_at = `+now+`, updated_at = `+now+`
		WHERE apply_id = ? AND apply_operation_id = ? AND status = ? AND claim_token = ?`,
		status, encoded, nullString(reason), claimed.ApplyID, claimed.ApplyOperationID, storage.ArtifactReleasePending, claimed.ClaimToken)
	if err != nil {
		return false, fmt.Errorf("settle artifact release for apply %d operation %d as %s: %w", claimed.ApplyID, claimed.ApplyOperationID, status, err)
	}
	return rowsChanged(res, claimed, "settled")
}

// ClaimNext claims the longest-due pending row under the retry election, so
// the read and the claim are never interleaved with another instance's.
func (s *artifactReleaseStore) ClaimNext(ctx context.Context, hold time.Duration) (*storage.ArtifactRelease, error) {
	if hold <= 0 {
		return nil, fmt.Errorf("claim the next artifact release due a retry: hold must be positive, got %s", hold)
	}
	claimed, err := reapUnderElection(ctx, s.db, s.locker, artifactReleaseRetrySweep, func(ctx context.Context) ([]*storage.ArtifactRelease, error) {
		due, err := s.nextDue(ctx)
		if err != nil || due == nil {
			return nil, err
		}
		token := uuid.NewString()
		now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
		res, err := s.db.ExecContext(ctx, `
			UPDATE artifact_releases
			SET claim_token = ?, next_attempt_at = `+s.nextAttempt(hold)+`, updated_at = `+now+`
			WHERE apply_id = ? AND apply_operation_id = ? AND status = ? AND next_attempt_at <= `+now,
			token, due.ApplyID, due.ApplyOperationID, storage.ArtifactReleasePending)
		if err != nil {
			return nil, fmt.Errorf("claim artifact release for apply %d operation %d for %s: %w", due.ApplyID, due.ApplyOperationID, hold, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("count claimed artifact release rows for apply %d operation %d: %w", due.ApplyID, due.ApplyOperationID, err)
		}
		if n == 0 {
			// A retry still running from an earlier claim settled the row or
			// moved its next attempt out after it was read, so it is no
			// longer due.
			return nil, nil
		}
		due.ClaimToken = token
		return []*storage.ArtifactRelease{due}, nil
	})
	if err != nil || len(claimed) == 0 {
		return nil, err
	}
	return claimed[0], nil
}

// ClaimOwed claims one operation's uninspected expired release. The single
// conditional UPDATE is the claim, so it needs no election: it cannot
// interleave with ClaimNext's claim of the same row, since whichever UPDATE
// runs second finds the row held and changes nothing.
func (s *artifactReleaseStore) ClaimOwed(ctx context.Context, applyID, applyOperationID int64, hold time.Duration) (*storage.ArtifactRelease, error) {
	if hold <= 0 {
		return nil, fmt.Errorf("claim apply %d operation %d's owed artifact release: hold must be positive, got %s", applyID, applyOperationID, hold)
	}
	token := uuid.NewString()
	now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
	res, err := s.db.ExecContext(ctx, `
		UPDATE artifact_releases
		SET claim_token = ?, next_attempt_at = `+s.nextAttempt(hold)+`, updated_at = `+now+`
		WHERE apply_id = ? AND apply_operation_id = ? AND status = ? AND outcome = ? AND attempts = 0
			AND (claim_token IS NULL OR next_attempt_at <= `+now+`)`,
		token, applyID, applyOperationID, storage.ArtifactReleasePending, storage.ArtifactReleaseOutcomeExpired)
	if err != nil {
		return nil, fmt.Errorf("claim apply %d operation %d's owed artifact release for %s: %w", applyID, applyOperationID, hold, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("count claimed owed artifact release rows for apply %d operation %d: %w", applyID, applyOperationID, err)
	}
	if n == 0 {
		return nil, nil
	}
	claimed, err := scanArtifactRelease(s.db.QueryRowContext(ctx, `
		SELECT `+artifactReleaseColumns+`
		FROM artifact_releases
		WHERE apply_id = ? AND apply_operation_id = ? AND claim_token = ?`, applyID, applyOperationID, token))
	if err != nil {
		return nil, fmt.Errorf("read apply %d operation %d's claimed owed artifact release: %w", applyID, applyOperationID, err)
	}
	return claimed, nil
}

// nextDue returns the pending row whose next attempt has been due the
// longest, or nil when none is due.
func (s *artifactReleaseStore) nextDue(ctx context.Context) (*storage.ArtifactRelease, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+artifactReleaseColumns+`
		FROM artifact_releases
		WHERE status = ? AND next_attempt_at <= `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		ORDER BY next_attempt_at, apply_id, apply_operation_id
		LIMIT 1`, storage.ArtifactReleasePending)
	release, err := scanArtifactRelease(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query the next artifact release due a retry: %w", err)
	}
	return release, nil
}

// ListByApply returns the apply's rows, by operation.
func (s *artifactReleaseStore) ListByApply(ctx context.Context, applyID int64) ([]*storage.ArtifactRelease, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+artifactReleaseColumns+`
		FROM artifact_releases
		WHERE apply_id = ?
		ORDER BY apply_operation_id`, applyID)
	if err != nil {
		return nil, fmt.Errorf("list artifact releases for apply %d: %w", applyID, err)
	}
	defer utils.CloseAndLog(rows)

	releases, err := scanRows(rows, scanArtifactRelease)
	if err != nil {
		return nil, fmt.Errorf("read artifact releases for apply %d: %w", applyID, err)
	}
	return releases, nil
}

// nextAttempt is the SQL for after from now at the database's clock.
func (s *artifactReleaseStore) nextAttempt(after time.Duration) string {
	return nextAttemptSQL(s.dialect, after)
}

func nextAttemptSQL(dialect Dialect, after time.Duration) string {
	return dialect.RelativeTime(TimestampPrecisionDefault, AfterCurrentTime, LiteralIntervalAmount(uint64(after.Microseconds())), IntervalMicrosecond)
}

// owedReleaseKey is one apply operation an expiry failed a task of: the
// operation (0 for an apply without operations) and the deployment its
// release runs on.
type owedReleaseKey struct {
	applyID          int64
	applyOperationID int64
	deployment       string
}

// settledTasks names the tasks an expiry settled: those whose scopeColumn, a
// column of the tasks table aliased t, is one of ids.
type settledTasks struct {
	dialect     Dialect
	scopeColumn string
	ids         []any
}

// commitOwingReleases records the releases an expiry owes as the last write
// of its transaction and commits it. Writing them last leaves the expiry's
// lock order as it was, and the releases and the settlement commit together
// or not at all, so a crash cannot settle an apply without owing its release.
func commitOwingReleases(ctx context.Context, tx *rebindTx, settled settledTasks) error {
	if err := insertOwedReleases(ctx, tx, settled); err != nil {
		return err
	}
	return tx.Commit()
}

// insertOwedReleases records, in the expiry's own transaction, the release
// owed for each operation that has a failed task among the settled tasks.
// The row carries no constraint, since nothing has inspected the target,
// and waits out ExpiredReleaseGrace so the instance that ran the expiry can
// release first. An operation that already has a release keeps it as it is,
// and the insert never fails the expiry: a duplicate key would abort the
// whole PostgreSQL transaction, so the conflict is skipped in SQL.
func insertOwedReleases(ctx context.Context, tx *rebindTx, settled settledTasks) error {
	rows, err := tx.QueryContext(ctx, `
		SELECT DISTINCT t.apply_id, COALESCE(t.apply_operation_id, 0), COALESCE(o.deployment, a.deployment)
		FROM tasks t
		JOIN applies a ON a.id = t.apply_id
		LEFT JOIN apply_operations o ON o.id = t.apply_operation_id
		WHERE t.state = ? AND `+settled.scopeColumn+` IN (`+placeholders(len(settled.ids))+`)`,
		append([]any{state.Task.Failed}, settled.ids...)...)
	if err != nil {
		return fmt.Errorf("find the operations an expiry owes a release: %w", err)
	}
	owed, err := scanRows(rows, func(row scanner) (owedReleaseKey, error) {
		var key owedReleaseKey
		return key, row.Scan(&key.applyID, &key.applyOperationID, &key.deployment)
	})
	utils.CloseAndLog(rows)
	if err != nil {
		return fmt.Errorf("read the operations an expiry owes a release: %w", err)
	}
	insert := settled.dialect.InsertIfAbsent([]string{"apply_id", "apply_operation_id"})
	for _, key := range owed {
		_, err := tx.ExecContext(ctx, `
			INSERT`+insert.Modifier+` INTO artifact_releases (apply_id, apply_operation_id, deployment, outcome, status, remaining, attempts, next_attempt_at, updated_at)
			VALUES (?, ?, ?, ?, ?, '[]', 0, `+nextAttemptSQL(settled.dialect, storage.ExpiredReleaseGrace)+`, `+settled.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`)`+insert.Suffix,
			key.applyID, key.applyOperationID, key.deployment, storage.ArtifactReleaseOutcomeExpired, storage.ArtifactReleasePending)
		if err != nil {
			return fmt.Errorf("record the release owed for apply %d operation %d: %w", key.applyID, key.applyOperationID, err)
		}
	}
	return nil
}

func requireClaim(claimed *storage.ArtifactRelease, action string) error {
	if claimed == nil || claimed.ApplyID == 0 {
		return fmt.Errorf("%s an artifact release: apply ID is required", action)
	}
	if claimed.ClaimToken == "" {
		return fmt.Errorf("%s apply %d operation %d's artifact release: only a claimed release carries the token its writes require", action, claimed.ApplyID, claimed.ApplyOperationID)
	}
	return nil
}

func rowsChanged(res sql.Result, claimed *storage.ArtifactRelease, action string) (bool, error) {
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count %s artifact release rows for apply %d operation %d: %w", action, claimed.ApplyID, claimed.ApplyOperationID, err)
	}
	return n > 0, nil
}

func encodeReleaseConstraints(applyID int64, constraints []storage.ReleaseConstraint) (string, error) {
	if constraints == nil {
		return "[]", nil
	}
	encoded, err := json.Marshal(constraints)
	if err != nil {
		return "", fmt.Errorf("encode remaining constraints of apply %d's artifact release: %w", applyID, err)
	}
	return string(encoded), nil
}

func scanArtifactRelease(row scanner) (*storage.ArtifactRelease, error) {
	var release storage.ArtifactRelease
	var status string
	var remaining []byte
	var lastError, claimToken sql.NullString
	var completedAt sql.NullTime
	if err := row.Scan(&release.ApplyID, &release.ApplyOperationID, &release.Deployment, &release.Outcome, &status, &remaining,
		&release.Attempts, &lastError, &claimToken, &release.NextAttemptAt, &completedAt, &release.CreatedAt, &release.UpdatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		return nil, fmt.Errorf("scan artifact release: %w", err)
	}
	release.Status = storage.ArtifactReleaseStatus(status)
	if err := json.Unmarshal(remaining, &release.Remaining); err != nil {
		return nil, fmt.Errorf("decode remaining constraints of apply %d's artifact release: %w", release.ApplyID, err)
	}
	release.LastError = lastError.String
	release.ClaimToken = claimToken.String
	if completedAt.Valid {
		release.CompletedAt = &completedAt.Time
	}
	return &release, nil
}
