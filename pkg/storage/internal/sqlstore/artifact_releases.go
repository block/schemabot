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
	res, err := s.db.ExecContext(ctx, `
		UPDATE artifact_releases
		SET remaining = ?, attempts = attempts + 1, last_error = ?, claim_token = NULL,
			next_attempt_at = `+s.nextAttempt(retryAfter)+`, updated_at = `+now+`
		WHERE apply_id = ? AND apply_operation_id = ? AND status = ? AND claim_token = ?`,
		encoded, nullString(lastError), claimed.ApplyID, claimed.ApplyOperationID, storage.ArtifactReleasePending, claimed.ClaimToken)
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
	remaining := "remaining"
	switch status {
	case storage.ArtifactReleaseCompleted:
		remaining = "'[]'"
	case storage.ArtifactReleaseAbandoned:
	default:
		return false, fmt.Errorf("settle artifact release for apply %d operation %d: status %q is not a settled status", claimed.ApplyID, claimed.ApplyOperationID, status)
	}
	now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
	res, err := s.db.ExecContext(ctx, `
		UPDATE artifact_releases
		SET status = ?, remaining = `+remaining+`, last_error = ?, claim_token = NULL, completed_at = `+now+`, updated_at = `+now+`
		WHERE apply_id = ? AND apply_operation_id = ? AND status = ? AND claim_token = ?`,
		status, nullString(reason), claimed.ApplyID, claimed.ApplyOperationID, storage.ArtifactReleasePending, claimed.ClaimToken)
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
			WHERE apply_id = ? AND apply_operation_id = ? AND status = ?`,
			token, due.ApplyID, due.ApplyOperationID, storage.ArtifactReleasePending)
		if err != nil {
			return nil, fmt.Errorf("claim artifact release for apply %d operation %d for %s: %w", due.ApplyID, due.ApplyOperationID, hold, err)
		}
		n, err := res.RowsAffected()
		if err != nil {
			return nil, fmt.Errorf("count claimed artifact release rows for apply %d operation %d: %w", due.ApplyID, due.ApplyOperationID, err)
		}
		if n == 0 {
			// Every write to a pending row is a claim under this election or
			// a claimed retry's outcome, which settles it or moves its next
			// attempt out, so a due row that changed under the election is
			// no longer due.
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

	var releases []*storage.ArtifactRelease
	for rows.Next() {
		release, err := scanArtifactRelease(rows)
		if err != nil {
			return nil, fmt.Errorf("list artifact releases for apply %d: %w", applyID, err)
		}
		releases = append(releases, release)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read artifact releases for apply %d: %w", applyID, err)
	}
	return releases, nil
}

// nextAttempt is the SQL for after from now at the database's clock.
func (s *artifactReleaseStore) nextAttempt(after time.Duration) string {
	return s.dialect.RelativeTime(TimestampPrecisionDefault, AfterCurrentTime, LiteralIntervalAmount(uint64(after.Microseconds())), IntervalMicrosecond)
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

type artifactReleaseScanner interface {
	Scan(dest ...any) error
}

func scanArtifactRelease(row artifactReleaseScanner) (*storage.ArtifactRelease, error) {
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
