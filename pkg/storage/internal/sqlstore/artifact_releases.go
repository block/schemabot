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

	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
)

const artifactReleaseColumns = `apply_id, outcome, status, remaining, attempts, last_error,
	next_attempt_at, completed_at, created_at, updated_at`

// artifactReleaseStore implements storage.ArtifactReleaseStore.
type artifactReleaseStore struct {
	db      *rebindDB
	dialect Dialect
	locker  namedlock.Locker
}

// artifactReleaseRetryLockName elects the one instance that claims artifact
// releases due a retry per pass. Instance-wide because the claim scans every
// target's releases.
const artifactReleaseRetryLockName = "schemabot_artifact_release_retry"

var artifactReleaseRetrySweep = strandedSweep{
	lockName: artifactReleaseRetryLockName,
	busy:     storage.ErrArtifactReleaseRetryBusy,
	subject:  "artifact releases due a retry",
}

// RecordPending upserts the apply's row as pending, counting the attempt and
// setting the next one retryAfter from now at the database's clock.
func (s *artifactReleaseStore) RecordPending(ctx context.Context, release *storage.ArtifactRelease, retryAfter time.Duration) error {
	if release == nil || release.ApplyID == 0 {
		return fmt.Errorf("record pending artifact release: apply ID is required")
	}
	if release.Outcome == "" {
		return fmt.Errorf("record pending artifact release for apply %d: outcome is required", release.ApplyID)
	}
	if retryAfter < 0 {
		return fmt.Errorf("record pending artifact release for apply %d: retry delay %s is negative", release.ApplyID, retryAfter)
	}
	remaining, err := json.Marshal(release.Remaining)
	if err != nil {
		return fmt.Errorf("encode remaining constraints of apply %d's artifact release: %w", release.ApplyID, err)
	}
	if release.Remaining == nil {
		remaining = []byte("[]")
	}
	now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
	next := s.dialect.RelativeTime(TimestampPrecisionDefault, AfterCurrentTime, LiteralIntervalAmount(uint64(retryAfter.Microseconds())), IntervalMicrosecond)
	upsert := s.dialect.UpsertClause(
		[]string{"apply_id"},
		[]UpsertAssignment{
			{Column: "outcome"},
			{Column: "status"},
			{Column: "remaining"},
			{Column: "attempts", Expr: "artifact_releases.attempts + 1"},
			{Column: "last_error"},
			{Column: "next_attempt_at", Expr: next},
			{Column: "completed_at", Expr: "NULL"},
			{Column: "updated_at", Expr: now},
		},
	)
	if _, err := s.db.ExecContext(ctx, `
		INSERT INTO artifact_releases (apply_id, outcome, status, remaining, attempts, last_error, next_attempt_at, updated_at)
		VALUES (?, ?, ?, ?, 1, ?, `+next+`, `+now+`)
		`+upsert,
		release.ApplyID, release.Outcome, storage.ArtifactReleasePending, string(remaining), nullString(release.LastError),
	); err != nil {
		return fmt.Errorf("record pending artifact release for apply %d: %w", release.ApplyID, err)
	}
	return nil
}

// Settle moves the apply's pending row to status.
func (s *artifactReleaseStore) Settle(ctx context.Context, applyID int64, status storage.ArtifactReleaseStatus, reason string) (bool, error) {
	remaining := "remaining"
	switch status {
	case storage.ArtifactReleaseCompleted:
		remaining = "'[]'"
	case storage.ArtifactReleaseAbandoned:
	default:
		return false, fmt.Errorf("settle artifact release for apply %d: status %q is not a settled status", applyID, status)
	}
	now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
	res, err := s.db.ExecContext(ctx, `
		UPDATE artifact_releases
		SET status = ?, remaining = `+remaining+`, last_error = ?, completed_at = `+now+`, updated_at = `+now+`
		WHERE apply_id = ? AND status = ?`,
		status, nullString(reason), applyID, storage.ArtifactReleasePending)
	if err != nil {
		return false, fmt.Errorf("settle artifact release for apply %d as %s: %w", applyID, status, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count settled artifact release rows for apply %d: %w", applyID, err)
	}
	return n > 0, nil
}

// ClaimDue returns the pending rows whose next attempt is due and moves each
// one's next attempt hold from now, under the retry election, so the claim
// and the move are never interleaved with another instance's.
func (s *artifactReleaseStore) ClaimDue(ctx context.Context, limit int, hold time.Duration) ([]*storage.ArtifactRelease, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("claim due artifact releases: limit must be positive, got %d", limit)
	}
	if hold <= 0 {
		return nil, fmt.Errorf("claim due artifact releases: hold must be positive, got %s", hold)
	}
	return reapUnderElection(ctx, s.db, s.locker, artifactReleaseRetrySweep, func(ctx context.Context) ([]*storage.ArtifactRelease, error) {
		due, err := s.listDue(ctx, limit)
		if err != nil {
			return nil, err
		}
		if len(due) == 0 {
			return nil, nil
		}
		args := []any{storage.ArtifactReleasePending}
		for _, release := range due {
			args = append(args, release.ApplyID)
		}
		now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
		next := s.dialect.RelativeTime(TimestampPrecisionDefault, AfterCurrentTime, LiteralIntervalAmount(uint64(hold.Microseconds())), IntervalMicrosecond)
		if _, err := s.db.ExecContext(ctx, `
			UPDATE artifact_releases
			SET next_attempt_at = `+next+`, updated_at = `+now+`
			WHERE status = ? AND apply_id IN (`+placeholders(len(due))+`)`, args...); err != nil {
			return nil, fmt.Errorf("hold %d claimed artifact releases for %s: %w", len(due), hold, err)
		}
		return due, nil
	})
}

// listDue returns the pending rows whose next attempt is due, the longest due
// first.
func (s *artifactReleaseStore) listDue(ctx context.Context, limit int) ([]*storage.ArtifactRelease, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+artifactReleaseColumns+`
		FROM artifact_releases
		WHERE status = ? AND next_attempt_at <= `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		ORDER BY next_attempt_at, apply_id
		LIMIT ?`, storage.ArtifactReleasePending, limit)
	if err != nil {
		return nil, fmt.Errorf("query due artifact releases: %w", err)
	}
	defer utils.CloseAndLog(rows)

	var releases []*storage.ArtifactRelease
	for rows.Next() {
		release, err := scanArtifactRelease(rows)
		if err != nil {
			return nil, err
		}
		releases = append(releases, release)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read due artifact releases: %w", err)
	}
	return releases, nil
}

// Get returns the apply's row, or nil when it has none.
func (s *artifactReleaseStore) Get(ctx context.Context, applyID int64) (*storage.ArtifactRelease, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+artifactReleaseColumns+` FROM artifact_releases WHERE apply_id = ?`, applyID)
	release, err := scanArtifactRelease(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get artifact release for apply %d: %w", applyID, err)
	}
	return release, nil
}

type artifactReleaseScanner interface {
	Scan(dest ...any) error
}

func scanArtifactRelease(row artifactReleaseScanner) (*storage.ArtifactRelease, error) {
	var release storage.ArtifactRelease
	var status string
	var remaining []byte
	var lastError sql.NullString
	var completedAt sql.NullTime
	if err := row.Scan(&release.ApplyID, &release.Outcome, &status, &remaining, &release.Attempts, &lastError,
		&release.NextAttemptAt, &completedAt, &release.CreatedAt, &release.UpdatedAt); err != nil {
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
	if completedAt.Valid {
		release.CompletedAt = &completedAt.Time
	}
	return &release, nil
}
