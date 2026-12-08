// pending_drops.go implements PendingDropStore, SchemaBot's index of the
// tables it moved into a target's pending drops database.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/spirit/pkg/utils"
)

// pendingDropsSweepLockName elects the one instance that sweeps pending drops
// at a time. Instance-wide because a pass reads every target's quarantine.
const pendingDropsSweepLockName = "schemabot_pending_drops_sweep"

var pendingDropsSweep = strandedSweep{
	lockName: pendingDropsSweepLockName,
	busy:     storage.ErrPendingDropsSweepBusy,
	subject:  "pending drops",
}

const pendingDropColumns = `drop_identifier, apply_id, database_name, database_type, environment, deployment, target,
	quarantine_table, source_schema, source_table, reason, state, quarantined_at, restored_at, restored_by,
	created_at, updated_at`

// pendingDropStore implements storage.PendingDropStore.
type pendingDropStore struct {
	db         *rebindDB
	dialect    Dialect
	locker     namedlock.Locker
	classifier ErrorClassifier
}

// Sweep runs pass under the pending drops sweep election. The election saves
// the fleet from reading every quarantine once per instance. It is not what
// keeps a drop safe: that is the deployment's own checks under the target's
// cleanup lock.
func (s *pendingDropStore) Sweep(ctx context.Context, pass func(context.Context) error) error {
	_, err := reapUnderElection(ctx, s.db, s.locker, pendingDropsSweep, func(ctx context.Context) ([]struct{}, error) {
		return nil, pass(ctx)
	})
	return err
}

// Record inserts the drop ID's row. A row the ID already has is kept as it is.
func (s *pendingDropStore) Record(ctx context.Context, drop *storage.PendingDrop) (bool, error) {
	if err := validatePendingDrop(drop); err != nil {
		return false, err
	}
	database := storage.CanonicalKey(drop.Database)
	databaseType := storage.CanonicalKey(drop.DatabaseType)
	environment := storage.CanonicalKey(drop.Environment)
	deployment := storage.CanonicalKey(drop.Deployment)
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO pending_drops (drop_identifier, apply_id, database_name, database_type, environment, deployment, target,
			quarantine_table, source_schema, source_table, reason, state, quarantined_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`)`,
		drop.DropIdentifier, drop.ApplyID, database, databaseType, environment, deployment, drop.Target,
		drop.QuarantineTable, drop.SourceSchema, drop.SourceTable, drop.Reason, storage.PendingDropQuarantined, drop.QuarantinedAt.UTC(),
	)
	if s.classifier.IsDuplicateKey(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("record pending drop %s (%s.%s as %s) for apply %d: %w",
			drop.DropIdentifier, drop.SourceSchema, drop.SourceTable, drop.QuarantineTable, drop.ApplyID, err)
	}
	return true, nil
}

// validatePendingDrop refuses a row that could not be found or restored from.
func validatePendingDrop(drop *storage.PendingDrop) error {
	if drop == nil || drop.DropIdentifier == "" {
		return fmt.Errorf("record pending drop: drop ID is required")
	}
	if drop.ApplyID == 0 {
		return fmt.Errorf("record pending drop %s: apply ID is required", drop.DropIdentifier)
	}
	if drop.Database == "" || drop.DatabaseType == "" || drop.Environment == "" {
		return fmt.Errorf("record pending drop %s: database, database type and environment are required", drop.DropIdentifier)
	}
	if drop.Target == "" {
		return fmt.Errorf("record pending drop %s: the target that holds the table is required", drop.DropIdentifier)
	}
	if drop.QuarantineTable == "" || drop.SourceSchema == "" || drop.SourceTable == "" {
		return fmt.Errorf("record pending drop %s: the quarantine table and the table it was moved from are required", drop.DropIdentifier)
	}
	if drop.Reason == "" {
		return fmt.Errorf("record pending drop %s: reason is required", drop.DropIdentifier)
	}
	if drop.QuarantinedAt.IsZero() {
		return fmt.Errorf("record pending drop %s: quarantine time is required", drop.DropIdentifier)
	}
	return nil
}

// Get returns the drop ID's row, or nil when there is none.
func (s *pendingDropStore) Get(ctx context.Context, dropID string) (*storage.PendingDrop, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT `+pendingDropColumns+`
		FROM pending_drops
		WHERE drop_identifier = ?`, dropID)
	drop, err := scanPendingDrop(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get pending drop %s: %w", dropID, err)
	}
	return drop, nil
}

// ListByApply returns the apply's rows in the order they were recorded.
func (s *pendingDropStore) ListByApply(ctx context.Context, applyID int64) ([]*storage.PendingDrop, error) {
	drops, err := s.list(ctx, `WHERE apply_id = ?`, applyID)
	if err != nil {
		return nil, fmt.Errorf("list pending drops for apply %d: %w", applyID, err)
	}
	return drops, nil
}

// ListQuarantinedOnTarget returns the quarantined rows of one execution
// target in the order they were recorded.
func (s *pendingDropStore) ListQuarantinedOnTarget(ctx context.Context, environment, deployment, target string) ([]*storage.PendingDrop, error) {
	drops, err := s.list(ctx, `WHERE environment = ? AND deployment = ? AND target = ? AND state = ?`,
		storage.CanonicalKey(environment), storage.CanonicalKey(deployment), target, storage.PendingDropQuarantined)
	if err != nil {
		return nil, fmt.Errorf("list quarantined pending drops on %s/%s/%s: %w", environment, deployment, target, err)
	}
	return drops, nil
}

// list returns the rows the where clause selects, oldest move first.
func (s *pendingDropStore) list(ctx context.Context, where string, args ...any) ([]*storage.PendingDrop, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT `+pendingDropColumns+`
		FROM pending_drops
		`+where+`
		ORDER BY quarantined_at, id`, args...)
	if err != nil {
		return nil, fmt.Errorf("query pending drops: %w", err)
	}
	defer utils.CloseAndLog(rows)

	var drops []*storage.PendingDrop
	for rows.Next() {
		drop, err := scanPendingDrop(rows)
		if err != nil {
			return nil, err
		}
		drops = append(drops, drop)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read pending drops: %w", err)
	}
	return drops, nil
}

// MarkRestored moves the drop ID's quarantined row to restored.
func (s *pendingDropStore) MarkRestored(ctx context.Context, dropID, restoredBy string) (bool, error) {
	if dropID == "" {
		return false, fmt.Errorf("mark pending drop restored: drop ID is required")
	}
	now := s.dialect.CurrentTimestamp(TimestampPrecisionDefault)
	res, err := s.db.ExecContext(ctx, `
		UPDATE pending_drops
		SET state = ?, restored_at = `+now+`, restored_by = ?, updated_at = `+now+`
		WHERE drop_identifier = ? AND state IN (?, ?)`,
		storage.PendingDropRestored, restoredBy, dropID, storage.PendingDropQuarantined, storage.PendingDropMissing)
	if err != nil {
		return false, fmt.Errorf("mark pending drop %s restored by %s: %w", dropID, restoredBy, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count pending drop rows marked restored for %s: %w", dropID, err)
	}
	return n > 0, nil
}

// MarkDropped moves the drop ID's quarantined row to dropped.
func (s *pendingDropStore) MarkDropped(ctx context.Context, dropID string) (bool, error) {
	return s.markGone(ctx, dropID, storage.PendingDropDropped)
}

// MarkMissing moves the drop ID's quarantined row to missing.
func (s *pendingDropStore) MarkMissing(ctx context.Context, dropID string) (bool, error) {
	return s.markGone(ctx, dropID, storage.PendingDropMissing)
}

// markGone moves a quarantined row to a state that says the copy left the
// target. A row in any other state is left as it is.
func (s *pendingDropStore) markGone(ctx context.Context, dropID string, state storage.PendingDropState) (bool, error) {
	if dropID == "" {
		return false, fmt.Errorf("mark pending drop %s: drop ID is required", state)
	}
	res, err := s.db.ExecContext(ctx, `
		UPDATE pending_drops
		SET state = ?, updated_at = `+s.dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE drop_identifier = ? AND state = ?`,
		state, dropID, storage.PendingDropQuarantined)
	if err != nil {
		return false, fmt.Errorf("mark pending drop %s %s: %w", dropID, state, err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count pending drop rows marked %s for %s: %w", state, dropID, err)
	}
	return n > 0, nil
}

type pendingDropScanner interface {
	Scan(dest ...any) error
}

func scanPendingDrop(row pendingDropScanner) (*storage.PendingDrop, error) {
	var drop storage.PendingDrop
	var state string
	var restoredAt sql.NullTime
	if err := row.Scan(&drop.DropIdentifier, &drop.ApplyID, &drop.Database, &drop.DatabaseType, &drop.Environment, &drop.Deployment, &drop.Target,
		&drop.QuarantineTable, &drop.SourceSchema, &drop.SourceTable, &drop.Reason, &state, &drop.QuarantinedAt, &restoredAt, &drop.RestoredBy,
		&drop.CreatedAt, &drop.UpdatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
		return nil, fmt.Errorf("scan pending drop: %w", err)
	}
	drop.State = storage.PendingDropState(state)
	if restoredAt.Valid {
		drop.RestoredAt = &restoredAt.Time
	}
	return &drop, nil
}
