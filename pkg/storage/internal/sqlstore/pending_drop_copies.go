// pending_drop_copies.go records the copies a DROP TABLE task moved as
// pending drop rows, in the transaction that records the task's end, so a task
// is never recorded finished without the rows for what it moved.
package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// recordsPendingDropCopies reports whether a task write is the one that
// records a DROP TABLE task's end, which is where the copies it moved become
// pending drop rows.
func recordsPendingDropCopies(task *storage.Task) bool {
	return isDropTableTask(task) && state.IsTerminalTaskState(task.State)
}

// pendingDropOperation is the apply operation a task ran under: the
// deployment, target, and key that name one copy of a drop.
type pendingDropOperation struct {
	deployment   string
	target       string
	operationKey string
}

// recordPendingDropCopies writes a quarantined pending_drop_targets row for
// each copy the task moved, under the drop the copy belongs to. It reads the
// copies the task row holds after the write, so copies an earlier write
// recorded count even when this write carries none.
//
// Only the plane that admitted the apply holds its pending_drops rows, so a
// copy whose drop has no row here is one this plane does not track: a data
// plane's own apply, or an apply admitted before drops were recorded. Its
// deployment's cleaner keeps owning it.
//
// A copy's row admission wrote as expected becomes quarantined. A row that is
// already quarantined, or settled by a restore or a drop, is left as it is:
// the copy was recorded before, and a later write must not undo what a driver
// has since done to it.
func recordPendingDropCopies(ctx context.Context, tx *rebindTx, dialect Dialect, identity identityInserter, task *storage.Task) error {
	var stored []byte
	if err := tx.QueryRowContext(ctx, `SELECT moved_copies FROM tasks WHERE id = ?`, task.ID).Scan(&stored); err != nil {
		return fmt.Errorf("read the copies task %s moved: %w", task.TaskIdentifier, err)
	}
	copies, err := decodeMovedCopies(stored)
	if err != nil {
		return fmt.Errorf("read the copies task %s moved: %w", task.TaskIdentifier, err)
	}
	if len(copies) == 0 {
		slog.DebugContext(ctx, "finished DROP TABLE task moved no copy; no pending drop row to record",
			append(task.LogAttrs(), "task_state", task.State)...)
		return nil
	}
	if task.ApplyOperationID == nil {
		// Only the grouped create path records pending drops, and every
		// task it writes belongs to an operation.
		slog.DebugContext(ctx, "DROP TABLE task belongs to no apply operation, so its apply records no pending drops; its deployment's cleaner keeps the copies",
			append(task.LogAttrs(), "copies", len(copies))...)
		return nil
	}

	var op pendingDropOperation
	if err := tx.QueryRowContext(ctx, `SELECT deployment, target, operation_key FROM apply_operations WHERE id = ?`, *task.ApplyOperationID).
		Scan(&op.deployment, &op.target, &op.operationKey); err != nil {
		return fmt.Errorf("read the operation of task %s to record the copies it moved: %w", task.TaskIdentifier, err)
	}
	op.deployment = storage.CanonicalKey(op.deployment)

	var applyIdentifier string
	for _, moved := range copies {
		dropID := moved.DropID
		if dropID == "" {
			if applyIdentifier == "" {
				if err := tx.QueryRowContext(ctx, `SELECT apply_identifier FROM applies WHERE id = ?`, task.ApplyID).Scan(&applyIdentifier); err != nil {
					return fmt.Errorf("read the apply of task %s to name the drop of copy %s: %w", task.TaskIdentifier, moved.QuarantineTable, err)
				}
			}
			dropID = engine.PendingDropID(applyIdentifier, task.Namespace, task.TableName)
		}
		if err := recordPendingDropCopy(ctx, tx, dialect, identity, task, op, dropID, moved); err != nil {
			return err
		}
	}
	return nil
}

// recordPendingDropCopy writes one moved copy under the drop dropID names.
func recordPendingDropCopy(ctx context.Context, tx *rebindTx, dialect Dialect, identity identityInserter, task *storage.Task, op pendingDropOperation, dropID string, moved engine.MovedCopy) error {
	attrs := append(task.LogAttrs(),
		"drop_id", dropID,
		"operation_deployment", op.deployment,
		"target", op.target,
		"operation_key", op.operationKey,
		"source_schema", moved.SourceSchema,
		"quarantine_table", moved.QuarantineTable,
	)

	// Locking the drop row orders this write with a driver working on the
	// drop, which holds the same row while it writes the drop's copies.
	var pendingDropID int64
	err := tx.QueryRowContext(ctx, `SELECT id FROM pending_drops WHERE drop_identifier = ? AND apply_id = ? FOR UPDATE`, dropID, task.ApplyID).Scan(&pendingDropID)
	if errors.Is(err, sql.ErrNoRows) {
		slog.DebugContext(ctx, "this plane records no pending drop for the copy; its deployment's cleaner keeps it", attrs...)
		return nil
	}
	if err != nil {
		return fmt.Errorf("lock pending drop %s to record copy %s of task %s: %w", dropID, moved.QuarantineTable, task.TaskIdentifier, err)
	}

	var targetID int64
	var targetState, quarantineTable string
	err = tx.QueryRowContext(ctx, `
		SELECT id, state, quarantine_table FROM pending_drop_targets
		WHERE pending_drop_id = ? AND deployment = ? AND target = ? AND operation_key = ?`,
		pendingDropID, op.deployment, op.target, op.operationKey).Scan(&targetID, &targetState, &quarantineTable)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if _, err := identity.InsertID(ctx, tx, `
			INSERT INTO pending_drop_targets (pending_drop_id, deployment, target, operation_key, source_schema, quarantine_table, quarantined_at, state)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			pendingDropID, op.deployment, op.target, op.operationKey, moved.SourceSchema, moved.QuarantineTable,
			quarantinedAtValue(moved), storage.PendingDropTargetQuarantined); err != nil {
			return fmt.Errorf("insert copy %s of pending drop %s for task %s: %w", moved.QuarantineTable, dropID, task.TaskIdentifier, err)
		}
		slog.InfoContext(ctx, "recorded moved copy as a pending drop", attrs...)
		return nil
	case err != nil:
		return fmt.Errorf("read copy of pending drop %s on %s/%s for task %s: %w", dropID, op.deployment, op.target, task.TaskIdentifier, err)
	}

	if storage.PendingDropTargetState(targetState) != storage.PendingDropTargetExpected {
		if quarantineTable != moved.QuarantineTable {
			slog.WarnContext(ctx, "pending drop already records another copy for this operation; keeping the recorded one",
				append(attrs, "recorded_quarantine_table", quarantineTable, "recorded_state", targetState)...)
			return nil
		}
		slog.DebugContext(ctx, "moved copy already recorded as a pending drop", append(attrs, "recorded_state", targetState)...)
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE pending_drop_targets
		SET source_schema = ?, quarantine_table = ?, quarantined_at = ?, state = ?, updated_at = `+dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE id = ? AND state = ?`,
		moved.SourceSchema, moved.QuarantineTable, quarantinedAtValue(moved), storage.PendingDropTargetQuarantined,
		targetID, storage.PendingDropTargetExpected); err != nil {
		return fmt.Errorf("record copy %s of pending drop %s for task %s: %w", moved.QuarantineTable, dropID, task.TaskIdentifier, err)
	}
	slog.InfoContext(ctx, "recorded moved copy as a pending drop", attrs...)
	return nil
}

// quarantinedAtValue is the copy's quarantine time for a write, or NULL when
// the engine could not tell it.
func quarantinedAtValue(moved engine.MovedCopy) sql.NullTime {
	if moved.QuarantinedAt.IsZero() {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: moved.QuarantinedAt.UTC(), Valid: true}
}
