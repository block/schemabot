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

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/ddl"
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

// openDropTaskIDs reads the IDs of the open DROP TABLE tasks that hold moved
// copies among the tasks scope selects. A write that ends tasks in bulk reads
// them first, in its own transaction, so it can record their copies after it
// ends them. scope is a condition on the tasks table and scopeArgs its
// arguments.
func openDropTaskIDs(ctx context.Context, tx *rebindTx, scope string, scopeArgs ...any) ([]int64, error) {
	args := append([]any{ddl.StatementTypeToOp(ddl.StatementDropTable)}, stringArgs(state.TerminalTaskStates)...)
	args = append(args, scopeArgs...)
	rows, err := tx.QueryContext(ctx, fmt.Sprintf(`
		SELECT id FROM tasks
		WHERE ddl_action = ? AND state NOT IN (%s) AND moved_copies IS NOT NULL AND %s
		ORDER BY id`, placeholders(len(state.TerminalTaskStates)), scope), args...)
	if err != nil {
		return nil, fmt.Errorf("read open DROP TABLE tasks with moved copies: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scan open DROP TABLE task with moved copies: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read open DROP TABLE tasks with moved copies: %w", err)
	}
	return ids, nil
}

// recordCopiesOfEndedTasks records the copies of each listed task that the
// transaction has ended, so a write that ends tasks outside Update records
// what they moved in the same transaction. A listed task the write left open
// records nothing: its end, when it comes, records its copies.
func recordCopiesOfEndedTasks(ctx context.Context, tx *rebindTx, dialect Dialect, identity identityInserter, taskIDs []int64) error {
	if len(taskIDs) == 0 {
		return nil
	}
	args := make([]any, len(taskIDs))
	for i, id := range taskIDs {
		args[i] = id
	}
	rows, err := tx.QueryContext(ctx, fmt.Sprintf(`SELECT `+taskColumns+` FROM tasks WHERE id IN (%s) ORDER BY id`, placeholders(len(taskIDs))), args...)
	if err != nil {
		return fmt.Errorf("read %d ended tasks to record the copies they moved: %w", len(taskIDs), err)
	}
	// The rows close before the copies are recorded, because the recording
	// queries run on the same transaction connection.
	tasks, err := scanTasks(rows)
	utils.CloseAndLog(rows)
	if err != nil {
		return fmt.Errorf("read %d ended tasks to record the copies they moved: %w", len(taskIDs), err)
	}
	for _, task := range tasks {
		if !recordsPendingDropCopies(task) {
			slog.DebugContext(ctx, "DROP TABLE task is still open after the write; its end records its copies",
				append(task.LogAttrs(), "task_state", task.State)...)
			continue
		}
		if err := recordPendingDropCopies(ctx, tx, dialect, identity, task); err != nil {
			return fmt.Errorf("end task %d (%s): %w", task.ID, task.TaskIdentifier, err)
		}
	}
	return nil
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
// plane's own apply, or an apply admitted before drops were recorded, and no
// control plane expires it.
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
		slog.DebugContext(ctx, "DROP TABLE task belongs to no apply operation, so its apply records no pending drops and nothing expires its copies",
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

// recordsAnotherCopy reports whether a recorded copy, named by its quarantine
// namespace and table, is not the moved one. A copy recorded before its
// namespace was kept has only its table to compare.
func recordsAnotherCopy(recordedNamespace, recordedTable string, moved engine.MovedCopy) bool {
	if recordedTable != moved.QuarantineTable {
		return true
	}
	return recordedNamespace != "" && recordedNamespace != moved.QuarantineNamespace
}

// recordPendingDropCopy writes one moved copy under the drop dropID names.
func recordPendingDropCopy(ctx context.Context, tx *rebindTx, dialect Dialect, identity identityInserter, task *storage.Task, op pendingDropOperation, dropID string, moved engine.MovedCopy) error {
	attrs := append(task.LogAttrs(),
		"drop_id", dropID,
		"operation_deployment", op.deployment,
		"target", op.target,
		"operation_key", op.operationKey,
		"source_namespace", moved.SourceNamespace,
		"quarantine_namespace", moved.QuarantineNamespace,
		"quarantine_table", moved.QuarantineTable,
	)

	// Locking the drop row orders this write with a driver working on the
	// drop, which holds the same row while it writes the drop's copies.
	var pendingDropID int64
	err := tx.QueryRowContext(ctx, `SELECT id FROM pending_drops WHERE drop_identifier = ? AND apply_id = ? FOR UPDATE`, dropID, task.ApplyID).Scan(&pendingDropID)
	if errors.Is(err, sql.ErrNoRows) {
		return logUnrecordedCopy(ctx, tx, task, moved, attrs)
	}
	if err != nil {
		return fmt.Errorf("lock pending drop %s to record copy %s of task %s: %w", dropID, moved.QuarantineTable, task.TaskIdentifier, err)
	}

	// The copy row is read FOR UPDATE so its state is the committed one, not
	// the snapshot an earlier read in this transaction took.
	var targetID int64
	var targetState, quarantineNamespace, quarantineTable string
	err = tx.QueryRowContext(ctx, `
		SELECT id, state, quarantine_namespace, quarantine_table FROM pending_drop_targets
		WHERE pending_drop_id = ? AND deployment = ? AND target = ? AND operation_key = ?
		FOR UPDATE`,
		pendingDropID, op.deployment, op.target, op.operationKey).Scan(&targetID, &targetState, &quarantineNamespace, &quarantineTable)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		if _, err := identity.InsertID(ctx, tx, `
			INSERT INTO pending_drop_targets (pending_drop_id, deployment, target, operation_key, source_schema, quarantine_namespace, quarantine_table,
				quarantined_at, state)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			pendingDropID, op.deployment, op.target, op.operationKey, moved.SourceNamespace, moved.QuarantineNamespace, moved.QuarantineTable,
			quarantinedAtValue(moved), storage.PendingDropTargetQuarantined); err != nil {
			return fmt.Errorf("insert copy %s of pending drop %s for task %s: %w", moved.QuarantineTable, dropID, task.TaskIdentifier, err)
		}
		slog.InfoContext(ctx, "recorded moved copy as a pending drop", attrs...)
		return nil
	case err != nil:
		return fmt.Errorf("read copy of pending drop %s on %s/%s for task %s: %w", dropID, op.deployment, op.target, task.TaskIdentifier, err)
	}

	if storage.PendingDropTargetState(targetState) != storage.PendingDropTargetExpected {
		if recordsAnotherCopy(quarantineNamespace, quarantineTable, moved) {
			slog.WarnContext(ctx, "pending drop already records another copy for this operation; keeping the recorded one",
				append(attrs, "recorded_quarantine_namespace", quarantineNamespace, "recorded_quarantine_table", quarantineTable,
					"recorded_state", targetState)...)
			return nil
		}
		slog.DebugContext(ctx, "moved copy already recorded as a pending drop", append(attrs, "recorded_state", targetState)...)
		return nil
	}
	result, err := tx.ExecContext(ctx, `
		UPDATE pending_drop_targets
		SET source_schema = ?, quarantine_namespace = ?, quarantine_table = ?, quarantined_at = ?, state = ?,
			updated_at = `+dialect.CurrentTimestamp(TimestampPrecisionDefault)+`
		WHERE id = ? AND state = ?`,
		moved.SourceNamespace, moved.QuarantineNamespace, moved.QuarantineTable, quarantinedAtValue(moved), storage.PendingDropTargetQuarantined,
		targetID, storage.PendingDropTargetExpected)
	if err != nil {
		return fmt.Errorf("record copy %s of pending drop %s for task %s: %w", moved.QuarantineTable, dropID, task.TaskIdentifier, err)
	}
	landed, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("read the result of recording copy %s of pending drop %s for task %s: %w", moved.QuarantineTable, dropID, task.TaskIdentifier, err)
	}
	if landed == 0 {
		// The row is locked and read expected above, so the guarded write
		// cannot miss it. A miss means the copy is not recorded, and the task's
		// end must not land without it.
		return fmt.Errorf("record copy %s of pending drop %s for task %s: the copy row left expected under its lock", moved.QuarantineTable, dropID, task.TaskIdentifier)
	}
	slog.InfoContext(ctx, "recorded moved copy as a pending drop", attrs...)
	return nil
}

// logUnrecordedCopy logs a copy whose drop has no pending_drops row on this
// plane. An apply that records no drops is the expected case. An apply that
// records other drops but none under this copy's drop ID means the engine
// named the drop differently from admission, so the copy goes untracked.
func logUnrecordedCopy(ctx context.Context, tx *rebindTx, task *storage.Task, moved engine.MovedCopy, attrs []any) error {
	var recorded int64
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM pending_drops WHERE apply_id = ?`, task.ApplyID).Scan(&recorded); err != nil {
		return fmt.Errorf("count the pending drops of task %s's apply to place copy %s: %w", task.TaskIdentifier, moved.QuarantineTable, err)
	}
	if recorded == 0 {
		slog.DebugContext(ctx, "this plane records no pending drop for the copy, so it does not expire it", attrs...)
		return nil
	}
	slog.WarnContext(ctx, "the apply records pending drops but none under the copy's drop ID, so the copy is not tracked and nothing expires it",
		append(attrs, "apply_pending_drops", recorded)...)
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
