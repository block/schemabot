package tern

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/ddl"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// recordTaskMovedCopies puts the copies a progress poll reports on the task
// whose statement moved them, so the task row records which tables in pending
// drops hold its data. A poll that reports none leaves the task's recorded
// copies alone: storage keeps them, and the engine reports the copies of the
// running attempt only.
//
// A sequential drive runs one statement per engine call, so every copy the
// poll reports is its task's. A grouped drive runs several, and each task takes
// the copies of its own table; see copiesOfTaskTable.
func recordTaskMovedCopies(logger *slog.Logger, task *storage.Task, copies []engine.MovedCopy, groupedPoll bool) {
	if len(copies) == 0 {
		return
	}
	if groupedPoll {
		copies = copiesOfTaskTable(logger, task, copies)
		if len(copies) == 0 {
			return
		}
	}
	task.MovedCopies = copies
}

// copiesOfTaskTable returns the copies whose source is the task's table,
// spelled exactly as the task spells it: a server that keeps table names case
// sensitive holds `orders` and `Orders` as two tables, each with its own task.
// Copies of one table name moved from more than one schema are told apart by
// the task's namespace; when none of them comes from the task's namespace the
// task takes none, since giving it another schema's copy would record data
// SchemaBot holds against the wrong table.
func copiesOfTaskTable(logger *slog.Logger, task *storage.Task, copies []engine.MovedCopy) []engine.MovedCopy {
	var ofTable []engine.MovedCopy
	schemas := map[string]struct{}{}
	for _, c := range copies {
		if c.SourceTable == task.TableName {
			ofTable = append(ofTable, c)
			schemas[c.SourceSchema] = struct{}{}
		}
	}
	if len(schemas) <= 1 {
		return ofTable
	}
	var ofNamespace []engine.MovedCopy
	for _, c := range ofTable {
		if c.SourceSchema == task.Namespace {
			ofNamespace = append(ofNamespace, c)
		}
	}
	if len(ofNamespace) == 0 {
		logger.Warn("engine reported copies of the task's table moved from several schemas and none from the task's namespace; the task records none of them",
			append(task.LogAttrs(), "copies_of_table", len(ofTable))...)
	}
	return ofNamespace
}

// quarantineCopies records, on a DROP task that closes without an engine poll
// to report it, the copy its DROP moved, read from the target's quarantine.
// Every path that settles a task without a poll goes through it: a resume or a
// lost-work settlement that finds the change already landed, a stop or cancel
// the engine answers with "already completed", and the stops, cancels and
// halts that record tasks without a final snapshot. The table is gone by then,
// so no later poll will name the copy that holds its data.
//
// One settle shares one quarantineCopies, so the quarantine is listed at most
// once however many tasks the settle closes, and a failed read fails the
// settle at that one point. A read that fails keeps the task open, since a
// task must never close without the copy that holds its table's data.
type quarantineCopies struct {
	c *LocalClient
	// applyIdentifier names the apply whose copies are taken. When the settle
	// has no apply in scope it is read from the first task's apply.
	applyIdentifier string
	listed          bool
	ofApply         []engine.MovedCopy
	// listErr is the failed read, returned to every later task of the
	// settle rather than read again.
	listErr error
}

// quarantineCopiesFor starts the quarantine reads of one settle. apply may be
// nil when the settle holds only task rows.
func (c *LocalClient) quarantineCopiesFor(apply *storage.Apply) *quarantineCopies {
	q := &quarantineCopies{c: c}
	if apply != nil {
		q.applyIdentifier = apply.ApplyIdentifier
	}
	return q
}

// recordOn puts the copies this apply moved from the task's table on a DROP
// task about to settle to settlesTo. A task that is not a DROP, already records
// its copies, or never started has nothing to read. Only copies that exist and
// that this apply moved are taken, each matched to the task's table as a
// grouped poll matches them.
func (q *quarantineCopies) recordOn(ctx context.Context, task *storage.Task, settlesTo string) error {
	c := q.c
	if ddl.OpToStatementType(task.DDLAction) != ddl.StatementDropTable {
		return nil
	}
	if len(task.MovedCopies) > 0 {
		c.logger.Debug("DROP task settling without a poll already records its copies",
			append(task.LogAttrs(), "settles_to", settlesTo, "copies", len(task.MovedCopies))...)
		return nil
	}
	if state.IsState(task.State, state.Task.Pending) {
		c.logger.Debug("DROP task settling without a poll never started, so it moved no copy",
			append(task.LogAttrs(), "settles_to", settlesTo)...)
		return nil
	}
	quarantine, ok := c.getEngine().(engine.PendingDropQuarantine)
	if !ok {
		c.logger.Debug("DROP task settling without a poll has no quarantine to read copies from; the engine drops tables outright",
			append(task.LogAttrs(), "settles_to", settlesTo)...)
		return nil
	}
	if pendingDropsDisabled(c.config.Metadata) {
		c.logger.Debug("DROP task settling without a poll records no copies: the pending drops quarantine is off for this database",
			append(task.LogAttrs(), "settles_to", settlesTo)...)
		return nil
	}
	if err := q.list(ctx, quarantine, task); err != nil {
		return err
	}
	copies := copiesOfTaskTable(c.logger, task, q.ofApply)
	if len(copies) == 0 {
		if state.IsState(settlesTo, state.Task.Completed) {
			c.logger.Warn("DROP task settling completed without a poll has no copy in the quarantine from this apply; the task records none",
				append(task.LogAttrs(), "apply_id", q.applyIdentifier)...)
		} else {
			c.logger.Debug("DROP task settling without a poll has no copy in the quarantine from this apply; its DROP did not land",
				append(task.LogAttrs(), "apply_id", q.applyIdentifier, "settles_to", settlesTo)...)
		}
		return nil
	}
	task.MovedCopies = copies
	c.logger.Info("recorded the copies a DROP moved on its task, which settles without a poll",
		append(task.LogAttrs(), "apply_id", q.applyIdentifier, "settles_to", settlesTo, "copies", len(copies))...)
	return nil
}

// list reads the quarantine once and keeps the copies this apply moved.
func (q *quarantineCopies) list(ctx context.Context, quarantine engine.PendingDropQuarantine, task *storage.Task) error {
	if q.listed {
		return nil
	}
	if q.listErr != nil {
		return q.listErr
	}
	q.listErr = q.read(ctx, quarantine, task)
	if q.listErr != nil {
		return q.listErr
	}
	q.listed = true
	return nil
}

func (q *quarantineCopies) read(ctx context.Context, quarantine engine.PendingDropQuarantine, task *storage.Task) error {
	c := q.c
	if q.applyIdentifier == "" {
		apply, err := c.storage.Applies().Get(ctx, task.ApplyID)
		if err != nil {
			return fmt.Errorf("load the apply of task %s to record the copy its DROP of table %s moved: %w",
				task.TaskIdentifier, task.TableName, err)
		}
		if apply == nil {
			return fmt.Errorf("load the apply of task %s to record the copy its DROP of table %s moved: %w",
				task.TaskIdentifier, task.TableName, storage.ErrApplyNotFound)
		}
		q.applyIdentifier = apply.ApplyIdentifier
	}
	drops, err := quarantine.ListPendingDrops(ctx, c.credentials())
	if err != nil {
		return fmt.Errorf("read the pending drops of database %s to record the copy of task %s, whose table %s is already gone: %w",
			c.config.Database, task.TaskIdentifier, task.TableName, err)
	}
	for _, drop := range drops {
		if drop.ApplyIdentifier != q.applyIdentifier {
			continue
		}
		q.ofApply = append(q.ofApply, engine.MovedCopy{
			SourceSchema:     drop.SourceSchema,
			SourceTable:      drop.SourceTable,
			QuarantineSchema: drop.QuarantineSchema,
			QuarantineTable:  drop.Table,
			DropID:           drop.DropID,
			QuarantinedAt:    drop.QuarantinedAt,
		})
	}
	return nil
}
