package tern

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/ddl"

	"github.com/block/schemabot/pkg/engine"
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

// recoverTaskMovedCopies records on a DROP task the copies an earlier attempt
// moved, read from the target's quarantine, for a resume that settles the task
// without replaying its DROP: the table is already gone, so no engine poll
// will report the copy. Only copies that exist and that this apply moved are
// taken, each matched to the task's table as a grouped poll matches them. A
// quarantine that cannot be read fails the resume, so a task never closes
// without the copy that holds its table's data.
func (c *LocalClient) recoverTaskMovedCopies(ctx context.Context, apply *storage.Apply, task *storage.Task) error {
	if ddl.OpToStatementType(task.DDLAction) != ddl.StatementDropTable {
		return nil
	}
	if len(task.MovedCopies) > 0 {
		c.logger.Debug("DROP task settled by the resume re-plan already records its copies",
			append(task.LogAttrs(), "copies", len(task.MovedCopies))...)
		return nil
	}
	quarantine, ok := c.getEngine().(engine.PendingDropQuarantine)
	if !ok {
		c.logger.Debug("DROP task settled by the resume re-plan has no quarantine to read copies from; the engine drops tables outright",
			task.LogAttrs()...)
		return nil
	}
	if pendingDropsDisabled(c.config.Metadata) {
		c.logger.Debug("DROP task settled by the resume re-plan records no copies: the pending drops quarantine is off for this database",
			task.LogAttrs()...)
		return nil
	}
	drops, err := quarantine.ListPendingDrops(ctx, c.credentials())
	if err != nil {
		return fmt.Errorf("read the pending drops of database %s to record the copy of task %s, whose table %s is already gone: %w",
			c.config.Database, task.TaskIdentifier, task.TableName, err)
	}
	var ofApply []engine.MovedCopy
	for _, drop := range drops {
		if drop.ApplyIdentifier != apply.ApplyIdentifier {
			continue
		}
		ofApply = append(ofApply, engine.MovedCopy{
			SourceSchema:     drop.SourceSchema,
			SourceTable:      drop.SourceTable,
			QuarantineSchema: drop.QuarantineSchema,
			QuarantineTable:  drop.Table,
			DropID:           drop.DropID,
		})
	}
	copies := copiesOfTaskTable(c.logger, task, ofApply)
	if len(copies) == 0 {
		c.logger.Warn("DROP task settled by the resume re-plan has no copy in the quarantine from this apply; the task records none",
			task.LogAttrs()...)
		return nil
	}
	task.MovedCopies = copies
	c.logger.Info("recorded the copies an earlier attempt moved on a DROP task the resume re-plan settles",
		append(task.LogAttrs(), "copies", len(copies))...)
	return nil
}
