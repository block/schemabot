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
// to report it, the copy its DROP moved, read from the target under the server
// lock with SettlePendingDrop. Every path that settles a task without a poll
// goes through it: a resume or a lost-work settlement that finds the change
// already landed, a stop or cancel the engine answers with "already
// completed", the stops, cancels and halts that record tasks without a final
// snapshot, every failure the drive records (markTaskFailed), and the conflict
// check's settlement of a stale task. The table is gone by then, so no later
// poll will name the copy that holds its data.
//
// A task that settles to cancelled or failed ends its apply's move for good,
// so its settle is final: a move that has not run is fenced and can never land
// after the apply settled. Any other settle resumes, and writes no fence, so a
// stopped apply's moves still run when it starts again.
//
// A read that fails keeps the task open, since a task must never close without
// the copy that holds its table's data, and fails every later task of the same
// settle at that one point rather than reading again.
type quarantineCopies struct {
	c *LocalClient
	// apply is the apply whose moves are read. When the settle has no apply
	// in scope it is read from the first task's apply.
	apply *storage.Apply
	// failed is the first failed read, returned to every later task of the
	// settle rather than read again.
	failed error
}

// quarantineCopiesFor starts the quarantine reads of one settle. apply may be
// nil when the settle holds only task rows.
func (c *LocalClient) quarantineCopiesFor(apply *storage.Apply) *quarantineCopies {
	return &quarantineCopies{c: c, apply: apply}
}

// settleModeFor returns how a task settling to settlesTo reads its move: final
// when the task ends its apply's move for good, resume otherwise.
func settleModeFor(settlesTo string) engine.PendingDropSettleMode {
	if state.IsState(settlesTo, state.Task.Cancelled) || state.IsState(settlesTo, state.Task.Failed) {
		return engine.PendingDropSettleFinal
	}
	return engine.PendingDropSettleResume
}

// recordOn puts the copy this apply moved from the task's table on a DROP task
// about to settle to settlesTo. A task that is not a DROP, already records its
// copies, or never started has nothing to read.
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
	if q.failed != nil {
		return q.failed
	}
	result, err := q.settle(ctx, quarantine, task, settleModeFor(settlesTo))
	if err != nil {
		q.failed = err
		return err
	}
	attrs := append(task.LogAttrs(), "apply_id", q.apply.ApplyIdentifier, "settles_to", settlesTo, "fenced", result.Fenced)
	switch result.Outcome {
	case engine.PendingDropSettleMoved:
		task.MovedCopies = []engine.MovedCopy{movedCopyOf(result.Copy)}
		c.logger.Info("recorded the copy a DROP moved on its task, which settles without a poll", attrs...)
	case engine.PendingDropSettleNeverMoved:
		if state.IsState(settlesTo, state.Task.Completed) {
			c.logger.Warn("DROP task settling completed without a poll has no copy from this apply; the target says its move never ran, so the task records none", attrs...)
		} else {
			c.logger.Info("DROP task settling without a poll moved no copy; its move never ran", attrs...)
		}
	case engine.PendingDropSettleMissing:
		c.logger.Warn("DROP task settling without a poll records no copy: the copy and its source table are both gone from the target, outside SchemaBot", attrs...)
	default:
		err := fmt.Errorf("settle the move of DROP task %s on table %s: the engine reported outcome %d, which says nothing about the copy",
			task.TaskIdentifier, task.TableName, result.Outcome)
		q.failed = err
		return err
	}
	return nil
}

// settle reads what became of the task's move on its target, under the server
// lock. The drop ID and schema are the ones the move derived: the apply as the
// control plane that admitted it names it, the task's namespace for the ID,
// and the target's own schema for the table.
func (q *quarantineCopies) settle(ctx context.Context, quarantine engine.PendingDropQuarantine, task *storage.Task, mode engine.PendingDropSettleMode) (*engine.SettlePendingDropResult, error) {
	c := q.c
	if err := q.loadApply(ctx, task); err != nil {
		return nil, err
	}
	creds, err := c.credentialsForTask(task)
	if err != nil {
		return nil, fmt.Errorf("resolve credentials of task %s to settle the move of table %s: %w", task.TaskIdentifier, task.TableName, err)
	}
	physical, err := c.moveSchema(task, creds)
	if err != nil {
		return nil, fmt.Errorf("resolve the schema of task %s to settle the move of table %s: %w", task.TaskIdentifier, task.TableName, err)
	}
	origin := q.apply.GetOptions().OriginApplyIdentifier
	if origin == "" {
		origin = q.apply.ApplyIdentifier
	}
	var operationKey string
	if task.Shard != "" {
		operationKey = storage.ShardOperationKey(task.Namespace, task.Shard, task.TableName)
	}
	result, err := quarantine.SettlePendingDrop(ctx, &engine.SettlePendingDropRequest{
		Credentials:  creds,
		Database:     c.config.Database,
		Environment:  q.apply.Environment,
		SourceSchema: physical,
		SourceTable:  task.TableName,
		OperationKey: operationKey,
		DropID:       engine.PendingDropID(origin, task.Namespace, task.TableName),
		Mode:         mode,
		Record:       q.apply.GetOptions().MarkPendingDropCopies,
	})
	if err != nil {
		return nil, fmt.Errorf("settle the move of DROP task %s on %s.%s for database %s, whose table is already gone: %w",
			task.TaskIdentifier, physical, task.TableName, c.config.Database, err)
	}
	if result == nil {
		return nil, fmt.Errorf("settle the move of DROP task %s on %s.%s for database %s: the engine returned no result",
			task.TaskIdentifier, physical, task.TableName, c.config.Database)
	}
	return result, nil
}

// loadApply reads the apply of the settle's first task when the settle has
// none in scope.
// moveSchema returns the schema the task's move ran in on its target. A MySQL
// target connects each task through credentials resolved for its namespace,
// and the database that DSN names is where the move ran: a schema override's
// physical schema, or the database a target DSN binds whatever the namespace.
// Any other target runs the namespace in its physical schema.
func (c *LocalClient) moveSchema(task *storage.Task, creds *engine.Credentials) (string, error) {
	if usesPerNamespaceCredentials(c.config.Type) {
		database, err := mysqlDSNDatabase(creds.DSN)
		if err != nil {
			return "", fmt.Errorf("read the database task %s's MySQL DSN names: %w", task.TaskIdentifier, err)
		}
		if database != "" {
			return database, nil
		}
	}
	return c.physicalNamespace(task.Namespace)
}

func (q *quarantineCopies) loadApply(ctx context.Context, task *storage.Task) error {
	if q.apply != nil {
		return nil
	}
	apply, err := q.c.storage.Applies().Get(ctx, task.ApplyID)
	if err != nil {
		return fmt.Errorf("load the apply of task %s to record the copy its DROP of table %s moved: %w",
			task.TaskIdentifier, task.TableName, err)
	}
	if apply == nil {
		return fmt.Errorf("load the apply of task %s to record the copy its DROP of table %s moved: %w",
			task.TaskIdentifier, task.TableName, storage.ErrApplyNotFound)
	}
	q.apply = apply
	return nil
}

// movedCopyOf returns the copy a settle found as the task records it.
func movedCopyOf(copied engine.PendingDrop) engine.MovedCopy {
	return engine.MovedCopy{
		SourceSchema:     copied.SourceSchema,
		SourceTable:      copied.SourceTable,
		QuarantineSchema: copied.QuarantineSchema,
		QuarantineTable:  copied.Table,
		DropID:           copied.DropID,
		QuarantinedAt:    copied.QuarantinedAt,
	}
}
