package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/ddl"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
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
// snapshot, every failure the drive records (markTaskFailed), the conflict
// check's settlement of a stale task, and a drive that adopts the engine's
// terminal outcome. The table is gone by then, so no later poll will name the
// copy that holds its data.
//
// A settle runs in two steps around the task's guarded write, so a writer
// whose lease or absence guard is refused changes nothing on the target.
// recordOn runs before the write and only reads: it puts a landed copy on the
// task and writes neither a fence nor a recorded mark. afterWrite runs once
// the write has landed and makes the settle's changes. A task that settled to
// cancelled or failed ends its apply's move for good, so a move that has not
// run is fenced and can never land after the apply settled. A copy the apply
// marks recorded is marked. Any other settle writes nothing, so a stopped
// apply's moves still run when it starts again.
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
	// owed holds, by task identifier, what afterWrite must do once the
	// task's write lands.
	owed map[string]owedSettle
}

// owedSettle is the change a settle makes on the target after its task's
// write landed.
type owedSettle struct {
	// settlesTo is the state the task settled to.
	settlesTo string
	// fence is a move that had not run when the task was read, so it is
	// fenced. Otherwise the copy that landed is marked recorded.
	fence bool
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
// about to settle to settlesTo. It only reads the target: what the settle
// writes there waits for afterWrite. A task that already records its copies,
// of any statement, owes their mark if the settle ends it. A task that is not a
// DROP or never started has nothing to read.
func (q *quarantineCopies) recordOn(ctx context.Context, task *storage.Task, settlesTo string) error {
	c := q.c
	delete(q.owed, task.TaskIdentifier)
	if len(task.MovedCopies) > 0 {
		// A DROP's poll or an earlier settle put them there, or a release
		// preserved a cancelled schema change's copies on the task.
		c.logger.Debug("task settling without a poll already records its copies",
			append(task.LogAttrs(), "settles_to", settlesTo, "copies", len(task.MovedCopies))...)
		q.oweMark(task, settlesTo)
		return nil
	}
	if ddl.OpToStatementType(task.DDLAction) != ddl.StatementDropTable {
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
	result, err := q.settle(ctx, quarantine, task, engine.PendingDropSettleResume, false)
	if err != nil {
		q.failed = err
		return err
	}
	attrs := append(task.LogAttrs(), "apply_id", q.apply.ApplyIdentifier, "settles_to", settlesTo)
	switch result.Outcome {
	case engine.PendingDropSettleMoved:
		task.MovedCopies = []engine.MovedCopy{movedCopyOf(result.Copy)}
		c.logger.Info("recorded the copy a DROP moved on its task, which settles without a poll", attrs...)
		q.oweMark(task, settlesTo)
	case engine.PendingDropSettleNeverMoved:
		if state.IsState(settlesTo, state.Task.Completed) {
			c.logger.Warn("DROP task settling completed without a poll has no copy from this apply; the target says its move never ran, so the task records none", attrs...)
		} else {
			c.logger.Info("DROP task settling without a poll moved no copy; its move never ran", attrs...)
		}
		if settleModeFor(settlesTo) == engine.PendingDropSettleFinal {
			q.owe(task, owedSettle{settlesTo: settlesTo, fence: true})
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

// oweMark records that the copies a task names are marked once its write
// lands, when that write ends the task. The control plane records a task's
// copies only once the task ends, so a copy marked earlier, by a stop, would
// have no record while the cleaners skip it, and nothing would expire it.
// Whether the apply marks at all is read after the write; see marksCopies.
func (q *quarantineCopies) oweMark(task *storage.Task, settlesTo string) {
	if !state.IsTerminalTaskState(settlesTo) {
		q.c.logger.Debug("DROP task's settle does not end it, so its copies stay unmarked until it ends",
			append(task.LogAttrs(), "settles_to", settlesTo)...)
		return
	}
	if _, ok := q.c.getEngine().(engine.PendingDropQuarantine); !ok {
		q.c.logger.Debug("DROP task names copies but the engine has no quarantine to mark them in",
			append(task.LogAttrs(), "settles_to", settlesTo)...)
		return
	}
	q.owe(task, owedSettle{settlesTo: settlesTo})
}

// markPolledCopies marks the copies a progress poll reported on a DROP task
// once the poll's write has ended the task, as afterWrite does for a task that
// settles without a poll. The task names its copies by then, so a copy is
// never marked while no task names it. prevState is the task's state before
// the write: a task that had already ended was marked when it ended, and a
// later poll that repeats its state marks nothing. A copy that cannot be
// marked stays unmarked, with the cleaners.
func (c *LocalClient) markPolledCopies(ctx context.Context, apply *storage.Apply, task *storage.Task, prevState string) {
	if ddl.OpToStatementType(task.DDLAction) != ddl.StatementDropTable {
		c.logger.Debug("task is not a DROP, so its poll moved no copy to mark", task.LogAttrs()...)
		return
	}
	if state.IsTerminalTaskState(prevState) {
		c.logger.Debug("DROP task had already ended before this poll, so its copies were marked when it ended",
			append(task.LogAttrs(), "prev_state", prevState)...)
		return
	}
	if len(task.MovedCopies) == 0 {
		c.logger.Debug("DROP task's poll reported no copies, so there is nothing to mark",
			append(task.LogAttrs(), "task_state", task.State)...)
		return
	}
	q := c.quarantineCopiesFor(apply)
	q.oweMark(task, task.State)
	if err := q.afterWrite(ctx, task); err != nil {
		c.logger.Warn("DROP task ended with its copies recorded, but they could not be marked; they stay unmarked, and the cleaners expire them",
			append(task.LogAttrs(), "task_state", task.State, "error", err)...)
	}
}

// owe records that the task's write must be followed by afterWrite.
func (q *quarantineCopies) owe(task *storage.Task, owed owedSettle) {
	if q.owed == nil {
		q.owed = map[string]owedSettle{}
	}
	q.owed[task.TaskIdentifier] = owed
}

// afterWrite makes the changes recordOn's read left for after the task's write
// landed: it fences a move that has not run on a task that settled to
// cancelled or failed, and marks a landed copy recorded when the apply asks
// for that. A move that landed between the two reads has its copy written on
// the settled task before the copy is marked, so a copy is never marked
// recorded while no task names it. The caller has already settled the task,
// so an error here leaves the move unfenced or the copy unmarked, and the
// caller logs it.
func (q *quarantineCopies) afterWrite(ctx context.Context, task *storage.Task) error {
	owed, ok := q.owed[task.TaskIdentifier]
	if !ok {
		return nil
	}
	delete(q.owed, task.TaskIdentifier)
	quarantine, ok := q.c.getEngine().(engine.PendingDropQuarantine)
	if !ok {
		return fmt.Errorf("DROP task %s on table %s settled to %s but its settle cannot finish: the engine has no pending drops quarantine",
			task.TaskIdentifier, task.TableName, owed.settlesTo)
	}
	if owed.fence {
		landed, err := q.fence(ctx, quarantine, task, owed.settlesTo)
		if err != nil {
			return err
		}
		if !landed {
			return nil
		}
	}
	if err := q.loadApply(ctx, task); err != nil {
		return err
	}
	if !q.marksCopies() {
		return nil
	}
	return q.markRecorded(ctx, quarantine, task, owed.settlesTo)
}

// marksCopies reports whether this settle marks the copies it records as
// recorded. The control plane that admitted the apply asks for it when its
// drivers expire recorded copies, but a driver's drop runs under this data
// plane's expiry policy. A data plane that drops none, or does not say,
// refuses every one of those drops, and the cleaners skip a marked copy, so
// it leaves the copy unmarked for the cleaners rather than strand it.
func (q *quarantineCopies) marksCopies() bool {
	if q.apply == nil || !q.apply.GetOptions().MarkPendingDropCopies {
		return false
	}
	switch expiry := q.c.pendingDropsExpiry(); expiry {
	case ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS, ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DRY_RUN:
		return true
	default:
		q.c.logger.Info("the control plane expires the copies this apply moves, but this data plane drops no expired copy, so they stay unmarked and the cleaners expire them",
			append(q.apply.LogAttrs(), "expiry", expiry.String())...)
		return false
	}
}

// fence settles the move of a task that ended its apply's move for good, in
// final mode and without marking anything: a move that has not run is fenced.
// It reports whether the move had landed after all, in which case the copy is
// written on the settled task.
func (q *quarantineCopies) fence(ctx context.Context, quarantine engine.PendingDropQuarantine, task *storage.Task, settledTo string) (bool, error) {
	c := q.c
	result, err := q.settle(ctx, quarantine, task, engine.PendingDropSettleFinal, false)
	if err != nil {
		return false, fmt.Errorf("DROP task %s on table %s settled to %s but its move, which had not run, could not be fenced and stays unfenced: %w",
			task.TaskIdentifier, task.TableName, settledTo, err)
	}
	attrs := append(task.LogAttrs(), "apply_id", q.apply.ApplyIdentifier, "settled_to", settledTo, "fenced", result.Fenced)
	switch result.Outcome {
	case engine.PendingDropSettleMoved:
		task.MovedCopies = []engine.MovedCopy{movedCopyOf(result.Copy)}
		if err := c.storage.Tasks().Update(ctx, task); err != nil {
			task.MovedCopies = nil
			return false, fmt.Errorf("record the copy %s.%s that DROP task %s moved after its task settled; the copy stays unmarked, with the cleaners: %w",
				result.Copy.QuarantineSchema, result.Copy.Table, task.TaskIdentifier, err)
		}
		c.logger.Warn("a DROP's move landed between its task's read and its settled write; recorded the copy on the settled task", attrs...)
		return true, nil
	case engine.PendingDropSettleNeverMoved:
		c.logger.Info("fenced the move of a DROP task that settled before its move ran; the move can no longer land", attrs...)
		return false, nil
	case engine.PendingDropSettleMissing:
		c.logger.Warn("a settled DROP task's copy and source table are both gone from the target, outside SchemaBot; nothing is fenced", attrs...)
		return false, nil
	default:
		return false, fmt.Errorf("fence the move of DROP task %s on table %s: the engine reported outcome %d, which says nothing about the copy",
			task.TaskIdentifier, task.TableName, result.Outcome)
	}
}

// markRecorded marks every copy a settled task records as recorded, for a
// control plane that expires recorded copies itself. Each copy is settled
// under its own drop: a DROP's copy holds the task's table, and a copy a
// release preserved holds a table the task's schema change made. A copy that
// cannot be marked does not keep the others from being marked.
func (q *quarantineCopies) markRecorded(ctx context.Context, quarantine engine.PendingDropQuarantine, task *storage.Task, settledTo string) error {
	var errs []error
	for _, copied := range task.MovedCopies {
		if err := q.markCopyRecorded(ctx, quarantine, task, copied, settledTo); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// markCopyRecorded marks one copy the settled task records as recorded.
func (q *quarantineCopies) markCopyRecorded(ctx context.Context, quarantine engine.PendingDropQuarantine, task *storage.Task, copied engine.MovedCopy, settledTo string) error {
	attrs := append(task.LogAttrs(), "apply_id", q.apply.ApplyIdentifier, "settled_to", settledTo,
		"quarantine_table", copied.QuarantineTable, "drop_id", copied.DropID)
	if copied.DropID == "" {
		q.c.logger.Info("a copy the task records names no drop, so no control plane records it; it stays unmarked, with the cleaners", attrs...)
		return nil
	}
	result, err := q.settleCopy(ctx, quarantine, task, copied)
	if err != nil {
		return fmt.Errorf("task %s settled to %s but its copy %s.%s could not be marked recorded and stays with the cleaners: %w",
			task.TaskIdentifier, settledTo, copied.QuarantineSchema, copied.QuarantineTable, err)
	}
	switch result.Outcome {
	case engine.PendingDropSettleMoved:
		q.c.logger.Info("marked a copy a settled task records as recorded", attrs...)
		return nil
	case engine.PendingDropSettleMissing:
		q.c.logger.Warn("a copy a settled task records is gone from the target, outside SchemaBot; nothing is marked", attrs...)
		return nil
	default:
		return fmt.Errorf("mark copy %s.%s of task %s as recorded: the engine reported outcome %d where the task records a landed copy",
			copied.QuarantineSchema, copied.QuarantineTable, task.TaskIdentifier, result.Outcome)
	}
}

// settleCopy marks a copy the task records, by the drop and source table the
// copy names, in resume mode so nothing is fenced.
func (q *quarantineCopies) settleCopy(ctx context.Context, quarantine engine.PendingDropQuarantine, task *storage.Task, copied engine.MovedCopy) (*engine.SettlePendingDropResult, error) {
	c := q.c
	if err := q.loadApply(ctx, task); err != nil {
		return nil, err
	}
	creds, err := c.credentialsForTask(task)
	if err != nil {
		return nil, fmt.Errorf("resolve credentials of task %s to mark copy %s: %w", task.TaskIdentifier, copied.QuarantineTable, err)
	}
	var operationKey string
	if task.Shard != "" {
		operationKey = storage.ShardOperationKey(task.Namespace, task.Shard, task.TableName)
	}
	result, err := quarantine.SettlePendingDrop(ctx, &engine.SettlePendingDropRequest{
		Credentials:  creds,
		Database:     c.config.Database,
		Environment:  q.apply.Environment,
		SourceSchema: copied.SourceSchema,
		SourceTable:  copied.SourceTable,
		OperationKey: operationKey,
		DropID:       copied.DropID,
		Mode:         engine.PendingDropSettleResume,
		Record:       true,
	})
	if err != nil {
		return nil, fmt.Errorf("mark copy %s.%s of %s.%s for task %s on database %s: %w",
			copied.QuarantineSchema, copied.QuarantineTable, copied.SourceSchema, copied.SourceTable, task.TaskIdentifier, c.config.Database, err)
	}
	if result == nil {
		return nil, fmt.Errorf("mark copy %s.%s of %s.%s for task %s on database %s: the engine returned no result",
			copied.QuarantineSchema, copied.QuarantineTable, copied.SourceSchema, copied.SourceTable, task.TaskIdentifier, c.config.Database)
	}
	return result, nil
}

// settle reads what became of the task's move on its target, under the server
// lock. The drop ID and schema are the ones the move derived: the apply as the
// control plane that admitted it names it, the task's namespace for the ID,
// and the target's own schema for the table. A resume read without record
// changes nothing on the target.
func (q *quarantineCopies) settle(ctx context.Context, quarantine engine.PendingDropQuarantine, task *storage.Task, mode engine.PendingDropSettleMode, record bool) (*engine.SettlePendingDropResult, error) {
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
		Record:       record,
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

// loadApply reads the apply of the settle's first task when the settle has
// none in scope.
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
