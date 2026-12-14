// local_cancelled_artifacts.go reclaims what a cancelled schema change left on
// the target, so an abandoned row copy does not sit on the target database
// forever.
//
// The engine cannot make this decision alone: its artifacts are named after the
// target's own tables, so a copy another apply is actively writing carries the
// same names as one nobody owns any more. The apply-target lock, and the
// active-apply re-check under it, is what tells the two apart.
//
// That covers the schema changes SchemaBot runs. It does not cover one started
// outside SchemaBot against the same schema, so the engine keeps its own guard
// over the artifacts such a change could own and reports what it declined to
// reclaim. This file surfaces that report rather than treating it as success.
package tern

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// cancelledArtifactReleaseTimeout bounds the exclusive hold the release takes on
// the apply's target. The work under it is a schema lookup, a rename of the copy
// into quarantine and a drop of the metadata tables, all of which can wait on a
// metadata lock held by unrelated traffic. The budget is generous enough for that
// wait and short enough that a target blocked on something else does not hold
// every apply queued behind it: the hold is what other applies wait on, so an
// unbounded one turns a stuck cancel into a stalled target.
const cancelledArtifactReleaseTimeout = 10 * time.Minute

// namespaceArtifacts collects the tables of one schema whose artifacts a
// release should reclaim, alongside a task from that schema to resolve its
// credentials from.
type namespaceArtifacts struct {
	task   *storage.Task
	tables []string
	// tableTasks holds, per table, the first task of the plan that changes
	// it, which records the copies a release preserves from its schema
	// change.
	tableTasks map[string]*storage.Task
	// addedConstraints names, per table, the constraints the apply's
	// completed tasks added.
	addedConstraints map[string][]string
	// validatedConstraints names, per table, the constraints the apply's plan
	// validates in a step of its own.
	validatedConstraints map[string][]string
	// droppedConstraints names, per table, the constraints the apply's plan
	// drops that no earlier step of the plan added: rules the table had.
	droppedConstraints map[string][]string
	// plannedConstraints names, per table, the constraints the apply's plan
	// adds, whether or not the step ran.
	plannedConstraints map[string][]string
	// unreadTables names the tables with a statement the release could not
	// read, on which it removes no constraint.
	unreadTables []string
	// heldConstraints says, per table and constraint, why the release keeps a
	// constraint the apply's completed tasks added: the table's plan drops a
	// rule the table had, or has a statement the release could not read.
	heldConstraints map[string]map[string]string
	// adders are the completed tasks that added constraints, in plan order,
	// so the release can mark each task whose constraints it removed.
	adders []constraintAdder
}

// constraintAdder is a completed task and the constraints its statement added
// to its table.
type constraintAdder struct {
	task  *storage.Task
	names []string
}

// releaseCancelledArtifacts reclaims the artifacts the cancelled apply left on
// the target, under an exclusive hold on that target so a live apply's copy is
// never mistaken for an abandoned one.
//
// The caller decides what a failure means. It must not abandon the cancel: the
// destructive direction here is continuing the work, not stopping it, and
// leftover artifacts are inert disk where an undeliverable cancel is a wedged
// pull request.
//
// Each operation's tasks are released on their own, since each operation runs
// against its own deployment. A constraint a release added and could not
// drop, such as a helper a lock holder kept it from dropping, is recorded as
// that operation's pending release, which the operator retries until the
// constraint is gone (see RetryArtifactRelease).
func (c *LocalClient) releaseCancelledArtifacts(ctx context.Context, eng engine.Engine, apply *storage.Apply, tasks []*storage.Task) error {
	if apply == nil {
		_, err := c.releaseArtifacts(ctx, eng, apply, tasks, cancelledRelease)
		return err
	}
	var errs []error
	for _, group := range tasksByOperation(tasks) {
		remaining, err := c.releaseArtifacts(ctx, eng, apply, group.tasks, cancelledRelease)
		if len(remaining) > 0 {
			c.recordPendingRelease(ctx, apply, group.operationID, cancelledRelease, remaining, err)
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// operationTasks is the tasks of one apply operation, or of an apply that
// runs without operations when operationID is 0.
type operationTasks struct {
	operationID int64
	tasks       []*storage.Task
}

// tasksByOperation groups tasks by the apply operation each belongs to, in
// operation order.
func tasksByOperation(tasks []*storage.Task) []operationTasks {
	byOperation := map[int64][]*storage.Task{}
	for _, task := range tasks {
		if task == nil {
			continue
		}
		byOperation[taskOperationID(task)] = append(byOperation[taskOperationID(task)], task)
	}
	groups := make([]operationTasks, 0, len(byOperation))
	for _, operationID := range slices.Sorted(maps.Keys(byOperation)) {
		groups = append(groups, operationTasks{operationID: operationID, tasks: byOperation[operationID]})
	}
	return groups
}

// taskOperationID is the apply operation task belongs to, or 0 for a task of
// an apply that runs without operations.
func taskOperationID(task *storage.Task) int64 {
	if task.ApplyOperationID == nil {
		return 0
	}
	return *task.ApplyOperationID
}

// artifactRelease is one way a schema change can stop short with its
// artifacts on the target: the engine capability that reclaims them, and the
// word the logs use for how the change ended.
type artifactRelease struct {
	outcome string
	release func(context.Context, engine.Engine, *engine.ReleaseArtifactsRequest) (bool, *engine.ReleaseArtifactsResult, error)
	// reported names, by schema-qualified table and constraint, the
	// constraints an earlier attempt already told the apply log are still on
	// the target, so a retry that leaves them again does not repeat it.
	reported map[string]bool
	// left is set only on a retry. It holds, by schema-qualified table and
	// constraint, the definition each constraint the earlier release left
	// had then, and it is all the retry may drop: a constraint the apply
	// added that the earlier release removed, and one replaced under its
	// name since, are not the retry's to touch.
	left map[string]string
	// settled is set only on a retry, and the release fills it with each
	// constraint in left that it removed or found replaced. A retry that
	// fails part-way keeps tracking every other constraint in left, so the
	// constraints on a table it never reached are not lost.
	settled map[string]bool
	// beforeRelease, when set, runs under the hold on the target before
	// anything is released, and an error from it releases nothing. A
	// decision that a later write to the target could make stale belongs
	// here, where no apply can be created until the release ends.
	beforeRelease func(context.Context) error
}

var (
	cancelledRelease = artifactRelease{outcome: "cancelled", release: engine.ReleaseCancelledArtifacts}
	failedRelease    = artifactRelease{outcome: "failed", release: engine.ReleaseFailedArtifacts}
)

// releaseFailedApplyArtifacts removes the constraints an apply that failed for
// good added to failedTask's table and left there: the apply ends, so nothing
// will reach the step that removes them, and they go on checking the
// application's writes. Only the failed task's table is in scope, since a
// sequential drive starts a table's statements only after the ones before
// them finished. A release that does not complete is logged to the server log
// and the apply log and does not change the apply's outcome. A constraint it
// added and could not drop, such as one a reader of the table kept it from
// dropping, is recorded as the operation's pending release, which the
// operator retries until the constraint is gone, as it does after a cancel.
func (c *LocalClient) releaseFailedApplyArtifacts(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, failedTask *storage.Task) {
	if failedTask == nil || !state.IsState(failedTask.State, state.Task.Failed) {
		return
	}
	eng := c.getEngine()
	if _, ok := eng.(engine.FailedArtifactReleaser); !ok {
		// An engine without the capability adds no constraint a failure strands,
		// and keeps a failed apply's row copy for its resume.
		c.logger.Debug("failed schema change leaves nothing this engine releases",
			append(apply.LogAttrs(), "engine_type", c.config.Type)...)
		return
	}
	history, err := c.taskHistory(ctx, apply, tasks)
	if err != nil {
		// A constraint is dropped only on proof the apply added it, and the
		// proof is a completed step a resumed drive may not carry. Without the
		// stored steps the release cannot tell the apply's constraints from the
		// table's own, so it keeps every one.
		c.logSkippedArtifactRelease(ctx, apply, failedRelease, err)
		return
	}
	var sameTable []*storage.Task
	for _, task := range history {
		if task != nil && sameTaskTable(task, failedTask) {
			sameTable = append(sameTable, task)
		}
	}
	remaining, err := c.releaseArtifacts(ctx, eng, apply, sameTable, failedRelease)
	if len(remaining) > 0 {
		c.recordPendingRelease(ctx, apply, taskOperationID(failedTask), failedRelease, remaining, err)
	}
	if err != nil {
		c.logSkippedArtifactRelease(ctx, apply, failedRelease, err)
	}
}

// taskHistory returns every task the apply stored, with the drive's own
// copies in place of the stored ones they update. A resumed drive carries only
// the tasks it still has to weigh, and the completed steps it leaves out are
// what prove the apply added a constraint, so a history storage cannot read
// is an error rather than the drive's copies alone.
func (c *LocalClient) taskHistory(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) ([]*storage.Task, error) {
	stored, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("read the stored tasks of apply %s: %w", apply.ApplyIdentifier, errors.Join(errTaskHistoryUnread, err))
	}
	current := make(map[string]*storage.Task, len(tasks))
	for _, task := range tasks {
		if task != nil && task.TaskIdentifier != "" {
			current[task.TaskIdentifier] = task
		}
	}
	history := make([]*storage.Task, 0, len(stored)+len(tasks))
	seen := make(map[*storage.Task]bool, len(tasks))
	for _, task := range stored {
		if task == nil {
			continue
		}
		if mine, ok := current[task.TaskIdentifier]; ok {
			task = mine
			seen[mine] = true
		}
		history = append(history, task)
	}
	for _, task := range tasks {
		if task != nil && !seen[task] {
			history = append(history, task)
		}
	}
	return history, nil
}

// errTaskHistoryUnread marks a release that could not read the apply's stored
// tasks, and so could not prove which constraints the apply added.
var errTaskHistoryUnread = errors.New("the apply's task history could not be read")

// sameTaskTable reports whether two tasks change the same table of the same
// schema, within the same apply operation.
func sameTaskTable(a, b *storage.Task) bool {
	if a.Namespace != b.Namespace || a.TableName != b.TableName {
		return false
	}
	if a.ApplyOperationID == nil || b.ApplyOperationID == nil {
		return a.ApplyOperationID == nil && b.ApplyOperationID == nil
	}
	return *a.ApplyOperationID == *b.ApplyOperationID
}

// releaseArtifacts reclaims what a stopped apply left on the target through
// kind's engine capability, under an exclusive hold on that target.
//
// It returns the constraints the apply added that the release found and could
// not drop, which go on checking the application's writes.
func (c *LocalClient) releaseArtifacts(ctx context.Context, eng engine.Engine, apply *storage.Apply, tasks []*storage.Task, kind artifactRelease) ([]engine.EngineConstraint, error) {
	if eng == nil {
		return nil, fmt.Errorf("no engine configured for type: %s", c.config.Type)
	}
	if apply == nil {
		return nil, fmt.Errorf("apply is required to reclaim %s schema change artifacts", kind.outcome)
	}

	byNamespace := c.cancelledArtifactTables(apply, tasks)
	if len(byNamespace) == 0 {
		c.logger.Debug("schema change names no tables, so it left no artifacts to reclaim",
			append(apply.LogAttrs(), "outcome", kind.outcome)...)
		return nil, nil
	}

	releaseCtx, cancel := context.WithTimeout(ctx, cancelledArtifactReleaseTimeout)
	defer cancel()

	var remaining []engine.EngineConstraint
	err := c.storage.Applies().WithExclusiveTarget(releaseCtx, apply, func(ctx context.Context) error {
		if kind.beforeRelease != nil {
			if err := kind.beforeRelease(ctx); err != nil {
				return err
			}
		}
		reclaimedAny := false
		for _, namespace := range slices.Sorted(maps.Keys(byNamespace)) {
			reclaimed, left, err := c.releaseNamespaceArtifacts(ctx, eng, apply, namespace, byNamespace[namespace], kind)
			reclaimedAny = reclaimedAny || reclaimed
			remaining = append(remaining, left...)
			if err != nil {
				return &artifactReleaseError{outcome: kind.outcome, namespace: namespace, reclaimedAny: reclaimedAny, err: err}
			}
		}
		return nil
	})
	if err != nil && releaseOutranItsHold(releaseCtx, err) {
		// A statement killed by the deadline can surface as the SQL driver's own
		// error, such as a bad connection, rather than the context's. The
		// release's own clock is what says it ran out of time.
		err = fmt.Errorf("release ran past its %s hold on the target: %w", cancelledArtifactReleaseTimeout, errors.Join(context.DeadlineExceeded, err))
	}
	return remaining, err
}

// releaseOutranItsHold reports whether a failed release failed because its hold
// on the target expired, even where the error it returned does not say so.
func releaseOutranItsHold(releaseCtx context.Context, err error) bool {
	return errors.Is(releaseCtx.Err(), context.DeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded)
}

// artifactReleaseError is a release that stopped in one schema, carrying
// whether anything had been reclaimed before it stopped. The two outcomes need
// different words for an operator: "your copy is still where it was" is only
// true when nothing moved.
type artifactReleaseError struct {
	outcome      string
	namespace    string
	reclaimedAny bool
	err          error
}

func (e *artifactReleaseError) Error() string {
	return fmt.Sprintf("reclaim %s schema change artifacts in %s: %v", e.outcome, e.namespace, e.err)
}

func (e *artifactReleaseError) Unwrap() error { return e.err }

// releaseNamespaceArtifacts reclaims one schema's artifacts and records where
// its data went, so an operator can answer "where did my copy go" from the pull
// request timeline rather than a server-log dig. It reports whether anything
// was reclaimed, including by a release that then failed, and the constraints
// the apply added that it could not drop.
func (c *LocalClient) releaseNamespaceArtifacts(ctx context.Context, eng engine.Engine, apply *storage.Apply, namespace string, artifacts *namespaceArtifacts, kind artifactRelease) (bool, []engine.EngineConstraint, error) {
	creds, err := c.credentialsForTask(artifacts.task)
	if err != nil {
		return false, nil, fmt.Errorf("resolve credentials to reclaim artifacts in %s: %w", namespace, err)
	}

	// The engine reaches the tables in the target's own schema, which a schema
	// override can name differently from the namespace the tasks record.
	physical, err := c.physicalNamespace(namespace)
	if err != nil {
		return false, nil, fmt.Errorf("resolve the schema to reclaim artifacts in %s: %w", namespace, err)
	}
	added, leftDefinitions := artifacts.addedConstraints, map[string]map[string]string(nil)
	if kind.left != nil {
		added, leftDefinitions = retriedConstraints(physical, artifacts.addedConstraints, kind.left)
	}
	supported, result, err := kind.release(ctx, eng, &engine.ReleaseArtifactsRequest{
		Database:              physical,
		Tables:                artifacts.tables,
		Credentials:           creds,
		AddedConstraints:      added,
		ValidatedConstraints:  artifacts.validatedConstraints,
		LeftDefinitions:       leftDefinitions,
		ApplyIdentifier:       apply.ApplyIdentifier,
		OriginApplyIdentifier: apply.GetOptions().OriginApplyIdentifier,
		CanonicalSchemas:      canonicalSchemaOf(physical, namespace),
	})
	if !supported {
		// The engine leaves nothing on the target that this way of stopping
		// strands: its unfinished work lives in the service it drives, or a
		// later apply resumes from it.
		c.logger.Debug("engine leaves no artifacts on the target to reclaim for this outcome",
			append(apply.LogAttrs(), "engine", eng.Name(), "namespace", namespace, "outcome", kind.outcome)...)
		return false, nil, nil
	}
	var remaining []engine.EngineConstraint
	if result != nil {
		remaining = result.RemainingConstraints
	}
	kind.markSettled(result)
	// What the release did is recorded before its error is returned: a release
	// that fails part-way has still moved the copy, and the entry naming where
	// it went is what an operator follows to recover it.
	reclaimed := c.recordReleaseResult(ctx, apply, namespace, kind.outcome, withoutReported(result, kind.reported), heldByQualifiedTable(physical, artifacts.heldConstraints))
	c.recordPreservedCopies(ctx, apply, artifacts, result)
	// Only the first release, which runs before the apply's outcome is
	// recorded, marks the steps it undid: the summary posted with the outcome
	// and the control plane's last read of the apply both carry the mark. A
	// retry runs after both, so a mark it set would reach neither, and the
	// apply would read differently on each surface.
	if kind.left == nil {
		c.markRemovedConstraintTasks(ctx, physical, artifacts.adders, result)
	}
	if err != nil {
		return reclaimed, remaining, err
	}
	if !reclaimed {
		// The release looks only for what its engine reclaims, so finding
		// none says nothing of what else the failure reported left behind,
		// such as an invalid index a failed build could not drop.
		c.logger.Info("artifact release found nothing on the target to reclaim",
			append(apply.LogAttrs(), "namespace", namespace, "outcome", kind.outcome, "tables", artifacts.tables)...)
	}
	return reclaimed, remaining, nil
}

// recordPreservedCopies puts each copy the release preserved on the task whose
// schema change made it, so the plane that admitted the apply records it as a
// pending drop when the task ends and expires it as it does a dropped table's
// copy. A task that has already ended has its copies marked now; one still open
// has them marked by the settle that ends it. A copy that names no drop, or
// whose table no task names, stays with the cleaners, as does every copy of an
// apply whose admitting plane does not record preserved copies.
func (c *LocalClient) recordPreservedCopies(ctx context.Context, apply *storage.Apply, artifacts *namespaceArtifacts, result *engine.ReleaseArtifactsResult) {
	if result == nil {
		return
	}
	// A copy an earlier release kept, such as the one a running schema
	// change's own cancel moved, belongs to the same task as one this release
	// kept, and is tracked the same way.
	kept := slices.Concat(result.Preserved, result.AlreadyPreserved)
	if len(kept) == 0 {
		return
	}
	if !apply.GetOptions().MarkPreservedCopies {
		c.logger.Info("the plane that admitted this apply does not record preserved copies, so they stay with the cleaners",
			append(apply.LogAttrs(), "preserved", len(kept))...)
		return
	}
	changed := map[*storage.Task]bool{}
	var order []*storage.Task
	for _, preserved := range kept {
		attrs := append(apply.LogAttrs(), "preserved", preserved.Destination, "table", preserved.Table)
		if preserved.Copy.DropID == "" {
			c.logger.Info("preserved copy names no drop, so no task records it; it stays with the cleaners", attrs...)
			continue
		}
		task := artifacts.tableTasks[preserved.Table]
		if task == nil {
			c.logger.Warn("preserved copy's table has no task in this release, so no task records it; it stays with the cleaners", attrs...)
			continue
		}
		if taskRecordsCopy(task, preserved.Copy) {
			c.logger.Debug("task already records this preserved copy", append(task.LogAttrs(), "preserved", preserved.Destination)...)
			continue
		}
		task.MovedCopies = append(task.MovedCopies, preserved.Copy)
		if !changed[task] {
			changed[task] = true
			order = append(order, task)
		}
	}
	for _, task := range order {
		if err := c.storage.Tasks().Update(ctx, task); err != nil {
			c.logger.Warn("the release preserved copies of this task's schema change, but the task could not record them; they stay unmarked, with the cleaners",
				append(task.LogAttrs(), "copies", len(task.MovedCopies), "error", err)...)
			continue
		}
		c.logger.Info("recorded the copies a release preserved on the task whose schema change made them",
			append(task.LogAttrs(), "copies", len(task.MovedCopies))...)
		copies := c.quarantineCopiesFor(apply)
		copies.oweMark(task, task.State)
		if err := copies.afterWrite(ctx, task); err != nil {
			c.logger.Warn("the task records the copies a release preserved, but they could not be marked; they stay unmarked, with the cleaners",
				append(task.LogAttrs(), "error", err)...)
		}
	}
}

// taskRecordsCopy reports whether the task already records the copy.
func taskRecordsCopy(task *storage.Task, copied engine.MovedCopy) bool {
	return slices.ContainsFunc(task.MovedCopies, func(recorded engine.MovedCopy) bool {
		return recorded.QuarantineSchema == copied.QuarantineSchema && recorded.QuarantineTable == copied.QuarantineTable
	})
}

// withoutReported returns what a retry's result adds to the apply log beyond
// what the first release already wrote there. reported is nil on the first
// release, which logs everything. A retry logs every constraint it removes,
// but not a constraint it leaves that the first release already said is
// still on the target. Of the constraints it keeps on purpose, a retry logs
// only one it had been retrying, which means that constraint was replaced
// under its name. Every other kept constraint was on the table when the
// first release logged it.
func withoutReported(result *engine.ReleaseArtifactsResult, reported map[string]bool) *engine.ReleaseArtifactsResult {
	if result == nil || reported == nil {
		return result
	}
	filtered := *result
	filtered.RemainingConstraints = nil
	for _, constraint := range result.RemainingConstraints {
		if !reported[constraintKey(constraint.Table, constraint.Name)] {
			filtered.RemainingConstraints = append(filtered.RemainingConstraints, constraint)
		}
	}
	filtered.PreexistingConstraints = nil
	for _, constraint := range result.PreexistingConstraints {
		if reported[constraintKey(constraint.Table, constraint.Name)] {
			filtered.PreexistingConstraints = append(filtered.PreexistingConstraints, constraint)
		}
	}
	return &filtered
}

// markSettled records, on a retry, each constraint the earlier release left
// that result says the retry no longer needs to track: one it removed, and
// one it kept because what is under the name now is not what the earlier
// release left.
func (kind artifactRelease) markSettled(result *engine.ReleaseArtifactsResult) {
	if kind.settled == nil || result == nil {
		return
	}
	for _, constraints := range [][]engine.EngineConstraint{result.RemovedConstraints, result.PreexistingConstraints} {
		for _, constraint := range constraints {
			key := constraintKey(constraint.Table, constraint.Name)
			if _, ok := kind.left[key]; ok {
				kind.settled[key] = true
			}
		}
	}
}

// retriedConstraints narrows added, the constraints the apply's tasks added
// per table of the physical schema, to the ones an earlier release left,
// and returns each one's recorded definition per table for the engine to
// check before it drops it. Every table gets a definitions map, even an
// empty one, so the engine reads the request as a retry.
func retriedConstraints(physical string, added map[string][]string, left map[string]string) (map[string][]string, map[string]map[string]string) {
	narrowed := make(map[string][]string, len(added))
	definitions := make(map[string]map[string]string, len(added))
	for table, names := range added {
		definitions[table] = map[string]string{}
		for _, name := range names {
			definition, ok := left[constraintKey(physical+"."+table, name)]
			if !ok {
				continue
			}
			narrowed[table] = append(narrowed[table], name)
			definitions[table][name] = definition
		}
	}
	return narrowed, definitions
}

// constraintKey identifies a constraint by its schema-qualified table and
// name.
func constraintKey(table, name string) string {
	return table + "\x00" + name
}

// heldByQualifiedTable keys held by the schema-qualified table name the
// engine reports each constraint under, in the target's physical schema.
func heldByQualifiedTable(physical string, held map[string]map[string]string) map[string]map[string]string {
	if len(held) == 0 {
		return nil
	}
	qualified := make(map[string]map[string]string, len(held))
	for table, constraints := range held {
		qualified[physical+"."+table] = constraints
	}
	return qualified
}

// recordReleaseResult writes what one schema's release reclaimed and retained to
// the server log and the apply log, and reports whether it reclaimed anything.
// held says why the release kept a constraint the apply added, per
// schema-qualified table and constraint.
func (c *LocalClient) recordReleaseResult(ctx context.Context, apply *storage.Apply, namespace, outcome string, result *engine.ReleaseArtifactsResult, held map[string]map[string]string) bool {
	if result == nil {
		return false
	}
	for _, constraint := range result.RemovedConstraints {
		c.logger.Info("removed a constraint the schema change added to a live table",
			append(apply.LogAttrs(), "namespace", namespace, "outcome", outcome, "table", constraint.Table, "constraint", constraint.Name)...)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventInfo, storage.LogSourceSchemaBot,
			removedConstraintMessage(constraint, outcome), "", "")
	}
	for _, constraint := range result.RemainingConstraints {
		// The constraint goes on checking the application's writes, which the
		// operator cannot know unless something says so.
		c.logger.Warn("a constraint the schema change added is still on a live table",
			append(apply.LogAttrs(), "namespace", namespace, "outcome", outcome, "table", constraint.Table, "constraint", constraint.Name)...)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
			remainingConstraintMessage(constraint, outcome), "", "")
	}
	for _, constraint := range result.PreexistingConstraints {
		if heldBecause, ok := held[constraint.Table][constraint.Name]; ok {
			// The schema change added it, but the release kept it on purpose,
			// so the log must not say the change did not add it.
			c.logger.Warn("a constraint the schema change added is still on a live table, kept because its table's rules could not be released safely",
				append(apply.LogAttrs(), "namespace", namespace, "outcome", outcome, "table", constraint.Table, "constraint", constraint.Name, "held_because", heldBecause)...)
			c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
				heldConstraintMessage(constraint, outcome, heldBecause), "", "")
			continue
		}
		// The schema change did not add it and the release does not remove
		// it, but the operator may expect the table back as it was.
		c.logger.Warn("a constraint the schema change worked with, but did not add, is still on a live table",
			append(apply.LogAttrs(), "namespace", namespace, "outcome", outcome, "table", constraint.Table, "constraint", constraint.Name)...)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
			preexistingConstraintMessage(constraint, outcome), "", "")
	}
	reclaimed := len(result.Preserved) > 0 || len(result.Discarded) > 0 || len(result.RemovedConstraints) > 0
	if len(result.Preserved) > 0 || len(result.Discarded) > 0 {
		c.logger.Info("reclaimed cancelled schema change artifacts",
			append(apply.LogAttrs(),
				"namespace", namespace,
				"preserved", len(result.Preserved),
				"discarded", len(result.Discarded))...)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventInfo, storage.LogSourceSchemaBot,
			releasedArtifactsMessage(result), "", "")
	}

	if len(result.Retained) > 0 {
		// A retained artifact is not a failed release: the tables the cancelled
		// schema change owns outright were still reclaimed. It is disk an
		// operator has to reclaim by hand, which they will only do if something
		// tells them it is there.
		c.logger.Warn("cancelled schema change's shared metadata was left on the target",
			append(apply.LogAttrs(),
				"namespace", namespace,
				"retained", result.Retained,
				"reason", result.RetainedReason)...)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
			retainedArtifactsMessage(result), "", "")
	}
	return reclaimed
}

// markRemovedConstraintTasks marks each completed task whose constraints the
// release removed, all of them, so the PR comment, the CLI and status stop
// reading the step as a change still on the table. A task with a constraint
// the release kept or could not drop stays unmarked, since part of what it
// added is still there.
//
// The mark is display state only: the release has already happened and the
// apply log names every constraint it removed. A mark that cannot be stored is
// logged and does not fail the release, which would tell the operator the
// constraints are still on the table when they are gone.
func (c *LocalClient) markRemovedConstraintTasks(ctx context.Context, physical string, adders []constraintAdder, result *engine.ReleaseArtifactsResult) {
	if result == nil || len(result.RemovedConstraints) == 0 {
		return
	}
	removed := make(map[string]bool, len(result.RemovedConstraints))
	for _, constraint := range result.RemovedConstraints {
		removed[constraintKey(constraint.Table, constraint.Name)] = true
	}
	for _, adder := range adders {
		if adder.task.ConstraintsRemoved {
			continue
		}
		if !allConstraintsRemoved(removed, physical+"."+adder.task.TableName, adder.names) {
			c.logger.Debug("task keeps its completed reading: the release did not remove every constraint it added",
				append(adder.task.LogAttrs(), "constraints", adder.names)...)
			continue
		}
		adder.task.ConstraintsRemoved = true
		if err := c.storage.Tasks().Update(ctx, adder.task); err != nil {
			c.logger.Warn("the PR comment and status will read this step as a change still on the table: the release removed the constraints it added, but the task could not record it",
				append(adder.task.LogAttrs(), "constraints", adder.names, "error", err)...)
			continue
		}
		c.logger.Info("marked a completed task whose constraints the release removed",
			append(adder.task.LogAttrs(), "constraints", adder.names)...)
	}
}

// allConstraintsRemoved reports whether removed holds every one of names on
// the schema-qualified table.
func allConstraintsRemoved(removed map[string]bool, table string, names []string) bool {
	for _, name := range names {
		if !removed[constraintKey(table, name)] {
			return false
		}
	}
	return true
}

// removedConstraintMessage describes, for the apply log, a constraint the
// release dropped from a live table.
func removedConstraintMessage(constraint engine.EngineConstraint, outcome string) string {
	return fmt.Sprintf("Removed constraint %s from %s. The %s schema change added it, and it %s",
		constraint.Name, constraint.Table, outcome, constraint.Effect)
}

// remainingConstraintMessage describes, for the apply log, a constraint the
// release could not drop, what it does to writes, and the statement that
// drops it.
func remainingConstraintMessage(constraint engine.EngineConstraint, outcome string) string {
	return fmt.Sprintf("Constraint %s is still on %s. The %s schema change added it, and it %s until it is dropped. Drop it with: %s",
		constraint.Name, constraint.Table, outcome, constraint.Effect, constraint.Removal)
}

// preexistingConstraintMessage describes, for the apply log, a constraint the
// release left because the schema change is not known to have added it, what
// it does to writes, and the statement that drops it.
func preexistingConstraintMessage(constraint engine.EngineConstraint, outcome string) string {
	return fmt.Sprintf("Constraint %s is still on %s. No finished step of the %s schema change added it, so SchemaBot left it, and it %s until it is dropped. Drop it with: %s",
		constraint.Name, constraint.Table, outcome, constraint.Effect, constraint.Removal)
}

// heldConstraintMessage describes, for the apply log, a constraint the
// schema change added that the release kept because heldBecause: removing it
// could leave the table with neither the rule its plan drops nor the one that
// replaces it.
func heldConstraintMessage(constraint engine.EngineConstraint, outcome, heldBecause string) string {
	return fmt.Sprintf("Constraint %s is still on %s. The %s schema change added it, but %s, so SchemaBot kept every constraint on the table rather than risk leaving it with no rule. It %s until it is dropped. Drop it with: %s",
		constraint.Name, constraint.Table, outcome, heldBecause, constraint.Effect, constraint.Removal)
}

// canonicalSchemaOf maps physical to the schema repository's name for it when
// the two differ, so a release derives the drop IDs of the copies it keeps
// from the repository's name, as the apply's own DROP TABLE does.
func canonicalSchemaOf(physical, namespace string) map[string]string {
	if physical == namespace {
		return nil
	}
	return map[string]string{physical: namespace}
}

// releasedArtifactsMessage describes a release for the apply log, naming where
// preserved data was put so it can be found while it is still recoverable.
func releasedArtifactsMessage(result *engine.ReleaseArtifactsResult) string {
	if len(result.Preserved) == 0 {
		return fmt.Sprintf("Reclaimed %s left by the cancelled schema change", pluralizeTables(len(result.Discarded)))
	}

	destinations := make([]string, 0, len(result.Preserved))
	for _, artifact := range result.Preserved {
		if artifact.DropID == "" {
			destinations = append(destinations, fmt.Sprintf("%s is recoverable at %s", artifact.Source, artifact.Destination))
			continue
		}
		destinations = append(destinations, fmt.Sprintf("%s is recoverable at %s as %s", artifact.Source, artifact.Destination, artifact.DropID))
	}
	return fmt.Sprintf("Reclaimed the cancelled schema change's copy: %s", strings.Join(destinations, ", "))
}

// retainedArtifactsMessage names what the release deliberately left behind and
// why, in the terms an operator acts on: these are the schema's shared tables,
// so reclaiming them is a decision that needs someone who knows the schema is
// idle. Naming them is what makes that a task rather than a surprise later.
func retainedArtifactsMessage(result *engine.ReleaseArtifactsResult) string {
	return fmt.Sprintf("Left %s in place because %s: %s",
		pluralizeTables(len(result.Retained)),
		result.RetainedReason,
		strings.Join(result.Retained, ", "))
}

func pluralizeTables(count int) string {
	if count == 1 {
		return "1 table"
	}
	return fmt.Sprintf("%d tables", count)
}

// cancelledArtifactTables groups the apply's tables by the schema they live in.
// Each schema has its own credentials, and the engine derives its artifact
// names from the table names within one schema, so a release is per schema.
//
// Every task counts, whatever state it reached. A task that never started
// copying has no artifacts and the engine finds nothing for it, while a task
// the apply believes finished may still have left a swapped-out original
// behind — trusting the recorded state to decide would leave exactly the
// artifacts a cancel exists to clear.
//
// The tasks are read in plan order whatever order the caller holds them in: a
// SET NOT NULL helper is the plan's own only because the step that adds it
// comes before the step that drops it, and read newest first, the drop would
// look like the removal of a rule the table had.
func (c *LocalClient) cancelledArtifactTables(apply *storage.Apply, tasks []*storage.Task) map[string]*namespaceArtifacts {
	byNamespace := map[string]*namespaceArtifacts{}
	for _, task := range inPlanOrder(tasks) {
		if task == nil || task.ApplyID != apply.ID {
			continue
		}
		if task.TableName == "" {
			// A multi-table task records no single table, so its artifact names
			// cannot be derived. Naming the wrong table would destroy the wrong
			// copy, so it is left for an operator to reclaim by hand.
			c.logger.Warn("task records no table, so a cancel cannot reclaim its artifacts",
				append(task.LogAttrs(), "database", apply.Database)...)
			continue
		}
		namespace := task.Namespace
		if byNamespace[namespace] == nil {
			byNamespace[namespace] = &namespaceArtifacts{task: task}
		}
		entry := byNamespace[namespace]
		if !slices.Contains(entry.tables, task.TableName) {
			entry.tables = append(entry.tables, task.TableName)
			if entry.tableTasks == nil {
				entry.tableTasks = map[string]*storage.Task{}
			}
			entry.tableTasks[task.TableName] = task
		}
		constraints := c.taskConstraintChanges(apply, task)
		entry.addedConstraints = appendTableNames(entry.addedConstraints, task.TableName, constraints.added)
		if len(constraints.added) > 0 {
			entry.adders = append(entry.adders, constraintAdder{task: task, names: constraints.added})
		}
		entry.validatedConstraints = appendTableNames(entry.validatedConstraints, task.TableName, constraints.validated)
		entry.droppedConstraints = appendTableNames(entry.droppedConstraints, task.TableName,
			withoutNames(constraints.dropped, entry.plannedConstraints[task.TableName]))
		entry.plannedConstraints = appendTableNames(entry.plannedConstraints, task.TableName, constraints.planned)
		if constraints.unread && !slices.Contains(entry.unreadTables, task.TableName) {
			entry.unreadTables = append(entry.unreadTables, task.TableName)
		}
	}
	for _, entry := range byNamespace {
		c.withholdReplacedConstraints(apply, entry)
	}
	return byNamespace
}

// inPlanOrder returns tasks in the order the apply's plan runs them, as
// storage.CompareTasksInPlanOrder defines it. A nil task sorts last.
func inPlanOrder(tasks []*storage.Task) []*storage.Task {
	ordered := slices.Clone(tasks)
	slices.SortStableFunc(ordered, func(a, b *storage.Task) int {
		switch {
		case a == nil && b == nil:
			return 0
		case a == nil:
			return 1
		case b == nil:
			return -1
		}
		return storage.CompareTasksInPlanOrder(a, b)
	})
	return ordered
}

// withholdReplacedConstraints takes every constraint on a table whose plan
// drops a constraint the table had out of the ones the release may drop. A
// constraint an earlier step of the plan adds and a later one drops, such as
// a SET NOT NULL helper, is the plan's own and does not count. A replacement
// drops the old rule and adds the new one NOT VALID, under the same name or
// a new one, in one statement or in steps of their own. Once the old rule is
// gone, the unvalidated rule a failed or cancelled validation leaves is the
// only one checking the table's writes, and dropping it would leave the
// table with neither. The release cannot tell which dropped constraint a new
// one replaces, so it keeps them all. A table with a statement the release
// cannot read is treated the same way, since that statement might drop one.
func (c *LocalClient) withholdReplacedConstraints(apply *storage.Apply, entry *namespaceArtifacts) {
	for table := range entry.droppedConstraints {
		c.keepTableConstraints(apply, entry, table, "a release keeps the constraints on a table whose schema change drops one: an unvalidated one may be the only rule left on the table",
			"its plan also drops a rule the table had")
	}
	for _, table := range entry.unreadTables {
		c.keepTableConstraints(apply, entry, table, "a release keeps the constraints on a table it cannot read every statement of: an unread one may have dropped the rule an unvalidated one replaces",
			"SchemaBot could not read every statement of its plan")
	}
}

// keepTableConstraints takes table out of the constraints the release may
// drop, logging each constraint it keeps. Each one the apply added is held
// for heldBecause, which the apply log gives as the reason it is still on the
// table. Only the added names authorize a drop, so the validated names stay:
// the release still finds those constraints and reports each one it keeps.
func (c *LocalClient) keepTableConstraints(apply *storage.Apply, entry *namespaceArtifacts, table, reason, heldBecause string) {
	kept := slices.Concat(entry.addedConstraints[table], entry.validatedConstraints[table])
	slices.Sort(kept)
	for _, name := range slices.Compact(kept) {
		c.logger.Info(reason, append(apply.LogAttrs(), "namespace", entry.task.Namespace, "table", table, "constraint", name)...)
	}
	for _, name := range entry.addedConstraints[table] {
		if entry.heldConstraints == nil {
			entry.heldConstraints = map[string]map[string]string{}
		}
		if entry.heldConstraints[table] == nil {
			entry.heldConstraints[table] = map[string]string{}
		}
		if _, held := entry.heldConstraints[table][name]; !held {
			entry.heldConstraints[table][name] = heldBecause
		}
	}
	delete(entry.addedConstraints, table)
}

// appendTableNames adds names to table's entry in byTable, creating the map
// when it is nil and names is not empty.
func appendTableNames(byTable map[string][]string, table string, names []string) map[string][]string {
	if len(names) == 0 {
		return byTable
	}
	if byTable == nil {
		byTable = map[string][]string{}
	}
	byTable[table] = append(byTable[table], names...)
	return byTable
}

// withoutNames returns names with every entry of drop removed.
func withoutNames(names, drop []string) []string {
	return slices.DeleteFunc(slices.Clone(names), func(name string) bool {
		return slices.Contains(drop, name)
	})
}

// constraintChanges is what one task's statement does to its table's
// constraints, as far as a release needs to know.
type constraintChanges struct {
	// added names the constraints the statement adds, when the task
	// completed.
	added []string
	// planned names the constraints the statement adds, whether or not the
	// task ran.
	planned []string
	// validated names the constraints the statement validates in a step of
	// its own, whether or not the task ran: the plan's intent is what makes
	// an unvalidated constraint of that name an unfinished step.
	validated []string
	// dropped names the constraints the statement drops, whether or not the
	// task ran: a plan that drops a rule and adds one replaces it, whichever
	// step a failure or cancel stops at.
	dropped []string
	// unread is set when the statement could not be read.
	unread bool
}

// taskConstraintChanges reads which constraints a task's statement adds,
// validates and drops. Only a completed task is known to have committed its
// statement: one that failed, for example on a constraint someone else added
// under the same name, added nothing, and neither did one that never left
// pending. A constraint of that name is not the apply's to remove. A
// statement that cannot be read marks its table unread, and the release then
// removes no constraint there: it cannot tell whether the statement dropped
// the rule an unvalidated one replaces.
func (c *LocalClient) taskConstraintChanges(apply *storage.Apply, task *storage.Task) constraintChanges {
	parser, err := c.statementParser()
	if err != nil {
		c.logger.Warn("a release cannot read which constraints the task added, so it removes none of them",
			append(task.LogAttrs(), "database", apply.Database, "error", err)...)
		return constraintChanges{unread: true}
	}
	changes, err := parser.ObjectChanges(task.DDL)
	if err != nil {
		c.logger.Warn("a release cannot read which constraints the task added, so it removes none of them",
			append(task.LogAttrs(), "database", apply.Database, "error", err)...)
		return constraintChanges{unread: true}
	}
	result := constraintChanges{
		planned:   constraintNames(changes.Added),
		validated: constraintNames(changes.Validated),
		dropped:   constraintNames(changes.Dropped),
	}
	if state.IsState(task.State, state.Task.Completed) {
		result.added = constraintNames(changes.Added)
	}
	return result
}

// constraintNames names the constraints among objects.
func constraintNames(objects []ddl.SchemaObject) []string {
	var names []string
	for _, object := range objects {
		if object.Kind == ddl.ObjectConstraint {
			names = append(names, object.Name)
		}
	}
	return names
}

// logSkippedArtifactRelease records that a cancel left artifacts on the target,
// on both the server log and the apply log. An operator seeing a cancelled
// schema change needs to know a copy survived it, and why.
func (c *LocalClient) logSkippedArtifactRelease(ctx context.Context, apply *storage.Apply, kind artifactRelease, err error) {
	reason := skippedArtifactReleaseReason(err)

	var stopped *artifactReleaseError
	if errors.As(err, &stopped) && stopped.reclaimedAny {
		// Part of the release landed, and the entries before this one say where
		// it went. Saying the copy was left in place would contradict them.
		c.logger.Warn("schema change artifact release stopped part-way; the rest was left on the target",
			append(apply.LogAttrs(), "namespace", stopped.namespace, "outcome", kind.outcome, "reason", reason, "error", err)...)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
			fmt.Sprintf("Reclaiming the %s schema change's artifacts stopped in %s because %s. The entries before this one name what was reclaimed; everything else was left on the target", kind.outcome, stopped.namespace, reason), "", "")
		return
	}

	c.logger.Warn("schema change left its artifacts on the target",
		append(apply.LogAttrs(), "outcome", kind.outcome, "reason", reason, "error", err)...)
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
		fmt.Sprintf("What the %s schema change left on the target was not reclaimed because %s", kind.outcome, reason), "", "")
}

// skippedArtifactReleaseReason states why a release left artifacts behind, in
// the terms an operator acts on.
func skippedArtifactReleaseReason(err error) string {
	switch {
	case errors.Is(err, storage.ErrActiveApplyExists):
		return "another schema change is running against the same target and may own the copy"
	case errors.Is(err, errTaskHistoryUnread):
		return "SchemaBot could not read the apply's task history, so it could not prove which constraints the apply added"
	case errors.Is(err, context.DeadlineExceeded):
		return "the release ran past the time it is allowed to hold the target, so it gave the target back"
	default:
		return "the release failed"
	}
}
