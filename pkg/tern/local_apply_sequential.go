package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// executeApplySequential runs each DDL as a separate Spirit call (independent mode).
// Each table copies and cuts over independently.
func (c *LocalClient) executeApplySequential(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, plan *storage.Plan, options map[string]string) error {
	ctx, cancelApply := context.WithCancel(ctx)
	defer cancelApply()
	defer c.startApplyHeartbeat(ctx, apply, cancelApply)()
	seqStart := time.Now()
	defer c.setupSpiritLogging(ctx, apply, tasks)()
	// Bind the apply's identity once so every line of this sequential drive is
	// filterable by apply_id/repo/pr without hand-listing the attrs per call.
	// Mutable attrs (task state, apply state) stay per-call so they are never
	// frozen stale into the bound logger.
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	// Registered after the heartbeat, so on a return the drive was not
	// cancelled for it runs while the claim is still renewed. A cancelled
	// drive's heartbeat has already stopped; the halt's bound keeps it inside
	// the claim's staleness window unless the heartbeat's own failure ended
	// the drive, in which case the claim is already stale and only the
	// halt's owner scope keeps it to this drive's work.
	defer c.haltEngineWorkLeftByDrive(ctx, logger)

	logger.Info("executeApplySequential starting",
		"task_count", len(tasks),
		"plan_ddl_count", len(plan.FlatDDLChanges()),
		"elapsed_ms", time.Since(seqStart).Milliseconds(),
	)

	if !c.recordDriveStarted(ctx, apply, logger) {
		return nil
	}

	var failedTask *storage.Task
	var stoppedByUser bool
	var haltedBySibling, loggedSiblingFailureAtCutover bool
	planMetadata := c.newPlanMetadataCache(apply)

	for i, task := range tasks {
		if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply); err != nil {
			logger.Warn("pending stop request processing failed; current apply owner will exit for operator retry",
				"error", err)
			return nil
		} else if standDown {
			stoppedByUser = true
			break
		}
		if standDown, err := c.cancelForFailedSibling(ctx, logger, c.getEngine(), apply, tasks, firstTaskMidCutover, &loggedSiblingFailureAtCutover); err != nil {
			if errors.Is(err, ErrTaskVerdictRefused) {
				// Some tasks recorded cancelled and some did not. The error
				// keeps the operation row claimable instead of deriving it
				// from the partly settled tasks.
				return err
			}
			logger.Warn("halting this operation behind a failed sibling failed; current apply owner will exit for operator retry",
				"error", err)
			return nil
		} else if standDown {
			haltedBySibling = true
			break
		}

		action := c.checkTaskReady(ctx, logger, task)
		if action == taskHandover {
			return nil
		}
		if action == taskAbort {
			return nil
		}
		if action == taskMissing {
			// A fresh drive has no operator projection to refuse, so exiting
			// without a verdict is the whole fail-closed behaviour here; the
			// operator's resume of the still-active apply reports the cause.
			return nil
		}
		if action == taskStopped {
			stoppedByUser = true
			break
		}
		if action == taskAlreadyFailed {
			failedTask = task
			break
		}
		if action == taskSkip {
			continue
		}

		logger.Info("executeApplySequential: starting task",
			"iteration", i+1, "total_tasks", len(tasks),
			"task_id", task.TaskIdentifier, "table", task.TableName,
			"elapsed_ms", time.Since(seqStart).Milliseconds(),
		)

		action = c.runEngineTask(ctx, apply, task, plan, tasks, options, planMetadata)

		// Notify observer after each task completes
		if obs := c.getObserver(apply.ID); obs != nil {
			obs.OnProgress(apply, tasks)
		}

		if action == taskFailed {
			failedTask = task
			break
		}
		if action == taskAbort || action == taskHandover {
			return nil
		}
		if action == taskStopped {
			stoppedByUser = true
			break
		}
		if action == taskHaltedBySibling {
			if err := c.cancelTasksQueuedBehindSiblingFailure(ctx, apply, tasks); err != nil {
				if errors.Is(err, ErrTaskVerdictRefused) {
					return err
				}
				logger.Warn("cancelling the tasks queued behind a failed sibling failed; current apply owner will exit for operator retry",
					"error", err)
				return nil
			}
			haltedBySibling = true
			break
		}
	}

	if haltedBySibling {
		// Only an operation-scoped drive is halted by a sibling, and its
		// outcome is its tasks: the rollout projection derives the operation
		// row and the apply from them, so there is nothing here to finalize.
		logger.Info("sequential operation drive cancelled its work behind a failed sibling; the rollout projection settles the apply",
			"task_count", len(tasks))
		return nil
	}

	// Update apply state based on task outcomes
	logger.Info("executeApplySequential loop finished",
		"task_count", len(tasks),
		"failed_task", failedTask != nil,
		"stopped_by_user", stoppedByUser,
	)
	if err := c.finalizeSequentialApply(ctx, apply, tasks, failedTask, stoppedByUser); err != nil {
		logger.Error("sequential drive exiting without finalizing the apply; it stays active for a later claim to finalize, so its pending control requests stay pending and no terminal summary is posted",
			"deployment", apply.Deployment, "error", err)
		return err
	}
	logger.Info("sequential apply finished", "state", apply.State)
	return nil
}

// taskAction indicates the outcome of a single task execution step.
type taskAction int

// taskStopped and taskHandover both end the loop early without further work, but
// they mean opposite things and must not be merged: taskStopped is an operator
// decision that the apply should durably rest in the stopped state until someone
// starts it again, while taskHandover is this process giving up the drive with
// the apply still active, to be reclaimed and resumed. Recording a handover as an
// operator stop would park every apply a shutdown interrupts.
const (
	taskContinue        taskAction = iota // Task completed successfully, proceed to next
	taskFailed                            // Task failed, stop processing
	taskStopped                           // Task/apply was stopped by user, stop processing
	taskSkip                              // Task is already terminal in storage; move on to the next
	taskAlreadyFailed                     // A previous drive failed the task permanently; it owns the apply's verdict, stop processing
	taskAbort                             // Current owner should exit without changing final state
	taskHandover                          // This drive's context was cancelled; the apply stays active for another driver to claim
	taskMissing                           // The task's row is gone; the drive exits without a verdict and reports the apply undriveable
	taskTargetHeld                        // The engine was refused the target because another run holds it; the drive waits and starts the task again
	taskStartAgain                        // A held table's wait found the task still needed; runEngineTask starts it again and never returns this
	taskHaltedBySibling                   // Another work row of this rollout member failed under on_failure halt; the task was cancelled, and the drive cancels the rest of its work
)

const (
	// targetHeldRetryInterval is how long a drive whose task was refused the
	// target waits before starting the task again. The holder is a run of a
	// schema change — usually the one a displaced driver is bringing down — so
	// it lets go on the scale of seconds, and each attempt is a fresh engine run.
	targetHeldRetryInterval = 5 * time.Second

	// targetHeldWaitCap bounds how long a drive waits in place for another
	// run to release a table. Past it, the drive exits with the apply still
	// active, and the next claim re-plans the target the way any reclaim does.
	targetHeldWaitCap = 10 * time.Minute

	// targetHeldWaitLogInterval is how often a drive still waiting on a held
	// table says so.
	targetHeldWaitLogInterval = time.Minute

	// driveHandoverHaltTimeout bounds how long a drive giving up its apply
	// waits for the engine work it started in this process to come down. It
	// stays well inside storage.ApplyLeaseStaleAfter, so the teardown never
	// outlasts the claim it runs on.
	driveHandoverHaltTimeout = 20 * time.Second
)

// checkTaskReady verifies a task is ready to execute by checking context cancellation
// and re-fetching the task's current state from storage. The caller passes its
// identity-bound drive logger so these lines stay filterable by apply/PR.
func (c *LocalClient) checkTaskReady(ctx context.Context, logger *slog.Logger, task *storage.Task) taskAction {
	if ctx.Err() != nil {
		logger.Info("drive context cancelled before task start; handing the apply back for another driver to claim",
			"task_id", task.TaskIdentifier, "table", task.TableName)
		return taskHandover
	}
	// The re-read decides whether this task's DDL runs, so a read that cannot
	// answer ends the drive attempt without finalizing: skipping the task would
	// let finalization record the apply completed with this task's DDL never run.
	// A storage error leaves the apply active for a later drive to re-read the
	// task and run it. A missing row is reported as undriveable, because the rows
	// that remain would otherwise derive a verdict this task never earned.
	freshTask, err := c.storage.Tasks().Get(ctx, task.TaskIdentifier)
	if err != nil {
		if ctx.Err() != nil {
			logger.Info("drive context cancelled before task start; handing the apply back for another driver to claim",
				"task_id", task.TaskIdentifier, "table", task.TableName)
			return taskHandover
		}
		logger.Error("re-reading task state before start failed; current apply owner will exit for operator retry",
			"task_id", task.TaskIdentifier, "table", task.TableName, "state", task.State, "error", err)
		return taskAbort
	}
	if freshTask == nil {
		logger.Error("task row not found when re-reading it before start; the apply is undriveable and stays claimable until the row is restored or an operator intervenes",
			"task_id", task.TaskIdentifier, "table", task.TableName, "state", task.State)
		return taskMissing
	}
	if freshTask.State == state.Task.Stopped {
		logger.Info("task was stopped by user, skipping", "task_id", task.TaskIdentifier, "table", task.TableName)
		return taskStopped
	}
	// A task a previous drive failed permanently still owns the apply's
	// verdict: skipping it would let finalization derive the apply's outcome
	// from the tasks that remain and record a failed schema change completed.
	// Finalization reads the verdict from the task it is handed, so the
	// in-memory row adopts the stored failure.
	if state.IsState(freshTask.State, state.Task.Failed) {
		logger.Info("task already failed permanently in a previous drive; the apply keeps that verdict",
			"task_id", task.TaskIdentifier, "table", task.TableName, "error", freshTask.ErrorMessage)
		task.State = freshTask.State
		task.ErrorMessage = freshTask.ErrorMessage
		return taskAlreadyFailed
	}
	if state.IsTerminalTaskState(freshTask.State) {
		logger.Info("task already in terminal state, skipping",
			"task_id", task.TaskIdentifier, "table", task.TableName, "state", freshTask.State)
		return taskSkip
	}
	return taskContinue
}

// sequentialEngineApplyRequest builds the engine request for one task in the
// sequential drive. A sharded task carries the shard it targets; propagate it so
// a sharded engine (Strata) receives exactly one target shard — without it the
// engine rejects the work with "expected exactly one target shard, got 0" even
// though the task is correctly shard-tagged. A non-sharded task has an empty
// shard and leaves both shard fields unset, unchanged. The grouped and resume
// drive paths already set TargetShards via taskTargetShards; this is the
// single-task path's equivalent. The identity-bound drive logger rides along
// so engine lines for this task inherit the apply's triage identity.
func sequentialEngineApplyRequest(applyIdentifier, originApplyIdentifier string, task *storage.Task, options map[string]string, creds *engine.Credentials, logger *slog.Logger) *engine.ApplyRequest {
	change := engine.SchemaChange{
		Namespace:    task.Namespace,
		TableChanges: []engine.TableChange{{Table: task.TableName, DDL: task.DDL}},
	}
	if task.Shard != "" {
		change.Shard = engine.Shard{Name: task.Shard}
	}
	req := &engine.ApplyRequest{
		ApplyIdentifier:       applyIdentifier,
		OriginApplyIdentifier: originApplyIdentifier,
		Database:              task.Database,
		Changes:               []engine.SchemaChange{change},
		Options:               options,
		ResumeState:           sequentialDriveResumeState(task),
		Credentials:           creds,
		Logger:                logger,
	}
	if task.Shard != "" {
		req.TargetShards = []string{task.Shard}
	}
	return req
}

// taskChangeMetadata returns the engine metadata the plan stored with the
// change task runs, so the engine applies the change against its plan-time
// record. drivePlan is used unless the task names a different plan, which is
// then loaded. cache holds the drive's plan indexes; a nil cache builds the
// index for this call alone.
func (c *LocalClient) taskChangeMetadata(ctx context.Context, apply *storage.Apply, task *storage.Task, drivePlan *storage.Plan, cache *planMetadataCache) (map[string]string, error) {
	if cache == nil {
		cache = c.newPlanMetadataCache(apply)
	}
	plan := drivePlan
	if plan == nil || (task.PlanID != 0 && task.PlanID != plan.ID) {
		planID, err := planIDForTasks(apply, []*storage.Task{task})
		if err != nil {
			return nil, fmt.Errorf("resolve the plan for task %s: %w", task.TaskIdentifier, err)
		}
		if index, ok := cache.cached(planID); ok {
			return taskMetadataFromIndex(index, task)
		}
		plan, err = c.storage.Plans().GetByID(ctx, planID)
		if err != nil {
			return nil, fmt.Errorf("load plan %d for task %s: %w", planID, task.TaskIdentifier, err)
		}
		if plan == nil {
			return nil, fmt.Errorf("plan %d for task %s does not exist", planID, task.TaskIdentifier)
		}
	}
	return taskMetadataFromIndex(cache.indexFor(plan), task)
}

func taskMetadataFromIndex(index planChangeMetadata, task *storage.Task) (map[string]string, error) {
	metadata, err := index.forTask(task)
	if err != nil {
		return nil, fmt.Errorf("read engine metadata for task %s: %w", task.TaskIdentifier, err)
	}
	return metadata, nil
}

// runEngineTask runs a single DDL on the engine to an outcome: taskContinue
// (completed), taskFailed, taskStopped, taskAbort, or taskHandover.
//
// When the engine refuses to start a task because another run holds the
// target, the task has not failed. That run is usually one an earlier driver of
// this apply started and is still bringing down, so recording a failure would
// spend the apply's retry budget on work that is still running. The drive keeps
// its claim, waits for the holder, and re-plans the target before it starts the
// task again, because the holder may have changed the table in the meantime.
// A wait that outlasts targetHeldWaitCap hands the apply back instead.
func (c *LocalClient) runEngineTask(ctx context.Context, apply *storage.Apply, task *storage.Task, plan *storage.Plan, tasks []*storage.Task, options map[string]string, planMetadata *planMetadataCache) taskAction {
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	var wait heldTargetWait
	for {
		action := c.runEngineTaskAttempt(ctx, apply, task, plan, options, planMetadata)
		if action != taskTargetHeld {
			c.targetHeld.clear(apply.ID)
			return action
		}
		c.observeTargetHeld(ctx, logger, apply, task.TableName)
		if wait.start.IsZero() {
			wait.start, wait.lastLog = time.Now(), time.Now()
			c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
				fmt.Sprintf("Table %s is held by another run of a schema change. Waiting for it to let go before starting", presentation.TaskReasonName(task)), "", "")
		}
		if action := c.waitOutHeldTarget(ctx, logger, apply, plan, task, tasks, &wait); action != taskStartAgain {
			return action
		}
	}
}

// heldTargetWait is one task's wait for another run to release its table,
// across the attempts the engine refuses.
type heldTargetWait struct {
	waits   int
	start   time.Time
	lastLog time.Time
}

// waitOutHeldTarget waits for the held table and re-plans the target, until
// the task should start again (taskStartAgain) or has an outcome without
// starting. A re-plan that fails is retried after the next wait and never
// starts the task; once failures exhaust the poll's error budget the drive
// exits as its own failure.
func (c *LocalClient) waitOutHeldTarget(ctx context.Context, logger *slog.Logger, apply *storage.Apply, plan *storage.Plan, task *storage.Task, tasks []*storage.Task, wait *heldTargetWait) taskAction {
	for verifyFailures := 0; ; {
		if wait.waits >= c.targetHeldMaxWaits() {
			logger.Warn("the table stayed held by another run of a schema change for the whole wait; this driver exits without recording a failure, and the driver that claims the apply next re-plans the target before starting the task",
				append(task.LogAttrs(), "waited", time.Since(wait.start).Round(time.Second), "wait_cap", targetHeldWaitCap)...)
			return taskHandover
		}
		wait.waits++
		if action := c.waitForTargetRelease(ctx, logger, task); action != taskContinue {
			return action
		}
		if time.Since(wait.lastLog) >= targetHeldWaitLogInterval {
			wait.lastLog = time.Now()
			logger.Info("still waiting for another run of a schema change to release the table",
				append(apply.LogAttrs(), "task_id", task.TaskIdentifier, "table", task.TableName, "waited", time.Since(wait.start).Round(time.Second))...)
		}
		action, err := c.recheckTargetAfterHeldWait(ctx, logger, apply, plan, task, tasks)
		if err == nil {
			return action
		}
		verifyFailures++
		if verifyFailures >= maxConsecutiveProgressPollErrors {
			logger.Error("the target could not be re-planned after another run held the table; this driver exits without starting the task, leaving the apply for a later drive",
				append(task.LogAttrs(), "consecutive_failures", verifyFailures, "error", err)...)
			c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelError, storage.LogEventInfo, storage.LogSourceSchemaBot,
				fmt.Sprintf("Table %s could not be checked after another run of a schema change released it. The task was not started. See server logs.", presentation.TaskReasonName(task)), "", "")
			return taskAbort
		}
		logger.Warn("could not re-plan the target after another run held the table; the task is not started, and the drive checks again after its next wait",
			append(task.LogAttrs(), "consecutive_failures", verifyFailures, "error", err)...)
	}
}

// recheckTargetAfterHeldWait re-plans the target before a task that was
// refused the target starts again. While the drive waited, the holder may have
// run this same change to its cutover — a drive that lost the apply leaves
// exactly that behind — or another schema change may have reshaped the table.
// The task's statement runs again only while the re-plan still asks for it.
//
// It returns taskStartAgain when the task should start again, and otherwise
// the task's outcome. An error means the target could not be verified, so the
// task must not start.
func (c *LocalClient) recheckTargetAfterHeldWait(ctx context.Context, logger *slog.Logger, apply *storage.Apply, plan *storage.Plan, task *storage.Task, tasks []*storage.Task) (taskAction, error) {
	replanDDL, err := c.replanTargetSchema(ctx, apply, plan)
	if err != nil {
		return taskAbort, err
	}
	verdict, replanKey := replanVerdictForTask(replanDDL, c.enginePlansEachShard(), task)
	switch verdict {
	case replanCannotAttribute:
		logger.Warn("the re-plan describes the table's namespace as a unit and does not mention this shard; the task starts again with its reviewed statement and the engine decides its outcome",
			task.LogAttrs()...)
		c.logUnattributableTaskStart(ctx, apply, task)
		return taskStartAgain, nil
	case replanChangeLanded:
		logger.Info("table reached the desired schema while the task waited for another run to release it; the task is settled without starting it again", task.LogAttrs()...)
		return c.settleTaskAlreadyOnTarget(ctx, logger, apply, task), nil
	case replanNeedsChange:
	}
	_, landed, err := c.verifyReplannedTaskDDL(task, replanDDL[replanKey], tasks)
	if err != nil {
		logger.Error("the re-plan no longer includes the task's reviewed statement; the task fails rather than run a statement planned against the table's old shape",
			append(task.LogAttrs(), "error", err)...)
		message := fmt.Sprintf("Table %s was released by another run of a schema change, but a fresh plan no longer includes this task's statement, so it was not run. Plan the schema change again.", presentation.TaskReasonName(task))
		return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskFailed(ctx, apply, task, message)), nil
	}
	if landed && !replanKeyedByTaskShard(task, replanKey) {
		logger.Warn("the re-plan describes the table's namespace as a unit and lists only sibling statements; the task starts again with its reviewed statement and the engine decides its outcome",
			task.LogAttrs()...)
		c.logUnattributableTaskStart(ctx, apply, task)
		return taskStartAgain, nil
	}
	if landed {
		logger.Info("the task's statement reached the table while it waited for another run to release it; the task is settled without starting it again", task.LogAttrs()...)
		return c.settleTaskAlreadyOnTarget(ctx, logger, apply, task), nil
	}
	return taskStartAgain, nil
}

// settleTaskAlreadyOnTarget records a task completed whose change reached the
// table without this drive running it. The write must land before the drive
// moves on, since finalization derives the apply's outcome from the task rows.
func (c *LocalClient) settleTaskAlreadyOnTarget(ctx context.Context, logger *slog.Logger, apply *storage.Apply, task *storage.Task) taskAction {
	now := time.Now()
	task.ProgressPercent = 100
	task.CompletedAt = &now
	if err := c.persistTaskStateTransition(ctx, task, apply.ID, state.Task.Completed,
		fmt.Sprintf("Task %s already completed (its change reached the table while it waited for another run to release it)", task.TaskIdentifier)); err != nil {
		logger.Error("persisting the settlement of a task whose change reached the table failed; this driver exits and a later drive redoes the settlement",
			append(task.LogAttrs(), "error", err)...)
		return taskAbort
	}
	return taskContinue
}

// waitForTargetRelease waits out targetHeldRetryInterval before a refused task
// is started again. The wait mirrors the task row the way a poll tick does, so
// the operator's stall check reads a waiting drive as alive.
func (c *LocalClient) waitForTargetRelease(ctx context.Context, logger *slog.Logger, task *storage.Task) taskAction {
	timer := time.NewTimer(c.targetHeldRetryDelay())
	defer timer.Stop()
	select {
	case <-ctx.Done():
		logger.Info("drive context cancelled while waiting for another run to release the table; handing the apply back for another driver to claim",
			"task_id", task.TaskIdentifier, "table", task.TableName)
		return taskHandover
	case <-timer.C:
	}
	if err := c.persistTaskStateTransition(ctx, task, 0, task.State, ""); err != nil {
		if errors.Is(err, storage.ErrApplyLeaseLost) {
			logger.Warn("task write was refused while waiting for another run to release the table because the drive's lease was lost; this driver exits and starts no further task",
				"task_id", task.TaskIdentifier, "table", task.TableName, "error", err)
			return taskAbort
		}
		if errors.Is(err, storage.ErrValueRejected) {
			// The same write is refused every time, so waiting on would leave
			// the row frozen until it reads as a stalled drive.
			logger.Error("task write was refused outright while waiting for another run to release the table; this driver exits and starts no further task",
				"task_id", task.TaskIdentifier, "table", task.TableName, "error", err)
			return taskAbort
		}
		logger.Warn("failed to persist the task while waiting for another run to release the table; the drive starts the task again and retries the write at its next poll",
			"task_id", task.TaskIdentifier, "table", task.TableName, "error", err)
	}
	return taskContinue
}

// targetHeldRetryDelay is how long a refused task waits before it is started
// again. A poll cadence override shortens it the same way it shortens the poll.
func (c *LocalClient) targetHeldRetryDelay() time.Duration {
	if c.taskPollIntervalOverride > 0 {
		return c.taskPollIntervalOverride
	}
	return targetHeldRetryInterval
}

// targetHeldMaxWaits is targetHeldWaitCap counted in default retry intervals.
// A drive waits that many times whatever its retry delay, so a test's shorter
// poll override shortens the wall-clock cap with it.
func (c *LocalClient) targetHeldMaxWaits() int {
	return int(targetHeldWaitCap / targetHeldRetryInterval)
}

// haltEngineWorkLeftByDrive runs as a drive returns and brings down any engine
// work the drive started in this process that is still running (OW-3). Work
// that reached its outcome is only waited for. However the drive ends — a lost
// lease, a stall, an abort for a later retry, a storage error — the work must
// not outlive the claim it ran under: left running, it keeps writing to the
// target with nothing renewing the lease, and a peer that reclaims the apply is
// refused the target.
//
// The halt reaches only the work this drive started. The engine is shared by
// every drive of the target in this process, and the apply this drive hands
// back can already be claimed again here, so the run on the engine may be the
// next drive's.
//
// A drive ended by the operator shutting down leaves the halt to the shutdown,
// which halts every in-process engine once the drives have returned. So does a
// drive already halting when the shutdown begins: the shutdown waits for the
// drives for less than this halt's bound, and a drive still halting would
// make it give up on the engine halts and the claim hand-back for every drive.
//
// A drive with no claim halts nothing. Its owner is the empty owner every run
// started without a claim shares, so halting by it would reach work that is not
// this drive's.
func (c *LocalClient) haltEngineWorkLeftByDrive(ctx context.Context, logger *slog.Logger) {
	if operatorShuttingDown(ctx) {
		logger.Info("drive returned for shutdown; the shutdown halts the engine")
		return
	}
	owner := driveWorkOwner(ctx)
	if owner == "" {
		logger.Warn("drive returned without a claim; halting no engine work, since its empty owner would reach every run started without a claim")
		return
	}
	haltCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), driveHandoverHaltTimeout)
	defer cancel()
	stop := afterOperatorShutdown(ctx, cancel)
	defer stop()
	if err := c.haltEngineWorkOwnedBy(haltCtx, owner); err != nil {
		if operatorShuttingDown(ctx) {
			logger.Info("operator began shutting down while the drive was halting the engine work it started; the shutdown halts the engine",
				"error", err)
			return
		}
		logger.Error("engine work the drive started did not come down as the drive returned; the target stays held, and a driver that reclaims the apply waits for it rather than starting a second run",
			"halt_timeout", driveHandoverHaltTimeout, "error", err)
	}
}

// haltEngineWorkOwnedBy halts the in-process engine work owner started on this
// client's engine.
func (c *LocalClient) haltEngineWorkOwnedBy(ctx context.Context, owner string) error {
	eng := c.getEngine()
	if eng == nil {
		c.logger.Debug("no engine to halt drive work on",
			"database", c.config.Database, "database_type", c.config.Type)
		return nil
	}
	supported, err := engine.HaltEngineWorkOwnedBy(ctx, eng, owner)
	if !supported {
		c.logger.Debug("engine drives its schema changes outside this process; nothing to halt as the drive returns",
			"database", c.config.Database, "database_type", c.config.Type, "engine", eng.Name())
		return nil
	}
	if err != nil {
		return fmt.Errorf("halt engine %s work for database %s (%s) as the drive returns: %w", eng.Name(), c.config.Database, c.config.Type, err)
	}
	return nil
}

// driveWorkOwner names the drive running under ctx by the lease tokens of its
// claim. Every claim gets fresh tokens, so two drives of the same apply in this
// process never share an owner. A caller that drives without a claim is the
// empty owner.
func driveWorkOwner(ctx context.Context) string {
	var applyToken, operationToken string
	if lease, ok := storage.ApplyLeaseFromContext(ctx); ok {
		applyToken = lease.Token
	}
	if lease, ok := storage.OperationLeaseFromContext(ctx); ok {
		operationToken = lease.Token
	}
	if applyToken == "" && operationToken == "" {
		return ""
	}
	return "apply:" + applyToken + "/operation:" + operationToken
}

// withDriveWorkOwner marks the engine work started under ctx as this drive's,
// so the drive's exit halt reaches it and no other drive's does.
func withDriveWorkOwner(ctx context.Context) context.Context {
	return engine.WithWorkOwner(ctx, driveWorkOwner(ctx))
}

// saveSequentialEngineResumeState records the resume state an engine returned
// for an accepted task on the task's apply operation. Stop, cancel, and cutover
// build their engine requests from the recorded state, so an engine that names
// the work it is driving there can be reached by a control request that arrives
// while the task runs. An engine that returns no resume state, or echoes back
// the one the drive sent, reaches its work through its own state, so nothing is
// recorded and a failed write can never halt work that needed no record.
func (c *LocalClient) saveSequentialEngineResumeState(ctx context.Context, task *storage.Task, sent, returned *engine.ResumeState) error {
	if !resumeStateNamesNewWork(sent, returned) {
		c.logger.Debug("engine returned no resume state beyond the one the drive sent; nothing recorded, and control requests reach the work through the engine's own state",
			task.LogAttrs()...)
		return nil
	}
	operationID, err := applyOperationIDForTask(task)
	if err != nil {
		c.logger.Warn("engine returned a resume state for a task with no apply operation to record it on; control requests for this task go to the engine without it",
			append(task.LogAttrs(), "reason", err.Error())...)
		return nil
	}
	if err := c.saveEngineResumeStateForOperation(ctx, operationID, returned); err != nil {
		return fmt.Errorf("save engine resume state for task %s on apply operation %d: %w", task.TaskIdentifier, operationID, err)
	}
	return nil
}

// resumeStateNamesNewWork reports whether an engine's returned resume state
// carries anything beyond the one the drive sent with the request.
func resumeStateNamesNewWork(sent, returned *engine.ResumeState) bool {
	if returned == nil {
		return false
	}
	if sent == nil {
		return true
	}
	return *returned != *sent
}

// runEngineTaskAttempt calls the engine for a single DDL, marks the task
// running, and polls to completion. Besides runEngineTask's outcomes it returns
// taskTargetHeld when the engine was refused the target.
func (c *LocalClient) runEngineTaskAttempt(ctx context.Context, apply *storage.Apply, task *storage.Task, plan *storage.Plan, options map[string]string, planMetadata *planMetadataCache) taskAction {
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply); err != nil {
		logger.Warn("pending stop request processing failed before sequential engine apply; current apply owner will exit for operator retry",
			"task_id", task.TaskIdentifier, "error", err)
		return taskAbort
	} else if standDown {
		return taskStopped
	}
	taskCreds, err := c.credentialsForTask(task)
	if err != nil {
		logger.Error("task failed to resolve namespace credentials",
			"task_id", task.TaskIdentifier, "table", task.TableName, "state", task.State, "namespace", task.Namespace, "error", err)
		return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskFailed(ctx, apply, task, err.Error()))
	}

	// Sequential mode: one DDL per engine call. The task identifier is used as the
	// engine resume key (ResumeState.MigrationContext) so each table's schema
	// change is tracked independently.
	request := sequentialEngineApplyRequest(apply.ApplyIdentifier, apply.GetOptions().OriginApplyIdentifier, task, options, taskCreds, logger)
	metadata, err := c.taskChangeMetadata(ctx, apply, task, plan, planMetadata)
	if err != nil {
		logger.Error("task failed to read the engine metadata its plan stored",
			"task_id", task.TaskIdentifier, "table", task.TableName, "namespace", task.Namespace, "error", err)
		return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskFailed(ctx, apply, task, err.Error()))
	}
	request.Changes[0].TableChanges[0].Metadata = metadata
	needsFiles, err := c.taskNeedsRowSecurityFiles(task)
	if err != nil {
		return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskFailed(ctx, apply, task, fmt.Sprintf("read whether the task's DDL declares row security: %v", err)))
	}
	if needsFiles {
		planID, err := planIDForTasks(apply, []*storage.Task{task})
		if err != nil {
			return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskFailed(ctx, apply, task, fmt.Sprintf("resolve desired schema plan for row security apply: %v", err)))
		}
		plan, err := c.storage.Plans().GetByID(ctx, planID)
		if err != nil {
			return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskFailed(ctx, apply, task, fmt.Sprintf("load desired schema for row security apply: %v", err)))
		}
		if plan == nil {
			return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskFailed(ctx, apply, task, "row security apply has no stored desired schema plan"))
		}
		request.PlanID = plan.PlanIdentifier
		request.SchemaFiles = plan.SchemaFiles
	}
	result, err := c.applyWithEngine(ctx, c.getEngine(), request)

	if err != nil {
		// A cancelled drive's engine error describes the cancellation, not the
		// task, so no verdict is recorded and the next driver re-plans it.
		if c.driveCancelled(ctx, apply, "while the engine was starting task "+task.TaskIdentifier) {
			return taskHandover
		}
		var verdictErr error
		if c.shouldRetryEngineError(err) {
			verdictErr = c.markTaskRetryable(ctx, task, err.Error())
		} else {
			verdictErr = c.markTaskFailed(ctx, apply, task, err.Error())
		}
		logger.Error("task failed",
			"task_id", task.TaskIdentifier, "table", task.TableName, "state", task.State, "error", err)
		return c.failureVerdictAction(apply.ApplyIdentifier, task, verdictErr)
	}
	if !result.Accepted {
		verdictErr := c.markTaskFailed(ctx, apply, task, result.Message)
		logger.Error("task rejected",
			"task_id", task.TaskIdentifier, "table", task.TableName, "state", task.State, "engine_message", result.Message)
		return c.failureVerdictAction(apply.ApplyIdentifier, task, verdictErr)
	}
	if err := c.saveSequentialEngineResumeState(ctx, task, request.ResumeState, result.ResumeState); err != nil {
		return c.abandonUnrecordedEngineWork(ctx, logger, apply, task, taskCreds, result.ResumeState, err)
	}

	if action, ok := c.recordSequentialTaskRunning(ctx, logger, apply, task); !ok {
		return action
	}
	logger.Info("task running", "task_id", task.TaskIdentifier, "table", task.TableName)

	// Poll to completion. Thread the engine's returned resume state into the
	// poll: an engine that names its work in ResumeState.Metadata identifies the
	// operation to report on from it and errors without it, so Progress must
	// carry what Apply returned. An engine that echoes the request's resume state
	// polls with the same state the drive sent.
	pollAction := c.pollTaskToCompletion(ctx, apply, task, taskCreds, result.ResumeState)
	if pollAction == taskAbort || pollAction == taskStopped || pollAction == taskHandover || pollAction == taskTargetHeld || pollAction == taskHaltedBySibling {
		return pollAction
	}

	switch task.State {
	case state.Task.Failed, state.Task.FailedRetryable:
		return taskFailed
	case state.Task.Stopped:
		return taskStopped
	default:
		return taskContinue
	}
}

// recordSequentialTaskRunning stores that the engine accepted a task's work,
// and reports whether the drive may poll it. A refused write ends the attempt:
// the drive returns, and its exit halt brings the accepted work down with it
// (OW-3). A cancelled drive hands the apply back, and a write refused because
// the apply is no longer this driver's stands down without a verdict. Any
// other failure records the task failed_retryable, so the apply pauses for an
// operator retry rather than running work storage does not show as started.
//
// The exit halt reaches only engines that run their work in this process
// (engine.OwnedWorkHalter). An engine that runs its work elsewhere is not
// halted here; its resume state is already recorded, so an operator stop or
// cancel still reaches that work.
func (c *LocalClient) recordSequentialTaskRunning(ctx context.Context, logger *slog.Logger, apply *storage.Apply, task *storage.Task) (taskAction, bool) {
	err := c.markTasksRunning(ctx, apply, []*storage.Task{task})
	if err == nil {
		return taskContinue, true
	}
	if c.driveCancelled(ctx, apply, "while recording that the engine started task "+task.TaskIdentifier) {
		return taskHandover, false
	}
	// A task write can only be fenced by ErrApplyLeaseLost; the predicate's
	// other causes come from the apply store and never reach this write.
	if applyWriteEndsDrive(err) {
		logger.Warn("task is no longer this driver's to run; drive will stand down and halt the engine work it started",
			append(task.LogAttrs(), "error", err)...)
		return taskAbort, false
	}
	logger.Warn("failed to record the accepted engine work as running; pausing the task for operator retry",
		append(task.LogAttrs(), "error", err)...)
	verdictErr := c.markTaskRetryable(ctx, task, fmt.Sprintf("failed to record task running: %v", err))
	return c.failureVerdictAction(apply.ApplyIdentifier, task, verdictErr), false
}

// abandonUnrecordedEngineWork handles an accepted task whose resume state could
// not be recorded. Stop and cancel reach the engine through the recorded state,
// so work left running without it could not be reached by a stop or cancel
// (CO-4). The drive halts the work with the state the engine returned, then
// records the task failed_retryable: a later drive re-plans it, and should the
// halt not have taken, stop and cancel still treat the task as live engine work
// and send it to the engine instead of recording the command over running work.
// An engine that needs the state to reach the work refuses the request, so the
// command fails rather than completing while the work runs.
func (c *LocalClient) abandonUnrecordedEngineWork(ctx context.Context, logger *slog.Logger, apply *storage.Apply, task *storage.Task, creds *engine.Credentials, resumeState *engine.ResumeState, saveErr error) taskAction {
	if haltErr := c.haltUnrecordedEngineWork(ctx, creds, resumeState); haltErr != nil {
		logger.Error("failed to record the engine resume state for an accepted task, and the engine did not halt the work; the task is recorded failed_retryable so a stop or cancel cannot complete while the work runs",
			append(task.LogAttrs(), "error", saveErr, "halt_error", haltErr)...)
	} else {
		logger.Error("failed to record the engine resume state for an accepted task; the engine halted the work and the task is recorded failed_retryable for a later drive",
			append(task.LogAttrs(), "error", saveErr)...)
	}
	verdictErr := c.markTaskRetryable(ctx, task, fmt.Sprintf("record engine resume state: %v", saveErr))
	return c.failureVerdictAction(apply.ApplyIdentifier, task, verdictErr)
}

// haltUnrecordedEngineWork stops accepted work with the resume state the
// engine returned for it. The halt runs detached from the drive's context, so a
// drive that is being cancelled still brings the work down, and is bounded by
// the same deadline as the halt a drive runs as it returns.
func (c *LocalClient) haltUnrecordedEngineWork(ctx context.Context, creds *engine.Credentials, resumeState *engine.ResumeState) error {
	eng := c.getEngine()
	if eng == nil {
		return fmt.Errorf("no engine configured for type: %s", c.config.Type)
	}
	haltCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), driveHandoverHaltTimeout)
	defer cancel()
	if _, err := eng.Stop(haltCtx, &engine.ControlRequest{
		Database:    c.config.Database,
		Credentials: creds,
		ResumeState: resumeState,
	}); err != nil {
		return fmt.Errorf("stop engine %s work for database %s: %w", eng.Name(), c.config.Database, err)
	}
	return nil
}

// Timeouts for idle states where user action is expected.
const (
	// waitingForManualActionTimeout is how long to wait for a manual trigger
	// (deploy or cutover) before auto-cancelling the apply.
	waitingForManualActionTimeout = 14 * 24 * time.Hour

	// defaultRevertWindowDuration is the default revert window period.
	// 30 minutes matches PlanetScale's default.
	defaultRevertWindowDuration = 30 * time.Minute

	// cutoverNotReadyEscalationAfter is how long consecutive not-ready cutover
	// rejections stay at Info before the drive escalates to Error logging and
	// records a timeline event. The window between a backend advertising the
	// cutover gate and accepting a cutover normally lasts seconds; a rejection
	// persisting this long means the backend is not staging the cutover and an
	// operator needs to investigate.
	cutoverNotReadyEscalationAfter = 2 * time.Minute

	// autoSkipRevertEscalationAfter is how long a failing automatic skip-revert
	// (--skip-revert or revert window expiry) stays at Warn before the drive
	// escalates to Error logging and records a timeline event. The engine
	// normally accepts a skip on the first attempt or after a transient busy
	// rejection clears within seconds; a failure persisting this long means
	// the revert window is not closing and an operator needs to investigate.
	autoSkipRevertEscalationAfter = 2 * time.Minute

	// timeoutStopEscalationAfter is how long a failing stop of an apply whose
	// wait for a manual deploy or cutover timed out stays at Warn before the
	// drive escalates to Error logging and records a timeline event. The engine
	// normally accepts the stop on the first attempt or after a transient
	// failure clears within seconds; a failure persisting this long means the
	// apply is not stopping and an operator needs to investigate.
	timeoutStopEscalationAfter = 2 * time.Minute

	// maxConsecutiveCutoverFailures is how many consecutive hard cutover
	// rejections the drive tolerates before settling the apply. The drive is
	// the sole cutover actor, so an unbounded retry would hold the database's
	// deploy queue and lock indefinitely; the bound mirrors the progress-poll
	// consecutive-error bound.
	maxConsecutiveCutoverFailures = 10
)

// atomicPollState tracks mutable state across polling ticks in atomic mode.
type atomicPollState struct {
	lastTaskState   string
	lastLoggedState string
	lastProgressLog time.Time
	terminalErr     error

	// parkedAtCutoverBarrier is set when the drive exits with its engine work
	// parked at the cutover barrier for the deployment-ordered cutover claim.
	// That is the one exit that leaves the work running by design.
	parkedAtCutoverBarrier bool

	// parked paces the poll while the drive holds at a deferred cutover.
	parked parkedPoll

	// loggedSiblingFailureAtCutover is set once the drive has logged that a
	// failed sibling halts its rollout member while its own change is already
	// cutting over, so the line is not repeated on every tick.
	loggedSiblingFailureAtCutover bool

	// progressWriteFailures counts consecutive ticks whose task progress
	// writes did not all land; see pollTaskToCompletion's counterpart.
	progressWriteFailures int

	// controlReadOutage tracks a run of failed pending control request reads,
	// which the drive rides out for the lease staleness window.
	controlReadOutage controlReadOutage

	// stateEnteredAt tracks when the current waiting state was entered,
	// used for timeout enforcement on deferred cutover and revert window. For
	// a deferred deploy or cutover, a claim's first tick takes it from the
	// apply's timeline (whenStateEntered), so the wait spans drive claims.
	stateEnteredAt time.Time

	// timeoutStop remembers what the drive has already told the operator about
	// stopping an apply whose wait for a manual deploy or cutover timed out. It
	// resets whenever the apply's task state changes.
	timeoutStop timeoutStopState

	// revertSkipped is set once the engine accepts SkipRevert, so the drive
	// stops re-attempting it and surfaces skipping_revert while the engine
	// finalizes. A failed or refused attempt leaves it unset.
	revertSkipped bool

	// unstoredRevertSkipAt is when the engine accepted a skip-revert whose
	// revert_skipped_at write has not landed yet. A non-zero value makes every
	// progress tick retry that write with this timestamp until it succeeds, so a
	// driver that claims the apply later reads the skip from storage instead of
	// asking the engine for it again.
	unstoredRevertSkipAt time.Time

	// unstoredRevertSkipEscalated is set once a revert_skipped_at write that
	// keeps failing has been recorded on the timeline, so the escalation lands
	// there once.
	unstoredRevertSkipEscalated bool

	// revertTriggered is set once this drive has seen that the engine accepted
	// an operator revert, either by carrying the revert out itself or by
	// reading the completed durable revert request. It is a shortcut over that
	// durable record, which stays the source of truth, and suppresses
	// skip-revert attempts while progress still reports the lagging
	// revert-window state.
	revertTriggered bool

	// autoSkipRevertLogged is set after the drive records the automatic
	// skip-revert trigger event (--skip-revert or revert window expiry), so
	// retries of a rejected skip do not fill the user-visible timeline with
	// duplicate triggers.
	autoSkipRevertLogged bool

	// autoSkipRevertFailingSince is when the engine first failed or rejected
	// the automatic skip-revert this drive keeps retrying. Used to escalate
	// once the failure has persisted past autoSkipRevertEscalationAfter.
	autoSkipRevertFailingSince time.Time

	// autoSkipRevertEscalated is set once the persisting skip-revert failure
	// has been recorded on the timeline, so the escalation lands there once.
	autoSkipRevertEscalated bool

	// autoSkipRevertRefused is set once the engine refuses the automatic
	// skip-revert for this schema change, so this drive does not ask again and
	// the window waits for an operator's revert or skip-revert.
	autoSkipRevertRefused bool

	// resumeEventLogged is set after this drive claim records the
	// engine-resumed-from-checkpoint timeline event, so the flag the engine
	// reports on every subsequent poll produces one event per claim.
	resumeEventLogged bool

	// cutoverTriggerLogged is set after the drive records the auto-cutover
	// trigger event, so retries of a not-yet-accepted cutover do not fill the
	// user-visible timeline with duplicate triggers.
	cutoverTriggerLogged bool

	// cutoverNotReadySince is when the engine backend first rejected an
	// auto-cutover as not ready; cleared when a cutover is accepted. Used to
	// escalate when the normally seconds-long staging window persists.
	cutoverNotReadySince time.Time

	// cutoverNotReadyEscalated is set once the not-ready window has outlived
	// cutoverNotReadyEscalationAfter and the timeline event was written, so
	// that event is recorded once while the Error log repeats every tick.
	cutoverNotReadyEscalated bool

	// consecutiveCutoverFailures tracks hard (not self-clearing) cutover
	// rejections so the drive settles the apply instead of retrying forever;
	// reset when a cutover is accepted or rejected as merely not ready.
	consecutiveCutoverFailures int

	// consecutiveErrors tracks progress poll failures to fail fast when the
	// engine is unreachable (e.g., branch deleted mid-apply), and paces the
	// next poll while they last (progressPollWait).
	consecutiveErrors int
	// nextPollWait is how long after the last tick began the next poll is
	// due: the plain interval, or the backed-off wait drawn once for the
	// latest failure.
	nextPollWait time.Duration

	// lostWork measures how long the engine has been reporting no active
	// schema change while stored tasks say the work is in flight, so the drive
	// can stop trusting the engine and settle the tasks from the target
	// schema. One tracker covers the whole apply: grouped work is a single
	// engine operation, so the engine loses or keeps all of it together.
	lostWork lostEngineWorkTracker

	// warnedPerShardUnavailable is set after the drive warns that a sharded
	// engine could not report per-shard/row-copy progress, so the warning is
	// emitted once per apply rather than on every poll.
	warnedPerShardUnavailable bool

	lastProgressMetadata      map[string]string
	progressMetadataLeaseLost bool
}

// operationLeaseOnlyDrive reports the operation lease of a drive that holds an
// operation lease and no parent apply lease — the capability shape of an
// operation-scoped drive, which owns its operation row while the parent applies
// row belongs to the parent lease and the rollout projection. It reads the same
// signal ApplyStore.Heartbeat guards on, so a drive can never heartbeat a row
// storage would refuse to let it write.
func operationLeaseOnlyDrive(ctx context.Context) (storage.OperationLease, bool) {
	opLease, hasOpLease := storage.OperationLeaseFromContext(ctx)
	if !hasOpLease {
		return storage.OperationLease{}, false
	}
	if _, hasApplyLease := storage.ApplyLeaseFromContext(ctx); hasApplyLease {
		return storage.OperationLease{}, false
	}
	return opLease, true
}

// heartbeatDriveLease refreshes whichever lease keeps this drive claimed: an
// operation-scoped drive heartbeats its own operation row, every other drive
// heartbeats the parent applies row. Both renew the same staleness clock a peer
// driver reclaims work on, so the drive's liveness is reported wherever its
// claim actually lives.
func (c *LocalClient) heartbeatDriveLease(ctx context.Context, apply *storage.Apply) error {
	if opLease, operationScoped := operationLeaseOnlyDrive(ctx); operationScoped {
		return c.storage.ApplyOperations().Heartbeat(ctx, opLease.OperationID)
	}
	return c.storage.Applies().Heartbeat(ctx, apply.ID)
}

// startApplyHeartbeat starts a background goroutine that heartbeats the drive's
// claim on the client's heartbeat interval, preventing the operator from
// treating it as crashed. A definitively lost lease cancels the drive so the
// displaced driver stops executing. Transient heartbeat errors are retried on
// the next tick — until they have persisted for the full
// storage.ApplyLeaseStaleAfter window, at which point the lease is presumed
// lost (a peer operator can already have reclaimed the stale row) and the drive
// is cancelled the same way. Each write runs under its own deadline
// (storage.HeartbeatLeaseAttempt), so a write that hangs counts as a failure
// toward that window instead of stalling the check behind it. Returns a cancel
// function that stops the heartbeat. Must be deferred by the caller.
func (c *LocalClient) startApplyHeartbeat(ctx context.Context, apply *storage.Apply, cancelApply ...context.CancelFunc) context.CancelFunc {
	hbCtx, cancel := context.WithCancel(ctx)
	stopDrive := func() {
		for _, cancel := range cancelApply {
			if cancel != nil {
				cancel()
			}
		}
		cancel()
	}
	_, operationScoped := operationLeaseOnlyDrive(ctx)
	go func() {
		ticker := time.NewTicker(c.heartbeatInterval)
		defer ticker.Stop()
		lastSuccess := time.Now()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				attemptStart := time.Now()
				err := storage.HeartbeatLeaseAttempt(hbCtx, attemptStart, lastSuccess, func(ctx context.Context) error {
					return c.heartbeatDriveLease(ctx, apply)
				})
				if err == nil {
					lastSuccess = attemptStart
					continue
				}
				if hbCtx.Err() != nil {
					// The drive is shutting down; the failed write is
					// cancellation fallout, not lease trouble.
					return
				}
				if c.applyHeartbeatFailureStopsDrive(hbCtx, apply, err, lastSuccess, operationScoped) {
					stopDrive()
					return
				}
			}
		}
	}()
	return cancel
}

// applyHeartbeatFailureStopsDrive classifies a failed drive heartbeat write and
// reports whether the driver must stop driving: either storage reported the
// lease definitively lost, or heartbeat failures have persisted since
// lastSuccess for the full lease staleness window, so a peer operator can
// already have reclaimed the stale row. A transient failure inside the window,
// including a write that timed out, keeps the drive running and is retried on
// the next tick. operationScoped names which claim went stale in the logs — the
// two are reclaimed by different paths, so an operator triaging a displaced
// drive needs to know which.
func (c *LocalClient) applyHeartbeatFailureStopsDrive(ctx context.Context, apply *storage.Apply, hbErr error, lastSuccess time.Time, operationScoped bool) bool {
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	logger = logger.With("heartbeat_scope", heartbeatScopeName(operationScoped))
	if errors.Is(hbErr, storage.ErrApplyLeaseLost) {
		logger.Warn("heartbeat failed because the drive's lease was lost; local driver will stop executing and writing apply state",
			append(apply.MutableLogAttrs(), "error", hbErr)...)
		metrics.RecordOperatorResumeFailure(ctx, apply.Database, apply.Deployment, apply.Environment, "lease_lost")
		return true
	}
	if time.Since(lastSuccess) >= storage.ApplyLeaseStaleAfter {
		logger.Warn("heartbeat has failed for the full lease staleness window; a peer operator can reclaim the work, so this local driver will stop executing and writing apply state",
			append(apply.MutableLogAttrs(), "last_successful_heartbeat", lastSuccess, "error", hbErr)...)
		metrics.RecordOperatorResumeFailure(ctx, apply.Database, apply.Deployment, apply.Environment, "lease_presumed_lost")
		return true
	}
	if errors.Is(hbErr, storage.ErrLeaseHeartbeatTimedOut) {
		logger.Warn("heartbeat attempt timed out; it counts as a failed heartbeat toward the lease staleness window and will be retried",
			append(apply.MutableLogAttrs(), "last_successful_heartbeat", lastSuccess, "error", hbErr)...)
		return false
	}
	logger.Warn("heartbeat failed; will retry", append(apply.MutableLogAttrs(), "error", hbErr)...)
	return false
}

// heartbeatScopeName renders which row a drive heartbeats, for log triage.
func heartbeatScopeName(operationScoped bool) string {
	if operationScoped {
		return "apply_operation"
	}
	return "apply"
}

// pollForCompletionAtomic polls the engine for progress in atomic mode (all tasks share state).

const (
	// defaultTaskPollInterval is the cadence of a drive's engine progress
	// polls, shared by the sequential and grouped polls.
	defaultTaskPollInterval = 500 * time.Millisecond

	// maxConsecutiveProgressPollErrors bounds how many consecutive progress
	// poll failures a drive tolerates before settling its work, shared by the
	// sequential and grouped polls. An apply that cannot reach a terminal
	// state holds the database's active-apply slot and blocks every later
	// apply.
	maxConsecutiveProgressPollErrors = 10

	// maxConsecutiveTerminalWriteFailures bounds how many consecutive refused
	// writes of a task's terminal state a sequential drive tolerates before it
	// exits and leaves the apply for a later drive. It is a budget of its own
	// rather than the progress poll budget because the failure is different: a
	// poll error is the engine not answering, a terminal-write failure is
	// storage refusing one transition.
	maxConsecutiveTerminalWriteFailures = 10

	// maxTotalTerminalWriteFailures bounds refused terminal writes across one
	// task's poll, however the engine's terminal and in-flight reports
	// interleave. A landed progress write restarts the consecutive budget, and
	// it also keeps the operator's drive liveness signal fresh, so without this
	// ceiling an engine that keeps alternating between finished and in flight
	// would hold the database's active-apply slot forever. It leaves room for
	// one full consecutive run after an earlier one was interrupted.
	maxTotalTerminalWriteFailures = 2 * maxConsecutiveTerminalWriteFailures

	// defaultLostEngineWorkPendingBudget is how long an engine that provisions
	// resources after accepting work may keep reporting no active schema change
	// for a task whose stored state says the work is already in flight, before
	// the drive stops trusting the engine and verifies the target schema
	// directly. An engine declaring engine.SynchronousWorkRegistration needs no
	// budget at all, because a pending report is conclusive the first time it
	// arrives.
	//
	// The budget covers what a pending report cannot distinguish on its own: an
	// engine still cutting a branch or validating a deploy request is reporting
	// real, healthy work it has not begun executing, and an engine that just
	// restarted serves a stale snapshot until it catches up. Both resolve on
	// their own schedule, so it is a duration rather than a count of polls —
	// what it has to outlast is wall-clock engine behaviour, not a number of
	// round trips, and a poll-count budget silently shrinks to nothing whenever
	// the poll cadence is shortened. It is generous because distrusting a
	// provisioning engine too early bounces a healthy apply to retryable and
	// re-drives it, which on an engine that provisions per attempt is worse
	// than waiting, and it stays inside defaultTaskStallWarnInterval so the
	// drive resolves the ambiguity before an operator is told the task looks
	// stalled.
	defaultLostEngineWorkPendingBudget = 2 * time.Minute

	// defaultTaskStallWarnInterval is how long a polled task may sit in the
	// same stored state with unchanged progress fields before the drive warns
	// that the task looks stalled. The warning repeats once per interval, not
	// per poll, so a genuinely stuck task stays visible without flooding logs.
	defaultTaskStallWarnInterval = 5 * time.Minute
)

// taskPollInterval returns a drive's progress poll cadence, shared by the
// sequential and grouped polls.
func (c *LocalClient) taskPollInterval() time.Duration {
	if c.taskPollIntervalOverride > 0 {
		return c.taskPollIntervalOverride
	}
	return defaultTaskPollInterval
}

// taskStallWarnInterval returns how long a polled task may show no state or
// progress movement before the drive warns.
func (c *LocalClient) taskStallWarnInterval() time.Duration {
	if c.taskStallWarnIntervalOverride > 0 {
		return c.taskStallWarnIntervalOverride
	}
	return defaultTaskStallWarnInterval
}

// lostEngineWorkPendingBudget returns how long the drive keeps trusting eng
// when it reports no active schema change for an in-flight task. An engine that
// registers accepted work synchronously gets no budget: it has no
// pending-but-healthy phase to wait out, so the first such report is already
// conclusive. Every other engine gets the full budget, which is the safe
// default — an engine that has not declared itself is assumed to provision
// after accepting work.
func (c *LocalClient) lostEngineWorkPendingBudget(eng engine.Engine) time.Duration {
	if c.lostEngineWorkPendingBudgetOverride > 0 {
		return c.lostEngineWorkPendingBudgetOverride
	}
	if engine.RegistersWorkSynchronously(eng) {
		return 0
	}
	return defaultLostEngineWorkPendingBudget
}

// pollTaskToCompletion polls a single task to completion (sequential mode).
// Each poll tick persists the task row, even when no field moved: the operator
// reads tasks.updated_at as the drive's liveness signal (ApplyDriveStallAfter)
// and cancels a drive whose rows stop advancing, so the write must stay
// unconditional — including through parked states such as deferred cutovers
// and revert windows, where nothing changes tick to tick. A drive held at a
// deferred cutover runs the full poll less often (see parkedPoll), still well
// inside that window.
func (c *LocalClient) pollTaskToCompletion(ctx context.Context, apply *storage.Apply, task *storage.Task, creds *engine.Credentials, resumeState *engine.ResumeState) taskAction {
	eng := c.getEngine()
	logger := c.logger.With(apply.IdentityLogAttrs()...)

	// consecutiveErrors counts failed polls in a row; it bounds the drive and
	// paces its next poll (progressPollWait).
	var consecutiveErrors int
	// terminalWriteFailures counts consecutive failed writes of the task's
	// terminal state. It is separate from consecutiveErrors because every
	// successful poll resets that one, and the poll that finds the task
	// terminal is itself successful. A progress write that lands resets it, so
	// an engine that reports terminal, then in flight, then terminal again
	// gives the second terminal run the full consecutive budget, within the
	// total ceiling below.
	var terminalWriteFailures int
	// totalTerminalWriteFailures counts every failed write of the task's
	// terminal state in this poll and is never reset, so the terminal write is
	// attempted a bounded number of times whatever the engine reports between
	// attempts.
	var totalTerminalWriteFailures int
	// progressWriteFailures counts consecutive failed writes of the task's
	// progress. A write that keeps failing freezes the task row, so the drive
	// ends on it as its own failure instead of polling on until the frozen row
	// reads as a stalled drive.
	var progressWriteFailures int
	// controlReadOutage tracks a run of failed pending control request reads,
	// which the drive rides out for the lease staleness window.
	var controlReadOutage controlReadOutage
	var resumeEventLogged bool
	var lastProgressMetadata map[string]string
	var progressMetadataLeaseLost bool
	lostWork := lostEngineWorkTracker{budget: c.lostEngineWorkPendingBudget(eng)}
	watchdog := taskStallWatchdog{interval: c.taskStallWarnInterval()}
	parked := newParkedPoll()
	var loggedSiblingFailureAtCutover bool
	// nextPollWait is how long after the last tick began the next poll is
	// due, so the time a tick takes is not added to the interval.
	nextPollWait := c.progressPollWait(0)
	tickStart := time.Now()

	for {
		select {
		case <-ctx.Done():
			logger.Info("drive context cancelled while polling; handing the apply back for another driver to claim",
				"task_id", task.TaskIdentifier, "table", task.TableName)
			return taskHandover
		case <-time.After(max(0, nextPollWait-time.Since(tickStart))):
			tickStart = time.Now()
			if !parked.runFullPollWithin(ctx, c.storage, apply, time.Now(), logger, &controlReadOutage, c.controlReadOutageWindow()) {
				continue
			}
			pending, readStart, err := c.loadPendingControlOperationsWithin(ctx, apply, &controlReadOutage)
			if err != nil {
				if ctx.Err() != nil {
					logger.Info("drive context cancelled while reading pending control requests; handing the apply back for another driver to claim",
						"task_id", task.TaskIdentifier, "table", task.TableName)
					return taskHandover
				}
				now := time.Now()
				if controlReadOutage.recordFailure(readStart, now, c.controlReadOutageWindow()) {
					logger.Error("pending control requests have been unreadable for the lease staleness window; this driver hands the apply back for another driver to claim and halts the engine work this process runs",
						"task_id", task.TaskIdentifier, "table", task.TableName,
						"consecutive_read_failures", controlReadOutage.failures, "failing_for", controlReadOutage.failingFor(now), "error", err)
					return taskHandover
				}
				nextPollWait = controlReadOutage.nextPollWait(c.progressPollWait(controlReadOutage.failures), now, c.controlReadOutageWindow())
				logger.Warn("pending control request read failed; the engine work keeps running and the drive reads again at the next poll",
					"task_id", task.TaskIdentifier, "table", task.TableName,
					"consecutive_read_failures", controlReadOutage.failures, "failing_for", controlReadOutage.failingFor(now), "next_poll_in", nextPollWait, "error", err)
				continue
			}
			controlReadOutage.recordSuccess()
			parked.observe(pending)
			if pending.has(storage.ControlOperationCancel, storage.ControlOperationStop) {
				if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply); err != nil {
					logger.Warn("pending stop request processing failed; current apply owner will exit for operator retry",
						"task_id", task.TaskIdentifier, "error", err)
					return taskAbort
				} else if standDown {
					task.State = state.Task.Stopped
					return taskStopped
				}
			}
			standDown, err := c.cancelForFailedSibling(ctx, logger, eng, apply, []*storage.Task{task}, firstTaskMidCutover, &loggedSiblingFailureAtCutover)
			if standDown {
				if err != nil {
					// The engine work is cancelled but this task's row did not
					// record it. The caller records every task of the operation
					// cancelled next, this one included, and returns the error
					// if that write is refused too.
					logger.Warn("halted task's cancelled verdict was not recorded; the drive records it again with the tasks queued behind it",
						"task_id", task.TaskIdentifier, "error", err)
				}
				return taskHaltedBySibling
			}
			if err != nil {
				logger.Warn("halting this operation behind a failed sibling failed; current apply owner will exit for operator retry",
					"task_id", task.TaskIdentifier, "error", err)
				return taskAbort
			}
			if pending.has(storage.ControlOperationCutover) {
				if err := c.processPendingCutoverControlRequest(ctx, apply, []*storage.Task{task}); err != nil {
					logger.Warn("pending cutover request processing failed; current apply owner will exit for operator retry",
						"task_id", task.TaskIdentifier, "error", err)
					return taskAbort
				}
			}
			// Re-fetch task state from storage to detect external changes (e.g., Stop).
			// This also guards against a race where a new apply starts and the engine's
			// runningSchemaChange no longer corresponds to this task.
			freshTask, fetchErr := c.storage.Tasks().Get(ctx, task.TaskIdentifier)
			if fetchErr == nil && freshTask != nil && state.IsTerminalTaskState(freshTask.State) {
				// Task was already marked terminal externally — stop polling
				task.State = freshTask.State
				return taskContinue
			}

			result, err := c.progressWithEngine(ctx, eng, &engine.ProgressRequest{
				Database:    task.Database,
				Credentials: creds,
				ResumeState: resumeState,
			})
			if err != nil {
				// A permanent error can never succeed on retry, so fail immediately
				// rather than waiting out the consecutive-error budget — matching the
				// grouped poll.
				var permanent *engine.PermanentError
				if errors.As(err, &permanent) {
					logger.Error("progress check failed with permanent error",
						"task_id", task.TaskIdentifier, "table", task.TableName, "error", err)
					return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskFailed(ctx, apply, task, fmt.Sprintf("progress polling failed: %v", err)))
				}
				// A transient poll that nonetheless never succeeds must not spin
				// forever: an apply that cannot reach a terminal state holds the
				// database's active-apply slot and blocks every later apply. Fail
				// after a bounded run of errors, matching the grouped poll.
				consecutiveErrors++
				nextPollWait = c.progressPollWait(consecutiveErrors)
				logger.Warn("progress check failed",
					"task_id", task.TaskIdentifier, "table", task.TableName, "error", err, "consecutive_errors", consecutiveErrors, "next_poll_in", nextPollWait)
				if consecutiveErrors >= maxConsecutiveProgressPollErrors {
					if c.shouldRetryEngineError(err) {
						return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskRetryable(ctx, task, fmt.Sprintf("progress polling failed after %d consecutive errors: %v", consecutiveErrors, err)))
					}
					return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskFailed(ctx, apply, task, fmt.Sprintf("progress polling failed after %d consecutive errors: %v", consecutiveErrors, err)))
				}
				continue
			}
			prevState := task.State
			prevCompletedAt := task.CompletedAt
			// A sequential task drives a single DDL, so its progress is the
			// first table's: the same projection the grouped sync applies per
			// task, with the same refinement of a running task into the
			// engine-reported post-copy phase. The no-backward guard keeps the
			// displayed endgame monotonic across engine phases that map back to
			// Running.
			var tp *engine.TableProgress
			if len(result.Tables) > 0 {
				tp = &result.Tables[0]
				c.unrecognizedStatuses.observeTaskStatus(ctx, logger, task, tp.State)
			}
			if result.State == engine.StateFailed && result.TargetHeld {
				logger.Warn("engine was refused the table because another run holds it; the drive waits for that run to let go instead of recording a failure",
					"task_id", task.TaskIdentifier, "table", task.TableName, "engine_message", result.ErrorMessage)
				return taskTargetHeld
			}
			engineTaskState := engineTaskStateClaim(taskStateFromProgressResult(result), tp)

			now := time.Now()
			if engineReportsLostWork(prevState, engineTaskState) {
				pendingFor, exhausted := lostWork.observePending(now)
				if exhausted {
					action, settleErr := c.settleLostEngineWork(ctx, apply, task, result.State)
					if settleErr == nil {
						return action
					}
					if errors.Is(settleErr, storage.ErrApplyLeaseLost) {
						// The target answered; only the settlement write was
						// refused, because a peer now holds the lease. That
						// peer settles the task, so this driver exits rather
						// than counting the refusal as a failed verification
						// and going on to rest and finalize an apply it no
						// longer owns.
						c.logger.Warn("settling lost engine work was refused because the drive's lease was lost; this driver exits and starts no further task",
							append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "engine_state", result.State, "error", settleErr)...)
						return taskAbort
					}
					// Neither the engine nor the target has answered what
					// happened to the work, so count the failed verification
					// against the same bounded error budget as a failed poll —
					// this must never become an unbounded loop.
					consecutiveErrors++
					nextPollWait = c.progressPollWait(consecutiveErrors)
					c.logger.Warn("engine reports no active schema change for an in-flight task and target verification failed; the drive re-verifies at the next poll",
						append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "engine_state", result.State, "consecutive_errors", consecutiveErrors, "next_poll_in", nextPollWait, "error", settleErr)...)
					if consecutiveErrors >= maxConsecutiveProgressPollErrors {
						return c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskRetryable(ctx, task, fmt.Sprintf("engine reports no active schema change for an in-flight task and the target could not be verified after %d consecutive errors across progress polls and target verification. See server logs", consecutiveErrors)))
					}
					continue
				}
				// Inside the budget the engine is still trusted: it may be
				// serving a stale snapshot after a restart, or reporting
				// pending for real work it has not begun executing yet.
				c.logger.Debug("engine reports no active schema change for an in-flight task; still inside the trust budget",
					append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "engine_state", result.State, "pending_for", pendingFor.Round(time.Second))...)
			} else {
				lostWork.reset()
			}

			consecutiveErrors = 0
			nextPollWait = c.progressPollWait(0)
			c.logEngineResumeOnce(ctx, logger, apply, result.ResumedFromCheckpoint, &resumeEventLogged)
			var saveErr error
			lastProgressMetadata, saveErr = c.persistProgressMetadataIfChanged(lastProgressMetadata, result.Metadata, &progressMetadataLeaseLost, func(metadata map[string]string) error {
				return c.saveProgressMetadata(ctx, task, metadata)
			})
			if errors.Is(saveErr, storage.ErrApplyLeaseLost) {
				logger.Debug("progress metadata persistence stopped because the operation lease was lost during failover",
					append(task.LogAttrs(), "error", saveErr)...)
			} else if saveErr != nil {
				logger.Warn("failed to persist engine progress metadata; the drive will retry on the next poll",
					append(task.LogAttrs(), "error", saveErr)...)
			}

			task.State = taskStateWithNoBackwardProgress(prevState, engineTaskState)
			task.UpdatedAt = now
			retryableFailure := state.IsState(task.State, state.Task.FailedRetryable)

			if tp != nil {
				applyEngineTableDisplayFields(task, tp)
			}
			c.recordTaskMovedCopies(logger, task, result.MovedCopies, false)

			if result.State.IsTerminal() {
				if retryableFailure {
					task.CompletedAt = nil
				} else {
					task.CompletedAt = &now
				}
				if result.State == engine.StateCompleted {
					task.ProgressPercent = 100
				}
				if result.State == engine.StateFailed {
					if msg := progressFailureMessage(result); msg != "" {
						task.ErrorMessage = msg
					}
				}
				logMsg := ""
				if task.ApplyID > 0 {
					logMsg = fmt.Sprintf("Task %s finished: engine_state=%s message=%q rows=%d/%d",
						task.TaskIdentifier, result.State, result.Message, task.RowsCopied, task.RowsTotal)
				}
				// The drive moves on to the next task only once this one's
				// outcome is durable: a later task's DDL must never run while
				// storage still records this one in flight, and the apply must
				// never finalize over a task row that never settled.
				// The transition is recorded from the state storage holds, so the
				// durable log names the state the task actually left.
				terminalState := task.State
				task.State = prevState
				if err := c.persistTaskStateTransition(ctx, task, task.ApplyID, terminalState, logMsg); err != nil {
					task.State = prevState
					task.CompletedAt = prevCompletedAt
					attrs := append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "target_state", terminalState, "engine_state", result.State)
					if errors.Is(err, storage.ErrApplyLeaseLost) {
						c.logger.Warn("task finished on the engine but its terminal state was refused because the drive's lease was lost; this driver exits and starts no further task",
							append(attrs, "error", err)...)
						return taskAbort
					}
					terminalWriteFailures++
					totalTerminalWriteFailures++
					attrs = append(attrs, "consecutive_write_failures", terminalWriteFailures, "total_write_failures", totalTerminalWriteFailures)
					if terminalWriteFailures >= maxConsecutiveTerminalWriteFailures {
						c.logger.Error("task finished on the engine but its terminal state could not be persisted; this driver exits without starting further tasks and leaves the apply for a later drive",
							append(attrs, "error", err)...)
						return taskAbort
					}
					if totalTerminalWriteFailures >= maxTotalTerminalWriteFailures {
						c.logger.Error("task finished on the engine but its terminal state could not be persisted across repeated terminal reports interleaved with in-flight ones; this driver exits without starting further tasks and leaves the apply for a later drive",
							append(attrs, "error", err)...)
						return taskAbort
					}
					c.logger.Warn("task finished on the engine but persisting its terminal state failed; the drive retries the write at the next poll and starts no further task until it lands",
						append(attrs, "error", err)...)
					continue
				}
				c.markPolledCopies(ctx, apply, task, prevState)
				logger.Info("task finished",
					"task_id", task.TaskIdentifier,
					"table", task.TableName,
					"engine_state", result.State,
					"engine_message", result.Message,
					"prev_storage_state", prevState,
					"rows_copied", task.RowsCopied,
					"rows_total", task.RowsTotal,
				)
				return taskContinue
			}

			// The watchdog observes every poll so entering or leaving a state
			// always restarts its clock, but a task parked at a gate is
			// motionless by design and warning about it would fire on every
			// deferred cutover and deferred deploy for as long as the operator
			// takes to act.
			if stalledFor, warn := watchdog.observe(now, taskProgressSnapshotOf(task)); warn && !taskWaitsForOperatorAction(task.State) {
				// Throttle state answers the first triage question about a
				// motionless task — is the engine deliberately holding back —
				// without a trip to the task row.
				c.logger.Warn("task state and progress fields are unchanged past the stall-warning interval; the drive continues polling the engine",
					append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "stalled_for", stalledFor.Round(time.Second), "engine_state", result.State, "throttled", task.Throttled, "throttle_reason", task.ThrottleReason)...)
			}

			polledState := task.State
			if err := c.persistTaskStateTransition(ctx, task, 0, polledState, ""); err != nil {
				task.State = prevState
				attrs := append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "target_state", polledState, "engine_state", result.State)
				if errors.Is(err, storage.ErrApplyLeaseLost) {
					c.logger.Warn("task progress write was refused because the drive's lease was lost; this driver exits and starts no further task",
						append(attrs, "error", err)...)
					return taskAbort
				}
				// The observer is not told about progress that did not persist; it
				// sees the row the next landed write produces.
				progressWriteFailures++
				if progressWriteRejectedForGood(err, progressWriteFailures) {
					c.logger.Error("task progress could not be persisted; this driver halts the engine and exits, leaving the apply for a later drive",
						append(attrs, "consecutive_write_failures", progressWriteFailures, "value_rejected", errors.Is(err, storage.ErrValueRejected), "error", err)...)
					c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelError, storage.LogEventInfo, storage.LogSourceSchemaBot,
						fmt.Sprintf("Progress for table %s could not be recorded. The drive stopped the schema change and handed the apply back. See server logs.", task.TableName), "", "")
					return taskAbort
				}
				c.logger.Warn("failed to persist task progress; the drive retries the write at the next poll",
					append(attrs, "consecutive_write_failures", progressWriteFailures, "error", err)...)
				continue
			}
			terminalWriteFailures = 0
			progressWriteFailures = 0

			// The row now says the task waits for its cutover, so a deferred
			// cutover slows its poll until an operator acts.
			if state.IsState(task.State, state.Task.WaitingForCutover) && apply.GetOptions().DeferCutover {
				parked.hold()
			}

			// Notify observer with full apply + tasks context
			if obs := c.getObserver(task.ApplyID); obs != nil {
				if apply, err := c.storage.Applies().Get(ctx, task.ApplyID); err == nil && apply != nil {
					if allTasks, err := c.storage.Tasks().GetByApplyID(ctx, task.ApplyID); err == nil {
						obs.OnProgress(apply, allTasks)
					}
				}
			}
		}
	}
}

// progressWriteRejectedForGood reports that a failed progress write will not
// land by being retried: storage refused a value outright, which it does the
// same way every time, or transient failures ran through the poll's error
// budget.
//
// The budget is counted in polls, so it runs out after a few poll intervals.
// That is far sooner than storage.ApplyLeaseStaleAfter, so a storage brownout
// shorter than the lease window still halts the run and hands the apply back.
// That trade is deliberate. While its writes fail, the run keeps changing the
// target with nothing recording what it did, and every operator surface shows
// progress that has stopped being true. A later drive resumes the apply and
// reads the target before it continues (RV-1), so halting early costs a
// resume, not a change to the target that nothing recorded.
func progressWriteRejectedForGood(err error, consecutiveFailures int) bool {
	if errors.Is(err, storage.ErrValueRejected) {
		return true
	}
	return consecutiveFailures >= maxConsecutiveProgressPollErrors
}

// markTaskFailed sets a task to FAILED state with the given error message and
// persists it. A write that does not land is returned with the task left as it
// arrived, so no caller reads a failure verdict storage never recorded.
//
// A failed task ends its apply's move for good, and no poll follows to report
// what a started DROP moved, so the move is read first and a landed copy is
// recorded on the task. A move that has not run is fenced once the failure has
// landed. A read that cannot reach the target is returned wrapped in
// errDropSettleUnread, which the caller logs as such, so the task stays open
// rather than closing without the copy that holds its table's data.
func (c *LocalClient) markTaskFailed(ctx context.Context, apply *storage.Apply, task *storage.Task, errMsg string) error {
	previous := *task
	copies := c.quarantineCopiesFor(apply)
	if err := copies.recordOn(ctx, task, state.Task.Failed); err != nil {
		*task = previous
		return fmt.Errorf("settle the move of task %s before recording it failed: %w: %w", task.TaskIdentifier, errDropSettleUnread, err)
	}
	now := time.Now()
	task.ErrorMessage = errMsg
	task.CompletedAt = &now
	if err := c.persistTaskStateTransition(ctx, task, 0, state.Task.Failed, ""); err != nil {
		*task = previous
		return fmt.Errorf("persist failed verdict for task %s: %w", task.TaskIdentifier, err)
	}
	// The verdict landed, so the drive goes on whatever the target answers.
	if err := copies.afterWrite(ctx, task); err != nil {
		c.logger.Error("recorded a DROP task failed but could not finish its settle on the target",
			append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "error", err)...)
	}
	return nil
}

// errDropSettleUnread marks a failure verdict that was not recorded because
// the drive could not read the target to settle what the task's DROP moved.
var errDropSettleUnread = errors.New("could not read what the DROP moved on the target")

// markTaskRetryable records a task failure that operator recovery may retry.
// A write that does not land is returned with the task left as it arrived.
func (c *LocalClient) markTaskRetryable(ctx context.Context, task *storage.Task, errMsg string) error {
	previous := *task
	task.ErrorMessage = errMsg
	task.CompletedAt = nil
	if err := c.persistTaskStateTransition(ctx, task, 0, state.Task.FailedRetryable, ""); err != nil {
		*task = previous
		return fmt.Errorf("persist retryable verdict for task %s: %w", task.TaskIdentifier, err)
	}
	return nil
}

// failureVerdictAction returns the drive's next step after it tried to record a
// task failure. Finalization derives the apply's outcome from the failed task,
// so the drive finalizes only over a verdict that landed: a refused write leaves
// the task row in its previous state, and finalizing over it would settle the
// apply from a verdict storage never recorded, reading a retryable failure as
// permanent and cancelling the tasks queued behind it. The drive exits instead,
// with the apply still active for a later claim to re-drive the task.
//
// The decision depends only on whether the write landed; the apply identifier
// is taken rather than the apply so the signature says so.
func (c *LocalClient) failureVerdictAction(applyIdentifier string, task *storage.Task, verdictErr error) taskAction {
	if verdictErr == nil {
		return taskFailed
	}
	attrs := append(task.LogAttrs(), "apply_id", applyIdentifier, "error", verdictErr)
	if errors.Is(verdictErr, storage.ErrApplyLeaseLost) {
		c.logger.Warn("task failure verdict was refused because the drive's lease was lost; this driver exits and starts no further task", attrs...)
		return taskAbort
	}
	if errors.Is(verdictErr, errDropSettleUnread) {
		c.logger.Warn("task failure verdict was not recorded because the target could not be read to settle what the DROP moved; this driver exits without finalizing and leaves the apply active for a later drive", attrs...)
		return taskAbort
	}
	c.logger.Error("task failure verdict could not be persisted; this driver exits without finalizing and leaves the apply active for a later drive", attrs...)
	return taskAbort
}

// engineReportsLostWork reports whether a successful progress poll came back
// with no active schema change (a state that maps to pending) for a task whose
// stored state says the work is already in flight.
//
// This shape means the engine's view and durable storage disagree, but it does
// not by itself mean the work is gone. Pending is an overloaded report: an
// engine serves it while a restarted instance reloads its snapshot, while
// remote work it has genuinely created is still being provisioned or validated,
// and also when it has truly lost (or never had) the work. Only the last case
// can never terminalize the task, and nothing in a single poll tells the three
// apart — so the caller treats this as the start of a timed trust budget rather
// than as evidence.
//
// Only genuinely in-flight stored states count: resting states such as stopped
// or failed_retryable have no active engine work by design, so a pending report
// for them is expected, not disagreement.
func engineReportsLostWork(storedTaskState, engineTaskState string) bool {
	if !state.IsState(engineTaskState, state.Task.Pending) {
		return false
	}
	return state.IsInFlightTaskState(storedTaskState)
}

// lostEngineWorkTracker measures how long an engine has been reporting no
// active schema change for a task storage says is in flight, and reports when
// that has outlasted the budget. It is a clock, not a poll counter, so a
// shorter poll cadence cannot shrink how long the engine is trusted for.
type lostEngineWorkTracker struct {
	budget time.Duration
	since  time.Time
}

// observePending records a poll that reported no active schema change and
// returns how long the run has lasted, plus whether the trust budget is spent.
// The first observation of a run starts the clock and, for an engine with a
// budget, is never exhausted — such an engine always gets at least its full
// budget before the drive stops trusting it. An engine with no budget has
// nothing to wait out, so its first report exhausts immediately.
func (t *lostEngineWorkTracker) observePending(now time.Time) (pendingFor time.Duration, exhausted bool) {
	if t.since.IsZero() {
		t.since = now
		return 0, t.budget <= 0
	}
	pendingFor = now.Sub(t.since)
	return pendingFor, pendingFor >= t.budget
}

// reset clears the run, so a single healthy report buys the engine a fresh
// budget.
func (t *lostEngineWorkTracker) reset() {
	t.since = time.Time{}
}

// settleLostEngineWork resolves a task the engine has stopped reporting on by
// verifying the target schema directly. The engine says no schema change is
// active while durable storage says this task's change is in flight, and that
// divergence outlasted the tolerated staleness window — so engine progress can
// never terminalize the task and the target itself is the only remaining
// authority. Revert-phase tasks rest retryable without a target read; every
// other task settles from the verification verdict (see
// settleLostRevertPhaseTask and settleLostVerifiedTask). A verification error
// is returned for the caller's consecutive-error budget to count.
func (c *LocalClient) settleLostEngineWork(ctx context.Context, apply *storage.Apply, task *storage.Task, engineState engine.State) (taskAction, error) {
	if taskInRevertPhase(task) {
		if err := c.settleLostRevertPhaseTask(ctx, apply, task, engineState); err != nil {
			return taskAbort, err
		}
		return taskFailed, nil
	}
	planID, err := planIDForTasks(apply, []*storage.Task{task})
	if err != nil {
		return taskContinue, fmt.Errorf("resolve plan to verify target schema for task %s: %w", task.TaskIdentifier, err)
	}
	plan, err := c.storage.Plans().GetByID(ctx, planID)
	if err != nil {
		return taskContinue, fmt.Errorf("load plan %d for apply %s to verify target schema for task %s: %w", planID, apply.ApplyIdentifier, task.TaskIdentifier, err)
	}
	if plan == nil {
		return taskContinue, fmt.Errorf("plan not found for apply %s while verifying target schema for task %s", apply.ApplyIdentifier, task.TaskIdentifier)
	}
	replanDDL, err := c.replanTargetSchema(ctx, apply, plan)
	if err != nil {
		return taskContinue, fmt.Errorf("verify target schema for task %s table %s: %w", task.TaskIdentifier, task.TableName, err)
	}
	verdict, _ := replanVerdictForTask(replanDDL, c.enginePlansEachShard(), task)
	if err := c.settleLostVerifiedTask(ctx, apply, task, verdict, engineState, c.quarantineCopiesFor(apply)); err != nil {
		return taskAbort, err
	}
	if verdict == replanChangeLanded {
		return taskContinue, nil
	}
	return taskFailed, nil
}

// settleLostRevertPhaseTask rests a revert-phase task retryable after the
// engine stopped reporting on it. A revert-phase task can never be settled by
// reading the target: the forward change has already cut over, so the live
// schema matches the reviewed target by definition and a match says nothing
// about whether the revert this task was driving ever finished. Completing on
// it would report the apply as a successful schema change while the revert it
// was undoing is gone. Retryable is the only answer a schema read supports.
func (c *LocalClient) settleLostRevertPhaseTask(ctx context.Context, apply *storage.Apply, task *storage.Task, engineState engine.State) error {
	c.logger.Warn("engine reports no active schema change for a revert-phase task; marking it retryable because the target schema cannot settle a revert",
		append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "engine_state", engineState)...)
	previous := *task
	task.ErrorMessage = fmt.Sprintf("engine reports no active schema change while table %s was in its revert phase. A fresh claim will re-drive it", task.TableName)
	task.CompletedAt = nil
	if err := c.persistTaskStateTransition(ctx, task, 0, state.Task.FailedRetryable, ""); err != nil {
		*task = previous
		return fmt.Errorf("persist lost revert-phase task %s settlement: %w", task.TaskIdentifier, err)
	}
	return nil
}

// settleLostVerifiedTask settles a task from its target-verification verdict
// after the engine stopped reporting on it. A target that already has the
// desired schema means the work finished and only its outcome was lost: the
// task completes. A target that still needs the change means the work is
// genuinely gone: the task rests retryable so a fresh claim re-drives it —
// never permanently failed, because nothing about the target is known to be
// broken. A re-plan that cannot speak for the task's scope settles nothing, so
// that task rests retryable too: completion is the one direction a schema read
// must never be guessed in, since it reports the change as made.
func (c *LocalClient) settleLostVerifiedTask(ctx context.Context, apply *storage.Apply, task *storage.Task, verdict replanVerdict, engineState engine.State, copies *quarantineCopies) error {
	previous := *task
	var targetState, logMessage string
	switch verdict {
	case replanChangeLanded:
		// A landed DROP is gone from the target, and no poll will report the
		// copy it moved, so the copy is read from the quarantine first.
		if err := copies.recordOn(ctx, task, state.Task.Completed); err != nil {
			*task = previous
			return fmt.Errorf("settle lost task %s whose change landed: %w", task.TaskIdentifier, err)
		}
		now := time.Now()
		task.ProgressPercent = 100
		task.CompletedAt = &now
		c.logger.Info("engine reports no active schema change and the target already has the desired schema; completing the task",
			append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "engine_state", engineState)...)
		targetState = state.Task.Completed
		logMessage = fmt.Sprintf("Task %s completed: engine no longer reports the schema change and the target has the desired schema", task.TaskIdentifier)
	case replanCannotAttribute:
		c.logger.Warn("engine reports no active schema change and the target re-plan does not cover this task's shard; marking the task retryable for a fresh claim to re-drive",
			append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "engine_state", engineState)...)
		targetState = state.Task.FailedRetryable
		task.ErrorMessage = fmt.Sprintf("engine reports no active schema change for table %s and the target could not be verified for shard %s. A fresh claim will re-drive it", task.TableName, task.Shard)
		task.CompletedAt = nil
	case replanNeedsChange:
		c.logger.Warn("engine reports no active schema change but the target still needs it; marking the task retryable for a fresh claim to re-drive",
			append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "engine_state", engineState)...)
		targetState = state.Task.FailedRetryable
		task.ErrorMessage = fmt.Sprintf("engine reports no active schema change for table %s but the target still needs the change. A fresh claim will re-drive it", task.TableName)
		task.CompletedAt = nil
	default:
		// Every verdict names the state it settles to; one that does not must
		// write nothing rather than a row with an empty state, which no sweep or
		// predicate would ever find again.
		return fmt.Errorf("settle lost task %s: unknown re-plan verdict %d", task.TaskIdentifier, verdict)
	}
	if err := c.persistTaskStateTransition(ctx, task, task.ApplyID, targetState, logMessage); err != nil {
		*task = previous
		return fmt.Errorf("persist lost task %s settlement: %w", task.TaskIdentifier, err)
	}
	if err := copies.afterWrite(ctx, task); err != nil {
		c.logger.Error("settled a lost DROP task but could not finish its settle on the target",
			append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "target_state", targetState, "error", err)...)
	}
	return nil
}

// taskWaitsForOperatorAction reports whether a task's state is one the drive is
// meant to sit in without moving, because the next step belongs to an operator
// rather than to the engine: a held cutover, a deferred deploy, or an open
// revert window. Progress fields do not advance in these states by design, so
// stall detection has nothing to say about them.
func taskWaitsForOperatorAction(taskState string) bool {
	return state.IsState(taskState, state.Task.WaitingForCutover, state.Task.WaitingForDeploy, state.Task.RevertWindow)
}

// taskProgressSnapshot captures the fields whose movement shows a polled task
// is advancing: the stored state plus the progress counters the engine
// refreshes while it works.
type taskProgressSnapshot struct {
	state               string
	rowsCopied          int64
	progressPercent     int
	checksumRowsChecked int64
}

func taskProgressSnapshotOf(task *storage.Task) taskProgressSnapshot {
	return taskProgressSnapshot{
		state:               task.State,
		rowsCopied:          task.RowsCopied,
		progressPercent:     task.ProgressPercent,
		checksumRowsChecked: task.ChecksumRowsChecked,
	}
}

// taskStallWatchdog tracks whether a polled task's state and progress fields
// are moving, so the drive can surface a task that is nominally being polled
// but has shown no movement for a full interval. It only observes and warns —
// it never changes task state.
type taskStallWatchdog struct {
	interval time.Duration
	last     taskProgressSnapshot
	since    time.Time
	lastWarn time.Time
}

// observe records this poll's snapshot and reports whether the task has now
// been motionless for a full interval since movement stopped, rate-limited to
// one warning per interval. The caller logs when warn is true; movement resets
// both the stall clock and the warning latch.
func (w *taskStallWatchdog) observe(now time.Time, snap taskProgressSnapshot) (stalledFor time.Duration, warn bool) {
	if w.since.IsZero() || snap != w.last {
		w.last = snap
		w.since = now
		w.lastWarn = time.Time{}
		return 0, false
	}
	stalledFor = now.Sub(w.since)
	if stalledFor < w.interval {
		return 0, false
	}
	if !w.lastWarn.IsZero() && now.Sub(w.lastWarn) < w.interval {
		return 0, false
	}
	w.lastWarn = now
	return stalledFor, true
}

// shouldRetryEngineError decides whether an engine error pauses the apply as
// failed_retryable for operator recovery instead of failing it permanently.
// An unknown outcome pauses on every database type: the engine could not tell
// whether its backend started the work, and recovery re-observes the work its
// resume state names instead of dispatching it again, so failing the apply
// would leave work that may be running with nothing tracking it.
func (c *LocalClient) shouldRetryEngineError(err error) bool {
	if !engine.IsRetryable(err) {
		return false
	}
	return recoveryResumesFromCheckpoint(c.config.Type) || engine.IsOutcomeUnknown(err)
}

// shouldRetryAcceptedWorkError decides whether an error observing or driving
// work the engine already accepted — a progress poll or an automatic cutover
// attempt on a running grouped apply — pauses the apply as failed_retryable
// instead of failing it permanently. Unlike shouldRetryEngineError, which
// governs the start of engine work, this pause cannot dispatch duplicate work
// on an engine whose recovery reattaches to the work it accepted, so such an
// engine pauses here even though its start errors fail the apply.
func (c *LocalClient) shouldRetryAcceptedWorkError(err error) bool {
	if !engine.IsRetryable(err) {
		return false
	}
	return recoveryResumesFromCheckpoint(c.config.Type) || recoveryReattachesToAcceptedWork(c.config.Type)
}

// shouldPauseAcceptedWork decides whether a retryable error observing,
// driving, or reattaching to work the engine already accepted pauses the apply
// as failed_retryable. It applies shouldRetryAcceptedWorkError, except while
// the apply is in its revert phase: the pause rewrites every non-terminal task
// as failed_retryable, which erases the revert-phase task states that make a
// recovery reattach to the engine instead of settling the tasks from a schema
// comparison that, post-cutover, matches the reviewed target until a revert
// lands. A revert-phase apply is therefore never paused here, so its outcome
// is never decided by that comparison.
func (c *LocalClient) shouldPauseAcceptedWork(apply *storage.Apply, tasks []*storage.Task, err error) bool {
	if revertPhaseInFlight(apply, tasks) {
		c.logger.Warn("apply is in its revert phase, so it fails instead of pausing for retry: a pause would erase the revert-phase task states recovery reattaches by",
			append(apply.LogAttrs(), "error", err)...)
		return false
	}
	return c.shouldRetryAcceptedWorkError(err)
}

// revertPhaseInFlight reports whether the apply or any of its tasks sits in an
// engine-monitored revert phase.
func revertPhaseInFlight(apply *storage.Apply, tasks []*storage.Task) bool {
	return applyInRevertPhase(apply) || firstRevertPhaseTask(tasks, 0) != nil
}

// recoveryReattachesToAcceptedWork reports whether the database type's engine
// keeps accepted work running outside SchemaBot and a re-claimed recovery
// attempt reattaches to it through the persisted engine resume state. Vitess
// applies are deploy requests on an external provider that keep running
// whatever the drive concludes, and a grouped resume hands the stored deploy
// request back to the engine instead of creating a new one. Failing such an
// apply permanently would only abandon a deploy request that is still live.
func recoveryReattachesToAcceptedWork(databaseType string) bool {
	return databaseType == storage.DatabaseTypeVitess
}

// recoveryResumesFromCheckpoint reports whether the database type's engine can
// safely retry a failed attempt: a re-claimed recovery attempt resumes the same
// in-flight work from the engine's durable checkpoint rather than issuing new
// external work. MySQL drives Spirit, which resumes from its checkpoint
// tables. Strata engines are embedder-registered, so the invariant is a
// contract on the registration: an engine registered for Strata must resume
// its in-flight work from a durable checkpoint on a recovery claim, never
// redispatch it — an embedder whose engine cannot honor that must not classify
// its errors retryable. Vitess stays out: its applies are deploy requests on
// an external provider, where an error-path retry could dispatch duplicate
// work — its recovery reconciles through resume state instead. Postgres stays
// out because its engine classifies transient versus permanent failures in its
// progress results, not through errors.
func recoveryResumesFromCheckpoint(databaseType string) bool {
	switch databaseType {
	case storage.DatabaseTypeMySQL, storage.DatabaseTypeStrata:
		return true
	case storage.DatabaseTypeVitess, storage.DatabaseTypePostgres:
		return false
	default:
		// LocalConfig.Type is open-world: embedder-registered engine types
		// (EngineFactories) and the zero-value type used by tests land here
		// and get the conservative disposition — no checkpoint resume, so a
		// failed attempt fails the apply instead of pausing it for a retry
		// that could dispatch duplicate work. Nothing pins the checkpoint
		// contract on those registrations.
		return false
	}
}

// failApplyWithTasks marks all tasks and the apply as failed with the given error.
// If the apply is already in a terminal state (e.g., cancelled by Stop()), the
// apply state is not overwritten.

// cancelTasksQueuedBehindFailure cancels the tasks still pending behind a
// permanently failed task, before the apply's outcome is derived from them. A
// retryable failure leaves them queued for operator recovery.
//
// Each cancellation must land before the outcome does. A pending task row under
// a settled apply is work storage still offers to a drive: a resume would start
// the statement queued behind the failure, and an operation row settled over
// it gets no next claim to cancel it. So a refused write stops here with the
// error and the apply untouched (see refusedTaskVerdict): a whole-apply drive
// leaves the apply active for the next claim to finalize again, and an
// operation drive's error carries ErrTaskVerdictRefused so the operator leaves
// the operation row as found and claimable instead of deriving it from the
// partly settled task set.
//
// handedBack reports that the drive was cancelled while cancelling a task and
// the apply was handed back untouched: the caller stops without an outcome,
// since the task it could not cancel is still pending.
func (c *LocalClient) cancelTasksQueuedBehindFailure(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, failedTask *storage.Task) (handedBack bool, err error) {
	if failedTask == nil || failedTask.State == state.Task.FailedRetryable {
		return false, nil
	}
	for _, task := range tasks {
		if task.State != state.Task.Pending {
			continue
		}
		if err := c.persistTaskStateTransition(ctx, task, 0, state.Task.Cancelled, ""); err != nil {
			if verdictErr := c.refusedTaskVerdict(ctx, apply, task, state.Task.Cancelled, failedTask.ErrorMessage, err); verdictErr != nil {
				return false, verdictErr
			}
			// refusedTaskVerdict answers nil only for a cancelled drive, which it
			// has already logged as a hand-back.
			return true, nil
		}
	}
	return false, nil
}

// cancelTasksQueuedBehindSiblingFailure cancels the tasks of this drive's
// operation that a failed sibling halted before they started. The task that
// was running has already been cancelled with its engine work.
func (c *LocalClient) cancelTasksQueuedBehindSiblingFailure(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) error {
	opLease, ok := operationLeaseOnlyDrive(ctx)
	if !ok {
		return fmt.Errorf("cancel tasks of apply %s queued behind a failed sibling: the drive holds no operation lease", apply.ApplyIdentifier)
	}
	if _, _, _, err := c.markTasksWithState(ctx, tasksForOperation(tasks, opLease.OperationID), apply.ID, StatementIndex[engine.TableProgress]{}, nil, state.Task.Cancelled); err != nil {
		// A refused write leaves the operation's tasks partly settled; the
		// error keeps the operation row claimable so the next drive finishes.
		return fmt.Errorf("%w: cancel tasks of apply %s operation %d queued behind a failed sibling: %w", ErrTaskVerdictRefused, apply.ApplyIdentifier, opLease.OperationID, err)
	}
	return nil
}

// finalizeSequentialApply updates the apply state based on sequential task outcomes.
// Permanent failures cancel remaining pending tasks; retryable failures leave
// pending tasks queued for operator recovery.
//
// The apply-level side effects of the outcome — settling pending control
// requests, releasing the active-apply gauge, and notifying the observer that
// posts the terminal summary — run only once the outcome is durably stored.
// When the apply cannot be reloaded or the outcome write fails, it returns an
// error with the stored apply still active: the drive exits, and the claim
// that picks the apply up next finalizes it and settles its requests then. A
// write that returned an error counts as stored only when outcomeWriteLanded
// proves storage holds it under this drive's lease.
// Once the outcome is stored it returns nil whatever happens to the side
// effects: a failed request settlement is logged and left for the operator's
// post-drive settlement, and the summary still posts.
// A drive whose context was cancelled hands the apply back with nil instead:
// its storage failures describe the cancellation, not the outcome, and the
// caller reads its own context to learn why the drive stopped.
func (c *LocalClient) finalizeSequentialApply(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, failedTask *storage.Task, stoppedByUser bool) error {
	now := time.Now()
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	// A multi-operation drive owns only its operation: the tasks it drove carry
	// the outcome, the operator derives the operation row from them and projects
	// the parent, so the parent terminal write, control-request completion,
	// apply-level metric, and terminal observer are all the operator's to make.
	// Pending tasks after a failed one are still this drive's to settle, and the
	// in-memory outcome is still adopted so the drive's own logs report what the
	// operation settled to rather than the projection's stale running state.
	if suppressParentApplyWrites(ctx) {
		if handedBack, err := c.cancelTasksQueuedBehindFailure(ctx, apply, tasks, failedTask); handedBack || err != nil {
			return err
		}
		c.releaseFailedApplyArtifacts(ctx, apply, tasks, failedTask)
		adoptSequentialOutcome(apply, failedTask, stoppedByUser, now)
		logger.Info("sequential operation drive settled; operator derives the operation row and projects the parent",
			"stopped_by_user", stoppedByUser, "failed_task", failedTask != nil, "settled_state", apply.State)
		return nil
	}
	if freshApply, err := c.storage.Applies().Get(ctx, apply.ID); err != nil {
		if c.driveCancelled(ctx, apply, "before reloading the apply for sequential finalization") {
			return nil
		}
		return fmt.Errorf("reload apply %s (database %s) before sequential finalization: %w", apply.ApplyIdentifier, apply.Database, err)
	} else if freshApply != nil && state.IsTerminalApplyState(freshApply.State) {
		logger.Info("apply already terminal in storage, not overwriting during sequential finalization",
			"stored_state", freshApply.State)
		*apply = *freshApply
		if err := SettlePendingRequestsForTerminalApply(ctx, c.storage, c.logger, apply); err != nil {
			logger.Warn("failed to settle pending control requests for terminal sequential apply",
				"error", err)
		}
		// The writer that settled the apply delivers its own observer. An
		// observer still registered here belongs to this drive's process,
		// which that writer may not be, so the drive delivers it with the
		// task rows that writer stored.
		storedTasks, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
		if err != nil {
			if c.driveCancelled(ctx, apply, "before reloading tasks for the terminal summary of an apply another writer settled") {
				return nil
			}
			// This drive's task copies predate the settling write, so the
			// summary goes out without task rows rather than with stale ones.
			logger.Warn("could not reload tasks for the terminal summary of an apply another writer settled; notifying without them",
				"error", err)
			storedTasks = nil
		}
		c.notifyTerminalObserver(ctx, apply, storedTasks)
		return nil
	}
	previousState := apply.State
	if handedBack, err := c.cancelTasksQueuedBehindFailure(ctx, apply, tasks, failedTask); handedBack || err != nil {
		return err
	}
	// The release runs before the outcome is stored, while this drive still
	// holds the apply, so no later apply can reach the target between the
	// failure and the release. A drive that stores no outcome leaves the apply
	// to the next drive, which releases again and finds nothing left.
	c.releaseFailedApplyArtifacts(ctx, apply, tasks, failedTask)
	adoptSequentialOutcome(apply, failedTask, stoppedByUser, now)
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		if c.driveCancelled(ctx, apply, "while persisting the sequential outcome") {
			return nil
		}
		// The write may have committed with only its reply lost. When storage
		// holds this outcome under this drive's lease, the write landed and
		// the drive goes on to answer for it below.
		landed, stored := c.outcomeWriteLanded(ctx, apply, apply.State, apply.ErrorMessage, err)
		if !landed {
			// The stored apply is still active, so nothing that answers for its
			// outcome may run: a pending control request completed here would
			// resolve an operator's command against an apply storage still
			// reports running, and the observer would post a terminal summary
			// for it.
			return fmt.Errorf("persist sequential outcome %s for apply %s (database %s) from stored state %s: %w",
				apply.State, apply.ApplyIdentifier, apply.Database, previousState, err)
		}
		logger.Warn("the write recording the sequential outcome returned an error, but storage holds it; continuing with the stored outcome",
			append(stored.MutableLogAttrs(), "previous_state", previousState, "error", err)...)
		*apply = *stored
	}
	// A sequential apply's failure reaches the operator through the same
	// apply log stream as every other path, so a failed table does not read
	// as an apply that went terminal for no stated reason.
	switch apply.State {
	case state.Apply.Failed:
		c.logApplyFailure(ctx, apply, previousState, apply.ErrorMessage)
	case state.Apply.FailedRetryable:
		c.logApplyPausedForRetry(ctx, apply, previousState, apply.ErrorMessage)
	}
	if state.IsTerminalApplyState(apply.State) {
		// A start still pending here admitted a claim that read a stored
		// failure before it resumed anything; a start the drive completed
		// when it handed the engine work is no longer pending and stays as
		// answered.
		if state.IsState(apply.State, state.Apply.Failed) {
			c.failPendingStartForFailedApply(ctx, logger, apply, apply.ErrorMessage)
		}
		c.settleRequestsForStoredOutcome(ctx, logger, apply)
	}
	// A stopped apply stays counted until it settles (state.CountsAsActiveApply).
	if !state.IsState(apply.State, state.Apply.Stopped) {
		metrics.AdjustActiveApplies(ctx, -1, apply.Database, apply.Deployment, apply.Environment)
	}

	if apply.State == state.Apply.FailedRetryable {
		if obs := c.getObserver(apply.ID); obs != nil {
			obs.OnProgress(apply, tasks)
		}
		return nil
	}

	c.notifyTerminalObserver(ctx, apply, tasks)
	return nil
}

// adoptSequentialOutcome mutates the in-memory apply to the outcome its
// sequential task results settle to: failed_retryable for a retryable task
// failure, failed for a permanent one, stopped for an operator stop, completed
// otherwise. Callers own persisting (or not persisting) the mutated row.
func adoptSequentialOutcome(apply *storage.Apply, failedTask *storage.Task, stoppedByUser bool, now time.Time) {
	switch {
	case failedTask != nil && failedTask.State == state.Task.FailedRetryable:
		apply.State = state.Apply.FailedRetryable
		apply.ErrorMessage = presentation.TaskFailedReason(failedTask)
		apply.CompletedAt = nil
	case failedTask != nil:
		apply.State = state.Apply.Failed
		apply.ErrorMessage = presentation.TaskFailedReason(failedTask)
		apply.CompletedAt = &now
	case stoppedByUser:
		apply.State = state.Apply.Stopped
	default:
		apply.State = state.Apply.Completed
		apply.CompletedAt = &now
	}
	apply.UpdatedAt = now
}

// The engine owns operation grammar. Detection here only decides whether to
// supply the stored desired schema; it never authorizes execution.
func (c *LocalClient) taskNeedsRowSecurityFiles(task *storage.Task) (bool, error) {
	// Other engines do not use this payload. Do not add a parser requirement
	// to their existing apply path (including custom engines).
	if schema.DialectForDatabaseType(c.config.Type) != schema.DialectPostgres {
		return false, nil
	}
	parser, err := c.statementParser()
	if err != nil {
		return false, err
	}
	rls, ok := parser.(interface {
		DeclaresRowSecurity(string) (bool, error)
	})
	if !ok {
		return false, nil
	}
	// Both an atomic row security change and the create of a new table with
	// its row security are applied against the reviewed files, so either one
	// carries them.
	declares, err := rls.DeclaresRowSecurity(task.DDL)
	if err != nil {
		return false, fmt.Errorf("read whether task %s declares row security: %w", task.TaskIdentifier, err)
	}
	return declares, nil
}
