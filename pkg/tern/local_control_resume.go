package tern

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/presentation"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// Start resumes a stopped schema change.
func (c *LocalClient) Start(ctx context.Context, req *ternv1.StartRequest) (*ternv1.StartResponse, error) {
	// A re-send of a command that already settled is answered before the state
	// checks: the apply's state may be the start's own effect, such as running
	// again or finished.
	if resp, err := c.settledStartCommandResponse(ctx, req); resp != nil || err != nil {
		return resp, err
	}
	apply, startedCount, skippedCount, err := c.resolveStartRequest(ctx, req)
	if err != nil {
		return nil, err
	}
	controlStore := c.storage.ControlRequests()
	if controlStore == nil {
		return nil, fmt.Errorf("control request store is not available")
	}
	metadata, err := json.Marshal(localStartControlRequestMetadata{
		StartedCount: startedCount,
		SkippedCount: skippedCount,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal start control request metadata for apply %s: %w", apply.ApplyIdentifier, err)
	}
	existing, alreadyPending, err := recordControlCommand(ctx, controlStore, &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStart,
		Status:      storage.ControlRequestPending,
		RequestedBy: controlRequestRequester(req.Caller),
		Metadata:    metadata,
	}, req.GetCommandId())
	if err != nil {
		return nil, fmt.Errorf("record start control request for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if existing != nil && existing.Status != storage.ControlRequestPending {
		// The command settled between the lookup above and this record.
		// Recording it again would retry a start that failed without the
		// operator asking.
		return c.settledStartAnswer(apply, existing, req.GetCommandId())
	}
	if alreadyPending {
		c.logger.Info("start request already pending for apply owner",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment)
	} else {
		c.logger.Info("start request queued for apply owner",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStartRequested, storage.LogSourceSchemaBot,
			"Start request queued for apply owner", "", "")
	}
	c.wakeOperator(apply)
	return &ternv1.StartResponse{
		Accepted:     true,
		StartedCount: startedCount,
		SkippedCount: skippedCount,
	}, nil
}

// settledStartCommandResponse answers a start whose command already settled
// the named apply's start request, or returns nil when the start names no
// command or apply, or its command has not settled a request.
func (c *LocalClient) settledStartCommandResponse(ctx context.Context, req *ternv1.StartRequest) (*ternv1.StartResponse, error) {
	commandID := req.GetCommandId()
	if commandID == "" || req.GetApplyId() == "" {
		return nil, nil
	}
	apply, existing, err := c.namedApplyStartRequest(ctx, req.GetApplyId(), commandID)
	if err != nil || apply == nil {
		return nil, err
	}
	settled, err := existing.SettledByControlCommand(commandID)
	if err != nil {
		return nil, fmt.Errorf("check whether command %s settled the start control request for apply %s: %w", commandID, apply.ApplyIdentifier, err)
	}
	if !settled {
		return nil, nil
	}
	return c.settledStartAnswer(apply, existing, commandID)
}

// namedApplyStartRequest loads the apply a start names and its start request,
// to check the start's command against. It returns a nil apply when none has
// that identifier, leaving the refusal to the start checks.
func (c *LocalClient) namedApplyStartRequest(ctx context.Context, applyIdentifier, commandID string) (*storage.Apply, *storage.ApplyControlRequest, error) {
	apply, err := c.storage.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	if err != nil {
		return nil, nil, fmt.Errorf("load apply %s to check start command %s: %w", applyIdentifier, commandID, err)
	}
	if apply == nil {
		c.logger.Debug("start command names an apply that does not exist; leaving the refusal to the start checks",
			"apply_id", applyIdentifier, "command_id", commandID, "database", c.config.Database)
		return nil, nil, nil
	}
	controlStore := c.storage.ControlRequests()
	if controlStore == nil {
		return nil, nil, fmt.Errorf("control request store is not available")
	}
	existing, err := controlStore.GetByOperation(ctx, apply.ID, storage.ControlOperationStart)
	if err != nil {
		return nil, nil, fmt.Errorf("load start control request for apply %s to check command %s: %w", apply.ApplyIdentifier, commandID, err)
	}
	return apply, existing, nil
}

// settledStartAnswer answers a re-send of a start command with the outcome its
// request settled with: a failure with its reason, or acceptance with the
// counts recorded when the start was taken.
func (c *LocalClient) settledStartAnswer(apply *storage.Apply, existing *storage.ApplyControlRequest, commandID string) (*ternv1.StartResponse, error) {
	if existing.Status == storage.ControlRequestFailed {
		c.logger.Info("start command already failed; answering the re-send with its failure",
			append(apply.LogAttrs(), "command_id", commandID, "error_message", existing.ErrorMessage)...)
		return &ternv1.StartResponse{Accepted: false, ErrorMessage: existing.ErrorMessage}, nil
	}
	var recorded localStartControlRequestMetadata
	if len(existing.Metadata) > 0 {
		if err := json.Unmarshal(existing.Metadata, &recorded); err != nil {
			return nil, fmt.Errorf("read start control request metadata for apply %s: %w", apply.ApplyIdentifier, err)
		}
	}
	c.logger.Debug("start command already completed; answering the re-send as accepted",
		append(apply.LogAttrs(), "command_id", commandID)...)
	return &ternv1.StartResponse{Accepted: true, StartedCount: recorded.StartedCount, SkippedCount: recorded.SkippedCount}, nil
}

type localStartControlRequestMetadata struct {
	StartedCount int64 `json:"started_count,omitempty"`
	SkippedCount int64 `json:"skipped_count,omitempty"`
}

// stoppedApplyDiscoveryWindow bounds how far back a start that names no apply
// looks when choosing which stopped change to resume. It is a discovery
// heuristic for picking among candidates, not a safety gate: a start that names
// its apply resumes it however long it has been resting. Refusing a change the
// operator explicitly named, because a timestamp on it is old, reads to them as
// the change not existing — and the re-plan and the engine both still get their
// say on whether its copy is still usable.
const stoppedApplyDiscoveryWindow = 7 * 24 * time.Hour

func (c *LocalClient) resolveStartRequest(ctx context.Context, req *ternv1.StartRequest) (*storage.Apply, int64, int64, error) {
	tasks, err := c.storage.Tasks().GetByDatabase(ctx, c.config.Database)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("get tasks failed: %w", err)
	}

	// Find the target apply: either from the request's apply_id or the most recent stopped apply.
	// We scope to a single apply to avoid cross-contamination: a poller race can
	// erroneously mark tasks from earlier applies as STOPPED (see pollTaskToCompletion).
	var apply *storage.Apply
	// The most recent stopped task discovery passed over for age alone. When
	// nothing lands in the window, its apply is the hint the refusal points at.
	var passedOver *storage.Task

	c.logger.Info("Start: looking for stopped tasks",
		"database", c.config.Database,
		"apply_id", req.ApplyId,
		"task_count", len(tasks),
	)

	if req.ApplyId != "" {
		// Use the explicitly requested apply
		a, err := c.storage.Applies().GetByApplyIdentifier(ctx, req.ApplyId)
		if err != nil {
			return nil, 0, 0, fmt.Errorf("load apply %s before start: %w", req.ApplyId, err)
		}
		if a == nil {
			c.logger.Warn("start rejected because the requested apply does not exist", "apply_id", req.ApplyId, "database", c.config.Database)
			return nil, 0, 0, fmt.Errorf("load apply %s before start: %w", req.ApplyId, storage.ErrApplyNotFound)
		}
		apply = a
		c.logger.Info("Start: found apply", "apply_internal_id", apply.ID, "apply_identifier", apply.ApplyIdentifier, "state", apply.State)
	} else {
		// First pass: find the most recent stopped apply
		for _, task := range tasks {
			if !state.IsState(task.State, state.Task.Stopped) {
				continue
			}
			if time.Since(task.UpdatedAt) > stoppedApplyDiscoveryWindow {
				c.logger.Info("Start: stopped task is older than the discovery window, so an unqualified start passes over it; naming its apply still resumes it",
					append(task.LogAttrs(), "updated_at", task.UpdatedAt, "discovery_window", stoppedApplyDiscoveryWindow)...)
				if passedOver == nil || task.UpdatedAt.After(passedOver.UpdatedAt) {
					passedOver = task
				}
				continue
			}
			if task.ApplyID > 0 {
				a, err := c.storage.Applies().Get(ctx, task.ApplyID)
				if err != nil {
					return nil, 0, 0, fmt.Errorf("load the apply of stopped task %s before start: %w", task.TaskIdentifier, err)
				}
				if a == nil {
					c.logger.Warn("Start: stopped task references an apply that does not exist; skipping it", task.LogAttrs()...)
					continue
				}
				if apply == nil || a.UpdatedAt.After(apply.UpdatedAt) {
					apply = a
				}
			}
		}
	}

	if apply == nil {
		return nil, 0, 0, c.noDiscoverableApplyError(ctx, len(tasks), passedOver)
	}

	// Deferred deploy that isn't ready yet — reject with a clear message.
	if apply.GetOptions().DeferDeploy && !state.IsState(apply.State, state.Apply.WaitingForDeploy) {
		return nil, 0, 0, fmt.Errorf("schema change is not ready for deploy (current state: %s)", apply.State)
	}
	if state.IsState(apply.State, state.Apply.WaitingForDeploy) {
		return apply, 1, 0, nil
	}
	if state.IsState(apply.State, state.Apply.Resuming) {
		return c.joinPendingStart(ctx, apply)
	}
	if !state.IsState(apply.State, state.Apply.Stopped) && !state.IsRunningApplyState(apply.State) {
		return nil, 0, 0, fmt.Errorf("schema change is not stopped (current state: %s)", apply.State)
	}

	var startedCount, skippedCount, queuedCount int64
	var unresumable []string
	for _, task := range tasks {
		if task.ApplyID != apply.ID {
			continue
		}
		if state.IsTerminalTaskState(task.State) {
			// Settled by an earlier drive: the table needs no resuming, and the
			// count is what tells the operator how much of the change is done.
			skippedCount++
			continue
		}
		if state.IsState(task.State, state.Task.Pending) {
			// Queued behind the apply's concurrency limit when the stop landed.
			// It was never started, so there is nothing to resume, and the
			// resumed drive starts it in turn. That is the expected shape of a
			// stopped apply with more work than it runs at once, so it is
			// counted and logged once below rather than warned about per task.
			unresumable = append(unresumable, task.State)
			queuedCount++
			continue
		}
		if !state.IsState(task.State, state.Task.Stopped) {
			// Not resting, so a start has nothing to hand it. Under a claimable
			// apply a driver reaches it on its own; under a terminal one the
			// conflict check settles it.
			unresumable = append(unresumable, task.State)
			c.logger.Warn("Start: task is not resting, so this start does not resume it",
				append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "apply_state", apply.State)...)
			continue
		}
		startedCount++
	}

	if startedCount == 0 {
		return nil, 0, 0, c.noResumableWorkError(apply, len(tasks), skippedCount, unresumable)
	}
	c.logger.Info("Start: resolved resumable work",
		append(apply.LogAttrs(), "started_count", startedCount, "skipped_count", skippedCount,
			"queued_count", queuedCount)...)
	return apply, startedCount, skippedCount, nil
}

// joinPendingStart answers a start that reaches an apply an earlier start is
// still resuming. Several control plane operations share one remote apply, and
// each one's drive asks for the start on its own, so the second can land after
// the first moved the apply to resuming but before the driver finished it. That
// start asks for nothing the pending one is not already doing: it joins it and
// reports the counts the pending one recorded. Refusing it would fail the
// caller's start and leave that caller's targets stopped while the rest of the
// rollout moves on. A resuming apply with no pending start is past the point a
// start can act on, so it is refused as before.
func (c *LocalClient) joinPendingStart(ctx context.Context, apply *storage.Apply) (*storage.Apply, int64, int64, error) {
	controlStore := c.storage.ControlRequests()
	if controlStore == nil {
		return nil, 0, 0, fmt.Errorf("control request store is not available")
	}
	pending, err := controlStore.GetPending(ctx, apply.ID, storage.ControlOperationStart)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("load pending start for resuming apply %s: %w", apply.ApplyIdentifier, err)
	}
	if pending == nil {
		c.logger.Info("Start: apply is resuming with no pending start to join, so this start is refused",
			apply.LogAttrs()...)
		return nil, 0, 0, fmt.Errorf("schema change is not stopped (current state: %s)", apply.State)
	}
	var metadata localStartControlRequestMetadata
	if len(pending.Metadata) > 0 {
		if err := json.Unmarshal(pending.Metadata, &metadata); err != nil {
			return nil, 0, 0, fmt.Errorf("decode pending start metadata for apply %s: %w", apply.ApplyIdentifier, err)
		}
	}
	c.logger.Info("Start: apply is resuming under a pending start; this start joins it",
		append(apply.LogAttrs(), "started_count", metadata.StartedCount, "skipped_count", metadata.SkippedCount)...)
	return apply, metadata.StartedCount, metadata.SkippedCount, nil
}

// noDiscoverableApplyError explains why an unqualified start resolved no apply
// at all. When discovery passed over a stopped task for age alone, the refusal
// names its apply and the command that resumes it anyway — "nothing to resume"
// would send the operator looking for a change that is sitting right there,
// and the hint is only useful on the surface they can see, not in a server log.
func (c *LocalClient) noDiscoverableApplyError(ctx context.Context, taskCount int, passedOver *storage.Task) error {
	if passedOver != nil && passedOver.ApplyID > 0 {
		a, err := c.storage.Applies().Get(ctx, passedOver.ApplyID)
		switch {
		case err != nil:
			c.logger.Warn("Start: failed to load the apply of the stopped task discovery passed over; the refusal cannot name it",
				append(passedOver.LogAttrs(), "error", err)...)
		case a == nil:
			c.logger.Warn("Start: the stopped task discovery passed over points at an apply that no longer exists; the refusal cannot name it",
				passedOver.LogAttrs()...)
		default:
			return fmt.Errorf("schema change %s has been resting longer than the %s an unqualified start searches. Re-issue the start naming %s to resume it anyway",
				a.ApplyIdentifier, stoppedApplyDiscoveryWindow, a.ApplyIdentifier)
		}
	}
	return fmt.Errorf("no stopped schema change to resume (found %d tasks for database %s, none of them stopped within the last %s)",
		taskCount, c.config.Database, stoppedApplyDiscoveryWindow)
}

// noResumableWorkError explains why a start resolved an apply but found nothing
// on it to resume. Each cause asks a different thing of the operator — wait for
// the driver, reconcile the target, name the apply — so they are reported
// separately rather than collapsed into one "nothing to resume".
func (c *LocalClient) noResumableWorkError(apply *storage.Apply, taskCount int, skipped int64, unresumable []string) error {
	switch {
	case len(unresumable) > 0:
		return fmt.Errorf("schema change %s has no stopped work to resume: %d of its tasks are in a state start cannot act on (%s)",
			apply.ApplyIdentifier, len(unresumable), strings.Join(distinctSorted(unresumable), ", "))
	case skipped > 0:
		return fmt.Errorf("schema change %s has no stopped work to resume: all %d of its tasks already reached a terminal state",
			apply.ApplyIdentifier, skipped)
	default:
		return fmt.Errorf("no stopped schema change to resume (found %d tasks for database %s, none of them belonging to apply %s)",
			taskCount, apply.Database, apply.ApplyIdentifier)
	}
}

// distinctSorted reduces repeated task states to a stable, readable list for an
// operator-facing message.
func distinctSorted(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, v := range values {
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	sort.Strings(out)
	return out
}

type deferredDeployStart struct {
	response    *ternv1.StartResponse
	tasks       []*storage.Task
	credentials *engine.Credentials
	resumeState *engine.ResumeState
}

func (c *LocalClient) startDeferredDeploy(ctx context.Context, apply *storage.Apply, caller string) (*deferredDeployStart, error) {
	applyTasks, taskErr := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if taskErr != nil {
		return nil, fmt.Errorf("get tasks for deferred deploy apply %s: %w", apply.ApplyIdentifier, taskErr)
	}
	if len(applyTasks) == 0 {
		return nil, fmt.Errorf("no tasks found for apply %s", apply.ApplyIdentifier)
	}
	eng := c.getEngine()
	if eng == nil {
		return nil, fmt.Errorf("no engine configured for type: %s", c.config.Type)
	}
	// The deferred deploy resolves credentials from applyTasks[0] and drives
	// every task with them, so all tasks must share one namespace: for MySQL it
	// selects the connection schema (per-target overrides can remap it to a
	// different physical schema), so with mixed namespaces every task would
	// silently run against tasks[0]'s schema.
	if usesPerNamespaceCredentials(c.config.Type) {
		if _, err := singleTaskNamespace(applyTasks); err != nil {
			return nil, fmt.Errorf("deferred deploy for apply %s: %w", apply.ApplyIdentifier, err)
		}
	}
	creds, err := c.credentialsForTask(applyTasks[0])
	if err != nil {
		return nil, fmt.Errorf("resolve credentials for deferred deploy task %s: %w", applyTasks[0].TaskIdentifier, err)
	}
	controlReq, err := c.buildControlRequest(ctx, applyTasks[0], creds, eng, engine.ControlStart)
	if err != nil {
		return nil, fmt.Errorf("build deferred deploy request for task %s: %w", applyTasks[0].TaskIdentifier, err)
	}
	c.observeOperationDispatch(ctx)
	result, err := eng.Start(withDriveWorkOwner(ctx), controlReq)
	if err != nil {
		var permanent *engine.PermanentError
		if errors.As(err, &permanent) {
			// The caller settles a permanent refusal the way the automatic
			// start does, so it gets what that needs alongside the engine's
			// refusal, unwrapped so the failure message reads as the engine's.
			return &deferredDeployStart{tasks: applyTasks, credentials: creds, resumeState: controlReq.ResumeState}, err
		}
		return nil, fmt.Errorf("start deferred deploy: %w", err)
	}
	if !result.Accepted {
		return nil, fmt.Errorf("deferred deploy not accepted: %s", result.Message)
	}
	logMessage := "Deferred deploy start requested"
	if caller != "" {
		logMessage += callerApplyLogSuffix(caller)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStartRequested, storage.LogSourceSchemaBot,
		logMessage, state.Apply.WaitingForDeploy, state.Apply.Running)
	return &deferredDeployStart{
		response: &ternv1.StartResponse{
			Accepted:     true,
			StartedCount: 1,
		},
		tasks:       applyTasks,
		credentials: creds,
		resumeState: controlReq.ResumeState,
	}, nil
}

func (c *LocalClient) processPendingStartControlRequest(ctx context.Context, apply *storage.Apply, options map[string]string, releaseAtCutoverBarrier bool) (bool, error) {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStart)
	if err != nil {
		return false, err
	}
	if controlReq == nil {
		return false, nil
	}
	// Bind the apply's identity once so every consumption log line is
	// filterable by apply_id/repo/pr without hand-listing the attrs per call.
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	if stopReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop); err != nil {
		return true, fmt.Errorf("check pending stop before pending start for apply %s: %w", apply.ApplyIdentifier, err)
	} else if stopReq != nil {
		logger.Info("pending start request is waiting for pending stop request to finish",
			"requested_by", controlRequestCaller(controlReq),
			"stop_requested_by", controlRequestCaller(stopReq),
			"state", apply.State)
		return false, nil
	}
	if !state.IsState(apply.State, state.Apply.WaitingForDeploy) {
		return false, nil
	}
	// The engine starts the deploy inside startDeferredDeploy, so every exit
	// before the poll takes it over halts it.
	work := c.trackAcceptedEngineWork(ctx, logger)
	defer work.haltUnlessPolled()
	started, err := c.startDeferredDeploy(ctx, apply, controlRequestCaller(controlReq))
	if err != nil && started != nil {
		// A permanent refusal of an operator's start ends the apply as the
		// automatic start's does: failed with the refusal once the engine
		// confirms nothing is running, even when the engine retired the change
		// it refused, rather than left for the next poll to read as a cancel.
		settled, settleErr := c.settlePermanentStartRefusal(ctx, logger, c.getEngine(), apply, started.tasks, started.credentials, started.resumeState, err)
		if failErr := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, err.Error()); failErr != nil {
			return true, fmt.Errorf("process pending start for apply %s: %w, and failing the pending start request also failed: %w", apply.ApplyIdentifier, err, failErr)
		}
		if settleErr != nil {
			return true, fmt.Errorf("fail apply %s after its start was refused: %w", apply.ApplyIdentifier, settleErr)
		}
		if settled {
			return true, nil
		}
		return true, fmt.Errorf("process pending start for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if err != nil {
		return true, c.answerFailedStart(ctx, apply, controlReq, err)
	}
	resp := started.response
	if resp == nil || !resp.Accepted {
		errorMessage := "not accepted"
		if resp != nil && resp.ErrorMessage != "" {
			errorMessage = resp.ErrorMessage
		}
		if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, errorMessage); err != nil {
			return true, err
		}
		return true, fmt.Errorf("process pending start for apply %s: %s", apply.ApplyIdentifier, errorMessage)
	}
	now := time.Now()
	apply.State = state.Apply.Running
	if apply.StartedAt == nil {
		apply.StartedAt = &now
	}
	// A multi-operation drive owns only its operation: the parent running
	// write is the operator's projection to make — a direct write here fails
	// closed under the operation-only lease and would abort a deploy the
	// engine has already accepted. The start request also stays pending, so
	// sibling operations' deferred-deploy claims can still fire; the claim arm
	// closes once the projection moves the parent out of waiting_for_deploy.
	if suppressParentApplyWrites(ctx) {
		logger.Info("pending start request accepted under operation lease; parent running state is the operator's projection and the request stays pending for sibling operations",
			"requested_by", controlRequestCaller(controlReq))
	} else {
		if err := c.storage.Applies().Update(ctx, apply); err != nil {
			return true, fmt.Errorf("update started deferred deploy apply %s: %w", apply.ApplyIdentifier, err)
		}
		if err := completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart); err != nil {
			return true, err
		}
		logger.Info("pending start request accepted and completed",
			"requested_by", controlRequestCaller(controlReq),
			"state", apply.State)
	}
	work.handToPoll()
	if err := c.pollForCompletionAtomic(ctx, apply, started.tasks, started.credentials, started.resumeState, options, releaseAtCutoverBarrier); err != nil {
		return true, err
	}
	return true, ctx.Err()
}

// localStartSend is one send of a pending start request by a local drive.
type localStartSend struct {
	apply   *storage.Apply
	request *storage.ApplyControlRequest
	// operationID is the operation whose lease the drive holds alone, 0 for a
	// drive of the whole apply. The request row keeps one unknown-outcome stamp
	// per operation, because a start request is shared by a rollout's operations
	// and each sends it on its own.
	operationID int64
	// unknownSince is when an earlier send for operationID lost its answer, zero
	// when none did.
	unknownSince time.Time
}

func newLocalStartSend(ctx context.Context, apply *storage.Apply, request *storage.ApplyControlRequest) (localStartSend, error) {
	send := localStartSend{apply: apply, request: request}
	if opLease, operationScoped := operationLeaseOnlyDrive(ctx); operationScoped {
		send.operationID = opLease.OperationID
	}
	since, err := request.CutoverOutcomeUnknownSince(send.operationID)
	if err != nil {
		return localStartSend{}, err
	}
	send.unknownSince = since
	return send, nil
}

// outcomeStillUnknown reports whether the send left its outcome unknown. The
// engine says so for a send that lost its answer. Once an earlier send has,
// every later error counts too, whatever its kind: none of them shows that the
// earlier send did not begin the deploy.
func (s localStartSend) outcomeStillUnknown(err error) bool {
	return engine.IsOutcomeUnknown(err) || !s.unknownSince.IsZero()
}

// answerFailedStart answers a start the engine did not take and returns the
// error the drive ends with, or nil while the request is held. A send whose
// outcome is unknown keeps the request pending: failing it would tell the
// operator the deploy did not start while it may be running. The first lost
// answer is stamped on the request row, so the window survives a lease handover,
// a later drive sends the start again, and the apply is left as it is for
// progress to move on if the deploy began. Once the window closes the request is
// failed as unconfirmed. Any other error fails the request at once.
func (c *LocalClient) answerFailedStart(ctx context.Context, apply *storage.Apply, request *storage.ApplyControlRequest, sendErr error) error {
	send, err := newLocalStartSend(ctx, apply, request)
	if err != nil {
		return fmt.Errorf("process pending start for apply %s: %w, and reading when an earlier send lost its answer also failed: %w", apply.ApplyIdentifier, sendErr, err)
	}
	if !send.outcomeStillUnknown(sendErr) {
		if failErr := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, sendErr.Error()); failErr != nil {
			return fmt.Errorf("process pending start for apply %s: %w, and failing the pending start request also failed: %w", apply.ApplyIdentifier, sendErr, failErr)
		}
		return fmt.Errorf("process pending start for apply %s: %w", apply.ApplyIdentifier, sendErr)
	}
	settle, err := holdControlRequestWithUnknownOutcome(ctx, c.storage, apply, send.request, send.operationID, send.unknownSince, time.Now(), sendErr, c.logger.With(apply.IdentityLogAttrs()...))
	if err != nil {
		return fmt.Errorf("process pending start for apply %s: %w (and %w)", apply.ApplyIdentifier, sendErr, err)
	}
	if !settle {
		return nil
	}
	// Settle only the revision this send evaluated: a command re-armed on the
	// same row meanwhile has its own window and is not failed with this one's.
	settled, err := settleControlRequestRevisionIfCurrent(ctx, c.storage, c.logger.With(apply.IdentityLogAttrs()...), apply, send.request, storage.ControlRequestFailed, deferredStartUnconfirmedMessage)
	if err != nil {
		return fmt.Errorf("process pending start for apply %s: %s: %w", apply.ApplyIdentifier, deferredStartUnconfirmedMessage, err)
	}
	if !settled {
		return fmt.Errorf("process pending start for apply %s: outcome unknown, and the request was settled or re-armed by another command: %w", apply.ApplyIdentifier, sendErr)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
		deferredStartUnconfirmedMessage, "", "")
	return fmt.Errorf("process pending start for apply %s: %s", apply.ApplyIdentifier, deferredStartUnconfirmedMessage)
}

// deferredStartUnconfirmedMessage answers a local start of a deferred deploy
// whose outcome was still unknown when the window closed. The apply waits for
// its deploy rather than being stopped, so the message says what the operator
// sees in that case. It does not claim the deploy failed.
var deferredStartUnconfirmedMessage = fmt.Sprintf("SchemaBot could not confirm the start: %d minutes after it sent the deploy, it still could not tell whether the deploy began. The schema change's progress shows whether it did. If it still shows waiting for deploy, run start again.", int(startOutcomeUnknownWindow.Minutes()))

// resumeApplySequential processes resumed tasks one at a time in sequence.
// This preserves the sequential behavior of the original apply when --defer-cutover
// was NOT used. Each task gets its own eng.Apply + pollTaskToCompletion cycle.
// It returns ErrApplyTaskRowMissing when a task loaded for this resume no
// longer has a row, so the operator refuses to derive an operation verdict from
// the rows that remain; every other early exit leaves the apply claimable and
// returns nil.
func (c *LocalClient) resumeApplySequential(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, plan *storage.Plan, options map[string]string) error {
	ctx, cancelApply := context.WithCancel(ctx)
	defer cancelApply()
	defer c.startApplyHeartbeat(ctx, apply, cancelApply)()
	// A resumed drive runs the same engine work as the drive that started it, so
	// it needs the same log wiring: without it the engine's own lines stop
	// reaching the apply log stream the moment an apply changes hands, and the
	// stream goes quiet for exactly the drive an operator is trying to read.
	defer c.setupSpiritLogging(ctx, apply, tasks)()
	eng := c.getEngine()
	// Bind the apply's identity once so every line of this sequential resume is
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
			return fmt.Errorf("apply %s task %s: %w", apply.ApplyIdentifier, task.TaskIdentifier, ErrApplyTaskRowMissing)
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

		logger.Info("resumeApplySequential: starting task",
			"iteration", i+1, "total_tasks", len(tasks),
			"task_id", task.TaskIdentifier, "table", task.TableName,
		)

		// Wait for any in-flight engine work to finish before checking schema.
		// Without this, the previous task's cutover might complete between our
		// schema check and the new eng.Apply() call, causing "Duplicate key name".
		// Only work on the task's own table can race it that way, so the wait is
		// scoped to that table where the engine supports it.
		target := drainTargetForTask(task)
		if proceed, err := c.drainEngineForDrive(ctx, apply, eng, &target); err != nil || !proceed {
			return err
		}

		// Verify this table still needs changes before applying. There's a race
		// between re-plan (which reads schema) and Spirit's cutover (which renames
		// the shadow table). If Spirit completed the cutover after the re-plan read
		// the schema, the table already has the desired changes. A target that
		// cannot be re-planned is unverified, so the task is not started on it.
		replanDDL, err := c.replanTargetSchema(ctx, apply, plan)
		if err != nil {
			if c.driveCancelled(ctx, apply, "while re-planning the target before resuming a task") {
				return nil
			}
			logger.Error("could not re-plan the target before resuming the task; the resume stops without starting it, and the apply stays active for a later drive",
				append(task.LogAttrs(), "error", err)...)
			return fmt.Errorf("re-plan before resuming task %s on table %s: %w", task.TaskIdentifier, task.TableName, err)
		}
		verdict, replanKey := replanVerdictForTask(replanDDL, c.enginePlansEachShard(), task)
		if verdict == replanCannotAttribute {
			logger.Warn("the re-plan describes the table's namespace as a unit and does not mention this shard; the task resumes with its reviewed statement and the engine decides its outcome",
				task.LogAttrs()...)
			c.logUnattributableTaskStart(ctx, apply, task)
		} else if verdict == replanChangeLanded {
			logger.Info("table already has desired schema, skipping",
				"task_id", task.TaskIdentifier, "table", task.TableName)
			now := time.Now()
			task.ProgressPercent = 100
			task.CompletedAt = &now
			// The completed state must durably land before the loop moves on:
			// finalization derives the apply's terminal state from these task
			// rows, so proceeding past a refused write — e.g. a lease-guarded
			// update that lost to a peer driver — could terminalize the apply
			// while the task row durably stays non-terminal. Aborting the
			// resume without finalizing leaves the apply claimable, so a later
			// drive redoes this settlement under a current lease.
			if err := c.persistTaskStateTransition(ctx, task, apply.ID, state.Task.Completed,
				fmt.Sprintf("Task %s already completed (the re-plan found its change already on the table)", task.TaskIdentifier)); err != nil {
				logger.Error("resume aborting: persisting the settlement of a task whose change is already on the table failed; the apply stays active for a later drive to redo the settlement",
					"task_id", task.TaskIdentifier, "table", task.TableName, "state", task.State, "error", err)
				return nil
			}
			continue
		} else if _, landed, err := c.verifyReplannedTaskDDL(task, replanDDL[replanKey], tasks); err != nil {
			// The statements this shard now needs no longer include what this
			// task was reviewed with. Fail closed rather than apply unreviewed
			// DDL.
			logger.Error("resume aborting task: the re-plan no longer includes the task's reviewed DDL",
				"task_id", task.TaskIdentifier, "table", task.TableName, "state", task.State, "error", err)
			if verdictAction := c.failureVerdictAction(apply.ApplyIdentifier, task, c.markTaskFailed(ctx, apply, task, err.Error())); verdictAction != taskFailed {
				return nil
			}
			failedTask = task
			break
		} else if landed && !replanKeyedByTaskShard(task, replanKey) {
			logger.Warn("the re-plan describes the table's namespace as a unit and lists only sibling statements; the task resumes with its reviewed statement and the engine decides its outcome",
				task.LogAttrs()...)
			c.logUnattributableTaskStart(ctx, apply, task)
		} else if landed {
			// The table still has pending statements, but every one of them
			// is the reviewed DDL of a sibling task that is not yet terminal:
			// this task's own statement executed before its outcome was
			// recorded. Settle it without re-running the statement; the same
			// durability rule as the raced-cutover branch above applies.
			logger.Info("task statement already landed on the table, skipping", task.LogAttrs()...)
			now := time.Now()
			task.ProgressPercent = 100
			task.CompletedAt = &now
			if err := c.persistTaskStateTransition(ctx, task, apply.ID, state.Task.Completed,
				fmt.Sprintf("Task %s already completed (its statement landed before its outcome was recorded)", task.TaskIdentifier)); err != nil {
				logger.Error("resume aborting: persisting a landed-statement task settlement failed; the apply stays active for a later drive to redo the settlement",
					append(task.LogAttrs(), "error", err)...)
				return nil
			}
			continue
		}

		// The task row moves to running only once the engine accepts the task,
		// so this records that the resume is starting it, not a transition.
		taskID := task.ID
		c.logApplyEvent(ctx, apply.ID, &taskID, storage.LogLevelInfo, storage.LogEventInfo, storage.LogSourceSchemaBot,
			fmt.Sprintf("Resuming task %s (sequential %d/%d)", task.TaskIdentifier, i+1, len(tasks)),
			"", "")

		action = c.runEngineTask(ctx, apply, task, plan, tasks, options, planMetadata)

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
		logger.Info("sequential operation resume cancelled its work behind a failed sibling; the rollout projection settles the apply",
			"task_count", len(tasks))
		return nil
	}

	// Update apply state based on task outcomes
	if err := c.finalizeSequentialApply(ctx, apply, tasks, failedTask, stoppedByUser); err != nil {
		return fmt.Errorf("finalize sequential resume: %w", err)
	}
	logger.Info("sequential resume finished", "state", apply.State)
	return nil
}

// shardTableKey identifies a table change within a specific (namespace, shard).
// A plan is keyed by (Namespace, Shard), so the same table name can appear in
// more than one namespace (multiple Vitess keyspaces) and on more than one shard
// within a namespace; both must be in the key to avoid conflating tasks. For a
// non-sharded engine the shard is empty, so keying degrades to (namespace,
// table) and matches the pre-sharding behavior.
type shardTableKey struct {
	namespace string
	shard     string
	table     string
}

// replanShardTableDDL indexes a re-plan's table changes by
// (namespace, shard, table) -> the DDL statements still pending for that table,
// in plan order, so the resume/recovery path reconciles each task against its
// own namespace and shard. A sharded engine emits one SchemaChange per
// (namespace, shard) and the same table repeats across them, so keying by table
// name alone would conflate tasks: another shard's (or another keyspace's)
// remaining diff could keep this task active, or update it with the wrong DDL.
// Within one (namespace, shard) a table can carry several statements, each its
// own task, so every statement is kept for the task to be matched against.
func replanShardTableDDL(result *engine.PlanResult) map[shardTableKey][]string {
	out := make(map[shardTableKey][]string)
	for _, sc := range result.Changes {
		for _, tc := range sc.TableChanges {
			key := shardTableKey{namespace: sc.Namespace, shard: sc.ShardName(), table: tc.Table}
			out[key] = append(out[key], tc.DDL)
		}
	}
	return out
}

// replanStatementKey identifies one re-planned statement on one
// (namespace, shard, table): the unit a re-plan's execution verdict is about.
type replanStatementKey struct {
	shardTableKey
	ddl string
}

// replanBlockedStatements indexes the statements a re-plan refuses, by
// statement, to the reason it refuses them. The verdict belongs to the target
// that will run the statement, and a resume re-plan is the freshest verdict
// that target has given: a table that fit the direct-execution bound when the
// row was admitted can have grown past it, a grant can have been revoked. A
// statement the same re-plan lists more than once is refused if any listing
// refuses it.
func replanBlockedStatements(result *engine.PlanResult) map[replanStatementKey]string {
	out := make(map[replanStatementKey]string)
	for _, sc := range result.Changes {
		for _, tc := range sc.TableChanges {
			if !strings.EqualFold(tc.ExecutionMode, engine.ExecutionModeBlocked) {
				continue
			}
			out[replanStatementKey{shardTableKey{namespace: sc.Namespace, shard: sc.ShardName(), table: tc.Table}, tc.DDL}] = tc.ModeReason
		}
	}
	return out
}

// replanTargetSchema re-plans the reviewed schema set against the live target
// and indexes the remaining changes by (namespace, shard, table), so callers
// can look up whether each task's table still needs its change.
//
// The plan it returns is all-or-nothing: an engine that cannot read one of the
// target's namespaces fails the whole plan rather than returning the rest, so
// a table's absence from the result means the target has the reviewed schema
// and never means the target could not be asked. Callers that read absence as
// "the change already landed" depend on that, and on the key space this plan
// speaks in — see replanVerdictForTask, which is how a task should be judged
// against it.
func (c *LocalClient) replanTargetSchema(ctx context.Context, apply *storage.Apply, plan *storage.Plan) (map[shardTableKey][]string, error) {
	// The re-plan withholds what the stored plan withheld: those tables were
	// never captured in its original files, so a re-plan that saw them would
	// report them as changes the apply still owes. It drops what the stored
	// plan dropped by name, so a drop the apply has not yet run still reads as
	// owed.
	result, err := c.planWithEngine(ctx, &ternv1.PlanRequest{
		Environment:  apply.Environment,
		IgnoreTables: plan.IgnoreTables(),
		DropTables:   plan.DropTables(),
		// Judged under the policy this apply was admitted with, so a
		// statement it routed directly is not read back as still owed
		// because a re-plan without the policy refused it.
		DirectExecution: DirectExecutionPolicyProto(apply.GetOptions().DirectExecution),
	}, apply.Database, plan.SchemaFiles)
	if err != nil {
		return nil, fmt.Errorf("re-plan check failed: %w", err)
	}
	return replanShardTableDDL(result), nil
}

// replanVerdict is what a re-plan of the reviewed schema set says about one
// task whose engine work has gone quiet.
type replanVerdict int

const (
	// replanNeedsChange: the target still needs this task's change, so the
	// work is genuinely gone.
	replanNeedsChange replanVerdict = iota
	// replanChangeLanded: the target already has the reviewed schema for this
	// task, so the work finished and only its outcome was lost.
	replanChangeLanded
	// replanCannotAttribute: the re-plan does not speak for this task's scope,
	// so its silence is not evidence either way.
	replanCannotAttribute

	// replanVerdictCount is not a verdict. It stays last so a test can range
	// over every verdict and prove each one settles a task to a real state.
	replanVerdictCount
)

// replanVerdictForTask judges one task against a target re-plan.
//
// A table still in the re-plan needs its change. A table absent from it is
// where the caller has to be careful: absence only means "already applied"
// when the re-plan actually covers the scope the task ran in. A shard-scoped
// dispatch tags its tasks with the shard they ran on, but not every engine's
// Plan speaks per shard: an engine that fans a change out to its shards behind
// one endpoint reports the namespace as a unit. A shard-tagged task can never
// match such a whole-namespace key, so reading its absence as success would
// complete a shard's change on evidence that never mentioned the shard. It is
// unattributable instead, and no caller completes it on that evidence.
//
// Coverage comes from two places. An engine that plans each shard on its own
// declares it (plansEachShard, see engine.ShardKeyedPlanning), and its plan
// covers every namespace, including one whose every shard already has the
// change and which its plan therefore does not mention at all. Without the
// declaration, a plan that keys any of the namespace's tables by shard is read
// as covering the namespace's shards.
//
// A namespace-unit re-plan that still lists the table is read as needing the
// change on the task's shard too, whether or not the engine declares that it
// plans each shard: the declaration settles a task the plan is silent about,
// never one the plan still asks for. An unattributable task runs its reviewed
// statement again. Either can be wrong for a shard that already has the
// change, but it is wrong in the direction that runs the statement rather than
// the direction that reports a change as made. Running it is not free. Most
// statements a shard already has fail the second time, such as MySQL adding a
// column the shard already has, and the apply fails on a change that may have
// landed; the operator plans the schema change again to see the target as it
// is. Some succeed instead: MySQL names an unnamed index or foreign key itself,
// so adding one again leaves the shard with two. That is why an engine that
// can say its plan covers every shard should declare it. Callers record each
// such start in the apply's timeline (logUnattributableTaskStart), so the
// outcome traces back to this decision.
//
// The returned key is where the re-plan's statements for the task live when
// it needs the change. When that is the namespace unit's key rather than the
// task's own, the statements describe the namespace, so the task's statement
// missing from them is not evidence that it landed on the shard; callers check
// this with replanKeyedByTaskShard before settling on that absence.
func replanVerdictForTask(replanDDL map[shardTableKey][]string, plansEachShard bool, task *storage.Task) (replanVerdict, shardTableKey) {
	key := shardTableKey{namespace: task.Namespace, shard: task.Shard, table: task.TableName}
	if _, needsChange := replanDDL[key]; needsChange {
		return replanNeedsChange, key
	}
	if task.Shard != "" {
		unitKey := shardTableKey{namespace: task.Namespace, table: task.TableName}
		if _, needsChange := replanDDL[unitKey]; needsChange {
			return replanNeedsChange, unitKey
		}
		if !plansEachShard && !replanCoversShards(replanDDL, task.Namespace) {
			return replanCannotAttribute, key
		}
	}
	return replanChangeLanded, key
}

// enginePlansEachShard reports whether this client's engine declares that its
// Plan lists every shard that still needs a change (engine.ShardKeyedPlanning).
func (c *LocalClient) enginePlansEachShard() bool {
	return engine.PlansEachShard(c.getEngine())
}

// replanKeyedByTaskShard reports whether the re-plan statements read for a
// task came from the task's own shard rather than its namespace as a unit.
// Only then does the task's statement missing from them mean it landed.
func replanKeyedByTaskShard(task *storage.Task, replanKey shardTableKey) bool {
	return replanKey.shard == task.Shard
}

// logUnattributableTaskStart records in the apply's timeline that a task runs
// its reviewed statement on a re-plan that could not say whether the task's
// shard already has the change.
func (c *LocalClient) logUnattributableTaskStart(ctx context.Context, apply *storage.Apply, task *storage.Task) {
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
		fmt.Sprintf("A fresh plan could not tell whether table %s on shard %s already has its change, so the task runs its reviewed statement again. If the engine reports the change as already present, plan the schema change again to see the target as it is.", task.TableName, task.Shard), "", "")
}

// replanCoversShards reports whether a re-plan described the namespace one
// shard at a time, which is what makes a shard-tagged table's absence from it
// meaningful.
func replanCoversShards(replanDDL map[shardTableKey][]string, namespace string) bool {
	for key := range replanDDL {
		if key.namespace == namespace && key.shard != "" {
			return true
		}
	}
	return false
}

// drainEngineForDrive waits for in-process engine work to exit before the
// drive reads the target, for as long as the drive's context lasts. A drive
// whose claim is gone has its context cancelled, so it never sits behind a run
// for longer than it holds the apply. It reports whether the drive may go on;
// a drive cancelled while it waited, or as the wait ended, hands the apply
// back without verifying or starting anything.
//
// target names the table the drive is about to start work on, or is nil when
// the drive covers the whole apply. An engine that runs each table's work on
// its own waits only for that table's work, so other schema changes keep
// running; any other engine waits for all of its work.
func (c *LocalClient) drainEngineForDrive(ctx context.Context, apply *storage.Apply, eng engine.Engine, target *engine.DrainTarget) (bool, error) {
	if err := drainEngineWork(ctx, eng, target); err != nil {
		if c.driveCancelled(ctx, apply, "while waiting for in-process engine work to exit") {
			return false, nil
		}
		return false, fmt.Errorf("wait for in-process engine work before driving apply %s: %w", apply.ApplyIdentifier, err)
	}
	if c.driveCancelled(ctx, apply, "as in-process engine work exited") {
		return false, nil
	}
	return true, nil
}

// drainTargetForTask names the table a task changes.
func drainTargetForTask(task *storage.Task) engine.DrainTarget {
	return engine.DrainTarget{Namespace: task.Namespace, Shard: task.Shard, Table: task.TableName}
}

// drainEngineWork waits for the engine's in-flight work that could race a
// drive on target: only that table's work when the engine drains tables
// independently and the drive names one, otherwise all of it. An engine with
// no background work to drain has nothing to wait for.
func drainEngineWork(ctx context.Context, eng engine.Engine, target *engine.DrainTarget) error {
	if targetDrainer, ok := eng.(engine.TargetDrainer); ok && target != nil {
		if err := targetDrainer.DrainTargetContext(ctx, *target); err != nil {
			return fmt.Errorf("drain engine work on table %s.%s shard %q: %w", target.Namespace, target.Table, target.Shard, err)
		}
		return nil
	}
	drainer, ok := eng.(engine.Drainer)
	if !ok {
		return nil
	}
	if err := drainer.DrainContext(ctx); err != nil {
		return fmt.Errorf("drain engine work: %w", err)
	}
	return nil
}

// replanResult holds the result of replanAndFilterTasks.
type replanResult struct {
	// ActiveTasks are the tasks the drive still has to weigh, in drive order.
	// A task that still needs changes carries the DDL the re-plan would now
	// run and, where the re-plan refuses that statement, the blocked verdict
	// it reached. A task a previous drive failed permanently is kept exactly
	// as stored, with its reviewed DDL, for the drive to read as the apply's
	// verdict; it needs no change, so the count of active tasks is not a
	// count of remaining work.
	ActiveTasks []*storage.Task
	// CompletedCount is the number of tasks marked completed (no longer in diff).
	CompletedCount int64
	// ReattachOnly reports that a task stays active although the re-plan
	// refused it permanently (keepRefusedTaskForAcceptedWork). The resume then
	// lets the engine reattach only to work that has already started
	// (engine.ApplyOptionReattachOnly), so the refusal still keeps the engine
	// from starting anything on the drifted target (RV-1).
	ReattachOnly bool
}

// resumeEngineOptions returns the options a grouped resume hands the engine:
// the apply's own, plus engine.ApplyOptionReattachOnly when the re-plan kept a
// task it refused. The caller's map is never changed.
func resumeEngineOptions(options map[string]string, rp *replanResult) map[string]string {
	if !rp.ReattachOnly {
		return options
	}
	withReattachOnly := maps.Clone(options)
	if withReattachOnly == nil {
		withReattachOnly = map[string]string{}
	}
	withReattachOnly[engine.ApplyOptionReattachOnly] = "true"
	return withReattachOnly
}

// replanAndFilterTasks re-plans against the current DB state to determine which
// tasks still need changes. Tasks whose tables no longer appear in the diff, or
// whose own statement already landed, are marked completed. Remaining tasks get
// their DDL updated from the re-plan result. A task a previous drive failed
// permanently is neither settled nor re-planned: it stays active as stored for
// the drive to read as the apply's verdict. A task whose change landed but
// whose engine accepted work the resume must reattach to
// (taskReattachesToAcceptedWork) is not settled either: it stays active as
// stored, and engine progress decides its outcome. A task whose table the
// re-plan finds drifted from its reviewed DDL is refused, unless that same
// accepted work exists for it: then it stays active with its reviewed DDL
// (keepRefusedTaskForAcceptedWork), and the result's ReattachOnly limits the
// engine to reattaching to work that has started. Used by the resume paths that pick
// up an apply whose tables may have completed before a stop or crash.
func (c *LocalClient) replanAndFilterTasks(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, plan *storage.Plan) (*replanResult, error) {
	replanOut, err := c.planWithEngine(ctx, &ternv1.PlanRequest{
		Environment:     apply.Environment,
		IgnoreTables:    plan.IgnoreTables(),
		DropTables:      plan.DropTables(),
		DirectExecution: DirectExecutionPolicyProto(apply.GetOptions().DirectExecution),
	}, apply.Database, plan.SchemaFiles)
	if err != nil {
		return nil, fmt.Errorf("re-plan failed: %w", err)
	}

	// Index the re-plan's remaining changes by (namespace, shard, table) so each
	// task is reconciled against its own namespace and shard rather than conflated
	// with same-named tables in other keyspaces or on other shards.
	replanDDL := replanShardTableDDL(replanOut)
	blockedStatements := replanBlockedStatements(replanOut)

	// Partition tasks: already-done vs still-needed
	now := time.Now()
	var activeTasks []*storage.Task
	var completedCount int64
	reattachOnly := false
	resumeCopies := c.quarantineCopiesFor(apply)
	for _, task := range tasks {
		if state.IsState(task.State, state.Task.Completed) {
			continue
		}
		if state.IsState(task.State, state.Task.Reverted) {
			// Terminal: the revert already landed for this task. It carries no
			// remaining resume work, and re-activating it would flip a terminal
			// task back to running until the engine re-terminalizes it.
			c.logger.Debug("leaving reverted task terminal during resume re-plan", task.LogAttrs()...)
			continue
		}
		if state.IsState(task.State, state.Task.Failed) {
			// A task a previous drive failed permanently already holds the
			// apply's outcome, and the drive reads that verdict from the stored row
			// (checkTaskReady). A schema match does not overturn it: the live
			// table can match the reviewed target after a failure (a statement
			// that landed before the engine reported failing, or a change
			// applied outside SchemaBot), and settling the task completed here
			// would let the apply finish as a success, running its remaining
			// tasks after a permanent failure. The task stays active as stored,
			// with its reviewed DDL, for the drive to weigh.
			c.logger.Info("keeping failed task as stored through resume re-plan; the drive reads its verdict from the stored row",
				task.LogAttrs()...)
			activeTasks = append(activeTasks, task)
			continue
		}
		if taskInRevertPhase(task) {
			// Post-cutover, the live schema matches the reviewed target by
			// definition: the change is applied and the engine is holding the
			// revert window open or unwinding it. A schema match therefore says
			// nothing about this task settling — completing it here would
			// terminalize the apply as a success while the engine reverts the
			// schema change underneath it. The task stays active (reviewed DDL
			// untouched) so the resume reattaches to the engine and the task's
			// terminal state comes from engine progress, never from this
			// schema comparison.
			c.logger.Info("keeping revert-phase task active through resume re-plan; engine progress decides its terminal state",
				task.LogAttrs()...)
			activeTasks = append(activeTasks, task)
			continue
		}
		verdict, replanKey := replanVerdictForTask(replanDDL, c.enginePlansEachShard(), task)
		if verdict == replanCannotAttribute {
			// The re-plan's silence says nothing about this shard, and
			// completion is the one direction it must never be guessed in.
			// The task stays active with its reviewed statement, and the
			// engine decides its outcome.
			c.logger.Warn("resume re-plan describes the table's namespace as a unit and does not mention this shard; keeping the task active with its reviewed statement",
				task.LogAttrs()...)
			c.logUnattributableTaskStart(ctx, apply, task)
			activeTasks = append(activeTasks, task)
			continue
		}
		replanned := replanDDL[replanKey]
		if verdict == replanChangeLanded {
			reattach, err := c.taskReattachesToAcceptedWork(ctx, task)
			if err != nil {
				return nil, err
			}
			if reattach {
				c.keepAcceptedWorkTaskActive(task)
				activeTasks = append(activeTasks, task)
				continue
			}
			// A DROP that settles here is not replayed, so the copy its earlier
			// attempt moved is read from the quarantine before the task closes.
			if err := resumeCopies.recordOn(ctx, task, state.Task.Completed); err != nil {
				return nil, err
			}
			// The re-plan diffs the reviewed target (plan.SchemaFiles) against
			// this shard's live schema. A table dropping out of that diff means
			// live already matches the reviewed target, so there is no remaining
			// resume work for it — treat it as completed rather than drifted.
			// A task that paused on a retryable failure arrives here with that
			// failure's message still on it; the settlement is its outcome, so
			// the completed row carries no error.
			task.ProgressPercent = 100
			task.ErrorMessage = ""
			task.CompletedAt = &now
			// The completed state must durably land before the task counts as
			// settled: the caller derives parent apply state from this
			// partition, so proceeding past a refused write — e.g. a
			// lease-guarded update that lost to a peer driver — would
			// terminalize the apply while the task row durably stays
			// non-terminal. Failing the re-plan releases the drive for a later
			// claim to redo this settlement under a current lease.
			if err := c.persistTaskStateTransition(ctx, task, apply.ID, state.Task.Completed,
				fmt.Sprintf("Task %s already completed (live schema matches the reviewed target)", task.TaskIdentifier)); err != nil {
				return nil, fmt.Errorf("persist completed state for task %s whose table left the resume re-plan diff: %w", task.TaskIdentifier, err)
			}
			if err := resumeCopies.afterWrite(ctx, task); err != nil {
				c.logger.Error("completed a DROP task whose table left the resume re-plan diff but could not finish its settle on the target",
					append(task.LogAttrs(), "apply_id", apply.ApplyIdentifier, "error", err)...)
			}
			completedCount++
		} else {
			// Fail closed if the re-plan would apply DDL this task was not
			// reviewed with: the re-plan recomputes the delta against live
			// schema, so on a drifted deployment it can produce unreviewed DDL
			// that overwriting task.DDL would silently apply.
			ddl, landed, err := c.verifyReplannedTaskDDL(task, replanned, tasks)
			if err != nil {
				keep, keepErr := c.keepRefusedTaskForAcceptedWork(ctx, task, err)
				if keepErr != nil {
					return nil, keepErr
				}
				if !keep {
					return nil, err
				}
				activeTasks = append(activeTasks, task)
				reattachOnly = true
				continue
			}
			if landed && !replanKeyedByTaskShard(task, replanKey) {
				// The unit's statements are the namespace's, not the shard's:
				// the task's own statement missing from them says nothing about
				// whether it reached this shard. The task stays active with its
				// reviewed statement, and the engine decides its outcome.
				c.logger.Warn("resume re-plan describes the table's namespace as a unit and lists only sibling statements; keeping the task active with its reviewed statement",
					task.LogAttrs()...)
				c.logUnattributableTaskStart(ctx, apply, task)
				activeTasks = append(activeTasks, task)
				continue
			}
			if landed {
				reattach, err := c.taskReattachesToAcceptedWork(ctx, task)
				if err != nil {
					return nil, err
				}
				if reattach {
					c.keepAcceptedWorkTaskActive(task)
					activeTasks = append(activeTasks, task)
					continue
				}
				// The table is still in the diff, but only for the reviewed
				// DDL of siblings that will still run it: this task's own
				// statement executed before its outcome was recorded. Settle
				// it under the same durability rule as the table-absent branch.
				c.logger.Info("task statement already landed; settling it without re-executing",
					task.LogAttrs()...)
				task.ProgressPercent = 100
				task.CompletedAt = &now
				if err := c.persistTaskStateTransition(ctx, task, apply.ID, state.Task.Completed,
					fmt.Sprintf("Task %s already completed (its statement landed before its outcome was recorded)", task.TaskIdentifier)); err != nil {
					return nil, fmt.Errorf("persist completed state for task %s whose statement landed before its outcome was recorded: %w", task.TaskIdentifier, err)
				}
				completedCount++
				continue
			}
			task.DDL = ddl
			c.tightenReplannedTaskVerdict(task, blockedStatements, replanStatementKey{replanKey, ddl})
			activeTasks = append(activeTasks, task)
		}
	}

	return &replanResult{ActiveTasks: activeTasks, CompletedCount: completedCount, ReattachOnly: reattachOnly}, nil
}

// tightenReplannedTaskVerdict marks a task blocked when the resume re-plan
// refuses its statement now. The row keeps the verdict it was admitted with
// otherwise: a verdict is only ever tightened here, never relaxed, so the
// resumed drive's blocked-row gate judges what this target says today rather
// than a verdict frozen at admission.
func (c *LocalClient) tightenReplannedTaskVerdict(task *storage.Task, blockedStatements map[replanStatementKey]string, key replanStatementKey) {
	reason, blocked := blockedStatements[key]
	if !blocked || task.EngineBlocked() {
		return
	}
	c.logger.Warn("resume re-plan now refuses a task's statement; the resumed drive will refuse the row",
		append(task.LogAttrs(), "mode_reason", reason)...)
	task.ExecutionMode = engine.ExecutionModeBlocked
	task.ModeReason = reason
}

// taskInRevertPhase reports whether the task sits in an engine-monitored
// revert-phase state: the revert window is open or a revert is in flight.
// While a task is in one of these states, comparing live schema against the
// reviewed target proves nothing about the task's outcome — a match is the
// expected live state until a revert lands, and a mismatch just means the
// revert already landed.
func taskInRevertPhase(task *storage.Task) bool {
	return state.IsState(task.State, state.Task.RevertWindow, state.Task.Reverting)
}

// taskReattachesToAcceptedWork reports whether a resume must reattach to
// engine work the task's stored resume state names, instead of settling the
// task from a schema comparison. It holds for a non-terminal task on an engine
// whose recovery reattaches to accepted work (recoveryReattachesToAcceptedWork)
// when the task's operation has persisted resume state recording a deploy
// request: the engine handed the work to the provider, and it keeps running
// there whatever this drive concludes.
//
// The signal is the recorded deploy request, not a cutover. The engine records
// the request's ID before the provider has finished computing its diff, so the
// row also names a request that was never deployed. That is safe to reattach
// to: the engine's resume reads the provider's own state for the request and
// handles each one it can be in, so the engine-reported state decides the
// task's outcome, never the stored row.
//
// After an accepted cutover the live schema matches the reviewed target, so a
// schema match cannot tell a finished change from one whose revert window is
// open. The task states that would say so are not reliable here: the polls
// that record the revert window can fail and pause the apply, which rewrites
// the tasks as failed_retryable, and a crashed drive leaves them cutting_over.
// Settling such a task completed would finish the apply with its revert
// window never offered. Keeping it active lets the resume reattach to the
// deploy request, and engine progress decides the task's terminal state.
//
// The deploy request is read from the PlanetScale resume blob through
// psMetadataForStorage, the projection tern already reads that blob through
// for display and revert deadlines; only the Vitess database type reaches the
// read. A storage read failure and an undecodable blob are errors marked
// errGroupedResumeStateUnavailable, so the resume fails rather than settles a
// task whose engine work it cannot rule out, and the drive exits without
// recording a terminal state: the re-plan runs again inside the grouped
// launch, where an unmarked error would fail the apply permanently and
// abandon the accepted deploy request.
func (c *LocalClient) taskReattachesToAcceptedWork(ctx context.Context, task *storage.Task) (bool, error) {
	if !recoveryReattachesToAcceptedWork(c.config.Type) {
		return false, nil
	}
	if state.IsTerminalTaskState(task.State) {
		return false, nil
	}
	stored, err := c.loadStoredEngineResumeState(ctx, task, "resume re-plan settlement")
	if err != nil {
		return false, fmt.Errorf("%w: load engine resume state before settling task %s from the resume re-plan: %w", errGroupedResumeStateUnavailable, task.TaskIdentifier, err)
	}
	if stored == nil {
		return false, nil
	}
	meta, err := decodePSMetadataForStorage(stored.Metadata)
	if err != nil {
		return false, fmt.Errorf("%w: decode engine resume state before settling task %s from the resume re-plan: %w", errGroupedResumeStateUnavailable, task.TaskIdentifier, err)
	}
	return meta != nil && meta.DeployRequestID != 0, nil
}

// keepAcceptedWorkTaskActive logs why a task the resume re-plan would have
// settled stays active instead: taskReattachesToAcceptedWork holds for it.
func (c *LocalClient) keepAcceptedWorkTaskActive(task *storage.Task) {
	c.logger.Info("keeping task active through resume re-plan although the re-plan finds its change landed: its stored resume state records a deploy request, so the resume reattaches to it and engine progress decides its terminal state",
		task.LogAttrs()...)
}

// keepRefusedTaskForAcceptedWork decides whether a task the resume re-plan
// verification refused permanently stays active instead of failing the resume.
// The verification refuses when the live schema no longer matches what the
// task was reviewed with, and also when it matches but the resume still cannot
// run the task. A refused task stays active when taskReattachesToAcceptedWork
// holds for it: its stored resume state records a deploy request, which may be
// running outside SchemaBot, and failing the apply would abandon it with
// nothing tracking it. The task keeps its reviewed DDL, so the resume never
// runs the re-planned statement. The caller then sets ReattachOnly, so the
// engine reattaches only to a deploy request that has started and refuses one
// that never did, which keeps the refusal fail-closed (RV-1). A refusal that is
// not permanent is left to the caller, which pauses the apply for retry. A
// resume state that cannot be read is an error, as in the settlement
// decisions.
func (c *LocalClient) keepRefusedTaskForAcceptedWork(ctx context.Context, task *storage.Task, refusal error) (bool, error) {
	if engine.IsRetryable(refusal) {
		return false, nil
	}
	reattach, err := c.taskReattachesToAcceptedWork(ctx, task)
	if err != nil {
		return false, err
	}
	if !reattach {
		return false, nil
	}
	c.logger.Warn("keeping task active through resume re-plan although the re-plan refused it permanently: its stored resume state records a deploy request, so the resume only reattaches to it if it has started, and the engine refuses a deploy request that never started",
		append(task.LogAttrs(), "refusal", refusal.Error())...)
	return true, nil
}

// applyInRevertPhase reports whether the apply dwells in an engine-monitored
// revert-phase state: the revert window is open, a revert is in flight, or the
// window is being skipped. An apply in one of these states always has engine
// work in flight, and the persisted state is the durable signal that
// revert-phase handling — never fresh forward-apply handling — owns its
// outcome.
func applyInRevertPhase(apply *storage.Apply) bool {
	return state.IsState(apply.State, state.Apply.RevertWindow, state.Apply.Reverting, state.Apply.SkippingRevert)
}

// verifyReplannedTaskDDL returns, from the statements a resume re-plan would
// now apply to the task's table, the one this task will run, and fails closed
// when none of them is the DDL the task was reviewed with. The resume re-plan
// recomputes each deployment's own delta against its live schema; on a
// deployment whose schema has drifted, that recomputed delta is DDL no human
// reviewed, and overwriting task.DDL with it would apply it silently. Comparing
// canonical forms tolerates incidental formatting differences so only a real
// semantic divergence trips the guard.
//
// A table can carry several statements, each its own task, so the task's
// statement is matched among all of the table's re-planned statements. When
// none matches, the table's other tasks decide what the absence means. A
// remaining re-planned statement that is the reviewed DDL of a sibling task
// that will still run it is vouched for: it is reviewed plan DDL, not drift (a
// stopped sibling vouches too, since a start runs it forward). When every
// remaining statement is vouched for, this task's own statement is the only
// thing that could have left the diff, so it landed before its outcome was
// recorded and the task is reported landed with no DDL to run. That settlement
// rests on the schema evidence alone, not on the siblings. A remaining
// statement that is the reviewed DDL of a sibling that will not run it — one
// already terminal, or one in a revert phase whose statement the engine is
// unwinding — is not drift either, but nothing will run it forward, so the
// resume refuses and says so without calling it drift. A remaining statement
// no sibling was reviewed with is drift and is refused. The siblings are the other tasks of
// the same apply operation that share the task's (namespace, shard, table);
// the callers pass the task set they are iterating so that a sibling settled
// earlier in the same pass no longer vouches for a statement.
//
// A task with no reviewed DDL carries no reference to compare against (only the
// legacy synthetic VSchema tasks, which the engine-change builder already
// skips), so it is left to existing handling with the table's last statement.
func (c *LocalClient) verifyReplannedTaskDDL(task *storage.Task, replanned []string, tasks []*storage.Task) (ddl string, landed bool, err error) {
	if len(replanned) == 0 {
		return "", false, fmt.Errorf("task %s: re-plan emitted no statements for its table", task.TaskIdentifier)
	}
	if task.DDL == "" {
		return replanned[len(replanned)-1], false, nil
	}
	parser, err := c.statementParser()
	if err != nil {
		return "", false, fmt.Errorf("task %s: %w", task.TaskIdentifier, err)
	}
	reviewedCanon, err := canonicalDDLForDrift(parser, task.DDL)
	if err != nil {
		return "", false, fmt.Errorf("reviewed DDL for task %s: %w", task.TaskIdentifier, err)
	}
	replannedCanon := make([]string, 0, len(replanned))
	for _, stmt := range replanned {
		canon, err := canonicalDDLForDrift(parser, stmt)
		if err != nil {
			return "", false, fmt.Errorf("re-planned DDL for task %s: %w", task.TaskIdentifier, err)
		}
		if canon == reviewedCanon {
			return stmt, false, nil
		}
		replannedCanon = append(replannedCanon, canon)
	}

	siblings := siblingTasks(task, tasks)
	// Each pending sibling vouches for one occurrence of its statement, so a
	// statement the re-plan lists more often than pending siblings were
	// reviewed with it is still unreviewed.
	vouchers := make(map[string]int, len(siblings.pending))
	for _, sibling := range siblings.pending {
		canon, err := canonicalDDLForDrift(parser, sibling.DDL)
		if err != nil {
			return "", false, fmt.Errorf("reviewed DDL for sibling task %s of task %s: %w", sibling.TaskIdentifier, task.TaskIdentifier, err)
		}
		vouchers[canon]++
	}
	// Siblings that will not run their statement likewise explain one
	// occurrence of it each, so an occurrence beyond what they were reviewed
	// with is still unreviewed.
	ownerCanons := make([]string, len(siblings.willNotRun))
	owners := make(map[string]int, len(siblings.willNotRun))
	for i, sibling := range siblings.willNotRun {
		canon, err := canonicalDDLForDrift(parser, sibling.DDL)
		if err != nil {
			return "", false, fmt.Errorf("reviewed DDL for sibling task %s (%s) of task %s: %w", sibling.TaskIdentifier, sibling.State, task.TaskIdentifier, err)
		}
		ownerCanons[i] = canon
		owners[canon]++
	}
	// A remaining statement is vouched (a pending sibling's reviewed DDL),
	// orphaned (the reviewed DDL of a sibling that will not run it — settled,
	// or unwinding it in a revert phase), or unreviewed (drift).
	orphanedCanons := make(map[string]struct{})
	unreviewed := make([]string, 0, len(replannedCanon))
	for _, canon := range replannedCanon {
		if vouchers[canon] > 0 {
			vouchers[canon]--
			continue
		}
		if owners[canon] > 0 {
			owners[canon]--
			orphanedCanons[canon] = struct{}{}
			continue
		}
		unreviewed = append(unreviewed, canon)
	}
	if len(unreviewed) == 0 && len(orphanedCanons) == 0 {
		return "", true, nil
	}
	// The refusal names every non-running sibling reviewed with an orphaned
	// statement, not only the ones whose occurrence the accounting consumed:
	// when two such siblings share a statement the re-plan lists once, either
	// could be the one whose outcome the operator has to examine.
	var orphaned []*storage.Task
	for i, sibling := range siblings.willNotRun {
		if _, ok := orphanedCanons[ownerCanons[i]]; ok {
			orphaned = append(orphaned, sibling)
		}
	}

	loc := formatDriftLocation(driftChangeKey{
		namespace: task.Namespace,
		shard:     task.Shard,
		table:     task.TableName,
		operation: task.DDLAction,
	})
	if len(unreviewed) == 0 {
		return "", false, engine.NewPermanentError("local schema has not drifted from the reviewed plan, but resume cannot run task %s: its reviewed DDL %q is absent from the re-plan for %s while the re-plan still lists the reviewed DDL of %s, which will not run it. Resume refuses to run another task's statement in this task's place",
			task.TaskIdentifier, reviewedCanon, loc, describeSiblingsThatWillNotRun(orphaned))
	}
	if len(siblings.pending) == 0 && len(orphaned) == 0 && len(unreviewed) == 1 {
		return "", false, engine.NewPermanentError("local schema has drifted from the reviewed plan, so resume would apply unreviewed DDL for %s: reviewed %q, re-planned %q",
			loc, reviewedCanon, unreviewed[0])
	}
	return "", false, engine.NewPermanentError("local schema has drifted from the reviewed plan. The re-plan lists %s for %s, including %s that neither task %s nor %s was reviewed with, so resume refuses to apply unreviewed DDL: reviewed %q, unreviewed %q",
		countOf(len(replannedCanon), "pending statement"), loc, countOf(len(unreviewed), "statement"), task.TaskIdentifier, describePendingSiblings(siblings.pending), reviewedCanon, unreviewed)
}

// countOf renders a count with its regular-plural noun, e.g. "1 statement" or
// "2 statements".
func countOf(n int, noun string) string {
	if n == 1 {
		return fmt.Sprintf("1 %s", noun)
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

// describePendingSiblings names the pending sibling tasks for an error message
// in a form that reads correctly with none, one, or several.
func describePendingSiblings(siblings []*storage.Task) string {
	switch len(siblings) {
	case 0:
		return "any pending sibling task"
	case 1:
		return "its pending sibling task " + siblings[0].TaskIdentifier
	default:
		ids := make([]string, len(siblings))
		for i, sibling := range siblings {
			ids[i] = sibling.TaskIdentifier
		}
		return fmt.Sprintf("its %d pending sibling tasks %s", len(siblings), strings.Join(ids, ", "))
	}
}

// describeSiblingsThatWillNotRun names the sibling tasks whose reviewed DDL
// the re-plan still lists but which will not run it, with each one's state, so
// an operator reading the refusal can see which task's outcome to examine.
func describeSiblingsThatWillNotRun(siblings []*storage.Task) string {
	descriptions := make([]string, len(siblings))
	for i, sibling := range siblings {
		descriptions[i] = fmt.Sprintf("%s (%s)", sibling.TaskIdentifier, sibling.State)
	}
	if len(siblings) == 1 {
		return "sibling task " + descriptions[0]
	}
	return "sibling tasks " + strings.Join(descriptions, ", ")
}

// tableSiblings partitions a task's siblings by whether they will still run
// their reviewed DDL forward.
type tableSiblings struct {
	// pending siblings will still run their reviewed DDL, so it vouches for a
	// statement still in the re-plan diff.
	pending []*storage.Task
	// willNotRun siblings will never run their reviewed DDL forward: they have
	// already settled, or they sit in a revert phase and are unwinding it.
	// Their reviewed DDL explains a statement still in the re-plan diff
	// without vouching for it.
	willNotRun []*storage.Task
}

// siblingWillRunItsDDL reports whether a sibling's reviewed DDL is still going
// to be run forward by that sibling. A terminal sibling's statement will never
// be run, and neither will a revert-phase sibling's — the engine is removing
// it — so neither can vouch for a statement the re-plan still lists.
func siblingWillRunItsDDL(sibling *storage.Task) bool {
	return !state.IsTerminalTaskState(sibling.State) && !taskInRevertPhase(sibling)
}

// siblingTasks returns the other tasks of the same apply and apply operation
// that share task's namespace, shard and table, split by whether they will
// still run their reviewed DDL. A sibling with no reviewed DDL has nothing to
// compare against and is left out of both.
func siblingTasks(task *storage.Task, tasks []*storage.Task) tableSiblings {
	key := shardTableKey{namespace: task.Namespace, shard: task.Shard, table: task.TableName}
	var siblings tableSiblings
	for _, other := range tasks {
		if other == task || (task.ID != 0 && other.ID == task.ID) {
			continue
		}
		if other.ApplyID != task.ApplyID || !sameApplyOperation(other.ApplyOperationID, task.ApplyOperationID) {
			continue
		}
		if (shardTableKey{namespace: other.Namespace, shard: other.Shard, table: other.TableName}) != key {
			continue
		}
		if other.DDL == "" {
			continue
		}
		if !siblingWillRunItsDDL(other) {
			siblings.willNotRun = append(siblings.willNotRun, other)
			continue
		}
		siblings.pending = append(siblings.pending, other)
	}
	return siblings
}

// sameApplyOperation reports whether two tasks belong to the same apply
// operation; two legacy single-deployment tasks (no operation) count as the
// same operation.
func sameApplyOperation(a, b *int64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// prepareRetryableTasksForResume queues only the task work that previously
// stopped on a retryable engine failure. Completed tasks remain completed, and
// pending tasks remain queued behind the retried work. A requeue write that
// does not land is returned: the task row is still failed_retryable, so driving
// on would run its DDL while storage records it at rest. The caller exits the
// drive with the apply still claimable, and the next claim retries the requeue.
//
// The requeue is keyed on each task row, not on the apply: a conflict check can
// settle a stale task failed_retryable while its apply is still running, and
// the drive that reclaims that apply re-runs the task as a retry all the same,
// counted as an attempt and without the earlier failure's reason. Only the
// apply's own retryable pause carries an apply-level reason to clear.
func (c *LocalClient) prepareRetryableTasksForResume(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) error {
	if state.IsState(apply.State, state.Apply.FailedRetryable) {
		apply.ErrorMessage = ""
	}
	for _, task := range tasks {
		if !state.IsState(task.State, state.Task.FailedRetryable) {
			continue
		}
		previous := *task
		task.Attempt++
		task.ErrorMessage = ""
		task.CompletedAt = nil
		if err := c.persistTaskStateTransition(ctx, task, apply.ID, state.Task.Pending,
			fmt.Sprintf("Task %s queued for retry", task.TaskIdentifier)); err != nil {
			*task = previous
			return fmt.Errorf("%w: retryable task %s for retry of apply %s: %w", ErrTaskRequeueRefused, task.TaskIdentifier, apply.ApplyIdentifier, err)
		}
	}
	return nil
}

// prepareStoppedTasksForResume turns an operator-claimed start request back into
// runnable task work. The start intent stays pending until stopped task rows are
// requeued and the apply is ready for execution, so a driver crash can still be
// recovered by another operator driver.
func (c *LocalClient) prepareStoppedTasksForResume(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, startRequested bool) error {
	if !startRequested {
		return nil
	}
	for _, task := range tasks {
		if !state.IsState(task.State, state.Task.Stopped) {
			continue
		}
		previous := *task
		task.CompletedAt = nil
		if err := c.persistTaskStateTransition(ctx, task, apply.ID, state.Task.Pending,
			fmt.Sprintf("Task %s queued for start", task.TaskIdentifier)); err != nil {
			*task = previous
			return fmt.Errorf("%w: stopped task %s for start of apply %s: %w", ErrTaskRequeueRefused, task.TaskIdentifier, apply.ApplyIdentifier, err)
		}
		c.clearResumeWindow(ctx, task)
	}
	return nil
}

func shouldInspectDeferredCutoverSignal(apply *storage.Apply) bool {
	return apply != nil &&
		apply.GetOptions().DeferCutover &&
		state.IsState(apply.State, state.Apply.WaitingForCutover, state.Apply.Recovering)
}

// shouldInspectCutoverSignalForResume reports whether the resume path must load
// the engine's cutover checkpoint before driving. It is true for the normal
// deferred-cutover recovery (shouldInspectDeferredCutoverSignal) and, in
// addition, for an ordered-cutover drive (forceCutoverResume) of a parked
// operation. The barrier park deliberately does not persist DeferCutover onto
// the shared apply (it is an execution-time, per-operation decision), so the
// stored-options check alone would miss a parked operation; the force flag
// covers that case while still requiring the apply to actually be parked.
func shouldInspectCutoverSignalForResume(apply *storage.Apply, forceCutoverResume bool) bool {
	if shouldInspectDeferredCutoverSignal(apply) {
		return true
	}
	return forceCutoverResume && apply != nil &&
		state.IsState(apply.State, state.Apply.WaitingForCutover, state.Apply.Recovering)
}

// suppressParentApplyWrites reports whether the current drive runs under an
// operation lease only (no parent apply lease). That is the multi-operation
// fan-out case: the parent applies row is owned solely by the operator's
// rollout-projection CAS, so the drive must not write it directly — storage
// fails such writes closed with ErrApplyLeaseLost, and the cutover drive's
// recovering/running writes would otherwise abort the whole drive. A
// single-operation or whole-apply drive carries the parent apply lease and
// writes (and heartbeats) the parent directly, so this returns false for them.
// The operator advances the parent via updateApplyStateFromOperations after the
// drive returns.
func suppressParentApplyWrites(ctx context.Context) bool {
	opLease, operationScoped := operationLeaseOnlyDrive(ctx)
	return operationScoped && opLease.Valid()
}

func (c *LocalClient) markApplyRecovering(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) error {
	c.logger.Info("entering recovery state for deferred cutover checkpoint",
		"apply_id", apply.ApplyIdentifier,
		"database", apply.Database,
		"database_type", apply.DatabaseType,
		"task_count", len(tasks))
	oldApplyState := apply.State
	for _, task := range tasks {
		if state.IsTerminalTaskState(task.State) {
			c.logger.Debug("leaving terminal task unchanged during recovery",
				"apply_id", apply.ApplyIdentifier,
				"task_id", task.TaskIdentifier,
				"task_state", task.State)
			continue
		}
		c.transitionTaskState(ctx, task, apply.ID, state.Task.Recovering,
			fmt.Sprintf("Task %s is recovering after restart", task.TaskIdentifier))
	}
	apply.State = state.Apply.Recovering
	apply.CompletedAt = nil
	apply.UpdatedAt = time.Now()
	// A multi-operation drive owns only its operation: the parent recovering
	// write is the operator's projection to make, and a direct write here fails
	// closed under the operation-only lease. Tasks are already recovering above.
	if suppressParentApplyWrites(ctx) {
		return nil
	}
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		return fmt.Errorf("mark apply %s recovering after restart: %w", apply.ApplyIdentifier, err)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStateTransition, storage.LogSourceSchemaBot,
		"Recovering after restart before accepting cutover requests", oldApplyState, state.Apply.Recovering)
	return nil
}

// launchAtomicResume sends all DDLs to the engine in one call, marks tasks and
// apply as RUNNING, logs the provided message, and then polls for completion.
// Operator-owned calls block so the driver owns the apply until terminal or
// retry-waiting state; user start calls poll in the background and returns
// after the engine accepts the resume.
func (c *LocalClient) launchAtomicResume(ctx context.Context, apply *storage.Apply,
	tasks []*storage.Task, plan *storage.Plan, options map[string]string, logMessage string, block bool, startRequested bool, releaseAtCutoverBarrier bool) error {

	allTasks := tasks
	// A multi-operation drive (operation lease only) owns its operation, not the
	// parent applies row: it must not write the parent state, complete parent
	// stop/start requests, adjust the apply-level active metric, fire the parent
	// terminal observer, or heartbeat the parent. The operator advances the
	// parent via the projection CAS after the drive returns; the operation row is
	// heartbeated by the operator. Task and engine state are still persisted.
	suppressParent := suppressParentApplyWrites(ctx)
	eng := c.getEngine()
	if eng == nil {
		return fmt.Errorf("no engine available for grouped resume apply %s", apply.ApplyIdentifier)
	}
	creds, err := c.credentialsForGroupedApply(plan)
	if err != nil {
		return fmt.Errorf("resolve credentials for grouped resume apply %s: %w", apply.ApplyIdentifier, err)
	}

	if proceed, err := c.drainEngineForDrive(ctx, apply, eng, nil); err != nil || !proceed {
		return err
	}

	rp, err := c.replanAndFilterTasks(ctx, apply, tasks, plan)
	if err != nil {
		return fmt.Errorf("final schema check before grouped resume for apply %s: %w", apply.ApplyIdentifier, err)
	}
	tasks = rp.ActiveTasks
	if len(tasks) == 0 {
		// Every task is already terminal (the re-plan keeps anything with
		// remaining work active), so the apply's terminal state is derived from
		// the task states: all completed → completed, any reverted → reverted.
		// An apply whose tasks all reverted must terminalize as reverted, never
		// as a success.
		taskStates := make([]string, 0, len(allTasks))
		for _, t := range allTasks {
			taskStates = append(taskStates, t.State)
		}
		terminalState := state.DeriveApplyState(taskStates)
		c.logger.Info("final schema check found no remaining grouped resume work; terminalizing apply",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"database_type", apply.DatabaseType,
			"task_count", len(allTasks),
			"terminal_state", terminalState)
		oldApplyState := apply.State
		now := time.Now()
		apply.State = terminalState
		apply.CompletedAt = &now
		apply.UpdatedAt = now
		// The drive's tasks are already terminal, so the operator derives this
		// operation completed and projects the parent; skip the parent writes and
		// side-effects a multi-operation drive does not own.
		if suppressParent {
			return nil
		}
		if err := c.storage.Applies().Update(ctx, apply); err != nil {
			c.logger.Error("failed to update apply state", append(apply.LogAttrs(), "error", err)...)
			return fmt.Errorf("mark grouped resume apply %s %s after final schema check: %w", apply.ApplyIdentifier, terminalState, err)
		}
		// The outcome is stored from here, so a start that cannot be answered
		// is reconciliation left undone, not a failure of the schema change:
		// the stored outcome still owes its gauge release, settlement, and
		// summary, and the caller must not record a failure over it.
		var reconcileErr error
		if startRequested {
			if err := completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart); err != nil {
				reconcileErr = &postTerminalReconcileError{storedState: terminalState, err: err}
			}
		}
		releaseActiveApplyForDriveOutcome(ctx, apply, oldApplyState)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStateTransition, storage.LogSourceSchemaBot,
			"All tasks already terminal on resume (final schema check shows no remaining changes)", oldApplyState, terminalState)
		// A previous drive can have settled every task and exited before it
		// recorded the apply's outcome, leaving requests the outcome moots
		// pending. Settle them before the summary posts.
		c.settleRequestsForStoredOutcome(ctx, c.logger.With(apply.IdentityLogAttrs()...), apply)
		c.notifyTerminalObserver(ctx, apply, allTasks)
		return reconcileErr
	}

	resumeState, err := c.groupedResumeState(ctx, apply, tasks)
	if err != nil {
		c.logger.Error("failed to resolve engine resume state for grouped resume; current apply owner will exit for operator retry",
			append(apply.LogAttrs(), "error", err)...)
		return err
	}
	changes, err := groupedResumeChanges(tasks, plan, planChangeCanonicalizer(apply, c.logger))
	if err != nil {
		c.logger.Error("failed to rebuild engine changes for grouped resume; current apply owner will exit for operator retry",
			append(apply.LogAttrs(), "error", err)...)
		return fmt.Errorf("rebuild engine changes for grouped resume apply %s: %w", apply.ApplyIdentifier, err)
	}

	// Route the engine's own log lines into this apply's log stream, so a
	// resumed drive reads like the drive that started it. The wiring goes up
	// before the engine accepts the resume — it emits setup and lock lines from
	// inside Apply — and comes down when the drive that polls the work returns.
	// A detached resume polls in its own goroutine that outlives this call, so
	// that goroutine unwires it instead.
	stopEngineLogging := c.setupSpiritLogging(ctx, apply, tasks)
	pollDetached := false
	defer func() {
		if !pollDetached {
			stopEngineLogging()
		}
	}()

	// From the reattach on the engine runs this drive's work, so every exit
	// before the poll takes it over halts it.
	work := c.trackAcceptedEngineWork(ctx, c.logger.With(apply.IdentityLogAttrs()...))
	defer work.haltUnlessPolled()

	// Resume the grouped apply with the engine's persisted state so it
	// reattaches to in-flight engine work instead of launching a duplicate
	// schema change. The changes are rebuilt from the stored tasks so the
	// engine keys per-table progress on the same namespace/table pairs the
	// tasks carry.
	result, err := c.applyWithEngine(ctx, eng, &engine.ApplyRequest{
		ApplyIdentifier:       apply.ApplyIdentifier,
		OriginApplyIdentifier: apply.GetOptions().OriginApplyIdentifier,
		Database:              apply.Database,
		PlanID:                plan.PlanIdentifier,
		Changes:               changes,
		TargetShards:          taskTargetShards(tasks),
		SchemaFiles:           plan.SchemaFiles,
		IgnoreTables:          plan.IgnoreTables(),
		Options:               resumeEngineOptions(options, rp),
		ResumeState:           resumeState,
		Credentials:           creds,
		Logger:                c.logger.With(apply.IdentityLogAttrs()...),
		OnStateChange: func(rs *engine.ResumeState) error {
			if rs == nil {
				c.logger.Debug("OnStateChange: nil resume state", "apply_id", apply.ApplyIdentifier)
				return nil
			}
			if saveErr := c.saveEngineResumeState(ctx, apply, tasks, rs); saveErr != nil {
				c.logger.Warn("OnStateChange: failed to persist opaque resume state", append(apply.LogAttrs(), "error", saveErr)...)
				return fmt.Errorf("persist engine resume state for apply %s: %w", apply.ApplyIdentifier, saveErr)
			}
			return nil
		},
	})
	if err != nil {
		return fmt.Errorf("engine apply failed: %w", err)
	}
	if !result.Accepted {
		return fmt.Errorf("engine did not accept apply: %s", result.Message)
	}
	if result.ResumeState != nil {
		resumeState = result.ResumeState
		if c.config.Type == storage.DatabaseTypeVitess {
			// The engine has already accepted the resume and a deploy request is
			// running on the provider. A failure to persist the resume state must
			// not become terminal apply state — the owner exits and the operator
			// retries against the in-flight work rather than abandoning it.
			if saveErr := c.saveEngineResumeState(ctx, apply, tasks, resumeState); saveErr != nil {
				return fmt.Errorf("%w: save engine resume state after grouped resume of apply %s (database %s): %w", errGroupedResumeStateUnavailable, apply.ApplyIdentifier, apply.Database, saveErr)
			}
		}
	}
	// Progress polling for Vitess applies is driven entirely by resume state
	// metadata; without it the poll loop can never observe the deploy request.
	// The engine has already accepted the resume, so an absent metadata invariant
	// leaves the owner unable to track in-flight work — exit non-terminally so the
	// operator can retry rather than failing an apply that is still running.
	if c.config.Type == storage.DatabaseTypeVitess && resumeState.Metadata == "" {
		return fmt.Errorf("%w: engine accepted grouped resume of Vitess apply %s (database %s) without resume state metadata", errGroupedResumeStateUnavailable, apply.ApplyIdentifier, apply.Database)
	}

	if err := c.persistReattachedResumeStates(ctx, apply, tasks, suppressParent, startRequested, logMessage); err != nil {
		return err
	}

	if block {
		pollCtx, cancelPoll := context.WithCancel(ctx)
		defer cancelPoll()
		// Heartbeat the parent apply only when this drive owns it; a
		// multi-operation drive's parent heartbeat fails closed under the
		// operation-only lease and would cancel the run, so the operator
		// heartbeats the operation row instead.
		stopHeartbeat := c.startParentApplyHeartbeat(pollCtx, apply, suppressParent, cancelPoll)
		defer stopHeartbeat()
		work.handToPoll()
		return c.pollForCompletionAtomic(pollCtx, apply, tasks, creds, resumeState, options, releaseAtCutoverBarrier)
	}

	resumeCtx, cancelResume := context.WithCancel(context.WithoutCancel(ctx))
	stopHeartbeat := c.startParentApplyHeartbeat(resumeCtx, apply, suppressParent, cancelResume)
	pollDetached = true
	work.handToPoll()
	// The detached poll deliberately outlives the caller's context, so its log
	// wiring has to as well: a callback holding the caller's context records
	// nothing once that context is cancelled, and the engine lines for the rest
	// of the schema change are exactly the ones worth keeping.
	stopEngineLogging = c.setupSpiritLogging(resumeCtx, apply, tasks)
	go func() {
		defer cancelResume()
		defer stopHeartbeat()
		defer stopEngineLogging()
		if err := c.pollForCompletionAtomic(resumeCtx, apply, tasks, creds, resumeState, options, releaseAtCutoverBarrier); err != nil {
			c.logger.Warn("detached grouped drive exited with an error", append(apply.MutableLogAttrs(), "error", err)...)
		}
	}()
	return nil
}

// startParentApplyHeartbeat starts the parent apply heartbeat when this drive
// owns the parent apply lease. A multi-operation drive (operation lease only)
// does not own the parent row — its heartbeat fails closed and would cancel the
// run — so this returns a no-op and the operator heartbeats the operation row.
func (c *LocalClient) startParentApplyHeartbeat(ctx context.Context, apply *storage.Apply, suppressParent bool, cancelApply ...context.CancelFunc) context.CancelFunc {
	if suppressParent {
		return func() {}
	}
	return c.startApplyHeartbeat(ctx, apply, cancelApply...)
}

// persistReattachedResumeStates persists task and apply states after the
// engine accepts a grouped resume: tasks and the apply move to running
// (recovering, during a deferred-cutover recovery). Revert-phase task and
// apply states are preserved instead — the persisted revert-phase state is the
// durable marker that revert-phase handling owns the outcome, and it must
// survive until engine progress moves it so a later reclaim never mistakes the
// apply for a forward-running one.
func (c *LocalClient) persistReattachedResumeStates(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, suppressParent, startRequested bool, logMessage string) error {
	now := time.Now()
	oldApplyState := apply.State
	recovering := state.IsState(oldApplyState, state.Apply.Recovering)

	for _, task := range tasks {
		if taskInRevertPhase(task) {
			c.logger.Info("preserving revert-phase task state through resume reattach", task.LogAttrs()...)
			continue
		}
		taskState := state.Task.Running
		if recovering {
			taskState = state.Task.Recovering
		}
		c.transitionTaskState(ctx, task, 0, taskState, "")
	}

	switch {
	case recovering:
		apply.State = state.Apply.Recovering
	case applyInRevertPhase(apply):
		// The apply keeps its revert-phase state, mirroring the tasks above.
	default:
		apply.State = state.Apply.Running
	}
	apply.UpdatedAt = now
	// A multi-operation drive does not write the parent running state or complete
	// parent start requests; the operator projected the parent running before the
	// drive. Tasks are already persisted above.
	if suppressParent {
		return nil
	}
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		c.logger.Error("failed to update apply state", append(apply.LogAttrs(), "error", err)...)
		return fmt.Errorf("mark grouped resume apply %s %s: %w", apply.ApplyIdentifier, apply.State, err)
	}
	if startRequested {
		if err := completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart); err != nil {
			return err
		}
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStateTransition, storage.LogSourceSchemaBot,
		logMessage, oldApplyState, apply.State)
	return nil
}

// errGroupedResumeStateUnavailable marks a resume attempt whose persisted engine
// resume state could not be loaded (or ruled out) before the engine apply, or
// could not be persisted (or confirmed present) after the engine accepted the
// reattach. The current apply owner must exit without writing terminal state so
// a later attempt can retry against intact storage — failing the apply here
// would abandon engine work that is still in flight on the provider.
var errGroupedResumeStateUnavailable = errors.New("grouped resume state unavailable")

// errRevertPhaseTaskInSequentialResume marks a sequential resume that found a
// task in an engine-monitored revert phase. Only the grouped drive reattaches
// to the engine that can settle such a task, so the sequential drive refuses
// before writing anything: the apply stays claimable, and every re-claim
// fails the same way until an operator examines it.
var errRevertPhaseTaskInSequentialResume = errors.New("revert-phase task cannot be settled by a sequential resume")

// groupedResumeState returns the ResumeState handed to the engine when a
// grouped apply is resumed. Recovery must reattach to the engine's existing
// work via persisted resume state; launching fresh engine work would duplicate
// the in-flight schema change. Absent persisted state is expected for engines
// that reattach through durable database-side checkpoints keyed by the schema
// change context alone (Spirit); a storage read failure fails the resume
// attempt so a later attempt can retry with intact state.
func (c *LocalClient) groupedResumeState(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) (*engine.ResumeState, error) {
	contextOnly := &engine.ResumeState{MigrationContext: apply.ApplyIdentifier}

	operationID, err := c.applyOperationIDForApplyTasks(ctx, apply, tasks)
	if err != nil {
		// Persisted engine resume state is scoped to an apply operation, so a
		// Vitess apply whose tasks cannot be resolved to one leaves SchemaBot
		// unable to prove there is no in-flight deploy request to reattach to.
		if c.config.Type == storage.DatabaseTypeVitess {
			return nil, fmt.Errorf("%w: resolve apply operation for grouped resume of apply %s (database %s): %w", errGroupedResumeStateUnavailable, apply.ApplyIdentifier, apply.Database, err)
		}
		c.logger.Info("tasks have no apply operation to hold persisted engine resume state; engine apply will start from the schema change context",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"database_type", apply.DatabaseType)
		return contextOnly, nil
	}

	stored, err := c.loadEngineResumeStateForOperation(ctx, operationID)
	if errors.Is(err, storage.ErrEngineResumeStateNotFound) {
		// An apply dwelling in a revert phase has engine work in flight by
		// definition — a revert window held open, a revert or skip underway —
		// so a missing resume-state row can never legitimately mean "start
		// fresh". A fresh engine apply would re-deploy the reviewed schema
		// change on top of the revert. Fail the attempt so recovery retries
		// against intact storage.
		if c.config.Type == storage.DatabaseTypeVitess && applyInRevertPhase(apply) {
			return nil, fmt.Errorf("%w: no persisted engine resume state for revert-phase apply %s operation %d (database %s, state %s)",
				errGroupedResumeStateUnavailable, apply.ApplyIdentifier, operationID, apply.Database, apply.State)
		}
		c.logger.Info("no persisted engine resume state for apply operation; engine apply will start from the schema change context",
			"apply_id", apply.ApplyIdentifier,
			"apply_operation_id", operationID,
			"database", apply.Database,
			"database_type", apply.DatabaseType)
		return contextOnly, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%w: load engine resume state for grouped resume of apply %s operation %d (database %s): %w", errGroupedResumeStateUnavailable, apply.ApplyIdentifier, operationID, apply.Database, err)
	}
	if stored.MigrationContext == "" {
		stored.MigrationContext = apply.ApplyIdentifier
	}
	return stored, nil
}

// groupedResumeChanges rebuilds the engine changes for a grouped apply from the
// stored tasks plus the plan. Tasks carry the table DDL (engines key per-table
// progress on namespace and table, so both are preserved). VSchema is not a
// task: each namespace whose plan carries a vschema.json artifact is flagged
// with vschema_changed so the engine applies its VSchema from the schema files
// alongside its DDL — or on its own for a VSchema-only namespace that has no DDL
// tasks. This mirrors how the fresh apply builds changes from the plan.
func groupedResumeChanges(tasks []*storage.Task, plan *storage.Plan, canon StatementCanonicalizer) ([]engine.SchemaChange, error) {
	planMetadata := newPlanChangeMetadata(plan, canon)
	indexByNamespace := make(map[string]int, len(tasks))
	var changes []engine.SchemaChange
	ensureNamespace := func(namespace string) int {
		idx, ok := indexByNamespace[namespace]
		if !ok {
			idx = len(changes)
			indexByNamespace[namespace] = idx
			changes = append(changes, engine.SchemaChange{Namespace: namespace})
		}
		return idx
	}
	for _, task := range tasks {
		// A task with no DDL carries no executable change. The only tasks that
		// ever had empty DDL were the removed synthetic VSchema tasks; an apply
		// created by an older binary mid-rolling-deploy can still carry one. Skip
		// it rather than emit a TableChange the engine cannot apply.
		if task.DDL == "" {
			continue
		}
		metadata, err := planMetadata.forTask(task)
		if err != nil {
			return nil, fmt.Errorf("read engine metadata for task %s: %w", task.TaskIdentifier, err)
		}
		idx := ensureNamespace(task.Namespace)
		changes[idx].TableChanges = append(changes[idx].TableChanges, engine.TableChange{
			Table:     task.TableName,
			DDL:       task.DDL,
			Operation: ddl.OpToStatementType(task.DDLAction),
			Metadata:  metadata,
		})
	}
	if plan != nil {
		namespaces := make([]string, 0, len(plan.Namespaces))
		for ns := range plan.Namespaces {
			namespaces = append(namespaces, ns)
		}
		sort.Strings(namespaces)
		for _, ns := range namespaces {
			if !plan.Namespaces[ns].ChangesVSchema() {
				continue
			}
			idx := ensureNamespace(ns)
			if changes[idx].Metadata == nil {
				changes[idx].Metadata = make(map[string]string, 1)
			}
			changes[idx].Metadata["vschema_changed"] = "true"
		}
	}
	return changes, nil
}

func (c *LocalClient) notifyTerminalObserver(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) {
	// takeObserver (remove-then-notify, atomically) rather than get/notify/clear:
	// the drive's terminal path can race deliverTerminalIfSettled's re-check, and
	// OnTerminal must fire exactly once. Removing first also keeps an observer
	// registered while OnTerminal runs, as a start of a stopped apply does: a
	// clear after OnTerminal would delete it, and SetObserver would have kept the
	// stopped apply's observer in its place.
	if obs := c.takeObserver(apply.ID); obs != nil {
		obs.OnTerminal(apply, c.terminalSummaryTasks(ctx, apply, tasks))
	}
}

// terminalTaskReloadTimeout bounds the stored-task read behind a terminal
// summary, which runs even when the drive's own context is already done.
const terminalTaskReloadTimeout = 5 * time.Second

// terminalSummaryTasks returns every task of the drive's operations, so the
// terminal summary lists every step the apply ran. A drive holds only the
// tasks it was handed: a resumed drive gets the tasks its replan left to run,
// so a step an earlier drive completed is missing from its slice. The stored
// rows supply those steps in plan order, and the drive's own copies stand in
// for the rows it drove, since they carry its last progress. A drive scoped to
// some of the apply's operations gets only those operations' rows. A caller
// that passes no tasks has chosen to notify without task rows, so that choice
// stands.
func (c *LocalClient) terminalSummaryTasks(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) []*storage.Task {
	if len(tasks) == 0 {
		return tasks
	}
	loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), terminalTaskReloadTimeout)
	defer cancel()
	stored, err := c.storage.Tasks().GetByApplyID(loadCtx, apply.ID)
	if err != nil {
		c.logger.Warn("could not load the apply's tasks for its terminal summary; the summary lists only the tasks this drive held",
			append(apply.LogAttrs(), "drive_task_count", len(tasks), "error", err)...)
		return tasks
	}
	driven := make(map[int64]*storage.Task, len(tasks))
	operations := make(map[int64]bool, 1)
	for _, task := range tasks {
		driven[task.ID] = task
		operations[taskOperationID(task)] = true
	}
	merged := make([]*storage.Task, 0, len(stored))
	otherOperations := 0
	for _, row := range stored {
		if !operations[taskOperationID(row)] {
			otherOperations++
			continue
		}
		if task, ok := driven[row.ID]; ok {
			merged = append(merged, task)
			delete(driven, row.ID)
			continue
		}
		merged = append(merged, row)
	}
	if otherOperations > 0 {
		c.logger.Debug("terminal summary leaves out the tasks of operations this drive does not own",
			append(apply.LogAttrs(), "left_out_task_count", otherOperations)...)
	}
	// A drive task with no stored row still renders, after the stored ones.
	for _, task := range tasks {
		if _, ok := driven[task.ID]; ok {
			merged = append(merged, task)
		}
	}
	return merged
}

// guardDriveScope fails closed when a claimed apply does not belong to the
// database this client is bound to. Operators claim from whatever Tern storage
// they poll and resolve the drive client afterwards, and that resolution can
// fall back to a database-bound default client (RegisterGRPC wires the gRPC
// transport's client as the service-wide fallback) — so in a storage database
// shared by more than one tern, a claim of another tern's apply would
// otherwise run that apply's DDL against this client's target. Every
// legitimate drive reaches a client whose database matches the apply's
// deployment (Apply stamps Deployment from the creating client's database;
// routing resolves operation drives by their deployment) or the apply's
// database (the target router builds per-target clients keyed by it), so a
// claim matching neither is foreign work. The refused apply stays claimable
// by an operator whose client matches once its lease goes stale.
func (c *LocalClient) guardDriveScope(apply *storage.Apply) error {
	if apply == nil {
		return fmt.Errorf("stored apply is required")
	}
	if apply.Deployment == c.config.Database || apply.Database == c.config.Database {
		return nil
	}
	return fmt.Errorf("apply %s (database %q, deployment %q) is outside this client's database scope (%q), so SchemaBot will not drive it against the wrong target",
		apply.ApplyIdentifier, apply.Database, apply.Deployment, c.config.Database)
}

// ResumeApply starts or resumes an apply claimed by an operator driver.
// Pending applies are dispatched for the first time; stale applies use the
// engine's resume metadata to continue after a missed heartbeat.
func (c *LocalClient) ResumeApply(ctx context.Context, apply *storage.Apply) error {
	if err := c.guardDriveScope(apply); err != nil {
		return err
	}
	tasks, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("get tasks for apply %s: %w", apply.ApplyIdentifier, err)
	}
	// Whole-apply scope has no single operation to order, so the stored apply
	// options govern the drive directly (no automatic barrier park). A task-less
	// apply is handled inside the shared resume path: VSchema-only plans are
	// re-driven so the VSchema is applied, and any other task-less shape (e.g. a
	// sharded dispatch whose shard already matches) completes as a no-op.
	return c.resumeApplyWithTasks(ctx, apply, nil, tasks, apply.GetOptions().Map(), false, false)
}

// ResumeApplyOperation starts or resumes a single apply_operation (one
// deployment of a multi-deployment apply), driving only that operation's tasks.
// The drive logic is identical to ResumeApply; the only difference is that tasks
// are loaded scoped to the operation rather than the whole apply, so a driver
// can advance one deployment independently of its siblings.
func (c *LocalClient) ResumeApplyOperation(ctx context.Context, apply *storage.Apply, applyOperationID int64) error {
	ctx = withChangeDispatchApply(ctx, apply)
	if err := c.guardDriveScope(apply); err != nil {
		return err
	}
	op, err := c.storage.ApplyOperations().Get(ctx, applyOperationID)
	if err != nil {
		return fmt.Errorf("get apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, err)
	}
	if op == nil {
		return fmt.Errorf("apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, ErrApplyOperationRowMissing)
	}
	// Trust-boundary guard: the operation must belong to the passed-in apply, or
	// an operation-scoped drive could advance another apply's deployment under
	// this apply's state. The routing and gRPC paths enforce the same invariant.
	if op.ApplyID != apply.ID {
		return fmt.Errorf("apply_operation %d belongs to apply %d, not %s (%d)", applyOperationID, op.ApplyID, apply.ApplyIdentifier, apply.ID)
	}
	tasks, err := c.storage.Tasks().GetByApplyOperationID(ctx, applyOperationID)
	if err != nil {
		return fmt.Errorf("get tasks for apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, err)
	}
	if len(tasks) == 0 {
		// A group_finalizer carries no tasks: it applies the namespace's VSchema
		// from the plan once its sibling shard work has completed. A work operation
		// with no tasks is valid only when the plan itself carries VSchema work;
		// otherwise it is the fail-closed signal for an invalid or mismatched
		// applyOperationID.
		if op.OperationKind == storage.ApplyOperationKindGroupFinalizer {
			return c.driveGroupFinalizer(ctx, apply, op)
		}
		// A plan is what makes a task-less work operation valid, so an operation
		// that resolves to none is the same fail-closed signal as one whose plan
		// carries no VSchema work: an invalid or stale claim, terminalized on this
		// operation rather than failing the whole parent apply. The resolution
		// failure rides along as context so the cause stays triageable.
		planID, planErr := storage.PlanIDForOperation(apply, op)
		if planErr != nil {
			return fmt.Errorf("apply_operation %d (apply %s) resolves to no plan (%w): %w", applyOperationID, apply.ApplyIdentifier, planErr, ErrNoTasksForApplyOperation)
		}
		plan, planErr := c.storage.Plans().GetByID(ctx, planID)
		if planErr != nil {
			return fmt.Errorf("get plan for task-less apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, planErr)
		}
		// A missing plan row is its own cause, separate from a claim that resolved
		// to the wrong operation, so name it rather than reporting a stale claim.
		if plan == nil {
			return fmt.Errorf("plan %d for task-less apply_operation %d (apply %s): %w", planID, applyOperationID, apply.ApplyIdentifier, ErrPlanMissingForApplyOperation)
		}
		if !op.IsTasklessVSchemaOnlyWork(plan) {
			return fmt.Errorf("apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, ErrNoTasksForApplyOperation)
		}
		return c.resumeApplyWithTasks(ctx, apply, op, tasks, apply.GetOptions().Map(), false, false)
	}
	siblings, err := c.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("list apply_operations for apply %s: %w", apply.ApplyIdentifier, err)
	}
	multiOperation := len(siblings) > 1
	// A multi-deployment barrier operation auto-defers its cutover and parks
	// (releases) the copy drive at the barrier; the deployment-ordered cutover
	// claim drives the swap later. Single-operation or rolling drives are
	// unchanged.
	releaseAtCutoverBarrier := shouldReleaseAtCutoverBarrier(apply, multiOperation, op)
	options := effectiveCopyDriveOptions(apply, multiOperation, op).Map()
	return c.resumeApplyWithTasks(ctx, apply, op, tasks, options, releaseAtCutoverBarrier, false)
}

// ResumeApplyOperationCutover drives a single apply_operation parked at the
// cutover barrier (waiting_for_cutover) through its cutover phase. It is the
// deployment-ordered counterpart to ResumeApplyOperation's copy drive: the
// operator claims the parked operation whose turn it is and calls this to force
// the high-risk swap, while siblings stay parked. Tasks are scoped to the
// operation, so an empty result fails closed the same way ResumeApplyOperation
// does rather than failing the whole parent apply.
func (c *LocalClient) ResumeApplyOperationCutover(ctx context.Context, apply *storage.Apply, applyOperationID int64) error {
	ctx = withChangeDispatchApply(ctx, apply)
	if apply == nil {
		return fmt.Errorf("stored apply is required to drive apply_operation %d cutover", applyOperationID)
	}
	if err := c.guardDriveScope(apply); err != nil {
		return err
	}
	op, err := c.storage.ApplyOperations().Get(ctx, applyOperationID)
	if err != nil {
		return fmt.Errorf("get apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, err)
	}
	if op == nil {
		return fmt.Errorf("apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, ErrApplyOperationRowMissing)
	}
	// Trust-boundary guard: the operation must belong to the passed-in apply, or
	// the cutover drive could force another apply's deployment through its swap
	// under this apply's state. The routing and gRPC paths enforce the same.
	if op.ApplyID != apply.ID {
		return fmt.Errorf("apply_operation %d belongs to apply %d, not %s (%d)", applyOperationID, op.ApplyID, apply.ApplyIdentifier, apply.ID)
	}
	tasks, err := c.storage.Tasks().GetByApplyOperationID(ctx, applyOperationID)
	if err != nil {
		return fmt.Errorf("get tasks for apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, err)
	}
	if len(tasks) == 0 {
		// A task-less group_finalizer applies its namespace's VSchema (including
		// any cutover) from the plan; drive it directly. A work operation with no
		// tasks fails closed rather than failing the whole parent apply.
		if op.OperationKind == storage.ApplyOperationKindGroupFinalizer {
			return c.driveGroupFinalizer(ctx, apply, op)
		}
		return fmt.Errorf("apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, ErrNoTasksForApplyOperation)
	}
	// Fail closed unless the operation is actually in a cutover phase. A
	// copy-phase or terminal operation must never be forced into a cutover drive.
	if !isCutoverDriveState(op.State) {
		return fmt.Errorf("apply_operation %d (apply %s) is in state %q, not parked or recovering for cutover", applyOperationID, apply.ApplyIdentifier, op.State)
	}
	// Force the cutover: clear DeferCutover so the drive auto-triggers the swap
	// when the engine reaches waiting_for_cutover, and never release at the
	// barrier (this drive *is* the ordered-cutover claim, not the copy park).
	// The barrier park deliberately does not persist DeferCutover onto the
	// shared apply, so forceCutoverResume tells the resume path to still load
	// the parked engine checkpoint before driving.
	opts := apply.GetOptions()
	opts.DeferCutover = false
	return c.resumeApplyWithTasks(ctx, apply, op, tasks, opts.Map(), false, true)
}

// finalizerOperationKeySuffix is the trailing segment of a namespace-scoped
// group_finalizer operation key within one target (namespace + "/" + segment),
// assigned at apply creation. The drive parses the namespace back out to
// reconstruct the VSchema change.
const finalizerOperationKeySuffix = state.OperationKeyDelimiter + state.GroupFinalizerKeySegment

// finalizerDeploymentScopedKey is the operation key of a deployment-scoped
// group_finalizer — the single operation a VSchema-only apply is shaped as. It
// carries no namespace: the drive applies every VSchema-changed namespace in
// the plan in one engine apply, because the engine treats the deployment (one
// branch, one deploy) as the unit of change.
const finalizerDeploymentScopedKey = state.GroupFinalizerKeySegment

// resolveFinalizerNamespace returns the namespace a group_finalizer operation
// finalizes, or empty for a deployment-scoped finalizer, which finalizes every
// namespace its plan asks to. It reads the operation's key in the shape the key
// writer gave it (see finalizerNamespaceFromKey). A data-plane apply shared by
// a deployment's targets records that its keys lead with a target, since the
// first target's finalizer can drive before any sibling target has attached;
// every other apply's operation rows say which shape its keys have.
func resolveFinalizerNamespace(ctx context.Context, store storage.Storage, apply *storage.Apply, op *storage.ApplyOperation) (string, error) {
	ops, err := store.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return "", fmt.Errorf("list operations of apply %s to resolve group_finalizer apply_operation %d scope: %w", apply.ApplyIdentifier, op.ID, err)
	}
	targetQualified := apply.GetOptions().OperationKeysLeadWithTarget || operationKeysLeadWithTarget(ops, op)
	namespace, err := finalizerNamespaceFromKey(op.OperationKey, op.Target, targetQualified)
	if err != nil {
		return "", fmt.Errorf("group_finalizer apply_operation %d (apply %s): malformed operation key %q: %w", op.ID, apply.ApplyIdentifier, op.OperationKey, err)
	}
	return namespace, nil
}

// operationKeysLeadWithTarget reports whether op's key leads with its target.
// The key writer puts the target in front of every key of a deployment that
// addresses more than one target (routing.MultiTargetDeployments over the
// apply's members), so the reader applies that rule to the apply's operation
// rows, op's own included.
func operationKeysLeadWithTarget(ops []*storage.ApplyOperation, op *storage.ApplyOperation) bool {
	members := make([]routing.ExecutionTarget, 0, len(ops)+1)
	members = append(members, routing.ExecutionTarget{Deployment: op.Deployment, Target: op.Target})
	for _, sibling := range ops {
		members = append(members, routing.ExecutionTarget{Deployment: sibling.Deployment, Target: sibling.Target})
	}
	return routing.MultiTargetDeployments(members)[op.Deployment]
}

// finalizerNamespaceFromKey reads the namespace out of a group_finalizer
// operation key, or empty for a deployment-scoped finalizer. target is the
// operation's own target, and targetQualified says whether the writer put it in
// front of the key.
//
// A deployment that addresses one target keys its finalizers within that
// target: "ns_0/group_finalizer", or the bare "group_finalizer" when
// deployment-scoped. A deployment that addresses several targets leads each key
// with the operation's target: "orders-001/ns_0/group_finalizer", or
// "orders-001/group_finalizer" when deployment-scoped. The key alone cannot
// tell a namespace from a target in "orders/group_finalizer", since a target
// can share a namespace's name, so targetQualified decides it. Two components
// in front of the segment are always a target and a namespace, because a
// namespace cannot contain the delimiter; that key must still lead with the
// operation's own target.
//
// Any other key, or a qualified key led by another target, is an error: the
// drive must not finalize a scope it cannot name.
func finalizerNamespaceFromKey(operationKey, target string, targetQualified bool) (string, error) {
	if operationKey == state.GroupFinalizerKeySegment {
		if targetQualified {
			return "", fmt.Errorf("deployment addresses several targets, so the key must lead with target %q", target)
		}
		return "", nil
	}
	scope, ok := state.FinalizerScope(operationKey)
	if !ok {
		return "", fmt.Errorf("key does not end in %q after a scope", finalizerOperationKeySuffix)
	}
	parts := strings.Split(scope, state.OperationKeyDelimiter)
	if slices.Contains(parts, "") {
		return "", fmt.Errorf("scope %q has an empty component", scope)
	}
	switch len(parts) {
	case 1:
		if !targetQualified {
			return parts[0], nil
		}
		if parts[0] != target {
			return "", fmt.Errorf("deployment addresses several targets, so the key must lead with target %q", target)
		}
		return "", nil
	case 2:
		if target == "" || parts[0] != target {
			return "", fmt.Errorf("scope %q names target %q, not the operation's target %q", scope, parts[0], target)
		}
		return parts[1], nil
	default:
		return "", fmt.Errorf("scope %q has more components than a target and a namespace", scope)
	}
}

// driveGroupFinalizer drives a task-less group_finalizer operation: it applies
// the VSchema once its sibling shard work has completed. The change is
// reconstructed from the plan (the finalizer carries no task) and engine resume
// state is persisted on the operation row so a reclaim reattaches to in-flight
// work instead of starting over.
//
// The drive is engine-agnostic: it applies, then polls Progress to a terminal
// state. For an instance-local engine the VSchema apply is synchronous, so
// Progress reports terminal on the first poll; for an externally-authoritative
// engine (whose Apply starts an asynchronous deploy) Progress tracks the deploy
// to completion. Either way the operation is marked completed only once the
// engine reports the VSchema applied, so the operator never advances the
// parent's aggregate as if the VSchema applied when it did not.
//
// A failure ends the operation one of two ways. A permanent engine error, a
// rejected apply, a permanent progress poll failure, or a non-success terminal
// state fails it for good, and the drive returns that cause. An error retrying
// can cure, whether a storage read or a retryable engine error, including
// progress polls that kept failing for a full budget once the finalizer's
// progress outage allowance is spent (driveFinalizerToTerminal), pauses it as
// failed_retryable with the error recorded: the claim re-drives it under the
// parent apply's retry budget, and the re-drive is safe because the VSchema
// apply is idempotent and a stored handoff makes it reattach to work already
// in flight. A stored pause ends the drive without an error, the way a work
// operation's pause does: the operation row carries the reason and the parent
// projection surfaces it, so the operator records the drive as resumed rather
// than as a resume failure. When the engine refused the work outright, the
// drive withdraws the handoff it wrote, so the re-drive starts fresh and honors
// a cancel or stop the operator issued in between.
func (c *LocalClient) driveGroupFinalizer(ctx context.Context, apply *storage.Apply, op *storage.ApplyOperation) error {
	driveStart := time.Now()
	planID, err := storage.PlanIDForOperation(apply, op)
	if err != nil {
		return fmt.Errorf("resolve plan for group_finalizer apply_operation %d (apply %s): %w", op.ID, apply.ApplyIdentifier, err)
	}
	plan, err := c.storage.Plans().GetByID(ctx, planID)
	if err != nil {
		return fmt.Errorf("load plan for group_finalizer apply_operation %d (apply %s): %w", op.ID, apply.ApplyIdentifier, err)
	}
	if plan == nil {
		return fmt.Errorf("plan %d for group_finalizer apply_operation %d (apply %s): %w", planID, op.ID, apply.ApplyIdentifier, ErrPlanMissingForApplyOperation)
	}
	namespace, err := resolveFinalizerNamespace(ctx, c.storage, apply, op)
	if err != nil {
		return err
	}
	changes, err := finalizerVSchemaChanges(plan, namespace)
	if err != nil {
		return fmt.Errorf("group_finalizer apply_operation %d (apply %s): %w", op.ID, apply.ApplyIdentifier, err)
	}
	eng := c.getEngine()
	if eng == nil {
		return fmt.Errorf("no engine available to drive group_finalizer apply_operation %d (apply %s)", op.ID, apply.ApplyIdentifier)
	}
	creds, err := c.credentialsForGroupedApply(plan)
	if err != nil {
		return fmt.Errorf("resolve credentials for group_finalizer apply_operation %d (apply %s): %w", op.ID, apply.ApplyIdentifier, err)
	}

	work := finalizerWork(changes)
	// handedToEngine reports that an earlier drive recorded handing this
	// finalizer's work to the engine; engineReportedState reports that the
	// engine handed this drive resume state of its own, which it does only for
	// work it accepted. Both are read when a failed drive settles.
	var resumeState *engine.ResumeState
	handedToEngine := false
	engineReportedState := false
	// settleFailure records how a failed drive ends the finalizer. A cause that
	// retrying can cure pauses the row as failed_retryable with the cause
	// recorded, and the parent's retry budget bounds the re-claims; any other
	// cause fails the row permanently, which nothing revives (ST-2). A drive
	// that was cancelled records neither: its error describes the driver, not
	// the VSchema work, and the driver that reclaims the row decides its outcome.
	//
	// What the drive returns follows what was recorded, not what went wrong. A
	// stored pause returns nil: the pause is the drive's outcome, the row carries
	// the cause, and the operator reads the drive as resumed, as it does a work
	// operation that paused its tasks. A permanent failure returns its cause,
	// and so does a pause storage refused, since the row then still reads active
	// and only the error says why the drive ended.
	//
	// withdrawHandoff withdraws this drive's own handoff record alongside the
	// pause, for a cause that proves the engine refused the work: nothing is
	// live, so the re-drive must read the row as never handed to the engine and
	// consume a cancel or stop the operator issued meanwhile (CO-4) instead of
	// following a handoff that no longer describes anything. A handoff an
	// earlier drive wrote is never withdrawn here, since that drive's work may
	// be live. A refused withdrawal still pauses the row: the re-drive then
	// re-applies the idempotent VSchema, which is safe, only less responsive to
	// a pending command, and the error names both so the drive log shows why.
	settleFailure := func(cause error, retryable, withdrawHandoff bool) error {
		if c.driveCancelled(ctx, apply, "while settling a failed group_finalizer") {
			return cause
		}
		if retryable {
			if withdrawHandoff {
				if clearErr := c.storage.ApplyOperations().ClearEngineResumeState(ctx, op.ID); clearErr != nil {
					c.logger.Warn("group_finalizer: failed to withdraw the engine handoff record of refused work; the re-drive re-applies the VSchema before it consumes a pending command",
						append(append(op.LogAttrs(), apply.IdentityLogAttrs()...), "error", clearErr)...)
					cause = errors.Join(cause, fmt.Errorf("withdraw engine handoff for group_finalizer apply_operation %d (apply %s): %w", op.ID, apply.ApplyIdentifier, clearErr))
				}
			}
			if markErr := c.storage.ApplyOperations().MarkFailedRetryable(ctx, op.ID, cause.Error()); markErr != nil {
				c.logger.Error("group_finalizer: failed to pause operation for retry; the row stays as it is for a later drive",
					append(append(op.LogAttrs(), apply.IdentityLogAttrs()...), "error", markErr)...)
				return errors.Join(cause, fmt.Errorf("pause group_finalizer apply_operation %d (apply %s) for retry: %w", op.ID, apply.ApplyIdentifier, markErr))
			}
			c.logger.Warn("group_finalizer paused for retry; the parent apply's retry budget bounds the re-claims",
				append(append(op.LogAttrs(), apply.IdentityLogAttrs()...), "error", cause)...)
			return nil
		}
		if markErr := c.storage.ApplyOperations().MarkFailed(ctx, op.ID, cause.Error()); markErr != nil {
			c.logger.Error("group_finalizer: failed to mark operation failed",
				"apply_id", apply.ApplyIdentifier, "apply_operation_id", op.ID, "error", markErr)
		}
		return cause
	}
	failClosed := func(cause error) error { return settleFailure(cause, false, false) }
	pauseForRetry := func(cause error) error { return settleFailure(cause, true, false) }
	// settleApplyError settles an error from the engine's Apply: it pauses a
	// cause the engine classifies as retryable and fails any other, the same
	// split the apply's other engine drives make. A failure reattaching to work
	// the engine already accepted (engine.ErrReattachFailed) takes the
	// accepted-work policy, since that work keeps running whatever this drive
	// concludes and a re-drive reattaches to it again; any other cause takes the
	// policy for starting engine work. The handoff record is withdrawn only when
	// this drive wrote it, the engine reported no state of its own, and the
	// cause proves a refusal: an unknown outcome means the work may be running,
	// so its handoff stays for the re-drive to re-observe it.
	settleApplyError := func(cause error) error {
		if errors.Is(cause, engine.ErrReattachFailed) {
			return settleFailure(cause, c.shouldRetryAcceptedWorkError(cause), false)
		}
		retryable := c.shouldRetryEngineError(cause)
		withdraw := retryable && !handedToEngine && !engineReportedState && !engine.IsOutcomeUnknown(cause)
		return settleFailure(cause, retryable, withdraw)
	}
	// saveResume reports whether the finalizer's resume state landed, which is
	// what the engine's OnStateChange needs; persistResume is the log-only form
	// for the polls that save the latest state as they go.
	saveResume := func(rs *engine.ResumeState) error {
		if rs == nil {
			return nil
		}
		engineReportedState = true
		if saveErr := c.storage.ApplyOperations().SaveEngineResumeState(ctx, op.ID, &storage.EngineResumeState{
			ApplyOperationID: op.ID,
			MigrationContext: rs.MigrationContext,
			Metadata:         rs.Metadata,
		}); saveErr != nil {
			c.logger.Warn("group_finalizer: failed to persist engine resume state",
				"apply_id", apply.ApplyIdentifier, "apply_operation_id", op.ID, "error", saveErr)
			return fmt.Errorf("persist group finalizer resume state for apply %s: %w", apply.ApplyIdentifier, saveErr)
		}
		return nil
	}
	persistResume := func(rs *engine.ResumeState) {
		if err := saveResume(rs); err != nil {
			c.logger.Debug("group_finalizer: resume state save failed and was logged; the next poll saves the latest state again",
				"apply_id", apply.ApplyIdentifier, "apply_operation_id", op.ID)
		}
	}

	stored, getErr := c.storage.ApplyOperations().GetEngineResumeState(ctx, op.ID)
	switch {
	case errors.Is(getErr, storage.ErrEngineResumeStateNotFound):
		// No drive has recorded handing this finalizer's work to the engine, so
		// this drive is the first to reach it and starts fresh.
	case getErr != nil:
		// A storage read failure must not be treated as "fresh": proceeding would
		// risk the engine restarting or duplicating in-flight VSchema work after a
		// transient DB error. Pause the row as failed_retryable so the claim
		// re-drives it once storage answers, rather than failing it for good.
		return pauseForRetry(fmt.Errorf("load engine resume state for group_finalizer apply_operation %d (apply %s): %w", op.ID, apply.ApplyIdentifier, getErr))
	case stored != nil:
		handedToEngine = true
		resumeState = finalizerEngineResumeState(stored)
	}

	if err := c.storage.ApplyOperations().MarkStarted(ctx, op.ID); err != nil {
		return fmt.Errorf("mark group_finalizer apply_operation %d started (apply %s): %w", op.ID, apply.ApplyIdentifier, err)
	}

	// An operator's pending cancel or stop decides whether this finalizer may
	// hand its VSchema to the engine at all, the same way a work operation's
	// drive consumes pending commands before it resumes its tasks. The read is
	// the drive's last read before the engine call, after the start is durable,
	// so every command committed before the engine is reached is seen here. A
	// command committed after it arrives while the finalizer is already handing
	// its work to the engine: that is the in-flight case, and the apply's
	// terminal settlement resolves it as outrun rather than dropping it.
	if standDown, err := c.finalizerStandsDownForPendingControl(ctx, apply, op, namespace, handedToEngine); standDown || err != nil {
		return err
	}

	// Record the handoff before the engine is reached, so a later drive of this
	// row knows the VSchema may already be live even when the engine reports no
	// resume state of its own (a synchronous apply, or a deploy that has not yet
	// produced one) or a later save of that state fails. The record is what
	// keeps a re-drive from settling the row cancelled or stopped over work the
	// engine already carried out, so a failure to write it stops the drive
	// before the engine call; the row stays running for a later drive to retry.
	if !handedToEngine {
		if err := c.storage.ApplyOperations().SaveEngineResumeState(ctx, op.ID, &storage.EngineResumeState{
			ApplyOperationID: op.ID,
			Metadata:         finalizerEngineHandoffMetadata,
		}); err != nil {
			return fmt.Errorf("record engine handoff for group_finalizer apply_operation %d (apply %s) before applying its VSchema: %w", op.ID, apply.ApplyIdentifier, err)
		}
	}

	c.logger.Info("driving group_finalizer",
		"work", work,
		"apply_id", apply.ApplyIdentifier,
		"apply_operation_id", op.ID,
		"deployment", op.Deployment,
		"namespace", namespace,
		"namespace_count", len(changes),
		"database", apply.Database,
	)
	result, err := c.applyWithEngine(ctx, eng, &engine.ApplyRequest{
		ApplyIdentifier:       apply.ApplyIdentifier,
		OriginApplyIdentifier: apply.GetOptions().OriginApplyIdentifier,
		Database:              apply.Database,
		PlanID:                plan.PlanIdentifier,
		Changes:               changes,
		SchemaFiles:           plan.SchemaFiles,
		IgnoreTables:          plan.IgnoreTables(),
		Options:               apply.GetOptions().Map(),
		ResumeState:           resumeState,
		Credentials:           creds,
		Logger:                c.logger.With(apply.IdentityLogAttrs()...),
		OnStateChange:         saveResume,
	})
	if err != nil {
		return settleApplyError(fmt.Errorf("group_finalizer %s (apply %s): %w", work, apply.ApplyIdentifier, err))
	}
	if result == nil || !result.Accepted {
		return failClosed(fmt.Errorf("group_finalizer %s for apply %s was not accepted", work, apply.ApplyIdentifier))
	}

	// A nil resume state means the engine has no in-flight work to track: the
	// VSchema apply finished synchronously, or the deploy was a no-op (no DDL
	// diff — a VSchema applied at the branch level produces a no-changes deploy).
	// The accepted result is terminal, so complete without polling. Only an
	// in-flight deploy (a returned resume state) is polled to completion.
	if result.ResumeState != nil {
		persistResume(result.ResumeState)
		// The await retries transient progress errors itself, so what it returns
		// is a permanent poll failure, a run of transient errors that spent its
		// budget, or a cancelled drive. The engine already accepted this work, so
		// a retryable error pauses the row under the accepted-work policy and a
		// permanent one fails it for good; a cancelled drive records nothing, as
		// settleFailure decides.
		finalState, err := c.driveFinalizerToTerminal(ctx, eng, apply, op, creds, result.ResumeState, persistResume, c.finalizerOutageAllowanceEnds(op, driveStart))
		if err != nil {
			return settleFailure(fmt.Errorf("await group_finalizer %s (apply %s): %w", work, apply.ApplyIdentifier, err), c.shouldRetryAcceptedWorkError(err), false)
		}
		if !finalizerVSchemaApplied(finalState) {
			return failClosed(fmt.Errorf("group_finalizer %s for apply %s ended in non-success state %q", work, apply.ApplyIdentifier, finalState))
		}
	}
	if err := c.storage.ApplyOperations().MarkCompleted(ctx, op.ID); err != nil {
		return fmt.Errorf("mark group_finalizer apply_operation %d completed (apply %s): %w", op.ID, apply.ApplyIdentifier, err)
	}
	c.logger.Info("group_finalizer completed",
		"work", work, "apply_id", apply.ApplyIdentifier, "apply_operation_id", op.ID, "namespace", namespace)
	return nil
}

// finalizerStandsDownForPendingControl answers an operator's pending cancel or
// stop for a group_finalizer before the finalizer hands anything to the engine.
// Cancel is consulted first, in the order every drive consumes the two
// (processPendingCancelOrStopControlRequest): a cancel is not forward progress
// but an escalation of a pending stop, and the finalizer must settle the way
// the apply's other operations do, since a finalizer left stopped under a
// cancelled rollout would be resumable into publishing a VSchema for shard work
// the operator threw away. A finalizer whose work has not reached the engine
// settles its own operation row: cancelled for a cancel, and for a stop the
// state the database type's stop settles to (stopped, or cancelled where a stop
// cannot pause). The drive then stands down without applying the VSchema.
//
// The request itself stays pending. A finalizer owns only its own row, while
// the command belongs to the whole apply: sibling operations still have to
// consume it, and the rollout projection completes it once the apply resolves.
//
// inFlight reports that an earlier drive already handed the finalizer's work
// to the engine (engine resume state, or the handoff record written before the
// engine call, is stored). The engine may have published the VSchema or still
// be deploying it, so settling storage would record a cancel or stop over work
// that is live. The drive instead re-applies or reattaches and records the
// outcome the engine reports.
func (c *LocalClient) finalizerStandsDownForPendingControl(ctx context.Context, apply *storage.Apply, op *storage.ApplyOperation, namespace string, inFlight bool) (bool, error) {
	for _, operation := range []storage.ControlOperation{storage.ControlOperationCancel, storage.ControlOperationStop} {
		controlReq, err := pendingControlRequest(ctx, c.storage, apply, operation)
		if err != nil {
			return false, fmt.Errorf("check pending %s before group_finalizer apply_operation %d (apply %s): %w", operation, op.ID, apply.ApplyIdentifier, err)
		}
		if controlReq == nil {
			continue
		}
		caller := controlRequestCaller(controlReq)
		logAttrs := append(apply.LogAttrs(),
			"apply_operation_id", op.ID, "operation_deployment", op.Deployment, "operation_key", op.OperationKey,
			"namespace", namespace, "control_operation", operation, "requested_by", caller)
		if inFlight {
			c.logger.Warn("group_finalizer has VSchema work in flight on the engine; the drive follows it to the engine's outcome and leaves the pending command to the rest of the apply",
				logAttrs...)
			return false, nil
		}
		settledState := finalizerSettledStateForControl(operation, apply.DatabaseType)
		if err := c.settleFinalizerOperation(ctx, op, settledState); err != nil {
			return true, fmt.Errorf("settle group_finalizer apply_operation %d (apply %s) %s for pending %s: %w", op.ID, apply.ApplyIdentifier, settledState, operation, err)
		}
		// The drive's MarkStarted already moved the row to running, so running is
		// the state this settle writes over, whatever the claim loaded.
		previousState := state.ApplyOperation.Running
		c.logger.Info("group_finalizer settled for a pending command before it applied anything; the rollout projection completes the command",
			append(logAttrs, "previous_operation_state", previousState, "operation_state", settledState)...)
		logEvent := storage.LogEventCancelRequested
		if operation == storage.ControlOperationStop {
			logEvent = storage.LogEventStopRequested
		}
		eventMsg := fmt.Sprintf("%s requested: VSchema finalizer for %s %s before it applied anything",
			capitalizeControlVerb(string(operation)), finalizerScopeLabel(namespace), settledState)
		if caller != "" {
			eventMsg += callerApplyLogSuffix(caller)
		}
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, logEvent, storage.LogSourceSchemaBot,
			eventMsg, previousState, settledState)
		return true, nil
	}
	return false, nil
}

// finalizerEngineHandoffMetadata is the engine resume state a group_finalizer
// drive records immediately before its first engine call. It marks the row as
// handed to the engine until the engine reports resume state of its own, which
// replaces it.
const finalizerEngineHandoffMetadata = `{"` + finalizerEngineHandoffKey + `":"true"}`

// finalizerEngineHandoffKey is the one field of the handoff record.
const finalizerEngineHandoffKey = "group_finalizer_engine_handoff"

// finalizerEngineResumeState is the resume state a re-drive hands the engine,
// from what an earlier drive of the finalizer stored. A bare handoff record
// carries nothing the engine can resume from, so the drive re-applies the
// VSchema from the plan, which is idempotent; anything else is the engine's own
// state and is passed back unchanged.
func finalizerEngineResumeState(stored *storage.EngineResumeState) *engine.ResumeState {
	if isFinalizerHandoffRecordOnly(stored) {
		return nil
	}
	return &engine.ResumeState{MigrationContext: stored.MigrationContext, Metadata: stored.Metadata}
}

// isFinalizerHandoffRecordOnly reports that the stored resume state is the
// drive's own handoff record, with nothing the engine reported since. The
// metadata is compared as JSON, not as text: a JSON storage column returns it
// re-serialized, so the stored bytes need not match what the drive wrote.
func isFinalizerHandoffRecordOnly(stored *storage.EngineResumeState) bool {
	if stored.MigrationContext != "" {
		return false
	}
	var fields map[string]string
	if err := json.Unmarshal([]byte(stored.Metadata), &fields); err != nil {
		return false
	}
	return len(fields) == 1 && fields[finalizerEngineHandoffKey] == "true"
}

// finalizerSettledStateForControl is the operation state a never-started
// finalizer settles to for a pending command. A stop settles to stopped so a
// later start resumes the finalizer, except on an engine whose stop is
// permanent, where the single stop-terminality decision makes it cancelled.
func finalizerSettledStateForControl(operation storage.ControlOperation, databaseType string) string {
	if operation == storage.ControlOperationStop && !StopTerminatesChange(databaseType) {
		return state.ApplyOperation.Stopped
	}
	return state.ApplyOperation.Cancelled
}

// settleFinalizerOperation moves the finalizer's own row to settledState under
// the drive's lease. stopped is resumable and keeps completed_at nil.
func (c *LocalClient) settleFinalizerOperation(ctx context.Context, op *storage.ApplyOperation, settledState string) error {
	if state.IsState(settledState, state.ApplyOperation.Stopped) {
		return c.storage.ApplyOperations().UpdateState(ctx, op.ID, settledState)
	}
	return c.storage.ApplyOperations().MarkTerminal(ctx, op.ID, settledState)
}

// finalizerScopeLabel names what a finalizer covers in the apply log: its one
// namespace, or every VSchema namespace for a deployment-scoped finalizer.
func finalizerScopeLabel(namespace string) string {
	if namespace == "" {
		return "every namespace"
	}
	return "namespace " + namespace
}

// finalizerVSchemaChanges reconstructs the change(s) a group_finalizer applies,
// from the plan. A namespace-scoped finalizer (operation key
// "<ns>/group_finalizer", from a sharded fan-out) finalizes that one namespace.
// A finalizer with no namespace in its key (a finalizer-only apply) finalizes
// every namespace in the plan that needs it, because an externally-authoritative
// engine deploys the whole branch in one operation.
//
// Each change says what the finalizer is for: vschema_changed when the
// namespace's VSchema document changes, and needs_finalizer when the engine
// asked to finalize the namespace. A namespace the engine asked to finalize
// whose VSchema is unchanged carries only needs_finalizer, so the engine
// finalizes it without being told to apply a VSchema it does not have.
func finalizerVSchemaChanges(plan *storage.Plan, namespace string) ([]engine.SchemaChange, error) {
	finalizerChange := func(ns string) engine.SchemaChange {
		nsData := plan.Namespaces[ns]
		metadata := map[string]string{}
		if nsData.ChangesVSchema() {
			metadata[storage.PlanMetadataVSchemaChanged] = "true"
		}
		if nsData.Finalize {
			metadata[engine.MetadataNeedsFinalizer] = "true"
		}
		return engine.SchemaChange{Namespace: ns, Metadata: metadata}
	}
	if namespace != "" {
		if !plan.Namespaces[namespace].NeedsFinalizer() {
			return nil, fmt.Errorf("plan %d has neither a VSchema artifact nor a finalize request for namespace %q", plan.ID, namespace)
		}
		return []engine.SchemaChange{finalizerChange(namespace)}, nil
	}
	namespaces := plan.FinalizerNamespaces()
	if len(namespaces) == 0 {
		return nil, fmt.Errorf("plan %d has neither a VSchema artifact nor a finalize request for a deployment-scoped finalizer", plan.ID)
	}
	changes := make([]engine.SchemaChange, 0, len(namespaces))
	for _, ns := range namespaces {
		changes = append(changes, finalizerChange(ns))
	}
	return changes, nil
}

// finalizerWork names what a group_finalizer's changes ask the engine to do,
// for its logs and errors: apply a changed VSchema, finalize a namespace whose
// VSchema is unchanged, or both across namespaces. Triage then looks for a
// VSchema document only when there is one.
func finalizerWork(changes []engine.SchemaChange) string {
	var vschema, finalizeOnly bool
	for _, change := range changes {
		if change.Metadata[storage.PlanMetadataVSchemaChanged] == "true" {
			vschema = true
		} else {
			finalizeOnly = true
		}
	}
	switch {
	case vschema && finalizeOnly:
		return "VSchema apply and finalize"
	case vschema:
		return "VSchema apply"
	default:
		return "finalize"
	}
}

// finalizerVSchemaApplied reports whether an engine progress state means the
// VSchema is applied. Completed is the terminal success; revert_window means the
// deploy succeeded and is holding open its revert window (the VSchema is live),
// which is success for the finalizer — the apply-level revert window is managed
// separately.
func finalizerVSchemaApplied(s engine.State) bool {
	return s == engine.StateCompleted || s == engine.StateRevertWindow
}

// isFinalizerProgressOutage reports whether a failed finalizer progress poll is
// a provider outage. The engine reports one as engine.OutageError when the
// provider could not be reached or answered as unavailable or throttled. An
// engine that does not report outages by type, such as one a host registers,
// is read by the transport and rate-limit text engine.IsTransientTransportError
// matches, so no engine loses the allowance. The text match retires once every
// engine that drives a finalizer reports engine.OutageError.
func isFinalizerProgressOutage(err error) bool {
	return engine.IsOutage(err) || engine.IsTransientTransportError(err)
}

// driveFinalizerToTerminal polls the engine until the finalizer's work reaches a
// terminal (or revert-window) state, persisting resume state on each poll so a
// reclaim reattaches. An instance-local engine reports terminal on the first
// poll; an externally-authoritative engine is tracked to deploy completion. A
// permanent progress error fails the drive. A transient error is retried until
// maxConsecutiveProgressPollErrors polls in a row have failed, then the drive
// returns the last one, which is not a permanent error: the caller pauses the
// finalizer for a retry instead of polling an engine that does not answer.
// The operator does not watch a finalizer for a stalled drive, since it has no
// task rows to mirror, so this budget is what bounds the drive. The wait
// between polls grows while they fail (progressPollWait), so a provider that
// throttles the drive is not polled through the budget in a few seconds.
//
// A run of failures that are all provider outages (isFinalizerProgressOutage)
// is an outage of the progress endpoint, not a fault in the deploy, which keeps
// running without the drive. Until outageAllowanceEnds such a run does not
// end the drive at the budget: the drive keeps polling at the capped wait, so
// the outage costs the finalizer no recovery attempt. Once the allowance has
// run out, or as soon as one failure in the run is of any other kind, the
// budget ends the drive as before. A zero outageAllowanceEnds grants no
// allowance. Past the budget the drive logs every
// maxConsecutiveProgressPollErrors-th failed poll rather than each one, and
// it logs when the endpoint answers again.
func (c *LocalClient) driveFinalizerToTerminal(ctx context.Context, eng engine.Engine, apply *storage.Apply, op *storage.ApplyOperation, creds *engine.Credentials, resumeState *engine.ResumeState, persistResume func(*engine.ResumeState), outageAllowanceEnds time.Time) (engine.State, error) {
	// A sharded apply has one finalizer per namespace, so every line names
	// the operation as well as the apply.
	logAttrs := slices.Clip(append(apply.LogAttrs(), "apply_operation_id", op.ID, "operation_deployment", op.Deployment, "operation_key", op.OperationKey))
	consecutiveErrors := 0
	// failuresAreOutage reports that every failure in the current run is a
	// provider outage.
	failuresAreOutage := true
	var nextPollWait time.Duration
	for {
		tickStart := time.Now()
		res, err := c.progressWithEngine(ctx, eng, &engine.ProgressRequest{
			Database:    apply.Database,
			Credentials: creds,
			ResumeState: resumeState,
		})
		if err != nil {
			var permanent *engine.PermanentError
			if errors.As(err, &permanent) {
				return "", fmt.Errorf("group_finalizer progress poll failed permanently: %w", err)
			}
			consecutiveErrors++
			if !isFinalizerProgressOutage(err) {
				failuresAreOutage = false
			}
			nextPollWait = c.progressPollWait(consecutiveErrors)
			if consecutiveErrors <= maxConsecutiveProgressPollErrors || consecutiveErrors%maxConsecutiveProgressPollErrors == 0 {
				c.logger.Warn("group_finalizer: transient progress error",
					append(logAttrs, "error", err, "consecutive_errors", consecutiveErrors, "next_poll_in", nextPollWait)...)
			}
			if consecutiveErrors >= maxConsecutiveProgressPollErrors {
				if !failuresAreOutage {
					return "", fmt.Errorf("group_finalizer progress poll failed after %d consecutive errors, not all of them a provider outage: %w", consecutiveErrors, err)
				}
				if !time.Now().Before(outageAllowanceEnds) {
					return "", fmt.Errorf("group_finalizer progress poll failed after %d consecutive errors, and the progress outage allowance ended at %s: %w",
						consecutiveErrors, outageAllowanceEnds.UTC().Format(time.RFC3339), err)
				}
				if consecutiveErrors == maxConsecutiveProgressPollErrors {
					c.logger.Warn("group_finalizer: progress endpoint is unreachable. The drive keeps polling without spending a recovery attempt until the outage allowance runs out, and a pending stop or cancel waits for it",
						append(logAttrs, "error", err, "consecutive_errors", consecutiveErrors, "outage_allowance_ends", outageAllowanceEnds)...)
				}
			}
		} else {
			if consecutiveErrors >= maxConsecutiveProgressPollErrors {
				c.logger.Info("group_finalizer: progress endpoint answered again. The drive follows the deploy without having spent a recovery attempt",
					append(logAttrs, "failed_polls", consecutiveErrors)...)
			}
			consecutiveErrors = 0
			failuresAreOutage = true
			nextPollWait = c.progressPollWait(0)
			if res.ResumeState != nil {
				persistResume(res.ResumeState)
				resumeState = res.ResumeState
			}
			if res.State.IsTerminal() || res.State == engine.StateRevertWindow {
				return res.State, nil
			}
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(max(0, nextPollWait-time.Since(tickStart))):
		}
	}
}

// finalizerProgressOutageAllowance is how long after a group_finalizer first
// starts its drives keep polling a progress endpoint whose every failure is a
// provider outage (isFinalizerProgressOutage), without pausing and so without
// spending a recovery attempt. Without it the operation's retry budget bounds
// the outage: each attempt spends one run of failed polls at the capped
// backoff plus the wait for the next claim, so the whole budget lasts minutes,
// and a finalizer whose deploy is still running would fail for good during a
// short provider outage. The allowance is measured from the operation's first
// start, which no re-drive resets, so every drive of the finalizer shares one
// allowance and the longest an outage can keep it active is this allowance
// plus the retry budget (ST-9).
const finalizerProgressOutageAllowance = time.Hour

// finalizerOutageAllowanceEnds returns when op's progress outage allowance
// runs out: finalizerProgressOutageAllowance after the operation first
// started. A row that carries no start time yet is being started by this
// drive, so the allowance runs from driveStart.
func (c *LocalClient) finalizerOutageAllowanceEnds(op *storage.ApplyOperation, driveStart time.Time) time.Time {
	allowance := finalizerProgressOutageAllowance
	if c.finalizerOutageAllowanceOverride > 0 {
		allowance = c.finalizerOutageAllowanceOverride
	}
	started := driveStart
	if op.StartedAt != nil {
		started = *op.StartedAt
	}
	return started.Add(allowance)
}

// drivePlanID resolves the plan a drive runs. An operation-scoped drive runs the
// plan its operation names, which for a member planned against its own live
// schema is that member's plan rather than the apply's. A whole-apply drive has
// no operation to name one and runs the apply's plan, erroring rather than
// guessing when the apply names none.
func (c *LocalClient) drivePlanID(apply *storage.Apply, op *storage.ApplyOperation) (int64, error) {
	if op == nil {
		if apply == nil || apply.PlanID == 0 {
			return 0, fmt.Errorf("whole-apply drive: apply names no plan")
		}
		return apply.PlanID, nil
	}
	return storage.PlanIDForOperation(apply, op)
}

// failedTaskDecidingOutcome returns the failed task that already decides the
// apply's outcome, or nil when none does. When every loaded task is terminal,
// any failed task fails the apply. A grouped drive runs its tasks as one
// engine operation, so there a single failed task fails the apply even while
// siblings read non-terminal — a sibling whose failed write was refused is
// still part of the operation that failed.
//
// Tasks spanning more than one operation never decide: the whole-apply drive
// that loads every task of a rollout sees a sibling deployment's recorded
// failure next to deployments that have not started, and that failure is the
// rollout projection's to weigh under the apply's failure policy, not this
// drive's unrecorded outcome. Reading it as one would fail a never-started
// sibling with a failure that is not its own and turn a pending stop into a
// permanent failure (ST-10, CO-4).
func failedTaskDecidingOutcome(tasks []*storage.Task, grouped bool) *storage.Task {
	if !tasksShareOneOperation(tasks) {
		return nil
	}
	var failed *storage.Task
	allTerminal := true
	for _, task := range tasks {
		if !state.IsTerminalTaskState(task.State) {
			allTerminal = false
		}
		if failed == nil && state.IsState(task.State, state.Task.Failed) {
			failed = task
		}
	}
	if allTerminal || grouped {
		return failed
	}
	return nil
}

// failedTaskDecidingResume returns the failed task that decides the outcome of
// the apply this drive is resuming, or nil when the drive must go on to its
// pending requests and re-plan. A stopped apply is claimed only to deliver a
// pending control request, so its failed tasks do not decide here: the pending
// cancel is answered first, and a pending start is refused over them
// (failedTaskRefusingStart).
func (c *LocalClient) failedTaskDecidingResume(apply *storage.Apply, tasks []*storage.Task, options map[string]string) *storage.Task {
	if state.IsState(apply.State, state.Apply.Stopped) {
		return nil
	}
	return failedTaskDecidingOutcome(tasks, c.usesGroupedApply(apply, options))
}

// failedTaskRefusingStart returns the failed task that refuses a start on a
// stopped apply, or nil when none does. Any failed task of the operation the
// drive holds refuses it, whatever state its siblings were stopped in. Tasks
// spanning more than one operation never do: a sibling deployment's failure is
// the rollout projection's to weigh under the apply's failure policy (see
// failedTaskDecidingOutcome).
func failedTaskRefusingStart(tasks []*storage.Task) *storage.Task {
	if !tasksShareOneOperation(tasks) {
		return nil
	}
	for _, task := range tasks {
		if state.IsState(task.State, state.Task.Failed) {
			return task
		}
	}
	return nil
}

// startRefusedForFailedTaskMessage is the reason a start refused over a failed
// task records on the apply and on the start request, naming the table that
// failed, why, and what the operator does next. The why is the task's stored
// failure message, the operator sentence the engine authored when the task
// failed and the same one a failure recorded while the apply was running puts
// on the apply.
func startRefusedForFailedTaskMessage(task *storage.Task) string {
	return fmt.Sprintf("start refused: table %s failed before the apply was stopped (%s). Plan the schema change again and apply the new plan",
		presentation.TaskReasonName(task), settledTaskFailureMessage(task))
}

// storedFailureAheadOfWork returns the task a previous drive failed permanently
// when a sequential drive would read it before handing any task to the engine:
// every task ahead of it in drive order is already terminal. It returns nil
// when no task is failed or when a task that still has to run comes first. A
// failed task found this way is the apply's verdict before the resume does
// anything, so the start that admitted the claim is answered with that failure
// rather than completed over a resume that never resumed.
func storedFailureAheadOfWork(tasks []*storage.Task) *storage.Task {
	for _, task := range tasks {
		if state.IsState(task.State, state.Task.Failed) {
			return task
		}
		if !state.IsTerminalTaskState(task.State) {
			return nil
		}
	}
	return nil
}

// tasksShareOneOperation reports whether every task belongs to the same
// operation, so a failed task among them is that operation's outcome. Tasks
// that name no operation are one operation's work.
func tasksShareOneOperation(tasks []*storage.Task) bool {
	if len(tasks) == 0 {
		return true
	}
	first := tasks[0].ApplyOperationID
	for _, task := range tasks[1:] {
		if (first == nil) != (task.ApplyOperationID == nil) {
			return false
		}
		if first != nil && *first != *task.ApplyOperationID {
			return false
		}
	}
	return true
}

// settledTaskFailureMessage is the apply's failure message derived from its
// failed task: the task's own error when it recorded one.
func settledTaskFailureMessage(task *storage.Task) string {
	if task.ErrorMessage != "" {
		return task.ErrorMessage
	}
	return fmt.Sprintf("task %s failed", task.TaskIdentifier)
}

// planIDForTasks resolves the plan a drive's tasks were built from, for the
// paths that judge those tasks against their reviewed schema without an
// operation in hand. Each task records its plan, and the rollout member
// targets sharing one apply were each planned against their own live schema,
// so the apply's plan, which is the plan of the dispatch that created it,
// would judge a sibling target's tasks against another target's schema set.
// Tasks naming different plans are refused rather than judged against one of
// them. Tasks that record no plan fall back to the apply's.
func planIDForTasks(apply *storage.Apply, tasks []*storage.Task) (int64, error) {
	var planID int64
	for _, task := range tasks {
		switch {
		case task.PlanID == 0:
			// Judged against the plan its siblings name, or the apply's.
		case planID == 0:
			planID = task.PlanID
		case task.PlanID != planID:
			return 0, fmt.Errorf("tasks of apply %s were built from different plans (%d and %d), so SchemaBot will not judge them against one", apply.ApplyIdentifier, planID, task.PlanID)
		}
	}
	if planID != 0 {
		return planID, nil
	}
	if apply.PlanID == 0 {
		return 0, fmt.Errorf("neither the tasks nor apply %s name a plan", apply.ApplyIdentifier)
	}
	return apply.PlanID, nil
}

// resumeApplyWithTasks drives an apply (or one of its operations) from the set
// of tasks the caller has loaded. Callers choose whether tasks are scoped to the
// whole apply or to a single operation.
//
// op is the operation being driven, or nil for a whole-apply drive. It names the
// plan this drive runs: a rollout member planned against its own live schema
// stores its plan on its operation row, and running the apply's plan there would
// dispatch another target's DDL. A whole-apply drive has no operation to name
// one, so it runs the apply's plan.
func (c *LocalClient) resumeApplyWithTasks(ctx context.Context, apply *storage.Apply, op *storage.ApplyOperation, tasks []*storage.Task, options map[string]string, releaseAtCutoverBarrier bool, forceCutoverResume bool) error {
	// Bind the apply's identity once so every line of this resume is
	// filterable by apply_id/repo/pr without hand-listing the attrs per call.
	// Mutable attrs (state, deployment) stay per-call so the bound logger
	// never freezes stale values.
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	// A drive that failed its tasks and then could not record the apply failed
	// leaves the apply active over failed task rows, some of them possibly
	// still non-terminal where a task write was refused. The failed task
	// already carries the outcome, so the apply fails from it, its remaining
	// tasks fail with it, and it owes the same terminal side effects as the
	// drive that failed it; re-planning instead would read the failed tasks as
	// work to settle or re-run.
	if failed := c.failedTaskDecidingResume(apply, tasks, options); failed != nil {
		logger.Warn("a failed task decides the outcome of an apply that is still active; recording the apply failed from its tasks",
			append(apply.MutableLogAttrs(), "failed_task_id", failed.TaskIdentifier)...)
		// The drive that failed the task may have stopped before its release,
		// so this one releases before the outcome is stored, as that drive
		// would have. A release that finds nothing left does nothing.
		c.releaseFailedApplyArtifacts(ctx, apply, tasks, failed)
		return c.failApplyAndNotify(ctx, apply, tasks, settledTaskFailureMessage(failed))
	}
	// Before consuming a pending stop/cancel, learn whether the engine's
	// backend already drove the change to a terminal outcome. If it did, the
	// command can no longer act — the drive adopts the engine's truth and the
	// pending commands are mooted; otherwise (and on any uncertainty) the
	// commands are consumed exactly as before.
	if handled, err := c.reconcileEngineTerminalTruthBeforeCommands(ctx, apply, tasks); handled || err != nil {
		return err
	}
	if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply); standDown || err != nil {
		return err
	}
	// A cutover drive carries the swap the operator asked for, so it is never
	// handed back; every other drive of a deferred apply is.
	if !forceCutoverResume && handBackAfterControlDelivery(ctx, apply, logger) {
		return ErrDeferredCutoverDriveHandedBack
	}
	// A stopped apply is claimed only to deliver a pending control request. A
	// pending start means the operator asked to resume, and the drive below
	// consumes it (completing it once the engine accepts). No pending start
	// means the request that admitted the claim was a cancel that was declined
	// or could not finish this claim — exit without resuming, since a stopped
	// copy must never resume without an operator start. The durable request is
	// the authority here, not the in-memory state: a start claim transitions
	// the stored row to resuming but the drive still holds the claim-time
	// snapshot.
	if state.IsState(apply.State, state.Apply.Stopped) {
		startReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStart)
		if err != nil {
			return fmt.Errorf("check pending start before resuming stopped apply %s: %w", apply.ApplyIdentifier, err)
		}
		if startReq == nil {
			logger.Info("stopped apply has no pending start request; drive exits without resuming",
				apply.MutableLogAttrs()...)
			return nil
		}
		// A task that failed before the stop already decided the schema
		// change: the stop only hid the failure behind a resumable state.
		// Resuming would re-plan the failed task and run its statement again
		// on the operator's start, so the start is answered with the failure
		// instead, and the apply records it.
		if failed := failedTaskRefusingStart(tasks); failed != nil {
			logger.Warn("refusing the start of a stopped apply whose task failed before the stop; recording the apply failed from that task, so the change is planned again before it runs",
				append(apply.MutableLogAttrs(), "failed_task_id", failed.TaskIdentifier, "requested_by", controlRequestCaller(startReq))...)
			return c.failApplyAndNotify(ctx, apply, tasks, startRefusedForFailedTaskMessage(failed))
		}
	}

	// Get the plan to retrieve original DDLs. A storage read failure says
	// nothing about whether the plan row exists, so it must not become terminal
	// apply state — the engine-side work (a checkpointed copy or a live deploy
	// request) is untouched. The recovery attempt exits with an error so the
	// claim is released and a later attempt retries against intact storage.
	planID, err := c.drivePlanID(apply, op)
	if err != nil {
		return fmt.Errorf("resolve plan for drive of apply %s (database %s): %w", apply.ApplyIdentifier, apply.Database, err)
	}
	plan, err := c.storage.Plans().GetByID(ctx, planID)
	if err != nil {
		logger.Warn("failed to load plan during recovery; current apply owner will exit for operator retry",
			append(apply.MutableLogAttrs(), "error", err)...)
		return fmt.Errorf("load plan for recovery of apply %s (database %s): %w", apply.ApplyIdentifier, apply.Database, err)
	}
	// A confirmed-missing plan row is unrecoverable: the reviewed DDL cannot be
	// rebuilt, so the apply fails and its observer is notified.
	if plan == nil {
		logger.Warn("plan row does not exist for apply; recovery cannot rebuild the reviewed DDL, marking apply failed",
			apply.MutableLogAttrs()...)
		return c.failApplyAndNotify(ctx, apply, tasks, "plan not found during recovery")
	}
	if len(tasks) == 0 && !isTasklessVSchemaOnlyPlan(tasks, plan) {
		// A task-less apply has no per-table work to drive — e.g. a sharded
		// dispatch for a shard whose schema already matches the desired state (a
		// no-op), or an apply whose tasks already completed. The initial drive
		// completes such an apply (finalizeSequentialApply with no failed task);
		// recovery must complete it too rather than failing it. (A VSchema-only
		// plan is exempted above and re-driven below so its VSchema is applied.)
		now := time.Now()
		freshApply, err := c.storedTerminalApply(ctx, apply)
		if err != nil {
			logOutcomeReReadFailure(logger, apply, "completing it as a task-less no-op", err)
			return fmt.Errorf("complete task-less apply %s during recovery: %w", apply.ApplyIdentifier, err)
		}
		if freshApply != nil {
			// A concurrent drive already settled it — adopt its verdict and still
			// notify this recovery's observer so a registered waiter (e.g. the PR
			// check/comment) sees the terminal state instead of hanging.
			*apply = *freshApply
			c.notifyTerminalObserver(ctx, apply, tasks)
			return nil
		}
		// Completing with zero loaded tasks is only legitimate when the apply
		// truly owns no task rows. An apply that owns rows this drive did not
		// load is undriveable, not done: completing it would report success for
		// schema changes that never ran, and the unloaded rows would keep
		// blocking their database as active work. Count the raw rows — the same
		// "owns any task work" predicate the operator's claim gate uses — and
		// refuse completion on any mismatch. A failed count also refuses
		// completion, but surfaces as a storage error rather than
		// ErrApplyTasksNotLoaded so triage can tell a storage failure apart
		// from an ownership mismatch.
		totalTaskRows, err := c.storage.Tasks().CountByApplyID(ctx, apply.ID)
		if err != nil {
			return fmt.Errorf("count task rows for apply %s before task-less completion: %w", apply.ApplyIdentifier, err)
		}
		if totalTaskRows > 0 {
			logger.Error("refusing to complete apply as a task-less no-op: it owns task rows this drive did not load; the apply stays claimable and will not finish until its tasks load",
				append(apply.MutableLogAttrs(), "task_row_count", totalTaskRows)...)
			return fmt.Errorf("apply %s owns %d task rows: %w", apply.ApplyIdentifier, totalTaskRows, ErrApplyTasksNotLoaded)
		}
		logger.Info("no tasks found for apply during recovery; completing as a no-op")
		previousState := apply.State
		apply.State = state.Apply.Completed
		apply.CompletedAt = &now
		apply.UpdatedAt = now
		if err := c.storage.Applies().Update(ctx, apply); err != nil {
			// Don't report a completion the operator can't see: surface the error so
			// recovery retries, and notify the observer only after a durable write.
			return fmt.Errorf("complete task-less apply %s during recovery: %w", apply.ApplyIdentifier, err)
		}
		releaseActiveApplyForDriveOutcome(ctx, apply, previousState)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStateTransition, storage.LogSourceSchemaBot,
			"Apply owns no task work, so it completed without engine work", previousState, state.Apply.Completed)
		c.notifyTerminalObserver(ctx, apply, tasks)
		return nil
	}
	if handled, err := c.processPendingStartControlRequest(ctx, apply, options, releaseAtCutoverBarrier); handled || err != nil {
		return err
	}

	if state.IsState(apply.State, state.Apply.Pending) && apply.StartedAt == nil {
		if err := c.dispatchQueuedApply(ctx, apply, tasks, plan, options, releaseAtCutoverBarrier); err != nil {
			return err
		}
		return ctx.Err()
	}

	// This drive knows only that it holds the claim on an already-started apply;
	// the claim arm that selected it — a stale heartbeat, a pending control
	// request, a barrier-parked cutover — is decided by the operator's claim
	// query and is not carried here. Report what is known and let the operator's
	// claim logs name the cause, rather than asserting one this path never
	// checked.
	logger.Info("recovering apply: resuming an already-started apply from its stored state",
		"state", apply.State,
		"task_count", len(tasks),
	)

	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventInfo, storage.LogSourceSchemaBot,
		fmt.Sprintf("Recovering apply from its stored state (was in %s state)", apply.State), "", "")

	deferredCutoverSignalAbsent := false
	if shouldInspectCutoverSignalForResume(apply, forceCutoverResume) {
		signalExists, signalSupported, err := c.deferredCutoverSignalExists(ctx, apply, tasks)
		if err != nil {
			logger.Warn("deferred cutover recovery could not verify engine cutover signal; operator will retry",
				"error", err)
			return fmt.Errorf("verify engine cutover signal before recovering deferred cutover apply %s: %w", apply.ApplyIdentifier, err)
		}
		if signalSupported {
			if signalExists {
				if err := c.markApplyRecovering(ctx, apply, tasks); err != nil {
					return err
				}
				resumeCtx, cancelResume := context.WithCancelCause(ctx)
				cancelGeneration := c.setApplyCancel(cancelResume)
				defer c.clearApplyCancel(cancelGeneration)
				defer cancelResume(nil)
				if err := c.launchAtomicResume(resumeCtx, apply, tasks, plan, options, "Recovering from checkpoint", true, false, releaseAtCutoverBarrier); err != nil {
					if errors.Is(err, errGroupedResumeStateUnavailable) {
						logger.Warn("deferred cutover recovery could not load persisted engine resume state; current apply owner will exit for operator retry",
							"error", err)
						return fmt.Errorf("recover deferred cutover apply %s from checkpoint: %w", apply.ApplyIdentifier, err)
					}
					return c.handleGroupedResumeFailure(ctx, apply, tasks, fmt.Errorf("recover deferred cutover apply %s from checkpoint: %w", apply.ApplyIdentifier, err))
				}
				return ctx.Err()
			}
			logger.Info("engine cutover signal is absent during deferred cutover recovery; re-plan will reconcile completed work")
			deferredCutoverSignalAbsent = true
		} else {
			logger.Info("engine does not support deferred cutover signal lookup; re-plan will reconcile deferred cutover recovery",
				"engine", c.getEngine().Name())
		}
	}

	rp, err := c.replanAndFilterTasks(ctx, apply, tasks, plan)
	if err != nil {
		return c.pauseForReplanFailure(ctx, apply, tasks, err, deferredCutoverSignalAbsent)
	}

	activeTasks := rp.ActiveTasks
	// The apply is terminal from here, so it owes every terminal side effect
	// now: the start that admitted this claim is answered, the requests the
	// outcome moots are swept, and the summary posts. Nothing later re-claims
	// a failed apply to do any of them.
	if deferredCutoverSignalAbsent && len(activeTasks) > 0 {
		message := "deferred cutover signal is absent but live schema does not match desired schema, so manual reconciliation is required"
		logger.Error("deferred cutover recovery cannot reconcile absent cutover signal",
			"active_task_count", len(activeTasks))
		return c.failApplyAndNotify(ctx, apply, tasks, message)
	}
	startControlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStart)
	if err != nil {
		return err
	}
	startRequested := startControlReq != nil
	suppressParent := suppressParentApplyWrites(ctx)

	if len(activeTasks) == 0 {
		logger.Info("all tasks already completed, marking apply as completed")
		now := time.Now()
		claimedState := apply.State
		apply.State = state.Apply.Completed
		apply.CompletedAt = &now
		apply.UpdatedAt = now
		// A multi-operation drive owns only its operation: its tasks are already
		// terminal, so the operator derives the operation row completed and
		// projects the parent — the parent write, start-request completion, and
		// terminal observer are the operator's to make.
		if suppressParent {
			logger.Info("operation drive found no remaining work; operator derives the operation row and projects the parent")
			return nil
		}
		if err := c.storage.Applies().Update(ctx, apply); err != nil {
			return fmt.Errorf("mark resumed apply %s completed after re-plan found no remaining work: %w", apply.ApplyIdentifier, err)
		}
		releaseActiveApplyForDriveOutcome(ctx, apply, claimedState)
		// The outcome is stored from here, so a start that cannot be answered
		// is reconciliation left undone, not a failure of the schema change:
		// the stored outcome still owes its settlement and summary, and the
		// drive reports the error only after they run.
		var reconcileErr error
		if startRequested {
			if err := completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart); err != nil {
				reconcileErr = &postTerminalReconcileError{storedState: state.Apply.Completed, err: err}
			}
		}
		// A previous drive can have settled every task and exited before it
		// recorded the apply's outcome, leaving requests the outcome moots
		// pending. Settle them before the summary posts, since nothing later
		// re-claims a completed apply to do it.
		c.settleRequestsForStoredOutcome(ctx, logger, apply)
		c.notifyTerminalObserver(ctx, apply, tasks)
		if reconcileErr != nil {
			logger.Warn("resume stored the apply completed but could not reconcile after it; the stored outcome stands, no failure is recorded over it, and the current apply owner will exit with the error",
				append(apply.MutableLogAttrs(), "error", reconcileErr)...)
		}
		return reconcileErr
	}

	grouped := c.usesGroupedApply(apply, options)
	// Task rows carry the admitting deployment's verdict, tightened to the
	// re-plan's where this target refuses the statement now, allowing a
	// resumed drive to fail closed without trusting whichever plan it loaded.
	if err := blockedTaskError(activeTasks); err != nil {
		return c.failApplyAndNotify(ctx, apply, tasks, err.Error())
	}
	// A revert-phase task is settled only by reattaching to the engine that
	// holds its revert window or is unwinding it, and only the grouped drive
	// reattaches. Revert-phase states come only from an engine whose database
	// type always drives grouped, so none should reach a sequential resume;
	// should one ever arrive, refuse before the apply is persisted running or
	// any task is handed to the engine. Past this point the sequential drive
	// persists the apply running and then compares schemas that prove nothing
	// post-cutover — the live schema matches the reviewed target by definition
	// until a revert lands — so settling the task there would report a
	// reverting change as applied. Resting the task retryable would be no
	// better: a later claim requeues it and drives it forward into that same
	// comparison. Neither the revert-phase task row nor the apply row is
	// written, so the apply stays claimable and visibly stuck — each re-claim
	// fails the resume and is counted as one — until an operator examines it.
	// The re-plan above never settles a task on the strength of a revert-phase
	// sibling: siblingTasks classes such a sibling as one that will not run
	// its statement, so it refuses instead of vouching.
	if !grouped {
		if task := firstRevertPhaseTask(activeTasks, apply.ID); task != nil {
			logger.Error("refusing sequential resume: a revert-phase task reached a drive whose schema comparison cannot settle it; the revert-phase task row and the apply row are left as found for an operator to examine",
				"task_id", task.TaskIdentifier, "table", task.TableName, "state", task.State)
			return fmt.Errorf("apply %s task %s is in %s: %w", apply.ApplyIdentifier, task.TaskIdentifier, task.State, errRevertPhaseTaskInSequentialResume)
		}
	}

	retryableApplyError := apply.ErrorMessage
	if err := c.prepareRetryableTasksForResume(ctx, apply, activeTasks); err != nil {
		// Nothing has written the apply row yet, so it still records the
		// retryable pause it was claimed in; only the in-memory error message
		// was cleared for the retry, and it is put back to match the row.
		apply.ErrorMessage = retryableApplyError
		logger.Warn("could not requeue retryable tasks for the retry; the apply stays retryable for the next claim",
			append(apply.MutableLogAttrs(), "error", err)...)
		return err
	}
	if err := c.prepareStoppedTasksForResume(ctx, apply, activeTasks, startRequested); err != nil {
		logger.Warn("could not requeue stopped tasks for start; the request remains pending for the next claim",
			append(apply.MutableLogAttrs(), "error", err)...)
		return err
	}

	if grouped {
		resumeCtx, cancelResume := context.WithCancelCause(ctx)
		cancelGeneration := c.setApplyCancel(cancelResume)
		defer c.clearApplyCancel(cancelGeneration)
		defer cancelResume(nil)
		if err := c.launchAtomicResume(resumeCtx, apply, activeTasks, plan, options, fmt.Sprintf("Apply resumed from checkpoint (%s)", groupedApplyModeDescription(apply, options)), true, startRequested, releaseAtCutoverBarrier); err != nil {
			if errors.Is(err, errGroupedResumeStateUnavailable) {
				logger.Warn("grouped resume could not load persisted engine resume state; current apply owner will exit for operator retry",
					"error", err)
				return err
			}
			return c.handleGroupedResumeFailure(ctx, apply, activeTasks, err)
		}
	} else {
		// Sequential mode: process each task one at a time.
		//
		// A permanent failure a previous drive stored, with nothing left to run
		// ahead of it, is the first thing the drive would read, so the apply
		// fails from it here without being written running or resuming
		// anything: finalization cancels the tasks behind it and answers the
		// admitting start with the failure instead of reporting it completed.
		if failed := storedFailureAheadOfWork(activeTasks); failed != nil {
			logger.Warn("a stored task failure is the first thing the sequential resume would read; recording the apply failed from it without resuming",
				append(apply.MutableLogAttrs(), "failed_task_id", failed.TaskIdentifier, "table", failed.TableName)...)
			return c.finalizeSequentialApply(ctx, apply, activeTasks, failed, false)
		}
		now := time.Now()
		apply.State = state.Apply.Running
		apply.UpdatedAt = now
		// A multi-operation drive does not write the parent running state or
		// complete parent start requests; the operator projected the parent
		// running before the drive. Task state is persisted per task below.
		if suppressParent {
			logger.Info("sequential resume under operation lease; parent running state is the operator's projection")
		} else {
			if err := c.storage.Applies().Update(ctx, apply); err != nil {
				logger.Error("failed to update apply state", append(apply.MutableLogAttrs(), "error", err)...)
				return fmt.Errorf("mark sequential resume apply %s running: %w", apply.ApplyIdentifier, err)
			}
			if startRequested {
				if err := completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart); err != nil {
					return err
				}
			}

			c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStateTransition, storage.LogSourceSchemaBot,
				"Apply resumed from checkpoint (sequential)", "", state.Apply.Running)
		}

		resumeCtx, cancelResume := context.WithCancelCause(ctx)
		cancelGeneration := c.setApplyCancel(cancelResume)
		defer c.clearApplyCancel(cancelGeneration)
		defer cancelResume(nil)
		if err := c.resumeApplySequential(resumeCtx, apply, activeTasks, plan, options); err != nil {
			return err
		}
	}

	return ctx.Err()
}

// pauseForReplanFailure pauses an apply whose recovery could not re-plan it.
// The re-plan reconciles the stored tasks against the live target before any
// engine work resumes, so without it the drive cannot tell what is left to
// run. Returning the error with the apply still running would leave it
// claimable on every lease lapse outside the recovery budget, so a re-plan the
// engine refuses on every attempt would retry forever while the apply reads as
// running. Pausing it for retry counts each attempt against the budget, which
// fails the apply once it runs out, and records the cause on the apply where
// the operator reads it.
//
// A refusal the engine reports as permanent fails the apply at once through
// handleGroupedResumeFailure, the same settlement a grouped recovery gives its
// re-plan refusals: every retry would refuse it again, so spending the budget
// on it only delays the failure the operator has to act on.
//
// A re-plan that could not read the stored engine resume state is not a
// re-plan failure at all, so nothing is written for it and the error is
// returned, as the grouped launches do for the same error. The state it could
// not read may name a deploy request the engine accepted. Pausing would
// rewrite the task deploying it as failed_retryable and count the attempt
// against the retry budget, so repeated read failures would fail the apply
// while the deploy request keeps running. A stored state that never decodes
// takes the same exit, as it does in the grouped launches, so that apply stays
// claimable until an operator stops it rather than settling to failed.
//
// Two applies are left as found and the error returned, so the next claim
// runs the recovery again from the state that selected it:
//   - An apply in its revert phase: the pause rewrites every non-terminal task
//     as failed_retryable, which erases the revert-phase task states a later
//     recovery reattaches to the engine by.
//   - A deferred cutover apply whose engine cutover signal is absent: the
//     pause would move it out of waiting_for_cutover, and the next claim would
//     then skip the signal check and resume the remaining tasks instead of
//     stopping for manual reconciliation.
func (c *LocalClient) pauseForReplanFailure(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, err error, deferredCutoverSignalAbsent bool) error {
	if c.driveCancelled(ctx, apply, "while re-planning the apply for recovery") {
		return nil
	}
	if errors.Is(err, errGroupedResumeStateUnavailable) {
		c.logger.Warn("recovery re-plan could not load persisted engine resume state; leaving the apply as found, and the current apply owner will exit for operator retry",
			append(apply.LogAttrs(), "error", err)...)
		return fmt.Errorf("re-plan during recovery for apply %s (database %s): %w", apply.ApplyIdentifier, apply.Database, err)
	}
	if revertPhaseInFlight(apply, tasks) {
		c.logger.Error("re-plan failed during recovery of an apply in its revert phase; leaving it as found so a later recovery reattaches to the revert, and the current apply owner will exit for operator retry",
			append(apply.MutableLogAttrs(), "error", err)...)
		return fmt.Errorf("re-plan failed during recovery for apply %s (database %s): %w", apply.ApplyIdentifier, apply.Database, err)
	}
	if !engine.IsRetryable(err) {
		c.logger.Error("re-plan refused permanently during recovery; failing the apply",
			append(apply.MutableLogAttrs(), "error", err)...)
		return c.handleGroupedResumeFailure(ctx, apply, tasks, fmt.Errorf("re-plan failed during recovery: %w", err))
	}
	if deferredCutoverSignalAbsent {
		c.logger.Error("re-plan failed during recovery of a deferred cutover apply whose engine cutover signal is absent; leaving it as found so the next claim checks the signal again, and the current apply owner will exit for operator retry",
			append(apply.MutableLogAttrs(), "error", err)...)
		return fmt.Errorf("re-plan failed during recovery for deferred cutover apply %s (database %s): %w", apply.ApplyIdentifier, apply.Database, err)
	}
	c.logger.Error("re-plan failed during recovery; pausing the apply for operator retry",
		append(apply.MutableLogAttrs(), "error", err)...)
	if pauseErr := c.markApplyRetryableWithTasks(ctx, apply, tasks, fmt.Sprintf("re-plan failed during recovery: %v", err)); pauseErr != nil {
		return fmt.Errorf("pause apply %s (database %s) after re-plan failed during recovery (%w): %w",
			apply.ApplyIdentifier, apply.Database, err, pauseErr)
	}
	return nil
}

// handleGroupedResumeFailure settles a grouped resume the engine refused. A
// retryable refusal pauses the apply for operator retry; a permanent one fails
// it through failApplyAndNotify, which owes the stored failure every terminal
// side effect, and the engine's error is returned so the drive reports why it
// ended. A failure write that did not land is returned instead, with nothing
// settled, for the claim that picks the apply up next to record.
//
// A multi-operation drive owns only its operation: its failed tasks carry the
// outcome, and the operator's projection settles the parent, resolves pending
// control requests, and posts the terminal summary. The drive itself returns
// nil there — the failure is already durably settled in the tasks, and an
// error would read as a transient drive failure that leaves the operation
// claimable, re-leasing already-settled work instead of letting the claim loop
// persist the operation row from its now-failed tasks immediately.
//
// A resume that already stored the apply's terminal outcome and then failed
// to reconcile after it is not a refusal at all: the outcome stands as stored,
// its side effects ran where it was stored, so nothing is paused or failed
// over it and the error is returned for the drive to report.
func (c *LocalClient) handleGroupedResumeFailure(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, err error) error {
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	var reconcileErr *postTerminalReconcileError
	if errors.As(err, &reconcileErr) {
		logger.Warn("grouped resume stored the apply's terminal outcome but could not reconcile after it; the stored outcome stands, no failure is recorded over it, and the current apply owner will exit with the error",
			append(apply.MutableLogAttrs(), "error", err)...)
		return err
	}
	// A cancelled drive is why the resume returned, so the error describes the
	// driver rather than the schema change it was reattaching to.
	if c.driveCancelled(ctx, apply, "while resuming the apply") {
		return nil
	}
	if c.shouldPauseGroupedResumeFailure(apply, tasks, err) {
		logger.Warn("engine apply failed during recovery, pausing apply for operator retry",
			"error", err)
		return c.markApplyRetryableWithTasks(ctx, apply, tasks, err.Error())
	}

	logger.Error("engine apply failed during recovery",
		"error", err)
	if failErr := c.failApplyAndNotify(ctx, apply, tasks, err.Error()); failErr != nil {
		return failErr
	}
	if suppressParentApplyWrites(ctx) {
		return nil
	}
	if _, operationDrive := storage.OperationLeaseFromContext(ctx); operationDrive &&
		ctx.Err() == nil && state.IsState(apply.State, state.Apply.Failed) {
		return fmt.Errorf("%w: %w", ErrGroupedResumeFailureCommitted, err)
	}
	return err
}

// shouldPauseGroupedResumeFailure decides whether a refused grouped resume
// pauses the apply for operator retry. A failure the engine reports as
// reattaching to work it already accepted (engine.ErrReattachFailed) takes the
// accepted-work policy, since that work keeps running whatever this drive
// concludes and a later claim reattaches to it again. Any other refusal,
// including one from an engine that gave up on the stored work and started
// afresh, takes the policy for starting engine work.
func (c *LocalClient) shouldPauseGroupedResumeFailure(apply *storage.Apply, tasks []*storage.Task, err error) bool {
	if errors.Is(err, engine.ErrReattachFailed) {
		return c.shouldPauseAcceptedWork(apply, tasks, err)
	}
	return c.shouldRetryEngineError(err)
}

func (c *LocalClient) dispatchQueuedApply(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, plan *storage.Plan, options map[string]string, releaseAtCutoverBarrier bool) error {
	applyCtx, cancelApply := context.WithCancelCause(ctx)
	cancelGeneration := c.setApplyCancel(cancelApply)
	defer c.clearApplyCancel(cancelGeneration)
	defer cancelApply(nil)

	c.logger.Info("dispatching queued apply",
		"apply_id", apply.ApplyIdentifier,
		"database", apply.Database,
		"state", apply.State,
		"task_count", len(tasks),
	)

	return c.runApplyExecution(applyCtx, apply, tasks, plan, options, releaseAtCutoverBarrier)
}
