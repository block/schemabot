package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/ui"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/presentation"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// Cutover triggers the cutover phase when defer_cutover was used.
// Cutover queues a durable cutover request. The instance that owns the schema
// change performs the cutover when it observes the pending request through
// shared storage, so the request is safe on any instance serving this route.
func (c *LocalClient) Cutover(ctx context.Context, req *ternv1.CutoverRequest) (*ternv1.CutoverResponse, error) {
	return c.requestCutover(ctx, req, req.Caller)
}

// requestCutover resolves the target apply and records a durable cutover request
// for its owner to process. It never invokes the local engine, mirroring how
// stop and start are routed to the apply owner.
func (c *LocalClient) requestCutover(ctx context.Context, req *ternv1.CutoverRequest, caller string) (*ternv1.CutoverResponse, error) {
	c.logger.Info("Cutover requested", "database", c.config.Database, "type", c.config.Type, "apply_id", req.ApplyId, "environment", req.Environment, "caller", caller)
	apply, err := c.resolveControlApply(ctx, req.ApplyId, "cutover")
	if err != nil {
		return nil, err
	}
	if apply == nil {
		return nil, fmt.Errorf("no active schema change")
	}
	boundIDs, refusal, err := c.cutoverRequestBinding(ctx, apply, req)
	if err != nil {
		return nil, err
	}
	if refusal != "" {
		c.logger.Warn("cutover refused before it was queued",
			append(apply.LogAttrs(), "apply_operation_id", req.GetApplyOperationId(), "apply_operation_ids", req.GetApplyOperationIds(), "reason", refusal)...)
		return &ternv1.CutoverResponse{Accepted: false, ErrorMessage: refusal}, nil
	}
	return c.queueCutoverRequest(ctx, apply, caller, req.GetCommandId(), boundIDs)
}

// cutoverRequestBinding resolves the operations a cutover request binds: every
// operation it lists, or the one it names, or none. refusal is the reason a
// request is not queued; err is a failure to decide.
func (c *LocalClient) cutoverRequestBinding(ctx context.Context, apply *storage.Apply, req *ternv1.CutoverRequest) (boundIDs []int64, refusal string, err error) {
	if len(req.GetApplyOperationIds()) > 0 {
		return c.cutoverRequestOperationSet(ctx, apply, req.GetApplyOperationId(), req.GetApplyOperationIds())
	}
	bound, refusal, err := c.cutoverRequestOperation(ctx, apply, req.GetApplyOperationId())
	if err != nil {
		return nil, "", err
	}
	if bound == nil {
		// Refused, or a request that names no operation.
		return nil, refusal, nil
	}
	return []int64{bound.ID}, "", nil
}

// cutoverRequestOperationSet resolves the operations a cutover request lists,
// so one command is recorded for all of them. Every listed operation must
// belong to the apply, and the single operation the request also names must
// be one of them, since a server that reads only that field cuts over that
// operation alone. refusal is the reason a request is not queued; err is a
// failure to decide.
func (c *LocalClient) cutoverRequestOperationSet(ctx context.Context, apply *storage.Apply, applyOperationID string, applyOperationIDs []string) (ids []int64, refusal string, err error) {
	ids = make([]int64, 0, len(applyOperationIDs))
	for _, id := range applyOperationIDs {
		op, err := c.applyOperationOfApply(ctx, apply, id)
		if isNotAnOperationOfApply(err) {
			return nil, fmt.Sprintf("cutover names an operation this apply does not have: %v", err), nil
		}
		if err != nil {
			return nil, "", fmt.Errorf("resolve the operations a cutover of apply %s names: %w", apply.ApplyIdentifier, err)
		}
		if slices.Contains(ids, op.ID) {
			return nil, fmt.Sprintf("cutover names operation %d more than once", op.ID), nil
		}
		ids = append(ids, op.ID)
	}
	if applyOperationID != "" && !slices.Contains(applyOperationIDs, applyOperationID) {
		return nil, fmt.Sprintf("cutover names operation %s apart from the operations it lists", applyOperationID), nil
	}
	slices.Sort(ids)
	return ids, "", nil
}

// cutoverRequestOperation resolves the operation a cutover request is for. A
// request that names an operation is bound to it, so only that operation's
// drive takes it: the rollout members of one deployment share its apply, each
// with its own operation, and one member's turn to cut over is not its
// siblings' turn. A request that names none is refused on an apply whose
// operations run on several targets, since nothing says which target's swap
// the caller meant. refusal is the reason a request is not queued; err is a
// failure to decide.
func (c *LocalClient) cutoverRequestOperation(ctx context.Context, apply *storage.Apply, applyOperationID string) (bound *storage.ApplyOperation, refusal string, err error) {
	if applyOperationID != "" {
		op, err := c.applyOperationOfApply(ctx, apply, applyOperationID)
		if isNotAnOperationOfApply(err) {
			return nil, fmt.Sprintf("cutover names an operation this apply does not have: %v", err), nil
		}
		if err != nil {
			return nil, "", fmt.Errorf("resolve the operation a cutover of apply %s names: %w", apply.ApplyIdentifier, err)
		}
		return op, "", nil
	}
	store := c.storage.ApplyOperations()
	if store == nil {
		return nil, "", fmt.Errorf("apply operation store is not configured")
	}
	ops, err := store.ListByApply(ctx, apply.ID)
	if err != nil {
		return nil, "", fmt.Errorf("list operations of apply %s before cutover: %w", apply.ApplyIdentifier, err)
	}
	if operationsSpanSeveralTargets(ops) {
		return nil, fmt.Sprintf("apply %s runs on several targets. A cutover must name the operation it is for", apply.ApplyIdentifier), nil
	}
	return nil, "", nil
}

// operationsSpanSeveralTargets reports whether an apply's operations run on
// more than one target, which is the shape of a deployment's rollout members
// sharing its apply.
func operationsSpanSeveralTargets(ops []*storage.ApplyOperation) bool {
	var first string
	for i, op := range ops {
		if op == nil {
			continue
		}
		if i == 0 {
			first = op.Target
			continue
		}
		if op.Target != first {
			return true
		}
	}
	return false
}

// resolveControlApply finds the apply a control request targets, by apply
// identifier when provided or by the database's active task otherwise. The
// operation label names the control verb in errors and logs. Returns
// (nil, nil) when no apply id is given and the database has no active task.
//
// An apply named by identifier is checked against this client's database
// scope before it is returned. Looking up by database can only ever reach this
// client's own work; looking up by identifier reaches any apply in storage
// SchemaBot shares with other clients, and a control carried out through this
// client's engine and credentials against another database's apply would act on
// the wrong target.
func (c *LocalClient) resolveControlApply(ctx context.Context, applyID, operation string) (*storage.Apply, error) {
	if applyID != "" {
		apply, err := c.storage.Applies().GetByApplyIdentifier(ctx, applyID)
		if err != nil {
			return nil, fmt.Errorf("load apply %s before %s: %w", applyID, operation, err)
		}
		if apply == nil {
			return nil, fmt.Errorf("load apply %s before %s: %w", applyID, operation, storage.ErrApplyNotFound)
		}
		if err := c.guardDriveScope(apply); err != nil {
			c.logger.Warn(operation+" rejected because the apply belongs to another database",
				append(apply.LogAttrs(), "client_database", c.config.Database)...)
			return nil, fmt.Errorf("%s refused: %w", operation, applyOutOfScopeError{err})
		}
		return apply, nil
	}

	task, err := c.getActiveTaskForDatabase(ctx, c.config.Database)
	if err != nil {
		return nil, err
	}
	if task == nil {
		c.logger.Info(operation+" request found no active task", "database", c.config.Database, "type", c.config.Type)
		return nil, nil
	}
	apply, err := c.storage.Applies().Get(ctx, task.ApplyID)
	if err != nil {
		return nil, fmt.Errorf("load apply %d before %s: %w", task.ApplyID, operation, err)
	}
	if apply == nil {
		return nil, fmt.Errorf("load apply %d before %s: %w", task.ApplyID, operation, storage.ErrApplyNotFound)
	}
	return apply, nil
}

// cutover sends the cutover to the engine and records the attempt in the
// timeline. resend reports that an earlier send of the same request lost its
// answer: that send may have started the cutover, so any error from this one,
// whether it came from the engine or from the way to it (storage, credentials,
// the engine lookup), is returned as an unknown outcome rather than a failure,
// since none of them proves the earlier send did not start the cutover. A
// not-ready answer stays not ready; the caller keeps it inside the window. No
// timeline entry is written for a resend: the timeline already records the
// unknown outcome. A recovering apply is answered as not accepted, resend or
// not, and the caller waits for recovery.
func (c *LocalClient) cutover(ctx context.Context, req *ternv1.CutoverRequest, caller string, resend bool) (*ternv1.CutoverResponse, error) {
	resp, err := c.sendCutover(ctx, req, caller, resend)
	if resend && err != nil && !engine.IsNotReady(err) && !engine.IsOutcomeUnknown(err) {
		return nil, &engine.OutcomeUnknownError{Err: fmt.Errorf("resend cutover: %w", err)}
	}
	return resp, err
}

// sendCutover resolves the task, apply, credentials, and engine the cutover is
// for, sends it, and records the attempt in the timeline. resend suppresses
// the timeline entries for an attempt that errs; cutover classifies the error.
func (c *LocalClient) sendCutover(ctx context.Context, req *ternv1.CutoverRequest, caller string, resend bool) (*ternv1.CutoverResponse, error) {
	var task *storage.Task
	var apply *storage.Apply
	var err error

	if req.ApplyId != "" {
		var lookupErr error
		apply, lookupErr = c.storage.Applies().GetByApplyIdentifier(ctx, req.ApplyId)
		if lookupErr != nil {
			return nil, fmt.Errorf("load apply %s before cutover: %w", req.ApplyId, lookupErr)
		}
		if apply == nil {
			return nil, fmt.Errorf("load apply %s before cutover: %w", req.ApplyId, storage.ErrApplyNotFound)
		}
		tasks, lookupErr := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
		if lookupErr != nil {
			return nil, fmt.Errorf("get tasks failed: %w", lookupErr)
		}
		if id := req.GetApplyOperationId(); id != "" {
			op, opErr := c.applyOperationOfApply(ctx, apply, id)
			if opErr != nil {
				return nil, fmt.Errorf("cutover apply %s: %w", apply.ApplyIdentifier, opErr)
			}
			tasks = tasksForOperation(tasks, op.ID)
		}
		for _, t := range tasks {
			if !state.IsTerminalTaskState(t.State) {
				task = t
				break
			}
		}
		if task == nil && len(tasks) > 0 && state.IsState(apply.State, state.Apply.WaitingForCutover, state.Apply.CuttingOver) {
			c.logger.Info("cutover using completed task from cutover-ready apply",
				"apply_id", apply.ApplyIdentifier,
				"state", apply.State,
				"task_id", tasks[0].TaskIdentifier,
				"task_state", tasks[0].State)
			task = tasks[0]
		}
	} else {
		task, err = c.getActiveTaskForDatabase(ctx, c.config.Database)
		if err != nil {
			return nil, err
		}
	}

	if task == nil {
		return nil, fmt.Errorf("no active schema change")
	}
	if apply == nil {
		apply, err = c.storage.Applies().Get(ctx, task.ApplyID)
		if err != nil {
			return nil, fmt.Errorf("load apply %d before cutover: %w", task.ApplyID, err)
		}
		if apply == nil {
			return nil, fmt.Errorf("load apply %d before cutover: %w", task.ApplyID, storage.ErrApplyNotFound)
		}
	}
	if state.IsState(apply.State, state.Apply.Recovering) {
		c.logger.Info("cutover blocked while apply is recovering state",
			"apply_id", apply.ApplyIdentifier,
			"task_id", task.TaskIdentifier,
			"task_state", task.State,
			"apply_state", apply.State)
		return &ternv1.CutoverResponse{
			Accepted:     false,
			ErrorMessage: "Schema change is recovering after restart. Cutover will be available once recovery completes.",
		}, nil
	}
	if controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop); err != nil {
		return nil, fmt.Errorf("check pending stop request before cutover for apply %s: %w", apply.ApplyIdentifier, err)
	} else if controlReq != nil {
		c.logger.Info("cutover blocked because stop request is pending",
			"apply_id", apply.ApplyIdentifier,
			"requested_by", controlRequestCaller(controlReq))
		return nil, fmt.Errorf("schema change has a pending stop request. Cutover is blocked until stop is processed")
	}

	creds, err := c.credentialsForTask(task)
	if err != nil {
		return nil, fmt.Errorf("resolve credentials for cutover task %s: %w", task.TaskIdentifier, err)
	}
	eng := c.getEngine()
	if eng == nil {
		return nil, fmt.Errorf("no engine configured for type: %s", c.config.Type)
	}

	controlReq, err := c.buildControlRequest(ctx, task, creds, eng, engine.ControlCutover)
	if err != nil {
		return nil, fmt.Errorf("build cutover request for apply %d: %w", task.ApplyID, err)
	}

	result, err := eng.Cutover(ctx, controlReq)
	if engine.IsNotReady(err) {
		// The engine's backend advertised the cutover gate before it was ready
		// to accept the cutover — a self-clearing condition, not a failure. No
		// timeline event is written for the rejected attempt: the caller
		// classifies this error and retries, so recording every attempt would
		// fill the user-visible timeline with triggers that had no effect.
		return nil, fmt.Errorf("cutover not accepted yet: %w", err)
	}

	if resend && err != nil {
		// The timeline already records the unknown outcome of the send that
		// lost its answer; the outcome of this one is read as unknown as well.
		return nil, fmt.Errorf("send cutover: %w", err)
	}

	// The trigger event is recorded once the backend has accepted the attempt
	// into flight or definitively failed it, so the timeline shows one trigger
	// per effective attempt rather than one per not-ready retry.
	logMessage := "Cutover triggered"
	if caller != "" {
		logMessage += callerApplyLogSuffix(caller)
	}
	c.logApplyEvent(ctx, task.ApplyID, nil, storage.LogLevelInfo, storage.LogEventCutoverTriggered, storage.LogSourceSchemaBot,
		logMessage, "", "")

	if engine.IsOutcomeUnknown(err) {
		// The backend may have taken the cutover, so the timeline must not
		// report it failed; the caller keeps the request pending and resends it.
		c.logApplyEvent(ctx, task.ApplyID, nil, storage.LogLevelWarn, storage.LogEventInfo, storage.LogSourceSchemaBot,
			fmt.Sprintf("Cutover outcome unknown, SchemaBot will send it again: %v", err), "", "")
		return nil, fmt.Errorf("cutover outcome unknown: %w", err)
	}
	if err != nil {
		c.logApplyEvent(ctx, task.ApplyID, nil, storage.LogLevelError, storage.LogEventError, storage.LogSourceSchemaBot,
			fmt.Sprintf("Cutover failed: %v", err), "", "")
		return nil, fmt.Errorf("cutover failed: %w", err)
	}
	if result == nil {
		c.logApplyEvent(ctx, task.ApplyID, nil, storage.LogLevelError, storage.LogEventError, storage.LogSourceSchemaBot,
			"Cutover was not accepted: no response from engine", "", "")
		return &ternv1.CutoverResponse{Accepted: false, ErrorMessage: "not accepted"}, nil
	}
	if !result.Accepted {
		errorMessage := "not accepted"
		if result.Message != "" {
			errorMessage = result.Message
		}
		c.logApplyEvent(ctx, task.ApplyID, nil, storage.LogLevelError, storage.LogEventError, storage.LogSourceSchemaBot,
			fmt.Sprintf("Cutover was not accepted: %s", errorMessage), "", "")
		return &ternv1.CutoverResponse{Accepted: false, ErrorMessage: errorMessage}, nil
	}

	return &ternv1.CutoverResponse{Accepted: true}, nil
}

// queueCutoverRequest records a durable cutover control request and returns
// once it is queued. The instance that owns the schema change observes the
// pending request through shared storage and performs the cutover, the same way
// stop and start are routed to the owner. A cutover RPC can land on any instance
// sharing the route's storage, so it must never act on a local engine that may
// not be running this schema change.
func (c *LocalClient) queueCutoverRequest(ctx context.Context, apply *storage.Apply, caller, commandID string, boundIDs []int64) (*ternv1.CutoverResponse, error) {
	controlStore := c.storage.ControlRequests()
	if controlStore == nil {
		return nil, fmt.Errorf("control request store is not available")
	}
	requestedBy := controlRequestRequester(caller)
	request := &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCutover,
		Status:      storage.ControlRequestPending,
		RequestedBy: requestedBy,
	}
	if len(boundIDs) > 0 {
		metadata, err := storage.CutoverRequestSetMetadata(boundIDs)
		if err != nil {
			return nil, fmt.Errorf("bind cutover request for apply %s to its operations: %w", apply.ApplyIdentifier, err)
		}
		request.Metadata = metadata
	}
	existing, alreadyPending, err := recordCutoverRequest(ctx, controlStore, request, commandID)
	if err != nil {
		return nil, fmt.Errorf("record cutover control request for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if existing != nil && existing.Status != storage.ControlRequestPending {
		return c.settledCutoverCommandResponse(apply, existing, commandID), nil
	}
	if alreadyPending {
		pendingFor, err := existing.CutoverOperationIDs()
		if err != nil {
			return nil, fmt.Errorf("read the operations the pending cutover of apply %s is for: %w", apply.ApplyIdentifier, err)
		}
		// Every drive of one command sends the same operations, so a pending
		// request for exactly these is this command's and the resend is
		// accepted. A pending request for any other operations is another
		// command's, and this one is refused rather than folded into it.
		if !slices.Equal(pendingFor, boundIDs) {
			message := pendingCutoverForOtherOperationsMessage(apply.ApplyIdentifier, pendingFor, boundIDs)
			c.logger.Warn("cutover refused: a cutover for another operation of the apply is still pending",
				append(apply.LogAttrs(), "pending_for_operations", pendingFor, "requested_for_operations", boundIDs)...)
			return &ternv1.CutoverResponse{Accepted: false, ErrorMessage: message, CommandId: commandID}, nil
		}
	}
	switch {
	case alreadyPending && commandID != "":
		// A caller that sends a command id re-sends the command on every
		// drive tick until the apply settles it.
		c.logger.Debug("cutover command re-sent while its request is pending",
			append(apply.LogAttrs(), "command_id", commandID, "requested_by", requestedBy)...)
	case alreadyPending:
		c.logger.Info("cutover request already pending for apply owner",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment,
			"requested_by", requestedBy)
	default:
		c.logger.Info("cutover request queued for apply owner",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment,
			"requested_by", requestedBy)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventCutoverTriggered, storage.LogSourceSchemaBot,
			fmt.Sprintf("Cutover request queued for apply owner%s", callerApplyLogSuffix(requestedBy)), "", "")
	}
	c.wakeOperator(apply)
	return &ternv1.CutoverResponse{Accepted: true, CommandId: commandID}, nil
}

// recordCutoverRequest records a cutover request for the operator command
// commandID. A request that names its command is recorded once per command,
// so a re-send of a command the apply already settled returns the settled
// row; one that names none is recorded as a new command on every send.
func recordCutoverRequest(ctx context.Context, controlStore storage.ControlRequestStore, request *storage.ApplyControlRequest, commandID string) (*storage.ApplyControlRequest, bool, error) {
	if commandID == "" {
		return controlStore.RequestPending(ctx, request)
	}
	metadata, err := storage.WithControlCommandID(request.Metadata, commandID)
	if err != nil {
		return nil, false, err
	}
	request.Metadata = metadata
	return controlStore.RequestPendingCommand(ctx, request)
}

// settledCutoverCommandResponse answers a re-send of a cutover command the
// apply's drives already settled with that outcome. Recording it again would
// retry a cutover that failed, or run a second one, without the operator
// asking.
func (c *LocalClient) settledCutoverCommandResponse(apply *storage.Apply, settled *storage.ApplyControlRequest, commandID string) *ternv1.CutoverResponse {
	if settled.Status == storage.ControlRequestFailed {
		c.logger.Info("cutover command already failed; answering the re-send with its failure",
			append(apply.LogAttrs(), "command_id", commandID, "error_message", settled.ErrorMessage)...)
		return &ternv1.CutoverResponse{Accepted: false, ErrorMessage: settled.ErrorMessage, CommandId: commandID}
	}
	c.logger.Debug("cutover command already completed; answering the re-send as accepted",
		append(apply.LogAttrs(), "command_id", commandID)...)
	return &ternv1.CutoverResponse{Accepted: true, CommandId: commandID}
}

// pendingCutoverForOtherOperationsMessage refuses a cutover while another
// command's cutover of the same apply is still pending.
func pendingCutoverForOtherOperationsMessage(applyID string, pendingFor, requestedFor []int64) string {
	return fmt.Sprintf("a cutover of apply %s for %s is still pending. This cutover for %s was not queued",
		applyID, cutoverOperationsText(pendingFor), cutoverOperationsText(requestedFor))
}

// cutoverOperationsText names the operations a cutover request is bound to.
func cutoverOperationsText(ids []int64) string {
	switch len(ids) {
	case 0:
		return "operation 0"
	case 1:
		return fmt.Sprintf("operation %d", ids[0])
	}
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.FormatInt(id, 10)
	}
	return "operations " + strings.Join(parts, ", ")
}

// processPendingCutoverControlRequest takes the apply's pending cutover
// request on behalf of the drive that owns tasks. A request bound to one
// operation is taken only by that operation's drive (see
// boundCutoverRequestTurn); one bound to a set of operations is taken by each
// of their drives for its own operation (see processPendingCutoverSet); an
// unbound request is taken by whichever drive of the apply sees it parked.
func (c *LocalClient) processPendingCutoverControlRequest(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) error {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationCutover)
	if err != nil {
		return err
	}
	if controlReq == nil {
		return nil
	}
	// Bind the apply's identity once so every consumption log line is
	// filterable by apply_id/repo/pr without hand-listing the attrs per call.
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	boundIDs, err := controlReq.CutoverOperationIDs()
	if err != nil {
		return fmt.Errorf("process pending cutover for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if len(boundIDs) > 1 {
		return c.processPendingCutoverSet(ctx, apply, tasks, controlReq, boundIDs, logger)
	}
	if len(boundIDs) == 1 {
		boundID := boundIDs[0]
		take, err := c.boundCutoverRequestTurn(ctx, apply, tasks, controlReq, boundID, logger)
		if err != nil || !take {
			return err
		}
		return c.takeBoundCutoverRequest(ctx, apply, controlReq, boundID, logger)
	}
	if cutoverRequestResolvedByApplyState(apply.State) {
		logger.Info("completing pending cutover request for resolved apply",
			"requested_by", controlRequestCaller(controlReq),
			"state", apply.State)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventCutoverTriggered, storage.LogSourceSchemaBot,
			fmt.Sprintf("Pending cutover request completed for resolved apply%s", callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		return completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover)
	}
	if cutoverRequestFailedByApplyState(apply.State) {
		message := cutoverNotAppliedMessage(apply.State)
		if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover, message); err != nil {
			return err
		}
		return fmt.Errorf("process pending cutover for apply %s: %s", apply.ApplyIdentifier, message)
	}
	if state.IsState(apply.State, state.Apply.Recovering) {
		logger.Info("pending cutover request is waiting for recovery to complete",
			"requested_by", controlRequestCaller(controlReq),
			"state", apply.State)
		return nil
	}
	if cutoverAlreadyTaken(tasks) {
		logger.Info("completing pending cutover request whose cutover the engine is already running",
			"requested_by", controlRequestCaller(controlReq),
			"state", apply.State)
		return settlePendingControlRequestRevision(ctx, c.storage, logger, apply, controlReq, storage.ControlRequestCompleted, "")
	}
	readyForCutover, err := applyReadyForCutoverRequest(ctx, c.storage, apply)
	if err != nil {
		return fmt.Errorf("check cutover readiness for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if !readyForCutover {
		logger.Info("pending cutover request is waiting for cutover-ready state",
			"requested_by", controlRequestCaller(controlReq),
			"state", apply.State)
		return nil
	}
	if stopReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop); err != nil {
		return fmt.Errorf("check pending stop request before pending cutover for apply %s: %w", apply.ApplyIdentifier, err)
	} else if stopReq != nil {
		message := "schema change has a pending stop request. Cutover is blocked until stop is processed"
		return fmt.Errorf("process pending cutover for apply %s: %s", apply.ApplyIdentifier, message)
	}
	preCutoverState, err := preCutoverStateForRestore(ctx, c.storage, apply)
	if err != nil {
		return fmt.Errorf("process pending cutover for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if err := markApplyCuttingOverForControlRequest(ctx, c.storage, apply, logger); err != nil {
		return err
	}
	// An unbound request is sent for the apply as a whole, so its unknown
	// outcome is stamped under operation 0.
	unknownSince, err := controlReq.CutoverOutcomeUnknownSince(0)
	if err != nil {
		return fmt.Errorf("process pending cutover for apply %s: %w", apply.ApplyIdentifier, err)
	}
	resp, err := c.cutover(ctx, &ternv1.CutoverRequest{
		ApplyId:     apply.ApplyIdentifier,
		Environment: apply.Environment,
	}, controlRequestCaller(controlReq), !unknownSince.IsZero())
	if engine.IsNotReady(err) && unknownSince.IsZero() {
		// The engine's backend has not finished staging the cutover; the
		// rejection clears on its own. Leave the request pending so the next
		// progress tick retries it — terminally failing it would strand a
		// deferred cutover until an operator notices and re-issues the command.
		logger.Info("pending cutover request not accepted yet by engine backend; retrying at the next progress tick",
			append(apply.MutableLogAttrs(), "requested_by", controlRequestCaller(controlReq), "error", err)...)
		return nil
	}
	if cutoverOutcomeStillUnknown(err, unknownSince) {
		// The engine cannot tell whether its backend took the cutover. Failing
		// the request would tell the operator the cutover failed while it may be
		// completing; the request stays pending, the next progress tick sends it
		// again, and progress reports the cutover if it already took. A window
		// bounds the wait for a database that stays unreachable.
		settle, holdErr := holdCutoverRequestWithUnknownOutcome(ctx, c.storage, apply, controlReq, 0, unknownSince, time.Now(), err, logger)
		if holdErr != nil {
			return fmt.Errorf("process pending cutover for apply %s: %w (and %w)", apply.ApplyIdentifier, err, holdErr)
		}
		if !settle {
			return nil
		}
		if settleErr := c.settleCutoverRequestUnconfirmed(ctx, apply, func(reason string) error {
			return failUnacceptedCutoverRequest(ctx, c.storage, apply, preCutoverState, reason, logger)
		}); settleErr != nil {
			return fmt.Errorf("process pending cutover for apply %s: %s: %w", apply.ApplyIdentifier, cutoverOutcomeUnconfirmedMessage, settleErr)
		}
		return fmt.Errorf("process pending cutover for apply %s: %s", apply.ApplyIdentifier, cutoverOutcomeUnconfirmedMessage)
	}
	// Each branch where the engine did not take the cutover restores the
	// pre-cutover state before failing the request, so the apply is not left
	// stored as cutting_over with no cutover behind it.
	if err != nil {
		if failErr := failUnacceptedCutoverRequest(ctx, c.storage, apply, preCutoverState, err.Error(), logger); failErr != nil {
			return fmt.Errorf("process pending cutover for apply %s: %w (and %w)", apply.ApplyIdentifier, err, failErr)
		}
		return fmt.Errorf("process pending cutover for apply %s: %w", apply.ApplyIdentifier, err)
	}
	// cutover answers an engine that yields no result as a refusal, so this
	// branch guards that contract rather than a path the engine can reach.
	if resp == nil {
		errorMessage := "the cutover path returned neither a response nor an error"
		if err := failUnacceptedCutoverRequest(ctx, c.storage, apply, preCutoverState, errorMessage, logger); err != nil {
			return fmt.Errorf("process pending cutover for apply %s: %s: %w", apply.ApplyIdentifier, errorMessage, err)
		}
		return fmt.Errorf("process pending cutover for apply %s: %s", apply.ApplyIdentifier, errorMessage)
	}
	if !resp.Accepted {
		errorMessage := controlRefusalMessage(storage.ControlOperationCutover, resp.ErrorMessage)
		if err := failUnacceptedCutoverRequest(ctx, c.storage, apply, preCutoverState, errorMessage, logger); err != nil {
			return fmt.Errorf("process pending cutover for apply %s: %s: %w", apply.ApplyIdentifier, errorMessage, err)
		}
		return fmt.Errorf("process pending cutover for apply %s: %s", apply.ApplyIdentifier, errorMessage)
	}
	if err := completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover); err != nil {
		return err
	}
	logger.Info("pending cutover request accepted and completed",
		"requested_by", controlRequestCaller(controlReq),
		"state", apply.State)
	return nil
}

// Stop pauses an in-progress schema change.
func (c *LocalClient) Stop(ctx context.Context, req *ternv1.StopRequest) (*ternv1.StopResponse, error) {
	return c.requestStop(ctx, req, req.Caller)
}

// Cancel terminates an in-progress schema change permanently.
func (c *LocalClient) Cancel(ctx context.Context, req *ternv1.CancelRequest) (*ternv1.CancelResponse, error) {
	return c.requestCancel(ctx, req, req.Caller)
}

// requestCancel records a durable, owner-routed cancel control request rather than
// cancelling inline. A Cancel RPC can land on any pod, but only the lease owner
// driving the apply holds the in-process engine state — so the request is queued
// for the owning driver (processPendingCancelControlRequest) to claim and execute
// the engine cancel plus the terminal transitions on the pod that owns the apply.
// This mirrors requestStop's delivery; cancel keeps its own terminate semantics.
func (c *LocalClient) requestCancel(ctx context.Context, req *ternv1.CancelRequest, caller string) (*ternv1.CancelResponse, error) {
	c.logger.Info("Cancel requested", "database", c.config.Database, "type", c.config.Type, "apply_id", req.ApplyId)
	apply, err := c.resolveControlApply(ctx, req.ApplyId, "cancel")
	if err != nil {
		return nil, err
	}
	if apply == nil {
		return nil, fmt.Errorf("no active schema change")
	}

	// A terminal apply (other than stopped, which a driver can still cancel) has
	// no work to cancel; reject synchronously rather than queue a no-op request.
	if state.IsTerminalApplyState(apply.State) && !state.IsState(apply.State, state.Apply.Stopped) {
		c.logger.Warn("cancel rejected: schema change is already terminal",
			"apply_id", apply.ApplyIdentifier, "state", apply.State)
		return nil, fmt.Errorf("schema change %s is already terminal (state: %s)", apply.ApplyIdentifier, apply.State)
	}

	// A revert-phase apply has already cut over, so this is a decision about the
	// schema change rather than a failure to act on it. It answers as a refusal
	// and not an error: a caller on the far side of a plane boundary sees every
	// error as one generic internal status, so it cannot tell this apart from a
	// transient failure and leaves its durable request pending to re-send the
	// same doomed cancel on every later claim.
	if revertPhase, err := c.applyRevertPhaseBlock(ctx, apply); err != nil {
		return nil, err
	} else if revertPhase != "" {
		c.logger.Warn("cancel refused: schema change is in a revert phase and has already cut over",
			"apply_id", apply.ApplyIdentifier, "state", apply.State, "revert_phase", revertPhase)
		return &ternv1.CancelResponse{
			Accepted:     false,
			ErrorMessage: revertPhaseControlRejectionMessage(apply.ApplyIdentifier, revertPhase),
		}, nil
	}

	controlStore := c.storage.ControlRequests()
	if controlStore == nil {
		return nil, fmt.Errorf("control request store is not available")
	}
	requestedBy := controlRequestRequester(caller)
	_, alreadyPending, err := controlStore.RequestPending(ctx, &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationCancel,
		Status:      storage.ControlRequestPending,
		RequestedBy: requestedBy,
	})
	if err != nil {
		return nil, fmt.Errorf("record cancel control request for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if alreadyPending {
		c.logger.Info("cancel request already pending for apply owner",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment,
			"requested_by", requestedBy)
	} else {
		c.logger.Info("cancel request queued for apply owner",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment,
			"requested_by", requestedBy)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventCancelRequested, storage.LogSourceSchemaBot,
			fmt.Sprintf("Cancel request queued for apply owner%s", callerApplyLogSuffix(requestedBy)), "", "")
	}
	c.wakeOperator(apply)
	return &ternv1.CancelResponse{Accepted: true}, nil
}

func (c *LocalClient) requestStop(ctx context.Context, req *ternv1.StopRequest, caller string) (*ternv1.StopResponse, error) {
	c.logger.Info("Stop requested", "database", c.config.Database, "type", c.config.Type, "apply_id", req.ApplyId)
	if c.config.Type == storage.DatabaseTypeVitess {
		c.logger.Warn("stop rejected because this engine supports cancel instead", "database", c.config.Database, "type", c.config.Type, "apply_id", req.ApplyId)
		return nil, fmt.Errorf("stop not supported for this schema change. Use cancel to permanently cancel it")
	}
	apply, err := c.resolveControlApply(ctx, req.ApplyId, "stop")
	if err != nil {
		return nil, err
	}
	if apply == nil {
		return nil, fmt.Errorf("no active schema change")
	}

	// A revert-phase apply has already cut over, so this is a decision about the
	// schema change rather than a failure to act on it, and it answers as a
	// refusal for the same reason the cancel path does.
	if revertPhase, err := c.applyRevertPhaseBlock(ctx, apply); err != nil {
		return nil, err
	} else if revertPhase != "" {
		c.logger.Warn("stop refused: schema change is in a revert phase and has already cut over",
			"apply_id", apply.ApplyIdentifier,
			"state", apply.State,
			"revert_phase", revertPhase)
		return &ternv1.StopResponse{
			Accepted:     false,
			ErrorMessage: revertPhaseControlRejectionMessage(apply.ApplyIdentifier, revertPhase),
		}, nil
	}

	controlStore := c.storage.ControlRequests()
	if controlStore == nil {
		return nil, fmt.Errorf("control request store is not available")
	}
	requestedBy := controlRequestRequester(caller)
	supersedesStart, err := StopSupersedesPendingStart(ctx, c.storage, c.logger, apply, requestedBy)
	if err != nil {
		return nil, err
	}
	stopReq := &storage.ApplyControlRequest{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStop,
		Status:      storage.ControlRequestPending,
		RequestedBy: requestedBy,
	}
	var alreadyPending bool
	if supersedesStart {
		_, alreadyPending, err = controlStore.RequestPendingSuperseding(ctx, stopReq, storage.ControlOperationStart)
	} else {
		_, alreadyPending, err = controlStore.RequestPending(ctx, stopReq)
	}
	if err != nil {
		return nil, fmt.Errorf("record stop control request for apply %s (superseding pending start: %t): %w", apply.ApplyIdentifier, supersedesStart, err)
	}
	if alreadyPending {
		c.logger.Info("stop request already pending for apply owner",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment,
			"requested_by", requestedBy)
	} else {
		c.logger.Info("stop request queued for apply owner",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment,
			"requested_by", requestedBy)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStopRequested, storage.LogSourceSchemaBot,
			fmt.Sprintf("Stop request queued for apply owner%s", callerApplyLogSuffix(requestedBy)), "", "")
	}
	c.wakeOperator(apply)
	return &ternv1.StopResponse{Accepted: true}, nil
}

func (c *LocalClient) stopOwnedApply(ctx context.Context, req *ternv1.StopRequest, caller string) (*ternv1.StopResponse, error) {
	c.logger.Info("Stop requested", "database", c.config.Database, "type", c.config.Type, "apply_id", req.ApplyId)
	if c.config.Type == storage.DatabaseTypeVitess {
		c.logger.Warn("stop rejected because this engine supports cancel instead", "database", c.config.Database, "type", c.config.Type, "apply_id", req.ApplyId)
		return nil, fmt.Errorf("stop not supported for this schema change. Use cancel to permanently cancel it")
	}
	tasks, err := c.storage.Tasks().GetByDatabase(ctx, c.config.Database)
	if err != nil {
		return nil, fmt.Errorf("get tasks failed: %w", err)
	}

	// If an apply_id was specified, resolve it and filter tasks to that apply only.
	var targetApplyID int64
	var targetApply *storage.Apply
	if req.ApplyId != "" {
		apply, err := c.storage.Applies().GetByApplyIdentifier(ctx, req.ApplyId)
		if err != nil {
			return nil, fmt.Errorf("load apply %s before stop: %w", req.ApplyId, err)
		}
		if apply == nil {
			c.logger.Warn("stop rejected because the requested apply does not exist", "apply_id", req.ApplyId, "database", c.config.Database)
			return nil, fmt.Errorf("load apply %s before stop: %w", req.ApplyId, storage.ErrApplyNotFound)
		}
		targetApplyID = apply.ID
		targetApply = apply
	}

	// A task in a revert phase has already cut over: the new schema is live (or
	// being unwound). Stop must not finalize it as cancelled — that would record
	// a deployed change as if nothing happened, or record an in-flight revert as
	// settled. Reject so the operator chooses revert or skip-revert, or waits
	// for the in-flight revert to finish.
	if revertTask := firstRevertPhaseTask(tasks, targetApplyID); revertTask != nil {
		applyIdentifier := c.resolveRevertPhaseApplyIdentifier(ctx, req, targetApply, revertTask)
		c.logger.Warn("stop rejected: schema change is in a revert phase and has already cut over",
			"apply_id", applyIdentifier, "task_id", revertTask.TaskIdentifier, "state", revertTask.State)
		return nil, errors.New(revertPhaseControlRejectionMessage(applyIdentifier, revertTask.State))
	}
	// Skip-revert finalization has no task marker (the tasks are already
	// terminal), so the resolved apply's own state is the only signal.
	if targetApply != nil && applyInRevertPhase(targetApply) {
		c.logger.Warn("stop rejected: schema change is in a revert phase and has already cut over",
			append(targetApply.LogAttrs(), "revert_phase", targetApply.State)...)
		return nil, errors.New(revertPhaseControlRejectionMessage(targetApply.ApplyIdentifier, targetApply.State))
	}

	tasks = c.operationShareOfTasks(ctx, tasks, targetApply, "stop")
	eng := c.getEngine()
	applyCancel := c.currentApplyCancel()

	// Stop the engine first, THEN snapshot progress.
	// eng.Stop() blocks until Spirit's goroutine exits, so by the time it
	// returns the progress data reflects the true final state of each table.
	stop, err := c.stopEngineForTasks(ctx, eng, tasks, targetApplyID)
	if err != nil {
		if engine.IsAlreadyCompleted(err) {
			skippedCount, queued, settleErr := c.settleControlForCompletedEngineChange(ctx, "stop", tasks, targetApplyID, targetApply, caller, err)
			if settleErr != nil {
				return nil, settleErr
			}
			if queued == 0 {
				return &ternv1.StopResponse{
					Accepted:     true,
					SkippedCount: skippedCount,
					ErrorMessage: "Schema change already completed before the stop, so the apply is recorded as completed",
				}, nil
			}
			// The step the engine was running completed; the steps queued
			// behind it never started, so the stop applies to them.
		} else {
			return nil, fmt.Errorf("engine stop failed: %w", err)
		}
	}

	// Cancel the apply goroutine's context so it stops iterating over tasks.
	// Without this, executeApplySequential would continue to the next table
	// after Spirit's runner exits, racing with the resume goroutine.
	c.wakeDriveForControl(ctx, applyCancel, nil, targetApply, "stop")

	// For Vitess/PlanetScale, stopping means cancelling the deploy request —
	// this is permanent (not resumable). Use "cancelled" instead of "stopped".
	terminalState := state.Task.Stopped
	var engineTableProgress StatementIndex[engine.TableProgress]
	var movedCopies []engine.MovedCopy
	if StopTerminatesChange(c.config.Type) {
		terminalState = state.Task.Cancelled
	} else {
		// Snapshot progress AFTER Spirit has fully stopped to preserve row copy
		// progress, and the copies its DROPs moved before the stop.
		engineTableProgress, movedCopies = c.snapshotEngineProgress(ctx, eng, stop.creds)
	}

	// The log and the response count tables, as the PR comment and the CLI
	// do, read before the tasks move: a table can carry several tasks, such as
	// the steps of a staged change or one task per shard.
	stoppedTables, skippedTables := c.controlTableCounts(ctx, tasksOfApply(tasks, targetApplyID), "stop")
	// The window is stored before the tasks read as stopped, so a PR comment
	// or a control plane that sees the stopped apply also sees its deadline to
	// resume.
	recordsWindow := terminalState == state.Task.Stopped
	if recordsWindow {
		c.recordStoppedResumeWindow(ctx, stop)
	}
	stoppedCount, skippedCount, applyID, err := c.markTasksWithState(ctx, tasks, targetApplyID, engineTableProgress, movedCopies, terminalState)
	if err != nil {
		// Fail the stop rather than settling the apply on top of task rows that
		// never moved. An operator re-issuing a stop is a recoverable outcome;
		// an apply recorded as stopped while its tasks still read as active work
		// holds the database with nothing left able to act on it.
		if recordsWindow && stop.task != nil {
			c.clearResumeWindow(ctx, stop.task)
		}
		return nil, fmt.Errorf("stop schema change on database %s: %w", c.config.Database, err)
	}

	if applyID > 0 && stoppedCount > 0 {
		eventMsg := fmt.Sprintf("Stop requested: %s stopped, %d skipped", pluralizeTables(int(stoppedTables)), skippedTables)
		eventType := storage.LogEventStopRequested
		if terminalState == state.Task.Cancelled {
			eventMsg = fmt.Sprintf("Cancel requested: %s cancelled, %d skipped (deploy request cancelled)", pluralizeTables(int(stoppedTables)), skippedTables)
			eventType = storage.LogEventCancelRequested
		}
		switch opLease, operationScoped := operationLeaseOnlyDrive(ctx); {
		case operationScoped:
			c.leaveApplyRowToProjection(targetApply, opLease, terminalState)
		case terminalState == state.Task.Cancelled:
			// For Vitess: set the apply state to cancelled now. The apply
			// goroutine will see a context cancellation error from the engine
			// and call failApplyWithTasks, but we set cancelled first so the
			// apply record reflects the true outcome. failApplyWithTasks skips
			// tasks already in terminal state, so the cancelled tasks are preserved.
			if err := c.markApplyCancelled(ctx, applyID); err != nil {
				return nil, err
			}
		default:
			if err := c.markApplyStopped(ctx, applyID); err != nil {
				return nil, err
			}
		}
		if caller != "" {
			eventMsg += callerApplyLogSuffix(caller)
		}
		c.logApplyEvent(ctx, applyID, nil, storage.LogLevelInfo, eventType, storage.LogSourceSchemaBot,
			eventMsg, "", "")
	}

	if stoppedCount == 0 && skippedCount == 0 {
		// No apply was resolved and the database has no targetable tasks: there
		// is genuinely nothing to stop.
		if targetApply == nil {
			return nil, fmt.Errorf("no active schema change")
		}
		// A resolved apply with no targetable tasks is the task-less shape (a
		// queued apply stopped before its first drive created tasks). The apply
		// row itself is still active work, so settle it directly — erroring here
		// would leave the durable stop request pending and the apply re-claimed
		// on every operator poll forever. A drive holding only its operation's
		// lease settles just that operation; its siblings' tasks are not its own.
		if opLease, operationScoped := operationLeaseOnlyDrive(ctx); operationScoped {
			if err := c.settleTasklessOperationShare(ctx, targetApply, opLease, storage.ControlOperationStop, state.ApplyOperation.Stopped, caller); err != nil {
				return nil, err
			}
			return &ternv1.StopResponse{Accepted: true}, nil
		}
		return c.settleStopForTasklessApply(ctx, targetApply, caller)
	}

	// Edge case: stop was requested but every targeted task is already
	// terminal. Finalize the apply from its task states so the TUI sees an
	// accurate terminal state.
	if stoppedCount == 0 && skippedCount > 0 && applyID > 0 {
		if targetApply != nil && state.IsTerminalApplyState(targetApply.State) && !state.IsState(targetApply.State, state.Apply.Completed) {
			c.logger.Info("all tasks are terminal and apply is already terminal; preserving apply state during stop",
				"apply_id", targetApply.ApplyIdentifier,
				"state", targetApply.State,
				"finished_tables", skippedTables)
			return &ternv1.StopResponse{
				Accepted:     true,
				StoppedCount: 0,
				SkippedCount: skippedTables,
			}, nil
		}
		return c.handleStopAllTasksTerminal(ctx, applyID, skippedTables, caller)
	}

	return &ternv1.StopResponse{
		Accepted:     stoppedCount > 0,
		StoppedCount: stoppedTables,
		SkippedCount: skippedTables,
	}, nil
}

func (c *LocalClient) cancelOwnedApply(ctx context.Context, req *ternv1.CancelRequest, caller string) (*ternv1.CancelResponse, error) {
	c.logger.Info("Cancel requested", "database", c.config.Database, "type", c.config.Type, "apply_id", req.ApplyId)
	tasks, err := c.storage.Tasks().GetByDatabase(ctx, c.config.Database)
	if err != nil {
		return nil, fmt.Errorf("get tasks failed: %w", err)
	}

	var targetApplyID int64
	var targetApply *storage.Apply
	if req.ApplyId != "" {
		apply, err := c.storage.Applies().GetByApplyIdentifier(ctx, req.ApplyId)
		if err != nil {
			return nil, fmt.Errorf("load apply %s before cancel: %w", req.ApplyId, err)
		}
		if apply == nil {
			return nil, fmt.Errorf("load apply %s before cancel: %w", req.ApplyId, storage.ErrApplyNotFound)
		}
		targetApplyID = apply.ID
		targetApply = apply
	}

	if revertTask := firstRevertPhaseTask(tasks, targetApplyID); revertTask != nil {
		applyIdentifier := c.resolveRevertPhaseApplyIdentifier(ctx, &ternv1.StopRequest{ApplyId: req.ApplyId, Environment: req.Environment}, targetApply, revertTask)
		c.logger.Warn("cancel rejected: schema change is in a revert phase and has already cut over",
			append(revertTask.LogAttrs(), "apply_id", applyIdentifier)...)
		return nil, errors.New(revertPhaseControlRejectionMessage(applyIdentifier, revertTask.State))
	}
	// Skip-revert finalization has no task marker (the tasks are already
	// terminal), so the resolved apply's own state is the only signal.
	if targetApply != nil && applyInRevertPhase(targetApply) {
		c.logger.Warn("cancel rejected: schema change is in a revert phase and has already cut over",
			append(targetApply.LogAttrs(), "revert_phase", targetApply.State)...)
		return nil, errors.New(revertPhaseControlRejectionMessage(targetApply.ApplyIdentifier, targetApply.State))
	}

	tasks = c.operationShareOfTasks(ctx, tasks, targetApply, "cancel")
	eng := c.getEngine()
	applyCancel := c.currentApplyCancel()
	if err := c.cancelEngineForTasks(ctx, eng, tasks, targetApplyID); err != nil {
		if engine.IsAlreadyCompleted(err) {
			skippedCount, queued, settleErr := c.settleControlForCompletedEngineChange(ctx, "cancel", tasks, targetApplyID, targetApply, caller, err)
			if settleErr != nil {
				return nil, settleErr
			}
			if queued == 0 {
				return &ternv1.CancelResponse{
					Accepted:     true,
					SkippedCount: skippedCount,
					ErrorMessage: "Schema change already completed before the cancel, so the apply is recorded as completed",
				}, nil
			}
			// The step the engine was running completed; the steps queued
			// behind it never started, so the cancel applies to them.
		} else {
			return nil, fmt.Errorf("engine cancel failed: %w", err)
		}
	}
	// The drive is woken before the tasks are recorded cancelled: its engine
	// run has just been cancelled underneath it, and a drive still running
	// would read that run's end as the task's own outcome and record it. Woken
	// with the operator's cause, it records no verdict and hands back.
	c.wakeDriveForControl(ctx, applyCancel, engine.ErrCancelledByOperator, targetApply, "cancel")

	if targetApply != nil {
		if err := c.releaseCancelledArtifacts(ctx, eng, targetApply, c.tasksAfterCancel(ctx, targetApply, tasks)); err != nil {
			c.logSkippedArtifactRelease(ctx, targetApply, cancelledRelease, err)
		}
		// The cancel is consumed at a drive checkpoint, where no engine call
		// holds work the drive set up, so no drive's own cleanup reclaims work
		// recorded in stored state. The stored state is handed to the engine
		// here, whether or not a drive handle was installed: a drive ended with
		// the operator's cause whose engine already reclaimed the same work
		// leaves this reclaim finding it gone, which is harmless; work neither
		// reclaims is not. A failed reclaim never holds the cancel back; what was
		// left behind is on the apply log.
		if err := c.reclaimCancelledResumeState(ctx, eng, targetApply, tasks); err != nil {
			c.logger.Warn("cancelled schema change's stored engine state could not be fully reclaimed; the apply log names what was left in place",
				append(targetApply.LogAttrs(), "error", err)...)
		}
	} else {
		c.logger.Warn("cancel resolved no apply, so any artifacts its schema change left stay on the target",
			"database", c.config.Database, "type", c.config.Type)
	}

	cancelledTables, skippedTables := c.controlTableCounts(ctx, tasksOfApply(tasks, targetApplyID), "cancel")
	cancelledCount, skippedCount, applyID, err := c.markTasksWithState(ctx, tasks, targetApplyID, StatementIndex[engine.TableProgress]{}, nil, state.Task.Cancelled)
	if err != nil {
		// Same reasoning as the stop: an apply recorded as cancelled over task
		// rows that never moved detaches the apply from its own tasks.
		return nil, fmt.Errorf("cancel schema change on database %s: %w", c.config.Database, err)
	}
	if applyID > 0 && cancelledCount > 0 {
		opLease, operationScoped := operationLeaseOnlyDrive(ctx)
		if operationScoped {
			c.leaveApplyRowToProjection(targetApply, opLease, state.Task.Cancelled)
		} else if err := c.markApplyCancelled(ctx, applyID); err != nil {
			return nil, err
		}
		eventMsg := fmt.Sprintf("Cancel requested: %s cancelled, %d skipped", pluralizeTables(int(cancelledTables)), skippedTables)
		if caller != "" {
			eventMsg += callerApplyLogSuffix(caller)
		}
		c.logApplyEvent(ctx, applyID, nil, storage.LogLevelInfo, storage.LogEventCancelRequested, storage.LogSourceSchemaBot,
			eventMsg, "", "")
		if !operationScoped {
			c.notifyTerminalAfterCancel(ctx, applyID, targetApply)
		}
	}
	if cancelledCount == 0 && skippedCount == 0 {
		// No apply was resolved and the database has no targetable tasks: there
		// is genuinely nothing to cancel.
		if targetApply == nil {
			return nil, fmt.Errorf("no active schema change")
		}
		// A resolved apply with no targetable tasks is the task-less shape (a
		// queued apply cancelled before its first drive created tasks, or a
		// VSchema-only apply that never has any). The apply row itself is still
		// active work, so settle it directly — erroring here would leave the
		// durable cancel request pending and the apply re-claimed on every
		// operator poll forever. A drive holding only its operation's lease
		// settles just that operation; its siblings' tasks are not its own.
		if opLease, operationScoped := operationLeaseOnlyDrive(ctx); operationScoped {
			if err := c.settleTasklessOperationShare(ctx, targetApply, opLease, storage.ControlOperationCancel, state.ApplyOperation.Cancelled, caller); err != nil {
				return nil, err
			}
			return &ternv1.CancelResponse{Accepted: true}, nil
		}
		return c.settleCancelForTasklessApply(ctx, targetApply, caller)
	}
	if cancelledCount == 0 && skippedCount > 0 && applyID > 0 {
		return c.settleCancelAllTasksTerminal(ctx, applyID, skippedTables, caller)
	}
	return &ternv1.CancelResponse{
		Accepted:       true,
		CancelledCount: cancelledTables,
		SkippedCount:   skippedTables,
	}, nil
}

// resolveTasklessApplyForSettle reloads a control-targeted apply and confirms
// it truly owns no tasks, so a stop or cancel that found no task work can
// settle the apply row directly. A queued apply claimed before its first drive
// (and a VSchema-only apply, which never has tasks) is exactly this shape: the
// apply is active work with nothing for the engine or task paths to act on.
// Returns the freshly loaded apply. Fails closed — settling would abandon live
// work — when the apply cannot be reloaded or when it does own tasks that this
// client's database-scoped task read could not see.
func (c *LocalClient) resolveTasklessApplyForSettle(ctx context.Context, targetApply *storage.Apply, operation string) (*storage.Apply, error) {
	tasks, err := c.storage.Tasks().GetByApplyID(ctx, targetApply.ID)
	if err != nil {
		return nil, fmt.Errorf("load tasks for apply %s before task-less %s settle: %w", targetApply.ApplyIdentifier, operation, err)
	}
	if len(tasks) > 0 {
		c.logger.Warn(operation+" found no targetable tasks in this client's database scope, but the apply owns tasks; failing closed rather than settling over unseen task work",
			append(targetApply.LogAttrs(), "task_count", len(tasks), "client_database", c.config.Database)...)
		return nil, fmt.Errorf("%s cannot settle apply %s: its %d tasks are outside this client's database scope (%s)",
			operation, targetApply.ApplyIdentifier, len(tasks), c.config.Database)
	}
	apply, err := c.storage.Applies().Get(ctx, targetApply.ID)
	if err != nil {
		return nil, fmt.Errorf("reload apply %s before task-less %s settle: %w", targetApply.ApplyIdentifier, operation, err)
	}
	if apply == nil {
		return nil, fmt.Errorf("reload apply %s before task-less %s settle: %w", targetApply.ApplyIdentifier, operation, storage.ErrApplyNotFound)
	}
	return apply, nil
}

// settleCancelForTasklessApply terminalizes a cancel whose resolved apply owns
// no tasks. There is no task or engine work to cancel, but the apply row itself
// is still active work: it settles to cancelled through the existing
// markApplyCancelled path so the durable cancel request completes, the terminal
// observer is notified, and the operator never re-claims the apply — mirroring
// what the tasked cancel path does after markTasksWithState. Terminal states
// are never rewritten: an already-cancelled apply is accepted idempotently, and
// a completed/failed/reverted apply keeps its outcome (only a stopped apply,
// which cancel may still terminate, is moved to cancelled). The apply's
// dual-written apply_operations rows settle to cancelled alongside it, so
// operation-level claiming never sees a live operation under a cancelled apply.
func (c *LocalClient) settleCancelForTasklessApply(ctx context.Context, targetApply *storage.Apply, caller string) (*ternv1.CancelResponse, error) {
	apply, err := c.resolveTasklessApplyForSettle(ctx, targetApply, "cancel")
	if err != nil {
		return nil, err
	}
	if state.IsTerminalApplyState(apply.State) && !state.IsState(apply.State, state.Apply.Stopped) {
		c.logger.Info("cancel found task-less apply already terminal; accepting without a state change",
			append(apply.LogAttrs(), "requested_by", caller)...)
		return cancelAlreadySettledResponse(apply.State, 0), nil
	}
	previousState := apply.State
	if err := c.markApplyCancelled(ctx, apply.ID); err != nil {
		if errors.Is(err, storage.ErrApplyOutcomeSettled) {
			return c.acceptCancelOverSettledApply(ctx, apply, 0, caller, err)
		}
		if !errors.Is(err, storage.ErrApplyLeaseLost) {
			return nil, err
		}
		return c.deferTasklessCancelToProjection(ctx, apply, caller, err)
	}
	eventMsg := "Cancel requested: task-less apply cancelled before any task work started"
	if caller != "" {
		eventMsg += callerApplyLogSuffix(caller)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventCancelRequested, storage.LogSourceSchemaBot,
		eventMsg, previousState, state.Apply.Cancelled)
	now := time.Now()
	apply.State = state.Apply.Cancelled
	apply.CompletedAt = &now
	apply.UpdatedAt = now
	c.logger.Info("cancel settled task-less apply as cancelled",
		append(apply.LogAttrs(), "previous_state", previousState, "requested_by", caller)...)
	// The cancel is committed and authoritative, so it is still reported as
	// accepted. A row left behind belongs to a resolved apply, which no claim arm
	// reaches: it stays pending until an operator settles it, and nothing else
	// will.
	if err := c.settleOperationRowsForTasklessApply(ctx, apply, state.ApplyOperation.Cancelled); err != nil {
		c.logger.Error("cancel settled the apply but left operation rows unsettled; they stay pending under a cancelled apply until an operator settles them",
			append(apply.LogAttrs(), "target_operation_state", state.ApplyOperation.Cancelled, "error", err)...)
	}
	c.notifyTerminalObserver(ctx, apply, nil)
	return &ternv1.CancelResponse{Accepted: true}, nil
}

// settleTasklessOperationShare settles a stop or cancel consumed by a drive
// that holds only its operation's lease when that operation owns no tasks,
// such as a VSchema-only operation beside shard operations that do. The
// drive's operation row is the only work it can settle: each sibling's tasks
// belong to the sibling's drive, which consumes the still-pending request at
// its next checkpoint, and the apply row belongs to the apply-state
// projection, which settles it and completes the request once every operation
// has settled. Fails closed when the operation does own tasks that this
// client's database-scoped read could not see.
func (c *LocalClient) settleTasklessOperationShare(ctx context.Context, apply *storage.Apply, opLease storage.OperationLease, operation storage.ControlOperation, operationState, caller string) error {
	tasks, err := c.storage.Tasks().GetByApplyOperationID(ctx, opLease.OperationID)
	if err != nil {
		return fmt.Errorf("load tasks of apply_operation %d before task-less %s settle of apply %s: %w",
			opLease.OperationID, operation, apply.ApplyIdentifier, err)
	}
	if len(tasks) > 0 {
		c.logger.Warn(string(operation)+" found no targetable tasks for its operation in this client's database scope, but the operation owns tasks; failing closed rather than settling over unseen task work",
			append(apply.LogAttrs(), "apply_operation_id", opLease.OperationID, "task_count", len(tasks), "client_database", c.config.Database)...)
		return fmt.Errorf("%s cannot settle apply_operation %d of apply %s: its %d tasks are outside this client's database scope (%s)",
			operation, opLease.OperationID, apply.ApplyIdentifier, len(tasks), c.config.Database)
	}
	if err := c.settleLeasedOperationRow(ctx, apply, opLease, operationState); err != nil {
		return err
	}
	eventType := storage.LogEventStopRequested
	eventMsg := "Stop requested: task-less operation settled as stopped. The apply record follows via the operator's state projection"
	if operation == storage.ControlOperationCancel {
		eventType = storage.LogEventCancelRequested
		eventMsg = "Cancel requested: task-less operation settled as cancelled. The apply record follows via the operator's state projection"
	}
	if caller != "" {
		eventMsg += callerApplyLogSuffix(caller)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, eventType, storage.LogSourceSchemaBot, eventMsg, "", "")
	return nil
}

// deferTasklessCancelToProjection settles a task-less cancel whose apply-row
// write was refused because the apply lease was lost. Only the operation row is
// heartbeated through a drive, so a drive can outlive its parent apply lease
// while the operation lease stays live: the cancel is still honored by settling
// the drive's own leased operation row to cancelled and leaving the apply row
// to the operator's state projection, which derives cancelled from the terminal
// rows, completes the pending cancel request, and publishes the terminal
// summary. The terminal observer is not notified here — the apply is not yet
// terminal, and the projection owns the once-only summary.
func (c *LocalClient) deferTasklessCancelToProjection(ctx context.Context, apply *storage.Apply, caller string, applyWriteErr error) (*ternv1.CancelResponse, error) {
	if err := c.settleLeasedOperationRowForTasklessApply(ctx, apply, state.ApplyOperation.Cancelled, applyWriteErr); err != nil {
		return nil, err
	}
	eventMsg := "Cancel requested: task-less apply's operation row settled as cancelled. The apply record follows via the operator's state projection"
	if caller != "" {
		eventMsg += callerApplyLogSuffix(caller)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventCancelRequested, storage.LogSourceSchemaBot,
		eventMsg, "", "")
	c.logger.Warn("cancel settled the task-less apply's leased operation row but the apply lease was lost; the apply-state projection will settle the apply as cancelled and complete the pending cancel request",
		append(apply.LogAttrs(), "requested_by", caller, "error", applyWriteErr)...)
	metrics.RecordTasklessSettleDeferred(ctx, string(storage.ControlOperationCancel), apply.Database, apply.Deployment, apply.Environment)
	return &ternv1.CancelResponse{Accepted: true}, nil
}

// deferTasklessStopToProjection is the stop counterpart of
// deferTasklessCancelToProjection: the apply-row write was refused because the
// apply lease was lost, so the stop is honored by settling the drive's own
// leased operation row to stopped. A stopped row counts as settled for the
// operator's state projection, which derives the apply's stopped state from it,
// keeps completed_at nil (stopped is resumable), and completes the pending stop
// request; any pending sibling rows are swept by stop reconciliation.
func (c *LocalClient) deferTasklessStopToProjection(ctx context.Context, apply *storage.Apply, caller string, applyWriteErr error) (*ternv1.StopResponse, error) {
	if err := c.settleLeasedOperationRowForTasklessApply(ctx, apply, state.ApplyOperation.Stopped, applyWriteErr); err != nil {
		return nil, err
	}
	eventMsg := "Stop requested: task-less apply's operation row settled as stopped. The apply record follows via the operator's state projection"
	if caller != "" {
		eventMsg += callerApplyLogSuffix(caller)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStopRequested, storage.LogSourceSchemaBot,
		eventMsg, "", "")
	c.logger.Warn("stop settled the task-less apply's leased operation row but the apply lease was lost; the apply-state projection will settle the apply as stopped and complete the pending stop request",
		append(apply.LogAttrs(), "requested_by", caller, "error", applyWriteErr)...)
	metrics.RecordTasklessSettleDeferred(ctx, string(storage.ControlOperationStop), apply.Database, apply.Deployment, apply.Environment)
	return &ternv1.StopResponse{Accepted: true}, nil
}

// settleLeasedOperationRowForTasklessApply moves the drive's own leased
// operation row to the task-less settle's target state after the apply-row
// write lost the apply lease. The operation lease is the drive's surviving
// write capability, and it authorizes exactly one row — the leased one — so
// sibling rows are intentionally left alone: pending siblings are settled by
// their own drives (cancel) or by stop reconciliation (stop). Fails closed when
// no operation lease is held, when the leased row cannot be loaded, or when it
// belongs to a different apply, so a lost claim never settles someone else's
// work. An already-terminal row is left unchanged under the same discipline as
// settleOperationRowsForTasklessApply.
func (c *LocalClient) settleLeasedOperationRowForTasklessApply(ctx context.Context, apply *storage.Apply, operationState string, applyWriteErr error) error {
	opLease, ok := storage.OperationLeaseFromContext(ctx)
	if !ok {
		return fmt.Errorf("task-less settle of apply %s to %s: apply lease was lost and no operation lease is held: %w",
			apply.ApplyIdentifier, operationState, applyWriteErr)
	}
	return c.settleLeasedOperationRow(ctx, apply, opLease, operationState)
}

// settleLeasedOperationRow moves the operation row opLease covers to
// operationState for a task-less settle, leaving the apply row to the
// apply-state projection. Fails closed when the row cannot be loaded or belongs
// to a different apply, and leaves an already-terminal row unchanged.
func (c *LocalClient) settleLeasedOperationRow(ctx context.Context, apply *storage.Apply, opLease storage.OperationLease, operationState string) error {
	op, err := c.storage.ApplyOperations().Get(ctx, opLease.OperationID)
	if err != nil {
		return fmt.Errorf("load leased apply_operation %d for task-less settle of apply %s to %s: %w",
			opLease.OperationID, apply.ApplyIdentifier, operationState, err)
	}
	if op == nil {
		return fmt.Errorf("load leased apply_operation %d for task-less settle of apply %s to %s: %w",
			opLease.OperationID, apply.ApplyIdentifier, operationState, storage.ErrApplyOperationNotFound)
	}
	if op.ApplyID != apply.ID {
		return fmt.Errorf("leased apply_operation %d belongs to a different apply than %s, so SchemaBot will not settle it task-less to %s",
			op.ID, apply.ApplyIdentifier, operationState)
	}
	if !operationRowSettlesWithTasklessApply(op.State, operationState) {
		c.logger.Info("task-less settle leaving terminal leased operation row unchanged",
			append(apply.LogAttrs(),
				"apply_operation_id", op.ID,
				"operation_deployment", op.Deployment,
				"operation_state", op.State,
				"target_operation_state", operationState)...)
		return nil
	}
	var writeErr error
	if state.IsState(operationState, state.ApplyOperation.Stopped) {
		// stopped is resumable: mirror the state but keep completed_at nil,
		// matching the apply-level convention.
		writeErr = c.storage.ApplyOperations().UpdateState(ctx, op.ID, operationState)
	} else {
		writeErr = c.storage.ApplyOperations().MarkTerminal(ctx, op.ID, operationState)
	}
	if writeErr != nil {
		return fmt.Errorf("move leased apply_operation %d (%s) from %s to %s for task-less settle of apply %s: %w",
			op.ID, op.Deployment, op.State, operationState, apply.ApplyIdentifier, writeErr)
	}
	c.logger.Info("task-less settle moved the leased operation row; the apply-state projection settles the apply row",
		append(apply.LogAttrs(),
			"apply_operation_id", op.ID,
			"operation_deployment", op.Deployment,
			"previous_operation_state", op.State,
			"operation_state", operationState)...)
	return nil
}

// settleOperationRowsForTasklessApply moves the settled apply's dual-written
// apply_operations rows to the apply's settled state so the operation rows
// agree with the apply row the task-less settle just wrote. The settle runs
// inside a claimed drive, so the lease in ctx guards each write and a lost
// claim fails closed in storage.
//
// Every row is attempted before returning, so one failing write does not strand
// the rest, and the failures are returned joined. The caller decides what an
// unsettled row means: the apply-level settle already committed and is
// authoritative, but what happens to the row afterwards depends on which state
// the apply settled to, so the caller — not this function — owns that story.
func (c *LocalClient) settleOperationRowsForTasklessApply(ctx context.Context, apply *storage.Apply, operationState string) error {
	ops, err := c.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("load operation rows for task-less settle of apply %s to %s: %w", apply.ApplyIdentifier, operationState, err)
	}
	var settleErrs []error
	for _, op := range ops {
		if !operationRowSettlesWithTasklessApply(op.State, operationState) {
			c.logger.Info("task-less settle leaving terminal operation row unchanged",
				append(apply.LogAttrs(),
					"apply_operation_id", op.ID,
					"operation_deployment", op.Deployment,
					"operation_state", op.State,
					"target_operation_state", operationState)...)
			continue
		}
		var writeErr error
		if state.IsState(operationState, state.ApplyOperation.Stopped) {
			// stopped is resumable: mirror the state but keep completed_at nil,
			// matching the apply-level convention.
			writeErr = c.storage.ApplyOperations().UpdateState(ctx, op.ID, operationState)
		} else {
			writeErr = c.storage.ApplyOperations().MarkTerminal(ctx, op.ID, operationState)
		}
		if writeErr != nil {
			settleErrs = append(settleErrs, fmt.Errorf("move apply_operation %d (%s) from %s to %s: %w",
				op.ID, op.Deployment, op.State, operationState, writeErr))
			continue
		}
		c.logger.Info("task-less settle moved operation row to the apply's settled state",
			append(apply.LogAttrs(),
				"apply_operation_id", op.ID,
				"operation_deployment", op.Deployment,
				"previous_operation_state", op.State,
				"operation_state", operationState)...)
	}
	return errors.Join(settleErrs...)
}

// operationRowSettlesWithTasklessApply reports whether a task-less settle may
// move an operation row from its current state to the apply's settled state.
// It mirrors the apply-level settle's terminal discipline: a terminal row keeps
// its outcome, except that a cancel settle still terminalizes a stopped row —
// stopped is the one terminal state cancel may move, exactly as the apply-level
// cancel settle moves a stopped apply to cancelled.
func operationRowSettlesWithTasklessApply(currentState, settledState string) bool {
	if !state.IsApplyOperationTerminal(currentState) {
		return true
	}
	return state.IsState(settledState, state.ApplyOperation.Cancelled) &&
		state.IsState(currentState, state.ApplyOperation.Stopped)
}

// settleStopForTasklessApply terminalizes a stop whose resolved apply owns no
// tasks. There is no task or engine work to stop, but the apply row itself is
// still active work: it settles to stopped through the existing
// markApplyStopped path so the durable stop request completes, the terminal
// observer is notified, and the operator never re-claims the apply — mirroring
// what the tasked stop path does after markTasksWithState. The apply settles to
// stopped (not cancelled): stop is the resumable operator verb, and a stopped
// task-less apply stays eligible for a later cancel. Terminal states are never
// rewritten: an already-terminal apply (stopped included) is accepted without a
// state change so the pending stop request resolves. The apply's dual-written
// apply_operations rows settle to stopped alongside it, keeping the resumable
// operation rows consistent with the stopped apply.
func (c *LocalClient) settleStopForTasklessApply(ctx context.Context, targetApply *storage.Apply, caller string) (*ternv1.StopResponse, error) {
	apply, err := c.resolveTasklessApplyForSettle(ctx, targetApply, "stop")
	if err != nil {
		return nil, err
	}
	if state.IsTerminalApplyState(apply.State) {
		c.logger.Info("stop found task-less apply already terminal; accepting without a state change",
			append(apply.LogAttrs(), "requested_by", caller)...)
		return &ternv1.StopResponse{
			Accepted:     true,
			ErrorMessage: fmt.Sprintf("Schema change already %s", apply.State),
		}, nil
	}
	previousState := apply.State
	if err := c.markApplyStopped(ctx, apply.ID); err != nil {
		if !errors.Is(err, storage.ErrApplyLeaseLost) {
			return nil, err
		}
		return c.deferTasklessStopToProjection(ctx, apply, caller, err)
	}
	eventMsg := "Stop requested: task-less apply stopped before any task work started"
	if caller != "" {
		eventMsg += callerApplyLogSuffix(caller)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStopRequested, storage.LogSourceSchemaBot,
		eventMsg, previousState, state.Apply.Stopped)
	apply.State = state.Apply.Stopped
	apply.CompletedAt = nil
	apply.UpdatedAt = time.Now()
	c.logger.Info("stop settled task-less apply as stopped",
		append(apply.LogAttrs(), "previous_state", previousState, "requested_by", caller)...)
	// The stop is committed and authoritative, so it is still reported as
	// accepted. A row left behind still resolves on its own: a stopped apply is
	// resumable, so its pending rows stay claimable and the next claim mirrors
	// the parent's stopped state onto them.
	if err := c.settleOperationRowsForTasklessApply(ctx, apply, state.ApplyOperation.Stopped); err != nil {
		c.logger.Error("stop settled the apply but left operation rows unsettled; the next operation claim mirrors the stopped parent onto them",
			append(apply.LogAttrs(), "target_operation_state", state.ApplyOperation.Stopped, "error", err)...)
	}
	c.notifyTerminalObserver(ctx, apply, nil)
	return &ternv1.StopResponse{Accepted: true}, nil
}

// stopStandsDownUnlessStartPending stands the drive down on a completed stop
// unless a start request is also pending, in which case it reports false so the
// caller resumes the apply from the queued start in the same claim. Without
// this, a stop and a start that race into the same claim would consume only the
// stop, leaving the apply stopped with a pending start that the claim
// lease-freshness gate cannot re-claim until the lease goes stale. It is why
// the drive's answer is about standing down rather than about the stop taking
// effect: here the stop did take effect and the drive still keeps going.
func (c *LocalClient) stopStandsDownUnlessStartPending(ctx context.Context, logger *slog.Logger, apply *storage.Apply) (standDown bool, err error) {
	pendingStart, err := pendingStartControlRequest(ctx, c.storage, apply)
	if err != nil {
		return false, fmt.Errorf("check pending start request after stop for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if pendingStart != nil {
		logger.Info("pending stop completed but a start is queued; continuing to resume in the same claim",
			"state", apply.State)
		return false, nil
	}
	return true, nil
}

// failPendingRequestForUnsupportedOperation resolves a pending control request
// terminally when the engine declined the operation as unsupported for its
// database type. The decline is deterministic — no retry can ever succeed —
// so leaving the request pending would re-run the same rejection on every
// drive claim while the schema change keeps executing unwatched. The request
// is failed with the engine's reason, and the apply is left untouched: the
// running change settles itself through its own apply path. Returns
// declined=false when the error is not an unsupported-operation decline, so
// the caller applies its normal error handling. When declined=true the
// operation did not take effect: a stop or cancel caller must keep its drive
// going, or the drive loop would mark the still-running apply stopped.
//
// The decline answers controlReq, the command the engine was sent, and no
// other: see failEngineAnsweredControlRequest.
func (c *LocalClient) failPendingRequestForUnsupportedOperation(ctx context.Context, logger *slog.Logger, apply *storage.Apply, operation storage.ControlOperation, eventType string, controlReq *storage.ApplyControlRequest, opErr error) (bool, error) {
	unsupported, ok := engine.AsUnsupportedOperation(opErr)
	if !ok {
		return false, nil
	}
	answered, err := c.failEngineAnsweredControlRequest(ctx, logger, apply, operation, eventType, controlReq, unsupported.Error(), opErr,
		"rejecting pending control request: the engine does not support the operation. The schema change continues and settles on its own")
	if err != nil {
		return true, err
	}
	if !answered {
		return true, nil
	}
	engineName := "unknown"
	if eng := c.getEngine(); eng != nil {
		engineName = eng.Name()
	}
	metrics.RecordControlRequestUnsupportedDecline(ctx, string(operation), engineName, apply.Database, apply.Deployment, apply.Environment)
	return true, nil
}

// failPendingRequestForSettledOutcome resolves a pending control request
// terminally when the engine refused it because the schema change had already
// settled on an outcome of its own, such as failed, that the operation must not
// replace. The outcome will not change back, so leaving the request pending
// would re-run the same refusal on every drive claim. The request is failed
// with the engine's reason, and the apply is left for the drive to settle: its
// next progress poll records the outcome the engine reports. Returns
// settled=false when the error is not a settled-outcome refusal, so the caller
// applies its normal error handling. When settled=true the operation did not
// take effect, so a stop or cancel caller must keep its drive going, or the
// drive loop would record the operator's command over the engine's outcome. A
// revert-window control the engine answered without accepting reaches here as
// the same typed refusal, and resolves the same way.
//
// The refusal answers controlReq, the command the engine was sent, and no
// other: see failEngineAnsweredControlRequest.
func (c *LocalClient) failPendingRequestForSettledOutcome(ctx context.Context, logger *slog.Logger, apply *storage.Apply, operation storage.ControlOperation, eventType string, controlReq *storage.ApplyControlRequest, opErr error) (bool, error) {
	refusal, ok := engine.AsSettledOutcome(opErr)
	if !ok {
		return false, nil
	}
	_, err := c.failEngineAnsweredControlRequest(ctx, logger, apply, operation, eventType, controlReq, refusal.Error(), opErr,
		"rejecting pending control request: the engine refused it for this schema change. The drive keeps going and records the outcome the engine reports")
	return true, err
}

// failEngineAnsweredControlRequest fails controlReq with the reason the engine
// gave for refusing it, and records the rejection on the apply's timeline.
//
// The engine's answer belongs to the one command it was sent. The API settles
// a request on its own immediate attempt, and the row is re-armed in place for
// the operator's next command of the same operation, so by the time the engine
// answers, the row can carry a newer command the engine never saw. The request
// is therefore failed only while its row still carries the command this drive
// sent, and the rejection is logged and put on the timeline only when it was:
// a newer command stays pending for the next drive tick to send, with no
// rejection recorded against it. answered reports whether controlReq was the
// command failed here.
func (c *LocalClient) failEngineAnsweredControlRequest(ctx context.Context, logger *slog.Logger, apply *storage.Apply, operation storage.ControlOperation, eventType string, controlReq *storage.ApplyControlRequest, message string, opErr error, rejection string) (answered bool, err error) {
	answered, err = settleControlRequestRevisionIfCurrent(ctx, c.storage, logger, apply, controlReq, storage.ControlRequestFailed, message)
	if err != nil {
		return false, fmt.Errorf("process pending %s for apply %s: %w, and failing the pending %s request also failed: %w", operation, apply.ApplyIdentifier, opErr, operation, err)
	}
	if !answered {
		// settleControlRequestRevisionIfCurrent logged that the row had already
		// been settled or re-armed.
		return false, nil
	}
	caller := controlRequestCaller(controlReq)
	logger.Warn(rejection,
		"operation", string(operation),
		"requested_by", caller,
		"state", apply.State,
		"error", opErr)
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, eventType, storage.LogSourceSchemaBot,
		fmt.Sprintf("Pending %s request rejected: %s%s", operation, message, callerApplyLogSuffix(caller)), "", "")
	return true, nil
}

// failRefusedControlRequest resolves a pending control request that the stop or
// cancel path answered with an explicit refusal. The refusal is a decision, not
// a delivery failure: the request is already recorded durably, so a later claim
// can only re-send it and collect the same refusal while the schema change keeps
// running unwatched. Failing it with the stated reason ends that loop and leaves
// the operator a request whose answer they can read.
//
// The refusal means the operation did not take effect, so callers keep their
// drive going: standing down would otherwise record an operator stop or cancel
// over a change that is still running.
func (c *LocalClient) failRefusedControlRequest(ctx context.Context, logger *slog.Logger, apply *storage.Apply, operation storage.ControlOperation, eventType string, controlReq *storage.ApplyControlRequest, errorMessage string) error {
	message := controlRefusalMessage(operation, errorMessage)
	caller := controlRequestCaller(controlReq)
	logger.Warn("rejecting pending control request: the operation was refused; the schema change continues and settles on its own",
		"operation", string(operation),
		"requested_by", caller,
		"state", apply.State,
		"error_message", message)
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, eventType, storage.LogSourceSchemaBot,
		fmt.Sprintf("Pending %s request rejected: %s%s", operation, message, callerApplyLogSuffix(caller)), "", "")
	if err := failPendingControlRequests(ctx, c.storage, apply, operation, message); err != nil {
		return fmt.Errorf("process pending %s for apply %s: refused with %q, and failing the pending %s request failed: %w", operation, apply.ApplyIdentifier, message, operation, err)
	}
	return nil
}

// processPendingStopControlRequest consumes a durable stop request against this
// apply. Its return answers one question, and it is a question about the drive
// rather than about the request: whether this drive must stand down and let the
// apply settle. Whether the request was resolved is a separate fact the return
// does not carry, and the two come apart in both directions — a refusal
// resolves the request and keeps the drive going, an accepted stop can stand
// the drive down while leaving the request pending on purpose. Nor does the
// return mean the stop took effect: a completed stop with a start already
// queued keeps the drive going so the same claim resumes from it. So a new
// branch owes the drive an answer about its own disposition, not about its
// bookkeeping.
func (c *LocalClient) processPendingStopControlRequest(ctx context.Context, apply *storage.Apply) (standDown bool, err error) {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop)
	if err != nil {
		return false, err
	}
	if controlReq == nil {
		return false, nil
	}
	// Bind the apply's identity once so every consumption log line is
	// filterable by apply_id/repo/pr without hand-listing the attrs per call.
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	if completed, err := completePendingStopIfStoredApplyResolved(ctx, c.storage, logger, apply); err != nil {
		return false, err
	} else if completed {
		logger.Info("completing pending stop request for resolved apply",
			"requested_by", controlRequestCaller(controlReq),
			"state", apply.State)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStopRequested, storage.LogSourceSchemaBot,
			fmt.Sprintf("Pending stop request completed for resolved apply%s", callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		return c.stopStandsDownUnlessStartPending(ctx, logger, apply)
	}
	if state.IsTerminalApplyState(apply.State) {
		logger.Info("completing pending stop request for terminal apply",
			"requested_by", controlRequestCaller(controlReq),
			"state", apply.State)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStopRequested, storage.LogSourceSchemaBot,
			fmt.Sprintf("Pending stop request completed for terminal apply%s", callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		if err := completePendingStopControlRequest(ctx, c.storage, logger, apply); err != nil {
			return false, err
		}
		return c.stopStandsDownUnlessStartPending(ctx, logger, apply)
	}

	// A revert-phase apply has already cut over. Stop is a permanent rejection,
	// not a retryable error: failing the durable request resolves it terminally
	// so the operator-owned retry loop stops re-running stop. The operator must
	// revert (undo) or skip-revert (finalize), or wait out an in-flight revert.
	if revertPhase, err := c.applyRevertPhaseBlock(ctx, apply); err != nil {
		return false, err
	} else if revertPhase != "" {
		message := revertPhaseControlRejectionMessage(apply.ApplyIdentifier, revertPhase)
		logger.Warn("rejecting pending stop request: schema change is in a revert phase and has already cut over",
			"requested_by", controlRequestCaller(controlReq),
			"state", apply.State,
			"revert_phase", revertPhase)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventStopRequested, storage.LogSourceSchemaBot,
			fmt.Sprintf("Pending stop request rejected: %s%s", message, callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStop, message); err != nil {
			// Whether or not the request resolved, the refusal already decided
			// that nothing was stopped, so the drive is owed the same answer.
			return false, fmt.Errorf("process pending stop for apply %s: refused with %q, and failing the pending stop request failed: %w", apply.ApplyIdentifier, message, err)
		}
		// The request is resolved, but no stop took effect: the change is applied
		// and its revert phase is still running against the database. Standing the
		// drive down here would settle the apply stopped, contradicting what the
		// engine is still doing underneath.
		return false, nil
	}

	stopCtx := context.WithoutCancel(ctx)
	resp, err := sendUntilSettled(ctx, c, logger, apply, "stop", storage.LogEventStopRequested, func() (*ternv1.StopResponse, error) {
		return c.stopOwnedApply(stopCtx, &ternv1.StopRequest{
			ApplyId:     apply.ApplyIdentifier,
			Environment: apply.Environment,
		}, controlRequestCaller(controlReq))
	})
	if err != nil {
		if settled, settleErr := c.failPendingRequestForSettledOutcome(stopCtx, logger, apply, storage.ControlOperationStop, storage.LogEventStopRequested, controlReq, err); settled {
			// The request is resolved terminally but no stop took effect: the
			// schema change already settled, and the drive records that outcome
			// rather than an operator stop.
			return false, settleErr
		}
		if declined, declineErr := c.failPendingRequestForUnsupportedOperation(stopCtx, logger, apply, storage.ControlOperationStop, storage.LogEventStopRequested, controlReq, err); declined {
			// The request is resolved terminally but no stop took effect: the
			// schema change keeps running, so the drive must not treat this as
			// an operator stop.
			return false, declineErr
		}
		return true, fmt.Errorf("process pending stop for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if resp == nil {
		return true, fmt.Errorf("process pending stop for apply %s: the stop path returned neither a response nor an error", apply.ApplyIdentifier)
	}
	if !resp.Accepted {
		// The refusal is the answer, so resolve the request on it. Returning an
		// error would leave the request pending and every later claim would
		// collect the same refusal while the schema change kept running. The
		// drive keeps going: no stop took effect.
		return false, c.failRefusedControlRequest(stopCtx, logger, apply, storage.ControlOperationStop, storage.LogEventStopRequested, controlReq, resp.ErrorMessage)
	}
	completed, err := completePendingStopIfStoredApplyResolved(stopCtx, c.storage, logger, apply)
	if err != nil {
		return false, err
	}
	if !completed {
		// The stop was accepted but the apply row has not settled — the settle
		// lost the apply lease and moved only the drive's own operation row, so
		// the apply-state projection owns the rest. The request stays pending on
		// purpose: it keeps unstarted sibling rows gated off, and the projection
		// (or stop reconciliation, for pending siblings) completes it once the
		// stored apply resolves.
		logger.Warn("pending stop consumed but the stored apply has not settled; leaving the request pending for the apply-state projection to complete",
			"requested_by", controlRequestCaller(controlReq),
			"state", apply.State)
		return true, nil
	}
	return true, nil
}

// processPendingCancelControlRequest consumes a durable cancel request against
// this apply. Its return follows the same contract as the stop counterpart:
// standDown reports what this drive must do, which is independent of both
// whether the request was resolved and whether a cancel took effect.
func (c *LocalClient) processPendingCancelControlRequest(ctx context.Context, apply *storage.Apply) (standDown bool, err error) {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationCancel)
	if err != nil {
		return false, err
	}
	if controlReq == nil {
		return false, nil
	}
	// Bind the apply's identity once so every consumption log line is
	// filterable by apply_id/repo/pr without hand-listing the attrs per call.
	logger := c.logger.With(apply.IdentityLogAttrs()...)
	if state.IsTerminalApplyState(apply.State) && !state.IsState(apply.State, state.Apply.Stopped) {
		// The apply already reached a terminal state, so settling its request
		// decides nothing about what this drive does next: a failed write leaves
		// the request pending for a later drive rather than standing this one down.
		if err := settlePendingCancelForTerminalApply(ctx, c.storage, c.logger, apply); err != nil {
			return false, err
		}
		return true, nil
	}
	if revertPhase, err := c.applyRevertPhaseBlock(ctx, apply); err != nil {
		return false, err
	} else if revertPhase != "" {
		message := revertPhaseControlRejectionMessage(apply.ApplyIdentifier, revertPhase)
		logger.Warn("rejecting pending cancel request: schema change is in a revert phase and has already cut over",
			append(apply.MutableLogAttrs(), "requested_by", controlRequestCaller(controlReq), "revert_phase", revertPhase)...)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventCancelRequested, storage.LogSourceSchemaBot,
			fmt.Sprintf("Pending cancel request rejected: %s%s", message, callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCancel, message); err != nil {
			// See the stop counterpart: the refusal already decided nothing was
			// cancelled, so a failed write does not change the drive's answer.
			return false, fmt.Errorf("process pending cancel for apply %s: refused with %q, and failing the pending cancel request failed: %w", apply.ApplyIdentifier, message, err)
		}
		// See the stop counterpart: the request is resolved and nothing was
		// cancelled, so the drive must not stand down over it.
		return false, nil
	}

	cancelCtx := context.WithoutCancel(ctx)
	resp, err := sendUntilSettled(ctx, c, logger, apply, "cancel", storage.LogEventCancelRequested, func() (*ternv1.CancelResponse, error) {
		return c.cancelOwnedApply(cancelCtx, &ternv1.CancelRequest{
			ApplyId:     apply.ApplyIdentifier,
			Environment: apply.Environment,
		}, controlRequestCaller(controlReq))
	})
	if err != nil {
		if settled, settleErr := c.failPendingRequestForSettledOutcome(cancelCtx, logger, apply, storage.ControlOperationCancel, storage.LogEventCancelRequested, controlReq, err); settled {
			// See the stop counterpart: the change already settled, so the drive
			// records that outcome rather than an operator cancel.
			return false, settleErr
		}
		if deferred, deferErr := c.deferCancelToNextStep(cancelCtx, logger, apply, controlReq, err); deferErr != nil || deferred {
			// The running step finishes on its own and the request stays
			// pending, so nothing is cancelled yet and the drive keeps going.
			return false, deferErr
		}
		if declined, declineErr := c.failPendingRequestForUnsupportedOperation(cancelCtx, logger, apply, storage.ControlOperationCancel, storage.LogEventCancelRequested, controlReq, err); declined {
			// The request is resolved terminally but no cancel took effect:
			// the schema change keeps running, so the drive must not treat
			// this as an operator cancel.
			return false, declineErr
		}
		return true, fmt.Errorf("process pending cancel for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if resp == nil {
		return true, fmt.Errorf("process pending cancel for apply %s: the cancel path returned neither a response nor an error", apply.ApplyIdentifier)
	}
	if !resp.Accepted {
		// See the stop counterpart: the refusal resolves the request, and the
		// drive keeps going because no cancel took effect.
		return false, c.failRefusedControlRequest(cancelCtx, logger, apply, storage.ControlOperationCancel, storage.LogEventCancelRequested, controlReq, resp.ErrorMessage)
	}
	settled, err := settlePendingCancelIfStoredApplyResolved(cancelCtx, c.storage, c.logger, apply)
	if err != nil {
		return false, err
	}
	if !settled {
		// The cancel was accepted but the apply row has not settled — the settle
		// lost the apply lease and moved only the drive's own operation row, so
		// the apply-state projection owns the rest. The request stays pending on
		// purpose: sibling rows' own drives consume it for their share of the
		// apply, and the projection completes it once the stored apply resolves.
		logger.Warn("pending cancel consumed but the stored apply has not settled; leaving the request pending for the apply-state projection to complete",
			"requested_by", controlRequestCaller(controlReq),
			"state", apply.State)
		return true, nil
	}
	return true, nil
}

// cancelDeferralKey names one cancel command: the request row and the revision
// it was armed at.
type cancelDeferralKey struct {
	requestID int64
	revision  int64
}

// deferCancelToNextStep keeps a cancel pending when the engine declined it for
// the running step only and the operator's share of the apply still has steps
// that have not started. The running step finishes on its own; the drive reads
// the still-pending cancel before it starts the next step, where no engine
// work is live, and cancels the apply there, so no queued step runs. Failing
// the request instead would let every queued step run after the operator asked
// for the schema change to end. With nothing queued there is no later step to
// stop, so the caller declines the request, except under a drive that holds
// only its operation's lease: the request is shared with sibling operations
// that may still have steps queued, so it stays pending for them and for the
// apply-state projection (CO-1). A step's statement is
// bounded by its own timeouts, so the wait delays the cancel without wedging
// the drive (CO-2). Returns deferred=false when the decline is not one for the
// running step only.
func (c *LocalClient) deferCancelToNextStep(ctx context.Context, logger *slog.Logger, apply *storage.Apply, controlReq *storage.ApplyControlRequest, declineErr error) (deferred bool, err error) {
	if !engine.DeclinesRunningStepOnly(declineErr) {
		return false, nil
	}
	tasks, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return false, fmt.Errorf("process pending cancel for apply %s: %w (reading its tasks to decide whether the cancel waits for the next step also failed: %w)", apply.ApplyIdentifier, declineErr, err)
	}
	queued := queuedTaskCount(c.operationShareOfTasks(ctx, tasks, apply, "cancel"))
	if queued == 0 {
		if _, operationScoped := operationLeaseOnlyDrive(ctx); operationScoped {
			// The request is shared by every operation of the apply, and a
			// sibling operation can still have steps queued that its own drive
			// cancels at its next step boundary. Declining it from this share
			// would fail the cancel for all of them, so the request stays
			// pending and the apply-state projection settles it once every
			// operation's outcome is known.
			key := cancelDeferralKey{requestID: controlReq.ID, revision: controlReq.Revision}
			if _, announced := c.cancelDeferralsAnnounced.LoadOrStore(key, struct{}{}); announced {
				logger.Debug("cancel still pending for the other operations and the apply-state projection",
					"requested_by", controlRequestCaller(controlReq))
				return true, nil
			}
			logger.Info("cancel declined for the running step and this operation has no step queued behind it; the request stays pending for the other operations and the apply-state projection",
				"requested_by", controlRequestCaller(controlReq), "state", apply.State, "error", declineErr)
			return true, nil
		}
		logger.Info("cancel declined for the running step and no step is queued behind it; resolving the request as declined",
			"requested_by", controlRequestCaller(controlReq), "state", apply.State, "error", declineErr)
		return false, nil
	}
	reason := declineErr.Error()
	if decline, ok := engine.AsUnsupportedOperation(declineErr); ok {
		reason = decline.Error()
	}
	key := cancelDeferralKey{requestID: controlReq.ID, revision: controlReq.Revision}
	if _, announced := c.cancelDeferralsAnnounced.LoadOrStore(key, struct{}{}); announced {
		logger.Debug("cancel still waits for the running step to finish; the request stays pending",
			"requested_by", controlRequestCaller(controlReq), "queued_steps", queued)
		return true, nil
	}
	caller := controlRequestCaller(controlReq)
	logger.Info("cancel waits for the running step to finish; the request stays pending and ends the schema change before the next step starts",
		"requested_by", caller, "state", apply.State, "queued_steps", queued, "reason", reason)
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventCancelRequested, storage.LogSourceSchemaBot,
		fmt.Sprintf("Cancel waits for the running step to finish (%s). It ends the schema change before the next step starts%s", reason, callerApplyLogSuffix(caller)), "", "")
	return true, nil
}

// queuedTaskCount counts the tasks that have not started.
func queuedTaskCount(tasks []*storage.Task) int {
	var queued int
	for _, task := range tasks {
		if state.IsState(task.State, state.Task.Pending) {
			queued++
		}
	}
	return queued
}

// controlSettleRetryPause spaces the attempts of a stop or cancel the engine
// has not settled yet, so an engine that reports it without waiting cannot
// spin the drive.
const controlSettleRetryPause = time.Second

// sendUntilSettled sends a stop or cancel again while the engine reports that
// the runner it interrupted has not returned (engine.NotSettledError), for as
// long as this drive holds its claim. Only the engine that started the runner
// can see it, and that engine is in this process, so the command is retried
// here rather than handed back: a drive that exited would let a peer claim the
// apply, and the peer's engine, which tracks no runner, would settle the
// command while the runner here is still alive (OW-3). Each attempt is bounded
// by the engine's own settle wait, so the drive's heartbeat keeps the claim,
// and a lost claim or a shutdown ends the loop between attempts with the
// request still pending. The first wait is recorded on the apply's timeline so
// the operator sees why the command has not taken effect.
func sendUntilSettled[R any](ctx context.Context, c *LocalClient, logger *slog.Logger, apply *storage.Apply, operation, event string, send func() (R, error)) (R, error) {
	resp, err := send()
	for attempt := 1; engine.IsNotSettled(err); attempt++ {
		if attempt == 1 {
			// Written past the drive's end, like the stop and cancel writes,
			// so a drive that ends on its first wait still says why.
			c.logApplyEvent(context.WithoutCancel(ctx), apply.ID, nil, storage.LogLevelWarn, event, storage.LogSourceSchemaBot,
				fmt.Sprintf("The %s is waiting for the interrupted schema change to come down. SchemaBot keeps sending it until it does", operation), "", "")
		}
		select {
		case <-ctx.Done():
			logger.Warn(operation+" not settled and the drive is ending; leaving the request pending for the next drive",
				append(apply.MutableLogAttrs(), "attempts", attempt, "error", err)...)
			return resp, err
		case <-time.After(controlSettleRetryPause):
		}
		logger.Warn(operation+" not settled; the interrupted runner is still alive, sending the "+operation+" again",
			append(apply.MutableLogAttrs(), "attempts", attempt, "error", err)...)
		resp, err = send()
	}
	return resp, err
}

// processPendingCancelOrStopControlRequest consumes whichever of the two the
// operator issued, cancel first because it is the stronger intent. standDown
// carries whichever processor answered, so the drive stands down only when the
// apply is really settling stopped or cancelled.
func (c *LocalClient) processPendingCancelOrStopControlRequest(ctx context.Context, apply *storage.Apply) (standDown bool, err error) {
	if standDown, err := c.processPendingCancelControlRequest(ctx, apply); standDown || err != nil {
		return standDown, err
	}
	return c.processPendingStopControlRequest(ctx, apply)
}

// firstRevertPhaseTask returns the first targeted task that is in a revert
// phase (revert window held open, or a revert in flight), or nil if none are. A
// revert-phase task has already cut over, so the stop and cancel paths must
// reject rather than treat it as a cancellable in-flight change: a revert-window
// task needs the operator to choose revert or skip-revert, and a reverting task
// has the engine unwinding the change — cancelling the deploy request there
// would interrupt the revert at an arbitrary point.
//
// When targetApplyID is 0 (an untargeted stop with no apply id), any
// revert-phase task on the database rejects the whole stop, even one belonging
// to a different apply. This is bounded by the one-active-apply-per-target
// invariant: storage permits at most one active apply per (database, database
// type, environment), and LocalClient is scoped to a single such target, so a
// revert-phase task from a second, distinct apply cannot coexist with another
// active apply on the same target. Cross-apply coexistence is therefore not a
// case this scope has to disambiguate.
func firstRevertPhaseTask(tasks []*storage.Task, targetApplyID int64) *storage.Task {
	for _, task := range tasks {
		if targetApplyID > 0 && task.ApplyID != targetApplyID {
			continue
		}
		if state.IsState(task.State, state.Task.RevertWindow, state.Task.Reverting) {
			return task
		}
	}
	return nil
}

// revertPhaseControlRejectionMessage is the operator-facing reason a stop or
// cancel targeting a revert-phase schema change is permanently rejected. The
// change has already cut over, so the operator's options depend on the phase:
// in the revert window they must choose revert or skip-revert; once a revert or
// skip-revert is underway the engine finishes it on its own and no control
// operation can meaningfully interrupt it.
func revertPhaseControlRejectionMessage(applyIdentifier, phase string) string {
	switch {
	case state.IsState(phase, state.Apply.Reverting):
		return fmt.Sprintf("schema change %s is being reverted and has already been applied: the revert is in progress and will complete on its own", applyIdentifier)
	case state.IsState(phase, state.Apply.SkippingRevert):
		return fmt.Sprintf("schema change %s is finalizing skip-revert and has already been applied: skip-revert is in progress and will complete on its own", applyIdentifier)
	default:
		return fmt.Sprintf("schema change %s is in the revert window and has already been applied: use revert to undo it or skip-revert to finalize it", applyIdentifier)
	}
}

// resolveRevertPhaseApplyIdentifier returns the apply-level identifier an
// operator supplied or recognizes, not the per-table task identifier. It prefers
// the requested apply id, then the resolved target apply, then a lookup of the
// revert task's apply, falling back to the task identifier only if the apply
// cannot be loaded.
func (c *LocalClient) resolveRevertPhaseApplyIdentifier(ctx context.Context, req *ternv1.StopRequest, targetApply *storage.Apply, revertTask *storage.Task) string {
	if req.ApplyId != "" {
		return req.ApplyId
	}
	if targetApply != nil && targetApply.ApplyIdentifier != "" {
		return targetApply.ApplyIdentifier
	}
	apply, err := c.storage.Applies().Get(ctx, revertTask.ApplyID)
	if err != nil {
		c.logger.Warn("could not load apply to resolve revert-phase rejection identifier; using task identifier",
			"task_id", revertTask.TaskIdentifier, "error", err)
		return revertTask.TaskIdentifier
	}
	if apply == nil {
		c.logger.Warn("apply not found while resolving revert-phase rejection identifier; using task identifier",
			"task_id", revertTask.TaskIdentifier)
		return revertTask.TaskIdentifier
	}
	return apply.ApplyIdentifier
}

// applyRevertPhaseBlock returns the revert-phase state that blocks a stop or
// cancel of this apply, or "" when the apply is not in a revert phase. The
// apply state covers phases with no task marker (skip-revert finalization, and
// task-less applies such as VSchema-only changes); the stored tasks are read
// directly so the durable control path detects the same cut-over condition the
// synchronous path rejects on even when the apply row lags the task states.
func (c *LocalClient) applyRevertPhaseBlock(ctx context.Context, apply *storage.Apply) (string, error) {
	if applyInRevertPhase(apply) {
		return apply.State, nil
	}
	tasks, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return "", fmt.Errorf("load tasks for apply %s to detect a revert phase before stop or cancel: %w", apply.ApplyIdentifier, err)
	}
	if revertTask := firstRevertPhaseTask(tasks, apply.ID); revertTask != nil {
		return revertTask.State, nil
	}
	return "", nil
}

// hasLiveEngineWork reports whether a task in this state has live engine or
// remote work that eng.Stop must terminate before storage records the stop.
// These are the non-terminal states where a Spirit runner is copying rows or a
// PlanetScale deploy request is created and can be cancelled:
//   - Running / CuttingOver: Spirit runner or PlanetScale deploy actively executing.
//   - WaitingForCutover: Spirit runner alive, holding connections until cutover.
//   - Recovering: Spirit's runner is restarted with a detached context during
//     recovery; only eng.Stop kills it, so without this the runner keeps copying
//     rows while storage reports stopped and every later resume waits in
//     DrainContext behind the abandoned runner until its drive gives up.
//   - WaitingForDeploy: the PlanetScale deferred deploy request exists and stays
//     startable from the PlanetScale UI until eng.Stop cancels it.
//   - FailedRetryable: a transient failure (e.g. repeated progress-poll errors)
//     pauses the apply for operator retry, but the PlanetScale deploy request was
//     already created and its resume state persisted before the failure, so the
//     deploy request stays live and startable from the PlanetScale UI. Without
//     eng.Stop, recording the stop as cancelled would leave that deploy request
//     runnable from the provider side — the same storage-vs-engine divergence the
//     other live states avoid. eng.Stop (CancelDeployRequest) is keyed only on the
//     persisted deploy request id, so cancelling a retryable task is safe; stop is
//     a terminal operator action that ends the apply rather than retrying it.
//
// Reverting is deliberately absent even though the engine is actively unwinding
// the change: the control gates permanently reject stop/cancel for revert-phase
// tasks before any engine sweep runs, because cancelling a deploy request
// mid-revert would interrupt the unwind at an arbitrary point. The revert owns
// the terminal outcome.
func hasLiveEngineWork(taskState string) bool {
	return state.IsState(taskState,
		state.Task.Running,
		state.Task.CatchingUp,
		state.Task.Checksumming,
		state.Task.PostChecksum,
		state.Task.WaitingForCutover,
		state.Task.CuttingOver,
		state.Task.Recovering,
		state.Task.WaitingForDeploy,
		state.Task.FailedRetryable)
}

// engineRunsEachTargetSeparately reports whether the engine runs each table's
// work on each shard as its own schema change, the shape engine.TargetDrainer
// declares. A control call to such an engine reaches only the work its request
// names, so a stop or cancel has to address every task with live work. Any
// other engine drives an apply as a single engine operation (one Spirit runner
// or one PlanetScale deploy request), and one control call covers the apply.
func engineRunsEachTargetSeparately(eng engine.Engine) bool {
	_, ok := eng.(engine.TargetDrainer)
	return ok
}

// stopEngineForTasks calls eng.Stop() for the targeted tasks that have live
// engine work. Returns an error if an engine stop fails. Storage must not record
// stopped state until the apply owner has stopped the live engine work.
//
// For an engine that drives the apply as a single operation, the first task
// with live work is stopped and the sweep returns, since that stop terminates
// the whole operation. The returned credentials are the ones that stop used,
// for the caller's progress snapshot, with the task it stopped and the display
// metadata the engine's stop produced.
//
// For an engine that runs each target separately, every task with live work is
// stopped in turn: stopping one would leave its siblings running under a
// stopped record. Each stopped target reads its own progress onto its task as
// it stops, so no shared snapshot follows and the returned credentials are nil.
// A sibling the engine reports already completed is settled completed on its
// own task row, so the stop records the outcome each target actually reached.
// When a later target ends the sweep with an error, the targets already stopped
// are recorded stopped first (see settleTargetsBeforeSweepFailure).
func (c *LocalClient) stopEngineForTasks(ctx context.Context, eng engine.Engine, tasks []*storage.Task, targetApplyID int64) (engineStop, error) {
	if eng == nil {
		c.logger.Error("stopEngineForTasks: engine is nil")
		return engineStop{}, fmt.Errorf("no engine configured for type: %s", c.config.Type)
	}
	eachTarget := engineRunsEachTargetSeparately(eng)
	completedCopies := c.quarantineCopiesFor(nil)
	var stopped []*storage.Task
	endSweep := func(task *storage.Task, sweepErr error) (engineStop, error) {
		return engineStop{}, c.settleTargetsBeforeSweepFailure(ctx, stopped, task, targetApplyID, state.Task.Stopped, "stop", sweepErr)
	}
	for _, task := range tasks {
		if targetApplyID > 0 && task.ApplyID != targetApplyID {
			continue
		}
		if state.IsTerminalTaskState(task.State) {
			c.logger.Info("skipping terminal task in stop", "task_id", task.TaskIdentifier, "state", task.State)
			continue
		}
		if !hasLiveEngineWork(task.State) {
			c.logger.Debug("skipping engine stop for task with no live engine work",
				"task_id", task.TaskIdentifier, "state", task.State)
			continue
		}
		creds, err := c.credentialsForTask(task)
		if err != nil {
			return endSweep(task, fmt.Errorf("resolve credentials for stop task %s: %w", task.TaskIdentifier, err))
		}
		req, err := c.buildControlRequest(ctx, task, creds, eng, engine.ControlStop)
		if err != nil {
			return endSweep(task, fmt.Errorf("build stop request for task %s: %w", task.TaskIdentifier, err))
		}
		result, stopErr := eng.Stop(ctx, req)
		if stopErr != nil {
			if eachTarget && engine.IsAlreadyCompleted(stopErr) {
				if err := c.settleTaskCompletedOnEngine(ctx, task, "stop", time.Now(), completedCopies); err != nil {
					return endSweep(task, err)
				}
				continue
			}
			if err := c.resolveFailedEngineStop(ctx, eng, task, creds, req.ResumeState, stopErr); err != nil {
				return endSweep(task, err)
			}
			if eachTarget && refusalTookEffect(stopErr) {
				c.logger.Info("the stop took effect on this target's retryable failure; the stop continues to the remaining targets",
					task.LogAttrs()...)
				stopped = append(stopped, task)
				continue
			}
			if eachTarget {
				c.logger.Info("engine has no live work for this target; the stop continues to the remaining targets",
					append(task.LogAttrs(), "error", stopErr)...)
				continue
			}
			// The engine tracks nothing for this task, so there is no live
			// progress to snapshot: returning no stop credentials keeps the
			// persisted checkpoint progress on the task rows.
			return engineStop{}, nil
		}
		if !eachTarget {
			stop := engineStop{creds: creds, task: task}
			if result != nil {
				stop.metadata = result.Metadata
			} else {
				c.logger.Warn("the engine's stop returned no result; the stop stands with no resume window to show",
					task.LogAttrs()...)
			}
			return stop, nil
		}
		c.recordTargetProgressAfterStop(ctx, eng, task, creds, req.ResumeState)
		stopped = append(stopped, task)
	}
	if len(stopped) == 0 {
		c.logger.Debug("no targeted task had live engine work left to stop", "database", c.config.Database, "type", c.config.Type, "target_apply_id", targetApplyID)
	}
	return engineStop{}, nil
}

// engineStop is what a stop sweep reports for an engine that drives the apply
// as a single operation: the credentials the stop used, for the apply-wide
// progress snapshot, and the task it stopped with the display metadata the
// engine's stop produced, for that task's operation. It is the zero value when
// no live engine work was stopped, and for an engine that runs each target
// separately, whose targets record their own progress as they stop.
type engineStop struct {
	creds    *engine.Credentials
	task     *storage.Task
	metadata map[string]string
}

// recordTargetProgressAfterStop reads one stopped target's own progress, scoped
// by its resume state, onto its task, so the stopped record keeps the rows that
// target copied. An apply-wide snapshot matches progress to tasks by table,
// which cannot tell two targets of the same table apart. A failed read keeps
// the task's stored progress, as the apply-wide snapshot does.
func (c *LocalClient) recordTargetProgressAfterStop(ctx context.Context, eng engine.Engine, task *storage.Task, creds *engine.Credentials, resumeState *engine.ResumeState) {
	progress, err := c.progressWithEngine(ctx, eng, &engine.ProgressRequest{
		Database:    c.config.Database,
		Credentials: creds,
		ResumeState: resumeState,
	})
	if err != nil {
		c.logger.Warn("failed to read the stopped target's progress; its task keeps the stored progress",
			append(task.LogAttrs(), "error", err)...)
		return
	}
	if progress == nil {
		c.logger.Debug("engine reported no progress for the stopped target; its task keeps the stored progress", task.LogAttrs()...)
		return
	}
	et, ok := indexEngineTableProgress(progress.Tables).ForTask(task)
	if !ok {
		c.logger.Debug("stopped target's progress has no entry for its table; its task keeps the stored progress", task.LogAttrs()...)
		return
	}
	applyTableProgress(task, et)
}

// settleTargetsBeforeSweepFailure records the targets a per-target sweep
// already stopped or cancelled on the engine before a later target's error
// ended the sweep, then returns that error. Their engine work is down, so an
// active row would report work that no longer runs, and a refusal from the
// later target resolves the request with no retry left to record them. The
// drive keeps going after such a refusal and records the refusing target's own
// outcome, and the settled rows hold against its later progress polls.
//
// If a settled target cannot be recorded, the error drops the later target's
// typed refusal, so the request stays pending and a retry repeats the sweep
// rather than resolving over rows that still read active.
func (c *LocalClient) settleTargetsBeforeSweepFailure(ctx context.Context, settled []*storage.Task, failed *storage.Task, targetApplyID int64, newState, operation string, sweepErr error) error {
	if len(settled) == 0 {
		return sweepErr
	}
	c.logger.Warn("a target ended the sweep with an error after earlier targets took effect on the engine; those targets are recorded first",
		append(failed.LogAttrs(), "operation", operation, "settled_targets", len(settled), "target_state", newState, "error", sweepErr)...)
	if _, _, _, err := c.markTasksWithState(ctx, settled, targetApplyID, StatementIndex[engine.TableProgress]{}, nil, newState); err != nil {
		// The later target's error is carried as text, not wrapped, so its
		// typed refusal cannot resolve the request over the unrecorded rows.
		return fmt.Errorf("record the %d targets the %s already reached as %s: %w (the %s then failed on task %s: %s)",
			len(settled), operation, newState, err, operation, failed.TaskIdentifier, sweepErr.Error())
	}
	return sweepErr
}

// cancelEngineForTasks calls eng.Cancel() for the targeted tasks that have live
// engine work, covering the targets the same way stopEngineForTasks does: one
// call for an engine that drives the apply as a single operation, and a call per
// task with live work for an engine that runs each target separately, settling a
// target the engine reports already completed on its own task row.
func (c *LocalClient) cancelEngineForTasks(ctx context.Context, eng engine.Engine, tasks []*storage.Task, targetApplyID int64) error {
	if eng == nil {
		c.logger.Error("cancelEngineForTasks: engine is nil")
		return fmt.Errorf("no engine configured for type: %s", c.config.Type)
	}
	eachTarget := engineRunsEachTargetSeparately(eng)
	completedCopies := c.quarantineCopiesFor(nil)
	var cancelled []*storage.Task
	endSweep := func(task *storage.Task, sweepErr error) error {
		return c.settleTargetsBeforeSweepFailure(ctx, cancelled, task, targetApplyID, state.Task.Cancelled, "cancel", sweepErr)
	}
	for _, task := range tasks {
		if targetApplyID > 0 && task.ApplyID != targetApplyID {
			continue
		}
		if state.IsTerminalTaskState(task.State) {
			c.logger.Info("skipping terminal task in cancel", task.LogAttrs()...)
			continue
		}
		if !hasLiveEngineWork(task.State) {
			c.logger.Debug("skipping engine cancel for task with no live engine work",
				task.LogAttrs()...)
			continue
		}
		creds, err := c.credentialsForTask(task)
		if err != nil {
			return endSweep(task, fmt.Errorf("resolve credentials for cancel task %s: %w", task.TaskIdentifier, err))
		}
		req, err := c.buildControlRequest(ctx, task, creds, eng, engine.ControlCancel)
		if err != nil {
			return endSweep(task, fmt.Errorf("build cancel request for task %s: %w", task.TaskIdentifier, err))
		}
		if _, cancelErr := eng.Cancel(ctx, req); cancelErr != nil {
			if !eachTarget {
				return c.resolveFailedEngineCancel(ctx, eng, task, creds, req.ResumeState, cancelErr)
			}
			if engine.IsAlreadyCompleted(cancelErr) {
				if err := c.settleTaskCompletedOnEngine(ctx, task, "cancel", time.Now(), completedCopies); err != nil {
					return endSweep(task, err)
				}
				continue
			}
			if err := c.resolveFailedEngineCancel(ctx, eng, task, creds, req.ResumeState, cancelErr); err != nil {
				return endSweep(task, err)
			}
			if refusalTookEffect(cancelErr) {
				c.logger.Info("the cancel took effect on this target's retryable failure; the cancel continues to the remaining targets",
					task.LogAttrs()...)
				cancelled = append(cancelled, task)
				continue
			}
			c.logger.Info("engine has no live work for this target; the cancel continues to the remaining targets",
				append(task.LogAttrs(), "error", cancelErr)...)
			continue
		}
		if !eachTarget {
			return nil
		}
		cancelled = append(cancelled, task)
	}
	if len(cancelled) == 0 {
		c.logger.Debug("no targeted task had live engine work left to cancel", "database", c.config.Database, "type", c.config.Type, "target_apply_id", targetApplyID)
	}
	return nil
}

// resolveFailedEngineCancel decides whether a failed engine cancel may still
// complete durably. A cancel that cannot reach any running work has nothing
// left to stop — completing it is the fail-closed choice for cancel semantics,
// because the destructive direction is continuing the work, not stopping it.
// Surfacing such an error instead would abort the drive, leave the durable
// cancel request pending, and re-run the same failing cancel on every claim.
//
// The engine's own report decides: a progress probe scoped to the task shows
// whether live work remains. Nothing running resolves to nil so the caller
// proceeds to terminalize the tasks; live work — or any uncertainty about it
// (a failed probe) — surfaces the original cancel error unchanged. A provider
// record showing the change already failed with no retry path resolves to a
// settled-outcome refusal instead, so the failure is never relabelled
// cancelled. Typed rejections with their own resolution paths also surface
// unchanged: an already-completed rejection has the caller reconcile stored
// state to the completed outcome, while an unsupported-operation decline and
// a settled-outcome refusal each resolve the durable request without
// recording a cancel.
func (c *LocalClient) resolveFailedEngineCancel(ctx context.Context, eng engine.Engine, task *storage.Task, creds *engine.Credentials, resumeState *engine.ResumeState, cancelErr error) error {
	if engine.IsAlreadyCompleted(cancelErr) {
		return fmt.Errorf("cancel engine for task %s: %w", task.TaskIdentifier, cancelErr)
	}
	// An unsupported-operation decline means the engine refuses cancel for its
	// database type while the schema change keeps executing; it surfaces so the
	// pending-request decline path resolves the request terminally without
	// touching the running change.
	if engine.IsUnsupportedOperation(cancelErr) {
		return fmt.Errorf("cancel engine for task %s: %w", task.TaskIdentifier, cancelErr)
	}
	// A settled-outcome refusal means the change already settled on an outcome
	// a cancel must not replace; it surfaces so the pending-request path
	// resolves the request and the drive records the engine's own outcome. A
	// failure the drive will retry has not settled, so it is read first.
	if engine.IsSettledOutcome(cancelErr) {
		return c.resolveSettledOutcomeControl(ctx, eng, task, creds, resumeState, "cancel", cancelErr, func(err error) error {
			return fmt.Errorf("cancel engine for task %s: %w", task.TaskIdentifier, err)
		})
	}
	progress, probeErr := c.progressWithEngine(ctx, eng, &engine.ProgressRequest{
		Database:    c.config.Database,
		Credentials: creds,
		ResumeState: resumeState,
	})
	if probeErr != nil {
		c.logger.Warn("engine cancel failed and the live-work probe also failed; the cancel error surfaces and the drive will retry rather than complete a cancel over unknown engine state",
			append(task.LogAttrs(), "probe_error", probeErr, "error", cancelErr)...)
		return fmt.Errorf("cancel engine for task %s: %w", task.TaskIdentifier, cancelErr)
	}
	// A provider that closed the change by failing it has settled on an outcome
	// a cancel must not replace: the refusal resolves the durable request and
	// the drive's next poll records the failure the provider reports. The
	// engine types this itself when it reads the failure on the rejection;
	// this covers a cancel that failed without that read, such as one lost in
	// transit. The wording stays general because the provider's failed state
	// also covers a failed revert, whose recovery is not a fresh apply.
	if providerSettledChangeAsFailed(eng, progress) {
		c.logger.Warn("engine cancel failed and the provider reports the schema change already failed with no retry path; the cancel is refused so the failure stands",
			append(task.LogAttrs(), "engine_state", string(progress.State), "error", cancelErr)...)
		return fmt.Errorf("cancel engine for task %s: %w", task.TaskIdentifier,
			engine.NewSettledOutcomeError("Cancel rejected: the provider reports that the schema change on database %s had already failed with no retry path. The failure stands.", ui.CodeSpan(c.config.Database)))
	}
	if engineProgressShowsLiveWork(eng, progress) {
		engineState := ""
		if progress != nil {
			engineState = string(progress.State)
		}
		c.logger.Warn("engine cancel failed while the engine still has live work; the cancel error surfaces so the work is never recorded cancelled while it keeps running",
			append(task.LogAttrs(), "engine_state", engineState, "error", cancelErr)...)
		return fmt.Errorf("cancel engine for task %s: %w", task.TaskIdentifier, cancelErr)
	}
	c.logger.Warn("engine cancel failed but the engine has no live work for the task; the durable cancel proceeds and terminalizes the task",
		append(task.LogAttrs(), "engine_state", string(progress.State), "error", cancelErr)...)
	return nil
}

// resolveSettledOutcomeControl decides a stop or cancel an engine refused
// because the change failed. A failure the engine marks retryable is not a
// settled outcome: the drive is about to run the failed step again, and
// nothing is running until it does. A command that arrived while that step
// ran waits for exactly this point, so it takes effect: it resolves to nil and
// the caller records the tasks stopped or cancelled, which keeps the failed
// step from running again. A cancel then removes what the change left on the
// target, and a stop keeps it as the point a start resumes from. A failure the
// engine does not mark retryable stands, and the refusal surfaces through wrap
// unchanged. When the probe cannot tell which, the refusal surfaces without
// its settled-outcome type, so the request stays pending and a later claim
// asks again, rather than either replacing a failure that stands or dropping
// a command the drive would then run past.
//
// Only an engine that runs the change in this process is read this way. A
// provider that reports a retryable failure retries the change itself, which
// is live work the provider's own control answers for.
func (c *LocalClient) resolveSettledOutcomeControl(ctx context.Context, eng engine.Engine, task *storage.Task, creds *engine.Credentials, resumeState *engine.ResumeState, operation string, controlErr error, wrap func(error) error) error {
	if engine.ProgressIsExternallyAuthoritative(eng) {
		return wrap(controlErr)
	}
	progress, probeErr := c.progressWithEngine(ctx, eng, &engine.ProgressRequest{
		Database:    c.config.Database,
		Credentials: creds,
		ResumeState: resumeState,
	})
	if probeErr != nil {
		c.logger.Warn("engine refused the "+operation+" over a failure, and the probe that tells whether the drive will retry it failed; the "+operation+" stays pending for a later claim",
			append(task.LogAttrs(), "probe_error", probeErr, "error", controlErr)...)
		return fmt.Errorf("%s engine for task %s: the engine refused over a failure and whether it is retryable could not be read (%w): %s", operation, task.TaskIdentifier, probeErr, controlErr.Error())
	}
	if !failureIsRetried(progress) {
		engineState := ""
		if progress != nil {
			engineState = string(progress.State)
		}
		c.logger.Info("engine refused the "+operation+" over a failure that stands; the request resolves and the failure is recorded",
			append(task.LogAttrs(), "engine_state", engineState, "error", controlErr)...)
		return wrap(controlErr)
	}
	c.logger.Info(operation+" takes effect after the running step failed retryably: the step is not run again",
		append(task.LogAttrs(), "engine_state", string(progress.State), "failure", progress.ErrorMessage)...)
	return nil
}

// failureIsRetried reports whether a probe shows a failure the drive runs
// again rather than one the change settled on.
// refusalTookEffect reports whether a stop or cancel the engine refused, and
// that resolveFailedEngineStop or resolveFailedEngineCancel then resolved
// without an error, took effect on its target. A settled-outcome refusal
// resolves without an error only over a failure the drive would retry, which
// the command ends (resolveSettledOutcomeControl); every other refusal that
// resolves found no live work on the target.
func refusalTookEffect(controlErr error) bool {
	return engine.IsSettledOutcome(controlErr)
}

func failureIsRetried(progress *engine.ProgressResult) bool {
	return progress != nil && progress.State == engine.StateFailed && progress.Retryable
}

// resolveFailedEngineStop decides whether a failed engine stop may still
// complete durably. A stop that cannot reach any running work has nothing left
// to pause — the persisted checkpoint is already the resume point a stop
// exists to preserve — so completing it records the tasks and apply as
// stopped, the resumable state a later start resumes from. Surfacing such an
// error instead would abort the drive, leave the durable stop request pending,
// and re-run the same failing stop on every claim.
//
// The engine's own report decides: a progress probe scoped to the task shows
// whether live work remains. Nothing running resolves to nil so the caller
// proceeds to record the stop; live work — or any uncertainty about it (a
// failed probe) — surfaces the original stop error unchanged, because a
// stopped record over an engine still executing would let the change keep
// running unwatched. Typed rejections with their own resolution paths also
// surface unchanged: an already-completed rejection has the caller reconcile
// stored state to the completed outcome, while an unsupported-operation decline
// and a settled-outcome refusal each resolve the durable request without
// recording a stop.
func (c *LocalClient) resolveFailedEngineStop(ctx context.Context, eng engine.Engine, task *storage.Task, creds *engine.Credentials, resumeState *engine.ResumeState, stopErr error) error {
	if engine.IsAlreadyCompleted(stopErr) {
		return c.wrapFailedEngineStop(task, stopErr)
	}
	// An unsupported-operation decline means the engine refuses stop for its
	// database type while the schema change keeps executing; it surfaces so the
	// pending-request decline path resolves the request terminally without
	// touching the running change.
	if engine.IsUnsupportedOperation(stopErr) {
		return c.wrapFailedEngineStop(task, stopErr)
	}
	// A settled-outcome refusal means the change already settled on an outcome
	// a stop must not relabel as a resumable pause; it surfaces so the
	// pending-request path resolves the request and the drive records the
	// engine's own outcome. A failure the drive will retry has not settled, so
	// it is read first.
	if engine.IsSettledOutcome(stopErr) {
		return c.resolveSettledOutcomeControl(ctx, eng, task, creds, resumeState, "stop", stopErr, func(err error) error {
			return c.wrapFailedEngineStop(task, err)
		})
	}
	progress, probeErr := c.progressWithEngine(ctx, eng, &engine.ProgressRequest{
		Database:    c.config.Database,
		Credentials: creds,
		ResumeState: resumeState,
	})
	if probeErr != nil {
		c.logger.Warn("engine stop failed and the live-work probe also failed; the stop error surfaces and the drive will retry rather than record a stop over unknown engine state",
			append(task.LogAttrs(), "probe_error", probeErr, "error", stopErr)...)
		return c.wrapFailedEngineStop(task, stopErr)
	}
	if engineProgressShowsLiveWork(eng, progress) {
		engineState := ""
		if progress != nil {
			engineState = string(progress.State)
		}
		c.logger.Warn("engine stop failed while the engine still has live work; the stop error surfaces so the work is never recorded stopped while it keeps running",
			append(task.LogAttrs(), "engine_state", engineState, "error", stopErr)...)
		return c.wrapFailedEngineStop(task, stopErr)
	}
	c.logger.Warn("engine stop failed but the engine has no live work for the task; the durable stop proceeds and records the tasks stopped for a later resume",
		append(task.LogAttrs(), "engine_state", string(progress.State), "error", stopErr)...)
	return nil
}

// wrapFailedEngineStop names, in the surfaced error, the engine operation a
// stop performs on this database type: on Vitess targets stop cancels the
// provider deploy request, everywhere else it stops the local engine's work.
func (c *LocalClient) wrapFailedEngineStop(task *storage.Task, stopErr error) error {
	if c.config.Type == storage.DatabaseTypeVitess {
		return fmt.Errorf("cancel deploy request for task %s: %w", task.TaskIdentifier, stopErr)
	}
	return fmt.Errorf("stop local engine for task %s: %w", task.TaskIdentifier, stopErr)
}

// engineProgressShowsLiveWork reports whether a progress probe shows engine
// work that a stop or cancel must still terminate before storage may record
// the schema change as stopped or cancelled. It reads the engine's own
// report, unlike hasLiveEngineWork, which reads the stored task state's
// expectation.
// Uncertainty counts as live work — only an affirmative nothing-left-to-settle
// answer clears the probe, and what qualifies depends on who owns the engine's
// truth:
//
//   - An engine whose progress is externally authoritative relays the
//     provider's record of the change, so only a provider answer that closed
//     the change clears the probe: cancelled, or failed with no retry path.
//     The cancel fallback refuses over a settled failure before it consults
//     this helper (providerSettledChangeAsFailed), so for cancel only
//     cancelled clears it; the failed case keeps a stop from treating a
//     settled failure as live work. Pending from such an engine is an open change the provider can still
//     run, and a retryable failure remains runnable — both keep the control
//     error surfacing so the change is never recorded stopped or cancelled
//     while the provider can still land it.
//   - Any other engine executes in this process, so pending — the idle
//     sentinel — is the only answer proving nothing is left. A state the
//     engine still tracks, terminal or not, means engine-owned work (such as
//     target cleanup) remains that only a retried stop or cancel finishes.
//
// Completed deliberately counts as live for every engine: a change that
// landed must reconcile to its completed outcome, never settle as stopped or
// cancelled.
// The revert states keep the engine actively unwinding the change.
//
// A nil result is uncertainty of the same kind and counts as live, so a caller
// that reaches the cleared branch always holds a result it can report.
func engineProgressShowsLiveWork(eng engine.Engine, progress *engine.ProgressResult) bool {
	if progress == nil {
		return true
	}
	if engine.ProgressIsExternallyAuthoritative(eng) {
		switch progress.State {
		case engine.StateCancelled:
			return false
		case engine.StateFailed:
			return progress.Retryable
		default:
			return true
		}
	}
	return progress.State != engine.StatePending
}

// providerSettledChangeAsFailed reports whether an externally authoritative
// engine's probe shows the provider closed the change by failing it, with no
// retry path left. An engine that executes in this process answers that
// question itself when it refuses the control operation, so only the
// provider's record is read here.
func providerSettledChangeAsFailed(eng engine.Engine, progress *engine.ProgressResult) bool {
	if progress == nil {
		return false
	}
	if !engine.ProgressIsExternallyAuthoritative(eng) {
		return false
	}
	return failureIsSettled(progress.State, progress.Retryable)
}

// snapshotEngineProgress captures per-table progress from the engine after
// stopping, and the copies the stopped schema change moved into its target's
// quarantine.
func (c *LocalClient) snapshotEngineProgress(ctx context.Context, eng engine.Engine, creds *engine.Credentials) (StatementIndex[engine.TableProgress], []engine.MovedCopy) {
	var none StatementIndex[engine.TableProgress]
	if eng == nil {
		c.logger.Error("snapshotEngineProgress: engine is nil")
		return none, nil
	}
	if creds == nil {
		c.logger.Debug("skipping apply-wide engine progress snapshot: no live engine work was stopped, or each stopped target recorded its own progress", "database", c.config.Database, "type", c.config.Type)
		return none, nil
	}
	progress, err := c.progressWithEngine(ctx, eng, &engine.ProgressRequest{
		Database:    c.config.Database,
		Credentials: creds,
	})
	if err != nil {
		c.logger.Warn("failed to snapshot engine progress after stop",
			"database", c.config.Database, "type", c.config.Type, "error", err)
		return none, nil
	}
	if progress != nil {
		return indexEngineTableProgress(progress.Tables), progress.MovedCopies
	}
	c.logger.Warn("engine returned no progress after stop; the stopped tasks keep their stored progress",
		"database", c.config.Database, "type", c.config.Type)
	return none, nil
}

// tasksOfApply returns the tasks markTasksWithState moves for targetApplyID:
// only that apply's tasks when the control targets one apply, and every task
// otherwise. The database's task history holds other applies' tables, which
// the control neither moves nor counts.
func tasksOfApply(tasks []*storage.Task, targetApplyID int64) []*storage.Task {
	if targetApplyID <= 0 {
		return tasks
	}
	var own []*storage.Task
	for _, task := range tasks {
		if task.ApplyID == targetApplyID {
			own = append(own, task)
		}
	}
	return own
}

// controlTableCounts counts the tables a stop or cancel acts on and the tables
// already finished, reading the apply operations of every apply the tasks
// belong to, so the same table on two rollout members counts twice
// (storage.ControlTableCounts). The counts only describe the control, so
// operations that cannot be read never refuse it: the tasks are counted
// without their members, and the warning says the same table on two members
// counted once.
func (c *LocalClient) controlTableCounts(ctx context.Context, tasks []*storage.Task, operation string) (int64, int64) {
	opStore := c.storage.ApplyOperations()
	if opStore == nil {
		c.logger.Debug("no apply operation store; control tables are counted without rollout members",
			"database", c.config.Database, "type", c.config.Type, "operation", operation)
		return storage.ControlTableCounts(tasks, nil)
	}
	var ops []*storage.ApplyOperation
	listed := make(map[int64]bool)
	for _, task := range tasks {
		if task.ApplyOperationID != nil && task.ApplyID > 0 && !listed[task.ApplyID] {
			listed[task.ApplyID] = true
			applyOps, err := opStore.ListByApply(ctx, task.ApplyID)
			if err != nil {
				c.logger.Warn("apply operations could not be read for the control's table counts; the same table on two rollout members counts once",
					"database", c.config.Database, "type", c.config.Type, "operation", operation, "error", err)
				return storage.ControlTableCounts(tasks, nil)
			}
			ops = append(ops, applyOps...)
		}
	}
	return storage.ControlTableCounts(tasks, ops)
}

// markTasksWithState settles all non-terminal targeted tasks into newState,
// preserving engine progress. Returns the marked count, the skipped count, an
// apply ID for logging, and an error joining every refused write.
//
// The counts are landed task writes, not attempts: they gate the apply-level
// write that follows. The apply log and the control response count tables
// instead (controlTableCounts), as the operator reads them. A refused task write is returned as an error rather than
// counted, because the apply lease and the operation lease are separate — a
// stop can hold the first while a peer has taken the second, and marking the
// apply settled on top of task rows that never moved detaches the apply from
// its own tasks. Every task is still attempted, so an operator retrying the
// command has only the refused ones left to write.
func (c *LocalClient) markTasksWithState(ctx context.Context, tasks []*storage.Task, targetApplyID int64, engineProgress StatementIndex[engine.TableProgress], movedCopies []engine.MovedCopy, newState string) (int64, int64, int64, error) {
	var stoppedCount, skippedCount int64
	var applyID int64
	var refused []error
	copies := c.quarantineCopiesFor(nil)

	for _, task := range tasks {
		if targetApplyID > 0 && task.ApplyID != targetApplyID {
			continue
		}
		if applyID == 0 && task.ApplyID > 0 {
			applyID = task.ApplyID
		}
		if state.IsTerminalTaskState(task.State) {
			skippedCount++
			continue
		}

		// Mark as STOPPED — even if Spirit reports per-table IsComplete.
		// IsComplete means "row copy done", NOT "cutover done". The re-plan
		// during Start() will detect which tables truly completed.
		if et, ok := engineProgress.ForTask(task); ok {
			applyTableProgress(task, et)
		}
		// A stop can cover several tasks, so each takes the copies of its own
		// table, as a grouped poll's tasks do.
		c.recordTaskMovedCopies(c.logger, task, movedCopies, true)
		// A DROP whose copy the snapshot did not name, or that settles with no
		// snapshot at all, takes it from the quarantine.
		if err := copies.recordOn(ctx, task, newState); err != nil {
			c.logger.Error("failed to read the copy a DROP moved; the task keeps its previous state",
				append(task.LogAttrs(), "target_state", newState, "error", err)...)
			refused = append(refused, err)
			continue
		}

		if err := c.persistTaskStateTransition(ctx, task, task.ApplyID, newState,
			fmt.Sprintf("Task %s %s", task.TaskIdentifier, newState)); err != nil {
			c.logger.Error("failed to settle task during control operation; the task keeps its previous state",
				append(task.LogAttrs(), "target_state", newState, "error", err)...)
			refused = append(refused, err)
			continue
		}
		if err := copies.afterWrite(ctx, task); err != nil {
			c.logger.Error("settled a DROP task during a control operation but could not finish its settle on the target",
				append(task.LogAttrs(), "target_state", newState, "error", err)...)
		}

		stoppedCount++
	}

	if len(refused) > 0 {
		return stoppedCount, skippedCount, applyID, fmt.Errorf("failed to settle %d of %d tasks to %s: %w",
			len(refused), int64(len(refused))+stoppedCount, newState, errors.Join(refused...))
	}
	return stoppedCount, skippedCount, applyID, nil
}

// applyTableProgress copies one table's engine progress onto its task.
func applyTableProgress(task *storage.Task, et *engine.TableProgress) {
	task.RowsCopied = et.RowsCopied
	task.RowsTotal = et.RowsTotal
	task.ProgressPercent = et.Progress
	task.ETASeconds = int(et.ETASeconds)
	task.ChecksumRowsChecked = et.ChecksumRowsChecked
	task.ChecksumRowsTotal = et.ChecksumRowsTotal
}

// firstFailedTaskError returns an apply-level failure reason derived from task
// rows: the first failed task that recorded an error message, preferring
// hard-failed tasks over retryable ones. Returns "" when no failed task
// recorded a reason.
func firstFailedTaskError(tasks []*storage.Task) string {
	for _, failedState := range []string{state.Task.Failed, state.Task.FailedRetryable} {
		for _, task := range tasks {
			if state.IsState(task.State, failedState) && task.ErrorMessage != "" {
				return presentation.TaskFailedReason(task)
			}
		}
	}
	return ""
}

// ensureApplyFailureMessage derives the apply's failure reason from the failed
// task rows when the apply has resolved to a failure state but still carries no
// message. Under on_failure=continue the rollout projection can resolve the
// apply to failed/failed_retryable because of a sibling operation while the
// finishing operation's own engine result is non-failed, so the per-operation
// engine message is not always available. An ErrorMessage already on the apply
// is authoritative and left untouched.
func ensureApplyFailureMessage(apply *storage.Apply, tasks []*storage.Task) {
	if apply.ErrorMessage != "" {
		return
	}
	if !state.IsState(apply.State, state.Apply.Failed) && !state.IsState(apply.State, state.Apply.FailedRetryable) {
		return
	}
	if msg := firstFailedTaskError(tasks); msg != "" {
		apply.ErrorMessage = msg
	}
}

// handleStopAllTasksTerminal handles the edge case where stop is requested but
// every targeted task is already in a terminal state (completed, failed,
// cancelled, or reverted). The apply row may still be non-terminal — e.g., a
// driver exited after finalizing task rows but before the apply row — so the
// apply's final state is derived from its task states rather than assumed.
// A failed task must surface as a failed apply, never as a completed one, and
// its failure reason is propagated so operators can triage from the apply
// record. An ErrorMessage already on the apply is authoritative and kept.
//
// Fails closed when the apply still owns active tasks this client could not
// see, or when storage returns no tasks at all for an apply whose tasks the
// stop just found finished, because recording an outcome over either would
// leave work unaccounted for under a finished apply. The error leaves the
// durable stop request pending, so a later drive retries it and it resolves
// once the apply's other tasks finish. An apply that another writer finishes
// between this read and the write keeps the outcome that writer recorded, and
// the stop is accepted against it.
func (c *LocalClient) handleStopAllTasksTerminal(ctx context.Context, applyID int64, finishedTables int64, caller string) (*ternv1.StopResponse, error) {
	apply, err := c.storage.Applies().Get(ctx, applyID)
	if err != nil {
		return nil, fmt.Errorf("load apply %d after stop found all tasks terminal: %w", applyID, err)
	}
	if apply == nil {
		return nil, fmt.Errorf("load apply %d after stop found all tasks terminal: %w", applyID, storage.ErrApplyNotFound)
	}

	// A multi-operation drive owns only its operation. Its tasks already carry
	// the outcome, and the operator derives the operation row from them and
	// projects the parent, so the parent write is the operator's to make. A
	// direct write here fails closed under the operation-only lease and would
	// turn an accepted stop into a drive error the claim loop re-runs forever.
	if suppressParentApplyWrites(ctx) {
		c.logger.Info("stop found all tasks terminal; operation drive leaves the apply outcome to the operator's projection",
			append(apply.LogAttrs(), "finished_tables", finishedTables, "requested_by", caller)...)
		return &ternv1.StopResponse{Accepted: true, SkippedCount: finishedTables}, nil
	}

	if !state.IsTerminalApplyState(apply.State) {
		tasks, err := c.storage.Tasks().GetByApplyID(ctx, applyID)
		if err != nil {
			return nil, fmt.Errorf("load tasks for apply %s to derive final state: %w", apply.ApplyIdentifier, err)
		}
		if len(tasks) == 0 {
			c.logger.Warn("stop found every targeted task terminal, but storage returned no tasks for the apply; failing closed rather than deriving an outcome from nothing",
				append(apply.LogAttrs(), "finished_tables", finishedTables, "requested_by", caller, "client_database", c.config.Database)...)
			return nil, fmt.Errorf("stop cannot settle apply %s: storage returned no tasks for it after the stop found %d finished tables", apply.ApplyIdentifier, finishedTables)
		}
		// The derived state cannot be the guard: it ranks a stopped, failed,
		// or cancelled task above a running one, so a sibling still running
		// on another database would hide behind a finished-looking outcome.
		if unfinished := firstUnfinishedTask(tasks); unfinished != nil {
			c.logger.Warn("stop found every targeted task terminal, but another of the apply's tasks is unfinished; failing closed rather than recording an outcome over active task work",
				append(apply.LogAttrs(), "task_id", unfinished.TaskIdentifier, "task_database", unfinished.Database, "task_state", unfinished.State, "task_count", len(tasks), "client_database", c.config.Database, "requested_by", caller)...)
			return nil, fmt.Errorf("stop cannot settle apply %s: task %s on database %s is %s, not finished or stopped", apply.ApplyIdentifier, unfinished.TaskIdentifier, unfinished.Database, unfinished.State)
		}
		derivedState := state.DeriveApplyState(taskStates(tasks))
		oldState := apply.State
		now := time.Now()
		apply.State = derivedState
		if state.IsState(derivedState, state.Apply.Failed) && apply.ErrorMessage == "" {
			apply.ErrorMessage = firstFailedTaskError(tasks)
		}
		apply.CompletedAt = &now
		apply.UpdatedAt = now
		if err := c.storage.Applies().Update(ctx, apply); err != nil {
			if !anotherWriterFinishedTheApply(err) {
				return nil, fmt.Errorf("update apply %s to derived state %s: %w", apply.ApplyIdentifier, derivedState, err)
			}
			return c.acceptStopOverFinishedApply(ctx, apply, finishedTables, caller, err)
		}
		adjustActiveAppliesForTransition(ctx, apply, oldState)

		c.logger.Info("stop found all tasks terminal; apply state derived from tasks",
			append(apply.LogAttrs(), "old_state", oldState, "finished_tables", finishedTables, "requested_by", caller)...)
		c.logApplyEvent(ctx, applyID, nil, storage.LogLevelInfo, storage.LogEventStateTransition, storage.LogSourceSchemaBot,
			fmt.Sprintf("All tasks were terminal before stop took effect. Apply state derived from tasks: %s", derivedState), oldState, derivedState)
	}

	return stopAlreadyFinishedResponse(apply.State, finishedTables), nil
}

// firstUnfinishedTask returns the first task that is neither terminal nor
// stopped, or nil when every task is. Only then has the apply no task work
// left that an outcome recorded now would strand.
func firstUnfinishedTask(tasks []*storage.Task) *storage.Task {
	for _, task := range tasks {
		if !state.IsTerminalTaskState(task.State) && !state.IsState(task.State, state.Task.Stopped) {
			return task
		}
	}
	return nil
}

// anotherWriterFinishedTheApply reports whether storage refused a stop's apply
// write because the apply finished first. Both refusals mean the same thing
// here: a settled outcome refuses a different settled outcome, and refuses a
// stopped one as a reopen. The stop never writes an active state, so a reopen
// refusal cannot mean anything else.
func anotherWriterFinishedTheApply(err error) bool {
	return errors.Is(err, storage.ErrApplyOutcomeSettled) || errors.Is(err, storage.ErrApplyReopenRefused)
}

// acceptStopOverFinishedApply answers a stop whose apply write was refused
// because another writer finished the apply first. The recorded outcome stands
// and the stop is accepted, so its durable request completes instead of
// retrying against an outcome that can no longer change. A reloaded apply that
// is still active contradicts the refusal, so the refusal is returned instead.
func (c *LocalClient) acceptStopOverFinishedApply(ctx context.Context, apply *storage.Apply, skippedCount int64, caller string, refusal error) (*ternv1.StopResponse, error) {
	current, err := c.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("reload apply %s after stop lost the race to finish it: %w", apply.ApplyIdentifier, err)
	}
	if current == nil {
		return nil, fmt.Errorf("reload apply %s after stop lost the race to finish it: %w", apply.ApplyIdentifier, storage.ErrApplyNotFound)
	}
	if !state.IsTerminalApplyState(current.State) {
		c.logger.Warn("storage refused the stop's apply write as already finished, but the reloaded apply is still active; returning the refusal",
			append(current.LogAttrs(), "skipped_count", skippedCount, "requested_by", caller, "refusal", refusal)...)
		return nil, fmt.Errorf("update apply %s after stop: %w", apply.ApplyIdentifier, refusal)
	}
	c.logger.Info("stop arrived after the apply finished; keeping the recorded outcome",
		append(current.LogAttrs(), "skipped_count", skippedCount, "requested_by", caller, "refusal", refusal)...)
	return stopAlreadyFinishedResponse(current.State, skippedCount), nil
}

func stopAlreadyFinishedResponse(finishedState string, skippedCount int64) *ternv1.StopResponse {
	return &ternv1.StopResponse{
		Accepted:     true,
		ErrorMessage: fmt.Sprintf("Schema change already %s", finishedState),
		StoppedCount: 0,
		SkippedCount: skippedCount,
	}
}

// settleCancelAllTasksTerminal handles a cancel that found every targeted task
// already terminal. The cancel stopped no work, so the apply records what its
// tasks did rather than cancelled: a driver that finished its tasks but had not
// yet written the apply row must not lose a completed outcome to a cancel that
// arrived in between, since the settled cancelled row would then refuse the
// driver's own completed write. An apply that already settled keeps its
// outcome. Fails closed when the apply still owns unfinished tasks this client
// could not see, because settling the apply over them would abandon live work.
func (c *LocalClient) settleCancelAllTasksTerminal(ctx context.Context, applyID int64, finishedTables int64, caller string) (*ternv1.CancelResponse, error) {
	apply, err := c.storage.Applies().Get(ctx, applyID)
	if err != nil {
		return nil, fmt.Errorf("load apply %d after cancel found all tasks terminal: %w", applyID, err)
	}
	if apply == nil {
		return nil, fmt.Errorf("load apply %d after cancel found all tasks terminal: %w", applyID, storage.ErrApplyNotFound)
	}
	if state.IsState(apply.State, state.SettledApplyStates...) {
		c.logger.Info("cancel found all tasks terminal and the apply already settled; keeping its outcome",
			append(apply.LogAttrs(), "finished_tables", finishedTables, "requested_by", caller)...)
		return cancelAlreadySettledResponse(apply.State, finishedTables), nil
	}

	// A multi-operation drive owns only its operation. Its tasks already carry
	// the outcome, and the operator derives the operation row from them and
	// projects the parent, so the parent write is the operator's to make. A
	// direct write here fails closed under the operation-only lease and would
	// turn an accepted cancel into a drive error the claim loop re-runs forever.
	// The durable request stays pending until the projection resolves the
	// stored apply.
	if suppressParentApplyWrites(ctx) {
		c.logger.Info("cancel found all tasks terminal; operation drive leaves the apply outcome to the operator's projection",
			append(apply.LogAttrs(), "finished_tables", finishedTables, "requested_by", caller)...)
		return &ternv1.CancelResponse{Accepted: true, SkippedCount: finishedTables}, nil
	}

	tasks, err := c.storage.Tasks().GetByApplyID(ctx, applyID)
	if err != nil {
		return nil, fmt.Errorf("load tasks for apply %s to derive its outcome after cancel: %w", apply.ApplyIdentifier, err)
	}
	derivedState := state.DeriveApplyState(taskStates(tasks))
	if !state.IsState(derivedState, state.SettledApplyStates...) {
		c.logger.Warn("cancel found every targeted task terminal, but the apply's tasks do not settle it; failing closed rather than settling over unfinished task work",
			append(apply.LogAttrs(), "derived_state", derivedState, "task_count", len(tasks), "client_database", c.config.Database)...)
		return nil, fmt.Errorf("cancel cannot settle apply %s: its tasks derive %s, not a finished outcome", apply.ApplyIdentifier, derivedState)
	}

	oldState := apply.State
	now := time.Now()
	apply.State = derivedState
	if state.IsState(derivedState, state.Apply.Failed) && apply.ErrorMessage == "" {
		apply.ErrorMessage = firstFailedTaskError(tasks)
	}
	apply.CompletedAt = &now
	apply.UpdatedAt = now
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		if !errors.Is(err, storage.ErrApplyOutcomeSettled) {
			return nil, fmt.Errorf("update apply %s to derived state %s after cancel: %w", apply.ApplyIdentifier, derivedState, err)
		}
		return c.acceptCancelOverSettledApply(ctx, apply, finishedTables, caller, err)
	}
	adjustActiveAppliesForTransition(ctx, apply, oldState)

	c.logger.Info("cancel found all tasks terminal; apply state derived from tasks",
		append(apply.LogAttrs(), "old_state", oldState, "finished_tables", finishedTables, "requested_by", caller)...)
	c.logApplyEvent(ctx, applyID, nil, storage.LogLevelInfo, storage.LogEventStateTransition, storage.LogSourceSchemaBot,
		fmt.Sprintf("All tasks were terminal before cancel took effect. Apply state derived from tasks: %s", derivedState), oldState, derivedState)
	return cancelAlreadySettledResponse(derivedState, finishedTables), nil
}

// acceptCancelOverSettledApply answers a cancel whose apply write was refused
// because another writer settled the apply first. The recorded outcome stands
// and the cancel is accepted, so its durable request completes instead of
// retrying against an outcome that can no longer change.
func (c *LocalClient) acceptCancelOverSettledApply(ctx context.Context, apply *storage.Apply, skippedCount int64, caller string, refusal error) (*ternv1.CancelResponse, error) {
	current, err := c.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("reload apply %s after cancel lost the race to settle it: %w", apply.ApplyIdentifier, err)
	}
	if current == nil {
		return nil, fmt.Errorf("reload apply %s after cancel lost the race to settle it: %w", apply.ApplyIdentifier, storage.ErrApplyNotFound)
	}
	c.logger.Info("cancel arrived after the apply settled; keeping the recorded outcome",
		append(current.LogAttrs(), "skipped_count", skippedCount, "requested_by", caller, "refusal", refusal)...)
	return cancelAlreadySettledResponse(current.State, skippedCount), nil
}

func cancelAlreadySettledResponse(settledState string, skippedCount int64) *ternv1.CancelResponse {
	return &ternv1.CancelResponse{
		Accepted:     true,
		ErrorMessage: fmt.Sprintf("Schema change already %s", settledState),
		SkippedCount: skippedCount,
	}
}

// leaveApplyRowToProjection records that a stop or cancel which reached this
// apply's tasks leaves the apply row alone. The drive consuming it holds only
// its operation's lease, and under that lease the apply row belongs to the
// apply-state projection, which storage enforces by refusing the write. The
// tasks already record the outcome, each drive settles its own operation from
// its tasks as it returns, and the projection settles the apply from those
// operations and completes the durable request.
func (c *LocalClient) leaveApplyRowToProjection(apply *storage.Apply, opLease storage.OperationLease, taskState string) {
	attrs := []any{"apply_operation_id", opLease.OperationID, "task_state", taskState}
	if apply != nil {
		attrs = append(apply.LogAttrs(), attrs...)
	}
	c.logger.Info("control request recorded on the apply's tasks; the apply-state projection settles the apply row this operation-scoped drive does not own", attrs...)
}

// operationShareOfTasks narrows a stop or cancel to the tasks the consuming
// drive's lease covers. A drive holding only its operation's lease stops,
// records, and reclaims its own operation's work: storage refuses its writes
// to any other operation's tasks. The durable request stays pending until the
// apply resolves, so each sibling operation's drive consumes it at its next
// checkpoint and does the same for its own tasks under its own lease. A drive
// holding the apply lease covers every task, and its tasks are returned as is.
func (c *LocalClient) operationShareOfTasks(ctx context.Context, tasks []*storage.Task, apply *storage.Apply, operation string) []*storage.Task {
	opLease, operationScoped := operationLeaseOnlyDrive(ctx)
	if !operationScoped {
		return tasks
	}
	own := make([]*storage.Task, 0, len(tasks))
	var siblings int
	for _, task := range tasks {
		if task.ApplyOperationID != nil && *task.ApplyOperationID == opLease.OperationID {
			own = append(own, task)
			continue
		}
		if task.ApplyID == opLease.ApplyID {
			siblings++
		}
	}
	if siblings > 0 {
		attrs := []any{"apply_operation_id", opLease.OperationID, "operation", operation, "own_tasks", len(own), "sibling_tasks", siblings}
		if apply != nil {
			attrs = append(apply.LogAttrs(), attrs...)
		}
		c.logger.Info("operation-scoped drive takes the control request for its own operation's tasks; each sibling operation's drive consumes the pending request for its own", attrs...)
	}
	return own
}

// wakeDriveForControl cancels the drive the handle was taken from, so it
// stops iterating once a stop or cancel reaches its engine work, with cause as
// the drive context's cause.
//
// A drive holding only its operation's lease consumed the request at one of
// its own checkpoints and stands down by its return, so there is no other
// drive of its share to wake. The client's current drive may then be a sibling
// operation's, and woken it would hand its operation back without recording
// the request, leaving the operation under a lease nobody renews until it goes
// stale. Left running, that drive consumes the request at its next checkpoint
// and settles its own operation.
func (c *LocalClient) wakeDriveForControl(ctx context.Context, handle applyCancelHandle, cause error, apply *storage.Apply, operation string) {
	if opLease, operationScoped := operationLeaseOnlyDrive(ctx); operationScoped {
		attrs := []any{"apply_operation_id", opLease.OperationID, "operation", operation}
		if apply != nil {
			attrs = append(apply.LogAttrs(), attrs...)
		}
		c.logger.Info("operation-scoped drive consumed the control request at its own checkpoint; no other drive is woken", attrs...)
		return
	}
	c.cancelApplyHandle(handle, cause)
}

func (c *LocalClient) markApplyStopped(ctx context.Context, applyID int64) error {
	apply, err := c.storage.Applies().Get(ctx, applyID)
	if err != nil {
		return fmt.Errorf("load apply %d for stopped state: %w", applyID, err)
	}
	if apply == nil {
		return fmt.Errorf("load apply %d for stopped state: %w", applyID, storage.ErrApplyNotFound)
	}
	if state.IsTerminalApplyState(apply.State) && !state.IsState(apply.State, state.Apply.Stopped) {
		c.logger.Info("apply already terminal after stop, not marking stopped",
			"apply_id", apply.ApplyIdentifier,
			"state", apply.State)
		return nil
	}

	previousState := apply.State
	apply.State = state.Apply.Stopped
	apply.CompletedAt = nil
	apply.UpdatedAt = time.Now()
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		return fmt.Errorf("mark apply %s stopped: %w", apply.ApplyIdentifier, err)
	}
	adjustActiveAppliesForTransition(ctx, apply, previousState)
	return nil
}

// markApplyCancelled sets the apply to cancelled. Called by Stop() for Vitess
// databases where cancelling the deploy request is permanent. This runs before
// the apply goroutine sees the context cancellation, so failApplyWithTasks
// will find the apply already terminal and leave it alone.
func (c *LocalClient) markApplyCancelled(ctx context.Context, applyID int64) error {
	apply, err := c.storage.Applies().Get(ctx, applyID)
	if err != nil {
		return fmt.Errorf("load apply %d for cancelled state: %w", applyID, err)
	}
	if apply == nil {
		return fmt.Errorf("load apply %d for cancelled state: %w", applyID, storage.ErrApplyNotFound)
	}
	// A revert-phase apply has cut over and its outcome is owned by the engine's
	// revert or skip-revert; recording it cancelled would settle storage while
	// the provider keeps working. The control gates reject stop/cancel before
	// reaching here — this backstop keeps any other path fail-closed.
	if applyInRevertPhase(apply) {
		c.logger.Warn("refusing to mark revert-phase apply cancelled; the in-flight revert phase owns the outcome",
			apply.LogAttrs()...)
		return fmt.Errorf("mark apply %s cancelled: %s", apply.ApplyIdentifier, revertPhaseControlRejectionMessage(apply.ApplyIdentifier, apply.State))
	}
	now := time.Now()
	previousState := apply.State
	apply.State = state.Apply.Cancelled
	apply.CompletedAt = &now
	apply.UpdatedAt = now
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		return fmt.Errorf("mark apply %s cancelled: %w", apply.ApplyIdentifier, err)
	}
	adjustActiveAppliesForTransition(ctx, apply, previousState)
	return nil
}

// settleTaskCompletedOnEngine records one task completed after the engine
// rejected a stop or cancel because the task's schema change had already
// completed. A DROP's copy is read from the quarantine first (see
// quarantineCopies), since no poll follows to report it.
//
// The completed state must durably land before the settle proceeds: resolving
// the durable control request and terminalizing the apply over a refused write
// — e.g. a lease-guarded update that lost to a peer driver — would record the
// settle as done while the task row durably stays non-terminal. Failing the
// settle keeps the request pending so a later claim redoes it under a current
// lease.
func (c *LocalClient) settleTaskCompletedOnEngine(ctx context.Context, task *storage.Task, operation string, now time.Time, copies *quarantineCopies) error {
	if err := copies.recordOn(ctx, task, state.Task.Completed); err != nil {
		return fmt.Errorf("settle task %s completed after the engine rejected the %s as already completed: %w", task.TaskIdentifier, operation, err)
	}
	task.ProgressPercent = 100
	task.CompletedAt = &now
	if err := c.persistTaskStateTransition(ctx, task, task.ApplyID, state.Task.Completed,
		fmt.Sprintf("Task %s completed on the engine before the %s took effect", task.TaskIdentifier, operation)); err != nil {
		return fmt.Errorf("settle task %s completed after the engine rejected the %s as already completed: %w", task.TaskIdentifier, operation, err)
	}
	if err := copies.afterWrite(ctx, task); err != nil {
		c.logger.Error("completed a DROP task the engine reported already completed but could not finish its settle on the target",
			append(task.LogAttrs(), "operation", operation, "error", err)...)
	}
	return nil
}

// settleControlForCompletedEngineChange terminalizes a stop or cancel that the
// engine rejected because the schema change had already completed on its
// backend before the operation arrived. The backend's terminal outcome is
// authoritative: the change is live on the target, so the targeted tasks that
// started settle to completed — recording them stopped or cancelled would
// misrepresent a schema change that actually landed. A task that never started
// ran no SQL, so the engine's completion is not its outcome: it stays queued
// and the count of such tasks is returned, for the caller to apply the stop or
// cancel to them. Only with none queued does the apply settle completed, so
// the accepted settle lets the durable control request resolve and the
// operator's claim loop stops re-running an operation the engine will reject
// forever. Returns the number of targeted tasks that were already terminal and
// the number still queued. An apply already in a non-resumable terminal state
// keeps its outcome. operation names the rejected verb ("stop" or "cancel")
// for logs and the apply event.
func (c *LocalClient) settleControlForCompletedEngineChange(ctx context.Context, operation string, tasks []*storage.Task, targetApplyID int64, targetApply *storage.Apply, caller string, rejection error) (skipped, queued int64, err error) {
	now := time.Now()
	var completedCount, skippedCount, queuedCount, applyID int64
	if targetApply != nil {
		applyID = targetApply.ID
	}
	copies := c.quarantineCopiesFor(targetApply)
	for _, task := range tasks {
		if targetApplyID > 0 && task.ApplyID != targetApplyID {
			continue
		}
		if applyID == 0 && task.ApplyID > 0 {
			applyID = task.ApplyID
		}
		if state.IsTerminalTaskState(task.State) {
			skippedCount++
			continue
		}
		if state.IsState(task.State, state.Task.Pending) {
			queuedCount++
			continue
		}
		if err := c.settleTaskCompletedOnEngine(ctx, task, operation, now, copies); err != nil {
			return 0, 0, err
		}
		completedCount++
	}
	if applyID == 0 {
		return 0, 0, fmt.Errorf("%s found the schema change already completed on the engine, but resolved no apply to settle: %w", operation, rejection)
	}
	if queuedCount > 0 {
		attrs := []any{"database", c.config.Database}
		if targetApply != nil {
			attrs = targetApply.LogAttrs()
		}
		c.logger.Info("engine rejected "+operation+" because the running step already completed; the step is recorded completed and the "+operation+" applies to the steps queued behind it",
			append(attrs,
				"requested_by", caller,
				"completed_task_count", completedCount,
				"queued_task_count", queuedCount,
				"error", rejection)...)
		return skippedCount, queuedCount, nil
	}
	// A multi-operation drive owns only its operation: the tasks settled above
	// carry the completed outcome, the operator derives the operation row from
	// them and projects the parent completed, so the parent write, apply event,
	// and terminal observer are the operator's to make — a direct write here
	// fails closed under the operation-only lease and would turn an accepted
	// settle into a drive error the claim loop re-runs forever.
	if suppressParentApplyWrites(ctx) {
		attrs := []any{"database", c.config.Database}
		if targetApply != nil {
			attrs = targetApply.LogAttrs()
		}
		c.logger.Info("engine rejected "+operation+" because the schema change already completed; operation drive settled its tasks and the operator projects the parent",
			append(attrs,
				"requested_by", caller,
				"completed_task_count", completedCount,
				"terminal_task_count", skippedCount,
				"error", rejection)...)
		return skippedCount, 0, nil
	}
	apply, err := c.storage.Applies().Get(ctx, applyID)
	if err != nil {
		return 0, 0, fmt.Errorf("load apply %d to settle %s for a completed schema change: %w", applyID, operation, err)
	}
	if apply == nil {
		return 0, 0, fmt.Errorf("load apply %d to settle %s for a completed schema change: %w", applyID, operation, storage.ErrApplyNotFound)
	}
	if state.IsTerminalApplyState(apply.State) && !state.IsState(apply.State, state.Apply.Stopped) {
		c.logger.Info(operation+" found the schema change already completed on the engine and the apply already terminal; accepting without a state change",
			append(apply.LogAttrs(), "requested_by", caller)...)
		return skippedCount, 0, nil
	}
	previousState := apply.State
	apply.State = state.Apply.Completed
	apply.CompletedAt = &now
	apply.UpdatedAt = now
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		return 0, 0, fmt.Errorf("mark apply %s completed after %s found the schema change already completed on the engine: %w", apply.ApplyIdentifier, operation, err)
	}
	adjustActiveAppliesForTransition(ctx, apply, previousState)
	c.logger.Warn("engine rejected "+operation+" because the schema change already completed; apply settled as completed",
		append(apply.LogAttrs(), "requested_by", caller, "previous_state", previousState, "error", rejection)...)
	eventMsg := fmt.Sprintf("%s arrived after the schema change completed on the engine, so the apply is recorded as completed (%d tasks completed, %d already terminal)",
		capitalizeControlVerb(operation), completedCount, skippedCount)
	if caller != "" {
		eventMsg += callerApplyLogSuffix(caller)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStateTransition, storage.LogSourceSchemaBot,
		eventMsg, previousState, state.Apply.Completed)
	// Settle the cancel the completed schema change outran before the summary is
	// posted: the terminal comment renders the command-not-applied notice from
	// the stored request, so a request still pending here posts a summary that
	// says nothing about the command the operator issued.
	if err := SettlePendingCancelForResolvedApply(ctx, c.storage, c.logger, apply); err != nil {
		return 0, 0, fmt.Errorf("settle the pending cancel the completed schema change outran for apply %s: %w", apply.ApplyIdentifier, err)
	}
	c.notifyTerminalObserver(ctx, apply, tasks)
	return skippedCount, 0, nil
}

// notifyTerminalAfterCancel delivers the terminal notification for an apply a
// cancel just settled. A cancel resolves the apply directly to a terminal state
// and surfaces through the terminal summary, and the cancel path is the writer
// that moved it there, so it owes the summary and Check Run refresh, the same
// as the task-less cancel path and a failed drive do. The drive it woke cannot
// deliver them: the cancel cancelled the drive's context, so the drive hands
// the apply back without finalizing it. An observer held by a drive in another
// process is delivered by that drive's finalization, which finds the apply
// already terminal; the summary-marker claim keeps the two exactly-once. When
// the reload fails the apply stays terminal and summary reconciliation posts
// what this could not.
func (c *LocalClient) notifyTerminalAfterCancel(ctx context.Context, applyID int64, target *storage.Apply) {
	if c.getObserver(applyID) == nil {
		c.logger.Debug("cancel settled an apply this process holds no observer for; the drive that holds it delivers the terminal summary",
			c.cancelTargetLogAttrs(target)...)
		return
	}
	apply, err := c.storage.Applies().Get(ctx, applyID)
	if err != nil {
		c.logger.Warn("cancel settled the apply but could not reload it to post the terminal summary; summary reconciliation posts it",
			append(c.cancelTargetLogAttrs(target), "error", err)...)
		return
	}
	if apply == nil {
		c.logger.Warn("cancel settled an apply that could not be found on reload; no terminal summary is posted",
			c.cancelTargetLogAttrs(target)...)
		return
	}
	if !state.IsState(apply.State, state.Apply.Cancelled) {
		c.logger.Warn("cancel settled the apply's tasks but the stored apply is not cancelled; no terminal summary is posted from the cancel path",
			apply.LogAttrs()...)
		return
	}
	tasks, err := c.storage.Tasks().GetByApplyID(ctx, applyID)
	if err != nil {
		c.logger.Warn("could not load tasks for the terminal summary after cancel; notifying without them",
			append(apply.LogAttrs(), "error", err)...)
		tasks = nil
	}
	c.notifyTerminalObserver(ctx, apply, tasks)
}

// cancelTargetLogAttrs returns the triage attributes of the apply a cancel
// resolved, or the database alone when it resolved none.
func (c *LocalClient) cancelTargetLogAttrs(target *storage.Apply) []any {
	if target == nil {
		return []any{"database", c.config.Database}
	}
	return target.LogAttrs()
}

// capitalizeControlVerb upper-cases the first letter of a control verb for use
// at the start of an operator-facing apply event message.
func capitalizeControlVerb(operation string) string {
	if operation == "" {
		return operation
	}
	return strings.ToUpper(operation[:1]) + operation[1:]
}

// controlSetup resolves the task, credentials, and engine for a revert-window
// control operation on the apply the request names. Returns an error if the
// apply does not exist, belongs to another environment, has no active task, or
// no engine is configured.
func (c *LocalClient) controlSetup(ctx context.Context, applyID, environment, operation string) (*storage.Task, *engine.Credentials, engine.Engine, error) {
	task, err := c.activeTaskForControlApply(ctx, applyID, environment, operation)
	if err != nil {
		return nil, nil, nil, err
	}
	eng := c.getEngine()
	if eng == nil {
		return nil, nil, nil, fmt.Errorf("no engine configured for type: %s", c.config.Type)
	}
	creds, err := c.credentialsForTask(task)
	if err != nil {
		return nil, nil, nil, err
	}
	return task, creds, eng, nil
}

// activeTaskForControlApply returns the first non-terminal task of the apply a
// control request names. The apply is the unit a control acts on: the tasks of
// one database are shared by every environment's client, so a request must
// resolve through its apply and confirm the apply belongs to the environment
// the request was issued for, never through the database's newest active task.
func (c *LocalClient) activeTaskForControlApply(ctx context.Context, applyID, environment, operation string) (*storage.Task, error) {
	if applyID == "" {
		return nil, fmt.Errorf("%s requires an apply id", operation)
	}
	apply, err := c.resolveControlApply(ctx, applyID, operation)
	if err != nil {
		return nil, err
	}
	if apply.Environment != environment {
		c.logger.Warn(operation+" rejected because the apply belongs to another environment",
			append(apply.LogAttrs(), "requested_environment", environment)...)
		return nil, fmt.Errorf("apply %s belongs to environment %q, not %q", apply.ApplyIdentifier, apply.Environment, environment)
	}
	tasks, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("get tasks of apply %s before %s: %w", apply.ApplyIdentifier, operation, err)
	}
	for _, t := range tasks {
		if !state.IsTerminalTaskState(t.State) {
			return t, nil
		}
	}
	return nil, fmt.Errorf("no active schema change for apply %s", apply.ApplyIdentifier)
}

// buildControlRequest creates a ControlRequest with persisted engine resume data.
// Stored resume state is loaded for every database type: an engine that
// addresses remote work (a deploy request) needs it to reach that work, and an
// engine that keys control on in-process or database-side state ignores it.
// Whether an operation may proceed without one is the engine's call, made
// through the ControlResumeValidator gate below — engines own validation of
// opaque ResumeState.Metadata before control calls.
func (c *LocalClient) buildControlRequest(ctx context.Context, task *storage.Task, creds *engine.Credentials, eng engine.Engine, operation engine.ControlOperation) (*engine.ControlRequest, error) {
	resumeState, err := c.taskEngineResumeState(ctx, task, string(operation))
	if err != nil {
		return nil, fmt.Errorf("load engine resume state for %s of task %s: %w", operation, task.TaskIdentifier, err)
	}
	req := &engine.ControlRequest{
		Database:    c.config.Database,
		Credentials: creds,
		ResumeState: resumeState,
	}
	if validator, ok := eng.(engine.ControlResumeValidator); ok {
		if err := validator.ValidateControlResumeState(operation, req.ResumeState); err != nil {
			return nil, fmt.Errorf("validate %s resume state for task %s: %w", operation, task.TaskIdentifier, err)
		}
	}
	return req, nil
}

// loadStoredEngineResumeState returns the persisted engine resume state for
// the task's apply operation, or nil when none was ever persisted. Only a
// storage read failure is an error: a task without an apply operation and an
// operation without a stored row are both legitimate nothing-persisted shapes,
// because an engine that reattaches through in-process or database-side state
// never persists one. The purpose names the request being built, so a log line
// says which engine call went out without resume state.
func (c *LocalClient) loadStoredEngineResumeState(ctx context.Context, task *storage.Task, purpose string) (*engine.ResumeState, error) {
	operationID, err := applyOperationIDForTask(task)
	if err != nil {
		c.logger.Debug("task has no apply operation to hold persisted engine resume state; the engine request goes out without one",
			append(task.LogAttrs(), "purpose", purpose, "reason", err.Error())...)
		return nil, nil
	}
	stored, err := c.loadEngineResumeStateForOperation(ctx, operationID)
	if errors.Is(err, storage.ErrEngineResumeStateNotFound) {
		c.logger.Debug("no persisted engine resume state for the task's apply operation; the engine request goes out without one",
			append(task.LogAttrs(), "purpose", purpose, "apply_operation_id", operationID)...)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load persisted engine resume state for apply operation %d: %w", operationID, err)
	}
	return stored, nil
}

// taskEngineResumeState is the resume state a control or progress request for
// task carries, so the request addresses the work the task's drive started:
// the state persisted on the task's apply operation, or, when the engine
// persisted none for a task driven on its own, the identity that drive sent
// with the task's Apply call. An engine that echoes that identity back
// persists nothing and keys its in-process tracking on it, so a request
// without it names no work, and the engine answers that nothing runs while
// the task's build is still running. A grouped drive sends its own context,
// so a task it drives keeps whatever was persisted. Whether the drive groups
// is read from the cutover decision it acts on, which includes a deferral it
// makes on its own at a cutover barrier, not only the operator's option.
func (c *LocalClient) taskEngineResumeState(ctx context.Context, task *storage.Task, purpose string) (*engine.ResumeState, error) {
	stored, err := c.loadStoredEngineResumeState(ctx, task, purpose)
	if err != nil {
		return nil, err
	}
	if stored != nil {
		return stored, nil
	}
	apply, err := c.storage.Applies().Get(ctx, task.ApplyID)
	if err != nil {
		return nil, fmt.Errorf("load the apply of task %s to address its engine work for %s: %w", task.TaskIdentifier, purpose, err)
	}
	if apply == nil {
		return nil, fmt.Errorf("the apply of task %s does not exist. Its engine work cannot be addressed for %s", task.TaskIdentifier, purpose)
	}
	deferCutover, err := c.taskDriveDefersCutover(ctx, apply, task)
	if err != nil {
		return nil, fmt.Errorf("decide how task %s is driven to address its engine work for %s: %w", task.TaskIdentifier, purpose, err)
	}
	if storage.GroupsEngineExecution(apply.DatabaseType, deferCutover) {
		c.logger.Debug("grouped apply persisted no engine resume state; the engine request goes out without one",
			append(task.LogAttrs(), "purpose", purpose)...)
		return nil, nil
	}
	return sequentialDriveResumeState(task), nil
}

// taskDriveDefersCutover reports the cutover decision the drive of task acts
// on: the operator's --defer-cutover, or the deferral an operation makes on
// its own when it parks at a cutover barrier (see effectiveCopyDriveOptions).
func (c *LocalClient) taskDriveDefersCutover(ctx context.Context, apply *storage.Apply, task *storage.Task) (bool, error) {
	if apply.GetOptions().DeferCutover {
		return true, nil
	}
	if !groupingFollowsCutoverDecision(apply.DatabaseType) {
		// The engine groups, or never groups, whatever the drive decides
		// about cutover, so the decision needs no read.
		return false, nil
	}
	if task.ApplyOperationID == nil {
		// Only an operation parks at a cutover barrier, so a task outside
		// one runs on the operator's option alone.
		return false, nil
	}
	store := c.storage.ApplyOperations()
	if store == nil {
		return false, fmt.Errorf("apply operation store is not configured")
	}
	operations, err := store.ListByApply(ctx, apply.ID)
	if err != nil {
		return false, fmt.Errorf("list apply operations of apply %s: %w", apply.ApplyIdentifier, err)
	}
	operation, err := taskOperation(task, operations)
	if err != nil {
		return false, fmt.Errorf("apply %s: %w", apply.ApplyIdentifier, err)
	}
	return effectiveCopyDriveOptions(apply, len(operations) > 1, operation).DeferCutover, nil
}

// groupingFollowsCutoverDecision reports whether a drive of databaseType
// groups its tasks only when it defers cutover.
func groupingFollowsCutoverDecision(databaseType string) bool {
	return storage.GroupsEngineExecution(databaseType, true) != storage.GroupsEngineExecution(databaseType, false)
}

// taskOperation returns the apply operation task names among operations. A
// task naming an operation the apply does not have is an error.
func taskOperation(task *storage.Task, operations []*storage.ApplyOperation) (*storage.ApplyOperation, error) {
	for _, operation := range operations {
		if operation.ID == *task.ApplyOperationID {
			return operation, nil
		}
	}
	return nil, fmt.Errorf("task %s names apply operation %d, which the apply does not have", task.TaskIdentifier, *task.ApplyOperationID)
}

// sequentialDriveResumeState is the resume state a sequential drive sends with
// task's Apply call, and so the identity its engine work is tracked under.
func sequentialDriveResumeState(task *storage.Task) *engine.ResumeState {
	return &engine.ResumeState{MigrationContext: task.TaskIdentifier}
}

// Revert reverts a completed schema change during the revert window.
func (c *LocalClient) Revert(ctx context.Context, req *ternv1.RevertRequest) (*ternv1.RevertResponse, error) {
	task, creds, eng, err := c.controlSetup(ctx, req.ApplyId, req.Environment, "revert")
	if err != nil {
		return nil, err
	}

	controlReq, err := c.buildControlRequest(ctx, task, creds, eng, engine.ControlRevert)
	if err != nil {
		return nil, fmt.Errorf("build revert request for task %s: %w", task.TaskIdentifier, err)
	}
	c.logger.Info("sending revert request to engine", task.LogAttrs()...)
	result, err := eng.Revert(ctx, controlReq)
	if err != nil {
		if unsupported, ok := engine.AsUnsupportedOperation(err); ok {
			c.logDeclinedControlOperation(task, "revert", unsupported)
			return &ternv1.RevertResponse{Accepted: false, ErrorMessage: unsupported.Error()}, nil
		}
		return nil, fmt.Errorf("revert failed: %w", err)
	}
	if refusal, refused := c.engineControlRefusal(task, "revert", result); refused {
		return &ternv1.RevertResponse{Accepted: false, ErrorMessage: refusal}, nil
	}
	c.logger.Info("engine accepted the revert request", task.LogAttrs()...)
	return &ternv1.RevertResponse{Accepted: true}, nil
}

// SkipRevert skips the revert window and finalizes the schema change.
func (c *LocalClient) SkipRevert(ctx context.Context, req *ternv1.SkipRevertRequest) (*ternv1.SkipRevertResponse, error) {
	task, creds, eng, err := c.controlSetup(ctx, req.ApplyId, req.Environment, "skip-revert")
	if err != nil {
		return nil, err
	}

	controlReq, err := c.buildControlRequest(ctx, task, creds, eng, engine.ControlSkipRevert)
	if err != nil {
		return nil, fmt.Errorf("build skip-revert request for task %s: %w", task.TaskIdentifier, err)
	}
	c.logger.Info("sending skip-revert request to engine", task.LogAttrs()...)
	result, err := eng.SkipRevert(ctx, controlReq)
	if err != nil {
		if unsupported, ok := engine.AsUnsupportedOperation(err); ok {
			c.logDeclinedControlOperation(task, "skip-revert", unsupported)
			return &ternv1.SkipRevertResponse{Accepted: false, ErrorMessage: unsupported.Error()}, nil
		}
		return nil, fmt.Errorf("skip revert failed: %w", err)
	}
	if refusal, refused := c.engineControlRefusal(task, "skip-revert", result); refused {
		return &ternv1.SkipRevertResponse{Accepted: false, ErrorMessage: refusal}, nil
	}
	c.logger.Info("engine accepted the skip-revert request", task.LogAttrs()...)
	return &ternv1.SkipRevertResponse{Accepted: true}, nil
}

// engineControlRefusal reads the engine's answer to a revert-window control and
// returns the refusal reason when the engine did not accept it. A missing
// result is a refusal too: only an explicit acceptance lets the control be
// reported as accepted. The engine's own message is the reason when it gave
// one, so the caller and the durable control request resolve on it.
func (c *LocalClient) engineControlRefusal(task *storage.Task, operation string, result *engine.ControlResult) (string, bool) {
	reason, refused := controlResultRefusal(operation, result)
	switch {
	case !refused:
		return "", false
	case result == nil:
		c.logger.Warn("the engine returned no result for the control operation; it is reported as refused",
			append(task.LogAttrs(), "operation", operation)...)
	default:
		c.logger.Warn("the engine refused the control operation; it is reported as refused",
			append(task.LogAttrs(), "operation", operation, "error_message", reason)...)
	}
	return reason, true
}

// controlResultRefusal returns the refusal reason when an engine's answer to a
// revert-window control is not an acceptance: a missing result, or one the
// engine did not accept, carrying the engine's own message when it gave one.
// Every path that sends the control resolves the same answer on the same
// reason, whether the API sent it or the drive did.
func controlResultRefusal(operation string, result *engine.ControlResult) (string, bool) {
	if result == nil {
		return fmt.Sprintf("the engine returned no result for the %s", operation), true
	}
	if !result.Accepted {
		if result.Message != "" {
			return result.Message, true
		}
		return fmt.Sprintf("the engine did not accept the %s", operation), true
	}
	return "", false
}

// logDeclinedControlOperation records an engine declining a control operation
// for its whole database type. The decline is returned to the caller as a
// refused response rather than an error, because an error is the one shape that
// cannot survive the RPC boundary: the gRPC server maps every error to a
// generic internal status, and the caller cannot tell a deterministic refusal
// from a transient failure, so it retries a request no retry can ever satisfy.
// A refusal carries its reason to both the immediate caller and the durable
// control request, which resolves on it.
func (c *LocalClient) logDeclinedControlOperation(task *storage.Task, operation string, err error) {
	c.logger.Warn("the engine does not support this control operation; refusing it so the request resolves instead of retrying",
		append(task.LogAttrs(), "operation", operation, "error", err)...)
}

// getActiveTaskForDatabase finds the newest non-terminal task for a database.
// The storage read already leaves out terminal tasks; the check here also
// skips a row whose stored state only reads as terminal once normalized.
func (c *LocalClient) getActiveTaskForDatabase(ctx context.Context, database string) (*storage.Task, error) {
	tasks, err := c.storage.Tasks().GetNonTerminalByDatabase(ctx, database)
	if err != nil {
		return nil, fmt.Errorf("get non-terminal tasks for database %s: %w", database, err)
	}

	for _, t := range tasks {
		if !state.IsTerminalTaskState(t.State) {
			return t, nil
		}
	}
	return nil, nil
}

// boundCutoverRequestTurn decides what the drive owning tasks does with a
// pending cutover request bound to operation boundID. take is true only for
// that operation's own drive while the operation is parked at the cutover.
// That drive completes the request without sending it again once the engine
// is already cutting the operation over. A sibling's drive leaves the request
// pending, or settles it once the operation it is for has ended, so the
// request never waits on a drive that no longer exists. The dispatcher picks
// the operation by naming it. The drive still re-checks the hold when it takes
// the request (storage CutoverBlocker, the rule the automatic cutover claim
// follows), because an earlier member can fail or stop between the request's
// acceptance and its consumption; a held request stays pending until the hold
// clears or the operation ends.
func (c *LocalClient) boundCutoverRequestTurn(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, controlReq *storage.ApplyControlRequest, boundID int64, logger *slog.Logger) (take bool, err error) {
	driveOperationID, err := applyOperationIDForTasks(tasks)
	if err != nil {
		logger.Warn("pending cutover request is bound to one operation but this drive's tasks do not name a single operation; leaving it for that operation's drive",
			"requested_by", controlRequestCaller(controlReq), "bound_operation_id", boundID, "error", err)
		return false, nil
	}
	store := c.storage.ApplyOperations()
	if store == nil {
		return false, fmt.Errorf("apply operation store is not configured")
	}
	if driveOperationID == boundID {
		if cutoverAlreadyTaken(tasks) {
			logger.Info("completing pending cutover request whose operation the engine is already cutting over",
				"requested_by", controlRequestCaller(controlReq), "bound_operation_id", boundID)
			return false, settlePendingControlRequestRevision(ctx, c.storage, logger, apply, controlReq, storage.ControlRequestCompleted, "")
		}
		if !tasksParkedAtCutover(tasks) {
			logger.Info("pending cutover request is waiting for its operation to park at the cutover",
				"requested_by", controlRequestCaller(controlReq), "bound_operation_id", boundID)
			return false, nil
		}
		blocker, err := store.CutoverBlocker(ctx, boundID)
		if err != nil {
			return false, fmt.Errorf("check the hold on apply_operation %d before taking the pending cutover of apply %s: %w", boundID, apply.ApplyIdentifier, err)
		}
		if blocker != nil {
			logger.Info("pending cutover request is held by an earlier member, so the request waits until that member completes or recovers, or this operation ends",
				"requested_by", controlRequestCaller(controlReq), "bound_operation_id", boundID,
				"blocking_operation_id", blocker.ID, "blocking_deployment", blocker.Deployment,
				"blocking_target", blocker.Target, "blocking_state", blocker.State)
			return false, nil
		}
		return true, nil
	}
	bound, err := store.Get(ctx, boundID)
	if err != nil {
		return false, fmt.Errorf("load apply_operation %d the pending cutover of apply %s is for: %w", boundID, apply.ApplyIdentifier, err)
	}
	if bound == nil {
		message := boundCutoverMissingOperationMessage(boundID)
		logger.Warn("failing pending cutover request bound to an operation that does not exist",
			"requested_by", controlRequestCaller(controlReq), "bound_operation_id", boundID)
		return false, failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover, message)
	}
	switch {
	case state.IsState(bound.State, state.ApplyOperation.Completed):
		logger.Info("completing pending cutover request whose operation has cut over",
			append(bound.LogAttrs(), "requested_by", controlRequestCaller(controlReq))...)
		return false, completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover)
	case state.IsApplyOperationTerminal(bound.State):
		logger.Warn("failing pending cutover request whose operation ended without cutting over",
			append(bound.LogAttrs(), "requested_by", controlRequestCaller(controlReq))...)
		return false, failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover,
			boundCutoverOperationEndedMessage(bound.State))
	}
	logger.Debug("pending cutover request is bound to a sibling operation; leaving it for that operation's drive",
		"requested_by", controlRequestCaller(controlReq), "bound_operation_id", boundID, "drive_operation_id", driveOperationID)
	return false, nil
}

// takeBoundCutoverRequest cuts over the one operation a pending request is
// bound to, from that operation's own drive, and settles the request with the
// outcome. It follows the unbound path's recovery wait and its stop and
// not-ready handling. The apply-state verdicts the unbound path settles on are
// not this request's to read: the members sharing the apply end on their own,
// so the bound operation's own state (see boundCutoverRequestTurn) decides
// whether the request can still apply.
func (c *LocalClient) takeBoundCutoverRequest(ctx context.Context, apply *storage.Apply, controlReq *storage.ApplyControlRequest, boundID int64, logger *slog.Logger) error {
	failRequest := func(reason string) error {
		return failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover, reason)
	}
	accepted, err := c.cutOverBoundOperation(ctx, apply, controlReq, boundID, logger, failRequest)
	if err != nil || !accepted {
		return err
	}
	if err := completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover); err != nil {
		return err
	}
	logger.Info("pending cutover request for one operation accepted and completed",
		"requested_by", controlRequestCaller(controlReq), "bound_operation_id", boundID)
	return nil
}

// cutOverBoundOperation triggers the cutover of one operation for a pending
// request, from that operation's own drive. accepted reports that the engine
// took the cutover. A recovering apply, an engine that is not ready yet, and a
// cutover whose outcome is unknown leave the request pending for the next
// tick; a pending stop blocks it; any other refusal or failure fails the
// request through failRequest, since the command can no longer take effect as
// accepted. Once a send for this operation has lost its answer, its stamp on
// the request bounds every later tick, a not-ready answer included, so the
// request settles as unconfirmed when the window closes.
func (c *LocalClient) cutOverBoundOperation(ctx context.Context, apply *storage.Apply, controlReq *storage.ApplyControlRequest, operationID int64, logger *slog.Logger, failRequest func(reason string) error) (accepted bool, err error) {
	if state.IsState(apply.State, state.Apply.Recovering) {
		// The cutover path refuses a recovering apply, and settling the
		// request on that refusal would fail an acknowledged cutover the
		// operator then has to re-issue. It waits for recovery instead.
		logger.Info("pending cutover request is waiting for recovery to complete",
			"requested_by", controlRequestCaller(controlReq), "bound_operation_id", operationID, "state", apply.State)
		return false, nil
	}
	if stopReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop); err != nil {
		return false, fmt.Errorf("check pending stop request before pending cutover for apply %s: %w", apply.ApplyIdentifier, err)
	} else if stopReq != nil {
		return false, fmt.Errorf("process pending cutover for apply %s: schema change has a pending stop request. Cutover is blocked until stop is processed", apply.ApplyIdentifier)
	}
	unknownSince, err := controlReq.CutoverOutcomeUnknownSince(operationID)
	if err != nil {
		return false, fmt.Errorf("process pending cutover for apply %s operation %d: %w", apply.ApplyIdentifier, operationID, err)
	}
	resp, err := c.cutover(ctx, &ternv1.CutoverRequest{
		ApplyId:          apply.ApplyIdentifier,
		Environment:      apply.Environment,
		ApplyOperationId: strconv.FormatInt(operationID, 10),
	}, controlRequestCaller(controlReq), !unknownSince.IsZero())
	if engine.IsNotReady(err) && unknownSince.IsZero() {
		logger.Info("pending cutover request not accepted yet by engine backend; retrying at the next progress tick",
			"requested_by", controlRequestCaller(controlReq), "bound_operation_id", operationID, "error", err)
		return false, nil
	}
	if cutoverOutcomeStillUnknown(err, unknownSince) {
		settle, holdErr := holdCutoverRequestWithUnknownOutcome(ctx, c.storage, apply, controlReq, operationID, unknownSince, time.Now(), err, logger, "bound_operation_id", operationID)
		if holdErr != nil {
			return false, fmt.Errorf("process pending cutover for apply %s operation %d: %w (and %w)", apply.ApplyIdentifier, operationID, err, holdErr)
		}
		if !settle {
			return false, nil
		}
		if settleErr := c.settleCutoverRequestUnconfirmed(ctx, apply, failRequest); settleErr != nil {
			return false, fmt.Errorf("process pending cutover for apply %s operation %d: %s: %w", apply.ApplyIdentifier, operationID, cutoverOutcomeUnconfirmedMessage, settleErr)
		}
		return false, fmt.Errorf("process pending cutover for apply %s operation %d: %s", apply.ApplyIdentifier, operationID, cutoverOutcomeUnconfirmedMessage)
	}
	if err != nil {
		if failErr := failRequest(err.Error()); failErr != nil {
			return false, fmt.Errorf("process pending cutover for apply %s operation %d: %w, and failing the pending cutover request also failed: %w", apply.ApplyIdentifier, operationID, err, failErr)
		}
		return false, fmt.Errorf("process pending cutover for apply %s operation %d: %w", apply.ApplyIdentifier, operationID, err)
	}
	if resp == nil {
		errorMessage := "the cutover path returned neither a response nor an error"
		if err := failRequest(errorMessage); err != nil {
			return false, err
		}
		return false, fmt.Errorf("process pending cutover for apply %s operation %d: %s", apply.ApplyIdentifier, operationID, errorMessage)
	}
	if !resp.Accepted {
		errorMessage := controlRefusalMessage(storage.ControlOperationCutover, resp.ErrorMessage)
		if err := failRequest(errorMessage); err != nil {
			return false, err
		}
		return false, fmt.Errorf("process pending cutover for apply %s operation %d: %s", apply.ApplyIdentifier, operationID, errorMessage)
	}
	return true, nil
}

// tasksAfterCancel re-reads tasks once the cancel has reached the engine and
// woken the drive. A step the drive finished between the first read and the
// cancel, such as a brief ADD CONSTRAINT, is then seen as finished, so the
// release attributes what it added. A failed read keeps the earlier snapshot,
// which attributes less and so leaves more in place.
func (c *LocalClient) tasksAfterCancel(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) []*storage.Task {
	fresh, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		c.logger.Warn("a cancel cannot re-read the apply's tasks, so the release reads them as they were before the cancel and removes only what those finished",
			append(apply.LogAttrs(), "error", err)...)
		return tasks
	}
	byIdentifier := make(map[string]*storage.Task, len(fresh))
	for _, task := range fresh {
		byIdentifier[task.TaskIdentifier] = task
	}
	reread := make([]*storage.Task, 0, len(tasks))
	for _, task := range tasks {
		if current, ok := byIdentifier[task.TaskIdentifier]; ok {
			reread = append(reread, current)
			continue
		}
		reread = append(reread, task)
	}
	return reread
}
