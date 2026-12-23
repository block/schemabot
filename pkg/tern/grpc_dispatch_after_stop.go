package tern

import (
	"context"
	"fmt"
	"time"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// startStoppedDeploymentApplyBeforeAttach readies the deployment's data-plane
// apply for an operation a stop caught before its first dispatch. The stop
// moved that operation to stopped in control-plane storage alone. The start
// either claimed it out of stopped, leaving it resuming, or put it back in the
// queue, so it is claimed as a fresh dispatch while the start is still pending.
// Either way it dispatches for the first time into the apply its deployment's
// siblings already share. The data plane refuses an
// attach to an apply that still reads stopped, and the sibling drives that ask
// it to start race this dispatch. So when the shared apply still reads stopped,
// this drive asks for the start itself and waits for the apply to leave
// stopped, and the attach joins the resumed apply instead of failing the
// operation.
//
// It reports standDown when a stop or cancel landed while it waited; that
// request settles this undispatched operation, so nothing is dispatched. Only
// the operator's pending start is sent on: with none pending, a sibling drive
// already settled it, so this drive waits without starting anything. When the
// shared apply still reads stopped once the grace period runs out, the operation
// goes back to stopped and the pending start fails, so the operator sees the
// start did not take and no later claim waits on it again.
func (c *GRPCClient) startStoppedDeploymentApplyBeforeAttach(ctx context.Context, apply *storage.Apply, scope applyTaskScope) (bool, error) {
	if !scope.usesOperationRemoteResume() {
		return false, nil
	}
	op := scope.operation
	logger := c.applyLogger(apply)
	// A row claimed out of pending, rather than resumed out of stopped, never
	// ran before this claim, so if it goes back to stopped it goes back as
	// never started.
	claimedFromPending := !state.IsState(op.State, state.Apply.Resuming)
	followsStart, err := dispatchFollowsAStart(ctx, c.storage, apply, op)
	if err != nil {
		return false, err
	}
	if !followsStart {
		return false, nil
	}
	ops, err := c.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return false, fmt.Errorf("list operations of apply %s to find deployment %s's data-plane apply before attaching operation %s: %w", apply.ApplyIdentifier, op.Deployment, op.OperationKey, err)
	}
	remoteID, err := storage.DeploymentRemoteApplyID(ops, op.Deployment)
	if err != nil {
		return false, fmt.Errorf("resolve deployment %s's data-plane apply before attaching operation %s of apply %s: %w", op.Deployment, op.OperationKey, apply.ApplyIdentifier, err)
	}
	if remoteID == "" {
		logger.DebugContext(ctx, "no sibling operation of the deployment has dispatched; this dispatch creates its data-plane apply",
			append(apply.MutableLogAttrs(), "apply_operation_id", op.ID, "operation_deployment", op.Deployment)...)
		return false, nil
	}

	deadline := time.Now().Add(grpcStoppedAfterStartGracePeriod)
	startRequested := false
	var lastStartErr error
	for {
		resp, err := c.client.Progress(ctx, &ternv1.ProgressRequest{ApplyId: remoteID, Environment: apply.Environment})
		if err != nil {
			return false, fmt.Errorf("check deployment %s's data-plane apply %s before attaching operation %s of apply %s: %w", op.Deployment, remoteID, op.OperationKey, apply.ApplyIdentifier, err)
		}
		remoteState := ProtoStateToStorage(resp.State)
		if !state.IsState(remoteState, state.Apply.Stopped) {
			if startRequested {
				logger.InfoContext(ctx, "deployment's data-plane apply left stopped; attaching the operation a stop caught before its first dispatch",
					append(apply.MutableLogAttrs(),
						"apply_operation_id", op.ID, "operation_deployment", op.Deployment,
						"remote_apply_id", remoteID, "remote_state", remoteState)...)
			}
			return false, nil
		}
		if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope); standDown || err != nil {
			return standDown, err
		}
		if !time.Now().Before(deadline) {
			return false, c.returnUndispatchedOperationToStopped(ctx, apply, op, claimedFromPending, remoteID, stillStoppedCause(startRequested, lastStartErr))
		}
		if !startRequested {
			sent, err := c.requestPendingStartBeforeAttach(ctx, apply, op, remoteID)
			if err != nil {
				return false, err
			}
			if sent.refusal != nil {
				return false, c.returnUndispatchedOperationToStopped(ctx, apply, op, claimedFromPending, remoteID, sent.refusal.Error())
			}
			startRequested = sent.requested
			if sent.sendErr != nil {
				lastStartErr = sent.sendErr
			}
		}
		select {
		case <-ctx.Done():
			return false, fmt.Errorf("wait for deployment %s's data-plane apply %s to leave stopped before attaching operation %s of apply %s: %w", op.Deployment, remoteID, op.OperationKey, apply.ApplyIdentifier, ctx.Err())
		case <-time.After(grpcProgressPollInterval):
		}
	}
}

// pendingStartSend is what one attempt to send the operator's pending start
// found: whether the data plane took it, refused it, or the call failed and is
// worth retrying. None is set when no start is pending.
type pendingStartSend struct {
	requested bool
	refusal   error
	sendErr   error
}

// requestPendingStartBeforeAttach sends the operator's pending start, if one is
// pending, to the deployment's stopped data-plane apply, and reports what the
// send found. An error is a failure to read the pending start, not to send it.
func (c *GRPCClient) requestPendingStartBeforeAttach(ctx context.Context, apply *storage.Apply, op *storage.ApplyOperation, remoteID string) (pendingStartSend, error) {
	logger := c.applyLogger(apply)
	attrs := append(apply.MutableLogAttrs(), "apply_operation_id", op.ID, "operation_deployment", op.Deployment, "remote_apply_id", remoteID)
	startReq, err := pendingStartControlRequest(ctx, c.storage, apply)
	if err != nil {
		return pendingStartSend{}, fmt.Errorf("load pending start of apply %s before starting deployment %s's data-plane apply %s: %w", apply.ApplyIdentifier, op.Deployment, remoteID, err)
	}
	if startReq == nil {
		logger.DebugContext(ctx, "deployment's data-plane apply still reads stopped and no start is pending; waiting without starting it", attrs...)
		return pendingStartSend{}, nil
	}
	// The start goes under its command id, so a re-send after a lost answer
	// never retries a start the data plane already failed. A refusal is
	// definitive; a failed call is retried.
	resp, err := c.client.Start(ctx, &ternv1.StartRequest{
		ApplyId:     remoteID,
		Environment: apply.Environment,
		Caller:      startReq.RequestedBy,
		CommandId:   remoteStartCommandID(startReq),
	})
	if err != nil {
		logger.WarnContext(ctx, "start of the deployment's stopped data-plane apply failed; retrying until it leaves stopped or the grace period ends",
			append(attrs, "error", err)...)
		return pendingStartSend{sendErr: err}, nil
	}
	if refusal := remoteStartAnswer(resp, nil); refusal != nil {
		return pendingStartSend{refusal: refusal}, nil
	}
	logger.InfoContext(ctx, "deployment's data-plane apply still reads stopped; requested its start before attaching the operation a stop caught before its first dispatch", attrs...)
	return pendingStartSend{requested: true}, nil
}

// dispatchFollowsAStart reports whether an operation's first dispatch comes
// after an operator's start of a stopped apply: the start claimed it out of
// stopped, or it is dispatching while that start is still pending. A dispatch
// that follows no start goes straight to the attach.
func dispatchFollowsAStart(ctx context.Context, store storage.Storage, apply *storage.Apply, op *storage.ApplyOperation) (bool, error) {
	if state.IsState(op.State, state.Apply.Resuming) {
		return true, nil
	}
	startReq, err := pendingStartControlRequest(ctx, store, apply)
	if err != nil {
		return false, fmt.Errorf("load pending start of apply %s before the first dispatch of operation %s: %w", apply.ApplyIdentifier, op.OperationKey, err)
	}
	return startReq != nil, nil
}

// stillStoppedCause says why the deployment's data-plane apply still reads
// stopped at the end of the grace period, so the error names the one cause that
// applies.
func stillStoppedCause(startRequested bool, lastStartErr error) string {
	switch {
	case startRequested:
		return fmt.Sprintf("it still reads stopped %s after this drive asked for its start", grpcStoppedAfterStartGracePeriod)
	case lastStartErr != nil:
		return fmt.Sprintf("every start this drive sent for %s failed (last: %v)", grpcStoppedAfterStartGracePeriod, lastStartErr)
	default:
		return fmt.Sprintf("no start was pending for %s, so nothing asked it to resume", grpcStoppedAfterStartGracePeriod)
	}
}

// returnUndispatchedOperationToStopped puts an operation a stop caught before
// its first dispatch back to stopped when its deployment's data-plane apply
// would not leave stopped, and fails the operator's pending start. Left
// resuming, the operation would be claimed again and wait out the same grace
// period on every claim with nothing telling the operator the start did not
// take; stopped, it waits for the operator to issue the start again. A row
// claimed out of pending goes back as never started, so the next start
// requeues it rather than resuming work that never ran.
func (c *GRPCClient) returnUndispatchedOperationToStopped(ctx context.Context, apply *storage.Apply, op *storage.ApplyOperation, claimedFromPending bool, remoteID, cause string) error {
	message := fmt.Sprintf("Deployment %s did not resume, so operation %s stays stopped and the start can be re-issued", op.Deployment, op.OperationKey)
	c.applyLogger(apply).WarnContext(ctx, "deployment's data-plane apply refused its start or did not leave stopped within the grace period; returning the undispatched operation to stopped and failing the pending start",
		append(apply.MutableLogAttrs(),
			"apply_operation_id", op.ID, "operation_deployment", op.Deployment,
			"remote_apply_id", remoteID, "cause", cause)...)
	if err := c.returnOperationToStopped(ctx, op, claimedFromPending); err != nil {
		return fmt.Errorf("return operation %s of apply %s to stopped after deployment %s's data-plane apply %s did not resume: %w", op.OperationKey, apply.ApplyIdentifier, op.Deployment, remoteID, err)
	}
	op.State = state.Apply.Stopped
	c.logApplyWarning(ctx, apply, message)
	if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, message, remoteID); err != nil {
		return fmt.Errorf("fail pending start of apply %s after deployment %s's data-plane apply %s did not resume: %w", apply.ApplyIdentifier, op.Deployment, remoteID, err)
	}
	return fmt.Errorf("deployment %s's data-plane apply %s did not resume (%s). Operation %s of apply %s is stopped again", op.Deployment, remoteID, cause, op.OperationKey, apply.ApplyIdentifier)
}

// returnOperationToStopped writes the undispatched operation back to stopped,
// as never started when its claim took it out of pending.
func (c *GRPCClient) returnOperationToStopped(ctx context.Context, op *storage.ApplyOperation, claimedFromPending bool) error {
	if claimedFromPending {
		if err := c.storage.ApplyOperations().MarkStoppedNeverStarted(ctx, op.ID); err != nil {
			return err
		}
		op.StartedAt = nil
		return nil
	}
	return c.storage.ApplyOperations().UpdateState(ctx, op.ID, state.Apply.Stopped)
}
