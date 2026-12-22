package tern

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// isStartOutcomeUnknownError reports whether a Start call ended in a way that
// does not show the data plane refused it. The data plane records a start
// request durably before it answers, so a call that ended with no answer
// (isAmbiguousRemoteCallError) or with a dropped connection (Unavailable) can
// follow a start it will carry out. Internal is not included: nothing in the
// data plane's start handler fails after the request is recorded, so Internal
// there means the start was not taken, and failing the request tells the
// operator so.
func isStartOutcomeUnknownError(err error) bool {
	return isAmbiguousRemoteCallError(err) || status.Code(err) == codes.Unavailable
}

// startOutcomeUnknownWindow bounds how long a start request stays pending once
// a send of it has lost its answer, as long as a cutover request does. Each
// claim reads the data plane's progress before it sends the start again, so a
// start that took is settled within a claim of the connection healing, and a
// data plane that stays unreachable this long settles the request as
// unconfirmed (CO-2).
const startOutcomeUnknownWindow = cutoverOutcomeUnknownWindow

// startOutcomeUnconfirmedMessage answers a start request whose outcome was
// still unknown when the window closed. It does not claim the start failed.
var startOutcomeUnconfirmedMessage = fmt.Sprintf("SchemaBot could not confirm the start: the data plane had not confirmed it %d minutes after it was sent. The schema change's progress shows whether it resumed. If it is still stopped, run start again.", int(startOutcomeUnknownWindow.Minutes()))

// startOutcomeStampTimeout bounds the write that stamps a lost start answer.
// The write does not inherit the drive's cancellation, since a send most often
// loses its answer because the drive's context ended, and the next claim
// relies on the stamp to read progress before it sends again.
const startOutcomeStampTimeout = 10 * time.Second

// unansweredRemoteStart is a start send that ended without a verdict.
type unansweredRemoteStart struct {
	apply   *storage.Apply
	request *storage.ApplyControlRequest
	// operationID is the operation the drive sending the start owns, 0 for a
	// whole-apply drive. It keys the stamp, because a rollout's start request
	// is shared by its operations and each gets its own window.
	operationID int64
	remoteID    string
}

// startSend is the unansweredRemoteStart for a start the drive with scope
// sends for request.
func startSend(apply *storage.Apply, scope applyTaskScope, request *storage.ApplyControlRequest, remoteID string) unansweredRemoteStart {
	return unansweredRemoteStart{apply: apply, request: request, operationID: scope.applyOperationID, remoteID: remoteID}
}

// startAnswered records that a start send was answered, which ends the run of
// lost answers its stamp measured.
func (c *GRPCClient) startAnswered(ctx context.Context, send unansweredRemoteStart) error {
	return clearOutcomeUnknown(ctx, c.storage, send.apply, send.request, send.operationID, c.applyLogger(send.apply))
}

// holdStartWhileProgressUnreadable keeps the window running when the progress
// read that precedes a re-send fails after an earlier send lost its answer.
// held is false when no earlier send lost its answer, so the caller handles
// the failed read as before.
func (c *GRPCClient) holdStartWhileProgressUnreadable(ctx context.Context, send unansweredRemoteStart, progressErr error) (held bool, err error) {
	since, err := send.request.CutoverOutcomeUnknownSince(send.operationID)
	if err != nil {
		return true, fmt.Errorf("read when the start of apply %s lost its answer: %w", send.apply.ApplyIdentifier, err)
	}
	if since.IsZero() {
		return false, nil
	}
	return true, c.holdUnansweredRemoteStart(ctx, send, fmt.Errorf("read progress of remote apply %s after a start that lost its answer: %w", send.remoteID, progressErr))
}

// holdUnansweredRemoteStart keeps a start request pending after a send whose
// outcome is unknown and leaves the stored apply as it is, since the data
// plane may be resuming the copy. The first lost answer is stamped on the
// request row, so the window survives a lease handover. Until it closes the
// error ends the drive, and the next claim reads the data plane's progress:
// a remote apply that left stopped completes the request, and one that did
// not gets the start again. Once it closes the request is settled as
// unconfirmed. It always returns the error the drive ends with.
func (c *GRPCClient) holdUnansweredRemoteStart(ctx context.Context, send unansweredRemoteStart, sendErr error) error {
	apply := send.apply
	logger := c.applyLogger(apply)
	since, err := send.request.CutoverOutcomeUnknownSince(send.operationID)
	if err != nil {
		return fmt.Errorf("start gRPC apply %s remote %s: %w (and %w)", apply.ApplyIdentifier, send.remoteID, sendErr, err)
	}
	if since.IsZero() {
		since = time.Now()
		stampCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), startOutcomeStampTimeout)
		err := stampOutcomeUnknown(stampCtx, c.storage, apply, send.request, send.operationID, since, logger)
		cancel()
		if err != nil {
			return fmt.Errorf("start gRPC apply %s remote %s: %w (and %w)", apply.ApplyIdentifier, send.remoteID, sendErr, err)
		}
	}
	attrs := append(apply.MutableLogAttrs(), "requested_by", controlRequestCaller(send.request), "remote_apply_id", send.remoteID, "error", sendErr)
	unknownFor := time.Since(since)
	if unknownFor < startOutcomeUnknownWindow {
		logger.WarnContext(ctx, "remote start call ended without an answer; the start request stays pending and the next claim reads the data plane's progress before sending it again",
			append(attrs, "unknown_for", unknownFor)...)
		return fmt.Errorf("start gRPC apply %s remote %s: outcome unknown, request left pending: %w", apply.ApplyIdentifier, send.remoteID, sendErr)
	}
	logger.ErrorContext(ctx, "pending start request outcome could not be confirmed within the window; the request is settled as unconfirmed",
		append(attrs, "unknown_for", unknownFor, "window", startOutcomeUnknownWindow)...)
	settled, err := settleControlRequestRevisionIfCurrent(ctx, c.storage, logger, apply, send.request, storage.ControlRequestFailed, startOutcomeUnconfirmedMessage, send.remoteID)
	if err != nil {
		return fmt.Errorf("start gRPC apply %s remote %s: settle the request as unconfirmed: %w", apply.ApplyIdentifier, send.remoteID, err)
	}
	if !settled {
		return fmt.Errorf("start gRPC apply %s remote %s: outcome unknown, and the request was settled or re-armed by another command: %w", apply.ApplyIdentifier, send.remoteID, sendErr)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, startOutcomeUnconfirmedMessage, "", "")
	return fmt.Errorf("start gRPC apply %s remote %s: %s", apply.ApplyIdentifier, send.remoteID, startOutcomeUnconfirmedMessage)
}

// startRemoteDeferredDeploy sends the operator's start of a deferred deploy to
// the data plane and moves the apply to its first active state once the data
// plane has the start. A request whose earlier send lost its answer reads the
// data plane's progress first: a remote apply that left waiting_for_deploy
// took that send, and sending the start again would be refused as not ready.
func (c *GRPCClient) startRemoteDeferredDeploy(ctx context.Context, scope applyTaskScope, send unansweredRemoteStart) error {
	apply, remoteID := send.apply, send.remoteID
	taken, err := c.priorDeferredDeployStartTook(ctx, scope, send)
	if err != nil {
		return err
	}
	if taken {
		return nil
	}
	if err := remoteStartAnswer(c.client.Start(ctx, &ternv1.StartRequest{ApplyId: remoteID, Environment: apply.Environment, CommandId: remoteStartCommandID(send.request)})); err != nil {
		if isStartOutcomeUnknownError(err) {
			return c.holdUnansweredRemoteStart(ctx, send, err)
		}
		message := fmt.Sprintf("remote deferred deploy start failed for remote apply %s: %v", remoteID, err)
		c.applyLogger(apply).WarnContext(ctx, "remote gRPC deferred deploy start failed; storing start request failure",
			append(apply.MutableLogAttrs(), "remote_apply_id", remoteID, "error", err)...)
		if failErr := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, message, remoteID); failErr != nil {
			return failErr
		}
		return fmt.Errorf("start gRPC deferred deploy %s: %w", apply.ApplyIdentifier, err)
	}
	return c.startAnswered(ctx, send)
}

// failStartOnDefiniteProgressAnswer fails the start request when the progress
// read after a lost start answers definitely that there is nothing to start: the
// data plane has no such apply, or no schema change is active on it. Waiting
// out the window would end in a message that the data plane did not confirm,
// although it answered. failed is false for any other answer.
func (c *GRPCClient) failStartOnDefiniteProgressAnswer(ctx context.Context, send unansweredRemoteStart, resp *ternv1.ProgressResponse, progressErr error) (failed bool, err error) {
	var reason string
	switch {
	case status.Code(progressErr) == codes.NotFound:
		reason = fmt.Sprintf("the data plane has no remote apply %s, so the start was not carried out", send.remoteID)
	case progressErr == nil && resp.State == ternv1.State_STATE_NO_ACTIVE_CHANGE:
		reason = fmt.Sprintf("remote apply %s has no active schema change, so the start was not carried out", send.remoteID)
	default:
		return false, nil
	}
	c.applyLogger(send.apply).WarnContext(ctx, "progress read after a lost start answer shows there is nothing to start; failing the start request",
		append(send.apply.MutableLogAttrs(), "requested_by", controlRequestCaller(send.request), "remote_apply_id", send.remoteID, "reason", reason, "error", progressErr)...)
	settled, err := settleControlRequestRevisionIfCurrent(ctx, c.storage, c.applyLogger(send.apply), send.apply, send.request, storage.ControlRequestFailed, reason, send.remoteID)
	if err != nil {
		return true, err
	}
	if !settled {
		return true, fmt.Errorf("start gRPC deferred deploy %s: %s, and the request was settled or re-armed by another command", send.apply.ApplyIdentifier, reason)
	}
	c.logApplyWarning(ctx, send.apply, reason)
	return true, fmt.Errorf("start gRPC deferred deploy %s: %s", send.apply.ApplyIdentifier, reason)
}

// priorDeferredDeployStartTook reports whether the data plane took an earlier
// send of the start whose answer was lost. A request with no lost answer has
// no earlier send to read. A progress read that shows there is nothing to
// start fails the request. One that fails otherwise, or answers with a state
// SchemaBot cannot map, leaves the outcome unknown and counts against the
// window.
func (c *GRPCClient) priorDeferredDeployStartTook(ctx context.Context, scope applyTaskScope, send unansweredRemoteStart) (bool, error) {
	since, err := send.request.CutoverOutcomeUnknownSince(send.operationID)
	if err != nil {
		return false, fmt.Errorf("read when the start of apply %s lost its answer: %w", send.apply.ApplyIdentifier, err)
	}
	if since.IsZero() {
		return false, nil
	}
	resp, err := c.remoteProgress(ctx, send.apply, scope, send.remoteID)
	if failed, failErr := c.failStartOnDefiniteProgressAnswer(ctx, send, resp, err); failed {
		return false, failErr
	}
	if err != nil {
		return false, c.holdUnansweredRemoteStart(ctx, send, fmt.Errorf("read progress of remote apply %s after a start that lost its answer: %w", send.remoteID, err))
	}
	remoteState := ProtoStateToStorage(resp.State)
	if remoteState == "" {
		return false, c.holdUnansweredRemoteStart(ctx, send, fmt.Errorf("remote apply %s reports unmapped state %s after a start that lost its answer", send.remoteID, remoteApplyStateDescription(resp.State)))
	}
	return !state.IsState(remoteState, state.Apply.WaitingForDeploy), nil
}
