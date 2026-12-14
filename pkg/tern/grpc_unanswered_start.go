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
var startOutcomeUnconfirmedMessage = fmt.Sprintf("SchemaBot could not confirm the start: the data plane did not answer for %d minutes after it was sent. The schema change's progress shows whether it resumed. If it is still stopped, run start again.", int(startOutcomeUnknownWindow.Minutes()))

// unansweredRemoteStart is a start send that ended without a verdict.
type unansweredRemoteStart struct {
	apply    *storage.Apply
	request  *storage.ApplyControlRequest
	remoteID string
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
	since, err := send.request.CutoverOutcomeUnknownSince(0)
	if err != nil {
		return fmt.Errorf("start gRPC apply %s remote %s: %w; %w", apply.ApplyIdentifier, send.remoteID, sendErr, err)
	}
	if since.IsZero() {
		since = time.Now()
		if err := stampOutcomeUnknown(ctx, c.storage, apply, send.request, 0, since, logger); err != nil {
			return fmt.Errorf("start gRPC apply %s remote %s: %w; %w", apply.ApplyIdentifier, send.remoteID, sendErr, err)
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
	if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, startOutcomeUnconfirmedMessage, send.remoteID); err != nil {
		return err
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
	if _, err := c.client.Start(ctx, &ternv1.StartRequest{ApplyId: remoteID, Environment: apply.Environment}); err != nil {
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
	return nil
}

// priorDeferredDeployStartTook reports whether the data plane took an earlier
// send of the start whose answer was lost. A request with no lost answer has
// no earlier send to read. A progress read that fails, or answers with a state
// SchemaBot cannot map, leaves the outcome unknown and counts against the
// window.
func (c *GRPCClient) priorDeferredDeployStartTook(ctx context.Context, scope applyTaskScope, send unansweredRemoteStart) (bool, error) {
	since, err := send.request.CutoverOutcomeUnknownSince(0)
	if err != nil {
		return false, fmt.Errorf("read when the start of apply %s lost its answer: %w", send.apply.ApplyIdentifier, err)
	}
	if since.IsZero() {
		return false, nil
	}
	resp, err := c.remoteProgress(ctx, send.apply, scope, send.remoteID)
	if err != nil {
		return false, c.holdUnansweredRemoteStart(ctx, send, fmt.Errorf("read progress of remote apply %s after a start that lost its answer: %w", send.remoteID, err))
	}
	remoteState := ProtoStateToStorage(resp.State)
	if remoteState == "" {
		return false, c.holdUnansweredRemoteStart(ctx, send, fmt.Errorf("remote apply %s reports unmapped state %s after a start that lost its answer", send.remoteID, remoteApplyStateDescription(resp.State)))
	}
	return !state.IsState(remoteState, state.Apply.WaitingForDeploy), nil
}
