package tern

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/storage"
)

// isCutoverOutcomeUnknownError reports whether a Cutover call ended in a way
// that does not show the data plane refused it. The data plane records a
// cutover durably before it answers, so a call that ended with no answer
// (isAmbiguousRemoteCallError), with a dropped connection (Unavailable), or
// with a server error (Internal) can follow a cutover that was queued. Its
// handler reports a storage failure as Internal, including one that comes
// after the request was recorded, so Internal proves nothing about this call
// either way. A definite refusal arrives as an answer with Accepted false, or
// as NotFound or FailedPrecondition when the data plane has no such apply or
// it belongs to another database.
func isCutoverOutcomeUnknownError(err error) bool {
	if isAmbiguousRemoteCallError(err) {
		return true
	}
	code := status.Code(err)
	return code == codes.Unavailable || code == codes.Internal
}

// remoteCutoverOutcomeUnconfirmedMessage answers a cutover request whose send
// to the data plane was still unanswered when the window closed. It does not
// claim the cutover failed.
var remoteCutoverOutcomeUnconfirmedMessage = fmt.Sprintf("SchemaBot could not confirm the cutover: the data plane had not confirmed it %d minutes after it was sent. The schema change's progress shows whether it ran. If it is still waiting for cutover, run cutover again.", int(cutoverOutcomeUnknownWindow.Minutes()))

// unansweredRemoteCutover is a cutover send that ended without a verdict.
type unansweredRemoteCutover struct {
	apply   *storage.Apply
	request *storage.ApplyControlRequest
	// operationID is the operation the send was for, 0 for a request not bound
	// to one. It keys the stamp that records when the send lost its answer.
	operationID int64
	remoteID    string
	// fail settles the request as failed with the reason once the window has
	// closed. It settles only the revision the drive evaluated, and settled
	// reports whether it did: a row re-armed for a newer command is left to
	// that command's drive.
	fail func(reason string) (settled bool, err error)
}

// holdUnansweredRemoteCutover keeps a cutover request pending after a send
// whose outcome is unknown, for the same window the local path holds one. The
// data plane answers a re-send of the command as already pending, or with the
// outcome it settled, so the next drive sends it again and the progress it
// reports shows a cutover that took. Once the window closes the request is
// settled as unconfirmed through send.fail. It always returns the error the
// drive ends with.
func (c *GRPCClient) holdUnansweredRemoteCutover(ctx context.Context, send unansweredRemoteCutover, sendErr error) error {
	apply := send.apply
	since, err := send.request.CutoverOutcomeUnknownSince(send.operationID)
	if err != nil {
		return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: %w (and %w)", apply.ApplyIdentifier, send.remoteID, sendErr, err)
	}
	settle, err := holdControlRequestWithUnknownOutcome(ctx, c.storage, apply, send.request, send.operationID, since, time.Now(), sendErr, c.applyLogger(apply), "remote_apply_id", send.remoteID)
	if err != nil {
		return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: %w (and %w)", apply.ApplyIdentifier, send.remoteID, sendErr, err)
	}
	if !settle {
		return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: outcome unknown, request left pending: %w", apply.ApplyIdentifier, send.remoteID, sendErr)
	}
	settled, err := send.fail(remoteCutoverOutcomeUnconfirmedMessage)
	if err != nil {
		return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: settle the request as unconfirmed: %w", apply.ApplyIdentifier, send.remoteID, err)
	}
	if !settled {
		return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: outcome unknown, and the request was settled or re-armed by another command: %w", apply.ApplyIdentifier, send.remoteID, sendErr)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventInfo, remoteCutoverOutcomeUnconfirmedMessage, "", "")
	return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: %s", apply.ApplyIdentifier, send.remoteID, remoteCutoverOutcomeUnconfirmedMessage)
}
