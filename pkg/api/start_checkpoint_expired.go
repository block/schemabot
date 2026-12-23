package api

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// CheckpointExpiredError refuses a start on a stopped schema change whose
// checkpoint expired. Its engine would begin the row copy over rather than
// resume it, which is not what a start asks for. A new apply does that work:
// it takes the stopped change's copy over (CO-12). ExpiredAt is zero when the
// engine read the checkpoint as expired when the stop took effect.
type CheckpointExpiredError struct {
	ExpiredAt time.Time
}

// Error is the refusal as the CLI prints it.
func (e *CheckpointExpiredError) Error() string {
	return presentation.CheckpointExpiredRefusal(e.ExpiredAt, "Start a new apply.")
}

// AuthoredText is the refusal, which SchemaBot writes in full.
func (e *CheckpointExpiredError) AuthoredText() (string, bool) { return e.Error(), false }

// refuseStartAfterCheckpointExpired refuses a start on a stopped apply whose
// stored window to resume says its checkpoint has expired. It records nothing,
// so the stopped apply keeps no pending request that would hold the database
// against the new apply the refusal points to. It returns nil for an apply
// that is not stopped or that can still resume. A rollout is refused when any
// stopped member's checkpoint expired, since one start resumes every member.
func (s *Service) refuseStartAfterCheckpointExpired(ctx context.Context, apply *storage.Apply, caller string) error {
	if !state.IsState(apply.State, state.Apply.Stopped) {
		return nil
	}
	window, err := s.storedResumeWindow(ctx, apply)
	if err != nil {
		return err
	}
	if !presentation.ResumeWindowHasClosed(window, s.clock.Now()) {
		return nil
	}
	s.logger.Info("start refused because the stopped apply's checkpoint expired; a new apply takes its copy over",
		append(apply.LogAttrs(), "requested_by", caller, "resume_window", window.State, "resume_by", window.ResumeBy)...)
	return &controlOperationHTTPError{
		status: http.StatusConflict,
		code:   apitypes.ErrCodeCheckpointExpired,
		err:    &CheckpointExpiredError{ExpiredAt: window.ResumeBy},
	}
}

// storedResumeWindow is the window to resume that the stops of apply's
// stopped operations stored, combined as the start command is bound by it
// (presentation.RolloutResumeWindow). An operation whose stored window is
// malformed is left out and logged, so the start is decided as it would be
// with no window rather than refused on a reading SchemaBot cannot trust.
func (s *Service) storedResumeWindow(ctx context.Context, apply *storage.Apply) (apitypes.ResumeWindow, error) {
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return apitypes.ResumeWindow{}, fmt.Errorf("list operations of apply %s to read its window to resume: %w", apply.ApplyIdentifier, err)
	}
	return s.stoppedOperationsResumeWindow(ops, nil), nil
}

// stoppedOperationsResumeWindow combines the stored windows of the stopped
// operations in ops as storedResumeWindow does. claimed is an operation a
// driver claimed to start, which the claim already moved out of stopped, and
// its window is read as a stopped operation's is. It is nil when no driver
// holds a claim.
func (s *Service) stoppedOperationsResumeWindow(ops []*storage.ApplyOperation, claimed *storage.ApplyOperation) apitypes.ResumeWindow {
	windows := make([]apitypes.ResumeWindow, 0, len(ops))
	for _, op := range ops {
		isClaimed := claimed != nil && op.ID == claimed.ID
		if !state.IsState(op.State, state.Apply.Stopped) && !isClaimed {
			continue
		}
		metadata, err := op.ParseProgressMetadata()
		if err != nil {
			s.logger.Warn("start ignores an operation's window to resume because its stored progress is malformed",
				append(op.LogAttrs(), "error", err)...)
			continue
		}
		window, err := apitypes.ParseResumeWindow(metadata)
		if err != nil {
			s.logger.Warn("start ignores an operation's window to resume because it is malformed",
				append(op.LogAttrs(), "error", err)...)
			continue
		}
		windows = append(windows, window)
	}
	return presentation.RolloutResumeWindow(windows, s.clock.Now())
}

// holdClaimAtCheckpoints runs the claim checkpoints a driver passes before it
// drives an operation it claimed, and reports whether it must not drive it. A
// stopped operation whose window to resume closed while its start waited is
// not resumed (CO-12). A stop freeze in effect holds an operation that has not
// started, so the driver stops the apply instead (AZ-11).
func (s *Service) holdClaimAtCheckpoints(ctx context.Context, driverID int, apply *storage.Apply, op *storage.ApplyOperation, ops []*storage.ApplyOperation, opLease storage.OperationLease) bool {
	if s.holdClaimForExpiredCheckpoint(ctx, apply, op, ops) {
		return true
	}
	return s.holdClaimForStopFreeze(ctx, driverID, apply, op, opLease)
}

// holdClaimForExpiredCheckpoint is the claim checkpoint for a start. A start
// is checked when it is recorded, but it can wait for a driver, and a driver
// can claim it after the stored window to resume has closed. Resuming then
// would begin the row copy over under an apply that reads as resumed (CO-12).
// The driver fails the pending start with the reason the record-time refusal
// gives and hands the claim back, so the operation stays stopped and the
// operator starts a new apply. It returns true when the driver must not drive
// the operation.
//
// Only a claim from stopped is checked. A stopped operation claimed with no
// pending start was claimed to deliver a cancel, or the start it was claimed
// for was settled since by a driver holding another member of the rollout;
// holdClaimOfSettledStart decides those. When a read or write the check needs
// fails, the operation is not driven: its claim goes back to stopped, under a
// context that outlives a shutdown, and is skipped for heldClaimRetryAfter, so
// the next claim is again a claim from stopped and is checked again. A driver
// that dies between the claim and this check leaves the operation resuming,
// and the next claim recovers it as started work without this check, since a
// resuming operation can already have reached its engine.
func (s *Service) holdClaimForExpiredCheckpoint(ctx context.Context, apply *storage.Apply, op *storage.ApplyOperation, ops []*storage.ApplyOperation) bool {
	if !state.IsState(op.State, state.ApplyOperation.Stopped) {
		return false
	}
	controls := s.storage.ControlRequests()
	if controls == nil {
		return false
	}
	attrs := op.LogAttrs()
	start, err := controls.GetPending(ctx, apply.ID, storage.ControlOperationStart)
	if err != nil {
		s.logger.Error("operator: could not read the pending start before checking the stopped operation's window to resume; the operation is not driven until the next attempt",
			append(attrs, "error", err)...)
		return s.holdStoppedClaim(ctx, op)
	}
	if start == nil {
		return s.holdClaimOfSettledStart(ctx, apply, op)
	}
	window := s.stoppedOperationsResumeWindow(ops, op)
	if !presentation.ResumeWindowHasClosed(window, s.clock.Now()) {
		return false
	}
	attrs = append(attrs, "resume_window", window.State, "resume_by", window.ResumeBy)
	reason := apply.OperatorFacingMessage((&CheckpointExpiredError{ExpiredAt: window.ResumeBy}).Error())
	if err := controls.FailPending(ctx, apply.ID, storage.ControlOperationStart, reason); err != nil {
		s.logger.Error("operator: the stopped operation's window to resume has closed, and failing its pending start did not succeed; the operation is not driven until the next attempt",
			append(attrs, "error", err)...)
		return s.holdStoppedClaim(ctx, op)
	}
	s.returnStoppedClaim(ctx, op)
	s.logger.Info("operator: the stopped operation's window to resume closed before a driver claimed its start; the start is failed and the operation stays stopped for a new apply",
		append(attrs, "requested_by", start.RequestedBy)...)
	return true
}

// holdClaimOfSettledStart decides a claim from stopped that has no pending
// start. A claim to deliver a cancel is driven. So is a claim whose start was
// completed since, as a start that resumed another member of the rollout is.
// A claim whose start was failed since, as the claim checkpoint of a driver
// holding another member fails a start whose window closed, is not driven:
// the drive would resume this member past its window with no start to answer.
// It goes back to stopped, and with no pending start it is not claimed again.
func (s *Service) holdClaimOfSettledStart(ctx context.Context, apply *storage.Apply, op *storage.ApplyOperation) bool {
	attrs := op.LogAttrs()
	start, err := s.storage.ControlRequests().GetByOperation(ctx, apply.ID, storage.ControlOperationStart)
	if err != nil {
		s.logger.Error("operator: could not read the start of the stopped operation claimed with no pending start; the operation is not driven until the next attempt",
			append(attrs, "error", err)...)
		return s.holdStoppedClaim(ctx, op)
	}
	if start == nil || start.Status != storage.ControlRequestFailed {
		s.logger.Debug("operator: the stopped operation was claimed with no pending start, and no start of it failed, so its window to resume is not checked", attrs...)
		return false
	}
	cancelling, err := s.cancelPendingForApply(ctx, apply)
	if err != nil {
		s.logger.Error("operator: could not read whether a cancel is pending for the stopped operation whose start failed; the operation is not driven until the next attempt",
			append(attrs, "error", err)...)
		return s.holdStoppedClaim(ctx, op)
	}
	if cancelling {
		s.logger.Debug("operator: the stopped operation whose start failed was claimed to deliver a pending cancel", attrs...)
		return false
	}
	s.returnStoppedClaim(ctx, op)
	s.logger.Info("operator: the start the stopped operation was claimed for failed before its drive; the operation stays stopped",
		append(attrs, "start_error", start.ErrorMessage)...)
	return true
}

// holdStoppedClaim hands back a claim from stopped that the checkpoint could
// not admit, and skips the operation for heldClaimRetryAfter. It returns true,
// for the caller to return.
func (s *Service) holdStoppedClaim(ctx context.Context, op *storage.ApplyOperation) bool {
	s.returnStoppedClaim(ctx, op)
	s.skipHeldOperation(op.ID)
	return true
}

// returnStoppedClaim moves a claim from stopped back to stopped. It runs under
// a context detached from the driver's, since a read can fail because the
// driver is shutting down, and a claim left resuming would be recovered past
// the claim checkpoint.
func (s *Service) returnStoppedClaim(ctx context.Context, op *storage.ApplyOperation) {
	returnCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishedClaimReleaseTimeout)
	defer cancel()
	s.returnUnstartedClaim(returnCtx, op, op.Lease(), op.LogAttrs())
}
