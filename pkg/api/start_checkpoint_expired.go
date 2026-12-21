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

// holdClaimForExpiredCheckpoint is the claim checkpoint for a start. A start
// is checked when it is recorded, but it can wait for a driver, and a driver
// can claim it after the stored window to resume has closed. Resuming then
// would begin the row copy over under an apply that reads as resumed (CO-12).
// The driver fails the pending start with the reason the record-time refusal
// gives and hands the claim back, so the operation stays stopped and the
// operator starts a new apply. It returns true when the driver must not drive
// the operation.
//
// A claim that does not start a stopped operation, or one with no pending
// start such as a stopped operation claimed to deliver a cancel, is not
// checked. When the pending start cannot be read or failed, the operation is
// not driven: its claim goes back and is skipped for heldClaimRetryAfter, and
// the next claim checks again.
func (s *Service) holdClaimForExpiredCheckpoint(ctx context.Context, apply *storage.Apply, op *storage.ApplyOperation, ops []*storage.ApplyOperation) bool {
	if !state.IsState(op.State, state.ApplyOperation.Stopped) {
		return false
	}
	controls := s.storage.ControlRequests()
	if controls == nil {
		return false
	}
	attrs := op.LogAttrs()
	opLease := op.Lease()
	notDriven := func() bool {
		s.returnUnstartedClaim(ctx, op, opLease, attrs)
		s.skipHeldOperation(op.ID)
		return true
	}
	start, err := controls.GetPending(ctx, apply.ID, storage.ControlOperationStart)
	if err != nil {
		s.logger.Error("operator: could not read the pending start before checking the stopped operation's window to resume; the operation is not driven until the next attempt",
			append(attrs, "error", err)...)
		return notDriven()
	}
	if start == nil {
		s.logger.Debug("operator: the stopped operation was claimed with no pending start, so its window to resume is not checked", attrs...)
		return false
	}
	window := s.stoppedOperationsResumeWindow(ops, op)
	if !presentation.ResumeWindowHasClosed(window, s.clock.Now()) {
		return false
	}
	reason := apply.OperatorFacingMessage((&CheckpointExpiredError{ExpiredAt: window.ResumeBy}).Error())
	if err := controls.FailPending(ctx, apply.ID, storage.ControlOperationStart, reason); err != nil {
		s.logger.Error("operator: the stopped operation's window to resume has closed, and failing its pending start did not succeed; the operation is not driven until the next attempt",
			append(attrs, "resume_window", window.State, "resume_by", window.ResumeBy, "error", err)...)
		return notDriven()
	}
	s.returnUnstartedClaim(ctx, op, opLease, attrs)
	s.logger.Info("operator: the stopped operation's window to resume closed before a driver claimed its start; the start is failed and the operation stays stopped for a new apply",
		append(attrs, "requested_by", start.RequestedBy, "resume_window", window.State, "resume_by", window.ResumeBy)...)
	return true
}
