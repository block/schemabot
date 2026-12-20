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
	windows := make([]apitypes.ResumeWindow, 0, len(ops))
	for _, op := range ops {
		if !state.IsState(op.State, state.Apply.Stopped) {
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
	return presentation.RolloutResumeWindow(windows, s.clock.Now()), nil
}
