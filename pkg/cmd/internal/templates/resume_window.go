package templates

import (
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// StartOverLabel introduces the start command of a stopped apply whose window
// to resume has closed, so starting it again begins the work over.
const StartOverLabel = "To start it again from the beginning"

// StoppedResumeWindow reads how long a stopped apply can wait and still resume
// from where it stopped, from its progress display metadata. It is the zero
// window when the apply is not stopped, since a window recorded by an earlier
// stop outlives the resume that ended it.
func StoppedResumeWindow(applyState, applyID string, metadata map[string]string) apitypes.ResumeWindow {
	if !state.IsState(applyState, state.Apply.Stopped) {
		return apitypes.ResumeWindow{}
	}
	w, err := apitypes.ParseResumeWindow(metadata)
	if err != nil {
		slog.Warn("progress output omits the resume window because the progress metadata is malformed", "apply_id", applyID, "error", err)
		return apitypes.ResumeWindow{}
	}
	return w
}

// ResumeWindowText is what the CLI says about a stopped apply's window to
// resume: presentation.ResumeWindowNote, the sentence the PR comment shows,
// with the time left, since the CLI reads the current time on every draw.
func ResumeWindowText(w apitypes.ResumeWindow) string {
	return presentation.ResumeWindowNote(w, nowFunc())
}

// StoppedStartLabel introduces the start command under a stopped apply: a
// resume while the window is open, a fresh start once it has closed.
func StoppedStartLabel(w apitypes.ResumeWindow) string {
	if presentation.ResumeWindowHasClosed(w, nowFunc()) {
		return StartOverLabel
	}
	return ResumeLabel
}

// writeResumeWindow writes ResumeWindowText below the status box.
func writeResumeWindow(data ProgressData) {
	if text := ResumeWindowText(StoppedResumeWindow(data.State, data.ApplyID, data.Metadata)); text != "" {
		fmt.Printf("\n  ⏳ %s\n", text)
	}
}
