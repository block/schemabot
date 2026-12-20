package templates

import (
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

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

// FormatResumeWindow is what the CLI says about a stopped apply's window to
// resume: presentation.ReadResumeWindow, the note the PR comment shows, with
// the deadline in bold and in the reader's own time zone with UTC beside it,
// the checkpoint linked to its docs, and the time left, since the CLI reads the
// current time on every draw. Where the terminal takes
// no hyperlinks the docs URL follows the checkpoint in parentheses, so the
// sentence still reads whole. It is empty when the engine reported no window.
func FormatResumeWindow(w apitypes.ResumeWindow) string {
	n := presentation.ReadResumeWindow(w, presentation.ResumeWindowClock{Now: nowFunc(), Countdown: true, Local: ui.LocalZone()})
	if n.IsZero() {
		return ""
	}
	link := ANSIBlue() + n.LinkText + " (" + ui.ResumeWindowDocURL + ")" + ANSIReset()
	if ui.Hyperlinks {
		link = ANSIBlue() + ui.Link(n.LinkText, ui.ResumeWindowDocURL) + ANSIReset()
	}
	return ANSIBold() + n.Lead + ANSIReset() + n.Before + link + n.After
}

// RolloutResumeWindow is the window a rollout's start command is bound by:
// presentation.RolloutResumeWindow over its stopped operations' windows, read
// at the current time as the CLI draws it.
func RolloutResumeWindow(ops []ProgressOperation) apitypes.ResumeWindow {
	windows := make([]apitypes.ResumeWindow, 0, len(ops))
	for _, op := range ops {
		windows = append(windows, op.ResumeWindow)
	}
	return presentation.RolloutResumeWindow(windows, nowFunc())
}

// StoppedNextCommand is the command under a stopped apply: start, which
// resumes it, or cancel once its checkpoint has expired, since SchemaBot
// refuses the start then and a new apply waits until this one ends.
func StoppedNextCommand(w apitypes.ResumeWindow, applyID, environment string) string {
	if presentation.ResumeWindowHasClosed(w, nowFunc()) {
		return ControlCommand("cancel", applyID, environment)
	}
	return ControlCommand("start", applyID, environment)
}

// FormatStoppedStart is the command under a stopped apply (StoppedNextCommand),
// introduced by its window to resume when the engine reported one, and by the
// plain resume label otherwise.
func FormatStoppedStart(w apitypes.ResumeWindow, applyID, environment string) string {
	command := StoppedNextCommand(w, applyID, environment)
	window := FormatResumeWindow(w)
	if window == "" {
		return FormatStoppedStartCommand(false, command)
	}
	return window + "\n" + FormatStoppedStartCommand(true, command)
}

// FormatStoppedStartCommand is the command under a stopped apply. Below a
// window to resume it stands alone, since the window's sentence introduces it.
// Without one it takes the plain resume label.
func FormatStoppedStartCommand(belowWindow bool, command string) string {
	if !belowWindow {
		return FormatNextCommand(ResumeLabel, command)
	}
	return fmt.Sprintf("  %s%s%s\n", ANSICyan(), command, ANSIReset())
}

// writeStoppedStart writes, below the status box of a stopped apply, the
// command that starts it again, introduced by its window to resume when the
// engine reported one. It writes nothing for an apply that is not stopped, or
// with no apply ID to name in the command.
func writeStoppedStart(data ProgressData) {
	if !state.IsState(data.State, state.Apply.Stopped) || data.ApplyID == "" {
		return
	}
	w := StoppedResumeWindow(data.State, data.ApplyID, data.Metadata)
	if FormatResumeWindow(w) == "" {
		fmt.Printf("\n%s", FormatStoppedStart(w, data.ApplyID, data.Environment))
		return
	}
	fmt.Printf("\n  %s", FormatStoppedStart(w, data.ApplyID, data.Environment))
}
