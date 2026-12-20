package presentation

import (
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ui"
)

// ResumeWindowNote is what a stopped schema change says, on the PR comment and
// in the CLI alike, about how long it can wait and still resume from where it
// stopped. Lead is the sentence a surface emphasizes. The rest reads Before,
// then LinkText, then After, where LinkText names the checkpoint and links to
// ui.ResumeWindowDocURL, which explains what sets the deadline and how to keep
// a checkpoint longer.
type ResumeWindowNote struct {
	Lead     string
	Before   string
	LinkText string
	After    string
}

// IsZero reports whether the engine reported no window, so a surface shows
// its plain resume label instead.
func (n ResumeWindowNote) IsZero() bool {
	return n.Lead == ""
}

// Text is the note as plain text, without emphasis or link.
func (n ResumeWindowNote) Text() string {
	return n.Lead + n.Before + n.LinkText + n.After
}

// startsOver is what starting a stopped schema change does once its checkpoint
// has expired.
const startsOver = "starting it again begins the row copy over."

// ReadResumeWindow reads a stopped schema change's window to resume into the
// note every surface renders. It is the zero note when the engine reported no
// window.
//
// now adds the time left, for a surface that is drawn again while the change
// waits: the CLI. The PR comment passes the zero time, because it is not
// updated while the change is stopped, so a countdown in it would go stale.
func ReadResumeWindow(w apitypes.ResumeWindow, now time.Time) ResumeWindowNote {
	if ResumeWindowHasClosed(w, now) {
		note := ResumeWindowNote{Lead: "It can no longer resume.", Before: " ", LinkText: "Its checkpoint expired"}
		if w.ResumeBy.IsZero() {
			note.After = ", so " + startsOver
		} else {
			note.After = " at " + ui.FormatUTCDeadline(w.ResumeBy) + ", so " + startsOver
		}
		return note
	}
	if w.ResumeBy.IsZero() {
		return ResumeWindowNote{}
	}
	lead := "Resume by " + ui.FormatUTCDeadline(w.ResumeBy)
	if w.State == apitypes.ResumeWindowOpenAtMost {
		lead += " at the latest"
	}
	if !now.IsZero() {
		lead += " (" + ui.FormatHumanDuration(w.ResumeBy.Sub(now)) + " left)"
	}
	return ResumeWindowNote{
		Lead:     lead,
		Before:   " to pick up where it stopped. After that, ",
		LinkText: "its checkpoint expires",
		After:    " and the row copy starts over.",
	}
}

// ResumeWindowHasClosed reports whether starting the stopped schema change
// again begins the row copy over: its engine said so when the stop took
// effect, or, on a surface that knows the current time, the deadline it
// reported has passed.
func ResumeWindowHasClosed(w apitypes.ResumeWindow, now time.Time) bool {
	switch w.State {
	case apitypes.ResumeWindowClosed:
		return true
	case apitypes.ResumeWindowOpen, apitypes.ResumeWindowOpenAtMost:
		return !now.IsZero() && !now.Before(w.ResumeBy)
	default:
		return false
	}
}
