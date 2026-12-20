package presentation

import (
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ui"
)

// startsOverSentence is what starting a stopped schema change does once its
// resume window has closed.
const startsOverSentence = "Starting it again begins the row copy over."

// ResumeWindowNote is the sentence a stopped schema change shows, on the PR
// comment and in the CLI alike, about how long it can wait and still resume
// from where it stopped. It is empty when the engine reported no window.
//
// now adds the time left, for a surface that is drawn again while the change
// waits: the CLI. The PR comment passes the zero time, because it is not
// updated while the change is stopped, so a countdown in it would go stale.
func ResumeWindowNote(w apitypes.ResumeWindow, now time.Time) string {
	if ResumeWindowHasClosed(w, now) {
		if w.ResumeBy.IsZero() {
			return "It can no longer resume. " + startsOverSentence
		}
		return "The window to resume it closed at " + ui.FormatUTCMinute(w.ResumeBy) + ". " + startsOverSentence
	}
	if w.ResumeBy.IsZero() {
		return ""
	}
	note := "Resume it by " + ui.FormatUTCMinute(w.ResumeBy)
	if !now.IsZero() {
		note += " (" + ui.FormatHumanDuration(w.ResumeBy.Sub(now)) + " left)"
	}
	note += " to keep the rows copied so far."
	if w.State == apitypes.ResumeWindowOpenAtMost {
		note += " The database can close this window sooner."
	}
	return note
}

// ResumeWindowHasClosed reports whether starting the stopped schema change
// again copies every row from the beginning: its engine said so when the stop
// took effect, or, on a surface that knows the current time, the deadline it
// reported has passed. The surfaces then offer the start command as a fresh
// start instead of a resume.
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
