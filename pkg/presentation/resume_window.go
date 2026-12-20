package presentation

import (
	"strings"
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
	// Expired is set once the checkpoint has expired. SchemaBot refuses a
	// start then, and the stopped apply holds the database until it ends, so
	// a surface offers the cancel command instead.
	Expired bool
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

// CancelThenApplyAgain is the next step for a stopped schema change whose
// checkpoint expired. SchemaBot refuses to start it again, so the row copy
// begins over only in a new apply, which the stopped one blocks until it is
// cancelled.
const CancelThenApplyAgain = "Cancel it, then apply again to begin the row copy over."

// ResumeWindowClock is what a surface knows about when and where it is read.
type ResumeWindowClock struct {
	// Now is when the surface is drawn: a deadline at or before it reads as
	// expired. The zero time skips that check.
	Now time.Time
	// Countdown adds the time left. Only a surface drawn again while the change
	// waits sets it: the CLI. The PR comment is not updated while the change is
	// stopped, so a countdown in it would go stale.
	Countdown bool
	// Local is the reader's time zone. When set and not UTC, the deadline reads
	// in it with UTC beside it. The CLI sets it. A PR comment has many readers
	// and no single zone, so it gives UTC alone.
	Local *time.Location
}

// ReadResumeWindow reads a stopped schema change's window to resume into the
// note every surface renders. It is the zero note when the engine reported no
// window.
func ReadResumeWindow(w apitypes.ResumeWindow, clock ResumeWindowClock) ResumeWindowNote {
	if ResumeWindowHasClosed(w, clock.Now) {
		note := ResumeWindowNote{Lead: "It can no longer resume.", Before: " ", LinkText: "Its checkpoint expired", Expired: true}
		if !w.ResumeBy.IsZero() {
			deadline, utc := ui.FormatDeadline(w.ResumeBy, clock.Local)
			note.After = " at " + deadline + aside(utc)
		}
		note.After += ". " + CancelThenApplyAgain
		return note
	}
	if w.ResumeBy.IsZero() {
		return ResumeWindowNote{}
	}
	deadline, utc := ui.FormatDeadline(w.ResumeBy, clock.Local)
	lead := "Resume by " + deadline
	if w.State == apitypes.ResumeWindowOpenAtMost {
		lead += " at the latest"
	}
	var asides []string
	if utc != "" {
		asides = append(asides, utc)
	}
	if clock.Countdown && !clock.Now.IsZero() {
		asides = append(asides, ui.FormatHumanDuration(w.ResumeBy.Sub(clock.Now))+" left")
	}
	return ResumeWindowNote{
		Lead:     lead + aside(strings.Join(asides, ", ")),
		Before:   " to pick up where it stopped. After that, ",
		LinkText: "its checkpoint expires",
		After:    " and the row copy starts over.",
	}
}

// aside wraps text in parentheses after a space, or is empty for no text.
func aside(text string) string {
	if text == "" {
		return ""
	}
	return " (" + text + ")"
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

// RolloutResumeWindow combines the windows of a rollout's stopped members into
// the one the rollout's start command is bound by. One command starts every
// member, so the rollout keeps all the rows its members copied only if it
// starts before the earliest deadline. A member whose window has closed, as
// ResumeWindowHasClosed reads it at now, begins its row copy over whenever the
// rollout starts, so the combined window is closed. Members whose engine
// reported no window are left out, and the result is the zero window when no
// member reported one.
func RolloutResumeWindow(windows []apitypes.ResumeWindow, now time.Time) apitypes.ResumeWindow {
	var earliestClosed, earliestOpen apitypes.ResumeWindow
	for _, w := range windows {
		switch {
		case ResumeWindowHasClosed(w, now):
			if earliestClosed.State == "" || before(w.ResumeBy, earliestClosed.ResumeBy) {
				earliestClosed = w
			}
		case !w.ResumeBy.IsZero():
			if earliestOpen.State == "" || w.ResumeBy.Before(earliestOpen.ResumeBy) {
				earliestOpen = w
			}
		}
	}
	if earliestClosed.State != "" {
		return earliestClosed
	}
	return earliestOpen
}

// before orders deadlines with an unknown one last, so a closed window that
// carries its expiry is preferred over one that does not.
func before(a, b time.Time) bool {
	if b.IsZero() {
		return !a.IsZero()
	}
	return !a.IsZero() && a.Before(b)
}

// CheckpointExpiredRefusal is the answer to a start refused because the
// stopped schema change's checkpoint expired at expiredAt, which is zero when
// the engine read it as expired when the stop took effect. SchemaBot cancels
// the change instead of starting it, since the start would begin the row copy
// over. applyAgain is how the surface names a new apply.
func CheckpointExpiredRefusal(expiredAt time.Time, applyAgain string) string {
	expired := "Its checkpoint expired"
	if !expiredAt.IsZero() {
		expired += " at " + ui.FormatUTCDeadline(expiredAt)
	}
	return "It can no longer resume. " + expired + ", so SchemaBot is cancelling it. Once it reads cancelled, " + applyAgain + " to begin the row copy over."
}
