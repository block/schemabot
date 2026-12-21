package presentation

import (
	"slices"

	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// A table rolled up across a rollout's targets leads its line with one of
// three readings: its progress bar across every target, the targets where it
// is complete beside the ones still queued, or the halt it reads as. The
// helpers here decide which, and name the halt, once for the CLI and the PR
// comment, so the two never disagree about whether a table is still moving or
// has stopped (UX-7).

// KeepsBarAcrossTargets reports whether a table rolled up across targets,
// given its status on each target, leads with its progress bar rather than a
// phase: while targets are working on the table in different phases, and
// while a rollout that has not settled, so can still run its queued targets,
// has completed the table on others. One target's phase never speaks for
// siblings in another, so the bar holds until every target completes and the
// list under it says where each one stands. When every target is in the same
// phase past the copy, that phase speaks for the table
// (OnePhaseSpeaksForParts), and so does a revert on any target
// (RevertSpeaksForParts).
func KeepsBarAcrossTargets(statuses []string, settled bool) bool {
	if RevertSpeaksForParts(statuses) {
		return false
	}
	if slices.ContainsFunc(statuses, state.IsInFlightTaskState) && !OnePhaseSpeaksForParts(statuses) {
		return true
	}
	_, _, partly := PartlyCompletedAcrossTargets(statuses)
	return !settled && partly
}

// PartlyCompletedAcrossTargets reports whether a table rolled up across
// targets, given its status on each target, has completed on some of them and
// is queued on the rest, with nothing in between, and counts each. A target in
// its revert window has completed the change, and a target that has reported
// no progress has not started it. The change is live only where it completed,
// so the table's line leads with that rather than with its rolled-up status.
func PartlyCompletedAcrossTargets(statuses []string) (completed, queued int, ok bool) {
	for _, status := range statuses {
		switch state.NormalizeTaskStatus(status) {
		case state.Task.Completed, state.Task.RevertWindow:
			completed++
		case state.Task.Pending:
			queued++
		}
	}
	return completed, queued, completed > 0 && queued > 0 && completed+queued == len(statuses)
}

// HaltedAcrossTargets reports whether a table whose status rolled up across
// targets is status reads as its halt: a target failed, is retrying, was
// stopped or was cancelled, even while another target is still working on the
// change. The table's rolled-up rows cover only the targets that reported
// them, so no one bar or percentage speaks for it.
func HaltedAcrossTargets(status string) bool {
	return state.IsState(status, state.HaltedTaskStates()...)
}

// InterruptedRetryingLabel is how a table whose engine was interrupted and
// will retry on its own reads on the PR comment, on one target or rolled up
// across several.
const InterruptedRetryingLabel = "🔄 Interrupted — retrying automatically"

// CancelledLabel is how a cancelled schema change or table reads, on the PR
// comment and in the CLI, whether it is one target, several, or a sharded
// table. A surface appends what it knows about how far the work had come.
const CancelledLabel = CancelledGlyph + " Cancelled"

// CancelledGlyph marks a cancelled schema change or table on every surface.
const CancelledGlyph = "🚫"

// TargetBegan reports whether a target has begun a table rolled up across
// targets: it reported a start or copied rows, is still working on the change,
// or completed it (a target in its revert window has). A halt elsewhere then
// leaves the change partly or wholly live, so the table's label never says
// "not started". The CLI and the PR comment both decide it here (UX-7).
func TargetBegan(part Part, started bool) bool {
	if started || part.RowsCopied > 0 || part.PercentComplete > 0 {
		return true
	}
	return state.IsState(part.Status, state.Task.Completed, state.Task.RevertWindow) || state.IsInFlightTaskState(part.Status)
}

// HaltedAcrossTargetsLabel names the halt a table rolled up across targets
// reads as, in the words and glyphs the PR comment reads a table of one target
// with; the CLI's rollup reads the same, so the two surfaces agree on it.
// began reports whether any target began the table (TargetBegan): a stop or
// cancel reads "not started" only when none did, since once one has, the
// change is partly or wholly live and "not started" would be false. status
// must be one HaltedAcrossTargets accepts; every halted task state has a label
// of its own.
func HaltedAcrossTargetsLabel(status string, began bool) string {
	notStarted := ""
	if !began {
		notStarted = " (not started)"
	}
	switch state.NormalizeTaskStatus(status) {
	case state.Task.Failed:
		return glyph.Failed + " Failed"
	case state.Task.FailedRetryable:
		return InterruptedRetryingLabel
	case state.Task.Stopped:
		return "⏹️ Stopped" + notStarted
	case state.Task.Cancelled:
		return CancelledLabel + notStarted
	default:
		return status
	}
}

// StoppedProgress is how far a stopped table got across its targets: the rows
// its targets copied of the rows they had to copy, the percent its bar fills,
// and the percent its line reads.
type StoppedProgress struct {
	Copied, Total int64
	Percent       int
	Text          string
}

// StoppedAcrossTargets is how far a stopped table got across its targets, so
// the CLI and the PR comment both show where a stopped rollout left the table
// rather than only that it stopped (UX-7). A target that completed the change
// counts in full, and every other target counts the rows it copied, capped at
// its own total. It cannot use SumTargetRows, which leaves stopped targets out
// because their rows are not progressing: here the rows a stopped target
// copied are the point. ok is false when a target's rows are not known, since
// a bar would then guess at how far that target got.
func StoppedAcrossTargets(parts []Part) (StoppedProgress, bool) {
	var p StoppedProgress
	for _, part := range parts {
		if part.RowsTotal <= 0 {
			return StoppedProgress{}, false
		}
		p.Total += part.RowsTotal
		if state.IsState(part.Status, state.Task.Completed, state.Task.RevertWindow) {
			p.Copied += part.RowsTotal
			continue
		}
		p.Copied += ui.ClampRows(part.RowsCopied, part.RowsTotal)
	}
	if p.Total == 0 {
		return StoppedProgress{}, false
	}
	whole := min(int(p.Copied*100/p.Total), 99)
	p.Percent = ui.RowCopyDisplayPercent(whole, p.Copied)
	p.Text = AcrossTargetsPercent(whole, true, p.Copied, p.Total)
	return p, true
}
