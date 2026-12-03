// Package ui provides shared UI rendering helpers used by both CLI and PR comment templates.
package ui

import "strings"

// Progress bar colors (emoji).
const (
	ColorBlue   = "🟦" // In progress (copying rows)
	ColorYellow = "🟨" // Waiting for cutover
	ColorGreen  = "🟩" // Complete
	ColorOrange = "🟧" // Operator-halted (stopped, cancelled, reverted)
	ColorRed    = "🟥" // Failed
	ColorEmpty  = "⬜" // Unfilled
)

const barWidth = 20

// WaitingForDeploy is the phrase a table row shows while its deploy request
// waits for the operator to deploy it. Nothing has run on the target yet, so
// it takes the place of a progress bar: a bar would read as a copy underway.
// The CLI progress table and both PR comment layouts render this one phrase.
const WaitingForDeploy = "⏸️ Waiting for deploy"

// EstimateExceededTooltip explains why an active row copy no longer shows a percentage.
const EstimateExceededTooltip = "More rows than initially estimated, copying is still active and will continue"

// ProgressBar creates a visual progress bar using the given color emoji.
func ProgressBar(percent int, color string) string {
	if percent < 0 {
		percent = 0
	}
	if percent > 100 {
		percent = 100
	}
	filled := percent / 5
	if percent > 0 && filled == 0 {
		filled = 1
	}
	if filled > barWidth {
		filled = barWidth
	}
	return progressBarSegments(color, filled, barWidth-filled)
}

// ProgressBarRowCopy creates a blue progress bar for row copy in progress.
func ProgressBarRowCopy(percent int) string {
	return ProgressBar(percent, ColorBlue)
}

// ProgressBarActivity creates a full-width activity indicator for active work without
// a trustworthy denominator.
func ProgressBarActivity() string {
	return progressBarSegments(ColorBlue, barWidth, 0)
}

// ProgressBarComplete creates a full green progress bar (100% done).
func ProgressBarComplete() string {
	return ProgressBar(100, ColorGreen)
}

// ProgressBarWaitingCutover creates a full yellow progress bar for waiting for cutover.
func ProgressBarWaitingCutover() string {
	return ProgressBar(100, ColorYellow)
}

// ProgressBarStopped creates an orange progress bar for stopped mid-apply.
func ProgressBarStopped(percent int) string {
	return ProgressBar(percent, ColorOrange)
}

// ProgressBarFailed creates a red progress bar for failed applies.
func ProgressBarFailed(percent int) string {
	return ProgressBar(percent, ColorRed)
}

// FailedRowCopyBar is the red bar on a failed table's row, or "" when the
// table failed before copying a row. A bar asserts that row copy happened, so
// a table a preflight check rejected, or a step that copies no rows, renders
// its failure without one rather than as a copy that started and stalled. The
// CLI and the PR comment both draw a failed row from it.
func FailedRowCopyBar(percentComplete int, rowsCopied int64) string {
	pct := RowCopyDisplayPercent(percentComplete, rowsCopied)
	if pct <= 0 {
		return ""
	}
	return ProgressBarFailed(pct)
}

func progressBarSegments(filledColor string, filled, empty int) string {
	return strings.Repeat(filledColor, filled) + strings.Repeat(ColorEmpty, empty)
}
