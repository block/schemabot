package templates

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// parityTarget is one target of a table rolled up across targets, described
// once so the CLI and the PR comment can each render it.
type parityTarget struct {
	opState       string
	status        string
	copied, total int64
	eta           int64
	estimatedRows *int64
	throttled     bool
	// removed marks a completed target whose constraints SchemaBot removed.
	removed bool
	// throttleReason names the signal of a throttled target.
	throttleReason string
	// namespace is the schema the target keeps orders in.
	namespace string
}

// The CLI and the PR comment read a table rolled up across targets the same
// way: for one rollout, the percent beside the table's bar and its rows line
// are the same text on both, whether targets have completed, are copying, are
// queued with or without the plan's estimate, or are queued with rows already
// reported, and both mark the line when the throttler holds a target back
// (UX-7).
func TestRolledUpTableReadsTheSameInTheCLIAndThePRComment(t *testing.T) {
	completed := func(copied int64) parityTarget {
		return parityTarget{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: copied, total: 1000}
	}
	copying := func(copied int64) parityTarget {
		return parityTarget{opState: state.ApplyOperation.Running, status: state.Task.Running, copied: copied, total: 1000, eta: 120}
	}
	queued := func(total int64, estimate *int64) parityTarget {
		return parityTarget{opState: state.ApplyOperation.Pending, status: state.Task.Pending, total: total, estimatedRows: estimate}
	}
	cases := []struct {
		name    string
		targets []parityTarget
		percent string
		rows    string
	}{
		{
			name:    "copying beside targets that completed short of their total",
			targets: []parityTarget{copying(420), completed(990), completed(990), completed(990)},
			percent: "85.50%",
			rows:    "Rows: 3,420 / 4,000 · ETA: 2m",
		},
		{
			name:    "a queued target with no estimate",
			targets: []parityTarget{completed(990), copying(420), queued(0, nil)},
			percent: "47%",
			rows:    "Rows: 1,420 / 2,000 across 2 of 3 targets · ETA: ≥ 2m",
		},
		{
			name:    "a queued target that already reported its rows",
			targets: []parityTarget{completed(1000), copying(500), queued(9000, nil)},
			percent: "50%",
			rows:    "Rows: 1,500 / 2,000 across 2 of 3 targets · ETA: ≥ 2m",
		},
		{
			name:    "a queued target counted by the plan's estimate",
			targets: []parityTarget{copying(500), queued(0, new(int64(1000)))},
			percent: "25%",
			rows:    "Rows: 500 / ~2k · ETA: ≥ 2m",
		},
		{
			name:    "a throttled target",
			targets: []parityTarget{{opState: state.ApplyOperation.Running, status: state.Task.Running, copied: 420, total: 1000, eta: 120, throttled: true}, completed(990)},
			percent: "71.00%" + ui.ThrottledSuffix(true),
			rows:    "Rows: 1,420 / 2,000 · ETA: 2m",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cliPercent, cliRows := cliTableReading(t, tc.targets)
			prPercent, prRows := prTableReading(t, tc.targets)
			assert.Equal(t, tc.percent, cliPercent, "CLI percent")
			assert.Equal(t, tc.rows, cliRows, "CLI rows")
			assert.Equal(t, cliPercent, prPercent, "PR comment percent")
			assert.Equal(t, cliRows, prRows, "PR comment rows")
		})
	}
}

// The CLI and the PR comment roll a table's per-target statuses up the same
// way, failure first: `orders` failed on one target reads as failed on both
// surfaces however far another target has got, until a target is copying rows
// whose progress the table's bar shows instead. A table with every other target
// copying, queued or complete reads as its bar on both (UX-7). A table stopped,
// cancelled or retrying on one target beside a running one reads as that halt
// in the same words and glyph on both (UX-5). A table still
// reverting on one target reads as reverting on both, whichever target is
// listed first.
func TestRolledUpTableStatusReadsTheSameInTheCLIAndThePRComment(t *testing.T) {
	const bar = "🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜ 20%"
	cases := []struct {
		name     string
		targets  []parityTarget
		headline string
		// prHeadline is the PR comment's reading where its wording for the
		// same rolled-up state is not yet the CLI's; empty means it is.
		prHeadline string
		// rows is the table's rows line, checked on both surfaces when set.
		rows string
	}{
		{
			name: "stopped part-way on every target",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Stopped, status: state.Task.Stopped, copied: 100, total: 1000},
				{opState: state.ApplyOperation.Stopped, status: state.Task.Stopped, copied: 300, total: 1000},
			},
			headline: "🟧🟧🟧🟧⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜ ⏹️ Stopped at 20.00%",
			rows:     "Rows: 400 / 2,000",
		},
		{
			name: "running on one target and failed on another, before any rows are known",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Running, status: state.Task.Running},
				{opState: state.ApplyOperation.Failed, status: state.Task.Failed},
			},
			headline: "❌ Failed",
		},
		{
			name: "reverting on one target and failed on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Reverting, status: state.Task.Reverting, copied: 1000, total: 1000},
				{opState: state.ApplyOperation.Failed, status: state.Task.Failed, copied: 100, total: 1000},
			},
			headline: "❌ Failed",
		},
		{
			name: "reverted on one target and still reverting on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Reverted, status: state.Task.Reverted},
				{opState: state.ApplyOperation.Reverting, status: state.Task.Reverting},
			},
			headline: "🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨 ↩️ Reverting", prHeadline: "↩️ Reverting",
		},
		{
			name: "still reverting on one target and reverted on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Reverting, status: state.Task.Reverting},
				{opState: state.ApplyOperation.Reverted, status: state.Task.Reverted},
			},
			headline: "🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨🟨 ↩️ Reverting", prHeadline: "↩️ Reverting",
		},
		{
			name: "running on one target and stopped on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Running, status: state.Task.Running},
				{opState: state.ApplyOperation.Stopped, status: state.Task.Stopped},
			},
			headline: "⏹️ Stopped",
		},
		{
			name: "running on one target and cancelled on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Running, status: state.Task.Running},
				{opState: state.ApplyOperation.Cancelled, status: state.Task.Cancelled},
			},
			headline: "🚫 Cancelled",
		},
		{
			name: "in its revert window on one target with no rows copied and stopped on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Running, status: state.Task.RevertWindow},
				{opState: state.ApplyOperation.Stopped, status: state.Task.Stopped},
			},
			headline: "⏹️ Stopped",
		},
		{
			name: "complete on one target and cancelled before another started",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: 1000, total: 1000},
				{opState: state.ApplyOperation.Cancelled, status: state.Task.Cancelled},
			},
			headline:   "🚫 Cancelled · 1 complete",
			prHeadline: "🚫 Cancelled · 1 complete, 1 not started",
		},
		{
			name: "failed on one target and stopped on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Failed, status: state.Task.Failed},
				{opState: state.ApplyOperation.Stopped, status: state.Task.Stopped},
			},
			headline: "❌ Failed",
		},
		{
			name: "stopped on one target and cancelled on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Stopped, status: state.Task.Stopped},
				{opState: state.ApplyOperation.Cancelled, status: state.Task.Cancelled},
			},
			headline: "⏹️ Stopped (not started)",
		},
		{
			name: "retrying on one target and complete on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Running, status: state.Task.FailedRetryable},
				{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: 1000, total: 1000},
			},
			headline: "🔄 Interrupted — retrying automatically · 1 complete, 1 retrying",
		},
		{
			name: "running on one target and retrying on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Running, status: state.Task.Running},
				{opState: state.ApplyOperation.Running, status: state.Task.FailedRetryable},
			},
			headline: "🔄 Interrupted — retrying automatically",
		},
		{
			name: "copying on one target and failed on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Running, status: state.Task.Running, copied: 400, total: 1000},
				{opState: state.ApplyOperation.Failed, status: state.Task.Failed, copied: 100, total: 1000},
			},
			headline: bar,
		},
		{
			name: "copying on one target and complete on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Running, status: state.Task.Running, copied: 400, total: 1000},
				{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: 1000, total: 1000},
			},
			headline: "🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜ 70.00%",
		},
		{
			name: "queued on one target and complete on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Pending, status: state.Task.Pending},
				{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: 1000, total: 1000},
			},
			headline: "🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜⬜⬜ 50%",
		},
		{
			name: "complete on one target and its constraint removed on another",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: 1000, total: 1000},
				{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: 1000, total: 1000, removed: true},
			},
			headline:   "🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩🟩 ✓ Complete on 1 of 2 targets · ↩ Constraint added, then removed on 1 of 2 targets",
			prHeadline: "✅ Complete on 1 of 2 targets · ↩ Constraint added, then removed on 1 of 2 targets",
		},
		{
			name: "constraint removed on one target and cancelled before another started",
			targets: []parityTarget{
				{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: 1000, total: 1000, removed: true},
				{opState: state.ApplyOperation.Cancelled, status: state.Task.Cancelled},
			},
			headline:   "🚫 Cancelled · ↩ Constraint added, then removed on 1 of 2 targets",
			prHeadline: "🚫 Cancelled · 1 not started · ↩ Constraint added, then removed on 1 of 2 targets",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rollout := make([]rolloutTarget, len(tc.targets))
			for i, target := range tc.targets {
				rollout[i] = rolloutTarget{
					opState: target.opState, status: target.status, rowsCopied: target.copied, rowsTotal: target.total, constraintsRemoved: target.removed,
				}
			}
			cliOut := renderRollout(t, targetRolloutData(rollout))
			prOut := renderPRRollout(tc.targets)
			cli := tableHeadline(t, cliOut, cliTableHeadline)
			pr := tableHeadline(t, prOut, prTableHeadline)
			if tc.rows != "" {
				assert.Equal(t, tc.rows, rowsLine(t, cliOut), "CLI rows")
				assert.Equal(t, tc.rows, rowsLine(t, prOut), "PR comment rows")
			}
			wantPR := tc.headline
			if tc.prHeadline != "" {
				wantPR = tc.prHeadline
			}
			assert.Equal(t, tc.headline, cli, "CLI table line")
			assert.Equal(t, wantPR, pr, "PR comment table line")
		})
	}
}

var (
	cliTableHeadline = regexp.MustCompile(`(?m)^\s*~ orders: (.+)$`)
	prTableHeadline  = regexp.MustCompile("(?m)^\\*\\*`orders`\\*\\*: (.+)$")
)

// tableHeadline is what follows the table's name on its line: its bar and
// percent, or its state.
func tableHeadline(t *testing.T, out string, tableLine *regexp.Regexp) string {
	t.Helper()
	line := tableLine.FindStringSubmatch(out)
	require.NotNil(t, line, "no table line:\n%s", out)
	return strings.TrimSpace(line[1])
}

var (
	cliTableLine  = regexp.MustCompile(`(?m)^\s*~ orders: \S+ (\S+(?: \(throttled\))?)$`)
	prTableLine   = regexp.MustCompile("(?m)^\\*\\*`orders`\\*\\*: \\S+ (\\S+(?: \\(throttled\\))?)$")
	rolledRowLine = regexp.MustCompile(`(?m)^\s*[•-] (Rows: .*)$`)
)

// cliTableReading renders the targets through the CLI and returns the percent
// beside the table's bar and its rows line.
func cliTableReading(t *testing.T, targets []parityTarget) (percent, rows string) {
	t.Helper()
	return tableReading(t, renderCLIRollout(t, targets), cliTableLine)
}

// renderCLIRollout renders the targets as the CLI's progress of one rollout.
func renderCLIRollout(t *testing.T, targets []parityTarget) string {
	t.Helper()
	rollout := make([]rolloutTarget, len(targets))
	for i, target := range targets {
		rollout[i] = rolloutTarget{
			opState: target.opState, status: target.status, rowsCopied: target.copied, rowsTotal: target.total,
			eta: target.eta, estimatedRows: target.estimatedRows, throttled: target.throttled, throttleReason: target.throttleReason,
			constraintsRemoved: target.removed, namespace: target.namespace,
		}
	}
	return renderRollout(t, targetRolloutData(rollout))
}

// prTableReading renders the targets through the PR comment and returns the
// percent beside the table's bar and its rows line.
func prTableReading(t *testing.T, targets []parityTarget) (percent, rows string) {
	t.Helper()
	return tableReading(t, renderPRRollout(targets), prTableLine)
}

// renderPRRollout renders the targets as the PR comment of one rollout.
func renderPRRollout(targets []parityTarget) string {
	ops := make([]presentation.Operation, len(targets))
	details := make([]*webhooktemplates.ApplyStatusCommentData, len(targets))
	for i, target := range targets {
		name := fmt.Sprintf("payments-%03d", i+1)
		ops[i] = presentation.Operation{Deployment: "prod", Target: name, State: target.opState, Parallel: true, ContinueOnFailure: true}
		details[i] = prTargetDetail(name, target)
	}
	return webhooktemplates.RenderMultiDeploymentApplyComment(webhooktemplates.MultiDeploymentApplyData{
		Model: presentation.Derive(ops), ApplyID: "apply-7f3c", Environment: "production", Details: details,
	})
}

// prTargetDetail is one target's progress as the PR comment reads it.
func prTargetDetail(name string, target parityTarget) *webhooktemplates.ApplyStatusCommentData {
	applyState := state.Apply.Running
	if target.status == state.Task.Pending {
		applyState = state.Apply.Pending
	}
	return &webhooktemplates.ApplyStatusCommentData{
		Database: strings.ReplaceAll(name, "-", "_"), State: applyState, ApplyID: "apply-7f3c", Environment: "production",
		Engine: storage.EngineSpirit,
		Tables: []webhooktemplates.TableProgressData{{
			Namespace: target.namespace, TableName: "orders", DDL: addRegion, Status: target.status,
			RowsCopied: target.copied, RowsTotal: target.total, ETASeconds: target.eta, EstimatedRows: target.estimatedRows,
			Throttled: target.throttled, ThrottleReason: target.throttleReason, ConstraintsRemoved: target.removed,
		}},
	}
}

// A table the throttler holds back on one of several targets reads the same
// rolled up as it does on that target alone. The CLI and the PR comment both
// mark the rolled-up line throttled and give the throttle's reason under it,
// and that reason is the one the target's own progress gives (UX-7).
func TestThrottledTableReadsTheSameRolledUpAsOnOneTarget(t *testing.T) {
	const reason = "commit-latency 112.4ms >= 100ms"
	held := parityTarget{
		opState: state.ApplyOperation.Running, status: state.Task.Running, copied: 420, total: 1000, eta: 120,
		throttled: true, throttleReason: reason,
	}
	targets := []parityTarget{
		{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: 1000, total: 1000},
		held,
		{opState: state.ApplyOperation.Running, status: state.Task.Running, copied: 600, total: 1000, eta: 60},
	}
	cli := renderCLIRollout(t, targets)
	pr := renderPRRollout(targets)
	assert.True(t, strings.HasSuffix(tableHeadline(t, cli, cliTableHeadline), ui.ThrottledSuffix(true)), "CLI table line:\n%s", cli)
	assert.True(t, strings.HasSuffix(tableHeadline(t, pr, prTableHeadline), ui.ThrottledSuffix(true)), "PR comment table line:\n%s", pr)

	want := reason + " · " + ui.ThrottleTip(reason)
	assert.Equal(t, want, throttleReasonShown(t, cli), "CLI rolled-up reason")
	assert.Equal(t, want, throttleReasonShown(t, pr), "PR comment rolled-up reason")

	// The held target alone, as each surface renders a single target.
	cliOne := renderRollout(t, ProgressData{
		ApplyID: "apply-7f3c", Database: "orders", Environment: "production", Engine: "Spirit", State: state.Apply.Running,
		Tables: []TableProgress{{
			Namespace: "orders", TableName: "orders", ChangeType: "alter", DDL: addRegion, Status: held.status,
			RowsCopied: held.copied, RowsTotal: held.total, ETASeconds: held.eta, PercentComplete: 42,
			Throttled: true, ThrottleReason: reason,
		}},
	})
	prOne := webhooktemplates.RenderApplyStatusComment(*prTargetDetail("payments-002", held))
	assert.Equal(t, throttleReasonShown(t, cliOne), throttleReasonShown(t, cli), "CLI rolled-up reason against one target")
	assert.Equal(t, throttleReasonShown(t, prOne), throttleReasonShown(t, pr), "PR comment rolled-up reason against one target")

	// Two targets held back on different signals give one note naming both,
	// with both tips, on both surfaces.
	const threads = "threads-running 41 >= 32"
	both := []parityTarget{
		held,
		{opState: state.ApplyOperation.Running, status: state.Task.Running, copied: 600, total: 1000, eta: 60, throttled: true, throttleReason: threads},
	}
	joined := reason + "; " + threads
	wantJoined := joined + " · " + ui.ThrottleTip(joined)
	assert.Equal(t, wantJoined, throttleReasonShown(t, renderCLIRollout(t, both)), "CLI reason for two signals")
	assert.Equal(t, wantJoined, throttleReasonShown(t, renderPRRollout(both)), "PR comment reason for two signals")

	// A finished target whose last report was throttled, beside a running
	// target that is not, leaves the line unmarked on both surfaces.
	stale := []parityTarget{
		{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: 1000, total: 1000, throttled: true, throttleReason: reason},
		{opState: state.ApplyOperation.Running, status: state.Task.Running, copied: 600, total: 1000, eta: 60},
	}
	for name, out := range map[string]string{"CLI": renderCLIRollout(t, stale), "PR comment": renderPRRollout(stale)} {
		assert.NotContains(t, out, ui.ThrottledSuffix(true), name)
		assert.NotContains(t, out, "Throttled:", name)
	}
}

var throttleNoteReason = regexp.MustCompile(`(?m)Throttled: (.+?)(?: \(\[docs\]\(\S+\)\))?_?$`)

// throttleReasonShown is the reason and tip a surface's one throttle note
// gives, read as the reader sees it, without the PR comment's escapes.
func throttleReasonShown(t *testing.T, out string) string {
	t.Helper()
	notes := throttleNoteReason.FindAllStringSubmatch(out, -1)
	require.Len(t, notes, 1, "want one throttle note:\n%s", out)
	return strings.ReplaceAll(notes[0][1], `\`, "")
}

// The CLI and the PR comment draw the same checksum bar for one table: the bar
// fills only once every row is verified, and shows a first segment as soon as
// verification has begun, on both surfaces (UX-5). Before Spirit reports a
// total there is nothing to measure against, so both draw a full activity bar
// with an open-ended label.
func TestChecksumBarReadsTheSameInTheCLIAndThePRComment(t *testing.T) {
	cases := []struct {
		name           string
		checked, total int64
		filled         int
		// label follows "Checksumming to verify data" on both surfaces.
		label string
	}{
		{name: "in its final stretch", checked: 997_500, total: 1_000_000, filled: 19, label: " (99.75%)"},
		{name: "just begun", checked: 4, total: 1_000, filled: 1, label: " (0.40%)"},
		{name: "every row verified", checked: 1_000_000, total: 1_000_000, filled: 20, label: " (100.00%)"},
		// Rounding draws two segments here and truncation one.
		{name: "9.6 percent", checked: 96, total: 1_000, filled: 1, label: " (9.60%)"},
		{name: "past the estimated total", checked: 1_200_000, total: 1_000_000, filled: 20, label: " (100.00%)"},
		{name: "total not yet reported", checked: 0, total: 0, filled: 20, label: "..."},
		{name: "rows reported without a total", checked: 500, total: 0, filled: 20, label: "..."},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli := FormatTableProgress(TableProgress{
				TableName: "orders", ChangeType: "alter", Status: state.Task.Checksumming,
				ChecksumRowsChecked: tc.checked, ChecksumRowsTotal: tc.total,
			})
			pr := webhooktemplates.RenderApplyStatusComment(webhooktemplates.ApplyStatusCommentData{
				Database: "payments", State: state.Apply.Running, ApplyID: "apply-7f3c", Environment: "production",
				Engine: storage.EngineSpirit,
				Tables: []webhooktemplates.TableProgressData{{
					TableName: "orders", DDL: addRegion, Status: state.Task.Checksumming,
					ChecksumRowsChecked: tc.checked, ChecksumRowsTotal: tc.total,
				}},
			})
			want := strings.Repeat(ui.ColorBlue, tc.filled) + strings.Repeat(ui.ColorEmpty, 20-tc.filled) +
				" 🔍 Checksumming to verify data" + tc.label
			assert.Contains(t, cli, want, "CLI checksum bar")
			assert.Contains(t, pr, want, "PR comment checksum bar")
		})
	}
}

func tableReading(t *testing.T, out string, tableLine *regexp.Regexp) (percent, rows string) {
	t.Helper()
	line := tableLine.FindStringSubmatch(out)
	require.NotNil(t, line, "no table line with a bar:\n%s", out)
	return line[1], rowsLine(t, out)
}

// rowsLine is a rendered table's rows line.
func rowsLine(t *testing.T, out string) string {
	t.Helper()
	row := rolledRowLine.FindStringSubmatch(out)
	require.NotNil(t, row, "no rows line:\n%s", out)
	return strings.TrimSpace(row[1])
}

// A database sharded one schema per target keeps `orders` in `orders_0`,
// `orders_1` and `orders_2`, one on each target, and the rollout adds the same
// column on every one. That is one table change, so the CLI and the PR comment
// each read it as one line across the three targets, with the same percent
// and rows, rather than a line per schema (UX-7).
func TestSchemaPerTargetRollsUpToOneLineInTheCLIAndThePRComment(t *testing.T) {
	targets := []parityTarget{
		{opState: state.ApplyOperation.Completed, status: state.Task.Completed, copied: 1000, total: 1000, namespace: "orders_0"},
		{opState: state.ApplyOperation.Running, status: state.Task.Running, copied: 600, total: 1000, eta: 120, namespace: "orders_1"},
		{opState: state.ApplyOperation.Running, status: state.Task.Running, copied: 200, total: 1000, eta: 120, namespace: "orders_2"},
	}
	cli := renderCLIRollout(t, targets)
	pr := renderPRRollout(targets)
	assert.Len(t, cliTableLine.FindAllString(cli, -1), 1, "%s", cli)
	assert.Len(t, prTableLine.FindAllString(pr, -1), 1, "%s", pr)
	assert.NotContains(t, cli, "── orders_", "a line across several schemas sits under none of them:\n%s", cli)

	cliPercent, cliRows := cliTableReading(t, targets)
	prPercent, prRows := prTableReading(t, targets)
	assert.Equal(t, "60.00%", cliPercent, "CLI percent")
	assert.Equal(t, "Rows: 1,800 / 3,000 · ETA: 2m", cliRows, "CLI rows")
	assert.Equal(t, cliPercent, prPercent, "PR comment percent")
	assert.Equal(t, cliRows, prRows, "PR comment rows")
}

// A rollout across six targets runs under a limit of two operations at once:
// two targets copy and four wait their turn. The CLI and the PR comment both
// state the limit beside the counts, so the queue reads as waiting on the
// limit rather than stalled.
func TestOperationsAtOnceReadsTheSameInTheCLIAndThePRComment(t *testing.T) {
	rollout := []rolloutTarget{copyingTarget(400), copyingTarget(300), queuedTarget(), queuedTarget(), queuedTarget(), queuedTarget()}

	data := targetRolloutData(rollout)
	data.MaxOperationsAtOnce = 2
	cli := renderRollout(t, data)

	ops := make([]presentation.Operation, len(data.Operations))
	details := make([]*webhooktemplates.ApplyStatusCommentData, len(data.Operations))
	for i, op := range data.Operations {
		ops[i] = presentation.Operation{Deployment: op.Deployment, Target: op.Target, State: op.State, Parallel: true, ContinueOnFailure: true}
		details[i] = &webhooktemplates.ApplyStatusCommentData{
			Database: strings.ReplaceAll(op.Target, "-", "_"), State: state.Apply.Running, ApplyID: "apply-7f3c", Environment: "production",
			Engine: storage.EngineSpirit,
		}
	}
	model := presentation.Derive(ops)
	model.OperationsAtOnce = 2
	pr := webhooktemplates.RenderMultiDeploymentApplyComment(webhooktemplates.MultiDeploymentApplyData{
		Model: model, ApplyID: "apply-7f3c", Environment: "production", Details: details,
	})

	assert.Contains(t, cli, "Targets:      2 running · 4 queued (2 at a time)")
	assert.Contains(t, pr, "Rolling out: 0 of 6 targets done, 2 running, 4 queued (2 at a time)")
}

// A rollout across six targets has not started any of them under a limit of
// two operations at once, so every target reads queued. The watch view says
// "Queued on all 6 targets" rather than counting one state twice, and still
// states the limit, so the queue reads as waiting on it rather than stalled.
func TestRolloutCoverageStatesHowManyRunAtOnce(t *testing.T) {
	ops := make([]presentation.Operation, 6)
	for i := range ops {
		ops[i] = presentation.Operation{
			Deployment: "production", Target: fmt.Sprintf("payments-%03d", i+1),
			State: state.ApplyOperation.Pending, Parallel: true, ContinueOnFailure: true,
		}
	}
	model := presentation.Derive(ops)
	model.OperationsAtOnce = 2

	assert.Equal(t, "all 6 targets (2 at a time)", RolloutCoverage(model, model.Groups()))

	model.OperationsAtOnce = 0
	assert.Equal(t, "all 6 targets", RolloutCoverage(model, model.Groups()), "a server that reports no limit leaves the coverage as it is")
}
