package templates

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
	"unsafe"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

var ansiEscape = regexp.MustCompile(`\x1b\[[0-9;]*m`)

// addRegion is the change every fixture target runs unless it says otherwise.
const addRegion = "ALTER TABLE `orders` ADD COLUMN `region` varchar(32)"

// rolloutTarget is one fixture target of the prod deployment: its operation
// state, and the orders table's progress on it (no table when status is "").
type rolloutTarget struct {
	opState string
	status  string
	ddl     string
	// namespace is the schema the target keeps orders in, orders when unset.
	namespace  string
	rowsCopied int64
	rowsTotal  int64
	// estimatedRows is the plan's row estimate for the target's table.
	estimatedRows *int64
	// estimatedBytes is the plan's size estimate for the target's table.
	estimatedBytes *int64
	eta            int64
	// throttled marks a target the engine's throttler is holding back, and
	// throttleReason names the signal it reports.
	throttled      bool
	throttleReason string
	err            string
	externalID     string
	// externalOperationID is the target's own data-plane operation.
	externalOperationID string
	isInstant           bool
	// constraintsRemoved marks a completed target whose constraints SchemaBot
	// removed after the apply stopped.
	constraintsRemoved bool
	// startedAt is when a driver started the target.
	startedAt string
	// alreadyConverged marks a target that already held the change when the
	// apply was created.
	alreadyConverged bool
	// checksumChecked and checksumTotal are the rows the target's checksum
	// has verified so far, of the rows it will verify.
	checksumChecked, checksumTotal int64
}

// targetRolloutData builds a running apply of orders to production whose prod
// deployment addresses one target per entry, named payments-001 onward.
func targetRolloutData(targets []rolloutTarget) ProgressData {
	data := ProgressData{
		ApplyID:     "apply-7f3c",
		Database:    "orders",
		Environment: "production",
		Engine:      "Spirit",
		State:       state.Apply.Running,
	}
	for i, target := range targets {
		name := fmt.Sprintf("payments-%03d", i+1)
		data.Operations = append(data.Operations, ProgressOperation{
			Deployment:          "prod",
			Target:              name,
			State:               target.opState,
			CutoverPolicy:       storage.CutoverPolicyParallel,
			OnFailure:           storage.OnFailureContinue,
			ErrorMessage:        target.err,
			ExternalID:          target.externalID,
			ExternalOperationID: target.externalOperationID,
			StartedAt:           target.startedAt,
			AlreadyConverged:    target.alreadyConverged,
		})
		if target.status == "" {
			continue
		}
		ddl := target.ddl
		if ddl == "" {
			ddl = addRegion
		}
		namespace := target.namespace
		if namespace == "" {
			namespace = "orders"
		}
		percent := 0
		if target.rowsTotal > 0 {
			percent = int(target.rowsCopied * 100 / target.rowsTotal)
		}
		data.Tables = append(data.Tables, TableProgress{
			Deployment: "prod", Target: name, Namespace: namespace, TableName: "orders",
			ChangeType: "alter", DDL: ddl, Status: target.status,
			RowsCopied: target.rowsCopied, RowsTotal: target.rowsTotal, ETASeconds: target.eta, PercentComplete: percent,
			IsInstant: target.isInstant, ConstraintsRemoved: target.constraintsRemoved, EstimatedRows: target.estimatedRows, EstimatedBytes: target.estimatedBytes,
			Throttled:           target.throttled,
			ThrottleReason:      target.throttleReason,
			ChecksumRowsChecked: target.checksumChecked, ChecksumRowsTotal: target.checksumTotal,
		})
	}
	return data
}

func renderRollout(t *testing.T, data ProgressData) string {
	t.Helper()
	return ansiEscape.ReplaceAllString(captureStdout(t, func() { WriteProgress(data) }), "")
}

func completedTarget() rolloutTarget {
	return rolloutTarget{opState: state.ApplyOperation.Completed, status: state.Task.Completed, rowsCopied: 1000, rowsTotal: 1000}
}

func copyingTarget(copied int64) rolloutTarget {
	return rolloutTarget{opState: state.ApplyOperation.Running, status: state.Task.Running, rowsCopied: copied, rowsTotal: 1000, eta: 120}
}

func queuedTarget() rolloutTarget {
	return rolloutTarget{opState: state.ApplyOperation.Pending}
}

// wideRollout is a 64-target rollout part-way through: 40 targets done, one
// failed, 19 copying and 4 not started, continuing past the failure.
func wideRollout() ProgressData {
	var targets []rolloutTarget
	for i := range 64 {
		switch {
		case i < 40:
			targets = append(targets, completedTarget())
		case i == 40:
			targets = append(targets, rolloutTarget{
				opState: state.ApplyOperation.Failed, status: state.Task.Failed, rowsCopied: 300, rowsTotal: 1000,
				err: "Error 1062: Duplicate entry 'x' for key 'orders.idx'", externalID: "spirit-041",
				externalOperationID: "spirit-op-041",
			})
		case i < 60:
			targets = append(targets, copyingTarget(int64(100+i*10)))
		default:
			targets = append(targets, queuedTarget())
		}
	}
	return targetRolloutData(targets)
}

// A deployment of three targets renders as one section: the table's progress
// across all three, its rows summed across the targets copying or done, a
// line per target in rollout order with the target not yet started listed as
// queued, and stop as the one command while targets are still copying.
func TestWriteProgress_ThreeTargetRolloutIsOneSection(t *testing.T) {
	out := renderRollout(t, targetRolloutData([]rolloutTarget{completedTarget(), copyingTarget(400), queuedTarget()}))

	assert.Contains(t, out, "Targets:      1 completed · 1 running · 1 queued")
	assert.NotContains(t, out, "(3 targets)", "the header already counts the targets, so the section does not repeat them:\n%s", out)
	assert.Equal(t, 1, strings.Count(out, "ADD COLUMN `region`"), "the shared change's DDL is shown once:\n%s", out)
	assert.Contains(t, out, "46%", "the bar is the table's progress across all three targets")
	assert.Contains(t, out, "Rows: 1,400 / 2,000 across 2 of 3 targets · ETA: ≥ 2m")
	assert.Contains(t, out, "• Targets: 3 (1 copying, 1 queued, 1 complete)\n"+
		"           ✓ payments-001: 1,000 rows\n"+
		"           ◉ payments-002: 40.00% · 400 / 1,000 rows · ETA: 2m\n"+
		"           ○ payments-003: queued\n")
	assert.NotContains(t, out, "have not reported progress yet", "the queued target is listed rather than counted apart")
	assert.NotContains(t, out, "prod/payments-001 —", "a rolled-up target has no section of its own")
	assert.True(t, strings.HasSuffix(out, "To stop this schema change:\n  schemabot stop apply-7f3c -e production\n"),
		"stop closes the output:\n%s", out)
}

// A table copying on one target and complete on the other three carries its
// planned size, summed across them, on its rows line beside the percent at a
// single target's precision, the way the PR comment renders it. A completed
// target counts in full even when its engine's row estimate ran ahead of the
// rows it copied.
func TestWriteProgress_TargetRollupRowsCarryTheTableSize(t *testing.T) {
	sized := func(target rolloutTarget) rolloutTarget {
		target.estimatedBytes = new(int64(1_000_000_000))
		return target
	}
	completed := completedTarget()
	completed.rowsCopied = 990
	out := renderRollout(t, targetRolloutData([]rolloutTarget{sized(copyingTarget(420)), sized(completed), sized(completed), sized(completed)}))

	total := int64(4_000_000_000)
	assert.Contains(t, out, "orders: "+ui.ProgressBarRowCopy(85)+" 85.50%\n", "%s", out)
	assert.Contains(t, out, "Rows: 3,420 / 4,000"+ui.FormatTableSizeClause(&total)+" · ETA: 2m\n", "%s", out)
}

// A rollout no target has reported progress for yet has no table block to
// list its targets under, so it counts them instead, the way the PR comment
// says no details are available yet.
func TestWriteProgress_TargetRollupCountsTargetsWhenNoneHaveReported(t *testing.T) {
	out := renderRollout(t, targetRolloutData([]rolloutTarget{queuedTarget(), queuedTarget(), queuedTarget()}))

	assert.Contains(t, out, "3 of 3 targets have not reported progress yet.", "every target is counted:\n%s", out)
}

// A rollout where one target is still reverting and the other has reverted
// is undoing the change, so the table reads as reverting rather than a bar
// counting the rows the copy once moved, matching the PR comment.
func TestWriteProgress_TargetRollupRevertSpeaksForTheTable(t *testing.T) {
	out := renderRollout(t, targetRolloutData([]rolloutTarget{
		{opState: state.ApplyOperation.Running, status: state.Task.Reverting, rowsCopied: 1000, rowsTotal: 1000},
		{opState: state.ApplyOperation.Running, status: state.Task.Reverted, rowsCopied: 1000, rowsTotal: 1000},
	}))

	assert.Contains(t, out, "↩️ Reverting", "%s", out)
	assert.NotContains(t, out, "99%", "%s", out)
}

// One target copying past its estimate never covers another's unfinished
// copy: each target's rows count only up to its own total, so the percent
// and the rows read what the bar shows.
func TestWriteProgress_TargetRollupOverrunDoesNotMaskAnotherTarget(t *testing.T) {
	out := renderRollout(t, targetRolloutData([]rolloutTarget{
		{opState: state.ApplyOperation.Running, status: state.Task.Running, rowsCopied: 1500, rowsTotal: 1000},
		{opState: state.ApplyOperation.Running, status: state.Task.Running, rowsCopied: 500, rowsTotal: 1000},
	}))

	assert.Contains(t, out, "75.00%", "%s", out)
	assert.Contains(t, out, "Rows: 1,500 / 2,000", "%s", out)
	assert.NotContains(t, out, "99.99%", "%s", out)
}

// A table complete on one target and still queued on another reads half done:
// the queued target's planned rows are in the total, so the percent never
// claims every row is copied while a target has yet to start its copy, and it
// stays whole because the total is partly an estimate.
func TestWriteProgress_TargetRollupQueuedTargetKeepsTableShort(t *testing.T) {
	queued := rolloutTarget{opState: state.ApplyOperation.Pending, status: state.Task.Pending, estimatedRows: new(int64(1_000))}
	out := renderRollout(t, targetRolloutData([]rolloutTarget{completedTarget(), queued}))

	assert.Contains(t, out, "orders: "+ui.ProgressBarRowCopy(50)+" 50%\n", "%s", out)
	assert.Contains(t, out, "Rows: 1,000 / ~2k\n", "%s", out)
	assert.NotContains(t, out, "99.99%", "%s", out)
}

// Targets that copy past their estimates hold the table's bar short of
// complete, with each target's rows clamped to its estimate, the way the PR
// comment rolls them up: no target has the change until it cuts over.
func TestWriteProgress_TargetRollupHoldsPastItsEstimate(t *testing.T) {
	out := renderRollout(t, targetRolloutData([]rolloutTarget{
		{opState: state.ApplyOperation.Running, status: state.Task.Running, rowsCopied: 1200, rowsTotal: 1000},
		{opState: state.ApplyOperation.Running, status: state.Task.Running, rowsCopied: 1100, rowsTotal: 1000},
	}))

	assert.Contains(t, out, "99.99%\n", "%s", out)
	assert.Contains(t, out, "Rows: 2,000 / 2,000\n", "%s", out)
}

// A target that already held the change is settled completed without a
// driver ever starting it, so it reports no table progress. A finished apply
// says so rather than claiming the target has yet to report, and a target
// that failed before reporting is named in the attention list, not counted as
// waiting, while a stopped one is, since it reports once the apply resumes. A
// target a reaper settled to the apply's outcome is completed and never
// started too, but it is not marked as already having the change, so it counts
// as completed rather than claiming its target already had the schema.
func TestWriteProgress_TargetRollupCountsSettledTargetsApart(t *testing.T) {
	ran := completedTarget()
	converged := rolloutTarget{opState: state.ApplyOperation.Completed, alreadyConverged: true}

	finished := targetRolloutData([]rolloutTarget{ran, ran, converged})
	finished.State = state.Apply.Completed
	out := renderRollout(t, finished)
	assert.Contains(t, out, "Targets:      2 completed · 1 already had it")
	assert.Contains(t, out, "1 of 3 targets already had this schema; nothing ran there.")
	assert.NotContains(t, out, "have not reported progress yet", "a finished target is not waiting to report:\n%s", out)

	reaped := rolloutTarget{opState: state.ApplyOperation.Completed}
	settled := targetRolloutData([]rolloutTarget{ran, ran, reaped})
	settled.State = state.Apply.Completed
	out = renderRollout(t, settled)
	assert.Contains(t, out, "Targets:      3 completed")
	assert.NotContains(t, out, "already had", "a reaped target is not one that already had the change:\n%s", out)

	failedEarly := rolloutTarget{opState: state.ApplyOperation.Failed, startedAt: "2026-09-30T12:00:00Z", err: "connection refused"}
	running := targetRolloutData([]rolloutTarget{ran, copyingTarget(400), failedEarly, queuedTarget()})
	out = renderRollout(t, running)
	assert.Contains(t, out, "○ payments-004: queued", "only the queued target is waiting to report:\n%s", out)
	assert.NotContains(t, out, "○ payments-003", "a target that failed before reporting is not queued:\n%s", out)
	assert.NotContains(t, out, "already had this schema")
	assertLess(t, out, "Targets needing attention:", "payments-003 — failed: connection refused")

	caught := rolloutTarget{opState: state.ApplyOperation.Stopped}
	stopped := targetRolloutData([]rolloutTarget{ran, caught, converged})
	stopped.State = state.Apply.Stopped
	out = renderRollout(t, stopped)
	assert.Contains(t, out, "payments-002: stopped", "a stopped target reports once the apply resumes:\n%s", out)
}

// A table finished on payments-001 while payments-002 and payments-003 have
// not reported keeps its bar at its progress across the three, with the other
// two listed as queued, since a target still to run that has reported nothing
// has not started it. A target that settled without reporting tables is no such
// target: a reaped target is complete, so a finished rollout still reads
// complete, and a target that failed before reporting gives the shared DDL no
// subset of targets to name.
func TestWriteProgress_TargetRollupCountsUnreportedTargetsOnTheTable(t *testing.T) {
	ran := completedTarget()
	out := renderRollout(t, targetRolloutData([]rolloutTarget{ran, queuedTarget(), queuedTarget()}))
	assert.Contains(t, out, "33%", "the table is a third of the way through its targets:\n%s", out)
	assert.Contains(t, out, "• Targets: 3 (2 queued, 1 complete)\n"+
		"           ✓ payments-001: 1,000 rows\n"+
		"           ○ payments-002: queued\n"+
		"           ○ payments-003: queued\n", "the unreported targets are queued on the table:\n%s", out)

	reaped := rolloutTarget{opState: state.ApplyOperation.Completed}
	settled := targetRolloutData([]rolloutTarget{ran, ran, reaped})
	settled.State = state.Apply.Completed
	out = renderRollout(t, settled)
	assert.NotContains(t, out, "Complete on", "a reaped target is not queued on the table:\n%s", out)

	failedEarly := rolloutTarget{opState: state.ApplyOperation.Failed, startedAt: "2026-09-30T12:00:00Z", err: "connection refused"}
	failed := targetRolloutData([]rolloutTarget{ran, ran, failedEarly})
	failed.State = state.Apply.Failed
	out = renderRollout(t, failed)
	assert.NotContains(t, out, "targets payments-001, payments-002", "missing detail is no evidence of a different change:\n%s", out)
	assert.NotContains(t, out, "queued", "a failed target is not queued on the table:\n%s", out)
}

// Ten targets run two different statements on one table: nine add a column
// and payments-010 adds an index. The nine are too many to name inline, so
// the label above their DDL counts them and then names every one, since the
// list under the table is bounded and the label is the only place that says
// which targets run that DDL.
func TestWriteProgress_WideTargetSubsetNamesEveryTarget(t *testing.T) {
	targets := make([]rolloutTarget, 10)
	for i := range targets {
		targets[i] = copyingTarget(400)
	}
	targets[9].ddl = "ALTER TABLE `orders` ADD INDEX `idx_region` (`region`)"
	out := renderRollout(t, targetRolloutData(targets))

	names := make([]string, 9)
	for i := range names {
		names[i] = fmt.Sprintf("payments-%03d", i+1)
	}
	assert.Contains(t, out, "9 of 10 targets: "+strings.Join(names, ", "), "every target of the wide subset is named:\n%s", out)
	assert.Contains(t, out, "target payments-010")
}

// Sixty-four targets stay one screen: copying targets are sampled with the
// rest counted, the failed target is always named with its error and the
// data-plane apply to look at, and the table keeps showing the rows still
// moving rather than reading as failed while 19 targets copy.
func TestWriteProgress_SixtyFourTargetRolloutStaysOneScreen(t *testing.T) {
	out := renderRollout(t, wideRollout())

	assert.Less(t, strings.Count(out, "\n"), 50, "the rollout is not a section per target:\n%s", out)
	assert.Contains(t, out, "Targets:      40 completed · 19 running · 4 queued · 1 failed")
	assert.Equal(t, 1, strings.Count(out, "ADD COLUMN `region`"))
	assert.NotContains(t, out, "❌ Failed", "a table still copying on 19 targets does not read as failed")
	assert.Contains(t, out, "• Targets: 64 (1 failed, 19 copying, 4 queued, 40 complete)\n"+
		"           ✗ payments-041: failed\n"+
		"           ◉ payments-042: 51.00% · 510 / 1,000 rows · ETA: 2m\n"+
		"           ◉ payments-043: 52.00% · 520 / 1,000 rows · ETA: 2m\n"+
		"           ◉ payments-044: 53.00% · 530 / 1,000 rows · ETA: 2m\n"+
		"           ◉ payments-045: 54.00% · 540 / 1,000 rows · ETA: 2m\n"+
		"           ... 15 more copying targets\n",
		"the failure and the four slowest copiers are named; the rest are counted")
	assertLess(t, out, "Targets needing attention:", "❌ payments-041 — failed: Error 1062: Duplicate entry 'x' for key 'orders.idx'")
	assertLess(t, out, "payments-041 — failed", "External operation ID: spirit-op-041")
	assertLess(t, out, "External operation ID: spirit-op-041", "External apply ID: spirit-041")
	assert.True(t, strings.HasSuffix(out, "schemabot stop apply-7f3c -e production\n"), "%s", out)
}

// A change that failed on all 64 targets still stays short: the table counts
// its failed targets on its own line, as the PR comment does, and the attention
// list caps its own entries, so the output does not grow by a line per target.
func TestWriteProgress_AllTargetsFailedStaysBounded(t *testing.T) {
	var targets []rolloutTarget
	for range 64 {
		targets = append(targets, rolloutTarget{
			opState: state.ApplyOperation.Failed, status: state.Task.Failed, rowsCopied: 300, rowsTotal: 1000,
			err: "Error 1062: Duplicate entry",
		})
	}
	data := targetRolloutData(targets)
	data.State = state.Apply.Failed

	out := renderRollout(t, data)
	assert.Contains(t, out, "~ orders: ❌ Failed · 64 failed\n", "the table counts its failed targets:\n%s", out)
	assert.NotContains(t, out, "✗ payments-", "a settled table lists no targets:\n%s", out)
	assert.Contains(t, out, "…and 44 more")
	assert.Less(t, strings.Count(out, "\n"), 60, "the output does not grow by a line per failed target:\n%s", out)
}

// With no target copying, the table's line reads as its most urgent state.
func TestWriteProgress_TargetRollupWithNothingCopyingReadsAsFailed(t *testing.T) {
	data := targetRolloutData([]rolloutTarget{
		completedTarget(),
		{opState: state.ApplyOperation.Failed, status: state.Task.Failed, rowsCopied: 300, rowsTotal: 1000, err: "Error 1062: Duplicate entry"},
	})

	out := renderRollout(t, data)
	assert.Contains(t, out, "❌ Failed")
	assert.NotContains(t, out, "schemabot stop", "a failed apply refuses stop")
}

// Targets that hold different schemas run different DDL on a table, so the
// rollup shows a block per DDL, each naming the targets it runs on. Once every target of an apply that
// defers cutover waits for it, the cutover is the one command and stop is not
// offered beside it.
func TestWriteProgress_DivergedTargetsWaitingForCutover(t *testing.T) {
	waiting := rolloutTarget{opState: state.ApplyOperation.WaitingForCutover, status: state.Task.WaitingForCutover, rowsCopied: 1000, rowsTotal: 1000}
	zone := waiting
	zone.ddl = "ALTER TABLE `orders` ADD COLUMN `zone` varchar(8)"
	data := targetRolloutData([]rolloutTarget{waiting, waiting, zone})
	data.State = state.Apply.WaitingForCutover
	data.Options = map[string]string{"defer_cutover": "true"}
	for i := range data.Operations {
		data.Operations[i].CutoverPolicy = storage.CutoverPolicyRolling
		data.Operations[i].OnFailure = storage.OnFailureHalt
	}

	out := renderRollout(t, data)
	assertLess(t, out, "       targets payments-001, payments-002\n", "ADD COLUMN `region`")
	assertLess(t, out, "ADD COLUMN `region`", "       target payments-003\n")
	assertLess(t, out, "       target payments-003\n", "ADD COLUMN `zone`")
	assert.NotContains(t, out, "▸", "each DDL names its targets rather than heading a group")
	assert.True(t, strings.HasSuffix(out, "To run the cutover for prod/payments-001:\n  schemabot cutover apply-7f3c -e production\n"),
		"the cutover closes the output:\n%s", out)
	assert.NotContains(t, out, "schemabot stop", "targets only waiting for cutover keep the cutover as the one command")
}

// A rollout paused after a failure waits for an operator to choose: release
// lets the held targets proceed and stop parks the apply, so both are offered.
func TestFormatRolloutFooter_PausedOffersReleaseThenStop(t *testing.T) {
	data := targetRolloutData([]rolloutTarget{
		{opState: state.ApplyOperation.Failed, status: state.Task.Failed, err: "Error 1062"},
		queuedTarget(),
	})
	for i := range data.Operations {
		data.Operations[i].CutoverPolicy = storage.CutoverPolicyRolling
		data.Operations[i].OnFailure = storage.OnFailurePause
	}

	out := renderRollout(t, data)
	assertLess(t, out, "to let the held deployments proceed:\n  schemabot release apply-7f3c -e production",
		"To stop this schema change:\n  schemabot stop apply-7f3c -e production")
}

// An engine whose control command is cancel is offered cancel, not stop.
func TestFormatRolloutFooter_PlanetScaleOffersCancel(t *testing.T) {
	data := targetRolloutData([]rolloutTarget{completedTarget(), copyingTarget(400)})
	data.Engine = "PlanetScale"

	out := renderRollout(t, data)
	assert.Contains(t, out, "To cancel this schema change:\n  schemabot cancel apply-7f3c -e production")
	assert.NotContains(t, out, "schemabot stop")
}

// An engine decides per target whether an ALTER applies instantly, so the
// rolled-up table reads "Applied instantly" only when every target that ran
// the change reports it instant; one target that copied rows makes it read
// complete instead.
func TestWriteProgress_TargetRollupIsInstantOnlyWhenEveryTargetIs(t *testing.T) {
	instant := completedTarget()
	instant.isInstant = true
	completedRollout := func(targets ...rolloutTarget) ProgressData {
		data := targetRolloutData(targets)
		data.State = state.Apply.Completed
		return data
	}

	mixed := renderRollout(t, completedRollout(instant, completedTarget()))
	assert.NotContains(t, mixed, "Applied instantly", "a target that copied rows keeps the change from reading instant:\n%s", mixed)
	assert.Contains(t, mixed, "✓ Complete")

	allInstant := renderRollout(t, completedRollout(instant, instant))
	assert.Contains(t, allInstant, "⚡ Applied instantly")
}

// A target that has finished its row copy and waits for cutover still counts
// toward the table's rows, so a rollout with one target waiting at 100% and
// one copying at 20% reads 60% copied, not the 20% of the copying target
// alone. Each target keeps its place in the rollout's order.
func TestWriteProgress_TargetRollupSumsTargetsPastRowCopy(t *testing.T) {
	waiting := rolloutTarget{opState: state.ApplyOperation.WaitingForCutover, status: state.Task.WaitingForCutover, rowsCopied: 1000, rowsTotal: 1000}

	out := renderRollout(t, targetRolloutData([]rolloutTarget{waiting, copyingTarget(200)}))
	assert.Contains(t, out, "60.00%", "the bar sums every target past the start of its copy:\n%s", out)
	assert.Contains(t, out, "Rows: 1,200 / 2,000 · ETA: 2m")
	assert.Contains(t, out, "• Targets: 2 (1 copying, 1 waiting for cutover)\n"+
		"           ● payments-001: waiting for cutover\n"+
		"           ◉ payments-002: 20.00% · 200 / 1,000 rows · ETA: 2m\n")
}

// A four-target rollout part-way through: payments-001 is checksumming,
// payments-002 waits for cutover, payments-003 copies and payments-004 has not
// started. Each target keeps its place in the rollout's order whatever phase
// it is in, so the target still verifying reads first rather than below the
// one waiting for cutover; every working phase is marked working, the
// checksum's own progress is shown, and the table keeps its bar since no
// target has completed it yet.
func TestWriteProgress_TargetRollupListsTargetsInRolloutOrder(t *testing.T) {
	checksumming := rolloutTarget{
		opState: state.ApplyOperation.Running, status: state.Task.Checksumming, rowsCopied: 1000, rowsTotal: 1000,
		checksumChecked: 400, checksumTotal: 1000,
	}
	waiting := rolloutTarget{opState: state.ApplyOperation.WaitingForCutover, status: state.Task.WaitingForCutover, rowsCopied: 1000, rowsTotal: 1000}
	out := renderRollout(t, targetRolloutData([]rolloutTarget{checksumming, waiting, copyingTarget(500), queuedTarget()}))

	assert.Contains(t, out, "~ orders: "+ui.ProgressBarRowCopy(62)+" 62%\n", "the bar holds until every target completes:\n%s", out)
	assert.Contains(t, out, "• Targets: 4 (1 copying, 1 waiting for cutover, 1 checksumming, 1 queued)\n"+
		"           ◉ payments-001: checksumming 40.00% · 400 / 1,000 rows verified\n"+
		"           ● payments-002: waiting for cutover\n"+
		"           ◉ payments-003: 50.00% · 500 / 1,000 rows · ETA: 2m\n"+
		"           ○ payments-004: queued\n", "%s", out)
}

// A wide rollout past its row copy counts the phase each target is in, so
// the summary names catching up and checksumming rather than reading
// "(none)". A target working past its copy is as live as a copying one, so
// the first few are named in order and the rest counted.
func TestWriteProgress_WideTargetRollupNamesEveryPhase(t *testing.T) {
	var targets []rolloutTarget
	for i := range 12 {
		status := state.Task.Checksumming
		if i < 3 {
			status = state.Task.CatchingUp
		}
		targets = append(targets, rolloutTarget{opState: state.ApplyOperation.Running, status: status, rowsCopied: 1000, rowsTotal: 1000})
	}

	out := renderRollout(t, targetRolloutData(targets))
	assert.Contains(t, out, "• Targets: 12 (3 catching up, 9 checksumming)\n"+
		"           ◉ payments-001: catching up\n"+
		"           ◉ payments-002: catching up\n"+
		"           ◉ payments-003: catching up\n"+
		"           ◉ payments-004: checksumming\n"+
		"           ... 8 more targets past copying\n", "%s", out)
	assert.NotContains(t, out, "(none)")
}

// An apply that does not defer cutover is cut over by SchemaBot as each
// member becomes ready, so the footer says so instead of handing the operator
// a cutover command, and keeps stop while a target is still copying.
func TestFormatRolloutFooter_CutoverNotDeferredNeedsNoAction(t *testing.T) {
	waiting := rolloutTarget{opState: state.ApplyOperation.WaitingForCutover, status: state.Task.WaitingForCutover, rowsCopied: 1000, rowsTotal: 1000}
	data := targetRolloutData([]rolloutTarget{waiting, copyingTarget(400)})
	for i := range data.Operations {
		data.Operations[i].CutoverPolicy = storage.CutoverPolicyRolling
		data.Operations[i].OnFailure = storage.OnFailureHalt
	}

	out := renderRollout(t, data)
	assertLess(t, out, "SchemaBot will run the cutover for prod/payments-001 next — no action needed.",
		"To stop this schema change:\n  schemabot stop apply-7f3c -e production")
	assert.NotContains(t, out, "schemabot cutover", "%s", out)
}

// The same table changed in two namespaces is two changes, so the rollup
// heads each with its namespace rather than printing two identical blocks.
func TestWriteProgress_TargetRollupGroupsTablesByNamespace(t *testing.T) {
	data := targetRolloutData([]rolloutTarget{copyingTarget(400), copyingTarget(600)})
	var tables []TableProgress
	for _, table := range data.Tables {
		for _, ns := range []string{"orders", "billing"} {
			table.Namespace, table.TableName = ns, "users"
			table.DDL = "ALTER TABLE `users` ADD COLUMN `" + ns + "_region` varchar(32)"
			tables = append(tables, table)
		}
	}
	data.Tables = tables

	out := renderRollout(t, data)
	assertLess(t, out, "── orders ──", "ADD COLUMN `orders_region`")
	assertLess(t, out, "ADD COLUMN `orders_region`", "── billing ──")
	assertLess(t, out, "── billing ──", "ADD COLUMN `billing_region`")
	assert.Equal(t, 1, strings.Count(out, "── orders ──"), "%s", out)
	assert.Equal(t, 1, strings.Count(out, "── billing ──"), "%s", out)
}

// Each target keeps `orders` in a schema of its own name, and keeps `users`
// in both `billing` and `shipping`. The `orders` change spans the targets'
// schemas, so it is listed first with no heading, and the two `users` changes
// keep their schema headings, so they still read as two tables.
func TestWriteProgress_TargetRollupKeepsHeadingsBesideATableAcrossSchemas(t *testing.T) {
	data := targetRolloutData([]rolloutTarget{copyingTarget(400), copyingTarget(600)})
	var tables []TableProgress
	for i, table := range data.Tables {
		orders := table
		orders.Namespace = fmt.Sprintf("orders_%d", i)
		tables = append(tables, orders)
		for _, ns := range []string{"billing", "shipping"} {
			users := table
			users.Namespace, users.TableName = ns, "users"
			users.DDL = "ALTER TABLE `users` ADD COLUMN `region` varchar(32)"
			tables = append(tables, users)
		}
	}
	data.Tables = tables

	out := renderRollout(t, data)
	assert.NotContains(t, out, "── orders_", "%s", out)
	assert.Equal(t, 1, strings.Count(out, "~ orders:"), "%s", out)
	assertLess(t, out, "~ orders:", "── billing ──")
	assertLess(t, out, "── billing ──", "── shipping ──")
	assert.Equal(t, 2, strings.Count(out, "~ users:"), "%s", out)
	assert.NotContains(t, out, "\n\n\n  ── billing ──", "one blank line separates the headings from the table above:\n%s", out)
}

// payments-001 and payments-002 alter `customers` while payments-003 and
// payments-004 create it, and `orders` is copying on two targets. The running
// CREATE copies no rows, so it reads as applying, never as copying, and the
// two `customers` entries sit next to each other ahead of `orders`, so the
// listing reads as the two tables the rollout changes.
func TestWriteProgress_TargetRollupCreateAppliesAndListsBesideItsAlter(t *testing.T) {
	out := renderRollout(t, mixedStatementsRolloutData())

	assert.Contains(t, out, "• Targets: 2 (1 applying, 1 complete)", "%s", out)
	assert.Contains(t, out, "◉ payments-004: applying", "%s", out)
	assert.NotContains(t, out, "payments-004: copying", "%s", out)
	assert.Contains(t, out, "• Targets: 4 (2 copying, 1 queued, 1 complete)", "the ALTER of orders still copies rows: %s", out)

	assertLess(t, out, "CREATE TABLE `customers`", "ALTER TABLE `customers`")
	assertLess(t, out, "ALTER TABLE `customers`", "ALTER TABLE `orders`")
}

// A table on which no target is still working and one has halted reads as
// its halt. A stopped table reads the way a stopped table of one target does,
// its bar and rows at where its targets stopped, each target counted as far
// as it copied; a table halted any other way has no bar or rows line, since
// its rows would cover only the targets that finished. A table with a stopped
// target lists its targets, each stopped
// target's line saying where it stopped, since that is where it resumes, even
// when a failed sibling makes the table read as failed; any other counts on
// its own line the targets that finished or failed. "not started" is said only when no
// target got as far as a row.
func TestWriteProgress_HaltedTargetRollupReadsAsItsHalt(t *testing.T) {
	stoppedAt := func(copied int64) rolloutTarget {
		return rolloutTarget{opState: state.ApplyOperation.Stopped, status: state.Task.Stopped, rowsCopied: copied, rowsTotal: 1000, startedAt: "2026-09-30T12:00:00Z"}
	}
	failedAt := func(copied int64) rolloutTarget {
		return rolloutTarget{opState: state.ApplyOperation.Failed, status: state.Task.Failed, rowsCopied: copied, rowsTotal: 1000, err: "Error 1062: Duplicate entry"}
	}
	cancelledBeforeCopying := rolloutTarget{opState: state.ApplyOperation.Cancelled, status: state.Task.Cancelled, rowsTotal: 1000}
	for name, tc := range map[string]struct {
		targets []rolloutTarget
		line    string
		rows    string
		listing []string
	}{
		"two targets stopped part-way": {
			targets: []rolloutTarget{stoppedAt(400), stoppedAt(400)},
			line:    "~ orders: " + ui.ProgressBarStopped(40) + " ⏹️ Stopped at 40.00%\n",
			rows:    "• Rows: 800 / 2,000\n",
			listing: []string{"• Targets: 2 (2 stopped)", "○ payments-001: stopped at 40.00% · 400 / 1,000 rows", "○ payments-002: stopped at 40.00% · 400 / 1,000 rows"},
		},
		"one target done and one stopped part-way": {
			targets: []rolloutTarget{completedTarget(), stoppedAt(400)},
			line:    "~ orders: " + ui.ProgressBarStopped(70) + " ⏹️ Stopped at 70.00%\n",
			rows:    "• Rows: 1,400 / 2,000\n",
			listing: []string{"• Targets: 2 (1 stopped, 1 complete)", "✓ payments-001: 1,000 rows", "○ payments-002: stopped at 40.00% · 400 / 1,000 rows"},
		},
		"one target done and one failed part-way": {
			targets: []rolloutTarget{completedTarget(), failedAt(300)},
			line:    "~ orders: ❌ Failed · 1 complete, 1 failed\n",
		},
		"one target done, one failed, and two stopped part-way": {
			targets: []rolloutTarget{completedTarget(), failedAt(300), stoppedAt(400), stoppedAt(400)},
			line:    "~ orders: ❌ Failed\n",
			listing: []string{"• Targets: 4 (1 failed, 2 stopped, 1 complete)", "✓ payments-001: 1,000 rows", "✗ payments-002: failed", "○ payments-003: stopped at 40.00% · 400 / 1,000 rows", "○ payments-004: stopped at 40.00% · 400 / 1,000 rows"},
		},
		"one target done and one cancelled before copying": {
			targets: []rolloutTarget{completedTarget(), cancelledBeforeCopying},
			line:    "~ orders: 🚫 Cancelled · 1 complete\n",
		},
		"every target cancelled before copying": {
			targets: []rolloutTarget{cancelledBeforeCopying, cancelledBeforeCopying},
			line:    "~ orders: 🚫 Cancelled (not started)\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			out := renderRollout(t, targetRolloutData(tc.targets))
			assert.Contains(t, out, tc.line, "the table reads as its halt:\n%s", out)
			if len(tc.listing) == 0 {
				assert.NotContains(t, out, "• Targets:", "only a table with a stopped target lists its targets:\n%s", out)
			} else {
				prev := tc.line
				for _, line := range tc.listing {
					assertLess(t, out, prev, line)
					prev = line
				}
			}
			if tc.rows == "" {
				assert.NotContains(t, out, "Rows:", "no summed rows speak for a table halted short of a stop:\n%s", out)
			} else {
				assert.Contains(t, out, tc.rows, "a stopped table sums the rows its targets copied:\n%s", out)
			}
			assert.NotContains(t, out, "was waiting for cutover")
			if !strings.Contains(tc.line, "not started") {
				assert.NotContains(t, out, "not started")
			}
		})
	}
}

// A halting failure beside a target a driver already started leaves the
// rollout active, and a new apply is refused until it settles: the footer
// offers stop first and says retry opens once the apply finishes or is
// stopped, whether the sibling is still copying or only waits for cutover.
// The PR comment's footer decides the same way.
func TestFormatRolloutFooter_FailureOnActiveRolloutOffersStopFirst(t *testing.T) {
	waiting := rolloutTarget{opState: state.ApplyOperation.WaitingForCutover, status: state.Task.WaitingForCutover, rowsCopied: 1000, rowsTotal: 1000}
	for name, sibling := range map[string]rolloutTarget{
		"beside a target still copying":       copyingTarget(400),
		"beside a target waiting for cutover": waiting,
	} {
		t.Run(name, func(t *testing.T) {
			data := targetRolloutData([]rolloutTarget{
				{opState: state.ApplyOperation.Failed, status: state.Task.Failed, rowsCopied: 300, rowsTotal: 1000, err: "Error 1062"},
				sibling,
			})
			data.Options = map[string]string{"defer_cutover": "true"}
			for i := range data.Operations {
				data.Operations[i].OnFailure = storage.OnFailureHalt
			}

			out := renderRollout(t, data)
			assert.True(t, strings.HasSuffix(out, "To stop this schema change:\n  schemabot stop apply-7f3c -e production\n"+presentation.RetryOnceSettledNote+"\n"),
				"stop closes the footer, followed by when retry opens up:\n%s", out)
			assert.NotContains(t, out, "schemabot apply", "a new apply is refused until this one settles:\n%s", out)
		})
	}
}

// Once a failed rollout is terminal its footer is the retry, and the label
// says that the new apply plans again from the live schema and runs only
// what is not applied yet.
func TestFormatRolloutFooter_TerminalFailureOffersRetryThatResumes(t *testing.T) {
	data := targetRolloutData([]rolloutTarget{
		completedTarget(),
		{opState: state.ApplyOperation.Failed, status: state.Task.Failed, rowsCopied: 300, rowsTotal: 1000, err: "Error 1062"},
	})

	out := renderRollout(t, data)
	assert.True(t, strings.HasSuffix(out, "To retry once the failure above is resolved — a new apply plans again from the live schema and runs only what is not applied yet:\n  schemabot apply -s <schema_dir> -e production\n"),
		"the retry closes the footer:\n%s", out)
	assert.NotContains(t, out, "schemabot stop")
	assert.NotContains(t, out, presentation.RetryOnceSettledNote)
}

// The watch view renders a rollout on every frame, so the rollup reads each
// target's tables from one index built per render rather than walking and
// copying every table of the apply once per target and table it rolls up: a
// render allocates in proportion to the apply's tables, not to targets times
// tables.
func TestFormatTargetRollup_AllocationDoesNotScaleWithTargetsTimesTables(t *testing.T) {
	const targetCount, tableCount = 200, 10
	var targets []rolloutTarget
	for range targetCount {
		targets = append(targets, copyingTarget(400))
	}
	data := targetRolloutData(targets)
	var tables []TableProgress
	for _, table := range data.Tables {
		for n := range tableCount {
			table.TableName = fmt.Sprintf("orders_%02d", n)
			tables = append(tables, table)
		}
	}
	data.Tables = tables
	model := presentation.Derive(ProgressOperationsForPresentation(data.Operations, data.Tables, data.Released))
	groups := model.Groups()
	require.Len(t, groups, 1)
	view := RolloutView{ApplyID: data.ApplyID, Environment: data.Environment, Engine: data.Engine, Model: model, Tables: data.Tables}

	// Measured as a benchmark's bytes per render, averaged over many renders,
	// so an allocation elsewhere in the process during one render does not
	// count against it.
	result := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			FormatTargetRollup(view, groups[0])
		}
	})
	tablesBytes := uint64(len(tables)) * uint64(unsafe.Sizeof(TableProgress{}))
	allocated := uint64(result.AllocedBytesPerOp())
	t.Logf("allocated %d bytes for %d bytes of tables", allocated, tablesBytes)
	assert.Less(t, allocated, 20*tablesBytes, "a render allocates in proportion to the tables, not to targets times tables")
}

// A rolled-up table reads its progress across every target until all of them
// complete: one target half copied out of 64 reads 1%, as does one copying
// beside 63 failed, since a failed target has not landed the change. A table
// finished on 63 targets and queued on the last stays short of complete, as it
// does with one target in its revert window and one queued. A table every
// target finished carries no count.
func TestFormatTargetRollup_TableCountsItsTargets(t *testing.T) {
	queuedWithRow := rolloutTarget{opState: state.ApplyOperation.Pending, status: state.Task.Pending, rowsTotal: 1000}
	failed := rolloutTarget{opState: state.ApplyOperation.Failed, status: state.Task.Failed, rowsCopied: 300, rowsTotal: 1000, err: "Error 1062: Duplicate entry"}
	repeat := func(target rolloutTarget, n int) []rolloutTarget {
		targets := make([]rolloutTarget, n)
		for i := range targets {
			targets[i] = target
		}
		return targets
	}
	for name, tc := range map[string]struct {
		targets []rolloutTarget
		line    string
		counts  string
	}{
		"one of 64 started": {
			targets: append([]rolloutTarget{copyingTarget(500)}, repeat(queuedWithRow, 63)...),
			line:    "~ orders: " + ui.ProgressBarRowCopy(1) + " 1%\n",
			counts:  "• Rows: 500 / 1,000 across 1 of 64 targets · ETA: ≥ 2m\n       • Targets: 64 (1 copying, 63 queued)\n",
		},
		"one copying beside 63 failed": {
			targets: append([]rolloutTarget{copyingTarget(500)}, repeat(failed, 63)...),
			line:    "~ orders: " + ui.ProgressBarRowCopy(1) + " 1%\n",
			counts:  "• Rows: 500 / 1,000 across 1 of 64 targets · ETA: 2m\n       • Targets: 64 (63 failed, 1 copying)\n",
		},
		"63 complete and one queued": {
			targets: append(repeat(completedTarget(), 63), queuedWithRow),
			line:    "~ orders: " + ui.ProgressBarRowCopy(98) + " 98%\n",
			counts:  "• Targets: 64 (1 queued, 63 complete)\n",
		},
		"one in its revert window and one queued": {
			targets: []rolloutTarget{{opState: state.ApplyOperation.RevertWindow, status: state.Task.RevertWindow, rowsCopied: 1000, rowsTotal: 1000}, queuedWithRow},
			line:    "~ orders: " + ui.ProgressBarRowCopy(50) + " 50%\n",
			counts:  "• Targets: 2 (1 revert window open, 1 queued)\n           ● payments-001: revert window open\n           ○ payments-002: queued\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			out := renderRollout(t, targetRolloutData(tc.targets))
			assert.Contains(t, out, tc.line, "%s", out)
			assertLess(t, out, tc.line, tc.counts)
		})
	}

	t.Run("every target complete", func(t *testing.T) {
		data := targetRolloutData(repeat(completedTarget(), 3))
		data.State = state.Apply.Completed
		out := renderRollout(t, data)
		assert.Contains(t, out, "~ orders: "+ui.ProgressBarComplete()+" ✓ Complete\n", "%s", out)
		assert.NotContains(t, out, "of 3 targets", "%s", out)
	})
}

// A queued target counts toward the table's rows by the plan's estimate, so
// the total spans every target from the start instead of reading the one
// copying target's rows as the table's. The bar is the rows copied over that
// total, and it leads from the copy's start, at 0% with the total ahead. The
// estimate makes the total approximate and the ETA a floor. Before any target
// starts, the table shows the estimate summed across its targets.
func TestFormatTargetRollup_QueuedTargetsCountByPlannedRows(t *testing.T) {
	queued := func(rows int64) rolloutTarget {
		return rolloutTarget{opState: state.ApplyOperation.Pending, status: state.Task.Pending, estimatedRows: &rows}
	}

	out := renderRollout(t, targetRolloutData([]rolloutTarget{copyingTarget(500), queued(1_200), queued(1_800)}))
	assert.Contains(t, out, "~ orders: "+ui.ProgressBarRowCopy(12)+" 12%\n", "%s", out)
	assert.Contains(t, out, "Rows: 500 / ~4k · ETA: ≥ "+ui.FormatETA(120)+"\n", "%s", out)

	out = renderRollout(t, targetRolloutData([]rolloutTarget{queued(1_000), queued(1_200), queued(1_800)}))
	assert.Contains(t, out, "Rows: ~4k across 3 targets\n", "%s", out)

	// Once the copy starts, the bar leads at 0% with the rows ahead, before
	// any row moves and before the first target reports its total. A target
	// still to run stays queued and says how much it will copy.
	started := rolloutTarget{opState: state.ApplyOperation.Running, status: state.Task.Running, estimatedRows: new(int64(1_000))}
	out = renderRollout(t, targetRolloutData([]rolloutTarget{started, queued(1_200), queued(1_800)}))
	assert.Contains(t, out, "~ orders: "+ui.ProgressBarRowCopy(0)+" 0%\n", "%s", out)
	assert.Contains(t, out, "Rows: 0 / ~4k\n", "%s", out)
	assert.Contains(t, out, "○ payments-002: queued · ~1.2k rows\n", "%s", out)
	assert.Contains(t, out, "○ payments-003: queued · ~1.8k rows\n", "%s", out)

	// Each target copies its own data, so the planned size is summed across
	// the targets like the rows, and only while every target carries one.
	sized := func(rows, bytes int64) rolloutTarget {
		target := queued(rows)
		target.estimatedBytes = &bytes
		return target
	}
	totalBytes := int64(6_000_000_000)
	out = renderRollout(t, targetRolloutData([]rolloutTarget{sized(1_000, 1_000_000_000), sized(1_200, 2_000_000_000), sized(1_800, 3_000_000_000)}))
	assert.Contains(t, out, "Rows: ~4k across 3 targets"+ui.FormatTableSizeClause(&totalBytes)+"\n", "%s", out)
	out = renderRollout(t, targetRolloutData([]rolloutTarget{sized(1_000, 1_000_000_000), sized(1_200, 2_000_000_000), queued(1_800)}))
	assert.Contains(t, out, "Rows: ~4k across 3 targets\n", "a size summed without every target would understate the table:\n%s", out)
	copying := copyingTarget(500)
	copying.estimatedBytes = new(int64(1_000_000_000))
	out = renderRollout(t, targetRolloutData([]rolloutTarget{copying, sized(1_200, 2_000_000_000), queuedTarget()}))
	assert.NotContains(t, out, ui.FormatTableSizeClause(new(int64(3_000_000_000))), "a target that has reported nothing has no size to add:\n%s", out)

	// A target that has reported nothing has no estimate to add, so a sum of
	// the others would understate the table and none is shown.
	out = renderRollout(t, targetRolloutData([]rolloutTarget{queued(1_000), queued(1_200), queuedTarget()}))
	assert.NotContains(t, out, "~2k", "%s", out)
	assert.NotContains(t, out, "Rows: ~", "%s", out)
}

// A target past its copy that reports no rows copied an empty table, so its
// zero is the engine's answer: the plan's estimate does not stand in for it,
// and the table's total is the rows the targets reported.
func TestFormatTargetRollup_PostCopyZeroIsNotEstimated(t *testing.T) {
	stale := int64(900)
	emptyTable := rolloutTarget{opState: state.ApplyOperation.WaitingForCutover, status: state.Task.WaitingForCutover, estimatedRows: &stale}

	out := renderRollout(t, targetRolloutData([]rolloutTarget{copyingTarget(500), emptyTable}))
	assert.Contains(t, out, "Rows: 500 / 1,000 · ETA: "+ui.FormatETA(120)+"\n", "%s", out)
	assert.NotContains(t, out, "/ ~", "%s", out)
}

// A failed target is named with its own data-plane identifiers, read from the
// same member as its state and error. A target that already held the change
// sits ahead of it here, so a lookup that paired the failure with another
// row by position would name the converged target's apply instead.
func TestFormatTargetRollup_FailedTargetNamesItsOwnIdentifiers(t *testing.T) {
	converged := completedTarget()
	converged.externalID, converged.externalOperationID = "spirit-001", "spirit-op-001"
	failed := rolloutTarget{opState: state.ApplyOperation.Failed, status: state.Task.Failed, rowsCopied: 300, rowsTotal: 1000,
		err: "Error 1062: Duplicate entry", externalID: "spirit-002", externalOperationID: "spirit-op-002", startedAt: "2026-09-30T12:00:00Z"}
	running := copyingTarget(500)
	running.externalID, running.externalOperationID, running.startedAt = "spirit-003", "spirit-op-003", "2026-09-30T12:00:00Z"

	out := renderRollout(t, targetRolloutData([]rolloutTarget{converged, failed, running}))
	_, attention, found := strings.Cut(out, "Targets needing attention:")
	require.True(t, found, "%s", out)
	assert.Contains(t, attention, "❌ payments-002 — failed: Error 1062: Duplicate entry\n"+
		"      External operation ID: spirit-op-002\n"+
		"      External apply ID: spirit-002\n", "%s", out)
	assert.NotContains(t, attention, "spirit-001", "%s", out)
	assert.NotContains(t, attention, "spirit-003", "%s", out)
}

// A rolling rollout four targets wide, with the first target part-way through
// its three tables, lists the rolled-up tables the way the PR comment does: the
// table a target is copying, then the one finished on that target and queued on
// the rest, then the one no target has started.
func TestWriteProgress_TargetRollupListsTablesWhereTheRolloutIs(t *testing.T) {
	data := targetRolloutData([]rolloutTarget{copyingTarget(970), queuedTarget(), queuedTarget(), queuedTarget()})
	data.Tables = nil
	for i, op := range data.Operations {
		for _, name := range []string{"invoices", "orders", "refunds"} {
			table := TableProgress{
				Deployment: "prod", Target: op.Target, Namespace: "orders", TableName: name, ChangeType: "alter",
				DDL: "ALTER TABLE `" + name + "` ADD COLUMN `note` text", Status: state.Task.Pending,
			}
			if i == 0 {
				switch name {
				case "orders":
					table.Status, table.RowsCopied, table.RowsTotal, table.PercentComplete = state.Task.Completed, 1000, 1000, 100
				case "refunds":
					table.Status, table.RowsCopied, table.RowsTotal, table.PercentComplete, table.ETASeconds = state.Task.Running, 970, 1000, 97, 30
				}
			}
			data.Tables = append(data.Tables, table)
		}
	}

	out := renderRollout(t, data)
	assertLess(t, out, "ALTER TABLE `refunds`", "ALTER TABLE `orders`")
	assertLess(t, out, "ALTER TABLE `orders`", "ALTER TABLE `invoices`")
}

// A rolling rollout three targets wide, where only the first target has
// reported its tables, ranks the targets still waiting their turn as queued on
// every table: the table finished on the first target leads the one it has not
// started, the order the PR comment lists them in.
func TestWriteProgress_TargetRollupRanksUnreportedTargetsAsQueued(t *testing.T) {
	data := targetRolloutData([]rolloutTarget{copyingTarget(970), queuedTarget(), queuedTarget()})
	data.Tables = nil
	for _, name := range []string{"invoices", "orders"} {
		table := TableProgress{
			Deployment: "prod", Target: data.Operations[0].Target, Namespace: "orders", TableName: name, ChangeType: "alter",
			DDL: "ALTER TABLE `" + name + "` ADD COLUMN `note` text", Status: state.Task.Pending,
		}
		if name == "orders" {
			table.Status, table.RowsCopied, table.RowsTotal, table.PercentComplete = state.Task.Completed, 1000, 1000, 100
		}
		data.Tables = append(data.Tables, table)
	}

	out := renderRollout(t, data)
	assert.Contains(t, out, "Targets: 3 (2 queued, 1 complete)", "the unreported targets are queued on the table:\n%s", out)
	assertLess(t, out, "ALTER TABLE `orders`", "ALTER TABLE `invoices`")
}

// A rollout run table by table has a row per target and table: payments-001
// finished `bikes` and is queued for `docks`, while payments-002 still copies
// `bikes`. The deployment is one section listing both tables, each table
// counting the two targets, not the four rows, and the deployment line counts
// the tables done, in the words of the PR comment's headline. The table still
// copying lists its targets; the one queued on every target does not.
func TestWriteProgress_TableByTableRolloutCountsTargets(t *testing.T) {
	step := map[string]int{"bikes": 1, "docks": 2}
	row := func(target, table, opState, status string, copied int64) (ProgressOperation, TableProgress) {
		percent := int(copied * 100 / 1000)
		return ProgressOperation{
				Deployment: "prod", Target: target, OperationKey: target + "/" + table, OperationKind: storage.ApplyOperationKindWork,
				State: opState, CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureContinue, RolloutStep: step[table],
			}, TableProgress{
				Deployment: "prod", Target: target, Namespace: "orders", TableName: table, ChangeType: "alter",
				DDL: "ALTER TABLE `" + table + "` ADD COLUMN `region` varchar(32)", Status: status,
				RowsCopied: copied, RowsTotal: 1000, PercentComplete: percent,
			}
	}
	data := ProgressData{ApplyID: "apply-7f3c", Database: "orders", Environment: "production", Engine: "Spirit", State: state.Apply.Running}
	for _, r := range [][2]any{
		{"payments-001", "bikes"}, {"payments-002", "bikes"}, {"payments-001", "docks"}, {"payments-002", "docks"},
	} {
		target, table := r[0].(string), r[1].(string)
		opState, status, copied := state.ApplyOperation.Pending, state.Task.Pending, int64(0)
		switch {
		case target == "payments-001" && table == "bikes":
			opState, status, copied = state.ApplyOperation.Completed, state.Task.Completed, 1000
		case target == "payments-002" && table == "bikes":
			opState, status, copied = state.ApplyOperation.Running, state.Task.Running, 400
		}
		op, tp := row(target, table, opState, status, copied)
		data.Operations = append(data.Operations, op)
		data.Tables = append(data.Tables, tp)
	}

	out := renderRollout(t, data)

	assert.Equal(t, 1, strings.Count(out, "🔄 0 of 2 tables done on 2 targets\n"), "one section for the deployment:\n%s", out)
	assert.NotContains(t, out, "Tables:", "the deployment line carries the table count, not the box:\n%s", out)
	assert.Equal(t, 1, strings.Count(out, "~ bikes:"))
	assert.Equal(t, 1, strings.Count(out, "~ docks: ⏳ Queued\n"))
	assert.Equal(t, 1, strings.Count(out, "• Targets: 2 (1 copying, 1 complete)"), "only the copying table lists its targets:\n%s", out)
	assert.Equal(t, 1, strings.Count(out, "• Targets:"), "only the copying table lists its targets:\n%s", out)
	assert.Contains(t, out, "◉ payments-002: 40.00% · 400 / 1,000 rows\n\n     ~ docks:", "a blank line sets the next table apart from a listing:\n%s", out)
	assert.NotContains(t, out, "4 targets")
}

// A rollout runs `bikes` then `docks` table by table on payments-001 and
// payments-002, and every target has finished `bikes`: payments-001 is copying
// `docks` and payments-002 waits for it. The deployment line counts the tables
// done across the targets, since a count of target states would read
// payments-002, done with one table and waiting on the next, as queued.
func TestWriteProgress_TableByTableRolloutCountsTableSteps(t *testing.T) {
	data := tableStepProgress(state.Apply.Running, []tableStepRow{
		{"payments-001", "bikes", 1, state.ApplyOperation.Completed, state.Task.Completed, 1000, false},
		{"payments-002", "bikes", 1, state.ApplyOperation.Completed, state.Task.Completed, 1000, false},
		{"payments-001", "docks", 2, state.ApplyOperation.Running, state.Task.Running, 400, false},
		{"payments-002", "docks", 2, state.ApplyOperation.Pending, state.Task.Pending, 0, false},
	})

	out := renderRollout(t, data)

	assert.NotContains(t, out, "Targets:      ")
	assert.NotContains(t, out, "Tables:", "the deployment line carries the table count, not the box:\n%s", out)
	assert.Equal(t, 1, strings.Count(out, "🔄 1 of 2 tables done on 2 targets\n"), "one section for the deployment:\n%s", out)
	assert.Contains(t, out, "~ bikes: "+ui.ProgressBarComplete()+" ✓ Complete\n")
	assert.Contains(t, out, "• Targets: 2 (1 copying, 1 queued)")
	assert.Equal(t, 1, strings.Count(out, "• Targets:"), "only the copying table lists its targets:\n%s", out)
}

// A rollout under on_failure continue finished `bikes` on all three targets,
// and `docks` failed on payments-001 and payments-002 while payments-003 still
// copies it. The table count says how far the rollout got, so the deployment
// line also counts the two failed targets, in the words of the PR comment's
// headline.
func TestWriteProgress_TableByTableRolloutNamesFailedTargets(t *testing.T) {
	data := tableStepProgress(state.Apply.Running, []tableStepRow{
		{"payments-001", "bikes", 1, state.ApplyOperation.Completed, state.Task.Completed, 1000, false},
		{"payments-002", "bikes", 1, state.ApplyOperation.Completed, state.Task.Completed, 1000, false},
		{"payments-003", "bikes", 1, state.ApplyOperation.Completed, state.Task.Completed, 1000, false},
		{"payments-001", "docks", 2, state.ApplyOperation.Failed, state.Task.Failed, 200, false},
		{"payments-002", "docks", 2, state.ApplyOperation.Failed, state.Task.Failed, 300, false},
		{"payments-003", "docks", 2, state.ApplyOperation.Running, state.Task.Running, 400, false},
	})

	out := renderRollout(t, data)

	assert.Contains(t, out, "❌ 1 of 2 tables done on 3 targets · 2 targets failed\n", "%s", out)
	assert.NotContains(t, out, "Tables:", "the deployment line carries the table count, not the box:\n%s", out)
}

// A rollout of `stations` then `docks` table by table settled failed when
// payments-002 failed `stations`, so no target starts `docks`. The deployment
// line reads as the PR comment's headline does, counting the tables done and
// then the targets by how they ended, and each table counts its targets on its
// own line rather than listing them.
func TestWriteProgress_SettledTableByTableRolloutReadsLikeThePRComment(t *testing.T) {
	data := tableStepProgress(state.Apply.Failed, []tableStepRow{
		{"payments-001", "stations", 1, state.ApplyOperation.Completed, state.Task.Completed, 1000, false},
		{"payments-002", "stations", 1, state.ApplyOperation.Failed, state.Task.Failed, 300, false},
		{"payments-003", "stations", 1, state.ApplyOperation.Completed, state.Task.Completed, 1000, false},
		{"payments-001", "docks", 2, state.ApplyOperation.Pending, state.Task.Pending, 0, false},
		{"payments-002", "docks", 2, state.ApplyOperation.Pending, state.Task.Pending, 0, false},
		{"payments-003", "docks", 2, state.ApplyOperation.Pending, state.Task.Pending, 0, false},
	})

	out := renderRollout(t, data)

	assert.Contains(t, out, "❌ 0 of 2 tables done on 3 targets · 1 target failed, 2 halted\n", "%s", out)
	assertLess(t, out, "~ stations: ❌ Failed · 2 complete, 1 failed\n", "~ docks: ⊘ Not started\n")
	assert.NotContains(t, out, "• Targets:", "a table no target is copying lists no targets:\n%s", out)
	assert.NotContains(t, out, "Tables:", "the deployment line carries the table count, not the box:\n%s", out)
	assert.Contains(t, out, "❌ payments-002 — failed", "the failed target is still named for attention:\n%s", out)
}

// A rollout of `bikes` then `docks` table by table is stopped while both
// targets are copying `bikes`. Nothing begins `docks` until the apply is
// started again, so it reads as stopped and not started rather than queued,
// the way the PR comment does.
func TestWriteProgress_StoppedTableByTableRolloutTableNotBegunReadsStopped(t *testing.T) {
	data := tableStepProgress(state.Apply.Stopped, []tableStepRow{
		{"payments-001", "bikes", 1, state.ApplyOperation.Stopped, state.Task.Stopped, 300, false},
		{"payments-002", "bikes", 1, state.ApplyOperation.Stopped, state.Task.Stopped, 400, false},
		{"payments-001", "docks", 2, state.ApplyOperation.Pending, state.Task.Pending, 0, false},
		{"payments-002", "docks", 2, state.ApplyOperation.Pending, state.Task.Pending, 0, false},
	})

	out := renderRollout(t, data)

	assert.Contains(t, out, "docks: ⏹️ Stopped (not started)\n", "%s", out)
	_, docks, found := strings.Cut(out, "docks: ")
	require.True(t, found, "%s", out)
	assert.NotContains(t, docks, "Targets:", "each target would only repeat that it stopped: %s", out)
	assert.NotContains(t, docks, "payments-00", "each target would only repeat that it stopped: %s", out)
	assert.NotContains(t, out, "Queued", "%s", out)
	assert.NotContains(t, out, "queued", "%s", out)
}

// payments-000 already held the change, so the rollout gave it one settled row
// in the first step and it ran no table. The deployment line counts the two
// targets that run the tables, as the PR comment's headline does.
func TestWriteProgress_TableByTableRolloutLeavesOutConvergedTargets(t *testing.T) {
	data := tableStepProgress(state.Apply.Running, []tableStepRow{
		{"payments-000", "bikes", 1, state.ApplyOperation.Completed, state.Task.Completed, 0, true},
		{"payments-001", "bikes", 1, state.ApplyOperation.Completed, state.Task.Completed, 1000, false},
		{"payments-002", "bikes", 1, state.ApplyOperation.Completed, state.Task.Completed, 1000, false},
		{"payments-001", "docks", 2, state.ApplyOperation.Running, state.Task.Running, 400, false},
		{"payments-002", "docks", 2, state.ApplyOperation.Pending, state.Task.Pending, 0, false},
	})

	out := renderRollout(t, data)

	assert.Contains(t, out, "🔄 1 of 2 tables done on 2 targets\n", "%s", out)
	assert.Contains(t, out, "1 of 3 targets already had this schema; nothing ran there.")
}

// tableStepRow is one target's row for one table of a rollout run table by
// table, with that table's progress.
type tableStepRow struct {
	target, table    string
	step             int
	opState          string
	status           string
	copied           int64
	alreadyConverged bool
}

// tableStepProgress is the progress of an apply in applyState over rows, one
// deployment run table by table under parallel and on_failure continue.
func tableStepProgress(applyState string, rows []tableStepRow) ProgressData {
	data := ProgressData{ApplyID: "apply-7f3c", Database: "orders", Environment: "production", Engine: "Spirit", State: applyState}
	for _, r := range rows {
		data.Operations = append(data.Operations, ProgressOperation{
			Deployment: "prod", Target: r.target, OperationKey: r.target + "/" + r.table, OperationKind: storage.ApplyOperationKindWork,
			State: r.opState, CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureContinue, RolloutStep: r.step,
			AlreadyConverged: r.alreadyConverged,
		})
		if r.alreadyConverged {
			continue
		}
		data.Tables = append(data.Tables, TableProgress{
			Deployment: "prod", Target: r.target, Namespace: "orders", TableName: r.table, ChangeType: "alter",
			DDL: "ALTER TABLE `" + r.table + "` ADD COLUMN `region` varchar(32)", Status: r.status,
			RowsCopied: r.copied, RowsTotal: 1000, PercentComplete: int(r.copied * 100 / 1000),
		})
	}
	return data
}

// Once a rollout settles, a table still pending on a target never starts
// there, so the CLI reads it as not started rather than queued on the table
// line, the way the PR comment does. No target is copying the table, so it
// lists none.
func TestWriteProgress_SettledRolloutTableReadsNotStarted(t *testing.T) {
	heldBack := rolloutTarget{opState: state.ApplyOperation.Failed, status: state.Task.Pending}
	t.Run("some targets finished it", func(t *testing.T) {
		data := targetRolloutData([]rolloutTarget{completedTarget(), completedTarget(), heldBack})
		data.State = state.Apply.Failed
		out := renderRollout(t, data)
		assert.Contains(t, out, "orders: ✓ Complete on 2 of 3 targets · 1 not started\n", out)
		assert.NotContains(t, out, "• Targets:", out)
		assert.NotContains(t, out, "queued", out)
	})
	t.Run("no target ran it", func(t *testing.T) {
		cancelled := rolloutTarget{opState: state.ApplyOperation.Cancelled, status: state.Task.Pending}
		data := targetRolloutData([]rolloutTarget{cancelled, cancelled, cancelled})
		data.State = state.Apply.Cancelled
		out := renderRollout(t, data)
		assert.Contains(t, out, "orders: ⊘ Not started\n", out)
		assert.NotContains(t, out, "• Targets:", out)
		assert.NotContains(t, out, "Queued", out)
		assert.NotContains(t, out, "queued", out)
	})
	t.Run("a running rollout keeps queued", func(t *testing.T) {
		pending := rolloutTarget{opState: state.ApplyOperation.Pending, status: state.Task.Pending}
		out := renderRollout(t, targetRolloutData([]rolloutTarget{completedTarget(), pending}))
		assert.Contains(t, out, "orders: "+ui.ProgressBarRowCopy(50)+" 50%\n", out)
		assert.Contains(t, out, "○ payments-002: queued\n", out)
		assert.NotContains(t, out, "not started", out)
	})
}

// A rollup's headline counts the deployment's targets, singular for a
// deployment of one target and plural for several. An apply whose only
// deployment rolls out to several targets has no headline: the rollout's own
// state line already counts them (presentation.SoleTargetRollout).
func TestFormatTargetRollup_HeadlineCountsTargets(t *testing.T) {
	for _, tc := range []struct {
		targets []rolloutTarget
		want    string
	}{
		{targets: []rolloutTarget{copyingTarget(400)}, want: "🔄 prod — 1 running (1 target)\n"},
		{targets: []rolloutTarget{completedTarget(), copyingTarget(400)}, want: "\n  ── orders ──\n"},
	} {
		data := targetRolloutData(tc.targets)
		model := presentation.Derive(ProgressOperationsForPresentation(data.Operations, data.Tables, data.Released))
		view := RolloutView{ApplyID: data.ApplyID, Environment: data.Environment, Engine: data.Engine, Model: model, Tables: data.Tables}
		out := ansiEscape.ReplaceAllString(FormatTargetRollup(view, model.Groups()[0]), "")
		assert.True(t, strings.HasPrefix(out, tc.want), "want headline %q:\n%s", tc.want, out)
	}
}

// A target that has reported no table progress counts toward a rolled-up
// table at where its operation stands, the way the PR comment counts it: one
// that failed before reporting is listed as failed and counts as no progress
// in the bar, and one that stopped before reporting halts the table rather
// than leaving it complete. A target working without its rows reported is
// left out of the rows line, which says so.
func TestFormatTargetRollup_UnreportedTargetCountsAtItsOperationState(t *testing.T) {
	t.Run("failed before reporting", func(t *testing.T) {
		out := renderRollout(t, targetRolloutData([]rolloutTarget{
			completedTarget(), copyingTarget(400),
			{opState: state.ApplyOperation.Failed, err: "Error 1045: Access denied"},
			{opState: state.ApplyOperation.Pending},
		}))
		assert.Contains(t, out, "~ orders: "+ui.ProgressBarRowCopy(35)+" 35%\n", "a completed target and 40%% of another across four targets:\n%s", out)
		assert.Contains(t, out, "• Rows: 1,400 / 2,000 across 2 of 4 targets")
		assert.Contains(t, out, "✗ payments-003: failed\n           ○ payments-004: queued\n")
	})
	t.Run("stopped before reporting", func(t *testing.T) {
		out := renderRollout(t, targetRolloutData([]rolloutTarget{completedTarget(), {opState: state.ApplyOperation.Stopped}}))
		assert.Contains(t, out, "~ orders: ⏹️ Stopped\n", "%s", out)
		assert.NotContains(t, out, "Complete", "%s", out)
		assert.Contains(t, out, "✓ payments-001: 1,000 rows\n           ○ payments-002: stopped\n")
	})
	t.Run("working without its rows reported", func(t *testing.T) {
		out := renderRollout(t, targetRolloutData([]rolloutTarget{
			copyingTarget(500), {opState: state.ApplyOperation.Running, status: state.Task.Running},
		}))
		assert.Contains(t, out, "~ orders: "+ui.ProgressBarRowCopy(25)+" 25%\n", "%s", out)
		assert.Contains(t, out, "• Rows: 500 / 1,000 across 1 of 2 targets")
	})
}

// A step that completed on every target, where SchemaBot then removed the
// constraint it added on some or all of them, never reads as complete on a
// target that no longer has the constraint.
func TestWriteProgress_TargetRollupRemovedConstraint(t *testing.T) {
	for name, tc := range map[string]struct {
		removed []bool
		want    string
	}{
		"every target": {[]bool{true, true}, "orders: ↩ Constraint added, then removed\n"},
		"some targets": {[]bool{true, false}, "✓ Complete on 1 of 2 targets · ↩ Constraint added, then removed on 1 of 2 targets"},
	} {
		t.Run(name, func(t *testing.T) {
			data := targetRolloutData([]rolloutTarget{completedTarget(), completedTarget()})
			data.State = state.Apply.Failed
			for i := range data.Tables {
				data.Tables[i].ConstraintsRemoved = tc.removed[i]
			}
			out := renderRollout(t, data)

			assert.Contains(t, out, tc.want, "%s", out)
		})
	}
}
