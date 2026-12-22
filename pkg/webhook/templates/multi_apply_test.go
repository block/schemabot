package templates

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var so = state.ApplyOperation

func barrierOp(dep, st string) presentation.Operation {
	return presentation.Operation{Deployment: dep, State: st, Barrier: true}
}

func rollingOp(dep, st string) presentation.Operation {
	return presentation.Operation{Deployment: dep, State: st}
}

func continuingOp(dep, st string) presentation.Operation {
	return presentation.Operation{Deployment: dep, State: st, ContinueOnFailure: true}
}

// A barrier rollout mid-flight (one deployment parked ready for cutover, one
// copying, two queued behind it) renders an aggregate header with the running
// title, a per-status count line, a single cutover next-action, an at-a-glance
// per-deployment summary, and a <details> block per deployment in resolved order.
func TestRenderMultiDeploymentApplyComment_BarrierInProgress(t *testing.T) {
	withTemplateTimestamp(t, "2026-06-16 19:43:00 UTC")
	model := presentation.Derive([]presentation.Operation{
		barrierOp("eu", so.WaitingForCutover),
		barrierOp("us", so.Running),
		barrierOp("au", so.Pending),
		barrierOp("ca", so.Pending),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
	})

	assert.Contains(t, out, "## Schema Change Status")
	assert.Contains(t, out, "— Production")
	assert.Contains(t, out, "**Apply ID**: `apply-123`")
	assert.Contains(t, out, "_Last updated: <relative-time datetime=\"2026-06-16T19:43:00Z\">2026-06-16 19:43:00 UTC</relative-time> (2026-06-16 19:43:00 UTC)_")
	assert.NotContains(t, out, "**Last updated**")
	assert.Contains(t, out, "**Deployments**: 1 ready for cutover, 1 running, 2 waiting")

	// Single next-action points at the cutover-ready deployment, even though the
	// aggregate is still running. The apply was not deferred, so SchemaBot cuts
	// eu over itself and the comment offers no command to run.
	assert.Contains(t, out, "SchemaBot will run the cutover for `eu` next — no action needed.")
	assert.NotContains(t, out, "To run the cutover")
	assert.NotContains(t, out, "schemabot cutover")

	// Per-deployment summary lines, in resolved order, with derived labels.
	assert.Contains(t, out, "- 🟢 `eu` — ready for cutover")
	assert.Contains(t, out, "- 🔄 `us` — running table copy")
	assert.Contains(t, out, "- ⏳ `au` — waiting for us")
	assert.Contains(t, out, "- ⏳ `ca` — waiting for us")

	// Active/ready deployments default open; queued ones default collapsed.
	assert.Contains(t, out, "<details open>\n<summary>🟢 eu — ready for cutover</summary>")
	assert.Contains(t, out, "<details open>\n<summary>🔄 us — running table copy</summary>")
	assert.Contains(t, out, "<details>\n<summary>⏳ au — waiting for us</summary>")
	assert.Contains(t, out, "<details>\n<summary>⏳ ca — waiting for us</summary>")
}

// A halt-on-failure rollout whose failure sits beside a deployment still
// waiting for cutover has not settled, so a new apply would be refused: the
// footer offers stop, not retry, and says when retry opens up and that it
// resumes. The never-started deployments read as halted (and open, since
// halted explains the next action).
func TestRenderMultiDeploymentApplyComment_FailedHalt(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.WaitingForCutover),
		rollingOp("us", so.Failed),
		rollingOp("au", so.Pending),
		rollingOp("ca", so.Pending),
	})
	require.False(t, state.IsTerminalApplyState(model.State), "the rollout has not settled: %s", model.State)
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
	})

	assert.Contains(t, out, "## Schema Change Status")
	assert.Contains(t, out, "**Deployments**: 1 ready for cutover, 2 halted, 1 failed")
	footer := out[strings.LastIndex(out, "\n---\n"):]
	assert.Contains(t, footer, "To stop this schema change:\n```\nschemabot stop apply-123 -e production\n```\n\n"+presentation.RetryOnceSettledNote+"\n")
	assert.NotContains(t, out, "schemabot apply", "a new apply is refused until this one settles")
	assert.NotContains(t, out, "schemabot revert")
	assert.Contains(t, out, "- ❌ `us` — failed")
	assert.Contains(t, out, "- ⏸️ `au` — halted — us failed")
	assert.Contains(t, out, "<details open>\n<summary>⏸️ au — halted — us failed</summary>")
	// With no error detail on the failed operation, the first-failure line names
	// the deployment without a reason.
	assert.Contains(t, out, "> ❌ **First failure:** <code>us</code>\n")
}

// Once a halted rollout is terminal, its footer is the retry, and the label
// says the new apply resumes. The recovery path for a failed apply is retry,
// matching the single-deployment footer; revert is only for a deployment in
// its post-cutover revert window, and a terminal apply refuses stop.
func TestRenderMultiDeploymentApplyComment_TerminalFailureOffersRetry(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Completed),
		rollingOp("us", so.Failed),
		rollingOp("au", so.Pending),
	})
	require.True(t, state.IsTerminalApplyState(model.State), "the rollout has settled: %s", model.State)
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
	})

	footer := out[strings.LastIndex(out, "\n---\n"):]
	assert.Contains(t, footer, "A new apply plans again from the live schema and runs only what is not applied yet. Once the failure above is fixed, retry with:\n```\nschemabot apply -e production\n```\n")
	assert.NotContains(t, out, "schemabot stop")
	assert.NotContains(t, out, "schemabot revert")
	assert.NotContains(t, out, presentation.RetryOnceSettledNote)
}

func TestRenderMultiDeploymentApplyComment_UsesOneRenderTimestamp(t *testing.T) {
	original := TimestampFunc
	timestamps := []string{"2026-06-16 19:43:00 UTC", "2026-06-16 19:43:01 UTC"}
	TimestampFunc = func() string {
		ts := timestamps[0]
		timestamps = timestamps[1:]
		return ts
	}
	t.Cleanup(func() { TimestampFunc = original })

	model := presentation.Derive([]presentation.Operation{
		rollingOp("us", so.Running),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		RequestedBy: "aparajon",
		Details: []*ApplyStatusCommentData{
			{
				Database:    "payments_us",
				Environment: "production",
				State:       state.Apply.Running,
				RequestedBy: "aparajon",
			},
		},
	})

	assert.Contains(t, out, "*Applied by @aparajon at 2026-06-16 19:43:00 UTC*")
	assert.Contains(t, out, "<relative-time datetime=\"2026-06-16T19:43:00Z\">2026-06-16 19:43:00 UTC</relative-time>")
	assert.NotContains(t, out, "2026-06-16 19:43:01 UTC")
}

// The aggregate comment uses the apply start time for no-requester attribution
// while keeping its own last-updated footer anchored to the render timestamp.
func TestRenderMultiDeploymentApplyComment_StartedAtUsesApplyStart(t *testing.T) {
	original := TimestampFunc
	TimestampFunc = func() string { return "2026-06-16 20:00:00 UTC" }
	t.Cleanup(func() { TimestampFunc = original })

	model := presentation.Derive([]presentation.Operation{
		rollingOp("us", so.Running),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		StartedAt:   "2026-06-16T19:42:00Z",
	})

	assert.Contains(t, out, "*Started at 2026-06-16 19:42:00 UTC*")
	assert.Contains(t, out, "<relative-time datetime=\"2026-06-16T20:00:00Z\">2026-06-16 20:00:00 UTC</relative-time>")
	assert.NotContains(t, out, "*Started at 2026-06-16 20:00:00 UTC*")
}

// firstFailingOp builds a rolling, continue-policy operation carrying an error,
// so a fan-out can fail one deployment and keep going.
func firstFailingOp(dep, st, errMsg string) presentation.Operation {
	return presentation.Operation{Deployment: dep, State: st, ContinueOnFailure: true, Error: errMsg}
}

// A failed deployment's reason is lifted to the aggregate header so an operator
// sees what failed without expanding that deployment's section. Under on_failure
// continue a later deployment is still copying, so the rollout is running_degraded
// (still in progress) and the reason surfaces on the in-progress status comment,
// with only the first failure in resolved order shown.
func TestRenderMultiDeploymentApplyComment_FirstFailureSurfacesError(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		firstFailingOp("us", so.Failed, "Error 1061: Duplicate key name idx"),
		firstFailingOp("eu", so.Failed, "second failure"),
		continuingOp("au", so.Running),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
	})

	// The rollout is still in progress (running_degraded), not headlined as failed.
	assert.Contains(t, out, "## Schema Change Status")
	assert.NotContains(t, out, "Schema Change Failed")
	// A later deployment is still running while siblings have failed.
	assert.Contains(t, out, "- 🔄 `au` — running table copy")
	assert.Contains(t, out, "> ❌ **First failure:** <code>us</code> — Error 1061: Duplicate key name idx\n")
	// Only the earliest failure is lifted to the header.
	assert.NotContains(t, out, "First failure:** <code>eu</code>")
}

// A healthy rollout (no failed deployment) renders no first-failure line.
func TestRenderMultiDeploymentApplyComment_NoFirstFailureWhenHealthy(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Completed),
		rollingOp("us", so.Running),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
	})

	assert.NotContains(t, out, "First failure:")
}

// The terminal summary comment surfaces the same first-failure line, and escapes
// HTML in the error so a failure message can never inject markup.
func TestRenderMultiDeploymentApplySummaryComment_FirstFailureSurfacesError(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Completed),
		{Deployment: "us", State: so.Failed, Error: "boom <script>"},
		rollingOp("au", so.Pending),
	})
	out := RenderMultiDeploymentApplySummaryComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
	})

	assert.Contains(t, out, "> ❌ **First failure:** <code>us</code> — boom &lt;script&gt;\n")
}

// A deployment name with HTML-significant characters is escaped inside the
// <code> element, so it renders correctly rather than leaking entities the way
// an escaped Markdown code span would.
func TestRenderMultiDeploymentApplyComment_FirstFailureEscapesName(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		{Deployment: "us&ca", State: so.Failed, Error: "boom"},
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
	})

	assert.Contains(t, out, "> ❌ **First failure:** <code>us&amp;ca</code> — boom\n")
}

// Each deployment's <details> body is rendered by the single-deployment renderer,
// so per-table progress and the deployment's own database are preserved.
func TestRenderMultiDeploymentApplyComment_DetailsReuseSingleRenderer(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Completed),
		rollingOp("us", so.Running),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		Details: []*ApplyStatusCommentData{
			// eu has no detail yet, so its section renders the placeholder.
			nil,
			{
				Database: "payments_us",
				State:    state.Apply.Running,
				Tables: []TableProgressData{
					{TableName: "orders", Status: state.Task.Running, PercentComplete: 42, RowsCopied: 420, RowsTotal: 1000},
				},
			},
		},
	})

	// The us section carries the single-deployment body: its database and table.
	assert.Contains(t, out, "**Database**: `payments_us`")
	assert.Contains(t, out, "orders")
	// Completed deployment with no detail still renders its summary line + section,
	// with a placeholder body rather than an empty <details>.
	assert.Contains(t, out, "- ✅ `eu` — completed")
	assert.Contains(t, out, "<details>\n<summary>✅ eu — completed</summary>")
	assert.Contains(t, out, "_No details available yet._")
}

// A completed multi-deployment summary uses the same aggregate header, count
// line, and per-deployment summary list as the status comment, but each
// <details> body is the deployment's terminal summary (the single-deployment
// summary renderer) — so it carries the "applied successfully" outcome text
// rather than in-progress table bars.
func TestRenderMultiDeploymentApplySummaryComment_CompletedReusesSummaryRenderer(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Completed),
		rollingOp("us", so.Completed),
	})
	out := RenderMultiDeploymentApplySummaryComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		Details: []*ApplyStatusCommentData{
			{
				Database:    "payments_eu",
				Environment: "production",
				State:       state.Apply.Completed,
				Tables: []TableProgressData{
					{TableName: "orders", Status: state.Task.Completed},
				},
			},
			{
				Database:    "payments_us",
				Environment: "production",
				State:       state.Apply.Completed,
				Tables: []TableProgressData{
					{TableName: "orders", Status: state.Task.Completed},
				},
			},
		},
	})

	// Aggregate terminal header and per-deployment summary list, as the status
	// comment, so an operator sees rollout outcome at a glance.
	assert.Contains(t, out, "## ✅ Schema Change Applied")
	assert.Contains(t, out, "- ✅ `eu` — completed")
	assert.Contains(t, out, "- ✅ `us` — completed")

	// Each <details> body is the summary renderer's output, not the status one.
	assert.Contains(t, out, "Applied successfully — your schema change is live!")
	assert.Contains(t, out, "**Database**: `payments_eu`")
	assert.Contains(t, out, "**Database**: `payments_us`")
}

// The comment's headline appears once, on the aggregate header: each
// deployment's <details> body drops the headline the single-deployment renderer
// would write, since the <summary> line already names the deployment and
// repeating the title in every expanded section is noise. The rest of the body
// (database, tables) is untouched.
func TestRenderMultiDeploymentApplyComment_DetailsOmitDuplicateHeadline(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Completed),
		rollingOp("us", so.Running),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		Details: []*ApplyStatusCommentData{
			{
				Database:    "payments_eu",
				Environment: "production",
				State:       state.Apply.Completed,
				Tables:      []TableProgressData{{TableName: "orders", Status: state.Task.Completed}},
			},
			{
				Database:    "payments_us",
				Environment: "production",
				State:       state.Apply.Running,
				Tables:      []TableProgressData{{TableName: "orders", Status: state.Task.Running}},
			},
		},
	})

	assert.Equal(t, 1, strings.Count(out, "## Schema Change Status"),
		"the headline must appear once, on the aggregate header, not inside each deployment's section")
	assert.True(t, strings.HasPrefix(out, "## Schema Change Status — Production"))
	// The section bodies keep their per-deployment content.
	assert.Contains(t, out, "**Database**: `payments_eu`")
	assert.Contains(t, out, "**Database**: `payments_us`")
}

// The terminal summary comment deduplicates the same way: the state-specific
// headline appears once on the aggregate header, not inside each deployment's
// expanded terminal summary.
func TestRenderMultiDeploymentApplySummaryComment_DetailsOmitDuplicateHeadline(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Completed),
		rollingOp("us", so.Completed),
	})
	out := RenderMultiDeploymentApplySummaryComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		Details: []*ApplyStatusCommentData{
			{
				Database:    "payments_eu",
				Environment: "production",
				State:       state.Apply.Completed,
				Tables:      []TableProgressData{{TableName: "orders", Status: state.Task.Completed}},
			},
			{
				Database:    "payments_us",
				Environment: "production",
				State:       state.Apply.Completed,
				Tables:      []TableProgressData{{TableName: "orders", Status: state.Task.Completed}},
			},
		},
	})

	assert.Equal(t, 1, strings.Count(out, "## ✅ Schema Change Applied"),
		"the terminal headline must appear once, on the aggregate header, not inside each deployment's section")
	assert.Contains(t, out, "Applied successfully — your schema change is live!")
}

// A failed multi-deployment summary keeps the aggregate failed header and routes
// each deployment's terminal summary into its section, so the failed deployment's
// retry guidance appears in its <details> body.
func TestRenderMultiDeploymentApplySummaryComment_FailedDeploymentSummary(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Completed),
		rollingOp("us", so.Failed),
	})
	out := RenderMultiDeploymentApplySummaryComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		Details: []*ApplyStatusCommentData{
			// eu carries no summary detail; only the failed member's is asserted.
			nil,
			{
				Database:     "payments_us",
				Environment:  "production",
				State:        state.Apply.Failed,
				ErrorMessage: "lock wait timeout",
				Tables: []TableProgressData{
					{TableName: "orders", Status: state.Task.Failed},
				},
			},
		},
	})

	assert.Contains(t, out, "## ❌ Schema Change Failed")
	// The failed deployment's section carries the single-deployment summary's
	// error and retry guidance.
	assert.Contains(t, out, "lock wait timeout")
	assert.Contains(t, out, presentation.RetryLabel+":")
}

// When the first deployment's engine rejects the change before copying a
// single row (e.g. a failed preflight check) and halts the rest of the
// rollout, the failed deployment's detail must not render a 0% progress bar —
// nothing ran, so the row reads as a failed check, not a stalled copy.
func TestRenderMultiDeploymentApplyComment_PreflightFailureHasNoProgressBar(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("apse2", so.Failed),
		rollingOp("euwe1", so.Pending),
		rollingOp("usea1", so.Pending),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "qa",
		Details: []*ApplyStatusCommentData{
			{
				Database:    "profiles_db",
				Environment: "qa",
				State:       state.Apply.Failed,
				Tables: []TableProgressData{
					{TableName: "profiles", Status: state.Task.Failed},
				},
			},
		},
	})

	assert.Contains(t, out, "**`profiles`**: ❌ Failed\n")
	assert.NotContains(t, out, "🟥")
	assert.NotContains(t, out, "⬜")
}

// A deployment held by an earlier sibling's failure is "halted" — a derived
// presentation; its persisted operation state is still pending. The <details>
// body's Status line must carry the derived status so it agrees with its own
// <summary> line, never the raw-state "Queued" gloss.
func TestRenderMultiDeploymentApplyComment_HaltedDetailUsesDerivedStatus(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("apse2", so.Failed),
		rollingOp("euwe1", so.Pending),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "qa",
		Details: []*ApplyStatusCommentData{
			{Database: "app_db", Environment: "qa", State: state.Apply.Failed},
			{Database: "app_db", Environment: "qa", State: state.Apply.Pending},
		},
	})

	assert.Contains(t, out, "**Status**: ⏸️ Halted — apse2 failed")
	assert.NotContains(t, out, "**Status**: Queued")
	// The failed deployment keeps its raw-state gloss.
	assert.Contains(t, out, "**Status**: Failed")
}

// Pending deployments that are genuinely still coming — next in order, or
// waiting on an earlier copy — also carry their derived status in the body, so
// the body never shows the raw-state "Queued" gloss for a deployment that
// has not been claimed.
func TestRenderMultiDeploymentApplyComment_PendingDetailUsesDerivedStatus(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Running),
		rollingOp("us", so.Pending),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "staging",
		Details: []*ApplyStatusCommentData{
			{Database: "app_db", Environment: "staging", State: state.Apply.Running},
			{Database: "app_db", Environment: "staging", State: state.Apply.Pending},
		},
	})

	assert.Contains(t, out, "**Status**: ⏳ Waiting for eu")
	assert.NotContains(t, out, "**Status**: Queued")
	// The running deployment keeps its raw-state gloss and suffix behavior.
	assert.Contains(t, out, "**Status**: In Progress")
}

// A derived-status label interpolates deployment names, and the detail body
// lives inside raw <details> HTML — a name carrying markup must be escaped in
// the body's Status line, matching the <summary> line's escaping.
func TestRenderMultiDeploymentApplyComment_DerivedStatusEscapesLabel(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu<b>", so.Running),
		rollingOp("us", so.Pending),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "staging",
		Details: []*ApplyStatusCommentData{
			{Database: "app_db", Environment: "staging", State: state.Apply.Running},
			{Database: "app_db", Environment: "staging", State: state.Apply.Pending},
		},
	})

	assert.Contains(t, out, "**Status**: ⏳ Waiting for eu&lt;b&gt;")
	assert.NotContains(t, out, "**Status**: ⏳ Waiting for eu<b>")
}

// A deployment in an unrecognized engine state still renders a summary line and
// section without a leading space where the glyph would be.
func TestRenderMultiDeploymentApplyComment_UnknownStateNoGlyph(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Running),
		rollingOp("us", "some_engine_state"),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{Model: model, ApplyID: "apply-123", Environment: "staging"})
	require.Len(t, model.Deployments, 2)
	assert.Contains(t, out, "- `us` — some_engine_state")
	assert.NotContains(t, out, "-  `us`")
}

// When the rollup has no pending operator action, no next-action block is written.
func TestRenderMultiDeploymentApplyComment_NoNextActionWhenCompleted(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Completed),
		rollingOp("us", so.Completed),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{Model: model, ApplyID: "apply-123", Environment: "production"})
	assert.Contains(t, out, "## Schema Change Status")
	assert.NotContains(t, out, "schemabot cutover")
	assert.NotContains(t, out, "schemabot revert")
	assert.NotContains(t, out, "To resume:")
	assert.NotContains(t, out, "retry with:")
	assert.NotContains(t, out, "Last updated")
}

// Deployment names and labels come from configuration/engine state, so they are
// HTML-escaped before being interpolated into the <summary> tags — a name with
// markup characters must not break the comment HTML.
func TestRenderMultiDeploymentApplyComment_EscapesSummaryHTML(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu<b>", so.Running),
		rollingOp("us&ca", so.Running),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{Model: model, ApplyID: "apply-123", Environment: "production"})
	assert.Contains(t, out, "eu&lt;b&gt;")
	assert.Contains(t, out, "us&amp;ca")
	assert.NotContains(t, out, "<summary>🔄 eu<b>")
}

// A rollback apply that fans out across deployments carries rollback vocabulary
// on the aggregate headline of both the in-place status comment and the
// terminal summary, matching the single-deployment comments.
func TestRenderMultiDeploymentApplyComment_Rollback(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Running),
		rollingOp("us", so.Pending),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model: model, ApplyID: "apply-123", Environment: "production", Rollback: true,
	})
	assert.Contains(t, out, "## Rollback Status")
	assert.NotContains(t, out, "Schema Change Status")

	completedModel := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Completed),
		rollingOp("us", so.Completed),
	})
	summary := RenderMultiDeploymentApplySummaryComment(MultiDeploymentApplyData{
		Model: completedModel, ApplyID: "apply-123", Environment: "production", Rollback: true,
	})
	assert.Contains(t, summary, "## ⏪ Rollback Complete")
	assert.NotContains(t, summary, "Schema Change Applied")
}

// A failed deployment's raw engine error can carry internal endpoints and
// newlines. The lifted first-failure line must redact endpoints and stay on one
// Markdown line so the error cannot escape the blockquote.
func TestRenderMultiDeploymentApplyComment_FirstFailureErrorSanitized(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		firstFailingOp("us", so.Failed, "dial tcp db-primary.internal:3306: refused\nsecond line"),
		continuingOp("eu", so.Running),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
	})

	assert.NotContains(t, out, "db-primary.internal", "internal endpoints are redacted")
	assert.Contains(t, out, "> ❌ **First failure:** <code>us</code> — dial tcp [endpoint redacted]: refused second line\n",
		"the first-failure line stays on one line")
}

// renderTargets renders model's progress comment with one detail per member.
func renderTargets(model presentation.Apply, details ...*ApplyStatusCommentData) string {
	return RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{Model: model, ApplyID: "apply-123", Environment: "production", Details: details})
}

// parallelTarget is one target of a multi-target deployment under a parallel,
// continue-on-failure rollout, where every target copies at once and a failed
// target holds none of the others back.
func parallelTarget(dep, target, st string) presentation.Operation {
	return presentation.Operation{Deployment: dep, Target: target, State: st, Parallel: true, ContinueOnFailure: true}
}

// targetDetail is one target's comment data, running one change on orders.
func targetDetail(database, taskStatus, ddl string, copied int64) *ApplyStatusCommentData {
	return &ApplyStatusCommentData{
		Database: database, State: state.Apply.Running, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit,
		Tables: []TableProgressData{{TableName: "orders", DDL: ddl, Status: taskStatus, RowsCopied: copied, RowsTotal: 1000, ETASeconds: copied}},
	}
}

const addNote = "ALTER TABLE `orders` ADD COLUMN `note` text"

// addNoteShown is addNote as the comment lays it out.
const addNoteShown = "ALTER TABLE `orders`\n    ADD COLUMN `note` text"

// A deployment that addresses several targets renders as one section, the way
// the sharded comment renders a keyspace: the <summary> line counts its targets
// by status, each table is one line aggregated across the targets, and the DDL
// they share renders once. A single-target deployment beside it keeps its own
// comment body.
func TestRenderMultiDeploymentApplyComment_RollsUpADeploymentsTargets(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Completed),
		parallelTarget("primary", "testapp-002", so.Running),
		parallelTarget("primary", "testapp-003", so.Running),
		parallelTarget("eu-west", "orders-eu", so.Running),
	})
	out := renderTargets(model,
		targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
		targetDetail("testapp_002", state.Task.Running, addNote, 420),
		targetDetail("testapp_003", state.Task.Running, addNote, 180),
		targetDetail("orders_eu", state.Task.Running, addNote, 500),
	)

	assert.Contains(t, out, "**Targets**: 1 completed, 3 running\n")
	assert.Contains(t, out, "- 🔄 `primary` — 1 completed, 2 running (3 targets)\n- 🔄 `eu-west` — running table copy\n")
	assert.Contains(t, out, "<details open>\n<summary>🔄 primary — 1 completed, 2 running (3 targets)</summary>\n<dl><dd>\n\n")
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(53)+" 53.33%\n\n```sql\nALTER TABLE `orders`\n    ADD COLUMN `note` text;\n```\n"+
		"- Rows: 1,600 / 3,000 · ETA: "+ui.FormatETA(420)+"\n"+
		"- Targets: 3 (2 copying, 1 complete)\n  - ✓ `testapp-001`: 1,000 rows\n  - ◉ `testapp-002`: 42.00% · 420 / 1,000 rows\n  - ◉ `testapp-003`: 18.00% · 180 / 1,000 rows\n")

	// The shared DDL renders once for primary's three targets and once in
	// eu-west's own body; no target gets a body of its own.
	assert.Equal(t, 2, strings.Count(out, "ADD COLUMN `note`"))
	assert.NotContains(t, out, "`testapp_00")
	assert.Contains(t, out, "**Database**: `orders_eu`")
}

// Targets that run different DDL on one table get a line per DDL, each naming
// the targets that run it above its DDL, the way the sharded comment names the
// shards of a partial table. A target whose detail has not arrived runs no
// line: its missing tables are not a different change.
func TestRenderMultiDeploymentApplyComment_RolledUpTargetsDivergeByChange(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Running),
		parallelTarget("primary", "testapp-002", so.Running),
		parallelTarget("primary", "testapp-003", so.Running),
		parallelTarget("primary", "testapp-004", so.Pending),
	})
	out := renderTargets(model,
		targetDetail("testapp_001", state.Task.Running, addNote, 500),
		targetDetail("testapp_002", state.Task.Running, "ALTER TABLE `orders` ADD INDEX `idx_note`(`note`)", 500),
		targetDetail("testapp_003", state.Task.Running, addNote, 500),
		nil,
	)

	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(50)+" 50.00%\n\n**targets `testapp-001`, `testapp-003`**\n```sql\nALTER TABLE `orders`\n    ADD COLUMN `note` text;\n```\n")
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(50)+" 50.00%\n\n**target `testapp-002`**\n```sql\nALTER TABLE `orders`\n    ADD INDEX `idx_note` (`note`);\n```\n")
	assert.NotContains(t, out, "####", "lines replace the per-group headings")
	assert.Equal(t, 1, strings.Count(out, "ADD COLUMN `note`"))
	assert.Equal(t, 1, strings.Count(out, "ADD INDEX `idx_note`"))
	assert.NotContains(t, out, "testapp-004`**", "a target without detail is not a change of its own")
}

// Ten targets run two different statements on one table: nine add a column
// and testapp-010 adds an index. The nine are too many to name inline, so the
// heading above their DDL counts them and collapses their names beneath, so
// the comment still says which targets run that DDL.
func TestRenderMultiDeploymentApplyComment_WideTargetSubsetKeepsItsNames(t *testing.T) {
	ops := make([]presentation.Operation, 10)
	details := make([]*ApplyStatusCommentData, 10)
	names := make([]string, 9)
	for i := range ops {
		target := fmt.Sprintf("testapp-%03d", i+1)
		ops[i] = parallelTarget("primary", target, so.Running)
		ddl := addNote
		if i == 9 {
			ddl = "ALTER TABLE `orders` ADD INDEX `idx_note`(`note`)"
		} else {
			names[i] = "`" + target + "`"
		}
		details[i] = targetDetail(fmt.Sprintf("testapp_%03d", i+1), state.Task.Running, ddl, 500)
	}
	out := renderTargets(presentation.Derive(ops), details...)

	assert.Contains(t, out, "<details>\n<summary><b>9 of 10 targets</b></summary>\n\n"+strings.Join(names, ", ")+"\n\n</details>\n\n```sql\nALTER TABLE `orders`\n    ADD COLUMN `note` text;\n```\n")
	assert.Contains(t, out, "**target `testapp-010`**\n```sql\nALTER TABLE `orders`\n    ADD INDEX `idx_note` (`note`);\n```\n")
}

// Rolled-up targets that run different DDL each point a cut block at the
// stored plan of the first target its line names, and a line naming several
// says the other targets named run the same DDL.
func TestRenderMultiDeploymentApplyComment_RolledUpCutDDLNamesEachGroupsStoredPlan(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Running),
		parallelTarget("primary", "testapp-002", so.Running),
		parallelTarget("primary", "testapp-003", so.Running),
	})
	longDDL := func(column string) string {
		return "ALTER TABLE `orders` ADD COLUMN `" + column + "` text" + strings.Repeat(", ADD COLUMN `"+column+"_x` text", 2000)
	}
	withPlan := func(detail *ApplyStatusCommentData, planID string) *ApplyStatusCommentData {
		detail.PlanID, detail.CLIName = planID, "acme schemabot"
		return detail
	}
	out := renderTargets(model,
		withPlan(targetDetail("testapp_001", state.Task.Running, longDDL("note"), 500), "plan_001"),
		withPlan(targetDetail("testapp_002", state.Task.Running, longDDL("memo"), 500), "plan_002"),
		withPlan(targetDetail("testapp_003", state.Task.Running, longDDL("note"), 500), "plan_003"),
	)

	assert.LessOrEqual(t, len(out), commentBodyLimit-applyCommentAppendReserve)
	assert.Contains(t, out, "The full plan for `testapp-001` is available from the CLI with `acme schemabot list-plans -e production plan_001` (every target named above runs the same DDL).")
	assert.Contains(t, out, "The full plan for this target is available from the CLI with `acme schemabot list-plans -e production plan_002`.")
	assert.NotContains(t, out, "plan_003", "a line names only its first target's plan")
}

// Rolled-up targets that all report one change render with no group heading,
// so a cut block's pointer names the target whose stored plan it is and says
// the other targets run the same DDL only of the targets that have reported:
// a target that has not reported is not known to run it.
func TestRenderMultiDeploymentApplyComment_SoleGroupCutDDLSpeaksOnlyForReportingTargets(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Running),
		parallelTarget("primary", "testapp-002", so.Running),
		parallelTarget("primary", "testapp-003", so.Running),
	})
	longDDL := "ALTER TABLE `orders` ADD COLUMN `note` text" + strings.Repeat(", ADD COLUMN `note_x` text", 2000)
	reporting := func(database, planID string) *ApplyStatusCommentData {
		detail := targetDetail(database, state.Task.Running, longDDL, 500)
		detail.PlanID, detail.CLIName = planID, "acme schemabot"
		return detail
	}
	silent := func(database string) *ApplyStatusCommentData {
		return &ApplyStatusCommentData{Database: database, State: state.Apply.Running, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit}
	}
	const pointer = "_DDL truncated to fit GitHub's comment size limit. The full plan for `testapp-001` is available from the CLI with `acme schemabot list-plans -e production plan_001`"

	t.Run("every target reports", func(t *testing.T) {
		out := renderTargets(model, reporting("testapp_001", "plan_001"), reporting("testapp_002", "plan_002"), reporting("testapp_003", "plan_003"))

		assert.Contains(t, out, pointer+" (every target runs the same DDL)._\n")
	})

	t.Run("a silent target is not claimed", func(t *testing.T) {
		out := renderTargets(model, reporting("testapp_001", "plan_001"), reporting("testapp_002", "plan_002"), silent("testapp_003"))

		assert.Contains(t, out, pointer+" (every target that has reported runs the same DDL)._\n")
		assert.NotContains(t, out, "every target runs the same DDL")
		assert.NotContains(t, out, "every target in this group")
	})

	t.Run("one reporting target is named and speaks for no other", func(t *testing.T) {
		out := renderTargets(model, reporting("testapp_001", "plan_001"), silent("testapp_002"), silent("testapp_003"))

		assert.Contains(t, out, pointer+"._\n")
		assert.NotContains(t, out, "for this target", "no heading names the target, so the pointer does")
		assert.NotContains(t, out, "runs the same DDL")
	})
}

// A failed target is named with its error in a status table, the way the
// sharded comment names a failed shard. The table is capped so a deployment
// whose every target failed still fits in one comment; the <summary> counts
// carry the total.
func TestRenderMultiDeploymentApplyComment_RolledUpFailedTargetsAreNamed(t *testing.T) {
	render := func(failed int) string {
		var ops []presentation.Operation
		var details []*ApplyStatusCommentData
		for i := range failed {
			target := fmt.Sprintf("testapp-%03d", i)
			ops = append(ops, presentation.Operation{Deployment: "primary", Target: target, State: so.Failed, Parallel: true, ContinueOnFailure: true, Error: "Error 1062: Duplicate entry | for key"})
			details = append(details, targetDetail(target, state.Task.Failed, addNote, 0))
		}
		return renderTargets(presentation.Derive(ops), details...)
	}

	out := render(failedTargetRowLimit + 5)
	assert.Contains(t, out, "\n❌ Rolled out to no targets, 25 failed\n")
	assert.Contains(t, out, "\n| Target | Status |\n| --- | --- |\n| `testapp-000` | ❌ failed — Error 1062: Duplicate entry / for key |\n")
	assert.Equal(t, failedTargetRowLimit, strings.Count(out, "| ❌ failed"))
	assert.Contains(t, out, "\n…and 5 more failed targets.\n")

	out = render(failedTargetRowLimit + 1)
	assert.Equal(t, failedTargetRowLimit, strings.Count(out, "| ❌ failed"))
	assert.Contains(t, out, "\n…and 1 more failed target.\n", out)
}

// A table copying on one target and complete on the other three leads with
// its percent at a single target's precision, since every target's rows are
// its engine's own count, and its rows line carries the table's planned size.
// A completed target counts in full even when its engine's row estimate ran
// ahead of the rows it copied, so the rows and the percent agree with the bar.
func TestRenderMultiDeploymentApplyComment_RolledUpTableReadsAtATargetsPrecision(t *testing.T) {
	sized := func(detail *ApplyStatusCommentData) *ApplyStatusCommentData {
		bytes := int64(1_000_000_000)
		detail.Tables[0].EstimatedBytes = &bytes
		return detail
	}
	out := renderTargets(presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Running),
		parallelTarget("primary", "testapp-002", so.Completed),
		parallelTarget("primary", "testapp-003", so.Completed),
		parallelTarget("primary", "testapp-004", so.Completed),
	}),
		sized(targetDetail("testapp_001", state.Task.Running, addNote, 420)),
		sized(targetDetail("testapp_002", state.Task.Completed, addNote, 990)),
		sized(targetDetail("testapp_003", state.Task.Completed, addNote, 990)),
		sized(targetDetail("testapp_004", state.Task.Completed, addNote, 990)),
	)
	total := int64(4_000_000_000)
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(85)+" 85.50%\n")
	assert.Contains(t, out, "- Rows: 3,420 / 4,000"+ui.FormatTableSizeClause(&total)+" · ETA: "+ui.FormatETA(420)+"\n")
}

// A table copying on several targets shows its planned size summed across
// them, since each target copies its own data. The total is left off when any
// target has no estimate or has reported nothing, rather than understating it.
// A failed target's rows are left out of the sum, but its data is still part
// of the table, so beside the partial rows the size names every target.
func TestRenderMultiDeploymentApplyComment_RolledUpTableSizeTotalsTheTargets(t *testing.T) {
	sized := func(detail *ApplyStatusCommentData, bytes int64) *ApplyStatusCommentData {
		detail.Tables[0].EstimatedBytes = &bytes
		return detail
	}
	ops := []presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Running),
		parallelTarget("primary", "testapp-002", so.Running),
	}

	out := renderTargets(presentation.Derive(ops),
		sized(targetDetail("testapp_001", state.Task.Running, addNote, 500), 1_500_000_000),
		sized(targetDetail("testapp_002", state.Task.Running, addNote, 250), 2_000_000_000),
	)
	assert.Contains(t, out, "- Rows: 750 / 2,000 · ~3.5 GB · ETA: "+ui.FormatETA(500)+"\n")

	out = renderTargets(presentation.Derive(ops),
		sized(targetDetail("testapp_001", state.Task.Running, addNote, 500), 1_500_000_000),
		targetDetail("testapp_002", state.Task.Running, addNote, 250),
	)
	assert.Contains(t, out, "- Rows: 750 / 2,000 · ETA: "+ui.FormatETA(500)+"\n")

	withFailed := append(slices.Clone(ops), parallelTarget("primary", "testapp-003", so.Failed))
	out = renderTargets(presentation.Derive(withFailed),
		sized(targetDetail("testapp_001", state.Task.Running, addNote, 500), 1_500_000_000),
		sized(targetDetail("testapp_002", state.Task.Running, addNote, 250), 1_500_000_000),
		sized(targetDetail("testapp_003", state.Task.Failed, addNote, 0), 2_000_000_000),
	)
	assert.Contains(t, out, "- Rows: 750 / 2,000 across 2 of 3 targets · ~5.0 GB across all 3 targets · ETA: "+ui.FormatETA(500)+"\n")
}

// A target that has not reported its copy yet counts toward the table's rows
// by the plan's estimate, so the total spans every target from the start. The
// estimate makes the total approximate, and the ETA a floor, since the queued
// target's copy is still ahead. The bar is the rows copied over that total,
// so it does not read the target already copying as most of the work, and it
// leads from the copy's start, at 0% with the total ahead, and each target
// still to run stays queued with its own estimate beside it. Before any
// target starts, the table shows the estimate summed across them.
func TestRenderMultiDeploymentApplyComment_QueuedTargetsCountByPlannedRows(t *testing.T) {
	queued := func(database string, rows int64) *ApplyStatusCommentData {
		detail := targetDetail(database, state.Task.Pending, addNote, 0)
		detail.State = state.Apply.Pending
		detail.Tables[0].RowsTotal, detail.Tables[0].ETASeconds = 0, 0
		detail.Tables[0].EstimatedRows = &rows
		return detail
	}
	ops := []presentation.Operation{
		{Deployment: "primary", Target: "testapp-001", State: so.Running},
		{Deployment: "primary", Target: "testapp-002", State: so.Pending},
		{Deployment: "primary", Target: "testapp-003", State: so.Pending},
	}

	out := renderTargets(presentation.Derive(ops),
		targetDetail("testapp_001", state.Task.Running, addNote, 500),
		queued("testapp_002", 1_200),
		queued("testapp_003", 1_800),
	)
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(12)+" 12%\n")
	assert.Contains(t, out, "- Rows: 500 / ~4k · ETA: ≥ "+ui.FormatETA(500)+"\n")

	ops[0].State = so.Pending
	out = renderTargets(presentation.Derive(ops),
		queued("testapp_001", 1_000),
		queued("testapp_002", 1_200),
		queued("testapp_003", 1_800),
	)
	assert.Contains(t, out, "- Rows: ~4k across 3 targets\n")

	ops[0].State = so.Running
	started := targetDetail("testapp_001", state.Task.Running, addNote, 0)
	started.Tables[0].RowsCopied, started.Tables[0].ETASeconds = 0, 0
	out = renderTargets(presentation.Derive(ops), started, queued("testapp_002", 1_200), queued("testapp_003", 1_800))
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(0)+" 0%\n", "the copy has started, so the bar leads with the rows ahead")
	assert.Contains(t, out, "- Rows: 0 / ~4k\n")
	assert.Contains(t, out, "  - ○ `testapp-002`: queued · ~1.2k rows\n  - ○ `testapp-003`: queued · ~1.8k rows\n", "a target still to run stays queued and says how much it will copy")
}

// A target past its copy that reports no rows copied an empty table, so its
// zero is the engine's answer: the plan's estimate does not stand in for it,
// and the table's total is the rows the targets reported.
func TestRenderMultiDeploymentApplyComment_PostCopyZeroIsNotEstimated(t *testing.T) {
	emptyTable := targetDetail("testapp_002", state.Task.WaitingForCutover, addNote, 0)
	emptyTable.Tables[0].RowsCopied, emptyTable.Tables[0].RowsTotal, emptyTable.Tables[0].ETASeconds = 0, 0, 0
	stale := int64(900)
	emptyTable.Tables[0].EstimatedRows = &stale
	ops := []presentation.Operation{
		{Deployment: "primary", Target: "testapp-001", State: so.Running},
		{Deployment: "primary", Target: "testapp-002", State: so.WaitingForCutover},
	}

	out := renderTargets(presentation.Derive(ops),
		targetDetail("testapp_001", state.Task.Running, addNote, 500),
		emptyTable,
	)
	assert.Contains(t, out, "- Rows: 500 / 1,000 · ETA: "+ui.FormatETA(500)+"\n")
	assert.NotContains(t, out, "/ ~")
}

func TestTargetsTableBytes(t *testing.T) {
	one, two := int64(1_500_000_000), int64(2_000_000_000)
	cells := []TableProgressData{{EstimatedBytes: &one}, {EstimatedBytes: &two}}

	total := targetsTableBytes(cells)
	require.NotNil(t, total)
	assert.Equal(t, int64(3_500_000_000), *total)
	assert.Nil(t, targetsTableBytes([]TableProgressData{{EstimatedBytes: &one}, {}}), "a target without an estimate leaves the total unknown")
	assert.Nil(t, targetsTableBytes(nil))
}

// One failed target among several still copying does not hide their progress:
// the table keeps its bar at its share across all three targets, the failed
// one counting as not done, sums the rows of the targets copying or done, and
// lists every target in rollout order.
func TestRenderMultiDeploymentApplyComment_RolledUpFailureKeepsTheOthersProgress(t *testing.T) {
	ops := []presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Completed),
		parallelTarget("primary", "testapp-002", so.Running),
		parallelTarget("primary", "testapp-003", so.Failed),
	}
	out := renderTargets(presentation.Derive(ops),
		targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
		targetDetail("testapp_002", state.Task.Running, addNote, 500),
		targetDetail("testapp_003", state.Task.Failed, addNote, 900),
	)

	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(50)+" 50%\n")
	assert.Contains(t, out, "- Rows: 1,500 / 2,000 across 2 of 3 targets · ETA: "+ui.FormatETA(500)+"\n"+
		"- Targets: 3 (1 failed, 1 copying, 1 complete)\n  - ✓ `testapp-001`: 1,000 rows\n  - ◉ `testapp-002`: 50.00% · 500 / 1,000 rows\n  - ✗ `testapp-003`: failed\n")
	assert.Contains(t, out, "| `testapp-003` | ❌ failed |")

	// A target that has yet to report its rows can only add time, so while one
	// is queued the ETA is a floor. The failed target never adds any.
	queued := targetDetail("testapp_004", state.Task.Pending, addNote, 0)
	queued.Tables[0].RowsTotal = 0
	out = renderTargets(presentation.Derive(append(ops, parallelTarget("primary", "testapp-004", so.Pending))),
		targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
		targetDetail("testapp_002", state.Task.Running, addNote, 500),
		targetDetail("testapp_003", state.Task.Failed, addNote, 900),
		queued,
	)
	assert.Contains(t, out, "across 2 of 4 targets · ETA: ≥ "+ui.FormatETA(500)+"\n")

	// A target with no detail at all is still one of the deployment's targets:
	// the rows cover fewer than all of them and the ETA is a floor.
	out = renderTargets(presentation.Derive(append(ops, parallelTarget("primary", "testapp-004", so.Pending))),
		targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
		targetDetail("testapp_002", state.Task.Running, addNote, 500),
		targetDetail("testapp_003", state.Task.Failed, addNote, 900),
		nil,
	)
	assert.Contains(t, out, "across 2 of 4 targets · ETA: ≥ "+ui.FormatETA(500)+"\n")
}

// A target retrying its table on its own is not a failure: the table's list
// names it as retrying, the word the target's own status uses.
func TestRenderMultiDeploymentApplyComment_RolledUpRetryingTargetIsNotFailed(t *testing.T) {
	out := renderTargets(presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Running),
		parallelTarget("primary", "testapp-002", so.FailedRetryable),
	}),
		targetDetail("testapp_001", state.Task.Running, addNote, 500),
		targetDetail("testapp_002", state.Task.FailedRetryable, addNote, 900),
	)

	assert.Contains(t, out, "- Targets: 2 (1 copying, 1 retrying)\n  - ◉ `testapp-001`: 50.00% · 500 / 1,000 rows\n  - ○ `testapp-002`: retrying\n")
	assert.NotContains(t, out, "1 failed")
}

// A target that completed a table with no rows to copy, such as an empty
// table, has reported: the line covers every target and its ETA is not a floor.
func TestRenderMultiDeploymentApplyComment_RolledUpCompletedEmptyTableHasReported(t *testing.T) {
	empty := targetDetail("testapp_001", state.Task.Completed, addNote, 0)
	empty.Tables[0].RowsTotal = 0
	out := renderTargets(presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Completed),
		parallelTarget("primary", "testapp-002", so.Running),
	}),
		empty,
		targetDetail("testapp_002", state.Task.Running, addNote, 500),
	)

	assert.Contains(t, out, "- Rows: 500 / 1,000 · ETA: "+ui.FormatETA(500)+"\n")
	assert.NotContains(t, out, "across")
}

// When a deployment's targets run different changes, a target that has not
// reported is not known to run either one, so each change's line counts only
// its own targets.
func TestRenderMultiDeploymentApplyComment_DivergedTargetsCountOnlyTheirOwnTargets(t *testing.T) {
	const addIndex = "ALTER TABLE `orders` ADD INDEX `idx_note`(`note`)"
	out := renderTargets(presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Running),
		parallelTarget("primary", "testapp-002", so.Running),
		parallelTarget("primary", "testapp-003", so.Running),
		parallelTarget("primary", "testapp-004", so.Pending),
	}),
		targetDetail("testapp_001", state.Task.Running, addNote, 400),
		targetDetail("testapp_002", state.Task.Running, addNote, 600),
		targetDetail("testapp_003", state.Task.Running, addIndex, 300),
		nil,
	)

	assert.Contains(t, out, "- Rows: 1,000 / 2,000 · ETA: "+ui.FormatETA(600)+"\n")
	assert.Contains(t, out, "- Rows: 300 / 1,000 · ETA: "+ui.FormatETA(300)+"\n")
	assert.NotContains(t, out, "across")
}

// A table changed by two statements on each target gets a line per statement,
// each aggregating only that statement's progress.
func TestRenderMultiDeploymentApplyComment_RolledUpTableWithTwoStatements(t *testing.T) {
	const addIndex = "ALTER TABLE `orders` ADD INDEX `idx_note`(`note`)"
	twoStatements := func(database string, noteCopied, indexCopied int64) *ApplyStatusCommentData {
		d := targetDetail(database, state.Task.Running, addNote, noteCopied)
		d.Tables = append(d.Tables, TableProgressData{TableName: "orders", DDL: addIndex, Status: state.Task.Running, RowsCopied: indexCopied, RowsTotal: 1000, ETASeconds: indexCopied})
		return d
	}
	out := renderTargets(presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Running),
		parallelTarget("primary", "testapp-002", so.Running),
	}),
		twoStatements("testapp_001", 800, 100),
		twoStatements("testapp_002", 600, 300),
	)

	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(70)+" 70.00%\n")
	assert.Contains(t, out, "- Rows: 1,400 / 2,000 · ETA: "+ui.FormatETA(800)+"\n"+
		"- Targets: 2 (2 copying)\n  - ◉ `testapp-001`: 80.00% · 800 / 1,000 rows\n  - ◉ `testapp-002`: 60.00% · 600 / 1,000 rows\n")
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(20)+" 20.00%\n")
	assert.Contains(t, out, "- Rows: 400 / 2,000 · ETA: "+ui.FormatETA(300)+"\n"+
		"- Targets: 2 (2 copying)\n  - ◉ `testapp-001`: 10.00% · 100 / 1,000 rows\n  - ◉ `testapp-002`: 30.00% · 300 / 1,000 rows\n")
}

// A deployment can address hundreds of targets. The comment then grows with
// the distinct changes and the failures, not with the targets, so a rollout of
// two deployments with 256 targets each renders whole, well inside the room
// GitHub gives one comment, rather than being replaced by the notice for a
// comment too large to post.
func TestRenderMultiDeploymentApplyComment_ManyTargetsFitOneComment(t *testing.T) {
	var ops []presentation.Operation
	var details []*ApplyStatusCommentData
	for _, dep := range []string{"us", "eu"} {
		for i := range 256 {
			target := fmt.Sprintf("testapp_%03d", i)
			ops = append(ops, parallelTarget(dep, target, so.Running))
			details = append(details, targetDetail(target, state.Task.Running, addNote, int64(i)))
		}
	}
	out := renderTargets(presentation.Derive(ops), details...)

	assert.Less(t, len(out), commentBodyLimit-applyCommentAppendReserve)
	assert.Equal(t, 2, strings.Count(out, "<details"), "one section per deployment")
	assert.Equal(t, 2, strings.Count(out, "ADD COLUMN `note`"), "each deployment's change renders once")
	assert.Contains(t, out, "<summary>🔄 us — 256 running (256 targets)</summary>")
	assert.NotContains(t, out, "- Running:", "with every target running, the count already says which")
}

// deferredCutoverDetails is the member detail of an apply started with
// --defer-cutover. The first member with detail speaks for the whole apply.
func deferredCutoverDetails() []*ApplyStatusCommentData {
	return []*ApplyStatusCommentData{{ApplyID: "apply-123", Environment: "production", State: state.Apply.WaitingForCutover, DeferCutover: true}}
}

// An apply started with --defer-cutover waits for an operator at each cutover,
// so the next action offers the command for the member whose turn it is. The
// command is the executable apply-ID form the CLI accepts today (no --deployment
// flag yet).
func TestRenderMultiDeploymentApplyComment_DeferredCutoverOffersCommand(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		barrierOp("eu", so.WaitingForCutover),
		barrierOp("us", so.Running),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		Details:     deferredCutoverDetails(),
	})

	assert.Contains(t, out, "To run the cutover for `eu`:\n```\nschemabot cutover apply-123 -e production\n```")
	assert.NotContains(t, out, "--deployment")
	assert.NotContains(t, out, "no action needed")
}

// A cutover suggestion names the member it applies to, so an operator reading it
// on a deployment with several targets knows which one is parked at the barrier.
func TestRenderMultiDeploymentApplyComment_NextActionNamesMultiTargetMember(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		{Deployment: "primary", Target: "testapp-001", State: so.Completed, Barrier: true},
		{Deployment: "primary", Target: "testapp-002", State: so.WaitingForCutover, Barrier: true},
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		Details:     deferredCutoverDetails(),
	})

	assert.Contains(t, out, "To run the cutover for `primary/testapp-002`:")
}

// A member name is assembled from server config, so it reaches the comment as
// text SchemaBot did not choose. The summary list is plain markdown and the
// section header is HTML, and a name has to be unable to write structure of its
// own into either: an operator reads this comment to decide whether to cut over
// or cancel a change that is already touching a database.
func TestRenderMultiDeploymentApplyComment_HostileMemberNamesCannotWriteMarkdown(t *testing.T) {
	hostile := "us`\n## Injected [click](https://example.invalid)"
	model := presentation.Derive([]presentation.Operation{
		rollingOp("eu", so.Running),
		rollingOp(hostile, so.Running),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
	})

	// Flattening runs at both surfaces, so no name reaches the start of a line:
	// it can neither open a heading nor break the list item or the <summary> tag
	// it sits in.
	assert.NotContains(t, out, "\n## Injected", "a name must not start a heading of its own")

	// The summary list is markdown, so the name is fenced in a backtick run
	// longer than any run it carries — inside the span the heading marker and
	// the link are text, not structure.
	assert.Contains(t, out, "- 🔄 `` us` ## Injected [click](https://example.invalid) `` — running table copy")

	// The section header is read as HTML, so the name is escaped rather than
	// fenced, matching how this comment names a member everywhere else in a tag.
	assert.Contains(t, out, "<summary>🔄 us` ## Injected [click](https://example.invalid) — running table copy</summary>")

	// The next-action line names a member in markdown prose too, and is the line
	// an operator reads to decide which member to cut over.
	cutover := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model: presentation.Derive([]presentation.Operation{
			{Deployment: hostile, State: so.WaitingForCutover, Barrier: true},
		}),
		ApplyID:     "apply-123",
		Environment: "production",
		Details:     deferredCutoverDetails(),
	})
	assert.NotContains(t, cutover, "\n## Injected")
	assert.Contains(t, cutover, "To run the cutover for `` us` ## Injected [click](https://example.invalid) ``:")

	// The automatic form names the member in the same prose position.
	automatic := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model: presentation.Derive([]presentation.Operation{
			{Deployment: hostile, State: so.WaitingForCutover, Barrier: true},
		}),
		ApplyID:     "apply-123",
		Environment: "production",
	})
	assert.NotContains(t, automatic, "\n## Injected")
	assert.Contains(t, automatic, "SchemaBot will run the cutover for `` us` ## Injected [click](https://example.invalid) `` next — no action needed.")
}

// Every control command addresses the whole apply, so a rollout writes its
// commands once, in one footer at the bottom of the comment, and no member's
// section carries one: a command under one member's name would read as acting
// on that member alone. This holds for every state the members can be in, on
// every engine, in the progress comment and the terminal summary.
func TestRenderMultiDeploymentApplyComment_WritesItsOneCommandAtTheBottom(t *testing.T) {
	for _, field := range reflect.ValueOf(state.Apply).Fields() {
		applyState := field.String()
		for _, engine := range []string{storage.EngineSpirit, storage.EnginePlanetScale} {
			member := func(database string) *ApplyStatusCommentData {
				return &ApplyStatusCommentData{Database: database, State: applyState, ApplyID: "apply-123", Environment: "production", Engine: engine, DeferCutover: true}
			}
			data := MultiDeploymentApplyData{
				Model:       presentation.Derive([]presentation.Operation{rollingOp("us", applyState), rollingOp("eu", applyState)}),
				ApplyID:     "apply-123",
				Environment: "production",
				Details:     []*ApplyStatusCommentData{member("orders_us"), member("orders_eu")},
			}
			renders := map[string]string{
				"status":  RenderMultiDeploymentApplyComment(data),
				"summary": RenderMultiDeploymentApplySummaryComment(data),
			}
			for surface, out := range renders {
				t.Run(applyState+"/"+engine+"/"+surface, func(t *testing.T) {
					lastSection := strings.LastIndex(out, "</details>")
					require.GreaterOrEqual(t, lastSection, 0, out)
					assert.NotContains(t, out[:lastSection], "---\n", "a member section carries a footer:\n%s", out)
					assert.LessOrEqual(t, strings.Count(out, "\n---\n"), 1, "the rollout writes one footer:\n%s", out)
				})
			}
		}
	}
}

// A running rollout's footer is the stop command, and cancel on an engine whose
// control command is cancel.
func TestRenderMultiDeploymentApplyComment_RunningRolloutFooterStopsIt(t *testing.T) {
	for engine, want := range map[string]string{
		storage.EngineSpirit:      "To stop this schema change:\n```\nschemabot stop apply-123 -e production\n```\n",
		storage.EnginePlanetScale: "To cancel this schema change:\n```\nschemabot cancel apply-123 -e production\n```\n",
	} {
		t.Run(engine, func(t *testing.T) {
			out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
				Model:       presentation.Derive([]presentation.Operation{rollingOp("us", so.Running), rollingOp("eu", so.Pending)}),
				ApplyID:     "apply-123",
				Environment: "production",
				Details: []*ApplyStatusCommentData{
					{Database: "orders_us", State: state.Apply.Running, ApplyID: "apply-123", Environment: "production", Engine: engine},
					{Database: "orders_eu", State: state.Apply.Pending, ApplyID: "apply-123", Environment: "production", Engine: engine},
				},
			})

			footer := out[strings.LastIndex(out, "</details>"):]
			assert.Contains(t, footer, "\n---\n\n"+want)
			assert.Equal(t, 1, strings.Count(out, "schemabot "), "the command renders once:\n%s", out)
		})
	}
}

// A pending rollup action does not take stop away from a member that is still
// writing to its target: a cutover ready beside a sibling still copying and a
// revert window beside a running sibling each lead with their own line and
// then offer stop, in the same footer. A deferred cutover leads with its
// command; an automatic one says SchemaBot will run it.
func TestRenderMultiDeploymentApplyComment_LiveMemberKeepsStopBesideThePendingAction(t *testing.T) {
	const stop = "To stop this schema change:\n```\nschemabot stop apply-123 -e production\n```\n"
	for name, tc := range map[string]struct {
		ops          []presentation.Operation
		deferCutover bool
		lead         string
	}{
		"deferred cutover ready beside a copying sibling": {
			ops:          []presentation.Operation{barrierOp("us", so.WaitingForCutover), barrierOp("eu", so.Running)},
			deferCutover: true,
			lead:         "To run the cutover for `us`:\n```\nschemabot cutover apply-123 -e production\n```\n",
		},
		"automatic cutover ready beside a copying sibling": {
			ops:  []presentation.Operation{barrierOp("us", so.WaitingForCutover), barrierOp("eu", so.Running)},
			lead: "SchemaBot will run the cutover for `us` next — no action needed.\n",
		},
		"revert window beside a running sibling": {
			ops:  []presentation.Operation{rollingOp("us", so.RevertWindow), rollingOp("eu", so.Running)},
			lead: "To revert:\n```\nschemabot revert apply-123 -e production\n```\n",
		},
	} {
		t.Run(name, func(t *testing.T) {
			out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
				Model:       presentation.Derive(tc.ops),
				ApplyID:     "apply-123",
				Environment: "production",
				Details: []*ApplyStatusCommentData{
					{Database: "orders_us", State: tc.ops[0].State, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit, DeferCutover: tc.deferCutover},
					{Database: "orders_eu", State: tc.ops[1].State, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit, DeferCutover: tc.deferCutover},
				},
			})

			footer := out[strings.LastIndex(out, "</details>"):]
			assert.Contains(t, footer, tc.lead+"\n"+stop, "the pending action leads and stop follows:\n%s", out)
			assert.Equal(t, 1, strings.Count(out, "schemabot stop "), "stop renders once:\n%s", out)
			assert.Equal(t, 1, strings.Count(out, "\n---\n"), "the commands share one footer:\n%s", out)
		})
	}
}

// A halting failure beside a sibling a driver already started leaves the
// rollout active, and a new apply is refused until it settles: the footer
// offers stop first and says retry opens once the apply finishes or is
// stopped, rather than offering an apply that would be rejected.
func TestRenderMultiDeploymentApplyComment_HaltedWithLiveSiblingOffersStopFirst(t *testing.T) {
	ops := []presentation.Operation{{Deployment: "us", State: so.Failed, Parallel: true}, {Deployment: "eu", State: so.Running, Parallel: true}}
	model := presentation.Derive(ops)
	require.Equal(t, presentation.NextActionReviewFailure, model.NextAction.Kind)
	require.False(t, state.IsTerminalApplyState(model.State), "the sibling keeps the rollout active: %s", model.State)
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		Details: []*ApplyStatusCommentData{
			{Database: "orders_us", State: state.Apply.Failed, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit},
			{Database: "orders_eu", State: state.Apply.Running, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit},
		},
	})

	footer := out[strings.LastIndex(out, "</details>"):]
	assert.Contains(t, footer, "\n---\n\nTo stop this schema change:\n```\nschemabot stop apply-123 -e production\n```\n\n"+presentation.RetryOnceSettledNote+"\n")
	assert.NotContains(t, out, "schemabot apply", "a new apply is refused until this one settles")
	assert.Equal(t, 1, strings.Count(out, "\n---\n"), "the commands share one footer:\n%s", out)
}

// The rollout decides whether stop still has to follow its footer from the
// states the single-deployment footer offers stop in, so the two must agree on
// every apply state; otherwise stop is either lost or written twice.
func TestOffersStopMatchesTheApplyFooter(t *testing.T) {
	for _, field := range reflect.ValueOf(state.Apply).Fields() {
		applyState := field.String()
		t.Run(applyState, func(t *testing.T) {
			var sb strings.Builder
			writeApplyFooter(&sb, ApplyStatusCommentData{State: applyState, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit})
			assert.Equal(t, strings.Contains(sb.String(), "schemabot stop "), presentation.OffersStop(applyState), sb.String())
		})
	}
}

// A rollout paused after a failure waits for a human to choose between letting
// the held deployments proceed and stopping the apply, so its footer names
// both commands, with the tenant flag the other footers carry.
func TestRenderMultiDeploymentApplyComment_PausedRolloutOffersReleaseAndStop(t *testing.T) {
	pausing := func(dep, st string) presentation.Operation {
		return presentation.Operation{Deployment: dep, State: st, PauseOnFailure: true}
	}
	model := presentation.Derive([]presentation.Operation{pausing("us", so.Failed), pausing("eu", so.Pending)})
	require.Equal(t, state.Apply.Paused, model.State)

	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-123",
		Environment: "production",
		Tenant:      "acme",
		Details: []*ApplyStatusCommentData{
			{Database: "orders_us", State: state.Apply.Failed, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit},
			{Database: "orders_eu", State: state.Apply.Pending, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit},
		},
	})

	footer := out[strings.LastIndex(out, "</details>"):]
	assert.Contains(t, footer, "\n---\n\nPaused after a failure — to let the held deployments proceed:\n```\nschemabot release apply-123 -e production --tenant acme\n```\n"+
		"\nTo stop this schema change:\n```\nschemabot stop apply-123 -e production --tenant acme\n```\n", out)
}

// A rollout paused after a failure while another deployment waits for its
// cutover names the cutover, release, and stop together in one footer, so the
// operator reads every choice under a single separator.
func TestRenderMultiDeploymentApplyComment_PausedRolloutWithPendingCutoverSharesOneFooter(t *testing.T) {
	pausing := func(dep, st string) presentation.Operation {
		return presentation.Operation{Deployment: dep, State: st, PauseOnFailure: true, Parallel: true}
	}
	model := presentation.Derive([]presentation.Operation{pausing("us", so.WaitingForCutover), pausing("eu", so.Failed), pausing("ap", so.Pending)})
	require.Equal(t, state.Apply.Paused, model.State)
	require.Equal(t, presentation.NextActionCutover, model.NextAction.Kind)

	for _, tc := range []struct {
		name         string
		deferCutover bool
		cutoverLine  string
	}{
		{name: "deferred", deferCutover: true, cutoverLine: "To run the cutover for `us`:\n```\nschemabot cutover apply-123 -e production\n```\n"},
		{name: "automatic", cutoverLine: "SchemaBot will run the cutover for `us` next — no action needed.\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
				Model:       model,
				ApplyID:     "apply-123",
				Environment: "production",
				Details: []*ApplyStatusCommentData{
					{Database: "orders_us", State: state.Apply.WaitingForCutover, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit, DeferCutover: tc.deferCutover},
					{Database: "orders_eu", State: state.Apply.Failed, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit, DeferCutover: tc.deferCutover},
					{Database: "orders_ap", State: state.Apply.Pending, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit, DeferCutover: tc.deferCutover},
				},
			})

			footer := out[strings.LastIndex(out, "</details>"):]
			assert.Contains(t, footer, "\n---\n\n"+tc.cutoverLine+
				"\nPaused after a failure — to let the held deployments proceed:\n```\nschemabot release apply-123 -e production\n```\n"+
				"\nTo stop this schema change:\n```\nschemabot stop apply-123 -e production\n```\n", out)
			assert.Equal(t, 1, strings.Count(out, "\n---\n"), "the commands share one footer:\n%s", out)
		})
	}
}

// A terminal apply refuses stop, and refuses cancel in every terminal state
// but stopped, so the rollout footer offers neither once the aggregate is
// terminal, even while a member is still writing to its target: a reverted
// sibling ranks the aggregate reverted over a sibling still copying. A stopped
// PlanetScale aggregate offers no cancel either, since PlanetScale refuses stop
// and so never reaches that state.
func TestRenderMultiDeploymentApplyComment_TerminalAggregateNeverOffersStop(t *testing.T) {
	ops := []presentation.Operation{rollingOp("us", so.Reverted), rollingOp("eu", so.Running)}
	require.Equal(t, state.Apply.Reverted, presentation.Derive(ops).State)

	terminal := 0
	for _, field := range reflect.ValueOf(state.Apply).Fields() {
		aggregate := field.String()
		if !state.IsTerminalApplyState(aggregate) {
			continue
		}
		terminal++
		for _, engine := range []string{storage.EngineSpirit, storage.EnginePlanetScale} {
			t.Run(aggregate+"/"+engine, func(t *testing.T) {
				model := presentation.Derive(ops)
				model.State = aggregate
				out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
					Model:       model,
					ApplyID:     "apply-123",
					Environment: "production",
					Details: []*ApplyStatusCommentData{
						{Database: "orders_us", State: state.Apply.Reverted, ApplyID: "apply-123", Environment: "production", Engine: engine},
						{Database: "orders_eu", State: state.Apply.Running, ApplyID: "apply-123", Environment: "production", Engine: engine},
					},
				})
				assert.NotContains(t, out, "schemabot stop ", out)
				assert.NotContains(t, out, "schemabot cancel ", out)
			})
		}
	}
	require.Positive(t, terminal, "the apply state registry names terminal states")
}

// A table retrying on any member makes the rollout's one footer the retry
// guidance, not the plain stop command.
func TestRenderMultiDeploymentApplyComment_RetryingMemberTableGetsRetryFooter(t *testing.T) {
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       presentation.Derive([]presentation.Operation{parallelTarget("primary", "testapp-001", so.Running), parallelTarget("primary", "testapp-002", so.Running)}),
		ApplyID:     "apply-123",
		Environment: "production",
		Details: []*ApplyStatusCommentData{
			targetDetail("testapp_001", state.Task.Running, addNote, 500),
			targetDetail("testapp_002", state.Task.FailedRetryable, addNote, 500),
		},
	})

	footerStart := strings.LastIndex(out, "\n---\n")
	require.GreaterOrEqual(t, footerStart, 0, "the rollout has a footer:\n%s", out)
	footer := out[footerStart:]
	assert.Contains(t, footer, "SchemaBot retries automatically and marks it failed if retries are exhausted. To stop retrying:\n```\nschemabot stop apply-123 -e production\n```\n")
}

// When the round produced more than one plan, each member's section names the
// one it runs, beside the database and apply identifiers it already carries, so
// a running member can be tied back to the block that was reviewed.
func TestRenderMultiDeploymentApplyComment_MemberSectionNamesItsPlan(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("primary", so.Running),
		rollingOp("eu-west", so.Pending),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-7f3a",
		Environment: "production",
		Details: []*ApplyStatusCommentData{
			{Database: "orders", ApplyID: "apply-7f3a", State: state.Apply.Running, PlanID: "plan_reviewed"},
			{Database: "orders_eu", ApplyID: "apply-7f3a", State: state.Apply.Pending, PlanID: "plan_3344"},
		},
	})

	assert.Contains(t, out, "**Database**: `orders` | **Plan**: `plan_reviewed`\n")
	assert.Contains(t, out, "**Database**: `orders_eu` | **Plan**: `plan_3344`\n")
	assertRolloutHeaderNotRepeated(t, out)
}

// assertRolloutHeaderNotRepeated checks that the apply ID and who applied it
// appear once, in the rollout header, and not again in each member's section.
func assertRolloutHeaderNotRepeated(t *testing.T, out string) {
	t.Helper()
	assert.Equal(t, 1, strings.Count(out, "**Apply ID**"), "only the rollout header names the apply")
	assert.NotContains(t, out, "_Apply ID:", "no member section names the apply again")
	assert.Equal(t, 1, strings.Count(out, "*Started at")+strings.Count(out, "*Applied by"), "only the rollout header says who applied it")
}

// A rollout whose members all run the same plan names none of them: the
// identifier would be identical under every member and name nothing.
func TestRenderMultiDeploymentApplyComment_ConvergedRolloutNamesNoPlan(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("primary", so.Running),
		rollingOp("eu-west", so.Pending),
	})
	out := RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-7f3a",
		Environment: "production",
		Details: []*ApplyStatusCommentData{
			{Database: "orders", ApplyID: "apply-7f3a", State: state.Apply.Running},
			{Database: "orders_eu", ApplyID: "apply-7f3a", State: state.Apply.Pending},
		},
	})

	assert.Contains(t, out, "**Database**: `orders`\n")
	assert.NotContains(t, out, "**Plan**:")
	assertRolloutHeaderNotRepeated(t, out)
}

// The terminal summary names it too, on every member: which plan a failed member
// ran is the first thing triage needs, and for every member it is the record
// that ties the outcome back to a reviewed block.
func TestRenderMultiDeploymentApplySummaryComment_MemberSectionNamesItsPlan(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		rollingOp("primary", so.Completed),
		rollingOp("eu-west", so.Failed),
	})
	out := RenderMultiDeploymentApplySummaryComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-7f3a",
		Environment: "production",
		Details: []*ApplyStatusCommentData{
			{Database: "orders", ApplyID: "apply-7f3a", State: state.Apply.Completed, PlanID: "plan_reviewed"},
			{Database: "orders_eu", ApplyID: "apply-7f3a", State: state.Apply.Failed, PlanID: "plan_3344"},
		},
	})

	assert.Contains(t, out, "**Database**: `orders_eu` | **Plan**: `plan_3344`\n")
	assert.Contains(t, out, "**Database**: `orders` | **Plan**: `plan_reviewed`\n")
	assertRolloutHeaderNotRepeated(t, out)
}

// A target that already held the change is settled completed without a driver
// ever starting it, so it ran nothing and reports no table progress. The
// comment neither names nor counts it: the status line and the table lines
// cover only the targets that get the change. A target settled without
// starting but not marked as already holding the change, as a reaper settles
// one to its apply's outcome, counts as completed.
func TestRenderMultiDeploymentApplyComment_TargetThatAlreadyHadTheChangeIsLeftOut(t *testing.T) {
	converged := parallelTarget("primary", "testapp-004", so.Completed)
	converged.NeverStarted = true
	converged.AlreadyConverged = true

	t.Run("finished", func(t *testing.T) {
		out := renderTargets(presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Completed),
			parallelTarget("primary", "testapp-003", so.Completed),
			converged,
		}),
			targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
			targetDetail("testapp_002", state.Task.Completed, addNote, 1000),
			targetDetail("testapp_003", state.Task.Completed, addNote, 1000),
			nil,
		)

		assert.Contains(t, out, "\n✅ Rolled out to 3 targets\n")
		assert.NotContains(t, out, "testapp-004", "the target that already had it is not named")
		assert.NotContains(t, out, "already had", "the target that already had it is not counted")
		assert.NotContains(t, out, "across", "the rows cover every target that ran")
	})

	t.Run("finished with a target that failed before reporting", func(t *testing.T) {
		out := renderTargets(presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Completed),
			parallelTarget("primary", "testapp-003", so.Failed),
			converged,
		}),
			targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
			targetDetail("testapp_002", state.Task.Completed, addNote, 1000),
			nil,
			nil,
		)

		assert.Contains(t, out, "| `testapp-003` | ❌ failed |")
	})

	t.Run("running", func(t *testing.T) {
		out := renderTargets(presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Running),
			parallelTarget("primary", "testapp-003", so.Pending),
			converged,
		}),
			targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
			targetDetail("testapp_002", state.Task.Running, addNote, 500),
			nil,
			nil,
		)

		assert.Contains(t, out, "\n🔄 Rolling out: 1 of 3 targets done, 1 running, 1 queued\n")
	})

	t.Run("every target already had it", func(t *testing.T) {
		ops := make([]presentation.Operation, 0, 4)
		for _, name := range []string{"testapp-001", "testapp-002", "testapp-003", "testapp-004"} {
			op := parallelTarget("primary", name, so.Completed)
			op.NeverStarted = true
			op.AlreadyConverged = true
			ops = append(ops, op)
		}
		out := renderTargets(presentation.Derive(ops), nil, nil, nil, nil)

		assert.Contains(t, out, "\n✅ All 4 targets already had this schema\n")
		assert.NotContains(t, out, "Rolled out", "nothing ran, so the line claims no rollout:\n%s", out)
		assert.NotContains(t, out, "No details available yet", "nothing ran, so no target is still to report details:\n%s", out)
	})

	t.Run("settled without starting", func(t *testing.T) {
		reaped := parallelTarget("primary", "testapp-004", so.Completed)
		reaped.NeverStarted = true
		out := renderTargets(presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Completed),
			parallelTarget("primary", "testapp-003", so.Completed),
			reaped,
		}),
			targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
			targetDetail("testapp_002", state.Task.Completed, addNote, 1000),
			targetDetail("testapp_003", state.Task.Completed, addNote, 1000),
			nil,
		)

		assert.Contains(t, out, "\n✅ Rolled out to all 4 targets\n")
		assert.NotContains(t, out, "already had", "a target settled without the mark is not one that already had the change:\n%s", out)
	})
}

// An apply whose one deployment addresses several targets has no other
// deployment to tell it apart from, so it states its status once, with no
// counts line, no per-deployment list, and no section wrapping the table
// lines: they sit under the status line. Once the rollout completes, the
// final summary folds them into "Apply details", as a single-target completed
// summary does, and the block's label states the outcome in place of the
// status line. Beside a second deployment, each deployment keeps its section.
// Neither layout names or counts the target that already had the change.
func TestRenderMultiDeploymentApplyComment_SoleMultiTargetDeploymentHasNoWrapper(t *testing.T) {
	converged := parallelTarget("primary", "testapp-003", so.Completed)
	converged.NeverStarted = true
	converged.AlreadyConverged = true
	ops := []presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Completed),
		parallelTarget("primary", "testapp-002", so.Completed),
		converged,
	}
	details := []*ApplyStatusCommentData{
		targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
		targetDetail("testapp_002", state.Task.Completed, addNote, 1000),
		nil,
	}
	data := MultiDeploymentApplyData{Model: presentation.Derive(ops), ApplyID: "apply-123", Environment: "production", Details: details}

	for name, tc := range map[string]struct {
		out     string
		lineTop string
	}{
		"status":  {RenderMultiDeploymentApplyComment(data), "\n✅ Rolled out to 2 targets\n\n"},
		"summary": {RenderMultiDeploymentApplySummaryComment(data), "\n<details><summary>Apply details (1 table done on 2 targets)</summary>\n\n"},
	} {
		t.Run(name, func(t *testing.T) {
			out := tc.out
			assert.Contains(t, out, tc.lineTop+"**`orders`**: ✅ Complete (2 targets)\n")
			assert.NotContains(t, out, "already had")
			assert.Equal(t, strings.Count(tc.lineTop, "<details"), strings.Count(out, "<details"), "only the completed summary folds the table lines:\n%s", out)
			assert.NotContains(t, out, "**Targets**:")
			assert.NotContains(t, out, "- ✅ `primary`")
		})
	}

	withSibling := data
	withSibling.Model = presentation.Derive(append(slices.Clone(ops), presentation.Operation{Deployment: "eu", Target: "orders-eu", State: so.Completed, Parallel: true, ContinueOnFailure: true}))
	withSibling.Details = append(slices.Clone(details), targetDetail("orders_eu", state.Task.Completed, addNote, 1000))
	out := RenderMultiDeploymentApplySummaryComment(withSibling)
	assert.Contains(t, out, "**Targets**: 3 completed\n")
	assert.Contains(t, out, "<summary>✅ primary — 2 completed (2 targets)</summary>")
	assert.NotContains(t, out, "already had")
	assert.NotContains(t, out, "testapp-003")
	assert.NotContains(t, out, "Rolled out to")
}

// A one-deployment rollout that ends any way other than completed keeps its
// table lines open in the final summary, as a single-target summary does, so
// a failed, stopped, cancelled or reverted target and its table stay in view
// without a click.
func TestRenderMultiDeploymentApplySummaryComment_SoleMultiTargetUnfinishedStaysOpen(t *testing.T) {
	for _, tc := range []struct {
		ended      string
		taskStatus string
		want       string
	}{
		{so.Failed, state.Task.Failed, state.Apply.Failed},
		{so.Stopped, state.Task.Stopped, state.Apply.Stopped},
		{so.Cancelled, state.Task.Cancelled, state.Apply.Cancelled},
		{so.Reverted, state.Task.Reverted, state.Apply.Reverted},
	} {
		t.Run(tc.ended, func(t *testing.T) {
			data := MultiDeploymentApplyData{
				Model: presentation.Derive([]presentation.Operation{
					parallelTarget("primary", "testapp-001", so.Completed),
					parallelTarget("primary", "testapp-002", tc.ended),
				}),
				ApplyID: "apply-123", Environment: "production",
				Details: []*ApplyStatusCommentData{
					targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
					targetDetail("testapp_002", tc.taskStatus, addNote, 420),
				},
			}
			require.True(t, state.IsState(data.Model.State, tc.want), "a %s target settles the rollout as %s, got %q", tc.ended, tc.want, data.Model.State)

			out := RenderMultiDeploymentApplySummaryComment(data)
			assert.Contains(t, out, "**`orders`**:")
			assert.Contains(t, out, addNoteShown)
			assert.NotContains(t, out, "Apply details", "a %s rollout does not fold its table lines:\n%s", tc.ended, out)
		})
	}
}

// A completed one-deployment rollout that changes two tables on each of its
// targets counts the two table changes once each in its "Apply details" label,
// not once per target.
func TestRenderMultiDeploymentApplySummaryComment_SoleMultiTargetCountsTableChanges(t *testing.T) {
	twoTables := func(database string) *ApplyStatusCommentData {
		d := targetDetail(database, state.Task.Completed, addNote, 1000)
		d.Tables = append(d.Tables, TableProgressData{TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `nickname` text", Status: state.Task.Completed, RowsCopied: 1000, RowsTotal: 1000})
		return d
	}
	data := MultiDeploymentApplyData{
		Model: presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Completed),
			parallelTarget("primary", "testapp-003", so.Completed),
		}),
		ApplyID: "apply-123", Environment: "production",
		Details: []*ApplyStatusCommentData{twoTables("testapp_001"), twoTables("testapp_002"), twoTables("testapp_003")},
	}

	out := RenderMultiDeploymentApplySummaryComment(data)
	assert.Contains(t, out, "<details><summary>Apply details (2 tables done on 3 targets)</summary>\n\n")
	assert.NotContains(t, out, "✅ 2 tables done on 3 targets\n", "the label carries the outcome, so no status line repeats it:\n%s", out)
	assert.Contains(t, out, "**`orders`**: ✅ Complete (3 targets)")
	assert.Contains(t, out, "**`users`**: ✅ Complete (3 targets)")
}

// A rollout runs `orders` then `refunds` table by table. testapp-001 changes
// both; testapp-002 reaches `orders` with a different DDL, and testapp-003
// reaches `refunds` with one. The body gives each DDL its own line, since
// they are different operations, but the summary's "Apply details" label
// counts tables, as the status comment's headline does, so the two comments
// for one apply agree. A rollback says "rolled back" in both.
func TestRenderMultiDeploymentApplySummaryComment_TableStepsCountTablesWhenTargetsDiverge(t *testing.T) {
	const (
		addIndex      = "ALTER TABLE `orders` ADD INDEX `idx_note`(`note`)"
		addRefundNote = "ALTER TABLE `refunds` ADD COLUMN `note` text"
	)
	done := func(name, ddl string) TableProgressData {
		return TableProgressData{TableName: name, DDL: ddl, Status: state.Task.Completed, RowsCopied: 1000, RowsTotal: 1000}
	}
	detail := func(database string, tables ...TableProgressData) *ApplyStatusCommentData {
		return &ApplyStatusCommentData{Database: database, State: state.Apply.Completed, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit, Tables: tables}
	}
	for _, tc := range []struct {
		name     string
		rollback bool
		outcome  string
	}{
		{name: "forward", outcome: "2 tables done on 3 targets"},
		{name: "rollback", rollback: true, outcome: "2 tables rolled back on 3 targets"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data := MultiDeploymentApplyData{
				Model: presentation.Derive([]presentation.Operation{
					steppedTarget("testapp-001", so.Completed, 1),
					steppedTarget("testapp-002", so.Completed, 1),
					steppedTarget("testapp-001", so.Completed, 2),
					steppedTarget("testapp-003", so.Completed, 2),
				}),
				ApplyID: "apply-123", Environment: "production", Rollback: tc.rollback,
				Details: []*ApplyStatusCommentData{
					detail("testapp_001", done("orders", addNote), done("refunds", addRefundNote)),
					detail("testapp_002", done("orders", addIndex)),
					detail("testapp_003", done("refunds", addRefundNote+", ADD INDEX `idx_note`(`note`)")),
				},
			}

			status := RenderMultiDeploymentApplyComment(data)
			assert.Contains(t, status, " "+tc.outcome+"\n", "%s", status)

			summary := RenderMultiDeploymentApplySummaryComment(data)
			assert.Contains(t, summary, "<details><summary>Apply details ("+tc.outcome+")</summary>\n\n", "%s", summary)
			assert.Equal(t, 2, strings.Count(summary, "**`orders`**: ✅ Complete (1 target)"), "each DDL on `orders` keeps its own line:\n%s", summary)
			assert.Equal(t, 2, strings.Count(summary, "**`refunds`**: ✅ Complete (1 target)"), "each DDL on `refunds` keeps its own line:\n%s", summary)
		})
	}
}

// A database sharded one schema per target keeps `orders` in `testapp_0`,
// `testapp_1` and `testapp_2`, one on each target, and the rollout adds the
// same column on every one. That is one table change: the summary counts one
// table on three targets, and its details show one line and one DDL block for
// all three rather than a line per schema.
func TestRenderMultiDeploymentApplySummaryComment_SchemaPerTargetIsOneTable(t *testing.T) {
	data := MultiDeploymentApplyData{
		Model: presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Completed),
			parallelTarget("primary", "testapp-003", so.Completed),
		}),
		ApplyID: "apply-123", Environment: "production",
	}
	for i := range 3 {
		detail := targetDetail(fmt.Sprintf("testapp_%03d", i+1), state.Task.Completed, addNote, 1000)
		detail.State = state.Apply.Completed
		detail.Tables[0].Namespace = fmt.Sprintf("testapp_%d", i)
		data.Details = append(data.Details, detail)
	}

	summary := RenderMultiDeploymentApplySummaryComment(data)
	assert.Contains(t, summary, "<details><summary>Apply details (1 table done on 3 targets)</summary>\n\n", "%s", summary)
	assert.Equal(t, 1, strings.Count(summary, "**`orders`**: ✅ Complete (3 targets)"), "%s", summary)
	assert.Equal(t, 1, strings.Count(summary, addNoteShown), "the DDL is shown once:\n%s", summary)
}

// A target that keeps `orders` in two schemas changes two tables there, so
// the same DDL keeps a line per schema, and nothing in the schema names says
// which schema on one target matches which on another.
func TestRenderMultiDeploymentApplySummaryComment_TwoSchemasOnATargetAreTwoTables(t *testing.T) {
	data := MultiDeploymentApplyData{
		Model: presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Completed),
		}),
		ApplyID: "apply-123", Environment: "production",
	}
	for i := range 2 {
		detail := targetDetail(fmt.Sprintf("testapp_%03d", i+1), state.Task.Completed, addNote, 1000)
		detail.State = state.Apply.Completed
		second := detail.Tables[0]
		detail.Tables[0].Namespace = fmt.Sprintf("testapp_%d_a", i)
		second.Namespace = fmt.Sprintf("testapp_%d_b", i)
		detail.Tables = append(detail.Tables, second)
		data.Details = append(data.Details, detail)
	}

	summary := RenderMultiDeploymentApplySummaryComment(data)
	assert.Equal(t, 4, strings.Count(summary, "**`orders`**: ✅ Complete (1 target)"), "%s", summary)
}

// A deployment whose every target already had the change ran nothing, so the
// comment leaves it out. The deployment left is the only one the rollout
// changes, and its status is stated once, as for an apply of one deployment.
func TestRenderMultiDeploymentApplyComment_DeploymentThatAlreadyHadTheChangeIsLeftOut(t *testing.T) {
	converged := presentation.Operation{Deployment: "eu", Target: "orders-eu", State: so.Completed, Parallel: true, ContinueOnFailure: true, NeverStarted: true, AlreadyConverged: true}
	data := MultiDeploymentApplyData{
		Model: presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Completed),
			converged,
		}),
		ApplyID: "apply-123", Environment: "production",
		Details: []*ApplyStatusCommentData{
			targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
			targetDetail("testapp_002", state.Task.Completed, addNote, 1000),
			nil,
		},
	}

	for name, tc := range map[string]struct{ out, outcome string }{
		"status":  {RenderMultiDeploymentApplyComment(data), "\n✅ Rolled out to 2 targets\n"},
		"summary": {RenderMultiDeploymentApplySummaryComment(data), "<summary>Apply details (1 table done on 2 targets)</summary>"},
	} {
		t.Run(name, func(t *testing.T) {
			out := tc.out
			assert.Contains(t, out, tc.outcome)
			assert.NotContains(t, out, "eu", "the deployment that already had it is not named:\n%s", out)
			assert.NotContains(t, out, "already had")
		})
	}
}

// When every target of every multi-target deployment already had the change,
// nothing ran anywhere. Each deployment still appears, labelled as already
// having it, so the reader learns the rollout was a no-op rather than seeing
// empty labels.
func TestRenderMultiDeploymentApplyComment_EveryDeploymentAlreadyHadTheChange(t *testing.T) {
	converged := func(deployment, target string) presentation.Operation {
		return presentation.Operation{Deployment: deployment, Target: target, State: so.Completed, Parallel: true, ContinueOnFailure: true, NeverStarted: true, AlreadyConverged: true}
	}
	data := MultiDeploymentApplyData{
		Model: presentation.Derive([]presentation.Operation{
			converged("primary", "testapp-001"),
			converged("primary", "testapp-002"),
			converged("eu", "orders-001"),
			converged("eu", "orders-002"),
		}),
		ApplyID: "apply-123", Environment: "production",
		Details: []*ApplyStatusCommentData{nil, nil, nil, nil},
	}

	for name, out := range map[string]string{
		"status":  RenderMultiDeploymentApplyComment(data),
		"summary": RenderMultiDeploymentApplySummaryComment(data),
	} {
		t.Run(name, func(t *testing.T) {
			assert.Contains(t, out, "\n**Targets**: 4 already had it\n")
			assert.Contains(t, out, "- ✅ `primary` — already had it (2 targets)\n")
			assert.Contains(t, out, "- ✅ `eu` — already had it (2 targets)\n")
			assert.Contains(t, out, "<summary>✅ primary — already had it (2 targets)</summary>")
			assert.Contains(t, out, "<summary>✅ eu — already had it (2 targets)</summary>")
			assert.Equal(t, 2, strings.Count(out, "_Every target already had this schema, so nothing ran._"))
			assert.NotContains(t, out, "(0 targets)")
		})
	}
}

// A rollback across one deployment's targets states its status as a rollback
// on both the live comment and the summary, and a stopped rollout reads as
// still in progress rather than finished, since its targets run again once it
// resumes.
func TestRenderMultiDeploymentApplyComment_SoleMultiTargetStatusFollowsTheApply(t *testing.T) {
	completed := MultiDeploymentApplyData{
		Model: presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Completed),
		}),
		ApplyID: "apply-123", Environment: "production", Rollback: true,
		Details: []*ApplyStatusCommentData{
			targetDetail("testapp_001", state.Task.Completed, addNote, 1000),
			targetDetail("testapp_002", state.Task.Completed, addNote, 1000),
		},
	}
	for name, tc := range map[string]struct{ out, outcome string }{
		"status":  {RenderMultiDeploymentApplyComment(completed), "\n✅ Rolled back on both targets\n"},
		"summary": {RenderMultiDeploymentApplySummaryComment(completed), "<summary>Apply details (1 table rolled back on 2 targets)</summary>"},
	} {
		t.Run("rollback "+name, func(t *testing.T) {
			out := tc.out
			assert.Contains(t, out, tc.outcome)
			assert.NotContains(t, out, "Rolled out")
			assert.NotContains(t, out, " done on ")
		})
	}

	stopped := completed
	stopped.Rollback = false
	stopped.Model = presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Completed),
		parallelTarget("primary", "testapp-002", so.Stopped),
	})
	require.Equal(t, state.Apply.Stopped, stopped.Model.State)
	out := RenderMultiDeploymentApplyComment(stopped)
	assert.Contains(t, out, "Rolling out: 1 of 2 targets done, 1 stopped")
	assert.NotContains(t, out, "Rolled out to")
}

// An apply settles as reverted while one of its targets is still running. The
// status line follows the target that is still going, in the present tense,
// rather than calling the rollout finished beside a running count.
func TestRenderMultiDeploymentApplyComment_SoleMultiTargetStatusWaitsForARunningTarget(t *testing.T) {
	for _, tc := range []struct {
		ended    string
		rollback bool
		want     string
	}{
		{so.Reverted, true, "Rolling back: 0 of 2 targets done, 1 running, 1 reverted"},
	} {
		data := MultiDeploymentApplyData{
			Model: presentation.Derive([]presentation.Operation{
				parallelTarget("primary", "testapp-001", tc.ended),
				parallelTarget("primary", "testapp-002", so.Running),
			}),
			ApplyID: "apply-123", Environment: "production", Rollback: tc.rollback,
			Details: []*ApplyStatusCommentData{nil, targetDetail("testapp_002", state.Task.Running, addNote, 500)},
		}
		require.True(t, state.IsState(data.Model.State, state.SettledApplyStates...), "the apply settled as %s with a target still running", data.Model.State)
		for name, out := range map[string]string{
			"status":  RenderMultiDeploymentApplyComment(data),
			"summary": RenderMultiDeploymentApplySummaryComment(data),
		} {
			t.Run(tc.ended+" "+name, func(t *testing.T) {
				assert.Contains(t, out, tc.want)
				assert.NotContains(t, out, "Rolled out to")
				assert.NotContains(t, out, "Rolled back on")
			})
		}
	}
}

func TestTargetRolloutStatus(t *testing.T) {
	counts := func(pairs ...any) []presentation.StateCount {
		var out []presentation.StateCount
		for i := 0; i < len(pairs); i += 2 {
			out = append(out, presentation.StateCount{Label: pairs[i].(string), Count: pairs[i+1].(int)})
		}
		return out
	}
	for name, tc := range map[string]struct {
		progress presentation.TargetProgress
		settled  bool
		rollback bool
		want     string
	}{
		"running": {
			presentation.TargetProgress{Total: 4, Done: 1, AlreadyHad: 1, Others: counts("running", 1, "queued", 1), Unsettled: 2}, false, false,
			"Rolling out: 1 of 3 targets done, 1 running, 1 queued",
		},
		"running, none done yet": {
			presentation.TargetProgress{Total: 3, Others: counts("running", 3), Unsettled: 3}, false, false,
			"Rolling out: 0 of 3 targets done, 3 running",
		},
		"every target ran": {
			presentation.TargetProgress{Total: 4, Done: 4}, true, false,
			"Rolled out to all 4 targets",
		},
		"one already had it": {
			presentation.TargetProgress{Total: 4, Done: 3, AlreadyHad: 1}, true, false,
			"Rolled out to 3 targets",
		},
		"one failed": {
			presentation.TargetProgress{Total: 4, Done: 2, AlreadyHad: 1, Others: counts("failed", 1)}, true, false,
			"Rolled out to 2 of 3 targets, 1 failed",
		},
		"every target failed": {
			presentation.TargetProgress{Total: 2, Others: counts("failed", 2)}, true, false,
			"Rolled out to no targets, 2 failed",
		},
		"rollback running": {
			presentation.TargetProgress{Total: 3, Done: 1, Others: counts("running", 2), Unsettled: 2}, false, true,
			"Rolling back: 1 of 3 targets done, 2 running",
		},
		"settled with a target still running": {
			presentation.TargetProgress{Total: 2, Others: counts("running", 1, "cancelled", 1), Unsettled: 1}, true, false,
			"Rolling out: 0 of 2 targets done, 1 running, 1 cancelled",
		},
		"both targets ran": {
			presentation.TargetProgress{Total: 2, Done: 2}, true, false,
			"Rolled out to both targets",
		},
		"a deployment left out already had it": {
			presentation.TargetProgress{Total: 3, Done: 2, AlreadyHad: 1}, true, false,
			"Rolled out to 2 targets",
		},
		"rollback finished": {
			presentation.TargetProgress{Total: 3, Done: 3}, true, true,
			"Rolled back on all 3 targets",
		},
		"rollback with a failure": {
			presentation.TargetProgress{Total: 3, Done: 2, Others: counts("failed", 1)}, true, true,
			"Rolled back on 2 of 3 targets, 1 failed",
		},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, targetRolloutStatus(tc.progress, tc.settled, tc.rollback))
		})
	}
}

// rollingTargets is a rolling rollout of the primary deployment's targets
// testapp-001 onward: the first is running and the rest wait their turn.
func rollingTargets(n int) []presentation.Operation {
	ops := make([]presentation.Operation, n)
	for i := range ops {
		st := so.Pending
		if i == 0 {
			st = so.Running
		}
		ops[i] = presentation.Operation{Deployment: "primary", Target: fmt.Sprintf("testapp-%03d", i+1), State: st}
	}
	return ops
}

// tablesDetail is one target's comment data, running the given tables, each a
// change of 1,000 rows that a queued table has yet to report.
func tablesDetail(database string, tables ...TableProgressData) *ApplyStatusCommentData {
	for i := range tables {
		tables[i].DDL = "ALTER TABLE `" + tables[i].TableName + "` ADD COLUMN `note` text"
		if tables[i].Status != state.Task.Pending {
			tables[i].RowsTotal = 1000
		}
	}
	return &ApplyStatusCommentData{
		Database: database, State: state.Apply.Running, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit,
		Tables: tables,
	}
}

// A rolling rollout four targets wide, with the first target part-way through
// its three tables, lists its tables by where the rollout is rather than in
// schema order: the table a target is copying first, then the one finished on
// that target and queued on the other three, then the one no target has
// started. The table finished on one target keeps its bar at that target's
// share of all four rather than reading as queued or complete, and the copying
// table's bar is its share of all four targets, not the one target that has
// reported rows.
func TestRenderMultiDeploymentApplyComment_RolledUpTablesListWhereTheRolloutIs(t *testing.T) {
	queuedTarget := func(database string) *ApplyStatusCommentData {
		return tablesDetail(database,
			TableProgressData{TableName: "invoices", Status: state.Task.Pending},
			TableProgressData{TableName: "orders", Status: state.Task.Pending},
			TableProgressData{TableName: "refunds", Status: state.Task.Pending},
		)
	}
	out := renderTargets(presentation.Derive(rollingTargets(4)),
		tablesDetail("testapp_001",
			TableProgressData{TableName: "invoices", Status: state.Task.Pending},
			TableProgressData{TableName: "orders", Status: state.Task.Completed, RowsCopied: 1000},
			TableProgressData{TableName: "refunds", Status: state.Task.Running, RowsCopied: 970, ETASeconds: 30},
		),
		queuedTarget("testapp_002"), queuedTarget("testapp_003"), queuedTarget("testapp_004"),
	)

	refunds := strings.Index(out, "**`refunds`**")
	orders := strings.Index(out, "**`orders`**")
	invoices := strings.Index(out, "**`invoices`**")
	require.NotEqual(t, -1, refunds)
	require.NotEqual(t, -1, orders)
	require.NotEqual(t, -1, invoices)
	assert.Less(t, refunds, orders, "the copying table leads")
	assert.Less(t, orders, invoices, "the table finished on one target leads the one no target has started")

	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(25)+" 25%\n")
	assert.Contains(t, out, "**`refunds`**: "+ui.ProgressBarRowCopy(24)+" 24%\n")
	assert.Contains(t, out, "- Rows: 970 / 1,000 across 1 of 4 targets")
	assert.Contains(t, out, "- Targets: 4 (1 copying, 3 queued)\n  - ◉ `testapp-001`: 97.00% · 970 / 1,000 rows\n  - ○ `testapp-002`: queued\n  - ○ `testapp-003`: queued\n  - ○ `testapp-004`: queued\n",
		"the queued targets are listed too, in config order")
}

// Once every target has reported its rows, the copying table's bar is the rows
// copied over the rows planned across them, as before any target is queued.
func TestRenderMultiDeploymentApplyComment_RolledUpBarWeighsRowsOnceEveryTargetReports(t *testing.T) {
	out := renderTargets(presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Running),
		parallelTarget("primary", "testapp-002", so.Running),
	}),
		targetDetail("testapp_001", state.Task.Running, addNote, 900),
		targetDetail("testapp_002", state.Task.Running, addNote, 100),
	)
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(50)+" 50.00%")
}

// A rolling rollout three targets wide, where only the first target has
// reported its tables, ranks the targets still waiting their turn as queued on
// every table: the table finished on the first target leads the one it has not
// started, since the rollout is part-way through it.
func TestRenderMultiDeploymentApplyComment_UnreportedTargetsRankAsQueued(t *testing.T) {
	out := renderTargets(presentation.Derive(rollingTargets(3)),
		tablesDetail("testapp_001",
			TableProgressData{TableName: "invoices", Status: state.Task.Pending},
			TableProgressData{TableName: "orders", Status: state.Task.Completed, RowsCopied: 1000},
		),
		nil, nil,
	)

	orders := strings.Index(out, "**`orders`**")
	invoices := strings.Index(out, "**`invoices`**")
	require.NotEqual(t, -1, orders, out)
	require.NotEqual(t, -1, invoices, out)
	assert.Less(t, orders, invoices, "the table finished on one target leads the one no target has started")
}

// A parallel rollout across three targets where testapp-001 and testapp-002
// already have `customers` and alter it, while testapp-003 does not and is
// creating it. `orders` is copying on testapp-001. The two `customers` lines
// sit next to each other, with `orders` after them, so the comment reads as
// the two tables the rollout changes.
func TestRenderMultiDeploymentApplyComment_ListsATablesStatementsTogether(t *testing.T) {
	const (
		alterCustomers  = "ALTER TABLE `customers` ADD COLUMN `tier` varchar(16)"
		createCustomers = "CREATE TABLE `customers` (`id` bigint NOT NULL, PRIMARY KEY (`id`))"
	)
	detail := func(database string, tables ...TableProgressData) *ApplyStatusCommentData {
		return &ApplyStatusCommentData{
			Database: database, State: state.Apply.Running, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit,
			Tables: tables,
		}
	}
	customers := func(ddl, st string) TableProgressData {
		return TableProgressData{TableName: "customers", DDL: ddl, Status: st, RowsCopied: 1000, RowsTotal: 1000}
	}
	orders := func(st string, copied int64) TableProgressData {
		return TableProgressData{TableName: "orders", DDL: addNote, Status: st, RowsCopied: copied, RowsTotal: 1000}
	}
	out := renderTargets(presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Running),
		parallelTarget("primary", "testapp-002", so.Completed),
		parallelTarget("primary", "testapp-003", so.Running),
	}),
		detail("testapp_001", customers(alterCustomers, state.Task.Completed), orders(state.Task.Running, 400)),
		detail("testapp_002", customers(alterCustomers, state.Task.Completed), orders(state.Task.Completed, 1000)),
		detail("testapp_003", TableProgressData{TableName: "customers", DDL: createCustomers, Status: state.Task.Running}, orders(state.Task.Pending, 0)),
	)

	alter := strings.Index(out, "ADD COLUMN `tier`")
	create := strings.Index(out, "CREATE TABLE `customers`")
	ordersLine := strings.Index(out, "**`orders`**")
	require.NotEqual(t, -1, alter, out)
	require.NotEqual(t, -1, create, out)
	require.NotEqual(t, -1, ordersLine, out)
	assert.Less(t, alter, ordersLine, "the ALTER of customers lists with its CREATE, ahead of orders: %s", out)
	assert.Less(t, create, ordersLine, "the CREATE of customers leads orders: %s", out)
}

// A table in its revert window on one target and queued on the other has
// completed where it ran, so its bar counts that target in full and its list
// marks it done. Once every target is in its revert window, the line keeps the
// revert window's wording.
func TestRenderMultiDeploymentApplyComment_RevertWindowTargetCountsAsComplete(t *testing.T) {
	partial := renderTargets(presentation.Derive(rollingTargets(2)),
		tablesDetail("testapp_001", TableProgressData{TableName: "orders", Status: state.Task.RevertWindow, RowsCopied: 1000}),
		tablesDetail("testapp_002", TableProgressData{TableName: "orders", Status: state.Task.Pending}),
	)
	assert.Contains(t, partial, "**`orders`**: "+ui.ProgressBarRowCopy(50)+" 50%\n")
	assert.Contains(t, partial, "  - ● `testapp-001`: revert window open\n  - ○ `testapp-002`: queued\n")

	everywhere := renderTargets(presentation.Derive(rollingTargets(2)),
		tablesDetail("testapp_001", TableProgressData{TableName: "orders", Status: state.Task.RevertWindow, RowsCopied: 1000}),
		tablesDetail("testapp_002", TableProgressData{TableName: "orders", Status: state.Task.RevertWindow, RowsCopied: 1000}),
	)
	assert.Contains(t, everywhere, "**`orders`**: "+shardedTableStatusPhrase(state.Task.RevertWindow))
	assert.NotContains(t, everywhere, "Complete on")
}

// A rolling rollout of `refunds` across four targets where testapp-001 has
// finished it, and the other targets have not reported progress or report it
// queued. A target with no progress reported has not started the table, so the
// bar counts it as nothing done rather than reading complete on every target
// that reported.
func TestRenderMultiDeploymentApplyComment_RolledUpTableCountsUnreportedTargetsAsQueued(t *testing.T) {
	refunds := func(st string, copied int64) TableProgressData {
		return TableProgressData{TableName: "refunds", Status: st, RowsCopied: copied}
	}
	ops := rollingTargets(4)
	ops[0].State, ops[1].State = so.Completed, so.Running
	t.Run("one target queued", func(t *testing.T) {
		out := renderTargets(presentation.Derive(ops),
			tablesDetail("testapp_001", refunds(state.Task.Completed, 1000)),
			tablesDetail("testapp_002", refunds(state.Task.Pending, 0)),
		)
		assert.Contains(t, out, "**`refunds`**: "+ui.ProgressBarRowCopy(25)+" 25%\n")
		assert.Contains(t, out, "- Targets: 4 (3 queued, 1 complete)\n")
	})
	t.Run("only the finished target reported", func(t *testing.T) {
		out := renderTargets(presentation.Derive(ops), tablesDetail("testapp_001", refunds(state.Task.Completed, 1000)))
		assert.Contains(t, out, "**`refunds`**: "+ui.ProgressBarRowCopy(25)+" 25%\n")
		assert.NotContains(t, out, "Complete (1 targets)")
	})
}

// While a table is copying, the list under its rows names each target the way
// the sharded comment lists a table's shards: the copying target with its
// progress, and a target that has not reported yet as queued. Past the inline
// limit the list names only the failed targets, the slowest copying targets
// and the targets working past the copy, and its heading counts the rest, so a
// wide rollout stays a few lines per table.
func TestRenderMultiDeploymentApplyComment_RolledUpTargetListNamesEveryTarget(t *testing.T) {
	refunds := func(st string, copied int64) TableProgressData {
		return TableProgressData{TableName: "refunds", Status: st, RowsCopied: copied, PercentComplete: int(copied / 10)}
	}
	t.Run("inline", func(t *testing.T) {
		out := renderTargets(presentation.Derive(rollingTargets(3)),
			tablesDetail("testapp_001", refunds(state.Task.Running, 620)),
			nil, nil,
		)
		assert.Contains(t, out, "- Targets: 3 (1 copying, 2 queued)\n  - ◉ `testapp-001`: 62.00% · 620 / 1,000 rows\n  - ○ `testapp-002`: queued\n  - ○ `testapp-003`: queued\n")
	})
	t.Run("wide", func(t *testing.T) {
		n := shardNamesInlineLimit + 2
		details := make([]*ApplyStatusCommentData, n)
		details[0] = tablesDetail("testapp_001", refunds(state.Task.Completed, 1000))
		details[1] = tablesDetail("testapp_002", refunds(state.Task.Running, 310))
		details[2] = tablesDetail("testapp_003", refunds(state.Task.Pending, 0))
		ops := rollingTargets(n)
		ops[0].State, ops[1].State = so.Completed, so.Running
		out := renderTargets(presentation.Derive(ops), details...)
		assert.Contains(t, out, fmt.Sprintf("- Targets: %d (1 copying, %d queued, 1 complete)\n  - ◉ `testapp-002`: 31.00%% · 310 / 1,000 rows\n\n", n, n-2))
		assert.NotContains(t, out, "`testapp-003`", "past the inline limit a queued target is only counted")
	})
}

// steppedTarget is a target's row for one table of a rollout run table by
// table, the step being the table's place in the rollout.
func steppedTarget(target, st string, step int) presentation.Operation {
	op := parallelTarget("primary", target, st)
	op.Work = true
	op.RolloutStep = step
	return op
}

// A rollout runs `orders` then `refunds` table by table on testapp-001 and
// testapp-002. Both finished `orders`; testapp-001 is copying `refunds` and
// testapp-002 waits for it. The headline counts tables done across the
// targets, since a count of target states would read testapp-002, done with
// one table and waiting on the next, as queued.
func TestRenderMultiDeploymentApplyComment_TableByTableRolloutCountsTables(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		steppedTarget("testapp-001", so.Completed, 1),
		steppedTarget("testapp-002", so.Completed, 1),
		steppedTarget("testapp-001", so.Running, 2),
		steppedTarget("testapp-002", so.Pending, 2),
	})
	out := renderTargets(model,
		targetDetail("testapp_001", state.Task.Running, addNote, 400),
		targetDetail("testapp_002", state.Task.Pending, addNote, 0),
	)

	assert.Contains(t, out, "\n🔄 1 of 2 tables done on 2 targets\n", "%s", out)
	assert.NotContains(t, out, "0 of 2 targets done")
}

// An operator stopped a rollout with testapp-001 done and testapp-002 part-way
// through `orders`. The table's line says how far the copy got across both
// targets, with the rows they copied, and lists its targets, the stopped one
// saying where it stopped, since that is where it resumes: the lines the CLI's
// progress view prints for the same rollout.
func TestRenderMultiDeploymentApplyComment_StoppedTableListsWhereEachTargetStopped(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Completed),
		parallelTarget("primary", "testapp-002", so.Stopped),
	})
	orders := func(database, status string, copied int64) *ApplyStatusCommentData {
		d := tablesDetail(database, TableProgressData{TableName: "orders", Status: status, RowsCopied: copied, PercentComplete: int(copied * 100 / 1000)})
		d.State = state.Apply.Stopped
		return d
	}
	out := renderTargets(model,
		orders("testapp_001", state.Task.Completed, 1000),
		orders("testapp_002", state.Task.Stopped, 400),
	)

	assert.Contains(t, out, "**`orders`**: 🟧🟧🟧🟧🟧🟧🟧🟧🟧🟧🟧🟧🟧🟧⬜⬜⬜⬜⬜⬜ ⏹️ Stopped at 70.00%\n", "%s", out)
	assert.Contains(t, out, "- Rows: 1,400 / 2,000\n- Targets: 2 (1 stopped, 1 complete)\n  - ✓ `testapp-001`: 1,000 rows\n  - ○ `testapp-002`: stopped at 40.00% · 400 / 1,000 rows\n", "%s", out)
}

// A rollout of `orders` then `refunds` table by table is stopped while both
// targets are copying `orders`. `refunds` has not begun on either target, and
// nothing begins it until the apply is started again, so its line reads as
// stopped and not started rather than queued, the way the CLI's progress view
// prints it, while `orders` still lists where each target stopped.
func TestRenderMultiDeploymentApplyComment_StoppedRolloutTableNotBegunReadsStopped(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		steppedTarget("testapp-001", so.Stopped, 1),
		steppedTarget("testapp-002", so.Stopped, 1),
		steppedTarget("testapp-001", so.Pending, 2),
		steppedTarget("testapp-002", so.Pending, 2),
	})
	require.Equal(t, state.Apply.Stopped, model.State)
	detail := func(database string, copied int64) *ApplyStatusCommentData {
		d := tablesDetail(database,
			TableProgressData{TableName: "orders", Status: state.Task.Stopped, RowsCopied: copied, RowsTotal: 1000, PercentComplete: int(copied * 100 / 1000)},
			TableProgressData{TableName: "refunds", Status: state.Task.Pending},
		)
		d.State = state.Apply.Stopped
		return d
	}
	out := renderTargets(model, detail("testapp_001", 300), detail("testapp_002", 400))

	assert.Contains(t, out, "**`refunds`**: ⏹️ Stopped (not started)\n\n```sql\nALTER TABLE `refunds`\n    ADD COLUMN `note` text;\n```\n\n", "%s", out)
	assert.Contains(t, out, "- Targets: 2 (2 stopped)\n  - ○ `testapp-001`: stopped at 30.00% · 300 / 1,000 rows\n", "%s", out)
	assert.NotContains(t, out, "Queued", "%s", out)
	assert.NotContains(t, out, "queued", "%s", out)
}

// The same stopped rollout, but testapp-002's refunds was cancelled before it
// began while testapp-001's was left to resume. The two targets ended in
// different states, so the table keeps its target list rather than reading as
// stopped everywhere.
func TestRenderMultiDeploymentApplyComment_StoppedRolloutTableWithACancelledTargetKeepsItsList(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		steppedTarget("testapp-001", so.Stopped, 1),
		steppedTarget("testapp-002", so.Stopped, 1),
		steppedTarget("testapp-001", so.Pending, 2),
		steppedTarget("testapp-002", so.Cancelled, 2),
	})
	require.Equal(t, state.Apply.Stopped, model.State)
	detail := func(database, refunds string) *ApplyStatusCommentData {
		d := tablesDetail(database,
			TableProgressData{TableName: "orders", Status: state.Task.Stopped, RowsCopied: 300, RowsTotal: 1000, PercentComplete: 30},
			TableProgressData{TableName: "refunds", Status: refunds},
		)
		d.State = state.Apply.Stopped
		return d
	}
	out := renderTargets(model, detail("testapp_001", state.Task.Pending), detail("testapp_002", state.Task.Cancelled))

	assert.Contains(t, out, "**`refunds`**: ⏹️ Stopped (not started)\n", "%s", out)
	assert.Contains(t, out, "- Targets: 2 (1 stopped, 1 cancelled)\n  - ○ `testapp-001`: stopped\n  - ○ `testapp-002`: cancelled\n", "%s", out)
}

// orders rolls out to four targets. testapp-002 fails, and the operator stops
// the apply while testapp-003 and testapp-004 are 40% through their copies.
// The failure makes the table read as failed, and its targets are still listed
// so the two stopped ones say where each will resume.
func TestRenderMultiDeploymentApplyComment_FailedTableListsWhereItsStoppedTargetsStopped(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Completed),
		parallelTarget("primary", "testapp-002", so.Failed),
		parallelTarget("primary", "testapp-003", so.Stopped),
		parallelTarget("primary", "testapp-004", so.Stopped),
	})
	orders := func(database, status string, copied int64) *ApplyStatusCommentData {
		d := tablesDetail(database, TableProgressData{TableName: "orders", Status: status, RowsCopied: copied, PercentComplete: int(copied * 100 / 1000)})
		d.State = state.Apply.Stopped
		return d
	}
	out := renderTargets(model,
		orders("testapp_001", state.Task.Completed, 1000),
		orders("testapp_002", state.Task.Failed, 300),
		orders("testapp_003", state.Task.Stopped, 400),
		orders("testapp_004", state.Task.Stopped, 400),
	)

	assert.Contains(t, out, "**`orders`**: ❌ Failed\n", "%s", out)
	assert.Contains(t, out, "- Targets: 4 (1 failed, 2 stopped, 1 complete)\n", "%s", out)
	assert.Contains(t, out, "  - ○ `testapp-003`: stopped at 40.00% · 400 / 1,000 rows\n  - ○ `testapp-004`: stopped at 40.00% · 400 / 1,000 rows\n", "%s", out)
}

// A rollout of `stations` then `refunds` table by table settled failed when
// testapp-002 failed `stations`, so no target starts `refunds`. The headline
// counts the tables done and then the targets by how they ended, and each
// table counts its targets on its own line rather than listing them: the
// lines the CLI's progress view prints for the same rollout.
func TestRenderMultiDeploymentApplyComment_SettledTableByTableRolloutReadsLikeTheCLI(t *testing.T) {
	model := presentation.Derive([]presentation.Operation{
		steppedTarget("testapp-001", so.Completed, 1),
		steppedTarget("testapp-002", so.Failed, 1),
		steppedTarget("testapp-003", so.Completed, 1),
		steppedTarget("testapp-001", so.Pending, 2),
		steppedTarget("testapp-002", so.Pending, 2),
		steppedTarget("testapp-003", so.Pending, 2),
	})
	require.Equal(t, state.Apply.Failed, model.State)
	detail := func(database, stationsStatus string) *ApplyStatusCommentData {
		d := tablesDetail(database,
			TableProgressData{TableName: "stations", Status: stationsStatus, RowsCopied: 1000},
			TableProgressData{TableName: "refunds", Status: state.Task.Pending},
		)
		d.State = state.Apply.Failed
		return d
	}
	out := renderTargets(model,
		detail("testapp_001", state.Task.Completed),
		detail("testapp_002", state.Task.Failed),
		detail("testapp_003", state.Task.Completed),
	)

	assert.Contains(t, out, "\n❌ 0 of 2 tables done on 3 targets · 1 target failed, 2 halted\n", "%s", out)
	assert.Contains(t, out, "**`stations`**: ❌ Failed · 2 complete, 1 failed\n", "%s", out)
	assert.Contains(t, out, "**`refunds`**: ⊘ Not started\n", "%s", out)
	assert.NotContains(t, out, "- Targets:", "a table no target is copying lists no targets:\n%s", out)
}

// A rollout of `orders` then `refunds` table by table settled failed when
// testapp-002 failed `orders`, so no target starts `refunds`. A table still
// pending on a target of a settled rollout never starts there, so its line
// says not started rather than queued, both where no target ran it and where
// some targets finished it first.
func TestRenderMultiDeploymentApplyComment_SettledRolloutTableReadsNotStarted(t *testing.T) {
	detail := func(database, ordersStatus, refundsStatus string) *ApplyStatusCommentData {
		d := tablesDetail(database,
			TableProgressData{TableName: "orders", Status: ordersStatus, RowsCopied: 1000},
			TableProgressData{TableName: "refunds", Status: refundsStatus},
		)
		d.State = state.Apply.Failed
		return d
	}
	t.Run("no target ran it", func(t *testing.T) {
		model := presentation.Derive([]presentation.Operation{
			steppedTarget("testapp-001", so.Completed, 1),
			steppedTarget("testapp-002", so.Failed, 1),
			steppedTarget("testapp-001", so.Pending, 2),
			steppedTarget("testapp-002", so.Pending, 2),
		})
		require.Equal(t, state.Apply.Failed, model.State)
		out := renderTargets(model,
			detail("testapp_001", state.Task.Completed, state.Task.Pending),
			detail("testapp_002", state.Task.Failed, state.Task.Pending),
		)
		assert.Contains(t, out, "**`refunds`**: ⊘ Not started\n")
		assert.Contains(t, out, "**`orders`**: ❌ Failed · 1 complete, 1 failed\n")
		assert.NotContains(t, out, "queued")
	})
	t.Run("some targets finished it", func(t *testing.T) {
		model := presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Failed),
		})
		require.Equal(t, state.Apply.Failed, model.State)
		out := renderTargets(model,
			detail("testapp_001", state.Task.Completed, state.Task.Completed),
			detail("testapp_002", state.Task.Failed, state.Task.Pending),
		)
		assert.Contains(t, out, "**`refunds`**: ✅ Complete on 1 of 2 targets · 1 not started\n")
		assert.NotContains(t, out, "queued")
	})
	t.Run("a target's last snapshot still reads copying", func(t *testing.T) {
		// The apply was cancelled with testapp-002 part-way through `orders`;
		// its last snapshot still reads copying, so the table lists its targets,
		// and the count and the line for testapp-003 both say not started.
		model := presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Cancelled),
			parallelTarget("primary", "testapp-003", so.Cancelled),
		})
		require.Equal(t, state.Apply.Cancelled, model.State)
		orders := func(database, status string, copied int64) *ApplyStatusCommentData {
			d := tablesDetail(database, TableProgressData{TableName: "orders", Status: status, RowsCopied: copied, RowsTotal: 1000})
			d.State = state.Apply.Cancelled
			return d
		}
		out := renderTargets(model,
			orders("testapp_001", state.Task.Completed, 1000),
			orders("testapp_002", state.Task.Running, 400),
			orders("testapp_003", state.Task.Pending, 0),
		)
		assert.Contains(t, out, "- Targets: 3 (1 copying, 1 not started, 1 complete)\n")
		assert.Contains(t, out, "`testapp-003`: not started\n")
		assert.NotContains(t, out, "queued")
	})
	t.Run("a running rollout keeps queued", func(t *testing.T) {
		model := presentation.Derive([]presentation.Operation{
			steppedTarget("testapp-001", so.Completed, 1),
			steppedTarget("testapp-002", so.Running, 1),
			steppedTarget("testapp-001", so.Pending, 2),
			steppedTarget("testapp-002", so.Pending, 2),
		})
		require.Equal(t, state.Apply.Running, model.State)
		running := func(database, ordersStatus string) *ApplyStatusCommentData {
			d := tablesDetail(database,
				TableProgressData{TableName: "orders", Status: ordersStatus, RowsCopied: 1000},
				TableProgressData{TableName: "refunds", Status: state.Task.Pending},
			)
			d.State = state.Apply.Running
			return d
		}
		out := renderTargets(model,
			running("testapp_001", state.Task.Completed),
			running("testapp_002", state.Task.Running),
		)
		assert.Contains(t, out, "**`refunds`**: ⏳ Queued")
		assert.NotContains(t, out, "not started")
		assert.NotContains(t, out, "Not started")
	})
}

// A rollout of `trips` was cancelled with some targets part-way through the
// table. The line counts the targets the cancel stopped and the ones that
// never began the table, and says the table was not started only when no
// target began it.
func TestRenderMultiDeploymentApplyComment_CancelledRolloutCountsTheTargetsItStopped(t *testing.T) {
	trips := func(database string, table TableProgressData) *ApplyStatusCommentData {
		table.TableName = "trips"
		d := tablesDetail(database, table)
		d.State = state.Apply.Cancelled
		return d
	}
	cancelledTargets := func(n int) presentation.Apply {
		ops := make([]presentation.Operation, n)
		for i := range ops {
			ops[i] = parallelTarget("primary", fmt.Sprintf("testapp-%03d", i+1), so.Cancelled)
		}
		model := presentation.Derive(ops)
		require.Equal(t, state.Apply.Cancelled, model.State)
		return model
	}
	midCopy := TableProgressData{Status: state.Task.Cancelled, Started: true, RowsCopied: 400, RowsTotal: 1000}
	queued := TableProgressData{Status: state.Task.Pending}

	t.Run("targets stopped mid-copy", func(t *testing.T) {
		out := renderTargets(cancelledTargets(4),
			trips("testapp_001", midCopy),
			trips("testapp_002", midCopy),
			trips("testapp_003", queued),
			trips("testapp_004", queued),
		)
		assert.Contains(t, out, "**`trips`**: 🚫 Cancelled on 2 of 4 targets · 2 not started\n", "%s", out)
		assert.NotContains(t, out, "(not started)", "%s", out)
	})
	t.Run("a target that began without reporting rows", func(t *testing.T) {
		out := renderTargets(cancelledTargets(2),
			trips("testapp_001", TableProgressData{Status: state.Task.Cancelled, Started: true}),
			trips("testapp_002", TableProgressData{Status: state.Task.Cancelled}),
		)
		assert.Contains(t, out, "**`trips`**: 🚫 Cancelled on 1 of 2 targets · 1 not started\n", "%s", out)
	})
	t.Run("some targets completed first", func(t *testing.T) {
		out := renderTargets(cancelledTargets(3),
			trips("testapp_001", TableProgressData{Status: state.Task.Completed, Started: true, RowsCopied: 1000, RowsTotal: 1000}),
			trips("testapp_002", midCopy),
			trips("testapp_003", queued),
		)
		assert.Contains(t, out, "**`trips`**: 🚫 Cancelled on 1 of 3 targets · 1 complete, 1 not started\n", "%s", out)
	})
	t.Run("no target began it", func(t *testing.T) {
		out := renderTargets(cancelledTargets(2),
			trips("testapp_001", TableProgressData{Status: state.Task.Cancelled}),
			trips("testapp_002", queued),
		)
		assert.Contains(t, out, "**`trips`**: 🚫 Cancelled (not started)\n", "%s", out)
	})
	// A failure cancels only the tasks queued behind it on its own target, so
	// while the rollout runs on, a target that was not cancelled is still
	// queued to run the table.
	t.Run("a target still to run stays queued until the rollout settles", func(t *testing.T) {
		model := presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Failed),
			parallelTarget("primary", "testapp-003", so.Running),
		})
		require.False(t, model.RolloutSettled(model.Groups()[0]), "testapp-003 is still running")
		out := renderTargets(model,
			trips("testapp_001", TableProgressData{Status: state.Task.Completed, Started: true, RowsCopied: 1000, RowsTotal: 1000}),
			trips("testapp_002", TableProgressData{Status: state.Task.Cancelled}),
			trips("testapp_003", queued),
		)
		assert.Contains(t, out, "**`trips`**: 🚫 Cancelled · 1 complete, 1 queued, 1 not started\n", "%s", out)
	})
}

// A settled rollout of `orders` and `docks` across two targets, where only
// testapp-001 changes `docks`: each completed table line counts the targets
// that ran it, singular for the table one target ran and plural for the table
// both ran.
func TestRenderMultiDeploymentApplyComment_CompletedTableCountsItsTargets(t *testing.T) {
	ops := []presentation.Operation{
		parallelTarget("primary", "testapp-001", so.Completed),
		parallelTarget("primary", "testapp-002", so.Completed),
	}
	out := renderTargets(presentation.Derive(ops),
		tablesDetail("testapp_001",
			TableProgressData{TableName: "orders", Status: state.Task.Completed, RowsCopied: 1000},
			TableProgressData{TableName: "docks", Status: state.Task.Completed, RowsCopied: 1000},
		),
		tablesDetail("testapp_002", TableProgressData{TableName: "orders", Status: state.Task.Completed, RowsCopied: 1000}),
	)
	assert.Contains(t, out, "**`docks`**: ✅ Complete (1 target)\n", out)
	assert.Contains(t, out, "**`orders`**: ✅ Complete (2 targets)\n", out)
	assert.NotContains(t, out, "(1 targets)", out)
}

// A rollout of `orders` four targets wide where testapp-001 is checksumming,
// testapp-002 has parked at its cutover, and the last two are queued. No one
// target's phase speaks for the table, so the line keeps its bar at the
// table's share across all four, and the list under it keeps the targets in
// rollout order, the checksumming target marked as working with how far its
// verify has got.
func TestRenderMultiDeploymentApplyComment_MixedPhasesKeepTheBar(t *testing.T) {
	ops := rollingTargets(4)
	ops[1].State = so.WaitingForCutover
	checksumming := TableProgressData{TableName: "orders", Status: state.Task.Checksumming, RowsCopied: 1000, ChecksumRowsChecked: 450, ChecksumRowsTotal: 1000}
	out := renderTargets(presentation.Derive(ops),
		tablesDetail("testapp_001", checksumming),
		tablesDetail("testapp_002", TableProgressData{TableName: "orders", Status: state.Task.WaitingForCutover, RowsCopied: 1000}),
		tablesDetail("testapp_003", TableProgressData{TableName: "orders", Status: state.Task.Pending}),
		tablesDetail("testapp_004", TableProgressData{TableName: "orders", Status: state.Task.Pending}),
	)
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(50)+" 50%\n", "%s", out)
	assert.Contains(t, out, "- Targets: 4 (1 waiting for cutover, 1 checksumming, 2 queued)\n"+
		"  - ◉ `testapp-001`: checksumming 45.00% · 450 / 1,000 rows verified\n"+
		"  - ● `testapp-002`: waiting for cutover\n"+
		"  - ○ `testapp-003`: queued\n"+
		"  - ○ `testapp-004`: queued\n", "%s", out)
	assert.NotContains(t, out, shardedTableStatusPhrase(state.Task.Checksumming))
}

// A rollout of `orders` two targets wide where testapp-001 is still reverting
// and testapp-002 has reverted. A revert undoes the change, so the rows its
// copy once moved are not progress: the revert speaks for the table rather
// than a bar at nearly complete.
func TestRenderMultiDeploymentApplyComment_RevertSpeaksForTheTable(t *testing.T) {
	ops := rollingTargets(2)
	out := renderTargets(presentation.Derive(ops),
		tablesDetail("testapp_001", TableProgressData{TableName: "orders", Status: state.Task.Reverting, RowsCopied: 1000, RowsTotal: 1000}),
		tablesDetail("testapp_002", TableProgressData{TableName: "orders", Status: state.Task.Reverted, RowsCopied: 1000, RowsTotal: 1000}),
	)
	assert.Contains(t, out, shardedTableStatusPhrase(state.Task.Reverting), "%s", out)
	assert.NotContains(t, out, "99%", "%s", out)
}

// Two targets parked at their cutover and two queued is half the table, not
// a table waiting for cutover: the line keeps its bar, and the targets still
// to copy stay visible in the list.
func TestRenderMultiDeploymentApplyComment_ParkedAndQueuedKeepTheBar(t *testing.T) {
	ops := rollingTargets(4)
	ops[0].State, ops[1].State = so.WaitingForCutover, so.WaitingForCutover
	parked := func(database string) *ApplyStatusCommentData {
		return tablesDetail(database, TableProgressData{TableName: "orders", Status: state.Task.WaitingForCutover, RowsCopied: 1000})
	}
	queued := func(database string) *ApplyStatusCommentData {
		return tablesDetail(database, TableProgressData{TableName: "orders", Status: state.Task.Pending})
	}
	out := renderTargets(presentation.Derive(ops), parked("testapp_001"), parked("testapp_002"), queued("testapp_003"), queued("testapp_004"))
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(50)+" 50%\n", "%s", out)
	assert.NotContains(t, out, shardedTableStatusPhrase(state.Task.WaitingForCutover))
}

// Every target parked at its cutover is in the one phase, so that phase speaks
// for the table rather than a bar that could only stop short of complete, and
// the list under it names each target.
func TestRenderMultiDeploymentApplyComment_EveryTargetParkedReadsItsPhase(t *testing.T) {
	ops := rollingTargets(2)
	ops[0].State, ops[1].State = so.WaitingForCutover, so.WaitingForCutover
	parked := func(database string) *ApplyStatusCommentData {
		return tablesDetail(database, TableProgressData{TableName: "orders", Status: state.Task.WaitingForCutover, RowsCopied: 1000})
	}
	out := renderTargets(presentation.Derive(ops), parked("testapp_001"), parked("testapp_002"))
	assert.Contains(t, out, "**`orders`**: 🟡 Waiting for cutover\n", "%s", out)
	assert.Contains(t, out, "- Targets: 2 (2 waiting for cutover)\n"+
		"  - ● `testapp-001`: waiting for cutover\n"+
		"  - ● `testapp-002`: waiting for cutover\n", "%s", out)
}

// Every target waiting for its deploy request reads with the glyph the
// single-deployment comment and the CLI progress table give that state, so the
// rolled-up line does not borrow the cutover glyph for a different meaning.
func TestRenderMultiDeploymentApplyComment_WaitingForDeployReadsOneGlyph(t *testing.T) {
	ops := rollingTargets(2)
	ops[0].State, ops[1].State = so.WaitingForDeploy, so.WaitingForDeploy
	staged := func(database string) *ApplyStatusCommentData {
		return tablesDetail(database, TableProgressData{TableName: "orders", Status: state.Task.WaitingForDeploy})
	}
	out := renderTargets(presentation.Derive(ops), staged("testapp_001"), staged("testapp_002"))
	assert.Contains(t, out, "**`orders`**: "+ui.WaitingForDeploy+"\n", "%s", out)
	assert.Contains(t, out, "- Targets: 2 (2 waiting for deploy)\n", "%s", out)
	assert.NotContains(t, out, "🟡 Waiting for deploy", "%s", out)
}

// A target that has reported no table progress counts toward a rolled-up
// table at where its operation stands, the way the CLI counts it: one that
// failed before reporting is listed as failed and counts as no progress in
// the bar, and one that stopped before reporting halts the table rather than
// leaving it complete. A target working without its rows reported is left out
// of the rows line, which says so.
func TestRenderMultiDeploymentApplyComment_UnreportedTargetCountsAtItsOperationState(t *testing.T) {
	t.Run("failed before reporting", func(t *testing.T) {
		out := renderTargets(presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Running),
			parallelTarget("primary", "testapp-003", so.Failed),
			parallelTarget("primary", "testapp-004", so.Pending),
		}), targetDetail("testapp_001", state.Task.Completed, addNote, 1000), targetDetail("testapp_002", state.Task.Running, addNote, 400), nil, nil)
		assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(35)+" 35%\n", "a completed target and 40%% of another across four targets:\n%s", out)
		assert.Contains(t, out, "- Rows: 1,400 / 2,000 across 2 of 4 targets")
		assert.Contains(t, out, "  - ✗ `testapp-003`: failed\n  - ○ `testapp-004`: queued\n")
	})
	t.Run("stopped before reporting", func(t *testing.T) {
		out := renderTargets(presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Completed),
			parallelTarget("primary", "testapp-002", so.Stopped),
		}), targetDetail("testapp_001", state.Task.Completed, addNote, 1000), nil)
		assert.Contains(t, out, "**`orders`**: ⏹️ Stopped\n", "%s", out)
		assert.Contains(t, out, "  - ✓ `testapp-001`: 1,000 rows\n  - ○ `testapp-002`: stopped\n")
	})
	t.Run("working without its rows reported", func(t *testing.T) {
		unsized := &ApplyStatusCommentData{
			Database: "testapp_002", State: state.Apply.Running, ApplyID: "apply-123", Environment: "production", Engine: storage.EngineSpirit,
			Tables: []TableProgressData{{TableName: "orders", DDL: addNote, Status: state.Task.Running}},
		}
		out := renderTargets(presentation.Derive([]presentation.Operation{
			parallelTarget("primary", "testapp-001", so.Running),
			parallelTarget("primary", "testapp-002", so.Running),
		}), targetDetail("testapp_001", state.Task.Running, addNote, 500), unsized)
		assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(25)+" 25%\n", "%s", out)
		assert.Contains(t, out, "- Rows: 500 / 1,000 across 1 of 2 targets")
	})
}
