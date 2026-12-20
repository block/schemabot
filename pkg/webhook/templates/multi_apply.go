package templates

import (
	"fmt"
	"html"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// MultiDeploymentApplyData is the input to the multi-deployment apply comment.
// It bundles the surface-agnostic rollup (pkg/presentation) with each
// deployment's existing single-deployment comment data, so the per-deployment
// detail is rendered by exactly the same code path a single-deployment apply
// uses today — the multi-deployment comment only adds the aggregate header and
// the per-deployment hierarchy on top.
type MultiDeploymentApplyData struct {
	// Model is the derived rollup: aggregate state/label/counts/next-action and
	// the per-deployment presentations in resolved deployment order.
	Model presentation.Apply

	// ApplyID is the parent apply's identifier, shown once in the aggregate
	// header and used to format the next-action commands. Always set: every
	// apply is created with a server-generated identifier.
	ApplyID string

	// StoppedByFreeze names the freeze that stopped the apply, nil when an
	// operator stopped it or it is not stopped.
	StoppedByFreeze *apitypes.FreezeStopRef

	// CutoverFreeze says whether a freeze holds the cutover the footer offers,
	// for a rollout waiting for its next cutover command.
	CutoverFreeze CutoverFreeze

	// Environment is the rollout environment, shown in the header and used to
	// format the next-action commands. Always set: a non-empty environment is
	// enforced when the apply is created.
	Environment string

	// RequestedBy is the operator who requested the apply.
	RequestedBy string

	// StartedAt / CompletedAt are RFC3339 timestamps for the aggregate elapsed time.
	StartedAt   string
	CompletedAt string

	// Details is each member's single-deployment comment data (its tables,
	// error, timing, database), index-parallel to Model.Deployments. Each
	// member's <details> body is rendered from its entry via
	// RenderApplyStatusComment; a nil entry, or an index past the end, renders
	// the no-detail placeholder instead. It is positional rather than keyed by
	// deployment name because a deployment can own several operations —
	// different targets of one deployment, or the several operations of a keyed
	// apply — and a name-keyed lookup would render one member's tables under
	// every one of them.
	Details []*ApplyStatusCommentData

	// Tenant is the deployment's tenant identity, appended as --tenant to every
	// pasteable command hint so copied commands address this deployment in
	// tenant mode. Empty on single-tenant deployments, leaving hints unchanged.
	Tenant string

	// Rollback reports whether this apply reverts a previously applied schema
	// change (the apply's durable rollback option). It switches the aggregate
	// headline vocabulary from "apply" to "rollback", matching the
	// single-deployment comment.
	Rollback bool

	// UpdateCadence is the longest a change waits before it reaches this
	// comment, shown beside the "Last updated" footer. Zero renders no note.
	UpdateCadence time.Duration
}

// RenderMultiDeploymentApplyComment renders the PR comment for an apply that
// fans out across more than one deployment. The layout, per the multi-deployment
// UX: an aggregate header (state title, metadata, per-status counts, and the
// single next operator action), then a flat per-deployment summary so rollout
// health and any failure are visible without expanding, then a <details> section
// per deployment carrying today's per-table UX scoped to that deployment.
//
// The single-deployment case is intentionally not handled here: callers render
// it with RenderApplyStatusComment so the title and detail vocabulary stay shared.
func RenderMultiDeploymentApplyComment(data MultiDeploymentApplyData) string {
	renderedAt := currentTimestamp()
	return renderWithinCommentLimit(countDeploymentTablesWithDDL(data), applyCommentAppendReserve, func(budget *ddlBlockBudget) string {
		return renderMultiDeploymentApplyComment(data, renderedAt, budget)
	})
}

// countDeploymentTablesWithDDL counts the DDL blocks the per-deployment detail
// sections render between them, so one comment's DDL budget is shared across
// every deployment rather than granted to each. A rolled-up deployment renders
// each table's DDL once, however many targets run it.
func countDeploymentTablesWithDDL(data MultiDeploymentApplyData) int {
	count := 0
	for _, g := range data.Model.Groups() {
		if len(g.Members) > 1 {
			for _, line := range targetTableLines(data, g) {
				if line.table.DDL != "" {
					count++
				}
			}
			continue
		}
		if detail := memberDetail(data.Details, g.Members[0]); detail != nil {
			count += countTablesWithDDL(detail.Tables)
		}
	}
	return count
}

func renderMultiDeploymentApplyComment(data MultiDeploymentApplyData, renderedAt string, budget *ddlBlockBudget) string {
	var sb strings.Builder

	// Aggregate header: the stable in-place status title, identical to the
	// single-deployment comment so the headline vocabulary stays shared.
	writeApplyStatusHeader(&sb, ApplyStatusCommentData{State: data.Model.State, Environment: data.Environment, Rollback: data.Rollback})
	writeAggregateMetadata(&sb, data, renderedAt)
	// The options are the apply's, so they are stated once here, above the
	// changing status, rather than in each deployment's section. A rollout
	// already waiting for cutover puts the command in the footer, which says
	// it instead.
	if data.Model.NextAction.Kind != presentation.NextActionCutover {
		options := rolloutOptions(data.Details)
		writeApplyOptions(&sb, options.DeferCutover, options.SkipRevert, data.Model.State)
	}
	groups := groupsWithChanges(data.Model, data.Model.Groups())
	if g, ok := presentation.SoleTargetRollout(groups); ok {
		writeTargetRolloutBody(&sb, data, g, budget)
		writeRolloutFooter(&sb, data)
		if !state.IsTerminalApplyState(data.Model.State) {
			writeLastUpdatedFooter(&sb, renderedAt, data.UpdateCadence)
		}
		return sb.String()
	}
	writeDeploymentCounts(&sb, data, groups)
	writeAggregateFirstFailure(&sb, data.Model.FirstFailure)
	writeStoppedAtCutoverNote(&sb, data.Model.Deployments, presentation.MemberNoun(groups))

	// Flat per-deployment summary (always visible — survives any later size
	// trimming of the detail sections).
	writeDeploymentSummaryList(&sb, data.Model, groups)

	// Expandable per-deployment detail, in resolved order.
	writeDeploymentSections(&sb, data, groups, renderedAt, budget)
	writeRolloutFooter(&sb, data)
	if !state.IsTerminalApplyState(data.Model.State) {
		writeLastUpdatedFooter(&sb, renderedAt, data.UpdateCadence)
	}

	return sb.String()
}

// RenderMultiDeploymentApplySummaryComment renders the final summary PR comment
// for a terminal apply that fans out across more than one deployment. It mirrors
// RenderMultiDeploymentApplyComment's aggregate layout — terminal header,
// metadata, per-status counts, the single next operator action, and the flat
// per-deployment summary — but each <details> body is the deployment's terminal
// summary (RenderApplySummaryComment) rather than its in-progress status.
//
// The single-deployment case is intentionally not handled here: callers render
// it with RenderApplySummaryComment so the title and detail vocabulary stay shared.
func RenderMultiDeploymentApplySummaryComment(data MultiDeploymentApplyData) string {
	return renderWithinCommentLimit(countDeploymentTablesWithDDL(data), applyCommentAppendReserve, func(budget *ddlBlockBudget) string {
		return renderMultiDeploymentApplySummaryComment(data, budget)
	})
}

func renderMultiDeploymentApplySummaryComment(data MultiDeploymentApplyData, budget *ddlBlockBudget) string {
	var sb strings.Builder

	writeApplyHeader(&sb, ApplyStatusCommentData{State: data.Model.State, Environment: data.Environment, Rollback: data.Rollback})
	writeAggregateMetadata(&sb, data, currentTimestamp())
	groups := groupsWithChanges(data.Model, data.Model.Groups())
	if g, ok := presentation.SoleTargetRollout(groups); ok {
		writeTargetRolloutSummaryDetails(&sb, data, g, budget)
		writeRolloutFooter(&sb, data)
		return sb.String()
	}
	writeDeploymentCounts(&sb, data, groups)
	writeAggregateFirstFailure(&sb, data.Model.FirstFailure)
	writeStoppedAtCutoverNote(&sb, data.Model.Deployments, presentation.MemberNoun(groups))

	writeDeploymentSummaryList(&sb, data.Model, groups)

	// Expandable per-deployment terminal summary, in resolved order.
	writeDeploymentSummarySections(&sb, data, groups, budget)
	writeRolloutFooter(&sb, data)

	return sb.String()
}

// writeTargetRolloutBody writes a sole multi-target deployment's comment body:
// its status line, the first failure, and the rolled-up table lines.
func writeTargetRolloutBody(sb *strings.Builder, data MultiDeploymentApplyData, g presentation.Group, budget *ddlBlockBudget) {
	writeTargetRolloutStatus(sb, data, g)
	writeTargetRollup(sb, data, g, budget)
}

// writeTargetRolloutSummaryDetails writes a sole multi-target deployment's
// final summary body. A completed rollout folds its rolled-up table lines into
// the same "Apply details" block a single-target completed summary uses, since
// nothing in them needs the reader's attention, and the block's label carries
// the outcome in place of a status line: "Apply details (2 tables done on 4
// targets)". Any other outcome leaves the status line and the table lines open
// so the failed or unfinished targets stay in view.
func writeTargetRolloutSummaryDetails(sb *strings.Builder, data MultiDeploymentApplyData, g presentation.Group, budget *ddlBlockBudget) {
	tables := targetRolloutTables(data, g)
	if !state.IsState(data.Model.State, state.Apply.Completed) || len(tables) == 0 {
		writeTargetRolloutStatus(sb, data, g)
		writeTargetRollup(sb, data, g, budget)
		return
	}
	fmt.Fprintf(sb, "\n<details><summary>Apply details (%s)</summary>\n\n", completedTargetRolloutOutcome(data, g, tables))
	writeTargetRollup(sb, data, g, budget)
	sb.WriteString("</details>\n")
}

// completedTargetRolloutOutcome states a completed multi-target rollout in the
// words its table-step headline uses once every table is done: "2 tables done
// on 4 targets", or "rolled back" for a rollback. A rollout run table by table
// is counted by its tables, as the status comment's headline counts it, even
// when its targets reached a table with different DDL and the body gives each
// DDL its own line. A target that already had the change ran no table, so it
// is not counted.
func completedTargetRolloutOutcome(data MultiDeploymentApplyData, g presentation.Group, tables []TableProgressData) string {
	progress := targetRolloutProgress(data, g)
	if steps, ok := data.Model.TableSteps(g); ok && progress.Total > progress.AlreadyHad {
		return presentation.TableStepsHeadline(steps, progress, true, data.Rollback)
	}
	verb := "done"
	if data.Rollback {
		verb = "rolled back"
	}
	changing := progress.Total - progress.AlreadyHad
	return fmt.Sprintf("%d %s %s on %s", len(tables), pluralize(progressUnit(tables), len(tables)), verb, presentation.TargetNoun.Count(changing))
}

// targetRolloutTables is one row per rolled-up line of a target rollout, so
// its count is the number of table changes the rollout ran, not that number
// times its targets.
func targetRolloutTables(data MultiDeploymentApplyData, g presentation.Group) []TableProgressData {
	lines := targetTableLines(data, g)
	tables := make([]TableProgressData, len(lines))
	for i, line := range lines {
		tables[i] = line.table
	}
	return tables
}

// writeTargetRolloutStatus writes a sole multi-target deployment's status line
// and its first failure, the part of its body that stays visible.
func writeTargetRolloutStatus(sb *strings.Builder, data MultiDeploymentApplyData, g presentation.Group) {
	settled := state.IsState(data.Model.State, state.SettledApplyStates...)
	progress := targetRolloutProgress(data, g)
	status := targetRolloutStatus(progress, settled, data.Rollback)
	if steps, ok := data.Model.TableSteps(g); ok && progress.Total > progress.AlreadyHad {
		status = presentation.TableStepsHeadline(steps, progress, settled, data.Rollback)
	}
	status = data.Model.CountsWithLimit(status)
	fmt.Fprintf(sb, "\n%s\n", glyphTag(g.Lead.Emoji, status))
	writeAggregateFirstFailure(sb, data.Model.FirstFailure)
	writeStoppedAtCutoverNote(sb, data.Model.Deployments, targetNoun)
	sb.WriteString("\n")
}

// targetRolloutProgress is a sole multi-target deployment's target progress.
// The comment leaves out a deployment only when every target in it already
// had the change, so counting those targets keeps "all" for a rollout that
// changed every target and only then.
func targetRolloutProgress(data MultiDeploymentApplyData, g presentation.Group) presentation.TargetProgress {
	progress := data.Model.TargetProgress(g)
	if leftOut := len(data.Model.Deployments) - len(g.Members); leftOut > 0 {
		progress.Total += leftOut
		progress.AlreadyHad += leftOut
	}
	return progress
}

// targetRolloutStatus states a multi-target rollout's progress in one line:
// "Rolled out to all 4 targets" (or "both targets") once the apply has settled
// and no target can still run, and "Rolling out: 1 of 4 targets done, 1 running, 1 queued" until
// then. A stopped apply has not settled: its targets run again once it
// resumes. An apply can settle as cancelled while a target is still running,
// and that target keeps the line in the present tense. A rollback says
// "Rolled back on" and "Rolling back" instead.
//
// Every count is out of the targets that get the change, so the parts add up
// and a target already at the schema is neither named nor counted: a rollout
// where one of four targets had it reads "Rolled out to 3 targets". A settled
// rollout where every target already had the change ran nothing, and says so.
func targetRolloutStatus(p presentation.TargetProgress, settled, rollback bool) string {
	ongoing, finished := "Rolling out:", "Rolled out to"
	if rollback {
		ongoing, finished = "Rolling back:", "Rolled back on"
	}
	changing := p.Total - p.AlreadyHad
	var line string
	switch {
	case !settled || p.Unsettled > 0:
		line = fmt.Sprintf("%s %d of %s done", ongoing, p.Done, targetNoun.Count(changing))
	case changing == 0:
		return fmt.Sprintf("All %d targets already had this schema", p.Total)
	case p.Done == changing && p.AlreadyHad > 0:
		line = fmt.Sprintf("%s %s", finished, targetNoun.Count(changing))
	case p.Done == changing && changing == 2:
		line = finished + " both targets"
	case p.Done == changing:
		line = fmt.Sprintf("%s all %d targets", finished, changing)
	case p.Done == 0:
		line = finished + " no targets"
	default:
		line = fmt.Sprintf("%s %d of %s", finished, p.Done, targetNoun.Count(changing))
	}
	if len(p.Others) > 0 {
		line += ", " + countsPhrase(p.Others)
	}
	return line
}

// writeAggregateMetadata writes the apply-level metadata line. The database is
// intentionally omitted — it is per-deployment and shown in each deployment's
// section — so the aggregate carries only the apply ID and requester.
func writeAggregateMetadata(sb *strings.Builder, data MultiDeploymentApplyData, renderedAt string) {
	// ApplyID is always populated from the persisted apply, so it is rendered
	// unconditionally. Environment is already in the title.
	parts := []string{
		fmt.Sprintf("**Apply ID**: `%s`", data.ApplyID),
	}
	fmt.Fprintf(sb, "%s\n", strings.Join(parts, " | "))
	writeAppliedByOrTimestampAt(sb, data.RequestedBy, startedAtDisplay(data.StartedAt, renderedAt))
}

// writeDeploymentCounts writes the per-status histogram so an operator sees
// rollout health at a glance without expanding anything. The histogram counts
// members, so once a deployment addresses several targets it counts targets.
// Members that already had the change are left out, unless every member
// already had it: then the count is how the reader learns nothing ran. While
// the apply runs, the counts end with how many members run at once
// (presentation.Apply.CountsWithLimit).
func writeDeploymentCounts(sb *strings.Builder, data MultiDeploymentApplyData, groups []presentation.Group) {
	counts := data.Model.Counts
	if changed := countsWithChanges(counts); len(changed) > 0 {
		counts = changed
	}
	if len(counts) == 0 {
		return
	}
	unit := "Deployments"
	if hasMultiTargetGroup(groups) {
		unit = "Targets"
	}
	fmt.Fprintf(sb, "\n**%s**: %s\n", unit, data.Model.CountsWithLimit(countsPhrase(counts)))
}

// countsPhrase joins a histogram into "3 completed, 1 running".
func countsPhrase(counts []presentation.StateCount) string {
	parts := make([]string, 0, len(counts))
	for _, c := range counts {
		parts = append(parts, fmt.Sprintf("%d %s", c.Count, c.Label))
	}
	return strings.Join(parts, ", ")
}

// hasMultiTargetGroup reports whether any deployment addresses several targets.
func hasMultiTargetGroup(groups []presentation.Group) bool {
	for _, g := range groups {
		if len(g.Members) > 1 {
			return true
		}
	}
	return false
}

// writeAggregateFirstFailure lifts the first failed deployment's error to the
// aggregate header so an operator sees what failed without expanding that
// deployment's section. It renders nothing when no deployment has failed. The
// reason is the first failed operation's error — the same operation the
// persisted aggregate ErrorMessage is stamped from — and falls back to naming
// the deployment when that operation carried no error detail.
//
// The deployment name is wrapped in a <code> element rather than Markdown
// backticks: a name may contain HTML-significant characters (and backticks
// themselves), and HTML-escaped text inside a code span would render its
// entities literally.
func writeAggregateFirstFailure(sb *strings.Builder, failure *presentation.Deployment) {
	if failure == nil {
		return
	}
	name := html.EscapeString(failure.Name)
	msg := presentation.InlineError(failure.Error)
	if msg == "" {
		fmt.Fprintf(sb, "\n> "+glyph.Failed+" **First failure:** <code>%s</code>\n", name)
		return
	}
	fmt.Fprintf(sb, "\n> "+glyph.Failed+" **First failure:** <code>%s</code> — %s\n", name, errorDetailMarkdown(msg))
}

// writeStoppedAtCutoverNote explains, under the first failure, the members
// SchemaBot stopped at the cutover because that failure meant the cutover
// could never run, and that applying again resumes their saved copies. It
// writes nothing when no member was stopped at the cutover.
func writeStoppedAtCutoverNote(sb *strings.Builder, deps []presentation.Deployment, noun presentation.Noun) {
	note := presentation.StoppedAtCutoverOf(deps).Note(noun, summaryCode)
	if note == "" {
		return
	}
	fmt.Fprintf(sb, "\n> ⏹️ %s\n", note)
}

// writeRolloutFooter writes the rollout's footer at the bottom, where the
// single-deployment comment keeps its footer: every control command addresses
// the whole apply. A pending rollup action leads; otherwise the footer is the
// one the aggregate state would carry, such as stop while running. Whether
// stop follows is presentation.Apply.OffersRolloutStop, which the CLI's
// rollout footer decides with too: neither a pending action nor the aggregate
// state can take stop away from live work, a terminal apply refuses stop, and
// a failure on an apply that is still active is offered stop first, since a
// new apply is refused until this one settles.
func writeRolloutFooter(sb *strings.Builder, data MultiDeploymentApplyData) {
	writeStoppedByFreeze(sb, data.StoppedByFreeze)
	footer := rolloutFooterData(data)
	footerStart := sb.Len()
	actionPending := data.Model.NextAction.Kind != presentation.NextActionNone
	if actionPending {
		writeAggregateNextAction(sb, data)
	}
	// A pause-held rollout waits for a human to choose: release lets the held
	// deployments proceed, and stop parks the whole apply instead.
	paused := state.IsState(data.Model.State, state.Apply.Paused)
	if paused {
		writeRolloutFooterAction(sb, footerStart, "Paused after a failure — to let the held deployments proceed:",
			AppendTenantFlag(fmt.Sprintf("schemabot release %s -e %s", data.ApplyID, data.Environment), data.Tenant))
	}
	if !actionPending && !paused {
		// The single-deployment footer already writes stop under every
		// state that offers it.
		writeApplyFooter(sb, footer)
		if presentation.OffersStop(footer.State) {
			return
		}
	}
	if !data.Model.OffersRolloutStop() {
		return
	}
	if label, command, ok := rolloutStopAction(footer); ok {
		writeRolloutFooterAction(sb, footerStart, label, command)
	}
	if data.Model.RetryWaitsOnActiveApply() {
		fmt.Fprintf(sb, "\n%s\n", presentation.RetryOnceSettledNote)
	}
}

// writeRolloutFooterAction writes one command of the rollout footer. The first
// command opens the footer with its --- separator; a later one joins the
// footer that already began at footerStart rather than opening a second one.
func writeRolloutFooterAction(sb *strings.Builder, footerStart int, label, command string) {
	if sb.Len() == footerStart {
		writeFooterAction(sb, label, command)
		return
	}
	fmt.Fprintf(sb, "\n%s\n```\n%s\n```\n", label, command)
}

// rolloutStopAction is the label and command that stop the whole apply, or
// cancel it on an engine whose control command is cancel. ok is false where
// the engine can end none of the work in flight, so no command is offered.
func rolloutStopAction(footer ApplyStatusCommentData) (string, string, bool) {
	command := stopOrCancelCommand(footer)
	var label string
	switch command {
	case presentation.StopCommandStop:
		label = "To stop this schema change:"
	case presentation.StopCommandCancel:
		label = "To cancel this schema change:"
	default:
		return "", "", false
	}
	return label, AppendTenantFlag(fmt.Sprintf("schemabot %s %s -e %s", command, footer.ApplyID, footer.Environment), footer.Tenant), true
}

// rolloutFooterData is the apply-wide comment data the rollout footer renders
// its commands from. It is not a member section, so its footer actions render.
func rolloutFooterData(data MultiDeploymentApplyData) ApplyStatusCommentData {
	footer := ApplyStatusCommentData{State: data.Model.State, ApplyID: data.ApplyID, Environment: data.Environment, Tenant: data.Tenant, CutoverFreeze: data.CutoverFreeze}
	// The members of one apply change one database, so they share its engine
	// and its cutover option; the first member with detail speaks for all.
	// Every member's tables feed the footer, so a table retrying on any target
	// gets the retry guidance.
	for _, detail := range data.Details {
		if detail == nil {
			continue
		}
		if footer.Engine == "" {
			footer.Engine = detail.Engine
			footer.DeferCutover = detail.DeferCutover
		}
		footer.Tables = append(footer.Tables, detail.Tables...)
	}
	return footer
}

// writeAggregateNextAction renders the single suggested operator action derived
// for the rollup, if any. An empty action (NextActionNone) writes nothing.
func writeAggregateNextAction(sb *strings.Builder, data MultiDeploymentApplyData) {
	// The CLI today addresses an apply by its identifier and has no
	// --deployment flag, so the suggested commands mirror the executable forms
	// the single-deployment footer already ships. Deployment-targeted commands
	// arrive with the per-deployment CLI surface.
	na := data.Model.NextAction
	switch na.Kind {
	case presentation.NextActionCutover:
		// Only an apply started with --defer-cutover waits for an operator at
		// each cutover; otherwise SchemaBot cuts the ready member over itself,
		// and offering the command would contradict that.
		if !rolloutOptions(data.Details).DeferCutover {
			sb.WriteString("\n---\n\n")
			fmt.Fprintf(sb, "SchemaBot will run the cutover for %s next — no action needed.\n", ui.CodeSpan(na.Name))
			return
		}
		writeCutoverFooterAction(sb, fmt.Sprintf("To run the cutover for %s:", ui.CodeSpan(na.Name)),
			"the cutover for "+ui.CodeSpan(na.Name), data.ApplyID, data.Environment, data.Tenant, data.CutoverFreeze)
	case presentation.NextActionResume:
		command := AppendTenantFlag(fmt.Sprintf("schemabot start %s -e %s", data.ApplyID, data.Environment), data.Tenant)
		note := presentation.ReadResumeWindow(rolloutResumeWindow(data.Details), presentation.ResumeWindowClock{Now: NowFunc()})
		if note.IsZero() {
			writeFooterAction(sb, pausedStartLabel, command)
			return
		}
		writeFooterAction(sb, resumeWindowMarkdown(note), command)
	case presentation.NextActionReviewFailure:
		// revert applies only to a deployment still in its post-cutover revert
		// window, not to a failure; the recovery path for a failed apply is a
		// retry, matching the single-deployment failed footer. Until the apply
		// is terminal a new apply is refused, so writeRolloutFooter offers
		// stop instead.
		if data.Model.OffersRetry() {
			writeFooterAction(sb, presentation.RetryLabel+":", AppendTenantFlag(fmt.Sprintf("schemabot apply -e %s", data.Environment), data.Tenant))
		}
	case presentation.NextActionNone:
		// No operator action is pending; nothing to render.
	}
}

// rolloutResumeWindow is the window the rollout's one start command is bound
// by: presentation.RolloutResumeWindow over the windows of its stopped
// members, read at the time the comment is drawn, as the CLI reads it.
func rolloutResumeWindow(details []*ApplyStatusCommentData) apitypes.ResumeWindow {
	windows := make([]apitypes.ResumeWindow, 0, len(details))
	for _, detail := range details {
		if detail != nil && state.IsState(detail.State, state.Apply.Stopped) {
			windows = append(windows, detail.ResumeWindow)
		}
	}
	return presentation.RolloutResumeWindow(windows, NowFunc())
}

// rolloutOptions returns the options the apply was started with. The members
// of one apply share its options, so the first member with detail speaks for
// all, as it does for the rollout footer.
func rolloutOptions(details []*ApplyStatusCommentData) ApplyStatusCommentData {
	for _, detail := range details {
		if detail != nil {
			return ApplyStatusCommentData{DeferCutover: detail.DeferCutover, SkipRevert: detail.SkipRevert}
		}
	}
	return ApplyStatusCommentData{}
}

// writeDeploymentSummaryList writes one line per deployment (status glyph,
// name, and label or rolled-up target counts) in resolved order. This is the
// at-a-glance rollout view and must survive any trimming of detail sections.
func writeDeploymentSummaryList(sb *strings.Builder, model presentation.Apply, groups []presentation.Group) {
	if len(groups) == 0 {
		return
	}
	sb.WriteString("\n")
	for _, g := range groups {
		if len(g.Members) > 1 {
			fmt.Fprintf(sb, "- %s — %s\n", glyphTag(g.Lead.Emoji, ui.CodeSpan(g.Deployment)), groupCountsLabel(model, g))
			continue
		}
		d := model.Deployments[g.Members[0]]
		fmt.Fprintf(sb, "- %s — %s\n", deploymentTag(d), html.EscapeString(d.Label))
	}
}

// groupCountsLabel is a multi-target deployment's status: its own histogram
// and how many of its targets get the change. A deployment whose every target
// already had the change says so, since nothing else ran there.
func groupCountsLabel(model presentation.Apply, g presentation.Group) string {
	changing := changingMembers(model, g)
	if changing == 0 {
		return fmt.Sprintf("%s (%s)", presentation.AlreadyAppliedLabel, targetNoun.Count(len(g.Members)))
	}
	return fmt.Sprintf("%s (%s)", countsPhrase(countsWithChanges(g.Counts)), targetNoun.Count(changing))
}

// countsWithChanges drops the count of members that already had the change:
// a PR comment shows only the targets a rollout changes.
func countsWithChanges(counts []presentation.StateCount) []presentation.StateCount {
	return slices.DeleteFunc(slices.Clone(counts), func(c presentation.StateCount) bool {
		return c.Label == presentation.AlreadyAppliedLabel
	})
}

// changingMembers counts g's members that get the change, leaving out those
// that already had it.
func changingMembers(model presentation.Apply, g presentation.Group) int {
	n := 0
	for _, i := range g.Members {
		if !model.Deployments[i].AlreadyApplied() {
			n++
		}
	}
	return n
}

// groupsWithChanges drops the deployments whose every target already had the
// change, so the comment lists only the deployments the rollout changes. When
// no deployment gets the change, the rollout ran nothing, and every deployment
// stays so the comment can say so.
func groupsWithChanges(model presentation.Apply, groups []presentation.Group) []presentation.Group {
	changed := slices.DeleteFunc(slices.Clone(groups), func(g presentation.Group) bool {
		return changingMembers(model, g) == 0
	})
	if len(changed) == 0 {
		return groups
	}
	return changed
}

// writeDeploymentSections writes the in-progress status detail per deployment,
// reusing the single-deployment status renderer for each single-target body.
func writeDeploymentSections(sb *strings.Builder, data MultiDeploymentApplyData, groups []presentation.Group, renderedAt string, budget *ddlBlockBudget) {
	writeDeploymentDetailSections(sb, data, groups, budget, func(detail ApplyStatusCommentData) string {
		return renderApplyStatusCommentBody(detail, false, renderedAt, budget)
	})
}

// writeDeploymentSummarySections writes the terminal summary detail per
// deployment, reusing the single-deployment summary renderer for each
// single-target body.
func writeDeploymentSummarySections(sb *strings.Builder, data MultiDeploymentApplyData, groups []presentation.Group, budget *ddlBlockBudget) {
	writeDeploymentDetailSections(sb, data, groups, budget, func(detail ApplyStatusCommentData) string {
		return renderApplySummaryComment(detail, budget)
	})
}

// writeDeploymentDetailSections writes a <details> block per deployment in
// resolved order, open per the model's Open flag. The body sits in a <dd>,
// the one indent GitHub keeps, so it reads as nested under its <summary>.
//
// A single-target body is rendered with renderDetail (status or summary)
// minus the headline, apply ID, attribution, and footer the rollout carries
// once. A multi-target deployment rolls its targets up (writeTargetRollup).
func writeDeploymentDetailSections(sb *strings.Builder, data MultiDeploymentApplyData, groups []presentation.Group, budget *ddlBlockBudget, renderDetail func(ApplyStatusCommentData) string) {
	for _, g := range groups {
		openAttr := ""
		if g.Open {
			openAttr = " open"
		}
		if len(g.Members) > 1 {
			fmt.Fprintf(sb, "\n<details%s>\n<summary>%s — %s</summary>\n<dl><dd>\n\n", openAttr,
				glyphTag(g.Lead.Emoji, html.EscapeString(flattenIdentifier(g.Deployment))), groupCountsLabel(data.Model, g))
			if changingMembers(data.Model, g) == 0 {
				sb.WriteString("_Every target already had this schema, so nothing ran._\n")
			} else {
				writeTargetRollup(sb, data, g, budget)
			}
			sb.WriteString("\n</dd></dl>\n</details>\n")
			continue
		}
		i := g.Members[0]
		d := data.Model.Deployments[i]
		fmt.Fprintf(sb, "\n<details%s>\n<summary>%s — %s</summary>\n<dl><dd>\n\n", openAttr, deploymentTagHTML(d), html.EscapeString(d.Label))
		if detail := memberDetail(data.Details, i); detail != nil {
			body := *detail
			body.DerivedStatus = siblingDerivedStatus(d)
			body.InRolloutSection = true
			sb.WriteString(stripLeadingHeading(renderDetail(body)))
		} else {
			sb.WriteString("_No details available yet._\n")
		}
		sb.WriteString("\n</dd></dl>\n</details>\n")
	}
}

// memberDetail returns member i's comment data, or nil when the caller supplied
// no detail for it — either a nil entry or a details slice that stops short of
// the member set, both of which mean the member has nothing to show yet.
func memberDetail(details []*ApplyStatusCommentData, i int) *ApplyStatusCommentData {
	if i >= len(details) {
		return nil
	}
	return details[i]
}

// siblingDerivedStatus returns the <details> body status for a deployment whose
// presentation is derived from its earlier siblings: queued, waiting, halted,
// or paused. The raw operation state for all four is pending, which the
// single-deployment renderer glosses as "Queued" — contradicting the
// <summary> line for a deployment that is in fact held by an earlier failure.
// Every other presentation returns "" and keeps the raw-state gloss.
func siblingDerivedStatus(d presentation.Deployment) string {
	switch d.Presentation {
	case presentation.StateQueuedNext, presentation.StateWaiting, presentation.StateHalted, presentation.StatePaused:
		// The label interpolates deployment names; escape it like the
		// <summary> line does so a name cannot inject markup into the body.
		label := html.EscapeString(ui.CapitalizeFirst(d.Label))
		if d.Emoji == "" {
			return label
		}
		return d.Emoji + " " + label
	default:
		return ""
	}
}

// stripLeadingHeading removes the headline a single-deployment renderer writes
// as its first line ("## <title>[ — <env>]") plus the blank lines that follow
// it, so a body embedded in a per-deployment <details> section does not repeat
// the aggregate comment's header. A body that does not start with a heading is
// returned unchanged.
func stripLeadingHeading(body string) string {
	if !strings.HasPrefix(body, "## ") {
		return body
	}
	_, rest, found := strings.Cut(body, "\n")
	if !found {
		return ""
	}
	return strings.TrimLeft(rest, "\n")
}

// deploymentTag renders the "<emoji> <member>" prefix for a markdown line. The
// member is named by the derivation's resolved name, so two targets of one
// deployment are labelled distinctly.
//
// A member name is assembled from server config, so it reaches this comment as
// text SchemaBot did not choose. Rendering it as a code span keeps a name
// carrying a backtick or a line break from closing the span it sits in and
// writing markdown of its own into a comment operators act on.
func deploymentTag(d presentation.Deployment) string {
	return glyphTag(d.Emoji, ui.CodeSpan(d.Name))
}

// deploymentTagHTML is deploymentTag for a <summary>, which GitHub reads as
// HTML: the name is escaped rather than fenced, and flattened first so it
// cannot carry a line break out of the tag it sits in.
func deploymentTagHTML(d presentation.Deployment) string {
	return glyphTag(d.Emoji, html.EscapeString(flattenIdentifier(d.Name)))
}

// glyphTag joins a state's glyph to an already-rendered name, omitting the
// leading space when the state has no glyph.
func glyphTag(emoji, name string) string {
	if emoji == "" {
		return name
	}
	return fmt.Sprintf("%s %s", emoji, name)
}
