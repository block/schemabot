package templates

import (
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// TableProgressData is one progress row in a PR comment: one task, which runs
// one DDL statement against one table. A plan with several statements on the
// same table produces several rows carrying that table's name, so rows are
// counted by progressUnit rather than assumed to be distinct tables.
type TableProgressData struct {
	TaskID string
	// ContinuesStep marks a row after the first of a step that runs several
	// statements as one transaction. It shares the first row's state, and
	// the step's progress and lock waits render only on that first row.
	ContinuesStep bool
	// StatementOmitted marks a table waiting for the cutover while another
	// table is still in flight, which leaves its statement out
	// (presentation.OmittedStatements). writeTableProgressSection sets it.
	StatementOmitted bool
	Namespace        string
	TableName        string
	DDL              string
	Status           string // canonical lowercase: "pending", "running", "completed", etc.
	RowsCopied       int64
	RowsTotal        int64
	PercentComplete  int
	ETASeconds       int64
	// EstimatedBytes is the table's on-disk size when it was planned, shown
	// beside the row counts. Nil when the plan had no estimate.
	EstimatedBytes *int64
	// EstimatedRows is the table's row count when it was planned, shown while
	// the table is queued and before the engine reports RowsTotal. Nil when
	// the plan had no estimate.
	EstimatedRows *int64
	// RowsTotalPlanned marks a sharded table's RowsTotal that counts the
	// plan's estimate for the shards that have not reported, so it renders
	// as approximate (apitypes.TableProgressResponse.RowsTotalPlanned).
	RowsTotalPlanned bool
	// Checksum phase progress: rows verified so far and total to verify.
	// Non-zero only while the table is checksumming (verifying copied data).
	ChecksumRowsChecked int64
	ChecksumRowsTotal   int64
	// The engine's throttler is pausing this table's active phase (row copy
	// or checksum verification). ThrottleReason names the signal for display and is
	// empty when Throttled is false.
	Throttled      bool
	ThrottleReason string
	IsInstant      bool
	// ConstraintsRemoved marks a completed step whose constraints SchemaBot
	// removed after the apply failed or was cancelled.
	ConstraintsRemoved bool
	// ChangeType is the statement's operation: create, alter, or drop. A
	// change that reports no progress reads by what it does.
	ChangeType string
	// Started reports that the engine began the table's change: its task
	// left the queue, whether or not it reported rows before it settled.
	Started bool

	// Quarantine is the copy the deployment kept of a dropped table's rows,
	// noted under the table's statement in a summary. Nil for every row whose
	// statement kept no copy.
	Quarantine *QuarantinedCopy

	// ErrorMessage is the task's last error. Rendered for states where the
	// per-table error explains what the user is seeing (e.g. a retrying or
	// failed task).
	ErrorMessage string

	// Shards is the per-shard breakdown for a sharded table. Empty for unsharded
	// engines. Rendered as a single compact summary line
	// while the table is in flight (see renderShardSummary); detailed per-shard
	// row counts/ETAs stay in the CLI, not the PR comment.
	Shards []ShardProgressData
	// PlannedShards is how many shards the plan sized the table across. Zero
	// when the plan recorded no count; the listed shards then stand for it.
	PlannedShards int
}

// TaskStatusReadyForCutover reports whether a table's task status marks it as
// ready for the operator to cut over. A task parked at the cutover barrier has
// finished its copy and verification phases — the remaining binlog catch-up
// happens under cutover itself — so the barrier state is what makes the table
// ready. Engines fold any internal readiness signal into the task status they
// report, so this is the single predicate every render path uses to decide
// readiness. Accepts raw engine statuses (Spirit "waitingOnSentinelTable",
// Vitess "ready_to_complete") as well as canonical task states.
func TaskStatusReadyForCutover(status string) bool {
	return state.NormalizeTaskStatus(status) == state.Task.WaitingForCutover
}

// tableKey identifies one table across namespaces. The separator is a byte no
// identifier can contain, so two distinct (namespace, table) pairs never share
// a key even when their names concatenate to the same string.
func tableKey(namespace, table string) string {
	return namespace + "\x00" + table
}

// progressUnit names what one row counts as in the comment's totals. Every row
// is one DDL statement, so the totals say "table" only while each row changes
// a table and is a distinct (namespace, table) — the shape of any plan that
// emits one statement per table, whatever the engine. Once a table contributes
// several rows, or a row changes a type, view or index, the totals say
// "statement", so a count never claims more tables than the plan touches. Both
// nouns hold in the first case; only "statement" holds in the second, so the
// choice never overstates.
func progressUnit(tables []TableProgressData) string {
	distinct := make(map[string]struct{}, len(tables))
	for _, t := range tables {
		if !changesTable(t) {
			return "statement"
		}
		distinct[tableKey(t.Namespace, t.TableName)] = struct{}{}
	}
	if len(distinct) == len(tables) {
		return "table"
	}
	return "statement"
}

// changesTable reports whether a row's statement changes a table.
func changesTable(t TableProgressData) bool {
	return presentation.ChangesTable(t.ChangeType)
}

// countReadyForCutover returns how many rows are parked at the cutover
// barrier, per TaskStatusReadyForCutover.
func countReadyForCutover(tables []TableProgressData) int {
	ready := 0
	for _, t := range tables {
		if TaskStatusReadyForCutover(t.Status) {
			ready++
		}
	}
	return ready
}

// ShardProgressData is one shard's or target's progress, for the compact
// per-part summary in the PR comment: its state, copy figures, and verify
// figures, with no ETA to keep the comment quiet.
type ShardProgressData struct {
	Shard           string
	Status          string // canonical lowercase shard/task state
	PercentComplete int
	RowsCopied      int64
	RowsTotal       int64
	// ChecksumRowsChecked and ChecksumRowsTotal are how far a checksumming
	// member's verify has got, once its engine reports a total.
	ChecksumRowsChecked int64
	ChecksumRowsTotal   int64
	// PlannedRows is the plan's row estimate for a member whose copy is still
	// ahead with no total reported, so a queued target says how much it will
	// copy.
	PlannedRows *int64
	// Throttled reports that the engine's throttler is pausing this shard,
	// and ThrottleReason names the signal, as the CLI's shard line does.
	Throttled      bool
	ThrottleReason string
}

// part is the shard or target as the shared part listing reads it.
func (m ShardProgressData) part() presentation.Part {
	return presentation.Part{
		Name: m.Shard, Status: m.Status, PercentComplete: m.PercentComplete, RowsCopied: m.RowsCopied, RowsTotal: m.RowsTotal,
		ChecksumRowsChecked: m.ChecksumRowsChecked, ChecksumRowsTotal: m.ChecksumRowsTotal,
		PlannedRows: m.PlannedRows, Throttled: m.Throttled,
		// The reason is the engine's text, so it is escaped for the PR
		// comment as the table's throttle note escapes it.
		ThrottleReason: engineReasonMarkdown(strings.Join(strings.Fields(m.ThrottleReason), " ")),
	}
}

// ApplyStatusCommentData contains all data needed to render an apply status PR comment.
type ApplyStatusCommentData struct {
	ApplyID      string
	Database     string
	Environment  string
	RequestedBy  string
	State        string // canonical lowercase apply state
	Engine       string
	ErrorMessage string
	Step         int
	StepsTotal   int
	Statement    string
	BuildWork    apitypes.BuildWork

	// DerivedStatus, when set, replaces the raw-state **Status** line in the
	// rendered body. Multi-deployment sections set it for deployments whose
	// render-time presentation is derived from earlier siblings (queued,
	// waiting, halted, paused): the raw operation state for all of those is
	// pending, which alone cannot express them, so the body's status must come
	// from the derived model to agree with its <summary> line.
	DerivedStatus string

	// Attempt is the apply's operator redispatch count so far; the retry the
	// comment announces is Attempt+1 of storage.MaxRecoveryAttempts.
	Attempt     int
	StartedAt   string // RFC3339 format
	CompletedAt string // RFC3339 format
	Tables      []TableProgressData

	// VSchemaChanges holds per-keyspace VSchema application state, surfaced from
	// the engine's display metadata rather than as a per-table task. Empty when
	// the apply carries no VSchema change.
	VSchemaChanges []apitypes.VSchemaChange

	// DeployRequestURL links the PlanetScale deploy request driving this apply
	// (Vitess/PlanetScale only). It is the operator's entry point into the deploy
	// request's own progress, which the comment does not otherwise surface. Empty
	// for engines without a deploy request or before one is created.
	DeployRequestURL string

	// RevertExpiresAt is the RFC3339 deadline when the revert window closes
	// (PlanetScale only). When set and the apply is in its revert window, the
	// comment shows the time remaining before the change becomes permanent.
	// Empty outside the revert window or for engines without one.
	RevertExpiresAt string

	// ResumeWindow is how long a stopped apply can wait and still resume from
	// where it stopped, as its engine read it when the stop took effect. The
	// stopped footer states it, and offers a new apply once the window has
	// closed, since SchemaBot refuses a start then. Zero when the engine
	// reported none.
	ResumeWindow apitypes.ResumeWindow

	// Tenant is the deployment's tenant identity, appended as --tenant to every
	// pasteable command hint so copied commands address this deployment in
	// tenant mode. Empty on single-tenant deployments, leaving hints unchanged.
	Tenant string

	// Rollback reports whether this apply reverts a previously applied schema
	// change (the apply's durable rollback option). It switches the headline and
	// status vocabulary from "apply" to "rollback" so a completed rollback is
	// announced as "Rollback Complete", never as a freshly applied schema change.
	Rollback bool

	// DeferCutover reports whether cutover waits on an explicit operator
	// trigger (the apply's durable defer-cutover option). Before cutover it
	// is listed on the options line above the status, so a reader of a long
	// copy or checksum knows the apply will pause and wait for them. It also
	// selects the waiting-for-cutover footer: deferred applies get the
	// pasteable `schemabot cutover` command, while non-deferred applies get a
	// note that the drive triggers cutover automatically — surfacing the
	// command there would tell the operator to act when no action is needed.
	DeferCutover bool

	// StoppedAtCutover counts the tables SchemaBot stopped at a deferred
	// cutover because another table's failure meant the cutover could never
	// run. A failed apply notes them under its error, saying their copies are
	// saved and a new apply resumes them.
	StoppedAtCutover presentation.StoppedAtCutover

	// StoppedByFreeze names the freeze that stopped the apply, nil when an
	// operator stopped it or it is not stopped. A stopped comment says so
	// above its resume command.
	StoppedByFreeze *apitypes.FreezeStopRef

	// CutoverFreeze says whether a freeze holds the cutover the footer offers,
	// for an apply waiting for its cutover command.
	CutoverFreeze CutoverFreeze

	// SkipRevert reports whether the apply was started with --skip-revert (the
	// apply's durable skip-revert option). Before cutover it is listed on the
	// options line beside DeferCutover, as the plan listed it.
	SkipRevert bool

	// PlanID names the plan this member is running, alongside the database and
	// the apply identifier. It is set only when the members of one apply do not
	// all run the same work, which is the only case where naming it tells the
	// reader anything: it ties a running member back to the block it came from
	// among the several the review showed. A rollout the review showed as one
	// block names no plan, whether its members share a plan row or were each
	// planned into their own and came out running the same change. DDL cut to
	// fit the comment names the command that prints this plan in full.
	PlanID string

	// CLIName is the tool name the comment's CLI command hints start with,
	// the server's cli_name. Empty renders the CLI's own default.
	CLIName string

	// InRolloutSection marks this comment as rendered inside one member's
	// section of a rollout. The rollout comment carries the apply ID, who
	// applied it, and the one command that acts on the whole rollout, so the
	// section leaves out all three.
	InRolloutSection bool

	// UpdateCadence is the longest a change waits before it reaches this
	// comment, shown beside the "Last updated" footer. Zero renders no note.
	UpdateCadence time.Duration
}

// RenderApplyStatusComment renders a PR comment for the current apply status.
// When Tables is populated, per-table progress bars are shown.
// When Tables is empty, a simple status message is rendered.
func RenderApplyStatusComment(data ApplyStatusCommentData) string {
	return renderApplyStatusComment(data, true, currentTimestamp())
}

// renderApplyStatusComment renders the progress comment with its DDL taking
// the room the rest of the comment leaves, less the reserve kept for the
// sections the poster appends.
func renderApplyStatusComment(data ApplyStatusCommentData, includeLastUpdated bool, renderedAt string) string {
	return renderWithinCommentLimit(countTablesWithDDL(data.Tables), applyCommentAppendReserve, func(budget *ddlBlockBudget) string {
		return renderApplyStatusCommentBody(data, includeLastUpdated, renderedAt, budget)
	})
}

// storedPlan is the stored plan the apply's DDL comes from, when the comment
// names one, so DDL cut to fit points at the command that prints it in full.
func (data ApplyStatusCommentData) storedPlan() storedPlanRef {
	return storedPlanRef{cliName: data.CLIName, environment: data.Environment, id: data.PlanID}
}

func renderApplyStatusCommentBody(data ApplyStatusCommentData, includeLastUpdated bool, renderedAt string, budget *ddlBlockBudget) string {
	defer budget.pointAt(data.storedPlan())()
	var sb strings.Builder

	// Header varies by state
	writeApplyStatusHeader(&sb, data)

	// Metadata line
	writeApplyMetadata(&sb, data, renderedAt)

	// The apply's options sit above the status: they hold for the whole apply
	// while the status changes on every update.
	if !data.InRolloutSection {
		writeApplyOptions(&sb, data.DeferCutover, data.SkipRevert, data.State)
	}

	// Status line. For the revert window it carries the countdown to permanence
	// inline (e.g. "Revert Window | Closes in 28m 30s") so the operator sees the
	// state and its deadline in one place rather than on a separate line.
	writeApplyStatusDetail(&sb, data)
	writeApplyStep(&sb, data)

	// Deploy-request link (PlanetScale) — the operator's entry point into the
	// deploy request's own progress, which the comment does not otherwise surface.
	writeDeployRequestLink(&sb, data)

	// Cutover readiness summary. Only while the apply is parked at the barrier —
	// readiness answers "can I cut over yet?", a question that no longer exists
	// once cutover is running, when the per-table rows carry the state.
	if data.State == state.Apply.WaitingForCutover {
		writeCutoverSummary(&sb, data.Tables)
	}

	// Per-table progress section
	if len(data.Tables) > 0 {
		writeTableProgressSection(&sb, data, budget)
	}

	// VSchema application status, surfaced from engine metadata rather than as a
	// per-table task (a VSchema-only apply has no tables at all).
	writeVSchemaStatus(&sb, data.VSchemaChanges)

	// Error message for apply states that need operator attention. A failed
	// apply gets the failure glyph — the system stopped and triage is due; a
	// stopped apply gets the attention glyph — the heading already says the
	// operator paused it, and the error is context, not a fresh failure.
	if data.ErrorMessage != "" {
		switch {
		case state.IsState(data.State, state.Apply.Failed):
			writeErrorBlock(&sb, glyph.Failed, data.ErrorMessage)
		case state.IsState(data.State, state.Apply.Stopped):
			writeErrorBlock(&sb, glyph.Attention, data.ErrorMessage)
		}
	}
	if state.IsState(data.State, state.Apply.Failed) {
		writeTablesStoppedAtCutover(&sb, data)
	}

	// Footer with next actions
	writeApplyFooter(&sb, data)
	if includeLastUpdated && !state.IsTerminalApplyState(data.State) {
		writeLastUpdatedFooter(&sb, renderedAt, data.UpdateCadence)
	}

	return sb.String()
}

// writeApplyStep writes the running statement's place in the engine's step
// sequence. A sequence of one step is left out: the running row already shows
// its statement, and "step 1 of 1" above rows that count several tasks would
// read as the apply having one step.
func writeApplyStep(sb *strings.Builder, data ApplyStatusCommentData) {
	if !state.IsRunningApplyState(data.State) || data.Step <= 0 || data.StepsTotal <= 1 {
		return
	}
	fmt.Fprintf(sb, "\nstep %d of %d", data.Step, data.StepsTotal)
	if statement := inlineCodeStatement(data.Statement); statement != "" {
		fmt.Fprintf(sb, " · `%s`", statement)
	}
	sb.WriteString("\n")
}

// writeApplyStatusHeader writes the headline for an in-place apply status
// comment. The title is intentionally state-independent — "Schema Change
// Status — <env>" (or "Rollback Status — <env>" for a rollback apply, which is
// fixed for the apply's lifetime) — so the headline stays stable as the apply
// moves through its states (running → revert window → applied); the current
// state is conveyed by the Status line and the per-table progress, not the
// headline. The single-, multi-deployment, and sharded status comments all use
// this so their headline vocabulary is identical. Terminal summary/notification
// comments use writeApplyHeader, which keeps a state-specific title.
func writeApplyStatusHeader(sb *strings.Builder, data ApplyStatusCommentData) {
	title := "Schema Change Status"
	if data.Rollback {
		title = "Rollback Status"
	}
	writeEnvironmentTitle(sb, title, data.Environment)
}

// writeApplyHeader writes the state-specific title for a terminal summary or
// notification comment (the separate comment posted when an apply reaches a
// terminal state), distinct from the stable in-place status headline.
func writeApplyHeader(sb *strings.Builder, data ApplyStatusCommentData) {
	if data.Rollback {
		writeRollbackHeader(sb, data)
		return
	}
	switch data.State {
	case state.Apply.Completed:
		writeEnvironmentTitle(sb, "✅ Schema Change Applied", data.Environment)
	case state.Apply.Failed:
		writeEnvironmentTitle(sb, glyph.Failed+" Schema Change Failed", data.Environment)
		writeSupportChannelOffer(sb)
	case state.Apply.Stopped:
		writeEnvironmentTitle(sb, "⏹️ Schema Change Stopped", data.Environment)
	case state.Apply.Reverted:
		writeEnvironmentTitle(sb, "↩️ Schema Change Reverted", data.Environment)
	case state.Apply.Cancelled:
		writeEnvironmentTitle(sb, "🚫 Schema Change Cancelled", data.Environment)
	default:
		writeEnvironmentTitle(sb, fmt.Sprintf("Schema Change: %s", humanizeState(data.State)), data.Environment)
	}
}

// writeRollbackHeader writes the terminal title for a rollback apply. A
// completed rollback is announced with rollback vocabulary and a rewind emoji —
// never the green-check "Schema Change Applied" — so a PR reader cannot mistake
// the revert for the schema change landing.
func writeRollbackHeader(sb *strings.Builder, data ApplyStatusCommentData) {
	switch data.State {
	case state.Apply.Completed:
		writeEnvironmentTitle(sb, "⏪ Rollback Complete", data.Environment)
	case state.Apply.Failed:
		writeEnvironmentTitle(sb, glyph.Failed+" Rollback Failed", data.Environment)
		writeSupportChannelOffer(sb)
	case state.Apply.Stopped:
		writeEnvironmentTitle(sb, "⏹️ Rollback Stopped", data.Environment)
	case state.Apply.Cancelled:
		writeEnvironmentTitle(sb, "🚫 Rollback Cancelled", data.Environment)
	default:
		writeEnvironmentTitle(sb, fmt.Sprintf("Rollback: %s", humanizeState(data.State)), data.Environment)
	}
}

// writeApplyMetadata writes the database, apply ID, plan, and requester info. A
// rollout member section leaves out the apply ID and requester, which the
// rollout header above it already shows.
func writeApplyMetadata(sb *strings.Builder, data ApplyStatusCommentData, renderedAt string) {
	var parts []string
	parts = append(parts, fmt.Sprintf("**Database**: `%s`", data.Database))
	if data.ApplyID != "" && !data.InRolloutSection {
		parts = append(parts, fmt.Sprintf("**Apply ID**: `%s`", data.ApplyID))
	}
	parts = appendPlanMetadata(parts, data.PlanID)
	fmt.Fprintf(sb, "%s\n", strings.Join(parts, " | "))
	if data.InRolloutSection {
		return
	}
	writeAppliedByOrTimestampAt(sb, data.RequestedBy, startedAtDisplay(data.StartedAt, renderedAt))
}

// appendPlanMetadata adds the plan the member is running to a metadata line,
// beside the database and apply identifiers it belongs with. An unset plan adds
// nothing: every apply runs some plan, so the field is set only where naming it
// distinguishes this member from its siblings.
func appendPlanMetadata(parts []string, planID string) []string {
	if planID == "" {
		return parts
	}
	return append(parts, fmt.Sprintf("**Plan**: `%s`", planID))
}

func startedAtDisplay(startedAt, fallback string) string {
	if startedAt == "" {
		return fallback
	}
	t, err := time.Parse(time.RFC3339, startedAt)
	if err != nil {
		return fallback
	}
	return t.UTC().Format("2006-01-02 15:04:05 UTC")
}

func writeApplyStatusDetail(sb *strings.Builder, data ApplyStatusCommentData) {
	// A sibling-derived status carries the whole story ("Halted — eu failed");
	// the raw-state gloss and its running-state suffixes do not apply to the
	// pending-derived presentations that set it.
	if data.DerivedStatus != "" {
		fmt.Fprintf(sb, "\n**Status**: %s\n", data.DerivedStatus)
		return
	}
	detail := applyStatusDetail(data.State)
	if state.IsRunningApplyState(data.State) && hasRetryingTable(data.Tables) {
		// A remote data plane retries its failures on its own: the stored
		// apply stays active through the pause, so the retry is only visible
		// on the task rows. Surface it as the status so the operator sees the
		// same Retrying view a locally parked apply gets.
		detail = state.WithDegradedQualifier(data.State, "Retrying")
	}
	if data.Rollback && state.IsState(data.State, state.Apply.Completed) {
		detail = "Rolled Back"
	}
	if detail == "" {
		return
	}
	if state.IsState(data.State, state.Apply.RevertWindow) {
		if countdown := revertWindowCountdown(data.RevertExpiresAt); countdown != "" {
			detail += " | " + countdown
		}
	}
	fmt.Fprintf(sb, "\n**Status**: %s\n", detail)
	if state.IsState(data.State, state.Apply.Pending) {
		sb.WriteString("\n" + queuedApplyExplanation + "\n")
	}
	if state.IsState(data.State, state.Apply.Failed) {
		writeSupportChannelOffer(sb)
	}
}

// writeApplyOptions writes the apply's options line while the apply is still
// working toward its cutover, listing every option it was started with the way
// the plan did. For a deferred apply it tells the reader of a long copy that
// the apply will wait for them at the cutover gate. Once a deferred apply waits
// for cutover the footer gives the command itself, and after cutover the
// options have nothing left to tell the reader.
func writeApplyOptions(sb *strings.Builder, deferCutover, skipRevert bool, applyState string) {
	if !precedesCutover(applyState) {
		return
	}
	writeOptionsLine(sb, deferCutover, skipRevert)
}

// precedesCutover reports whether an apply in this state has not yet reached
// cutover and will go through it: queued, copying rows or in a post-copy phase,
// resuming that work, or preparing a PlanetScale branch and deploy request.
// States that may or may not still be before cutover (recovering, retrying,
// stopped, or a degraded rollout whose other deployments may already be
// cutting over) are left out, so the line never claims a pause that has
// passed.
func precedesCutover(applyState string) bool {
	return state.IsState(applyState,
		state.Apply.Pending,
		state.Apply.Resuming,
		state.Apply.Running,
		state.Apply.CatchingUp,
		state.Apply.Checksumming,
		state.Apply.PostChecksum,
		state.Apply.PreparingBranch,
		state.Apply.ApplyingBranchChanges,
		state.Apply.ValidatingBranch,
		state.Apply.CreatingDeployRequest,
		state.Apply.ValidatingDeployRequest)
}

// queuedApplyExplanation follows the status line of an apply SchemaBot has
// accepted but not yet started. A queued apply can wait while other schema
// changes hold SchemaBot's capacity, and without this line a comment that stays
// queued reads the same as one that hung. It says only what is true however
// long the wait: the change starts without anyone acting, and the comment
// follows it once it does.
const queuedApplyExplanation = "This schema change starts automatically, and this comment updates once it does."

func applyStatusDetail(applyState string) string {
	applyState = state.NormalizeState(applyState)
	switch applyState {
	case state.Apply.Completed:
		return "Applied"
	case state.Apply.Failed:
		return "Failed"
	case state.Apply.Stopped:
		return "Stopped"
	case state.Apply.Reverted:
		return "Reverted"
	case state.Apply.Cancelled:
		return "Cancelled"
	case state.Apply.RevertWindow:
		return "Revert Window"
	case state.Apply.Reverting:
		return "Reverting"
	case state.Apply.Pending:
		return "Queued"
	case state.Apply.Running, state.Apply.RunningDegraded:
		// The PR comment names a running apply "In Progress", because its
		// other status words are Title Case phrases. The CLI says "Running".
		// Only the degraded qualifier is shared between the two.
		return state.WithDegradedQualifier(applyState, "In Progress")
	case state.Apply.CatchingUp:
		return "Catching Up"
	case state.Apply.Checksumming:
		return "Checksumming"
	case state.Apply.PostChecksum:
		return "Applying Final Changes"
	case state.Apply.FailedRetryable:
		return "Retrying"
	case state.Apply.WaitingForDeploy:
		return "Waiting for Deploy"
	case state.Apply.WaitingForCutover:
		return "Waiting for Cutover"
	case state.Apply.Recovering:
		return "Recovering"
	case state.Apply.Resuming:
		return "Resuming"
	case state.Apply.CuttingOver:
		return "Cutting Over"
	case state.Apply.PreparingBranch:
		return "Preparing Branch"
	case state.Apply.ApplyingBranchChanges:
		return "Applying Branch Changes"
	case state.Apply.ValidatingBranch:
		return "Validating Branch"
	case state.Apply.CreatingDeployRequest:
		return "Creating Deploy Request"
	case state.Apply.ValidatingDeployRequest:
		return "Validating Deploy Request"
	default:
		if applyState == "" || state.IsTerminalApplyState(applyState) {
			return ""
		}
		return humanizeState(applyState)
	}
}

// writeDeployRequestLink writes a link to the PlanetScale deploy request driving
// the apply, when one is known. For a Vitess/PlanetScale apply the meaningful
// in-flight work happens in the deploy request, so this gives the operator a way
// to follow it directly rather than hunting for it in the PlanetScale UI.
func writeDeployRequestLink(sb *strings.Builder, data ApplyStatusCommentData) {
	if data.DeployRequestURL == "" {
		return
	}
	fmt.Fprintf(sb, "\nDeploy request: %s\n", data.DeployRequestURL)
}

// stopOrCancelCommand names the command that ends this apply's in-flight
// work, or presentation.StopCommandNone where its engine can end none of it.
func stopOrCancelCommand(data ApplyStatusCommentData) string {
	return presentation.StopCommand(data.Engine, data.BuildWork, data.StepsTotal)
}

// retryInterruptedNote says what happens to an apply a data plane is retrying.
const retryInterruptedNote = "An error interrupted this schema change. SchemaBot retries automatically and marks it failed if retries are exhausted."

// writeStopOrCancelFooterAction writes the command that ends the apply's
// in-flight work under the label for that command. Where the engine can end
// none of the work in flight, it offers no command, since the engine would
// refuse it; a non-empty note still tells the reader what is happening.
func writeStopOrCancelFooterAction(sb *strings.Builder, data ApplyStatusCommentData, stopPrefix, cancelPrefix, note string) {
	command := stopOrCancelCommand(data)
	var prefix string
	switch command {
	case presentation.StopCommandStop:
		prefix = stopPrefix
	case presentation.StopCommandCancel:
		prefix = cancelPrefix
	default:
		if note != "" && !data.InRolloutSection {
			fmt.Fprintf(sb, "\n---\n\n%s\n", note)
		}
		return
	}
	writeMemberFooterAction(sb, data, prefix, AppendTenantFlag(fmt.Sprintf("schemabot %s %s -e %s", command, data.ApplyID, data.Environment), data.Tenant))
}

// writeMemberFooterAction writes a footer action, unless the comment is one
// member's section of a rollout. Every control command addresses the whole
// apply, so a rollout writes its commands once, in the footer at the bottom of
// the comment, instead of under every member.
func writeMemberFooterAction(sb *strings.Builder, data ApplyStatusCommentData, label, command string) {
	if data.InRolloutSection {
		return
	}
	writeFooterAction(sb, label, command)
}

// revertWindowCountdown returns the time remaining before the revert window
// closes, phrased for the status line (e.g. "Closes in 28m 30s"). It returns ""
// when the deadline is unset, unparseable, or already past, so the status line
// never shows a stale or negative countdown.
func revertWindowCountdown(revertExpiresAt string) string {
	if revertExpiresAt == "" {
		return ""
	}
	expires, err := time.Parse(time.RFC3339, revertExpiresAt)
	if err != nil {
		return ""
	}
	// NowFunc (not time.Now) so previews and tests render a deterministic countdown.
	remaining := expires.Sub(NowFunc())
	if remaining <= 0 {
		return ""
	}
	return fmt.Sprintf("Closes in %s", ui.FormatHumanDuration(remaining))
}

// taskSettledBeforeCutover reports whether a row is out of the cutover's way:
// its change has already landed (completed or in its revert window), or the
// task ended without reaching the barrier (failed, reverted, cancelled). A
// stopped row is not settled: it still holds the barrier and resumes toward it.
func taskSettledBeforeCutover(status string) bool {
	return shardChangeLanded(status) || state.IsTerminalTaskState(state.NormalizeTaskStatus(status))
}

// countAwaitingCutover returns how many rows have yet to reach the cutover
// barrier. Settled rows are neither ready for cutover nor something the
// cutover is waiting on, so they are left out.
func countAwaitingCutover(tables []TableProgressData) int {
	awaiting := 0
	for _, t := range tables {
		if !TaskStatusReadyForCutover(t.Status) && !taskSettledBeforeCutover(t.Status) {
			awaiting++
		}
	}
	return awaiting
}

// writeCutoverSummary writes a readiness summary for cutover states, showing
// how many of the rows still facing the cutover are ready for it vs not yet
// ready, counted in the comment's progressUnit. Settled rows are left out of
// both counts.
func writeCutoverSummary(sb *strings.Builder, tables []TableProgressData) {
	ready := countReadyForCutover(tables)
	awaiting := countAwaitingCutover(tables)
	facingCutover := ready + awaiting
	if facingCutover == 0 {
		return
	}
	unit := progressUnit(tables)
	if awaiting == 0 {
		fmt.Fprintf(sb, "\n**%d/%d** %s(s) ready for cutover\n", ready, facingCutover, unit)
	} else {
		fmt.Fprintf(sb, "\n**%d/%d** %s(s) ready for cutover — waiting on %d\n", ready, facingCutover, unit, awaiting)
	}
}

// runningPercentText is the percent the progress summary shows beside its
// running count, or "" when there is none to show truthfully. The figure is the
// rows copied over the rows to copy across the running tables, so it does not
// depend on the order the tables are listed in. A table whose copy has not moved
// a row yet counts as none copied, whatever percent its engine reports, so the
// summary agrees with that table's row, which reads as starting its copy. When
// no rows have moved at all there is no percent to show.
//
// When any running table has no row total yet the rows cannot be weighed
// against each other, so no percent is shown. That includes a table with no
// rows copied and no total: it may be empty, or its estimate may not have
// arrived, and a read cannot tell which, so leaving it out could overstate the
// progress of the others. A lone running table with no row total shows a
// percent only when its own line does: a concurrent index build that is not
// waiting on another session's lock shows the build's percent, as its line
// does, and any other such table shows none, since its line reads as running
// with no figure. work is the apply's build work, which only a table that
// does not continue an earlier step reads.
//
// The figure covers only the tables running at this render. It moves when a
// table joins or leaves that set, so it can fall between polls, for example
// when a nearly finished table moves on to checksumming; it is not a
// monotonic progress bar for the apply.
func runningPercentText(running []TableProgressData, work apitypes.BuildWork) string {
	if len(running) == 1 && running[0].RowsTotal <= 0 {
		t := running[0]
		if t.ContinuesStep {
			work = apitypes.BuildWork{}
		}
		if !work.IsConcurrentIndexBuild() || work.HolderWait.Waiting() {
			return ""
		}
		return ui.IndexBuildPercentText(t.PercentComplete, work)
	}

	var copied, total int64
	for _, t := range running {
		if t.RowsTotal <= 0 {
			return ""
		}
		copied += ui.CopyCoveredRows(t.PercentComplete, t.RowsCopied, t.RowsTotal)
		total += t.RowsTotal
	}
	if copied == 0 {
		return ""
	}
	return ui.FormatRowCopyPercent(0, copied, total)
}

// writeProgressSummary writes a one-line progress summary before the per-table breakdown.
// For multi-table applies, shows "X/N complete · Y running (Z%) · ..." at a glance.
// For single-table applies, the summary is skipped — the header and progress bar
// already communicate the state, making the summary line redundant.
func writeProgressSummary(sb *strings.Builder, tables []TableProgressData, work apitypes.BuildWork) {
	total := len(tables)
	if total <= 1 {
		return
	}

	var completed, removed, running, catchingUp, checksumming, queued, waiting, failed, retrying, stopped, recovering, cutting, cancelled, other int
	var runningTables []TableProgressData
	var runningEstimateExceeded bool

	for _, t := range tables {
		// Tables parked at the cutover barrier count through the shared
		// readiness predicate, keeping this summary consistent with the
		// cutover summary.
		if TaskStatusReadyForCutover(t.Status) {
			waiting++
			continue
		}
		switch state.NormalizeTaskStatus(t.Status) {
		case state.Task.Completed:
			if t.ConstraintsRemoved {
				removed++
				continue
			}
			completed++
		case state.Task.Running:
			running++
			runningTables = append(runningTables, t)
			if ui.EstimateExceeded(t.RowsCopied, t.RowsTotal) {
				runningEstimateExceeded = true
			}
		case state.Task.CatchingUp, state.Task.PostChecksum:
			// Both binlog drains (before and after the verification) read as
			// "catching up" in the compact summary; the per-table rows
			// distinguish them.
			catchingUp++
		case state.Task.Checksumming:
			checksumming++
		case state.Task.Pending:
			queued++
		case state.Task.Recovering:
			recovering++
		case state.Task.CuttingOver:
			cutting++
		case state.Task.Failed:
			failed++
		case state.Task.FailedRetryable:
			retrying++
		case state.Task.Stopped:
			stopped++
		case state.Task.Cancelled:
			cancelled++
		default:
			// Statuses without a dedicated bucket (waiting for deploy, the
			// revert family, future states) surface as "other" rather than
			// silently vanishing from the summary line.
			other++
		}
	}

	multi := total > 1
	var parts []string

	// For multi-table: "2/3 complete · 1 running (45%) · 1 queued"
	// For single-table: "running (45%)" or "waiting for cutover" (no fractions)
	if completed > 0 && multi {
		parts = append(parts, fmt.Sprintf("%d/%d complete", completed, total))
	}
	if removed > 0 {
		parts = append(parts, presentation.ConstraintsRemovedCount(removed))
	}
	if running > 0 {
		label := "running"
		if multi {
			label = fmt.Sprintf("%d running", running)
		}
		if runningEstimateExceeded {
			label += " (finalizing copy)"
		} else if pct := runningPercentText(runningTables, work); pct != "" {
			label += fmt.Sprintf(" (%s)", pct)
		}
		parts = append(parts, label)
	}
	if catchingUp > 0 {
		if multi {
			parts = append(parts, fmt.Sprintf("%d catching up", catchingUp))
		} else {
			parts = append(parts, "catching up")
		}
	}
	if checksumming > 0 {
		if multi {
			parts = append(parts, fmt.Sprintf("%d checksumming", checksumming))
		} else {
			parts = append(parts, "checksumming")
		}
	}
	if queued > 0 && multi {
		parts = append(parts, fmt.Sprintf("%d queued", queued))
	}
	if waiting > 0 {
		if multi {
			parts = append(parts, fmt.Sprintf("%d waiting for cutover", waiting))
		} else {
			parts = append(parts, "waiting for cutover")
		}
	}
	if recovering > 0 {
		if multi {
			parts = append(parts, fmt.Sprintf("%d recovering", recovering))
		} else {
			parts = append(parts, "recovering")
		}
	}
	if cutting > 0 {
		if multi {
			parts = append(parts, fmt.Sprintf("%d cutting over", cutting))
		} else {
			parts = append(parts, "cutting over")
		}
	}
	if failed > 0 {
		if multi {
			parts = append(parts, fmt.Sprintf("%d failed", failed))
		} else {
			parts = append(parts, "failed")
		}
	}
	if retrying > 0 {
		if multi {
			parts = append(parts, fmt.Sprintf("%d retrying", retrying))
		} else {
			parts = append(parts, "retrying")
		}
	}
	if stopped > 0 {
		if multi {
			parts = append(parts, fmt.Sprintf("%d stopped", stopped))
		} else {
			parts = append(parts, "stopped")
		}
	}
	if cancelled > 0 && multi {
		parts = append(parts, fmt.Sprintf("%d cancelled", cancelled))
	}
	if other > 0 {
		if multi {
			parts = append(parts, fmt.Sprintf("%d in other states", other))
		} else {
			parts = append(parts, "in another state")
		}
	}

	if len(parts) > 0 {
		fmt.Fprintf(sb, "\n📊 %s\n", strings.Join(parts, " · "))
	}
}

// writeVSchemaStatus renders the VSchema application status and, when
// available, the diff. It is shown as its own section because VSchema
// application is not a per-table task. Renders nothing when the apply carries
// no VSchema change.
func writeVSchemaStatus(sb *strings.Builder, changes []apitypes.VSchemaChange) {
	writeVSchemaStatusWithin(sb, changes, vschemaDiffBudgetFor(changes))
}

// writeVSchemaStatusWithin renders the VSchema section for changes, each diff
// held to budget bytes.
func writeVSchemaStatusWithin(sb *strings.Builder, changes []apitypes.VSchemaChange, budget int) {
	if len(changes) == 0 {
		return
	}
	sb.WriteString("\n### VSchema\n\n")
	for _, c := range changes {
		fmt.Fprintf(sb, "**%s**: %s\n\n", ui.CodeSpan(c.Namespace), ui.VSchemaStatusLabel(c.Status))
		if c.Diff != "" {
			writeVSchemaDiffFence(sb, c.Diff, budget)
		}
	}
}

// vschemaDiffBudgetFor returns the byte budget for each VSchema diff in a
// comment. The budget is per comment, not per keyspace: it is split across the
// entries that carry a diff so a multi-keyspace apply stays bounded.
func vschemaDiffBudgetFor(changes []apitypes.VSchemaChange) int {
	diffCount := 0
	for _, c := range changes {
		if c.Diff != "" {
			diffCount++
		}
	}
	return vschemaDiffBudget(diffCount)
}

// writeTableProgressSection writes the per-row progress breakdown, grouped by
// namespace so the operator can see which schema (MySQL) or keyspace
// (Vitess/PlanetScale, Strata) each table belongs to. Rows are ordered by
// sortProgressRows across every namespace before they are grouped: failed and
// halted first, then active/running, then pending, then completed last, with a
// table's rows kept together. A namespace therefore leads with its most urgent
// table and the namespaces follow in that order, as the CLI lists them, so a
// keyspace of tables waiting for cutover never sits above the one still copying.
func writeTableProgressSection(sb *strings.Builder, data ApplyStatusCommentData, budget *ddlBlockBudget) {
	// During the resume window the per-table percents are indeterminate (the data
	// plane has not reported continuation vs fresh copy yet), so the aggregate
	// running-percent summary would surface stale pre-stop numbers. The per-table
	// "Resuming…" lines below convey state without it.
	if data.State != state.Apply.Resuming {
		writeProgressSummary(sb, data.Tables, data.BuildWork)
	}
	sb.WriteString("\n")

	dialect := dialectForEngine(data.Engine, data.ApplyID)

	rows := sortProgressRows(data.Tables)
	statuses := make([]string, len(rows))
	for i, table := range rows {
		statuses[i] = table.Status
	}
	// The comment is one section: a rollout renders each member's comment
	// from that member's own tables.
	statementsOmitted := presentation.OmittedStatements(statuses, func(int) string { return "" })
	for i := range rows {
		rows[i].StatementOmitted = statementsOmitted[i]
	}

	for _, group := range groupTablesByNamespace(rows) {
		// Label the group by namespace when one is set. The bold metadata-style
		// header and the row block below it stand in for a generic section header.
		if group.namespace != "" {
			fmt.Fprintf(sb, "**%s %s**\n\n", namespaceLabel(data.Engine), ui.CodeSpan(group.namespace))
		}

		for _, table := range group.tables {
			// While the apply is resuming, the data plane has not yet reported whether
			// the schema change continues from its checkpoint or restarts from scratch,
			// so the row-copy percent is indeterminate. Render state-only until the
			// apply transitions to running and real progress is known.
			if resumesTable(data.State, table) {
				renderResumingTable(sb, dialect, table, budget)
				continue
			}
			work := data.BuildWork
			if table.ContinuesStep {
				work = apitypes.BuildWork{}
			}
			renderTableProgress(sb, dialect, table, data.State, data.Attempt, data.ErrorMessage, work, budget)
		}
	}
}

// namespaceTableGroup is a set of tables that share a namespace, in the order the
// namespace first appears among the tables.
type namespaceTableGroup struct {
	namespace string
	tables    []TableProgressData
}

// groupTablesByNamespace groups tables by namespace, preserving the order in
// which each namespace first appears. The empty namespace and the "default"
// placeholder both mean "no specific namespace": they are folded together and
// render without a header, so a comment never shows a meaningless
// "Schema `default`" / "Keyspace `default`" header or splits the same logical
// no-namespace tables into separate groups.
// hasRetryingTable reports whether any table sits in a retryable pause. An
// active apply with a retrying table means a data plane is recovering the
// failure on its own; the pause never reaches the stored apply state, so
// status and footer rendering derive it from the task rows.
func hasRetryingTable(tables []TableProgressData) bool {
	for _, table := range tables {
		if state.IsState(state.NormalizeTaskStatus(table.Status), state.Task.FailedRetryable) {
			return true
		}
	}
	return false
}

func groupTablesByNamespace(tables []TableProgressData) []namespaceTableGroup {
	var groups []namespaceTableGroup
	index := make(map[string]int)
	for _, t := range tables {
		ns := t.Namespace
		if ns == "default" {
			ns = ""
		}
		if i, ok := index[ns]; ok {
			groups[i].tables = append(groups[i].tables, t)
			continue
		}
		index[ns] = len(groups)
		groups = append(groups, namespaceTableGroup{namespace: ns, tables: []TableProgressData{t}})
	}
	return groups
}

// namespaceLabel returns the operator-facing word for a table namespace: a
// keyspace for the Vitess-family engines (PlanetScale, Strata), a schema for
// MySQL (Spirit).
func namespaceLabel(engine string) string {
	if strings.EqualFold(engine, storage.EnginePlanetScale) || strings.EqualFold(engine, storage.EngineStrata) {
		return "Keyspace"
	}
	return "Schema"
}

// resumesTable reports whether a table of an apply in applyState is one the
// start picks back up: the apply is resuming and the table is neither finished
// nor still to begin. A table that never started has nothing to resume, so it
// stays queued, as a rollout reads it.
func resumesTable(applyState string, table TableProgressData) bool {
	if !state.IsState(applyState, state.Apply.Resuming) {
		return false
	}
	status := state.NormalizeTaskStatus(table.Status)
	return !state.IsTerminalTaskState(status) && status != state.Task.Pending
}

// renderResumingTable renders a table while the apply is resuming, before the
// data plane reports whether the change continues from its checkpoint or restarts
// from scratch. The percent is intentionally omitted during this window.
func renderResumingTable(sb *strings.Builder, dialect schema.Dialect, table TableProgressData, budget *ddlBlockBudget) {
	fmt.Fprintf(sb, "**%s**: \U0001f504 Resuming…\n", ui.CodeSpan(table.TableName))
	writeDDLLine(sb, dialect, table.DDL, budget)
	sb.WriteString("\n")
}

// tableStatePriority returns a sort key: lower = rendered first (failed and halted on top, completed on bottom).
func tableStatePriority(tableStatus string) int {
	return ui.TableStatePriority(state.NormalizeTaskStatus(tableStatus))
}

// summaryStatePriority returns the sort key the terminal summary lists rows
// in: what went wrong first, then what landed, then what never ran, then
// anything unexpected. Lower renders first.
func summaryStatePriority(tableStatus string) int {
	switch state.NormalizeTaskStatus(tableStatus) {
	case state.Task.Failed, state.Task.Stopped, state.Task.Reverted:
		return 0
	case state.Task.Completed:
		return 1
	case state.Task.Cancelled:
		return 2
	default:
		return 3
	}
}

// sortProgressRows orders the progress comment's rows across every namespace, with
// failed and halted tables on top, then active ones, and finished ones at the
// bottom. See sortRowsByTable.
func sortProgressRows(rows []TableProgressData) []TableProgressData {
	return sortRowsByTable(rows, tableStatePriority)
}

// sortRowsByTable orders rows for display without modifying the input. Tables
// are ranked by the most urgent state among their rows under statePriority,
// and a table's rows stay adjacent in plan order, so a table whose plan
// produced several statements reads as one block, in the order its steps
// run, rather than scattering across the list by state: a completed step
// never drops below the failed step after it. Tables with the same rank keep
// plan order. When every row is a distinct table this is exactly a stable
// sort by statePriority.
func sortRowsByTable(rows []TableProgressData, statePriority func(tableStatus string) int) []TableProgressData {
	type tableRank struct {
		priority   int
		firstIndex int
	}
	ranks := make(map[string]tableRank, len(rows))
	for i, row := range rows {
		key := tableKey(row.Namespace, row.TableName)
		priority := statePriority(row.Status)
		rank, seen := ranks[key]
		if !seen {
			ranks[key] = tableRank{priority: priority, firstIndex: i}
			continue
		}
		if priority < rank.priority {
			rank.priority = priority
			ranks[key] = rank
		}
	}

	sorted := make([]TableProgressData, len(rows))
	copy(sorted, rows)
	sort.SliceStable(sorted, func(i, j int) bool {
		ri := ranks[tableKey(sorted[i].Namespace, sorted[i].TableName)]
		rj := ranks[tableKey(sorted[j].Namespace, sorted[j].TableName)]
		if ri.priority != rj.priority {
			return ri.priority < rj.priority
		}
		return ri.firstIndex < rj.firstIndex
	})
	return sorted
}

// renderTableProgress renders a single table's progress as markdown.
// Mirrors the CLI's writeTableProgressWithState logic but outputs markdown
// instead of ANSI. applyError is the apply-level error message the comment
// renders as its own block, so a failed table's error is not repeated below
// the row when the block already carries it, verbatim or prefixed with the
// table's name.
func renderTableProgress(sb *strings.Builder, dialect schema.Dialect, table TableProgressData, applyState string, applyAttempt int, applyError string, work apitypes.BuildWork, budget *ddlBlockBudget) {
	// Normalize to canonical Task state for consistent matching.
	status := state.NormalizeTaskStatus(table.Status)

	if sharded := shardedTableStatus(table); keepsShardedProgressBar(status, sharded) {
		// A sharded table whose shards are in different phases keeps its bar
		// across them, as the sharded comment and the CLI show it (UX-8).
		writeShardedTablePhaseProgress(sb, sharded, func() { writeDDLLine(sb, dialect, table.DDL, budget) })
		renderShardSummary(sb, table, presentation.RunningCopying, budget)
		sb.WriteString("\n")
		return
	}

	switch status {
	case state.Task.Pending:
		fmt.Fprintf(sb, "**%s**: \u23f3 Queued\n", ui.CodeSpan(table.TableName))
		writeDDLLine(sb, dialect, table.DDL, budget)
		writePlannedRows(sb, table.EstimatedRows, table.EstimatedBytes, "")

	case state.Task.Completed:
		if table.ConstraintsRemoved {
			// The statement ran, but what it added is gone, so the row drops
			// the full bar that would read as a change still on the table.
			fmt.Fprintf(sb, "**%s**: ↩ %s\n", ui.CodeSpan(table.TableName), presentation.ConstraintsRemovedLabel)
			writeDDLLine(sb, dialect, table.DDL, budget)
			break
		}
		bar := ui.ProgressBarComplete()
		fmt.Fprintf(sb, "**%s**: %s \u2705 Complete\n", ui.CodeSpan(table.TableName), bar)
		writeDDLLine(sb, dialect, table.DDL, budget)

	case state.Task.WaitingForCutover:
		fmt.Fprintf(sb, "**%s**: %s Waiting for cutover\n", ui.CodeSpan(table.TableName), ui.ProgressBarWaitingCutover())
		if !table.StatementOmitted {
			writeDDLLine(sb, dialect, table.DDL, budget)
		}

	case state.Task.WaitingForDeploy:
		fmt.Fprintf(sb, "**%s**: %s\n", ui.CodeSpan(table.TableName), ui.WaitingForDeploy)
		writeDDLLine(sb, dialect, table.DDL, budget)

	case state.Task.Recovering:
		if ui.RecoveringCopyingRows(table.RowsTotal, table.PercentComplete) {
			pct := ui.RowCopyDisplayPercent(table.PercentComplete, table.RowsCopied)
			bar := ui.ProgressBarRowCopy(pct)
			fmt.Fprintf(sb, "**%s**: %s Row copy in progress (%s)\n", ui.CodeSpan(table.TableName), bar,
				ui.FormatRowCopyPercent(table.PercentComplete, table.RowsCopied, table.RowsTotal))
			writeDDLLine(sb, dialect, table.DDL, budget)
			writeRowsAndETA(sb, table)
			break
		}
		// Blue activity bar: the engine is working on its own with no
		// meaningful percentage — yellow is reserved for states where the
		// operator holds the next move.
		bar := ui.ProgressBarActivity()
		fmt.Fprintf(sb, "**%s**: %s Recovering state...\n", ui.CodeSpan(table.TableName), bar)
		writeDDLLine(sb, dialect, table.DDL, budget)

	case state.Task.CuttingOver:
		bar := ui.ProgressBarActivity() // blue — automatic work, no operator action
		fmt.Fprintf(sb, "**%s**: %s \U0001f504 Cutting over...\n", ui.CodeSpan(table.TableName), bar)
		writeDDLLine(sb, dialect, table.DDL, budget)

	case state.Task.Failed:
		// A table that failed before copying a row renders without a bar, as
		// the CLI's does. The DDL line below names the step that failed.
		if bar := ui.FailedRowCopyBar(table.PercentComplete, table.RowsCopied); bar != "" {
			fmt.Fprintf(sb, "**%s**: %s "+glyph.Failed+" Failed\n", ui.CodeSpan(table.TableName), bar)
		} else {
			fmt.Fprintf(sb, "**%s**: "+glyph.Failed+" Failed\n", ui.CodeSpan(table.TableName))
		}
		writeDDLLine(sb, dialect, table.DDL, budget)
		if taskErrorAddsDetail(dialect == schema.DialectPostgres, table.Namespace, table.TableName, table.ErrorMessage, applyError) {
			writeTableErrorLine(sb, glyph.Failed, table.ErrorMessage)
		}

	case state.Task.FailedRetryable:
		bar := ui.ProgressBarStopped(ui.RowCopyDisplayPercent(table.PercentComplete, table.RowsCopied))
		if state.IsState(applyState, state.Apply.FailedRetryable) {
			fmt.Fprintf(sb, "**%s**: %s %s (attempt %d/%d)\n",
				ui.CodeSpan(table.TableName), bar, presentation.InterruptedRetryingLabel, applyAttempt+1, storage.MaxRecoveryAttempts)
		} else {
			// The apply is paused by a data plane that retries on its own; its
			// attempt count does not cross the wire, so announce the retry
			// without inventing a number.
			fmt.Fprintf(sb, "**%s**: %s %s\n",
				ui.CodeSpan(table.TableName), bar, presentation.InterruptedRetryingLabel)
		}
		writeDDLLine(sb, dialect, table.DDL, budget)
		if table.ErrorMessage != "" {
			// The row above says SchemaBot is retrying on its own, so the
			// error is context for the operator, not a failure to triage.
			writeTableErrorLine(sb, glyph.Attention, table.ErrorMessage)
		}

	case state.Task.Cancelled:
		fmt.Fprintf(sb, "**%s**: %s\n", ui.CodeSpan(table.TableName), presentation.ReadCancelledTask(tableFacts(table, apitypes.BuildWork{}), tableBegan(table), false).Headline())
		writeDDLLine(sb, dialect, table.DDL, budget)

	case state.Task.RevertWindow:
		// Deliberately no checkmark: the change is applied but not final while
		// the revert window is open, and a checkmark reads as "done, walk away".
		bar := ui.ProgressBarWaitingCutover()
		fmt.Fprintf(sb, "**%s**: %s Complete (revert window open)\n", ui.CodeSpan(table.TableName), bar)
		writeDDLLine(sb, dialect, table.DDL, budget)

	case state.Task.Reverting:
		bar := ui.ProgressBarWaitingCutover()
		fmt.Fprintf(sb, "**%s**: %s \u21a9\ufe0f Reverting\n", ui.CodeSpan(table.TableName), bar)
		writeDDLLine(sb, dialect, table.DDL, budget)

	case state.Task.Reverted:
		// The change was applied, then undone at an operator's request. A full
		// orange bar: settled, and the change is no longer in effect.
		fmt.Fprintf(sb, "**%s**: %s \u21a9\ufe0f Reverted\n", ui.CodeSpan(table.TableName), ui.ProgressBar(100, ui.ColorOrange))
		writeDDLLine(sb, dialect, table.DDL, budget)

	case state.Task.Stopped:
		renderStoppedTable(sb, dialect, table, budget)

	default:
		// Copying, building, verifying, or catching up: the reading every
		// surface shares.
		renderInFlightTable(sb, dialect, table, work, budget)
	}

	renderShardSummary(sb, table, presentation.RunningCopying, budget)

	sb.WriteString("\n")
}

// shardedTableStatus is a table row as the sharded comment reads it, so a
// sharded table in a single-deployment apply renders the way it does there.
func shardedTableStatus(table TableProgressData) ShardedTableStatus {
	reporting := 0
	for _, sh := range table.Shards {
		if sh.RowsTotal > 0 {
			reporting++
		}
	}
	return ShardedTableStatus{
		Table:            table.TableName,
		Status:           table.Status,
		RowsCopied:       table.RowsCopied,
		RowsTotal:        table.RowsTotal,
		RowsTotalPlanned: table.RowsTotalPlanned,
		ETASeconds:       table.ETASeconds,
		EstimatedBytes:   table.EstimatedBytes,
		ShardsReporting:  reporting,
		PlannedShards:    table.PlannedShards,
		Shards:           table.Shards,
	}
}

// renderShardSummary lists a sharded table's shards while it is in flight. A
// settled table's line already says where it ended, so the listing stays out
// of the way then. runningWord names the shards working on the change
// (presentation.RunningWord).
func renderShardSummary(sb *strings.Builder, table TableProgressData, runningWord string, budget *ddlBlockBudget) {
	if !presentation.ListsParts(table.Status) {
		return // completed/pending/cancelled/failed: no breakdown, stay quiet
	}
	writeMemberList(sb, presentation.ShardNoun, table.Shards, presentation.PendingQueued, runningWord, budget)
}

// writeMemberList lists a table's members, the shards of a sharded table or
// the targets of a multi-target deployment: a line counting them by state,
// then one line per member with its state in words. Its callers decide when a
// table lists its members (presentation.ListsParts, presentation.ListsTargets).
// It is the listing the CLI shows (presentation.ListParts), so a wide table
// names only its failures and slowest members, leaving the rest to the counts,
// rather than growing a line per member. A comment that would not fit otherwise keeps only the line counting them
// (ddlBlockBudget.listsMembers). pendingWord names the members still to run
// (presentation.PendingWord), in the count and on their lines alike, and
// runningWord names the members working on it (presentation.RunningWord).
func writeMemberList(sb *strings.Builder, noun presentation.Noun, members []ShardProgressData, pendingWord, runningWord string, budget *ddlBlockBudget) {
	if !presentation.ListsEachPart(len(members)) {
		return
	}
	groups := memberThrottleGroups(members)
	mixed := presentation.MixedThrottleSignals(groups)
	part := func(i int) presentation.Part {
		p := members[i].part()
		p.RunningLabel = runningWord
		return presentation.MarkThrottleSignal(p, mixed)
	}
	c := presentation.CountParts(len(members), func(i int) string { return members[i].Status })
	c.PendingLabel = pendingWord
	c.RunningLabel = runningWord
	c.Throttled = presentation.CountThrottled(groups)
	fmt.Fprintf(sb, "- %s: %d (%s)\n", ui.CapitalizeFirst(noun.Plural), len(members), c.Summary())
	if !budget.listsMembers() {
		return
	}
	for _, line := range presentation.ListParts(len(members), part, noun) {
		if line.Summary != "" {
			fmt.Fprintf(sb, "  - … %s\n", line.Summary)
			continue
		}
		p := part(line.Part)
		fmt.Fprintf(sb, "  - %s %s: %s\n", presentation.PartGlyph(p.Status), ui.CodeSpan(p.Name), presentation.PartDetail(p, pendingWord))
	}
}

// memberThrottleGroups groups the members the throttler holds back by the
// signal each names (presentation.GroupThrottledParts). The groups carry the
// engine's own reasons, which the table's notes escape as they render them
// (writeTableDetails).
func memberThrottleGroups(members []ShardProgressData) []presentation.ThrottleGroup {
	return presentation.GroupThrottledParts(len(members), func(i int) presentation.Part {
		m := members[i]
		return presentation.Part{
			Status: m.Status, PercentComplete: m.PercentComplete, Throttled: m.Throttled,
			ThrottleReason: strings.Join(strings.Fields(m.ThrottleReason), " "),
		}
	})
}

// renderInFlightTable writes a table the engine is working on as every surface
// reads it (presentation.ReadInFlightTable): the bar and label beside the
// table name, its statement, then the detail lines. The build work is the
// apply's, which is what a concurrent index build draws its bar and counters
// from.
func renderInFlightTable(sb *strings.Builder, dialect schema.Dialect, table TableProgressData, work apitypes.BuildWork, budget *ddlBlockBudget) {
	r := presentation.ReadInFlightTable(tableFacts(table, work))
	fmt.Fprintf(sb, "**%s**: %s\n", ui.CodeSpan(table.TableName), r.Headline())
	writeDDLLine(sb, dialect, table.DDL, budget)
	writeTableDetails(sb, r.Details)
}

// tableFacts is what the PR comment knows about a table's change, in the form
// every surface reads it from. A sharded table whose row figures cover only
// the shards that have reported says how many.
func tableFacts(table TableProgressData, work apitypes.BuildWork) presentation.TableFacts {
	reporting := 0
	for _, sh := range table.Shards {
		if sh.RowsTotal > 0 {
			reporting++
		}
	}
	return presentation.TableFacts{
		Status:              table.Status,
		ChangeType:          table.ChangeType,
		IsInstant:           table.IsInstant,
		PercentComplete:     table.PercentComplete,
		RowsCopied:          table.RowsCopied,
		RowsTotal:           table.RowsTotal,
		RowsTotalPlanned:    table.RowsTotalPlanned,
		ETASeconds:          table.ETASeconds,
		EstimatedRows:       table.EstimatedRows,
		EstimatedBytes:      table.EstimatedBytes,
		ChecksumRowsChecked: table.ChecksumRowsChecked,
		ChecksumRowsTotal:   table.ChecksumRowsTotal,
		Throttled:           table.Throttled,
		ThrottleReason:      table.ThrottleReason,
		ThrottleGroups:      memberThrottleGroups(table.Shards),
		BuildWork:           work,
		PlannedShards:       table.PlannedShards,
	}.WithShardCoverage(len(table.Shards), reporting)
}

// writeTableDetails writes a table's detail lines as list items. A note is
// set apart in italics after the info glyph, with its docs link inside the
// span. A note renders like an engine reason: the engine's code spans stay
// code, and the prose around them is escaped, so a delimiter in it cannot end
// the italic span and a mention in it notifies nobody. The note is folded onto
// one line first, so no span can reach a second line and open a block.
func writeTableDetails(sb *strings.Builder, details []presentation.TableDetail) {
	for _, d := range details {
		if !d.Note {
			fmt.Fprintf(sb, "- %s\n", d.Text)
			continue
		}
		text := engineReasonMarkdown(strings.Join(strings.Fields(d.Text), " "))
		if d.DocsURL != "" {
			text += fmt.Sprintf(" ([docs](%s))", d.DocsURL)
		}
		fmt.Fprintf(sb, "- "+glyph.Info+" _%s_\n", text)
	}
}

// tableBegan reports whether the engine began a table's change before it
// settled. A table with rows copied began even where the data carries no
// start signal of its own.
func tableBegan(table TableProgressData) bool {
	return table.Started || copiedRows(table)
}

// copiedRows reports whether a table's row copy made any progress.
func copiedRows(table TableProgressData) bool {
	return table.PercentComplete > 0 || table.RowsCopied > 0
}

// recoveringCopyPercent returns the least-progressed recovering table's copy
// percent as display text, so the recovery summary never overstates how far
// the slowest table has come.
func recoveringCopyPercent(tables []TableProgressData) (string, bool) {
	fraction := 0.0
	text := ""
	found := false
	for _, table := range tables {
		if state.NormalizeTaskStatus(table.Status) != state.Task.Recovering || !ui.RecoveringCopyingRows(table.RowsTotal, table.PercentComplete) {
			continue
		}
		if frac := ui.RowCopyFraction(table.PercentComplete, table.RowsCopied, table.RowsTotal); !found || frac < fraction {
			fraction = frac
			text = ui.FormatRowCopyPercent(table.PercentComplete, table.RowsCopied, table.RowsTotal)
		}
		found = true
	}
	return text, found
}

// renderStoppedTable renders a table in the stopped state.
func renderStoppedTable(sb *strings.Builder, dialect schema.Dialect, table TableProgressData, budget *ddlBlockBudget) {
	switch {
	case table.PercentComplete >= 100:
		bar := ui.ProgressBarStopped(100)
		fmt.Fprintf(sb, "**%s**: %s \u23f9\ufe0f Stopped (was waiting for cutover)\n", ui.CodeSpan(table.TableName), bar)
	case table.PercentComplete > 0 || table.RowsCopied > 0:
		pct := ui.RowCopyDisplayPercent(table.PercentComplete, table.RowsCopied)
		bar := ui.ProgressBarStopped(pct)
		fmt.Fprintf(sb, "**%s**: %s \u23f9\ufe0f Stopped at %s\n", ui.CodeSpan(table.TableName), bar,
			ui.FormatRowCopyPercent(table.PercentComplete, table.RowsCopied, table.RowsTotal))
	default:
		fmt.Fprintf(sb, "**%s**: \u23f9\ufe0f Stopped (not started)\n", ui.CodeSpan(table.TableName))
	}

	writeDDLLine(sb, dialect, table.DDL, budget)

	// Show rows (no ETA) for stopped tables with progress. A copy finished
	// short of its estimate shows the rows it copied, as a running one does.
	if ui.CopyFinishedShortOfEstimate(table.PercentComplete, table.RowsCopied, table.RowsTotal) {
		if line := presentation.FinishedCopyRowsText(table.RowsCopied); line != "" {
			fmt.Fprintf(sb, "- %s\n", line)
		}
	} else if table.RowsTotal > 0 && (table.PercentComplete > 0 || table.RowsCopied > 0) {
		fmt.Fprintf(sb, "- Rows: %s / %s%s\n",
			ui.FormatNumber(ui.ClampRows(table.RowsCopied, table.RowsTotal)),
			ui.FormatNumber(table.RowsTotal),
			ui.FormatTableSizeClause(table.EstimatedBytes))
	}
}

// dialectForEngine maps an apply's engine value to the DDL dialect its
// statements are written in, for display formatting. The engine field on
// comment data carries engine names, database types, and display-cased
// variants ("postgres", "PostgreSQL", "Spirit", "vitess"), so the match is
// case-insensitive and accepts both Postgres spellings; every other value
// drives a MySQL-protocol target. MySQL is also the fallback for an empty
// value — rows that predate the engine field — and for a value outside the
// known set, which warns with the apply identifier: an unset or corrupted
// engine on a Postgres apply renders its DDL under the wrong grammar, and
// that must be triageable from logs. This is a display concern —
// system-schema classification uses schema.DialectForDatabaseType, which
// treats unknown values conservatively.
func dialectForEngine(engine, applyID string) schema.Dialect {
	switch strings.ToLower(strings.TrimSpace(engine)) {
	case storage.EnginePostgres, "postgresql":
		return schema.DialectPostgres
	case storage.EngineSpirit, storage.EnginePlanetScale, storage.EngineStrata,
		storage.DatabaseTypeMySQL, storage.DatabaseTypeVitess, "":
		return schema.DialectMySQL
	}
	slog.Warn("unrecognized engine value on apply comment; DDL will render under the MySQL grammar",
		"engine", engine, "apply_id", applyID)
	return schema.DialectMySQL
}

// writeDDLLine writes the DDL statement as a sql code block below the table
// name, drawing on the comment's shared DDL budget. The statement is laid out
// as it is in the plan comment, its clauses beneath the table name. Each step
// keeps a row of its own here, since each reports its own status.
func writeDDLLine(sb *strings.Builder, dialect schema.Dialect, rawDDL string, budget *ddlBlockBudget) {
	if rawDDL != "" {
		sb.WriteString("\n")
		writeSQLFencedBlock(sb, ddl.FormatDDLForDialect(dialect, rawDDL), budget)
	}
}

// countTablesWithDDL counts the tables whose rendering carries a DDL block, so
// the comment's DDL budget is shared across exactly those blocks.
func countTablesWithDDL(tables []TableProgressData) int {
	count := 0
	for _, table := range tables {
		if table.DDL != "" {
			count++
		}
	}
	return count
}

// writePlannedRows writes the rows line of a table no engine has reported on
// yet (presentation.PlannedRowsText). span names the targets the estimate
// covers when it is summed across several. It writes the size alone when the
// plan sized the table but could not count its rows, and nothing when the plan
// had neither.
func writePlannedRows(sb *strings.Builder, estimatedRows, estimatedBytes *int64, span string) {
	if text := presentation.PlannedRowsText(estimatedRows, estimatedBytes, span); text != "" {
		fmt.Fprintf(sb, "- %s\n", text)
	}
}

// writeRowsAndETA writes a copy's rows line (presentation.RowsLine).
func writeRowsAndETA(sb *strings.Builder, table TableProgressData) {
	if table.RowsTotal <= 0 {
		return
	}
	fmt.Fprintf(sb, "- %s\n", presentation.RowsLine(tableFacts(table, apitypes.BuildWork{})))
}

// writeApplyFooter writes a state-specific footer with the next operator action.
// Most actionable states render a "<label>:" line plus a command. Terminal states
// with no recovery command (a cancelled change cannot be resumed) instead render
// explanatory guidance pointing at the right next step.
func writeApplyFooter(sb *strings.Builder, data ApplyStatusCommentData) {
	if data.InRolloutSection {
		return
	}
	switch data.State {
	case state.Apply.WaitingForDeploy:
		writeCutoverFooterAction(sb, "To deploy:", "this cutover", data.ApplyID, data.Environment, data.Tenant, data.CutoverFreeze)
	case state.Apply.WaitingForCutover:
		if data.DeferCutover {
			writeCutoverFooterAction(sb, "To proceed with cutover:", "this cutover", data.ApplyID, data.Environment, data.Tenant, data.CutoverFreeze)
		} else {
			sb.WriteString("\n---\n\n")
			sb.WriteString("SchemaBot runs the cutover automatically. No action is needed.\n")
		}
	case state.Apply.Recovering:
		sb.WriteString("\n---\n\n")
		if pct, ok := recoveringCopyPercent(data.Tables); ok {
			fmt.Fprintf(sb, "Recovering after restart. Row copy is in progress (%s). Once recovery completes, progress returns to the normal row-copy view.\n", pct)
		} else {
			sb.WriteString("Recovering after restart. Cutover will be available once recovery completes.\n")
		}
	case state.Apply.Running, state.Apply.RunningDegraded,
		state.Apply.CatchingUp, state.Apply.Checksumming, state.Apply.PostChecksum:
		if hasRetryingTable(data.Tables) {
			// The apply is active but a data plane is retrying a failed table
			// on its own; give the operator the same retry guidance a locally
			// parked apply gets.
			writeStopOrCancelFooterAction(sb, data,
				retryInterruptedNote+" To stop retrying:", retryInterruptedNote+" To cancel it:", retryInterruptedNote)
			return
		}
		writeStopOrCancelFooterAction(sb, data, "To stop this schema change:", "To cancel this schema change:", "")
	case state.Apply.PreparingBranch,
		state.Apply.ApplyingBranchChanges,
		state.Apply.ValidatingBranch,
		state.Apply.CreatingDeployRequest,
		state.Apply.ValidatingDeployRequest:
		writeStopOrCancelFooterAction(sb, data, "To stop this schema change:", "To cancel this schema change:", "")
	case state.Apply.FailedRetryable:
		writeStopOrCancelFooterAction(sb, data,
			retryInterruptedNote+" To stop retrying:", retryInterruptedNote+" To cancel it:", retryInterruptedNote)
	case state.Apply.Stopped:
		writeStoppedFooter(sb, data)
	case state.Apply.Cancelled:
		sb.WriteString("\n---\n\n")
		sb.WriteString("This schema change was cancelled and cannot be resumed. Open a new schema change to apply it again.\n")
	case state.Apply.Failed:
		writeFailedFooterAction(sb, data)
	case state.Apply.RevertWindow:
		// Skip-revert (finalize) is the common path, so it leads; revert (undo) follows.
		writeMemberFooterAction(sb, data, "To skip revert and keep changes:", AppendTenantFlag(fmt.Sprintf("schemabot skip-revert %s -e %s", data.ApplyID, data.Environment), data.Tenant))
		fmt.Fprintf(sb, "\nTo revert:\n```\n%s\n```\n", AppendTenantFlag(fmt.Sprintf("schemabot revert %s -e %s", data.ApplyID, data.Environment), data.Tenant))
	case state.Apply.SkippingRevert:
		sb.WriteString("\n---\n\n")
		sb.WriteString("Skip-revert was requested. SchemaBot is closing the revert window and making this schema change permanent. This can no longer be reverted.\n")
	}
}

// writeFooterAction writes a --- separator followed by an action label and command.
func writeFooterAction(sb *strings.Builder, label, command string) {
	sb.WriteString("\n---\n\n")
	fmt.Fprintf(sb, "%s\n```\n%s\n```\n", label, command)
}

// RenderApplySummaryComment renders a final summary comment for a terminal apply state.
// This is posted as a new comment separate from the progress comment, providing a
// concise outcome record with apply ID and table results.
func RenderApplySummaryComment(data ApplyStatusCommentData) string {
	return renderWithinCommentLimit(countTablesWithDDL(data.Tables), applyCommentAppendReserve, func(budget *ddlBlockBudget) string {
		return renderApplySummaryComment(data, budget)
	})
}

func renderApplySummaryComment(data ApplyStatusCommentData, budget *ddlBlockBudget) string {
	defer budget.pointAt(data.storedPlan())()
	var sb strings.Builder

	completedCount, failedCount := countTableOutcomes(data.Tables)
	totalTables := len(data.Tables)

	switch data.State {
	case state.Apply.Completed:
		writeSummaryCompleted(&sb, data, totalTables, budget)
	case state.Apply.Failed:
		writeSummaryFailed(&sb, data, completedCount, failedCount, totalTables, budget)
	case state.Apply.Stopped:
		writeSummaryStopped(&sb, data, completedCount, totalTables, budget)
	case state.Apply.Cancelled:
		writeSummaryCancelled(&sb, data, completedCount, totalTables, budget)
	default:
		writeEnvironmentTitle(&sb, fmt.Sprintf("Schema Change: %s", humanizeState(data.State)), data.Environment)
		writeSummaryMetadata(&sb, data)
	}

	return sb.String()
}

// countTableOutcomes counts completed and failed tables.
func countTableOutcomes(tables []TableProgressData) (completed, failed int) {
	for _, t := range tables {
		switch state.NormalizeTaskStatus(t.Status) {
		case state.Task.Completed:
			if !t.ConstraintsRemoved {
				completed++
			}
		case state.Task.Failed:
			failed++
		}
	}
	return
}

func writeSummaryCompleted(sb *strings.Builder, data ApplyStatusCommentData, totalTables int, budget *ddlBlockBudget) {
	writeApplyHeader(sb, data)
	writeSummaryCompletedMetadata(sb, data)
	// A VSchema update counts as a schema change alongside table changes, so the
	// singular/plural wording reflects the total operation count.
	writeSuccessBlock(sb, completedOutcomeMessage(totalTables+len(data.VSchemaChanges) == 1, data.Rollback))
	writeCompletedSummaryDetails(sb, data, budget)
}

// completedOutcomeMessage is the completed summary's outcome line, shared by
// every apply shape so the terminal vocabulary stays identical.
func completedOutcomeMessage(singular, rollback bool) string {
	if rollback {
		if singular {
			return "Rolled back successfully. The schema change has been reverted."
		}
		return "Rolled back successfully. The schema changes have been reverted."
	}
	if singular {
		return "Applied successfully — your schema change is live!"
	}
	return "Applied successfully — your schema changes are live!"
}

// writeSummaryCompletedMetadata writes a clean metadata line for completed applies.
// Only shows database — environment is already in the title, and apply ID plus
// duration are operational details that add clutter without value for most users.
// A rollout member running a plan its siblings do not also names that plan, the
// record that ties its outcome back to the block it was reviewed as.
func writeSummaryCompletedMetadata(sb *strings.Builder, data ApplyStatusCommentData) {
	if data.PlanID == "" || data.Database == "" {
		writeDBLine(sb, data.Database)
		sb.WriteString("\n")
		return
	}
	parts := appendPlanMetadata([]string{fmt.Sprintf("**Database**: `%s`", data.Database)}, data.PlanID)
	fmt.Fprintf(sb, "%s\n\n", strings.Join(parts, " | "))
}

func writeSummaryFailed(sb *strings.Builder, data ApplyStatusCommentData, completedCount, _, totalTables int, budget *ddlBlockBudget) {
	writeApplyHeader(sb, data)
	writeSummaryMetadata(sb, data)

	if data.ErrorMessage != "" {
		writeErrorBlock(sb, glyph.Failed, data.ErrorMessage)
	}
	writeTablesStoppedAtCutover(sb, data)

	if completedCount > 0 {
		fmt.Fprintf(sb, "\n%d of %d %s completed before failure.\n", completedCount, totalTables, pluralize(progressUnit(data.Tables), totalTables))
	}

	writeSummaryTableList(sb, data, budget)
	writeFailedFooterAction(sb, data)
}

// failedRollbackFooterLabel finishes the undo a failed rollback left part
// way. A new apply of the PR's schema files as they stand would plan the
// change the rollback was undoing again, so the operator first makes the files
// describe the schema they want. The nonce line keeps the directory planned
// when that leaves it equal to the default branch.
const failedRollbackFooterLabel = presentation.RollbackFailedLeftInPlace +
	" Once the failure above is resolved, make this PR's schema files describe the schema you want" +
	" and add or toggle a `# nonce` comment line in the database's `schemabot.yaml` so the directory is still planned." +
	" Push, then run:"

// failedFooterLabel is the label over the command that recovers a failed
// apply: a retry, or for a rollback the steps that finish the undo. rows say
// what the failed apply already changed; nil leaves that out.
func failedFooterLabel(rollback bool, rows []presentation.RetryRow) string {
	if rollback {
		return failedRollbackFooterLabel
	}
	return presentation.RetryLabel(presentation.RetryScope(rows, ui.CodeSpan)) + ":"
}

// retryRows reads the comment's tables for the retry guidance. A table
// whose constraints were removed is not done: its change is not whole.
func retryRows(tables []TableProgressData) []presentation.RetryRow {
	rows := make([]presentation.RetryRow, len(tables))
	for i, t := range tables {
		rows[i] = presentation.RetryRow{
			Namespace:  t.Namespace,
			Table:      t.TableName,
			ChangeType: t.ChangeType,
			Done:       state.NormalizeTaskStatus(t.Status) == state.Task.Completed && !t.ConstraintsRemoved,
		}
	}
	return rows
}

// writeFailedFooterAction writes the command that recovers a failed apply.
func writeFailedFooterAction(sb *strings.Builder, data ApplyStatusCommentData) {
	command := AppendTenantFlag(fmt.Sprintf("schemabot apply -e %s", data.Environment), data.Tenant)
	writeMemberFooterAction(sb, data, failedFooterLabel(data.Rollback, retryRows(data.Tables)), command)
}

// writeTablesStoppedAtCutover explains, under a failed apply's error, the
// tables SchemaBot stopped at the cutover because another table's failure
// meant the cutover could never run, and that applying again resumes them.
func writeTablesStoppedAtCutover(sb *strings.Builder, data ApplyStatusCommentData) {
	if note := data.StoppedAtCutover.Note(presentation.TableNoun, summaryCode); note != "" {
		fmt.Fprintf(sb, "\n> ⏹️ %s\n", note)
	}
}

func writeSummaryStopped(sb *strings.Builder, data ApplyStatusCommentData, completedCount int, totalTables int, budget *ddlBlockBudget) {
	writeApplyHeader(sb, data)
	writeSummaryMetadata(sb, data)

	if completedCount > 0 {
		fmt.Fprintf(sb, "\n%d of %d %s completed before stop.\n", completedCount, totalTables, pluralize(progressUnit(data.Tables), totalTables))
	}

	writeSummaryTableList(sb, data, budget)
	writeStoppedFooter(sb, data)
}

// pausedStartLabel introduces the start command of a stopped apply whose
// engine reported no window to resume.
const pausedStartLabel = "Paused — to resume from where it stopped:"

// writeStoppedFooter writes a stopped apply's footer: the freeze that stopped
// it, then the start command introduced by how long the apply can wait and
// still resume. The comment is not updated while the apply stays stopped, so
// the deadline is given as a time rather than a countdown that would go stale,
// and in UTC, since its readers share no time zone. A comment drawn after the
// deadline says the checkpoint expired.
func writeStoppedFooter(sb *strings.Builder, data ApplyStatusCommentData) {
	writeStoppedByFreeze(sb, data.StoppedByFreeze)
	note := presentation.ReadResumeWindow(data.ResumeWindow, presentation.ResumeWindowClock{Now: NowFunc()})
	command := stoppedNextCommand(note, data.ApplyID, data.Environment, data.Tenant)
	if note.IsZero() {
		writeMemberFooterAction(sb, data, pausedStartLabel, command)
		return
	}
	line := resumeWindowMarkdown(note)
	if data.InRolloutSection {
		// A rollout member's section carries no command: the rollout's own
		// footer offers the one start command for the whole apply.
		fmt.Fprintf(sb, "\n%s\n", line)
		return
	}
	writeFooterAction(sb, line, command)
}

// stoppedNextCommand is the command under a stopped apply: start, which
// resumes it, or a new apply once its checkpoint has expired, since SchemaBot
// refuses the start then and the new apply takes the stopped one's copy over.
func stoppedNextCommand(note presentation.ResumeWindowNote, applyID, environment, tenant string) string {
	if note.Expired {
		return TenantCommand("schemabot apply", environment, tenant)
	}
	return AppendTenantFlag(fmt.Sprintf("schemabot start %s -e %s", applyID, environment), tenant)
}

// resumeWindowMarkdown renders a stopped apply's window to resume as one
// markdown line: the deadline in bold, and the checkpoint linked to the page
// that explains it.
func resumeWindowMarkdown(n presentation.ResumeWindowNote) string {
	return "**" + n.Lead + "**" + n.Before + "[" + n.LinkText + "](" + ui.ResumeWindowDocURL + ")" + n.After
}

// writeSummaryCancelled renders the terminal summary for a cancelled schema
// change. Unlike a stopped change, a cancelled one is permanent (e.g. a
// PlanetScale deploy request that was cancelled), so the summary offers no resume
// command and directs the operator to open a new schema change.
func writeSummaryCancelled(sb *strings.Builder, data ApplyStatusCommentData, completedCount int, totalTables int, budget *ddlBlockBudget) {
	writeApplyHeader(sb, data)
	writeSummaryMetadata(sb, data)

	if data.ErrorMessage != "" {
		writeErrorBlock(sb, glyph.Attention, data.ErrorMessage)
	}

	if completedCount > 0 {
		fmt.Fprintf(sb, "\n%d of %d %s completed before cancellation.\n", completedCount, totalTables, pluralize(progressUnit(data.Tables), totalTables))
	}

	writeSummaryTableList(sb, data, budget)
	if data.InRolloutSection {
		return
	}
	sb.WriteString("\n---\n\n")
	sb.WriteString("This schema change was cancelled and cannot be resumed. Open a new schema change to apply it again.\n")
}

func writeSummaryMetadata(sb *strings.Builder, data ApplyStatusCommentData) {
	// Combine database, apply ID, plan, and duration on one metadata line.
	var parts []string
	parts = append(parts, fmt.Sprintf("**Database**: `%s`", data.Database))
	if data.ApplyID != "" && !data.InRolloutSection {
		parts = append(parts, fmt.Sprintf("**Apply ID**: `%s`", data.ApplyID))
	}
	parts = appendPlanMetadata(parts, data.PlanID)
	if d := durationDisplay(data.StartedAt, data.CompletedAt); d != "" {
		parts = append(parts, fmt.Sprintf("**Duration**: %s", d))
	}
	fmt.Fprintf(sb, "%s\n", strings.Join(parts, " | "))
	if data.InRolloutSection {
		return
	}
	writeAppliedByOrTimestampAt(sb, data.RequestedBy, startedAtDisplay(data.StartedAt, currentTimestamp()))
}

// durationDisplay formats the elapsed time between two RFC3339 timestamps for a
// summary metadata line, or "" when either timestamp is missing or unparseable
// — the duration is decoration, so a bad timestamp drops it rather than failing
// the render.
func durationDisplay(startedAt, completedAt string) string {
	if startedAt == "" || completedAt == "" {
		return ""
	}
	startTime, err1 := time.Parse(time.RFC3339, startedAt)
	endTime, err2 := time.Parse(time.RFC3339, completedAt)
	if err1 != nil || err2 != nil {
		return ""
	}
	if endTime.Before(startTime) {
		return ""
	}
	return ui.FormatHumanDuration(endTime.Sub(startTime))
}

func writeCompletedSummaryDetails(sb *strings.Builder, data ApplyStatusCommentData, budget *ddlBlockBudget) {
	if len(data.Tables) == 0 && len(data.VSchemaChanges) == 0 {
		// No per-operation detail to collapse (e.g. a task-less apply that found
		// no changes). Still surface the Apply ID so the summary stays auditable.
		if data.ApplyID != "" && !data.InRolloutSection {
			fmt.Fprintf(sb, "\n_Apply ID: `%s`_\n", data.ApplyID)
		}
		return
	}

	fmt.Fprintf(sb, "\n<details><summary>%s</summary>\n\n", completedSummaryDetailsLabel(data))
	if data.ApplyID != "" && !data.InRolloutSection {
		fmt.Fprintf(sb, "_Apply ID: `%s`_\n\n", data.ApplyID)
	}
	writeCompletedNamespaceSummary(sb, data)
	if len(data.Tables) > 0 {
		writeSummaryTableListWithOptions(sb, data, false, budget)
	}
	writeVSchemaStatus(sb, data.VSchemaChanges)
	sb.WriteString("</details>\n")
}

func completedSummaryDetailsLabel(data ApplyStatusCommentData) string {
	return applyDetailsLabel(len(data.Tables), progressUnit(data.Tables), len(data.VSchemaChanges))
}

// applyDetailsLabel is the summary line of a completed apply's collapsed
// detail block, shared by every apply shape so a sharded summary and a
// regular one word it the same way: the changes counted in unit ("table" or
// "statement"), then the VSchema updates.
func applyDetailsLabel(changes int, unit string, vschemaUpdates int) string {
	var parts []string
	if changes > 0 {
		parts = append(parts, fmt.Sprintf("%d %s", changes, pluralize(unit, changes)))
	}
	if vschemaUpdates > 0 {
		parts = append(parts, fmt.Sprintf("%d VSchema %s", vschemaUpdates, pluralize("update", vschemaUpdates)))
	}
	return fmt.Sprintf("Apply details (%s)", strings.Join(parts, ", "))
}

type completedNamespaceSummary struct {
	namespace      string
	tableCount     int
	vschemaUpdates int
}

func writeCompletedNamespaceSummary(sb *strings.Builder, data ApplyStatusCommentData) {
	summaries := completedNamespaceSummaries(data)
	if len(summaries) <= 1 {
		return
	}

	// One unit for the whole comment: a per-namespace choice would let one
	// line say "tables" and the next "statements" for the same apply.
	unit := progressUnit(data.Tables)
	sb.WriteString("Applied by namespace:\n\n")
	for _, summary := range summaries {
		var parts []string
		if summary.tableCount > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", summary.tableCount, pluralize(unit, summary.tableCount)))
		}
		if summary.vschemaUpdates > 0 {
			parts = append(parts, fmt.Sprintf("%d VSchema %s", summary.vschemaUpdates, pluralize("update", summary.vschemaUpdates)))
		}
		fmt.Fprintf(sb, "- %s: %s\n", ui.CodeSpan(summary.namespace), strings.Join(parts, ", "))
	}
	sb.WriteString("\n")
}

func completedNamespaceSummaries(data ApplyStatusCommentData) []completedNamespaceSummary {
	seen := make(map[string]int)
	var summaries []completedNamespaceSummary
	for _, table := range data.Tables {
		namespace := displayNamespace(table.Namespace, data.Database)
		idx, ok := seen[namespace]
		if !ok {
			idx = len(summaries)
			seen[namespace] = idx
			summaries = append(summaries, completedNamespaceSummary{namespace: namespace})
		}
		summaries[idx].tableCount++
	}
	for _, change := range data.VSchemaChanges {
		namespace := displayNamespace(change.Namespace, data.Database)
		idx, ok := seen[namespace]
		if !ok {
			idx = len(summaries)
			seen[namespace] = idx
			summaries = append(summaries, completedNamespaceSummary{namespace: namespace})
		}
		summaries[idx].vschemaUpdates++
	}
	return summaries
}

func displayNamespace(namespace, database string) string {
	if namespace == "" || namespace == "default" {
		return database
	}
	return namespace
}

// writeSummaryTableList writes table outcomes with inline DDL, grouped by namespace.
// Failed/stopped tables are listed first within each group.
// For 6+ tables, each namespace group is collapsible.
func writeSummaryTableList(sb *strings.Builder, data ApplyStatusCommentData, budget *ddlBlockBudget) {
	writeSummaryTableListWithOptions(sb, data, true, budget)
}

func writeSummaryTableListWithOptions(sb *strings.Builder, data ApplyStatusCommentData, collapseNamespaceGroups bool, budget *ddlBlockBudget) {
	if len(data.Tables) == 0 {
		return
	}

	dialect := dialectForEngine(data.Engine, data.ApplyID)
	applyFailed := state.IsState(data.State, state.Apply.Failed)

	// What went wrong leads, then what landed, then what never ran — and a
	// table's rows stay together so the reader meets each table once.
	ordered := sortRowsByTable(data.Tables, summaryStatePriority)

	// Group by namespace
	type nsGroup struct {
		namespace string
		tables    []TableProgressData
	}
	var groups []nsGroup
	seen := make(map[string]int)
	for _, t := range ordered {
		ns := t.Namespace
		if idx, ok := seen[ns]; ok {
			groups[idx].tables = append(groups[idx].tables, t)
		} else {
			seen[ns] = len(groups)
			groups = append(groups, nsGroup{namespace: ns, tables: []TableProgressData{t}})
		}
	}

	collapsed := collapseNamespaceGroups && len(data.Tables) > 5
	// Collapsed group headers count in the comment-wide unit, not a per-group
	// one, so a group of distinct tables next to a multi-statement group does
	// not read "3 tables" above "3 statements" for the same apply.
	unit := progressUnit(data.Tables)
	// On an unsuccessful apply, each completed table is labeled so the reader
	// can tell which tables made it before the failure/stop/cancellation.
	labelCompleted := !state.IsState(data.State, state.Apply.Completed)
	// Per-namespace status emojis only carry information when outcomes differ
	// across namespaces (some failed, some succeeded). When every namespace
	// succeeded, the repeated ✅ is noise, so the headers omit the emoji.
	showGroupEmoji := false
	for _, g := range groups {
		if groupStateEmoji(g.tables) != "✅" {
			showGroupEmoji = true
			break
		}
	}
	// Skip namespace header when there's only one group and it's "default" or
	// matches the database name — the header is redundant with the metadata line.
	singleGroup := len(groups) == 1
	for _, g := range groups {
		skipHeader := singleGroup && (g.namespace == "" || g.namespace == "default" || g.namespace == data.Database)
		groupCollapsed := collapsed && !skipHeader

		if !skipHeader {
			header := g.namespace
			if header == "" || header == "default" {
				header = data.Database
			}

			emojiPrefix := ""
			if showGroupEmoji {
				emojiPrefix = groupStateEmoji(g.tables) + " "
			}

			if groupCollapsed {
				sb.WriteString("\n<details><summary>")
				fmt.Fprintf(sb, "%s<strong>%s</strong> (%d %s)</summary>\n\n", emojiPrefix, header, len(g.tables), pluralize(unit, len(g.tables)))
			} else {
				fmt.Fprintf(sb, "\n### %s%s\n\n", emojiPrefix, header)
			}
		} else {
			sb.WriteString("\n")
		}

		// A table's rows stay together, so a heading the previous row already
		// wrote is not repeated over each of the table's statements.
		previous := ""
		for _, t := range g.tables {
			heading := summaryTableHeading(t, labelCompleted, applyFailed)
			if heading != previous {
				sb.WriteString(heading)
			}
			previous = heading
			writeSummaryTableDDL(sb, dialect, t, budget)
		}

		if groupCollapsed {
			sb.WriteString("</details>\n")
		}
	}
}

// groupStateEmoji returns the aggregate emoji for a group of tables.
func groupStateEmoji(tables []TableProgressData) string {
	states := make(map[string]bool)
	for _, t := range tables {
		states[state.NormalizeTaskStatus(t.Status)] = true
	}

	if states[state.Task.Failed] {
		return glyph.Failed
	}
	if states[state.Task.Reverted] {
		return "↩️"
	}
	if states[state.Task.Stopped] {
		return "⏹️"
	}
	if states[state.Task.Cancelled] && !states[state.Task.Completed] {
		return "🚫"
	}
	return "✅"
}

// summaryTableHeading is a table row's heading: its name with a text outcome
// label. No emoji — the header carries the group state. labelCompleted
// controls whether completed tables get a label too: on a summary for an
// unsuccessful apply, each row must answer "did this table make it?", so
// completed tables are labeled explicitly. On a successful apply the header
// already says every table completed, so the label would be noise.
func summaryTableHeading(t TableProgressData, labelCompleted, applyFailed bool) string {
	normalized := state.NormalizeTaskStatus(t.Status)

	switch normalized {
	case state.Task.Completed:
		if t.ConstraintsRemoved {
			return fmt.Sprintf("**%s** — %s\n", ui.CodeSpan(t.TableName), presentation.ConstraintsRemovedLabel)
		}
		if labelCompleted {
			return fmt.Sprintf("**%s** — Completed\n", ui.CodeSpan(t.TableName))
		}
		return fmt.Sprintf("**%s**\n", ui.CodeSpan(t.TableName))
	case state.Task.Failed:
		label := "Failed"
		if t.PercentComplete > 0 || t.RowsCopied > 0 {
			label = fmt.Sprintf("Failed at %s", ui.FormatRowCopyPercent(t.PercentComplete, t.RowsCopied, t.RowsTotal))
		}
		return fmt.Sprintf("**%s** — %s\n", ui.CodeSpan(t.TableName), label)
	case state.Task.Stopped:
		label := "Stopped"
		if t.PercentComplete > 0 || t.RowsCopied > 0 {
			label = fmt.Sprintf("Stopped at %s", ui.FormatRowCopyPercent(t.PercentComplete, t.RowsCopied, t.RowsTotal))
		}
		return fmt.Sprintf("**%s** — %s\n", ui.CodeSpan(t.TableName), label)
	case state.Task.Reverted:
		return fmt.Sprintf("**%s** — Reverted\n", ui.CodeSpan(t.TableName))
	case state.Task.Cancelled:
		return fmt.Sprintf("**%s** — %s\n", ui.CodeSpan(t.TableName), presentation.ReadCancelledTask(tableFacts(t, apitypes.BuildWork{}), tableBegan(t), applyFailed).Label)
	default:
		// Unknown or in-flight statuses still get a visible label — a bare
		// table name reads as success, which is wrong for anything but
		// completed.
		return fmt.Sprintf("**%s** — %s\n", ui.CodeSpan(t.TableName), taskOutcomeLabel(normalized))
	}
}

// writeSummaryTableDDL writes a table row's statement under its heading.
func writeSummaryTableDDL(sb *strings.Builder, dialect schema.Dialect, t TableProgressData, budget *ddlBlockBudget) {
	if t.DDL != "" {
		writeSQLFencedBlock(sb, ddl.FormatDDLForDialect(dialect, t.DDL), budget)
	}
	sb.WriteString(quarantineNote(t.Quarantine))
	sb.WriteString("\n")
}

// taskOutcomeLabel says where a table was left when the apply stopped running.
// Most states read correctly once humanized, but three do not: two are internal
// vocabulary the operator never sees elsewhere, and revert_window hides the fact
// an operator most needs from a terminal record, that the change is already
// applied and only the window is still open. Those get an explicit label; every
// other state keeps the humanized constant this file uses by default.
func taskOutcomeLabel(normalized string) string {
	switch normalized {
	case state.Task.RevertWindow:
		return "Completed (revert window open)"
	case state.Task.PostChecksum:
		return "Data verified, cutover not run"
	case state.Task.FailedRetryable:
		return "Interrupted"
	}
	return humanizeState(normalized)
}

// ApplyStatusFromProgress converts a ProgressResponse to ApplyStatusCommentData.
func ApplyStatusFromProgress(resp *apitypes.ProgressResponse, requestedBy string) ApplyStatusCommentData {
	data := ApplyStatusCommentData{
		Database:     resp.Database,
		Environment:  resp.Environment,
		RequestedBy:  requestedBy,
		State:        state.NormalizeState(resp.State),
		Engine:       resp.Engine,
		ApplyID:      resp.ApplyID,
		ErrorMessage: resp.ErrorMessage,
		StartedAt:    resp.StartedAt,
		CompletedAt:  resp.CompletedAt,
		DeferCutover: resp.Options["defer_cutover"] == "true",
		SkipRevert:   resp.Options["skip_revert"] == "true",
	}
	data.RevertExpiresAt = resp.Metadata["revert_expires_at"]
	if window, err := apitypes.ParseResumeWindow(resp.Metadata); err != nil {
		slog.Warn("progress comment omits the resume window because the progress metadata is malformed", "apply_id", resp.ApplyID, "error", err)
	} else {
		data.ResumeWindow = window
	}
	if step, err := apitypes.ParseProgressStep(resp.Metadata); err != nil {
		slog.Warn("progress comment omits the statement position because the progress metadata is malformed", "apply_id", resp.ApplyID, "error", err)
	} else {
		data.Step, data.StepsTotal, data.Statement = step.Step, step.StepsTotal, step.Statement
	}
	work, err := apitypes.ParseBuildWork(resp.Metadata)
	if err != nil {
		slog.Warn("progress comment omits part of the build work because the progress metadata is malformed", "apply_id", resp.ApplyID, "error", err)
	}
	data.BuildWork = work

	if changes, err := apitypes.ParseVSchemaChanges(resp.Metadata); err != nil {
		slog.Warn("failed to parse VSchema changes from progress metadata", "apply_id", resp.ApplyID, "error", err)
	} else {
		data.VSchemaChanges = changes
	}

	shardedRows := make([]presentation.ShardedTableRow, len(resp.Tables))
	for i, t := range resp.Tables {
		shardedRows[i] = presentation.ProgressTableRow(t, state.NormalizeState(t.Status))
	}
	shownStatuses := presentation.ShardedTableStatuses(shardedRows)
	for i, t := range resp.Tables {
		if t.TableName == "" {
			continue
		}
		row := TableProgressFromResponse(t)
		row.Status = shownStatuses[i]
		row.Shards = shardProgressFromResponse(t.Shards)
		rows, err := RowsPerStatement(resp.DatabaseType, t.TableName, row)
		if err != nil {
			slog.Warn("progress comment renders a table as one row: its DDL could not be read as one row per statement",
				"apply_id", resp.ApplyID, "table", t.TableName, "error", err)
			rows = []TableProgressData{row}
		}
		data.Tables = append(data.Tables, rows...)
	}

	return data
}

// RowsPerStatement expands one step's row into one row per statement when
// the step is a set of new objects run as one transaction, as
// presentation.StepStatements reads it, and returns the row alone otherwise,
// or when the row carries shards. table is the step's own table. Every row
// carries the step's state, since the statements commit or roll back
// together. The step's progress, error and shards stay on the row for its own
// table, which the apply's error names, and the other rows are marked as
// continuing the step, so they render once. The CLI splits its rows from the
// same reading.
func RowsPerStatement(databaseType, table string, row TableProgressData) ([]TableProgressData, error) {
	if len(row.Shards) > 0 {
		return []TableProgressData{row}, nil
	}
	stmts, err := presentation.StepStatements(databaseType, table, row.DDL)
	if err != nil {
		return nil, err
	}
	if stmts == nil {
		return []TableProgressData{row}, nil
	}
	rows := make([]TableProgressData, 0, len(stmts))
	for _, stmt := range stmts {
		r := row
		if !stmt.CarriesStep {
			r = TableProgressData{
				Namespace:     row.Namespace,
				Status:        row.Status,
				IsInstant:     row.IsInstant,
				Started:       row.Started,
				ContinuesStep: true,
			}
		}
		r.TableName, r.DDL, r.ChangeType = stmt.Object, stmt.DDL, stmt.ChangeType
		rows = append(rows, r)
	}
	return rows, nil
}

// shardProgressFromResponse is a table's per-shard progress as the progress
// API reports it.
func shardProgressFromResponse(shards []*apitypes.ShardProgressResponse) []ShardProgressData {
	if len(shards) == 0 {
		return nil
	}
	out := make([]ShardProgressData, 0, len(shards))
	for _, sh := range shards {
		out = append(out, ShardProgressData{
			Shard:               sh.Shard,
			Status:              state.NormalizeTaskStatus(sh.Status),
			PercentComplete:     int(sh.PercentComplete),
			RowsCopied:          sh.RowsCopied,
			RowsTotal:           sh.RowsTotal,
			ChecksumRowsChecked: sh.ChecksumRowsChecked,
			ChecksumRowsTotal:   sh.ChecksumRowsTotal,
			Throttled:           sh.Throttled,
			ThrottleReason:      sh.ThrottleReason,
		})
	}
	return out
}
