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
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
)

// ShardedApplyData is the input to the sharded-apply comment: an apply that fans
// out across the shards of one or more keyspaces within one deployment. Its unit
// of work is one operation per (shard, table). Each keyspace renders as
// per-table rollup lines, each followed by the table's DDL; per-shard status
// tables are exception detail, appearing only when the keyspace
// needs shard-level attention (see writeShardKeyspaceSections), grouped by
// change signature when shards diverge so a divergent apply shows which shards
// moved together. This is distinct from the multi-deployment comment, whose unit
// is the deployment.
type ShardedApplyData struct {
	// State is the aggregate apply state (state.Apply.*), driving the headline.
	State string

	Environment string
	Database    string
	ApplyID     string
	RequestedBy string
	StartedAt   string
	CompletedAt string

	// StoppedByFreeze names the freeze that stopped the apply, nil when an
	// operator stopped it or it is not stopped.
	StoppedByFreeze *apitypes.FreezeStopRef

	// ErrorMessage is the failure cause to surface when the apply failed
	// without any shard in a failure state: the apply-level error when the
	// apply row carries one, otherwise a failed finalizer's operation-scoped
	// error — a failure outside shard work (e.g. a finalizer) leaves no
	// failed shard row to carry the cause.
	ErrorMessage string

	// FailedFinalizer is the first keyspace finalizer in a failure state, nil
	// when none is. The failure callout names its keyspace in every apply
	// state, because the error text need not name it and a finalizer can fail
	// while other keyspaces' shards keep running.
	FailedFinalizer *FinalizerFailure

	// Keyspaces is the per-keyspace shard rollup in resolved order: each entry
	// renders its own keyspace section, and together they drive the
	// cross-keyspace count histogram and the first-failure callout.
	Keyspaces []ShardedKeyspace

	// VSchemaChanges holds per-keyspace VSchema application state, derived from
	// the apply's finalizer operations rather than engine display metadata. Each
	// entry renders in the shared VSchema section and counts toward the outcome
	// line's grammar. Diff carries the stored plan's rendered VSchema diff —
	// the change the operator approved at plan time — and the section omits it
	// when the stored plan carries none.
	VSchemaChanges []apitypes.VSchemaChange

	// Tenant is the deployment's tenant identity, appended as --tenant to every
	// pasteable command hint so copied commands address this deployment in
	// tenant mode. Empty on single-tenant deployments, leaving hints unchanged.
	Tenant string

	// Rollback reports whether this apply reverts a previously applied schema
	// change (the apply's durable rollback option). It switches the headline
	// vocabulary from "apply" to "rollback", matching the single-deployment
	// comment.
	Rollback bool

	// MaxOperationsAtOnce is how many of the apply's operations SchemaBot runs
	// at once (max_drivers_per_apply). While the apply runs, the Shards line
	// states it whenever more unfinished operations compete for a slot than
	// that, so shards queued behind it read as waiting their turn. Zero leaves
	// it unstated.
	MaxOperationsAtOnce int
	// UpdateCadence is the longest a change waits before it reaches this
	// comment, shown beside the "Last updated" footer. Zero renders no note.
	UpdateCadence time.Duration
}

// ShardedKeyspace is one keyspace's slice of a sharded apply: its tables in
// resolved order, each aggregated across the keyspace's shards, plus the
// per-shard rollup and the (shard, table) cells behind them.
type ShardedKeyspace struct {
	Keyspace string

	// Tables is the keyspace's per-table rollup in resolved order — the unit the
	// section renders. Each entry carries the table's aggregate state and its
	// per-shard breakdown for the compact shard summary line.
	Tables []ShardedTableStatus

	// Shards is the keyspace's per-shard rollup in resolved order: one entry per
	// shard with its aggregate state. It drives the cross-keyspace histogram and
	// first-failure callout always, and the section's per-shard status rows when
	// the keyspace needs shard detail (a failure or divergent shards).
	Shards []ShardStatus

	// Cells is one entry per (shard, table) operation — the unit that carries the
	// DDL and defines a shard's change signature for grouping.
	Cells []ShardCell
}

// ShardedTableStatus is one table's rollup within a keyspace: the aggregate
// state across the keyspace's shards (the most attention-worthy shard's state,
// in canonical task vocabulary) and the per-shard breakdown feeding the compact
// shard summary line.
type ShardedTableStatus struct {
	Table string

	// Quarantine is what the table's DROP kept in pending drops across its
	// shards, nil when it kept nothing; the note under its statement says so.
	Quarantine *QuarantinedCopy

	// Status is the table's aggregate state in canonical task vocabulary.
	Status string

	// RowsCopied/RowsTotal/ETASeconds aggregate the shards' live copy figures:
	// rows summed across the shards that have reported, ETA when the slowest
	// of them finishes (presentation.ShardedTableETA). They drive the
	// progress bar and rows line while the table copies;
	// zero totals fall back to the state-word rendering. The totals grow as
	// dispatch waves start their shards' copies, so ShardsReporting says how
	// many shards the figures cover and both the headline and the rows line
	// disclose partial coverage rather than passing a wave's fraction off as
	// the table's.
	RowsCopied int64
	RowsTotal  int64
	ETASeconds int64

	// ShardsReporting is the number of shards whose engine has reported row
	// figures — the shards the copy aggregates above cover. While it is below
	// len(Shards), the totals describe only the started waves: the headline
	// and rows line name the coverage and the ETA renders as a floor (the
	// unstarted shards can only add rows and time).
	ShardsReporting int

	// RowsTotalPlanned marks a RowsTotal that also counts the plan's estimate
	// for every shard still to copy that has not reported a total
	// (presentation.RollUpShardedTable), so the bar and rows line span the
	// whole table and read the total as approximate.
	RowsTotalPlanned bool

	// Throttled reports that the engine's throttler is pausing at least one
	// of the table's shards still at work, and ThrottleReason names the
	// signal (presentation.RollUpShardedTable). The copying table then reads
	// as throttled, as it does in the CLI.
	Throttled      bool
	ThrottleReason string

	// EstimatedBytes is the table's on-disk size when it was planned, summed
	// across its shards, shown beside the copy progress so the operator sees
	// the scale of the copy. Nil when no estimate is known, which omits it.
	EstimatedBytes *int64

	// PlannedShards is how many shards EstimatedBytes was summed over, from
	// the plan. It can exceed len(Shards) while dispatch is still attaching the
	// table's shard operations, so the size line names it rather than the
	// shards attached so far. Zero when the plan does not record it.
	PlannedShards int

	// CopiesNoRows is true when the table's change copies no rows
	// (presentation.ChangeCopiesRows), so a running table reads as applying
	// rather than as copying rows.
	CopiesNoRows bool

	// Shards is the per-shard state (and percent while copying) in resolved
	// order, rendered as the compact one-line summary while the table is in
	// flight.
	Shards []ShardProgressData
}

// ShardStatus is one shard's aggregate status. Emoji/Label come from the same
// per-operation projection the multi-deployment comment uses, so the vocabulary
// is identical; only the unit (shard vs deployment) differs.
type ShardStatus struct {
	Shard string
	Emoji string
	Label string
	State string
	Error string
	// StoppedAtCutover is true for a shard SchemaBot stopped at the cutover
	// because EndedBy, another shard, failed. Its State reads failed, but the
	// failure it names is EndedBy's.
	StoppedAtCutover bool
	EndedBy          string
	// Landed is true once every table change the shard runs has landed.
	// State names only the shard's most attention-worthy operation, which
	// can be a landed one while another table's change on the shard is
	// still queued.
	Landed bool
	// CompetesForSlot is true while the shard holds one of the apply's
	// operation slots or is queued for one
	// (presentation.PresentationState.CompetesForSlot). A shard waiting on
	// another member, halted, or paused is not held back by the limit, so its
	// operations do not count toward it.
	CompetesForSlot bool
	// Presentation is the shard's derived presentation state
	// (presentation.DeriveShards), which the status line reads to tell a
	// retrying apply whose other shards still work from one that has stalled.
	Presentation presentation.PresentationState
}

// ShardCell is one (shard, table) operation: the statements that table runs
// on that shard, in task order. Cells with the same (table, statements) set
// across shards group those shards together, and the statements render under
// the table's rollup line.
type ShardCell struct {
	Shard      string
	Table      string
	Statements []string
}

// ShardChange is one table's DDL within a group. It defines the group's change
// signature so shards that apply the same change are grouped together; the
// statements themselves render under the table's rollup line.
type ShardChange struct {
	Table string
	DDL   string
}

// shardGroup is a set of shards that share an identical change signature, with
// the changes they all apply.
type shardGroup struct {
	Shards  []ShardStatus
	Changes []ShardChange
}

// RenderShardedApplyComment renders the PR comment for a sharded apply: the
// shared apply header and metadata, a per-shard count histogram across every
// keyspace, the first failed shard's error lifted to the top, then a section
// per keyspace with its per-table rollup lines, adding per-shard status tables
// (grouped by change signature when shards diverge) only where a keyspace
// needs shard detail. Each table's DDL follows its rollup line, as in the
// single-deployment comment, taking the room the rest of the comment leaves.
func RenderShardedApplyComment(data ShardedApplyData) string {
	renderedAt := currentTimestamp()
	formatter := newShardedDDLFormatter(data.ApplyID)
	return renderWithinCommentLimit(countShardedDDLBlocks(data.Keyspaces), applyCommentAppendReserve, func(budget *ddlBlockBudget) string {
		return renderShardedApplyComment(data, renderedAt, formatter, budget)
	})
}

func renderShardedApplyComment(data ShardedApplyData, renderedAt string, formatter *shardedDDLFormatter, budget *ddlBlockBudget) string {
	var sb strings.Builder

	writeApplyStatusHeader(&sb, ApplyStatusCommentData{State: data.State, Environment: data.Environment, Rollback: data.Rollback})
	writeShardedMetadata(&sb, data, renderedAt)
	writeShardedStatusLine(&sb, data)
	if state.IsState(data.State, state.Apply.Pending) {
		sb.WriteString("\n" + queuedApplyExplanation + "\n")
	}

	writeShardCounts(&sb, data)
	writeShardedFailure(&sb, data)
	writeShardsStoppedAtCutover(&sb, data)
	writeShardKeyspaceSections(&sb, data, formatter, budget)

	writeShardedFooter(&sb, data)
	if !state.IsTerminalApplyState(data.State) {
		writeLastUpdatedFooter(&sb, renderedAt, data.UpdateCadence)
	}
	return sb.String()
}

// RenderShardedApplySummaryComment renders the final summary PR comment for a
// terminal sharded apply — the shard-unit analogue of RenderApplySummaryComment.
// It leads with the state-specific verdict header and outcome line every other
// apply shape's summary shares, then carries the same shard rollup the status
// comment shows: counts, first failure, and per-table rollup lines, with
// per-shard status tables wherever a keyspace's outcome needs shard detail —
// a failure, divergent change signatures, or divergent shard outcomes. Each
// table's DDL follows its rollup line, as in the status comment.
func RenderShardedApplySummaryComment(data ShardedApplyData) string {
	formatter := newShardedDDLFormatter(data.ApplyID)
	return renderWithinCommentLimit(countShardedDDLBlocks(data.Keyspaces), applyCommentAppendReserve, func(budget *ddlBlockBudget) string {
		return renderShardedApplySummaryComment(data, formatter, budget)
	})
}

func renderShardedApplySummaryComment(data ShardedApplyData, formatter *shardedDDLFormatter, budget *ddlBlockBudget) string {
	var sb strings.Builder

	writeApplyHeader(&sb, ApplyStatusCommentData{State: data.State, Environment: data.Environment, Rollback: data.Rollback})
	writeShardedSummaryMetadata(&sb, data)
	if state.IsState(data.State, state.Apply.Completed) {
		writeSuccessBlock(&sb, completedOutcomeMessage(shardedChangeIsSingular(data), data.Rollback))
	}
	writeShardCounts(&sb, data)
	writeShardedFailure(&sb, data)
	writeShardsStoppedAtCutover(&sb, data)
	writeShardedSummaryDetails(&sb, data, formatter, budget)
	writeShardedFooter(&sb, data)
	return sb.String()
}

// writeShardedSummaryDetails writes the summary's keyspace, table, and VSchema
// detail. A completed apply folds it into a collapsed block worded the same
// as the regular summary's, so the outcome, shard counts, and timing above
// it are what the reader sees first. Any other terminal state leaves it open,
// since the reader needs it to see which shard or table to look at.
func writeShardedSummaryDetails(sb *strings.Builder, data ShardedApplyData, formatter *shardedDDLFormatter, budget *ddlBlockBudget) {
	tables := shardedTableCount(data)
	collapse := state.IsState(data.State, state.Apply.Completed) && tables+len(data.VSchemaChanges) > 0
	if collapse {
		fmt.Fprintf(sb, "\n<details><summary>%s</summary>\n", applyDetailsLabel(tables, "table", len(data.VSchemaChanges)))
	}
	writeShardKeyspaceSections(sb, data, formatter, budget)
	if collapse {
		sb.WriteString("\n</details>\n")
	}
}

// shardPresentations is every shard's presentation state across keyspaces,
// or nil when every keyspace runs on its only, full-range shard. The CLI
// counts shards only for an apply with a ranged shard, so both surfaces read
// the same apply the same way.
func shardPresentations(keyspaces []ShardedKeyspace) []presentation.PresentationState {
	shards := allShardStatuses(keyspaces)
	if !slices.ContainsFunc(shards, func(s ShardStatus) bool { return s.Shard != state.FullKeyRangeShard }) {
		return nil
	}
	out := make([]presentation.PresentationState, len(shards))
	for i, s := range shards {
		out[i] = s.Presentation
	}
	return out
}

// allShardStatuses flattens every keyspace's shards in resolved order, feeding
// the rollup elements that span keyspaces — the count histogram and the
// first-failure callout.
func allShardStatuses(keyspaces []ShardedKeyspace) []ShardStatus {
	var out []ShardStatus
	for _, ks := range keyspaces {
		out = append(out, ks.Shards...)
	}
	return out
}

// shardedChangeIsSingular reports whether the apply lands exactly one change —
// one keyspace table's DDL across the shards, or one VSchema update — driving
// the outcome line's singular/plural wording. Distinct (keyspace, table) pairs
// and VSchema changes each count as one change; an apply with neither reads as
// plural, since the shard count alone does not prove a single change.
func shardedChangeIsSingular(data ShardedApplyData) bool {
	return shardedTableCount(data)+len(data.VSchemaChanges) == 1
}

// shardedTableCount counts the distinct keyspace tables a sharded apply
// changes, each once however many shards run its DDL.
func shardedTableCount(data ShardedApplyData) int {
	tables := make(map[string]struct{})
	for _, ks := range data.Keyspaces {
		for _, c := range ks.Cells {
			tables[tableKey(ks.Keyspace, c.Table)] = struct{}{}
		}
	}
	return len(tables)
}

// writeShardedStatusLine writes the status comment's at-a-glance line: the
// apply's display state and how many of the plan's changes have landed. A
// change is one (keyspace, table) unit or one VSchema update, matching the
// plan comment's arithmetic. Omitted when no keyspace carries a table rollup —
// without per-table aggregates the fraction would read 0 regardless of real
// progress.
func writeShardedStatusLine(sb *strings.Builder, data ShardedApplyData) {
	hasTables := false
	for _, ks := range data.Keyspaces {
		if len(ks.Tables) > 0 {
			hasTables = true
			break
		}
	}
	if !hasTables {
		return
	}
	applied, total := shardedChangeFraction(data)
	word := applyStatusDetail(data.State)
	if label := presentation.PartlyRetryingLabel(data.State, shardPresentations(data.Keyspaces)); label != "" {
		word = label
	}
	if data.Rollback && state.IsState(data.State, state.Apply.Completed) {
		word = "Rolled Back"
	}
	noun := "changes"
	if total == 1 {
		noun = "change"
	}
	verb := "applied"
	if data.Rollback {
		verb = "rolled back"
	}
	fmt.Fprintf(sb, "\n**Status**: %s · %d of %d %s %s%s\n", word, applied, total, noun, verb, shardsLandedSuffix(data))
}

// shardsLandedSuffix qualifies the status line while the apply's changes have
// landed on some shards but not all: a change counts only once it has landed
// on every shard, so without it an apply most of the way through would read as
// not started. Rolled back applies and applies with only one shard need none.
func shardsLandedSuffix(data ShardedApplyData) string {
	if data.Rollback {
		return ""
	}
	landed, total := 0, 0
	for _, ks := range data.Keyspaces {
		for _, sh := range ks.Shards {
			total++
			if sh.Landed {
				landed++
			}
		}
	}
	if total < 2 || landed == 0 || landed == total {
		return ""
	}
	return fmt.Sprintf(" (done on %d of %d shards)", landed, total)
}

// shardedChangeFraction counts the apply's changes and how many have landed. A
// change is one (keyspace, table) unit or one VSchema update.
func shardedChangeFraction(data ShardedApplyData) (applied, total int) {
	for _, ks := range data.Keyspaces {
		for _, t := range ks.Tables {
			total++
			if shardedTableChangeLanded(t) {
				applied++
			}
		}
	}
	for _, v := range data.VSchemaChanges {
		total++
		if v.Status == "applied" {
			applied++
		}
	}
	return applied, total
}

// shardedTableChangeLanded reports whether a table's DDL has landed on every
// shard: each one completed or holding in its revert window. The aggregate
// status alone cannot prove this — it surfaces the most attention-worthy
// shard, and a revert-window aggregate can sit above shards whose dispatch
// wave has not started. Without per-shard statuses the aggregate is all there
// is, so it decides.
func shardedTableChangeLanded(t ShardedTableStatus) bool {
	if len(t.Shards) == 0 {
		return shardChangeLanded(t.Status)
	}
	return landedShardCount(t.Shards) == len(t.Shards)
}

// shardChangeLanded reports whether one shard's status means the table's DDL is
// in place on that shard: completed, or applied and holding in its revert
// window.
func shardChangeLanded(status string) bool {
	normalized := state.NormalizeTaskStatus(status)
	return normalized == state.Task.Completed || normalized == state.Task.RevertWindow
}

// landedShardCount counts the shards where the table's change has landed.
func landedShardCount(shards []ShardProgressData) int {
	n := 0
	for _, sh := range shards {
		if shardChangeLanded(sh.Status) {
			n++
		}
	}
	return n
}

// shardProgressStatuses is each shard's task status for the table.
func shardProgressStatuses(shards []ShardProgressData) []string {
	statuses := make([]string, len(shards))
	for i, sh := range shards {
		statuses[i] = sh.Status
	}
	return statuses
}

// writeShardedSummaryMetadata writes the terminal metadata line — database,
// engine type, apply ID, and duration when both timestamps are known — followed
// by the attribution line: the sharded analogue of writeSummaryMetadata.
func writeShardedSummaryMetadata(sb *strings.Builder, data ShardedApplyData) {
	parts := []string{
		fmt.Sprintf("**Database**: `%s`", data.Database),
		"**Type**: `Strata`",
		fmt.Sprintf("**Apply ID**: `%s`", data.ApplyID),
	}
	if d := durationDisplay(data.StartedAt, data.CompletedAt); d != "" {
		parts = append(parts, fmt.Sprintf("**Duration**: %s", d))
	}
	fmt.Fprintf(sb, "%s\n", strings.Join(parts, " | "))
	writeAppliedByOrTimestampAt(sb, data.RequestedBy, startedAtDisplay(data.StartedAt, currentTimestamp()))
}

// writeShardKeyspaceSections writes one section per keyspace: its heading and
// its per-table rollup lines, each with the compact shard summary while in
// flight, and its DDL (see writeShardedTableDDL).
// Per-shard status tables are exception detail — they render only when the
// keyspace needs them: a shard failure anywhere in the apply (the failed shard
// and its halted siblings need naming, and a halted sibling can sit in another
// keyspace, whose rows carry the attribution), shards that diverge by change
// signature (which shards moved together is invisible at the table level),
// divergent shard outcomes (the split the operator reconciles shard by shard),
// or a keyspace carrying no table rollup to stand in for them.
// Each keyspace's VSchema change follows its tables; a VSchema change for a
// keyspace with no section renders after the last keyspace.
func writeShardKeyspaceSections(sb *strings.Builder, data ShardedApplyData, formatter *shardedDDLFormatter, budget *ddlBlockBudget) {
	keyspaces := data.Keyspaces
	applyHasShardFailure := false
	for _, ks := range keyspaces {
		if keyspaceHasShardFailure(ks.Shards) {
			applyHasShardFailure = true
			break
		}
	}
	vschemaChanges := make(map[string]apitypes.VSchemaChange, len(data.VSchemaChanges))
	for _, c := range data.VSchemaChanges {
		vschemaChanges[c.Namespace] = c
	}
	vschemaBudget := vschemaDiffBudgetFor(data.VSchemaChanges)
	placed := make(map[string]bool, len(keyspaces))
	applyFailed := state.IsState(data.State, state.Apply.Failed)
	statementsOmitted := shardedStatementsOmitted(keyspaces)
	for k, ks := range keyspaces {
		placed[ks.Keyspace] = true
		fmt.Fprintf(sb, "\n#### Keyspace %s\n\n", ui.CodeSpan(ks.Keyspace))
		for j, t := range ks.Tables {
			writeShardedTableLine(sb, t, applyFailed, budget, func() {
				if statementsOmitted[k][j] {
					return
				}
				writeShardedTableDDL(sb, shardedTableDDLGroups(ks, t.Table), len(ks.Shards), formatter, budget)
				sb.WriteString(quarantineNote(t.Quarantine))
			})
		}
		writeShardDetail(sb, ks, applyHasShardFailure)
		if c, ok := vschemaChanges[ks.Keyspace]; ok {
			writeKeyspaceVSchema(sb, c, vschemaBudget)
		}
	}
	var unplaced []apitypes.VSchemaChange
	for _, c := range data.VSchemaChanges {
		if !placed[c.Namespace] {
			unplaced = append(unplaced, c)
		}
	}
	writeVSchemaStatusWithin(sb, unplaced, vschemaBudget)
}

// shardedStatementsOmitted reports, per keyspace and table, whether the table
// leaves its statement out (presentation.OmittedStatements). The comment is one
// section, as the CLI reads a sharded apply, so a table waiting for the
// cutover in one keyspace leaves its statement out while a table in another
// keyspace still copies.
func shardedStatementsOmitted(keyspaces []ShardedKeyspace) [][]bool {
	var statuses []string
	for _, ks := range keyspaces {
		for _, t := range ks.Tables {
			statuses = append(statuses, t.Status)
		}
	}
	flat := presentation.OmittedStatements(statuses, func(int) string { return "" })
	omitted := make([][]bool, len(keyspaces))
	for k, ks := range keyspaces {
		omitted[k], flat = flat[:len(ks.Tables)], flat[len(ks.Tables):]
	}
	return omitted
}

// writeShardDetail writes a keyspace's per-shard status tables when the
// keyspace needs them (see writeShardKeyspaceSections).
func writeShardDetail(sb *strings.Builder, ks ShardedKeyspace, applyHasShardFailure bool) {
	needsShardDetail := applyHasShardFailure || keyspaceHasDivergentOutcome(ks.Shards)
	groups := groupShardsBySignature(ks.Shards, ks.Cells)
	if len(ks.Tables) > 0 && len(groups) <= 1 && !needsShardDetail {
		return
	}
	if len(groups) <= 1 {
		writeShardStatuses(sb, ks.Shards)
		return
	}
	sb.WriteString("\nShards diverge — grouped by change:\n")
	for _, g := range groups {
		fmt.Fprintf(sb, "\n**%s**\n", shardList(g.Shards, len(ks.Shards)))
		writeShardStatuses(sb, g.Shards)
	}
}

// writeKeyspaceVSchema writes a keyspace's VSchema change inside that
// keyspace's section, as a Vitess plan does, so a reader sees the routing
// change next to the tables it routes.
func writeKeyspaceVSchema(sb *strings.Builder, c apitypes.VSchemaChange, budget int) {
	fmt.Fprintf(sb, "\n**VSchema**: %s\n\n", ui.VSchemaStatusLabel(c.Status))
	if c.Diff != "" {
		writeVSchemaDiffFence(sb, c.Diff, budget)
	}
}

// shardedDDLGroup is a set of a keyspace's shards that run the same statements
// for one table.
type shardedDDLGroup struct {
	table      string
	shards     []string
	statements []string
}

// shardedTableDDLGroups buckets the keyspace's shards by the statements they
// run for the table, in resolved shard order, so a uniform keyspace yields one
// group. Shards with no statements for the table contribute none.
func shardedTableDDLGroups(ks ShardedKeyspace, table string) []shardedDDLGroup {
	var order []string
	bySig := make(map[string]*shardedDDLGroup)
	for _, c := range ks.Cells {
		if c.Table != table || len(c.Statements) == 0 {
			continue
		}
		sig := strings.Join(c.Statements, "\x00")
		g := bySig[sig]
		if g == nil {
			g = &shardedDDLGroup{table: table, statements: c.Statements}
			bySig[sig] = g
			order = append(order, sig)
		}
		g.shards = append(g.shards, c.Shard)
	}
	groups := make([]shardedDDLGroup, 0, len(order))
	for _, sig := range order {
		groups = append(groups, *bySig[sig])
	}
	return groups
}

// writeShardedTableDDL writes a table's DDL below its rollup line. A table that
// runs the same statements on every shard shows them once, as the
// single-deployment comment does; otherwise each distinct set is headed by the
// shards that run it, as the plan comment does, so DDL that runs on only some
// of the keyspace's shards never reads as running on all of them.
func writeShardedTableDDL(sb *strings.Builder, groups []shardedDDLGroup, totalShards int, formatter *shardedDDLFormatter, budget *ddlBlockBudget) {
	if len(groups) == 1 && len(groups[0].shards) == totalShards {
		sb.WriteString("\n")
		writeSQLFencedBlocks(sb, formatter.format(groups[0].table, groups[0].statements), budget)
		return
	}
	for _, g := range groups {
		fmt.Fprintf(sb, "\n**%s**\n", planShardList(g.shards, totalShards))
		writeSQLFencedBlocks(sb, formatter.format(g.table, g.statements), budget)
	}
}

// shardedDDLFormatter formats each distinct statement set of one sharded
// comment once. renderWithinCommentLimit renders the comment more than once to
// fit it, and the formatting does not depend on the room left, so each later
// pass reuses the blocks instead of parsing the same DDL again.
type shardedDDLFormatter struct {
	dialect schema.Dialect
	blocks  map[string][]string
}

func newShardedDDLFormatter(applyID string) *shardedDDLFormatter {
	return &shardedDDLFormatter{
		dialect: dialectForEngine(storage.EngineStrata, applyID),
		blocks:  make(map[string][]string),
	}
}

// format returns the SQL block contents of a table's statements, as
// formatDDLBlocks renders them. Every statement is grouped under the table it
// was planned for, so a step that does not name its table, such as an index
// drop, stays in the table's block.
func (f *shardedDDLFormatter) format(table string, statements []string) []string {
	key := table + "\x00" + strings.Join(statements, "\x00")
	if blocks, ok := f.blocks[key]; ok {
		return blocks
	}
	tables := make(map[string]string, len(statements))
	for _, stmt := range statements {
		tables[stmt] = table
	}
	blocks := formatDDLBlocks(planChangeStatements(statements, tables, f.dialect), f.dialect)
	f.blocks[key] = blocks
	return blocks
}

// countShardedDDLBlocks counts the DDL blocks the sharded comment renders, one
// per table per distinct statement set, so the comment's DDL budget is shared
// across exactly those blocks.
func countShardedDDLBlocks(keyspaces []ShardedKeyspace) int {
	count := 0
	for _, ks := range keyspaces {
		for _, t := range ks.Tables {
			count += len(shardedTableDDLGroups(ks, t.Table))
		}
	}
	return count
}

// keyspaceHasShardFailure reports whether any of the keyspace's shards is in a
// failure state, which promotes the keyspace's per-shard status table from
// noise to the failure detail an operator acts on.
func keyspaceHasShardFailure(shards []ShardStatus) bool {
	for _, s := range shards {
		if isShardFailureState(s.State) {
			return true
		}
	}
	return false
}

// keyspaceHasDivergentOutcome reports whether the keyspace's shards split
// between shards where the change landed (completed or holding in the revert
// window) and shards where it terminally did not (cancelled, reverted, or
// stopped). That split is a schema divergence the operator reconciles shard by
// shard, so it promotes the per-shard status table.
func keyspaceHasDivergentOutcome(shards []ShardStatus) bool {
	landed, missed := false, false
	for _, s := range shards {
		switch {
		case state.IsState(s.State, state.ApplyOperation.Completed, state.ApplyOperation.RevertWindow):
			landed = true
		case state.IsState(s.State, state.ApplyOperation.Cancelled, state.ApplyOperation.Reverted, state.ApplyOperation.Stopped):
			missed = true
		}
	}
	return landed && missed
}

// writeShardedTableLine writes one table's rollup line — the table name and its
// aggregate state, with the shard count on a completed sharded table — followed
// by the compact per-shard summary while the table is in flight. A table whose
// shards are working and have reported row figures renders the progress form
// (bar, summed rows, slowest-shard ETA), whichever phase its most pressing
// shard is in; every other state names its phase, and the
// shard summary carries the per-shard percents. When the aggregate is a quiet
// state (no shard-summary breakdown) but the change has already landed on some
// shards — a partially-landed table between dispatch waves, or one cancelled
// after part of the fleet applied — the line states the landed coverage so the
// aggregate phrase alone never hides or contradicts work that happened.
// A cancelled table reads as the CLI reads it (presentation.ReadCancelledTask),
// with applyFailed marking a table the apply's failure stopped before it began.
// writeDDL writes the table's DDL directly under the headline, before the rows
// and shard lines, where the single-deployment comment puts it.
func writeShardedTableLine(sb *strings.Builder, t ShardedTableStatus, applyFailed bool, budget *ddlBlockBudget, writeDDL func()) {
	status := state.NormalizeTaskStatus(t.Status)
	switch {
	case status == state.Task.Running && t.RowsTotal > 0:
		writeShardedTableCopyProgress(sb, t, writeDDL)
	case keepsShardedProgressBar(status, t):
		writeShardedTablePhaseProgress(sb, t, writeDDL)
	default:
		phrase := shardedTableStatusPhrase(status)
		if status == state.Task.Running && t.CopiesNoRows {
			phrase = "🔄 Applying"
		}
		if status == state.Task.Cancelled {
			// The sharded table carries no start signal; a shard that landed
			// is named by the coverage below instead.
			phrase = presentation.ReadCancelledTask(shardedTableFacts(t), false, applyFailed).Headline()
		}
		if status == state.Task.Failed {
			// A failure leads the table's rollup however many shards are
			// still copying, so the line says how far the failure reaches,
			// against every shard the change spans, attached or not.
			phrase += presentation.FailedReach(shardProgressStatuses(t.Shards), t.shardTotal())
		}
		if landed, total := landedShardCount(t.Shards), t.shardTotal(); landed > 0 && landed < total && !presentation.ListsParts(status) {
			if status == state.Task.Cancelled {
				// The pure-cancelled parenthetical ("not started") would be false
				// here: the change is live on the landed shards.
				phrase = presentation.CancelledLabel
			}
			phrase += fmt.Sprintf(" — applied on %d of %d shards", landed, total)
		}
		line := fmt.Sprintf("**%s**: %s", ui.CodeSpan(t.Table), phrase)
		if status == state.Task.Completed && len(t.Shards) > 1 {
			line += fmt.Sprintf(" (%d shards)", len(t.Shards))
		}
		sb.WriteString(line + "\n")
		writeDDL()
	}
	renderShardSummary(sb, TableProgressData{TableName: t.Table, Status: t.Status, Shards: t.Shards}, presentation.RunningWord(!t.CopiesNoRows), budget)
}

// keepsShardedProgressBar reports whether a sharded table past its row copy
// still leads with its progress bar (presentation.ShardsKeepTableBar), once
// its shards have reported rows; the bar holds until every shard completes,
// and the shard list says where each one stands.
func keepsShardedProgressBar(status string, t ShardedTableStatus) bool {
	if t.RowsTotal <= 0 {
		return false
	}
	statuses := make([]string, len(t.Shards))
	for i, s := range t.Shards {
		statuses[i] = s.Status
	}
	return presentation.ShardsKeepTableBar(status, statuses)
}

// writeShardedTablePhaseProgress renders a sharded table whose shards are past
// or beside the row copy: the bar across every shard the table spans
// (presentation.ShardedPhasePercent), and the rows line. When the total
// includes the plan's estimate for the shards still to copy, the bar is the
// rows copied over that planned total. Otherwise a shard that has not
// reported, whether queued or not yet attached, counts as nothing, so one
// verified shard beside three queued ones reads as a quarter done rather than
// nearly complete.
func writeShardedTablePhaseProgress(sb *strings.Builder, t ShardedTableStatus, writeDDL func()) {
	parts := make([]presentation.Part, len(t.Shards))
	for i, s := range t.Shards {
		parts[i] = s.part()
	}
	pct := presentation.ShardedPhasePercent(parts, t.shardTotal()-len(t.Shards), t.RowsCopied, t.RowsTotal, t.RowsTotalPlanned)
	fmt.Fprintf(sb, "**%s**: %s %d%%\n", ui.CodeSpan(t.Table), ui.ProgressBarRowCopy(pct), pct)
	writeDDL()
	writeShardedRowsAndETA(sb, t)
}

// writeShardedTableCopyProgress renders an actively copying table the way
// every surface reads a table in flight (presentation.ReadInFlightTable),
// from the rows summed across its shards. While some shards have yet to
// report (later dispatch waves), the figures describe only the reporting
// shards, so the headline and the rows line name the coverage and the ETA
// renders as a floor; nothing claims to describe shards that have not started.
func writeShardedTableCopyProgress(sb *strings.Builder, t ShardedTableStatus, writeDDL func()) {
	r := presentation.ReadInFlightTable(shardedTableFacts(t))
	fmt.Fprintf(sb, "**%s**: %s\n", ui.CodeSpan(t.Table), r.Headline())
	writeDDL()
	writeTableDetails(sb, r.Details)
}

// shardedTableFacts is what the sharded comment knows about a copying table,
// in the form every surface reads it from. A table whose row figures cover
// only the shards that have reported says how many; one whose total counts the
// plan's estimate for the rest spans the whole table and reads approximate.
func shardedTableFacts(t ShardedTableStatus) presentation.TableFacts {
	f := presentation.TableFacts{
		Status:         state.Task.Running,
		RowsCopied:     t.RowsCopied,
		RowsTotal:      t.RowsTotal,
		ETASeconds:     t.ETASeconds,
		EstimatedBytes: t.EstimatedBytes,
		PlannedShards:  t.PlannedShards,
		Throttled:      t.Throttled,
		ThrottleReason: t.ThrottleReason,
		ThrottleGroups: memberThrottleGroups(t.Shards),

		RowsTotalPlanned: t.RowsTotalPlanned,
	}
	if t.RowsTotal > 0 {
		f.PercentComplete = int(ui.ClampRows(t.RowsCopied, t.RowsTotal) * 100 / t.RowsTotal)
	}
	if !t.RowsTotalPlanned && t.ShardsReporting < t.shardTotal() {
		f.ShardsReporting, f.ShardsTotal = t.ShardsReporting, t.shardTotal()
	}
	return f
}

// shardTotal is how many shards the table's copy spans: the plan's count, or
// the shards attached so far when more have attached than the plan recorded
// or it recorded none. Coverage is judged against it, so a table whose later
// shard operations have yet to attach does not read as fully reported, and
// the rows clause names the same total as the size beside it.
func (t ShardedTableStatus) shardTotal() int {
	return max(len(t.Shards), t.PlannedShards)
}

// writeShardedRowsAndETA writes the table's rows line (presentation.RowsLine).
// With every shard reporting it matches the single-deployment line. While
// later waves have yet to start, it names the coverage and renders the ETA as
// "≥", since the remaining shards can only add rows and time.
func writeShardedRowsAndETA(sb *strings.Builder, t ShardedTableStatus) {
	sb.WriteString("- " + presentation.RowsLine(shardedTableFacts(t)) + "\n")
}

// shardedTableStatusPhrase maps a table's aggregate task state to its display
// phrase, reusing the single-deployment table vocabulary without the per-table
// progress bar.
func shardedTableStatusPhrase(status string) string {
	switch status {
	case state.Task.Pending:
		return "⏳ Queued"
	case state.Task.Completed:
		return "✅ Complete"
	case state.Task.Running:
		return "🔄 Row copy in progress"
	case state.Task.CatchingUp:
		return "⏩ Catching up on accumulated changes..."
	case state.Task.Checksumming:
		return "🔍 Checksumming to verify data..."
	case state.Task.PostChecksum:
		return "⏩ Data verified, applying final changes..."
	case state.Task.WaitingForCutover:
		return "🟡 Waiting for cutover"
	case state.Task.CuttingOver:
		return "🔄 Cutting over..."
	case state.Task.Recovering:
		return "🔄 Recovering state..."
	case state.Task.Failed:
		return glyph.Failed + " Failed"
	case state.Task.FailedRetryable:
		return presentation.InterruptedRetryingLabel
	case state.Task.Stopped:
		return "⏹️ Stopped"
	case state.Task.Cancelled:
		return presentation.HaltedAcrossTargetsLabel(status, false)
	case state.Task.RevertWindow:
		// Deliberately no checkmark: the change is applied but not final while
		// the revert window is open, and a checkmark reads as "done, walk away".
		return "Complete (revert window open)"
	case state.Task.Reverting:
		return "↩️ Reverting"
	case state.Task.Reverted:
		return "↩️ Reverted"
	case state.Task.WaitingForDeploy:
		return ui.WaitingForDeploy
	default:
		return "🔄 In progress"
	}
}

func writeShardedMetadata(sb *strings.Builder, data ShardedApplyData, renderedAt string) {
	parts := []string{
		fmt.Sprintf("**Database**: `%s`", data.Database),
		"**Type**: `Strata`",
		fmt.Sprintf("**Apply ID**: `%s`", data.ApplyID),
	}
	fmt.Fprintf(sb, "%s\n", strings.Join(parts, " | "))
	writeAppliedByOrTimestampAt(sb, data.RequestedBy, startedAtDisplay(data.StartedAt, renderedAt))
}

// groupShardsBySignature buckets shards whose change set is identical. The
// signature is the ordered (table, DDL) pairs the shard applies, so shards
// needing different tables — or the same table with different DDL — fall into
// different groups. Groups and the shards within them keep resolved order; a
// uniform apply yields exactly one group.
func groupShardsBySignature(shards []ShardStatus, cells []ShardCell) []shardGroup {
	changesByShard := make(map[string][]ShardChange, len(shards))
	for _, c := range cells {
		changesByShard[c.Shard] = append(changesByShard[c.Shard], ShardChange{Table: c.Table, DDL: strings.Join(c.Statements, "\x00")})
	}

	var order []string
	bySig := make(map[string]*shardGroup)
	for _, s := range shards {
		changes := changesByShard[s.Shard]
		sig := signatureOf(changes)
		g := bySig[sig]
		if g == nil {
			g = &shardGroup{Changes: changes}
			bySig[sig] = g
			order = append(order, sig)
		}
		g.Shards = append(g.Shards, s)
	}

	groups := make([]shardGroup, 0, len(order))
	for _, sig := range order {
		groups = append(groups, *bySig[sig])
	}
	return groups
}

// signatureOf builds the change-set key for a shard from its ordered changes.
func signatureOf(changes []ShardChange) string {
	parts := make([]string, len(changes))
	for i, c := range changes {
		parts[i] = c.Table + "\x00" + c.DDL
	}
	return strings.Join(parts, "\x01")
}

// shardList renders a divergence group's shards as "shard `x`" or
// "shards `x`, `y`" when few enough to read inline, stating coverage against
// the keyspace's shard count beyond that ("12 of 32 shards") — the full names
// stay reachable in the group's status table below. A divergent keyspace
// always has at least two groups, so with the real total no group can read
// as "all" shards.
func shardList(shards []ShardStatus, totalShards int) string {
	names := make([]string, len(shards))
	for i, s := range shards {
		names[i] = s.Shard
	}
	return planShardList(names, totalShards)
}

// writeShardCounts writes the per-status histogram across shards so rollout
// health is visible at a glance (presentation.ShardCounts), ending with how
// many operations run at once while the apply runs (presentation.WithLimit).
func writeShardCounts(sb *strings.Builder, data ShardedApplyData) {
	shards := allShardStatuses(data.Keyspaces)
	if len(shards) == 0 {
		return
	}
	labels := make([]string, 0, len(shards))
	for _, s := range shards {
		labels = append(labels, s.Label)
	}
	counts := presentation.ShardCounts(labels)
	if !state.IsTerminalApplyState(data.State) {
		operations, competing := shardedOperationCounts(data)
		counts = presentation.WithLimit(counts, len(shards), operations, competing, data.MaxOperationsAtOnce)
	}
	fmt.Fprintf(sb, "\n**Shards**: %s\n", counts)
}

// shardedOperationCounts counts a sharded apply's (shard, table) operations
// and how many unfinished ones compete for a slot: those of the shards that
// hold a slot or are queued for one. An operation the progress does not list
// yet, because dispatch has not attached its shard, has not finished either.
func shardedOperationCounts(data ShardedApplyData) (operations, competing int) {
	for _, ks := range data.Keyspaces {
		operations += len(ks.Cells)
		opsByShard := make(map[string]int)
		for _, cell := range ks.Cells {
			opsByShard[cell.Shard]++
		}
		finishedByShard := make(map[string]int)
		for _, table := range ks.Tables {
			for _, shard := range table.Shards {
				if !presentation.OperationUnfinished(shard.Status) {
					finishedByShard[shard.Shard]++
				}
			}
		}
		for _, shard := range ks.Shards {
			if shard.CompetesForSlot {
				competing += max(opsByShard[shard.Shard]-finishedByShard[shard.Shard], 0)
			}
		}
	}
	return operations, competing
}

// isShardFailureState reports whether a shard's state carries an operator-facing
// error to surface — a terminal failure or an automatic retry after one. The
// retry case matters because SchemaBot holds the apply in failed_retryable while
// it retries, and the operator still needs to see what went wrong.
func isShardFailureState(opState string) bool {
	return opState == state.ApplyOperation.Failed || opState == state.ApplyOperation.FailedRetryable
}

// writeShardedFailure lifts the failure cause to the top so an operator sees
// it without scanning the table: the first failed shard's error when shard
// work failed, otherwise the apply-level error — a failure outside shard work
// (e.g. a finalizer) leaves no failed shard row to carry the cause, and a
// failed apply must still name it. Renders nothing when the apply carries no
// failure to explain.
func writeShardedFailure(sb *strings.Builder, data ShardedApplyData) {
	shards := failureCalloutShards(data.Keyspaces)
	failed := failedShards(shards)
	switch {
	case len(failed) == 1:
		s := failed[0]
		severity := failureSeverity(s.State == state.ApplyOperation.FailedRetryable)
		shard := html.EscapeString(s.Shard)
		if msg := presentation.InlineError(s.Error); msg == "" {
			fmt.Fprintf(sb, "\n> %s **First failure:** shard <code>%s</code>\n", severity, shard)
		} else {
			fmt.Fprintf(sb, "\n> %s **First failure:** shard <code>%s</code> — %s\n", severity, shard, errorDetailMarkdown(msg))
		}
		return
	case len(failed) > 1:
		writeShardFailureReasons(sb, failed, len(shards))
		return
	}
	writeFinalizerFailure(sb, data.FailedFinalizer)
	if !state.IsState(data.State, state.Apply.Failed, state.Apply.FailedRetryable) {
		return
	}
	if data.FailedFinalizer != nil && data.ErrorMessage == data.FailedFinalizer.Error {
		// The finalizer callout already carries this error.
		return
	}
	if msg := presentation.InlineError(data.ErrorMessage); msg != "" {
		fmt.Fprintf(sb, "\n> %s **Failure:** %s\n", failureSeverity(state.IsState(data.State, state.Apply.FailedRetryable)), errorDetailMarkdown(msg))
	}
}

// failureCalloutShards is every keyspace's shards for the failure callout,
// which names shards from several keyspaces on one line, each named as the
// CLI names it (presentation.QualifyShardNames).
func failureCalloutShards(keyspaces []ShardedKeyspace) []ShardStatus {
	shards := allShardStatuses(keyspaces)
	refs := make([]presentation.ShardRef, 0, len(shards))
	for _, ks := range keyspaces {
		for _, s := range ks.Shards {
			refs = append(refs, presentation.ShardRef{Keyspace: ks.Keyspace, Shard: s.Shard})
		}
	}
	for i, name := range presentation.QualifyShardNames(refs) {
		shards[i].Shard = name
	}
	return shards
}

// failedShards is the shards whose own work failed or is retrying after a
// failure, in resolved order. A shard stopped at the cutover reads failed, but
// the failure it names is another shard's, so it is left out.
func failedShards(shards []ShardStatus) []ShardStatus {
	var out []ShardStatus
	for _, s := range shards {
		if presentation.FailedMember(s.State, s.StoppedAtCutover) {
			out = append(out, s)
		}
	}
	return out
}

// hasSettledShardFailure reports whether a shard failed for good. A shard in
// failed_retryable is still being retried by SchemaBot, so only a terminal
// failure leaves work that a new apply has to retry.
func hasSettledShardFailure(shards []ShardStatus) bool {
	for _, s := range failedShards(shards) {
		if s.State == state.ApplyOperation.Failed {
			return true
		}
	}
	return false
}

// writeShardFailureReasons writes the callout for several failed shards: how
// many failed, then each distinct reason once with the shards it failed
// (presentation.SummarizeFailures, which the CLI renders too), so a change
// that fails the same way on every shard reads as one line instead of the
// same error on each shard. A single reason rides on the headline. The glyph
// reads failed once any shard has stopped on its error, and attention while
// every one is still retrying.
func writeShardFailureReasons(sb *strings.Builder, failed []ShardStatus, totalShards int) {
	failures := make([]presentation.Failure, len(failed))
	for i, s := range failed {
		failures[i] = presentation.Failure{
			Name:     s.Shard,
			Reason:   presentation.InlineError(s.Error),
			Retrying: s.State == state.ApplyOperation.FailedRetryable,
		}
	}
	summary := presentation.SummarizeFailures(failures)
	if len(summary.Reasons) == 1 && summary.MoreReasons == 0 {
		subject := summary.Verb() + " " + planShardList(summary.Names, totalShards)
		if summary.Reasons[0].Reason == "" {
			fmt.Fprintf(sb, "\n> %s **%s**\n", summary.Glyph(), subject)
			return
		}
		fmt.Fprintf(sb, "\n> %s **%s:** %s\n", summary.Glyph(), subject, errorDetailMarkdown(summary.Reasons[0].Reason))
		return
	}
	// Each reason's line names its shards, so the headline only counts them.
	fmt.Fprintf(sb, "\n> %s **%s %s:**\n", summary.Glyph(), summary.Verb(), presentation.CoveragePhrase(shardNoun, len(summary.Names), totalShards))
	for _, r := range summary.Reasons {
		reason := presentation.NoReasonRecorded
		if r.Reason != "" {
			reason = errorDetailMarkdown(r.Reason)
		}
		fmt.Fprintf(sb, "> - %s: %s\n", planShardList(r.Names, totalShards), reason)
	}
	if more := summary.MoreLine(shardNoun); more != "" {
		fmt.Fprintf(sb, "> - %s\n", more)
	}
}

// FinalizerFailure is a keyspace finalizer in a failure state: the keyspace,
// the operation state, and its operation-scoped error.
type FinalizerFailure struct {
	Keyspace string
	State    string
	Error    string
}

// writeFinalizerFailure names the keyspace whose finalize failed. Outside the
// VSchema section, which only shows a VSchema change's state, nothing else in
// the comment says which keyspace failed to finalize or why.
func writeFinalizerFailure(sb *strings.Builder, f *FinalizerFailure) {
	if f == nil {
		return
	}
	severity := failureSeverity(state.IsState(f.State, state.ApplyOperation.FailedRetryable))
	keyspace := html.EscapeString(f.Keyspace)
	if msg := presentation.InlineError(f.Error); msg == "" {
		fmt.Fprintf(sb, "\n> %s **Failure:** finalizing keyspace <code>%s</code>\n", severity, keyspace)
	} else {
		fmt.Fprintf(sb, "\n> %s **Failure:** finalizing keyspace <code>%s</code> — %s\n", severity, keyspace, errorDetailMarkdown(msg))
	}
}

// writeShardsStoppedAtCutover explains, under the first failure, the shards
// SchemaBot stopped at the cutover because that failure meant the cutover
// could never run, and that applying again resumes their saved copies.
func writeShardsStoppedAtCutover(sb *strings.Builder, data ShardedApplyData) {
	var stopped presentation.StoppedAtCutover
	for _, s := range allShardStatuses(data.Keyspaces) {
		if s.StoppedAtCutover {
			stopped.Add(s.EndedBy)
		}
	}
	if note := stopped.Note(presentation.ShardNoun, summaryCode); note != "" {
		fmt.Fprintf(sb, "\n> ⏹️ %s\n", note)
	}
}

// failureSeverity returns the glyph for a surfaced failure: glyph.Attention
// while SchemaBot is still retrying on its own — nothing has stopped and no
// triage is due — and glyph.Failed once the system has stopped on the error.
func failureSeverity(retrying bool) string {
	if retrying {
		return glyph.Attention
	}
	return glyph.Failed
}

// writeShardStatuses writes where each of a set of shards stands. A few shards
// read as a table with one row each, carrying each failed shard's error. More
// than that would wall the comment with rows that mostly repeat one another,
// so each state instead gets one collapsed line, such as "❌ 31 failed", that
// expands into the names of its shards. A failed state expands into a table
// instead, with each shard's own error: the failure callout above lists a
// bounded number of reasons, so the table is where every failed shard's
// reason stays reachable.
func writeShardStatuses(sb *strings.Builder, shards []ShardStatus) {
	if len(shards) <= shardNamesInlineLimit {
		writeShardStatusTable(sb, shards)
		return
	}
	sb.WriteString("\n")
	for _, g := range shardStateGroups(shards) {
		summary := fmt.Sprintf("%d %s", len(g.shards), html.EscapeString(g.label))
		if g.emoji != "" {
			summary = g.emoji + " " + summary
		}
		if g.failed {
			fmt.Fprintf(sb, "<details>\n<summary>%s</summary>\n", summary)
			writeShardStatusTable(sb, g.shards)
			sb.WriteString("\n</details>\n\n")
			continue
		}
		writeCollapsedNameGrid(sb, "", summary, g.names())
	}
}

// shardStateGroup is the shards that share one status, named by the state
// words of their label without the reason after " — ", as the Shards count
// line counts them (presentation.ShardCounts).
type shardStateGroup struct {
	emoji  string
	label  string
	rank   int
	failed bool
	shards []ShardStatus
}

// names is the group's shard names, in order.
func (g shardStateGroup) names() []string {
	names := make([]string, len(g.shards))
	for i, s := range g.shards {
		names[i] = s.Shard
	}
	return names
}

// shardStateGroups groups shards by status, the most attention-worthy status
// first (presentation.ShardStateRank), so the failed shards lead.
func shardStateGroups(shards []ShardStatus) []shardStateGroup {
	var groups []shardStateGroup
	index := make(map[string]int)
	for _, s := range shards {
		label, _, _ := strings.Cut(s.Label, " — ")
		key := s.Emoji + " " + label
		i, ok := index[key]
		if !ok {
			i = len(groups)
			index[key] = i
			groups = append(groups, shardStateGroup{emoji: s.Emoji, label: label, rank: presentation.ShardStateRank(s.State)})
		}
		groups[i].shards = append(groups[i].shards, s)
		if isShardFailureState(s.State) {
			groups[i].failed = true
		}
	}
	slices.SortStableFunc(groups, func(a, b shardStateGroup) int { return b.rank - a.rank })
	return groups
}

// writeShardStatusTable renders the per-shard status table for a set of shards.
func writeShardStatusTable(sb *strings.Builder, shards []ShardStatus) {
	if len(shards) == 0 {
		return
	}
	sb.WriteString("\n| Shard | Status |\n| --- | --- |\n")
	for _, s := range shards {
		fmt.Fprintf(sb, "| %s | %s |\n", inlineCodeCell(s.Shard), shardStatusCell(s))
	}
}

// shardStatusCell renders one shard's "<emoji> <label>" cell, appending the
// error for a failed shard.
func shardStatusCell(s ShardStatus) string {
	cell := html.EscapeString(s.Label)
	if s.Emoji != "" {
		cell = fmt.Sprintf("%s %s", s.Emoji, cell)
	}
	if isShardFailureState(s.State) {
		if msg := sanitizeCellError(s.Error); msg != "" {
			cell = fmt.Sprintf("%s — %s", cell, errorDetailMarkdown(msg))
		}
	}
	return cell
}

// writeShardedFooter renders the single next operator action, matching the
// single-deployment footer vocabulary: a running apply is stopped, and while
// a failed shard waits on the rest to settle the footer says when a retry
// opens up, as a rollout's does; a failed apply is retried and a failed
// rollback finishes its undo through the schema files, an
// auto-retrying (failed_retryable) apply offers the stop-retrying command, a
// stopped apply is resumed, and a cancelled apply — permanent, unlike stopped —
// directs the operator to open a new schema change.
func writeShardedFooter(sb *strings.Builder, data ShardedApplyData) {
	switch {
	case state.IsRunningApplyState(data.State):
		// Every shard runs on the same engine, and every engine a sharded
		// apply runs on stops (presentation.StopCommand).
		writeFooterAction(sb, "To stop this schema change:", AppendTenantFlag(fmt.Sprintf("schemabot %s %s -e %s", presentation.StopCommandStop, data.ApplyID, data.Environment), data.Tenant))
		if hasSettledShardFailure(allShardStatuses(data.Keyspaces)) {
			fmt.Fprintf(sb, "\n%s\n", presentation.RetryOnceSettledNote)
		}
	case state.IsState(data.State, state.Apply.Failed):
		writeFooterAction(sb, failedFooterLabel(data.Rollback, nil), AppendTenantFlag(fmt.Sprintf("schemabot apply -e %s", data.Environment), data.Tenant))
	case state.IsState(data.State, state.Apply.FailedRetryable):
		writeFooterAction(sb, "An error interrupted this schema change. SchemaBot retries automatically and marks it failed if retries are exhausted. To stop retrying:", AppendTenantFlag(fmt.Sprintf("schemabot stop %s -e %s", data.ApplyID, data.Environment), data.Tenant))
	case state.IsState(data.State, state.Apply.Stopped):
		writeStoppedByFreeze(sb, data.StoppedByFreeze)
		writeFooterAction(sb, "Paused — to resume from where it stopped:", AppendTenantFlag(fmt.Sprintf("schemabot start %s -e %s", data.ApplyID, data.Environment), data.Tenant))
	case state.IsState(data.State, state.Apply.Cancelled):
		sb.WriteString("\n---\n\nThis schema change was cancelled and cannot be resumed. Open a new schema change to apply it again.\n")
	}
}
