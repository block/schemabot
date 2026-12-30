package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// RenderRollbackPlanComment renders the rollback plan comment markdown.
// Reuses PlanCommentData since rollback plans have the same structure as regular plans.
func RenderRollbackPlanComment(data PlanCommentData) string {
	return renderWithinCommentLimit(countPlanDDLBlocks(data.Changes, data.IsMySQL), 0, func(budget *ddlBlockBudget) string {
		return renderRollbackPlanComment(data, budget)
	})
}

func renderRollbackPlanComment(data PlanCommentData, budget *ddlBlockBudget) string {
	var sb strings.Builder

	// Header
	writeEnvironmentTitle(&sb, "Schema Rollback Plan", data.Environment)

	writePlanMetadata(&sb, data)
	writeRequesterOrTimestamp(&sb, data.RequestedBy)
	sb.WriteString("\n")

	// Count changes
	totalStatements, keyspaceUpdates := countChanges(data.Changes)
	totalChanges := totalStatements + keyspaceUpdates

	// Summary
	if data.rollbackHasNoWork(totalChanges) {
		sb.WriteString("**No schema changes detected** — the database already matches the original schema.\n\n")
		return appendAgentHint(sb.String(), data.AgentHint)
	}

	// The restores run first, so they are listed first.
	rollbackPlan := storedPlanRef{cliName: data.CLIName, environment: data.Environment, id: data.PlanID}
	writeRollbackRestores(&sb, presentation.RollbackRestores("`"+data.ApplyID+"`"), data.RollbackRestores, listedInRollbackPlan(rollbackPlan))
	writeRollbackEmptyTables(&sb, data.RollbackEmptyTables, listedInRollbackPlan(rollbackPlan))
	writeKeyspaceChanges(&sb, data, budget)
	writeRollbackKeeps(&sb, data.ApplyID, storedPlanRef{cliName: data.CLIName, environment: data.Environment, id: data.RollbackKeeps.PlanID},
		data.RollbackKeeps.Changes)
	writeRollbackLeavesAlone(&sb, data.ApplyID, data.RollbackKeeps.LeftAlone)

	// The rollback's unsafe changes are named here, because confirming them
	// takes --allow-unsafe and the operator should see what that destroys.
	if data.HasUnsafeChanges && len(data.UnsafeChanges) > 0 {
		_, footerSteps := planUnsafeConsent(data)
		writeUnsafeWarning(&sb, data.UnsafeChanges, nil, data.DatabaseType, data.IsMySQL, !footerSteps)
	}

	// Direct execution is disclosed on the comment rollback-confirm acts on,
	// as it is on the apply plan comment: those statements block writes to
	// their tables and cannot be reverted.
	if len(data.DirectChanges) > 0 {
		writeDirectChanges(&sb, data.DirectChanges, data.DatabaseType, data.IsMySQL, data.directNotesDeferCutover())
	}

	// Lint violations. Only the lint fold names a finding's rule here: the
	// unsafe section lists changes, not findings, so error-severity findings
	// link no guide.
	if len(data.LintViolations) > 0 {
		writeLintViolations(&sb, data.LintViolations)
	}
	writeRelatedGuidance(&sb, data.disclosesNonErrorsOnly())

	// Errors
	if len(data.Errors) > 0 {
		writeErrors(&sb, data.Errors)
	}

	// Summary (after DDL, matching CLI layout)
	writeRollbackPlanSummary(&sb, data, totalStatements, keyspaceUpdates)

	// Rollback confirmation requires the operator to type the consent flag.
	sb.WriteString("---\n\n")
	confirmCmd := TenantCommand("schemabot rollback-confirm", data.Environment, data.Tenant)
	if consent, ok := planUnsafeConsent(data); ok {
		writeUnsafeConsentCommand(&sb, "To confirm this rollback", consent, confirmCmd)
	} else {
		sb.WriteString("To confirm this rollback, comment:\n")
		fmt.Fprintf(&sb, "```\n%s\n```\n", confirmCmd)
	}
	sb.WriteString("\n")
	writeRollbackCancel(&sb, data.Tenant)

	return appendAgentHint(sb.String(), data.AgentHint)
}

// rollbackHasNoWork reports that a rollback plan neither runs a statement nor
// restores a table: the database already matches the original schema.
func (d PlanCommentData) rollbackHasNoWork(totalChanges int) bool {
	return totalChanges == 0 && len(d.RollbackRestores) == 0
}

// writeRollbackPlanSummary writes the rollback plan's summary line. A
// rollback that only restores tables has no statement to count, so it counts
// the restores.
func writeRollbackPlanSummary(sb *strings.Builder, data PlanCommentData, totalStatements, keyspaceUpdates int) {
	if totalStatements+keyspaceUpdates > 0 {
		writePlanSummary(sb, data, totalStatements, keyspaceUpdates)
		return
	}
	restores := len(data.RollbackRestores)
	fmt.Fprintf(sb, "📋 **Plan**: **%d** %s to restore\n\n", restores, pluralize("table", restores))
}

func writeRollbackCancel(sb *strings.Builder, tenant string) {
	sb.WriteString("To cancel, comment:\n")
	fmt.Fprintf(sb, "```\n%s\n```\n", AppendTenantFlag("schemabot unlock", tenant))
}

// RenderRollbackUnsafeChangesBlocked renders the refusal posted when
// rollback-confirm is given without `--allow-unsafe` and the pinned rollback
// plan carries unsafe changes. It mirrors the apply refusal: the rollback plan
// with the tables it restores or creates empty, each unsafe change, and the
// rollback-confirm command to post, with `--allow-unsafe` already in it.
// Nothing ran and the lock still pins the rollback plan, so posting that
// command confirms the plan this comment shows, and unlock cancels it.
func RenderRollbackUnsafeChangesBlocked(data PlanCommentData) string {
	return renderWithinCommentLimit(countPlanDDLBlocks(data.Changes, data.IsMySQL), 0, func(budget *ddlBlockBudget) string {
		return renderRollbackUnsafeChangesBlocked(data, budget)
	})
}

func renderRollbackUnsafeChangesBlocked(data PlanCommentData, budget *ddlBlockBudget) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, "Schema Rollback Plan", data.Environment)
	writePlanMetadata(&sb, data)
	writeRequesterOrTimestamp(&sb, data.RequestedBy)
	sb.WriteString("\n")

	// The retry below confirms this same plan, so the refusal lists the
	// tables it restores from quarantine and the tables it creates empty
	// first, as the plan comment does.
	rollbackPlan := storedPlanRef{cliName: data.CLIName, environment: data.Environment, id: data.PlanID}
	writeRollbackRestores(&sb, presentation.StoredRollbackRestores, data.RollbackRestores, listedInRollbackPlan(rollbackPlan))
	writeRollbackEmptyTables(&sb, data.RollbackEmptyTables, listedInRollbackPlan(rollbackPlan))
	totalStatements, keyspaceUpdates := countChanges(data.Changes)
	if totalStatements+keyspaceUpdates > 0 {
		writeKeyspaceChanges(&sb, data, budget)
	}
	writePlanSummary(&sb, data, totalStatements, keyspaceUpdates)

	// The retry below confirms this same plan, so the refusal discloses its
	// direct execution too: those statements block writes to their tables and
	// cannot be reverted, whichever comment the operator confirms from.
	if len(data.DirectChanges) > 0 {
		writeDirectChanges(&sb, data.DirectChanges, data.DatabaseType, data.IsMySQL, data.directNotesDeferCutover())
	}

	// The retry keeps every option the rejected command carried, so following
	// it changes only the consent, never how the rollback runs.
	retryCommand := TenantCommand("schemabot rollback-confirm", data.Environment, data.Tenant)
	if data.DeferCutover {
		retryCommand += " --defer-cutover"
	}
	writeUnsafeChangesRejection(&sb, data, "Rollback rejected", retryCommand, true)
	sb.WriteString("\nThe lock still pins this rollback plan, so the command above confirms the plan shown here.\n\n")
	writeRollbackCancel(&sb, data.Tenant)

	return appendAgentHint(offerSupportChannel(sb.String()), data.AgentHint)
}

// RenderRollbackConfirmNoLock renders a message when rollback-confirm is run
// without a pending rollback plan. The PR can still hold the database lock, as
// after SchemaBot withdrew a rollback plan nobody was shown, so the message
// without a database also says how to release it. Tenant is the deployment's
// own tenant; when set, the suggested commands carry it so pasting the hint
// addresses this deployment.
func RenderRollbackConfirmNoLock(database, environment, tenant string) string {
	rollbackCmd := TenantCommand("schemabot rollback <apply-id>", environment, tenant)
	if database == "" {
		return fmt.Sprintf("## 🔒 No Lock Found\n\n"+
			"**Environment**: `%s`\n\n"+
			"No rollback plan is pending for this PR. Run `%s` first to generate a rollback plan.\n\n"+
			"If this PR still holds a database lock it no longer needs, run `%s` to release it.",
			environment, rollbackCmd, AppendTenantFlag("schemabot unlock", tenant))
	}
	return fmt.Sprintf("## 🔒 No Lock Found\n\n"+
		"**Database**: `%s` | **Environment**: `%s`\n\n"+
		"No rollback lock is held. Run `%s` first to generate a rollback plan.",
		database, environment, rollbackCmd)
}

// RenderRollbackMissingApplyID renders the message posted when `schemabot rollback`
// is invoked without an apply ID argument. Tenant is the deployment's own
// tenant; when set, the rollback usage lines carry it so pasting a hint
// addresses this deployment. The status lookup is a CLI command, so it starts
// with cliName and is scoped to the environment the rollback named, or to the
// placeholder when it named none. It never carries --tenant: the tenant routes
// PR comments, the CLI has no such flag, and the CLI reaches this deployment
// through its endpoint or profile, which cliName's wrapper selects.
func RenderRollbackMissingApplyID(cliName, environment, tenant string) string {
	return offerSupportChannel("## Missing Apply ID\n\n" +
		fmt.Sprintf("Usage: `%s`\n\n", TenantCommand("schemabot rollback <apply-id>", "<environment>", tenant)) +
		fmt.Sprintf("Confirm a generated rollback with `%s`.\n\n", TenantCommand("schemabot rollback-confirm", "<environment>", tenant)) +
		"You can find the apply ID in the summary comment of a completed apply, " +
		fmt.Sprintf("or by running `%s`.", cliCommand(cliName, "status "+environmentFlag(environment))))
}

// RenderRollbackApplyNotFound renders the message posted when the supplied apply ID
// does not match any stored apply.
func RenderRollbackApplyNotFound(applyID string) string {
	return offerSupportChannel(fmt.Sprintf("## Apply Not Found\n\n"+
		"No apply found with ID `%s`. Check the ID and try again.", applyID))
}

// RollbackRejectedData contains the details shown when SchemaBot refuses to
// generate a rollback plan because the requested apply is not safe to target.
type RollbackRejectedData struct {
	ApplyID     string
	Database    string
	Environment string
	Reason      string
}

// RenderRollbackRejected renders a rollback-specific rejection message. These
// rejections are deliberate safety gates, not generic command failures.
func RenderRollbackRejected(data RollbackRejectedData) string {
	var sb strings.Builder
	sb.WriteString("## Rollback Not Allowed\n\n")
	if data.ApplyID != "" {
		fmt.Fprintf(&sb, "**Apply**: `%s`\n", data.ApplyID)
	}
	if data.Database != "" {
		fmt.Fprintf(&sb, "**Database**: `%s`\n", data.Database)
	}
	if data.Environment != "" {
		fmt.Fprintf(&sb, "**Environment**: `%s`\n", data.Environment)
	}
	if data.ApplyID != "" || data.Database != "" || data.Environment != "" {
		sb.WriteString("\n")
	}

	// The reason names why this apply was refused and its one remedy, so it
	// stands alone. The general rule is the fallback for a refusal that
	// carries no reason.
	if reason := presentation.InlineError(data.Reason); reason != "" {
		// A reason that opens with the apply's identifier keeps it as
		// written: capitalized, it would name a different apply.
		if !opensWithApplyID(reason, data.ApplyID) {
			reason = capitalizeFirst(reason)
		}
		sb.WriteString(errorDetailMarkdown(reason))
		return sb.String()
	}
	sb.WriteString("Rollback is allowed only for the latest completed apply for this database and environment, and only when that apply stored the schema it started from. To undo this change, revert its schema files in a new pull request.")
	return sb.String()
}

// opensWithApplyID reports whether reason opens with the apply identifier
// applyID.
func opensWithApplyID(reason, applyID string) bool {
	return applyID != "" && strings.HasPrefix(reason, applyID)
}

// RollbackUndoRemedy is the way to undo apply applyID without a rollback, for
// the state its pull request is in. It returns "" when the state is unknown,
// so the caller keeps the server's wording, which names the way for every
// state. Each wording fits in presentation.RollbackUndoReserve, the room the
// server keeps for it beside the refusal's details.
func RollbackUndoRemedy(applyID string, pr PRState) string {
	const nonce = "a `# nonce` line in `schemabot.yaml`"
	switch pr {
	case PRStateOpen:
		return fmt.Sprintf("To undo %s, revert the change in the schema files of this PR, add or toggle %s so the directory is still planned, and apply again.", applyID, nonce)
	case PRStateMerged:
		return fmt.Sprintf("To undo %s, open a PR that reverts the change in the schema files, and apply it there.", applyID)
	case PRStateClosed:
		return fmt.Sprintf("To undo %s, open a PR that only adds or toggles %s, and apply it there to bring the database back to the schema on the default branch.", applyID, nonce)
	default:
		return ""
	}
}

// RenderRollbackBlockedByLock renders the message posted when a rollback cannot
// acquire the database lock because another caller holds it. When lockRepo and
// lockPR are populated, the holder is rendered as a PR link; otherwise the bare
// owner string is shown. Tenant is the deployment's own tenant; when set, the
// suggested unlock command carries it so pasting the hint addresses this
// deployment. lockedApply is what SchemaBot found running on the locked
// database.
func RenderRollbackBlockedByLock(database, environment, lockOwner, lockRepo string, lockPR int, tenant string, lockedApply LockedDatabaseApply) string {
	if lockPR > 0 && lockRepo != "" {
		return offerSupportChannel(fmt.Sprintf("## Rollback Blocked\n\n"+
			"**Database**: `%s` | **Environment**: `%s`\n\n"+
			"A lock is currently held by %s.\n\n%s",
			database, environment,
			caller.PullRequestMarkdownLink(lockRepo, lockPR),
			otherPRLockReleaseHint(AppendTenantFlag("schemabot unlock", tenant), lockedApply)))
	}
	return offerSupportChannel(fmt.Sprintf("## Rollback Blocked\n\n"+
		"**Database**: `%s` | **Environment**: `%s`\n\n"+
		"A lock is currently held by %s.\n\n"+
		"Wait for that operation to complete, or ask the lock owner to release it.",
		database, environment, CallerMarkdown(lockOwner)))
}

// PRState is what a lookup found about the pull request a command came from.
// The zero value is a lookup that did not succeed.
type PRState int

const (
	PRStateUnknown PRState = iota
	PRStateOpen
	PRStateClosed
	PRStateMerged
)

// RollbackOfRolloutUnsupportedData is what the refused-rollout-rollback comment
// renders from.
type RollbackOfRolloutUnsupportedData struct {
	Environment string
	// Database is the apply's database. The apply command names it, so it
	// runs in a PR that changes several databases.
	Database string
	ApplyID  string
	// RoutingChecked is set when the apply's targets were compared with the
	// environment's routing now; Unrouted lists the ones no longer routed.
	RoutingChecked bool
	Unrouted       []string
	// PR is the state of the PR the rollback was commented on.
	PR PRState
	// Tenant is the deployment's own tenant; when set, the apply command
	// carries it.
	Tenant string
}

// RollbackLockHint says what the refusal of a rollback from a merged PR tells
// the operator about the database lock the PR may still hold.
type RollbackLockHint int

const (
	// RollbackLockHintNone is for a database whose lock this PR does not hold.
	RollbackLockHintNone RollbackLockHint = iota
	// RollbackLockHintHeld is for a lock this PR is known to hold.
	RollbackLockHintHeld
	// RollbackLockHintUnknown is for a lock lookup that failed, so whether this
	// PR holds the lock is not known.
	RollbackLockHintUnknown
)

// RenderRollbackBlockedMergedPR renders the refusal of a rollback command from
// a PR that has merged. The merge put the change on the default branch, so
// rolling the database back from this PR would leave the next plan proposing
// the change again. What undoes it for good is a new PR that reverts the
// change in the schema files. The refusal is the command's answer, so it names
// the remedy and carries no retry hint.
//
// A lock this PR still holds on the database blocks applies from the new PR,
// so lock says whether to tell the operator to release it with `unlock`, which
// works on a merged PR.
func RenderRollbackBlockedMergedPR(environment, requestedBy, database, tenant string, lock RollbackLockHint) string {
	var sb strings.Builder
	writeEnvironmentTitle(&sb, glyph.Refused+" Rollback Blocked: PR Is Merged", environment)
	writeRequesterOrTimestamp(&sb, requestedBy)
	sb.WriteString("\nThis PR is already merged, so its schema changes are now on the default branch. Rolling back from here would leave the next plan proposing them again.\n\n")
	sb.WriteString("To undo the change, open a new PR that reverts it in the schema files, then apply from there.\n")
	unlock := AppendTenantFlag("schemabot unlock", tenant)
	switch lock {
	case RollbackLockHintHeld:
		fmt.Fprintf(&sb, "\nThis PR still holds the lock on `%s`, which blocks applies from the new PR. Release it first by commenting `%s` on this PR.\n", database, unlock)
	case RollbackLockHintUnknown:
		fmt.Fprintf(&sb, "\nThe lock on `%s` could not be checked. If this PR still holds it, release it before applying from the new PR by commenting `%s` on this PR.\n", database, unlock)
	case RollbackLockHintNone:
	}
	return sb.String()
}

// RenderRollbackOfRolloutUnsupported renders the message posted when a
// rollback is refused because the apply's environment has more than one
// target, and rollback is not currently supported for multiple targets. What undoes
// the change on every target is an apply of schema files without it, and where
// those files can be applied from depends on the PR: an open PR reverts the
// change itself, a merged one needs a PR that reverts it, and a closed one
// needs a PR that plans the default branch's schema files. A PR whose
// revert leaves its schema files equal to the default branch changes no schema
// file, so it is planned only once its schemabot.yaml changes too.
func RenderRollbackOfRolloutUnsupported(data RollbackOfRolloutUnsupportedData) string {
	var sb strings.Builder
	writeEnvironmentTitle(&sb, "Rollback Not Supported", data.Environment)
	sb.WriteString("Rollback isn't currently supported for schema changes across multiple targets.\n\n")

	switch {
	case data.RoutingChecked && len(data.Unrouted) > 0:
		fmt.Fprintf(&sb, "%s no longer routed in this environment, so an apply would not reach %s. Add %s back to the server config first.\n\n",
			unroutedTargetsPhrase(data.Unrouted), pronoun(len(data.Unrouted), "it", "them"), pronoun(len(data.Unrouted), "it", "them"))
	case !data.RoutingChecked:
		sb.WriteString("An apply reaches only the targets this environment routes to now, so add back any target it ran on that is no longer routed.\n\n")
	}

	const nonce = "a `# nonce` comment line in the database's `schemabot.yaml`"
	switch data.PR {
	case PRStateOpen:
		fmt.Fprintf(&sb, "To undo `%s`, revert the change in this PR's schema files and add or toggle %s so the directory is still planned. Push, then run:\n", data.ApplyID, nonce)
	case PRStateMerged:
		fmt.Fprintf(&sb, "To undo `%s`, open a PR that reverts the change in the schema files, then run there:\n", data.ApplyID)
	case PRStateClosed:
		fmt.Fprintf(&sb, "To undo `%s`, open a PR that only adds or toggles %s. Its plan brings the database back to the default branch's schema files. Then run there:\n", data.ApplyID, nonce)
	default:
		fmt.Fprintf(&sb, "To undo `%s`, apply schema files without the change:\n", data.ApplyID)
		fmt.Fprintf(&sb, "- If this PR is open, revert the change here and add or toggle %s so the directory is still planned.\n", nonce)
		sb.WriteString("- If it merged, revert the change in a new PR.\n")
		fmt.Fprintf(&sb, "- If it closed without merging, open a PR that only adds or toggles %s.\n\n", nonce)
		sb.WriteString("Then run:\n")
	}
	command := appendDatabaseFlag(fmt.Sprintf("schemabot apply -e %s", data.Environment), data.Database)
	fmt.Fprintf(&sb, "```\n%s\n```\n", AppendTenantFlag(command, data.Tenant))
	return sb.String()
}

// unroutedTargetsPhrase names the targets an environment no longer routes to,
// as the subject of a sentence.
func unroutedTargetsPhrase(targets []string) string {
	quoted := make([]string, len(targets))
	for i, target := range targets {
		quoted[i] = "`" + target + "`"
	}
	if len(quoted) == 1 {
		return quoted[0] + " is"
	}
	return strings.Join(quoted[:len(quoted)-1], ", ") + " and " + quoted[len(quoted)-1] + " are"
}

func pronoun(n int, one, many string) string {
	if n == 1 {
		return one
	}
	return many
}

// RollbackKeptData is what an apply being rolled back changed that the
// rollback leaves in place (apitypes.PlanResponse.RollbackKeeps).
type RollbackKeptData struct {
	// Changes are the kept changes, in the order the apply ran them.
	Changes []*apitypes.RollbackKeptChange
	// PlanID is the stored plan the apply ran, which holds every kept change,
	// so a list cut short names where the rest is.
	PlanID string
	// LeftAlone are the tables the rollback leaves as they are, because the
	// apply did not change them (apitypes.PlanResponse.RollbackLeavesAlone).
	LeftAlone []*apitypes.RollbackLeftTable
}

// maxRollbackListed is how many entries a rollback comment's list names one
// by one before it counts the rest, so the list stays a few lines however many
// tables the apply changed, and the comment stays within GitHub's size limit.
const maxRollbackListed = 10

// writeRollbackList writes items as a list that names at most
// maxRollbackListed of them and counts the rest. A non-empty rest follows the
// count and says where the full list is.
func writeRollbackList(sb *strings.Builder, items []string, rest string) {
	for _, item := range items[:min(len(items), maxRollbackListed)] {
		sb.WriteString("- " + item + "\n")
	}
	if more := len(items) - maxRollbackListed; more > 0 {
		fmt.Fprintf(sb, "- and %d more%s\n", more, rest)
	}
	sb.WriteString("\n")
}

// listedInRollbackPlan points the count of a capped list at the command that
// prints the rollback plan in full, or says nothing when the plan was not
// stored.
func listedInRollbackPlan(plan storedPlanRef) string {
	if plan.id == "" {
		return ""
	}
	return ", listed in the rollback plan: " + plan.listCommand()
}

// RenderRollbackNothingToDo renders the message posted when a rollback plan
// produces no schema changes for the supplied apply ID. kept is what the
// apply changed that the rollback leaves in place: when there is any, the
// message names it instead of saying the schema matches the state before the
// apply. cliName is the CLI a list cut short names to print the rest.
func RenderRollbackNothingToDo(database, environment, applyID, cliName string, kept RollbackKeptData) string {
	if len(kept.Changes) == 0 && len(kept.LeftAlone) == 0 {
		return fmt.Sprintf("## Nothing to Rollback\n\n"+
			"**Database**: `%s` | **Environment**: `%s`\n\n"+
			"The database schema already matches the state before apply `%s`. No rollback needed.",
			database, environment, applyID)
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "## Nothing Else to Roll Back\n\n**Database**: `%s` | **Environment**: `%s`\n\n", database, environment)
	writeRollbackKeeps(&sb, applyID, storedPlanRef{cliName: cliName, environment: environment, id: kept.PlanID}, kept.Changes)
	writeRollbackLeavesAlone(&sb, applyID, kept.LeftAlone)
	sb.WriteString(presentation.RollbackNothingElse)
	return sb.String()
}

// writeRollbackRestores lists the tables a rollback restores from
// quarantine under heading, or writes nothing when there are none. A long list
// counts the rest, then rest says where they are all listed.
func writeRollbackRestores(sb *strings.Builder, heading string, restores []*apitypes.RollbackRestore, rest string) {
	if len(restores) == 0 {
		return
	}
	fmt.Fprintf(sb, "**%s**\n\n", heading)
	items := make([]string, 0, len(restores))
	for _, restore := range restores {
		table := ui.CodeSpan(restore.Namespace + "." + restore.Table)
		items = append(items, presentation.RollbackRestoreItem(table, ui.CodeSpan(restore.DropID), restore))
	}
	writeRollbackList(sb, items, rest)
}

// writeRollbackEmptyTables names the dropped tables a rollback creates again
// without their rows, and why, or writes nothing when there are none. Their
// CREATE TABLE statements read like any other, so this is where the operator
// learns the rows do not come back. A long list counts the rest, then rest
// says where they are all listed.
func writeRollbackEmptyTables(sb *strings.Builder, empty []*apitypes.RollbackEmptyTable, rest string) {
	if len(empty) == 0 {
		return
	}
	fmt.Fprintf(sb, "%s **%s**\n\n", glyph.Attention, presentation.RollbackEmptyTables)
	items := make([]string, 0, len(empty))
	for _, table := range empty {
		items = append(items, presentation.RollbackEmptyTableItem(ui.CodeSpan(table.Namespace+"."+table.Table), table))
	}
	writeRollbackList(sb, items, rest)
}

// RollbackRestoredData is what a rollback-confirm restored from quarantine
// before it started anything else.
type RollbackRestoredData struct {
	Database    string
	Environment string
	Restored    []*apitypes.RollbackRestore
	// RestoredOnly says restoring the tables was all the rollback had to do,
	// so its apply is stored already completed and nothing runs.
	RestoredOnly bool
	// LockHeldBy names the lock owner when a rollback that only restored
	// could not release the database lock.
	LockHeldBy string
	Tenant     string
}

// RenderRollbackRestored reports the tables a rollback-confirm restored from
// quarantine. A rollback that only restored ends here, so the comment says
// whether its lock was released.
func RenderRollbackRestored(data RollbackRestoredData) string {
	var sb strings.Builder
	title := "## Tables Restored"
	if data.RestoredOnly {
		title = "## Rollback Complete"
	}
	fmt.Fprintf(&sb, "%s\n\n**Database**: `%s` | **Environment**: `%s`\n\n", title, data.Database, data.Environment)
	writeRollbackRestores(&sb, presentation.RollbackRestored, data.Restored, "")
	switch {
	case !data.RestoredOnly:
		sb.WriteString("The rest of the rollback starts next.\n")
	case data.LockHeldBy == "":
		sb.WriteString(presentation.RollbackRestoredOnly + " Lock released.\n")
	default:
		fmt.Fprintf(&sb, "%s SchemaBot failed to release the lock held by %s, so applies on this database are blocked until it is released.\n\n"+
			"Release it by commenting:\n```\n%s\n```\n",
			presentation.RollbackRestoredOnly, CallerMarkdown(data.LockHeldBy), AppendTenantFlag("schemabot unlock", data.Tenant))
	}
	return sb.String()
}

// writeRollbackKeeps names the changes of the apply being rolled back that
// the rollback leaves in place, or writes nothing when there are none. Each
// is named as text, a type or a label on a type, never as SQL, so the only
// SQL the comment shows is what the rollback runs. The names come from the
// PR's schema files, so each renders in a code span nothing inside can
// close, and a list longer than maxRollbackListed counts the rest and
// names the stored plan the apply ran, which holds them all.
func writeRollbackKeeps(sb *strings.Builder, applyID string, plan storedPlanRef, kept []*apitypes.RollbackKeptChange) {
	if len(kept) == 0 {
		return
	}
	fmt.Fprintf(sb, "%s **%s**\n\n", glyph.Attention, presentation.RollbackKeeps("`"+applyID+"`"))
	items := make([]string, 0, len(kept))
	for _, change := range kept {
		items = append(items, rollbackKeptChange(change))
	}
	rest := ""
	if plan.id != "" {
		rest = ", listed in the plan the apply ran: " + plan.listCommand()
	}
	writeRollbackList(sb, items, rest)
}

// writeRollbackLeavesAlone names the tables the rollback leaves as they are,
// or writes nothing when there are none. A list longer than
// maxRollbackListed counts the rest.
func writeRollbackLeavesAlone(sb *strings.Builder, applyID string, tables []*apitypes.RollbackLeftTable) {
	if len(tables) == 0 {
		return
	}
	fmt.Fprintf(sb, "%s %s\n\n", glyph.Attention, presentation.RollbackLeavesAlone("`"+applyID+"`"))
	items := make([]string, 0, len(tables))
	for _, table := range tables {
		items = append(items, ui.CodeSpan(table.Namespace+"."+table.Name))
	}
	writeRollbackList(sb, items, "")
}

// rollbackKeptChange names one kept change in the PR comment.
func rollbackKeptChange(change *apitypes.RollbackKeptChange) string {
	typeName := ui.CodeSpan(change.Namespace + "." + change.Name)
	if change.Label == "" {
		return presentation.RollbackKeptTypeItem(typeName)
	}
	return presentation.RollbackKeptLabelItem(ui.CodeSpan(change.Label), typeName)
}

// writeRejectedRollbackLabels names the enum labels the apply of a rejected
// rollback added, or writes nothing when it added none. The rejection sends
// the operator to a PR that undoes the apply, which cannot remove a label
// either. The apply's other kept changes are left out: whether such a PR
// removes them depends on what it changes.
func writeRejectedRollbackLabels(sb *strings.Builder, kept []*apitypes.RollbackKeptChange) {
	var labels []*apitypes.RollbackKeptChange
	for _, change := range kept {
		if change.Label != "" {
			labels = append(labels, change)
		}
	}
	if len(labels) == 0 {
		return
	}
	if len(labels) == 1 {
		fmt.Fprintf(sb, "\n%s %s\n", glyph.Attention,
			presentation.RejectedRollbackKeptLabel(ui.CodeSpan(labels[0].Label), ui.CodeSpan(labels[0].Namespace+"."+labels[0].Name)))
		return
	}
	fmt.Fprintf(sb, "\n%s %s\n\n", glyph.Attention, presentation.RejectedRollbackKeptLabels)
	items := make([]string, 0, len(labels))
	for _, change := range labels {
		items = append(items, presentation.RollbackKeptLabel(ui.CodeSpan(change.Label), ui.CodeSpan(change.Namespace+"."+change.Name)))
	}
	writeRollbackList(sb, items, "")
}

// RenderRollbackLockNotOwned renders the message posted when rollback-confirm is
// invoked against a lock held by a different caller.
func RenderRollbackLockNotOwned(database, environment, lockOwner string) string {
	return fmt.Sprintf("## Lock Not Owned\n\n"+
		"**Database**: `%s` | **Environment**: `%s`\n\n"+
		"The lock is held by %s, not this PR. Cannot confirm rollback.",
		database, environment, CallerMarkdown(lockOwner))
}

// RenderRollbackAlreadyRolledBack renders the message posted when rollback-confirm
// re-plans and finds no changes remain — typically because the rollback already
// ran in a separate path.
func RenderRollbackAlreadyRolledBack(database, environment string) string {
	return fmt.Sprintf("## Already Rolled Back\n\n"+
		"**Database**: `%s` | **Environment**: `%s`\n\n"+
		"The database schema already matches the original state. Lock released.",
		database, environment)
}

// RollbackAlreadyConfirmedData names the apply a pinned rollback plan already
// produced, for the answer to a rollback-confirm issued for that plan again.
type RollbackAlreadyConfirmedData struct {
	Database    string
	Environment string
	ApplyID     string
	// State is the apply's stored state. Finished reports whether that state
	// is terminal, and Completed whether the apply finished successfully.
	State     string
	Finished  bool
	Completed bool
	// Stopped reports whether the apply is stopped, which can still be
	// resumed.
	Stopped bool
	// PartlyRan reports whether an apply that failed or was cancelled had
	// already completed some of its tasks. A new rollback plan of the original
	// apply is then refused, because that apply no longer made the latest
	// change. PartlyRanKnown is false when the tasks could not be read.
	PartlyRan      bool
	PartlyRanKnown bool
	// Tenant is the deployment's own tenant; when set, the suggested commands
	// carry it so pasting one addresses this deployment.
	Tenant string
}

// RenderRollbackAlreadyConfirmed renders the answer to a rollback-confirm
// whose pinned rollback plan already produced an apply. A rollback plan runs
// once, so nothing new starts. The answer names the step that applies to that
// apply's state: wait or cancel while it runs, start or cancel once stopped,
// nothing once completed, a new rollback plan when it failed before changing
// anything, and the schema files when it failed part-way.
func RenderRollbackAlreadyConfirmed(d RollbackAlreadyConfirmedData) string {
	header := fmt.Sprintf("**Database**: `%s` | **Environment**: `%s`\n\n", d.Database, d.Environment)
	cancelCmd := TenantCommand("schemabot cancel "+d.ApplyID, d.Environment, d.Tenant)
	if !d.Finished {
		return "## Rollback Already Running\n\n" + header +
			fmt.Sprintf("This rollback plan is already running as apply `%s`, so nothing new was started. Wait for it to finish, or stop it with `%s`.", d.ApplyID, cancelCmd)
	}
	if d.Completed {
		return "## Rollback Already Ran\n\n" + header +
			fmt.Sprintf("This rollback plan already ran as apply `%s` and completed, so nothing new was started.", d.ApplyID)
	}
	if d.Stopped {
		startCmd := TenantCommand("schemabot start "+d.ApplyID, d.Environment, d.Tenant)
		return "## Rollback Already Started\n\n" + header +
			fmt.Sprintf("This rollback plan already started as apply `%s`, which is stopped, so nothing new was started. "+
				"Resume it with `%s`, or end it with `%s`.", d.ApplyID, startCmd, cancelCmd)
	}
	ended := fmt.Sprintf("This rollback plan already ran as apply `%s`, which ended `%s`, so nothing new was started. ", d.ApplyID, d.State)
	rollbackCmd := TenantCommand("schemabot rollback", d.Environment, d.Tenant)
	confirmCmd := TenantCommand("schemabot rollback-confirm", d.Environment, d.Tenant)
	replan := fmt.Sprintf("run `%s` followed by the apply ID from the rollback plan comment to make a new rollback plan, then confirm it with `%s`", rollbackCmd, confirmCmd)
	const viaSchemaFiles = "change the schema files in a PR to the schema you want and apply them"
	switch {
	case d.PartlyRanKnown && d.PartlyRan:
		return "## Rollback Already Ran\n\n" + header + ended +
			"Part of it had already changed the database, so a new rollback plan of the original apply is refused. To finish, " + viaSchemaFiles + "."
	case d.PartlyRanKnown:
		return "## Rollback Already Ran\n\n" + header + ended + "It changed nothing, so to roll back again, " + replan + "."
	default:
		return "## Rollback Already Ran\n\n" + header + ended + "To roll back again, " + replan +
			". If that is refused because part of this rollback already changed the database, " + viaSchemaFiles + " instead."
	}
}

// RenderRollbackAlreadyRolledBackLockHeld renders the message posted when
// rollback-confirm finds no changes remain but the database lock could not be
// released. The lock continues to block applies on the database until an
// operator releases it. Tenant is the deployment's own tenant; when set, the
// suggested unlock commands carry it so pasting a hint addresses this
// deployment.
func RenderRollbackAlreadyRolledBackLockHeld(database, environment, lockOwner, tenant string) string {
	return fmt.Sprintf("## Already Rolled Back\n\n"+
		"**Database**: `%s` | **Environment**: `%s`\n\n"+
		"The database schema already matches the original state, but SchemaBot failed to release the lock held by %s. "+
		"Applies on this database will be blocked until the lock is released.\n\n"+
		"Release it by commenting:\n"+
		"```\n%s\n```\n"+
		"If the lock persists, force-release it:\n"+
		"```\n%s\n```",
		database, environment, CallerMarkdown(lockOwner),
		AppendTenantFlag("schemabot unlock", tenant),
		AppendTenantFlag(fmt.Sprintf("schemabot unlock -d %s --force", database), tenant))
}

// RenderRollbackNotAccepted renders the message posted when the apply service
// rejects a rollback request (e.g. plan not found, validation error).
func RenderRollbackNotAccepted(database, environment, errorMessage string) string {
	header := fmt.Sprintf("## Rollback Not Accepted\n\n"+
		"**Database**: `%s` | **Environment**: `%s`\n\n", database, environment)
	if msg := presentation.InlineError(errorMessage); msg != "" {
		return header + "The rollback was not accepted: " + errorDetailMarkdown(msg)
	}
	return header + "The rollback was not accepted."
}
