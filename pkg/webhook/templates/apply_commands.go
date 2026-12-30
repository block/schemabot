package templates

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/ui"

	"github.com/block/schemabot/pkg/caller"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/webhook/action"
)

// ApplyLockConflictData contains data for apply lock conflict comments.
type ApplyLockConflictData struct {
	Database     string
	DatabaseType string
	Environment  string
	RequestedBy  string

	// Lock holder info
	LockOwner   string
	LockRepo    string
	LockPR      int
	LockCreated time.Time

	// Active apply info (for "apply in progress" case)
	ApplyID    string
	ApplyState string
	// ApplyEnvironment is the active apply's own environment, which a PR's
	// applies in other environments can block. The control commands address
	// it; empty means the requested environment.
	ApplyEnvironment string
	// DeferCutover is the active apply's own option: when set, its
	// waiting_for_cutover state waits on an operator's cutover command
	// rather than on SchemaBot.
	DeferCutover bool
	// ApplyAgainCommand is the apply the requester commented, rendered so it
	// can be pasted once the active apply finishes. Empty renders the
	// environment's plain apply command.
	ApplyAgainCommand string
	// ApplyAgainConsent leads into ApplyAgainCommand: UnsafeReconsent's
	// clause when the requester's command carried --allow-unsafe.
	ApplyAgainConsent string
	// AppliesLatestCommit is set when the active apply was planned from the
	// PR's latest commit in the requested environment. It is applying this
	// change already, so once it completes another apply has nothing to run,
	// and the comment offers none.
	AppliesLatestCommit bool

	// CLIName is the tool name the comment's CLI command hints start with,
	// the server's cli_name. Empty renders the CLI's own default.
	CLIName string

	// Tenant is the deployment's own tenant; when set, the PR-comment unlock
	// hints carry it so pasting them addresses this deployment.
	Tenant string

	// LockedApply is what SchemaBot found running on the locked database.
	LockedApply LockedDatabaseApply
}

// LockedDatabaseApply is what a lookup found running on a locked database. A
// running apply keeps the lock: closing the holding PR retains it and unlock
// refuses. The zero value is an unchecked lookup, so a caller that never
// looked renders only what holds without it.
type LockedDatabaseApply struct {
	// Checked reports that the lookup succeeded.
	Checked bool
	// RunningApplyID identifies the apply still running on the database;
	// empty when none is.
	RunningApplyID string
	// RunningIsLockHolders reports that the running apply belongs to the PR
	// holding the lock.
	RunningIsLockHolders bool
}

// ActorAuthorizationCommentData contains data for PR command actor
// authorization comments.
type ActorAuthorizationCommentData struct {
	RequestedBy string
	CommandName string
	Database    string
	Environment string
	// OperatorPrincipals are the database's own operator teams (org/team) and
	// users — the people the blocked user should ask first, shown in their own
	// section on rejection.
	OperatorPrincipals []string
	// OtherPrincipals are the broader principals also allowed to run mutating
	// commands: deployment-wide admins and the repository's admins.
	OtherPrincipals []string
	// RepoOrgWithoutTeams is the PR repository's organization when every team
	// configured for the command belongs to another organization, so the
	// comment names that cause instead of saying nobody is configured.
	RepoOrgWithoutTeams string
}

// RenderPRCommandNotAuthorized renders a comment when a GitHub PR command
// actor is not allowed to run a mutating SchemaBot command for the database.
func RenderPRCommandNotAuthorized(data ActorAuthorizationCommentData) string {
	var sb strings.Builder

	sb.WriteString("## SchemaBot Command Not Authorized\n\n")
	writeDBEnvLine(&sb, data.Database, data.Environment)
	sb.WriteString("\n")
	if data.RequestedBy != "" {
		fmt.Fprintf(&sb, "@%s is not authorized to run `schemabot %s` for this database.\n\n", data.RequestedBy, data.CommandName)
	} else {
		fmt.Fprintf(&sb, "The requester is not authorized to run `schemabot %s` for this database.\n\n", data.CommandName)
	}
	// The database's own operators lead in their own section so the blocked
	// user knows who to ask first, mirroring the review-required comment; the
	// broader principals follow as an explicit fallback. Principals render as
	// @-mentions, the same as the review-required comment's reviewer list, so
	// the blocked user can click straight through to each team or user.
	hasOperators := len(data.OperatorPrincipals) > 0
	hasOthers := len(data.OtherPrincipals) > 0
	switch {
	case hasOperators:
		fmt.Fprintf(&sb, "**Operators of `%s`** can run it:\n", data.Database)
		writeMentionList(&sb, data.OperatorPrincipals)
		if hasOthers {
			sb.WriteString("\n**Other authorized teams and users**:\n")
			writeMentionList(&sb, data.OtherPrincipals)
		}
		writeAskPrincipalsGuidance(&sb, data.OperatorPrincipals, data.OtherPrincipals)
	case hasOthers:
		sb.WriteString("**Who can run this command**:\n")
		writeMentionList(&sb, data.OtherPrincipals)
		writeAskPrincipalsGuidance(&sb, data.OtherPrincipals)
	case data.RepoOrgWithoutTeams != "":
		fmt.Fprintf(&sb, "Every team allowed to run this command belongs to another GitHub organization, and only teams of `%s` can act on this repository's PRs. Add a team of `%s` to the database's `operator_teams` or the repository's `admin_teams`.\n", data.RepoOrgWithoutTeams, data.RepoOrgWithoutTeams)
	default:
		sb.WriteString("A configured SchemaBot admin/database operator must run this command.\n")
	}

	return offerSupportChannel(sb.String())
}

// writeAskPrincipalsGuidance closes the principal lists with what the blocked
// user can do next. Requesting team membership is only suggested when a team
// is actually listed — lists of plain user logins have no team to join.
func writeAskPrincipalsGuidance(sb *strings.Builder, principalLists ...[]string) {
	if anyTeamPrincipal(principalLists...) {
		sb.WriteString("\nAsk one of them to run it, or request membership in one of the teams above.\n")
		return
	}
	sb.WriteString("\nAsk one of them to run it.\n")
}

// anyTeamPrincipal reports whether any listed principal is a GitHub team
// (org/team) rather than a user login.
func anyTeamPrincipal(principalLists ...[]string) bool {
	for _, principals := range principalLists {
		for _, principal := range principals {
			if strings.Contains(principal, "/") {
				return true
			}
		}
	}
	return false
}

// RenderPRCommandDatabaseNotConfigured renders a comment when a mutating PR
// command targets a database that is not configured on this SchemaBot instance.
// It is distinct from a plain authorization denial so operators do not waste a
// round-trip assuming the actor lacks access when the database is simply absent.
func RenderPRCommandDatabaseNotConfigured(data ActorAuthorizationCommentData) string {
	var sb strings.Builder

	sb.WriteString("## SchemaBot Command Not Authorized\n\n")
	writeDBEnvLine(&sb, data.Database, data.Environment)
	sb.WriteString("\n")
	fmt.Fprintf(&sb, "`schemabot %s` cannot run because database %s is not configured on this SchemaBot instance.\n\n", data.CommandName, ui.CodeSpan(data.Database))
	sb.WriteString("Verify the database name, or run the command against the SchemaBot instance that manages this database.\n")

	return offerSupportChannel(sb.String())
}

// RenderPRCommandAuthorizationUnavailable renders a comment when SchemaBot
// cannot verify actor authorization for a mutating PR command.
func RenderPRCommandAuthorizationUnavailable(data ActorAuthorizationCommentData) string {
	var sb strings.Builder

	sb.WriteString("## SchemaBot Authorization Check Failed\n\n")
	writeDBEnvLine(&sb, data.Database, data.Environment)
	if data.RequestedBy != "" {
		fmt.Fprintf(&sb, "**Requested by**: @%s\n", data.RequestedBy)
	}
	sb.WriteString("\n")
	fmt.Fprintf(&sb, "SchemaBot could not verify authorization for `schemabot %s`. No schema change was started.\n\n", data.CommandName)
	sb.WriteString("If access is granted through a GitHub team, verify the GitHub App can read organization members and team membership.\n\n")
	sb.WriteString("A configured SchemaBot admin/database operator should inspect SchemaBot authorization logs before retrying.\n")

	return offerSupportChannel(sb.String())
}

// RenderUnsafeChangesBlocked renders a comment when unsafe changes are detected
// and --allow-unsafe was not specified. Shows the plan DDL plus a blocking message
// instructing the user to re-run the apply with --allow-unsafe added.
func RenderUnsafeChangesBlocked(data PlanCommentData) string {
	// Every target's plan renders when the apply runs other targets' plans, so
	// the refusal shows what each would run. The refusal lists every unsafe
	// change itself, naming its targets, so the groups do not repeat them, and
	// like a single target's refusal it discloses no existing copies.
	if RendersTargetPlans(data.DeploymentDrift) {
		drift := *data.DeploymentDrift
		drift.Plans = slices.Clone(drift.Plans)
		for i := range drift.Plans {
			drift.Plans[i].UnsafeChanges = nil
		}
		drift.DiscardedCopies = nil
		data.DeploymentDrift = &drift
	}
	return renderWithinCommentLimit(countCommentDDLBlocks(data), 0, func(budget *ddlBlockBudget) string {
		return renderUnsafeChangesBlocked(data, budget)
	})
}

func renderUnsafeChangesBlocked(data PlanCommentData, budget *ddlBlockBudget) string {
	var sb strings.Builder

	// Render the full plan first (DDL, lint warnings, etc.) so the user can see
	// what would change — but without a lock or confirm footer.
	writeEnvironmentTitle(&sb, "Schema Change Plan", data.Environment)

	writePlanMetadata(&sb, data)
	writePlanAttribution(&sb, data)
	sb.WriteString("\n")
	writeInEffectFreezes(&sb, data.Environment, data.Freezes)

	// Count and show changes, every target's when the apply runs them.
	summary := data
	if RendersTargetPlans(data.DeploymentDrift) {
		// The refusal lists every target's unsafe changes below, and like a
		// single target's refusal it does not disclose existing copies, so no
		// plan above it carries either.
		groups := data
		groups.HasUnsafeChanges, groups.UnsafeChanges = false, nil
		groups.DiscardedCopies, groups.AdoptedCopies, groups.RunningCopies = nil, nil, nil
		writeTargetPlans(&sb, groups, budget, false)
		summary.summarizeRollout(data)
	} else if statements, keyspaceUpdates := countChanges(data.Changes); statements+keyspaceUpdates > 0 {
		writeKeyspaceChanges(&sb, data, budget)
	}
	writeTableSizesSection(&sb, data)
	writeCollationChangesSection(&sb, data)
	totalStatements, keyspaceUpdates := countChanges(summary.Changes)

	writePlanSummary(&sb, summary, totalStatements, keyspaceUpdates)

	// Lint findings, and the guides for what they name. This is where the
	// operator decides whether to pass --allow-unsafe, so the reading that
	// informs the decision belongs above the rejection rather than only on the
	// plan comment that preceded it.
	if len(data.LintViolations) > 0 {
		writeLintViolations(&sb, data.LintViolations)
	}
	writeRelatedGuidance(&sb, data.disclosesEverySeverity())
	writeUpcomingFreezes(&sb, data.Environment, data.Freezes)

	applyCmd := appendNarrowingFlags(appendDatabaseFlag(fmt.Sprintf("schemabot apply -e %s", data.Environment), data.ScopedDatabase), data.Target, data.Shards)
	if data.Tenant != "" {
		applyCmd += fmt.Sprintf(" --tenant %s", data.Tenant)
	}
	writeUnsafeChangesRejection(&sb, data, "Apply rejected", applyCmd, true)

	return appendAgentHint(offerSupportChannel(sb.String()), data.AgentHint)
}

// writeUnsafeChangesRejection writes the refusal for a command that would run
// unsafe changes without `--allow-unsafe`: the heading names what was
// rejected, each unsafe change is listed, and the comment ends in the steps
// that make any destructive drop safe and the command to re-run.
func writeUnsafeChangesRejection(sb *strings.Builder, data PlanCommentData, rejected, command string, includeFlag bool) {
	sb.WriteString("---\n\n")
	drops, rest := splitDestructiveDrops(data.UnsafeChanges, data.DatabaseType)
	fmt.Fprintf(sb, "**%s %s**: %s\n", glyph.Refused, rejected, unsafeCountPhrase(drops, rest))
	writeUnsafeFindingList(sb, drops, rest, nil)
	sb.WriteString("\n")

	// Attribution comes before the opt-in this comment coaches: --allow-unsafe
	// is consent to destroy the data, and whether the change is this pull
	// request's to make is part of what the operator is consenting to.
	if len(data.AttributedChanges) > 0 {
		writeAttributedChanges(sb, data.AttributedChanges)
	}

	consent := newUnsafeConsent(data.UnsafeChanges, data.DatabaseType, data.IsMySQL, !unsafeCountCoversEveryTarget(data.DeploymentDrift))
	if includeFlag {
		command += " --allow-unsafe"
	}
	// A freeze refuses the retry too unless it carries an override. The
	// author types the reason again, as they type --allow-unsafe again: a
	// consent is given against the comment they read, never pasted back.
	command = appendFreezeOverride(command, data.Freezes)
	lead := fmt.Sprintf("**%s To proceed with these destructive changes**", glyph.Escalation)
	writeConsentCommand(sb, lead, consent.dropSteps, consent.instruction(includeFlag), command)
}

// RenderBlockedChangesApplyRejected renders the rejection comment for an
// apply whose plan contains statements that the schema change engine refuses.
// Unlike unsafe changes there is no opt-in flag that lets a refused statement
// through, so the comment carries no retry instructions — the guidance is to
// rewrite the change.
func RenderBlockedChangesApplyRejected(data PlanCommentData) string {
	return renderBlockedChangesRejected(data, blockedApplyRejection)
}

// RenderBlockedChangesRollbackRejected renders the rejection comment for a
// rollback whose reverse plan contains statements the schema change engine
// refuses. Nothing is pinned, so the comment offers no rollback-confirm; the
// guidance is to undo the change with a new PR instead.
func RenderBlockedChangesRollbackRejected(data PlanCommentData) string {
	return renderBlockedChangesRejected(data, blockedRollbackRejection)
}

// blockedRejection holds the words that differ between an apply and a
// rollback refused for engine-blocked changes.
type blockedRejection struct {
	title   string
	heading string
	// fix closes the list when the reasons' own fixes do not cover the next
	// step. An apply's reasons each end in theirs, so it has none.
	fix string
	// rollback marks a rejected rollback. Its fix is a PR that undoes the
	// apply, so it names the enum labels the apply added, which no PR can
	// remove.
	rollback bool
}

var (
	blockedApplyRejection = blockedRejection{
		title:   "Schema Change Plan",
		heading: "Apply rejected",
	}
	blockedRollbackRejection = blockedRejection{
		title:    "Schema Rollback Plan",
		heading:  "Rollback rejected",
		fix:      "SchemaBot cannot run this rollback. Each reason names its fix: to undo the apply, open a PR that changes the schema back with that fix made.",
		rollback: true,
	}
)

func renderBlockedChangesRejected(data PlanCommentData, words blockedRejection) string {
	return renderWithinCommentLimit(countPlanDDLBlocks(data.Changes, data.IsMySQL), 0, func(budget *ddlBlockBudget) string {
		return renderBlockedChangesRejectedBody(data, words, budget)
	})
}

func renderBlockedChangesRejectedBody(data PlanCommentData, words blockedRejection, budget *ddlBlockBudget) string {
	var sb strings.Builder

	// Render the full plan first (DDL, summary) so the user can see what was
	// planned — but without a lock or confirm footer.
	writeEnvironmentTitle(&sb, words.title, data.Environment)

	writePlanMetadata(&sb, data)
	writePlanAttribution(&sb, data)
	sb.WriteString("\n")

	totalStatements, keyspaceUpdates := countChanges(data.Changes)
	if totalStatements+keyspaceUpdates > 0 {
		writeKeyspaceChanges(&sb, data, budget)
	}
	writeTableSizesSection(&sb, data)
	writeCollationChangesSection(&sb, data)

	writePlanSummary(&sb, data, totalStatements, keyspaceUpdates)

	sb.WriteString("---\n\n")
	n := blockedStatementCount(data.BlockedChanges)
	fmt.Fprintf(&sb, "**"+glyph.Refused+" %s**: %d planned %s the engine refuses to execute\n", words.heading, n, pluralize("change", n))
	for _, c := range data.BlockedChanges {
		writeBlockedChangeItem(&sb, c, blockedChangeLabel(c))
	}
	if words.fix != "" {
		sb.WriteString("\n" + words.fix + "\n")
	}
	if words.rollback {
		writeRejectedRollbackLabels(&sb, data.RollbackKeeps.Changes)
	}

	return appendAgentHint(sb.String(), data.AgentHint)
}

// RenderApplyStarted renders the initial body of the live progress comment when
// an apply begins. It uses the same stable status title as the in-place status
// comment the observer later edits this into, so the headline does not jump from
// one title to another on the first progress update. An apply that has not
// started yet reads as queued, since that is what it is until SchemaBot picks it
// up and the first progress update replaces this body.
func RenderApplyStarted(data ApplyStatusCommentData) string {
	var sb strings.Builder

	writeApplyStatusHeader(&sb, data)
	writeApplyMetadata(&sb, data, currentTimestamp())
	writeApplyOptions(&sb, data.DeferCutover, data.SkipRevert, data.State)
	if state.IsState(data.State, state.Apply.Pending) {
		writeApplyStatusDetail(&sb, data)
		return sb.String()
	}
	sb.WriteString("\nSchema changes are being applied. This comment will be updated with progress.\n")

	return sb.String()
}

// RenderApplyCompleted renders a comment when an apply finishes successfully.
func RenderApplyCompleted(data ApplyStatusCommentData) string {
	data.State = "completed"
	return RenderApplyStatusComment(data)
}

// RenderApplyFailed renders a comment when an apply fails.
func RenderApplyFailed(data ApplyStatusCommentData) string {
	data.State = "failed"
	return RenderApplyStatusComment(data)
}

// RenderApplyWaitingForCutover renders a comment when row copy is complete.
func RenderApplyWaitingForCutover(data ApplyStatusCommentData) string {
	data.State = "waiting_for_cutover"
	return RenderApplyStatusComment(data)
}

// RenderApplyStopped renders a comment when an apply is stopped.
func RenderApplyStopped(data ApplyStatusCommentData) string {
	data.State = "stopped"
	return RenderApplyStatusComment(data)
}

// UnlockedAppliedChange is the schema changes the released lock's holding PR
// applied and still has on the database. The lock kept other PRs from
// applying while those changes were not on the default branch; without it,
// their plans undo them.
type UnlockedAppliedChange struct {
	// Applies names the latest standing apply in each environment.
	Applies []StandingApply
	// HolderPR is the pull request that held the lock and applied the changes.
	HolderPR int
	// ThisPR reports whether the holder is the pull request the unlock was
	// issued on.
	ThisPR bool
	// MergeUnknown reports that the holder's merge state could not be read,
	// so the confirmation cannot say the holder has not merged.
	MergeUnknown bool
}

// StandingApply is one environment's latest apply whose change is still on
// the database.
type StandingApply struct {
	ApplyID     string
	Environment string
	// RollbackKept reports that the apply was rolled back and the rollback
	// kept the PostgreSQL types the apply created or changed, since a
	// rollback reverses table changes only.
	RollbackKept bool
	// RollbackUnchecked reports that the apply was rolled back and what the
	// rollback kept could not be read, so the change may still be there.
	RollbackUnchecked bool
}

// standingApplyName names a standing apply for the unlock confirmation, with
// what its rollback kept when one ran.
func standingApplyName(a StandingApply) string {
	name := fmt.Sprintf("`%s`", a.ApplyID)
	if a.Environment != "" {
		name += " in " + a.Environment
	}
	switch {
	case a.RollbackKept:
		name += " (its rollback kept the PostgreSQL types it changed)"
	case a.RollbackUnchecked:
		name += " (SchemaBot could not read what its rollback kept)"
	}
	return name
}

// RenderUnlockSuccess renders a confirmation when a lock is released. When
// the holding PR applied changes that are not on the default branch, the
// confirmation says what releasing the lock means for them instead of calling
// the database free.
func RenderUnlockSuccess(database, environment, releasedBy string, applied *UnlockedAppliedChange) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, "🔓 Lock Released", environment)
	writeDBLine(&sb, database)
	fmt.Fprintf(&sb, "\n*Released by @%s at %s*\n", releasedBy, currentTimestamp())
	if applied == nil || len(applied.Applies) == 0 {
		sb.WriteString("\nThe database is now available for schema changes.\n")
		return sb.String()
	}
	holder, it := fmt.Sprintf("#%d", applied.HolderPR), fmt.Sprintf("#%d", applied.HolderPR)
	if applied.ThisPR {
		holder, it = "This PR", "it"
	}
	names := make([]string, 0, len(applied.Applies))
	for _, a := range applied.Applies {
		names = append(names, standingApplyName(a))
	}
	change := "that change"
	if len(names) > 1 {
		change = "those changes"
	}
	fmt.Fprintf(&sb, "\n%s %s applied %s to this database. ", glyph.Attention, holder, ui.JoinWithAnd(names))
	if applied.MergeUnknown {
		fmt.Fprintf(&sb, "If %s has not merged, other PRs plan to undo %s until it does, so merge %s before another PR applies here.\n", it, change, it)
	} else {
		fmt.Fprintf(&sb, "Until %s merges, other PRs plan to undo %s, so merge %s before another PR applies here.\n", it, change, it)
	}

	return sb.String()
}

// RenderApplyBlockedByOtherPR renders a comment when another entity holds the lock.
func RenderApplyBlockedByOtherPR(data ApplyLockConflictData) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, "🔒 Apply Blocked", data.Environment)
	writeDBLine(&sb, data.Database)
	writeRequesterOrTimestamp(&sb, data.RequestedBy)
	sb.WriteString("\n")

	isCLI := data.LockPR == 0
	if isCLI {
		sb.WriteString("A CLI session currently holds the lock for this database.\n\n")
		fmt.Fprintf(&sb, "**Locked by**: %s\n", CallerMarkdown(data.LockOwner))
	} else {
		sb.WriteString("Another PR currently holds the lock for this database.\n\n")
		if data.LockRepo != "" {
			fmt.Fprintf(&sb, "**Locked by**: %s\n",
				caller.PullRequestMarkdownLink(data.LockRepo, data.LockPR))
		} else {
			fmt.Fprintf(&sb, "**Locked by**: %s\n", CallerMarkdown(data.LockOwner))
		}
	}
	fmt.Fprintf(&sb, "**Since**: %s\n\n", data.LockCreated.UTC().Format("2006-01-02 15:04:05 UTC"))

	if isCLI {
		fmt.Fprintf(&sb, "Ask the lock holder to run `%s` from their CLI, or force-unlock with:\n", cliCommand(data.CLIName, cliUnlockArgs(data.Database, data.DatabaseType)))
		fmt.Fprintf(&sb, "```\n%s\n```\n", AppendTenantFlag("schemabot unlock -d "+data.Database+" --force", data.Tenant))
	} else {
		sb.WriteString(otherPRLockReleaseHint(AppendTenantFlag("schemabot unlock", data.Tenant), data.LockedApply) + "\n")
	}

	return offerSupportChannel(sb.String())
}

// otherPRLockReleaseHint tells the requester when another PR's lock goes away.
// A PR's lock outlives its apply: it is released when that PR is merged or
// closed, or when the unlock command is commented on it. Neither works while
// an apply is still running, so that case names the apply to wait for. When
// the lookup failed, only the part that holds without it is said.
func otherPRLockReleaseHint(unlockCommand string, locked LockedDatabaseApply) string {
	if !locked.Checked {
		return "The lock is held until that PR is merged or closed."
	}
	release := "when that PR is merged or closed, or when `" + unlockCommand + "` is commented on it."
	switch {
	case locked.RunningApplyID == "":
		return "The lock is released " + release
	case locked.RunningIsLockHolders:
		return "That PR's apply `" + locked.RunningApplyID + "` is still running. Once it finishes, the lock is released " + release
	default:
		return "Apply `" + locked.RunningApplyID + "` is still running on this database. Once it finishes, the lock is released " + release
	}
}

// cliUnlockArgs renders the CLI unlock arguments for the lock on database.
// Locks are keyed by database and type, and the CLI's unlock defaults -t to
// mysql, so the type is named whenever it is known: without it, a hint for a
// PostgreSQL or Vitess lock would miss the lock it names.
func cliUnlockArgs(database, databaseType string) string {
	args := "unlock -d " + database
	if databaseType != "" {
		args += " -t " + databaseType
	}
	return args
}

// RenderApplyInProgress renders a comment when the same PR already has an active
// apply. The active apply's state decides the next step: one waiting on an
// operator command (a deferred cutover or deploy, an open revert window) names
// that command, and every state ends with the apply to run once it finishes.
func RenderApplyInProgress(data ApplyLockConflictData) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Attention+" Apply Already In Progress", data.Environment)
	writeDBLine(&sb, data.Database)
	writeRequesterOrTimestamp(&sb, data.RequestedBy)
	sb.WriteString("\n")

	applyAgain := data.ApplyAgainCommand
	if applyAgain == "" {
		applyAgain = AppendTenantFlag("schemabot apply -e "+data.Environment, data.Tenant)
	}
	applyEnvironment := data.ApplyEnvironment
	if applyEnvironment == "" {
		applyEnvironment = data.Environment
	}
	control := func(verb string) string {
		return AppendTenantFlag(fmt.Sprintf("schemabot %s %s -e %s", verb, data.ApplyID, applyEnvironment), data.Tenant)
	}
	// An apply in another environment is named by it, since the heading
	// names the requested one.
	activeApply := "This PR's apply"
	if applyEnvironment != data.Environment {
		activeApply = "This PR's " + applyEnvironment + " apply"
	}

	// thenApplyAgain closes the comment with what to run once the active
	// apply ends: the apply again, unless the active apply is already
	// applying this PR's latest commit. That apply's own progress comment
	// then says how it ended and what to do next, since it may still fail
	// or be stopped.
	thenApplyAgain := func(lead string) {
		if data.AppliesLatestCommit {
			fmt.Fprintf(&sb, "It is already applying this PR's latest commit. Follow its progress comment for the outcome and next steps.\n")
			return
		}
		writeApplyAgain(&sb, lead, applyAgain, data.ApplyAgainConsent)
	}

	switch {
	case activeApplyAwaitsCutover(data):
		fmt.Fprintf(&sb, "%s `%s` is waiting for cutover, so a second apply cannot start.\n\n", activeApply, data.ApplyID)
		fmt.Fprintf(&sb, "To run the cutover:\n```\n%s\n```\n\n", control("cutover"))
		thenApplyAgain("Once it completes, apply again")
	case state.IsState(data.ApplyState, state.Apply.RevertWindow):
		fmt.Fprintf(&sb, "%s `%s` is in its revert window, so a second apply cannot start.\n\n", activeApply, data.ApplyID)
		fmt.Fprintf(&sb, "To keep its changes and close the window:\n```\n%s\n```\n\n", control("skip-revert"))
		thenApplyAgain("Once it completes, apply again")
	default:
		fmt.Fprintf(&sb, "%s `%s` is still running (state: `%s`), so a second apply cannot start.\n\n", activeApply, data.ApplyID, data.ApplyState)
		thenApplyAgain("Once it finishes, apply again")
	}

	return sb.String()
}

// writeApplyAgain writes the apply to run again in its own fenced block, led
// into by consent when there is one.
func writeApplyAgain(sb *strings.Builder, lead, command, consent string) {
	writeRerunCommand(sb, lead, consent, command, "\n")
}

// ApplyLockIntentChangedData describes an apply or apply-confirm rejected
// because another command pinned or released this PR's lock while the apply
// was checking or planning against it.
type ApplyLockIntentChangedData struct {
	CommandName string
	Database    string
	Environment string
	RequestedBy string
	// ApplyAgainCommand is the apply to re-run, scoped and optioned as the
	// operator sent it, and ApplyAgainConsent the clause that leads into it.
	ApplyAgainCommand string
	ApplyAgainConsent string
}

// RenderApplyLockIntentChanged renders the rejection of an apply whose lock
// another command changed under it. The apply leaves the lock as that command
// set it; a retry finds it and reports which command holds the lock and how to
// settle it, or plans afresh when the lock is free. The command to re-run is
// rendered in full rather than as a clamped error detail, so a long database
// name or option list never cuts it or its consent clause short.
func RenderApplyLockIntentChanged(data ApplyLockIntentChangedData) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Refused+" "+capitalizeFirst(data.CommandName)+" Refused", data.Environment)
	writeDBLine(&sb, data.Database)
	writeRequesterOrTimestamp(&sb, data.RequestedBy)
	sb.WriteString("\n")

	fmt.Fprintf(&sb, "Another SchemaBot command changed the lock on `%s` while this apply was running, "+
		"so the apply was rejected to leave the lock as that command set it. "+
		"If the lock belongs to a pending rollback, the retry will say how to confirm or cancel it.\n\n", data.Database)
	writeApplyAgain(&sb, "Re-run the apply", data.ApplyAgainCommand, data.ApplyAgainConsent)

	return offerSupportChannel(sb.String())
}

// activeApplyAwaitsCutover reports whether the active apply is parked until an
// operator triggers its cutover: a deploy request waiting to be deployed always
// is, and a waiting_for_cutover apply is only when it was started with deferred
// cutover (otherwise SchemaBot cuts over on its own).
func activeApplyAwaitsCutover(data ApplyLockConflictData) bool {
	if state.IsState(data.ApplyState, state.Apply.WaitingForDeploy) {
		return true
	}
	return data.DeferCutover && state.IsState(data.ApplyState, state.Apply.WaitingForCutover)
}

// RenderApplyBlockedClosedPR renders a rejection when an apply command targets
// a closed PR. merged selects the copy: a merged PR cannot be reopened and its
// schema changes did merge, so the abandoned-PR guidance ("reopen this PR" /
// "can never merge") would mislead the operator.
func RenderApplyBlockedClosedPR(environment, requestedBy string, merged bool) string {
	var sb strings.Builder

	if merged {
		writeEnvironmentTitle(&sb, glyph.Refused+" Apply Blocked: PR Is Merged", environment)
		writeRequesterOrTimestamp(&sb, requestedBy)
		sb.WriteString("\nThis PR is already merged, so applies can no longer run from it. SchemaBot only applies schema changes from open PRs.\n\n")
		sb.WriteString("If the schema change still needs to be applied, open a new PR with it and apply from there.\n")
		return sb.String()
	}

	writeEnvironmentTitle(&sb, glyph.Refused+" Apply Blocked: PR Is Closed", environment)
	writeRequesterOrTimestamp(&sb, requestedBy)
	sb.WriteString("\nThis PR is closed, so its schema changes can never merge. SchemaBot only applies schema changes from open PRs.\n\n")
	sb.WriteString("Reopen this PR, or open a new PR with the schema change, and apply from there.\n")

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedDraftPR renders a rejection when an apply command targets
// a draft PR. The author marks the PR ready for review to say its change is
// ready, and only then does SchemaBot run it against a database.
func RenderApplyBlockedDraftPR(environment, requestedBy string) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Refused+" Apply Blocked: PR Is a Draft", environment)
	writeRequesterOrTimestamp(&sb, requestedBy)
	sb.WriteString("\nThis PR is a draft. SchemaBot applies schema changes only from PRs that are ready for review.\n\n")
	sb.WriteString("Mark this PR ready for review, then run the command again.\n")

	return sb.String()
}

// RenderNoLocksFound renders a comment when unlock finds no locks for this PR.
func RenderNoLocksFound() string {
	var sb strings.Builder

	sb.WriteString("## 🔓 No Locks Found\n\n")
	sb.WriteString("No schema change locks are held by this PR. Nothing to unlock.\n")

	return sb.String()
}

// RenderLocksAlreadyReleased renders a comment when every lock matched by an
// unlock command was already released by a concurrent operation, so the
// command had nothing left to do.
func RenderLocksAlreadyReleased() string {
	var sb strings.Builder

	sb.WriteString("## 🔓 Locks Already Released\n\n")
	sb.WriteString("Every lock matched by this unlock command had already been released by a concurrent operation. Nothing left to unlock.\n")

	return sb.String()
}

// RenderCannotUnlock renders a comment when unlock is blocked by an apply that
// has not settled. Each case names only an action the apply accepts (UX-4). A
// stopped apply still holds its lock, so stopping is never offered as the way
// out: a stopped apply is resumed or cancelled. An apply in its revert window
// has cut over and refuses cancel, so it is reverted or skip-reverted. A
// revert or skip-revert in progress, and a finished apply whose operation is
// still running, refuse cancel too and release the lock on their own, so they
// are waited for. Any other active apply is waited for or cancelled.
func RenderCannotUnlock(database, environment, applyID, applyState string) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Attention+" Cannot Unlock", environment)
	writeDBLine(&sb, database)
	sb.WriteString("\n")
	switch {
	case state.IsState(applyState, state.Apply.Stopped):
		fmt.Fprintf(&sb, "Apply `%s` is stopped and still holds this lock.\n\n", applyID)
		fmt.Fprintf(&sb, "Resume it with `schemabot start %s -e %s` or cancel it with `schemabot cancel %s -e %s`, then unlock again.\n",
			applyID, environment, applyID, environment)
		return sb.String()
	case state.IsState(applyState, state.Apply.RevertWindow):
		fmt.Fprintf(&sb, "Apply `%s` has passed its cutover and is in its revert window, so it still holds this lock.\n\n", applyID)
		fmt.Fprintf(&sb, "Revert it with `schemabot revert %s -e %s` or keep the change with `schemabot skip-revert %s -e %s`, then unlock again.\n",
			applyID, environment, applyID, environment)
		return sb.String()
	case state.IsState(applyState, state.Apply.Reverting, state.Apply.SkippingRevert):
		fmt.Fprintf(&sb, "Apply `%s` is finishing its revert window (state: `%s`) and still holds this lock.\n\n", applyID, applyState)
		sb.WriteString("It releases the lock when it finishes, which it does on its own. Wait for it, then unlock again.\n")
		return sb.String()
	case state.IsTerminalApplyState(applyState):
		fmt.Fprintf(&sb, "Apply `%s` has ended (state: `%s`), but one of its operations is still running and holds this lock.\n\n", applyID, applyState)
		sb.WriteString("Wait for that operation to finish, then unlock again.\n")
		return sb.String()
	}
	fmt.Fprintf(&sb, "An apply is currently active (apply ID: `%s`, state: `%s`).\n\n",
		applyID, applyState)
	fmt.Fprintf(&sb, "Wait for it to complete, or cancel it with `schemabot cancel %s -e %s`, then unlock again.\n",
		applyID, environment)

	return sb.String()
}

// RenderApplyConfirmNoChanges renders a comment when an apply finds no
// changes. lockReleased says whether the PR's lock was released; a PR that
// held the lock before the command keeps it, and the comment says nothing
// about it.
func RenderApplyConfirmNoChanges(database, environment string, lockReleased bool) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, "No Changes Detected", environment)
	writeDBLine(&sb, database)
	sb.WriteString("\nThe database is already up to date — no schema changes needed.")
	if lockReleased {
		sb.WriteString(" Lock released.")
	}
	sb.WriteString("\n")

	return sb.String()
}

// StaleSchemaRejectionData contains data for the stale-schema rejection comment
// posted when the PR HEAD advanced after discovery loaded the schema files.
type StaleSchemaRejectionData struct {
	RequestedBy  string
	Database     string
	Environment  string
	DiscoverySHA string
	CurrentSHA   string
	Action       string // "plan", "apply", or "apply-confirm" — shown in the retry hint
}

// RenderStaleSchemaRejection renders a comment when plan/apply/apply-confirm is
// rejected because the PR branch HEAD advanced after the schema files were loaded
// at discovery. Tells the user which SHAs were involved and how to retry so
// discovery picks up the new HEAD.
func RenderStaleSchemaRejection(data StaleSchemaRejectionData) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Attention+" Rejected — new commits since discovery", data.Environment)
	writeDBLine(&sb, data.Database)
	sb.WriteString("\n")
	fmt.Fprintf(&sb, "Schema files were loaded at `%s`, but the current PR HEAD is `%s`. ", data.DiscoverySHA, data.CurrentSHA)
	sb.WriteString("These files no longer match what is on the branch.\n\n")
	retryHint, retryCommand := "Re-run the command to use the current HEAD:", data.Action
	if data.Action == action.ApplyConfirm {
		// The pending confirmation is for a plan made at the older HEAD, which
		// apply-confirm refuses as stale, so the reader plans again instead.
		retryHint, retryCommand = "Run `apply` again to plan from the current HEAD, then confirm the new plan:", action.Apply
	}
	sb.WriteString(retryHint + "\n\n")
	fmt.Fprintf(&sb, "```\nschemabot %s -e %s\n```\n", retryCommand, data.Environment)

	if data.RequestedBy != "" {
		fmt.Fprintf(&sb, "\n_Requested by @%s_\n", data.RequestedBy)
	}

	return sb.String()
}

// StalePlanRejectionData contains data for the stale-plan rejection comment
// posted when apply-confirm detects that the PR HEAD has advanced since the
// confirmation plan was posted (the cross-delivery race).
type StalePlanRejectionData struct {
	RequestedBy string
	Database    string
	Environment string
	PlanSHA     string // SHA the confirmation plan was rendered against
	CurrentSHA  string // current PR HEAD at apply-confirm time
}

// RenderStalePlanRejection renders a comment when apply-confirm is rejected
// because the stored plan was rendered against a commit that is no longer the
// PR HEAD. Distinct from the within-delivery RenderStaleSchemaRejection: this
// fires across deliveries, so the operator framing is "the plan you confirmed
// is now stale" rather than "discovery just lost a race".
func RenderStalePlanRejection(data StalePlanRejectionData) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Attention+" Rejected — the plan you confirmed is stale", data.Environment)
	writeDBLine(&sb, data.Database)
	sb.WriteString("\n")
	fmt.Fprintf(&sb, "The confirmation plan was rendered at `%s`, but the current PR HEAD is `%s`. ", data.PlanSHA, data.CurrentSHA)
	sb.WriteString("New commits have landed since the plan was posted, so the DDL you reviewed no longer matches what is on the branch.\n\n")
	sb.WriteString("Re-run `apply` to generate a fresh plan against the current HEAD:\n\n")
	fmt.Fprintf(&sb, "```\nschemabot apply -e %s\n```\n", data.Environment)

	if data.RequestedBy != "" {
		fmt.Fprintf(&sb, "\n_Requested by @%s_\n", data.RequestedBy)
	}

	return sb.String()
}

// BaseSchemaFreshnessRejectionData contains data for an apply rejected because
// the PR does not include the current base branch's schema directory state.
type BaseSchemaFreshnessRejectionData struct {
	RequestedBy       string
	Database          string
	Environment       string
	SchemaPath        string
	VerificationError bool
	// LinkTarget is the path the base branch changed when SchemaPath reads it
	// through a symlink, so the schema directory's own files are unchanged.
	// It is empty when the change is to SchemaPath itself.
	LinkTarget string
	// SharedSchemaPeer names the database whose files changed on the base
	// branch when SchemaPath is that database's, not this one's. This
	// database's ignore_tables were compared with that database's files.
	SharedSchemaPeer string
}

// RenderBaseSchemaFreshnessRejection renders the path-scoped base freshness
// rejection. GitHub errors remain server-side; the PR receives fixed guidance
// that cannot expose infrastructure details.
func RenderBaseSchemaFreshnessRejection(data BaseSchemaFreshnessRejectionData) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Attention+" Apply rejected — base schema is newer", data.Environment)
	writeDBLine(&sb, data.Database)
	sb.WriteString("\n")
	switch {
	case data.VerificationError:
		sb.WriteString("SchemaBot could not verify whether this PR includes the current base branch's schema changes. The apply was rejected to avoid reverting a change that may already be on the base branch.\n\n")
		sb.WriteString("Retry the command. If verification keeps failing, the cause is in the SchemaBot server log.\n")
	case data.SharedSchemaPeer != "" && data.LinkTarget != "":
		fmt.Fprintf(&sb, "The base branch contains newer changes to %s, which %s, the schema of %s, reads through a symlink. That database shares a schema with this one, and this PR was compared with the older version of it.\n\n", ui.CodeSpan(data.LinkTarget), ui.CodeSpan(data.SchemaPath), ui.CodeSpan(data.SharedSchemaPeer))
		sb.WriteString("Merge or rebase the current base branch into this PR, review the updated plan, then run `apply` again.\n")
	case data.SharedSchemaPeer != "":
		fmt.Fprintf(&sb, "The base branch contains newer changes to %s, the schema of %s, which shares a schema with this database. This PR was compared with the older version of it.\n\n", ui.CodeSpan(data.SchemaPath), ui.CodeSpan(data.SharedSchemaPeer))
		sb.WriteString("Merge or rebase the current base branch into this PR, review the updated plan, then run `apply` again.\n")
	case data.LinkTarget != "":
		fmt.Fprintf(&sb, "The base branch contains newer changes to %s that are not included in this PR. The schema directory %s reads those files through a symlink, so applying this branch could revert those changes.\n\n", ui.CodeSpan(data.LinkTarget), ui.CodeSpan(data.SchemaPath))
		sb.WriteString("Merge or rebase the current base branch into this PR, review the updated plan, then run `apply` again.\n")
	default:
		fmt.Fprintf(&sb, "The base branch contains newer changes to the schema directory %s that are not included in this PR. Applying this branch could revert those changes.\n\n", ui.CodeSpan(data.SchemaPath))
		sb.WriteString("Merge or rebase the current base branch into this PR, review the updated plan, then run `apply` again.\n")
	}

	if data.RequestedBy != "" {
		fmt.Fprintf(&sb, "\n_Requested by @%s_\n", data.RequestedBy)
	}

	return sb.String()
}

// RenderApplyConfirmNoLock renders a comment when apply-confirm is run without a lock.
func RenderApplyConfirmNoLock(database, environment string) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, "🔒 No Lock Found", environment)
	writeDBLine(&sb, database)
	sb.WriteString("\n")
	sb.WriteString("No apply lock is held for this database. Run `apply` first to generate a plan and acquire the lock.\n\n")
	fmt.Fprintf(&sb, "```\nschemabot apply -e %s\n```\n", environment)

	return sb.String()
}

// RenderApplyBlockedByPriorEnv renders a comment when an apply is blocked because
// a prior environment has pending or failed changes.
func RenderApplyBlockedByPriorEnv(database, environment, priorEnv string, failed bool) string {
	status, action := "has pending changes", "Apply "+priorEnv+" first"
	if failed {
		status, action = "failed", "Fix the issue and re-apply "+priorEnv
	}
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Refused+" Apply Blocked", environment)
	writeDBLine(&sb, database)
	sb.WriteString("\n")
	fmt.Fprintf(&sb, "%s %s. %s before applying to %s.\n\n", capitalizeFirst(priorEnv), status, action, environment)
	fmt.Fprintf(&sb, "```\nschemabot apply -e %s\n```\n", priorEnv)

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedByPriorCheck links to the authoritative check when its remedy is unknown.
func RenderApplyBlockedByPriorCheck(database, environment, priorEnv, checkURL string) string {
	var sb strings.Builder
	writeEnvironmentTitle(&sb, glyph.Refused+" Apply Blocked", environment)
	fmt.Fprintf(&sb, "**%s database requested**: %s\n\n", capitalizeFirst(environment), ui.CodeSpan(database))
	fmt.Fprintf(&sb, "The %s check is blocking this apply. [Open the %s check](%s) for details.\n", priorEnv, priorEnv, checkURL)
	return offerSupportChannel(sb.String())
}

// RenderPendingPriorDatabases names the requested database and the earlier environment's blockers.
func RenderPendingPriorDatabases(database, environment, priorEnv, tenant string, pending []string) string {
	var sb strings.Builder
	writeEnvironmentTitle(&sb, glyph.Refused+" Apply Blocked", environment)
	fmt.Fprintf(&sb, "**%s database requested**: %s\n\n", capitalizeFirst(environment), ui.CodeSpan(database))
	command := func(name string) string {
		return AppendTenantFlag(fmt.Sprintf("schemabot apply -e %s -d %s", priorEnv, name), tenant)
	}
	if len(pending) == 1 {
		fmt.Fprintf(&sb, "**%s database with pending schema changes**: `%s`\n\n", capitalizeFirst(priorEnv), pending[0])
		fmt.Fprintf(&sb, "Apply `%s` in %s before retrying the %s apply.\n\n```\n%s\n```\n", pending[0], priorEnv, environment, command(pending[0]))
	} else {
		fmt.Fprintf(&sb, "**%d %s databases have pending schema changes.** Apply each in %s before retrying the %s apply.\n\n", len(pending), priorEnv, priorEnv, environment)
		fmt.Fprintf(&sb, "| %s database | Apply command |\n|---|---|\n", capitalizeFirst(priorEnv))
		for _, name := range pending {
			fmt.Fprintf(&sb, "| `%s` | `%s` |\n", name, command(name))
		}
	}
	return offerSupportChannel(sb.String())
}

// BlockingCheck represents a PR check that is blocking apply, either because
// it completed without passing or because it is still running. State holds the
// GitHub-reported conclusion (e.g. "failure", "timed_out", "cancelled") for
// completed checks, or the status for unfinished checks — any status other than
// "completed" ("in_progress", "queued", "pending", "waiting", "requested", or
// one GitHub adds later), rendered as GitHub reported it.
type BlockingCheck struct {
	Name  string
	State string
}

// checkStatusWaiting is the GitHub check-run status of an Actions job paused on
// an environment protection rule: it stays there until a deployment reviewer
// approves or rejects the deployment, so waiting on it is not enough by itself.
const checkStatusWaiting = "waiting"

// anyCheckInState reports whether any of the checks carries the given State.
func anyCheckInState(checks []BlockingCheck, state string) bool {
	for _, c := range checks {
		if c.State == state {
			return true
		}
	}
	return false
}

// RenderApplyBlockedByNonPassingChecks renders a comment when apply is blocked
// because non-SchemaBot PR checks completed without passing.
func RenderApplyBlockedByNonPassingChecks(environment string, notPassing []BlockingCheck) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Refused+" Apply Blocked", environment)
	if len(notPassing) == 0 {
		// Defensive: callers should only invoke this template when at least
		// one non-passing check has been identified. Render a generic message
		// rather than an empty Markdown table with column headers but no rows.
		sb.WriteString("Cannot apply while PR checks are not passing.\n\n")
		sb.WriteString("Fix the failing checks and re-run any cancelled or stale ones, then retry:\n")
		fmt.Fprintf(&sb, "```\nschemabot apply -e %s\n```\n", environment)
		return sb.String()
	}
	sb.WriteString("Cannot apply while PR checks are not passing:\n\n")
	sb.WriteString("| Check | Status |\n")
	sb.WriteString("|-------|--------|\n")
	for _, f := range notPassing {
		fmt.Fprintf(&sb, "| %s | %s |\n", inlineCodeCell(f.Name), f.State)
	}
	sb.WriteString("\nFix the failing checks and re-run any cancelled or stale ones, then retry:\n")
	fmt.Fprintf(&sb, "```\nschemabot apply -e %s\n```\n", environment)

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedByCheckStatusError renders a comment when apply is blocked
// because the GitHub API returned an error while fetching PR check statuses.
// The function recognises the "Resource not accessible" permission error and
// surfaces a targeted hint; the error itself is never rendered — raw GitHub
// errors can carry internal detail (hosts, headers, newlines) that must not
// land in PR markdown, so operators triage from the server logs. Both branches
// include a fenced retry command, matching the non-passing/in-progress siblings.
type CheckStatusAccessDetails struct {
	GitHubApp              string
	MissingPermissions     []string
	ChecksReadable         bool
	CommitStatusesReadable bool
}

func RenderApplyBlockedByCheckStatusError(environment string, err error, details *CheckStatusAccessDetails) string {
	var sb strings.Builder

	// Failure glyph, not refusal: a check-status read error is transient — an
	// unchanged retry can succeed — so this is a failed verification the apply
	// fail-closed on, not a request SchemaBot refuses to perform.
	writeEnvironmentTitle(&sb, glyph.Failed+" Apply Blocked", environment)

	if err != nil && strings.Contains(err.Error(), "Resource not accessible") {
		app := "SchemaBot GitHub App"
		if details != nil && details.GitHubApp != "" {
			app = fmt.Sprintf("SchemaBot GitHub App `%s`", details.GitHubApp)
		}
		fmt.Fprintf(&sb, "The %s cannot read PR check statuses for this repository.\n\n", app)

		switch {
		case details != nil && len(details.MissingPermissions) > 0:
			sb.WriteString("The diagnostic REST probes indicate the installation is missing or has not accepted:\n")
			for _, permission := range details.MissingPermissions {
				fmt.Fprintf(&sb, "- **%s**\n", permission)
			}
			sb.WriteString("\nGrant or accept those permissions, then retry:\n")
		case details != nil && details.ChecksReadable && details.CommitStatusesReadable:
			sb.WriteString("Diagnostic REST probes could read both **Checks** and **Commit statuses**, so the check-status read failed even though the underlying permissions appear readable. Retry the command. If it keeps failing, inspect the SchemaBot logs for the exact GitHub API error:\n")
		default:
			sb.WriteString("Verify the app installation has access to this repository and has permission to read both **Checks** and **Commit statuses**, then retry:\n")
		}
		fmt.Fprintf(&sb, "```\nschemabot apply -e %s\n```\n", environment)
		return sb.String()
	}

	sb.WriteString("Unable to verify PR check statuses. See server logs for details.\n\n")
	sb.WriteString("Retry:\n")
	fmt.Fprintf(&sb, "```\nschemabot apply -e %s\n```\n", environment)

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedByInProgressChecks renders a comment when apply is blocked
// because PR checks have not finished verifying the commit. Two distinct causes
// are surfaced with distinct remediation:
//
//   - inProgress: non-SchemaBot checks GitHub has reported as still running.
//     These resolve on their own, so the guidance is to wait and retry.
//   - notReported: configured required checks that GitHub has not reported on
//     this commit at all. These will not necessarily resolve on their own — a
//     name that never reports (a typo in required_checks, a check not
//     configured on the repo, or a path-filtered workflow) means waiting is
//     futile — so the guidance is to verify the name and that the check runs on
//     this PR, not to wait indefinitely.
func RenderApplyBlockedByInProgressChecks(environment string, inProgress, notReported []BlockingCheck) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, "⏳ Apply Blocked", environment)
	if len(inProgress) == 0 && len(notReported) == 0 {
		// Defensive: callers should only invoke this template when at least
		// one in-progress or not-reported check has been identified. Render a
		// generic message rather than empty Markdown tables with column headers
		// but no rows.
		sb.WriteString("Cannot apply until PR checks finish verifying this commit.\n\n")
		sb.WriteString("Wait for checks to complete and retry:\n")
		fmt.Fprintf(&sb, "```\nschemabot apply -e %s\n```\n", environment)
		return sb.String()
	}

	if len(inProgress) > 0 {
		sb.WriteString("Cannot apply while PR checks are still running:\n\n")
		sb.WriteString("| Check | Status |\n")
		sb.WriteString("|-------|--------|\n")
		for _, c := range inProgress {
			fmt.Fprintf(&sb, "| %s | %s |\n", inlineCodeCell(c.Name), c.State)
		}
		if anyCheckInState(inProgress, checkStatusWaiting) {
			sb.WriteString("\nA check in `waiting` is paused for a deployment reviewer to approve or reject its environment and will not finish on its own. ")
			sb.WriteString("If the apply should not depend on that approval, leave the check out of `required_checks`.\n")
		}
		sb.WriteString("\nWait for checks to complete and retry:\n")
		fmt.Fprintf(&sb, "```\nschemabot apply -e %s\n```\n", environment)
	}

	if len(notReported) > 0 {
		if len(inProgress) > 0 {
			sb.WriteString("\n")
		}
		sb.WriteString("These required checks have not reported on this commit:\n\n")
		sb.WriteString("| Check | Status |\n")
		sb.WriteString("|-------|--------|\n")
		for _, c := range notReported {
			fmt.Fprintf(&sb, "| %s | %s |\n", inlineCodeCell(c.Name), c.State)
		}
		sb.WriteString("\nIf a check never reports, waiting will not unblock the apply. ")
		sb.WriteString("Verify the name in `required_checks` matches the check exactly and that it runs on this PR, then retry:\n")
		fmt.Fprintf(&sb, "```\nschemabot apply -e %s\n```\n", environment)
	}

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedByPriorEnvCheckError renders a comment when apply is blocked
// because the GitHub API returned an error while verifying a prior environment's
// aggregate check status. Reason describes the operation that failed (e.g.
// "create GitHub client", "fetch PR details", "query check runs"). The error
// itself is never rendered — raw GitHub/storage errors can carry internal
// detail that must not land in PR markdown, so operators triage from the
// server logs.
func RenderApplyBlockedByPriorEnvCheckError(priorEnv, reason string) string {
	var sb strings.Builder

	// Failure glyph, not refusal: the prior-environment read is transient —
	// an unchanged retry can succeed — so this is a failed verification the
	// apply fail-closed on, not a request SchemaBot refuses to perform.
	sb.WriteString("## " + glyph.Failed + " Apply Blocked\n\n")
	fmt.Fprintf(&sb, "Could not verify %s status: failed to %s. Retry the apply command.\n\n", priorEnv, reason)
	sb.WriteString("_See server logs for details._")

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedByMissingPriorEnvCheck renders a comment when apply is
// blocked because SchemaBot cannot find a completed check for a required prior
// environment. This is distinct from a read/API error: retrying the later apply
// does not create the missing prior-environment check.
func RenderApplyBlockedByMissingPriorEnvCheck(priorEnv string) string {
	var sb strings.Builder

	sb.WriteString("## " + glyph.Refused + " Apply Blocked\n\n")
	fmt.Fprintf(&sb, "SchemaBot could not find a completed `%s` check for this PR.\n\n", priorEnv)
	fmt.Fprintf(&sb, "SchemaBot must verify `%s` before applying a later environment. Create the missing `%s` status with:\n", priorEnv, priorEnv)
	fmt.Fprintf(&sb, "```\nschemabot plan -e %s\n```\n\n", priorEnv)
	fmt.Fprintf(&sb, "If the plan finds changes, apply `%s` and wait for the SchemaBot check to succeed. Then retry this apply.\n", priorEnv)

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedByStalePriorEnvCheck renders a comment when apply is
// blocked because the prior environment's stored check state was recorded on a
// commit other than the one this apply read its schema from. A result for
// another commit does not verify what the PR would apply now, so the prior
// environment has to be re-checked on the PR head; retrying the later apply
// alone does not help unless that check lands first. The comment names both
// commits without ranking them: the head may have moved while the command ran,
// so headSHA is not always the newer of the two.
func RenderApplyBlockedByStalePriorEnvCheck(priorEnv, checkSHA, headSHA string) string {
	var sb strings.Builder

	sb.WriteString("## " + glyph.Refused + " Apply Blocked\n\n")
	fmt.Fprintf(&sb, "The `%s` check for this PR was recorded on commit `%s`, but this apply read the schema at commit `%s`.\n\n", priorEnv, shortSHA(checkSHA), shortSHA(headSHA))
	fmt.Fprintf(&sb, "SchemaBot only accepts a `%s` result recorded on the commit being applied. Re-check `%s` on the PR head with:\n", priorEnv, priorEnv)
	fmt.Fprintf(&sb, "```\nschemabot plan -e %s\n```\n\n", priorEnv)
	fmt.Fprintf(&sb, "If the plan finds changes, apply `%s` and wait for the SchemaBot check to succeed. Then retry this apply.\n", priorEnv)

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedByUntrustedPriorEnvCheck renders a comment when apply is
// blocked because the prior environment's check exists on the PR head but was
// created only by GitHub Apps this deployment does not trust. Re-running plan
// or apply on the prior environment cannot fix this — the remediation is a
// server config change (trusting the owning deployment's App) or removing a
// spoofed check, so the comment must not suggest the plan/apply loop.
func RenderApplyBlockedByUntrustedPriorEnvCheck(priorEnv, checkName string, untrustedApps []string) string {
	var sb strings.Builder

	sb.WriteString("## " + glyph.Refused + " Apply Blocked\n\n")
	fmt.Fprintf(&sb, "A `%s` check named `%s` exists on this PR, but it was created by a GitHub App this SchemaBot deployment does not trust:\n\n", priorEnv, checkName)
	for _, app := range untrustedApps {
		fmt.Fprintf(&sb, "- `%s`\n", app)
	}
	sb.WriteString("\n")
	fmt.Fprintf(&sb, "SchemaBot only verifies `%s` through check runs created by trusted SchemaBot deployment Apps.\n\n", priorEnv)
	sb.WriteString("### Next steps\n")
	fmt.Fprintf(&sb, "- If the App above is the SchemaBot deployment that owns `%s`, an operator must add its slug to `github.trusted-check-app-slugs` in this deployment's server config.\n", priorEnv)
	sb.WriteString("- If you do not recognize the App, do not trust it. The check may be impersonating SchemaBot.\n\n")
	fmt.Fprintf(&sb, "Re-running `schemabot plan -e %s` will not resolve this.\n", priorEnv)

	return offerSupportChannel(sb.String())
}

// RetryCommand is the command a blocked apply or apply-confirm asks the
// operator to send again once the block clears, scoped and optioned as they
// sent it. Consent leads into it when the original carried --allow-unsafe,
// which the operator types again rather than having it copied.
type RetryCommand struct {
	Command string
	Consent string
}

// ApplyRetry is the RetryCommand for a blocked apply.
func ApplyRetry(environment, database string, opts ApplyCommandOptions) RetryCommand {
	return RetryCommand{Command: ApplyCommand(environment, database, opts), Consent: UnsafeReconsent(opts)}
}

// ApplyConfirmRetry is the RetryCommand for a blocked apply-confirm. The block
// keeps the pending confirmation, so the same apply-confirm runs it.
func ApplyConfirmRetry(environment, database string, opts ApplyCommandOptions) RetryCommand {
	return RetryCommand{
		Command: scopedApplyCommand("schemabot apply-confirm", environment, database, confirmCommandOptions(opts)),
		Consent: UnsafeReconsent(opts),
	}
}

// RenderApplyBlockedByPriorEnvInProgress renders a comment when an apply is blocked
// because a prior environment's apply is currently running.
func RenderApplyBlockedByPriorEnvInProgress(database, environment, priorEnv string, retry RetryCommand) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, "⏳ Apply Blocked", environment)
	writeDBLine(&sb, database)
	sb.WriteString("\n")
	fmt.Fprintf(&sb, "%s is currently in progress. Wait for it to complete before applying to %s.\n\n", capitalizeFirst(priorEnv), environment)
	writeRerunCommand(&sb, fmt.Sprintf("Once %s completes, retry", priorEnv), retry.Consent, retry.Command, "\n")

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedByPriorEnvNotOnHead renders a comment when an apply is
// blocked because the prior environment's check has not run on the PR's
// latest commit yet, though it ran on an earlier commit of the PR. The
// deployment that owns the prior environment checks every push, so a check on
// the latest commit is on its way: the next step is to wait for it, not to
// plan the prior environment by hand.
func RenderApplyBlockedByPriorEnvNotOnHead(database, environment, checkName, lastCheckedSHA, headSHA string, retry RetryCommand) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, "⏳ Apply Blocked", environment)
	writeDBLine(&sb, database)
	sb.WriteString("\n")
	fmt.Fprintf(&sb, "The `%s` check last ran on commit `%s`. It has not run on the latest commit `%s` yet. SchemaBot runs it again after every push.\n\n", checkName, shortSHA(lastCheckedSHA), shortSHA(headSHA))
	writeRerunCommand(&sb, fmt.Sprintf("Wait for the `%s` check on `%s` to finish. Then retry", checkName, shortSHA(headSHA)), retry.Consent, retry.Command, "\n")

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedByStoppedPriorEnvApply renders a comment when an apply is
// blocked because a prior environment's apply is stopped: it holds the prior
// environment until it is started again, so it is the operator's move, not
// something to wait for.
func RenderApplyBlockedByStoppedPriorEnvApply(database, environment, priorEnv string, retry RetryCommand) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Refused+" Apply Blocked", environment)
	writeDBLine(&sb, database)
	sb.WriteString("\n")
	fmt.Fprintf(&sb, "%s has a stopped apply. Start it again with the command on its progress comment.\n\n", capitalizeFirst(priorEnv))
	writeRerunCommand(&sb, fmt.Sprintf("Once %s completes, retry", priorEnv), retry.Consent, retry.Command, "\n")

	return offerSupportChannel(sb.String())
}

// RenderApplyBlockedByUnlistedEnvironment renders a comment when an apply is
// blocked because this scoped SchemaBot instance cannot enforce staging-first
// promotion ordering: the target environment is not part of the configured
// promotion order, so SchemaBot cannot determine which environments must be
// applied before it. This is a configuration error that an operator must fix.
func RenderApplyBlockedByUnlistedEnvironment(environment string, promotionOrder []string) string {
	var sb strings.Builder

	writeEnvironmentTitle(&sb, glyph.Refused+" Apply Blocked", environment)
	fmt.Fprintf(&sb, "`%s` is not in the configured promotion order, so SchemaBot cannot determine which environments must be applied before it and cannot enforce staging-first ordering.\n\n", environment)
	if len(promotionOrder) > 0 {
		fmt.Fprintf(&sb, "Configured promotion order: `%s`\n\n", strings.Join(promotionOrder, "` → `"))
	}
	fmt.Fprintf(&sb, "Add `%s` to `environment_order` (the server-wide list, or this database's override when it has one) so SchemaBot knows where it sits in the promotion sequence, then retry the apply.\n", environment)

	return offerSupportChannel(sb.String())
}
