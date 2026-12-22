// Package checkstate holds the vocabulary of SchemaBot's stored check state and
// the reading of it an operator needs during triage.
//
// A GitHub Check Run is the visible object on a PR commit. Stored check state is
// the row SchemaBot keeps to decide what that Check Run should say. The two can
// disagree, and when they do the question is always the same: is this a state
// SchemaBot will resolve on its own, or one waiting on a person? Answering it
// from the row is what this package is for, so the answer does not have to be
// re-derived from server logs.
//
// Every reading here errs toward "waiting on a person". Telling an operator to
// wait on something that will never resolve costs far more than telling them to
// look at something that would have cleared anyway.
package checkstate

import (
	"fmt"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// GitHub Check Run status values.
const (
	StatusQueued     = "queued"
	StatusInProgress = "in_progress"
	StatusCompleted  = "completed"
)

// GitHub Check Run conclusion values.
const (
	ConclusionSuccess        = "success"
	ConclusionFailure        = "failure"
	ConclusionActionRequired = "action_required"
	ConclusionNeutral        = "neutral"
	ConclusionSkipped        = "skipped"
)

// ConclusionClearsGate reports whether a completed Check Run's conclusion lets
// branch protection pass.
//
// Only the conclusions GitHub itself treats as passing clear it. Anything else
// holds the gate, including a value this list does not know: a conclusion that
// cannot be read as passing is not one to report as passing.
func ConclusionClearsGate(conclusion string) bool {
	switch conclusion {
	case ConclusionSuccess, ConclusionNeutral, ConclusionSkipped:
		return true
	default:
		return false
	}
}

// AggregateSentinel is the value the aggregate row carries in place of both a
// database type and a database name. The aggregate is stored check state like
// any other row, but it rolls up the per-database rows rather than describing a
// database of its own.
const AggregateSentinel = "_aggregate"

// IsAggregate reports whether a stored row is the rollup rather than a
// database's own result. Both sentinel fields have to match: a database
// legitimately named like the sentinel is still a database, and reading its
// result as a rollup would attribute a real finding to a row that carries none.
func IsAggregate(check *storage.Check) bool {
	return check.DatabaseType == AggregateSentinel && check.DatabaseName == AggregateSentinel
}

// IsPendingDatabase reports whether a database's stored row is a plan that
// found changes no apply has made yet and nothing else blocks: the database
// is waiting only for its apply.
func IsPendingDatabase(check *storage.Check) bool {
	return check.Status == StatusCompleted && check.Conclusion == ConclusionActionRequired && check.HasChanges && check.BlockingReason == "" && check.DatabaseType != AggregateSentinel
}

// Durable blocking reasons recorded on a check row. A writer sets one when the
// block has to survive later writes that did not re-evaluate the condition, so
// a non-empty value is always a deliberate decision to keep the gate closed.
const (
	BlockSchemaRemovedAfterApplyStarted   = storage.SchemaRemovedAfterApplyStartedBlockingReason
	BlockRollbackCompleted                = "rollback_completed"
	BlockApplyCancelled                   = "apply_cancelled"
	BlockApplyCancelledAfterTaskCompleted = "apply_cancelled_after_task_completed"
	BlockConfigDiscoveryUnavailable       = "github_schema_config_discovery_unavailable"
	BlockConfigDiscoveryTimedOut          = "schema_config_discovery_timed_out"
	BlockConfigDiscoveryFailed            = "schema_config_discovery_failed"
	BlockGitHubQuotaReserved              = "github_quota_reserved"
	BlockPlanPublishVerificationFailed    = "plan_publish_verification_failed"
	BlockPRSchemaCapExceeded              = "pr_schema_cap_exceeded"
	BlockPRFileCapExceeded                = "pr_file_cap_exceeded"
	BlockManagedDirMissingConfig          = "managed_dir_missing_config"
	BlockNoAllowedConfiguredEnvironments  = "no_allowed_configured_environments"
	BlockParticipantUnresolved            = "participant_unresolved"
	BlockNarrowedApply                    = "narrowed_apply"
	BlockPlanFailedUnrecorded             = "plan_failed_unrecorded"
	BlockPlanRefusedBySourcePolicy        = "plan_refused_by_source_policy"
	BlockReviewTimeDeploymentDrift        = storage.ReviewTimeDeploymentDriftBlockingReason
	BlockNamespacePlacementRefused        = storage.NamespacePlacementRefusedBlockingReason
	BlockSchemaChangedReplanFailed        = storage.MergeGateReplanFailedBlockingReason
	BlockSchemaChangedReplanDeferred      = storage.MergeGateReplanDeferredBlockingReason
)

// blockClass is what a durable blocking reason means for the operator reading
// it: who has to move, and whether waiting is ever the answer.
type blockClass int

const (
	// blockGuard: a condition outside the check failed it closed. Something a
	// person controls has to change before a re-plan can lift it.
	blockGuard blockClass = iota
	// blockReconciliation: work may have reached the target, so the target and
	// the pull request may no longer describe the same schema. Once the apply
	// has settled, a person makes the two agree and then plans the environment,
	// and that plan replaces the block, passing only if the target matches the
	// pull request. SchemaBot runs that plan itself only for a schema change the
	// pull request removed after its own apply completed (MG-10).
	blockReconciliation
	// blockAwaitingReport: another deployment owes a result. SchemaBot lifts
	// the block when that result arrives.
	blockAwaitingReport
)

// blockClasses classifies every durable blocking reason SchemaBot writes.
//
// Review-time deployment drift is a guard rather than a reconciliation: the
// deployments may simply have moved on from the primary plan, and a re-plan
// that re-evaluates the rollup lifts the block once they match. Reading it as
// a reconciliation would deny the action that actually clears it.
//
// A narrowed apply is a guard for the same reason: it changed one target of
// the rollout, and a plan of the whole environment lifts the block once every
// target has the change.
//
// An unlisted reason is read as blockGuard: the column is a plain string, so a
// value this table does not know about is one whose remedy cannot be asserted,
// and the honest reading of an unknown block is that someone has to look at it.
// The completeness test over the writers' own registry keeps a newly added
// reason from silently taking that default.
var blockClasses = map[string]blockClass{
	BlockSchemaRemovedAfterApplyStarted:   blockReconciliation,
	BlockRollbackCompleted:                blockReconciliation,
	BlockApplyCancelledAfterTaskCompleted: blockReconciliation,
	BlockApplyCancelled:                   blockGuard,
	BlockReviewTimeDeploymentDrift:        blockGuard,
	BlockNamespacePlacementRefused:        blockGuard,
	BlockConfigDiscoveryUnavailable:       blockGuard,
	BlockConfigDiscoveryTimedOut:          blockGuard,
	BlockConfigDiscoveryFailed:            blockGuard,
	BlockGitHubQuotaReserved:              blockGuard,
	BlockPlanPublishVerificationFailed:    blockGuard,
	BlockPRFileCapExceeded:                blockGuard,
	BlockPRSchemaCapExceeded:              blockGuard,
	BlockManagedDirMissingConfig:          blockGuard,
	BlockNoAllowedConfiguredEnvironments:  blockGuard,
	BlockNarrowedApply:                    blockGuard,
	BlockPlanFailedUnrecorded:             blockGuard,
	BlockPlanRefusedBySourcePolicy:        blockGuard,
	BlockSchemaChangedReplanFailed:        blockGuard,
	BlockSchemaChangedReplanDeferred:      blockGuard,
	BlockParticipantUnresolved:            blockAwaitingReport,
}

// BlockingReasonIsClassified reports whether a durable blocking reason has an
// asserted remedy rather than falling back to the unknown-block default.
func BlockingReasonIsClassified(reason string) bool {
	_, ok := blockClasses[reason]
	return ok
}

// ReconciliationBlockingReasons returns every durable blocking reason that
// says work may have reached the target, sorted. A guard block written over a
// row carrying one of them would trade "reconcile the target" for "re-plan",
// so writers that must not weaken a block keep these rows as they are.
func ReconciliationBlockingReasons() []string {
	var reasons []string
	for reason, class := range blockClasses {
		if class == blockReconciliation {
			reasons = append(reasons, reason)
		}
	}
	slices.Sort(reasons)
	return reasons
}

// RollupBlockingReasons returns the durable blocking reasons that only a
// fresh review-time rollup may clear, sorted. They depend on live deployment
// state rather than PR content, so a writer that did not run the rollup keeps
// rows carrying them as they are.
func RollupBlockingReasons() []string {
	reasons := []string{BlockReviewTimeDeploymentDrift, BlockNamespacePlacementRefused}
	slices.Sort(reasons)
	return reasons
}

// Reason codes for why a stored check row reads the way it does on a given
// commit. They are stable identifiers: an operator greps for one and a script
// branches on it.
//
// Every Reason* string constant in this file is a disposition code.
// TestCLIGuideListsEveryDisposition requires a row for each one in the
// Dispositions table of docs/cli.md, so give any other constant another name.
const (
	// ReasonResolved: the row covers the commit and concluded successfully.
	ReasonResolved = "resolved"
	// ReasonBlocked: the row covers the commit and concluded blocking. The
	// Check Run already says why.
	ReasonBlocked = "blocked"
	// ReasonGuardBlocked: a durable guard failed this row closed. It stays
	// blocking until the condition behind it changes and a plan re-runs it, or
	// on the rollup, until a re-run of the check or a new commit re-verifies
	// the pull request.
	ReasonGuardBlocked = "guard_blocked"
	// ReasonApplyRunning: an apply owns the row and is running against the
	// commit the PR is gated on.
	ReasonApplyRunning = "apply_running"
	// ReasonApplyRunningOnOlderCommit: an apply owns the row and is running
	// against an earlier commit. The gate waits for it to settle.
	ReasonApplyRunningOnOlderCommit = "apply_running_on_older_commit"
	// ReasonApplyStopped: an apply owns the row and is stopped. It will not
	// settle until an operator starts it, cancels it, or applies the pull
	// request's current schema over it.
	ReasonApplyStopped = "apply_stopped"
	// ReasonApplyOwnerUnknown: an apply owns the row but could not be read, so
	// whether the gate is waiting or owed cannot be answered from here.
	ReasonApplyOwnerUnknown = "apply_owner_unknown"
	// ReasonAwaitingPlan: nothing owns the row and no plan result covers the
	// commit yet.
	ReasonAwaitingPlan = "awaiting_plan"
	// ReasonEnvironmentNotConfigured: a plan-only row on an earlier commit is
	// in an environment the database is no longer configured for on this
	// server. No plan of that environment can run, so no plan of it replaces
	// the row; the next plan of the database in a configured environment
	// removes it.
	ReasonEnvironmentNotConfigured = "environment_not_configured"
	// ReasonAwaitingReplanAfterApply: an apply settled successfully but its row
	// still names an earlier commit, so the gate holds a result it already has.
	ReasonAwaitingReplanAfterApply = "awaiting_replan_after_apply"
	// ReasonAwaitingParticipantResult: another deployment owes the result this
	// row is folded from.
	ReasonAwaitingParticipantResult = "awaiting_participant_result"
	// ReasonReconciliationOwed: a terminal outcome left the target diverged
	// from the PR. A person makes the two agree, and their plan then clears it.
	ReasonReconciliationOwed = "reconciliation_owed"
	// ReasonAggregateRollup: the row is the aggregate. It says nothing of its
	// own; it reports what the per-database rows add up to.
	ReasonAggregateRollup = "aggregate_rollup"
)

// Disposition is the reading of one stored check row against the commit the PR
// is gated on.
type Disposition struct {
	// Reason is the stable code, one of the Reason constants.
	Reason string
	// Summary states what the row says, in one line.
	Summary string
	// Remedy states what moves it, whether that is waiting or acting.
	Remedy string
	// Blocking reports whether this row keeps the aggregate from passing.
	Blocking bool
	// SelfConverging reports whether SchemaBot reaches the resolved state on
	// its own. False means the row is waiting on a person, and how long it has
	// been sitting is not the question to ask about it.
	SelfConverging bool
}

// CoversHead reports whether a stored row speaks for the commit the pull
// request is gated on. An unknown head is not evidence that a row is stale, so
// a row is read as current when no head is known: reporting it as recorded for
// another commit would invent a staleness nothing observed.
//
// Every reader asks this the same way, through here. A caller deriving it from
// a bare string comparison agrees with Diagnose only until the head is unknown,
// and then reports a row as recorded for another commit while that same row's
// disposition says it is current.
func CoversHead(check *storage.Check, headSHA string) bool {
	return headSHA == "" || check.HeadSHA == headSHA
}

// Diagnose reads a stored check row against the commit the PR is gated on.
//
// The row's own commit is what makes this a reading rather than a lookup: a row
// recorded for an earlier commit contributes to the aggregate as blocking
// whatever it concluded, so its stored conclusion alone never answers what the
// PR is waiting for.
//
// apply is the apply the row names, when the caller could read it. Pass nil
// when the row names none, and nil when the lookup failed: an owned row whose
// owner is unreadable is reported as unknown rather than as one more running
// apply, since the owner's state is the whole difference between waiting and
// reconciling.
//
// planEnvironment is set when the server no longer plans the row's database in
// the row's environment, and names an environment it does still plan the
// database in, whose plan removes the row. Pass "" when the row's environment
// is configured, when that is not known, or when the database has no
// environment left to plan: the row then keeps the reading it would have in a
// configured environment rather than naming a plan that cannot run.
//
// tenant is the deployment's own tenant, which the plan commands a remedy
// names carry; pass "" for an untenanted deployment.
func Diagnose(check *storage.Check, headSHA string, apply *storage.Apply, planEnvironment, tenant string) Disposition {
	coversHead := CoversHead(check, headSHA)

	// A durable blocking reason outranks everything below it. The writer set it
	// so the block would survive writes that did not re-evaluate the condition,
	// and the publisher honors it the same way, refusing to recompute over it.
	if check.BlockingReason != "" {
		return blockingReasonDisposition(check, tenant)
	}
	// The aggregate carries no finding of its own, so reading it as a plan
	// result would attribute a per-database answer to a rollup.
	if IsAggregate(check) {
		return aggregateDisposition(check, coversHead)
	}
	// A plan-only row in an environment the database no longer has would
	// otherwise read as awaiting a plan of that environment, which the server
	// refuses. The plan that removes it is one of any configured environment.
	if planEnvironment != "" && isSettledPlanOnlyRowOnEarlierCommit(check, coversHead) {
		return Disposition{
			Reason:   ReasonEnvironmentNotConfigured,
			Summary:  "This row is for an environment the database is no longer configured for, so no plan of that environment can replace it.",
			Remedy:   fmt.Sprintf("Comment `schemabot plan -e %s` on the pull request, or push a commit. The next plan of this database removes the row.", planEnvironment),
			Blocking: true,
		}
	}
	if check.Status != StatusCompleted {
		// An unreadable owner only changes the reading of a row still in
		// flight, which is the one reading that turns on what the apply is
		// doing. A settled row already carries its outcome, and a terminal
		// write can leave ownership behind deliberately, so consulting the
		// apply there would turn a pruned apply into a blocking answer for a
		// row that has nothing left to wait for.
		if check.ApplyID != 0 && apply == nil {
			return Disposition{
				Reason:   ReasonApplyOwnerUnknown,
				Summary:  "An apply owns this check, but that apply could not be read from storage.",
				Remedy:   "Find the apply for this database and environment with `schemabot status`. Until it is known, treat this row as blocking.",
				Blocking: true,
			}
		}
		return runningDisposition(check, apply, coversHead, tenant)
	}
	if !terminalOutcomeIsSuccess(check) {
		return terminalBlockDisposition(check, coversHead, tenant)
	}
	if coversHead {
		return Disposition{
			Reason:         ReasonResolved,
			Summary:        "The plan for this commit concluded successfully.",
			Remedy:         "Nothing to do.",
			SelfConverging: true,
		}
	}
	if check.ApplyID != 0 {
		return Disposition{
			Reason:         ReasonAwaitingReplanAfterApply,
			Summary:        "An apply succeeded, but its result is recorded for an earlier commit, so the gate holds it as blocking.",
			Remedy:         "SchemaBot re-plans this database when the apply settles. If it has not, comment `schemabot plan -e <environment>` on the pull request to record a result for the current commit.",
			Blocking:       true,
			SelfConverging: true,
		}
	}
	return Disposition{
		Reason:         ReasonAwaitingPlan,
		Summary:        "The last plan result is recorded for an earlier commit.",
		Remedy:         "A plan for the current commit is expected. If none arrives, comment `schemabot plan -e <environment>` on the pull request.",
		Blocking:       true,
		SelfConverging: true,
	}
}

// PlanCommand is the plan of one database in one environment. It carries the
// deployment's tenant when there is one, since a tenanted deployment ignores a
// command that names no tenant. The Check Run and `checks show` both name this
// command, so both build it here.
func PlanCommand(environment, database, tenant string) string {
	return withTenant(fmt.Sprintf("schemabot plan -e %s -d %s", environment, database), tenant)
}

// PlanEnvironmentCommand is the plan of every database the pull request changes
// in one environment. It is the step that clears a block whose pull request
// matches the target by no longer changing the database: a plan that names the
// database needs that database's schema files in the pull request to find a
// configuration, and a pull request that stopped changing it has none, while a
// plan that names none finds no SchemaBot files and refreshes the checks. A
// pull request that still changes the database is planned by it too.
func PlanEnvironmentCommand(environment, tenant string) string {
	return withTenant(fmt.Sprintf("schemabot plan -e %s", environment), tenant)
}

// stoppedApplyRemedy names the three commands that move a stopped apply's check:
// start resumes the apply, cancel ends it, and an apply comment applies the pull
// request's current schema, taking over the stopped copy. A plan is not one of
// them: no plan replaces a stopped apply's result.
func stoppedApplyRemedy(check *storage.Check, apply *storage.Apply, tenant string) string {
	environment := orPlaceholder(check.Environment, "<environment>")
	database := orPlaceholder(check.DatabaseName, "<database>")
	applyID := orPlaceholder(apply.ApplyIdentifier, "<apply-id>")
	return fmt.Sprintf("Run one of these. To resume the stopped apply, run `schemabot start %s -e %s`. "+
		"To end it, run `schemabot cancel %s -e %s`. "+
		"To apply the pull request's current schema instead, comment `%s` on the pull request. If the pull request changes more than one database, add `-d %s` to apply only this one. "+
		"The new apply takes over the stopped copy, and asks before it throws one away. "+
		"The apply does not settle on its own, and a plan does not clear this row.",
		applyID, environment, applyID, environment, withTenant("schemabot apply -e "+environment, tenant), database)
}

// orPlaceholder is value, or placeholder when value is empty.
func orPlaceholder(value, placeholder string) string {
	if value == "" {
		return placeholder
	}
	return value
}

// ReconciliationRemedy says what clears the block a settled apply left on the
// databases the given plan commands cover. A person first makes the pull
// request and the target agree, and their plan then records that the two
// match. SchemaBot runs that plan on its own only when the pull request
// removed a schema change after its own apply completed (MG-10): the pull
// request then asks nothing of the database, so a plan that finds nothing to
// do shows the target already holds what merging would leave there.
func ReconciliationRemedy(planCommands ...string) string {
	return reconciliationRemedy("make the pull request and the target agree: apply the change again, or change the pull request to match the target", planCommands)
}

// MatchTargetRemedy is ReconciliationRemedy for a row whose change should not
// simply be applied again: a rollback undid it on purpose, or the pull request
// no longer carries it, so no apply from this pull request can reach it. The
// pull request is what changes to match the target.
//
// A pull request that no longer has any SchemaBot files gets only a check
// refresh from the plan: nothing is compared, and the passing check says only
// that the pull request no longer changes managed files. The remedy names the
// nonce edit that makes the plan compare the target.
func MatchTargetRemedy(planCommands ...string) string {
	return reconciliationRemedy("change the pull request to match the target", planCommands) +
		" With no SchemaBot files left in the pull request, the plan only refreshes this check and compares nothing. " +
		"To compare, add or toggle a `# nonce` comment line in that database's `schemabot.yaml` and plan again. An empty plan means the two match."
}

func reconciliationRemedy(firstStep string, planCommands []string) string {
	quoted := make([]string, len(planCommands))
	for i, command := range planCommands {
		quoted[i] = "`" + command + "`"
	}
	return "Once the apply has settled, " + firstStep + ". " +
		"Then comment " + strings.Join(quoted, " and ") + " on the pull request. The plan clears this block once the two match, and otherwise lists what still differs."
}

// checkReconciliationRemedy is the remedy for check's own database and
// environment, or for the placeholder plan when the row does not record them,
// as a rollup does not. A row whose change was rolled back, or that the pull
// request no longer changes, gets MatchTargetRemedy with the plan of its
// environment (PlanEnvironmentCommand); every other row gets
// ReconciliationRemedy with the plan of its database.
func checkReconciliationRemedy(check *storage.Check, tenant string) string {
	if ReapplyIsNotTheRemedy(check.BlockingReason) {
		if IsAggregate(check) || check.Environment == "" {
			return MatchTargetRemedy(PlanEnvironmentCommand("<environment>", tenant))
		}
		return MatchTargetRemedy(PlanEnvironmentCommand(check.Environment, tenant))
	}
	if IsAggregate(check) || check.Environment == "" || check.DatabaseName == "" {
		return ReconciliationRemedy(withTenant("schemabot plan -e <environment>", tenant))
	}
	return ReconciliationRemedy(PlanCommand(check.Environment, check.DatabaseName, tenant))
}

// ReapplyIsNotTheRemedy reports whether a blocking reason rules out applying
// the change again: a rollback that completed undid it on purpose, and a pull
// request that stopped changing the database no longer carries it.
func ReapplyIsNotTheRemedy(reason string) bool {
	return reason == BlockRollbackCompleted || reason == BlockSchemaRemovedAfterApplyStarted
}

// withTenant appends the --tenant flag to a command when tenant is set.
func withTenant(command, tenant string) string {
	if tenant == "" {
		return command
	}
	return command + " --tenant " + tenant
}

// blockingReasonDisposition reads a row a durable guard failed closed. The
// stored reason, not the row's status or ownership, is what says who has to
// move: a rollback clears its apply ownership on the way out, so ownership
// alone would read a reconciliation as an ordinary plan verdict.
func blockingReasonDisposition(check *storage.Check, tenant string) Disposition {
	switch blockClasses[check.BlockingReason] {
	case blockReconciliation:
		if check.BlockingReason == BlockSchemaRemovedAfterApplyStarted {
			return Disposition{
				Reason:   ReasonReconciliationOwed,
				Summary:  "An apply started before the pull request stopped changing this database, and the target may not match the pull request.",
				Remedy:   checkReconciliationRemedy(check, tenant),
				Blocking: true,
			}
		}
		return Disposition{
			Reason:   ReasonReconciliationOwed,
			Summary:  "A terminal outcome left this check blocking, and the target may not match the pull request.",
			Remedy:   checkReconciliationRemedy(check, tenant),
			Blocking: true,
		}
	case blockAwaitingReport:
		return Disposition{
			Reason:         ReasonAwaitingParticipantResult,
			Summary:        "This check is folded from another deployment's result, which has not arrived.",
			Remedy:         "Follow the deployment that owes the result. SchemaBot lifts the block when it reports.",
			Blocking:       true,
			SelfConverging: true,
		}
	case blockGuard:
		fallthrough
	default:
		// A guard block on the rollup does not record which database and
		// environment set it, so no plan of one of them can prove it no longer
		// holds. Only re-verifying the whole pull request releases it.
		if IsAggregate(check) {
			return Disposition{
				Reason:   ReasonGuardBlocked,
				Summary:  "A guard failed the rollup closed and recorded why, so no plan command clears it.",
				Remedy:   "The Check Run's summary states what failed. Fix that, then re-run the check or push a commit: either re-verifies the whole pull request and lifts the block once the guard passes.",
				Blocking: true,
			}
		}
		return Disposition{
			Reason:   ReasonGuardBlocked,
			Summary:  "A guard failed this check closed and recorded why, so a write that did not re-evaluate the guard cannot clear it.",
			Remedy:   "The Check Run's summary states what failed. Fix that, then a new commit or `schemabot plan -e <environment>` re-runs the guard.",
			Blocking: true,
		}
	}
}

// aggregateDisposition reads the rollup row. Its remedy is always the same:
// whatever the per-database rows below it are waiting for.
func aggregateDisposition(check *storage.Check, coversHead bool) Disposition {
	settledPassing := check.Status == StatusCompleted && terminalOutcomeIsSuccess(check)
	if settledPassing && coversHead {
		return Disposition{
			Reason:         ReasonAggregateRollup,
			Summary:        "The rollup passes for this commit.",
			Remedy:         "Nothing to do.",
			SelfConverging: true,
		}
	}
	if !coversHead {
		return Disposition{
			Reason:         ReasonAggregateRollup,
			Summary:        "The rollup is recorded for an earlier commit.",
			Remedy:         "It is republished when a result lands for the current commit. The rows below say what that is waiting on.",
			Blocking:       true,
			SelfConverging: true,
		}
	}
	// The rollup clears when the rows below it clear, and it carries nothing
	// that says whether they will. Some of them do not: a completed rollback
	// leaves a row only a reconcile clears, and the rollup over it looks the
	// same from here as one over a running apply. Claiming self-convergence
	// would tell an operator to wait on a gate no waiting opens.
	return Disposition{
		Reason:   ReasonAggregateRollup,
		Summary:  "The rollup is holding the merge gate open.",
		Remedy:   "Read the rows below: the rollup clears when every one of them does, and they say whether that needs anyone.",
		Blocking: true,
	}
}

// isSettledPlanOnlyRowOnEarlierCommit reports whether a row holds a finished
// plan result that no apply owns, recorded for a commit other than the one the
// PR is gated on. These are the rows a plan of the database settles when their
// environment is no longer configured.
func isSettledPlanOnlyRowOnEarlierCommit(check *storage.Check, coversHead bool) bool {
	return check.Status == StatusCompleted && check.ApplyID == 0 && !coversHead
}

// runningDisposition reads a row no terminal write has settled yet. An apply
// holding one is not the same as an apply advancing it: a stopped apply keeps
// its check in progress deliberately and settles only when an operator starts
// it, cancels it, or applies the pull request's current schema over it, so
// waiting is never the answer for one.
func runningDisposition(check *storage.Check, apply *storage.Apply, coversHead bool, tenant string) Disposition {
	if check.ApplyID == 0 {
		return Disposition{
			Reason:         ReasonAwaitingPlan,
			Summary:        "No plan result has been recorded yet.",
			Remedy:         "A plan is expected. If none arrives, comment `schemabot plan -e <environment>` on the pull request.",
			Blocking:       true,
			SelfConverging: true,
		}
	}
	if applyIsStopped(apply) {
		return Disposition{
			Reason:   ReasonApplyStopped,
			Summary:  "The apply holding this check is stopped, so the gate stays closed.",
			Remedy:   stoppedApplyRemedy(check, apply, tenant),
			Blocking: true,
		}
	}
	if coversHead {
		return Disposition{
			Reason:         ReasonApplyRunning,
			Summary:        "An apply is running against the commit the pull request is gated on.",
			Remedy:         "Follow it with `schemabot status`. If it completes, the gate clears. If it fails or stops, run `schemabot checks show` again for what to do next.",
			Blocking:       true,
			SelfConverging: true,
		}
	}
	return Disposition{
		Reason:         ReasonApplyRunningOnOlderCommit,
		Summary:        "An apply started on an earlier commit is still running, and it owns this check.",
		Remedy:         "A plan cannot replace a running apply's result. If the apply completes, the gate clears once a plan for the current commit lands. If it fails or stops, run `schemabot checks show` again for what to do next.",
		Blocking:       true,
		SelfConverging: true,
	}
}

// terminalBlockDisposition reads a row a terminal write left blocking without
// recording a durable reason for it, which makes it a plan verdict rather than
// a guard: the Check Run's own summary states the finding.
func terminalBlockDisposition(check *storage.Check, coversHead bool, tenant string) Disposition {
	if check.ApplyID != 0 {
		return Disposition{
			Reason:   ReasonReconciliationOwed,
			Summary:  "A terminal apply left this check blocking, and the target may not match the pull request.",
			Remedy:   checkReconciliationRemedy(check, tenant),
			Blocking: true,
		}
	}
	if coversHead {
		return Disposition{
			Reason:   ReasonBlocked,
			Summary:  "The plan for this commit concluded blocking.",
			Remedy:   "The Check Run's own summary states what it is blocking on.",
			Blocking: true,
		}
	}
	return Disposition{
		Reason:         ReasonAwaitingPlan,
		Summary:        "The last plan result concluded blocking and is recorded for an earlier commit.",
		Remedy:         "A plan for the current commit is expected. If none arrives, comment `schemabot plan -e <environment>` on the pull request.",
		Blocking:       true,
		SelfConverging: true,
	}
}

// applyIsStopped reports whether the apply holding a check is stopped. An apply
// that could not be read is not treated as stopped; that case is answered
// before this one, as an unknown owner.
func applyIsStopped(apply *storage.Apply) bool {
	return apply != nil && state.IsState(apply.State, state.Apply.Stopped)
}

// terminalOutcomeIsSuccess reports whether a settled row recorded a success.
//
// This is a narrower question than ConclusionClearsGate, and the two must not
// be collapsed. That one asks what GitHub's branch protection accepts from a
// Check Run, where neutral and skipped pass. This one asks what a stored row
// recorded, and success is the only conclusion a writer stores to mean the
// database's own result was clean. Every other value is either a recorded
// block or a value no writer produces, and a reading invented for a shape
// SchemaBot does not write is one nothing would ever correct.
func terminalOutcomeIsSuccess(check *storage.Check) bool {
	return check.Conclusion == ConclusionSuccess
}
