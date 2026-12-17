package webhook

import (
	"cmp"
	"time"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/checkstate"
)

// maxCheckRunTextLength is the GitHub API limit for check run output text.
const maxCheckRunTextLength = 65530

// GitHub Check Run status values.
const (
	checkStatusCompleted  = checkstate.StatusCompleted
	checkStatusInProgress = checkstate.StatusInProgress
	checkStatusQueued     = checkstate.StatusQueued
)

// GitHub Check Run conclusion values.
const (
	checkConclusionSuccess        = checkstate.ConclusionSuccess
	checkConclusionFailure        = checkstate.ConclusionFailure
	checkConclusionActionRequired = checkstate.ConclusionActionRequired
	checkConclusionNeutral        = checkstate.ConclusionNeutral
)

// aggregateCheckName is the default GitHub Check Run base name.
// Per-database stored check state provides granular internal status per
// environment and database; the aggregate rolls it into one visible conclusion so
// branch protection only needs one stable name per deployment.
const aggregateCheckName = api.DefaultGitHubCheckName

const (
	// defaultPriorEnvCheckMaxAttempts bounds the apply gate wait for prior
	// environment check state. It includes the first read plus retries, so the
	// default waits up to roughly three seconds before failing closed.
	defaultPriorEnvCheckMaxAttempts   = 4
	defaultPriorEnvCheckRetryInterval = time.Second
)

// aggregateSentinel is used for database type and database name when storing
// aggregate check state in the checks table. For the environment field,
// per-environment aggregates use the real environment name while the global
// aggregate (no allowed_environments) uses aggregateSentinel.
const aggregateSentinel = checkstate.AggregateSentinel

type checkBlockReason struct {
	blockingReason string
	message        string
	// title is the failing aggregate Check Run's title when this block is
	// posted, for a block whose message would contradict the default "Plan
	// failed". Empty keeps the default. It changes only the words: the Check
	// Run still fails.
	title string
	// summaryIsSafeMarkup marks a block whose posted summary SchemaBot built
	// as markdown, with every name from the PR in a code span. It is posted as
	// written, keeping its line breaks, instead of going through the
	// single-line sanitizer that would flatten it and cut it short.
	summaryIsSafeMarkup bool
}

// checkTitle is the title a failing aggregate Check Run shows when b is
// posted: b's own title, or "Plan failed" when it names none.
func (b checkBlockReason) checkTitle() string {
	return cmp.Or(b.title, planFailedCheckText)
}

// schemaRemovedAfterApplyBlock is used when the latest PR commit removes a
// schema change after an apply has already started. blockingReason is the stable
// machine-readable value stored in checks.blocking_reason; message is shown to
// users in per-database check state.
var schemaRemovedAfterApplyBlock = checkBlockReason{
	blockingReason: checkstate.BlockSchemaRemovedAfterApplyStarted,
	message:        "The current PR no longer contains a schema change whose apply has already started. Reconciliation is required before this check can pass.",
}

// rollbackCompletedBlock is used after a rollback succeeds. The target
// environment no longer has the schema requested by the PR, so the check must
// stay blocked until the PR is changed to match the target. The message says
// what happened and what to change; the plan command that clears the block is
// the remedy checkstate.MatchTargetRemedy gives for this reason, so it is not
// repeated here.
var rollbackCompletedBlock = checkBlockReason{
	blockingReason: checkstate.BlockRollbackCompleted,
	message:        "Schema changes were rolled back in this environment, so the target no longer has what this PR asks for. Change the PR to match the target before this check can pass.",
}

// applyCancelledBlock is used after a forward apply is cancelled before it
// changes the target environment. The check remains blocked until a plan
// confirms whether the PR still requests the schema change.
var applyCancelledBlock = checkBlockReason{
	blockingReason: checkstate.BlockApplyCancelled,
	message:        "The apply was cancelled before completion. Re-plan and re-apply if the schema change is still wanted, or remove it and re-run `schemabot plan` to converge this check.",
}

// applyCancelledAfterTaskCompletedBlock is used when a forward task for the
// target completed before a forward apply was cancelled — under the cancelled
// apply itself, or under an earlier one. Either way the completed task is
// durable evidence that the target may have changed, so SchemaBot never
// re-plans it on its own: a person reconciles the pull request and the target,
// and the plan they then run releases the gate (MG-10).
var applyCancelledAfterTaskCompletedBlock = checkBlockReason{
	blockingReason: checkstate.BlockApplyCancelledAfterTaskCompleted,
	message:        "Part of this PR's schema change completed in this environment before the apply was cancelled. Reconcile the PR and live schema before this check can pass.",
}

// githubConfigDiscoveryUnavailableBlock is used when GitHub is unavailable
// while SchemaBot is discovering which managed schema changes exist. The
// aggregate check must fail closed until SchemaBot can read PR metadata and
// repository contents.
var githubConfigDiscoveryUnavailableBlock = checkBlockReason{
	blockingReason: checkstate.BlockConfigDiscoveryUnavailable,
	message:        "SchemaBot failed this check closed because GitHub was unavailable while inspecting the PR schema files. Retry the check.",
}

// configDiscoveryTimedOutBlock is used when discovering which managed schema
// changes exist ran past the time a run allows it. GitHub answered, but not
// within the run's budget, so the aggregate check fails closed until a retry
// finishes the discovery.
var configDiscoveryTimedOutBlock = checkBlockReason{
	blockingReason: checkstate.BlockConfigDiscoveryTimedOut,
	message:        "SchemaBot failed this check closed because it ran out of time while inspecting the PR schema files. Retry the check.",
}

// configDiscoveryFailedBlock is used when SchemaBot cannot inspect PR schema
// files well enough to know which managed schema changes exist for a reason
// other than GitHub availability. The aggregate check must fail closed until
// SchemaBot can determine the managed schema configuration.
var configDiscoveryFailedBlock = checkBlockReason{
	blockingReason: checkstate.BlockConfigDiscoveryFailed,
	message:        "SchemaBot failed this check closed because it could not determine the managed schema configuration for this PR. Review the SchemaBot configuration and retry the check.",
}

// invalidConfigBlock is used when a schemabot.yaml at the head was read and is
// not a valid config. The file's content at a commit never changes, so
// re-running the check reads the same file and fails the same way; the message
// tells the author to push a fix instead of asking them to retry. It keeps the
// discovery-failed reason because it is the same block to every reader.
var invalidConfigBlock = checkBlockReason{
	blockingReason: checkstate.BlockConfigDiscoveryFailed,
	message:        "SchemaBot failed this check closed because a schemabot.yaml at this commit is not a valid config. Fix the file and push a commit. Re-running this check reads the same file.",
}

// githubQuotaReservedBlock is used when the installation's GitHub quota is
// down to the reserve SchemaBot holds back for check runs, so the reads that
// discover the PR's schema changes were not sent. Nothing is wrong with the
// PR or its configuration, and the reads go out again once the quota resets,
// so its message is built per refusal by githubQuotaReservedBlockFor to name
// the reset time. Nothing failed, so its title says what the check waits for.
var githubQuotaReservedBlock = checkBlockReason{
	blockingReason: checkstate.BlockGitHubQuotaReserved,
	title:          "Waiting for the GitHub quota to reset",
}

// githubQuotaReservedBlockFor returns githubQuotaReservedBlock with a message
// naming when the quota resets and what happens then. retriedAtReset is true
// only when a durable delivery re-runs the auto-plan after the reset: the one
// that posts the block, or a re-plan queued for the reset. Otherwise the
// author has to re-run the check, since every fold skips a stored aggregate
// block.
func githubQuotaReservedBlockFor(resetAt time.Time, retriedAtReset bool) checkBlockReason {
	block := githubQuotaReservedBlock
	block.message = "SchemaBot is holding back its remaining GitHub API quota for check runs, so it did not read this PR's schema files. "
	if retriedAtReset {
		block.message += "It will retry after the quota resets at " + quotaResetTime(resetAt) + "."
	} else {
		block.message += "Re-run this check after the quota resets at " + quotaResetTime(resetAt) + "."
	}
	return block
}

// quotaResetTime renders a quota reset as a UTC time of day, rounded up to the
// minute so that acting at the named minute is never early. GitHub's quota
// resets within the hour, so the date adds nothing.
func quotaResetTime(resetAt time.Time) string {
	rounded := resetAt.UTC()
	if truncated := rounded.Truncate(time.Minute); !truncated.Equal(rounded) {
		rounded = truncated.Add(time.Minute)
	}
	return rounded.Format("15:04") + " UTC"
}

// planPublishVerificationFailedBlock is used when the PR cannot be re-read to
// confirm a plan is being published for the head commit and base branch it was
// computed from. Publishing on an unverified PR is what that re-read exists to
// prevent, so the aggregate check fails closed instead. GitHub's own retries
// are already exhausted by the time this reason is reached, so it stands for
// the failures retrying does not fix — revoked App permissions, a PR that is
// gone, a response that cannot be read — which nothing else on the PR surfaces.
var planPublishVerificationFailedBlock = checkBlockReason{
	blockingReason: checkstate.BlockPlanPublishVerificationFailed,
	message:        "SchemaBot failed this check closed because it could not confirm this PR still has the commit and base branch its plan was computed from. Check SchemaBot's access to this repository, then retry the check.",
}

// prFileCapExceededBlock is used when a PR changes more files than GitHub will
// report for a single pull request, so SchemaBot's changed-file list is
// incomplete. Planning from a partial diff could miss a schema change entirely,
// so the aggregate fails closed. Unlike a GitHub outage this is a property of
// the PR itself — retrying returns the same truncated list — so the message
// tells the author how to get a plan instead of asking them to retry the check.
var prFileCapExceededBlock = checkBlockReason{
	blockingReason: checkstate.BlockPRFileCapExceeded,
	message: "SchemaBot cannot determine whether this PR contains managed schema changes. " + prFileCapExceededSentence + " " +
		"SchemaBot fails this check closed rather than planning from a partial diff, and retrying the check returns the same incomplete list. " +
		prFileCapSplitAdvice,
}

// prFileCapExceededSentence and prFileCapSplitAdvice state GitHub's
// changed-file cap and its remedy. The check summary and the plan and apply
// comments all use them, so every surface names the cap and the fix the same
// way.
const (
	prFileCapExceededSentence = "This pull request changes more files than GitHub will report for a single pull request, so the changed-file list SchemaBot reads is incomplete."
	prFileCapSplitAdvice      = "Split this pull request so GitHub reports the full changed-file list. If it carries schema changes, move them into their own smaller pull request."
)

// prFileCapCommandMessage is the PR comment line for a command that failed
// because the pull request is past GitHub's changed-file cap.
const prFileCapCommandMessage = "SchemaBot could not complete this command. " + prFileCapExceededSentence +
	" Running the command again returns the same list. " + prFileCapSplitAdvice

// quotaReservedCommandMessage is the PR comment line for a command whose
// GitHub reads the quota reserve held back. The refusal's own text carries the
// installation's remaining quota and reserve, which belong in the server log;
// the author needs only when the reads go out again.
func quotaReservedCommandMessage(resetAt time.Time) string {
	return "SchemaBot could not complete this command because it is holding back its remaining GitHub API quota for check runs. " +
		"Comment the command again after the quota resets at " + quotaResetTime(resetAt) + "."
}

var prSchemaCapBlock = checkBlockReason{
	blockingReason: checkstate.BlockPRSchemaCapExceeded,
	message:        prSchemaCapTitle,
}

// managedDirMissingConfigBlock is used when a PR changes schema files under a
// directory the server config manages (databases.<db>.allowed_dirs) but no
// schemabot.yaml resolves for them — for example because the PR removed the
// config while keeping schema changes. The aggregate fails closed so dropping
// the config cannot silently unmanage a server-owned schema directory; the
// per-environment message naming the directories and databases is built at the
// call site and posted as written, so it keeps its list and remedy lines.
var managedDirMissingConfigBlock = checkBlockReason{
	blockingReason:      checkstate.BlockManagedDirMissingConfig,
	message:             "A schema change under a SchemaBot-managed directory has no schemabot.yaml config.",
	summaryIsSafeMarkup: true,
}

// reviewTimeDeploymentDriftBlock is used when a review-time drift rollup finds a
// configured deployment whose live schema no longer matches the primary plan,
// or a deployment that could not be diffed or confirmed to match. The plan check
// fails closed until an operator reconciles the deployment or replans against
// matching schema. blockingReason is stored so the block survives later writes
// (e.g. an apply-time plan) that did not re-evaluate drift.
var reviewTimeDeploymentDriftBlock = checkBlockReason{
	blockingReason: checkstate.BlockReviewTimeDeploymentDrift,
	message:        "One or more deployments differ from the reviewed plan, or could not be confirmed to match it. Reconcile the deployment drift or replan once the deployments match before this check can pass.",
}

// schemaChangedReplanFailedBlock is used when the live schema of a check's
// target changed after its plan was computed (another apply reached terminal
// success there) and the merge gate fan-out could not re-plan the PR. The
// stored check fails closed: a plan computed against a schema that no longer
// exists must not keep passing. The raw re-plan error stays in the server
// logs; only this fixed message is rendered on the PR.
var schemaChangedReplanFailedBlock = checkBlockReason{
	blockingReason: checkstate.BlockSchemaChangedReplanFailed,
	message:        "This database's live schema changed after the plan, and SchemaBot could not re-plan the PR. Re-run this check or push a commit to re-plan.",
}

// schemaChangedReplanDeferredBlock is used when the live schema of a check's
// target changed after its plan was computed and the merge gate fan-out did
// not re-plan the PR, because the apply had more sibling PRs than it
// re-plans. The stored check fails closed until the PR is re-planned: by a
// re-run, a push, or a later fan-out that ranks it among its most recent
// siblings.
var schemaChangedReplanDeferredBlock = checkBlockReason{
	blockingReason: checkstate.BlockSchemaChangedReplanDeferred,
	message:        "This database's live schema changed after the plan. Re-run this check or push a commit to re-plan it against the new schema.",
}

// namespacePlacementRefusedBlock is used when an environment's plan was refused
// for a reason its namespace placement owns (planRefusedByNamespacePlacement):
// its targets entries and the schema files disagree on where a namespace lives,
// or its plan proposed dropping tables in a namespace the target's entry does
// not select. The environment has no plan, so its check fails closed until a
// plan whose placement agrees clears it. The plan comment names the fix. On the
// environment's stored check row, any plan of the environment clears it; on an
// aggregate, where it lands only when that row could not be stored, only a
// re-run of the check or a new commit does (namespacePlacementUnstoredSummary).
var namespacePlacementRefusedBlock = checkBlockReason{
	blockingReason: checkstate.BlockNamespacePlacementRefused,
	message:        "SchemaBot could not plan this environment because its targets entries and the schema files disagree on where a namespace lives, or its plan proposed dropping tables in a namespace the target's entry does not select. Make the fix the plan comment names, then re-run plan, or re-run this check if the refusal could not be recorded, before this check can pass.",
}

// narrowedApplyBlock is used for an apply narrowed to one rollout member with
// --target: from the moment it is dispatched, and once it completes. It ran on
// one target, so it cannot show that the environment as a whole has the
// change, and the check stays blocked until a plan or apply of every target
// does (MG-12).
var narrowedApplyBlock = checkBlockReason{
	blockingReason: checkstate.BlockNarrowedApply,
	message:        "Rolling out one target at a time. Apply the rest of the environment to finish.",
}

// planFailedUnrecordedBlock is carried by the failing aggregate posted for an
// environment that could not plan, when the failing check row recording that
// could not be stored either. Stored check state then holds nothing of the
// failure, so a fold from it, on this plan or on a later plan, could pass on
// the environments that did plan or on the environment's earlier passing row.
// The block keeps every such fold off the aggregate until auto-plan
// re-verifies the PR and durably invalidates prior successful results. Only
// replacement results can then pass the aggregate.
var planFailedUnrecordedBlock = checkBlockReason{
	blockingReason: checkstate.BlockPlanFailedUnrecorded,
	message:        planFailedUnstoredSummary,
}

// sourcePolicyRefusedBlock is carried by the failing aggregate posted when the
// database's source policy refused a plan. No check row is stored on behalf of
// a refused source, so stored check state holds nothing of the refusal, and a
// fold from it, on a later plan of another environment, could pass on the
// refused environment's earlier passing row. The block keeps every such fold
// off the aggregate until auto-plan re-verifies the PR and durably invalidates
// prior successful results. A re-plan the policy refuses again posts the block
// again; one it authorizes stores replacement results that can pass the
// aggregate. message opens the Check Run summary, ahead of the refusal, so the
// summary names the step that lifts the block once the policy is fixed.
var sourcePolicyRefusedBlock = checkBlockReason{
	blockingReason: checkstate.BlockPlanRefusedBySourcePolicy,
	message:        "Once the source policy authorizes this pull request, re-run this check or push a commit to re-plan every environment.",
}

// noAllowedConfiguredEnvironmentsBlock holds the gate when a changed database
// has no configured environments. A known database registered only in another
// publisher's environments instead has verified no local work.
var noAllowedConfiguredEnvironmentsBlock = checkBlockReason{
	blockingReason: checkstate.BlockNoAllowedConfiguredEnvironments,
	message:        "SchemaBot found schema changes, but no configured environment for this database is allowed for this SchemaBot deployment. Align server environment configuration with allowed_environments, then retry the check.",
}

// allCheckBlockReasons is every blocking reason a check row can carry: the
// durable ones SchemaBot writes to storage, plus the marker a synthesized
// participant row carries in memory. A reader reaches both and has to know
// what each one means for the operator, and the reason column is a plain
// string, so the set is enumerated here rather than left to be rediscovered:
// the completeness test walks it and fails when a reason ships without a
// classification in `pkg/checkstate`.
var allCheckBlockReasons = []checkBlockReason{
	schemaRemovedAfterApplyBlock,
	rollbackCompletedBlock,
	applyCancelledBlock,
	applyCancelledAfterTaskCompletedBlock,
	githubConfigDiscoveryUnavailableBlock,
	configDiscoveryTimedOutBlock,
	configDiscoveryFailedBlock,
	githubQuotaReservedBlock,
	planPublishVerificationFailedBlock,
	prFileCapExceededBlock,
	prSchemaCapBlock,
	managedDirMissingConfigBlock,
	reviewTimeDeploymentDriftBlock,
	namespacePlacementRefusedBlock,
	noAllowedConfiguredEnvironmentsBlock,
	narrowedApplyBlock,
	planFailedUnrecordedBlock,
	sourcePolicyRefusedBlock,
	schemaChangedReplanFailedBlock,
	schemaChangedReplanDeferredBlock,
	{blockingReason: participantUnresolvedBlockingReason},
}
