package webhook

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// reviewDriftState is how a plan-check write treats review-time deployment
// drift. It distinguishes "the rollup ran and was clean" from "drift was not
// evaluated on this write" — both carry no block, but only the former may clear
// a stored drift block. See storage.PlanDriftState, which it mirrors.
type reviewDriftState int

const (
	// driftNotEvaluated: the write did not run the rollup (e.g. an apply-time
	// plan). Zero value so an unset outcome fails safe — it preserves, never
	// clears, an existing drift block.
	driftNotEvaluated reviewDriftState = iota
	// driftClean: the rollup ran and every deployment matched the primary plan.
	driftClean
	// driftBlocked: the rollup ran and a deployment diverged or could not be
	// confirmed, so the plan check fails closed.
	driftBlocked
)

// reviewDriftOutcome carries the review-time per-deployment drift outcome into
// the plan check record. When the state is driftBlocked the plan check fails
// closed regardless of whether the primary plan itself had changes,
// because a deployment's live schema no longer matches what was reviewed (or
// could not be confirmed to match). summary explains why for the check's Change
// column and logs.
type reviewDriftOutcome struct {
	hiddenDropErr error
	// hiddenDropHasSchemaWork excludes one-time cleanup from the rollout's work.
	hiddenDropHasSchemaWork bool
	// verifiedApply is the completed mixed apply whose check this plan may settle.
	verifiedApply *storage.Apply
	admissionErr  error
	state         reviewDriftState
	summary       string
	// work is how many rollout members still need the change, read from the
	// same rollup. The primary plan speaks only for the primary, so a
	// primary already at the desired schema says nothing about members planned
	// against schemas of their own.
	work memberWork
	// block is the durable reason a blocked outcome is stored under, so the
	// apply it refuses names the right fix. Unset is review-time deployment
	// drift, which is what the rollup reports.
	block checkBlockReason
	// preserve lists stored blocking reasons a blocked outcome must not
	// replace: a row already carrying one keeps it, because it is the stronger
	// block. Empty for outcomes the rollup reports, which rewrite any block.
	preserve []string
	// dispatchesApply marks a record written as an apply of the rollout
	// dispatches. The row is kept through the apply's completion, so its Change
	// column names the targets the apply runs on rather than calling them
	// pending, which would go stale once the apply lands.
	dispatchesApply bool
	// planOrder is the plan's position among the target's merge gate
	// requests (executePlanProtoWithTransientRetry). Zero, unordered, for a
	// block written with no plan behind it, which storage never refuses.
	planOrder storage.PlanOrder
}

// changeSummary composes the check's Change column from the primary plan's
// summary and the rollout's member work. In an environment of several targets
// it names the targets with work, so the check row says how far the change has
// rolled out without opening the plan comment.
func (o reviewDriftOutcome) changeSummary(planSummary string) string {
	w := o.work
	if w.members <= 1 || w.pending == 0 {
		return planSummary
	}
	switch {
	case o.dispatchesApply && planSummary == "":
		return w.scope()
	case o.dispatchesApply:
		return sanitizeSummaryCell(planSummary + " · " + w.scope())
	case planSummary == "":
		return w.summary()
	default:
		return sanitizeSummaryCell(planSummary + " · pending on " + w.scope())
	}
}

// blockingReason is the stored reason for a blocked outcome.
func (o reviewDriftOutcome) blockingReason() string {
	if o.block.blockingReason != "" {
		return o.block.blockingReason
	}
	return reviewTimeDeploymentDriftBlock.blockingReason
}

// memberWork counts the rollout members, primary included, whose own plan
// would change something, out of the members a rollup planned.
type memberWork struct {
	pending int
	members int
	// names are the members with work, the way an operator addresses them, in
	// rollout order.
	names []string
	// primary is the name of the target the apply's own plan was planned
	// against, the first in rollout order, whether or not it has work. Empty
	// when no rollup was run.
	primary string
	// copyAtStake names a member other than the primary with work whose data
	// plane could not say whether applying its plan discards an unfinished
	// copy, and why. Zero when every such member reported its copies.
	copyAtStake memberRefusal
	// discarded are the unfinished copies applying the other members' plans
	// discards, in rollout order, each naming its target. The primary plan
	// carries the primary's own.
	discarded []memberDiscardedCopy
	// others counts the members with work other than the primary target,
	// whose work runs from plans of their own rather than the primary plan.
	others int
}

// memberWorkOf counts the work in a rollup. A nil rollup is one that was not
// run, which leaves the primary plan to speak for the work on its own.
func memberWorkOf(rollup *api.PlanRollup) memberWork {
	if rollup == nil {
		return memberWork{}
	}
	withWork := map[string]bool{}
	for _, member := range rollup.MembersWithWork() {
		withWork[member.MemberID()] = true
	}
	// Names are rendered over the whole rollout so a target is qualified exactly
	// where the rest of the comment qualifies it.
	names := rollupMemberNames(*rollup)
	work := memberWork{members: len(rollup.Entries)}
	if len(names) > 0 {
		work.primary = names[0]
	}
	for i, entry := range rollup.Entries {
		if withWork[routing.ExecutionTarget{Deployment: entry.Deployment, Target: entry.Target}.MemberID()] {
			work.names = append(work.names, names[i])
			if i > 0 {
				work.others++
			}
		}
	}
	work.pending = len(work.names)
	if at, reason := rollup.MemberCopiesUnreported(); at >= 0 {
		work.copyAtStake = memberRefusal{target: names[at], reason: reason}
	}
	for _, d := range rollup.MemberDiscardedCopies() {
		entry := rollup.Entries[d.Entry]
		work.discarded = append(work.discarded, memberDiscardedCopy{
			target: names[d.Entry],
			member: routing.ExecutionTarget{Deployment: entry.Deployment, Target: entry.Target}.MemberID(),
			copy:   d.Copy,
		})
	}
	return work
}

// memberDiscardedCopy is an unfinished copy on a rollout member other than
// the primary that applying the member's plan discards.
type memberDiscardedCopy struct {
	// target names the member the way an operator addresses it.
	target string
	// member is the member's ID, which names it the same way however the rest
	// of the rollout changes.
	member string
	copy   *apitypes.ExistingCopyResponse
}

// maxNamedPendingTargets bounds how many targets a check's Change column names
// before counting the rest, so the row stays one readable line.
const maxNamedPendingTargets = 3

// summary says which targets still need the change, for a check whose primary
// plan has nothing of its own to summarize, so the work is on the rollout's
// other targets. Targets already at the schema are left out, as every PR
// surface leaves them out, so the row tells a reviewer which targets the PR is
// still waiting on.
func (w memberWork) summary() string {
	verb := "need"
	if w.pending == 1 {
		verb = "needs"
	}
	return sanitizeSummaryCell(fmt.Sprintf("%d of %d targets %s this change: %s", w.pending, w.members, verb, w.namedPending()))
}

// rolloutCounts returns the stored counts that go with a summary naming the
// targets with work: the rollout's members and how many of them have work.
// Zero when the summary names no targets.
func (w memberWork) rolloutCounts() (targets, withWork int) {
	if w.members <= 1 || w.pending == 0 {
		return 0, 0
	}
	return w.members, w.pending
}

// scope names the targets with work out of the rollout's members: every one
// of them, or how many and which.
func (w memberWork) scope() string {
	if w.pending == w.members {
		return fmt.Sprintf("all %d targets", w.members)
	}
	return sanitizeSummaryCell(fmt.Sprintf("%d of %d targets: %s", w.pending, w.members, w.namedPending()))
}

// namedPending names the targets with work in rollout order, counting those
// past maxNamedPendingTargets.
func (w memberWork) namedPending() string {
	shown := w.names
	if len(shown) > maxNamedPendingTargets {
		shown = shown[:maxNamedPendingTargets]
	}
	named := codeSpanList(shown)
	if rest := len(w.names) - len(shown); rest > 0 {
		named += fmt.Sprintf(" and %d more", rest)
	}
	return named
}

// pendingTargets names the targets that still need the change, for a refusal
// that tells the operator which targets it held back. Targets already at the
// schema are left out, as the plan comment leaves them out.
func (w memberWork) pendingTargets() string {
	names := codeSpanList(w.names)
	if len(w.names) == 1 {
		return "target " + names + " needs this change"
	}
	return "targets " + names + " need this change"
}

// codeSpanList writes each name as its own code span, separated by commas.
func codeSpanList(names []string) string {
	spans := make([]string, len(names))
	for i, name := range names {
		spans[i] = ui.CodeSpan(name)
	}
	return strings.Join(spans, ", ")
}

// unstoredSummary is the failing aggregate's summary when the check record for
// this work could not be stored. The work counts the primary, so a plan for a
// single target with changes of its own lands here too, and names no count.
func (w memberWork) unstoredSummary() string {
	const unstored = "SchemaBot could not record this plan's result. Re-run plan"
	if w.members > 1 {
		return unstored + " (" + w.summary() + ")"
	}
	return unstored
}

// blocks reports whether this outcome must fail the plan check closed.
func (o reviewDriftOutcome) blocks() bool { return o.state == driftBlocked }

// planDriftState maps the outcome to the storage-layer write intent that tells
// UpsertPlanResult whether it may clear, must set, or must preserve a stored
// drift block.
func (o reviewDriftOutcome) planDriftState() storage.PlanDriftState {
	switch o.state {
	case driftClean:
		return storage.PlanDriftClean
	case driftBlocked:
		return storage.PlanDriftBlocked
	default:
		return storage.PlanDriftNotEvaluated
	}
}

// errPlanCheckHeadStale reports that a plan check record was not stored
// because the PR head advanced past the planned head. The newer head's own
// plan is authoritative, so callers racing a synchronize (for example the
// merge gate fan-out) treat this as a benign skip rather than a failure.
var errPlanCheckHeadStale = errors.New("plan head is no longer the PR's current head")

// storePlanCheckRecord stores per-database check state after a plan is generated.
// The state is used internally by the aggregate check to compute its overall status.
// No per-database GitHub Check Run is created — only the aggregate is visible on the PR.
// Returns the commit SHA used for the plan. Failures are non-fatal.
func (h *Handler) storePlanCheckRecord(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schema *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment string, drift reviewDriftOutcome) (string, error) {
	if len(planResp.HiddenTableDrops) > 0 {
		return "", nil
	}
	headSHA, _, _, err := h.upsertPlanCheckRecord(ctx, client, repo, pr, schema, planResp, environment, drift, "")
	return headSHA, err
}

// namespacePlacementCheckSummary is the stored Change column for an environment
// whose plan was refused by namespace placement. The plan comment carries the
// refusal in full.
const namespacePlacementCheckSummary = "namespace placement refused the plan. See the plan comment"

// namespacePlacementUnstoredSummary is the failing aggregate's summary when an
// environment's namespace placement refusal could not be stored. The aggregate
// then carries the placement block itself, and a stored aggregate block is
// released only by the auto-plan guards re-verifying the whole PR, never by a
// plan command: the block does not record which database and environment set
// it, so a plan of one of them cannot prove the refusal no longer stands
// anywhere. A re-run of the check or a new commit re-plans every environment,
// which clears the block once the placement agrees and stores the refusal
// again where it does not.
const namespacePlacementUnstoredSummary = "namespace placement refused the plan and SchemaBot could not record it. See the plan comment, then re-run this check or push a commit to re-plan every environment"

// storeNamespacePlacementCheck stores a failing check for an environment whose
// plan was refused because its targets entries and the schema files disagree on
// namespace placement (api.NamespacePlacementRefused). That environment has no
// plan, so without this row the aggregate folds only the environments that did
// plan and can pass while a namespace is planned and applied nowhere (MG-12).
// The row carries its own review-time block, so an apply it refuses is told to
// fix the placement, and a later plan whose placement agrees clears it the way
// a clean rollup clears drift.
func (h *Handler) storeNamespacePlacementCheck(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schema *ghclient.SchemaRequestResult, environment string) (string, error) {
	blocked := reviewDriftOutcome{state: driftBlocked, summary: namespacePlacementCheckSummary, block: namespacePlacementRefusedBlock}
	headSHA, _, _, err := h.upsertPlanCheckRecord(ctx, client, repo, pr, schema, &apitypes.PlanResponse{}, environment, blocked, "")
	return headSHA, err
}

// planFailedCheckSummary is the stored Change column for a plan that reported
// errors, so the aggregate's row for it points at the plan comment that carries
// the errors.
const planFailedCheckSummary = "plan failed. See the plan comment"

// planFailedUnstoredSummary is the failing aggregate's summary when the failing
// check for an environment that could not plan could not be stored either. The
// aggregate then carries planFailedUnrecordedBlock, which a plan command does
// not release, so the summary names what does: a re-run of the check or a new
// commit, either of which re-plans every environment.
const planFailedUnstoredSummary = "SchemaBot could not plan this environment or record the failure. See the plan comment, then re-run this check or push a commit to re-plan every environment"

// storePlanFailedCheck stores a failing check for an environment whose plan
// could not be produced at all: its schema request, its environment
// validation, or the plan itself failed. Without this row the aggregate folds
// only the environments that did plan, or this environment's earlier passing
// row, and can pass while this one was never planned (MG-1, MG-2). The row
// records a plan error rather than a blocking reason, so the environment's
// next plan replaces it like any plan result. The raw error stays in the
// server logs and the plan comment; the stored row carries only the fixed
// planFailedCheckSummary.
func (h *Handler) storePlanFailedCheck(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schema *ghclient.SchemaRequestResult, environment string) (string, error) {
	failed := &apitypes.PlanResponse{Errors: []string{planFailedCheckText}}
	headSHA, _, _, err := h.upsertPlanCheckRecord(ctx, client, repo, pr, schema, failed, environment, reviewDriftOutcome{}, "")
	return headSHA, err
}

// storeManualPlanCheckRecord stores per-database check state after a manual
// plan and then reconciles same-head apply-owned stored check state when the manual
// plan proves the target already matches the PR schema.
func (h *Handler) storeManualPlanCheckRecord(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schema *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment string, drift reviewDriftOutcome) (string, bool, error) {
	headSHA, check, write, err := h.upsertPlanCheckRecord(ctx, client, repo, pr, schema, planResp, environment, drift, "")
	if err != nil {
		return headSHA, false, err
	}
	if write == planCheckSupersededByNewerPlan {
		// A newer plan's result is stored. This plan is older than it, so it
		// cannot prove the target matches the PR and must not release an
		// apply's check state.
		h.logger.Info("manual plan was older than the stored result; skipping apply-owned no-op recovery",
			"repo", repo,
			"pr", pr,
			"database", schema.Database,
			"database_type", schema.Type,
			"environment", environment)
		return headSHA, false, nil
	}

	// A drift-blocked check is not a clean no-op plan even when the primary's own
	// diff is empty: a non-primary deployment drifted or could not be confirmed,
	// so recovering (clearing) apply-owned check state here would wrongly unblock
	// the PR. Leave the blocking check state in place for an operator to reconcile.
	if drift.blocks() {
		h.logger.Info("plan check is deployment-drift blocked; leaving stored check state in place and skipping apply-owned no-op recovery so the block is not cleared",
			"repo", repo,
			"pr", pr,
			"database", schema.Database,
			"database_type", schema.Type,
			"environment", environment)
		return headSHA, false, nil
	}

	recoveredApplyOwnedCheckState, err := h.service.Storage().Checks().RecoverApplyOwnedCheckWithNoOpPlan(ctx, check, drift.planOrder)
	if err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    "plan_check_recorded",
			Repository:   repo,
			Database:     schema.Database,
			DatabaseType: schema.Type,
			Environment:  environment,
			Status:       "error",
		})
		return headSHA, false, fmt.Errorf("recover apply-owned check state with no-op plan repo %s pr %d environment %s database_type %s database %s head_sha %s: %w",
			repo, pr, environment, schema.Type, schema.Database, headSHA, err)
	}
	if recoveredApplyOwnedCheckState {
		h.logger.Info("no-op plan recovered apply-owned check state",
			"repo", repo,
			"pr", pr,
			"head_sha", headSHA,
			"environment", environment,
			"database_type", schema.Type,
			"database", schema.Database)
	}
	return headSHA, recoveredApplyOwnedCheckState, nil
}

// planCheckConclusion decides a plan check's stored conclusion. Review-time
// drift fails the check closed ahead of the plan's own outcome: a deployment
// whose live schema no longer matches the primary plan (or that could not be
// confirmed to match) must block the PR even when the primary's diff is clean or
// empty. The primary plan that reported errors or a final engine refusal likewise
// fails. Destructive changes remain action-required: the apply path requires
// the separate --allow-unsafe acknowledgement before they can proceed.
func planCheckConclusion(hasChanges, hasPlanErrors, hasFinalRefusal, driftBlocked bool) string {
	switch {
	case driftBlocked:
		return checkConclusionFailure
	case hasPlanErrors:
		return checkConclusionFailure
	case hasFinalRefusal:
		return checkConclusionFailure
	case hasChanges:
		return checkConclusionActionRequired
	default:
		return checkConclusionSuccess
	}
}

// planOnlyRefused reports whether a plan's failing check is down to the
// engine refusing a change and nothing else: no plan error the reader has to
// investigate and no durable block with its own reason. Only such a plan is
// stored as refused, so its aggregate says the plan is blocked.
func planOnlyRefused(refused, hasErrors, driftBlocked bool) bool {
	return refused && !hasErrors && !driftBlocked
}

// planRefusalFailsCheck reports whether a plan's engine-blocked changes are
// final enough to fail the check rather than leave the PR at action-required.
//
// A refusal is final when no apply SchemaBot runs can satisfy it, so leaving
// the PR at action-required would coach an apply that is certain to be
// refused. PostgreSQL blocks a change it has no authoritative classifier
// verdict for and a DROP TABLE it cannot run, such as one of a partitioned
// table or one a kept table's foreign key still needs — lifted only by the
// operator changing the repository or the target and re-planning, never by
// an apply — and Vitess refuses constructs it cannot execute at all. The
// MySQL engine also marks a refused statement blocked, but there the verdict
// previews a direct-execution routing decision that apply time re-resolves
// against live policy and table size, so a plan blocked at review can still
// apply cleanly later. Those stay action-required and the apply path does the
// rejecting.
func planRefusalFailsCheck(databaseType string, planResp *apitypes.PlanResponse) bool {
	switch databaseType {
	case storage.DatabaseTypePostgres, storage.DatabaseTypeVitess:
		return planResp.HasBlockedChanges()
	default:
		return false
	}
}

// planCheckWrite says what became of a plan result's stored check state.
type planCheckWrite int

const (
	// planCheckNotWritten: the write did not happen; the returned error says why.
	planCheckNotWritten planCheckWrite = iota
	// planCheckStored: the plan result is the stored check state.
	planCheckStored
	// planCheckRefusedApplyOwned: an in-flight apply owns the row, and the
	// guard that keeps its state refused the plan result.
	planCheckRefusedApplyOwned
	// planCheckTargetMissing: the PR closed and its check state was deleted
	// while the plan ran, so the result had no row to land on.
	planCheckTargetMissing
	// planCheckSupersededByNewerPlan: the stored result was planned after a
	// newer merge gate request than this plan saw, so it reflects a newer
	// schema and stays.
	planCheckSupersededByNewerPlan
)

// upsertPlanCheckRecord verifies the planned head is still the PR's current
// head (returning errPlanCheckHeadStale when it is not) and upserts the
// per-database stored check state for the plan. The returned planCheckWrite
// says whether the result was stored, refused by an in-flight apply, or had
// no row left to land on. refreshNote, when non-empty,
// is a pre-sanitized attribution line the merge gate fan-out appends to the
// stored change summary so the Change column says why an unchanged PR was
// re-planned; ordinary plan writes pass "".
func (h *Handler) upsertPlanCheckRecord(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schema *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment string, drift reviewDriftOutcome, refreshNote string) (string, *storage.Check, planCheckWrite, error) {
	// A plan narrowed to one rollout member, or to some shards, says nothing
	// about the rest, so recording it would let part of the environment's
	// result stand for all of it (MG-12). Refusing the write leaves the stored check state as the last
	// rollout-wide round recorded it, so a narrowed plan can never move it
	// toward passing.
	if planResp != nil && planNarrowed(planResp) {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    "plan_check_recorded",
			Repository:   repo,
			Database:     schema.Database,
			DatabaseType: schema.Type,
			Environment:  environment,
			Status:       "error",
		})
		h.logger.Warn("stored check state not written: the plan was narrowed and cannot speak for the environment",
			"repo", repo, "pr", pr, "head_sha", schema.HeadSHA,
			"environment", environment, "database_type", schema.Type, "database", schema.Database,
			"plan_id", planResp.PlanID, "narrowed_to", planResp.NarrowedTo, "narrowed_to_shards", planResp.NarrowedToShards)
		return "", nil, planCheckNotWritten, fmt.Errorf("plan %s for repo %s pr %d environment %s database %s was narrowed to target %q shards %v, and a narrowed plan never records stored check state",
			planResp.PlanID, repo, pr, environment, schema.Database, planResp.NarrowedTo, planResp.NarrowedToShards)
	}
	headSHA := schema.HeadSHA
	if headSHA == "" {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    "plan_check_recorded",
			Repository:   repo,
			Database:     schema.Database,
			DatabaseType: schema.Type,
			Environment:  environment,
			Status:       "error",
		})
		return "", nil, planCheckNotWritten, fmt.Errorf("schema request missing head SHA for stored check state repo %s pr %d environment %s database_type %s database %s",
			repo, pr, environment, schema.Type, schema.Database)
	}

	// Every plan writer decides staleness here, so the head must be read
	// uncached: a plan can run long enough for a push to land, and the
	// delivery's cached PR snapshot would still name the head the plan ran on,
	// letting an older head's result replace the newer head's row (MG-4). One
	// PR read per stored plan result, so the cost grows with the databases and
	// environments planned, never with the files the PR changes (AV-15).
	prInfo, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    "plan_check_recorded",
			Repository:   repo,
			Database:     schema.Database,
			DatabaseType: schema.Type,
			Environment:  environment,
			Status:       "error",
		})
		return "", nil, planCheckNotWritten, fmt.Errorf("fetch PR for stored check state: %w", err)
	}
	if prInfo.HeadSHA != headSHA {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    "plan_check_recorded",
			Repository:   repo,
			Database:     schema.Database,
			DatabaseType: schema.Type,
			Environment:  environment,
			Status:       "stale",
		})
		return headSHA, nil, planCheckNotWritten, fmt.Errorf("skip stale plan check record for repo %s pr %d environment %s database_type %s database %s: plan head SHA %s no longer matches current head SHA for PR %s: %w",
			repo, pr, environment, schema.Type, schema.Database, headSHA, prInfo.HeadSHA, errPlanCheckHeadStale)
	}

	if prInfo.IsClosed() {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    "plan_check_recorded",
			Repository:   repo,
			Database:     schema.Database,
			DatabaseType: schema.Type,
			Environment:  environment,
			Status:       "skipped",
		})
		h.logger.Info("stored check state not written because the PR is closed",
			"repo", repo, "pr", pr, "head_sha", headSHA, "environment", environment,
			"database_type", schema.Type, "database", schema.Database, "merged", prInfo.Merged)
		return headSHA, nil, planCheckNotWritten, fmt.Errorf("plan check record for repo %s pr %d environment %s database %s: %w",
			repo, pr, environment, schema.Database, errPRClosed)
	}

	decision, targetErr := h.evaluatePRTarget(ctx, client, repo, prInfo)
	if targetErr != nil {
		return headSHA, nil, planCheckNotWritten, targetErr
	}
	if !decision.Eligible {
		return headSHA, nil, planCheckNotWritten, errPRTargetExcluded
	}

	// A check passes only when no rollout member has work (MG-12), so work on a
	// member counts even when the primary plan is empty.
	hasChanges := planResp.HasChanges() || drift.work.pending > 0
	driftBlocked := drift.blocks()

	refused := planRefusalFailsCheck(schema.Type, planResp)
	conclusion := planCheckConclusion(hasChanges, len(planResp.Errors) > 0, refused, driftBlocked)

	// Review-time drift is a first-class blocking reason, not an overload of the
	// plan facts: HasChanges stays "some rollout member has changes", and the
	// block rides on BlockingReason + Conclusion so a stored drift block is
	// legible and durable across write paths.
	changeSummary := drift.changeSummary(summarizePlanChanges(schema, planResp, environment))
	if refreshNote != "" {
		changeSummary = appendRefreshNote(changeSummary, refreshNote)
	}
	rolloutTargets, rolloutTargetsWithWork := drift.work.rolloutCounts()
	if len(planResp.Errors) > 0 {
		// The errors are what the reader has to act on, and the plan comment
		// carries them. A change summary beside them would read as a plan
		// that only refused a change.
		changeSummary = planFailedCheckSummary
		rolloutTargets, rolloutTargetsWithWork = 0, 0
	}
	blockingReason := ""
	if driftBlocked {
		// The block's summary names no targets, so no counts go with it.
		changeSummary = drift.summary
		rolloutTargets, rolloutTargetsWithWork = 0, 0
		blockingReason = drift.blockingReason()
	}

	check := &storage.Check{
		Repository:     repo,
		PullRequest:    pr,
		HeadSHA:        headSHA,
		Environment:    environment,
		DatabaseType:   schema.Type,
		DatabaseName:   schema.Database,
		HasChanges:     hasChanges,
		Status:         checkStatusCompleted,
		Conclusion:     conclusion,
		BlockingReason: blockingReason,
		ChangeSummary:  changeSummary,

		RolloutTargets:         rolloutTargets,
		RolloutTargetsWithWork: rolloutTargetsWithWork,
		PlanRefused:            planOnlyRefused(refused, len(planResp.Errors) > 0, driftBlocked),
	}
	var stored bool
	switch {
	case drift.verifiedApply != nil:
		check.PlannedThroughRequestID = drift.planOrder.ThroughRequestID
		stored, err = h.service.Storage().Checks().CompleteForApply(ctx, check, drift.verifiedApply)
		// Ownership-preserving completion can keep a newer reconciliation block.
		headSHA = check.HeadSHA
	case driftBlocked && len(drift.preserve) > 0:
		stored, err = h.service.Storage().Checks().UpsertGuardBlock(ctx, check, drift.preserve)
	default:
		stored, err = h.service.Storage().Checks().UpsertPlanResult(ctx, check, drift.planDriftState(), drift.planOrder)
	}
	if errors.Is(err, storage.ErrCheckPlannedThroughNewerRequest) {
		// This plan read the live schema before an apply on the target
		// completed, and a plan that ran after it already stored its result.
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    "plan_check_recorded",
			Repository:   repo,
			Database:     schema.Database,
			DatabaseType: schema.Type,
			Environment:  environment,
			Status:       "superseded",
		})
		h.logger.Info("plan check result not stored: a plan that started after a newer apply on the target already stored its result, and that result stays",
			"repo", repo,
			"pr", pr,
			"head_sha", headSHA,
			"environment", environment,
			"database_type", schema.Type,
			"database", schema.Database,
			"planned_through_request_id", drift.planOrder.ThroughRequestID,
			"error", err)
		return headSHA, check, planCheckSupersededByNewerPlan, nil
	}
	if errors.Is(err, storage.ErrCheckNotFound) {
		// The PR closed and its check state was cleaned up while this plan ran.
		// There is no gate left for the result to land on, so the plan itself is
		// not failed by it.
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    "plan_check_recorded",
			Repository:   repo,
			Database:     schema.Database,
			DatabaseType: schema.Type,
			Environment:  environment,
			Status:       "target_missing",
		})
		h.logger.Info("plan check result discarded: the PR's check state was deleted while the plan ran, so there is no check for it to update",
			"repo", repo,
			"pr", pr,
			"head_sha", headSHA,
			"environment", environment,
			"database_type", schema.Type,
			"database", schema.Database)
		return headSHA, check, planCheckTargetMissing, nil
	}
	if err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    "plan_check_recorded",
			Repository:   repo,
			Database:     schema.Database,
			DatabaseType: schema.Type,
			Environment:  environment,
			Status:       "error",
		})
		return headSHA, nil, planCheckNotWritten, fmt.Errorf("store check state: %w", err)
	}
	if !stored {
		// The guard preserving in-progress apply-owned state refused this write.
		// That is correct while the apply runs, but it leaves the stored row on
		// the apply's commit, which the aggregate holds as blocking whenever the
		// PR head has moved past it (see normalizeStaleContributions). Releasing
		// it takes a write from a path the guard admits — the manual same-head
		// no-op recovery below, or a plan that runs once the apply is terminal.
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    "plan_check_recorded",
			Repository:   repo,
			Database:     schema.Database,
			DatabaseType: schema.Type,
			Environment:  environment,
			Status:       "refused",
		})
		h.logger.Warn("plan check result not stored: an in-flight apply owns this check, so the stored row still names the apply's commit and the aggregate holds it as blocking",
			"repo", repo,
			"pr", pr,
			"head_sha", headSHA,
			"environment", environment,
			"database_type", schema.Type,
			"database", schema.Database)
		return headSHA, check, planCheckRefusedApplyOwned, nil
	}

	metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
		Operation:    "plan_check_recorded",
		Repository:   repo,
		Database:     schema.Database,
		DatabaseType: schema.Type,
		Environment:  environment,
		Status:       "success",
	})
	return headSHA, check, planCheckStored, nil
}

// summarizePlanChanges renders the per-database change summary stored on the
// check and shown in the aggregate check's Change column. It derives the counts
// from the same PlanCommentData the plan comment renders from, so the summary
// (e.g. "5 created, 3 altered · 2 vschema updates") always agrees with the plan
// comment's summary line. Returns "" when the plan has no changes.
func summarizePlanChanges(schema *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment string) string {
	commentData := buildPlanCommentData(schema, planResp, environment, "", "", "", "")
	return templates.SummarizeChanges(commentData)
}

type applyCheckKey struct {
	environment  string
	databaseType string
	databaseName string
}

func latestApplyByCheckKey(applies []*storage.Apply) map[applyCheckKey]*storage.Apply {
	latest := make(map[applyCheckKey]*storage.Apply, len(applies))
	for _, apply := range applies {
		if opts := apply.GetOptions(); opts.HiddenTableCleanup && !opts.HiddenTableCleanupOwnsCheck {
			continue
		}
		key := applyCheckKey{
			environment:  apply.Environment,
			databaseType: apply.DatabaseType,
			databaseName: apply.Database,
		}
		if existing, ok := latest[key]; !ok || isApplyNewer(apply, existing) {
			latest[key] = apply
		}
	}
	return latest
}

func isApplyNewer(candidate, existing *storage.Apply) bool {
	// Apply IDs reflect storage insertion order; reconciliation wants the
	// newest stored apply row, not wall-clock ordering.
	return candidate.ID > existing.ID
}

// checkNeedsTerminalReconcile reports whether stored check state is stale
// relative to the newest apply for its target and must be repaired from that
// apply's terminal outcome. Three stale shapes exist:
//
//   - an in_progress row whose newest apply is already terminal: the driver
//     died between finishing the apply and updating stored check state;
//   - an apply-owned successful row whose newest apply is a completed
//     rollback: the rollback never claimed the row (its claim failed or the
//     driver crashed before the claim landed), so the row's success predates
//     the revert and would let the PR merge with the change missing.
//   - an apply-owned row whose newest apply is a cancelled forward apply: the
//     terminal outcome requires the row to be re-driven so ownership is
//     released when the apply history proves that is safe.
//
// Successful rows without apply ownership are left alone: releasing ownership
// is how a deliberate stale-cleanup unblock records its decision, and
// re-blocking such a row here would fight the operator.
func checkNeedsTerminalReconcile(check *storage.Check, apply *storage.Apply) bool {
	if !state.IsTerminalApplyState(apply.State) {
		return false
	}
	if check.Status == checkStatusInProgress {
		return true
	}
	if check.ApplyID == 0 {
		return false
	}
	if check.Conclusion == checkConclusionSuccess && isCompletedRollback(apply) {
		return true
	}
	if !state.IsState(apply.State, state.Apply.Cancelled) || apply.IsRollback() {
		return false
	}
	retainedCancellationIsSettled := check.Status == checkStatusCompleted &&
		check.Conclusion == checkConclusionFailure &&
		check.BlockingReason == applyCancelledAfterTaskCompletedBlock.blockingReason
	return !retainedCancellationIsSettled
}

// reconcileStaleChecks repairs stored check state from authoritative apply
// state. The visible GitHub Check Run is the PR merge gate, but the apply row is
// the source of truth for whether a schema change is still running. If a driver
// dies after the apply reaches a terminal state but before it updates stored
// check state, the PR can be left with an in_progress aggregate forever.
// Reconciliation runs before plan and apply commands so normal user activity can
// close that gap without operators manually editing stored check state.
func (h *Handler) reconcileStaleChecks(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int) error {
	checks, err := h.service.Storage().Checks().GetByPR(ctx, repo, pr)
	if err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  "stale_check_reconciliation",
			Repository: repo,
			Status:     "error",
		})
		return fmt.Errorf("fetch checks for stale reconciliation repo %s pr %d: %w", repo, pr, err)
	}

	applies, err := h.service.Storage().Applies().GetByPR(ctx, repo, pr)
	if err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  "stale_check_reconciliation",
			Repository: repo,
			Status:     "error",
		})
		return fmt.Errorf("look up applies for stale checks repo %s pr %d: %w", repo, pr, err)
	}
	latestApplies := latestApplyByCheckKey(applies)

	reconciled := false
	for _, check := range checks {
		if isAggregateCheck(check) {
			continue
		}

		key := applyCheckKey{
			environment:  check.Environment,
			databaseType: check.DatabaseType,
			databaseName: check.DatabaseName,
		}
		apply := latestApplies[key]
		if apply == nil {
			// A row with no apply for its target is normal for plan-only checks;
			// only an in_progress row with no apply is worth a trace.
			if check.Status == checkStatusInProgress {
				h.logger.Debug("skipping in_progress check without matching apply",
					"repo", repo, "pr", pr,
					"database", check.DatabaseName, "database_type", check.DatabaseType,
					"environment", check.Environment, "check_apply_id", h.checkOwnerApplyID(ctx, check, applies),
					"check_head_sha", check.HeadSHA)
			}
			continue
		}
		if !checkNeedsTerminalReconcile(check, apply) {
			// The common case: the stored row already reflects the newest apply's
			// outcome (or that apply is still running and will write its own
			// terminal update). An in_progress row that stays behind is the one
			// worth a trace.
			if check.Status == checkStatusInProgress {
				h.logger.Debug("skipping in_progress check because latest apply is not terminal",
					append(apply.LogAttrs(),
						"check_apply_id", h.checkOwnerApplyID(ctx, check, applies),
						"check_head_sha", check.HeadSHA)...)
			}
			continue
		}

		h.logger.Info("reconciling stale check from the latest apply's terminal outcome",
			append(apply.LogAttrs(),
				"check_apply_id", h.checkOwnerApplyID(ctx, check, applies),
				"check_status", check.Status, "check_conclusion", check.Conclusion,
				"check_head_sha", check.HeadSHA)...)

		updated, err := h.updateCheckRecordForApplyResult(ctx, repo, pr, apply)
		if err != nil {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:    "stale_check_reconciliation",
				Repository:   repo,
				Database:     check.DatabaseName,
				DatabaseType: check.DatabaseType,
				Environment:  check.Environment,
				Status:       "error",
			})
			return err
		}
		if updated {
			metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
				Operation:    "stale_check_reconciliation",
				Repository:   repo,
				Database:     check.DatabaseName,
				DatabaseType: check.DatabaseType,
				Environment:  check.Environment,
				Status:       "success",
			})
			reconciled = true
		}
	}

	if !reconciled {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  "stale_check_reconciliation",
			Repository: repo,
			Status:     "noop",
		})
		return nil
	}

	prInfo, err := client.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  "stale_check_reconciliation",
			Repository: repo,
			Status:     "error",
		})
		return fmt.Errorf("fetch latest PR commit SHA for stale reconciliation aggregate repo %s pr %d: %w", repo, pr, err)
	}
	if prInfo.HeadSHA != "" {
		h.updateAggregateCheck(ctx, client, repo, pr, prInfo.HeadSHA)
	}
	return nil
}

// isCompletedRollback reports whether the apply is a rollback that reached
// Completed. A completed rollback reverted the PR's schema change from the
// target environment, so its stored check must land action_required rather
// than success — the PR must not merge with the change missing.
func isCompletedRollback(a *storage.Apply) bool {
	return a.IsRollback() && state.IsState(a.State, state.Apply.Completed)
}

// completedNarrowedApply reports whether a forward apply narrowed to one
// rollout member, or to some shards, completed. It changed part of the
// environment, so its success cannot pass the environment's check (MG-12). A check already blocked because the PR
// removed the schema change keeps that reason, which names the reconciliation
// the operator owes.
func completedNarrowedApply(a *storage.Apply, check *storage.Check) bool {
	if !state.IsState(a.State, state.Apply.Completed) || a.IsRollback() {
		return false
	}
	if !storage.ParseApplyOptions(a.Options).Narrowed() {
		return false
	}
	return !checkBlockedByRemovedSchemaAfterApply(check)
}

// completedForwardTaskBeforeCancellation returns durable evidence that the
// cancelled apply or an earlier forward apply changed the same target. Apply
// rows cannot provide this proof because an apply may be cancelled or failed
// after one of its independently driven tasks completed.
func completedForwardTaskBeforeCancellation(applies []*storage.Apply, tasks []*storage.Task, cancelled *storage.Apply) *storage.Task {
	forwardApplyIDs := make(map[int64]bool)
	for _, apply := range applies {
		if apply.ID > cancelled.ID || apply.IsRollback() {
			continue
		}
		if apply.Environment == cancelled.Environment &&
			apply.DatabaseType == cancelled.DatabaseType &&
			apply.Database == cancelled.Database {
			forwardApplyIDs[apply.ID] = true
		}
	}

	for _, task := range tasks {
		if forwardApplyIDs[task.ApplyID] && state.IsState(task.State, state.Task.Completed) {
			return task
		}
	}
	return nil
}

// updateCheckRecordForApplyResult updates stored check state after an apply
// reaches a terminal state. A completed rollback lands action_required. A
// cancelled forward apply also lands action_required and releases ownership
// when apply history proves no schema change reached the target. Other terminal
// states map to success or failure. This routing lives here — not in callers —
// because every terminal path (observer, operator-driven drive, recovery, stale
// reconciliation) must honor the durable apply outcome. The aggregate check is
// updated separately to reflect the new status on the PR.
func (h *Handler) updateCheckRecordForApplyResult(ctx context.Context, repo string, pr int, apply *storage.Apply) (bool, error) {
	return h.storeApplyResult(ctx, repo, pr, apply, applyResultForTerminalApply)
}

// updateHeldCheckRecordForApplyResult stores a completed apply's result only
// while the apply still holds its row in progress. It is for a writer that
// publishes the outcome after the apply's own terminal refresh may already
// have run: once that refresh or a later plan settled the row, the write
// changes nothing, so a delayed retry never brings back a block an operator
// already reconciled.
func (h *Handler) updateHeldCheckRecordForApplyResult(ctx context.Context, repo string, pr int, apply *storage.Apply) (bool, error) {
	return h.storeApplyResult(ctx, repo, pr, apply, applyResultWhileHeld)
}

// applyResultWrite selects which rows a stored apply result may replace.
type applyResultWrite uint8

const (
	// applyResultForTerminalApply is the apply's own terminal write and stale
	// reconciliation. A completed rollback, a cancelled apply, or a narrowed
	// apply may replace a row it does not own, so a claim that never landed
	// still blocks stale success.
	applyResultForTerminalApply applyResultWrite = iota
	// applyResultWhileHeld replaces only a row the apply still holds in
	// progress.
	applyResultWhileHeld
)

// checkHeldByApply reports whether the apply still holds its stored check
// state in progress, the only row a held write may change.
func checkHeldByApply(check *storage.Check, apply *storage.Apply) bool {
	return check.Status == checkStatusInProgress && check.ApplyID == apply.ID
}

// A mixed apply can report failure from the ordinary lifecycle. The durable
// declarative refresh owns its successful completion.
func applyLifecycleWritesCheck(apply *storage.Apply) bool {
	opts := apply.GetOptions()
	if !opts.HiddenTableCleanup {
		return true
	}
	return opts.HiddenTableCleanupOwnsCheck && !state.IsState(apply.State, state.Apply.Completed)
}

func (h *Handler) storeApplyResult(ctx context.Context, repo string, pr int, apply *storage.Apply, write applyResultWrite) (bool, error) {
	if !applyLifecycleWritesCheck(apply) {
		return false, nil
	}
	markActionRequired := h.service.Storage().Checks().MarkActionRequiredForApply
	if write == applyResultWhileHeld {
		markActionRequired = h.service.Storage().Checks().MarkActionRequiredForHeldApply
	}
	// Metrics keep cancellation and rollback finalization distinct from ordinary
	// apply completion so operators can alert on each outcome separately.
	operation := "apply_finished"
	switch {
	case isCompletedRollback(apply):
		operation = "rollback_finished"
	case state.IsState(apply.State, state.Apply.Cancelled) && !apply.IsRollback():
		operation = "apply_cancelled_finished"
	}
	recordOutcome := func(status string) {
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:    operation,
			Repository:   repo,
			Database:     apply.Database,
			DatabaseType: apply.DatabaseType,
			Environment:  apply.Environment,
			Status:       status,
		})
	}

	check, err := h.service.Storage().Checks().Get(ctx, repo, pr, apply.Environment, apply.DatabaseType, apply.Database)
	if err != nil {
		recordOutcome("error")
		return false, fmt.Errorf("look up check for apply result repo %s pr %d environment %s database_type %s database %s: %w",
			repo, pr, apply.Environment, apply.DatabaseType, apply.Database, err)
	}
	if check == nil {
		recordOutcome("error")
		return false, fmt.Errorf("no stored check state found to update after apply repo %s pr %d environment %s database_type %s database %s",
			repo, pr, apply.Environment, apply.DatabaseType, apply.Database)
	}
	if write == applyResultWhileHeld && !checkHeldByApply(check, apply) {
		// The usual case: the apply's terminal refresh already stored its
		// result, or a newer apply took the row. The terminal refresh owns the
		// outcome and ownership-miss signals for this apply, so this write
		// records neither.
		h.logger.Debug("apply's outcome not stored again: the stored check state is no longer held in progress by the apply",
			append(apply.LogAttrs(), "check_status", check.Status, "check_head_sha", check.HeadSHA)...)
		return false, nil
	}

	// A stopped apply is a resumable pause, not a terminal outcome. Driving the
	// stored check to a terminal conclusion here both misrepresents the pause and
	// locks out the eventual completion: CompleteForApply only advances a check
	// that is still in_progress, so once a stop marks it completed the resumed
	// apply's success can never update it. Leave the check in_progress so the PR
	// stays blocked while paused and a later resume can complete it.
	if state.IsState(apply.State, state.Apply.Stopped) {
		recordOutcome("noop")
		h.logger.Info("apply stopped; leaving check in_progress so a resume can complete it",
			append(apply.LogAttrs(), "check_status", check.Status)...)
		return false, nil
	}

	cancelledForwardApply := state.IsState(apply.State, state.Apply.Cancelled) && !apply.IsRollback()
	retainCancelledOwnership := false
	if cancelledForwardApply {
		applies, getErr := h.service.Storage().Applies().GetByPR(ctx, repo, pr)
		if getErr != nil {
			recordOutcome("error")
			return false, fmt.Errorf("look up apply history before releasing cancelled apply check ownership repo %s pr %d environment %s database_type %s database %s: %w",
				repo, pr, apply.Environment, apply.DatabaseType, apply.Database, getErr)
		}
		tasks, getErr := h.service.Storage().Tasks().GetByPR(ctx, repo, pr)
		if getErr != nil {
			recordOutcome("error")
			return false, fmt.Errorf("look up task history before releasing cancelled apply check ownership repo %s pr %d environment %s database_type %s database %s: %w",
				repo, pr, apply.Environment, apply.DatabaseType, apply.Database, getErr)
		}
		if completedTask := completedForwardTaskBeforeCancellation(applies, tasks, apply); completedTask != nil {
			retainCancelledOwnership = true
			h.logger.Info("cancelled apply has a completed forward task; check ownership will remain and reconciliation will stay blocked",
				append(apply.LogAttrs(), "completed_task_id", completedTask.TaskIdentifier,
					"completed_task_table", completedTask.TableName, "check_status", check.Status,
					"check_conclusion", check.Conclusion)...)
		}
	}

	var updated bool
	switch {
	case isCompletedRollback(apply):
		check.Status = checkStatusCompleted
		check.Conclusion = checkConclusionActionRequired
		check.HasChanges = true
		check.BlockingReason = rollbackCompletedBlock.blockingReason
		check.ErrorMessage = rollbackCompletedBlock.message
		// MarkActionRequiredForApply releases check ownership (unlike
		// CompleteForApply, which retains it) so a re-apply of the reverted
		// change can claim the row.
		updated, err = markActionRequired(ctx, check, apply)
		if err != nil {
			recordOutcome("error")
			return false, fmt.Errorf("mark stored check state action_required after rollback repo %s pr %d environment %s database_type %s database %s: %w",
				repo, pr, apply.Environment, apply.DatabaseType, apply.Database, err)
		}
	case cancelledForwardApply && retainCancelledOwnership:
		setCancelledApplyRetainedFailure(check)
		updated, err = h.service.Storage().Checks().MarkCancelledApplyFailed(ctx, check, apply)
		if err != nil {
			recordOutcome("error")
			return false, fmt.Errorf("retain failed stored check state after partially completed cancelled apply repo %s pr %d environment %s database_type %s database %s: %w",
				repo, pr, apply.Environment, apply.DatabaseType, apply.Database, err)
		}
	case cancelledForwardApply:
		check.Status = checkStatusCompleted
		check.Conclusion = checkConclusionActionRequired
		check.HasChanges = true
		check.BlockingReason = applyCancelledBlock.blockingReason
		check.ErrorMessage = applyCancelledBlock.message
		updated, err = markActionRequired(ctx, check, apply)
		if err != nil {
			recordOutcome("error")
			return false, fmt.Errorf("mark stored check state action_required after cancelled apply repo %s pr %d environment %s database_type %s database %s: %w",
				repo, pr, apply.Environment, apply.DatabaseType, apply.Database, err)
		}
		if !updated {
			setCancelledApplyRetainedFailure(check)
			updated, err = h.service.Storage().Checks().MarkCancelledApplyFailed(ctx, check, apply)
			if err != nil {
				recordOutcome("error")
				return false, fmt.Errorf("retain failed stored check state after completed task raced cancelled apply ownership release repo %s pr %d environment %s database_type %s database %s: %w",
					repo, pr, apply.Environment, apply.DatabaseType, apply.Database, err)
			}
			if updated {
				h.logger.Info("completed forward task appeared before cancelled apply ownership release; check ownership remains and reconciliation stays blocked",
					append(apply.LogAttrs(), "check_status", check.Status, "check_conclusion", check.Conclusion)...)
			}
		}
	case completedNarrowedApply(apply, check):
		check.Status = checkStatusCompleted
		check.Conclusion = checkConclusionActionRequired
		check.HasChanges = true
		// A block the narrowed apply kept when it started stays with its own
		// reason and summary; only a rollup of the whole environment lifts it.
		if !narrowedApplyKeepsBlock(check.BlockingReason) {
			check.BlockingReason = narrowedApplyBlock.blockingReason
			check.ErrorMessage = narrowedApplyBlock.message
			check.ChangeSummary = narrowedApplyCompletedSummary(h.narrowedApplyScope(apply))
			// The narrowed apply says nothing about the other targets, so the
			// row carries no counts of them.
			check.RolloutTargets, check.RolloutTargetsWithWork = 0, 0
			check.PlanRefused = false
		}
		// MarkActionRequiredForApply releases check ownership, so the plan of
		// the whole environment that lifts this block can write its result.
		updated, err = markActionRequired(ctx, check, apply)
		if err != nil {
			recordOutcome("error")
			return false, fmt.Errorf("mark stored check state action_required after apply narrowed to one target repo %s pr %d environment %s database_type %s database %s: %w",
				repo, pr, apply.Environment, apply.DatabaseType, apply.Database, err)
		}
	default:
		var conclusion string
		switch {
		case state.IsState(apply.State, state.Apply.Completed) && checkBlockedByRemovedSchemaAfterApply(check):
			conclusion = checkConclusionActionRequired
		case state.IsState(apply.State, state.Apply.Completed):
			conclusion = checkConclusionSuccess
		case state.IsState(apply.State, state.Apply.Failed):
			conclusion = checkConclusionFailure
		default:
			conclusion = checkConclusionFailure
		}

		check.Status = checkStatusCompleted
		check.Conclusion = conclusion
		check.HasChanges = conclusion != checkConclusionSuccess
		if conclusion == checkConclusionSuccess {
			check.BlockingReason = ""
			check.ErrorMessage = ""
		}
		updated, err = h.service.Storage().Checks().CompleteForApply(ctx, check, apply)
		if err != nil {
			recordOutcome("error")
			return false, fmt.Errorf("update stored check state after apply repo %s pr %d environment %s database_type %s database %s: %w",
				repo, pr, apply.Environment, apply.DatabaseType, apply.Database, err)
		}
	}

	if !updated && write == applyResultWhileHeld {
		// The row was held when read and changed before the write landed:
		// the terminal refresh finishing first or a newer apply taking the row.
		h.logger.Debug("apply's outcome not stored again: the stored check state settled before the held write landed",
			append(apply.LogAttrs(), "check_status", check.Status, "check_head_sha", check.HeadSHA)...)
		return false, nil
	}
	if !updated {
		metrics.RecordCheckOwnershipMiss(ctx, operation, repo, apply.Database, apply.DatabaseType, apply.Deployment, apply.Environment)
		recordOutcome("skipped")
		// The action-required writes yield only to a newer apply, while ordinary
		// completion requires the row to still be owned by this apply.
		msg := "skipping check state update because stored state no longer belongs to apply"
		switch {
		case isCompletedRollback(apply):
			msg = "skipping rollback action_required update because a newer apply supersedes the rollback"
		case cancelledForwardApply:
			msg = "skipping cancelled apply action_required update because a newer apply supersedes the cancellation"
		case completedNarrowedApply(apply, check):
			msg = "skipping narrowed apply action_required update because a newer apply supersedes it"
		}
		h.logger.Warn(msg,
			append(apply.LogAttrs(),
				"check_apply_id", h.checkOwnerApplyID(ctx, check, nil),
				"check_status", check.Status, "check_head_sha", check.HeadSHA)...)
		return false, nil
	}

	h.logger.Info("stored check state updated after apply",
		append(apply.LogAttrs(),
			"conclusion", check.Conclusion,
			"blocking_reason", check.BlockingReason)...)
	recordOutcome("success")
	return true, nil
}

func setCancelledApplyRetainedFailure(check *storage.Check) {
	check.Status = checkStatusCompleted
	check.Conclusion = checkConclusionFailure
	check.HasChanges = true
	check.BlockingReason = applyCancelledAfterTaskCompletedBlock.blockingReason
	check.ErrorMessage = applyCancelledAfterTaskCompletedBlock.message
}

// checkOwnerApplyID names the apply that owns a stored check row by its string
// identifier, the handle operators search logs and the CLI with, so a skip line
// can be compared against the apply_id beside it. The row only stores the
// owner's internal row id. The caller passes any applies it already holds, and
// a lookup resolves the owner only when none of them match.
func (h *Handler) checkOwnerApplyID(ctx context.Context, check *storage.Check, loaded []*storage.Apply) string {
	if check.ApplyID == 0 {
		return ""
	}
	for _, a := range loaded {
		if a != nil && a.ID == check.ApplyID {
			return a.ApplyIdentifier
		}
	}
	owner, err := h.service.Storage().Applies().Get(ctx, check.ApplyID)
	if err != nil {
		h.logger.Debug("could not look up the apply that owns the stored check state; the log line will name the owner as unknown",
			"repo", check.Repository, "pr", check.PullRequest,
			"database", check.DatabaseName, "database_type", check.DatabaseType,
			"environment", check.Environment, "error", err)
		return checkOwnerUnknown
	}
	if owner == nil {
		h.logger.Debug("the apply that owns the stored check state no longer exists; the log line will name the owner as unknown",
			"repo", check.Repository, "pr", check.PullRequest,
			"database", check.DatabaseName, "database_type", check.DatabaseType,
			"environment", check.Environment)
		return checkOwnerUnknown
	}
	return owner.ApplyIdentifier
}

// checkOwnerUnknown stands in for an owning apply that could not be resolved.
const checkOwnerUnknown = "unknown"
