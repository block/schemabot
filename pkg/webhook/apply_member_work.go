package webhook

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// rolloutStillPending reports whether the rollout round found something between
// the rollout and done: a member whose plan could not be confirmed, or a member,
// the primary included, that needs the change.
func rolloutStillPending(outcome reviewDriftOutcome) bool {
	return outcome.blocks() || outcome.work.pending > 0
}

// rolloutDecision says what the rollout lets a PR apply of planResp run, given
// preview, the rollout as the comment the operator confirms renders it.
func rolloutDecision(outcome reviewDriftOutcome, preview *templates.DeploymentDriftData, planResp *apitypes.PlanResponse) api.RolloutDecision {
	return api.DecideRollout(api.RolloutFacts{
		Blocked:              outcome.blocks(),
		OtherTargetsHaveWork: outcome.work.others > 0,
		TargetsPending:       outcome.work.pending > 0,
		ShowsEveryTargetPlan: templates.RendersTargetPlans(preview),
		PrimaryConverged:     !planResp.HasChanges(),
	})
}

// rolloutDisclosedCopies names the unfinished copies the apply discards on every
// target it runs, each with the target it is on, as the comment rendering this
// plan discloses them: the primary plan's own, and the other targets' when the
// apply runs their plans too. Each is work already done on a target, so the
// consent to discard is asked for and recorded over all of them (RV-3), never
// over the primary target's alone. It is what a pending confirmation records as
// consent, and what the re-plan before an apply is checked against copy by copy.
func rolloutDisclosedCopies(planResp *apitypes.PlanResponse, rollout reviewDriftOutcome, runsMemberWork bool) []storage.DisclosedCopy {
	var copies []storage.DisclosedCopy
	for _, c := range planResp.DiscardedCopies() {
		copies = append(copies, disclosedCopyOf("", c))
	}
	if runsMemberWork {
		for _, d := range rollout.work.discarded {
			copies = append(copies, disclosedCopyOf(d.member, d.copy))
		}
	}
	return copies
}

// disclosedCopyOf names a copy on the member with ID member, the empty member
// being the target the apply's own plan was planned against. Its tables are sorted so two readings
// of the same copy name it the same way.
func disclosedCopyOf(member string, c *apitypes.ExistingCopyResponse) storage.DisclosedCopy {
	tables := slices.Clone(c.Tables)
	slices.Sort(tables)
	return storage.DisclosedCopy{Target: member, Namespace: c.Namespace, Tables: tables, Statement: c.Statement}
}

// undisclosedDiscards counts the copies applying would discard that the
// confirmation did not disclose. A copy that came to be discarded after the
// operator was asked, on any target, is one they never agreed to lose, however
// many others they were shown.
func undisclosedDiscards(discarding, disclosed []storage.DisclosedCopy) int {
	n := 0
	for _, c := range discarding {
		if !slices.ContainsFunc(disclosed, c.Equal) {
			n++
		}
	}
	return n
}

// refusePendingRollout answers an apply that cannot run what the rollout has
// pending: drift blocks, the rest of the rollout is not known to be at the
// desired schema, or the other targets' work is not what the operator was shown.
// primaryTargetConverged says whether the primary target itself was already at
// the desired schema, which decides what the operator is told, and the message
// names that target the way the comment does.
//
// The apply does not run, and the check records what is pending so the PR
// cannot merge as if every target were up to date (MG-12). The answer is
// recorded rather than decided again on a re-drive: what the other targets have
// pending can change before the driver runs the command again, and running it
// then could start an apply the failed post was about to refuse. retry and err
// are the disposition of the answer for the command core to hand its caller
// (see applyAnswerer).
func (h *Handler) refusePendingRollout(ctx context.Context, client *ghclient.InstallationClient, answers applyAnswerer, schemaResult *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, outcome reviewDriftOutcome, primaryTargetConverged bool) (retry bool, err error) {
	refusal := rolloutRefusal{repo: answers.repo, pr: answers.pr, schemaResult: schemaResult, planResp: planResp, environment: answers.environment,
		actionName: answers.command, outcome: outcome, primaryTargetConverged: primaryTargetConverged}
	h.recordRolloutRefusal(ctx, client, refusal)
	message := h.pendingRolloutRefusalMessage(refusal)
	h.logRolloutRefusal(refusal, message)
	return answers.recorded(ctx, h.commandErrorBody(answers.command, answers.environment, answers.requestedBy, message))
}

// rolloutRefusal is what an apply refused for the rollout's pending work is
// recorded and logged against.
type rolloutRefusal struct {
	repo                   string
	pr                     int
	schemaResult           *ghclient.SchemaRequestResult
	planResp               *apitypes.PlanResponse
	environment            string
	actionName             string
	outcome                reviewDriftOutcome
	primaryTargetConverged bool
}

// pendingRolloutRefusalMessage is what a refusal for the rollout's pending work
// tells the operator.
func (h *Handler) pendingRolloutRefusalMessage(refusal rolloutRefusal) string {
	return pendingRolloutMessage(refusal.outcome, refusal.primaryTargetConverged,
		h.primaryTargetName(refusal.outcome.work, refusal.planResp, refusal.schemaResult.Database, refusal.environment))
}

// primaryTargetName names the target the apply's own plan was planned against
// the way the plan comment does: as the rollout's first member. When the
// rollout round named no members, because it did not run or failed, the name
// is read against the environment's configured targets instead, so a
// deployment that addresses several targets still qualifies it. Targets that
// cannot be resolved leave the name qualified, which never reads as another
// target. A plan with no target is named by its deployment alone, the only
// name it has.
func (h *Handler) primaryTargetName(work memberWork, planResp *apitypes.PlanResponse, database, environment string) string {
	if work.primary != "" {
		return work.primary
	}
	primary := plannedPrimaryMember(planResp)
	if primary.Target == "" {
		return primary.Deployment
	}
	targets, err := h.service.Config().ResolveDatabaseTargets(database, environment)
	if err != nil {
		h.logger.Warn("could not resolve the environment's targets to name the primary target; naming it with its target",
			"database", database, "environment", environment, "deployment", primary.Deployment, "target", primary.Target, "error", err)
		return qualifiedTargetName(primary)
	}
	return routing.DisplayNames(append([]routing.ExecutionTarget{primary}, targets...))[0]
}

// qualifiedTargetName names a member by its deployment and target, or by its
// deployment alone when it carries no target.
func qualifiedTargetName(member routing.ExecutionTarget) string {
	if member.Target == "" {
		return member.Deployment
	}
	return member.MemberID()
}

// refuseRollout refuses an apply that cannot run what the rollout has pending,
// recording what is pending on the check before answering with message. It
// returns the disposition of the answer for the command core to hand its
// caller (see applyAnswerer).
func (h *Handler) refuseRollout(ctx context.Context, client *ghclient.InstallationClient, answers applyAnswerer, refusal rolloutRefusal, message string) (retry bool, answerErr error) {
	h.recordRolloutRefusal(ctx, client, refusal)
	h.logRolloutRefusal(refusal, message)
	return answers.commandError(message)
}

// recordRolloutRefusal records what the rollout has pending on the check, so
// the PR cannot merge as if every target were up to date (MG-12). A record that
// cannot be stored is logged: the refusal is still answered.
func (h *Handler) recordRolloutRefusal(ctx context.Context, client *ghclient.InstallationClient, refusal rolloutRefusal) {
	if err := h.recordPendingRollout(ctx, client, refusal.repo, refusal.pr, refusal.schemaResult, refusal.planResp, refusal.environment, refusal.outcome); err != nil {
		h.logger.Error("failed to record the pending rollout on the check; published a failing aggregate from the rollout round instead",
			"repo", refusal.repo, "pr", refusal.pr, "head_sha", refusal.schemaResult.HeadSHA, "database", refusal.schemaResult.Database,
			"database_type", refusal.schemaResult.Type, "environment", refusal.environment, "action", refusal.actionName,
			"primary_target_converged", refusal.primaryTargetConverged, "error", err)
	}
}

// postRolloutRefusal tells the operator why an apply that cannot run what the
// rollout has pending did not run. The caller has already recorded the pending
// rollout on the check.
func (h *Handler) postRolloutRefusal(repo string, pr int, installationID int64, schemaResult *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment, requestedBy string, actionName string, outcome reviewDriftOutcome, primaryTargetConverged bool, message string) {
	h.logRolloutRefusal(rolloutRefusal{repo: repo, pr: pr, schemaResult: schemaResult, planResp: planResp, environment: environment,
		actionName: actionName, outcome: outcome, primaryTargetConverged: primaryTargetConverged}, message)
	h.postCommandError(repo, pr, installationID, actionName, environment, requestedBy, message)
}

// logRolloutRefusal logs that an apply that cannot run what the rollout has
// pending is refused.
func (h *Handler) logRolloutRefusal(refusal rolloutRefusal, message string) {
	h.logger.Info("apply refused: the rollout has work this apply cannot run",
		"repo", refusal.repo, "pr", refusal.pr, "database", refusal.schemaResult.Database, "database_type", refusal.schemaResult.Type,
		"environment", refusal.environment, "action", refusal.actionName, "plan_id", refusal.planResp.PlanID,
		"primary_target_converged", refusal.primaryTargetConverged,
		"drift_blocked", refusal.outcome.blocks(), "targets_pending", refusal.outcome.work.pending, "targets", refusal.outcome.work.members,
		"pending_targets", refusal.outcome.work.names, "refusal", message)
}

// recordPendingRollout stores the check record for a rollout with work pending
// on some target, and refreshes the aggregate from it, so the PR cannot merge
// as if every target were up to date (MG-12). A record that cannot be stored
// publishes a failing aggregate from the rollout round instead, since
// refreshing would recompute from a stored row that can still be a pass
// (MG-1), and the error is returned.
func (h *Handler) recordPendingRollout(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schemaResult *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment string, outcome reviewDriftOutcome) error {
	headSHA, err := h.storePlanCheckRecord(ctx, client, repo, pr, schemaResult, planResp, environment, outcome)
	if err != nil {
		h.failClosedOnUnstoredRollout(ctx, client, repo, pr, schemaResult.HeadSHA, environment, outcome)
		return fmt.Errorf("store the pending rollout's check record for %s#%d environment %s database %s: %w", repo, pr, environment, schemaResult.Database, err)
	}
	if headSHA != "" {
		h.updateAggregateCheck(ctx, client, repo, pr, headSHA)
	}
	return nil
}

// recordUpToDateRollout stores the passing check of a rollout that has the change
// on every target and refreshes the aggregate. A closed PR stores nothing; a failed
// store is returned and leaves the aggregate as it was, never passing (MG-1).
func (h *Handler) recordUpToDateRollout(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schemaResult *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment string, outcome reviewDriftOutcome) error {
	headSHA, err := h.storePlanCheckRecord(ctx, client, repo, pr, schemaResult, planResp, environment, outcome)
	switch {
	case errors.Is(err, errPRClosed):
		h.logger.Info("no-changes check not stored because the PR is closed; the aggregate check is left alone",
			"repo", repo, "pr", pr, "database", schemaResult.Database, "database_type", schemaResult.Type, "environment", environment)
	case err != nil:
		return fmt.Errorf("store the up-to-date rollout's check record for %s#%d environment %s database %s: %w", repo, pr, environment, schemaResult.Database, err)
	case headSHA != "":
		h.updateAggregateCheck(ctx, client, repo, pr, headSHA)
	}
	return nil
}

// memberWorkRefusal returns why the other targets' work in a rollout cannot run
// from a PR apply, or a zero refusal when it can. planID names the round's
// primary plan, and primaryTargetConverged says whether that plan is empty.
//
// The comment behind the apply renders each target's plan with its direct and
// unsafe changes and discarded copies, so only work the apply cannot run as
// planned refuses (api.Service.PRApplyMemberRefusal), and, whether or not the
// primary target has work, a member whose data plane could not say whether its
// plan discards an unfinished copy: consent to that rests on a disclosure the
// comment cannot carry. It is asked before the apply takes its lock, so a
// refusal never pins a confirmation that could not succeed, and again against
// the re-plan the apply runs from.
func (h *Handler) memberWorkRefusal(ctx context.Context, planID, environment string, rollout reviewDriftOutcome, primaryTargetConverged bool) (memberRefusal, error) {
	if rollout.work.copyAtStake.refuses() {
		return rollout.work.copyAtStake, nil
	}
	target, reason, err := h.service.PRApplyMemberRefusal(ctx, planID, environment, primaryTargetConverged)
	return memberRefusal{target: target, reason: reason}, err
}

// memberRefusal says which target's plan a PR apply cannot run, and why. The
// target is kept apart from the reason so a plan comment can render the name
// as code while escaping the reason, which can carry engine-influenced text.
type memberRefusal struct {
	target string
	reason string
}

// refuses reports whether a target's plan stops the apply.
func (r memberRefusal) refuses() bool { return r.reason != "" }

// String is the refusal as one clause, for command errors and logs.
func (r memberRefusal) String() string {
	return fmt.Sprintf("target %s: %s", ui.CodeSpan(r.target), r.reason)
}

// confirmCommandHasNoCutoverToDefer reports whether the apply-confirm a paused
// apply's comment suggests leaves out --defer-cutover, because no target the
// apply runs has a cutover to defer. The primary plan alone cannot say so when
// other targets run engine-driven changes of their own. A target plan that
// cannot be read keeps the flag: apply-confirm refuses a flag with nothing to
// defer and keeps the pending confirmation, while a dropped flag would let a
// cutover run without the pause the operator asked for.
func (h *Handler) confirmCommandHasNoCutoverToDefer(ctx context.Context, repo string, pr int, planResp *apitypes.PlanResponse, environment string, runsMemberWork bool) bool {
	nothingToDefer, err := h.service.DeferCutoverHasNothingToDefer(ctx, planResp, environment, runsMemberWork)
	if err != nil {
		h.logger.Warn("could not read every target's plan for the comment's apply-confirm command; it keeps --defer-cutover, which apply-confirm refuses if no target has a cutover to defer",
			"repo", repo, "pr", pr, "environment", environment, "plan_id", planResp.PlanID, "error", err)
		return false
	}
	return nothingToDefer
}

// annotateMemberApplyRefusal records on a plan comment why a PR apply cannot
// run the other targets' plans it renders, whether or not the primary target
// has work of its own. Such an apply is refused whatever its flags, so the
// comment must not offer it. A refusal that cannot be computed leaves the apply
// offered: the apply asks again before it takes its lock and refuses on the
// same grounds, so the comment only ever misses a shortcut, never a gate.
func (h *Handler) annotateMemberApplyRefusal(ctx context.Context, data *templates.PlanCommentData, planResp *apitypes.PlanResponse, environment string, rollout reviewDriftOutcome, repo string, pr int) {
	if rolloutDecision(rollout, data.DeploymentDrift, planResp) != api.RolloutRunsEveryTarget {
		h.logger.Debug("plan comment renders no other targets' plans a PR apply would run; no member-work refusal to disclose",
			"repo", repo, "pr", pr, "database", planResp.Database, "environment", environment, "plan_id", planResp.PlanID)
		return
	}
	refusal, err := h.memberWorkRefusal(ctx, planResp.PlanID, environment, rollout, !planResp.HasChanges())
	if err != nil {
		h.logger.Warn("could not tell whether a PR apply can run the other targets' plans; the plan comment offers the apply, which re-checks before it takes its lock",
			"repo", repo, "pr", pr, "database", planResp.Database, "environment", environment, "plan_id", planResp.PlanID, "error", err)
		return
	}
	data.MemberApplyRefusalTarget = refusal.target
	data.MemberApplyRefusal = refusal.reason
}

// blockUnsafeWithoutOptIn answers an apply that carries an unsafe change and
// was not given --allow-unsafe, and reports true when it did, so the caller
// stops. retry and err are the disposition of the answer for the command core
// to hand its caller (see applyAnswerer).
//
// The refusal is recorded rather than decided again on a re-drive. The unsafe
// changes come from the PR's schema files, which the author can change before
// the driver runs the command again, and running it then would go ahead with
// what the failed post was about to refuse.
func (h *Handler) blockUnsafeWithoutOptIn(ctx context.Context, client *ghclient.InstallationClient, answers applyAnswerer, gate unsafeChangesGate) (blocked, retry bool, err error) {
	body, blocked := h.unsafeChangesRefusal(ctx, client, answers, gate)
	if !blocked {
		return false, false, nil
	}
	retry, err = answers.recorded(ctx, body)
	return true, retry, err
}

// unsafeChangesGate is what the unsafe changes gate reads of an apply: its
// schema, the plan it would run, the command as the operator typed it, and,
// when the apply runs other targets' own plans, the plan each of them would run.
type unsafeChangesGate struct {
	schemaResult   *ghclient.SchemaRequestResult
	planResp       *apitypes.PlanResponse
	result         CommandResult
	runsMemberWork bool
	rolloutPreview *templates.DeploymentDriftData
}

// unsafeChangesRefusal renders the unsafe-changes refusal and reports true when
// the apply carries an unsafe change and was not given --allow-unsafe. The
// unsafe changes are the primary plan's and, when the apply runs other targets'
// own plans, theirs too, each named with the targets that carry it.
func (h *Handler) unsafeChangesRefusal(ctx context.Context, client *ghclient.InstallationClient, answers applyAnswerer, gate unsafeChangesGate) (body string, blocked bool) {
	repo, pr, environment, requestedBy := answers.repo, answers.pr, answers.environment, answers.requestedBy
	schemaResult, planResp, result, rolloutPreview := gate.schemaResult, gate.planResp, gate.result, gate.rolloutPreview
	if result.AllowUnsafe {
		return "", false
	}
	var memberUnsafe []templates.UnsafeChangeData
	if gate.runsMemberWork {
		memberUnsafe = templates.TargetPlanUnsafeChanges(rolloutPreview)
	}
	if len(planResp.UnsafeChanges()) == 0 && len(memberUnsafe) == 0 {
		return "", false
	}
	commentData := h.commandPlanCommentData(schemaResult, planResp, rolloutPreview, environment, requestedBy, result)
	commentData.ScopedDatabase = result.Database
	narrowPlanComment(&commentData, planResp, result.Target)
	commentData.UnsafeChanges = append(commentData.UnsafeChanges, memberUnsafe...)
	commentData.HasUnsafeChanges = true
	if gate.runsMemberWork {
		// The refusal shows the plan each target would run, not only the
		// primary's, which can have nothing to run.
		commentData.DeploymentDrift = rolloutPreview
	}
	h.annotateAttributedChanges(ctx, client, &commentData, planResp, commentData.DeploymentDrift, repo, pr, environment)
	// The retry the refusal offers meets the freeze gate next, so the refusal
	// names the freezes and its command carries an override.
	h.annotatePlanFreezes(ctx, &commentData, planResp, schemaResult.Database, environment, planResp.NarrowedTo != "", repo, pr)
	h.logger.Info("apply blocked by unsafe changes",
		"repo", repo, "pr", pr, "database", schemaResult.Database, "database_type", schemaResult.Type, "environment", environment,
		"plan_id", planResp.PlanID, "primary_unsafe", len(planResp.UnsafeChanges()), "other_targets_unsafe", len(memberUnsafe))
	return templates.RenderUnsafeChangesBlocked(commentData), true
}

// narrowedTarget returns the --target selector a comment about this plan names,
// or empty when the plan covers the whole rollout. A selector on an environment
// with one target narrows nothing, so its comment reads as any other.
func narrowedTarget(planResp *apitypes.PlanResponse, target string) string {
	if planResp.NarrowedTo == "" {
		return ""
	}
	return target
}

// narrowPlanComment sets the target and shards a comment about this plan
// names, so its metadata line and every command it offers carry the same
// narrowing as the plan. The shards come from the plan, which records them
// sorted, rather than from the command as typed.
func narrowPlanComment(data *templates.PlanCommentData, planResp *apitypes.PlanResponse, target string) {
	data.Target = narrowedTarget(planResp, target)
	data.Shards = planResp.NarrowedToShards
}

// memberWorkRefusalMessage tells the operator why the other targets' work was
// not run. The refusal names only targets, tables, and namespaces.
func memberWorkRefusalMessage(refusal memberRefusal) string {
	return fmt.Sprintf("This PR cannot apply every target's plan: %s, so nothing was applied. An apply runs every target or none. The schema check keeps blocking merge until every target has the change.", refusal)
}

// failClosedOnUnstoredRollout publishes a failing aggregate for an environment
// whose plan check record could not be stored after the rollout round proved
// its check must not pass: drift blocks, or some member has work, the primary
// included. Refreshing the aggregate instead would recompute it from the stored
// row, which can still be a pass recorded before the pending work was found
// (MG-1, MG-12).
func (h *Handler) failClosedOnUnstoredRollout(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA, environment string, outcome reviewDriftOutcome) {
	if headSHA == "" {
		h.logger.Warn("the pending rollout was not stored and no head SHA is known; the fallback failing aggregate was not posted, so an operator must re-run plan to re-establish the merge-gate block",
			"repo", repo, "pr", pr, "environment", environment)
		return
	}
	if outcome.blocks() {
		h.postFailingAggregatesWithBlock(ctx, client, repo, pr, headSHA, map[string]string{environment: outcome.summary}, reviewTimeDeploymentDriftBlock)
		return
	}
	h.postFailingAggregates(ctx, client, repo, pr, headSHA, map[string]string{environment: outcome.work.unstoredSummary()})
}

// pendingRolloutMessage explains an apply refused as api.RolloutBlocked or
// api.RolloutPending to the operator, naming the primary target as the comment
// does. The drift summary names only configured members and is already clamped
// for markdown, so it is safe to render; the raw causes stay in the server logs.
func pendingRolloutMessage(outcome reviewDriftOutcome, primaryTargetConverged bool, primary string) string {
	switch {
	case outcome.blocks() && primaryTargetConverged:
		return fmt.Sprintf("Target %s already has this schema, but SchemaBot could not confirm that the other targets do (%s), so nothing was applied. The schema check stays failing until every target is confirmed.", ui.CodeSpan(primary), outcome.summary)
	case outcome.blocks():
		return fmt.Sprintf("SchemaBot could not confirm the plan of every target (%s), so nothing was applied. The schema check stays failing until every target is confirmed.", outcome.summary)
	default:
		// Only api.RolloutPending reaches here, and DecideRollout returns it
		// for a converged primary target alone.
		return fmt.Sprintf("Target %s already has this schema, but %s. The comment this apply acts on did not show those plans, so nothing was applied. Run apply again for this environment to review and confirm each target's own plan.", ui.CodeSpan(primary), outcome.work.pendingTargets())
	}
}

// unconfirmedWorkMessage tells the operator why an apply-confirm did not run:
// what the rollout would run now is not what the confirmation was given
// against. reason names only targets, and says whether it is the reviewed
// target or another one whose plan changed. The targets that still need the
// change lead, as on every other refusal of a pending rollout.
func unconfirmedWorkMessage(work memberWork, reason string) string {
	message := fmt.Sprintf("This confirmation no longer covers what the apply would run: %s, so nothing was applied. Run apply again for this environment to review and confirm each target's own plan.", reason)
	if work.members > 1 && work.pending > 0 {
		return fmt.Sprintf("%s. %s", ui.CapitalizeFirst(work.pendingTargets()), message)
	}
	return message
}

// uncoveredWorkReason is the refusal reason for work a confirmation does not
// cover, naming each target as the comment names it, or "" when it covers the
// work. primary is called only when the reason names the primary target.
func uncoveredWorkReason(uncovered api.UncoveredWork, primary func() string) string {
	switch {
	case uncovered.Covered():
		return ""
	case uncovered.ConfirmedPlanMissing:
		return "the confirmed plan no longer exists"
	case uncovered.Member == "":
		return primaryTargetDifferenceReason(primary(), uncovered.Difference)
	case uncovered.Unplanned:
		return fmt.Sprintf("target %s has work the confirmed round did not plan", ui.CodeSpan(uncovered.Member))
	}
	return fmt.Sprintf("the plan of target %s differs from what the confirmed round planned, in %s", ui.CodeSpan(uncovered.Member), uncovered.Difference)
}

// primaryTargetDifferenceReason is the refusal reason for a primary target,
// named as the comment names it, whose confirm-time re-plan differs from the
// plan the confirmation was given against, naming the part of its work that
// differs, or saying that the confirmed plan reviewed another target.
func primaryTargetDifferenceReason(primary string, difference api.WorkDifference) string {
	if difference == api.WorkTarget {
		return fmt.Sprintf("target %s is not the target the confirmed plan reviewed", ui.CodeSpan(primary))
	}
	return fmt.Sprintf("the re-plan of target %s differs from the confirmed plan in %s", ui.CodeSpan(primary), difference)
}

// objectsDifferenceReason is primaryTargetDifferenceReason for a re-plan whose
// statements now act on objects the confirmed plan did not record, naming the
// tables those statements change.
func objectsDifferenceReason(primary string, tables []string) string {
	reason := primaryTargetDifferenceReason(primary, api.WorkObjects)
	if len(tables) == 0 {
		return reason
	}
	named := make([]string, 0, len(tables))
	for _, table := range tables {
		named = append(named, "`"+table+"`")
	}
	if len(named) > planDriftEntryCap {
		remaining := len(named) - planDriftEntryCap
		named = append(named[:planDriftEntryCap:planDriftEntryCap], fmt.Sprintf("%d more", remaining))
	}
	return fmt.Sprintf("%s (%s)", reason, strings.Join(named, ", "))
}

// unsupportedRolloutShape is apply creation's refusal of the rollout an apply
// command would run, from the server config, or nil when apply creation would
// admit it. A command narrowed with --target runs on one target and is never
// refused. A config that cannot resolve the rollout is logged and admitted
// here, since apply creation resolves the same targets and refuses there.
func (h *Handler) unsupportedRolloutShape(database, environment string, result CommandResult) *api.RolloutShapeRefusedError {
	if result.Target != "" {
		return nil
	}
	targets, err := h.service.Config().ResolveDatabaseTargets(database, environment)
	if err != nil {
		h.logger.Warn("could not resolve the rollout targets to check the apply's rollout shape; apply creation checks it again",
			"database", database, "environment", environment, "error", err)
		return nil
	}
	refused, ok := errors.AsType[*api.RolloutShapeRefusedError](api.RefuseUnsupportedRolloutShape(database, environment, targets, result.DeferCutover))
	if !ok {
		return nil
	}
	return refused
}
