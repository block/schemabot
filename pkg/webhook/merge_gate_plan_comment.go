package webhook

import (
	"context"
	"fmt"
	"slices"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// postPlanCommentWhenReplanChanged posts the merge gate's re-plan of a sibling
// PR as the PR's plan comment for the environment, when the changes it would
// apply differ from the plan the PR shows. An apply of another PR can turn the
// same schema files into different statements, such as dropping the columns
// that apply added, and the check summary alone does not put those statements
// in front of the reader before someone applies.
//
// Whether the plan changed is decided from stored plans, without reading
// GitHub, so a re-plan whose changes are the ones the PR already shows costs
// no GitHub request here. Only a changed plan pays for its comment, which
// supersedes the PR's earlier comment for the same environment the way every
// plan comment does, and says what changed since it. A failed storage read
// posts the comment: an extra comment is the safe failure, while a wrong
// "unchanged" would leave statements nobody was shown as the PR's plan.
func (h *Handler) postPlanCommentWhenReplanChanged(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, schemaResult *ghclient.SchemaRequestResult, planReq api.PlanRequest, planResp *apitypes.PlanResponse, drift reviewDriftOutcome, driftPreview *templates.DeploymentDriftData) {
	repo, pr := planReq.Repository, int(*planReq.PullRequest)
	attrs := []any{
		"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr, "head_sha", schemaResult.HeadSHA,
		"environment", req.Environment, "database_type", schemaResult.Type,
		"database", schemaResult.Database, "plan_id", planResp.PlanID,
	}
	comparison := h.replanChangedShownPlan(ctx, repo, pr, planResp.PlanID, req.Environment, attrs)
	if !comparison.post {
		return
	}

	env := req.Environment
	h.annotatePlanRunningApply(ctx, planReq, planResp)
	commentData := h.planCommentData(schemaResult, planResp, driftPreview, env, "", "")
	commentData.BaseSchema = h.planBaseSchema(ctx, client, repo, pr, schemaResult, env)
	commentData.PlanChangedCause = comparison.cause
	// The re-plan covers this one database, so the commands the comment offers
	// name it rather than leave a PR that changes several ambiguous.
	commentData.ScopedDatabase = schemaResult.Database
	commentData.DeploymentDrift = driftPreview
	h.annotateMemberApplyRefusal(ctx, &commentData, planResp, env, drift, repo, pr)
	h.annotateAttributedChanges(ctx, client, &commentData, planResp, driftPreview, repo, pr, env)
	h.annotatePlanFreezes(ctx, &commentData, planResp, schemaResult.Database, env, false, repo, pr)
	if commentData.OffersApply() {
		commentData.ApplyAuthorization = h.applyAuthorizationForPlanComment(ctx, client, repo, pr, schemaResult.Database, h.planCommentReader(ctx, client, repo, pr, ""))
	}

	h.postTrackedPlanComment(repo, pr, client.InstallationID(), planCommentSlot{
		Database:     schemaResult.Database,
		DatabaseType: schemaResult.Type,
		Environments: []string{env},
		HeadSHA:      schemaResult.HeadSHA,
		UpToDate: planCommentUpToDate(templates.MultiEnvPlanCommentData{
			Environments: []string{env},
			Plans:        map[string]*templates.PlanCommentData{env: &commentData},
		}, drift.work.pending > 0),
		BaseSchemaNotice:    commentData.BaseSchema.HasNotice(),
		PlanIDs:             []string{commentData.PlanID},
		UnlessNewerPlanThan: comparison.current,
	}, templates.RenderPlanComment(commentData))
}

// replanComparison is whether the merge gate's re-plan posts as the PR's plan
// comment, and what the comment then says about the plan it replaces.
type replanComparison struct {
	post bool
	// current is the stored re-plan, nil when it could not be read.
	current *storage.Plan
	// cause says how the re-plan differs from the plan the PR shows, nil when
	// there is no such plan to compare with or the difference is unknown.
	cause *templates.PausedApplyCauseData
}

// replanChangedShownPlan reports whether the re-plan stored as planID posts as
// the PR's plan comment for environment: when it would apply different
// changes than the plan the PR shows last for the same database and
// environment, of any head (see lastShownPlanOfTarget), on any of the
// rollout's targets. Each target that runs its own plan is compared by the
// plans stored with each primary plan, so a target added to the rollout, or
// left out of it, with work counts as a change.
//
// It also posts when the plan the PR shows is narrowed to one target, since
// that comment shows nothing about the others, and when that plan's comment
// began posting but was never recorded as posted, since whether the PR shows
// it is then unknown. When the PR shows no plan, it posts when any target has
// work, since a plan with nothing to apply has nothing the PR is missing.
func (h *Handler) replanChangedShownPlan(ctx context.Context, repo string, pr int, planID, environment string, attrs []any) replanComparison {
	posting := replanComparison{post: true}
	plans := h.service.Storage().Plans()
	current, err := plans.Get(ctx, planID)
	if err != nil {
		h.logger.Error("merge gate posting the re-planned sibling PR's plan comment because the re-plan could not be read to compare with the plan the PR shows",
			append(attrs, "error", err)...)
		return posting
	}
	if current == nil {
		h.logger.Error("merge gate posting the re-planned sibling PR's plan comment because the re-plan is not stored, so it cannot be compared with the plan the PR shows",
			attrs...)
		return posting
	}
	posting.current = current
	prPlans, err := plans.GetByPR(ctx, repo, pr)
	if err != nil {
		h.logger.Error("merge gate posting the re-planned sibling PR's plan comment because the plans the PR showed could not be read",
			append(attrs, "error", err)...)
		return posting
	}
	currentMembers, err := h.service.MemberPlansForReviewRound(ctx, current, environment)
	if err != nil {
		h.logger.Error("merge gate posting the re-planned sibling PR's plan comment because the re-plan's other targets' plans could not be read",
			append(attrs, "error", err)...)
		return posting
	}
	now := roundWithPrimary(current, currentMembers)

	shown := lastShownPlanOfTarget(prPlans, current)
	if shown == nil {
		if !roundHasWork(now) {
			h.logger.Info("merge gate posted no plan comment for the re-planned sibling PR: it shows no plan for the environment and the re-plan has nothing to apply",
				attrs...)
			return replanComparison{current: current}
		}
		h.logger.Info("merge gate posting the re-planned sibling PR's plan comment: it shows no plan for the environment and the re-plan has changes to apply",
			attrs...)
		return posting
	}
	attrs = append(attrs, "shown_plan_id", shown.PlanIdentifier, "shown_head_sha", shown.HeadSHA)
	if publicationUnrecorded(shown) {
		h.logger.Warn("merge gate posting the re-planned sibling PR's plan comment: the comment of the plan it would be compared with began posting but was never recorded as posted, so whether the PR shows that plan is unknown",
			attrs...)
		return posting
	}
	if shown.NarrowedTo != current.NarrowedTo {
		h.logger.Info("merge gate posting the re-planned sibling PR's plan comment: its plan comment for the environment shows a plan narrowed to one target",
			append(attrs, "shown_narrowed_to", shown.NarrowedTo)...)
		posting.cause = &templates.PausedApplyCauseData{
			Heading: fmt.Sprintf("This PR's plan at %s covered only target %s; this plan covers every target", planTime(shown), ui.CodeSpan(shown.NarrowedTo)),
		}
		return posting
	}
	if !slices.Equal(shown.NarrowedToShards, current.NarrowedToShards) {
		h.logger.Info("merge gate posting the re-planned sibling PR's plan comment: its plan comment for the environment shows a plan narrowed to some shards",
			append(attrs, "shown_narrowed_to_shards", shown.NarrowedToShards)...)
		posting.cause = &templates.PausedApplyCauseData{
			Heading: fmt.Sprintf("This PR's plan at %s covered only %s; this plan covers every shard", planTime(shown), ui.ShardList(shown.NarrowedToShards)),
		}
		return posting
	}
	shownMembers, err := h.service.MemberPlansForReviewRound(ctx, shown, environment)
	if err != nil {
		h.logger.Error("merge gate posting the re-planned sibling PR's plan comment because the other targets' plans of the plan it shows could not be read",
			append(attrs, "error", err)...)
		return posting
	}
	started := roundWithPrimary(shown, shownMembers)
	changed := changedRoundTargets(started, now)
	if len(changed) == 0 {
		h.logger.Info("merge gate posted no plan comment for the re-planned sibling PR: the re-plan applies the changes its plan comment already shows",
			attrs...)
		return replanComparison{current: current}
	}
	h.logger.Info("merge gate posting the re-planned sibling PR's plan comment: the re-plan applies different changes than its plan comment shows",
		append(attrs, "changed_targets", len(changed))...)
	posting.cause = replanChangedCause(shown, current, changed, len(started) > 1 || len(now) > 1)
	return posting
}

// replanChangedCause says how the re-plan differs from the plan the PR shows,
// per table, naming the target on each entry when the environment rolls out
// to several. A plan of an earlier head can differ because a push changed the
// schema files as well as because the database changed, so its heading names
// neither.
func replanChangedCause(shown, current *storage.Plan, changed []changedRoundTarget, rollout bool) *templates.PausedApplyCauseData {
	heading := fmt.Sprintf("The database changed since this PR's plan at %s, so this plan differs from it", planTime(shown))
	if shown.HeadSHA != current.HeadSHA {
		heading = fmt.Sprintf("This plan differs from this PR's plan at %s, made for an earlier commit", planTime(shown))
	}
	return &templates.PausedApplyCauseData{
		Heading: heading,
		Entries: changedRoundTargetEntries(changed, rollout),
	}
}

// planTime is when the plan was made, as a comment shows it.
func planTime(plan *storage.Plan) string {
	return plan.CreatedAt.UTC().Format("2006-01-02 15:04 UTC")
}

// roundHasWork reports whether any target's plan in the round has work.
func roundHasWork(round map[string]*storage.Plan) bool {
	for _, plan := range round {
		if plan.HasWork() {
			return true
		}
	}
	return false
}

// lastShownPlanOfTarget returns, of the plans, the one whose comment began
// posting last among the earlier primary plans of current's database and
// environment that take the comment slot current's comment would, whatever
// head each was made for, or nil. Every plan comment supersedes the ones
// before it, so that plan is the one behind the comment the PR shows. A plan
// comment of an earlier head stays the PR's answer while a push leaves the
// schema inputs unchanged, so the head is not matched.
func lastShownPlanOfTarget(plans []*storage.Plan, current *storage.Plan) *storage.Plan {
	var shown *storage.Plan
	for _, plan := range plans {
		if !showsTheSameTargetAs(plan, current) {
			continue
		}
		if shown == nil || postedAfter(plan, shown) {
			shown = plan
		}
	}
	return shown
}

// showsTheSameTargetAs reports whether plan is an earlier primary plan whose
// comment began posting, made for the same PR's database and environment as
// current, and either for the same rollout member and narrowed the same way,
// or narrowed to any one member or to any shards: a narrowed plan's comment
// replaces the environment's comment too, so it can be the one the PR shows.
func showsTheSameTargetAs(plan, current *storage.Plan) bool {
	return plan.PlanIdentifier != current.PlanIdentifier &&
		plan.PostingAt != nil &&
		plan.ID < current.ID &&
		plan.PrimaryPlanIdentifier == "" &&
		len(plan.HiddenTableDrops()) == 0 &&
		plan.Database == current.Database &&
		plan.DatabaseType == current.DatabaseType &&
		plan.Environment == current.Environment &&
		(storedPlanNarrowed(plan) || sameRolloutMember(plan, current))
}

// sameRolloutMember reports whether two plans were made for the same rollout
// member and narrowed the same way.
func sameRolloutMember(plan, current *storage.Plan) bool {
	return plan.Deployment == current.Deployment &&
		plan.Target == current.Target &&
		plan.NarrowedTo == current.NarrowedTo &&
		slices.Equal(plan.NarrowedToShards, current.NarrowedToShards)
}

// newerPlanBeganPosting reports whether a primary plan of plan's PR, database
// and environment stored after plan has begun posting its comment. Such a
// plan comment shows a newer plan than plan, so plan's comment posting after
// it would retire it and leave an obsolete plan as the PR's answer. A failed
// read reports false, so the comment posts: an extra comment is the safe
// failure.
func (h *Handler) newerPlanBeganPosting(ctx context.Context, plan *storage.Plan) bool {
	attrs := []any{
		"repo", plan.Repository, "pr", plan.PullRequest, "head_sha", plan.HeadSHA,
		"environment", plan.Environment, "database_type", plan.DatabaseType,
		"database", plan.Database, "plan_id", plan.PlanIdentifier,
	}
	plans, err := h.service.Storage().Plans().GetByPR(ctx, plan.Repository, plan.PullRequest)
	if err != nil {
		h.logger.Error("posting the plan comment without checking for a newer plan of the environment: the PR's plans could not be read",
			append(attrs, "error", err)...)
		return false
	}
	for _, other := range plans {
		if beganPostingAfterStored(other, plan) {
			h.logger.Info("not posting the plan comment: a plan of the environment stored after it has begun posting its own comment, which shows the newer plan",
				append(attrs, "newer_plan_id", other.PlanIdentifier)...)
			return true
		}
	}
	return false
}

// beganPostingAfterStored reports whether other is a primary plan of plan's
// database and environment, stored after plan, whose comment began posting.
func beganPostingAfterStored(other, plan *storage.Plan) bool {
	return other.ID > plan.ID &&
		other.PostingAt != nil &&
		other.PrimaryPlanIdentifier == "" &&
		len(other.HiddenTableDrops()) == 0 &&
		other.Database == plan.Database &&
		other.DatabaseType == plan.DatabaseType &&
		other.Environment == plan.Environment
}
