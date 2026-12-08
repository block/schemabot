package webhook

import (
	"context"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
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
// plan comment does. A failed storage read posts the comment: an extra comment
// is the safe failure, while a wrong "unchanged" would leave statements nobody
// was shown as the PR's plan.
func (h *Handler) postPlanCommentWhenReplanChanged(ctx context.Context, client *ghclient.InstallationClient, req *storage.MergeGateRequest, schemaResult *ghclient.SchemaRequestResult, planReq api.PlanRequest, planResp *apitypes.PlanResponse, drift reviewDriftOutcome, driftPreview *templates.DeploymentDriftData) {
	repo, pr := planReq.Repository, int(*planReq.PullRequest)
	attrs := []any{
		"apply_id", req.ApplyIdentifier, "repo", repo, "pr", pr, "head_sha", schemaResult.HeadSHA,
		"environment", req.Environment, "database_type", schemaResult.Type,
		"database", schemaResult.Database, "plan_id", planResp.PlanID,
	}
	if !h.replanChangedShownPlan(ctx, repo, pr, planResp.PlanID, attrs) {
		return
	}

	env := req.Environment
	h.annotatePlanRunningApply(ctx, planReq, planResp)
	commentData := h.planCommentData(schemaResult, planResp, driftPreview, env, "", "")
	commentData.BaseSchema = h.planBaseSchema(ctx, client, repo, pr, schemaResult, env)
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
		BaseSchemaNotice: commentData.BaseSchema.HasNotice(),
		PlanIDs:          []string{commentData.PlanID},
	}, templates.RenderPlanComment(commentData))
}

// replanChangedShownPlan reports whether the re-plan stored as planID would
// apply different changes than the plan the PR shows last for the same
// database, environment and rollout member, of any head (see
// lastShownPlanOfTarget). When the PR shows no such plan, it reports whether
// the re-plan has any work, since a plan with nothing to apply has nothing the
// PR is missing.
func (h *Handler) replanChangedShownPlan(ctx context.Context, repo string, pr int, planID string, attrs []any) bool {
	plans := h.service.Storage().Plans()
	current, err := plans.Get(ctx, planID)
	if err != nil {
		h.logger.Error("merge gate posting the re-planned sibling PR's plan comment because the re-plan could not be read to compare with the plan the PR shows",
			append(attrs, "error", err)...)
		return true
	}
	if current == nil {
		h.logger.Error("merge gate posting the re-planned sibling PR's plan comment because the re-plan is not stored, so it cannot be compared with the plan the PR shows",
			attrs...)
		return true
	}
	prPlans, err := plans.GetByPR(ctx, repo, pr)
	if err != nil {
		h.logger.Error("merge gate posting the re-planned sibling PR's plan comment because the plans the PR showed could not be read",
			append(attrs, "error", err)...)
		return true
	}
	shown := lastShownPlanOfTarget(prPlans, current)
	if shown == nil {
		if !current.HasWork() {
			h.logger.Info("merge gate posted no plan comment for the re-planned sibling PR: it shows no plan for the environment and the re-plan has nothing to apply",
				attrs...)
			return false
		}
		h.logger.Info("merge gate posting the re-planned sibling PR's plan comment: it shows no plan for the environment and the re-plan has changes to apply",
			attrs...)
		return true
	}
	attrs = append(attrs, "shown_plan_id", shown.PlanIdentifier, "shown_head_sha", shown.HeadSHA)
	if !prPlanChanged(shown, current) {
		h.logger.Info("merge gate posted no plan comment for the re-planned sibling PR: the re-plan applies the changes its plan comment already shows",
			attrs...)
		return false
	}
	h.logger.Info("merge gate posting the re-planned sibling PR's plan comment: the re-plan applies different changes than its plan comment shows",
		attrs...)
	return true
}

// lastShownPlanOfTarget returns, of the plans, the one whose comment began
// posting last among the earlier primary plans of current's database,
// environment, deployment, target and narrowing, whatever head each was made
// for, or nil. Every plan comment supersedes the ones before it, so that plan
// is the one behind the comment the PR shows. A plan comment of an earlier head
// stays the PR's answer while a push leaves the schema inputs unchanged, so
// the head is not matched.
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
// comment began posting, made for the same PR's database, environment and
// rollout member as current, and narrowed the same way.
func showsTheSameTargetAs(plan, current *storage.Plan) bool {
	return plan.PlanIdentifier != current.PlanIdentifier &&
		plan.PostingAt != nil &&
		plan.ID < current.ID &&
		plan.PrimaryPlanIdentifier == "" &&
		plan.Database == current.Database &&
		plan.DatabaseType == current.DatabaseType &&
		plan.Environment == current.Environment &&
		plan.Deployment == current.Deployment &&
		plan.Target == current.Target &&
		plan.NarrowedTo == current.NarrowedTo
}
