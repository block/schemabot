package webhook

import (
	"context"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

type mixedApplyVerification struct {
	request *storage.MergeGateRequest
	check   *storage.Check
	apply   *storage.Apply
	headSHA string
}

// verifyCompletedMixedApply reuses the declarative merge gate plan with the
// completed apply as the only writer allowed to settle its check.
func (h *Handler) verifyCompletedMixedApply(ctx context.Context, client *ghclient.InstallationClient, v mixedApplyVerification) error {
	headSHA, err := h.mixedApplyVerificationHead(ctx, client, v)
	if err != nil || headSHA == "" {
		return err
	}
	v.headSHA = headSHA
	req, check := v.request, v.check
	schema, err := h.mixedApplySchemaAtHead(ctx, client, v)
	if err != nil || schema == nil {
		return err
	}
	planned, err := h.planMergeGateTarget(ctx, client, schema, check)
	if err != nil {
		return err
	}
	planned.drift.verifiedApply = v.apply
	_, _, write, err := h.upsertPlanCheckRecord(ctx, client, check.Repository, check.PullRequest, schema, planned.response, req.Environment, planned.drift, mergeGateNote(req))
	if err != nil {
		return err
	}
	if write == planCheckStored {
		h.postPlanCommentWhenReplanChanged(ctx, client, req, schema, planned.request, planned.response, planned.drift, planned.preview)
	}
	return nil
}

// mixedApplySchemaAtHead resolves the managed schema for verification, or
// records the reconciliation block when the PR no longer manages the target.
func (h *Handler) mixedApplySchemaAtHead(ctx context.Context, client *ghclient.InstallationClient, v mixedApplyVerification) (*ghclient.SchemaRequestResult, error) {
	req, check := v.request, v.check
	schema, err := h.createManagedSchemaRequestFromPR(ctx, client, check.Repository, check.PullRequest, req.Environment, req.DatabaseName, action.Plan)
	if err == nil {
		err = h.attachServerEnvironments(schema, req.Environment)
	}
	if isMergeGateNotManagedError(err) {
		return nil, h.completeMixedApplyWithoutPlan(ctx, client, v, schemaRemovedAfterApplyBlock)
	}
	if err != nil {
		return nil, err
	}
	if schema.HeadSHA != v.headSHA {
		return nil, errPlanCheckHeadStale
	}
	if schema.Type != req.DatabaseType {
		return nil, h.completeMixedApplyWithoutPlan(ctx, client, v, schemaRemovedAfterApplyBlock)
	}
	return schema, nil
}

// mixedApplyVerificationHead returns the head to plan, or settles an apply
// whose change left the PR or whose PR has since closed.
func (h *Handler) mixedApplyVerificationHead(ctx context.Context, client *ghclient.InstallationClient, verification mixedApplyVerification) (string, error) {
	check := verification.check
	prInfo, err := client.FetchPullRequestNoCache(ctx, check.Repository, check.PullRequest)
	if err != nil {
		return "", err
	}
	if prInfo.HeadSHA == "" {
		return "", errPlanCheckHeadStale
	}
	verification.headSHA = prInfo.HeadSHA
	if checkBlockedByRemovedSchemaAfterApply(check) {
		return "", h.completeMixedApplyWithoutPlan(ctx, client, verification, schemaRemovedAfterApplyBlock)
	}
	if prInfo.IsClosed() {
		return "", h.completeMixedApplyWithoutPlan(ctx, client, verification, schemaChangedReplanFailedBlock)
	}
	if prInfo.HeadSHA != check.HeadSHA {
		changes, err := h.prChangesTarget(ctx, client, verification.request, check.Repository, check.PullRequest, prInfo, newDefaultTipMemo())
		if err != nil {
			return "", err
		}
		if !changes {
			return "", h.completeMixedApplyWithoutPlan(ctx, client, verification, schemaRemovedAfterApplyBlock)
		}
	}
	return prInfo.HeadSHA, nil
}

func (h *Handler) completeMixedApplyWithoutPlan(ctx context.Context, client *ghclient.InstallationClient, verification mixedApplyVerification, block checkBlockReason) error {
	check, apply := verification.check, verification.apply
	prInfo, err := client.FetchPullRequestNoCache(ctx, check.Repository, check.PullRequest)
	if err != nil {
		return err
	}
	if prInfo.HeadSHA != verification.headSHA {
		return errPlanCheckHeadStale
	}
	result := *check
	result.HeadSHA = verification.headSHA
	result.Status = checkStatusCompleted
	result.Conclusion = checkConclusionActionRequired
	result.BlockingReason = block.blockingReason
	result.ErrorMessage = block.message
	_, err = h.service.Storage().Checks().CompleteForApply(ctx, &result, apply)
	return err
}
