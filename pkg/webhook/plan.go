package webhook

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/lint"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// handlePlanCommand handles the "schemabot plan -e <env>" command. A non-empty
// target narrows the plan to that one rollout member of the environment.
func (h *Handler) handlePlanCommand(w http.ResponseWriter, repo string, pr int, environment, databaseName, target string, shards []string, tenant string, installationID int64, deliveryID, requestedBy, commenterAssociation string, commentID int64) {
	ctx, cancel, client, err := h.commandBootstrap(context.Background(), repo, installationID)
	if err != nil {
		h.logger.Error("plan: failed to bootstrap command", "error", err)
		h.writeError(w, http.StatusInternalServerError, "failed to initialize GitHub client")
		return
	}
	defer cancel()

	if h.answerPlanUnregisteredDatabase(repo, pr, installationID, environment, databaseName, tenant, requestedBy) {
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "database not configured handled"})
		return
	}

	blocked, gateErr := h.enforcePRTarget(ctx, client, repo, pr, installationID, action.Plan, environment, requestedBy, false, false)
	if gateErr != nil {
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan target could not be verified"})
		return
	}
	if blocked {
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan blocked by PR target"})
		return
	}

	admission, err := h.admitPRSchemaCommand(ctx, client, repo, pr, prPlanDiscoveryKey{})
	if err != nil {
		h.answerPRSchemaPlanRefusal(w, repo, pr, installationID, environment, requestedBy, err)
		return
	}
	ctx = withPRSchemaAdmission(ctx, admission)

	// Fix checks stuck at "in_progress" from crashed applies
	if err := h.reconcileStaleChecks(ctx, client, repo, pr); err != nil {
		h.logger.Error("failed to reconcile stale status checks", "repo", repo, "pr", pr, "error", err)
		h.postCommandError(repo, pr, installationID, action.Plan, environment, requestedBy, planNotStartedMessage("reconcile the stale status checks on this pull request"))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "status check reconciliation failed"})
		return
	}

	if handled, err := h.handleNoManagedSchemaChangesForCommand(ctx, client, repo, pr, installationID, environment, databaseName, requestedBy, CommandResult{Action: action.Plan, Environment: environment, Database: databaseName, DeliveryID: deliveryID, CommentID: commentID}); err != nil {
		h.logger.Error("failed to check whether plan command needs schema change reconciliation", "repo", repo, "pr", pr, "environment", environment, "database", databaseName, "command", action.Plan, "error", err)
		h.postCommandError(repo, pr, installationID, action.Plan, environment, requestedBy, planReconciliationFailureMessage(err, databaseName))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "schema reconciliation check failed"})
		return
	} else if handled {
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "no managed schema changes handled"})
		return
	}
	ctx = withPlanPublication(ctx)

	ackedEarly := h.acknowledgeCommandEarlyIfOwned(ctx, client, repo, pr, databaseName, tenant, installationID, deliveryID, commentID)

	// Discover config and fetch schema files from PR
	schemaResult, err := h.createManagedSchemaRequestFromPR(ctx, client, repo, pr, environment, databaseName, action.Plan)
	if err != nil {
		if h.silentDiscoveryFailureOnUnscopedFanOut(repo, environment, tenant, err) {
			h.logger.Debug("unscoped fan-out plan resolves to no schema this deployment answers for; staying silent",
				"repo", repo, "pr", pr, "environment", environment, "database", databaseName, "error", err)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "unowned unscoped command skipped"})
			return
		}
		// Answering the failure is acting on the command: the deployment that
		// posts the answer is the one that acknowledges.
		if !ackedEarly {
			h.acknowledgeCommandActPoint(repo, pr, installationID, CommandResult{Tenant: tenant, CommentID: commentID})
		}
		h.answerPlanSchemaRequestError(repo, pr, installationID, environment, databaseName, requestedBy, err)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "schema request error handled"})
		return
	}
	if err := h.attachServerEnvironments(schemaResult, environment); err != nil {
		h.answerPlanSchemaRequestError(repo, pr, installationID, environment, databaseName, requestedBy, err)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "schema request error handled"})
		return
	}
	if !ackedEarly {
		h.acknowledgeCommandActPoint(repo, pr, installationID, CommandResult{Tenant: tenant, CommentID: commentID})
	}

	// Reject if the PR HEAD advanced after discovery loaded schema files.
	// Rendering a plan comment against stale files would mislead the user
	// (and feed directly into apply-confirm against the wrong artifact).
	// Use FetchPullRequestNoCache: the cached FetchPullRequest used by
	// discovery would return the discovery-time HeadSHA, masking the race.
	freshPRInfo, err := client.FetchPullRequestNoCache(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to fetch PR for stale-schema check",
			"repo", repo, "pr", pr, "environment", environment, "database", schemaResult.Database, "head_sha", schemaResult.HeadSHA, "command", action.Plan, "error", err)
		h.postCommandError(repo, pr, installationID, action.Plan, environment, requestedBy, planHeadVerificationFailedMessage(schemaResult.Database))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "PR fetch failed"})
		return
	}
	if rejected := h.assertSchemaStillCurrent(ctx, repo, pr, installationID, schemaResult, freshPRInfo.HeadSHA, environment, requestedBy, action.Plan); rejected {
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan rejected: schema discovery stale"})
		return
	}

	// A user-issued plan reads the resolved database's live schema, so it
	// requires that database's configured principals.
	if h.planForResolvedDatabaseBlocked(ctx, client, repo, pr, installationID, requestedBy, commenterAssociation, schemaResult.Database, environment) {
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan blocked by actor authorization"})
		return
	}

	// An environment-wide plan speaks for every database the PR changes in that
	// environment, so it settles the rows of databases the PR no longer plans
	// the way a push does. It runs before the plan stores its result, so the
	// plan's own fold sees the settled rows.
	if databaseName == "" && environment != "" {
		h.settleStaleChecksForEnvironmentPlan(ctx, repo, pr, installationID, schemaResult.HeadSHA, environment, schemaResult)
	}

	// Build PlanRequest in the format expected by the API service
	deployment := ""
	if resolvedTarget, err := h.service.Config().ResolvePrimaryDatabaseTarget(schemaResult.Database, environment); err != nil {
		h.logger.Warn("plan logs carry no deployment because target resolution failed",
			"repo", repo,
			"pr", pr,
			"database", schemaResult.Database,
			"environment", environment,
			"error", err)
	} else {
		deployment = resolvedTarget.Deployment
	}
	planReq := prPlanRequest(repo, pr, environment, schemaResult)
	planReq.Target = target
	planReq.Shards = shards

	// The databases sharing this one's schema must agree on who owns each
	// table before it plans. A disagreement is in the schema files, not in any
	// one target, so it fails the environment's check even when the plan is
	// narrowed to one target.
	if _, err := h.verifySharedSchemaIgnoreLists(ctx, client, repo, pr, environment, action.Plan, schemaResult, nil); err != nil {
		h.logger.Error("shared schema ignore_tables check failed; the environment's check fails",
			"repo", repo, "pr", pr, "head_sha", schemaResult.HeadSHA, "database", schemaResult.Database, "database_type", schemaResult.Type,
			"deployment", deployment, "environment", environment, "target", target, "error", err)
		h.recordPlanFailuresAndFold(ctx, client, repo, pr, schemaResult.HeadSHA, schemaResult, []string{environment})
		h.postCommandError(repo, pr, installationID, action.Plan, environment, requestedBy, userFacingError(err))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan failed"})
		return
	}

	// Execute plan via the service
	planProto, planResp, planOrder, err := h.executePlanProtoWithTransientRetry(ctx, planReq, repo, pr)
	if _, refused := errors.AsType[*api.PRSchemaAdmissionError](err); refused {
		h.answerPRSchemaPlanRefusal(w, repo, pr, installationID, environment, requestedBy, err)
		return
	}
	if planRefusedByNamespacePlacement(err) {
		h.logger.Warn("plan refused by namespace placement; storing a failing check for the environment",
			"repo", repo, "pr", pr, "database", schemaResult.Database, "deployment", deployment, "environment", environment, "head_sha", schemaResult.HeadSHA, "error", err)
		h.failClosedOnNamespacePlacement(ctx, client, repo, pr, schemaResult, environment)
		h.postCommandError(repo, pr, installationID, action.Plan, environment, requestedBy, userFacingError(err))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan refused by namespace placement"})
		return
	}
	if narrowedPlanFailureLeavesEnvironmentCheck(err, target, shards) {
		// A plan narrowed to one target or to some shards speaks for those
		// alone, so its failure (an unknown target or a refused narrowing
		// included) answers on the comment and leaves the environment's check
		// as its last plan of everything recorded it.
		api.PlanFailureLog(h.logger, err)("narrowed plan failed, so the environment's check is left unchanged",
			"repo", repo, "pr", pr, "head_sha", schemaResult.HeadSHA, "database", schemaResult.Database, "database_type", schemaResult.Type,
			"deployment", deployment, "environment", environment, "target", target, "shards", shards, "error", err)
		h.postPlanCommandError(repo, pr, installationID, environment, requestedBy, schemaResult.Type, err)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan failed"})
		return
	}
	if err != nil {
		api.PlanFailureLog(h.logger, err)("plan execution failed",
			"repo", repo, "pr", pr, "head_sha", schemaResult.HeadSHA, "database", schemaResult.Database, "database_type", schemaResult.Type,
			"deployment", deployment, "environment", environment, "target", target, "error", err)
		userError := userFacingError(err)
		if planRefusedBySourcePolicy(err) {
			// A source the policy refused stores no check state, so its
			// refusal fails only the aggregate. The policy refuses the source
			// for the database, so a plan narrowed to one target fails the
			// aggregate the same way.
			h.postSourcePolicyRefusal(ctx, client, repo, pr, schemaResult.HeadSHA, map[string]string{
				environment: userError,
			})
		} else {
			h.recordPlanFailuresAndFold(ctx, client, repo, pr, schemaResult.HeadSHA, schemaResult, []string{environment})
		}
		h.postPlanCommandError(repo, pr, installationID, environment, requestedBy, schemaResult.Type, err)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan failed"})
		return
	}

	h.annotatePlanRunningApply(ctx, planReq, planResp)
	if planNarrowed(planResp) {
		h.postNarrowedPlan(ctx, client, w, repo, pr, installationID, schemaResult, planResp, environment, databaseName, target, tenant, requestedBy)
		return
	}

	// Roll up every deployment's diff against the primary plan so drift on a
	// non-primary deployment fails the check closed at review time.
	drift, driftPreview := h.reviewTimeDrift(ctx, planReq, planProto, planResp, repo, pr)
	drift.planOrder = planOrder
	if drift.admissionErr != nil {
		h.answerPRSchemaPlanRefusal(w, repo, pr, installationID, environment, requestedBy, drift.admissionErr)
		return
	}

	// Build plan comment data
	commentData := h.planCommentData(schemaResult, planResp, driftPreview, environment, tenant, requestedBy)
	commentData.BaseSchema = h.planBaseSchema(ctx, client, repo, pr, schemaResult, environment)
	commentData.ScopedDatabase = databaseName
	commentData.DeploymentDrift = driftPreview
	h.annotateMemberApplyRefusal(ctx, &commentData, planResp, environment, drift, repo, pr)
	h.annotateAttributedChanges(ctx, client, &commentData, planResp, driftPreview, repo, pr, environment)
	h.annotatePlanFreezes(ctx, &commentData, planResp, schemaResult.Database, environment, false, repo, pr)
	if commentData.OffersApply() {
		commentData.ApplyAuthorization = h.applyAuthorizationForPlanComment(ctx, client, repo, pr, schemaResult.Database, requestedBy)
	}

	// Store per-database check record and update aggregate
	headSHA, recoveredApplyOwnedCheckState, checkErr := h.storeManualPlanCheckRecord(ctx, client, repo, pr, schemaResult, planResp, environment, drift)
	switch {
	case errors.Is(checkErr, errPRClosed):
		h.logger.Info("plan comment posted without stored check state because the PR is closed",
			"repo", repo, "pr", pr, "database", schemaResult.Database, "deployment", deployment, "environment", environment)
	case checkErr != nil:
		h.logger.Error("failed to store plan check record", "repo", repo, "pr", pr, "database", schemaResult.Database, "deployment", deployment, "environment", environment, "error", checkErr)
	}
	commentData.RecoveredApplyOwnedCheckState = recoveredApplyOwnedCheckState

	// Post plan comment
	h.postTrackedPlanComment(repo, pr, installationID, planCommentSlot{
		Database:     schemaResult.Database,
		DatabaseType: schemaResult.Type,
		Environments: []string{environment},
		HeadSHA:      schemaResult.HeadSHA,
		UpToDate: planCommentUpToDate(templates.MultiEnvPlanCommentData{
			Environments: []string{environment},
			Plans:        map[string]*templates.PlanCommentData{environment: &commentData},
		}, drift.work.pending > 0),
		BaseSchemaNotice: commentData.BaseSchema.HasNotice(),
		PlanIDs:          []string{commentData.PlanID},
	}, templates.RenderPlanComment(commentData))

	// When drift blocked the check, or any rollout member has work (the primary
	// included), but the record could not be persisted, the aggregate must not be recomputed from
	// stale (possibly passing) stored rows. Post a failing aggregate from the
	// in-memory result so the gate still blocks closed. This is best-effort
	// visibility: with the per-database row unstored, a later recompute has no
	// durable row to read, so the store error is logged above and not treated as
	// a safe update.
	//
	// A closed PR is the exception: close cleanup removed its check state and
	// nothing will remove it again, so neither the fallback nor the fold runs.
	switch {
	case errors.Is(checkErr, errPRClosed):
		h.logger.Info("aggregate check left alone because the PR is closed; close cleanup removed its check state",
			"repo", repo, "pr", pr, "database", schemaResult.Database, "environment", environment, "head_sha", schemaResult.HeadSHA)
	case checkErr != nil && rolloutStillPending(drift):
		h.failClosedOnUnstoredRollout(ctx, client, repo, pr, schemaResult.HeadSHA, environment, drift)
	case headSHA != "":
		h.settleLeftBehindChecksBeforeFold(ctx, client, repo, pr, headSHA, schemaResult.Database, schemaResult.Type)
		h.foldAggregateWithCatchUp(ctx, client, planFold{repo: repo, pr: pr, headSHA: headSHA, path: planFoldPathManualPlan,
			environment: environment, database: schemaResult.Database})
	}

	h.writeJSON(w, http.StatusOK, map[string]string{
		"message": "plan generated successfully",
		"plan_id": planResp.PlanID,
	})
}

// postNarrowedPlan posts the comment for a plan narrowed to one rollout member
// with --target, or to some shards with --shard. The plan covers that member
// or those shards alone, so it says nothing about
// whether the environment as a whole matches the PR: it records no stored
// check state and does not recompute the aggregate, leaving the check exactly
// where the last rollout-wide plan or apply put it (MG-12). Review-time drift
// is not rolled up either, because the rollup compares every deployment to the
// rollout's primary member and this plan is not of the primary.
func (h *Handler) postNarrowedPlan(ctx context.Context, client *ghclient.InstallationClient, w http.ResponseWriter, repo string, pr int, installationID int64, schemaResult *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment, databaseName, target, tenant, requestedBy string) {
	h.logger.Info("narrowed plan posted; stored check state and the aggregate check are left unchanged",
		"repo", repo, "pr", pr, "database", schemaResult.Database, "environment", environment,
		"target", target, "narrowed_to", planResp.NarrowedTo, "narrowed_to_shards", planResp.NarrowedToShards,
		"plan_id", planResp.PlanID, "head_sha", schemaResult.HeadSHA)
	commentData := h.planCommentData(schemaResult, planResp, nil, environment, tenant, requestedBy)
	commentData.BaseSchema = h.planBaseSchema(ctx, client, repo, pr, schemaResult, environment)
	commentData.ScopedDatabase = databaseName
	narrowPlanComment(&commentData, planResp, target)
	h.annotateAttributedChanges(ctx, client, &commentData, planResp, nil, repo, pr, environment)
	h.annotatePlanFreezes(ctx, &commentData, planResp, schemaResult.Database, environment, planResp.NarrowedTo != "", repo, pr)
	if commentData.OffersApply() {
		commentData.ApplyAuthorization = h.applyAuthorizationForPlanComment(ctx, client, repo, pr, schemaResult.Database, requestedBy)
	}
	h.postTrackedPlanComment(repo, pr, installationID, planCommentSlot{
		Database:         schemaResult.Database,
		DatabaseType:     schemaResult.Type,
		Environments:     []string{environment},
		HeadSHA:          schemaResult.HeadSHA,
		BaseSchemaNotice: commentData.BaseSchema.HasNotice(),
		PlanIDs:          []string{commentData.PlanID},
	}, templates.RenderPlanComment(commentData))
	h.writeJSON(w, http.StatusOK, map[string]string{
		"message": "plan generated successfully",
		"plan_id": planResp.PlanID,
	})
}

// planRefusedByNamespacePlacement reports whether an environment's plan was
// refused for a reason its namespace placement owns: the targets entries and
// the schema files disagree on where a namespace lives, or the plan proposed
// dropping tables in a namespace the target's entry does not select (or those
// drops could not be checked). Each reproduces on every plan until the server
// config, the schema files or the planning deployment changes, not when the PR
// head moves, and leaves the environment with no plan to fold. So its stored
// check must fail closed rather than keep an older passing row a later fold
// would read (MG-12).
func planRefusedByNamespacePlacement(err error) bool {
	if api.NamespacePlacementRefused(err) {
		return true
	}
	return api.UnselectedTableDropRefused(err)
}

// failClosedOnNamespacePlacement fails one environment's check closed after
// namespace placement refused its plan. The refusal is stored as the
// environment's check row, so a later fold from stored check state, from any
// plan of any environment, reads it rather than an older passing row (MG-12).
// A row that cannot be stored is posted as a failing aggregate carrying the
// placement block instead, so no later fold reads an older passing row in the
// refusal's place; that block lifts when the check is re-run or a new commit
// re-plans every environment (namespacePlacementUnstoredSummary).
func (h *Handler) failClosedOnNamespacePlacement(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schemaResult *ghclient.SchemaRequestResult, environment string) {
	headSHA, err := h.storeNamespacePlacementCheck(ctx, client, repo, pr, schemaResult, environment)
	if errors.Is(err, errPRClosed) {
		h.logger.Info("namespace placement refusal stored no check state because the PR is closed; the aggregate check is left alone",
			"repo", repo, "pr", pr, "environment", environment, "database", schemaResult.Database, "head_sha", schemaResult.HeadSHA)
		return
	}
	if err != nil {
		h.logger.Error("failed to store namespace placement check record; posting a failing aggregate carrying the placement block instead, which holds the gate closed until the check is re-run or a commit is pushed",
			"repo", repo, "pr", pr, "environment", environment, "database", schemaResult.Database, "head_sha", schemaResult.HeadSHA, "error", err)
		h.postFailingAggregatesWithBlock(ctx, client, repo, pr, schemaResult.HeadSHA,
			map[string]string{environment: namespacePlacementUnstoredSummary}, namespacePlacementRefusedBlock)
		return
	}
	h.settleLeftBehindChecksBeforeFold(ctx, client, repo, pr, headSHA, schemaResult.Database, schemaResult.Type)
	h.foldAggregateWithCatchUp(ctx, client, planFold{repo: repo, pr: pr, headSHA: headSHA, path: planFoldPathNamespacePlacement,
		environment: environment, database: schemaResult.Database})
}

// planRefusedBySourcePolicy reports whether server-side source policy refused
// the plan because the pull request's repository or schema directory is not
// authorized for the database. Such a refusal stores no check state: a row
// written for it would record state for the database on behalf of a source
// the policy refused, so the failing aggregate alone answers for it, carrying
// a block no fold replaces (postSourcePolicyRefusal).
func planRefusedBySourcePolicy(err error) bool {
	_, ok := errors.AsType[*api.SourcePolicyError](err)
	return ok
}

// narrowedPlanFailureLeavesEnvironmentCheck reports whether a failed plan was
// narrowed to one target or to some shards and failed for those alone, so the
// environment's check stays as its last plan of everything recorded it. A
// source policy refusal is not such a failure: the policy refuses the pull
// request's source for the database, whichever target or shards the plan
// named.
func narrowedPlanFailureLeavesEnvironmentCheck(err error, target string, shards []string) bool {
	if err == nil || (target == "" && len(shards) == 0) {
		return false
	}
	return !planRefusedBySourcePolicy(err)
}

// sourcePolicyRefusalHoldingEachFailure returns the source policy refusal the
// aggregate of each failed environment shows, keyed by environment. failures
// holds what the plan comment shows for each one, and refused names those the
// policy refused. A refused environment shows its own refusal. An environment
// that failed some other way is held by the same block without being refused,
// so it shows the refusal of the first refused environment in plan order, and
// its own failure stays on the plan comment. A deployment that publishes one
// aggregate for every environment then names a refusal whichever environment
// it reads, and never a failure the source policy did not cause.
func sourcePolicyRefusalHoldingEachFailure(planOrder []string, failures map[string]string, refused map[string]bool) map[string]string {
	holding := ""
	for _, env := range planOrder {
		if refused[env] {
			holding = failures[env]
			break
		}
	}
	refusals := make(map[string]string, len(failures))
	for env, failure := range failures {
		if refused[env] {
			refusals[env] = failure
		} else {
			refusals[env] = holding
		}
	}
	return refusals
}

// postSourcePolicyRefusal posts the failing aggregate for environments whose
// plan the database's source policy refused, keyed by environment with the
// refusal the plan comment shows. With no row stored for the refused source, a
// fold from stored check state would read the environment's earlier row, which
// can be a success on this same head. So the aggregate carries
// sourcePolicyRefusedBlock, which no fold replaces: it lifts only when a re-run
// of the check or a new commit re-verifies the PR and re-plans every
// environment. The summary names that step ahead of the refusal: a Check Run
// summary is clamped to a fixed length, and the refusal's length follows the
// schema directory it names.
func (h *Handler) postSourcePolicyRefusal(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, refusals map[string]string) {
	summaries := make(map[string]string, len(refusals))
	for env, refusal := range refusals {
		summaries[env] = sourcePolicyRefusedBlock.message + " Refusal: " + refusal
	}
	targets, unpublished := h.sourcePolicyRefusalAggregateTargets(repo, refusals)
	if len(unpublished) > 0 {
		h.logger.Warn("source policy refused a plan of environments this deployment publishes no aggregate for; no aggregate is posted for them",
			"repo", repo, "pr", pr, "head_sha", headSHA, "environments", unpublished)
	}
	if len(unpublished) == len(refusals) {
		return
	}
	if !h.postFailingAggregateTargetsWithBlock(ctx, client, repo, pr, headSHA, targets, summaries, sourcePolicyRefusedBlock) {
		h.logger.Warn("source policy refusal block is not in place on every aggregate; each such aggregate keeps the state it last stored, and a later fold reads the refused environment's earlier stored row",
			"repo", repo, "pr", pr, "head_sha", headSHA, "environments", slices.Sorted(maps.Keys(refusals)))
		return
	}
	h.logger.Info("failing aggregate posted with the source policy refusal block; no fold replaces it until a re-run of the check or a new commit re-plans every environment",
		"repo", repo, "pr", pr, "head_sha", headSHA, "environments", slices.Sorted(maps.Keys(refusals)))
}

// sourcePolicyRefusalAggregateTargets returns the aggregates a source policy
// refusal fails: the repository's own aggregates, and the aggregate of every
// refused environment this deployment publishes that those leave out. A
// database that stops authorizing the repository can take its environment out
// of the repository's aggregates while that environment's aggregate from an
// earlier plan still stands on the head, so the refusal fails it by name. The
// block on it lifts like any other once the policy authorizes the repository
// again and the environment is back among its aggregates.
//
// unpublished lists the refused environments that get no aggregate because
// they are outside this deployment's allowed environments.
func (h *Handler) sourcePolicyRefusalAggregateTargets(repo string, refusals map[string]string) (targets []aggregateCheckTarget, unpublished []string) {
	targets = h.aggregateCheckTargetsForRepo(repo)
	config, ok := h.serverConfig()
	if !ok || len(config.AllowedEnvironments) == 0 {
		return targets, nil
	}
	covered := make(map[string]bool, len(targets))
	for _, target := range targets {
		covered[target.environment] = true
	}
	base := h.aggregateCheckNameForRepo(repo)
	for _, env := range slices.Sorted(maps.Keys(refusals)) {
		switch {
		case covered[env]:
			// Already one of the repository's own aggregates.
		case config.IsEnvironmentAllowed(env):
			targets = append(targets, aggregateCheckTarget{
				name:        aggregateCheckNameForEnv(base, env),
				environment: env,
			})
		default:
			unpublished = append(unpublished, env)
		}
	}
	return targets, unpublished
}

// recordPlanFailuresAndFold stores a failing check row for each environment
// whose plan could not be produced at all, then folds the aggregate from
// stored check state. Without the row the fold reads only the environments
// that did plan, or the environment's earlier passing row, and can pass over a
// plan that failed (MG-2). A failure stored check state does not hold is
// invisible to the fold, so its failing aggregate is posted first, carrying a
// block every fold leaves in place: neither this fold nor one from a later
// plan publishes success over it. Should the block itself not be stored, the
// fold is skipped rather than allowed to publish. schema names the database
// and head SHA every listed environment shares, and headSHA is the commit the
// aggregate is folded for.
func (h *Handler) recordPlanFailuresAndFold(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA string, schema *ghclient.SchemaRequestResult, planFailedEnvironments []string) {
	planFailedUnstored := map[string]string{}
	for _, env := range planFailedEnvironments {
		_, checkErr := h.storePlanFailedCheck(ctx, client, repo, pr, schema, env)
		if errors.Is(checkErr, errPRClosed) {
			h.logger.Info("plan failure stored no check state because the PR is closed; the aggregate check is left alone",
				"repo", repo, "pr", pr, "head_sha", schema.HeadSHA, "database", schema.Database, "database_type", schema.Type,
				"environment", env)
			return
		}
		if checkErr != nil {
			h.logger.Error("failed to store failing check record for an environment that could not plan; posting a blocked failing aggregate before the fold instead",
				"repo", repo, "pr", pr, "head_sha", schema.HeadSHA, "database", schema.Database, "database_type", schema.Type,
				"environment", env, "error", checkErr)
			planFailedUnstored[env] = planFailedUnstoredSummary
			continue
		}
		h.logger.Info("failing check record written for an environment that could not plan; the aggregate is folded from stored check state next",
			"repo", repo, "pr", pr, "head_sha", schema.HeadSHA, "database", schema.Database, "database_type", schema.Type,
			"environment", env)
	}
	foldSeesEveryFailure := true
	if len(planFailedUnstored) > 0 {
		foldSeesEveryFailure = h.postFailingAggregatesWithBlock(ctx, client, repo, pr, headSHA, planFailedUnstored, planFailedUnrecordedBlock)
	}
	h.settleLeftBehindChecksBeforeFold(ctx, client, repo, pr, headSHA, schema.Database, schema.Type)
	if foldSeesEveryFailure {
		h.foldAggregateWithCatchUp(ctx, client, planFold{repo: repo, pr: pr, headSHA: headSHA, path: planFoldPathPlanFailures,
			environment: strings.Join(planFailedEnvironments, ","), database: schema.Database})
	} else {
		h.logger.Error("aggregate not folded: an environment's plan failure is recorded neither on its check row nor as an aggregate block, so a fold could pass without it; the aggregate check keeps its prior state until the check is re-run or a commit is pushed",
			"repo", repo, "pr", pr, "head_sha", headSHA, "database_type", schema.Type,
			"database", schema.Database, "environments", slices.Sorted(maps.Keys(planFailedUnstored)))
	}
}

// planForResolvedDatabaseBlocked enforces actor authorization once a
// user-issued plan has resolved which database it targets. A plan reads the
// database's live schema, so it requires the same configured principals as
// the mutating commands — the database's operator teams/users and the
// instance admins. A plan that resolves no managed database (the stuck-check
// rescue on a PR with no schema changes) never reaches this gate, and databases
// not configured on this deployment defer to the downstream ownership
// handling so fan-out deployments stay silent. On a PR from a fork whose
// author is not trusted, the commenter must be an owner, member, or
// collaborator (enforceTrustedForkPlan), whether or not
// PR command authorization is on. commenterAssociation is the comment's
// author_association. When blocked, the gate that blocked has already posted
// the rejection comment.
func (h *Handler) planForResolvedDatabaseBlocked(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, requestedBy, commenterAssociation, databaseName, environment string) bool {
	if databaseName == "" {
		h.logger.Debug("plan resolved no database; no authorization gate", "repo", repo, "pr", pr)
		return false
	}
	dbConfig := h.service.Config().Database(databaseName)
	if dbConfig == nil {
		h.logger.Debug("plan database is not configured on this deployment; deferring to downstream ownership handling",
			"repo", repo, "pr", pr, "database", databaseName)
		return false
	}
	if h.enforceTrustedForkPlan(ctx, client, repo, pr, installationID, environment, databaseName, requestedBy, commenterAssociation) {
		return true
	}
	authzClient, err := h.actorAuthorizationClient(repo, pr, installationID, requestedBy, databaseName, environment, action.Plan, false)
	if err != nil {
		// The plan handler is not a durable core, so there is no driver to
		// classify the cause; the gate has already logged the failure and
		// posted the authorization-unavailable comment, and the plan is
		// blocked (fail closed).
		return true
	}
	// An App's authority is exactly its command_apps entries whether or not
	// PR command authorization is on, so an App's plan is gated either way;
	// the gate decides it from config alone, without a GitHub client.
	if authzClient == nil && !isAppLogin(requestedBy) {
		h.logger.Debug("PR command authorization disabled; plan proceeds ungated",
			"repo", repo, "pr", pr, "database", databaseName, "requested_by", requestedBy)
		return false
	}
	// The plan handler is not a durable core, so an authorization evaluation
	// failure blocks the plan the same as a merit denial (fail closed); the
	// gate has already logged and posted the distinction.
	blocked, authErr := h.enforcePRCommandActorAuthorization(ctx, authzClient, repo, pr, installationID, requestedBy, databaseName, dbConfig.Type, environment, action.Plan, CommandResult{Action: action.Plan})
	return authErr != nil || blocked
}

// handleMultiEnvPlan runs plan for all configured environments and posts a single combined comment.
// When isAutoPlan is true and there is genuinely nothing to show, the comment is skipped to reduce
// PR noise — which is narrower than "no environment has changes": a rollout still converging plans
// no changes for the target that was reviewed and is not a no-op for the fleet.
// The skip only holds while no plan comment from a prior head is visible: once
// the PR shows a plan answer, the no-changes comment posts and supersedes it.
// commentID is the command comment to acknowledge once discovery commits this
// deployment to acting; auto-plans pass zero (no comment to acknowledge).
// commandScopeDatabases is how many databases a bare command offered by this
// comment would reach, which decides whether its commands have to name theirs;
// only an auto-plan reads it. unmanagedSchema lists the schema configs the PR
// also changes that this environment-scoped deployment does not manage; the
// comment names them, and posts even when it has no plan to show.
func (h *Handler) handleMultiEnvPlan(repo string, pr int, databaseName, tenant string, installationID int64, requestedBy, commenterAssociation string, isAutoPlan bool, commandScopeDatabases int, postPlanComment bool, commentID int64, unmanagedSchema []templates.UnmanagedSchemaConfigNoticeData, queued prSchemaAdmission) {
	ctx, cancel, client, err := h.commandBootstrap(context.Background(), repo, installationID)
	if err != nil {
		h.logger.Error("multi-env plan: failed to bootstrap command", "error", err)
		return
	}
	defer cancel()

	// The registry gate reads databaseName as the command's -d value. An
	// auto-plan passes the database discovered from the PR instead, and its
	// answer for an unconfigured database is the failing aggregate the
	// multi-environment setup below posts, which is what tells branch
	// protection the plan cannot succeed.
	if !isAutoPlan && h.answerPlanUnregisteredDatabase(repo, pr, installationID, "", databaseName, tenant, requestedBy) {
		return
	}

	blocked, gateErr := h.enforcePRTarget(ctx, client, repo, pr, installationID, action.Plan, "", requestedBy, isAutoPlan, false)
	if gateErr != nil {
		return
	}
	if blocked {
		return
	}

	admission, err := h.admitPRSchemaCommand(ctx, client, repo, pr, queued.key)
	if err != nil {
		if !isAutoPlan || !isPRSchemaRefusal(err) {
			h.answerPRSchemaPlanRefusal(nil, repo, pr, installationID, "", requestedBy, err)
		}
		return
	}
	if queued.client != nil && (queued.compareTip != admission.compareTip || (queued.exception != "" && queued.exception != admission.exception)) {
		return
	}
	ctx = withPRSchemaAdmission(ctx, admission)

	// Fix checks stuck at "in_progress" from crashed applies
	if err := h.reconcileStaleChecks(ctx, client, repo, pr); err != nil {
		h.logger.Error("failed to reconcile stale status checks", "repo", repo, "pr", pr, "error", err)
		h.postCommandError(repo, pr, installationID, action.Plan, "", requestedBy, planNotStartedMessage("reconcile the stale status checks on this pull request"))
		return
	}

	// A user-issued plan on a PR with no managed schema changes converges the
	// checks (or explains apply-owned state) instead of searching the whole
	// repo for a config. Auto-plan skips this: it is only dispatched for
	// configs already discovered from the PR's changed files.
	if !isAutoPlan {
		if handled, err := h.handleNoManagedSchemaChangesForCommand(ctx, client, repo, pr, installationID, "", databaseName, requestedBy, CommandResult{Action: action.Plan, CommentID: commentID}); err != nil {
			h.logger.Error("failed to check whether plan command needs schema change reconciliation", "repo", repo, "pr", pr, "database", databaseName, "command", action.Plan, "error", err)
			h.postCommandError(repo, pr, installationID, action.Plan, "", requestedBy, planReconciliationFailureMessage(err, databaseName))
			return
		} else if handled {
			return
		}
	}
	ctx = withPlanPublication(ctx)

	// Find config to get the database identity. Environments are server-owned.
	var schemaDatabase string
	var schemaConfig *ghclient.SchemabotConfig
	var schemaConfigDir string
	if databaseName != "" {
		config, configDir, findErr := client.FindConfigByDatabaseName(ctx, repo, pr, databaseName)
		if findErr != nil {
			if h.silentDiscoveryFailureOnUnscopedFanOut(repo, "", tenant, findErr) {
				h.logger.Debug("unscoped fan-out plan targets a database not found by this deployment's discovery; staying silent",
					"repo", repo, "pr", pr, "database", databaseName, "error", findErr)
				return
			}
			h.acknowledgeCommandActPoint(repo, pr, installationID, CommandResult{Tenant: tenant, CommentID: commentID})
			h.answerPlanSchemaRequestError(repo, pr, installationID, "", databaseName, requestedBy, findErr)
			return
		}
		if !h.configPathManagedByRepo(ctx, repo, pr, "", config, configDir, action.Plan) {
			unownedErr := h.unownedDiscoveredConfigError(repo, config, configDir)
			if h.silentDiscoveryFailureOnUnscopedFanOut(repo, "", tenant, unownedErr) {
				h.logger.Debug("unscoped fan-out plan touches no schema this deployment owns; staying silent",
					"repo", repo, "pr", pr, "database", databaseName, "error", unownedErr)
				return
			}
			h.acknowledgeCommandActPoint(repo, pr, installationID, CommandResult{Tenant: tenant, CommentID: commentID})
			h.answerPlanSchemaRequestError(repo, pr, installationID, "", databaseName, requestedBy, unownedErr)
			return
		}
		schemaDatabase = config.Database
		schemaConfig, schemaConfigDir = config, configDir
	} else {
		config, configDir, findErr := h.resolveUnscopedManagedConfig(ctx, client, repo, pr, "", action.Plan)
		if findErr != nil {
			if h.silentDiscoveryFailureOnUnscopedFanOut(repo, "", tenant, findErr) {
				h.logger.Debug("unscoped fan-out plan touches no schema this deployment owns; staying silent",
					"repo", repo, "pr", pr, "error", findErr)
				return
			}
			// Answering the failure is acting on the command: the deployment
			// that posts the answer is the one that acknowledges.
			h.acknowledgeCommandActPoint(repo, pr, installationID, CommandResult{Tenant: tenant, CommentID: commentID})
			h.answerPlanSchemaRequestError(repo, pr, installationID, "", databaseName, requestedBy, findErr)
			return
		}
		schemaDatabase = config.Database
		schemaConfig, schemaConfigDir = config, configDir
	}
	// A listen-only repository is there to measure what serving it would cost.
	// Its databases are usually not registered in the deployment that listens
	// to it, so the plan would end at the registry lookup below, before the
	// schema reads that make up most of a plan's GitHub cost. Read those inputs
	// instead of planning.
	if isAutoPlan && h.isRepoListenOnly(repo) && h.service.Config().Database(schemaDatabase) == nil {
		h.readListenOnlyPlanInputs(ctx, client, repo, pr, schemaConfig, schemaConfigDir)
		return
	}
	// A user-issued plan reads the resolved database's live schema, so it
	// requires that database's configured principals. Auto-plans are
	// system-triggered with no actor to authorize.
	if !isAutoPlan && h.planForResolvedDatabaseBlocked(ctx, client, repo, pr, installationID, requestedBy, commenterAssociation, schemaDatabase, "") {
		return
	}

	configuredEnvironments, envErr := h.configuredDatabaseEnvironments(schemaDatabase)
	if envErr != nil {
		if isAutoPlan {
			h.postFailingAggregateForMultiEnvSetupError(ctx, client, repo, pr, schemaDatabase, envErr)
		}
		h.answerPlanSchemaRequestError(repo, pr, installationID, "", databaseName, requestedBy, envErr)
		return
	}
	environments, envErr := h.allowedDatabaseEnvironments(schemaDatabase)
	if envErr != nil {
		if isAutoPlan {
			h.postFailingAggregateForMultiEnvSetupError(ctx, client, repo, pr, schemaDatabase, envErr)
		}
		h.answerPlanSchemaRequestError(repo, pr, installationID, "", databaseName, requestedBy, envErr)
		return
	}
	// Ownership is only fully decided once the discovered database resolves in
	// this deployment's registry: config discovery alone can pass on a repo with
	// no schema-dir allowlist even when the database belongs to another
	// deployment, and acknowledging there would promise work a fan-out silent
	// skip never does. The registry lookups above are in-memory, so the
	// acknowledgment is still immediate.
	h.acknowledgeCommandActPoint(repo, pr, installationID, CommandResult{Tenant: tenant, CommentID: commentID})
	configuredEnvironments = append([]string(nil), configuredEnvironments...)
	allowedEnvironments := append([]string(nil), h.service.Config().AllowedEnvironments...)

	if len(environments) == 0 && len(configuredEnvironments) > 0 {
		prInfo, err := client.FetchPullRequest(ctx, repo, pr)
		if err != nil {
			h.logger.Error("failed to fetch PR for environment with no local work", "repo", repo, "pr", pr, "error", err)
			return
		}
		h.logger.Info("database has no environments served by this deployment; refreshing aggregate scope",
			"repo", repo, "pr", pr, "head_sha", prInfo.HeadSHA, "database", schemaDatabase)
		h.updateAggregateCheck(ctx, client, repo, pr, prInfo.HeadSHA)
		return
	}
	if len(environments) == 0 {
		prInfo, err := client.FetchPullRequest(ctx, repo, pr)
		if err != nil {
			h.logger.Error("failed to fetch PR for no allowed configured environments failure",
				"repo", repo, "pr", pr, "error", err)
			return
		}

		block := noAllowedConfiguredEnvironmentsBlock
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  "schema_config_environment_validation",
			Repository: repo,
			Status:     "error",
		})
		h.logger.Warn("schema changes found but no configured environments are allowed",
			"repo", repo, "pr", pr, "head_sha", prInfo.HeadSHA,
			"blocking_reason", block.blockingReason,
			"configured_environments", configuredEnvironments,
			"allowed_environments", allowedEnvironments)
		h.postFailingAggregatesWithBlock(ctx, client, repo, pr, prInfo.HeadSHA,
			h.aggregateMessagesForAllEnvironments(block.message), block)
		return
	}

	// Collect plans for all environments
	var headSHA string
	// Environments whose drift-blocking check record could not be persisted, kept
	// so a failing aggregate can be posted from the in-memory drift result rather
	// than letting the post-loop aggregate recompute from stale stored rows.
	driftBlockUnstored := map[string]string{}
	// Environments whose check record could not be persisted while some rollout
	// member, the primary included, has work (MG-12), kept for the same reason.
	pendingWorkUnstored := map[string]string{}
	// Environments whose namespace placement refusal could not be persisted,
	// kept for the same reason and posted under the placement block's reason.
	placementBlockUnstored := map[string]string{}
	// Environments whose plan could not be produced at all, in plan order. Each
	// gets a failing stored check row once the loop knows the head SHA, so the
	// aggregate fold cannot pass on the environments that did plan, or on an
	// earlier passing row of the environment that failed.
	var planFailedEnvironments []string
	// Environments whose plan source policy refused. When every environment
	// fails and any of them was refused, no environment stores a check row: a
	// source the policy refused records no check state, the others failed
	// before their source was authorized, and the failing aggregate alone
	// answers for all of them.
	sourcePolicyRefused := map[string]bool{}
	// Whether any environment's rollout round found a member with work. The
	// primary's plan alone cannot say, so auto-plan reads this before skipping
	// its comment.
	rolloutHasWork := false
	// Whether the PR was found closed when an environment went to store its
	// check state. Close cleanup removed the PR's check state and nothing will
	// remove it again, so a closed PR gets its plan comment but no aggregate
	// fold and no fallback failing aggregate.
	prClosed := false
	multiEnvData := templates.MultiEnvPlanCommentData{
		RequestedBy:    requestedBy,
		Tenant:         tenant,
		ScopedDatabase: planCommentDatabaseFlag(databaseName, schemaDatabase, isAutoPlan, commandScopeDatabases),
		AgentHint:      h.agentHint(),
		Environments:   environments,
		Plans:          make(map[string]*templates.PlanCommentData),
		Errors:         make(map[string]string),
		PlanProblems:   make(map[string]templates.RefusedStatements),
	}
	if len(unmanagedSchema) > 0 {
		multiEnvData.UnmanagedSchema = unmanagedSchema
		multiEnvData.UnmanagedEnvironments = h.service.Config().OrderedEnvironments(allowedEnvironments)
	}
	// planFailed records an environment whose plan could not be produced: its
	// error goes on the comment and the environment gets a failing row. Every
	// such failure goes through here, so none can reach the comment without
	// also reaching the gate.
	planFailed := func(env string, err error) {
		multiEnvData.Errors[env] = userFacingError(err)
		if problems, omitted := api.PlanRefusalProblems(err); len(problems) > 0 {
			multiEnvData.PlanProblems[env] = templates.RefusedStatements{Problems: problems, Omitted: omitted}
		}
		planFailedEnvironments = append(planFailedEnvironments, env)
		if planRefusedBySourcePolicy(err) {
			sourcePolicyRefused[env] = true
		}
	}

	// plannedSchemas are the environments whose plan reaches the comment, so
	// their base-schema freshness is checked together once every one has planned.
	plannedSchemas := map[string]*ghclient.SchemaRequestResult{}
	sharedSchemaPeers := newSharedSchemaPeerConfigs()
	for _, env := range environments {
		schemaResult, err := h.createManagedSchemaRequestFromPR(ctx, client, repo, pr, env, databaseName, action.Plan)
		if err != nil {
			h.logger.Error("schema request failed", "repo", repo, "pr", pr, "env", env, "error", err)
			planFailed(env, err)
			continue
		}
		if err := h.attachServerEnvironments(schemaResult, env); err != nil {
			h.logger.Error("schema environment validation failed", "repo", repo, "pr", pr, "env", env, "error", err)
			planFailed(env, err)
			continue
		}

		// Set database/type from first successful result
		if multiEnvData.Database == "" {
			multiEnvData.Database = schemaResult.Database
			multiEnvData.HeadSHA = schemaResult.HeadSHA
			multiEnvData.Repository = schemaResult.Repository
			multiEnvData.DatabaseType = schemaResult.Type
			multiEnvData.IsMySQL = schemaResult.Type == "mysql"

			// Stale-schema gate for user-triggered `schemabot plan` only.
			// Auto-plan from pull_request webhooks is covered by the next
			// synchronize delivery superseding any stale comment; gating it
			// here is out of scope. All per-env schemaResults share the same
			// HeadSHA (cached FetchPullRequest within this delivery), so one
			// check on the first successful result covers every env.
			if !isAutoPlan {
				freshPRInfo, prErr := client.FetchPullRequestNoCache(ctx, repo, pr)
				if prErr != nil {
					h.logger.Error("failed to fetch PR for stale-schema check",
						"repo", repo, "pr", pr, "environment", env, "database", schemaResult.Database, "head_sha", schemaResult.HeadSHA, "command", action.Plan, "error", prErr)
					h.postCommandError(repo, pr, installationID, action.Plan, "", requestedBy, planHeadVerificationFailedMessage(schemaResult.Database))
					return
				}
				if rejected := h.assertSchemaStillCurrent(ctx, repo, pr, installationID, schemaResult, freshPRInfo.HeadSHA, env, requestedBy, action.Plan); rejected {
					return
				}
			}
		}

		planReq := prPlanRequest(repo, pr, env, schemaResult)

		if _, err := h.verifySharedSchemaIgnoreLists(ctx, client, repo, pr, env, action.Plan, schemaResult, sharedSchemaPeers); err != nil {
			h.logger.Error("shared schema ignore_tables check failed; the environment's plan fails", "repo", repo, "pr", pr, "env", env, "database", schemaResult.Database, "head_sha", schemaResult.HeadSHA, "error", err)
			planFailed(env, err)
			continue
		}

		planProto, planResp, planOrder, err := h.executePlanProtoWithTransientRetry(ctx, planReq, repo, pr)
		if _, refused := errors.AsType[*api.PRSchemaAdmissionError](err); refused {
			if !isAutoPlan || !isPRSchemaRefusal(err) {
				h.answerPRSchemaPlanRefusal(nil, repo, pr, installationID, env, requestedBy, err)
			}
			return
		}
		if planRefusedByNamespacePlacement(err) {
			h.logger.Warn("plan refused by namespace placement; storing a failing check for the environment",
				"repo", repo, "pr", pr, "env", env, "database", schemaResult.Database, "head_sha", schemaResult.HeadSHA, "error", err)
			multiEnvData.Errors[env] = userFacingError(err)
			sha, checkErr := h.storeNamespacePlacementCheck(ctx, client, repo, pr, schemaResult, env)
			if errors.Is(checkErr, errPRClosed) {
				h.logger.Info("namespace placement refusal stored no check state because the PR is closed; its check state is not recreated",
					"repo", repo, "pr", pr, "env", env, "database", schemaResult.Database, "head_sha", schemaResult.HeadSHA)
				prClosed = true
				continue
			}
			if checkErr != nil {
				h.logger.Error("failed to store namespace placement check record; posting a failing aggregate carrying the placement block instead, which holds the gate closed until the check is re-run or a commit is pushed",
					"repo", repo, "pr", pr, "env", env, "database", schemaResult.Database, "head_sha", schemaResult.HeadSHA, "error", checkErr)
				placementBlockUnstored[env] = namespacePlacementUnstoredSummary
			}
			if sha != "" {
				headSHA = sha
			}
			continue
		}
		if err != nil {
			api.PlanFailureLog(h.logger, err)("plan execution failed", "repo", repo, "pr", pr, "env", env, "error", err)
			planFailed(env, err)
			continue
		}

		h.annotatePlanRunningApply(ctx, planReq, planResp)
		// Roll up every deployment's diff against the primary plan so drift on a
		// non-primary deployment fails the check closed at review time.
		drift, driftPreview := h.reviewTimeDrift(ctx, planReq, planProto, planResp, repo, pr)
		drift.planOrder = planOrder
		if drift.admissionErr != nil {
			h.answerPRSchemaPlanRefusal(nil, repo, pr, installationID, env, requestedBy, drift.admissionErr)
			return
		}

		// Store per-database check record per environment
		var recoveredApplyOwnedCheckState bool
		var sha string
		var checkErr error
		if isAutoPlan {
			sha, checkErr = h.storePlanCheckRecord(ctx, client, repo, pr, schemaResult, planResp, env, drift)
		} else {
			sha, recoveredApplyOwnedCheckState, checkErr = h.storeManualPlanCheckRecord(ctx, client, repo, pr, schemaResult, planResp, env, drift)
		}
		if errors.Is(checkErr, errPRClosed) {
			h.logger.Info("plan stored no check state because the PR is closed; its check state is not recreated",
				"repo", repo, "pr", pr, "env", env, "database", schemaResult.Database)
			prClosed = true
			sha = ""
		} else if checkErr != nil {
			h.logger.Error("failed to store plan check record", "repo", repo, "pr", pr, "env", env, "error", checkErr)
			if drift.blocks() {
				driftBlockUnstored[env] = drift.summary
			} else if drift.work.pending > 0 {
				pendingWorkUnstored[env] = drift.work.unstoredSummary()
			}
		}
		if drift.work.pending > 0 {
			rolloutHasWork = true
		}
		if sha != "" {
			headSHA = sha
		}

		commentData := h.planCommentData(schemaResult, planResp, driftPreview, env, tenant, requestedBy)
		plannedSchemas[env] = schemaResult
		commentData.ScopedDatabase = planCommentDatabaseFlag(databaseName, schemaDatabase, isAutoPlan, commandScopeDatabases)
		h.annotateAttributedChanges(ctx, client, &commentData, planResp, driftPreview, repo, pr, env)
		commentData.RecoveredApplyOwnedCheckState = recoveredApplyOwnedCheckState
		commentData.DeploymentDrift = driftPreview
		h.annotateMemberApplyRefusal(ctx, &commentData, planResp, env, drift, repo, pr)
		h.annotatePlanFreezes(ctx, &commentData, planResp, schemaResult.Database, env, false, repo, pr)
		multiEnvData.Plans[env] = &commentData
	}
	for env, base := range h.planBaseSchemas(ctx, client, repo, pr, plannedSchemas) {
		multiEnvData.Plans[env].BaseSchema = base
	}

	// When every environment fails before a schema request resolves, no
	// successful result seeded the comment's database identity. Fall back to
	// the config-resolved database and this deployment's registry type so the
	// failure comment names what failed to plan instead of rendering an empty
	// database and a defaulted type.
	if multiEnvData.Database == "" {
		multiEnvData.Database = schemaDatabase
		if db := h.service.Config().Database(schemaDatabase); db != nil {
			multiEnvData.DatabaseType = db.Type
			multiEnvData.IsMySQL = db.Type == storage.DatabaseTypeMySQL
		}
	}
	// Update aggregate check once after all environments are planned.
	// If all environments errored, no plan stored a row and headSHA is empty;
	// the PR's head stands in, so the failures still reach the gate instead of
	// leaving branch protection waiting for a check that will never arrive.
	switch {
	case prClosed:
		h.logger.Info("aggregate check and fallback failing aggregates skipped because the PR is closed; close cleanup removed its check state",
			"repo", repo, "pr", pr, "database", multiEnvData.Database, "head_sha", multiEnvData.HeadSHA)
	case headSHA != "":
		// The fold below reads stored rows only, so an environment that failed
		// to plan while another stored a row must fail through a row of its own.
		// A successful schema request seeded the database identity and head SHA
		// every environment of this delivery shares.
		failedSchema := &ghclient.SchemaRequestResult{
			Database:   multiEnvData.Database,
			Type:       multiEnvData.DatabaseType,
			Repository: multiEnvData.Repository,
			HeadSHA:    multiEnvData.HeadSHA,
		}
		h.recordPlanFailuresAndFold(ctx, client, repo, pr, headSHA, failedSchema, planFailedEnvironments)
	case len(multiEnvData.Errors) > 0:
		prInfo, fetchErr := client.FetchPullRequest(ctx, repo, pr)
		switch {
		case fetchErr != nil:
			h.logger.Error("failed to fetch PR for error aggregate", "repo", repo, "pr", pr, "error", fetchErr)
		case prInfo.IsClosed():
			h.logger.Info("every environment failed to plan on a closed PR; no check state is stored and no aggregate is posted",
				"repo", repo, "pr", pr, "database", multiEnvData.Database, "head_sha", prInfo.HeadSHA, "merged", prInfo.Merged)
		default:
			// Every environment failed, so no row of this plan carries the head
			// SHA or database identity. The PR's head and the config-resolved
			// database stand in for them, so each environment that failed to
			// plan still replaces its stored row, and an earlier passing row
			// cannot pass a later fold.
			failedSchema := &ghclient.SchemaRequestResult{
				Database:   multiEnvData.Database,
				Type:       multiEnvData.DatabaseType,
				Repository: repo,
				HeadSHA:    prInfo.HeadSHA,
			}
			// A source policy refusal of any environment stores no row for
			// any of them. The other environments failed before their source
			// was authorized, so a row for them would still record state on
			// behalf of a source the policy refused.
			var recordable []string
			if len(sourcePolicyRefused) == 0 {
				recordable = planFailedEnvironments
			}
			if len(recordable) > 0 {
				h.recordPlanFailuresAndFold(ctx, client, repo, pr, prInfo.HeadSHA, failedSchema, recordable)
			}
			// Every failure on the comment that stored no row still fails the
			// aggregate: every environment's failure once the source policy
			// refused any of them, since no check state is stored on behalf
			// of a source the policy refused, and a namespace placement
			// refusal whose row could not be stored. It is posted after the
			// fold so the fold cannot replace it. A source policy refusal
			// carries its block, so no later fold replaces it either, and
			// every aggregate it holds names the refusal.
			unrecorded := maps.Clone(multiEnvData.Errors)
			for _, env := range recordable {
				delete(unrecorded, env)
			}
			if len(unrecorded) > 0 && len(sourcePolicyRefused) > 0 {
				h.postSourcePolicyRefusal(ctx, client, repo, pr, prInfo.HeadSHA,
					sourcePolicyRefusalHoldingEachFailure(environments, unrecorded, sourcePolicyRefused))
			} else if len(unrecorded) > 0 {
				h.postFailingAggregates(ctx, client, repo, pr, prInfo.HeadSHA, unrecorded)
			}
		}
	}

	if !prClosed {
		// For any environment whose drift-blocking check record could not be
		// persisted, post a failing aggregate from the in-memory drift result after
		// the stored-row aggregate sync so a stale passing row cannot leave the gate
		// open. Posted last so it wins over updateAggregateCheck for these envs.
		if len(driftBlockUnstored) > 0 && multiEnvData.HeadSHA != "" {
			h.postFailingAggregatesWithBlock(ctx, client, repo, pr, multiEnvData.HeadSHA, driftBlockUnstored, reviewTimeDeploymentDriftBlock)
		} else if len(driftBlockUnstored) > 0 {
			h.logger.Warn("deployment drift blocked one or more environments but no head SHA is known; the fallback failing aggregate was not posted, so an operator must re-run plan to re-establish the merge-gate block",
				"repo", repo,
				"pr", pr,
				"environments", len(driftBlockUnstored))
		}
		if len(placementBlockUnstored) > 0 && multiEnvData.HeadSHA != "" {
			h.postFailingAggregatesWithBlock(ctx, client, repo, pr, multiEnvData.HeadSHA, placementBlockUnstored, namespacePlacementRefusedBlock)
		} else if len(placementBlockUnstored) > 0 {
			h.logger.Warn("namespace placement refused one or more environments' plans but no head SHA is known; the fallback failing aggregate was not posted, so an operator must re-run plan to re-establish the merge-gate block",
				"repo", repo,
				"pr", pr,
				"environments", len(placementBlockUnstored))
		}
		if len(pendingWorkUnstored) > 0 && multiEnvData.HeadSHA != "" {
			h.postFailingAggregates(ctx, client, repo, pr, multiEnvData.HeadSHA, pendingWorkUnstored)
		} else if len(pendingWorkUnstored) > 0 {
			h.logger.Warn("a rollout target still needs the change in one or more environments but no head SHA is known; the fallback failing aggregate was not posted, so an operator must re-run plan to re-establish the merge-gate block",
				"repo", repo,
				"pr", pr,
				"environments", len(pendingWorkUnstored))
		}
	}

	slot := planCommentSlot{
		Database:         multiEnvData.Database,
		DatabaseType:     multiEnvData.DatabaseType,
		Environments:     multiEnvData.Environments,
		HeadSHA:          multiEnvData.HeadSHA,
		UpToDate:         planCommentUpToDate(multiEnvData, rolloutHasWork),
		BaseSchemaNotice: templates.AnyEnvHasBaseSchemaNotice(multiEnvData),
		PlanIDs:          multiEnvPlanIDs(multiEnvData),
	}

	// The caller asked not to re-post: no schema input changed since the
	// visible plan comment, whether this plan follows a push or is the re-plan
	// after a terminal apply. The visible plan comment stays the PR's answer
	// unless its outcome no longer matches this plan.
	if !postPlanComment {
		// A base-schema notice is new information even when the schema inputs
		// did not change, since the base branch moves without a push to the PR.
		// A visible comment from a prior head cannot be shown to name the same
		// paths, so it is replaced. One rendering this head stays, as any
		// re-plan of an unchanged head does. A notice that no longer applies is
		// caught by the recorded notice differing from this plan's.
		keepMatchingOutcome := !slot.BaseSchemaNotice
		if !h.priorHeadPlanCommentNeedsReplacing(ctx, client, repo, pr, slot, keepMatchingOutcome) {
			h.logger.Info("auto-plan refreshed checks without posting plan comment because the visible plan comment still answers for this plan",
				"repo", repo, "pr", pr, "database", slot.Database,
				"database_type", slot.DatabaseType, "head_sha", slot.HeadSHA, "up_to_date", slot.UpToDate)
			return
		}
		h.logger.Info("auto-plan posting plan comment because the visible plan comment no longer matches the plan outcome",
			"repo", repo, "pr", pr, "database", slot.Database,
			"database_type", slot.DatabaseType, "head_sha", slot.HeadSHA, "up_to_date", slot.UpToDate)
	} else if isAutoPlan && slot.UpToDate && len(unmanagedSchema) == 0 {
		// Auto-plan skips the comment only when there is genuinely nothing to
		// show and the PR has never shown a plan. Schema this deployment does
		// not manage keeps the comment: on an environment-scoped deployment the
		// comment is the PR's only mention of it. Once the PR shows a plan
		// answer it keeps showing a current one: a prior head's comment is
		// superseded by posting this head's no-changes comment, never by
		// removing it and leaving nothing.
		if !h.priorHeadPlanCommentNeedsReplacing(ctx, client, repo, pr, slot, false) {
			h.logger.Info("auto-plan: no changes, errors, or drift detected and no plan comment from a prior head is visible; skipping comment",
				"repo", repo, "pr", pr, "database", slot.Database,
				"database_type", slot.DatabaseType, "head_sha", slot.HeadSHA)
			return
		}
		h.logger.Info("auto-plan: no changes, errors, or drift detected; posting the no-changes plan comment to supersede the plan comment from a prior head",
			"repo", repo, "pr", pr, "database", slot.Database,
			"database_type", slot.DatabaseType, "head_sha", slot.HeadSHA)
	}

	// Who can apply is read only once the comment is certain to post, so a
	// refresh that keeps the visible comment makes no team lookups.
	authorizationStart := time.Now()
	if multiEnvData.OffersApply() {
		multiEnvData.ApplyAuthorization = h.applyAuthorizationForPlanComment(ctx, client, repo, pr, multiEnvData.Database, h.planCommentReader(ctx, client, repo, pr, requestedBy))
	}
	authorizationMS := time.Since(authorizationStart).Milliseconds()

	// Post a single combined comment
	renderStart := time.Now()
	body := templates.RenderMultiEnvPlanComment(multiEnvData)
	h.logger.Info("plan comment rendered",
		"repo", repo, "pr", pr, "database", slot.Database, "database_type", slot.DatabaseType,
		"head_sha", slot.HeadSHA, "environments", len(slot.Environments), "rendered_bytes", len(body),
		"authorization_ms", authorizationMS, "render_ms", time.Since(renderStart).Milliseconds())
	h.postTrackedPlanComment(repo, pr, installationID, slot, body)
}

// planCommentUpToDate reports whether the plan shows nothing to act on: no
// changes on any rollout member, no errors in any environment or plan, no
// deployment drift, and no base-schema notice. A member with work keeps the
// check pending, and a drifted or unverifiable deployment fails it closed,
// even when every primary plan is a clean no-op, so neither is up to date. A
// branch missing newer base-branch schema changes, or one that could not be
// checked, has a merge to make or an apply refusal ahead, so it is not up to
// date either. Nor is a plan with a lint finding: the finding never blocks the
// apply, but it asks the reader to act, such as on an enum label the file
// dropped that stays on the type.
func planCommentUpToDate(data templates.MultiEnvPlanCommentData, rolloutHasWork bool) bool {
	if rolloutHasWork || len(data.Errors) > 0 || templates.AnyEnvHasDriftToShow(data) || templates.AnyEnvHasBaseSchemaNotice(data) || templates.AnyEnvHasLintFindings(data) {
		return false
	}
	for _, plan := range data.Plans {
		if plan != nil && (len(plan.Changes) > 0 || len(plan.Errors) > 0) {
			return false
		}
	}
	return true
}

func (h *Handler) postFailingAggregateForMultiEnvSetupError(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, database string, err error) {
	prInfo, fetchErr := client.FetchPullRequest(ctx, repo, pr)
	if fetchErr != nil {
		h.logger.Error("failed to fetch PR for multi-env setup failure aggregate", "repo", repo, "pr", pr, "database", database, "error", fetchErr)
		return
	}
	userError := userFacingError(err)
	h.logger.Warn("multi-env plan setup failed; posting failing aggregate",
		"repo", repo, "pr", pr, "head_sha", prInfo.HeadSHA, "database", database, "error", err)
	h.postFailingAggregates(ctx, client, repo, pr, prInfo.HeadSHA,
		h.aggregateMessagesForAllEnvironments(userError))
}

// handleSchemaRequestError maps schema request errors to GitHub comments. It
// reports whether the error is a recognized user-facing rejection — the
// command's answer, which the same input will always reproduce — as opposed to
// an unexpected failure (for example a transient GitHub read error) that a
// durable driver may re-drive. suppressRetryComments silences only the
// unexpected-failure fallback comment on durable attempts, where the driver
// retries and posts the single terminal answer instead; recognized rejections
// always comment because they are the command's answer. The comment's detail
// comes from userFacingError, as on every other PR error comment: a recognized
// data plane failure renders a fixed line and its raw error goes only to the
// server log, and any other error text passes through the renderer's
// redaction (AV-8). A recognized rejection whose comment GitHub failed to take,
// on a durable attempt, is returned with an error wrapping errAnswerNotPosted,
// so the caller keeps the command retryable and the re-drive posts it again
// (AV-7). On a synchronous run the error is always nil.
func (h *Handler) handleSchemaRequestError(repo string, pr int, installationID int64, environment, databaseName, requestedBy, commandName string, err error, suppressRetryComments bool) (handled bool, answerErr error) {
	data := templates.SchemaErrorData{
		RequestedBy:  requestedBy,
		Timestamp:    time.Now().UTC().Format("2006-01-02 15:04:05"),
		Environment:  environment,
		Environments: h.deploymentEnvironmentScope(environment),
		DatabaseName: databaseName,
		CommandName:  commandName,
	}

	if config := h.config(); config != nil {
		data.ExperimentalStrataEnabled = config.ExperimentalStrataEnabled
	}

	logFields := []any{
		"repo", repo, "pr", pr, "environment", environment,
		"database", databaseName, "action", commandName, "error", err,
	}

	ctx := context.Background()

	// answer posts a recognized rejection as the command's answer. Its error
	// wraps errAnswerNotPosted when the post failed in a way a re-drive may clear.
	answer := func(body string) (bool, error) {
		_, postErr := h.postTerminalAnswer(repo, pr, installationID, CommandResult{Action: commandName, SuppressRetryComments: suppressRetryComments}, body)
		return true, postErr
	}

	var dbNotFoundErr *ghclient.DatabaseNotFoundError
	if errors.As(err, &dbNotFoundErr) {
		// A configured database that accepts no changes from this repository
		// has no directory the scoped search may probe, so the miss is the
		// server's policy, not a search result, and the comment says so
		// instead of blaming a schemabot.yaml that was never looked for.
		if dbNotFoundErr.RepositoryNotAccepted() {
			h.logger.Warn("schema request: database accepts no schema changes from this repository", logFields...)
			metrics.RecordSchemaRequestError(ctx, repo, commandName, databaseName, environment, "database_repo_not_allowed")
			return answer(templates.RenderDatabaseRepoNotAllowed(data))
		}
		data.SearchedDirs = dbNotFoundErr.SearchedDirs
		h.logger.Warn("schema request: database not found", append(logFields, "searched_dirs", dbNotFoundErr.SearchedDirs)...)
		metrics.RecordSchemaRequestError(ctx, repo, commandName, databaseName, environment, "database_not_found")
		return answer(templates.RenderDatabaseNotFound(data))
	}

	var configNotAuthorizedErr *schemaConfigOutsideAllowedDirsError
	if errors.As(err, &configNotAuthorizedErr) {
		data.DatabaseName = configNotAuthorizedErr.Database
		data.SchemaPath = configNotAuthorizedErr.SchemaPath
		// Another deployment serving a different environment may manage the
		// directory, so the comment names the deployment making the claim.
		data.Deployment, data.DeploymentEnvironments = h.deploymentIdentity()
		h.logger.Warn("schema request: config outside allowed_dirs",
			"repo", repo, "pr", pr, "environment", environment,
			"database", data.DatabaseName, "database_type", configNotAuthorizedErr.DatabaseType,
			"schema_path", data.SchemaPath, "action", commandName, "error", err)
		metrics.RecordSchemaRequestError(ctx, repo, commandName, data.DatabaseName, environment, "config_not_authorized")
		return answer(templates.RenderConfigNotAuthorized(data))
	}

	if errors.Is(err, ghclient.ErrInvalidConfig) {
		h.logger.Warn("schema request: invalid config", logFields...)
		metrics.RecordSchemaRequestError(ctx, repo, commandName, databaseName, environment, "invalid_config")
		return answer(templates.RenderInvalidConfig(data))
	}

	if errors.Is(err, ghclient.ErrNoConfig) {
		h.logger.Warn("schema request: no config found", logFields...)
		metrics.RecordSchemaRequestError(ctx, repo, commandName, databaseName, environment, "no_config")
		return answer(templates.RenderNoConfig(data))
	}

	if errors.Is(err, ghclient.ErrMultipleConfigs) {
		var multipleConfigsErr *ghclient.MultipleConfigsError
		if errors.As(err, &multipleConfigsErr) {
			for _, candidate := range multipleConfigsErr.Candidates {
				data.AvailableConfigs = append(data.AvailableConfigs, templates.AvailableConfigData{
					Database:   candidate.Database,
					SchemaPath: candidate.SchemaDir,
				})
			}
			h.logger.Warn("schema request: multiple configs found",
				append(logFields, "databases", multipleConfigsErr.Databases())...)
		} else {
			h.logger.Warn("schema request: multiple configs found without candidate details; the comment lists no databases", logFields...)
		}
		metrics.RecordSchemaRequestError(ctx, repo, commandName, databaseName, environment, "multiple_configs")
		return answer(templates.RenderMultipleConfigs(data))
	}

	var notRegisteredErr *databaseNotRegisteredError
	if errors.As(err, &notRegisteredErr) {
		for _, cfg := range notRegisteredErr.Configs {
			data.UnregisteredConfigs = append(data.UnregisteredConfigs, templates.UnregisteredSchemaConfigData{
				Database:   cfg.Database,
				SchemaPath: cfg.SchemaPath,
			})
		}
		// The claim is about this deployment's registry only, so the comment
		// names the deployment making it.
		data.Deployment, data.DeploymentEnvironments = h.deploymentIdentity()
		// A single config names its database on the metric; several have no
		// one database to name, the same as Multiple Databases Detected.
		metricDatabase := databaseName
		if len(notRegisteredErr.Configs) == 1 {
			metricDatabase = notRegisteredErr.Configs[0].Database
		}
		h.logger.Warn("schema request: database not registered on this deployment and schema directory under no expected participant's paths",
			"repo", repo, "pr", pr, "environment", environment,
			"deployment", data.Deployment,
			"databases", notRegisteredErr.Databases(), "schema_paths", notRegisteredErr.SchemaPaths(),
			"action", commandName, "error", err)
		metrics.RecordSchemaRequestError(ctx, repo, commandName, metricDatabase, environment, "database_not_registered")
		return answer(templates.RenderDatabaseNotRegistered(data))
	}

	var dbNotConfiguredErr *api.DatabaseNotConfiguredError
	if errors.As(err, &dbNotConfiguredErr) {
		// The registry miss may name a database discovered from the PR's own
		// config rather than the -d value (which an unscoped command leaves
		// empty), so the comment, the log, and the metric all carry the one
		// the error names.
		data.DatabaseName = dbNotConfiguredErr.Database
		h.logger.Warn("schema request: database not configured on this server",
			"repo", repo, "pr", pr, "environment", environment,
			"database", data.DatabaseName, "action", commandName, "error", err)
		metrics.RecordSchemaRequestError(ctx, repo, commandName, data.DatabaseName, environment, "database_not_configured")
		return answer(templates.RenderDatabaseNotConfigured(data))
	}

	// Config discovery on a truncated repository tree is incomplete discovery,
	// not the command's answer: the caller keeps it retryable, exactly like an
	// unexpected error, but the comment explains what the size of the
	// repository means for discovery instead of quoting the raw error. A
	// truncated listing below an already discovered config (schema-file
	// loading) is a different failure and keeps the generic comment.
	if errors.Is(err, ghclient.ErrConfigDiscoveryTruncated) {
		h.logger.Error("schema request: repository tree truncated; config discovery incomplete", logFields...)
		metrics.RecordSchemaRequestError(ctx, repo, commandName, databaseName, environment, "config_discovery_truncated")
		if !suppressRetryComments {
			h.postComment(repo, pr, installationID, templates.RenderRepositoryTreeTruncated(data))
		}
		return false, nil
	}

	var envNotConfiguredErr *environmentNotConfiguredError
	if errors.As(err, &envNotConfiguredErr) {
		h.logger.Warn("schema request: environment not configured on this server", logFields...)
		metrics.RecordSchemaRequestError(ctx, repo, commandName, databaseName, environment, "environment_not_configured")
		data.ErrorDetail = userFacingError(err)
		return answer(templates.RenderGenericError(data))
	}

	h.logger.Error("schema request failed", logFields...)
	metrics.RecordSchemaRequestError(ctx, repo, commandName, databaseName, environment, "unexpected")
	if !suppressRetryComments {
		data.ErrorDetail = userFacingError(err)
		h.postComment(repo, pr, installationID, templates.RenderGenericError(data))
	}
	return false, nil
}

// answerPlanSchemaRequestError answers a schema request failure for a plan or an
// auto-plan and reports whether it was answered. A plan runs synchronously and
// nothing re-drives it, and postTerminalAnswer returns an error only for a
// durable attempt, so an error here means that contract changed: it is logged
// rather than returned.
func (h *Handler) answerPlanSchemaRequestError(repo string, pr int, installationID int64, environment, databaseName, requestedBy string, err error) bool {
	handled, answerErr := h.handleSchemaRequestError(repo, pr, installationID, environment, databaseName, requestedBy, action.Plan, err, false)
	if answerErr != nil {
		h.logger.Error("plan: the schema request answer reported a failure only a durable command can retry; nothing retries a plan",
			"repo", repo, "pr", pr, "environment", environment, "database", databaseName, "error", answerErr)
	}
	return handled
}

// answerPlanUnregisteredDatabase answers a plan or an auto-plan that names a
// database this deployment does not serve, and reports whether it was
// answered. As with answerPlanSchemaRequestError, nothing re-drives a plan, so
// an answer error is logged rather than returned.
func (h *Handler) answerPlanUnregisteredDatabase(repo string, pr int, installationID int64, environment, databaseName, tenant, requestedBy string) bool {
	answered, answerErr := h.answerUnregisteredDatabase(repo, pr, installationID, environment, databaseName, tenant, requestedBy, action.Plan, false)
	if answerErr != nil {
		h.logger.Error("plan: the unregistered database answer reported a failure that only a durable command can retry, and nothing retries a plan",
			"repo", repo, "pr", pr, "environment", environment, "database", databaseName, "error", answerErr)
	}
	return answered
}

// shardedUnsafeChanges collects unsafe per-shard changes, grouped by (table,
// reason) so a change present on several shards lists them together rather than
// repeating. The group's statement and change type are the first shard's: the
// reason already names what the change destroys, so shards whose statements
// differ only in drift still describe one drop. Returns nil when the plan
// carries no per-shard changes (the non-sharded path uses the namespace-level
// unsafe view instead).
func shardedUnsafeChanges(shards []*apitypes.ShardPlanResponse) []templates.UnsafeChangeData {
	if len(shards) == 0 {
		return nil
	}
	totals := plannedShardCounts(shards)
	type key struct{ namespace, table, reason string }
	var order []key
	byKey := make(map[key]*templates.UnsafeChangeData)
	for _, sp := range shards {
		if sp == nil {
			continue
		}
		for _, t := range sp.Changes {
			unsafeChange, ok := t.DisclosedUnsafeChange()
			if !ok {
				continue
			}
			k := key{namespace: sp.Namespace, table: unsafeChange.Table, reason: unsafeChange.Reason}
			uc := byKey[k]
			if uc == nil {
				uc = &templates.UnsafeChangeData{Namespace: sp.Namespace, Table: unsafeChange.Table, Reason: unsafeChange.Reason, DDL: unsafeChange.DDL, ChangeType: unsafeChange.ChangeType, TotalShards: totals[sp.Namespace]}
				byKey[k] = uc
				order = append(order, k)
			}
			uc.Shards = append(uc.Shards, sp.Shard)
		}
	}
	out := make([]templates.UnsafeChangeData, 0, len(order))
	for _, k := range order {
		out = append(out, *byKey[k])
	}
	return out
}

// namespacesWithShardChanges names the namespaces where a per-shard change
// matches disclose. A plan comment lists those namespaces' disclosed changes
// from the per-shard view, and every other namespace from its namespace-level
// table view, so the unsafe and direct disclosures share one view rule.
func namespacesWithShardChanges(shards []*apitypes.ShardPlanResponse, disclose func(*apitypes.TableChangeResponse) bool) map[string]bool {
	namespaces := make(map[string]bool)
	for _, sp := range shards {
		if sp == nil {
			continue
		}
		if slices.ContainsFunc(sp.Changes, disclose) {
			namespaces[sp.Namespace] = true
		}
	}
	return namespaces
}

// isDisclosedUnsafeChange reports whether a table change is one the unsafe
// section of a plan comment discloses.
func isDisclosedUnsafeChange(t *apitypes.TableChangeResponse) bool {
	_, ok := t.DisclosedUnsafeChange()
	return ok
}

// planUnsafeChanges lists a plan's unsafe changes for a comment, leaving out
// any the engine refuses: the comment lists a refused change once, under the
// refusal, since no consent lets it run. The view is
// chosen per namespace. In a namespace with an unsafe per-shard change, the
// table-level entries come from the per-shard changes, so an unsafe change
// confined to one shard (e.g. a column drop on a single drifted shard) is still
// flagged with the shard it applies to — the collapsed namespace-level Changes
// can omit it. Every other namespace uses its namespace-level table view, so a
// plan mixing an unsafe shard in one namespace with an unsafe change in another
// lists both. VSchema removals live only on the namespace-level change, so they
// are appended for every namespace.
func planUnsafeChanges(planResp *apitypes.PlanResponse) []templates.UnsafeChangeData {
	if planResp == nil {
		return nil
	}
	unsafe := shardedUnsafeChanges(planResp.Shards)
	shardViewNamespaces := namespacesWithShardChanges(planResp.Shards, isDisclosedUnsafeChange)
	for _, sc := range planResp.Changes {
		if sc == nil || shardViewNamespaces[sc.Namespace] {
			continue
		}
		for _, t := range sc.TableChanges {
			if uc, ok := t.DisclosedUnsafeChange(); ok {
				unsafe = append(unsafe, templates.UnsafeChangeData{
					Namespace:  sc.Namespace,
					Table:      uc.Table,
					Reason:     uc.Reason,
					DDL:        uc.DDL,
					ChangeType: uc.ChangeType,
				})
			}
		}
	}
	columns := unsafeFindingColumns(planResp)
	for i := range unsafe {
		unsafe[i].FindingColumns = columns[unsafe[i].Table]
	}
	unsafe = templates.FoldUnsafeNamespaces(unsafe, templates.NamespaceNounFor(planResp.DatabaseType == storage.DatabaseTypeMySQL, planResp.DatabaseType), planResp.NamespacesWithTableChanges())
	for _, sc := range planResp.Changes {
		if sc == nil {
			continue
		}
		for _, uc := range sc.VSchemaUnsafeChanges() {
			unsafe = append(unsafe, templates.UnsafeChangeData{
				Table:            uc.Table,
				Reason:           uc.Reason,
				DDL:              uc.DDL,
				ChangeType:       uc.ChangeType,
				VSchemaNamespace: sc.Namespace,
			})
		}
	}
	return unsafe
}

// unsafeFindingColumns maps, for each table, every unsafe finding of the plan
// that names a column to that column, keyed by the finding as the table's
// unsafe reason lists it. The plan comment matches an attribution against the
// one clause a finding concerns rather than the whole statement, so a compound
// ALTER TABLE that drops another pull request's index beside a column of its
// own does not attribute the column drop. A finding whose text the table's
// reason lists for more than one column cannot be told apart by that text, so
// it is left out and its attribution is matched against the whole statement:
// keying it to either column would attribute the other column's line by the
// wrong clause.
func unsafeFindingColumns(planResp *apitypes.PlanResponse) map[string]map[string]string {
	columns := map[string]map[string]string{}
	ambiguous := map[string]map[string]bool{}
	for _, v := range planResp.LintErrors() {
		if v.Table == "" || v.Column == "" {
			continue
		}
		findings := ui.LintReasons(lint.UnsafeFindingText(v.Message))
		if len(findings) != 1 {
			// The finding cannot be told apart in the reason, so its
			// attribution is matched against the whole statement instead.
			slog.Debug("unsafe finding is attributed by its whole statement: its message does not read as one finding",
				"table", v.Table, "column", v.Column, "findings", len(findings))
			continue
		}
		finding := findings[0]
		if ambiguous[v.Table][finding] {
			continue
		}
		if columns[v.Table] == nil {
			columns[v.Table] = map[string]string{}
		}
		if other, ok := columns[v.Table][finding]; ok && other != v.Column {
			slog.Debug("unsafe finding is attributed by its whole statement: the same finding text names more than one column",
				"table", v.Table, "column", v.Column, "other_column", other)
			delete(columns[v.Table], finding)
			if ambiguous[v.Table] == nil {
				ambiguous[v.Table] = map[string]bool{}
			}
			ambiguous[v.Table][finding] = true
			continue
		}
		columns[v.Table][finding] = v.Column
	}
	return columns
}

// plannedShardCounts counts, per namespace, the shards the plan covers. An
// entry that lists the shards one namespace changes counts them against that
// namespace's shards, so a change on every shard of two keyspaces reads as
// every shard rather than as half of both keyspaces' shards together.
func plannedShardCounts(shards []*apitypes.ShardPlanResponse) map[string]int {
	totals := make(map[string]int)
	for _, sp := range shards {
		if sp != nil {
			totals[sp.Namespace]++
		}
	}
	return totals
}

// msgDeferCutoverAllDirect rejects --defer-cutover on a plan whose every
// change the policy routes to direct execution: a direct statement has no
// cutover to defer, so the flag is refused instead of silently ignored.
const msgDeferCutoverAllDirect = "`--defer-cutover` has no effect on this plan: every change runs directly as native DDL, which has no cutover to defer. Re-run without the flag."

// msgDeferCutoverAllDirectRollbackConfirm rejects --defer-cutover on a
// rollback-confirm whose pinned plan runs every change as direct execution.
// The pending rollback is kept, so the command without the flag confirms it.
const msgDeferCutoverAllDirectRollbackConfirm = "`--defer-cutover` has no effect on this rollback: every change runs directly as native DDL, which has no cutover to defer. The pending rollback is kept. Re-run `%s`, without `--defer-cutover`."

// msgDeferCutoverAllDirectConfirm rejects --defer-cutover at confirm time on
// an all-direct plan. The rejection preserves the pending confirmation — the
// lock still pins the plan the operator confirmed against — so the recovery
// is re-running apply-confirm without the flag, not restarting from apply.
// The format verb takes the environment for the coached command.
const msgDeferCutoverAllDirectConfirm = "`--defer-cutover` has no effect on this plan: every change runs directly as native DDL, which has no cutover to defer. The pending confirmation is preserved — re-run `schemabot apply-confirm -e %s` without the flag."

// msgOtherTargetPlansUnverified answers an apply command that could not read
// the other targets' plans before taking the lock. Nothing was applied and the
// command holds nothing yet, so it is simply retried; once the lock is taken,
// unverifiedMemberWorkMessage names the recovery instead.
const msgOtherTargetPlansUnverified = "SchemaBot could not verify the other targets' plans, so nothing was applied. Retry the command, and see server logs if it persists."

// msgDeferredCutoverCapacityUnverified is the apply comment when SchemaBot
// could not read what it needs to tell whether the apply's deferred cutover
// fits. Nothing is held yet, so the command is safe to retry.
const msgDeferredCutoverCapacityUnverified = "SchemaBot could not check whether it has the drivers this deferred cutover needs, so nothing was applied. Retry the command, and see server logs if it persists."

// planDirectChanges lists the changes the direct execution policy routes to
// native DDL. The view is chosen per namespace, as for unsafe changes: a
// namespace with a direct per-shard change lists its changes per shard, and
// every other namespace uses its namespace-level table view, so a plan mixing
// a sharded namespace with an unsharded one discloses both. Every comment an
// operator confirms a plan from discloses these, so apply and rollback plans
// derive them here.
func planDirectChanges(planResp *apitypes.PlanResponse) []templates.DirectChangeData {
	if planResp == nil {
		return nil
	}
	direct := shardedDirectChanges(planResp.Shards)
	shardViewNamespaces := namespacesWithShardChanges(planResp.Shards, (*apitypes.TableChangeResponse).DirectExecution)
	for _, sc := range planResp.Changes {
		if sc == nil || shardViewNamespaces[sc.Namespace] {
			continue
		}
		for _, t := range sc.TableChanges {
			if !t.DirectExecution() {
				continue
			}
			direct = append(direct, templates.DirectChangeData{
				Namespace: sc.Namespace,
				Table:     t.TableName,
				Reason:    t.ModeReason,
			})
		}
	}
	// A plan whose direct changes span several namespaces names the
	// namespaces each one runs in, as its unsafe changes do, so a change every
	// schema runs is listed once and two tables that share a name read apart.
	noun := templates.NamespaceNounFor(planResp.DatabaseType == storage.DatabaseTypeMySQL, planResp.DatabaseType)
	return templates.FoldDirectNamespaces(direct, noun, planResp.NamespacesWithTableChanges())
}

// shardedDirectChanges collects direct-execution per-shard changes, grouped by
// (namespace, table, reason) so a change present on several shards of one
// namespace lists them together rather than repeating, and counts each
// group's shards against its own namespace's, as the unsafe disclosure does.
// Returns nil when the plan carries no per-shard changes (the non-sharded
// path uses the namespace-level view instead).
func shardedDirectChanges(shards []*apitypes.ShardPlanResponse) []templates.DirectChangeData {
	if len(shards) == 0 {
		return nil
	}
	totals := plannedShardCounts(shards)
	type key struct{ namespace, table, reason string }
	var order []key
	byKey := make(map[key]*templates.DirectChangeData)
	for _, sp := range shards {
		if sp == nil {
			continue
		}
		for _, t := range sp.Changes {
			if !t.DirectExecution() {
				continue
			}
			k := key{namespace: sp.Namespace, table: t.TableName, reason: t.ModeReason}
			dc := byKey[k]
			if dc == nil {
				dc = &templates.DirectChangeData{Namespace: sp.Namespace, Table: t.TableName, Reason: t.ModeReason, TotalShards: totals[sp.Namespace]}
				byKey[k] = dc
				order = append(order, k)
			}
			dc.Shards = append(dc.Shards, sp.Shard)
		}
	}
	out := make([]templates.DirectChangeData, 0, len(order))
	for _, k := range order {
		out = append(out, *byKey[k])
	}
	return out
}

// splitExistingCopies sorts the target's unfinished copies by what the apply
// will do to them. The sections are opposite promises to the operator — one
// says the work survives, the other says it is destroyed — so a disposition
// this build does not recognize is shown as a discard: warning about work that
// in fact survives costs a second look, while promising survival to work that
// is destroyed costs the copy.
//
// Surviving work splits again by whether it is still being made. Both are kept,
// but only one of them stopped, and a copy still running is the one an operator
// can watch progressing while they read the comment — telling them it will be
// picked up where it stopped invites them to go looking for a stall that is not
// there.
func splitExistingCopies(copies []*apitypes.ExistingCopyResponse) (discarded, adopted, running []templates.ExistingCopyData) {
	for _, c := range copies {
		if c == nil {
			continue
		}
		entry := templates.ExistingCopyData{
			Namespace: c.Namespace,
			Tables:    c.Tables,
			Reason:    c.Reason,
			Statement: c.Statement,
			Running:   c.Running,
		}
		if c.AgeSeconds > 0 {
			entry.Age = ui.FormatHumanDuration(time.Duration(c.AgeSeconds) * time.Second)
		}
		switch c.Disposition {
		case apitypes.ExistingCopyAdopt:
			if c.Running {
				running = append(running, entry)
				continue
			}
			adopted = append(adopted, entry)
		case apitypes.ExistingCopyDiscard:
			// A running copy still lands in the destructive section: the work is
			// destroyed whether or not it is live, and moving it out would hide a
			// discard behind a reassuring heading. The entry carries Running so it
			// reads "(still copying)" rather than dating live work as stale.
			discarded = append(discarded, entry)
		default:
			// Reaching here means a deployment reported a disposition this build
			// has no name for, so the comment warns about work that may in fact
			// survive. Without this line the ⚠️ section is indistinguishable from
			// a real discard and there is nothing to reconcile it against.
			slog.Warn("comment discloses an unfinished copy as discarded because the deployment reported a disposition this build does not recognize",
				"namespace", c.Namespace, "tables", c.Tables, "disposition", c.Disposition)
			discarded = append(discarded, entry)
		}
	}
	return discarded, adopted, running
}

// setNamespaceWork records on a keyspace's comment data the namespace-level
// work the engine planned beside its DDL: a VSchema change to show, with its
// rendered diff, and a finalize. The plan and rollback comments both read it
// through here so they describe the same plan the same way.
func setNamespaceWork(ks *templates.KeyspaceChangeData, sc *apitypes.SchemaChangeResponse) {
	if sc.ShowsVSchemaChange() {
		ks.VSchemaChanged = true
		ks.VSchemaDiff = sc.Metadata[apitypes.VSchemaDiffMetadataKey]
	}
	ks.Finalize = sc.NeedsFinalizer()
}

// planCommentDatabaseFlag returns the database a plan comment's copy-paste
// commands name, empty when they are to stay unscoped.
//
// An operator who scoped their command with -d is answered with the same scope,
// and an unscoped one with an unscoped command. An auto-plan has no operator to
// answer, so it names a database only where a bare command would not resolve to
// the one its comment is about: commandScopeDatabases counts what the pasted
// command itself would reach, which is a wider set than the comment planned,
// and above one the comment has to name its database or offer a command that
// comes back ambiguous, or that acts on a database the comment never mentioned.
// Scoping the single-database case too would put a flag in front of every
// operator on every pull request to serve the few that need it.
func planCommentDatabaseFlag(requestedDatabase, resolvedDatabase string, isAutoPlan bool, commandScopeDatabases int) string {
	if !isAutoPlan {
		return requestedDatabase
	}
	if commandScopeDatabases > 1 {
		return resolvedDatabase
	}
	return ""
}

// planTableRef names a table within a plan namespace.
type planTableRef struct{ namespace, table string }

// shardDDLByTable collects every shard's DDL for each table, so a sharded
// namespace's size lines are decided from what each shard runs rather than
// from the one statement the namespace view keeps per table.
func shardDDLByTable(shards []*apitypes.ShardPlanResponse) map[planTableRef][]string {
	byTable := make(map[planTableRef][]string)
	for _, sp := range shards {
		if sp == nil {
			continue
		}
		for _, t := range sp.Changes {
			if t == nil || t.DDL == "" {
				continue
			}
			ref := planTableRef{sp.Namespace, t.TableName}
			byTable[ref] = append(byTable[ref], t.DDL)
		}
	}
	return byTable
}

// catalogOnlyTables lists the namespace's tables whose every change, in the
// namespace view and on every shard, is labelled catalog-only. The size rule
// reads DDL alone, and a change such as a type widen can rewrite or scan in
// general while the engine proved this one touches only the catalog. One
// unlabelled change, on any shard, keeps the table's size line.
func catalogOnlyTables(sc *apitypes.SchemaChangeResponse, shards []*apitypes.ShardPlanResponse) map[string]bool {
	labeled, unlabeled := make(map[string]bool), make(map[string]bool)
	record := func(t *apitypes.TableChangeResponse) {
		switch {
		case t == nil || t.DDL == "":
		case t.LabeledCatalogOnly():
			labeled[t.TableName] = true
		default:
			unlabeled[t.TableName] = true
		}
	}
	for _, t := range sc.TableChanges {
		record(t)
	}
	for _, sp := range shards {
		if sp == nil || sp.Namespace != sc.Namespace {
			continue
		}
		for _, t := range sp.Changes {
			record(t)
		}
	}
	tables := make(map[string]bool)
	for table := range labeled {
		if !unlabeled[table] {
			tables[table] = true
		}
	}
	return tables
}

// markCatalogOnly records statement as catalog-only on ks when labeled.
func markCatalogOnly(ks *templates.KeyspaceChangeData, statement string, labeled bool) {
	if !labeled {
		return
	}
	if ks.CatalogOnly == nil {
		ks.CatalogOnly = make(map[string]bool)
	}
	ks.CatalogOnly[statement] = true
}

// shardRefusals names, per namespace, the statements a shard of the plan
// refuses. A refusal one shard carries keeps the keyspace from applying, so
// the summary counts the statement as refused even when the namespace-level
// view does not mark it.
func shardRefusals(shards []*apitypes.ShardPlanResponse) map[string][]string {
	refused := make(map[string][]string)
	for _, sp := range shards {
		if sp == nil {
			continue
		}
		for _, t := range sp.Changes {
			if t != nil && t.DDL != "" && t.EngineBlocked() {
				refused[sp.Namespace] = append(refused[sp.Namespace], t.DDL)
			}
		}
	}
	return refused
}

// markRefused records statement as refused on ks when its engine refuses it.
func markRefused(ks *templates.KeyspaceChangeData, statement string, refused bool) {
	if !refused {
		return
	}
	if ks.Refused == nil {
		ks.Refused = make(map[string]bool)
	}
	ks.Refused[statement] = true
}

// runningApplyNotice is the plan comment's notice for the apply the plan
// response names, nil when it names none. repo and pr are the comment's PR.
func runningApplyNotice(running *apitypes.RunningApplyResponse, repo string, pr int) *templates.RunningApplyNotice {
	if running == nil || running.ApplyID == "" {
		return nil
	}
	return &templates.RunningApplyNotice{
		ApplyID:     running.ApplyID,
		State:       running.State,
		Repository:  running.Repository,
		PullRequest: running.PullRequest,
		FromThisPR:  running.PullRequest > 0 && running.PullRequest == pr && strings.EqualFold(running.Repository, repo),
	}
}

// addChangeNotes records the engine's notes about statement on ks, for the
// plan to show above the statement's SQL.
func addChangeNotes(ks *templates.KeyspaceChangeData, statement string, notes []string) {
	if len(notes) == 0 {
		return
	}
	if ks.Notes == nil {
		ks.Notes = make(map[string][]string)
	}
	ks.Notes[statement] = append(ks.Notes[statement], notes...)
}

// recordStatementTable records the table the engine planned statement under
// on ks, so the plan groups it with the other steps of that table's change.
func recordStatementTable(ks *templates.KeyspaceChangeData, statement, table string) {
	if table == "" {
		return
	}
	if ks.Tables == nil {
		ks.Tables = make(map[string]string)
	}
	ks.Tables[statement] = table
}

// planCollationChanges lists the collation changes the engine reported for a
// namespace's table changes, in plan order.
func planCollationChanges(sc *apitypes.SchemaChangeResponse) []templates.CollationChangeData {
	var changes []templates.CollationChangeData
	for _, t := range sc.TableChanges {
		for _, c := range t.CollationChanges {
			changes = append(changes, templates.CollationChangeData{
				Table:          t.TableName,
				Column:         c.Column,
				From:           c.From,
				To:             c.To,
				Case:           engine.ComparisonChange(c.Case),
				TrailingSpaces: engine.ComparisonChange(c.TrailingSpaces),
				CanMergeValues: c.CanMergeValues,
				UniqueIndexes:  c.UniqueIndexes,
			})
		}
	}
	return changes
}

// planTableSizes lists the size estimate of each existing table a namespace's
// plan copies, rebuilds, or scans. Metadata-only changes get no size line,
// since a size beside them would be noise on the plan, and neither do tables
// the plan creates, which have no data yet, or tables whose every change is
// labelled catalog-only, which would otherwise carry both the label and a
// size. A table is listed once however
// many statements change it, since each statement carries the whole table's
// estimate.
func planTableSizes(schema *ghclient.SchemaRequestResult, sc *apitypes.SchemaChangeResponse, shards []*apitypes.ShardPlanResponse, shardDDL map[planTableRef][]string) []templates.TableSizeData {
	var sizes []templates.TableSizeData
	listed := make(map[string]bool)
	catalogOnly := catalogOnlyTables(sc, shards)
	for _, t := range sc.TableChanges {
		logAttrs := []any{"repo", schema.Repository, "database", schema.Database, "namespace", sc.Namespace, "table", t.TableName}
		if listed[t.TableName] {
			slog.Debug("table already has a size line; skipping its further statements", logAttrs...)
			continue
		}
		if ddl.OpToStatementType(t.ChangeType) == ddl.StatementCreateTable {
			slog.Debug("table is created by this plan; it has no size to show", logAttrs...)
			continue
		}
		if catalogOnly[t.TableName] {
			slog.Debug("every change to the table is labelled catalog-only; it gets no size line", logAttrs...)
			continue
		}
		ddls := append([]string{t.DDL}, shardDDL[planTableRef{sc.Namespace, t.TableName}]...)
		if !ddl.TableCostScalesWithSize(schema.Type, ddls, logAttrs...) {
			slog.Debug("table's changes are metadata-only; it gets no size line", logAttrs...)
			continue
		}
		listed[t.TableName] = true
		sizes = append(sizes, templates.TableSizeData{
			Table:          t.TableName,
			ShardCount:     t.ShardCount,
			EstimatedBytes: t.EstimatedBytes,
		})
	}
	return sizes
}

// commandPlanCommentData builds the plan comment a command posts, stamped with
// the time the command was posted. Its "Requested by" line then reads when the
// operator asked, however long planning took, rather than when it rendered.
func (h *Handler) commandPlanCommentData(schemaResult *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, rollout *templates.DeploymentDriftData, environment, requestedBy string, result CommandResult) templates.PlanCommentData {
	data := h.planCommentData(schemaResult, planResp, rollout, environment, result.Tenant, requestedBy)
	data.RequestedAt = result.RequestedAt
	return data
}

// planCommentData builds the plan comment this server posts, stating how many
// of the apply's operations its drivers run at once. Rollout is the rollout's
// review-time drift preview, nil for a plan of one target; it supplies the
// namespaces ignore_namespaces kept out on the other targets, whether or not
// the comment renders the other targets' plans.
func (h *Handler) planCommentData(schemaResult *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, rollout *templates.DeploymentDriftData, environment, tenant, requestedBy string) templates.PlanCommentData {
	data := buildPlanCommentData(schemaResult, planResp, environment, tenant, requestedBy, h.agentHint(), h.cliName())
	data.OperationsAtOnce = h.plannedOperationsAtOnce(environment, plannedDeployments(planResp, rollout)...)
	data.IgnoredNamespaces = excludedNamespaces(schemaResult, planResp, rollout)
	h.warnUnmatchedIgnoreNamespaces(schemaResult, environment, data.IgnoredNamespaces)
	return data
}

// excludedNamespaces returns the namespaces ignore_namespaces kept out of the
// plan (see presentation.ExcludedNamespaces), from the directories an entry
// removed, the primary plan, and every other rollout target.
func excludedNamespaces(schemaResult *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, rollout *templates.DeploymentDriftData) []string {
	var members []string
	if rollout != nil {
		members = rollout.IgnoredManagedNamespaces
	}
	return presentation.ExcludedNamespaces(schemaResult.IgnoredNamespaces, planResp.ExcludedManagedNamespaces(), members)
}

// warnUnmatchedIgnoreNamespaces logs the ignore_namespaces entries that
// excluded nothing from the plan. Such an entry is a typo, a case mismatch, or
// a stale entry for a namespace no target holds, and the namespace it names is
// fully reconciled, so the config implies an exclusion that is not happening.
func (h *Handler) warnUnmatchedIgnoreNamespaces(schemaResult *ghclient.SchemaRequestResult, environment string, excluded []string) {
	unmatched := schema.UnmatchedIgnoreEntries(schemaResult.IgnoreNamespaces, environment, excluded)
	if len(unmatched) == 0 {
		return
	}
	h.logger.Warn("ignore_namespaces entries matched no namespace and excluded nothing",
		"repo", schemaResult.Repository, "pr", schemaResult.PullRequest, "database", schemaResult.Database,
		"environment", environment, "schema_root", schemaResult.SchemaPath, "unmatched_entries", unmatched)
}

// plannedOperationsAtOnce is how many of a planned apply's operations could run
// at once in environment across deployments. The drivers that claim an apply
// are this server's and its peers', which share its config and so its
// per-apply limit, and a remote deployment that runs fewer of its operations
// at once holds its share lower. A plan does not yet say how many operations
// each deployment runs, so each is counted as able to fill the server's limit.
func (h *Handler) plannedOperationsAtOnce(environment string, deployments ...string) int {
	if h.service == nil {
		return 0
	}
	serverCap := h.service.Config().OperationsAtOnce()
	operationsByDeployment := make(map[string]int, len(deployments))
	for _, deployment := range deployments {
		operationsByDeployment[deployment] = serverCap
	}
	return h.service.OperationsAtOnceFor(environment, operationsByDeployment)
}

// operationsAtOnceForApply is operationsAtOnce over a running apply's own
// operation rows.
func (h *Handler) operationsAtOnceForApply(apply *storage.Apply, ops []*storage.ApplyOperation) int {
	if h.service == nil {
		return 0
	}
	return h.service.OperationsAtOnceForApply(apply, ops)
}

// buildPlanCommentData converts plan results into template data.
func buildPlanCommentData(schema *ghclient.SchemaRequestResult, planResp *apitypes.PlanResponse, environment, tenant, requestedBy, agentHint, cliName string) templates.PlanCommentData {
	data := templates.PlanCommentData{
		Database:            schema.Database,
		Environment:         environment,
		Tenant:              tenant,
		AgentHint:           agentHint,
		CLIName:             cliName,
		HeadSHA:             schema.HeadSHA,
		Repository:          schema.Repository,
		RequestedBy:         requestedBy,
		DatabaseType:        schema.Type,
		IsMySQL:             schema.Type == "mysql",
		IgnoredNamespaces:   schema.IgnoredNamespaces,
		PlanID:              planResp.PlanID,
		UnmatchedDropTables: planResp.UnmatchedDropTables,
		RunningApply:        runningApplyNotice(planResp.RunningApply, schema.Repository, schema.PullRequest),
	}
	for _, change := range planResp.Changes {
		if change == nil || len(change.RollbackBlockers) == 0 {
			continue
		}
		group := templates.RollbackBlockersData{Namespace: change.Namespace}
		for _, b := range change.RollbackBlockers {
			group.Tables = append(group.Tables, templates.RollbackBlockerData{Table: b.Table, Reason: b.Reason})
		}
		data.RollbackBlockers = append(data.RollbackBlockers, group)
	}
	for _, group := range planResp.ExemptTables {
		if group == nil {
			continue
		}
		data.ExemptTables = append(data.ExemptTables, templates.ExemptTablesData{
			Namespace: group.Namespace,
			Tables:    group.Tables,
			Reason:    group.Reason,
		})
	}

	// Per-shard changes, grouped by keyspace, so a sharded keyspace can show what
	// applies to which shard rather than the collapsed namespace-level view.
	shardsByKeyspace := make(map[string][]templates.KeyspaceShardChange)
	refusedOnShards := shardRefusals(planResp.Shards)
	var malformedShardErrors []string
	for _, sp := range planResp.Shards {
		if sp == nil {
			continue
		}
		shard := templates.KeyspaceShardChange{Shard: sp.Shard}
		for _, t := range sp.Changes {
			if t == nil || t.DDL == "" {
				continue
			}
			shard.Statements = append(shard.Statements, t.DDL)
		}
		if len(shard.Statements) == 0 {
			if len(sp.Changes) > 0 {
				// The shard reported changes but none produced usable DDL — the
				// plan is incomplete for this shard. Surface it as an error so the
				// omission is never silent. The shard is left out of the keyspace's
				// shard list, so when every shard of a keyspace lands here,
				// keyspaceStatements reads the keyspace as unsharded and the
				// adjacent summary comes from the namespace-level view; the error
				// beside it is what tells the operator so.
				malformedShardErrors = append(malformedShardErrors, fmt.Sprintf(
					"shard %q in keyspace %q reported %d change(s) with no DDL — plan is incomplete for this shard",
					sp.Shard, sp.Namespace, len(sp.Changes)))
				continue
			}
			// A shard with zero changes already matches the desired schema while
			// sibling shards change; carry it as a satisfied (no-change) group so a
			// partially-applied keyspace renders its divergent "already applied vs
			// will change" state instead of hiding the shard.
			shard.Satisfied = true
		}
		shardsByKeyspace[sp.Namespace] = append(shardsByKeyspace[sp.Namespace], shard)
	}

	// Build keyspace changes from namespace-grouped plan response
	shardDDL := shardDDLByTable(planResp.Shards)
	for _, sc := range planResp.Changes {
		ksData := templates.KeyspaceChangeData{
			Keyspace:   sc.Namespace,
			Shards:     shardsByKeyspace[sc.Namespace],
			TableSizes: planTableSizes(schema, sc, planResp.Shards, shardDDL),
		}
		ksData.CollationChanges = planCollationChanges(sc)
		for _, t := range sc.TableChanges {
			if !t.HasStatement() {
				continue
			}
			ksData.Statements = append(ksData.Statements, t.DDL)
			markCatalogOnly(&ksData, t.DDL, t.LabeledCatalogOnly())
			markRefused(&ksData, t.DDL, t.EngineBlocked())
			addChangeNotes(&ksData, t.DDL, t.Notes)
			recordStatementTable(&ksData, t.DDL, t.TableName)
		}
		for _, stmt := range refusedOnShards[sc.Namespace] {
			markRefused(&ksData, stmt, true)
		}
		setNamespaceWork(&ksData, sc)
		data.Changes = append(data.Changes, ksData)
	}

	if unsafe := planUnsafeChanges(planResp); len(unsafe) > 0 {
		data.HasUnsafeChanges = true
		data.UnsafeChanges = unsafe
	}

	// Blocked changes — the apply commands will reject these. The CLI plan
	// lists the same derivation, so both surfaces name the same changes.
	data.BlockedChanges = templates.BlockedChangesData(planResp)

	data.DirectChanges = planDirectChanges(planResp)

	data.DiscardedCopies, data.AdoptedCopies, data.RunningCopies = splitExistingCopies(planResp.ExistingCopies)

	// Preserve rule IDs before splitting findings between Issues and warnings.
	// The renderer maps these to guides without parsing human-facing messages.
	for _, finding := range planResp.LintResults {
		if finding != nil && finding.Linter != "" {
			data.LintRuleNames = append(data.LintRuleNames, finding.Linter)
		}
	}

	// Add lint violations (error-severity results are shown via UnsafeChanges instead)
	for _, w := range planResp.LintNonErrors() {
		data.LintViolations = append(data.LintViolations, templates.LintViolationData{
			Message:    w.Message,
			Table:      w.Table,
			Column:     w.Column,
			LinterName: w.Linter,
			Suggestion: w.Suggestion,
			Context:    w.Context,
			Namespace:  w.Namespace,
		})
	}

	// Add errors. Malformed-shard errors (changes reported with no usable DDL)
	// are surfaced alongside the plan's own errors so the operator sees the plan
	// is incomplete rather than reading a silently-shortened shard list.
	data.Errors = append(data.Errors, planResp.Errors...)
	data.Errors = append(data.Errors, malformedShardErrors...)

	return data
}

// settleLeftBehindChecksBeforeFold settles the rows a planned database left
// on earlier commits, under an old type or in an environment it no longer has,
// ahead of the plan's aggregate fold. A row that cannot be settled keeps
// blocking the aggregate, so the fold still runs.
func (h *Handler) settleLeftBehindChecksBeforeFold(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, headSHA, databaseName, databaseType string) {
	if err := h.settleLeftBehindChecks(ctx, client, repo, pr, headSHA, databaseName, databaseType); err != nil {
		h.logger.Error("checks the database left on earlier commits keep blocking the aggregate because they could not be settled",
			"repo", repo, "pr", pr, "head_sha", headSHA,
			"database", databaseName, "database_type", databaseType, "error", err)
	}
}

// settleStaleChecksForEnvironmentPlan runs the stale-check cleanup a push runs
// for the commented environment, for a `plan -e <environment>` with no -d. The
// planned set is the database the plan resolved and is about to store a result
// for, so the cleanup leaves the aggregate to that plan's fold. The cleanup is
// the one a push runs, so rows a started apply owns keep blocking and only
// plan-only rows of databases the PR no longer plans settle. Its head-SHA
// guard keeps a plan comment for a superseded head from settling rows for a
// newer one. It reads GitHub only when a row of the environment belongs to a
// database the plan does not cover.
func (h *Handler) settleStaleChecksForEnvironmentPlan(ctx context.Context, repo string, pr int, installationID int64, headSHA, environment string, schemaResult *ghclient.SchemaRequestResult) {
	planned := map[checkDatabaseKey]bool{newCheckDatabaseKey(schemaResult.Database, schemaResult.Type): true}
	checks, err := h.service.Storage().Checks().GetByPR(ctx, repo, pr)
	if err != nil {
		h.logger.Error("failed to read stored checks before the environment plan's stale-check cleanup; rows of databases the PR no longer plans keep their state",
			"repo", repo, "pr", pr, "head_sha", headSHA, "environment", environment, "database", schemaResult.Database, "error", err)
		return
	}
	var candidates []string
	for _, check := range checks {
		if isAggregateCheck(check) || storage.CanonicalKey(check.Environment) != storage.CanonicalKey(environment) {
			continue
		}
		if planned[checkDatabaseKeyForCheck(check)] || storage.CanonicalKey(check.DatabaseName) == storage.CanonicalKey(schemaResult.Database) {
			continue
		}
		candidates = append(candidates, check.DatabaseName+"/"+check.DatabaseType)
	}
	if len(candidates) == 0 {
		h.logger.Debug("environment plan found no rows of databases outside the plan; no stale-check cleanup",
			"repo", repo, "pr", pr, "head_sha", headSHA, "environment", environment)
		return
	}
	slices.Sort(candidates)
	h.logger.Info("environment plan runs the stale-check cleanup a push runs, for databases the PR no longer plans",
		"repo", repo, "pr", pr, "head_sha", headSHA, "environment", environment,
		"planned_databases", checkDatabaseKeyStrings(planned), "candidate_rows", candidates)
	h.cleanupStaleChecksInEnvironment(repo, pr, headSHA, installationID, planned, staleCleanupScope{environment: environment})
}

// multiEnvPlanIDs names the stored plan each environment of a combined plan
// comment renders, in environment order.
func multiEnvPlanIDs(data templates.MultiEnvPlanCommentData) []string {
	ids := make([]string, 0, len(data.Environments))
	for _, env := range data.Environments {
		if plan := data.Plans[env]; plan != nil {
			ids = append(ids, plan.PlanID)
		}
	}
	return ids
}

// plannedDeployments names the deployments a plan's apply would run on: the
// plan's own and, for a rollout, every member's.
func plannedDeployments(planResp *apitypes.PlanResponse, rollout *templates.DeploymentDriftData) []string {
	var deployments []string
	if planResp != nil {
		deployments = append(deployments, planResp.Deployment)
	}
	if rollout != nil {
		for _, member := range rollout.Deployments {
			deployments = append(deployments, member.Deployment)
		}
	}
	return deployments
}
