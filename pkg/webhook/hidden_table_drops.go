package webhook

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/templates"
)

func (h *Handler) postHiddenTableDropPreview(
	ctx context.Context, client *ghclient.InstallationClient, w http.ResponseWriter,
	repo string, pr int, installationID int64, requestedBy string,
	schema *ghclient.SchemaRequestResult, result CommandResult, req api.PlanRequest,
	primary *ternv1.PlanResponse, plan *apitypes.PlanResponse, err error,
) {
	environment := result.Environment
	if err != nil {
		h.postPlanCommandError(repo, pr, installationID, environment, requestedBy, schema.Type, err)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan failed"})
		return
	}
	outcome, preview := h.reviewTimeDrift(ctx, req, primary, plan, repo, pr)
	if rolloutErr := outcome.admissionErr; rolloutErr != nil {
		h.answerPRSchemaPlanRefusal(w, repo, pr, installationID, environment, requestedBy, rolloutErr)
		return
	}
	if outcome.hiddenDropErr != nil {
		h.postPlanCommandError(repo, pr, installationID, environment, requestedBy, schema.Type, outcome.hiddenDropErr)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan failed"})
		return
	}

	h.annotatePlanRunningApply(ctx, req, plan)
	data := h.commandPlanCommentData(schema, plan, preview, environment, requestedBy, result)
	data.ScopedDatabase = result.Database
	data.DeploymentDrift = preview
	data.BaseSchema = h.planBaseSchema(ctx, client, repo, pr, schema, environment)
	narrowPlanComment(&data, plan, result.Target)
	h.annotateMemberApplyRefusal(ctx, &data, plan, environment, outcome, repo, pr)
	h.annotateAttributedChanges(ctx, client, &data, plan, preview, repo, pr, environment)
	h.annotatePlanFreezes(ctx, &data, plan, schema.Database, environment, plan.NarrowedTo != "", repo, pr)
	if data.OffersApply() {
		data.ApplyAuthorization = h.applyAuthorizationForPlanComment(ctx, client, repo, pr, schema.Database, requestedBy)
	}
	// Publication records consent, but this preview does not occupy the
	// declarative plan comment's slot or contribute to required checks.
	if _, err := h.publishPlans(ctx, []string{plan.PlanID}, nil, func() (int64, error) {
		return h.postCommentReportingID(repo, pr, installationID, templates.RenderPlanComment(data))
	}); err != nil {
		h.logger.Warn("could not publish hidden-table drop preview", "repo", repo, "pr", pr, "plan_id", plan.PlanID, "error", err)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan publication failed"})
		return
	}
	h.writeJSON(w, http.StatusOK, map[string]string{"message": "plan generated successfully", "plan_id": plan.PlanID})
}

// hasDeclarativeWork excludes one-time drops but keeps drops declared in
// schemabot.yaml, including when the command also names the table.
func hasDeclarativeWork(changes tern.ChangeSet, requested, configured, selectedShards []string) bool {
	isDeclarative := func(change *ternv1.TableChange) bool {
		return change.GetChangeType() != ternv1.ChangeType_CHANGE_TYPE_DROP ||
			!slices.Contains(requested, change.GetTableName()) || slices.Contains(configured, change.GetTableName())
	}
	if len(selectedShards) > 0 {
		return slices.ContainsFunc(changes.Shards, func(shard *ternv1.ShardPlan) bool {
			return slices.Contains(selectedShards, shard.GetShard()) && slices.ContainsFunc(shard.GetChanges(), isDeclarative)
		})
	}
	return slices.ContainsFunc(changes.AuthoritativeTableChanges(), isDeclarative) ||
		slices.ContainsFunc(changes.Changes, func(ns *ternv1.SchemaChange) bool {
			metadata := ns.GetMetadata()
			return apitypes.HasVSchemaWork(metadata) || metadata[apitypes.NeedsFinalizerMetadataKey] == "true"
		})
}

// refreshChecksBeforeHiddenDropApply records any declarative work before the
// cleanup command can pause, refuse, or dispatch. A full declarative plan
// excludes the one-time list and verifies every target even for a scoped apply.
func (h *Handler) refreshChecksBeforeHiddenDropApply(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, schema *ghclient.SchemaRequestResult, environment string) error {
	planned, err := h.planMergeGateTarget(ctx, client, schema, &storage.Check{
		Repository: repo, PullRequest: pr, Environment: environment,
	})
	if err != nil {
		return err
	}
	if !planned.response.HasChanges() && len(planned.response.Errors) == 0 && planned.drift.work.pending == 0 && !planned.drift.blocks() {
		return nil
	}
	head, _, _, err := h.upsertPlanCheckRecord(ctx, client, repo, pr, schema, planned.response, environment, planned.drift, "")
	if err != nil {
		return err
	}
	followUp, err := h.updateAggregateCheckOnce(ctx, client, repo, pr, head)
	h.applyAggregateFoldFollowUp(ctx, client, repo, pr, head, followUp)
	if err == nil && aggregateFoldNeedsAnotherPass(followUp) {
		return fmt.Errorf("aggregate check on %s#%d@%s needs another pass", repo, pr, head)
	}
	return err
}

func (h *Handler) hiddenDropApplyRefused(repo string, pr int, installationID int64, environment, requestedBy, command string, plan *apitypes.PlanResponse, outcome reviewDriftOutcome) bool {
	if len(plan.HiddenTableDrops) == 0 {
		return false
	}
	if outcome.hiddenDropErr != nil {
		h.postCommandError(repo, pr, installationID, command, environment, requestedBy, userFacingError(outcome.hiddenDropErr))
		return true
	}
	if absent := plan.UnmatchedHiddenTables(); len(absent) > 0 {
		for i, name := range absent {
			absent[i] = ui.CodeSpan(name)
		}
		h.postCommandError(repo, pr, installationID, command, environment, requestedBy,
			fmt.Sprintf("The requested hidden tables %s are absent across the selected scope. Preview the remaining tables and targets before trying again.", strings.Join(absent, ", ")))
		return true
	}
	return false
}

func (h *Handler) hiddenDropRoundChanged(ctx context.Context, shownID, currentID, environment string) (bool, error) {
	shownPrimary, shownMembers, err := h.reviewRoundPlans(ctx, shownID, environment)
	if err != nil {
		return true, err
	}
	currentPrimary, currentMembers, err := h.reviewRoundPlans(ctx, currentID, environment)
	if err != nil {
		return true, err
	}
	shown := roundWithPrimary(shownPrimary, shownMembers)
	current := roundWithPrimary(currentPrimary, currentMembers)
	return !maps.EqualFunc(shown, current, sameHiddenDropMemberPlan), nil
}

func sameHiddenDropMemberPlan(shown, current *storage.Plan) bool {
	return shown.HeadSHA == current.HeadSHA &&
		shown.NarrowedTo == current.NarrowedTo &&
		slices.Equal(shown.NarrowedToShards, current.NarrowedToShards) &&
		slices.Equal(shown.HiddenTableDrops(), current.HiddenTableDrops()) &&
		slices.Equal(slices.Sorted(maps.Keys(shown.SchemaFiles)), slices.Sorted(maps.Keys(current.SchemaFiles))) &&
		!prPlanChanged(shown, current)
}

func (h *Handler) pauseChangedHiddenDropConfirmation(
	ctx context.Context, client *ghclient.InstallationClient, repo string, pr int,
	installationID int64, schema *ghclient.SchemaRequestResult, plan *apitypes.PlanResponse,
	environment, requestedBy string, result CommandResult, outcome reviewDriftOutcome,
	preview *templates.DeploymentDriftData, disclosedPlan *storage.Plan, pendingPlanID string,
	delivery *storage.WebhookEvent, command, consentGivenOn string,
) bool {
	changed, err := h.hiddenDropRoundChanged(ctx, pendingPlanID, plan.PlanID, environment)
	if err != nil {
		h.logger.Warn("could not compare reviewed hidden-table drop rounds", "pending_plan_id", pendingPlanID, "plan_id", plan.PlanID, "error", err)
		h.postCommandError(repo, pr, installationID, command, environment, requestedBy, "SchemaBot could not verify the reviewed hidden-table drop plan. Retry the command.")
		return true
	}
	if !changed {
		return false
	}
	cause := &templates.PausedApplyCauseData{Heading: "The hidden-table drop plan or its target scope changed"}
	runsMemberWork := rolloutRunsMemberWork(outcome, preview)
	// The re-plan needs its own unsafe consent.
	result.AllowUnsafe = false
	if err := h.postAutoConfirmDowngrade(ctx, client, repo, pr, installationID, schema, plan, environment, result, requestedBy,
		cause, preview, runsMemberWork, disclosedPlan, consentGivenOn, delivery, pendingPlanID); err != nil {
		h.logger.Warn("could not post the changed hidden-table drop confirmation", "plan_id", plan.PlanID, "error", err)
		return true
	}
	refusal := applyLockIntentChangedRefusal(command, schema.Database, environment, requestedBy, result.Database, applyCommandOptionsOf(result))
	h.moveConfirmationToShownReplan(ctx, repo, pr, installationID, schema.Database, schema.Type, environment, command, requestedBy,
		pendingPlanID, plan.PlanID, rolloutDisclosedCopies(plan, outcome, runsMemberWork), refusal,
		"hidden-table drop plan changed", "The hidden-table drop plan changed")
	return true
}

// A pasteable hidden-table list uses double quotes and escapes any quotes in
// its names. The other quoted command inputs keep their existing syntax.
func cutPlanFlagValue(flag, input string) (value, rest string, quoted, malformed bool) {
	if flag != hiddenTableDropFlag || !strings.HasPrefix(input, `"`) {
		return cutQuoted(input)
	}
	prefix, err := strconv.QuotedPrefix(input)
	if err != nil {
		return "", "", true, true
	}
	value, err = strconv.Unquote(prefix)
	rest = input[len(prefix):]
	first, _ := utf8.DecodeRuneInString(rest)
	if rest != "" && !unicode.IsSpace(first) {
		return "", "", true, true
	}
	return value, rest, true, err != nil
}
