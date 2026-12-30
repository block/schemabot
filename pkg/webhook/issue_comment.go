package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// webhookPayload represents the relevant fields from a GitHub webhook payload.
type webhookPayload struct {
	Action string `json:"action"`
	Issue  *struct {
		Number      int `json:"number"`
		PullRequest *struct {
			URL string `json:"url"`
		} `json:"pull_request"`
	} `json:"issue"`
	Comment *struct {
		ID        int64     `json:"id"`
		Body      string    `json:"body"`
		CreatedAt time.Time `json:"created_at"`
		// AuthorAssociation is how GitHub relates the commenter to the
		// repository, such as OWNER, MEMBER, COLLABORATOR, or NONE.
		AuthorAssociation string `json:"author_association"`
		User              *struct {
			Login string `json:"login"`
			Type  string `json:"type"`
		} `json:"user"`
	} `json:"comment"`
	Repository *struct {
		FullName string `json:"full_name"`
	} `json:"repository"`
	Installation *struct {
		ID int64 `json:"id"`
	} `json:"installation"`
}

type issueCommentGateBlockReason string

const (
	issueCommentGatePass                issueCommentGateBlockReason = ""
	issueCommentGateInvalidTenant       issueCommentGateBlockReason = "invalid tenant flag"
	issueCommentGateTenantNotOwned      issueCommentGateBlockReason = "tenant handled by another deployment"
	issueCommentGateTenantRequired      issueCommentGateBlockReason = "tenant target required"
	issueCommentGateInvalidEnvironment  issueCommentGateBlockReason = "invalid environment value"
	issueCommentGateMissingEnvironment  issueCommentGateBlockReason = "missing environment flag"
	issueCommentGateEnvironmentNotOwned issueCommentGateBlockReason = "environment handled by another instance"
	issueCommentGateMissingApplyID      issueCommentGateBlockReason = "missing apply ID"
	issueCommentGateCommandNotFound     issueCommentGateBlockReason = "command not found"
	issueCommentGateAutoConfirm         issueCommentGateBlockReason = "auto-confirm flag unsupported for command"
	issueCommentGateDeferCutover        issueCommentGateBlockReason = "defer-cutover flag unsupported for command"
	issueCommentGateDatabase            issueCommentGateBlockReason = "database flag unsupported for command"
	issueCommentGateTarget              issueCommentGateBlockReason = "target flag unsupported for command"
	issueCommentGateShard               issueCommentGateBlockReason = "shard flag unsupported for command"
	issueCommentGateOverride            issueCommentGateBlockReason = "override flag unsupported for command"
	issueCommentGateOverrideReason      issueCommentGateBlockReason = "override reason invalid"
)

// issueCommentGateBlock evaluates the routing and usage gates shared by the
// request path and durable driver in request-path order.
func (h *Handler) issueCommentGateBlock(repo string, result CommandResult, parser *CommandParser, commentBody string) issueCommentGateBlockReason {
	if result.TenantError {
		return issueCommentGateInvalidTenant
	}
	if h.service != nil {
		cfg := h.service.Config()
		if result.Tenant != "" && !cfg.ShouldRespondToTenant(result.Tenant) {
			return issueCommentGateTenantNotOwned
		}
		if result.Tenant == "" && cfg.Tenant != "" && commandRequiresTenantTarget(result) {
			fansOut := h.fansOutUnscopedCommand(repo) && unscopedCommandFansOut(result)
			if !fansOut {
				return issueCommentGateTenantRequired
			}
		}
	}
	if result.EnvironmentError {
		return issueCommentGateInvalidEnvironment
	}
	if result.MissingEnv {
		return issueCommentGateMissingEnvironment
	}
	if result.Found && result.Environment != "" && h.service != nil && !h.service.Config().IsEnvironmentAllowed(result.Environment) {
		return issueCommentGateEnvironmentNotOwned
	}
	if result.Found && result.Action == action.Rollback && result.ApplyID == "" {
		return issueCommentGateMissingApplyID
	}
	if !result.Found {
		return issueCommentGateCommandNotFound
	}
	if parser.HasAutoConfirmFlag(commentBody) {
		return issueCommentGateAutoConfirm
	}
	if result.Action == action.Rollback && parser.HasDeferCutoverFlag(commentBody) {
		return issueCommentGateDeferCutover
	}
	if !commandSupportsDatabaseFlag(result.Action) && parser.HasDatabaseFlag(commentBody) {
		return issueCommentGateDatabase
	}
	if !commandSupportsTargetFlag(result.Action) && parser.HasTargetFlag(commentBody) {
		return issueCommentGateTarget
	}
	if !commandSupportsShardFlag(result.Action) && parser.HasShardFlag(commentBody) {
		return issueCommentGateShard
	}
	if !commandSupportsOverrideFlag(result.Action) && parser.HasOverrideFlag(commentBody) {
		return issueCommentGateOverride
	}
	if result.OverrideGiven {
		if _, err := api.ValidateOverrideReason(result.Override); err != nil {
			return issueCommentGateOverrideReason
		}
	}
	return issueCommentGatePass
}

// handleIssueComment processes GitHub issue comment webhooks.
func (h *Handler) handleIssueComment(ctx context.Context, metricApp string, w http.ResponseWriter, body []byte, deliveryID string) {
	var payload webhookPayload
	if err := json.Unmarshal(body, &payload); err != nil {
		h.writeError(w, http.StatusBadRequest, "invalid webhook payload")
		return
	}

	// Only process "created" comment events on PRs
	if payload.Action != "created" ||
		payload.Issue == nil ||
		payload.Issue.PullRequest == nil ||
		payload.Comment == nil ||
		payload.Repository == nil {
		h.writeJSON(w, http.StatusOK, map[string]string{
			"message": "event ignored (not a PR comment creation)",
		})
		return
	}
	payload.Repository.FullName = storage.CanonicalKey(payload.Repository.FullName)

	var payloadInstallationID int64
	if payload.Installation != nil {
		payloadInstallationID = payload.Installation.ID
	}
	// Repo-level webhook deliveries carry no installation id in the payload; the
	// dispatcher resolves it and stashes it on the context.
	installationID := h.effectiveInstallationID(ctx, payloadInstallationID)

	repo := payload.Repository.FullName
	pr := payload.Issue.Number
	requestedBy := ""
	if payload.Comment.User != nil {
		requestedBy = payload.Comment.User.Login
	}

	// Ignore comments from bots to prevent infinite loops. There are two
	// exceptions. An App listed in command_apps has its comments parsed as
	// commands, authorized per database like a person's. A trusted sibling
	// SchemaBot deployment's comment on a repo this deployment leads is
	// consumed as an aggregate re-fold nudge — never parsed as a command —
	// because participants comment at exactly the moments their Check Runs
	// change, and GitHub delivers check_run events only to the App that
	// created the check.
	if payload.Comment.User != nil && payload.Comment.User.Type == "Bot" && !h.isCommandAppComment(repo, installationID, requestedBy) {
		if h.participantCommentNudge(ctx, repo, pr, installationID, deliveryID, requestedBy) {
			h.writeJSON(w, http.StatusOK, map[string]string{
				"message": "participant comment triggered aggregate re-fold",
			})
			return
		}
		h.writeJSON(w, http.StatusOK, map[string]string{
			"message": "event ignored (comment from bot)",
		})
		return
	}

	// Parse command
	parser := NewCommandParser()
	result := parser.ParseCommand(payload.Comment.Body)
	result.CommentID = payload.Comment.ID
	result.RequestedAt = payload.Comment.CreatedAt
	result.DeliveryID = deliveryID

	if !result.IsMention {
		if result.ProseMention {
			h.logger.Debug("ignoring comment that names SchemaBot in a sentence without addressing a command to it",
				"repo", repo, "pr", pr, "comment_id", result.CommentID, "requested_by", requestedBy)
		}
		h.writeJSON(w, http.StatusOK, map[string]string{
			"message": "no SchemaBot command found",
		})
		return
	}

	// Reject commands from repositories not in the configured allowlist
	if h.service != nil && !h.service.Config().IsRepoAllowed(repo) {
		h.logger.Warn("webhook from unregistered repository",
			"event", "issue_comment",
			"action", payload.Action,
			"repo", repo,
			"pr", pr,
			"installation_id", installationID,
			"requested_by", requestedBy)
		metrics.RecordUnregisteredRepositoryWebhook(ctx, metricApp, "issue_comment", payload.Action)
		h.writeJSON(w, http.StatusOK, map[string]string{
			"message": "repository not registered",
		})
		return
	}

	// A listen-only repository never runs a command: a command either writes
	// to the PR or starts work SchemaBot could not report back on.
	if h.isRepoListenOnly(repo) {
		h.logger.Info("ignoring command from listen-only repository",
			"repo", repo, "pr", pr, "action", result.Action, "comment_id", result.CommentID,
			"requested_by", requestedBy, "delivery_id", deliveryID)
		h.writeJSON(w, http.StatusOK, map[string]string{
			"message": "repository is listen-only",
		})
		return
	}

	// Every command response below — acknowledgment reactions, usage-error
	// comments, and dispatched work alike — needs the installation ID, so a
	// delivery without one is rejected before any command handling.
	if installationID == 0 {
		h.writeError(w, http.StatusBadRequest, "missing installation ID in webhook payload")
		return
	}

	// The ladder evaluates in request-path order, so the first-tripped reason
	// cached here is the one each branch below would have observed.
	gateReason := h.issueCommentGateBlock(repo, result, parser, payload.Comment.Body)

	if gateReason == issueCommentGateInvalidTenant {
		h.logger.Info("ignoring command with invalid tenant flag",
			"repo", repo, "pr", pr, "action", result.Action)
		h.writeJSON(w, http.StatusOK, map[string]string{
			"message": "invalid tenant flag",
		})
		return
	}

	// When a command names a tenant, only the matching isolated deployment should
	// react or post comments. This mirrors allowed_environments routing for -e.
	if gateReason == issueCommentGateTenantNotOwned {
		h.logger.Info("ignoring command for non-owned tenant",
			"repo", repo, "pr", pr, "tenant", result.Tenant, "action", result.Action)
		h.writeJSON(w, http.StatusOK, map[string]string{
			"message": "tenant handled by another instance",
		})
		return
	}
	if gateReason == issueCommentGateTenantRequired {
		h.logger.Info("ignoring work command without tenant target",
			"repo", repo, "pr", pr, "tenant", h.service.Config().Tenant, "action", result.Action)
		h.writeJSON(w, http.StatusOK, map[string]string{
			"message": "tenant target required",
		})
		return
	}
	if result.Tenant == "" && commandRequiresTenantTarget(result) && h.service != nil && h.service.Config().Tenant != "" {
		h.logger.Info("aggregate participant fanning out unscoped work command; acting on work it owns",
			"repo", repo, "pr", pr, "tenant", h.service.Config().Tenant, "action", result.Action)
		metrics.RecordStatusCheckOperation(ctx, metrics.StatusCheckOperation{
			Operation:  "aggregate_participant_fanout",
			Repository: repo,
			Status:     "success",
		})
	}

	// Handle help command
	if result.IsHelp {
		if h.skipsUnscopedGuidance(repo, result.Tenant, "help", "repo", repo, "pr", pr) {
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "unscoped command skipped"})
			return
		}
		h.logger.Info("processing help command", "repo", repo, "pr", pr)
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		h.postComment(repo, pr, installationID, templates.RenderHelpComment())
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "help posted"})
		return
	}

	// Reject a malformed -e value. It can never match any instance's
	// allowed_environments, so no instance would act on it. On an aggregate
	// repo participants defer the reply to the leader, which posts it exactly
	// once; otherwise the respond_to_unscoped policy picks one responder.
	if gateReason == issueCommentGateInvalidEnvironment {
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping malformed environment reply for unscoped fan-out; the leader posts it once",
				"repo", repo, "pr", pr, "action", result.Action)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "usage error deferred to leader"})
			return
		}
		if h.skipsUnscopedGuidance(repo, result.Tenant, "malformed environment", "repo", repo, "pr", pr, "action", result.Action) {
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "unscoped command skipped"})
			return
		}
		h.logger.Info("rejecting command with invalid environment value",
			"repo", repo, "pr", pr, "action", result.Action)
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		h.postComment(repo, pr, installationID,
			templates.RenderInvalidEnv(result.Action, h.knownEnvironments()))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "invalid environment value"})
		return
	}

	// Handle missing -e flag. Plan without -e is a valid multi-env request;
	// for every other command a missing -e is a usage error, answered by
	// exactly one deployment: participants defer to the leader on an aggregate
	// repo, and the respond_to_unscoped policy picks one responder otherwise.
	if gateReason == issueCommentGateMissingEnvironment {
		if result.Action == action.Plan && result.Target == "" && len(result.Shards) == 0 {
			// Plan without -e: run for all configured environments. The same
			// acknowledgment split as scoped commands applies: repos without an
			// aggregate role and -t-scoped plans acknowledge at dispatch, while
			// an unscoped plan on an aggregate-role repo acknowledges at the
			// handler's act-point once discovery resolves owned schema.
			admission, err := h.admitPRSchemaBeforeQueue(ctx, repo, pr, installationID, prPlanDiscoveryKey{})
			if err != nil {
				h.answerPRSchemaPlanRefusal(w, repo, pr, installationID, "", requestedBy, err)
				return
			}
			h.logger.Info("plan without -e flag", "repo", repo, "pr", pr)
			if h.service == nil || h.service.Config().AggregateRoleForRepo(repo) == "" || result.Tenant != "" {
				h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
			}
			h.goSafe(repo, pr, installationID, deliveryID, func() {
				h.handleMultiEnvPlan(repo, pr, result.Database, result.Tenant, installationID, requestedBy, payload.Comment.AuthorAssociation, false, 0, true, result.CommentID, nil, admission)
			})
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "multi-env plan started"})
			return
		}
		if controlCommandNamesApply(result) && h.answerMissingEnvForNamedApply(ctx, w, repo, pr, installationID, deliveryID, requestedBy, result) {
			return
		}
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping missing environment reply for unscoped fan-out; the leader posts it once",
				"repo", repo, "pr", pr, "action", result.Action)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "usage error deferred to leader"})
			return
		}
		if h.skipsUnscopedGuidance(repo, result.Tenant, "missing environment", "repo", repo, "pr", pr, "action", result.Action) {
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "unscoped command skipped"})
			return
		}
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		if result.Action == action.Rollback {
			if result.ApplyID == "" {
				h.postComment(repo, pr, installationID, templates.RenderRollbackMissingArguments())
				h.writeJSON(w, http.StatusOK, map[string]string{"message": "missing rollback arguments"})
				return
			}
			h.postComment(repo, pr, installationID, templates.RenderRollbackMissingEnv())
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "missing environment flag"})
			return
		}
		if result.Action == action.RollbackConfirm {
			h.postComment(repo, pr, installationID, templates.RenderRollbackMissingEnv())
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "missing environment flag"})
			return
		}
		if result.Target != "" {
			// A target is a member of one environment's rollout, so a
			// narrowed command never fans out across environments.
			h.postComment(repo, pr, installationID, templates.RenderTargetMissingEnv(result.Action, result.Target))
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "missing environment flag"})
			return
		}
		if len(result.Shards) > 0 {
			// Shards belong to one environment's target, so a command
			// narrowed to them never fans out across environments.
			h.postComment(repo, pr, installationID, templates.RenderShardMissingEnv(result.Action, result.Shards))
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "missing environment flag"})
			return
		}
		h.postComment(repo, pr, installationID, templates.RenderMissingEnv(result.Action))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "missing environment flag"})
		return
	}

	// When allowed_environments is configured, commands targeting environments
	// handled by another instance are silently ignored — that instance will
	// process the command from its own webhook delivery. An environment absent
	// from this instance's configuration entirely is rejected under the
	// respond_to_unscoped policy so exactly one instance corrects the caller —
	// except on an aggregate repo, where a participant's configuration covers
	// only its own slice of the fleet's environments and a sibling deployment
	// may serve the value, so participants defer silently instead.
	if gateReason == issueCommentGateEnvironmentNotOwned {
		if !h.service.Config().IsEnvironmentKnown(result.Environment) {
			if h.silentUnknownEnvOnAggregateFanOut(repo) {
				h.logger.Info("deferring unknown environment on aggregate participant; a sibling deployment may serve it",
					"repo", repo, "pr", pr, "environment", result.Environment, "tenant", result.Tenant, "action", result.Action)
				h.writeJSON(w, http.StatusOK, map[string]string{"message": "environment deferred to sibling deployments"})
				return
			}
			if h.skipsUnscopedGuidance(repo, result.Tenant, "unknown environment", "repo", repo, "pr", pr, "environment", result.Environment, "action", result.Action) {
				h.writeJSON(w, http.StatusOK, map[string]string{"message": "unscoped command skipped"})
				return
			}
			h.logger.Info("rejecting command for unknown environment",
				"repo", repo, "pr", pr, "environment", result.Environment, "action", result.Action)
			h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
			h.postComment(repo, pr, installationID,
				templates.RenderInvalidEnv(result.Action, h.knownEnvironments()))
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "unknown environment"})
			return
		}
		h.logger.Info("ignoring command for environment owned by another instance",
			"repo", repo, "pr", pr, "environment", result.Environment, "action", result.Action)
		h.writeJSON(w, http.StatusOK, map[string]string{
			"message": "environment handled by another instance",
		})
		return
	}

	if gateReason == issueCommentGateMissingApplyID {
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping rollback missing-apply-id reply for unscoped fan-out; the leader posts it once",
				"repo", repo, "pr", pr)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "usage error deferred to leader"})
			return
		}
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		h.postComment(repo, pr, installationID, templates.RenderRollbackMissingApplyID(h.cliName(), result.Environment, h.deploymentTenant()))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "missing apply ID"})
		return
	}

	// Handle invalid command (schemabot mentioned but command not recognized).
	// The reply is this deployment's answer to the comment, so it carries the
	// acknowledgment like every other answer.
	if gateReason == issueCommentGateCommandNotFound {
		if h.skipsUnscopedGuidance(repo, result.Tenant, "invalid command", "repo", repo, "pr", pr) {
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "unscoped command skipped"})
			return
		}
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		h.postComment(repo, pr, installationID, templates.RenderInvalidCommand())
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "invalid command"})
		return
	}

	// Reject -y/--yes: it is a CLI flag, and no comment command takes it
	if gateReason == issueCommentGateAutoConfirm {
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping unsupported auto-confirm flag reply for unscoped fan-out; the leader posts it once",
				"repo", repo, "pr", pr, "action", result.Action)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "usage error deferred to leader"})
			return
		}
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		h.postComment(repo, pr, installationID, templates.RenderUnsupportedAutoConfirm(result.Action))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "unsupported flag"})
		return
	}
	if gateReason == issueCommentGateDeferCutover {
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping misplaced defer-cutover flag reply for unscoped fan-out; the leader posts it once",
				"repo", repo, "pr", pr)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "usage error deferred to leader"})
			return
		}
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		h.postCommandError(repo, pr, installationID, action.Rollback, result.Environment, requestedBy,
			"`--defer-cutover` belongs on `schemabot rollback-confirm`, after reviewing the rollback plan.")
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "unsupported flag"})
		return
	}

	if gateReason == issueCommentGateDatabase {
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping unsupported database flag reply for unscoped fan-out; the leader posts it once",
				"repo", repo, "pr", pr, "action", result.Action)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "usage error deferred to leader"})
			return
		}
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		h.postComment(repo, pr, installationID, templates.RenderUnsupportedDatabaseFlag(result.Action))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "unsupported flag"})
		return
	}

	if gateReason == issueCommentGateTarget {
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping unsupported target flag reply for unscoped fan-out; the leader posts it once",
				"repo", repo, "pr", pr, "action", result.Action)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "usage error deferred to leader"})
			return
		}
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		h.postComment(repo, pr, installationID, templates.RenderUnsupportedTargetFlag(result.Action))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "unsupported flag"})
		return
	}

	if gateReason == issueCommentGateShard {
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping unsupported shard flag reply for unscoped fan-out; the leader posts it once",
				"repo", repo, "pr", pr, "action", result.Action)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "usage error deferred to leader"})
			return
		}
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		h.postComment(repo, pr, installationID, templates.RenderUnsupportedShardFlag(result.Action))
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "unsupported flag"})
		return
	}

	if gateReason == issueCommentGateOverride || gateReason == issueCommentGateOverrideReason {
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping override flag reply for unscoped fan-out; the leader posts it once",
				"repo", repo, "pr", pr, "action", result.Action)
			h.writeJSON(w, http.StatusOK, map[string]string{"message": "usage error deferred to leader"})
			return
		}
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		if gateReason == issueCommentGateOverride {
			h.postComment(repo, pr, installationID, templates.RenderUnsupportedOverrideFlag(result.Action))
		} else {
			_, err := api.ValidateOverrideReason(result.Override)
			h.postComment(repo, pr, installationID, templates.RenderInvalidOverrideReason(invalidOverrideReasonData(result.Action, err)))
		}
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "unsupported flag"})
		return
	}

	// The branches above match the shared ladder's reasons one-for-one. A
	// reason none of them recognized means a gate was added to the ladder
	// without a request-path branch — the ladder said to block, so block:
	// dispatching here would run a command the ladder rejected.
	if gateReason != issueCommentGatePass {
		h.logger.Error("blocking command because its gate reason has no request-path branch",
			"repo", repo, "pr", pr, "action", result.Action, "reason", gateReason)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "command blocked"})
		return
	}

	// Two cases are decidable at dispatch and acknowledge immediately: a repo
	// with no aggregate role has exactly one SchemaBot (no ownership question),
	// and a -t-scoped command names its actor (every non-addressed deployment
	// was already filtered by the tenant gate above, so reaching this point
	// scoped means this deployment is the addressee). Unscoped commands on
	// aggregate-role repos defer to each handler's act-point, after the
	// fan-out silent-skip gates, where ownership is actually known.
	acknowledgeAtDispatch := h.service == nil || h.service.Config().AggregateRoleForRepo(repo) == "" || result.Tenant != ""

	h.logger.Info("processing command",
		"action", result.Action,
		"environment", result.Environment,
		"repo", repo,
		"pr", pr,
	)

	// A durably dispatched command is queued for the driver, which runs the
	// core durableIssueCommentCores names for it. The switch below runs the
	// same cores in a goroutine when durable dispatch is off. A durable
	// command is acknowledged only once the inbox holds it, so a failed write
	// leaves no reaction on a command SchemaBot never stored, and GitHub's
	// redelivery of it is acknowledged when its write succeeds.
	if h.durableWebhookDispatch && durableIssueCommentCommandReady(result) {
		if h.enqueueDurableIssueCommentCommand(ctx, w, metricApp, body, deliveryID, repo, pr, installationID, result.Action) && acknowledgeAtDispatch {
			h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
		}
		return
	}
	if acknowledgeAtDispatch {
		h.acknowledgeCommand(repo, pr, installationID, deliveryID, result.CommentID)
	}

	switch result.Action {
	case action.Plan:
		h.handlePlanCommand(w, repo, pr, result.Environment, result.Database, result.Target, result.Shards, result.Tenant, installationID, deliveryID, requestedBy, payload.Comment.AuthorAssociation, result.CommentID)
	case action.Help:
		h.postComment(repo, pr, installationID, templates.RenderHelpComment())
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "help posted"})
	default:
		h.runCommandInBackground(w, deliveryID, durableCommand{receivedAt: time.Now(), repo: repo, pr: pr, installationID: installationID, requestedBy: requestedBy, result: result})
	}
}

// runCommandInBackground runs the command's core in a goroutine on the request
// path and answers the webhook at once, or answers an unknown command with the
// invalid command comment.
func (h *Handler) runCommandInBackground(w http.ResponseWriter, deliveryID string, c durableCommand) {
	core, ok := issueCommentCommandCoreFor(c.result.Action)
	if !ok {
		h.postComment(c.repo, c.pr, c.installationID, templates.RenderInvalidCommand())
		h.writeJSON(w, http.StatusOK, map[string]string{"message": "invalid command"})
		return
	}
	h.goSafe(c.repo, c.pr, c.installationID, deliveryID, func() {
		// The disposition only tells a durable driver whether to retry; a
		// command run on the request path has no delivery to retry.
		_, _ = core(context.Background(), h, c)
	})
	h.writeJSON(w, http.StatusOK, map[string]string{"message": c.result.Action + " started"})
}

func commandRequiresTenantTarget(result CommandResult) bool {
	return !result.IsHelp && (result.Found || result.MissingEnv)
}

// fansOutUnscopedCommand reports whether this deployment should self-serve an
// unscoped work command (no -t tenant) for repo by acting on work it owns,
// rather than ignoring it. An aggregate participant fans out: an unscoped
// command on a shared repo reaches every participant, and each acts only on
// what it owns — its own databases for plan/apply/unlock, or the target apply
// when it is the one holding it in storage (see actionFansOutUnscoped for the
// per-action discriminators). A tenanted deployment that is not a participant
// for repo keeps ignoring unscoped work commands, since per-tenant routing
// requires an explicit -t.
func (h *Handler) fansOutUnscopedCommand(repo string) bool {
	if h.service == nil {
		return false
	}
	return h.service.Config().AggregateRoleForRepo(repo) == api.AggregateRoleParticipant
}

// actionFansOutUnscoped reports whether an action is one a participant can serve
// without an explicit -t, by acting only on work it owns. Every action in the
// set routes by a discriminator that resolves to exactly one deployment, so a
// fan-out still yields a single actor per unit of work:
//   - plan, apply, and apply-confirm route by environment/database — each
//     participant handles its own share of a shared PR;
//   - unlock releases only the participant's own database locks (locks are
//     keyed by database, not by apply);
//   - rollback and the lifecycle controls (stop, cancel, start, release,
//     cutover, skip-revert, revert) route by apply identifier, which
//     lives in exactly one deployment's storage — non-owners silently skip the
//     lookup miss (see silentOnUnscopedFanOut) and only the owner acts;
//   - rollback-confirm routes by the pinned pending rollback plan for the
//     PR/environment, held only by the deployment that posted the plan;
//   - freeze approve routes by the override request identifier, which lives
//     in exactly one deployment's storage; the others skip the lookup miss.
//
// An action outside the set requires an explicit -t until a single-owner
// discriminator is established for it.
func actionFansOutUnscoped(a string) bool {
	switch a {
	case action.Plan, action.Apply, action.ApplyConfirm, action.Unlock,
		action.Rollback, action.RollbackConfirm,
		action.Stop, action.Cancel, action.Start, action.Release,
		action.Cutover, action.SkipRevert, action.Revert,
		action.Freeze:
		return true
	default:
		return false
	}
}

// unscopedCommandFansOut reports whether an unscoped (no -t) command is one a
// participant should actually act on when fanning out, as opposed to an error
// case it should stay silent on. Only fan-out actions qualify (see
// actionFansOutUnscoped). A complete command (Found) fans out, and a plan
// without -e fans out as a multi-env plan. A control command without -e that
// names an apply fans out so the participant storing that apply can answer
// with its environment; the others defer to the leader. Any other missing-env
// command does NOT fan out: otherwise every participant on a shared repo would
// post its own duplicate "missing environment" comment. The leader (which
// never hits the tenant gate) posts that error once.
func unscopedCommandFansOut(result CommandResult) bool {
	if !actionFansOutUnscoped(result.Action) {
		return false
	}
	if result.Found {
		return true
	}
	if result.MissingEnv && controlCommandNamesApply(result) {
		// The deployment storing the named apply answers the usage error with
		// the apply's environment (answerMissingEnvForNamedApply).
		return true
	}
	return result.MissingEnv && result.Action == action.Plan
}

// postCommentReportingError posts a comment on a PR and reports whether it
// landed. A caller that records durable state describing what a comment told
// the operator must post through this rather than postComment: a swallowed post
// failure would leave the record claiming they were shown something they never
// saw.
func (h *Handler) postCommentReportingError(repo string, pr int, installationID int64, body string) error {
	_, err := h.postCommentReportingID(repo, pr, installationID, body)
	return err
}

// postCommentReportingID is postCommentReportingError for a caller that may
// edit the comment later, so it also returns the posted comment's ID.
func (h *Handler) postCommentReportingID(repo string, pr int, installationID int64, body string) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	client, err := h.clientForRepo(repo, installationID)
	if err != nil {
		return 0, fmt.Errorf("create GitHub client to comment on %s#%d: %w", repo, pr, err)
	}

	commentID, _, err := client.CreateIssueComment(ctx, repo, pr, h.renderPRComment(repo, pr, "", body))
	if err != nil {
		return 0, fmt.Errorf("post comment on %s#%d: %w", repo, pr, err)
	}
	return commentID, nil
}

// postComment posts a comment on a PR, best effort. On a listen-only
// repository the GitHub client refuses the write by design, so that refusal
// is logged at Info rather than as a failure; the GitHub request metric also
// counts it as suppressed.
func (h *Handler) postComment(repo string, pr int, installationID int64, body string) {
	h.postCommentBestEffortID(repo, pr, installationID, body)
}

// errAnswerNotPosted marks a durable command whose answer, a refusal or a
// failure no retry could fix, did not reach the PR because GitHub refused the
// post in a way a later request may clear. The command itself produced nothing
// to redo, so the driver's re-drive exists only to post the answer again.
var errAnswerNotPosted = errors.New("the command's answer was not posted to the pull request")

// postTerminalAnswer posts the answer that ends a command and returns the
// disposition the command core hands its caller. It is for an answer the
// command has nothing to add to: a refusal or a failure that re-running the
// command would only reproduce. A core's "(false, nil)" tells the durable
// driver the delivery is done, so a post GitHub failed to take would otherwise
// finish the delivery with no answer on the PR (AV-7).
//
//   - The post landed, or the repository is listen-only and SchemaBot never
//     writes to it: terminal, no retry.
//   - Run synchronously, nothing re-drives the command, so a failed post is
//     logged and the command still ends.
//   - Run by the durable driver, a post failure GitHub may clear (a 5xx, a
//     rate limit, a timeout, a dropped connection) is returned as a retryable
//     error, and the re-drive runs the command again to reach the same answer.
//   - Any other failure (the comment is rejected, the PR is gone, the App may
//     not write) would be rejected the same way on every attempt, so the
//     delivery ends and the log carries the identifiers to triage it.
//
// The re-drive delivers the answer at least once, not exactly once. GitHub can
// store a comment and still fail to answer (a gateway timeout, a dropped
// connection, the post's own deadline), and a pod whose lease expires during
// the post can finish it while another pod re-drives; either way the PR shows
// the answer twice. The re-drive also runs the command again rather than
// replaying the first answer, so it answers with what the command decides on
// that attempt, unless the command recorded its answer on the delivery with
// RecordCommandAnswer before posting it: runDurableCommandCore then posts the
// recorded answer without running the command.
func (h *Handler) postTerminalAnswer(repo string, pr int, installationID int64, result CommandResult, body string) (retry bool, err error) {
	postErr := h.postCommentReportingError(repo, pr, installationID, body)
	if postErr == nil {
		return false, nil
	}
	attrs := []any{
		"repo", repo, "pr", pr, "installation_id", installationID, "command", result.Action,
		"apply_id", result.ApplyID, "environment", result.Environment,
		"delivery_id", result.DeliveryID, "command_comment_id", result.CommentID,
	}
	switch {
	case errors.Is(postErr, ghclient.ErrListenOnlyRepository):
		h.logger.Info("answer not posted: repository is listen-only", attrs...)
		return false, nil
	case !result.SuppressRetryComments:
		h.logger.Error("failed to post the command's answer; nothing retries a command run synchronously",
			append(attrs, "error", postErr)...)
		return false, nil
	case answerPostMayClear(postErr):
		h.logger.Warn("the command's answer was not posted and will be posted again when the delivery is re-driven",
			append(attrs, "error", postErr)...)
		return true, fmt.Errorf("%w: %w", errAnswerNotPosted, postErr)
	default:
		h.logger.Error("GitHub rejected the command's answer and would reject it again; the delivery completes with no answer on the PR",
			append(attrs, "error", postErr)...)
		return false, nil
	}
}

// postRecordedAnswer is postTerminalAnswer for an answer that depends on state
// that can change, such as a refusal the service did not record: running the
// command again on a re-drive could act on what the author was told it would
// not do. So a durable delivery records the answer with RecordCommandAnswer
// before posting it, and runDurableCommandCore posts the recorded answer
// instead of running the command again. When the record cannot be written, the
// answer is posted once and the delivery completes, since a re-drive without
// the record would decide the command again. When the lease is gone, another
// driver holds the delivery and is running the command from the top, so this
// attempt posts nothing: its answer could contradict what that driver does.
//
// The record is written even when the command's context is cancelled or past
// its deadline, as when a run is stopped part-way through: the answer may
// already say that nothing happened, and a re-drive without the record would
// decide the command again and could act on it.
func (h *Handler) postRecordedAnswer(ctx context.Context, repo string, pr int, installationID int64, result CommandResult, body string) (bool, error) {
	if delivery := result.Delivery; delivery != nil {
		events := h.webhookEventStore()
		if events == nil {
			return h.answerNotRecorded(repo, pr, installationID, result, body, errNoWebhookEventStore)
		}
		recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandAnswerRecordTimeout)
		defer cancel()
		if err := events.RecordCommandAnswer(recordCtx, delivery.ID, delivery.LeaseToken, body); err != nil {
			return h.answerNotRecorded(repo, pr, installationID, result, body, err)
		}
		delivery.CommandAnswer = body
	}
	return h.postTerminalAnswer(repo, pr, installationID, result, body)
}

// commandAnswerRecordTimeout bounds the write that records a command's answer
// on its delivery, which runs detached from the command's own context.
const commandAnswerRecordTimeout = 5 * time.Second

// errNoWebhookEventStore is why an answer is not recorded when SchemaBot has
// no storage to record it in, as for the answer that says so.
var errNoWebhookEventStore = errors.New("SchemaBot has no webhook event storage to record the answer in")

// answerNotRecorded handles an answer whose record could not be written. A
// lost lease returns its error and posts nothing. Any other failure posts the
// answer once and completes the delivery.
func (h *Handler) answerNotRecorded(repo string, pr int, installationID int64, result CommandResult, body string, err error) (bool, error) {
	attrs := []any{"repo", repo, "pr", pr, "command", result.Action, "apply_id", result.ApplyID, "environment", result.Environment,
		"database", result.Database, "delivery_id", result.Delivery.DeliveryID, "error", err}
	if isWebhookEventLeaseGone(err) {
		h.logger.Warn("command answer not posted: another driver now holds the delivery and runs the command again, so this attempt's answer could contradict it",
			attrs...)
		return true, err
	}
	h.logger.Error("failed to record the command's answer on the delivery. SchemaBot posts it once, with no re-drive if the post fails, so a later attempt cannot decide the command again",
		attrs...)
	h.postComment(repo, pr, installationID, body)
	return false, nil
}

// answerPostMayClear reports whether GitHub refused a comment post for a
// reason that a later attempt may not repeat: GitHub being unavailable, the
// installation's primary rate limit, or GitHub failing to mint the
// installation token for one of those reasons. A rejection of the request
// itself is not one.
func answerPostMayClear(err error) bool {
	if ghclient.IsUnavailableError(err) {
		return true
	}
	if ghclient.IsPrimaryRateLimitError(err) {
		// A limit with no reported reset still clears; the driver waits for
		// its normal backoff instead of the reset.
		return true
	}
	if status, ok := ghclient.InstallationTokenStatus(err); ok {
		return status >= http.StatusInternalServerError || status == http.StatusTooManyRequests
	}
	return false
}

// postCommentBestEffortID is postComment for a caller that may edit the comment
// later. It returns the posted comment's ID, or zero when the post did not
// land, which the caller treats as nothing to edit.
func (h *Handler) postCommentBestEffortID(repo string, pr int, installationID int64, body string) int64 {
	commentID, err := h.postCommentReportingID(repo, pr, installationID, body)
	switch {
	case err == nil:
	case errors.Is(err, ghclient.ErrListenOnlyRepository):
		h.logger.Info("comment not posted: repository is listen-only",
			"repo", repo, "pr", pr, "installation_id", installationID)
	default:
		h.logger.Error("failed to post comment",
			"repo", repo, "pr", pr, "installation_id", installationID, "error", err)
	}
	return commentID
}

// postAndTrackComment creates a PR comment and stores its ID in apply_comments.
// Progress comments record the apply's control phase at post time — derived
// here, matching the observer's variant, so no caller can post a progress
// comment that silently disables phase-rotation detection — and other comment
// states carry no phase.
func (h *Handler) postAndTrackComment(
	ctx context.Context, repo string, pr int, installationID int64,
	apply *storage.Apply, commentState string, body string,
) {
	client, err := h.clientForRepo(repo, installationID)
	if err != nil {
		h.logger.Error("failed to create GitHub client for tracked comment", "error", err)
		return
	}

	commentID, _, err := client.CreateIssueComment(ctx, repo, pr, h.renderPRComment(repo, pr, apply.Environment, body))
	if err != nil {
		h.logger.Error("failed to post tracked comment",
			"repo", repo, "pr", pr, "commentState", commentState, "error", err)
		return
	}

	comment := &storage.ApplyComment{
		ApplyID:         apply.ID,
		CommentState:    commentState,
		GitHubCommentID: commentID,
	}
	if commentState == state.Comment.Progress {
		phase := controlPhase(apply.State)
		comment.PostedPhase = &phase
	}
	if err := h.service.Storage().ApplyComments().Upsert(ctx, comment); err != nil {
		h.logger.Error("failed to store comment ID",
			"applyID", apply.ID, "commentState", commentState, "commentID", commentID, "error", err)
	}
}

// postInitialProgressComment posts the initial progress comment for a freshly
// accepted apply and, when the apply reached a terminal state before the
// comment landed, finalizes the comment in place. The driver's observer can
// only edit a tracked comment that exists: an apply that finishes faster than
// this post (for example a metadata-only DDL) has already had its terminal
// callback find nothing to edit, so the freshly posted comment would otherwise
// stay frozen at its starting state after the summary comment. Re-checking the
// apply after the post closes that window from this side — whichever of the
// observer's terminal edit and this finalize runs last converges the comment
// on the terminal rendering.
func (h *Handler) postInitialProgressComment(ctx context.Context, repo string, pr int, installationID int64, apply *storage.Apply, body string) {
	applyID := apply.ID
	if h.settledSummaryAlreadyPosted(ctx, repo, pr, apply) {
		return
	}
	h.postAndTrackComment(ctx, repo, pr, installationID, apply, state.Comment.Progress, body)

	apply, err := h.service.Storage().Applies().Get(ctx, applyID)
	if err != nil {
		h.logger.Error("failed to re-check apply state after initial progress comment; if the apply already finished, its progress comment stays at the starting state",
			"repo", repo, "pr", pr, "error", err)
		return
	}
	if apply == nil {
		h.logger.Error("apply missing when re-checking state after initial progress comment",
			"repo", repo, "pr", pr)
		return
	}
	if !state.IsTerminalApplyState(apply.State) {
		h.logger.Debug("apply is still active after initial progress comment; the observer owns all further edits",
			apply.LogAttrs()...)
		return
	}

	h.logger.Info("apply reached a terminal state before its initial progress comment; finalizing the comment in place",
		apply.LogAttrs()...)

	comment, err := h.service.Storage().ApplyComments().Get(ctx, applyID, state.Comment.Progress)
	if err != nil {
		h.logger.Error("failed to load tracked progress comment for finalization",
			append(apply.LogAttrs(), "error", err)...)
		return
	}
	if comment == nil {
		// Nothing to finalize: either the GitHub post itself failed, or the post
		// succeeded but the tracking upsert did not (postAndTrackComment logged
		// which). In the latter case a comment exists on the PR with no stored
		// ID to edit, so it stays at its starting state until reconciliation.
		h.logger.Debug("no tracked progress comment to finalize for terminal apply",
			apply.LogAttrs()...)
		return
	}
	if comment.EditCount > 0 {
		// The observer has already found and edited the tracked comment, so its
		// terminal edit lands (or has landed) with the full per-operation
		// rendering. Skipping keeps this no-operations fallback from
		// overwriting that richer body.
		h.logger.Debug("observer already edits the tracked progress comment; skipping handler finalize",
			apply.LogAttrs()...)
		return
	}

	client, err := h.clientForRepo(repo, installationID)
	if err != nil {
		h.logger.Error("failed to create GitHub client to finalize progress comment",
			append(apply.LogAttrs(), "error", err)...)
		return
	}
	finalBody := formatProgressComment(apply, nil, nil, h.deploymentTenant(), 0)
	if _, err := client.EditIssueComment(ctx, repo, comment.GitHubCommentID, h.renderPRComment(repo, pr, apply.Environment, finalBody)); err != nil {
		h.logger.Error("failed to finalize progress comment for already-terminal apply",
			append(apply.LogAttrs(), "github_comment_id", comment.GitHubCommentID, "error", err)...)
		return
	}
	if err := h.service.Storage().ApplyComments().IncrementEditCount(ctx, applyID, state.Comment.Progress); err != nil {
		h.logger.Error("failed to increment edit count after finalizing progress comment",
			append(apply.LogAttrs(), "error", err)...)
	}
}

// acknowledgeCommandActPoint adds the eyes reaction once a handler commits to
// acting on an unscoped command on an aggregate-role repo — there, a fan-out
// means "heard" and "acting" differ, so only the deployments actually doing
// work acknowledge and an ignoring deployment leaves only its skip log. Repos
// without an aggregate role and -t-scoped commands acknowledged at dispatch
// already, so this is a no-op for them.
func (h *Handler) acknowledgeCommandActPoint(repo string, pr int, installationID int64, result CommandResult) {
	if result.Tenant != "" {
		return
	}
	if h.service == nil || h.service.Config().AggregateRoleForRepo(repo) == "" {
		return
	}
	h.acknowledgeCommand(repo, pr, installationID, result.DeliveryID, result.CommentID)
}

// acknowledgeCommandEarlyIfOwned acknowledges an unscoped command on an
// aggregate-role repo as soon as ownership is decidable from config discovery
// alone — the config file resolves to a database this deployment's registry
// knows, under an allowed schema directory — without waiting for the schema
// files to load, which on large schema directories dominates the latency
// between the command and its acknowledgment. The probe is advisory: it mirrors
// the source-policy predicates without their logs and metrics, the authoritative
// checks still run in discovery immediately after, and any probe miss defers to
// the handler's act-point acknowledgment. Returns whether it acknowledged.
func (h *Handler) acknowledgeCommandEarlyIfOwned(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, databaseName, tenant string, installationID int64, deliveryID string, commentID int64) bool {
	if tenant != "" {
		return false
	}
	config, ok := h.serverConfig()
	if !ok || config.AggregateRoleForRepo(repo) == "" {
		return false
	}
	var (
		sbConfig  *ghclient.SchemabotConfig
		configDir string
		err       error
	)
	if databaseName != "" {
		if h.unregisteredDatabaseError(repo, databaseName) != nil {
			h.logger.Debug("early ownership probe: database is not configured on this deployment; nothing to acknowledge",
				"repo", repo, "pr", pr, "database", databaseName)
			return false
		}
		sbConfig, configDir, err = client.FindConfigByDatabaseName(ctx, repo, pr, databaseName)
	} else {
		sbConfig, configDir, err = client.FindConfigForPR(ctx, repo, pr)
	}
	if err != nil || sbConfig == nil {
		h.logger.Debug("early ownership probe could not resolve a schema config; acknowledgment defers to the act-point",
			"repo", repo, "pr", pr, "database", databaseName, "error", err)
		return false
	}
	if config.RepoHasSchemaDirAllowlist(repo) && !config.SchemaPathAllowedForRepo(repo, configDir) {
		return false
	}
	if config.Database(sbConfig.Database) == nil {
		return false
	}
	h.acknowledgeCommand(repo, pr, installationID, deliveryID, commentID)
	return true
}

// knownEnvironments returns the configured environment roster for error
// comments, or nil when the handler has no service configuration.
func (h *Handler) knownEnvironments() []string {
	if h.service == nil {
		return nil
	}
	return h.service.Config().KnownEnvironments()
}

// acknowledgeCommand adds the eyes reaction to the command comment,
// signalling "this deployment is acting on your command".
func (h *Handler) acknowledgeCommand(repo string, pr int, installationID int64, deliveryID string, commentID int64) {
	if commentID <= 0 || h.ghClients.Len() == 0 {
		return
	}
	h.goSafe(repo, pr, installationID, deliveryID, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		client, err := h.clientForRepo(repo, installationID)
		if err != nil {
			h.logger.Error("failed to create GitHub client for command acknowledgment",
				"repo", repo, "pr", pr, "error", err)
			return
		}
		if err := client.AddReactionToComment(ctx, repo, commentID, "eyes"); err != nil {
			h.logger.Error("failed to add command acknowledgment reaction",
				"repo", repo, "pr", pr, "error", err)
		}
	})
}

// renderPRComment finishes a comment body for posting on repo's PR: an
// oversized body is replaced with the notice that fits, then the support
// footer is appended. environment is the one environment the comment is about,
// which scopes the notice's CLI hint; empty when it names none or several.
func (h *Handler) renderPRComment(repo string, pr int, environment, body string) string {
	return appendSupportChannelFooter(fitPRComment(h.logger, repo, pr, environment, body, h.cliName()), h.supportChannel())
}

// fitPRComment returns body when GitHub will accept it and otherwise the
// oversized-comment notice, logging the rendered size with the identifiers an
// operator needs to find the comment that was replaced. cliName starts the
// notice's CLI command hint and environment scopes it.
func fitPRComment(logger interface{ Error(msg string, args ...any) }, repo string, pr int, environment, body, cliName string) string {
	fitted, replaced := templates.FitGitHubComment(body, cliName, environment)
	if replaced {
		logger.Error("comment exceeds GitHub's size cap; posting the oversized-comment notice in its place",
			"repo", repo, "pr", pr, "environment", environment, "rendered_bytes", len(body), "limit_bytes", templates.GitHubIssueCommentMaxChars)
	}
	return fitted
}

func (h *Handler) supportChannel() api.SupportChannelConfig {
	cfg := h.config()
	if cfg == nil {
		return api.SupportChannelConfig{}
	}
	return cfg.SupportChannel
}

// cliName is the tool name the CLI command hints in this server's PR comments
// start with: the configured cli_name, or the CLI's own default.
func (h *Handler) cliName() string {
	return h.config().HintCLIName()
}

func (h *Handler) agentHint() string {
	cfg := h.config()
	if cfg == nil {
		return ""
	}
	return cfg.AgentHint
}

// appendSupportChannelFooter adds the configured support-channel footer to
// comments that declared themselves eligible at render time (see
// templates.OffersSupportChannel). Eligibility is a render-layer decision;
// this layer only checks the deployment has a support channel configured.
func appendSupportChannelFooter(body string, support api.SupportChannelConfig) string {
	if !support.Enabled() || !templates.OffersSupportChannel(body) {
		return body
	}
	return templates.RenderSupportChannelFooter(body, templates.SupportChannelData{
		Name: support.Name,
		URL:  support.URL,
	})
}

// enqueueDurableIssueCommentCommand persists a command delivery the
// ready-check admits into the durable inbox and ACKs the webhook. The request
// path has already run the routing and usage gates, so the stored row is a
// command this deployment committed to act on; a leased driver re-drives the
// command core with retries so a process restart cannot drop an acknowledged
// command.
// Enqueue failure is a deliberate 500 with no in-process fallback — it fails
// loudly (a red delivery in GitHub's webhook UI) so an operator can Redeliver.
func (h *Handler) enqueueDurableIssueCommentCommand(ctx context.Context, w http.ResponseWriter, metricApp string, body []byte, deliveryID, repo string, pr int, installationID int64, commandAction string) bool {
	inserted, err := h.enqueueDurableIssueComment(ctx, body, deliveryID, repo, pr, installationID)
	if err != nil {
		h.logger.Error("failed to enqueue durable issue_comment command; the command is not acknowledged on the PR",
			"repo", repo, "pr", pr, "command", commandAction,
			"installation_id", installationID, "delivery_id", deliveryID, "error", err)
		metrics.RecordWebhookEvent(ctx, metricApp, "issue_comment", "created", repo, "durable_enqueue_failed")
		h.writeError(w, http.StatusInternalServerError, "failed to enqueue webhook delivery")
		return false
	}
	if !inserted {
		h.logger.Info("durable issue_comment command already queued",
			"repo", repo, "pr", pr, "command", commandAction, "delivery_id", deliveryID)
		h.writeJSON(w, http.StatusOK, map[string]string{"message": commandAction + " already queued"})
		return true
	}
	h.logger.Info("durable issue_comment command queued",
		"repo", repo, "pr", pr, "command", commandAction, "delivery_id", deliveryID)
	h.writeJSON(w, http.StatusOK, map[string]string{"message": commandAction + " queued"})
	return true
}

// enqueueDurableIssueComment persists an issue_comment delivery in the inbox.
// The stored TenantID is the resolved installation ID so the driver, which
// runs outside any HTTP request, does not have to re-resolve a repo-level
// install.
func (h *Handler) enqueueDurableIssueComment(ctx context.Context, body []byte, deliveryID, repo string, pr int, installationID int64) (bool, error) {
	return h.enqueueDurableWebhookEvent(ctx, &storage.WebhookEvent{
		Provider:    storage.ProviderGitHub,
		DeliveryID:  deliveryID,
		Event:       "issue_comment",
		Action:      "created",
		Repository:  repo,
		PullRequest: pr,
		TenantID:    strconv.FormatInt(installationID, 10),
		Payload:     body,
	})
}

// processDurableIssueComment re-drives a durably dispatched command from
// a claimed issue_comment delivery. The request path runs the synchronous
// routing gates (tenant addressing, environment ownership, usage errors)
// before enqueueing, and the acknowledgment reaction once the inbox holds the
// delivery, so the driver's job is the
// command itself: it re-parses the stored comment — parsing is deterministic
// on the payload — and routes to the command core, whose (retry, err)
// disposition drives the lease. Every enqueue-time gate is re-validated
// fail-closed (rows can arrive via replay or a hand-crafted insert, and
// configuration can change between enqueue and drive), so a delivery the
// request path would not have enqueued — a non-command comment, an
// unsupported flag, or a tenant or environment this deployment does not
// route — completes as a no-op rather than running unrouted work.
func (h *Handler) processDurableIssueComment(ctx context.Context, event *storage.WebhookEvent) (retry bool, err error) {
	var payload webhookPayload
	if err := decodeDurablePayload(event, &payload); err != nil {
		return false, err
	}
	if payload.Action != "created" || payload.Issue == nil || payload.Issue.PullRequest == nil ||
		payload.Comment == nil || payload.Repository == nil {
		h.logger.Info("durable issue_comment delivery ignored because it is not a PR comment creation",
			"delivery_id", event.DeliveryID, "action", payload.Action,
			"repo", event.Repository, "pr", event.PullRequest)
		return false, nil
	}
	payload.Repository.FullName = storage.CanonicalKey(payload.Repository.FullName)
	if payload.Comment.User != nil && payload.Comment.User.Type == "Bot" {
		admitted, err := h.durableCommandAppAdmission(event, &payload)
		if err != nil {
			h.logger.Warn("durable issue_comment delivery from a command App will be retried because this deployment cannot yet rule out a self-comment",
				"delivery_id", event.DeliveryID, "repo", event.Repository, "pr", event.PullRequest,
				"author", payload.Comment.User.Login, "error", err)
			return true, fmt.Errorf("durable issue_comment delivery %s: %w", event.DeliveryID, err)
		}
		if !admitted {
			h.logger.Info("durable issue_comment delivery ignored because the comment author is a bot",
				"delivery_id", event.DeliveryID, "repo", event.Repository, "pr", event.PullRequest)
			return false, nil
		}
	}

	installationID, err := durableInstallationID(event)
	if err != nil {
		return false, err
	}

	repo := payload.Repository.FullName
	pr := payload.Issue.Number
	if repo == "" || pr == 0 {
		return false, fmt.Errorf("durable issue_comment delivery %s missing repo or PR", event.DeliveryID)
	}
	if h.service != nil && !h.service.Config().IsRepoAllowed(repo) {
		h.logger.Warn("durable issue_comment delivery from unregistered repository",
			"delivery_id", event.DeliveryID, "repo", repo, "pr", pr, "installation_id", installationID)
		metrics.RecordUnregisteredRepositoryWebhook(ctx, h.metricAppForRepo(repo), "issue_comment", payload.Action)
		return false, nil
	}
	// The request path refuses commands from a listen-only repository before
	// enqueueing them; this catches a row enqueued before the repository
	// became listen-only.
	if h.isRepoListenOnly(repo) {
		h.logger.Info("durable issue_comment delivery completed without dispatch because the repository is listen-only",
			"delivery_id", event.DeliveryID, "repo", repo, "pr", pr, "installation_id", installationID)
		return false, nil
	}

	requestedBy := ""
	if payload.Comment.User != nil {
		requestedBy = payload.Comment.User.Login
	}
	parser := NewCommandParser()
	result := parser.ParseCommand(payload.Comment.Body)
	result.CommentID = payload.Comment.ID
	result.RequestedAt = payload.Comment.CreatedAt
	result.DeliveryID = event.DeliveryID
	result.Delivery = event
	result.SuppressRetryComments = true
	// The request path queues only a command it has a core for, so a row whose
	// comment this binary has no core for was most likely queued by a newer
	// release during a rolling deploy: a new command, a new flag, or a command
	// that moved to the inbox. It is left for a pod that drives it rather than
	// completed unrun (AV-6). The driver reschedules it without spending an
	// attempt for a bounded window and charges attempts after that, so a row
	// no running release drives still ends.
	if !durableIssueCommentCommandReady(result) {
		h.logger.Info("durable issue_comment delivery left for a newer release because this release does not drive its comment as a command",
			"delivery_id", event.DeliveryID, "repo", repo, "pr", pr, "command", result.Action,
			"attempts", event.Attempts, "received_at", event.ReceivedAt)
		return true, fmt.Errorf("durable issue_comment delivery %s: %w", event.DeliveryID, errDurableCommandNotDriven)
	}
	// The drop paths below can swallow a command the user already saw
	// acknowledged: a config change between enqueue and drive reclassifies a
	// legitimately enqueued row, and the user is left waiting on the
	// acknowledgment reaction. Warn plus a distinct completion status keeps the
	// swallow operator-visible so the delivery can be found and redelivered.
	if reason := h.issueCommentGateBlock(repo, result, parser, payload.Comment.Body); reason != issueCommentGatePass {
		if gateBlocksAFlagThisReleaseDoesNotSupport(reason) {
			// The request path refuses this flag with a usage reply and never
			// queues it, so a queued row carrying it was most likely queued by
			// a newer release that supports the flag for this command.
			h.logger.Info("durable issue_comment delivery left for a newer release because this release does not support a flag on its command",
				"delivery_id", event.DeliveryID, "repo", repo, "pr", pr, "command", result.Action, "reason", reason,
				"attempts", event.Attempts, "received_at", event.ReceivedAt)
			return true, fmt.Errorf("durable issue_comment delivery %s: %s: %w", event.DeliveryID, reason, errDurableCommandNotDriven)
		}
		if reason == issueCommentGateInvalidTenant ||
			reason == issueCommentGateInvalidEnvironment || reason == issueCommentGateMissingEnvironment {
			h.logger.Warn("durable issue_comment delivery completed without dispatch because its command is malformed",
				"delivery_id", event.DeliveryID, "repo", repo, "pr", pr, "command", result.Action, "reason", reason)
			metrics.RecordWebhookEvent(ctx, h.metricAppForRepo(repo), "issue_comment", payload.Action, repo, "durable_command_not_ready")
			return false, nil
		}
		h.logger.Warn("durable issue_comment delivery completed without dispatch because the request path would not have dispatched it",
			"delivery_id", event.DeliveryID, "repo", repo, "pr", pr, "command", result.Action, "reason", reason)
		metrics.RecordWebhookEvent(ctx, h.metricAppForRepo(repo), "issue_comment", payload.Action, repo, "durable_command_routing_blocked")
		return false, nil
	}

	core, ok := durableIssueCommentCores[result.Action]
	if !ok {
		// The ready check above reads the same table, so a miss means the two
		// have drifted apart; fail the delivery rather than call a nil core.
		return false, fmt.Errorf("durable issue_comment delivery %s has no command core for %q", event.DeliveryID, result.Action)
	}
	coreRetry, coreErr := h.runDurableCommandCore(ctx, core, durableCommand{
		receivedAt:     event.ReceivedAt,
		repo:           repo,
		pr:             pr,
		installationID: installationID,
		requestedBy:    requestedBy,
		result:         result,
	})
	if coreErr != nil {
		return coreRetry, coreErr
	}
	return h.cancelledRunOutcome(ctx, event, result.Action, coreRetry)
}

// cancelledRunOutcome is the disposition of a durable delivery whose command
// core returned coreRetry with no error. A run cancelled (shutdown or lease loss)
// may have stopped the command partway, so the delivery stays retryable instead
// of completing. The one exception is a command whose answer is recorded on the
// delivery and was posted: the answer is the command's end, and a re-drive
// would only post the same comment again. The cores bound their own work with a
// private timeout, so ctx here only carries the driver's run lifetime.
func (h *Handler) cancelledRunOutcome(ctx context.Context, event *storage.WebhookEvent, command string, coreRetry bool) (bool, error) {
	ctxErr := ctx.Err()
	if ctxErr == nil {
		return coreRetry, nil
	}
	if event.CommandAnswer != "" {
		h.logger.Info("durable issue_comment delivery completed although its run was cancelled, because the command's recorded answer was posted",
			"delivery_id", event.DeliveryID, "repo", event.Repository, "pr", event.PullRequest, "command", command, "cause", context.Cause(ctx))
		return coreRetry, nil
	}
	return true, fmt.Errorf("durable issue_comment delivery %s run cancelled during %s command: %w", event.DeliveryID, command, ctxErr)
}

// runDurableCommandCore runs the command core for a claimed delivery, unless
// an earlier attempt at the delivery recorded the command's terminal answer.
// That attempt decided the answer and GitHub then failed to take it, so this
// attempt posts the recorded answer as it is instead of running the command
// again: a command whose answer depends on state that has changed since, such
// as an environment-order block once the prior environment is clean, would
// otherwise go ahead with what it refused.
func (h *Handler) runDurableCommandCore(ctx context.Context, core issueCommentCommandCore, c durableCommand) (bool, error) {
	if answer := c.result.Delivery.CommandAnswer; answer != "" {
		h.logger.Info("posting the answer an earlier attempt at this delivery recorded, instead of running the command again",
			"repo", c.repo, "pr", c.pr, "command", c.result.Action, "delivery_id", c.result.DeliveryID)
		return h.postTerminalAnswer(c.repo, c.pr, c.installationID, c.result, answer)
	}
	return core(ctx, h, c)
}

// durableIssueCommentCommand identifies the command and PR destination in a
// stored issue_comment payload. Terminal notification re-derives the repo,
// PR, command, and requester from the payload rather than the denormalized
// inbox columns, applying the same shape and command-ready gates as normal
// dispatch; the installation ID comes from the tenant column, the same
// source normal dispatch uses. The routing gates (repo
// allow-list, tenant and environment ownership) are intentionally not
// re-run: a routing-blocked delivery completes as a no-op on its first
// attempt and never exhausts its retry budget, so no routing-blocked row can
// reach terminal notification.
func durableIssueCommentCommand(event *storage.WebhookEvent) (CommandResult, string, int, int64, string, error) {
	var payload webhookPayload
	if err := json.Unmarshal(event.Payload, &payload); err != nil {
		return CommandResult{}, "", 0, 0, "", fmt.Errorf("decode durable issue_comment terminal notification %s: %w", event.DeliveryID, err)
	}
	if payload.Action != "created" || payload.Issue == nil || payload.Issue.PullRequest == nil ||
		payload.Comment == nil || payload.Repository == nil {
		return CommandResult{}, "", 0, 0, "", fmt.Errorf("durable issue_comment terminal notification %s is not a PR comment creation", event.DeliveryID)
	}
	result := NewCommandParser().ParseCommand(payload.Comment.Body)
	if !durableIssueCommentCommandReady(result) {
		return CommandResult{}, "", 0, 0, "", fmt.Errorf("durable issue_comment terminal notification %s is not a durable command", event.DeliveryID)
	}
	installationID, err := durableInstallationID(event)
	if err != nil {
		return CommandResult{}, "", 0, 0, "", err
	}
	repo := storage.CanonicalKey(payload.Repository.FullName)
	if repo == "" || payload.Issue.Number == 0 {
		return CommandResult{}, "", 0, 0, "", fmt.Errorf("durable issue_comment terminal notification %s is missing repo or PR", event.DeliveryID)
	}
	requestedBy := ""
	if payload.Comment.User != nil {
		requestedBy = payload.Comment.User.Login
	}
	return result, repo, payload.Issue.Number, installationID, requestedBy, nil
}

// durableCommand is a re-parsed PR comment command with the delivery facts
// its core needs.
type durableCommand struct {
	// receivedAt is when the delivery reached SchemaBot.
	receivedAt     time.Time
	repo           string
	pr             int
	installationID int64
	requestedBy    string
	result         CommandResult
}

// issueCommentCommandCore runs one PR comment command. retry reports whether
// a durable driver should retry the delivery.
type issueCommentCommandCore func(ctx context.Context, h *Handler, c durableCommand) (retry bool, err error)

// issueCommentCommandCoreFor returns the core that runs a PR comment command
// on the request path: the durable core when there is one, else the core of a
// command that always runs on the request path.
func issueCommentCommandCoreFor(name string) (issueCommentCommandCore, bool) {
	if core, ok := durableIssueCommentCores[name]; ok {
		return core, true
	}
	core, ok := requestPathIssueCommentCores[name]
	return core, ok
}

// requestPathIssueCommentCores maps the control commands that are never
// queued for a driver to their cores. Each core records the operator's intent
// durably in storage before it acknowledges it (CO-1).
var requestPathIssueCommentCores = map[string]issueCommentCommandCore{
	action.Stop: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.stopCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	},
	action.Cancel: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.cancelCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	},
}

// durableIssueCommentCores maps each durably dispatched command to the core
// the driver runs for it. It is the one list of that command set: the request
// path enqueues a command when it is here, the driver drives it when it is
// here, and terminal notification answers it when it is here. A command added
// to the table is enqueued and driven together, so the request path can never
// queue a command the driver of the same release would complete unrun.
var durableIssueCommentCores = map[string]issueCommentCommandCore{
	action.Apply: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.applyCommandCore(ctx, c.repo, c.pr, c.result.Environment, c.result.Database, c.installationID, c.requestedBy, c.result)
	},
	action.ApplyConfirm: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.applyConfirmCommandCore(ctx, c.repo, c.pr, c.result.Environment, c.result.Database, c.installationID, c.requestedBy, c.result)
	},
	action.Unlock: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.unlockCommandCore(ctx, c.receivedAt, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	},
	action.Rollback: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.rollbackCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	},
	action.RollbackConfirm: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.rollbackConfirmCommandCore(ctx, c.repo, c.pr, c.result.Environment, c.installationID, c.requestedBy, c.result)
	},
	action.Cutover: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.cutoverCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	},
	action.Start: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.startCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	},
	action.Release: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.releaseCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	},
	action.Freeze: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.freezeApproveCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	},
	action.Revert: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.revertCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	},
	action.SkipRevert: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.skipRevertCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
	},
}

// errDurableCommandNotDriven marks a queued PR comment whose command this
// release has no core for. The driver reschedules such a delivery without
// spending an attempt while it is within unchargedRefusalWindow of receipt, so a
// pod on a newer release can claim it (AV-6).
var errDurableCommandNotDriven = errors.New("this release does not drive the comment's command, so it is left for a release that does")

// gateBlocksAFlagThisReleaseDoesNotSupport reports whether the gate refused a
// flag that this release's parser reads but does not support on the command.
// A later release can add that support, so a queued row refused this way is
// treated like a command this release does not drive.
func gateBlocksAFlagThisReleaseDoesNotSupport(reason issueCommentGateBlockReason) bool {
	switch reason {
	case issueCommentGateAutoConfirm, issueCommentGateDeferCutover, issueCommentGateDatabase,
		issueCommentGateTarget, issueCommentGateShard, issueCommentGateOverride:
		return true
	default:
		return false
	}
}

// durableIssueCommentCommandReady reports whether the driver implements the
// re-parsed command. Routing and usage validity are evaluated by the shared
// gate predicate after this command-set check, so a command outside the
// durable set classifies as not-ready even when it also trips a gate.
func durableIssueCommentCommandReady(result CommandResult) bool {
	_, ok := durableIssueCommentCores[result.Action]
	return ok
}

// settledSummaryAlreadyPosted reports whether the apply settled and its
// terminal summary reached the PR before the handler posted the apply's first
// status comment, as a rollback that finishes in seconds can. The summary is
// then the last word on the PR, and a status comment posted below it would
// read as the apply's latest news. A failed lookup reports false, so the
// status comment posts as it would have.
//
// The check suppresses the comment on a best-effort basis, not by ordering
// the two writers: a summary that posts after this lookup and before the
// status comment's own post still lands above it. The re-check after that
// post finalizes the status comment on the apply's terminal rendering, so
// the comment below the summary reads the same outcome, never a stale one.
func (h *Handler) settledSummaryAlreadyPosted(ctx context.Context, repo string, pr int, apply *storage.Apply) bool {
	current, err := h.service.Storage().Applies().Get(ctx, apply.ID)
	if err != nil {
		h.logger.Warn("failed to re-check apply state before its initial progress comment; posting the comment",
			append(apply.LogAttrs(), "repo", repo, "pr", pr, "error", err)...)
		return false
	}
	if current == nil || !state.IsState(current.State, state.SettledApplyStates...) {
		return false
	}
	summary, err := h.service.Storage().ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	if err != nil {
		h.logger.Warn("failed to look up the summary comment before the initial progress comment; posting the comment",
			append(current.LogAttrs(), "repo", repo, "pr", pr, "error", err)...)
		return false
	}
	if summary == nil || summary.GitHubCommentID == 0 {
		return false
	}
	h.logger.Info("apply settled and its summary is on the PR before its initial progress comment; skipping the progress comment so the summary stays the last word",
		append(current.LogAttrs(), "repo", repo, "pr", pr, "summary_comment_id", summary.GitHubCommentID)...)
	return true
}

// invalidOverrideReasonData is what the comment refusing an --override reason
// says, from the validator's refusal. A refusal it does not know reads as a
// missing reason, whose fix, a reason in quotes, also fixes the others.
func invalidOverrideReasonData(command string, err error) templates.InvalidOverrideReasonData {
	data := templates.InvalidOverrideReasonData{Action: command, Problem: templates.OverrideReasonMissing}
	var tooLong *api.OverrideReasonTooLongError
	switch {
	case errors.As(err, &tooLong):
		data.Problem, data.Length, data.Limit = templates.OverrideReasonTooLong, tooLong.Length, tooLong.Limit
	case errors.Is(err, api.ErrOverrideReasonPlaceholder):
		data.Problem = templates.OverrideReasonPlaceholder
	}
	return data
}
