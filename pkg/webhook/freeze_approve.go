package webhook

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// handleFreezeApproveCommand handles "schemabot freeze approve <ovr-id>": a
// freeze approver approves, on the pull request, the override request that was
// asked for there. The decision is api.Service.ApprovePullRequestOverride;
// this supplies the one fact only the webhook can read, whether the commenter
// is in a team of freeze.github_teams.
//
// Dispatch needs no more authorization than the delivery's signature: the
// approvers are their own list, not the PR command admins and operators, and
// the command touches no schema, plan or check.
func (h *Handler) handleFreezeApproveCommand(repo string, pr int, installationID int64, requestedBy string, result CommandResult) {
	_, _ = h.freezeApproveCommandCore(context.Background(), repo, pr, installationID, requestedBy, result)
}

// freezeApproveCommandCore runs a freeze approve command. It returns a
// disposition for a durable issue_comment driver:
//
//   - retry=true, err!=nil — a failure a later attempt could clear: the
//     approver teams could not be read, or storage failed to read or approve
//     the override request.
//   - retry=true, err wraps errAnswerNotPosted — the durable driver ran the
//     command to a refusal and GitHub failed to take the answer in a way a
//     later request may clear. Re-running the command reaches the same
//     answer and posts it again: a refusal approved nothing, and an approval
//     already recorded for the commenter is announced again rather than
//     recorded twice. Approver membership is read again first, so a
//     commenter who left the approver teams in between, or teams that cannot
//     be read, answers with that outcome even though the approval stays
//     recorded.
//   - retry=false, err=nil — a terminal outcome that is the command's answer:
//     an approval, a refusal SchemaBot words for the commenter (not an
//     approver, an unknown or malformed ID, a request already approved or
//     expired, one asked for elsewhere), a deployment with no service or no
//     freeze override storage, a comment whose author login could not be
//     read, or the silence of a fan-out deployment that does not store the
//     request. Each answer goes out through postTerminalAnswer.
//   - retry=false, err!=nil — a GitHub App resolution failure while reading
//     the approver teams: a re-drive reproduces it and no PR comment could be
//     posted, so the error is recorded on the delivery as its only triage
//     trail.
//
// Retryable failures post their error comment synchronously. Durable
// attempts stay silent because the driver will retry and post the single
// terminal answer if the retry budget is exhausted.
//
// The parent context scopes the command beyond its own timeout: the
// synchronous wrapper passes context.Background(), while a durable driver
// passes its run context so lease loss or shutdown cancels in-flight work.
//
// Every failure is logged where it is classified, so the synchronous wrapper
// can discard the result without losing observability.
func (h *Handler) freezeApproveCommandCore(parent context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel := h.commandContext(parent, commandTimeout)
	defer cancel()

	if h.service == nil {
		h.logger.Error("service not configured for the freeze approve PR command", "repo", repo, "pr", pr, "requested_by", requestedBy)
		return h.postTerminalAnswer(repo, pr, installationID, result,
			templates.RenderFreezeOverrideApprovalFailed("SchemaBot is not configured to approve overrides."))
	}
	teams := h.service.Config().Freeze.GitHubTeams
	approved, err := h.service.ApprovePullRequestOverride(ctx, api.PullRequestApproval{
		Login: requestedBy, Repository: repo, PullRequest: pr, ID: result.OverrideID,
		IsApprover: func(ctx context.Context) (bool, error) {
			// An App never approves, and with no team nobody does.
			if isAppLogin(requestedBy) || len(teams) == 0 {
				return false, nil
			}
			client, err := h.clientForRepo(repo, installationID)
			if err != nil {
				return false, err
			}
			member, _, err := actorInAnyTeam(ctx, client, teams, requestedBy)
			return member, err
		},
	})
	if err != nil {
		return h.answerFreezeApproveFailure(repo, pr, installationID, requestedBy, result, teams, err)
	}
	h.acknowledgeCommandActPoint(repo, pr, installationID, result)
	return h.postTerminalAnswer(repo, pr, installationID, result, templates.RenderFreezeOverrideApproved(templates.FreezeOverrideApprovedData{
		ID:          approved.Identifier,
		Approver:    requestedBy,
		Action:      approved.Action,
		Database:    approved.Database,
		Environment: approved.Environment,
		RequestedBy: strings.TrimPrefix(approved.RequestedBy, storage.GitHubIdentityPrefix),
		Reason:      approved.Reason,
		ExpiresAt:   approved.ExpiresAt,
	}))
}

// answerFreezeApproveFailure replies to an approval that approved nothing and
// returns its disposition, as freezeApproveCommandCore describes. On an
// aggregate repo an unscoped command reaches every deployment, and the
// request is in one deployment's storage, so the others stay silent.
func (h *Handler) answerFreezeApproveFailure(repo string, pr int, installationID int64, requestedBy string, result CommandResult, teams []string, err error) (bool, error) {
	switch {
	case errors.Is(err, storage.ErrFreezeOverrideNotFound) && h.silentOnUnscopedFanOut(repo, result.Tenant):
		h.logger.Info("unscoped fan-out freeze approve names a request not stored on this deployment; staying silent so the owning deployment responds",
			"repo", repo, "pr", pr, "override_request", result.OverrideID, "requested_by", requestedBy)
		return false, nil
	case errors.Is(err, api.ErrInvalidOverrideRequestID) && h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant):
		h.logger.Info("skipping malformed override request ID reply for unscoped fan-out; the leader posts it once",
			"repo", repo, "pr", pr, "requested_by", requestedBy)
		return false, nil
	case errors.Is(err, api.ErrPullRequestCommenterUnknown) && h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant):
		// Every deployment reads the same payload, so each would post the
		// same answer.
		h.logger.Info("skipping unreadable commenter login reply for unscoped fan-out; the leader posts it once",
			"repo", repo, "pr", pr, "override_request", result.OverrideID)
		return false, nil
	}
	h.acknowledgeCommandActPoint(repo, pr, installationID, result)

	wrapped := fmt.Errorf("freeze approve %s on %s#%d: %w", result.OverrideID, repo, pr, err)
	switch refused, isRefusal := errors.AsType[*api.PullRequestApprovalRefusedError](err); {
	case errors.Is(err, api.ErrNotPullRequestApprover):
		h.logger.Warn("freeze approve PR command refused: not an approver",
			"repo", repo, "pr", pr, "override_request", result.OverrideID, "requested_by", requestedBy)
		return h.postTerminalAnswer(repo, pr, installationID, result,
			templates.RenderFreezeOverrideApprovalRefused(notApproverReason(requestedBy, teams)))
	case isRefusal:
		h.logger.Warn("freeze approve PR command refused",
			"repo", repo, "pr", pr, "override_request", result.OverrideID, "requested_by", requestedBy, "reason", refused.Message)
		return h.postTerminalAnswer(repo, pr, installationID, result,
			templates.RenderFreezeOverrideApprovalRefused(refused.Message))
	case errors.Is(err, api.ErrPullRequestApproverUnchecked):
		h.logger.Warn("freeze approve PR command stopped: approver teams could not be read",
			"repo", repo, "pr", pr, "override_request", result.OverrideID, "requested_by", requestedBy, "error", err)
		body := freezeApproverUncheckedComment(requestedBy)
		// A GitHub App resolution failure is deterministic per deployment
		// config, so a re-drive reproduces it; any other cause of the team
		// read failing may clear on a later attempt.
		if errors.Is(err, errGitHubAppResolution) {
			h.postComment(repo, pr, installationID, body)
			return false, wrapped
		}
		h.postFreezeApproveRetryableFailure(repo, pr, installationID, result, body)
		return true, wrapped
	case errors.Is(err, api.ErrPullRequestCommenterUnknown):
		// The login comes from this delivery's payload, so every re-drive
		// reads the same one; a new comment brings a new payload.
		h.logger.Warn("freeze approve PR command stopped: the comment has no usable author login",
			"repo", repo, "pr", pr, "override_request", result.OverrideID, "requested_by", requestedBy, "error", err)
		return h.postTerminalAnswer(repo, pr, installationID, result, templates.RenderFreezeOverrideApprovalUnavailable(
			"SchemaBot could not read who wrote this comment. Comment the command again."))
	case errors.Is(err, api.ErrFreezeOverrideStorageUnavailable):
		// Storage is fixed when the server starts, so no re-drive finds it.
		h.logger.Error("freeze approve PR command stopped: this server has no freeze override storage",
			"repo", repo, "pr", pr, "override_request", result.OverrideID, "requested_by", requestedBy, "error", err)
		return h.postTerminalAnswer(repo, pr, installationID, result, templates.RenderFreezeOverrideApprovalUnavailable(
			"This SchemaBot server has no freeze override storage. An operator must configure it on the server, then you can comment the command again."))
	default:
		h.logger.Error("freeze approve PR command failed",
			"repo", repo, "pr", pr, "override_request", result.OverrideID, "requested_by", requestedBy, "error", err)
		h.postFreezeApproveRetryableFailure(repo, pr, installationID, result,
			templates.RenderFreezeOverrideApprovalFailed("SchemaBot could not approve the override request."))
		return true, wrapped
	}
}

// postFreezeApproveRetryableFailure posts the reply to a freeze approve that
// a later attempt could complete. Under the durable driver it posts nothing:
// the driver re-drives the command and posts one answer if every attempt
// fails.
func (h *Handler) postFreezeApproveRetryableFailure(repo string, pr int, installationID int64, result CommandResult, body string) {
	if result.SuppressRetryComments {
		h.logger.Debug("withholding the freeze approve failure comment because the durable driver will retry the command",
			"repo", repo, "pr", pr, "override_request", result.OverrideID)
		return
	}
	h.postComment(repo, pr, installationID, body)
}

// freezeApproverUncheckedComment is the answer to a freeze approve whose
// approver teams could not be read, on the synchronous path and as the
// durable driver's answer once every attempt has failed.
func freezeApproverUncheckedComment(login string) string {
	return templates.RenderFreezeOverrideApprovalFailed(fmt.Sprintf("SchemaBot could not check whether @%s is a freeze approver.", login))
}

// notApproverReason says why the commenter cannot approve, and whom to ask.
func notApproverReason(login string, teams []string) string {
	switch {
	case isAppLogin(login):
		return "An App cannot approve an override."
	case len(teams) == 0:
		return "Approval from a pull request is not configured: no GitHub team is listed under `freeze.github_teams`."
	default:
		return fmt.Sprintf("@%s is not a member of a team that may approve an override from a pull request (%s).", login, "`"+strings.Join(teams, "`, `")+"`")
	}
}
