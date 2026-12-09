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
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// logControlCommandError logs a failed PR control command at the severity
// matching the error class: internal failures (storage, control request store,
// Tern, or other unexpected errors) log at Error so operators investigate
// them, while operator-actionable rejections such as state conflicts log at
// Warn.
func (h *Handler) logControlCommandError(command, repo string, pr int, applyID, environment, requestedBy string, err error) {
	attrs := []any{
		"repo", repo,
		"pr", pr,
		"apply_id", applyID,
		"environment", environment,
		"requested_by", requestedBy,
		"error", err,
	}
	if api.IsInternalControlError(err) {
		h.logger.Error(command+" PR command failed", attrs...)
	} else {
		h.logger.Warn(command+" PR command rejected", attrs...)
	}
}

// postControlRetryableError posts a control command's error comment for a
// failure a durable driver would retry. Under the durable driver it posts
// nothing: the driver re-drives the command and posts one answer if every
// attempt fails.
func (h *Handler) postControlRetryableError(repo string, pr int, installationID int64, requestedBy string, result CommandResult, command, message string) {
	if result.SuppressRetryComments {
		h.logger.Debug("withholding the control command error comment because the durable driver will retry the command",
			"command", command, "repo", repo, "pr", pr, "apply_id", result.ApplyID, "environment", result.Environment)
		return
	}
	h.postCommandError(repo, pr, installationID, command, result.Environment, requestedBy, message)
}

// loadApplyForPRControl loads the apply a PR control command names and checks
// that it belongs to this PR and environment. A nil apply stops the command
// with the returned disposition: retry=true with a non-nil error for an apply
// read that failed and could succeed on a later attempt, and retry=false with
// a nil error for an answer the same input always reproduces (a missing apply
// ID, an apply that is not found or belongs elsewhere, or a deployment with no
// service or storage configured). Every exit that stops the command has logged
// why, and has posted its comment unless a durable driver will retry it.
func (h *Handler) loadApplyForPRControl(ctx context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult, command string) (*storage.Apply, bool, error) {
	if result.ApplyID == "" {
		if h.silentUsageErrorOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("skipping missing-apply-id reply for unscoped fan-out control command; the leader posts it once",
				"command", command,
				"repo", repo,
				"pr", pr,
				"environment", result.Environment,
				"requested_by", requestedBy)
			return nil, false, nil
		}
		h.postComment(repo, pr, installationID, templates.RenderControlMissingApplyID(h.cliName(), command, result.Environment))
		return nil, false, nil
	}
	if h.service == nil {
		h.logger.Error("service not configured for PR control command",
			"command", command,
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"environment", result.Environment,
			"requested_by", requestedBy)
		h.postCommandError(repo, pr, installationID, command, result.Environment, requestedBy, "SchemaBot service is not configured for "+command+" commands")
		return nil, false, nil
	}
	store := h.service.Storage()
	if store == nil {
		h.logger.Error("storage not configured for PR control command",
			"command", command,
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"environment", result.Environment,
			"requested_by", requestedBy)
		h.postCommandError(repo, pr, installationID, command, result.Environment, requestedBy, "SchemaBot storage is not configured for "+command+" commands")
		return nil, false, nil
	}
	applyStore := store.Applies()
	if applyStore == nil {
		h.logger.Error("apply store not configured for PR control command",
			"command", command,
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"environment", result.Environment,
			"requested_by", requestedBy)
		h.postCommandError(repo, pr, installationID, command, result.Environment, requestedBy, "SchemaBot apply storage is not configured for "+command+" commands")
		return nil, false, nil
	}
	apply, err := applyStore.GetByApplyIdentifier(ctx, result.ApplyID)
	if err != nil {
		h.logger.Error("failed to load apply for PR control command",
			"command", command,
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"environment", result.Environment,
			"requested_by", requestedBy,
			"error", err)
		h.postControlRetryableError(repo, pr, installationID, requestedBy, result, command, controlApplyLookupFailedMessage(command, result.ApplyID))
		return nil, true, fmt.Errorf("%s command load apply %s for %s#%d: %w", command, result.ApplyID, repo, pr, err)
	}
	if apply == nil {
		// On an aggregate repo an unscoped control command fans out to every
		// deployment, but the apply lives in exactly one tenant's storage. A
		// deployment that doesn't have it is not the owner and stays silent so
		// only the owning deployment answers.
		if h.silentOnUnscopedFanOut(repo, result.Tenant) {
			h.logger.Info("unscoped fan-out control command targets an apply not stored on this deployment; staying silent so the owning deployment responds",
				"command", command,
				"repo", repo,
				"pr", pr,
				"apply_id", result.ApplyID,
				"environment", result.Environment,
				"requested_by", requestedBy)
			return nil, false, nil
		}
		h.logger.Warn("PR control command rejected because apply was not found",
			"command", command,
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"environment", result.Environment,
			"requested_by", requestedBy)
		h.postCommandError(repo, pr, installationID, command, result.Environment, requestedBy, "Apply not found: "+result.ApplyID)
		return nil, false, nil
	}
	if apply.Repository != repo || apply.PullRequest != pr {
		h.logger.Warn("PR control command rejected because apply belongs to another PR",
			"command", command,
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"apply_repo", apply.Repository,
			"apply_pr", apply.PullRequest,
			"environment", result.Environment,
			"requested_by", requestedBy)
		h.postCommandError(repo, pr, installationID, command, result.Environment, requestedBy, "Apply "+result.ApplyID+" is not associated with this PR")
		return nil, false, nil
	}
	if apply.Environment != result.Environment {
		h.logger.Warn("PR control command rejected because environment does not match apply",
			"command", command,
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"apply_environment", apply.Environment,
			"requested_environment", result.Environment,
			"requested_by", requestedBy)
		h.postCommandError(repo, pr, installationID, command, result.Environment, requestedBy,
			fmt.Sprintf("Apply %s belongs to environment %q, not %q", result.ApplyID, apply.Environment, result.Environment))
		return nil, false, nil
	}
	h.acknowledgeCommandActPoint(repo, pr, installationID, result)
	return apply, false, nil
}

// controlOutcome is how a PR control command ended in runControlCommand. A
// nil resp means the command stopped before it was accepted, and retry and
// err carry the disposition the command's core returns; see
// stopCommandCore for the contract.
type controlOutcome[R any] struct {
	resp  *R
	apply *storage.Apply
	retry bool
	err   error
}

// runControlCommand runs the shared lifecycle of a PR control command. It
// loads and authorizes the apply, executes the operation, and converts any
// failure (error, missing response, or rejection) into a PR comment and a
// disposition. On a non-nil resp the caller renders the operation-specific
// acceptance comment, with the apply the command acted on.
//
// Once execute returns without an error the operation has been decided, so a
// missing response or a rejection is the command's answer and is never
// retried: a re-drive would run the operation a second time.
func runControlCommand[R any](
	h *Handler,
	ctx context.Context,
	repo string, pr int, installationID int64, requestedBy string,
	result CommandResult,
	actionName string,
	execute func(ctx context.Context, req apitypes.ControlRequest) (*R, error),
	accepted func(*R) bool,
	errorMessage func(*R) string,
) controlOutcome[R] {
	apply, retry, err := h.loadApplyForPRControl(ctx, repo, pr, installationID, requestedBy, result, actionName)
	if apply == nil {
		return controlOutcome[R]{retry: retry, err: err}
	}
	client, err := h.actorAuthorizationClient(repo, pr, installationID, requestedBy, apply.Database, result.Environment, actionName, result.SuppressRetryComments)
	if err != nil {
		// The gate has already logged the client-creation failure and, unless
		// a durable driver will retry it, posted its authorization-unavailable
		// comment; it fails closed for this delivery. A GitHub App resolution
		// failure is deterministic per deployment config, so a re-drive
		// reproduces it and the error is recorded on the delivery instead; any
		// other cause (an installation token fetch, for example) may clear on
		// a later attempt.
		wrapped := fmt.Errorf("%s command actor authorization client %s#%d: %w", actionName, repo, pr, err)
		return controlOutcome[R]{retry: !errors.Is(err, errGitHubAppResolution), err: wrapped}
	}
	// The gate logs its outcome and posts the comment that tells the two
	// apart: an evaluation failure (authErr) may clear on a later attempt and
	// its comment is withheld under a durable driver, while a block on the
	// merits is the command's answer.
	blocked, authErr := h.enforcePRCommandActorAuthorization(ctx, client, repo, pr, installationID, requestedBy, apply.Database, apply.DatabaseType, result.Environment, actionName, result.SuppressRetryComments)
	if authErr != nil {
		return controlOutcome[R]{retry: true, err: fmt.Errorf("%s command actor authorization gate %s#%d apply %s: %w", actionName, repo, pr, result.ApplyID, authErr)}
	}
	if blocked {
		return controlOutcome[R]{}
	}

	caller := formatGitHubCaller(requestedBy, repo, pr)
	request := apitypes.ControlRequest{
		ApplyID:     result.ApplyID,
		Environment: result.Environment,
		Caller:      caller,
		CommandID:   prControlCommandID(apply, result),
		// GitHub stamps the comment when it is posted, so a start that waits
		// to be delivered is ordered against a stop by when each was sent.
		SentAt: result.RequestedAt,
	}
	if result.OverrideGiven {
		request.Override = result.Override
		ctx = h.withPullRequestOverrideRequester(ctx, client, repo, pr, installationID, requestedBy)
	} else {
		// The commenter is who the gate admits on an approved override. Only
		// asking for one needs the author, so a plain command skips that read.
		ctx = api.WithPullRequestOverrideRequester(ctx, api.PullRequestRequester{Login: requestedBy, Repository: repo, PullRequest: pr})
	}
	resp, err := execute(ctx, request)
	if err != nil {
		h.logControlCommandError(actionName, repo, pr, result.ApplyID, result.Environment, requestedBy, err)
		retry, wrapped := h.answerControlExecuteError(ctx, repo, pr, installationID, requestedBy, result, actionName, err)
		return controlOutcome[R]{retry: retry, err: wrapped}
	}
	if resp == nil {
		h.logger.Error(actionName+" PR command returned no response",
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"environment", result.Environment,
			"requested_by", requestedBy)
		h.postCommandError(repo, pr, installationID, actionName, result.Environment, requestedBy,
			fmt.Sprintf("SchemaBot accepted the %s command but returned no response", actionName))
		return controlOutcome[R]{}
	}
	if !accepted(resp) {
		detail := errorMessage(resp)
		if detail == "" {
			detail = strings.ToUpper(actionName[:1]) + actionName[1:] + " was not accepted"
		}
		h.logger.Warn(actionName+" PR command was not accepted",
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"environment", result.Environment,
			"requested_by", requestedBy,
			"error_message", errorMessage(resp))
		h.postCommandError(repo, pr, installationID, actionName, result.Environment, requestedBy, detail)
		return controlOutcome[R]{}
	}
	return controlOutcome[R]{resp: resp, apply: apply}
}

// prControlCommandID names the operator command a PR comment carries. GitHub
// redelivers a comment with the same comment ID, and only a new comment gets a
// new one, so an operation that records its command once answers a redelivery
// with the outcome of the first run instead of running again. A later comment
// on the same apply has a higher comment ID, so a delayed redelivery of an
// earlier one never undoes what the later comment settled.
func prControlCommandID(apply *storage.Apply, result CommandResult) string {
	if result.CommentID <= 0 {
		return ""
	}
	return storage.NewControlCommandID(apply.ID, result.CommentID)
}

// answerControlExecuteError posts the answer to a control operation that
// returned an error and classifies it for a durable driver. A freeze refusal
// and an operator-actionable rejection are the command's answer. A freeze
// check that could not decide, and an internal failure such as a storage or
// data plane error, may clear on a later attempt, so they are retryable and
// their comment is withheld under a durable driver.
func (h *Handler) answerControlExecuteError(ctx context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult, actionName string, err error) (bool, error) {
	wrapped := fmt.Errorf("%s command apply %s for %s#%d: %w", actionName, result.ApplyID, repo, pr, err)
	if _, refused := errors.AsType[*api.ChangeGateRefusedError](err); refused {
		h.postChangeGateRefusal(repo, pr, installationID, actionName, result.Environment, requestedBy, err)
		return false, nil
	}
	if isChangeGateError(err) {
		if result.SuppressRetryComments {
			h.logger.Debug("withholding the change gate error comment because the durable driver will retry the command",
				"command", actionName, "repo", repo, "pr", pr, "apply_id", result.ApplyID, "environment", result.Environment)
		} else {
			h.postChangeGateRefusal(repo, pr, installationID, actionName, result.Environment, requestedBy, err)
		}
		return true, wrapped
	}
	if api.ControlOperationErrorCode(err) == apitypes.ErrCodeStoppedAfterStart {
		h.postNothingToControl(repo, pr, installationID, actionName, result.Environment, requestedBy, h.stoppedAfterStartReply(ctx, repo, pr, result))
		return false, nil
	}
	refusal, _ := api.AuthoredControlFailureMessage(err)
	if message, ok := nothingToControlMessage(api.ControlOperationErrorCode(err), refusal, result.ApplyID, result.Environment, h.deploymentTenant()); ok {
		h.postNothingToControl(repo, pr, installationID, actionName, result.Environment, requestedBy, message)
		return false, nil
	}
	if api.IsTerminalControlError(err) {
		h.postCommandError(repo, pr, installationID, actionName, result.Environment, requestedBy,
			controlOperationFailureMessage(err, actionName, result.ApplyID, result.Environment))
		return false, nil
	}
	h.postControlRetryableError(repo, pr, installationID, requestedBy, result, actionName,
		controlOperationFailureMessage(err, actionName, result.ApplyID, result.Environment))
	return true, wrapped
}

// stoppedAfterStartReply is the reply to a start refused because a stop was
// sent after it, from the apply as read now (stoppedAfterStartMessage). When
// that read fails, the reply names no state and offers no start.
func (h *Handler) stoppedAfterStartReply(ctx context.Context, repo string, pr int, result CommandResult) string {
	tenant := h.deploymentTenant()
	attrs := []any{"repo", repo, "pr", pr, "apply_id", result.ApplyID, "environment", result.Environment}
	apply, err := h.service.Storage().Applies().GetByApplyIdentifier(ctx, result.ApplyID)
	switch {
	case err != nil:
		h.logger.Warn("failed to reload apply to answer a start refused by a later stop; the reply names no state and offers no start",
			append(attrs, "error", err)...)
		return stoppedAfterStartMessage(result.ApplyID, result.Environment, tenant, "", false)
	case apply == nil:
		h.logger.Warn("apply not found when answering a start refused by a later stop; the reply names no state and offers no start", attrs...)
		return stoppedAfterStartMessage(result.ApplyID, result.Environment, tenant, "", false)
	}
	applyState := state.NormalizeState(apply.State)
	return stoppedAfterStartMessage(result.ApplyID, result.Environment, tenant, applyState, applyStateAdmitsStart(apply, applyState))
}

// withPullRequestOverrideRequester marks ctx with the commenter asking for an
// override, for a start or cutover. Unlike an apply, the command has no fresh
// read of the pull request, so the author comes from FetchPullRequest: the
// delivery's cached read when the actor check already made one, otherwise a
// new read. If the author cannot be read, ctx stays as it is: the gate
// records no request, and the refusal says so.
// client is nil when actor authorization is off.
func (h *Handler) withPullRequestOverrideRequester(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, installationID int64, requestedBy string) context.Context {
	if client == nil {
		var err error
		if client, err = h.clientForRepo(repo, installationID); err != nil {
			h.logger.Warn("override not requested: cannot resolve the GitHub client to read the pull request's author",
				"repo", repo, "pr", pr, "requested_by", requestedBy, "error", err)
			return ctx
		}
	}
	info, err := client.FetchPullRequest(ctx, repo, pr)
	if err != nil || info.User == "" {
		h.logger.Warn("override not requested: cannot read the pull request's author",
			"repo", repo, "pr", pr, "requested_by", requestedBy, "error", err)
		return ctx
	}
	return api.WithPullRequestOverrideRequester(ctx, api.PullRequestRequester{
		Login: requestedBy, Repository: repo, PullRequest: pr, Author: info.User,
	})
}

// handleStopCommand handles the "schemabot stop <apply-id> -e <env>" PR
// comment command by recording durable stop intent for the operator owner.
func (h *Handler) handleStopCommand(repo string, pr int, installationID int64, requestedBy string, result CommandResult) {
	_, _ = h.stopCommandCore(context.Background(), repo, pr, installationID, requestedBy, result)
}

// stopCommandCore runs a stop command. Every PR control command core (stop,
// cancel, start, release, cutover, skip-revert, revert) returns the same
// disposition for a durable issue_comment driver:
//
//   - retry=true, err!=nil — a failure a later attempt could clear: the
//     apply read, the authorization gate's evaluation or client, a change
//     gate that could not decide, or an internal failure of the operation
//     itself (storage, the control request store, or the data plane).
//   - retry=false, err=nil — a terminal outcome that is the command's answer:
//     an accepted operation, an apply that is missing or belongs elsewhere,
//     an authorization block on the merits, a freeze refusal, or a rejection
//     the requester can act on, such as a state conflict. Once the operation
//     returns without an error it has been decided, so a missing response or
//     a rejection is never retried.
//   - retry=false, err!=nil — a GitHub App resolution failure for the
//     authorization client: a re-drive reproduces it and no PR comment could
//     be posted, so the error is recorded on the delivery as its only triage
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
func (h *Handler) stopCommandCore(parent context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel := h.commandContext(parent, commandTimeout)
	defer cancel()

	outcome := runControlCommand(h, ctx, repo, pr, installationID, requestedBy, result, action.Stop,
		h.service.ExecuteStop,
		func(r *apitypes.StopResponse) bool { return r.Accepted },
		func(r *apitypes.StopResponse) string { return r.ErrorMessage })
	resp := outcome.resp
	if resp == nil {
		return outcome.retry, outcome.err
	}

	h.logger.Info("stop PR command accepted",
		"repo", repo,
		"pr", pr,
		"apply_id", result.ApplyID,
		"environment", result.Environment,
		"requested_by", requestedBy,
		"apply_status", resp.Status,
		"stopped_count", resp.StoppedCount,
		"skipped_count", resp.SkippedCount)
	h.postComment(repo, pr, installationID, templates.RenderStopCommandAccepted(templates.StopCommandAcceptedData{
		ApplyID:      result.ApplyID,
		Environment:  result.Environment,
		RequestedBy:  requestedBy,
		Status:       resp.Status,
		StoppedCount: resp.StoppedCount,
		SkippedCount: resp.SkippedCount,
	}))
	return false, nil
}

// handleCancelCommand handles the "schemabot cancel <apply-id> -e <env>" PR
// comment command by recording durable cancel intent for the operator owner.
func (h *Handler) handleCancelCommand(repo string, pr int, installationID int64, requestedBy string, result CommandResult) {
	_, _ = h.cancelCommandCore(context.Background(), repo, pr, installationID, requestedBy, result)
}

// cancelCommandCore runs a cancel command and returns its disposition for a
// durable driver, as stopCommandCore describes.
func (h *Handler) cancelCommandCore(parent context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel := h.commandContext(parent, commandTimeout)
	defer cancel()

	outcome := runControlCommand(h, ctx, repo, pr, installationID, requestedBy, result, action.Cancel,
		h.service.ExecuteCancel,
		func(r *apitypes.CancelResponse) bool { return r.Accepted },
		func(r *apitypes.CancelResponse) string { return r.ErrorMessage })
	resp, apply := outcome.resp, outcome.apply
	if resp == nil {
		return outcome.retry, outcome.err
	}

	h.logger.Info("cancel PR command accepted",
		"repo", repo,
		"pr", pr,
		"apply_id", result.ApplyID,
		"environment", result.Environment,
		"requested_by", requestedBy,
		"apply_status", resp.Status,
		"cancelled_count", resp.CancelledCount,
		"skipped_count", resp.SkippedCount)
	h.postComment(repo, pr, installationID, templates.RenderCancelCommandAccepted(templates.CancelCommandAcceptedData{
		ApplyID:        result.ApplyID,
		Environment:    result.Environment,
		DatabaseType:   apply.DatabaseType,
		RequestedBy:    requestedBy,
		Status:         resp.Status,
		CancelledCount: resp.CancelledCount,
		SkippedCount:   resp.SkippedCount,
	}))
	return false, nil
}

// handleStartCommand handles the "schemabot start <apply-id> -e <env>" PR
// comment command by recording durable start intent for the operator owner.
func (h *Handler) handleStartCommand(repo string, pr int, installationID int64, requestedBy string, result CommandResult) {
	_, _ = h.startCommandCore(context.Background(), repo, pr, installationID, requestedBy, result)
}

// queuedStartWithoutSentTime reports whether a start command the durable
// driver runs carries no time its comment was posted. A queued start runs
// after it was sent, so it is ordered against stops by that time (CO-4); with
// none it would read as sent now and could resume a schema change that a
// later stop keeps stopped. A start handled as it arrives is sent now, so it
// needs no posted time.
func queuedStartWithoutSentTime(result CommandResult) bool {
	return result.SuppressRetryComments && result.RequestedAt.IsZero()
}

// startCommandCore runs a start command and returns its disposition for a
// durable driver, as stopCommandCore describes. Recording the start's
// acknowledgement is best-effort and logs its own failures, so it never
// changes the disposition of a start that was accepted.
func (h *Handler) startCommandCore(parent context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel := h.commandContext(parent, commandTimeout)
	defer cancel()

	if queuedStartWithoutSentTime(result) {
		h.logger.Warn("durable start command refused because its comment carries no posted time to order it against a stop",
			"repo", repo, "pr", pr, "apply_id", result.ApplyID, "environment", result.Environment,
			"requested_by", requestedBy, "delivery_id", result.DeliveryID, "comment_id", result.CommentID)
		start := "`" + templates.TenantCommand("schemabot start "+result.ApplyID, result.Environment, h.deploymentTenant()) + "`"
		h.postCommandError(repo, pr, installationID, action.Start, result.Environment, requestedBy,
			fmt.Sprintf("SchemaBot could not tell when this start was sent, so it cannot tell whether a later stop keeps apply `%s` stopped. To resume it, comment %s again.", result.ApplyID, start))
		return false, nil
	}

	// A command that already ran is answered with how that run ended, which
	// may be a start that failed. Its own reply says so; the refusal comment
	// would quote the failure, whose text is internal.
	outcome := runControlCommand(h, ctx, repo, pr, installationID, requestedBy, result, action.Start,
		h.service.ExecuteStart,
		func(r *apitypes.StartResponse) bool {
			return r.Accepted || r.Status == apitypes.ControlStatusAlreadyHandled
		},
		func(r *apitypes.StartResponse) string { return r.ErrorMessage })
	resp := outcome.resp
	if resp == nil {
		return outcome.retry, outcome.err
	}
	if resp.Status == apitypes.ControlStatusAlreadyHandled {
		// No acknowledgement is recorded: it belongs to the command's first
		// run, and this reply promises no resume a withdrawal notice would
		// need to follow.
		if h.settledControlCommandAlreadyAnswered(ctx, outcome.apply, storage.ControlOperationStart, result, resp.Accepted) {
			return false, nil
		}
		h.postStartCommandAlreadyHandled(ctx, repo, pr, installationID, requestedBy, result, resp)
		return false, nil
	}

	h.logger.Info("start PR command accepted",
		"repo", repo,
		"pr", pr,
		"apply_id", result.ApplyID,
		"environment", result.Environment,
		"requested_by", requestedBy,
		"apply_status", resp.Status,
		"started_count", resp.StartedCount,
		"skipped_count", resp.SkippedCount)
	if h.controlCommandAlreadyAnswered(ctx, outcome.apply, storage.ControlOperationStart, result) {
		return false, nil
	}
	commentID := h.postCommentBestEffortID(repo, pr, installationID, templates.RenderStartCommandAccepted(templates.StartCommandAcceptedData{
		ApplyID:      result.ApplyID,
		Environment:  result.Environment,
		RequestedBy:  requestedBy,
		Status:       resp.Status,
		StartedCount: resp.StartedCount,
		SkippedCount: resp.SkippedCount,
	}))
	h.recordStartAcknowledged(ctx, repo, pr, installationID, result.ApplyID, result.Environment, formatGitHubCaller(requestedBy, repo, pr),
		answeredCommandID(outcome.apply, result, commentID))
	return false, nil
}

// controlCommandAlreadyAnswered reports whether the PR already has the answer
// to the command result carries: the apply's request for operation is still
// pending for that command and records that the command's answer landed. A
// re-drive of the command then posts nothing, such as one that runs again
// because its first run was cancelled after posting the answer. A command
// whose answer never landed, as when its run stopped after recording the
// request, is answered again. A newer comment is a command of its own and is
// answered whatever an earlier command received. A failed read answers the
// command again, since a second answer is better than none.
func (h *Handler) controlCommandAlreadyAnswered(ctx context.Context, apply *storage.Apply, operation storage.ControlOperation, result CommandResult) bool {
	return h.controlRequestRecordsAnswer(ctx, apply, operation, result, "pending", (*storage.ApplyControlRequest).PendingForControlCommand)
}

// settledControlCommandAlreadyAnswered reports whether a command that already
// ran, whose request has settled, needs no reply of how its run ended: the
// run took effect, and the settled request records that the command's answer
// landed on the PR, so the PR already says the command was accepted and that
// is how it ended. A run that did not take effect is answered, since the PR
// says only that it was accepted. A failed read answers the command, as
// controlCommandAlreadyAnswered describes.
func (h *Handler) settledControlCommandAlreadyAnswered(ctx context.Context, apply *storage.Apply, operation storage.ControlOperation, result CommandResult, tookEffect bool) bool {
	if !tookEffect {
		h.logger.Debug("control command already ran and did not take effect; answering with how it ended",
			append(apply.LogAttrs(), "operation", operation, "comment_id", result.CommentID)...)
		return false
	}
	return h.controlRequestRecordsAnswer(ctx, apply, operation, result, "settled", (*storage.ApplyControlRequest).SettledByControlCommand)
}

// controlRequestRecordsAnswer reports whether the apply's request for
// operation is in the phase inPhase checks for the command result carries,
// and records that the command's answer landed on the PR. phase names the
// phase in logs.
func (h *Handler) controlRequestRecordsAnswer(ctx context.Context, apply *storage.Apply, operation storage.ControlOperation, result CommandResult, phase string, inPhase func(*storage.ApplyControlRequest, string) (bool, error)) bool {
	commandID := prControlCommandID(apply, result)
	if commandID == "" {
		h.logger.Debug("PR command carries no command ID, so no recorded answer can cover it; answering it",
			append(apply.LogAttrs(), "operation", operation, "comment_id", result.CommentID)...)
		return false
	}
	attrs := append(apply.LogAttrs(), "operation", operation, "command_id", commandID, "request_phase", phase)
	req, err := h.service.Storage().ControlRequests().GetByOperation(ctx, apply.ID, operation)
	if err != nil {
		h.logger.Warn("failed to read the control request to check whether the PR already has this command's answer; answering it again",
			append(attrs, "error", err)...)
		return false
	}
	matches, err := inPhase(req, commandID)
	if err != nil {
		h.logger.Warn("failed to read the command on the control request to check whether the PR already has this command's answer; answering it again",
			append(attrs, "error", err)...)
		return false
	}
	if !matches {
		h.logger.Debug("control request is not in this phase for this command; answering it", attrs...)
		return false
	}
	notice, _, err := decodePRNotice(req)
	if err != nil {
		h.logger.Warn("failed to read the PR notice state of the control request; answering the command again",
			append(attrs, "error", err)...)
		return false
	}
	if !slices.Contains(notice.AcknowledgedCommands, commandID) {
		h.logger.Debug("control request does not record that this command's answer landed on the PR; answering it", attrs...)
		return false
	}
	h.logger.Info("control command re-driven, and the PR already has its answer; posting nothing", attrs...)
	return true
}

// answeredCommandID is the command whose answer landed on the PR as the
// comment commentID, or empty when the answer did not land, so a re-drive of
// the command answers it again.
func answeredCommandID(apply *storage.Apply, result CommandResult, commentID int64) string {
	if commentID == 0 {
		return ""
	}
	return prControlCommandID(apply, result)
}

// postControlAcknowledgement posts body as the answer to an accepted PR control
// command and records on the apply's request for operation that the answer
// landed. A re-drive of a command whose answer is already on the PR posts
// nothing (controlCommandAlreadyAnswered). The check, the post and the record
// are separate steps, so this holds for runs that follow one another: two
// runs that overlap, or a run that stops between the post and the record,
// each answer, which is the side to fail on, since no command goes unanswered.
func (h *Handler) postControlAcknowledgement(ctx context.Context, repo string, pr int, installationID int64, apply *storage.Apply, operation storage.ControlOperation, result CommandResult, body string) {
	if h.controlCommandAlreadyAnswered(ctx, apply, operation, result) {
		return
	}
	commentID := h.postCommentBestEffortID(repo, pr, installationID, body)
	commandID := answeredCommandID(apply, result, commentID)
	if commandID == "" {
		h.logger.Debug("no PR command answer to record: the comment did not land or carries no command",
			append(apply.LogAttrs(), "operation", operation, "comment_id", result.CommentID)...)
		return
	}
	h.recordControlAcknowledged(ctx, apply, operation, commandID)
}

// recordControlAcknowledged records on the apply's request for operation that
// commandID's answer is on the PR. The answer has already been posted, so the
// record is written even when the command's run was cancelled since. It is
// best-effort: a failure is logged, and a re-drive of the command answers it
// again.
func (h *Handler) recordControlAcknowledged(ctx context.Context, apply *storage.Apply, operation storage.ControlOperation, commandID string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer cancel()
	attrs := append(apply.LogAttrs(), "operation", operation, "command_id", commandID)
	update, err := updatePRNotice(ctx, h.service.Storage().ControlRequests(), apply.ID, operation, func(_ *storage.ApplyControlRequest, notice *prNotice) bool {
		return notice.acknowledgeCommand(commandID)
	})
	switch {
	case err != nil:
		h.logger.Warn("failed to record that the PR has the control command's answer; a re-drive of the command answers it again",
			append(attrs, "error", err)...)
	case !update.found:
		h.logger.Warn("control request not found when recording that the PR has the command's answer; a re-drive of the command answers it again", attrs...)
	case !update.applied:
		h.logger.Debug("the PR's answer to the control command was already recorded", attrs...)
	default:
		h.logger.Debug("recorded that the PR has the control command's answer", attrs...)
	}
}

// postStartCommandAlreadyHandled answers a start command that already ran with
// how that run ended. The apply is read again after the start intake answered,
// since it can finish or be superseded while the command is authorized, and
// the reply offers a start only when the apply's state as read now admits one.
// When that read fails, the reply names no state and offers no start.
func (h *Handler) postStartCommandAlreadyHandled(ctx context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult, resp *apitypes.StartResponse) {
	data := templates.StartCommandAlreadyHandledData{
		ApplyID:     result.ApplyID,
		Environment: result.Environment,
		RequestedBy: requestedBy,
		Tenant:      h.deploymentTenant(),
		Failed:      !resp.Accepted,
	}
	attrs := []any{"repo", repo, "pr", pr, "apply_id", result.ApplyID, "environment", result.Environment}
	apply, err := h.service.Storage().Applies().GetByApplyIdentifier(ctx, result.ApplyID)
	switch {
	case err != nil:
		h.logger.Warn("failed to reload apply to answer a start command that already ran; the reply names no state and offers no start",
			append(attrs, "error", err)...)
	case apply == nil:
		h.logger.Warn("apply not found when answering a start command that already ran; the reply names no state and offers no start", attrs...)
	default:
		attrs = apply.LogAttrs()
		data.ApplyState = state.NormalizeState(apply.State)
		data.Startable = applyStateAdmitsStart(apply, data.ApplyState)
		data.Settled = state.IsState(data.ApplyState, state.SettledApplyStates...)
	}
	h.logger.Info("start PR command already ran; answering with its outcome instead of starting again",
		append(attrs, "requested_by", requestedBy, "comment_id", result.CommentID,
			"failed", !resp.Accepted, "error_message", resp.ErrorMessage)...)
	h.postComment(repo, pr, installationID, templates.RenderStartCommandAlreadyHandled(data))
}

// applyStateAdmitsStart reports whether the apply's own state admits a new
// start, by the rules the start intake applies to it: no other apply
// superseded it, and it waits for its deploy, or is stopped and does not defer
// its deploy. A running apply is left out, since only its task rows can say
// whether anything is left to start. The intake's other refusals, such as a
// stop still pending or no stopped tasks to resume, answer a start that
// reaches them with their own reason.
func applyStateAdmitsStart(apply *storage.Apply, applyState string) bool {
	if apply.SupersededBy != "" {
		return false
	}
	if state.IsState(applyState, state.Apply.WaitingForDeploy) {
		return true
	}
	return state.IsState(applyState, state.Apply.Stopped) && !apply.GetOptions().DeferDeploy
}

// recordStartAcknowledged records on the start request that its
// acknowledgement has landed on the PR, and posts the withdrawal notice if a
// stop from outside the PR withdrew the start first. That stop holds its notice
// back until the acknowledgement is recorded, so the PR ends on the withdrawal
// rather than on an acknowledgement promising a resume. Both sides decide under
// the start request's row lock, so the notice is posted once, by whichever
// side finds both facts recorded.
//
// A non-empty commandID is the start command whose answer landed on the PR,
// recorded in the same write so a re-drive of it posts nothing
// (controlCommandAlreadyAnswered). The answer has already been posted, so the
// record is written even when the command's run was cancelled since.
func (h *Handler) recordStartAcknowledged(ctx context.Context, repo string, pr int, installationID int64, applyID, environment, caller, commandID string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
	defer cancel()
	attrs := []any{"repo", repo, "pr", pr, "apply_id", applyID, "environment", environment, "command_id", commandID}
	stor := h.service.Storage()
	apply, err := stor.Applies().GetByApplyIdentifier(ctx, applyID)
	if err != nil {
		h.logger.Warn("failed to load apply to record its start acknowledgement; a stop that withdrew the start before the acknowledgement landed is not reported on the PR",
			append(attrs, "error", err)...)
		return
	}
	if apply == nil {
		h.logger.Warn("apply not found when recording its start acknowledgement; a stop that withdrew the start before the acknowledgement landed is not reported on the PR", attrs...)
		return
	}
	// callerStart is set on every run of mark, which reruns on a lock retry.
	callerStart := false
	update, err := updatePRNotice(ctx, stor.ControlRequests(), apply.ID, storage.ControlOperationStart, func(start *storage.ApplyControlRequest, notice *prNotice) bool {
		changed := notice.acknowledgeCommand(commandID)
		callerStart = start.RequestedBy == caller
		if callerStart {
			notice.Acknowledged = true
			changed = true
		}
		return changed
	})
	switch {
	case err != nil:
		h.logger.Warn("failed to record start acknowledgement; a stop that withdrew the start before the acknowledgement landed is not reported on the PR, and a re-drive of the command answers it again",
			append(attrs, "error", err)...)
	case !update.found:
		h.logger.Warn("start request not found when recording its acknowledgement; a stop that withdrew the start before the acknowledgement landed is not reported on the PR", attrs...)
	case !callerStart:
		h.logger.Info("start request was re-armed by a start from another caller before its acknowledgement was recorded; that start's own acknowledgement owns the PR notice", attrs...)
	case update.claimed:
		h.postStartWithdrawnAfterAcknowledgement(ctx, repo, pr, installationID, apply, attrs)
	case update.notice.Notified:
		h.logger.Debug("start acknowledged; the withdrawal notice was already posted", attrs...)
	default:
		h.logger.Debug("start acknowledged; no stop has withdrawn it, and a stop that does posts its own notice", attrs...)
	}
}

// postStartWithdrawnAfterAcknowledgement posts the withdrawal notice a stop
// held back until the start's acknowledgement landed, naming the stopper when
// the stop request records a GitHub user.
func (h *Handler) postStartWithdrawnAfterAcknowledgement(ctx context.Context, repo string, pr int, installationID int64, apply *storage.Apply, attrs []any) {
	stoppedBy, stoppedByFreeze := "", ""
	stop, err := h.service.Storage().ControlRequests().GetByOperation(ctx, apply.ID, storage.ControlOperationStop)
	switch {
	case err != nil:
		h.logger.Warn("failed to read the stop that withdrew an acknowledged start; telling the PR without naming who stopped it",
			append(attrs, "error", err)...)
	case stop == nil:
		h.logger.Warn("no stop request found for a withdrawn start; telling the PR without naming who stopped it", attrs...)
	default:
		stoppedBy = actorFromCaller(stop.RequestedBy)
		stoppedByFreeze, _ = storage.FreezeFromStopCaller(stop.RequestedBy)
	}
	h.logger.Info("start was withdrawn by a stop before its acknowledgement landed; telling the PR after the acknowledgement", attrs...)
	h.postComment(repo, pr, installationID, templates.RenderStartWithdrawn(templates.StartWithdrawnData{
		ApplyID:         apply.ApplyIdentifier,
		Environment:     apply.Environment,
		StoppedBy:       stoppedBy,
		StoppedByFreeze: stoppedByFreeze,
	}))
}

// handleReleaseCommand handles the "schemabot release <apply-id> -e <env>" PR
// comment command by recording a durable release latch so the operator lets a
// rollout paused after an on_failure=pause failure proceed.
func (h *Handler) handleReleaseCommand(repo string, pr int, installationID int64, requestedBy string, result CommandResult) {
	_, _ = h.releaseCommandCore(context.Background(), repo, pr, installationID, requestedBy, result)
}

// releaseCommandCore runs a release command and returns its disposition for a
// durable driver, as stopCommandCore describes.
func (h *Handler) releaseCommandCore(parent context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel := h.commandContext(parent, commandTimeout)
	defer cancel()

	// A command that already ran is answered with how that run ended, which
	// may be a release that did not take effect. Its own reply says so; the
	// refusal comment would quote the failure, whose text is internal.
	outcome := runControlCommand(h, ctx, repo, pr, installationID, requestedBy, result, action.Release,
		h.service.ExecuteRelease,
		func(r *apitypes.ReleaseResponse) bool {
			return r.Accepted || r.Status == apitypes.ControlStatusAlreadyHandled
		},
		func(r *apitypes.ReleaseResponse) string { return r.ErrorMessage })
	resp := outcome.resp
	if resp == nil {
		return outcome.retry, outcome.err
	}
	if resp.Status == apitypes.ControlStatusAlreadyHandled {
		if h.settledControlCommandAlreadyAnswered(ctx, outcome.apply, storage.ControlOperationRelease, result, resp.Accepted) {
			return false, nil
		}
		h.logger.Info("release PR command already ran; answering with its outcome instead of releasing again",
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"environment", result.Environment,
			"requested_by", requestedBy,
			"comment_id", result.CommentID,
			"released", resp.Accepted,
			"apply_state", outcome.apply.State,
			"error_message", resp.ErrorMessage)
		// The apply as loaded for this command says whether release still
		// applies, so the reply offers a retry only when one would be admitted.
		applyState := state.NormalizeState(outcome.apply.State)
		h.postComment(repo, pr, installationID, templates.RenderReleaseCommandAlreadyHandled(templates.ReleaseCommandAlreadyHandledData{
			ApplyID:     result.ApplyID,
			Environment: result.Environment,
			RequestedBy: requestedBy,
			Tenant:      h.deploymentTenant(),
			Released:    resp.Accepted,
			ApplyState:  applyState,
			Terminal:    state.IsTerminalApplyState(applyState),
			Paused:      state.IsState(applyState, state.Apply.Paused),
		}))
		return false, nil
	}

	h.logger.Info("release PR command accepted",
		"repo", repo,
		"pr", pr,
		"apply_id", result.ApplyID,
		"environment", result.Environment,
		"requested_by", requestedBy,
		"apply_status", resp.Status)
	h.postControlAcknowledgement(ctx, repo, pr, installationID, outcome.apply, storage.ControlOperationRelease, result, templates.RenderReleaseCommandAccepted(templates.ReleaseCommandAcceptedData{
		ApplyID:     result.ApplyID,
		Environment: result.Environment,
		RequestedBy: requestedBy,
		Status:      resp.Status,
	}))
	return false, nil
}

// handleCutoverCommand handles the "schemabot cutover <apply-id> -e <env>" PR
// comment command by recording durable cutover intent for the operator owner.
func (h *Handler) handleCutoverCommand(repo string, pr int, installationID int64, requestedBy string, result CommandResult) {
	_, _ = h.cutoverCommandCore(context.Background(), repo, pr, installationID, requestedBy, result)
}

// cutoverCommandCore runs a cutover command and returns its disposition for a
// durable driver, as stopCommandCore describes.
func (h *Handler) cutoverCommandCore(parent context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel := h.commandContext(parent, commandTimeout)
	defer cancel()

	// A command that already ran is answered with how that run ended, which
	// may be a cutover that failed. Its own reply says so; the refusal comment
	// would quote the failure, whose text is internal.
	outcome := runControlCommand(h, ctx, repo, pr, installationID, requestedBy, result, action.Cutover,
		h.service.ExecuteCutover,
		func(r *apitypes.ControlResponse) bool {
			return r.Accepted || r.Status == apitypes.ControlStatusAlreadyHandled
		},
		func(r *apitypes.ControlResponse) string { return r.ErrorMessage })
	resp := outcome.resp
	if resp == nil {
		return outcome.retry, outcome.err
	}
	if resp.Status == apitypes.ControlStatusAlreadyHandled {
		if h.settledControlCommandAlreadyAnswered(ctx, outcome.apply, storage.ControlOperationCutover, result, resp.Accepted) {
			return false, nil
		}
		h.logger.Info("cutover PR command already ran; answering with its outcome instead of running the cutover again",
			"repo", repo,
			"pr", pr,
			"apply_id", result.ApplyID,
			"environment", result.Environment,
			"requested_by", requestedBy,
			"comment_id", result.CommentID,
			"cutover_ran", resp.Accepted,
			"apply_state", outcome.apply.State,
			"error_message", resp.ErrorMessage)
		// The apply as loaded for this command says whether cutover still
		// applies, so the reply offers a retry only when one would be admitted.
		applyState := state.NormalizeState(outcome.apply.State)
		h.postComment(repo, pr, installationID, templates.RenderCutoverCommandAlreadyHandled(templates.CutoverCommandAlreadyHandledData{
			ApplyID:           result.ApplyID,
			Environment:       result.Environment,
			RequestedBy:       requestedBy,
			Tenant:            h.deploymentTenant(),
			CutoverRan:        resp.Accepted,
			ApplyState:        applyState,
			Terminal:          state.IsTerminalApplyState(applyState),
			WaitingForCutover: state.IsState(applyState, state.Apply.WaitingForCutover),
		}))
		return false, nil
	}

	h.logger.Info("cutover PR command accepted",
		"repo", repo,
		"pr", pr,
		"apply_id", result.ApplyID,
		"environment", result.Environment,
		"requested_by", requestedBy,
		"apply_status", resp.Status)
	h.postControlAcknowledgement(ctx, repo, pr, installationID, outcome.apply, storage.ControlOperationCutover, result, templates.RenderCutoverCommandAccepted(templates.CutoverCommandAcceptedData{
		ApplyID:     result.ApplyID,
		Environment: result.Environment,
		RequestedBy: requestedBy,
		Status:      resp.Status,
	}))
	return false, nil
}

// handleSkipRevertCommand handles the "schemabot skip-revert <apply-id> -e
// <env>" PR comment command, which closes an apply's revert window early.
func (h *Handler) handleSkipRevertCommand(repo string, pr int, installationID int64, requestedBy string, result CommandResult) {
	_, _ = h.skipRevertCommandCore(context.Background(), repo, pr, installationID, requestedBy, result)
}

// skipRevertCommandCore runs a skip-revert command and returns its
// disposition for a durable driver, as stopCommandCore describes.
func (h *Handler) skipRevertCommandCore(parent context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel := h.commandContext(parent, commandTimeout)
	defer cancel()

	// A command that already ran is answered with how that run ended, which
	// may be a skip-revert that did not take effect. Its own reply says so; the
	// refusal comment would quote the failure, whose text is internal.
	outcome := runControlCommand(h, ctx, repo, pr, installationID, requestedBy, result, action.SkipRevert,
		h.service.ExecuteSkipRevert,
		acceptedOrAlreadyHandled,
		func(r *apitypes.ControlResponse) string { return r.ErrorMessage })
	resp := outcome.resp
	if resp == nil {
		return outcome.retry, outcome.err
	}
	if resp.Status == apitypes.ControlStatusAlreadyHandled {
		if h.settledControlCommandAlreadyAnswered(ctx, outcome.apply, storage.ControlOperationSkipRevert, result, resp.Accepted) {
			return false, nil
		}
		h.postRevertWindowCommandAlreadyHandled(repo, pr, installationID, requestedBy, result, action.SkipRevert, outcome.apply, resp,
			templates.RenderSkipRevertCommandAlreadyHandled)
		return false, nil
	}

	h.logger.Info("skip-revert PR command accepted",
		"repo", repo,
		"pr", pr,
		"apply_id", result.ApplyID,
		"environment", result.Environment,
		"requested_by", requestedBy)
	h.postControlAcknowledgement(ctx, repo, pr, installationID, outcome.apply, storage.ControlOperationSkipRevert, result, templates.RenderSkipRevertCommandAccepted(templates.SkipRevertCommandAcceptedData{
		ApplyID:     result.ApplyID,
		Environment: result.Environment,
		RequestedBy: requestedBy,
	}))
	return false, nil
}

// handleRevertCommand handles the "schemabot revert <apply-id> -e <env>" PR
// comment command, which reverts a completed apply inside its revert window.
func (h *Handler) handleRevertCommand(repo string, pr int, installationID int64, requestedBy string, result CommandResult) {
	_, _ = h.revertCommandCore(context.Background(), repo, pr, installationID, requestedBy, result)
}

// revertCommandCore runs a revert command and returns its disposition for a
// durable driver, as stopCommandCore describes.
func (h *Handler) revertCommandCore(parent context.Context, repo string, pr int, installationID int64, requestedBy string, result CommandResult) (bool, error) {
	ctx, cancel := h.commandContext(parent, commandTimeout)
	defer cancel()

	// A command that already ran is answered with how that run ended, as
	// skipRevertCommandCore describes.
	outcome := runControlCommand(h, ctx, repo, pr, installationID, requestedBy, result, action.Revert,
		h.service.ExecuteRevert,
		acceptedOrAlreadyHandled,
		func(r *apitypes.ControlResponse) string { return r.ErrorMessage })
	resp := outcome.resp
	if resp == nil {
		return outcome.retry, outcome.err
	}
	if resp.Status == apitypes.ControlStatusAlreadyHandled {
		if h.settledControlCommandAlreadyAnswered(ctx, outcome.apply, storage.ControlOperationRevert, result, resp.Accepted) {
			return false, nil
		}
		h.postRevertWindowCommandAlreadyHandled(repo, pr, installationID, requestedBy, result, action.Revert, outcome.apply, resp,
			templates.RenderRevertCommandAlreadyHandled)
		return false, nil
	}

	h.logger.Info("revert PR command accepted",
		"repo", repo,
		"pr", pr,
		"apply_id", result.ApplyID,
		"environment", result.Environment,
		"requested_by", requestedBy)
	h.postControlAcknowledgement(ctx, repo, pr, installationID, outcome.apply, storage.ControlOperationRevert, result, templates.RenderRevertCommandAccepted(templates.RevertCommandAcceptedData{
		ApplyID:     result.ApplyID,
		Environment: result.Environment,
		RequestedBy: requestedBy,
	}))
	return false, nil
}

// acceptedOrAlreadyHandled reports whether a control response is answered as
// the command's own reply rather than as a refusal: the control was accepted,
// or the command already ran and its reply says how that run ended.
func acceptedOrAlreadyHandled(r *apitypes.ControlResponse) bool {
	return r.Accepted || r.Status == apitypes.ControlStatusAlreadyHandled
}

// postRevertWindowCommandAlreadyHandled answers a revert or skip-revert command
// that already ran with how that run ended. The apply as loaded for this
// command says whether its revert window is still open, so the reply offers a
// retry only when one would be admitted.
func (h *Handler) postRevertWindowCommandAlreadyHandled(repo string, pr int, installationID int64, requestedBy string, result CommandResult, command string, apply *storage.Apply, resp *apitypes.ControlResponse, render func(templates.RevertWindowCommandAlreadyHandledData) string) {
	h.logger.Info(command+" PR command already ran; answering with its outcome instead of sending it again",
		"repo", repo,
		"pr", pr,
		"apply_id", result.ApplyID,
		"environment", result.Environment,
		"requested_by", requestedBy,
		"comment_id", result.CommentID,
		"ran", resp.Accepted,
		"apply_state", apply.State,
		"error_message", resp.ErrorMessage)
	applyState := state.NormalizeState(apply.State)
	h.postComment(repo, pr, installationID, render(templates.RevertWindowCommandAlreadyHandledData{
		ApplyID:        result.ApplyID,
		Environment:    result.Environment,
		RequestedBy:    requestedBy,
		Tenant:         h.deploymentTenant(),
		Ran:            resp.Accepted,
		ApplyState:     applyState,
		Terminal:       state.IsTerminalApplyState(applyState),
		InRevertWindow: state.IsState(applyState, state.Apply.RevertWindow),
	}))
}

// reportQueuedStartWithdrawn tells an apply's PR that a stop withdrew the start
// queued behind it. The apply never left stopped, so no drive runs to update
// the PR, which would otherwise end on the start's acknowledgement promising a
// resume. A stop that was itself a command on this PR is skipped: its reply
// already reports the withdrawal. When the start was a command on this PR whose
// acknowledgement has not landed yet, the notice is left to the start command,
// which posts it after the acknowledgement (see recordStartAcknowledged). The
// work runs off the caller's goroutine, since the stop's response waits on this.
func (h *Handler) reportQueuedStartWithdrawn(apply *storage.Apply, caller string) {
	if apply.Repository == "" || apply.PullRequest == 0 || apply.InstallationID == 0 {
		h.logger.Debug("queued start withdrawn; no PR to tell: apply has no GitHub destination",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment)
		return
	}
	if callerIsPRCommand(caller, apply.Repository, apply.PullRequest) {
		h.logger.Debug("queued start withdrawn by a stop command on the PR; its reply reports the withdrawal",
			"apply_id", apply.ApplyIdentifier,
			"repo", apply.Repository,
			"pr", apply.PullRequest)
		return
	}
	repo, pr, installationID := apply.Repository, apply.PullRequest, apply.InstallationID
	attrs := []any{"apply_id", apply.ApplyIdentifier, "repo", repo, "pr", pr, "environment", apply.Environment}
	stoppedByFreeze, _ := storage.FreezeFromStopCaller(caller)
	body := templates.RenderStartWithdrawn(templates.StartWithdrawnData{
		ApplyID:         apply.ApplyIdentifier,
		Environment:     apply.Environment,
		StoppedBy:       actorFromCaller(caller),
		StoppedByFreeze: stoppedByFreeze,
	})
	h.goSafe(repo, pr, installationID, "", func() {
		ctx, cancel := h.commandContext(context.Background(), commandTimeout)
		defer cancel()
		update, err := updatePRNotice(ctx, h.service.Storage().ControlRequests(), apply.ID, storage.ControlOperationStart, func(start *storage.ApplyControlRequest, notice *prNotice) bool {
			if start.Status != storage.ControlRequestCompleted {
				return false
			}
			notice.Withdrawn = true
			if !callerIsPRCommand(start.RequestedBy, repo, pr) {
				notice.Acknowledged = true
			}
			return true
		})
		switch {
		case err != nil:
			h.logger.Warn("failed to record the withdrawal of a queued start; the PR is not told the start was withdrawn",
				append(attrs, "error", err)...)
		case !update.found:
			h.logger.Warn("start request not found when recording its withdrawal; the PR is not told the start was withdrawn", attrs...)
		case !update.applied:
			h.logger.Info("a later start re-armed the withdrawn start request; that start's acknowledgement updates the PR", attrs...)
		case update.claimed:
			h.logger.Info("queued start withdrawn by a stop from outside the PR; telling the PR", attrs...)
			h.postComment(repo, pr, installationID, body)
		case !update.notice.Acknowledged:
			h.logger.Info("queued start withdrawn before its acknowledgement landed on the PR; the start command posts the notice after it", attrs...)
		default:
			h.logger.Debug("queued start withdrawn; the withdrawal notice was already posted", attrs...)
		}
	})
}
