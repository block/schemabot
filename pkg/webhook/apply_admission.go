package webhook

import (
	"context"
	"errors"
	"fmt"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// applyAdmission is an apply or apply-confirm command on its way through the
// admission both commands share.
type applyAdmission struct {
	action, repo, environment, database, requestedBy string
	pr                                               int
	installationID                                   int64
	result                                           CommandResult
}

// admitApplyCommand runs the admission apply and apply-confirm share, in this
// order: a registered database, the PR's target, the PR's database limit, a
// PR with no managed schema changes, schema discovery, and whether the PR may
// apply. It returns the context carrying the PR's admission. A nil schema
// means the command was answered or failed, and retry and err are the
// command's result.
func (h *Handler) admitApplyCommand(ctx context.Context, client *ghclient.InstallationClient, a applyAdmission) (_ context.Context, schema *ghclient.SchemaRequestResult, retry bool, err error) {
	if answered, answerErr := h.answerUnregisteredDatabase(a.repo, a.pr, a.installationID, a.environment, a.database, a.result.Tenant, a.requestedBy, a.action, a.result.SuppressRetryComments); answered {
		return ctx, nil, answerErr != nil, a.gateError("unregistered database answer", answerErr)
	}

	if blocked, gateErr := h.enforcePRTarget(ctx, client, a.repo, a.pr, a.installationID, a.action, a.environment, a.requestedBy, false, a.result.SuppressRetryComments); gateErr != nil {
		return ctx, nil, true, gateErr
	} else if blocked {
		return ctx, nil, false, nil
	}

	prSchema, err := h.admitPRSchemaCommand(ctx, client, a.repo, a.pr, prPlanDiscoveryKey{})
	if isPRSchemaRefusal(err) {
		retry, answerErr := h.answerApplyPRSchemaRefusal(ctx, a, prSchema, err)
		return ctx, nil, retry, answerErr
	} else if err != nil {
		h.postApplyCommandError(a, applyAdmissionFailedMessage(err))
		return ctx, nil, true, fmt.Errorf("verify PR database limit for %s#%d: %w", a.repo, a.pr, err)
	}

	ctx = withPRSchemaAdmission(ctx, prSchema)
	schema, retry, err = h.admitApplySchema(ctx, client, a)
	return ctx, schema, retry, err
}

// admitApplySchema checks that the PR has managed schema changes, discovers
// its schema, and checks that the PR may apply it. A nil schema means the
// command was answered or failed.
func (h *Handler) admitApplySchema(ctx context.Context, client *ghclient.InstallationClient, a applyAdmission) (*ghclient.SchemaRequestResult, bool, error) {
	cmd := a.result
	cmd.Action = a.action
	if handled, err := h.handleNoManagedSchemaChangesForCommand(ctx, client, a.repo, a.pr, a.installationID, a.environment, a.database, a.requestedBy, cmd); errors.Is(err, errAnswerNotPosted) || isWebhookEventLeaseGone(err) {
		// The reconciliation refusal is recorded, and postTerminalAnswer
		// already logged the failed post, so the re-drive posts the refusal.
		// Or another driver took the delivery before the refusal was
		// recorded, and answerNotRecorded already logged that: the check
		// itself succeeded, so nothing more is logged or posted here.
		return nil, true, fmt.Errorf("%s command reconciliation refusal %s#%d: %w", a.action, a.repo, a.pr, err)
	} else if err != nil {
		h.logger.Error(fmt.Sprintf("failed to check whether %s command needs schema change reconciliation", a.action), "repo", a.repo, "pr", a.pr, "environment", a.environment, "database", a.database, "error", err)
		h.postApplyCommandError(a, applyPRChangesCheckFailedMessage(err, a.environment))
		return nil, true, fmt.Errorf("%s command managed-schema check %s#%d: %w", a.action, a.repo, a.pr, err)
	} else if handled {
		return nil, false, nil
	}

	schema, retry, err := h.discoverApplySchema(ctx, client, a)
	if schema == nil {
		return nil, retry, err
	}

	// Apply-confirm runs these gates again because the PR can be closed or
	// turned back to a draft, and an author's or commenter's access removed,
	// between apply and apply-confirm.
	if blocked, gateErr := h.enforcePRMayApply(ctx, client, a.repo, a.pr, a.installationID, a.action, a.environment, schema.Database, schema.Type, a.requestedBy, a.result); gateErr != nil {
		return nil, true, fmt.Errorf("%s command admission gates %s#%d: %w", a.action, a.repo, a.pr, gateErr)
	} else if blocked {
		return nil, false, nil
	}
	return schema, false, nil
}

// discoverApplySchema discovers the PR's schema for the command. Apply
// acknowledges the command once the schema is discovered; apply-confirm waits
// until it finds its lock, because on an unscoped fan-out only the deployment
// holding the lock answers. A nil schema means the command was answered or
// failed.
func (h *Handler) discoverApplySchema(ctx context.Context, client *ghclient.InstallationClient, a applyAdmission) (*ghclient.SchemaRequestResult, bool, error) {
	acked := false
	if a.action == action.Apply {
		acked = h.acknowledgeCommandEarlyIfOwned(ctx, client, a.repo, a.pr, a.database, a.result.Tenant, a.installationID, a.result.DeliveryID, a.result.CommentID)
	}

	schema, err := h.createManagedSchemaRequestFromPR(ctx, client, a.repo, a.pr, a.environment, a.database, a.action)
	if err != nil {
		retry, err := h.answerApplyDiscoveryFailure(a, acked, err)
		return nil, retry, err
	}
	if err := h.attachServerEnvironments(schema, a.environment); err != nil {
		if handled, answerErr := h.handleSchemaRequestError(a.repo, a.pr, a.installationID, a.environment, a.database, a.requestedBy, a.action, err, a.result.SuppressRetryComments); handled {
			return nil, answerErr != nil, a.gateError("server environments answer", answerErr)
		}
		return nil, true, fmt.Errorf("%s command attach server environments %s#%d: %w", a.action, a.repo, a.pr, err)
	}
	if a.action == action.Apply && !acked {
		h.acknowledgeCommandActPoint(a.repo, a.pr, a.installationID, a.result)
	}
	return schema, false, nil
}

// answerApplyDiscoveryFailure answers a command whose PR schema could not be
// discovered, unless an unscoped fan-out reached a deployment that answers
// for no schema in the PR.
func (h *Handler) answerApplyDiscoveryFailure(a applyAdmission, acked bool, err error) (retry bool, _ error) {
	if h.silentDiscoveryFailureOnUnscopedFanOut(a.repo, a.environment, a.result.Tenant, err) {
		h.logger.Debug(fmt.Sprintf("unscoped fan-out %s resolves to no schema this deployment answers for; staying silent", a.action),
			"repo", a.repo, "pr", a.pr, "environment", a.environment, "database", a.database, "error", err)
		return false, nil
	}
	// Answering the failure is acting on the command: the deployment that
	// posts the answer is the one that acknowledges.
	if !acked {
		h.acknowledgeCommandActPoint(a.repo, a.pr, a.installationID, a.result)
	}
	if handled, answerErr := h.handleSchemaRequestError(a.repo, a.pr, a.installationID, a.environment, a.database, a.requestedBy, a.action, err, a.result.SuppressRetryComments); handled {
		return answerErr != nil, a.gateError("schema request answer", answerErr)
	}
	return true, fmt.Errorf("%s command schema request %s#%d: %w", a.action, a.repo, a.pr, err)
}

// answerApplyBootstrapFailure logs a command that could not start. A GitHub
// App resolution failure is deterministic per deployment config, so a
// re-drive reproduces it; recovery is an operator fixing the App mapping and
// the user re-issuing the command. The command never ran and no PR comment
// could be posted, so the error is returned (with retry=false) to record the
// failure on the delivery instead of marking it completed. Other bootstrap
// failures (an installation token fetch, for example) are transient and stay
// retryable.
func (h *Handler) answerApplyBootstrapFailure(a applyAdmission, err error) (retry bool, _ error) {
	wrapped := fmt.Errorf("%s command bootstrap %s#%d: %w", a.action, a.repo, a.pr, err)
	if errors.Is(err, errGitHubAppResolution) {
		h.logger.Error(a.action+" blocked: cannot resolve GitHub App client for repo",
			"repo", a.repo, "pr", a.pr, "database", a.database, "environment", a.environment, "error", err)
		return false, wrapped
	}
	h.logger.Error(a.action+": failed to bootstrap command", "repo", a.repo, "pr", a.pr, "database", a.database, "environment", a.environment, "error", err)
	return true, wrapped
}

// postApplyCommandError posts a failure answer to the command, unless the
// delivery is a retry that stays quiet.
func (h *Handler) postApplyCommandError(a applyAdmission, message string) {
	if a.result.SuppressRetryComments {
		return
	}
	h.postCommandError(a.repo, a.pr, a.installationID, a.action, a.environment, a.requestedBy, message)
}

// admitApplyGates runs the gates apply and apply-confirm share after admission:
// shared schema ignore lists, the review gate, then admitApplyChecks. Apply
// first reconciles checks a crashed apply left in progress. A nil PR means a
// gate answered the command, and retry and err are the command's result.
func (h *Handler) admitApplyGates(ctx context.Context, client *ghclient.InstallationClient, a applyAdmission, schema *ghclient.SchemaRequestResult) (_ []sharedSchemaPeerInputs, _ *ghclient.PullRequestInfo, retry bool, err error) {
	a.database = schema.Database // the refusal logs name the database discovery resolved
	peers, blocked, err := h.enforceSharedSchemaIgnoreLists(ctx, client, a.repo, a.pr, a.installationID, a.environment, a.requestedBy, a.action, schema, a.result.SuppressRetryComments)
	if h.gateAnswered(a, "shared schema ignore_tables check", blocked, err) {
		return nil, nil, err != nil, a.gateError("shared schema ignore_tables check", err)
	}
	if a.action == action.Apply {
		if err := h.reconcileStaleChecks(ctx, client, a.repo, a.pr); err != nil {
			h.logger.Error("failed to reconcile stale status checks", "repo", a.repo, "pr", a.pr, "error", err)
			h.postApplyCommandError(a, "Failed to reconcile stale status checks. Retry, and see server logs if it persists.")
			return nil, nil, true, a.gateError("reconcile stale checks", err)
		}
	}
	blocked, err = h.enforceReviewGate(ctx, client, a.repo, a.pr, a.installationID, schema, a.environment, a.requestedBy, a.action, a.result.SuppressRetryComments)
	if h.gateAnswered(a, "review gate", blocked, err) {
		return nil, nil, err != nil, a.gateError("review gate", err)
	}
	prInfo, retry, err := h.admitApplyChecks(ctx, client, a, schema)
	return peers, prInfo, retry, err
}

// admitApplyChecks runs the CI checks gate against the PR's head. A confirmation
// can come long after its apply, so apply-confirm reads the PR uncached, not the
// head discovery saw, and re-checks the PR's target first.
func (h *Handler) admitApplyChecks(ctx context.Context, client *ghclient.InstallationClient, a applyAdmission, schema *ghclient.SchemaRequestResult) (_ *ghclient.PullRequestInfo, retry bool, err error) {
	confirm := a.action == action.ApplyConfirm
	fetch := client.FetchPullRequest
	if confirm {
		fetch = client.FetchPullRequestNoCache
	}
	prInfo, err := fetch(ctx, a.repo, a.pr)
	if err != nil {
		h.logger.Error("failed to fetch PR for checks gate", "repo", a.repo, "pr", a.pr, "database", schema.Database, "database_type", schema.Type, "environment", a.environment, "error", err)
		h.postApplyCommandError(a, "Failed to fetch PR info. Retry, and see server logs if it persists.")
		return nil, true, a.gateError("fetch PR for checks gate", err)
	}
	suppress := a.result.SuppressRetryComments
	if confirm {
		blocked, err := h.enforcePRTargetSnapshot(ctx, client, a.repo, a.pr, a.installationID, prInfo, a.action, a.environment, a.requestedBy, false, suppress)
		if h.gateAnswered(a, "PR target check", blocked, err) {
			return nil, err != nil, a.gateError("PR target check", err)
		}
	}
	blocked, err := h.enforcePassingChecks(ctx, client, a.repo, a.pr, a.installationID, prInfo.HeadSHA, a.environment, suppress)
	if h.gateAnswered(a, "checks gate", blocked, err) {
		return nil, err != nil, a.gateError("checks gate", err)
	}
	return prInfo, false, nil
}

// gateAnswered reports whether a gate stopped the command, by refusing it or
// by failing. The gate has already told the operator why.
func (h *Handler) gateAnswered(a applyAdmission, gate string, blocked bool, err error) bool {
	if err != nil {
		return true
	}
	if blocked {
		h.logger.Info(a.action+" refused by "+gate, "repo", a.repo, "pr", a.pr, "environment", a.environment, "database", a.database, "requested_by", a.requestedBy)
	}
	return blocked
}

// gateError names the command and the gate in a gate's failure, if it failed.
func (a applyAdmission) gateError(gate string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s command %s %s#%d: %w", a.action, gate, a.repo, a.pr, err)
}

// answerApplyLockConflict says another PR holds the database's lock, as the
// command's answer. It returns the command's result: a durable run whose
// comment GitHub failed to take is retried to post it again.
func (h *Handler) answerApplyLockConflict(ctx context.Context, a applyAdmission, lock *storage.Lock, dbType string) (retry bool, err error) {
	h.logger.Info(a.action+" blocked by lock conflict", "repo", a.repo, "pr", a.pr, "database", lock.DatabaseName, "lock_owner", lock.Owner)
	return h.postTerminalAnswer(a.repo, a.pr, a.installationID, a.result, templates.RenderApplyBlockedByOtherPR(templates.ApplyLockConflictData{
		Database:     lock.DatabaseName,
		DatabaseType: dbType,
		Environment:  a.environment,
		RequestedBy:  a.requestedBy,
		LockOwner:    lock.Owner,
		LockRepo:     lock.Repository,
		LockPR:       lock.PullRequest,
		LockCreated:  lock.CreatedAt,
		CLIName:      h.cliName(),
		Tenant:       h.deploymentTenant(),
		LockedApply:  h.lockedDatabaseApplyForComment(ctx, a.repo, a.pr, a.environment, lock),
	}))
}
