package webhook

import (
	"context"
	"errors"
	"fmt"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/webhook/action"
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
	if h.answerUnregisteredDatabase(a.repo, a.pr, a.installationID, a.environment, a.database, a.result.Tenant, a.requestedBy, a.action, a.result.SuppressRetryComments) {
		return ctx, nil, false, nil
	}

	if blocked, gateErr := h.enforcePRTarget(ctx, client, a.repo, a.pr, a.installationID, a.action, a.environment, a.requestedBy, false, a.result.SuppressRetryComments); gateErr != nil {
		return ctx, nil, true, gateErr
	} else if blocked {
		return ctx, nil, false, nil
	}

	prSchema, err := h.admitPRSchemaCommand(ctx, client, a.repo, a.pr, prPlanDiscoveryKey{})
	if isPRSchemaRefusal(err) {
		return ctx, nil, false, nil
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
	if handled, err := h.handleNoManagedSchemaChangesForCommand(ctx, client, a.repo, a.pr, a.installationID, a.action, a.environment, a.database, a.requestedBy); err != nil {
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
	if blocked, gateErr := h.enforcePRMayApply(ctx, client, a.repo, a.pr, a.installationID, a.action, a.environment, schema.Database, schema.Type, a.requestedBy, a.result.SuppressRetryComments); gateErr != nil {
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
		if h.handleSchemaRequestError(a.repo, a.pr, a.installationID, a.environment, a.database, a.requestedBy, a.action, err, a.result.SuppressRetryComments) {
			return nil, false, nil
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
	if h.handleSchemaRequestError(a.repo, a.pr, a.installationID, a.environment, a.database, a.requestedBy, a.action, err, a.result.SuppressRetryComments) {
		return false, nil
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
