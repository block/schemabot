package webhook

import (
	"context"
	"errors"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// postCommandError posts a generic command-failure comment to the PR with a
// consistent UTC timestamp.
//
// Centralized so handlers cannot accidentally omit Timestamp, which previously
// caused the comment footer to render as "Requested by @<user> at  UTC"
// (empty timestamp).
//
// Uses templates.NowFunc so previews and tests can substitute a deterministic
// clock — the same hook used by templates that already render UTC timestamps.
//
// Specialized error templates (RenderDatabaseNotFound, RenderInvalidConfig,
// RenderNoConfig, RenderMultipleConfigs, RenderReviewRequired,
// RenderUnsafeChangesBlocked, etc.) are intentionally not routed through this
// helper — they have additional fields or distinct rendering and remain
// constructed explicitly by their handlers.
func (h *Handler) postCommandError(
	repo string, pr int, installationID int64,
	commandName, environment, requestedBy, errorDetail string,
) {
	h.postCommandErrorLanded(repo, pr, installationID, commandName, environment, requestedBy, errorDetail)
}

// postCommandErrorAnswer is postCommandError for the answer that ends a
// control command, scoped to the command's own environment. The service
// recorded nothing for it, so it is recorded on the delivery before it is
// posted, and it returns the disposition the command core hands its caller, as
// postRecordedAnswer describes.
func (h *Handler) postCommandErrorAnswer(
	ctx context.Context, repo string, pr int, installationID int64, result CommandResult,
	commandName, requestedBy, errorDetail string,
) (bool, error) {
	return h.postRecordedAnswer(ctx, repo, pr, installationID, result,
		h.commandErrorBody(commandName, result.Environment, requestedBy, errorDetail))
}

// postNothingToControl answers a control command that had nothing to act
// on, headed by that outcome rather than by a failure. It is recorded on the
// delivery before it is posted, and it returns the disposition the command
// core hands its caller, as postRecordedAnswer describes.
func (h *Handler) postNothingToControl(
	ctx context.Context, repo string, pr int, installationID int64, result CommandResult,
	commandName, requestedBy, message string,
) (bool, error) {
	return h.postRecordedAnswer(ctx, repo, pr, installationID, result, templates.RenderNothingToControl(templates.SchemaErrorData{
		RequestedBy:  requestedBy,
		Timestamp:    templates.NowFunc().UTC().Format("2006-01-02 15:04:05"),
		Environment:  result.Environment,
		Environments: h.deploymentEnvironmentScope(result.Environment),
		CommandName:  commandName,
		ErrorDetail:  message,
	}))
}

// postPlanCommandError posts a failed plan command's error. A plan refused over
// statements in the schema files lists each one with where it is, as the
// multi-environment plan comment does, so the author can fix them all in one
// push.
func (h *Handler) postPlanCommandError(
	repo string, pr int, installationID int64,
	environment, requestedBy, databaseType string, err error,
) {
	h.postCommentBestEffortID(repo, pr, installationID, h.planCommandErrorBody(environment, requestedBy, databaseType, err))
}

// planCommandErrorBody renders the comment postPlanCommandError posts, for a
// caller that posts it another way, such as an applyAnswerer.
func (h *Handler) planCommandErrorBody(environment, requestedBy, databaseType string, err error) string {
	problems, omitted := api.PlanRefusalProblems(err)
	return templates.RenderGenericError(templates.SchemaErrorData{
		RequestedBy:  requestedBy,
		Timestamp:    templates.NowFunc().UTC().Format("2006-01-02 15:04:05"),
		Environment:  environment,
		Environments: h.deploymentEnvironmentScope(environment),
		CommandName:  action.Plan,
		ErrorDetail:  userFacingError(err),
		PlanProblems: templates.RefusedStatements{Problems: problems, Omitted: omitted},
		DatabaseType: databaseType,
	})
}

// postCommandErrorLanded is postCommandError reporting whether the comment
// landed, for a caller whose own message points at it.
func (h *Handler) postCommandErrorLanded(
	repo string, pr int, installationID int64,
	commandName, environment, requestedBy, errorDetail string,
) bool {
	return h.postCommentBestEffortID(repo, pr, installationID, h.commandErrorBody(commandName, environment, requestedBy, errorDetail)) != 0
}

// commandErrorBody renders the generic command-failure comment that
// postCommandError posts, for a caller that posts it another way, such as
// postTerminalAnswer.
func (h *Handler) commandErrorBody(commandName, environment, requestedBy, errorDetail string) string {
	return templates.RenderGenericError(templates.SchemaErrorData{
		RequestedBy:  requestedBy,
		Timestamp:    templates.NowFunc().UTC().Format("2006-01-02 15:04:05"),
		Environment:  environment,
		Environments: h.deploymentEnvironmentScope(environment),
		CommandName:  commandName,
		ErrorDetail:  errorDetail,
	})
}

// postChangeGateRefusal posts a change gate's answer to a PR command, for an
// err that isChangeGateError accepts, and reports whether that comment landed,
// for a caller whose own message points at it.
func (h *Handler) postChangeGateRefusal(
	repo string, pr int, installationID int64,
	commandName, environment, requestedBy string, err error,
) bool {
	return h.postCommentBestEffortID(repo, pr, installationID, h.changeGateRefusalBody(repo, commandName, environment, requestedBy, err)) != 0
}

// changeGateRefusalBody renders a change gate's answer to a PR command. A
// freeze refusal gets its own comment, which SchemaBot writes itself: what is
// frozen, until when and why, and what the commenter can do next. A gate that
// could not decide answers with its fixed message as a command error.
func (h *Handler) changeGateRefusalBody(repo, commandName, environment, requestedBy string, err error) string {
	if refused, ok := errors.AsType[*api.ChangeGateRefusedError](err); ok {
		var approvers []string
		onReason := true // the default policy
		if config, ok := h.serverConfig(); ok {
			approvers = config.FreezeApproverTeams(repo)
			onReason = config.Freeze.OverrideOnReason()
		}
		data := changeGateRefusalData(refused, commandName, h.deploymentTenant(), requestedBy, approvers)
		data.OverrideOnReason = onReason
		return templates.RenderChangeGateRefusal(data)
	}
	message := "SchemaBot could not check for freezes, so this did not start. Try again."
	if unavailable, ok := errors.AsType[*api.ChangeGateUnavailableError](err); ok {
		message = unavailable.UserMessage()
	}
	return h.commandErrorBody(commandName, environment, requestedBy, message)
}

// deploymentEnvironmentScope returns the environments this deployment
// handles, for rendering in error comments about commands that were not
// scoped to a single environment. Returns nil when the command already
// targeted one environment (the comment renders that instead) or when the
// deployment is unscoped (the comment omits the environment segment — there
// is no concrete list to show).
func (h *Handler) deploymentEnvironmentScope(environment string) []string {
	if environment != "" {
		return nil
	}
	config, ok := h.serverConfig()
	if !ok {
		return nil
	}
	return config.AllowedEnvironments
}

// rerunAdvice ends every fixed PR comment line for an internal failure whose
// cause may clear on a later attempt. The cause goes to the server log with
// its identifiers and is never rendered on the PR.
const rerunAdvice = "Run the command again. If it fails again, the SchemaBot server logs have the cause."

// storageNotConfiguredMessage is the PR comment line for a command this server
// cannot run because it has no storage configured. That is a setup problem
// that running the command again cannot clear, so the line asks for the setup
// instead.
const storageNotConfiguredMessage = "This SchemaBot server has no storage configured, so it cannot run this command. Configure its `storage` in the server config, then run the command again."

// dropTablesCheckFailedMessage is the PR comment line for a plan refused
// because SchemaBot could not read whether an apply still needs a table the
// config lists under drop_tables.
const dropTablesCheckFailedMessage = "SchemaBot could not check whether an apply that may still resume needs a table listed under `drop_tables`, so the plan was refused. " + rerunAdvice

// unexpectedFailureMessage is the PR comment line for a failure whose text
// SchemaBot did not write, such as a storage, driver, GitHub client, or engine
// error. That text can carry hostnames, addresses, and driver internals, so the
// line names none of it and the caller logs the error with its identifiers.
const unexpectedFailureMessage = "SchemaBot could not complete the command. " + rerunAdvice

// userFacingError is the line a PR comment or check summary shows for a failed
// command. Errors SchemaBot recognizes get a line it wrote. An error that marks
// its own text as written for the person who ran the command shows that text.
// Every other error shows unexpectedFailureMessage, never its own text (AV-8).
func userFacingError(err error) string {
	if message, ok := userFacingConfigNotAuthorizedError(err); ok {
		return message
	}
	// A server with no storage cannot run the command however often it is
	// run again, so the line asks for the setup.
	if errors.Is(err, errStorageNotConfigured) {
		return storageNotConfiguredMessage
	}
	// The cause is a storage failure the server logs with its identifiers.
	if _, ok := errors.AsType[*api.DropTablesCheckError](err); ok {
		return dropTablesCheckFailedMessage
	}
	// The cause is the data plane's error, which the caller logs with its
	// identifiers.
	if resolveErr, ok := errors.AsType[*api.NamespaceResolutionError](err); ok {
		return namespaceResolutionFailedMessage(resolveErr)
	}
	var remoteErr *api.RemoteDeploymentUnavailableError
	if errors.As(err, &remoteErr) {
		return userFacingRemoteUnavailableError(remoteErr.Deployment, remoteErr.Target)
	}
	if status.Code(err) == codes.Unavailable {
		return userFacingRemoteUnavailableError("", "")
	}
	if peerErr, ok := errors.AsType[*sharedSchemaPeerUnreadableError](err); ok {
		return sharedSchemaPeerUnreadableMessage(peerErr)
	}
	// Authored text can still quote names from the pull request, such as a
	// parser's complaint about a statement, so it is never trusted as given:
	// InlineError strips control characters, redacts connection details,
	// collapses line breaks so the text stays inside the blockquote or table
	// row that holds it, and clamps it to the length every error detail on the
	// pull request has.
	if text, _, ok := api.AuthoredTextOf(err); ok {
		if line := presentation.InlineError(text); line != "" {
			return line
		}
	}
	if message, ok := userFacingGitHubReadError(err); ok {
		return message
	}
	return unexpectedFailureMessage
}

// userFacingGitHubReadError is the line for a failed read of the repository
// that the author can act on: a schemabot.yaml discovery failure, a listing
// GitHub capped or truncated, or a read held back by the quota reserve. These
// errors carry no text of their own to publish, and a wrap around them can
// carry paths and refs, so each has a line SchemaBot wrote that says what the
// author can do.
func userFacingGitHubReadError(err error) (string, bool) {
	if refusal, ok := errors.AsType[*ghclient.QuotaReservedError](err); ok {
		return quotaReservedCommandMessage(refusal.ResetAt), true
	}
	switch {
	case errors.Is(err, ghclient.ErrPRFilesIncomplete):
		return prFileCapCommandMessage, true
	// ErrConfigDiscoveryTruncated wraps ErrGitTreeTruncated, so it is matched
	// first.
	case errors.Is(err, ghclient.ErrConfigDiscoveryTruncated):
		return "GitHub returned a truncated repository tree, so SchemaBot could not search this repository for `schemabot.yaml` configurations. " +
			"Give each of this repository's databases an `allowed_dirs` entry naming its schema directory in the SchemaBot server config.", true
	case errors.Is(err, ghclient.ErrGitTreeTruncated):
		return "GitHub returned a truncated file listing, so SchemaBot could not read every schema file for this database. Running the command again returns the same listing. " +
			"Move the database's `schemabot.yaml` and `.sql` files into a directory that holds nothing else, then push a commit.", true
	case errors.Is(err, ghclient.ErrDirListingCapped):
		return "A schema directory for this database holds more entries than GitHub lists for one directory, so SchemaBot could not read every schema file. Running the command again returns the same listing. " +
			"Keep `schemabot.yaml`, the `.sql` files, and their subdirectories there, move everything else out, then push a commit. " +
			"If the schema files alone fill the listing, no commit can fix it.", true
	case errors.Is(err, ghclient.ErrNoConfig):
		return "No `schemabot.yaml` configuration file was found in this repository. " +
			"Add one in the directory that holds the `.sql` files declaring your tables, or use `-d` to name a database that already has one.", true
	case errors.Is(err, ghclient.ErrInvalidConfig):
		return "A `schemabot.yaml` in this repository is not valid. It must include the `database` and `type` fields. Fix the file and push a commit.", true
	case errors.Is(err, ghclient.ErrMultipleConfigs):
		return "This repository has more than one `schemabot.yaml`, so SchemaBot cannot tell which database you mean. Use `-d` with the database name.", true
	}
	return "", false
}

// sharedSchemaPeerUnreadableMessage is the PR comment line for a shared schema
// check that could not read the schema files of a database sharing a target
// with the planned one. It names the peer, the planned database, and the
// environment, then adds the reason only when the cause is text SchemaBot or a
// parser wrote for the author, such as an unauthorized schema path or a file
// that does not parse. Any other cause stays in the server logs.
func sharedSchemaPeerUnreadableMessage(err *sharedSchemaPeerUnreadableError) string {
	line := "SchemaBot could not read the schema files of " + ui.CodeSpan(err.Peer) + ", which shares a target with " + ui.CodeSpan(err.Database) + " in " + err.Environment +
		", so it could not compare their ignore_tables."
	if text, _, ok := api.AuthoredTextOf(err.Cause); ok {
		line += " " + text
	}
	if safe := presentation.InlineError(line); safe != "" {
		return safe
	}
	return unexpectedFailureMessage
}

// namespaceResolutionFailedMessage is the PR comment line for a shared schema
// check that could not learn which schemas a database's namespaces address on
// a target. A data plane too old to answer needs an upgrade, and saying so is
// the whole remedy. A data plane whose engine cannot resolve namespaces will
// refuse every retry, so the line says so instead of suggesting one. Any other
// failure is named only by its identifiers.
func namespaceResolutionFailedMessage(err *api.NamespaceResolutionError) string {
	where := "target " + ui.CodeSpan(err.Target) + " of deployment " + ui.CodeSpan(err.Deployment)
	database := ui.CodeSpan(err.Database)
	if err.DataPlaneTooOld() {
		return "SchemaBot could not check which schemas " + database + " shares with other databases on " + where +
			", because that deployment's data plane cannot report which schema each namespace addresses. Upgrade that data plane, then run the command again."
	}
	if errors.Is(err, tern.ErrResolveNamespacesUnsupported) {
		return "SchemaBot could not check which schemas " + database + " shares with other databases on " + where +
			", because that deployment's data plane cannot resolve namespaces for this database's engine. Running the command again will not help. The SchemaBot server logs have the cause."
	}
	return "SchemaBot could not check which schemas " + database + " shares with other databases on " + where +
		", so the command was refused. " + rerunAdvice
}

func userFacingConfigNotAuthorizedError(err error) (string, bool) {
	var configErr *schemaConfigOutsideAllowedDirsError
	if !errors.As(err, &configErr) {
		return "", false
	}
	return templates.RenderConfigNotAuthorizedLine(configErr.Database, configErr.SchemaPath), true
}

// userFacingRemoteUnavailableError is the PR comment line for a remote data
// plane that did not answer. It names the deployment and target SchemaBot
// tried to reach and never the transport error, which carries hostnames and
// addresses. The caller logs that error with its identifiers.
func userFacingRemoteUnavailableError(deployment, target string) string {
	service, healthy := remoteServiceName(deployment, target)
	return "SchemaBot could not reach the " + service + ". " + rerunOnceHealthyAdvice(healthy)
}

// remoteUnavailableNotStartedMessage is the PR comment line for an apply or a
// rollback whose plan could not reach a remote deployment. operation names
// what did not start. The deployment and target come from the typed error when
// it carries them; the transport error text stays in the server log.
func remoteUnavailableNotStartedMessage(err error, operation string) string {
	var deployment, target string
	if remoteErr, ok := errors.AsType[*api.RemoteDeploymentUnavailableError](err); ok {
		deployment, target = remoteErr.Deployment, remoteErr.Target
	}
	service, healthy := remoteServiceName(deployment, target)
	return "SchemaBot could not reach the " + service + ", so the " + operation + " did not start. " + rerunOnceHealthyAdvice(healthy)
}

// rerunOnceHealthyAdvice is rerunAdvice for a failure to reach a remote data
// plane, which a rerun clears only once that data plane is healthy again.
// healthy is how the sentence refers back to it.
func rerunOnceHealthyAdvice(healthy string) string {
	return "Run the command again once " + healthy + " is healthy. If it fails again, the SchemaBot server logs have the cause."
}

// remoteServiceName names the remote data plane SchemaBot tried to reach, as
// specifically as the deployment and target allow, and how a sentence asking
// the reader to wait for it refers back to it.
func remoteServiceName(deployment, target string) (service, healthy string) {
	switch {
	case deployment != "" && target != "":
		return "remote deployment " + ui.CodeSpan(deployment) + " for target " + ui.CodeSpan(target), "that deployment"
	case deployment != "":
		return "remote deployment " + ui.CodeSpan(deployment), "that deployment"
	default:
		return "remote schema change service", "the service"
	}
}
