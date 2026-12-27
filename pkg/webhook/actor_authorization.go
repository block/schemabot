package webhook

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// actorAuthorizationClient resolves the installation-scoped GitHub client used
// for actor authorization team membership lookups. The client is only needed
// when PR command authorization is enabled; a nil client with a nil error
// means authorization is skipped — either the gate is disabled or no GitHub
// clients are configured. A client resolution failure fails closed: the
// command is blocked, a best-effort authorization-unavailable comment is
// posted so the actor knows no schema change action was taken, and the cause
// is returned so durable callers can classify it — a deterministic GitHub App
// resolution failure (errGitHubAppResolution) is terminal, while a transient
// client-creation failure stays retryable. suppressRetryComments silences the
// comment for the retryable cause on durable attempts, where the driver
// retries and posts the single terminal answer instead; the terminal cause
// always comments, because no re-drive follows it.
func (h *Handler) actorAuthorizationClient(
	repo string,
	pr int,
	installationID int64,
	requestedBy string,
	database string,
	environment string,
	commandName string,
	suppressRetryComments bool,
) (*ghclient.InstallationClient, error) {
	if !h.service.Config().PRCommandAuthorizationEnabled() || h.ghClients.Len() == 0 {
		return nil, nil
	}
	client, err := h.clientForRepo(repo, installationID)
	if err != nil {
		// A GitHub App resolution failure is deterministic per deployment
		// config — durable callers dead-letter the command permanently — so
		// it logs at Error naming the cause, while a transient client-creation
		// failure (an installation token fetch, for example) may clear on a
		// later attempt and stays a Warn.
		appResolution := errors.Is(err, errGitHubAppResolution)
		if appResolution {
			h.logger.Error("PR command blocked: cannot resolve GitHub App client for actor authorization",
				"repo", repo, "pr", pr, "database", database,
				"environment", environment, "command", commandName,
				"requested_by", requestedBy, "error", err)
		} else {
			h.logger.Warn("PR command blocked because the actor authorization GitHub client could not be created",
				"repo", repo, "pr", pr, "database", database,
				"environment", environment, "command", commandName,
				"requested_by", requestedBy, "comment_suppressed", suppressRetryComments, "error", err)
		}
		if appResolution || !suppressRetryComments {
			h.postComment(repo, pr, installationID, templates.RenderPRCommandAuthorizationUnavailable(templates.ActorAuthorizationCommentData{
				RequestedBy: requestedBy,
				CommandName: commandName,
				Database:    database,
				Environment: environment,
			}))
		}
		return nil, fmt.Errorf("actor authorization GitHub client for %s command %s#%d: %w", commandName, repo, pr, err)
	}
	return client, nil
}

// renderPRCommandNotAuthorized renders the denial for data's command on repo:
// who may run it, or, when every allowed team belongs to another
// organization, which organization's team to add.
func (h *Handler) renderPRCommandNotAuthorized(repo, reason string, data templates.ActorAuthorizationCommentData) string {
	data.OperatorPrincipals, data.OtherPrincipals = h.service.Config().PRCommandAuthorizedPrincipals(repo, data.Database)
	if reason == api.ActorAuthReasonNoTeamInRepoOrg {
		data.RepoOrgWithoutTeams = api.RepoOwner(repo)
	}
	return templates.RenderPRCommandNotAuthorized(data)
}

// enforcePRCommandActorAuthorization decides whether requestedBy may run
// commandName and answers the command when they may not. cmd is the command
// being run, so a durable attempt can tell the gate to withhold its
// retryable-failure comment and to report a refusal GitHub would not take.
//
// A refusal on the merits is the command's terminal answer. It depends on team
// membership, which can change before a re-drive, so it goes through
// postRecordedAnswer: a durable attempt records the refusal on the delivery
// before posting it, and the re-drive posts that refusal instead of deciding
// the command again (RV-3, AZ-4). blocked is true, and err wraps
// errAnswerNotPosted when a durable attempt could not post it and a later
// attempt may. A caller that sees a non-nil err returns it as retryable
// whatever blocked says.
func (h *Handler) enforcePRCommandActorAuthorization(
	ctx context.Context,
	client *ghclient.InstallationClient,
	repo string,
	pr int,
	installationID int64,
	requestedBy string,
	database string,
	databaseType string,
	environment string,
	commandName string,
	cmd CommandResult,
) (blocked bool, err error) {
	suppressRetryComments := cmd.SuppressRetryComments
	result, err := h.authorizePRCommandActor(ctx, client, requestedBy, repo, database)
	status := actorAuthorizationMetricStatus(result, err)
	metrics.RecordPRCommandActorAuthorization(ctx, metricActionKey(commandName), database, environment, repo, status, result.Reason)

	// An authorization evaluation failure (for example a GitHub team-membership
	// read) stops the command (fail closed) and is returned as an error, not a
	// block: the actor's authorization could not be determined, so the outcome
	// is not the command's answer and a durable driver may re-drive it.
	// suppressRetryComments silences the evaluation-failure comment on durable
	// attempts, where the driver retries and posts the single terminal answer
	// instead; merit denials always comment because they are the command's
	// answer.
	if err != nil {
		h.logger.Warn("PR command stopped by actor authorization error",
			"repo", repo, "pr", pr, "database", database,
			"database_type", databaseType, "environment", environment,
			"command", commandName, "requested_by", requestedBy,
			"reason", result.Reason, "error", err)
		if !suppressRetryComments {
			h.postComment(repo, pr, installationID, templates.RenderPRCommandAuthorizationUnavailable(templates.ActorAuthorizationCommentData{
				RequestedBy: requestedBy,
				CommandName: commandName,
				Database:    database,
				Environment: environment,
			}))
		}
		return false, fmt.Errorf("actor authorization for %s command %s#%d: %w", commandName, repo, pr, err)
	}
	if !result.Allowed {
		// A missing database config is operationally distinct from an actor who
		// lacks access: the database simply is not managed by this instance. Post
		// a hint so operators do not assume an access problem and retry blindly.
		if result.Reason == api.ActorAuthReasonMissingDatabaseConfig {
			h.logger.Warn("PR command blocked because the database is not configured on this instance",
				"repo", repo, "pr", pr, "database", database,
				"database_type", databaseType, "environment", environment,
				"command", commandName, "requested_by", requestedBy,
				"reason", result.Reason)
			_, postErr := h.postRecordedAnswer(ctx, repo, pr, installationID, cmd, templates.RenderPRCommandDatabaseNotConfigured(templates.ActorAuthorizationCommentData{
				RequestedBy: requestedBy,
				CommandName: commandName,
				Database:    database,
				Environment: environment,
			}))
			return true, postErr
		}
		h.logger.Warn("PR command blocked by actor authorization",
			"repo", repo, "pr", pr, "database", database,
			"database_type", databaseType, "environment", environment,
			"command", commandName, "requested_by", requestedBy,
			"reason", result.Reason)
		_, postErr := h.postRecordedAnswer(ctx, repo, pr, installationID, cmd, h.renderPRCommandNotAuthorized(repo, result.Reason, templates.ActorAuthorizationCommentData{
			RequestedBy: requestedBy,
			CommandName: commandName,
			Database:    database,
			Environment: environment,
		}))
		return true, postErr
	}
	if result.Reason == api.ActorAuthReasonDisabled {
		h.logger.Debug("skipping PR command actor authorization because it is disabled",
			"repo", repo, "pr", pr, "database", database,
			"database_type", databaseType, "environment", environment,
			"command", commandName, "requested_by", requestedBy)
		return false, nil
	}
	// Rollback, rollback-confirm, and unlock execute DDL or force-release locks,
	// so the allow decision is audit-relevant. Log it at Info with the same
	// identifiers used on the denial paths so operators can reconstruct who was
	// authorized to mutate which database.
	h.logger.Info("PR command actor authorization allowed",
		"repo", repo, "pr", pr, "database", database,
		"database_type", databaseType, "environment", environment,
		"command", commandName, "requested_by", requestedBy,
		"reason", result.Reason, "matched_principal", result.MatchedPrincipal)
	return false, nil
}

// applyAuthorizationForPlanComment returns who may run `schemabot apply` for
// database via repo, for the plan comment to show next to its apply command.
// It returns nil when the comment has nothing to say: PR command authorization
// is off, or reader may already run the apply. reader is the person the
// comment answers: whoever commented the plan command, or the PR author on an
// auto-plan.
//
// It runs the same check the apply gate does, so on top of the config read it
// asks GitHub for reader's membership in each configured team until one
// includes reader, reusing any membership this delivery has already read. When
// that check cannot be evaluated, the list renders without naming reader: it is
// still true, and it names whom to ask. Only a completed check that denies
// reader for not being on the list names them as unable to run the apply.
func (h *Handler) applyAuthorizationForPlanComment(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, database, reader string) *templates.ApplyAuthorizationData {
	if h.service == nil || !h.service.Config().PRCommandAuthorizationEnabled() {
		return nil
	}
	operators, others := h.service.Config().PRCommandAuthorizedPrincipals(repo, database)
	auth := &templates.ApplyAuthorizationData{OperatorPrincipals: operators, OtherPrincipals: others}
	if strings.TrimSpace(reader) == "" {
		h.logger.Debug("plan comment lists who can apply because it has no reader to check",
			"repo", repo, "pr", pr, "database", database)
		return auth
	}
	result, err := h.authorizePRCommandActor(ctx, client, reader, repo, database)
	if err != nil {
		h.logger.Warn("plan comment lists who can apply because the reader's apply authorization could not be checked",
			"repo", repo, "pr", pr, "database", database, "reader", reader,
			"reason", result.Reason, "error", err)
		return auth
	}
	if result.Allowed {
		h.logger.Debug("plan comment omits who can apply because the reader may run the apply",
			"repo", repo, "pr", pr, "database", database, "reader", reader,
			"matched_principal", result.MatchedPrincipal)
		return nil
	}
	if result.Reason != api.ActorAuthReasonNotAuthorized {
		h.logger.Warn("plan comment lists who can apply without naming the reader because the apply gate denied them for a reason other than not being listed",
			"repo", repo, "pr", pr, "database", database, "reader", reader,
			"reason", result.Reason)
		return auth
	}
	h.logger.Debug("plan comment tells the reader they cannot run the apply and lists who can",
		"repo", repo, "pr", pr, "database", database, "reader", reader,
		"reason", result.Reason)
	auth.DeniedReader = reader
	return auth
}

// planCommentReader returns whom a plan comment answers: the requester of a
// commented plan, or the PR author on an auto-plan, which has no requester.
// It returns "" when the PR author cannot be read.
func (h *Handler) planCommentReader(ctx context.Context, client *ghclient.InstallationClient, repo string, pr int, requestedBy string) string {
	if requestedBy != "" {
		return requestedBy
	}
	prInfo, err := client.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		h.logger.Warn("plan comment cannot read the PR author, so it lists who can apply",
			"repo", repo, "pr", pr, "error", err)
		return ""
	}
	return prInfo.User
}

func (h *Handler) authorizePRCommandActor(
	ctx context.Context,
	client *ghclient.InstallationClient,
	actor string,
	repo string,
	database string,
) (api.ActorAuthorizationResult, error) {
	// Without server config, SchemaBot cannot know the trusted actor policy.
	if h.service == nil {
		return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonMissingServerConfig}, fmt.Errorf("server config is unavailable")
	}
	config := h.service.Config()
	// An App's authority is exactly its command_apps entries. It is decided
	// before the opt-in check, so turning PR command authorization off never
	// widens what an App may do, and human principals never apply to an App.
	if isAppLogin(actor) {
		return commandAppAuthorization(config, repo, database, actor), nil
	}
	// The feature is opt-in; disabled auth preserves existing PR command behavior.
	if !config.PRCommandAuthorizationEnabled() {
		return api.ActorAuthorizationResult{Allowed: true, Reason: api.ActorAuthReasonDisabled}, nil
	}

	// GitHub should provide a comment actor. Missing actor identity is unsafe for
	// a mutating PR command, so deny instead of guessing.
	if strings.TrimSpace(actor) == "" {
		return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonMissingActor}, nil
	}

	return h.authorizeConfiguredDatabaseActor(ctx, client, actor, repo, database)
}

func (h *Handler) authorizeConfiguredDatabaseActor(
	ctx context.Context,
	client *ghclient.InstallationClient,
	actor string,
	repo string,
	database string,
) (api.ActorAuthorizationResult, error) {
	// Without server config, SchemaBot cannot know the trusted actor policy.
	if h.service == nil {
		return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonMissingServerConfig}, fmt.Errorf("server config is unavailable")
	}
	config := h.service.Config()

	// GitHub should provide a principal. Missing identity is unsafe for a
	// mutating PR command or a review gate approval, so deny instead of guessing.
	if strings.TrimSpace(actor) == "" {
		return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonMissingActor}, nil
	}

	// Authorization is scoped to the resolved server-side database config.
	dbConfig := config.Database(database)
	if dbConfig == nil {
		return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonMissingDatabaseConfig}, nil
	}

	authConfig := config.PRCommandAuthorization
	// Only teams of the PR repository's organization can authorize: GitHub
	// answers membership of another organization's team with an error.
	adminTeams := api.GitHubTeamsInRepoOrg(repo, authConfig.AdminTeams)
	configuredRepoAdminTeams, repoAdminUsers := config.RepoAdmins(repo)
	repoAdminTeams := api.GitHubTeamsInRepoOrg(repo, configuredRepoAdminTeams)
	operatorTeams := api.GitHubTeamsInRepoOrg(repo, dbConfig.OperatorTeams)
	teamCount := len(adminTeams) + len(repoAdminTeams) + len(operatorTeams)
	principalCount := teamCount + len(authConfig.AdminUsers) + len(repoAdminUsers) + len(dbConfig.OperatorUsers)
	// Actor auth is enabled but no admin/operator principals exist for this
	// database and repository. Fail closed instead of treating an empty policy
	// as "allow all".
	if principalCount == 0 {
		configuredTeams := len(authConfig.AdminTeams) + len(configuredRepoAdminTeams) + len(dbConfig.OperatorTeams)
		return api.ActorAuthorizationResult{Reason: noPrincipalReason(configuredTeams)}, nil
	}

	// Global admin teams have the highest precedence and can approve any
	// configured database. A non-member result falls through to admin users.
	if len(adminTeams) > 0 {
		if client == nil {
			return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonGitHubError}, fmt.Errorf("github client is nil")
		}
		matched, principal, err := actorInAnyTeam(ctx, client, adminTeams, actor)
		if err != nil {
			return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonGitHubError}, err
		}
		if matched {
			return api.ActorAuthorizationResult{
				Allowed:          true,
				Reason:           api.ActorAuthReasonAllowedAdminTeam,
				MatchedPrincipal: principal,
			}, nil
		}
	}

	// Global admin users are checked after admin teams and before any
	// repository- or database-scoped policy.
	if matched, principal := matchedUserPrincipal(authConfig.AdminUsers, actor); matched {
		return api.ActorAuthorizationResult{
			Allowed:          true,
			Reason:           api.ActorAuthReasonAllowedAdminUser,
			MatchedPrincipal: principal,
		}, nil
	}

	// Repository admin teams authorize every database managed through the PR's
	// repository.
	if len(repoAdminTeams) > 0 {
		if client == nil {
			return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonGitHubError}, fmt.Errorf("github client is nil")
		}
		matched, principal, err := actorInAnyTeam(ctx, client, repoAdminTeams, actor)
		if err != nil {
			return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonGitHubError}, err
		}
		if matched {
			return api.ActorAuthorizationResult{
				Allowed:          true,
				Reason:           api.ActorAuthReasonAllowedRepoAdminTeam,
				MatchedPrincipal: principal,
			}, nil
		}
	}

	// Repository admin users are checked after repo admin teams and before any
	// database-scoped operator policy.
	if matched, principal := matchedUserPrincipal(repoAdminUsers, actor); matched {
		return api.ActorAuthorizationResult{
			Allowed:          true,
			Reason:           api.ActorAuthReasonAllowedRepoAdminUser,
			MatchedPrincipal: principal,
		}, nil
	}

	// Database operator teams authorize only the database currently being
	// mutated by this PR command.
	if len(operatorTeams) > 0 {
		if client == nil {
			return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonGitHubError}, fmt.Errorf("github client is nil")
		}
		matched, principal, err := actorInAnyTeam(ctx, client, operatorTeams, actor)
		if err != nil {
			return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonGitHubError}, err
		}
		if matched {
			return api.ActorAuthorizationResult{
				Allowed:          true,
				Reason:           api.ActorAuthReasonAllowedOperatorTeam,
				MatchedPrincipal: principal,
			}, nil
		}
	}

	// Database operator users are the final allowlist and are scoped to this
	// database.
	if matched, principal := matchedUserPrincipal(dbConfig.OperatorUsers, actor); matched {
		return api.ActorAuthorizationResult{
			Allowed:          true,
			Reason:           api.ActorAuthReasonAllowedOperatorUser,
			MatchedPrincipal: principal,
		}, nil
	}

	// No configured user or team authorized this actor.
	return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonNotAuthorized}, nil
}

// noPrincipalReason says why a PR has nobody configured to authorize it,
// given how many teams the config lists for it before teams of other
// organizations are left out: either all of them belong to another
// organization, or the config lists nobody at all.
func noPrincipalReason(configuredTeams int) string {
	if configuredTeams > 0 {
		return api.ActorAuthReasonNoTeamInRepoOrg
	}
	return api.ActorAuthReasonNoConfiguredPrincipal
}

// isAppLogin reports whether a GitHub login belongs to an App. GitHub reserves
// the "[bot]" suffix for App bot accounts; a person's login cannot contain it.
func isAppLogin(login string) bool {
	return strings.HasSuffix(login, "[bot]")
}

// commandAppAuthorization authorizes an App to run a PR command for database:
// only when the database lists it in command_apps and accepts repo.
func commandAppAuthorization(config *api.ServerConfig, repo, database, login string) api.ActorAuthorizationResult {
	if config.Database(database) == nil {
		return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonMissingDatabaseConfig}
	}
	if !config.IsCommandApp(repo, database, login) {
		return api.ActorAuthorizationResult{Reason: api.ActorAuthReasonNotAuthorized}
	}
	return api.ActorAuthorizationResult{
		Allowed:          true,
		Reason:           api.ActorAuthReasonAllowedCommandApp,
		MatchedPrincipal: login,
	}
}

func actorInAnyTeam(ctx context.Context, client *ghclient.InstallationClient, teams []string, actor string) (bool, string, error) {
	for _, team := range teams {
		org, slug, err := api.ParseGitHubTeamPrincipal(team)
		if err != nil {
			return false, "", fmt.Errorf("invalid configured GitHub team %q: %w", team, err)
		}
		member, err := client.IsTeamMember(ctx, org, slug, actor)
		if err != nil {
			return false, "", err
		}
		if member {
			return true, team, nil
		}
	}
	return false, "", nil
}

func matchedUserPrincipal(allowedUsers []string, actor string) (bool, string) {
	for _, user := range allowedUsers {
		if strings.EqualFold(user, actor) {
			return true, user
		}
	}
	return false, ""
}

func actorAuthorizationMetricStatus(result api.ActorAuthorizationResult, err error) string {
	if err != nil {
		return "error"
	}
	if result.Reason == api.ActorAuthReasonDisabled {
		return "skipped"
	}
	if result.Allowed {
		return "allowed"
	}
	return "denied"
}
