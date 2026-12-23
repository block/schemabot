package api

import (
	"fmt"
	"log/slog"
	"maps"
	"regexp"
	"slices"
	"strings"
)

// appSlugPattern is the shape of a GitHub App slug: the URL-safe form of the
// App's name, which is also its bot login without the "[bot]" suffix.
var appSlugPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]*$`)

const (
	ActorAuthReasonDisabled              = "disabled"
	ActorAuthReasonAllowedAdminTeam      = "allowed_admin_team"
	ActorAuthReasonAllowedAdminUser      = "allowed_admin_user"
	ActorAuthReasonAllowedRepoAdminTeam  = "allowed_repo_admin_team"
	ActorAuthReasonAllowedRepoAdminUser  = "allowed_repo_admin_user"
	ActorAuthReasonAllowedOperatorTeam   = "allowed_operator_team"
	ActorAuthReasonAllowedOperatorUser   = "allowed_operator_user"
	ActorAuthReasonAllowedCommandApp     = "allowed_command_app"
	ActorAuthReasonMissingActor          = "missing_actor"
	ActorAuthReasonMissingServerConfig   = "missing_server_config"
	ActorAuthReasonMissingDatabaseConfig = "missing_database_config"
	ActorAuthReasonNoConfiguredPrincipal = "no_configured_principal"
	// ActorAuthReasonNoTeamInRepoOrg denies a PR whose only configured
	// principals are teams of other organizations, which can never act on it.
	ActorAuthReasonNoTeamInRepoOrg = "no_team_in_repo_org"
	ActorAuthReasonNotAuthorized   = "not_authorized"
	ActorAuthReasonGitHubError     = "github_error"
	ActorAuthReasonUnknown         = "unknown"
)

// ActorAuthorizationResult describes the decision for a GitHub user running an
// apply/apply-confirm PR comment command. Reason is stable for metrics;
// MatchedPrincipal names the user or team that granted access on allow paths.
type ActorAuthorizationResult struct {
	Allowed          bool
	Reason           string
	MatchedPrincipal string
}

// PRCommandAuthorizationEnabled returns true when apply/apply-confirm PR
// comment commands must pass actor authorization.
func (c *ServerConfig) PRCommandAuthorizationEnabled() bool {
	return c != nil && c.PRCommandAuthorization.Enabled
}

// ReviewPolicyEnabled returns true when the instance-wide review policy is on,
// so apply/apply-confirm PR comments for every database must pass the review
// gate. A database can also opt in on its own; ReviewPolicyEnabledForDatabase
// covers both.
func (c *ServerConfig) ReviewPolicyEnabled() bool {
	return c != nil && c.ReviewPolicy.Enabled
}

// ReviewPolicyEnabledForDatabase returns true when apply/apply-confirm PR
// comments for database must pass the review gate: the instance-wide review
// policy is on, or the database opts in with its own review_policy.
func (c *ServerConfig) ReviewPolicyEnabledForDatabase(database string) bool {
	if c.ReviewPolicyEnabled() {
		return true
	}
	if c == nil {
		return false
	}
	dbConfig := c.Database(database)
	return dbConfig != nil && dbConfig.ReviewPolicy.Enabled
}

// ReviewPolicyRequiresReapprovalForDatabase returns whether an approval on
// an earlier commit counts for database only while the PR's schema change is
// the one it reviewed: the database's own review_policy.require_reapproval
// when set, otherwise the instance-wide one. Unset in both, it is false, and
// an authorized approval counts until the reviewer withdraws it or GitHub
// dismisses it.
func (c *ServerConfig) ReviewPolicyRequiresReapprovalForDatabase(database string) bool {
	if c == nil {
		return false
	}
	if dbConfig := c.Database(database); dbConfig != nil && dbConfig.ReviewPolicy.RequireReapproval != nil {
		return *dbConfig.ReviewPolicy.RequireReapproval
	}
	return c.ReviewPolicy.RequireReapproval != nil && *c.ReviewPolicy.RequireReapproval
}

// ReviewPolicyIncludesDatabaseOperators returns whether database-scoped
// operator principals should satisfy the review gate. Defaults to true.
func (c *ServerConfig) ReviewPolicyIncludesDatabaseOperators() bool {
	return c == nil || c.ReviewPolicy.IncludeDatabaseOperators == nil || *c.ReviewPolicy.IncludeDatabaseOperators
}

// ParseGitHubTeamPrincipal splits a configured team principal in "org/team-slug"
// form. Team principals are optional; callers should only parse values that were
// explicitly configured.
func ParseGitHubTeamPrincipal(value string) (org, slug string, err error) {
	if strings.TrimSpace(value) != value {
		return "", "", fmt.Errorf("value has leading or trailing whitespace")
	}
	parts := strings.Split(value, "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", fmt.Errorf("value must be in org/team-slug form")
	}
	return parts[0], parts[1], nil
}

// GitHubTeamsInRepoOrg returns the teams that belong to the organization
// owning repo, as "owner/name", and leaves out the rest. SchemaBot reads team
// membership with the installation token of the PR's repository, and GitHub
// answers that only for teams of the installation's own organization, so a
// team of another organization can never authorize anyone on the PR. One
// server can then list teams of several organizations, and each PR checks and
// shows only its own organization's. A team that does not parse is kept, so
// the membership check still rejects it, and a repo with no owner keeps every
// team.
func GitHubTeamsInRepoOrg(repo string, teams []string) []string {
	owner := RepoOwner(repo)
	if owner == "" {
		return teams
	}
	var kept []string
	for _, team := range teams {
		if teamInOrg(team, owner) {
			kept = append(kept, team)
			continue
		}
		slog.Debug("leaving out a GitHub team of another organization; it cannot authorize anyone on this repository's PRs",
			"repo", repo, "team", team)
	}
	return kept
}

// RepoOwner returns the owner of repo, as "owner/name", or "" when repo has
// none.
func RepoOwner(repo string) string {
	owner, _, _ := strings.Cut(repo, "/")
	if owner == repo {
		return ""
	}
	return owner
}

// teamInOrg reports whether team belongs to org, ignoring case and a leading
// "@". A team that does not parse counts as belonging, so the membership
// check still rejects it rather than a filter dropping it unseen.
func teamInOrg(team, org string) bool {
	teamOrg, _, err := ParseGitHubTeamPrincipal(team)
	return err != nil || strings.EqualFold(strings.TrimPrefix(teamOrg, "@"), org)
}

func validatePRCommandAuthorization(config PRCommandAuthorizationConfig) error {
	if err := validateGitHubTeamPrincipals("pr_command_authorization.admin_teams", config.AdminTeams); err != nil {
		return err
	}
	if err := validateGitHubUsers("pr_command_authorization.admin_users", config.AdminUsers); err != nil {
		return err
	}
	return nil
}

func validateReviewPolicy(config ReviewPolicyConfig) error {
	if err := validateGitHubTeamPrincipals("review_policy.admin_teams", config.AdminTeams); err != nil {
		return err
	}
	if err := validateGitHubUsers("review_policy.admin_users", config.AdminUsers); err != nil {
		return err
	}
	return nil
}

// validateDatabaseReviewPolicy rejects a database that opts into the review
// gate unless every PR it accepts has a configured principal who can approve
// it. Without one, the gate fails that PR's every apply with an error instead
// of asking for a review.
func (c *ServerConfig) validateDatabaseReviewPolicy(database string, dbConfig DatabaseConfig) error {
	if dbConfig.ReviewPolicy.RequireReapproval != nil && !c.ReviewPolicyEnabled() && !dbConfig.ReviewPolicy.Enabled {
		return fmt.Errorf("databases.%s.review_policy.require_reapproval needs the review gate on for the database: set databases.%s.review_policy.enabled or review_policy.enabled", database, database)
	}
	if !dbConfig.ReviewPolicy.Enabled {
		return nil
	}
	if c.ReviewPolicyIncludesDatabaseOperators() && (len(dbConfig.OperatorTeams) > 0 || len(dbConfig.OperatorUsers) > 0) {
		return nil
	}
	if len(c.ReviewPolicy.AdminTeams) > 0 || len(c.ReviewPolicy.AdminUsers) > 0 {
		return nil
	}
	// Otherwise each repo the database accepts needs admins of its own: a
	// repo's admins approve only that repo's PRs, and CODEOWNERS approve only
	// a PR whose files they own, so neither covers every PR.
	const fix = "set the database's operator_teams or operator_users (with review_policy.include_database_operators left on), or review_policy.admin_teams or admin_users"
	repos := dbConfig.AllowedRepos
	if len(repos) == 0 || slices.Contains(repos, "*") {
		// The database accepts every repository SchemaBot serves, which is
		// every repository when none are configured.
		if len(c.Repos) == 0 {
			return fmt.Errorf("databases.%s.review_policy.enabled requires someone who can approve every PR, but the database accepts any repository and no repos are configured: %s", database, fix)
		}
		repos = slices.Sorted(maps.Keys(c.Repos))
	}
	for _, repo := range repos {
		if teams, users := c.RepoAdmins(repo); len(teams) == 0 && len(users) == 0 {
			return fmt.Errorf("databases.%s.review_policy.enabled requires someone who can approve every PR, but repos.%s, which the database accepts schema changes from, has no admin_teams or admin_users: set them, or %s", database, repo, fix)
		}
	}
	return nil
}

func validateDatabaseActorAuthorization(database string, dbConfig DatabaseConfig) error {
	if err := validateGitHubTeamPrincipals("databases."+database+".operator_teams", dbConfig.OperatorTeams); err != nil {
		return err
	}
	if err := validateGitHubUsers("databases."+database+".operator_users", dbConfig.OperatorUsers); err != nil {
		return err
	}
	return nil
}

// validateDatabaseCommandApps rejects a command_apps slug that is malformed
// or that names a trusted sibling SchemaBot App: those Apps' comments are
// SchemaBot's own, and running them as commands could loop.
func (c *ServerConfig) validateDatabaseCommandApps(database string, dbConfig DatabaseConfig) error {
	field := "databases." + database + ".command_apps"
	if err := validateGitHubUsers(field, dbConfig.CommandApps); err != nil {
		return err
	}
	trusted := c.allTrustedCheckAppSlugs()
	for _, slug := range dbConfig.CommandApps {
		if strings.HasSuffix(slug, "[bot]") {
			return fmt.Errorf("%s contains %q: list the App slug, without the [bot] suffix of its login", field, slug)
		}
		if !appSlugPattern.MatchString(slug) {
			return fmt.Errorf("%s contains %q, which is not a GitHub App slug: use letters, digits, hyphens and underscores, as in the App's URL", field, slug)
		}
		if slices.ContainsFunc(trusted, func(t string) bool { return strings.EqualFold(t, slug) }) {
			return fmt.Errorf("%s contains %q, which is in trusted-check-app-slugs: a SchemaBot App's comments are never commands", field, slug)
		}
	}
	return nil
}

// allTrustedCheckAppSlugs returns every App's trusted-check-app-slugs.
func (c *ServerConfig) allTrustedCheckAppSlugs() []string {
	slugs := slices.Clone(c.GitHub.TrustedCheckAppSlugs)
	for _, app := range c.Apps {
		slugs = append(slugs, app.TrustedCheckAppSlugs...)
	}
	return slugs
}

// CommandAppSlug returns the slug of the App behind a comment author's login
// when that App is listed in command_apps for some database that accepts
// repo. Only such an App's comments are parsed as commands; whether it may
// run a given command is decided per database by IsCommandApp.
func (c *ServerConfig) CommandAppSlug(repo, login string) (string, bool) {
	slug, ok := strings.CutSuffix(login, "[bot]")
	if c == nil || !ok || slug == "" {
		return "", false
	}
	for _, db := range c.DatabaseConfigs() {
		if len(db.AllowedRepos) > 0 && !repoAllowed(db.AllowedRepos, repo) {
			continue
		}
		if slices.ContainsFunc(db.CommandApps, func(s string) bool { return strings.EqualFold(s, slug) }) {
			return slug, true
		}
	}
	return "", false
}

// IsCommandApp reports whether login is the bot login of an App listed in
// database's command_apps, and the database accepts repo.
func (c *ServerConfig) IsCommandApp(repo, database, login string) bool {
	slug, ok := strings.CutSuffix(login, "[bot]")
	if c == nil || !ok || slug == "" {
		return false
	}
	db := c.Database(database)
	if db == nil || (len(db.AllowedRepos) > 0 && !repoAllowed(db.AllowedRepos, repo)) {
		return false
	}
	return slices.ContainsFunc(db.CommandApps, func(s string) bool { return strings.EqualFold(s, slug) })
}

// IsConfiguredCommandApp reports whether login is the bot login of an App
// that any database lists in command_apps, whichever repository or database
// is asking. The review gate uses it so that a command App's approval never
// counts anywhere, including for a database that did not list it.
func (c *ServerConfig) IsConfiguredCommandApp(login string) bool {
	slug, ok := strings.CutSuffix(login, "[bot]")
	if c == nil || !ok || slug == "" {
		return false
	}
	for _, db := range c.DatabaseConfigs() {
		if slices.ContainsFunc(db.CommandApps, func(s string) bool { return strings.EqualFold(s, slug) }) {
			return true
		}
	}
	return false
}

func validateRepoActorAuthorization(repo string, repoConfig RepoConfig) error {
	if err := validateGitHubTeamPrincipals("repos."+repo+".admin_teams", repoConfig.AdminTeams); err != nil {
		return err
	}
	// A repository's admin team decides only that repository's PRs, so a team
	// of another organization could never match (GitHubTeamsInRepoOrg).
	if owner := RepoOwner(repo); owner != "" {
		for _, team := range repoConfig.AdminTeams {
			if !teamInOrg(team, owner) {
				return fmt.Errorf("repos.%s.admin_teams contains team %q of another organization, which can never act on that repository's PRs: list a team of %q instead", repo, team, owner)
			}
		}
	}
	if err := validateGitHubUsers("repos."+repo+".admin_users", repoConfig.AdminUsers); err != nil {
		return err
	}
	return nil
}

func validateGitHubTeamPrincipals(field string, teams []string) error {
	seen := make(map[string]struct{}, len(teams))
	for _, team := range teams {
		if _, _, err := ParseGitHubTeamPrincipal(team); err != nil {
			return fmt.Errorf("%s contains invalid team %q: %w", field, team, err)
		}
		key := strings.ToLower(team)
		if _, ok := seen[key]; ok {
			return fmt.Errorf("%s contains duplicate value %q", field, team)
		}
		seen[key] = struct{}{}
	}
	return nil
}

func validateGitHubUsers(field string, users []string) error {
	seen := make(map[string]struct{}, len(users))
	for _, user := range users {
		trimmed := strings.TrimSpace(user)
		if trimmed == "" {
			return fmt.Errorf("%s contains an empty value", field)
		}
		if trimmed != user {
			return fmt.Errorf("%s contains value %q with leading or trailing whitespace", field, user)
		}
		if strings.Contains(user, "/") {
			return fmt.Errorf("%s contains invalid user %q: users must not contain /", field, user)
		}
		key := strings.ToLower(user)
		if _, ok := seen[key]; ok {
			return fmt.Errorf("%s contains duplicate value %q", field, user)
		}
		seen[key] = struct{}{}
	}
	return nil
}

// PRCommandAuthorizedPrincipals returns the GitHub principals (teams as
// "org/team", plain user logins) allowed to run mutating PR commands for
// database via repo, split into the database's own operator teams/users and
// the broader principals (deployment-wide admins, then the repository's
// admins). Teams of an organization other than repo's are left out, as
// GitHubTeamsInRepoOrg describes. Rejection comments surface the two groups
// so a blocked user pings the database's operators first; a principal
// configured in both groups is listed only as an operator.
func (c *ServerConfig) PRCommandAuthorizedPrincipals(repo, database string) (operators, others []string) {
	if c == nil {
		return nil, nil
	}
	seen := map[string]bool{}
	add := func(dst []string, items []string) []string {
		for _, item := range items {
			// GitHub logins and team slugs are case-insensitive, and operators
			// sometimes configure them with a leading "@" — normalize both so
			// the rendered list never repeats one principal in two spellings.
			display := strings.TrimPrefix(strings.TrimSpace(item), "@")
			if display == "" || seen[strings.ToLower(display)] {
				continue
			}
			seen[strings.ToLower(display)] = true
			dst = append(dst, display)
		}
		return dst
	}
	if db, ok := c.DatabaseConfigs()[database]; ok {
		operators = add(operators, GitHubTeamsInRepoOrg(repo, db.OperatorTeams))
		operators = add(operators, db.OperatorUsers)
	}
	others = add(others, GitHubTeamsInRepoOrg(repo, c.PRCommandAuthorization.AdminTeams))
	others = add(others, c.PRCommandAuthorization.AdminUsers)
	repoAdminTeams, repoAdminUsers := c.RepoAdmins(repo)
	others = add(others, GitHubTeamsInRepoOrg(repo, repoAdminTeams))
	others = add(others, repoAdminUsers)
	return operators, others
}
