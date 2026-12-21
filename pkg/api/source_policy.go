package api

import (
	"errors"
	"fmt"
	"path"
	"strings"

	"github.com/block/schemabot/pkg/storage"
)

const (
	SourcePolicyReasonUnknown               = "unknown"
	SourcePolicyReasonMissingServerConfig   = "missing_server_config"
	SourcePolicyReasonMissingDatabaseConfig = "missing_database_config"
	SourcePolicyReasonMissingRepository     = "missing_repository"
	SourcePolicyReasonMissingPullRequest    = "missing_pull_request"
	SourcePolicyReasonMissingSchemaPath     = "missing_schema_path"
	SourcePolicyReasonUnauthorizedRepo      = "unauthorized_repo"
	SourcePolicyReasonUnauthorizedSchemaDir = "unauthorized_schema_dir"
)

// SourcePolicyError is returned when server-side source policy blocks a plan or
// apply. Reason is stable for metrics and API clients; Message is the
// operator-facing text shown by PR comments and direct API errors.
type SourcePolicyError struct {
	Reason  string
	Message string
}

func (e *SourcePolicyError) Error() string {
	return e.Message
}

func sourcePolicyReason(err error) string {
	var policyErr *SourcePolicyError
	if errors.As(err, &policyErr) {
		return policyErr.Reason
	}
	return SourcePolicyReasonUnknown
}

// PlanSourcePolicyRequest is the source metadata used for database ownership
// checks.
type PlanSourcePolicyRequest struct {
	Database    string
	Repository  string
	PullRequest int
	SchemaPath  string
}

// AuthorizePlanSource verifies that a trusted GitHub PR source is allowed to
// manage the requested database. Direct operator/API paths skip this helper at
// the caller because they do not have SchemaBot-discovered source metadata.
//
// Keep in sync with AZ-14 in docs/invariants.md: every request that queues an
// apply reaches this check through Service.ExecuteApply.
func (c *ServerConfig) AuthorizePlanSource(req PlanSourcePolicyRequest) error {
	if c == nil {
		return &SourcePolicyError{
			Reason:  SourcePolicyReasonMissingServerConfig,
			Message: fmt.Sprintf("database %q source policy could not be evaluated because server config is missing", req.Database),
		}
	}

	dbConfig := c.Database(req.Database)
	if dbConfig == nil {
		return &SourcePolicyError{
			Reason:  SourcePolicyReasonMissingDatabaseConfig,
			Message: fmt.Sprintf("database %q source policy could not be evaluated because database config is missing", req.Database),
		}
	}
	if !dbConfig.hasSourcePolicy() {
		return nil
	}

	if strings.TrimSpace(req.Repository) == "" {
		return &SourcePolicyError{
			Reason:  SourcePolicyReasonMissingRepository,
			Message: fmt.Sprintf("database %q has source policy configured, but the plan source repository is missing", req.Database),
		}
	}
	if req.PullRequest <= 0 {
		return &SourcePolicyError{
			Reason:  SourcePolicyReasonMissingPullRequest,
			Message: fmt.Sprintf("database %q has source policy configured, but the plan source pull request is missing", req.Database),
		}
	}
	if strings.TrimSpace(req.SchemaPath) == "" {
		return &SourcePolicyError{
			Reason:  SourcePolicyReasonMissingSchemaPath,
			Message: fmt.Sprintf("database %q has source policy configured, but the plan source schema path is missing", req.Database),
		}
	}

	if len(dbConfig.AllowedRepos) > 0 {
		if !repoAllowed(dbConfig.AllowedRepos, req.Repository) {
			return &SourcePolicyError{
				Reason: SourcePolicyReasonUnauthorizedRepo,
				Message: fmt.Sprintf(
					"repo %q is not authorized for database %q. Update databases.%s.allowed_repos in server config if this is intentional",
					req.Repository, req.Database, req.Database,
				),
			}
		}
	}

	if len(dbConfig.AllowedDirs) > 0 {
		if !schemaPathAllowed(dbConfig.AllowedDirs, req.SchemaPath) {
			return &SourcePolicyError{
				Reason: SourcePolicyReasonUnauthorizedSchemaDir,
				Message: fmt.Sprintf(
					"schema path %q is not authorized for database %q. Update databases.%s.allowed_dirs in server config if this is intentional",
					req.SchemaPath, req.Database, req.Database,
				),
			}
		}
	}

	return nil
}

// RepoHasSchemaDirAllowlist reports whether this repository has any configured
// database with allowed_dirs. When true, those directories are the repo-level
// ownership boundary for SchemaBot config discovery.
func (c *ServerConfig) RepoHasSchemaDirAllowlist(repo string) bool {
	if c == nil {
		return false
	}
	for _, dbConfig := range c.DatabaseConfigs() {
		if len(dbConfig.AllowedDirs) == 0 {
			continue
		}
		if databaseAllowsRepo(dbConfig, repo) {
			return true
		}
	}
	return false
}

// SchemaPathAllowedForRepo reports whether schemaPath is under any allowed_dirs
// for databases this repository may manage. Call RepoHasSchemaDirAllowlist first
// when callers need to distinguish "no repo allowlist" from "not allowed".
func (c *ServerConfig) SchemaPathAllowedForRepo(repo, schemaPath string) bool {
	if c == nil {
		return false
	}
	for _, dbConfig := range c.DatabaseConfigs() {
		if len(dbConfig.AllowedDirs) == 0 {
			continue
		}
		if !databaseAllowsRepo(dbConfig, repo) {
			continue
		}
		if schemaPathAllowed(dbConfig.AllowedDirs, schemaPath) {
			return true
		}
	}
	return false
}

// DatabaseForSchemaPath returns the name of the database whose allowed_dirs
// covers schemaPath for a repository permitted to manage it, and whether one was
// found. It is the inverse of the source-policy authorization check: given a
// schema file with no in-repo config, it answers "which managed database owns
// this directory" so operators get a precise message.
func (c *ServerConfig) DatabaseForSchemaPath(repo, schemaPath string) (string, bool) {
	if c == nil {
		return "", false
	}
	for name, dbConfig := range c.DatabaseConfigs() {
		if len(dbConfig.AllowedDirs) == 0 || !databaseAllowsRepo(dbConfig, repo) {
			continue
		}
		if schemaPathAllowed(dbConfig.AllowedDirs, schemaPath) {
			return name, true
		}
	}
	return "", false
}

func (d DatabaseConfig) hasSourcePolicy() bool {
	return len(d.AllowedRepos) > 0 || len(d.AllowedDirs) > 0
}

func validateDatabaseSourcePolicy(database string, dbConfig DatabaseConfig) error {
	if err := validateAllowedRepos("databases."+database+".allowed_repos", dbConfig.AllowedRepos); err != nil {
		return err
	}

	normalizedDirs := make(map[string]struct{}, len(dbConfig.AllowedDirs))
	for _, dir := range dbConfig.AllowedDirs {
		normalized, err := normalizeSchemaPath(dir)
		if err != nil {
			return fmt.Errorf("databases.%s.allowed_dirs contains invalid value %q: %w", database, dir, err)
		}
		if _, ok := normalizedDirs[normalized]; ok {
			return fmt.Errorf("databases.%s.allowed_dirs contains duplicate value %q", database, normalized)
		}
		normalizedDirs[normalized] = struct{}{}
	}

	return nil
}

func validateAllowedRepos(field string, repos []string) error {
	seen := make(map[string]struct{}, len(repos))
	for _, repo := range repos {
		trimmed := strings.TrimSpace(repo)
		if trimmed == "" {
			return fmt.Errorf("%s contains an empty value", field)
		}
		if trimmed != repo {
			return fmt.Errorf("%s contains value %q with leading or trailing whitespace", field, repo)
		}
		if _, ok := seen[trimmed]; ok {
			return fmt.Errorf("%s contains duplicate value %q", field, trimmed)
		}
		seen[trimmed] = struct{}{}
	}
	return nil
}

func repoAllowed(allowedRepos []string, repo string) bool {
	repo = storage.CanonicalKey(strings.TrimSpace(repo))
	for _, allowed := range allowedRepos {
		// Entries loaded through config are already canonical; folding here
		// too keeps the match correct for allow-lists built any other way.
		switch storage.CanonicalKey(strings.TrimSpace(allowed)) {
		case "*":
			return true
		case repo:
			return true
		}
	}
	return false
}

func databaseAllowsRepo(dbConfig DatabaseConfig, repo string) bool {
	return len(dbConfig.AllowedRepos) == 0 || repoAllowed(dbConfig.AllowedRepos, repo)
}

func schemaPathAllowed(allowedDirs []string, schemaPath string) bool {
	cleanSchemaPath, err := normalizeSchemaPath(schemaPath)
	if err != nil {
		return false
	}

	// Each entry is judged on its own: an entry that does not normalize matches
	// nothing, and the entries after it are still consulted. Config load
	// rejects such entries, so this only matters for lists built any other way.
	for _, allowedDir := range allowedDirs {
		cleanAllowedDir, err := normalizeSchemaPath(allowedDir)
		if err != nil {
			continue
		}
		if cleanAllowedDir == "*" {
			return true
		}
		if cleanSchemaPath == cleanAllowedDir {
			return true
		}
		if cleanAllowedDir != "." && strings.HasPrefix(cleanSchemaPath, cleanAllowedDir+"/") {
			return true
		}
	}
	return false
}

func normalizeSchemaPath(value string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("path is empty")
	}
	if value == "*" {
		return "*", nil
	}
	if strings.HasPrefix(value, "/") {
		return "", fmt.Errorf("path must be repo-relative")
	}

	cleaned := path.Clean(value)
	if cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("path must not escape the repository")
	}
	return cleaned, nil
}
