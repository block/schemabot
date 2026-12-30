package github

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"sort"
	"strings"

	"go.yaml.in/yaml/v3"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/storage"
)

// DatabaseType represents the type of database backend.
type DatabaseType string

const (
	DatabaseTypeVitess   DatabaseType = "vitess"
	DatabaseTypeMySQL    DatabaseType = "mysql"
	DatabaseTypeStrata   DatabaseType = "strata"
	DatabaseTypePostgres DatabaseType = "postgres"
)

// SchemabotConfig represents the schemabot.yaml configuration file.
// The presence of this file in a directory indicates that directory contains schema files.
//
// Database and Type are row-identity keys: FetchConfig folds them with
// storage.CanonicalKey so a consumer repository's spelling always matches the
// canonical server config key and the identity stored on every row, whatever
// case the file was written in.
type SchemabotConfig struct {
	Database string       `yaml:"database" json:"database"`
	Name     string       `yaml:"name" json:"name"`
	Type     DatabaseType `yaml:"type,omitempty" json:"type,omitempty"`
	// Profile names a CLI profile on the machine that ran init --sample. It is
	// a local CLI setting the server does not read; it is declared here so the
	// strict parse of a repository's schemabot.yaml accepts a file that carries it.
	Profile string `yaml:"profile,omitempty" json:"-"`
	// IgnoreNamespaces lists namespace subdirectories of the schema root that
	// SchemaBot must not reconcile against the live database — for example a
	// keyspace that only exists in local test infrastructure. Ignored
	// namespaces are excluded from plans, applies, and checks.
	IgnoreNamespaces []string `yaml:"ignore_namespaces,omitempty" json:"ignore_namespaces,omitempty"`
	// IgnoreTables lists live tables SchemaBot must not reconcile — for example
	// the bookkeeping table of a versioned schema change tool, or a table
	// another team owns in a shared schema. Without the exclusion a live table
	// no schema file declares is planned as DROP TABLE, which blocks the merge.
	// Entries are matched against the target's own catalog, in every namespace
	// the plan covers: a plain entry exactly and case-sensitively, and an entry
	// wrapped in slashes, such as /^events_[0-9]+$/, as a regular expression
	// over the whole name, for a family of tables created at runtime. Every
	// plan discloses what it withheld.
	IgnoreTables []string `yaml:"ignore_tables,omitempty" json:"ignore_tables,omitempty"`
	// DropTables lists live tables no schema file declares that SchemaBot
	// should drop — for example an online schema change's leftover "_" table,
	// which every plan otherwise skips by its name. Each entry is one exact,
	// case-sensitive table name; there are no patterns, so the config diff
	// shows every table a plan will drop. MySQL only. Each drop is an unsafe
	// change and goes through the usual review.
	DropTables []string `yaml:"drop_tables,omitempty" json:"drop_tables,omitempty"`
	// Agents is the database's agent policy: where and when a coding agent may
	// post an apply on its own. The server does not act on it, since it cannot
	// tell an agent's comment from its user's; the agent skill reads it from
	// the default branch. It is declared and validated so the strict parse
	// accepts a file that carries it and refuses one an agent could misread.
	Agents *schema.Agents `yaml:"agents,omitempty" json:"-"`
}

// GetType returns the database type. Type is always set — FetchConfig rejects empty values.
func (c *SchemabotConfig) GetType() DatabaseType {
	return c.Type
}

// DiscoveredConfig represents a schemabot.yaml config found via Tree API search.
type DiscoveredConfig struct {
	Config    *SchemabotConfig
	Path      string // Full path to schemabot.yaml file
	SchemaDir string // Directory containing schemabot.yaml
}

// ConfigFileName is the name of the schemabot config file.
const ConfigFileName = "schemabot.yaml"

// Config discovery errors.
var (
	ErrNoConfig        = fmt.Errorf("no schemabot.yaml config found")
	ErrInvalidConfig   = fmt.Errorf("invalid schemabot.yaml config found")
	ErrMultipleConfigs = fmt.Errorf("multiple schemabot.yaml configs found - use -d flag to specify database")
)

// Incomplete-data errors signal that GitHub returned a capped or truncated
// listing, so the set of files or directories SchemaBot examined may be partial.
var (
	ErrGitTreeTruncated  = fmt.Errorf("GitHub returned a truncated repository tree, so config discovery is incomplete")
	ErrPRFilesIncomplete = fmt.Errorf("GitHub returned the maximum number of pull request files, so config discovery is incomplete")
	ErrDirListingCapped  = fmt.Errorf("GitHub returned the maximum number of directory entries, so schema discovery is incomplete")

	// ErrConfigDiscoveryTruncated is the config-discovery case of
	// ErrGitTreeTruncated, which it wraps: the tree was truncated and the
	// server-configured schema directories could not bound where a
	// schemabot.yaml may live, either because they leave it open or because
	// one of them is itself too large to list, so no scoped probe could stand
	// in for the whole-repository scan. Schema-file loading below an already discovered
	// config returns the bare ErrGitTreeTruncated instead, so callers can tell
	// "could not find the config" from "found it, could not list its files".
	ErrConfigDiscoveryTruncated = fmt.Errorf("%w. The configured schema directories do not bound where schemabot.yaml may live", ErrGitTreeTruncated)
)

// ConfigCandidate identifies one schemabot.yaml config an ambiguous command
// could target: the database it declares and the directory that holds it.
type ConfigCandidate struct {
	Database  string
	SchemaDir string
}

// MultipleConfigsError reports that a command without -d matched more than one
// config, so the user must name the database. It carries every candidate so
// callers render the choices from fields instead of parsing the message. It
// matches ErrMultipleConfigs under errors.Is.
type MultipleConfigsError struct {
	Candidates []ConfigCandidate
}

func newMultipleConfigsError(configs []DiscoveredConfig) *MultipleConfigsError {
	candidates := make([]ConfigCandidate, 0, len(configs))
	for _, dc := range configs {
		candidates = append(candidates, ConfigCandidate{Database: dc.Config.Database, SchemaDir: dc.SchemaDir})
	}
	return &MultipleConfigsError{Candidates: candidates}
}

func (e *MultipleConfigsError) Error() string {
	described := make([]string, 0, len(e.Candidates))
	for _, candidate := range e.Candidates {
		described = append(described, fmt.Sprintf("`%s` (%s)", candidate.Database, candidate.SchemaDir))
	}
	return fmt.Sprintf("%s: %s", ErrMultipleConfigs, strings.Join(described, ", "))
}

// Unwrap makes the error match ErrMultipleConfigs under errors.Is.
func (e *MultipleConfigsError) Unwrap() error { return ErrMultipleConfigs }

// Databases lists the database each candidate declares, in discovery order.
func (e *MultipleConfigsError) Databases() []string {
	databases := make([]string, 0, len(e.Candidates))
	for _, candidate := range e.Candidates {
		databases = append(databases, candidate.Database)
	}
	return databases
}

// DatabaseNotFoundError indicates the specified database was not found in any config.
type DatabaseNotFoundError struct {
	DatabaseName       string
	AvailableDatabases []string
	// SearchedDirs lists the directories a database-scoped search probed when
	// GitHub truncated the repository tree and only the database's configured
	// schema directories could be searched. Empty when the whole repository
	// was searched.
	SearchedDirs []string
	// SearchScoped reports that the search was limited to SearchedDirs because
	// GitHub truncated the repository tree. Scoped with no directories means
	// the server configures no schema directory for the database in this
	// repository, which by the ConfigDirHints contract is a database that does
	// not accept changes from the repository.
	SearchScoped bool
	// UnreadableConfigs lists the configs the search found but could not
	// read or parse. Any one of them may be the database's, so a miss with
	// unreadable configs does not establish that the database's config is
	// absent.
	UnreadableConfigs []string
}

// Conclusive reports whether the miss establishes that the searched locations
// hold no config for the database: every config the search found was read.
func (e *DatabaseNotFoundError) Conclusive() bool {
	return len(e.UnreadableConfigs) == 0
}

// RepositoryNotAccepted reports whether the miss is a policy answer rather than
// a search result: the database is configured on the server but accepts no
// schema changes from this repository, so no location in it was searched.
func (e *DatabaseNotFoundError) RepositoryNotAccepted() bool {
	return e.SearchScoped && len(e.SearchedDirs) == 0
}

func (e *DatabaseNotFoundError) Error() string {
	if e.RepositoryNotAccepted() {
		return fmt.Sprintf("database '%s' accepts no schema changes from this repository. The server configures no schema directories for it here",
			e.DatabaseName)
	}
	if len(e.SearchedDirs) > 0 {
		return fmt.Sprintf("database '%s' not found in its configured schema directories: %s",
			e.DatabaseName, strings.Join(e.SearchedDirs, ", "))
	}
	if len(e.AvailableDatabases) == 0 {
		return fmt.Sprintf("database '%s' not found", e.DatabaseName)
	}
	return fmt.Sprintf("database '%s' not found. Available databases: %s",
		e.DatabaseName, strings.Join(e.AvailableDatabases, ", "))
}

// InvalidConfigInfo holds information about an invalid config file: one that
// failed to parse or validate, or that the tree lists and GitHub answers with
// not-found. A file GitHub failed to serve with any other error is never
// recorded here, because a retry can fix it.
type InvalidConfigInfo struct {
	Path  string
	Error string
}

// ConfigReadError reports that a schemabot.yaml could not be read from GitHub,
// as opposed to read and found invalid. A retry can succeed, so a caller must
// not report it as a rejected config.
type ConfigReadError struct {
	Path string
	Err  error
}

func (e *ConfigReadError) Error() string {
	return fmt.Sprintf("fetch config at %s: %v", e.Path, e.Err)
}

func (e *ConfigReadError) Unwrap() error { return e.Err }

// invalidConfigError reports a schemabot.yaml that was read and failed to
// parse or validate. The file's content at a commit never changes, so it
// matches ErrInvalidConfig and a caller can treat it as the answer for that
// commit rather than retry it. It also wraps the cause, so the parser's or
// validator's own error stays reachable.
type invalidConfigError struct {
	path  string
	cause error
}

func (e *invalidConfigError) Error() string {
	return fmt.Sprintf("invalid schemabot.yaml at %s: %v", e.path, e.cause)
}

func (e *invalidConfigError) Unwrap() []error { return []error{ErrInvalidConfig, e.cause} }

// FetchConfig fetches and parses the schemabot.yaml config file from a specific path.
// A file that was read and is not a valid config returns an error matching
// ErrInvalidConfig. A file GitHub answers with not-found returns ErrNoConfig.
// A file GitHub failed to serve with any other error is a *ConfigReadError,
// which a retry can fix, and never matches ErrInvalidConfig.
func (ic *InstallationClient) FetchConfig(ctx context.Context, repo, configPath, ref string) (*SchemabotConfig, error) {
	content, err := ic.fetchConfigContent(ctx, repo, configPath, ref)
	if err != nil {
		if IsNotFoundError(err) {
			return nil, ErrNoConfig
		}
		return nil, &ConfigReadError{Path: configPath, Err: err}
	}
	return parseConfig(configPath, content)
}

// parseConfig parses and validates the content of the schemabot.yaml at
// configPath. Content that is not a valid config returns an error matching
// ErrInvalidConfig.
func parseConfig(configPath, content string) (*SchemabotConfig, error) {
	var config SchemabotConfig
	decoder := yaml.NewDecoder(strings.NewReader(content))
	decoder.KnownFields(true)
	if err := decoder.Decode(&config); err != nil {
		return nil, &invalidConfigError{path: configPath, cause: err}
	}
	declaredType := config.Type
	config.Database = storage.CanonicalKey(config.Database)
	config.Type = DatabaseType(storage.CanonicalKey(string(config.Type)))

	if config.Database == "" {
		return nil, &invalidConfigError{path: configPath, cause: errors.New("database is required")}
	}
	if config.Type == "" {
		return nil, &invalidConfigError{path: configPath, cause: errors.New("type is required. Copy the type from this database's server registration (normally 'mysql', 'postgres', or 'vitess')")}
	}
	switch config.Type {
	case DatabaseTypeVitess, DatabaseTypeMySQL, DatabaseTypeStrata, DatabaseTypePostgres:
	default:
		return nil, &invalidConfigError{path: configPath, cause: fmt.Errorf("unknown type '%s'. Copy the type from this database's server registration (normally 'mysql', 'postgres', or 'vitess')", declaredType)}
	}
	if err := validateConfigSettings(&config); err != nil {
		return nil, &invalidConfigError{path: configPath, cause: err}
	}

	return &config, nil
}

// validateConfigSettings checks the exclusion, dropped-table, and agent
// settings of a config whose identity fields are already valid.
func validateConfigSettings(config *SchemabotConfig) error {
	if err := schema.ValidateIgnoreNamespaces(config.IgnoreNamespaces); err != nil {
		return err
	}
	if err := schema.ValidateIgnoreTables(config.IgnoreTables); err != nil {
		return err
	}
	if _, err := engine.NewDroppedTables(config.DropTables); err != nil {
		return err
	}
	return schema.ValidateAgents(config.Agents)
}

// fetchConfigContent reads the file at configPath on ref. Once a read at a
// full commit SHA has returned a file, a later read of the same path at the
// same commit is served from the installation's blob cache without a request.
// A file GitHub did not return, missing or failed, is read again every time:
// GitHub can briefly answer not-found for a commit it has just received.
//
// Callers that miss on the same path at the same full commit SHA at the same
// time share one read, which answers each of them alike, so overlapping
// deliveries on one head send one request. Each caller returns its own
// context's error as soon as that context ends, and the read continues for
// the others.
func (ic *InstallationClient) fetchConfigContent(ctx context.Context, repo, configPath, ref string) (string, error) {
	if content, ok := ic.indexedConfigContent(repo, configPath, ref); ok {
		return content, nil
	}
	if !fullObjectSHA.MatchString(ref) {
		// A branch name or short SHA can name another commit by the time a
		// second caller reads it, so its reads are not shared.
		return ic.readConfigContent(ctx, repo, configPath, ref)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	flight := ic.configReads.DoChan(repo+"\x00"+ref+"\x00"+configPath, func() (any, error) {
		// A read may have landed between the first miss and the start of
		// this flight.
		if content, ok := ic.indexedConfigContent(repo, configPath, ref); ok {
			return content, nil
		}
		// The read is detached from the caller that started it, so its giving
		// up does not fail the others, and it is capped at sharedFetchTimeout.
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sharedFetchTimeout)
		defer cancel()
		content, err := ic.readConfigContent(fetchCtx, repo, configPath, ref)
		if err != nil {
			return nil, sharedReadError(fetchCtx, err)
		}
		return content, nil
	})
	select {
	case <-ctx.Done():
		return "", ctx.Err()
	case result := <-flight:
		if result.Err != nil {
			return "", result.Err
		}
		return result.Val.(string), nil
	}
}

// indexedConfigContent returns the content of the blob the index records for
// configPath at ref, when the blob cache still holds it.
func (ic *InstallationClient) indexedConfigContent(repo, configPath, ref string) (string, bool) {
	sha, ok := ic.configBlobs.get(repo, ref, configPath)
	if !ok {
		return "", false
	}
	content, ok := ic.blobs.get(repo, sha)
	if !ok {
		ic.logger.Debug("config blob left the blob cache; reading the config from GitHub again",
			"repo", repo, "ref", ref, "path", configPath, "blob_sha", sha)
	}
	return content, ok
}

// readConfigContent reads the file at configPath on ref from GitHub and
// records it for later reads at that commit when its content is the blob
// GitHub reported.
func (ic *InstallationClient) readConfigContent(ctx context.Context, repo, configPath, ref string) (string, error) {
	result, err := ic.getRepositoryContents(ctx, repo, configPath, ref, "fetch file content")
	if err != nil {
		return "", err
	}
	if result.fileContent == nil {
		return "", fmt.Errorf("file not found: %s", configPath)
	}
	content, err := result.fileContent.GetContent()
	if err != nil {
		return "", fmt.Errorf("decode file content: %w", err)
	}
	// The path is indexed only under the blob its content hashes to. A
	// reported SHA that names other content could already be in the blob
	// cache as another file, which a later read would then return.
	sha := result.fileContent.GetSHA()
	if !isBlobContent(sha, content) {
		ic.logger.Debug("config content does not hash to the blob SHA GitHub reported; reading it from GitHub every time",
			"repo", repo, "ref", ref, "path", configPath, "blob_sha", sha)
		return content, nil
	}
	ic.blobs.put(repo, sha, content)
	ic.configBlobs.put(repo, ref, configPath, sha)
	return content, nil
}

// FindAllConfigsResult contains both valid and invalid config information.
type FindAllConfigsResult struct {
	ValidConfigs   []DiscoveredConfig
	InvalidConfigs []InvalidConfigInfo
}

// FindAllConfigs uses the Tree API to discover all schemabot.yaml config files
// in the repository. When the repository is too large for the Trees API to
// list completely, discovery falls back to scanning the server-configured
// schema directories for the repo; when no such fallback is possible it fails
// closed with ErrConfigDiscoveryTruncated.
func (ic *InstallationClient) FindAllConfigs(ctx context.Context, repo, ref string) (*FindAllConfigsResult, error) {
	entries, truncated, err := ic.FetchGitTree(ctx, repo, ref)
	if err != nil {
		return nil, fmt.Errorf("fetch git tree: %w", err)
	}
	if truncated {
		result, ok, hintErr := ic.findConfigsInHintDirs(ctx, repo, ref)
		if hintErr != nil {
			return nil, fmt.Errorf("discover schemabot configs in configured schema dirs of repo %s ref %s: %w", repo, ref, hintErr)
		}
		if !ok {
			return nil, fmt.Errorf("discover schemabot configs in repo %s ref %s: %w", repo, ref, ErrConfigDiscoveryTruncated)
		}
		ic.logger.Info("git tree truncated; discovered configs from configured schema dirs",
			"repo", repo, "ref", ref,
			"valid", len(result.ValidConfigs), "invalid", len(result.InvalidConfigs))
		return result, nil
	}

	result, err := ic.collectConfigsFromTree(ctx, repo, ref, entries)
	if err != nil {
		return nil, err
	}

	ic.logger.Debug("config discovery complete",
		"valid", len(result.ValidConfigs),
		"invalid", len(result.InvalidConfigs),
		"repo", repo,
	)
	return result, nil
}

// collectConfigsFromTree fetches and parses every schemabot.yaml among the
// given tree entries. Unparseable configs are reported as invalid rather than
// failing the whole discovery, and so is a listed file GitHub answers with
// not-found. A file GitHub failed to serve with any other error says nothing
// about the config, so it fails the walk instead of being reported as invalid.
func (ic *InstallationClient) collectConfigsFromTree(ctx context.Context, repo, ref string, entries []TreeEntry) (*FindAllConfigsResult, error) {
	result := &FindAllConfigsResult{}
	for _, entry := range entries {
		if entry.Type != "blob" || !isConfigFile(entry.Path) {
			continue
		}
		file, err := ic.readConfigFile(ctx, repo, ref, entry)
		if err != nil {
			return nil, err
		}
		result.addConfig(file)
	}
	return result, nil
}

// configFile is the outcome of reading one schemabot.yaml that GitHub
// returned: the valid config, or the reason the file is not one.
type configFile struct {
	path    string
	config  *SchemabotConfig
	invalid error
}

// readConfigFile reads the schemabot.yaml that listed names. A file that was read
// and failed to parse or validate is an outcome of the read, kept in the
// result, as is a listed file GitHub answers with not-found. A file GitHub
// failed to serve with any other error, such as a refused read or a server
// error, says nothing about the config, so it is returned as an error that
// wraps the *ConfigReadError: recording it as invalid would let a caller act on
// a partial list as if the file were known to be bad.
//
// listed.Path is the file's path in the repository. When the installation
// already holds the blob listed names, the file is not read again: an
// unchanged config costs no request on a later commit.
func (ic *InstallationClient) readConfigFile(ctx context.Context, repo, ref string, listed TreeEntry) (configFile, error) {
	configPath := listed.Path
	var config *SchemabotConfig
	var err error
	if content, ok := ic.listedConfigContent(repo, ref, listed); ok {
		config, err = parseConfig(configPath, content)
	} else {
		config, err = ic.FetchConfig(ctx, repo, configPath, ref)
	}
	if readErr, ok := errors.AsType[*ConfigReadError](err); ok {
		return configFile{}, fmt.Errorf("read schemabot config %s in repo %s ref %s: %w", configPath, repo, ref, readErr)
	}
	if err != nil {
		ic.logger.Warn("failed to parse config", "path", configPath, "error", err)
	}
	return configFile{path: configPath, config: config, invalid: err}, nil
}

// listedConfigContent returns the content of the config a tree listing named,
// when the installation's blob cache holds the blob the listing reports, and
// records that blob as the one the path held at ref. A blob never changes,
// so its cached content is what a read of the path at that commit returns,
// except for a symbolic link: the listing names a link under its own blob
// while a read of its path returns the target's content, so a link is always
// read. Only a full commit SHA is served this way, as for the config index.
func (ic *InstallationClient) listedConfigContent(repo, ref string, listed TreeEntry) (string, bool) {
	if !fullObjectSHA.MatchString(ref) {
		return "", false
	}
	if listed.Mode == gitSymlinkMode {
		ic.logger.Debug("listed config is a symlink, so it is read from GitHub",
			"repo", repo, "ref", ref, "path", listed.Path)
		return "", false
	}
	content, ok := ic.blobs.get(repo, listed.SHA)
	if !ok {
		return "", false
	}
	ic.configBlobs.put(repo, ref, listed.Path, listed.SHA)
	ic.logger.Debug("listed config blob is cached, so the config is not read from GitHub",
		"repo", repo, "ref", ref, "path", listed.Path, "blob_sha", listed.SHA)
	return content, true
}

// addConfig adds a file read by readConfigFile to the result as a valid or an
// invalid config.
func (r *FindAllConfigsResult) addConfig(file configFile) {
	if file.invalid != nil {
		r.InvalidConfigs = append(r.InvalidConfigs, InvalidConfigInfo{
			Path:  file.path,
			Error: file.invalid.Error(),
		})
		return
	}
	r.ValidConfigs = append(r.ValidConfigs, DiscoveredConfig{
		Config:    file.config,
		Path:      file.path,
		SchemaDir: path.Dir(file.path),
	})
}

// findAllConfigsForDatabase discovers configs for a database-scoped lookup.
// With a complete tree it returns the full discovery result (scoped=false).
// With a truncated tree it probes only the named database's configured
// schema directories (scoped=true, searchedDirs naming them): absence there
// is authoritative for the database, but the result does not enumerate other
// databases' configs. When the database's directories cannot be probed
// exhaustively, it fails closed with ErrConfigDiscoveryTruncated.
func (ic *InstallationClient) findAllConfigsForDatabase(ctx context.Context, repo, ref, databaseName string) (result *FindAllConfigsResult, searchedDirs []string, scoped bool, err error) {
	entries, truncated, err := ic.FetchGitTree(ctx, repo, ref)
	if err != nil {
		return nil, nil, false, fmt.Errorf("fetch git tree: %w", err)
	}
	if !truncated {
		result, err := ic.collectConfigsFromTree(ctx, repo, ref, entries)
		if err != nil {
			return nil, nil, false, err
		}
		return result, nil, false, nil
	}
	result, searchedDirs, ok, hintErr := ic.findConfigsInDatabaseHintDirs(ctx, repo, ref, databaseName)
	if hintErr != nil {
		return nil, nil, false, fmt.Errorf("discover schemabot config in configured schema dirs of database %s in repo %s ref %s: %w", databaseName, repo, ref, hintErr)
	}
	if !ok {
		return nil, nil, false, fmt.Errorf("discover schemabot config for database %s in repo %s ref %s: %w", databaseName, repo, ref, ErrConfigDiscoveryTruncated)
	}
	ic.logger.Info("git tree truncated; scoped config discovery to the database's configured schema dirs",
		"repo", repo, "ref", ref, "database", databaseName, "searched_dirs", searchedDirs,
		"valid", len(result.ValidConfigs), "invalid", len(result.InvalidConfigs))
	return result, searchedDirs, true, nil
}

// findConfigsInHintDirs discovers schemabot.yaml configs by scanning the
// subtree of each server-configured schema directory for the repo. It serves
// repositories whose full recursive tree GitHub truncates, where a whole-repo
// scan is impossible. The scan is recursive per directory, so configs nested
// below a configured directory are found (allowed_dirs matching is
// prefix-based). The scan only runs when the hints are exhaustive — every
// policy-valid config location is covered by a hinted directory — because a
// partial probe returned as authoritative could report a single config where
// a full scan would find several, or omit a database whose config exists.
//
// ok is false when the client has no directory hints for the repo, the hints
// are not exhaustive, or the hinted directories contain no config files at
// all: an empty result cannot distinguish "repo has no configs" from "the
// hints do not cover the configs", so the caller must keep failing closed
// with the truncation error instead of reporting ErrNoConfig.
func (ic *InstallationClient) findConfigsInHintDirs(ctx context.Context, repo, ref string) (*FindAllConfigsResult, bool, error) {
	if ic.configDirHints == nil {
		ic.logger.Debug("no config dir hints configured; cannot scan truncated repo", "repo", repo, "ref", ref)
		return nil, false, nil
	}
	hints, exhaustive := ic.configDirHints.SchemaDirHintsForRepo(repo)
	if !exhaustive {
		ic.logger.Warn("configured schema dirs do not cover every policy-valid config location (a database allows configs outside any probe-able directory); keeping fail-closed truncation error",
			"repo", repo, "ref", ref, "hint_dirs", len(hints))
		return nil, false, nil
	}
	if len(hints) == 0 {
		ic.logger.Debug("no config dir hints for repo; cannot scan truncated repo", "repo", repo, "ref", ref)
		return nil, false, nil
	}

	result, err := ic.scanHintDirsForConfigs(ctx, repo, ref, hints)
	if err != nil {
		return nil, false, err
	}

	if len(result.ValidConfigs) == 0 && len(result.InvalidConfigs) == 0 {
		ic.logger.Warn("configured schema dirs contain no configs; keeping fail-closed truncation error",
			"repo", repo, "ref", ref, "hint_dirs", len(hints))
		return nil, false, nil
	}
	return result, true, nil
}

// findConfigsInDatabaseHintDirs discovers schemabot.yaml configs by scanning
// only the named database's configured schema directories, for lookups that
// already know which database they want. It returns the directories it
// scanned so a miss can name them. ok is false when the client has no hints
// or the database's directories are not exhaustive (the database is not
// configured here, or its config could live outside any probe-able
// directory) — the caller must keep failing closed with the truncation error.
// Unlike the repo-wide scan, an empty result with exhaustive directories IS
// authoritative: no policy-valid location for this database's config was left
// unscanned.
func (ic *InstallationClient) findConfigsInDatabaseHintDirs(ctx context.Context, repo, ref, databaseName string) (*FindAllConfigsResult, []string, bool, error) {
	if ic.configDirHints == nil {
		ic.logger.Debug("no config dir hints configured; cannot scan truncated repo",
			"repo", repo, "ref", ref, "database", databaseName)
		return nil, nil, false, nil
	}
	hints, exhaustive := ic.configDirHints.SchemaDirHintsForDatabase(repo, databaseName)
	if !exhaustive {
		ic.logger.Warn("cannot bound where the database's config may live (database not configured here, or its allowed_dirs unrestricted); keeping fail-closed truncation error",
			"repo", repo, "ref", ref, "database", databaseName, "hint_dirs", len(hints))
		return nil, nil, false, nil
	}

	result, err := ic.scanHintDirsForConfigs(ctx, repo, ref, hints)
	if err != nil {
		return nil, nil, false, err
	}
	return result, hints, true, nil
}

// scanHintDirsForConfigs scans the recursive subtree of each directory for
// schemabot.yaml files. The scan is recursive per directory, so configs
// nested below a directory are found (allowed_dirs matching is prefix-based).
func (ic *InstallationClient) scanHintDirsForConfigs(ctx context.Context, repo, ref string, dirs []string) (*FindAllConfigsResult, error) {
	result := &FindAllConfigsResult{}
	seen := make(map[string]struct{})
	// Hint directories often share path prefixes; memoize the shallow
	// per-level fetches so shared levels cost one API call per scan.
	levelCache := make(map[string][]TreeEntry)
	for _, dir := range dirs {
		entries, found, err := ic.fetchGitSubtreeCached(ctx, repo, ref, dir, levelCache)
		if errors.Is(err, ErrGitTreeTruncated) {
			// A configured directory too large to list leaves where a config
			// may live as open as the truncated repository tree did, and only
			// a narrower allowed_dirs entry, not the author, can bound it.
			return nil, fmt.Errorf("scan configured schema dir %s: %w: %w", dir, ErrConfigDiscoveryTruncated, err)
		}
		if err != nil {
			return nil, fmt.Errorf("scan configured schema dir %s: %w", dir, err)
		}
		if !found {
			ic.logger.Debug("configured schema dir does not exist at ref; skipping",
				"repo", repo, "ref", ref, "dir", dir)
			continue
		}
		for _, entry := range entries {
			if entry.Type != "blob" || !isConfigFile(entry.Path) {
				continue
			}
			configPath := dir + "/" + entry.Path
			// Nested hint directories can surface the same config twice.
			if _, ok := seen[configPath]; ok {
				continue
			}
			seen[configPath] = struct{}{}

			entry.Path = configPath
			file, err := ic.readConfigFile(ctx, repo, ref, entry)
			if err != nil {
				return nil, err
			}
			result.addConfig(file)
		}
	}
	return result, nil
}

// FindConfigByDatabaseNameInItsDirs finds the named database's schemabot.yaml
// at ref by scanning only the directories the server allows that database's
// config in, so its cost does not grow with the other configs the repository
// holds. scoped is false when those directories cannot bound where the config
// may live (the database allows configs anywhere in the repository), and the
// caller has to search the repository instead. Because the directories belong
// to this database, a config there that cannot be read is an error rather
// than a miss. A miss is a *DatabaseNotFoundError naming the directories.
func (ic *InstallationClient) FindConfigByDatabaseNameInItsDirs(ctx context.Context, repo, ref, databaseName string) (config *SchemabotConfig, configDir string, scoped bool, err error) {
	if ic.configDirHints == nil {
		ic.logger.Debug("no config dir hints configured; the database's config directories cannot be scanned on their own",
			"repo", repo, "ref", ref, "database", databaseName)
		return nil, "", false, nil
	}
	dirs, exhaustive := ic.configDirHints.SchemaDirHintsForDatabase(repo, databaseName)
	if !exhaustive {
		ic.logger.Debug("the database's allowed directories do not bound where its config may live; the caller searches the repository",
			"repo", repo, "ref", ref, "database", databaseName)
		return nil, "", false, nil
	}
	result, err := ic.scanHintDirsForConfigs(ctx, repo, ref, dirs)
	if err != nil {
		return nil, "", true, fmt.Errorf("scan the configured schema dirs of database %s in repo %s ref %s: %w", databaseName, repo, ref, err)
	}
	if len(result.InvalidConfigs) > 0 {
		return nil, "", true, fmt.Errorf("%w at %s", ErrInvalidConfig, strings.Join(invalidConfigPaths(result.InvalidConfigs), ", "))
	}
	config, configDir, found, err := selectConfigByDatabaseName(databaseName, result.ValidConfigs)
	if err != nil {
		return nil, "", true, err
	}
	if !found {
		return nil, "", true, &DatabaseNotFoundError{DatabaseName: databaseName, SearchedDirs: dirs, SearchScoped: true}
	}
	return config, configDir, true, nil
}

func invalidConfigPaths(invalid []InvalidConfigInfo) []string {
	paths := make([]string, 0, len(invalid))
	for _, info := range invalid {
		paths = append(paths, info.Path)
	}
	return paths
}

// FindConfigByDatabaseName finds a schemabot.yaml config by database name:
// first among the PR's changed files, then by searching the repository.
func (ic *InstallationClient) FindConfigByDatabaseName(ctx context.Context, repo string, pr int, databaseName string) (*SchemabotConfig, string, error) {
	config, configDir, found, err := ic.FindConfigByDatabaseNameInPR(ctx, repo, pr, databaseName)
	if err != nil {
		return nil, "", err
	}
	if found {
		return config, configDir, nil
	}
	return ic.FindConfigByDatabaseNameInRepo(ctx, repo, pr, databaseName)
}

// FindConfigByDatabaseNameInPR finds the named database's schemabot.yaml
// among the configs reachable from the PR's changed files. found is false
// when the PR does not touch that database's schema — resolving it then
// requires the repository-wide search (FindConfigByDatabaseNameInRepo),
// which callers may want to gate or avoid.
func (ic *InstallationClient) FindConfigByDatabaseNameInPR(ctx context.Context, repo string, pr int, databaseName string) (*SchemabotConfig, string, bool, error) {
	if cache := prInfoCacheFromContext(ctx); cache != nil {
		if configs, ok := cache.configs[cacheKey(repo, pr)]; ok {
			return selectConfigByDatabaseName(databaseName, configs)
		}
	}
	prInfo, err := ic.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		return nil, "", false, fmt.Errorf("fetch PR info: %w", err)
	}

	files, err := ic.FetchPRFiles(ctx, repo, pr)
	if err != nil {
		return nil, "", false, fmt.Errorf("fetch PR files: %w", err)
	}

	prConfigs, err := ic.FindConfigsForPRFiles(ctx, repo, prInfo.HeadSHA, files)
	if err != nil {
		return nil, "", false, fmt.Errorf("find configs for PR: %w", err)
	}
	config, configDir, ok, err := selectConfigByDatabaseName(databaseName, prConfigs)
	if err != nil {
		return nil, "", false, err
	}
	return config, configDir, ok, nil
}

// FindConfigByDatabaseNameInRepo finds the named database's schemabot.yaml by
// searching the repository at the PR's head. When the repository tree is
// truncated, the search probes only the named database's configured schema
// directories, so it stays cheap regardless of how many databases the server
// configures for the repo.
func (ic *InstallationClient) FindConfigByDatabaseNameInRepo(ctx context.Context, repo string, pr int, databaseName string) (*SchemabotConfig, string, error) {
	prInfo, err := ic.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		return nil, "", fmt.Errorf("fetch PR info: %w", err)
	}

	result, searchedDirs, scoped, err := ic.findAllConfigsForDatabase(ctx, repo, prInfo.HeadSHA, databaseName)
	if err != nil {
		return nil, "", fmt.Errorf("find configs: %w", err)
	}

	if len(result.ValidConfigs) == 0 && len(result.InvalidConfigs) > 0 {
		var invalidPaths []string
		for _, ic := range result.InvalidConfigs {
			invalidPaths = append(invalidPaths, ic.Path)
		}
		return nil, "", fmt.Errorf("%w at %s", ErrInvalidConfig, strings.Join(invalidPaths, ", "))
	}

	if scoped {
		config, configDir, ok, err := selectConfigByDatabaseName(databaseName, result.ValidConfigs)
		if err != nil {
			return nil, "", err
		}
		if !ok {
			// The scoped scan covered every directory this database's config
			// could live in, so absence is authoritative there — and the miss
			// names those directories, since the rest of the repository was
			// never searched. Other databases were not enumerated, so no
			// available-databases list is offered.
			return nil, "", &DatabaseNotFoundError{DatabaseName: databaseName, SearchedDirs: searchedDirs, SearchScoped: true, UnreadableConfigs: invalidConfigPaths(result.InvalidConfigs)}
		}
		ic.logger.Debug("found config for database via scoped truncated-tree probe", "database", databaseName, "path", configDir)
		return config, configDir, nil
	}

	if len(result.ValidConfigs) == 0 {
		return nil, "", ErrNoConfig
	}

	config, configDir, ok, err := selectConfigByDatabaseName(databaseName, result.ValidConfigs)
	if err != nil {
		return nil, "", err
	}
	if !ok {
		var available []string
		for _, dc := range result.ValidConfigs {
			available = append(available, dc.Config.Database)
		}
		return nil, "", &DatabaseNotFoundError{DatabaseName: databaseName, AvailableDatabases: available, UnreadableConfigs: invalidConfigPaths(result.InvalidConfigs)}
	}

	ic.logger.Debug("found config for database", "database", databaseName, "path", configDir)
	return config, configDir, nil
}

// FindConfigForPR resolves the single schemabot.yaml config that manages the
// PR's changed files, using the same discovery as auto-plan: changed config
// files plus the nearest config above each changed schema file. A PR whose
// changes resolve to more than one config is ambiguous for single-database
// callers and returns ErrMultipleConfigs naming every candidate — the caller
// must scope the command with -d.
func (ic *InstallationClient) FindConfigForPR(ctx context.Context, repo string, pr int) (*SchemabotConfig, string, error) {
	configs, err := ic.FindAllConfigsForPR(ctx, repo, pr)
	if err != nil {
		return nil, "", err
	}
	return SingleDiscoveredConfig(configs)
}

// SingleDiscoveredConfig reduces a discovery result to the one config a
// single-database code path can act on: ErrNoConfig when nothing was
// discovered, the config itself when exactly one was, and ErrMultipleConfigs
// naming every candidate database when the changed files span several configs.
func SingleDiscoveredConfig(configs []DiscoveredConfig) (*SchemabotConfig, string, error) {
	switch len(configs) {
	case 0:
		return nil, "", ErrNoConfig
	case 1:
		return configs[0].Config, configs[0].SchemaDir, nil
	}
	return nil, "", newMultipleConfigsError(configs)
}

// FindAllConfigsForPR finds ALL schemabot.yaml configs that apply to the changed files in a PR.
func (ic *InstallationClient) FindAllConfigsForPR(ctx context.Context, repo string, pr int) ([]DiscoveredConfig, error) {
	if cache := prInfoCacheFromContext(ctx); cache != nil {
		if configs, ok := cache.configs[cacheKey(repo, pr)]; ok {
			return slices.Clone(configs), nil
		}
	}
	prInfo, err := ic.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("fetch PR info: %w", err)
	}

	files, err := ic.FetchPRFiles(ctx, repo, pr)
	if err != nil {
		return nil, fmt.Errorf("fetch PR files: %w", err)
	}
	return ic.FindConfigsForPRFiles(ctx, repo, prInfo.HeadSHA, files)
}

// FindConfigsForPRFiles discovers the schemabot.yaml configs that manage the
// given already-fetched PR files at ref. Callers that have the changed files in
// hand use this directly to avoid re-listing them; FindAllConfigsForPR is the
// convenience wrapper that fetches the files first.
func (ic *InstallationClient) FindConfigsForPRFiles(ctx context.Context, repo, ref string, files []PRFile) ([]DiscoveredConfig, error) {
	// Changed schema files usually share ancestor directories (adding or
	// deleting a schema tree touches many files under one root), so probe
	// results are memoized per directory: each unique directory is fetched at
	// most once per discovery pass. This bounds the GitHub call volume by the
	// number of unique directories rather than changed files × directory
	// depth, keeping discovery for large PRs within the webhook processing
	// deadline.
	probes := make(configProbeCache)

	configsByPath := make(map[string]DiscoveredConfig)
	for _, file := range files {
		if !isConfigFile(file.Filename) {
			continue
		}
		if isRemovedPRFile(file.Status) {
			continue
		}
		configDir := path.Dir(file.Filename)
		config, err := ic.FetchConfig(ctx, repo, file.Filename, ref)
		if err != nil {
			return nil, fmt.Errorf("fetch changed config %s: %w", file.Filename, err)
		}
		configsByPath[configDir] = newDiscoveredConfig(config, configDir)
		probes[configDir] = config
	}

	scope := ic.managedConfigScope(repo)
	for _, input := range discoverySchemaInputs(files) {
		if input.vacated && scope.rulesOutConfigsAbove(path.Dir(input.path)) {
			// With the server's directories covering every config location, a
			// config above a schema path vacated outside them, by a removal or by
			// a rename that moved the file away, is one this server never
			// manages, and vacating a path there is not a change to managed
			// schema, so the walk would only spend requests.
			ic.logger.Debug("vacated schema path is outside every configured schema directory, so the directories above it are not probed for a config",
				"repo", repo, "ref", ref, "path", input.path)
			continue
		}
		config, configDir, err := ic.findNearestConfig(ctx, repo, ref, input.path, probes)
		if err != nil {
			return nil, err
		}
		if config != nil {
			if _, exists := configsByPath[configDir]; !exists {
				configsByPath[configDir] = newDiscoveredConfig(config, configDir)
			}
		}
	}

	return sortedConfigs(configsByPath), nil
}

// FindConfigInRepo searches for schemabot.yaml config files using the Tree API.
func (ic *InstallationClient) FindConfigInRepo(ctx context.Context, repo string, pr int) (*SchemabotConfig, string, []InvalidConfigInfo, error) {
	prInfo, err := ic.FetchPullRequest(ctx, repo, pr)
	if err != nil {
		return nil, "", nil, fmt.Errorf("fetch PR info: %w", err)
	}

	result, err := ic.FindAllConfigs(ctx, repo, prInfo.HeadSHA)
	if err != nil {
		return nil, "", nil, fmt.Errorf("search for configs: %w", err)
	}

	if len(result.ValidConfigs) == 0 && len(result.InvalidConfigs) > 0 {
		return nil, "", result.InvalidConfigs, ErrInvalidConfig
	}

	if len(result.ValidConfigs) == 0 {
		return nil, "", nil, ErrNoConfig
	}

	if len(result.ValidConfigs) == 1 {
		dc := result.ValidConfigs[0]
		return dc.Config, dc.SchemaDir, result.InvalidConfigs, nil
	}

	return nil, "", result.InvalidConfigs, newMultipleConfigsError(result.ValidConfigs)
}

// IsSchemaFile reports whether filename is a SchemaBot-managed schema file
// (a .sql DDL file or a vschema.json).
func IsSchemaFile(filename string) bool {
	return strings.HasSuffix(filename, ".sql") || strings.HasSuffix(filename, "vschema.json")
}

// HasSchemaInputFiles reports whether a changed file list touches inputs that
// should refresh the visible SchemaBot plan.
func HasSchemaInputFiles(files []PRFile) bool {
	for _, file := range files {
		if file.Symlink || file.PreviousSymlink || isSchemaInputFile(file.Filename) || isSchemaInputFile(file.PreviousFilename) {
			return true
		}
	}
	return false
}

func isSchemaInputFile(filename string) bool {
	return IsSchemaFile(filename) || isConfigFile(filename)
}

func isConfigFile(filename string) bool {
	return path.Base(filename) == ConfigFileName
}

// isDiscoveryInputFile reports whether a changed file can make a pull request
// resolve a database: FindConfigsForPRFiles reads changed configs directly and
// walks up from changed schema files to the nearest config, and ignores
// everything else.
func isDiscoveryInputFile(filename string) bool {
	return IsSchemaFile(filename) || isConfigFile(filename)
}

// renamedAwaySchemaPath reports the schema file path a rename vacated when it is
// not also the file's current path. A rename that moves a schema file to a
// non-schema name, or out of every config directory, stops the default branch
// declaring its tables, so discovery must still resolve the config that managed
// the old path — as it does for a plain deletion.
func renamedAwaySchemaPath(file PRFile) (string, bool) {
	vacated, ok := vacatedSchemaPath(file)
	if !ok || vacated == file.Filename {
		return "", false
	}
	return vacated, true
}

// isDiscoveryInputPRFile reports whether a changed file can make a pull request
// resolve a database, by its current path or by the schema path it vacated.
func isDiscoveryInputPRFile(file PRFile) bool {
	if file.Symlink || isDiscoveryInputFile(file.Filename) {
		return true
	}
	_, vacated := renamedAwaySchemaPath(file)
	return vacated
}

// HasDiscoveryInputFiles reports whether any changed file could resolve a
// database. Callers use it to skip work entirely on the pull requests — most of
// them, in a repository of any size — that touch no schema at all.
func HasDiscoveryInputFiles(files []PRFile) bool {
	return slices.ContainsFunc(files, isDiscoveryInputPRFile)
}

// DiscoveryInputPaths returns the current and previous path of every changed
// file that could resolve a database: the paths whose content at the default
// branch tip decides whether a pull request proposes them.
func DiscoveryInputPaths(files []PRFile) []string {
	var paths []string
	for _, file := range files {
		if !isDiscoveryInputPRFile(file) {
			continue
		}
		paths = append(paths, file.Filename)
		if file.PreviousFilename != "" {
			paths = append(paths, file.PreviousFilename)
		}
	}
	return paths
}

func isAddedPRFile(status string) bool {
	return strings.EqualFold(status, "added")
}

func isRemovedPRFile(status string) bool {
	return strings.EqualFold(status, "removed")
}

func isRenamedPRFile(status string) bool {
	return strings.EqualFold(status, "renamed")
}

// DiscoverySchemaPaths returns the schema file paths discovery walks up from:
// each changed file's current path when it is a schema file or a symlink, and
// the schema path a rename vacated. Callers deciding whether a pull request needs config
// discovery at all read the same paths, so a rename that vacates a schema
// path is never read as "no schema files changed".
func DiscoverySchemaPaths(files []PRFile) []string {
	var result []string
	for _, input := range discoverySchemaInputs(files) {
		result = append(result, input.path)
	}
	return result
}

// discoverySchemaInput is a schema path discovery walks up from. vacated is
// set when the change takes the path away from the default branch's schema:
// the file was removed, or a rename moved it away.
type discoverySchemaInput struct {
	path    string
	vacated bool
}

func discoverySchemaInputs(files []PRFile) []discoverySchemaInput {
	var result []discoverySchemaInput
	for _, file := range files {
		// A changed symlink, such as an environment link, sits inside the
		// config directory it changes, so discovery walks up from it too.
		if file.Symlink || IsSchemaFile(file.Filename) {
			result = append(result, discoverySchemaInput{path: file.Filename, vacated: isRemovedPRFile(file.Status)})
		}
		if vacated, ok := renamedAwaySchemaPath(file); ok {
			result = append(result, discoverySchemaInput{path: vacated, vacated: true})
		}
	}
	return result
}

// configProbeCache memoizes per-directory config probe results within one
// discovery pass. A key that maps to nil records a directory known to have no
// schemabot.yaml, so the walk never re-fetches it for another file.
//
// Keys are directory paths only, so a cache is valid for exactly one
// (repo, ref) pair — always ref a single immutable commit SHA and never reuse
// a cache across refs. Not safe for concurrent use; probing in parallel
// requires external synchronization.
type configProbeCache map[string]*SchemabotConfig

// probeConfigDir fetches the config for dir, consulting and populating the
// cache. It returns (nil, nil) when the directory has no schemabot.yaml.
// Transient errors are returned without being cached so a retry can succeed.
func (ic *InstallationClient) probeConfigDir(ctx context.Context, repo, ref, dir string, probes configProbeCache) (*SchemabotConfig, error) {
	if config, ok := probes[dir]; ok {
		return config, nil
	}
	config, err := ic.FetchConfig(ctx, repo, configPathForDir(dir), ref)
	if err != nil {
		if errors.Is(err, ErrNoConfig) {
			probes[dir] = nil
			return nil, nil
		}
		return nil, err
	}
	probes[dir] = config
	return config, nil
}

func (ic *InstallationClient) findNearestConfig(ctx context.Context, repo, ref, filePath string, probes configProbeCache) (*SchemabotConfig, string, error) {
	dir := path.Dir(filePath)

	for {
		config, err := ic.probeConfigDir(ctx, repo, ref, dir, probes)
		if err != nil {
			return nil, "", err
		}
		if config != nil {
			return config, dir, nil
		}

		if dir == "." || dir == "" {
			break
		}
		parentDir := path.Dir(dir)
		if parentDir == dir {
			break
		}
		dir = parentDir
	}

	return nil, "", nil
}

func configPathForDir(dir string) string {
	if dir == "." {
		return ConfigFileName
	}
	return dir + "/" + ConfigFileName
}

func newDiscoveredConfig(config *SchemabotConfig, dir string) DiscoveredConfig {
	configPath := dir + "/" + ConfigFileName
	if dir == "." {
		configPath = ConfigFileName
	}
	return DiscoveredConfig{
		Config:    config,
		Path:      configPath,
		SchemaDir: dir,
	}
}

// selectConfigByDatabaseName matches the requested database against discovered
// configs by canonical key: FetchConfig folds every declared database at parse,
// so folding the request here is the only comparison needed.
func selectConfigByDatabaseName(databaseName string, configs []DiscoveredConfig) (*SchemabotConfig, string, bool, error) {
	databaseName = storage.CanonicalKey(databaseName)
	var matches []DiscoveredConfig
	for _, dc := range configs {
		if dc.Config.Database == databaseName {
			matches = append(matches, dc)
		}
	}
	if len(matches) == 0 {
		return nil, "", false, nil
	}
	if len(matches) > 1 {
		var paths []string
		for _, m := range matches {
			paths = append(paths, m.SchemaDir)
		}
		return nil, "", false, &ambiguousDatabaseConfigError{Database: databaseName, Paths: paths}
	}

	match := matches[0]
	return match.Config, match.SchemaDir, true, nil
}

func sortedConfigs(configsByPath map[string]DiscoveredConfig) []DiscoveredConfig {
	configs := make([]DiscoveredConfig, 0, len(configsByPath))
	for _, dc := range configsByPath {
		configs = append(configs, dc)
	}
	// Configs that declare the same database tie, so the schema directory
	// breaks the tie: a list that names only the first few must name the same
	// ones on every delivery.
	sort.Slice(configs, func(i, j int) bool {
		if configs[i].Config.Database != configs[j].Config.Database {
			return configs[i].Config.Database < configs[j].Config.Database
		}
		return configs[i].SchemaDir < configs[j].SchemaDir
	})
	return configs
}
