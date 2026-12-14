package github

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

func TestSchemabotConfigRejectsEnvironments(t *testing.T) {
	yamlData := `
database: testdb
type: mysql
environments:
  - staging
  - production
`
	var config SchemabotConfig
	decoder := yaml.NewDecoder(strings.NewReader(yamlData))
	decoder.KnownFields(true)
	err := decoder.Decode(&config)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "field environments not found")
}

// A schemabot.yaml that init --sample wrote carries the CLI profile of the
// machine that ran it. The server's strict parse accepts the key and ignores it.
func TestSchemabotConfigAcceptsTheCLIProfile(t *testing.T) {
	yamlData := `
database: testdb
type: postgres
profile: schemabot-sample-example
`
	var config SchemabotConfig
	decoder := yaml.NewDecoder(strings.NewReader(yamlData))
	decoder.KnownFields(true)
	require.NoError(t, decoder.Decode(&config))
	assert.Equal(t, "testdb", config.Database)
}

func TestSchemabotConfigParsesIgnoreNamespaces(t *testing.T) {
	yamlData := `
database: testdb
type: vitess
ignore_namespaces:
  - local_fixtures
  - fixtures_$ENV
`
	var config SchemabotConfig
	decoder := yaml.NewDecoder(strings.NewReader(yamlData))
	decoder.KnownFields(true)
	require.NoError(t, decoder.Decode(&config))
	assert.Equal(t, []string{"local_fixtures", "fixtures_$ENV"}, config.IgnoreNamespaces)
}

func TestHasSchemaInputFiles(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		files []PRFile
		want  bool
	}{
		{
			name:  "schema SQL file",
			files: []PRFile{{Filename: "schema/users.sql", Status: "modified"}},
			want:  true,
		},
		{
			name:  "VSchema file",
			files: []PRFile{{Filename: "schema/main/vschema.json", Status: "modified"}},
			want:  true,
		},
		{
			name:  "SchemaBot config file",
			files: []PRFile{{Filename: "schema/schemabot.yaml", Status: "modified"}},
			want:  true,
		},
		{
			name:  "renamed schema file",
			files: []PRFile{{Filename: "docs/users.md", PreviousFilename: "schema/users.sql", Status: "renamed"}},
			want:  true,
		},
		{
			name:  "application file",
			files: []PRFile{{Filename: "app/service.go", Status: "modified"}},
			want:  false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, HasSchemaInputFiles(tt.files))
		})
	}
}

// TestFindConfigsForPRFilesResolvesRenamedAwaySchemaFiles covers a pull
// request that renames a schema file so the default branch stops declaring its
// table: to a disabled name, to a non-schema file, or out of every config
// directory. Like a plain deletion, each must resolve the config that managed
// the old path, so the pull request is planned rather than passed with no plan.
func TestFindConfigsForPRFilesResolvesRenamedAwaySchemaFiles(t *testing.T) {
	tests := []struct {
		name string
		file PRFile
	}{
		{name: "deleted", file: PRFile{Filename: "schema/users.sql", Status: "removed"}},
		{name: "renamed to a disabled name", file: PRFile{Filename: "schema/users.sql.disabled", PreviousFilename: "schema/users.sql", Status: "renamed"}},
		{name: "renamed to a non-schema file", file: PRFile{Filename: "docs/users.md", PreviousFilename: "schema/users.sql", Status: "renamed"}},
		{name: "renamed out of every config directory", file: PRFile{Filename: "archive/users.sql", PreviousFilename: "schema/users.sql", Status: "renamed"}},
		{name: "renamed within the config directory", file: PRFile{Filename: "schema/users_v2.sql", PreviousFilename: "schema/users.sql", Status: "renamed"}},
		{name: "an environment symlink renamed away", file: PRFile{Filename: "archive/staging", PreviousFilename: "schema/staging", Status: "renamed", PreviousSymlink: true}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupConfigTestGitHubServer(t)
			registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")
			ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

			configs, err := ic.FindConfigsForPRFiles(t.Context(), "octocat/hello-world", "abc123", []PRFile{tt.file})

			require.NoError(t, err)
			require.Len(t, configs, 1)
			assert.Equal(t, "widgets", configs[0].Config.Database)
			assert.Equal(t, "schema", configs[0].SchemaDir)
			assert.True(t, HasDiscoveryInputFiles([]PRFile{tt.file}))
		})
	}
}

// TestHasDiscoveryInputFilesIgnoresRenamesOfNonSchemaFiles verifies that a
// rename only counts as a discovery input when it vacates a schema path, so a
// pull request that moves documentation around still skips discovery.
func TestHasDiscoveryInputFilesIgnoresRenamesOfNonSchemaFiles(t *testing.T) {
	t.Parallel()

	assert.False(t, HasDiscoveryInputFiles([]PRFile{
		{Filename: "docs/users-guide.md", PreviousFilename: "docs/users.md", Status: "renamed"},
		{Filename: "app/service.go", Status: "modified"},
	}))
}

func TestFindAllConfigsForPRClassifiesGitHubUnavailable(t *testing.T) {
	setGitHubUnavailableReadRetryDelay(t, time.Millisecond)

	client, mux := setupConfigTestGitHubServer(t)
	requests := 0
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		requests++
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.FindAllConfigsForPR(t.Context(), "octocat/hello-world", 1)
	require.Error(t, err)
	require.ErrorIs(t, err, ErrGitHubUnavailable)
	assert.Equal(t, githubUnavailableReadRetryMaxAttempts, requests)
}

func TestFindAllConfigsForPRRetriesUnavailablePullRequestRead(t *testing.T) {
	setGitHubUnavailableReadRetryDelay(t, time.Millisecond)

	client, mux := setupConfigTestGitHubServer(t)
	requests := 0
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		requests++
		if requests == 1 {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{SHA: new("abc123")},
		}))
	})
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/schemabot.yaml"),
		Status:   new("added"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	configs, err := ic.FindAllConfigsForPR(t.Context(), "octocat/hello-world", 1)

	require.NoError(t, err)
	require.Len(t, configs, 1)
	assert.Equal(t, "widgets", configs[0].Config.Database)
	assert.Equal(t, 2, requests)
}

func TestFindAllConfigsForPRRetriesUnavailablePRFilesRead(t *testing.T) {
	setGitHubUnavailableReadRetryDelay(t, time.Millisecond)

	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	requests := 0
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		requests++
		if requests == 1 {
			http.Error(w, "bad gateway", http.StatusBadGateway)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode([]*gh.CommitFile{{
			Filename: new("apps/widgets/schema/schemabot.yaml"),
			Status:   new("added"),
		}}))
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	configs, err := ic.FindAllConfigsForPR(t.Context(), "octocat/hello-world", 1)

	require.NoError(t, err)
	require.Len(t, configs, 1)
	assert.Equal(t, "widgets", configs[0].Config.Database)
	assert.Equal(t, 2, requests)
}

func TestFindAllConfigsForPRRetriesUnavailableConfigContentRead(t *testing.T) {
	setGitHubUnavailableReadRetryDelay(t, time.Millisecond)

	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/schemabot.yaml"),
		Status:   new("added"),
	}})
	requests := 0
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", func(w http.ResponseWriter, _ *http.Request) {
		requests++
		if requests == 1 {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
			Type:     new("file"),
			Encoding: new("base64"),
			Content:  new(base64.StdEncoding.EncodeToString([]byte("database: widgets\ntype: mysql\n"))),
		}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	configs, err := ic.FindAllConfigsForPR(t.Context(), "octocat/hello-world", 1)

	require.NoError(t, err)
	require.Len(t, configs, 1)
	assert.Equal(t, "widgets", configs[0].Config.Database)
	assert.Equal(t, 2, requests)
}

func TestFindAllConfigsForPRDoesNotClassifyRateLimitAsGitHubUnavailable(t *testing.T) {
	setGitHubUnavailableReadRetryDelay(t, time.Millisecond)

	client, mux := setupConfigTestGitHubServer(t)
	requests := 0
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		requests++
		w.Header().Set("X-RateLimit-Remaining", "0")
		w.WriteHeader(http.StatusForbidden)
		_, err := w.Write([]byte(`{"message":"API rate limit exceeded"}`))
		require.NoError(t, err)
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.FindAllConfigsForPR(t.Context(), "octocat/hello-world", 1)
	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrGitHubUnavailable))
	assert.Equal(t, 1, requests)
}

func TestFindAllConfigsForPRDoesNotClassifyMissingConfigAsGitHubUnavailable(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{SHA: new("abc123")},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode([]*gh.CommitFile{{
			Filename: new("schema/users.sql"),
			Status:   new("modified"),
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/", func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	configs, err := ic.FindAllConfigsForPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	assert.Empty(t, configs)
}

func TestFindAllConfigsForPRDiscoversChangedConfigFile(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/schemabot.yaml"),
		Status:   new("added"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	configs, err := ic.FindAllConfigsForPR(t.Context(), "octocat/hello-world", 1)

	require.NoError(t, err)
	require.Len(t, configs, 1)
	assert.Equal(t, "widgets", configs[0].Config.Database)
	assert.Equal(t, "apps/widgets/schema", configs[0].SchemaDir)
}

// TestFetchConfigCanonicalizesIdentityKeys covers a consumer repository whose
// schemabot.yaml spells the database and dialect in mixed case. The parsed
// config must carry the canonical (lowercase) identity so it matches the
// server's config key and the identity stored on every row, and the dialect
// must still pass type validation.
func TestFetchConfigCanonicalizesIdentityKeys(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml", "database: Payments\ntype: Postgres\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	config, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", "abc123")

	require.NoError(t, err)
	assert.Equal(t, "payments", config.Database)
	assert.Equal(t, DatabaseTypePostgres, config.Type)
}

// An unsupported type is reported with the spelling the author wrote, so the
// error points at the exact text to fix rather than its folded form.
func TestFetchConfigInvalidTypeReportsDeclaredSpelling(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml", "database: payments\ntype: SQLite\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", "abc123")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown type 'SQLite'")
	assert.Contains(t, err.Error(), "server registration")
	assert.NotContains(t, err.Error(), "strata")
}

// TestFindConfigsForPRFilesProbesEachDirectoryOnce exercises discovery for a
// PR that touches many schema files under shared directory trees — the shape
// of an onboarding PR that adds a declarative schema root while deleting a
// legacy SQL tree. Discovery must fetch each candidate directory's
// schemabot.yaml at most once, so the GitHub call volume is bounded by the
// number of unique directories rather than changed files × directory depth,
// and large PRs complete within the webhook processing deadline.
func TestFindConfigsForPRFilesProbesEachDirectoryOnce(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")

	var files []*gh.CommitFile
	for i := range 40 {
		files = append(files, &gh.CommitFile{
			Filename: new(fmt.Sprintf("apps/widgets/service/resources/legacy-sql/v%04d__change.sql", i)),
			Status:   new("removed"),
		})
	}
	for i := range 10 {
		files = append(files, &gh.CommitFile{
			Filename: new(fmt.Sprintf("apps/widgets/service/resources/schema/widgets/table_%d.sql", i)),
			Status:   new("added"),
		})
	}
	registerPullRequestFiles(t, mux, files)

	var mu sync.Mutex
	probesByPath := make(map[string]int)
	countProbe := func(r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		probesByPath[r.URL.Path]++
	}

	mux.HandleFunc("GET /repos/octocat/hello-world/contents/apps/widgets/service/resources/schema/schemabot.yaml", func(w http.ResponseWriter, r *http.Request) {
		countProbe(r)
		require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
			Type:     new("file"),
			Encoding: new("base64"),
			Content:  new(base64.StdEncoding.EncodeToString([]byte("database: widgets\ntype: mysql\n"))),
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/", func(w http.ResponseWriter, r *http.Request) {
		countProbe(r)
		w.WriteHeader(http.StatusNotFound)
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	configs, err := ic.FindAllConfigsForPR(t.Context(), "octocat/hello-world", 1)

	require.NoError(t, err)
	require.Len(t, configs, 1)
	assert.Equal(t, "widgets", configs[0].Config.Database)
	assert.Equal(t, "apps/widgets/service/resources/schema", configs[0].SchemaDir)

	// Every candidate directory between the changed files and the repo root,
	// deduplicated: the two file trees share ancestors, so the probe count
	// must not scale with the number of changed files.
	mu.Lock()
	defer mu.Unlock()
	for probePath, count := range probesByPath {
		assert.Equalf(t, 1, count, "directory probed more than once: %s", probePath)
	}
	assert.Len(t, probesByPath, 8)
}

func TestFindConfigForPRDiscoversChangedConfigFile(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/schemabot.yaml"),
		Status:   new("added"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	config, schemaDir, err := ic.FindConfigForPR(t.Context(), "octocat/hello-world", 1)

	require.NoError(t, err)
	assert.Equal(t, "widgets", config.Database)
	assert.Equal(t, "apps/widgets/schema", schemaDir)
}

func TestFindConfigForPRRejectsMultipleDiscoveredConfigs(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{
		{
			Filename: new("apps/widgets/schema/schemabot.yaml"),
			Status:   new("added"),
		},
		{
			Filename: new("apps/gadgets/schema/schemabot.yaml"),
			Status:   new("added"),
		},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/gadgets/schema/schemabot.yaml", "database: gadgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, _, err := ic.FindConfigForPR(t.Context(), "octocat/hello-world", 1)

	require.ErrorIs(t, err, ErrMultipleConfigs)
	assert.Equal(t, "multiple schemabot.yaml configs found - use -d flag to specify database: `gadgets` (apps/gadgets/schema), `widgets` (apps/widgets/schema)", err.Error())

	var multiple *MultipleConfigsError
	require.ErrorAs(t, err, &multiple)
	assert.Equal(t, []ConfigCandidate{
		{Database: "gadgets", SchemaDir: "apps/gadgets/schema"},
		{Database: "widgets", SchemaDir: "apps/widgets/schema"},
	}, multiple.Candidates)
	assert.Equal(t, []string{"gadgets", "widgets"}, multiple.Databases())
}

// The full-tree scan is the fallback when the PR's files name no config, and it
// reports several configs with the same typed error, so the webhook can list
// the candidates instead of its fixed fallback line.
func TestFindConfigInRepoRejectsMultipleConfigsWithCandidates(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"truncated": false,
			"tree": []map[string]any{
				{"path": "apps/gadgets/schema/schemabot.yaml", "type": "blob", "sha": "blob-gadgets", "mode": "100644"},
				{"path": "apps/widgets/schema/schemabot.yaml", "type": "blob", "sha": "blob-widgets", "mode": "100644"},
			},
		}))
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/gadgets/schema/schemabot.yaml", "database: gadgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, _, _, err := ic.FindConfigInRepo(t.Context(), "octocat/hello-world", 1)

	require.ErrorIs(t, err, ErrMultipleConfigs)
	var multiple *MultipleConfigsError
	require.ErrorAs(t, err, &multiple)
	assert.Equal(t, []ConfigCandidate{
		{Database: "gadgets", SchemaDir: "apps/gadgets/schema"},
		{Database: "widgets", SchemaDir: "apps/widgets/schema"},
	}, multiple.Candidates)
}

func TestSingleDiscoveredConfigMultipleConfigsErrorCarriesCandidates(t *testing.T) {
	_, _, err := SingleDiscoveredConfig([]DiscoveredConfig{
		{Config: &SchemabotConfig{Database: "orders: v2"}, SchemaDir: "services/a: b"},
		{Config: &SchemabotConfig{Database: "payments"}, SchemaDir: "services/payments"},
	})

	var multiple *MultipleConfigsError
	require.ErrorAs(t, err, &multiple)
	assert.Equal(t, []ConfigCandidate{
		{Database: "orders: v2", SchemaDir: "services/a: b"},
		{Database: "payments", SchemaDir: "services/payments"},
	}, multiple.Candidates)
	require.ErrorIs(t, err, ErrMultipleConfigs)
}

func TestFindConfigForPRDiscoversNearestConfigForChangedSchemaFile(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/main/widgets.sql"),
		Status:   new("modified"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	config, schemaDir, err := ic.FindConfigForPR(t.Context(), "octocat/hello-world", 1)

	require.NoError(t, err)
	assert.Equal(t, "widgets", config.Database)
	assert.Equal(t, "apps/widgets/schema", schemaDir)
}

func TestFindConfigByDatabaseNameUsesChangedConfigFileBeforeRepoScan(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/schemabot.yaml"),
		Status:   new("added"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	config, schemaDir, err := ic.FindConfigByDatabaseName(t.Context(), "octocat/hello-world", 1, "widgets")

	require.NoError(t, err)
	assert.Equal(t, "widgets", config.Database)
	assert.Equal(t, "apps/widgets/schema", schemaDir)
}

func TestFindConfigByDatabaseNameUsesChangedSchemaFileBeforeRepoScan(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/main/widgets.sql"),
		Status:   new("modified"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"truncated": true,
			"tree":      []any{},
		}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	config, schemaDir, err := ic.FindConfigByDatabaseName(t.Context(), "octocat/hello-world", 1, "widgets")

	require.NoError(t, err)
	assert.Equal(t, "widgets", config.Database)
	assert.Equal(t, "apps/widgets/schema", schemaDir)
}

func TestFindAllConfigsForPRSkipsRemovedConfigFile(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/schemabot.yaml"),
		Status:   new("removed"),
	}})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	configs, err := ic.FindAllConfigsForPR(t.Context(), "octocat/hello-world", 1)

	require.NoError(t, err)
	assert.Empty(t, configs)
}

func TestFindConfigForPRSkipsRemovedConfigFile(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/schemabot.yaml"),
		Status:   new("removed"),
	}})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, _, err := ic.FindConfigForPR(t.Context(), "octocat/hello-world", 1)

	require.ErrorIs(t, err, ErrNoConfig)
}

func TestFindAllConfigsFailsClosedOnTruncatedGitTree(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"truncated": true,
			"tree":      []any{},
		}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrGitTreeTruncated)
}

// refuseContentReadTransport refuses reads of one repository file the way the
// quota reserve does, before the request is sent, and sends everything else.
type refuseContentReadTransport struct {
	path    string
	resetAt time.Time
}

func (rt refuseContentReadTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/contents/"+rt.path) {
		return nil, &QuotaReservedError{Operation: "fetch_file_content", Remaining: 40, Reserve: 100, ResetAt: rt.resetAt}
	}
	return http.DefaultTransport.RoundTrip(req)
}

// A walk of the repository's configs that reaches the quota reserve partway
// says nothing about the config it could not read. The walk fails with the
// refusal, which carries the reset time, instead of reporting the config as
// invalid next to the ones it read before the reserve was reached.
func TestFindAllConfigsReturnsQuotaReserveRefusalInsteadOfInvalidConfig(t *testing.T) {
	plain, mux := setupConfigTestGitHubServer(t)
	resetAt := time.Date(2026, 11, 22, 15, 4, 30, 0, time.UTC)
	client := gh.NewClient(&http.Client{Transport: refuseContentReadTransport{path: "billing/schemabot.yaml", resetAt: resetAt}})
	client.BaseURL = plain.BaseURL
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
			map[string]any{"path": "orders/schemabot.yaml", "type": "blob", "sha": "blob-orders"},
			map[string]any{"path": "billing/schemabot.yaml", "type": "blob", "sha": "blob-billing"},
		}}))
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/orders/schemabot.yaml", "database: orders\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	result, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.ErrorIs(t, err, ErrGitHubQuotaReserved)
	var refusal *QuotaReservedError
	require.ErrorAs(t, err, &refusal)
	assert.True(t, resetAt.Equal(refusal.ResetAt))
	assert.Contains(t, err.Error(), "billing/schemabot.yaml")
	assert.Nil(t, result, "no partial discovery is returned, so no config is recorded as invalid")
}

// newRefusingConfigTestClient is setupConfigTestGitHubServer with the config
// at refusedPath refused by the quota reserve.
func newRefusingConfigTestClient(t *testing.T, refusedPath string, resetAt time.Time) (*InstallationClient, *http.ServeMux) {
	t.Helper()
	plain, mux := setupConfigTestGitHubServer(t)
	client := gh.NewClient(&http.Client{Transport: refuseContentReadTransport{path: refusedPath, resetAt: resetAt}})
	client.BaseURL = plain.BaseURL
	return NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil))), mux
}

// A repository too large for one tree listing is searched through its
// configured schema directories. A config there that the quota reserve
// refused is not reported as invalid: the scan fails with the refusal.
func TestFindAllConfigsInConfiguredDirsReturnsQuotaReserveRefusal(t *testing.T) {
	resetAt := time.Date(2026, 11, 22, 15, 4, 30, 0, time.UTC)
	ic, mux := newRefusingConfigTestClient(t, "apps/widgets/schema/schemabot.yaml", resetAt)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	result, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.ErrorIs(t, err, ErrGitHubQuotaReserved)
	assert.Contains(t, err.Error(), "apps/widgets/schema/schemabot.yaml")
	assert.Nil(t, result, "no partial discovery is returned, so no config is recorded as invalid")
}

// A repository holds two configs and GitHub answers the read of one with a
// server error. An unscoped command must not resolve to the config it could
// read, as if the other were known bad: the lookup fails as GitHub being
// unavailable, so the author is asked to retry rather than planned against
// the wrong database. This holds whether the configs are found in the full
// tree or, for a repository too large to list, in its configured schema
// directories.
func TestFindConfigInRepoFailsWhenGitHubCannotReturnOneOfTwoConfigs(t *testing.T) {
	const failing = "apps/widgets/schema/schemabot.yaml"
	for name, register := range map[string]func(*testing.T, *http.ServeMux, *InstallationClient){
		"full tree": func(t *testing.T, mux *http.ServeMux, _ *InstallationClient) {
			mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
					map[string]any{"path": "apps/widgets/schema/orders/schemabot.yaml", "type": "blob", "sha": "blob-orders"},
					map[string]any{"path": failing, "type": "blob", "sha": "blob-widgets"},
				}}))
			})
		},
		"configured schema dirs of a truncated tree": func(t *testing.T, mux *http.ServeMux, ic *InstallationClient) {
			registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
				{"path": "orders/schemabot.yaml", "type": "blob", "sha": "blob-orders", "mode": "100644"},
				{"path": "schemabot.yaml", "type": "blob", "sha": "blob-widgets", "mode": "100644"},
			})
			ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))
		},
	} {
		t.Run(name, func(t *testing.T) {
			setGitHubUnavailableReadRetryDelay(t, time.Millisecond)
			client, mux := setupConfigTestGitHubServer(t)
			ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
			registerConfigTestPullRequest(t, mux)
			register(t, mux, ic)
			registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/orders/schemabot.yaml", "database: orders\ntype: mysql\n")
			mux.HandleFunc("GET /repos/octocat/hello-world/contents/"+failing, func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "server error", http.StatusInternalServerError)
			})

			config, _, invalid, err := ic.FindConfigInRepo(t.Context(), "octocat/hello-world", 1)

			require.ErrorIs(t, err, ErrGitHubUnavailable)
			assert.NotErrorIs(t, err, ErrInvalidConfig)
			readErr, ok := errors.AsType[*ConfigReadError](err)
			require.True(t, ok, "want a *ConfigReadError, got %v", err)
			assert.Equal(t, failing, readErr.Path)
			assert.Nil(t, config, "the command must not resolve to the config that could be read")
			assert.Empty(t, invalid, "the config GitHub could not return is not reported as invalid")
		})
	}
}

// A lookup of one database walks the whole tree when GitHub lists it in
// full. A config the quota reserve refused fails the lookup with the refusal
// instead of leaving the database unfound.
func TestFindConfigByDatabaseNameInRepoReturnsQuotaReserveRefusal(t *testing.T) {
	resetAt := time.Date(2026, 11, 22, 15, 4, 30, 0, time.UTC)
	ic, mux := newRefusingConfigTestClient(t, "apps/widgets/schema/schemabot.yaml", resetAt)
	registerConfigTestPullRequest(t, mux)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
			map[string]any{"path": "apps/widgets/schema/schemabot.yaml", "type": "blob", "sha": "blob-config"},
		}}))
	})

	_, _, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "widgets")

	require.ErrorIs(t, err, ErrGitHubQuotaReserved)
	var refusal *QuotaReservedError
	require.ErrorAs(t, err, &refusal)
	assert.True(t, resetAt.Equal(refusal.ResetAt))
}

func TestFindAllConfigsForPRFailsClosedOnIncompletePRFileList(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")

	files := make([]*gh.CommitFile, maxGitHubPRFiles)
	filename := "docs/readme.md"
	status := "modified"
	for i := range files {
		files[i] = &gh.CommitFile{Filename: &filename, Status: &status}
	}
	registerPullRequestFiles(t, mux, files)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.FindAllConfigsForPR(t.Context(), "octocat/hello-world", 1)

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrPRFilesIncomplete)
	assert.False(t, errors.Is(err, ErrNoConfig))
}

// A PR over the cap still yields the prefix GitHub did report, returned
// alongside the sentinel. No caller may plan from that prefix — it is a partial
// diff — but it is the only evidence of what the PR touches, so the cap report
// uses it to tell whether any schema or config file was even visible.
func TestFetchPRFilesReturnsTheVisiblePrefixWithTheCapSentinel(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)

	files := make([]*gh.CommitFile, maxGitHubPRFiles)
	for i := range files {
		files[i] = &gh.CommitFile{Filename: new("docs/readme.md"), Status: new("modified")}
	}
	files[0] = &gh.CommitFile{Filename: new("apps/widgets/schema/main/users.sql"), Status: new("modified")}
	registerPullRequestFiles(t, mux, files)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	visible, err := ic.FetchPRFiles(t.Context(), "octocat/hello-world", 1)

	require.ErrorIs(t, err, ErrPRFilesIncomplete)
	require.Len(t, visible, maxGitHubPRFiles,
		"the cap report needs the files GitHub did list, not an empty slice")
	assert.Equal(t, "apps/widgets/schema/main/users.sql", visible[0].Filename)
	assert.True(t, HasDiscoveryInputFiles(visible),
		"a schema file inside the visible prefix must be detectable from what the sentinel returns")
}

func TestFetchSchemaFilesOptimizedWalksSchemaDirectoryOnly(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("schemabot.yaml"), Path: new("apps/widgets/schema/schemabot.yaml")},
		{Type: new("dir"), Name: new("main"), Path: new("apps/widgets/schema/main")},
		{Type: new("dir"), Name: new("archive"), Path: new("apps/widgets/schema/archive")},
	})
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/main", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("widgets.sql"), Path: new("apps/widgets/schema/main/widgets.sql")},
		{Type: new("file"), Name: new("vschema.json"), Path: new("apps/widgets/schema/main/vschema.json")},
		{Type: new("dir"), Name: new("nested"), Path: new("apps/widgets/schema/main/nested")},
	})
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/archive", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("old.sql"), Path: new("apps/widgets/schema/archive/old.sql")},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/main/widgets.sql", "CREATE TABLE widgets (id bigint primary key);\n")
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/main/vschema.json", "{}\n")
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/archive/old.sql", "CREATE TABLE old_widgets (id bigint primary key);\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	files, err := ic.FetchSchemaFilesOptimized(t.Context(), "octocat/hello-world", "abc123", "apps/widgets/schema", "vitess")

	require.NoError(t, err)
	require.Len(t, files, 3)
	assert.Equal(t, "apps/widgets/schema/archive/old.sql", files[0].Path)
	assert.Equal(t, "apps/widgets/schema/main/vschema.json", files[1].Path)
	assert.Equal(t, "apps/widgets/schema/main/widgets.sql", files[2].Path)
}

func TestCreateSchemaRequestFromPRUsesEnvironmentSymlinkSchemaRoot(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("services/orders/schema/schemabot.yaml"),
		Status:   new("modified"),
	}, {
		Filename: new("services/orders/schema/base/orders_001/orders.sql"),
		Status:   new("added"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/services/orders/schema/schemabot.yaml", "database: orders\ntype: mysql\n")
	registerSymlinkContent(t, mux, "/repos/octocat/hello-world/contents/services/orders/schema/production", "services/orders/schema/production", "base")
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/services/orders/schema/base", []*gh.RepositoryContent{
		{Type: new("dir"), Name: new("orders_001"), Path: new("services/orders/schema/base/orders_001")},
	})
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/services/orders/schema/base/orders_001", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("orders.sql"), Path: new("services/orders/schema/base/orders_001/orders.sql")},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/services/orders/schema/base/orders_001/orders.sql", "CREATE TABLE orders (id bigint primary key);\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	result, err := ic.CreateSchemaRequestFromPR(t.Context(), "octocat/hello-world", 1, "production", "", nil)

	require.NoError(t, err)
	assert.Equal(t, "orders", result.Database)
	assert.Equal(t, "mysql", result.Type)
	assert.Equal(t, "services/orders/schema/base", result.SchemaPath)
	assert.Equal(t, "services/orders/schema/schemabot.yaml", result.ConfigPath, "the config sits outside the environment schema root and is still carried")
	require.Contains(t, result.SchemaFiles, "orders_001")
	assert.Equal(t, "CREATE TABLE orders (id bigint primary key);\n", result.SchemaFiles["orders_001"].Files["orders.sql"])
}

func TestCreateSchemaRequestFromPRUsesRepoRootEnvironmentSymlinkSchemaRoot(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("schemabot.yaml"),
		Status:   new("modified"),
	}, {
		Filename: new("base/orders_001/orders.sql"),
		Status:   new("added"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schemabot.yaml", "database: orders\ntype: mysql\n")
	registerSymlinkContent(t, mux, "/repos/octocat/hello-world/contents/production", "production", "base")
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/base", []*gh.RepositoryContent{
		{Type: new("dir"), Name: new("orders_001"), Path: new("base/orders_001")},
	})
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/base/orders_001", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("orders.sql"), Path: new("base/orders_001/orders.sql")},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/base/orders_001/orders.sql", "CREATE TABLE orders (id bigint primary key);\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	result, err := ic.CreateSchemaRequestFromPR(t.Context(), "octocat/hello-world", 1, "production", "", nil)

	require.NoError(t, err)
	assert.Equal(t, "orders", result.Database)
	assert.Equal(t, "base", result.SchemaPath)
	assert.Equal(t, "schemabot.yaml", result.ConfigPath, "a repository-root config is carried as a repo-relative path")
	require.Contains(t, result.SchemaFiles, "orders_001")
	assert.Equal(t, "CREATE TABLE orders (id bigint primary key);\n", result.SchemaFiles["orders_001"].Files["orders.sql"])
}

// Removing the environment's own schema root symlink moves the environment
// back to reading the config directory. The link sat directly under that
// directory, where a removed directory symlink would otherwise read as an
// emptied namespace, so the plan request must name no namespace after the
// environment: the engine would plan every table in it as a drop, and the
// base never declared one.
func TestCreateSchemaRequestFromPRReadsTheConfigDirectoryWhenThePRRemovesTheEnvironmentLink(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.PullRequest{
			State: new("open"),
			Head:  &gh.PullRequestBranch{SHA: new("head-sha"), Ref: new("feature")},
			Base:  &gh.PullRequestBranch{SHA: new("default-tip-sha"), Ref: new("main")},
		}))
	})
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename:  new("schema/production"),
		Status:    new("removed"),
		Deletions: new(1),
	}})
	proposedFilesRepo{
		head: map[string]string{"schema/schemabot.yaml": "blob-config", "schema/base/orders.sql": "blob-orders"},
		defaultTip: map[string]string{
			"schema/schemabot.yaml":  "blob-config",
			"schema/base/orders.sql": "blob-orders",
			"schema/production":      "blob-production",
		},
		modes: map[string]map[string]string{"default-tip-sha": {"schema/production": gitSymlinkMode}},
	}.serve(t, mux)
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/default-tip-sha...head-sha", func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Accept"), "diff") {
			_, _ = io.WriteString(w, "diff --git a/schema/production b/schema/production\ndeleted file mode 120000\nindex 1111111..0000000\n--- a/schema/production\n+++ /dev/null\n@@ -1 +0,0 @@\n-base\n")
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"merge_base_commit": map[string]any{"sha": "default-tip-sha"}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/blobs/blob-production", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"content": "base", "encoding": "utf-8"}))
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml", "database: orders\ntype: mysql\n")
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/schema", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("schemabot.yaml"), Path: new("schema/schemabot.yaml")},
		{Type: new("dir"), Name: new("base"), Path: new("schema/base")},
	})
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/schema/base", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("orders.sql"), Path: new("schema/base/orders.sql")},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/base/orders.sql", "CREATE TABLE orders (id bigint primary key);\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	result, err := ic.CreateSchemaRequestFromPR(t.Context(), "octocat/hello-world", 1, "production", "", nil)

	require.NoError(t, err)
	assert.Equal(t, "schema", result.SchemaPath, "with the link gone, the config directory is the environment's schema root")
	assert.Empty(t, result.SchemaLinkPath)
	assert.NotContains(t, result.SchemaFiles, "production", "the removed link named the schema root, not a namespace")
	require.Contains(t, result.SchemaFiles, "base")
	assert.Equal(t, "CREATE TABLE orders (id bigint primary key);\n", result.SchemaFiles["base"].Files["orders.sql"])
}

// TestCreateSchemaRequestFromPRSurfacesEmptiedNamespace verifies the wiring
// between the changed-file list and the plan request: a namespace whose only
// schema file the pull request deletes, and which the default branch still
// holds, reaches the request as a namespace with no files, so the engine plans
// every live table it holds as a drop instead of never hearing about it.
func TestCreateSchemaRequestFromPRSurfacesEmptiedNamespace(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "head-sha")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("schema/removed/orders.sql"),
		Status:   new("removed"),
	}})
	proposedFilesRepo{
		head:       map[string]string{"schema/surviving/users.sql": "blob-users"},
		defaultTip: map[string]string{"schema/removed/orders.sql": "blob-orders", "schema/surviving/users.sql": "blob-users"},
	}.serve(t, mux)
	registerEmptiedNamespaceSchemaRoot(t, mux)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	result, err := ic.CreateSchemaRequestFromPR(t.Context(), "octocat/hello-world", 1, "", "", nil)

	require.NoError(t, err)
	require.Contains(t, result.SchemaFiles, "removed")
	assert.Empty(t, result.SchemaFiles["removed"].Files)
	require.Contains(t, result.SchemaFiles, "surviving")
	assert.Equal(t, "CREATE TABLE users (id bigint primary key);\n", result.SchemaFiles["surviving"].Files["users.sql"])
}

// A repository withholds live tables from the planner by naming them in its
// schemabot.yaml, and the plan request is what carries that statement to the
// server. The entries travel with the schema files read from the same commit,
// so a reviewer reading the config on the pull request knows what the planner
// was asked to leave alone. Its drop_tables travels the same way.
func TestCreateSchemaRequestFromPRCarriesIgnoreAndDropTables(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "head-sha")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("schema/surviving/users.sql"),
		Status:   new("modified"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml",
		"database: orders\ntype: mysql\nignore_tables:\n  - flyway_schema_history\n  - legacy_audit\ndrop_tables:\n  - _users_old\n")
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/schema", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("schemabot.yaml"), Path: new("schema/schemabot.yaml")},
		{Type: new("dir"), Name: new("surviving"), Path: new("schema/surviving")},
	})
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/schema/surviving", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("users.sql"), Path: new("schema/surviving/users.sql")},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/surviving/users.sql", "CREATE TABLE users (id bigint primary key);\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	result, err := ic.CreateSchemaRequestFromPR(t.Context(), "octocat/hello-world", 1, "", "", nil)

	require.NoError(t, err)
	assert.Equal(t, []string{"flyway_schema_history", "legacy_audit"}, result.IgnoreTables,
		"the plan request carries the configured entries: without them the planner reads the withheld tables from the target and, finding no declaration, proposes dropping them")
	assert.Equal(t, []string{"_users_old"}, result.DropTables,
		"the plan request carries drop_tables from the same commit, so the plan proposes the drops the config names")
}

// TestCreateSchemaRequestFromPRIgnoresInheritedDeletion covers a pull request
// whose base lags the default branch: GitHub lists a deletion the default
// branch already carries, and that deletion must not plan drops for a
// namespace the pull request never touched.
func TestCreateSchemaRequestFromPRIgnoresInheritedDeletion(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "head-sha")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("schema/removed/orders.sql"),
		Status:   new("removed"),
	}})
	proposedFilesRepo{
		head:       map[string]string{"schema/surviving/users.sql": "blob-users"},
		defaultTip: map[string]string{"schema/surviving/users.sql": "blob-users"},
	}.serve(t, mux)
	registerEmptiedNamespaceSchemaRoot(t, mux)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	result, err := ic.CreateSchemaRequestFromPR(t.Context(), "octocat/hello-world", 1, "", "", nil)

	require.NoError(t, err)
	assert.NotContains(t, result.SchemaFiles, "removed")
	assert.Contains(t, result.SchemaFiles, "surviving")
}

// TestCreateSchemaRequestFromPRFailsClosedWhenPullRequestEmptiesSchemaRoot
// covers the most complete removal: the pull request deletes the last schema
// file under the root. An empty root is indistinguishable from one that moved,
// so discovery refuses to plan rather than dropping every table in the
// database, and the error tells the operator the removal has not taken effect.
func TestCreateSchemaRequestFromPRFailsClosedWhenPullRequestEmptiesSchemaRoot(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "head-sha")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("schema/removed/orders.sql"),
		Status:   new("removed"),
	}})
	proposedFilesRepo{
		head:       map[string]string{},
		defaultTip: map[string]string{"schema/removed/orders.sql": "blob-orders"},
	}.serve(t, mux)
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml", "database: orders\ntype: mysql\n")
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/schema", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("schemabot.yaml"), Path: new("schema/schemabot.yaml")},
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.CreateSchemaRequestFromPR(t.Context(), "octocat/hello-world", 1, "", "", nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "no schema files found under schema")
	assert.Contains(t, err.Error(), "removes the last schema files under it")
}

// registerEmptiedNamespaceSchemaRoot serves a schema root whose config sits at
// the root and whose only surviving namespace directory holds one table.
func registerEmptiedNamespaceSchemaRoot(t *testing.T, mux *http.ServeMux) {
	t.Helper()

	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml", "database: orders\ntype: mysql\n")
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/schema", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("schemabot.yaml"), Path: new("schema/schemabot.yaml")},
		{Type: new("dir"), Name: new("surviving"), Path: new("schema/surviving")},
	})
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/schema/surviving", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("users.sql"), Path: new("schema/surviving/users.sql")},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/surviving/users.sql", "CREATE TABLE users (id bigint primary key);\n")
}

func TestResolveSchemaRootForEnvironmentRejectsPathTraversal(t *testing.T) {
	ic := &InstallationClient{}
	for _, environment := range []string{"../other", "prod/blue", ".", "..", `prod\blue`} {
		t.Run(environment, func(t *testing.T) {
			_, _, err := ic.resolveSchemaRootForEnvironment(t.Context(), "octocat/hello-world", "abc123", "services/orders/schema", environment)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "must be a single path segment")
		})
	}
}

func TestCreateSchemaRequestFromPRFallsBackWhenEnvironmentSchemaRootMissing(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/main/widgets.sql"),
		Status:   new("modified"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: vitess\n")
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema", []*gh.RepositoryContent{
		{Type: new("dir"), Name: new("main"), Path: new("apps/widgets/schema/main")},
	})
	registerDirectoryContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/main", []*gh.RepositoryContent{
		{Type: new("file"), Name: new("widgets.sql"), Path: new("apps/widgets/schema/main/widgets.sql")},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/main/widgets.sql", "CREATE TABLE widgets (id bigint primary key);\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	result, err := ic.CreateSchemaRequestFromPR(t.Context(), "octocat/hello-world", 1, "production", "", nil)

	require.NoError(t, err)
	assert.Equal(t, "apps/widgets/schema", result.SchemaPath)
	assert.Equal(t, "apps/widgets/schema/schemabot.yaml", result.ConfigPath)
	require.Contains(t, result.SchemaFiles, "main")
	assert.Equal(t, "CREATE TABLE widgets (id bigint primary key);\n", result.SchemaFiles["main"].Files["widgets.sql"])
}

func TestCreateSchemaRequestFromPRValidatesEnvironmentBeforeResolvingEnvironmentSchemaRoot(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("services/orders/schema/schemabot.yaml"),
		Status:   new("modified"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/services/orders/schema/schemabot.yaml", "database: orders\ntype: mysql\n")
	environmentRootRequests := 0
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/services/orders/schema/production", func(w http.ResponseWriter, _ *http.Request) {
		environmentRootRequests++
		require.NoError(t, json.NewEncoder(w).Encode([]*gh.RepositoryContent{
			{Type: new("dir"), Name: new("orders_001"), Path: new("services/orders/schema/production/orders_001")},
		}))
	})

	validationErr := errors.New("environment rejected")
	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.CreateSchemaRequestFromPR(t.Context(), "octocat/hello-world", 1, "production", "", func(database, environment string) error {
		assert.Equal(t, "orders", database)
		assert.Equal(t, "production", environment)
		return validationErr
	})

	require.ErrorIs(t, err, validationErr)
	assert.Zero(t, environmentRootRequests)
}

func TestCreateSchemaRequestFromPRRejectsEnvironmentSymlinkOutsideSchemaDirectory(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename: new("apps/widgets/schema/schemabot.yaml"),
		Status:   new("modified"),
	}})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: vitess\n")
	registerSymlinkContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/production", "apps/widgets/schema/production", "../other")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.CreateSchemaRequestFromPR(t.Context(), "octocat/hello-world", 1, "production", "", nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "points outside schema directory")
}

// TestFindConfigForPR_AuthFailureDoesNotFallThroughToNoConfig verifies that
// auth errors propagate instead of being swallowed as ErrNoConfig.
func TestFindConfigForPR_AuthFailureDoesNotFallThroughToNoConfig(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{SHA: new("abc123")},
		}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode([]*gh.CommitFile{{
			Filename: new("schema/mydb/orders.sql"),
			Status:   new("modified"),
		}}))
	})
	// Config fetch returns 401 (simulates stale installation token)
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"message":"Bad credentials"}`))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, _, err := ic.FindConfigForPR(t.Context(), "octocat/hello-world", 1)

	require.Error(t, err)
	assert.False(t, errors.Is(err, ErrNoConfig))
	assert.Contains(t, err.Error(), "401")
}

func setupConfigTestGitHubServer(t *testing.T) (*gh.Client, *http.ServeMux) {
	t.Helper()

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	baseURL, err := url.Parse(server.URL + "/")
	require.NoError(t, err)
	client.BaseURL = baseURL

	return client, mux
}

func setGitHubUnavailableReadRetryDelay(t *testing.T, delay time.Duration) {
	t.Helper()

	originalDelay := githubUnavailableReadRetryDelay
	githubUnavailableReadRetryDelay = delay
	t.Cleanup(func() {
		githubUnavailableReadRetryDelay = originalDelay
	})
}

func registerPullRequest(t *testing.T, mux *http.ServeMux, headSHA string) {
	t.Helper()

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{SHA: new(headSHA)},
		}))
	})
}

func registerPullRequestFiles(t *testing.T, mux *http.ServeMux, files []*gh.CommitFile) {
	t.Helper()

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(files))
	})
}

func registerFileContent(t *testing.T, mux *http.ServeMux, endpointPath, content string) {
	t.Helper()

	mux.HandleFunc("GET "+endpointPath, func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
			Type:     new("file"),
			Encoding: new("base64"),
			Content:  new(base64.StdEncoding.EncodeToString([]byte(content))),
		}))
	})
}

func registerSymlinkContent(t *testing.T, mux *http.ServeMux, endpointPath, linkPath, target string) {
	t.Helper()

	mux.HandleFunc("GET "+endpointPath, func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.RepositoryContent{
			Type:   new("symlink"),
			Path:   new(linkPath),
			Target: new(target),
		}))
	})
}

func registerDirectoryContent(t *testing.T, mux *http.ServeMux, endpointPath string, contents []*gh.RepositoryContent) {
	t.Helper()

	mux.HandleFunc("GET "+endpointPath, func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(contents))
	})
}

// registerTruncatedRepoWithSchemaSubtree registers git-tree handlers for a
// repository whose whole-repo recursive listing is truncated but whose
// subtrees resolve: shallow fetches of the root and intermediate levels return
// directory entries, and the apps/widgets/schema subtree lists subtreeEntries
// (paths relative to that directory).
// registerConfigTestPullRequest serves PR #1 with head SHA abc123, matching
// the tree fixtures used by the truncated-repo config tests.
func registerConfigTestPullRequest(t *testing.T, mux *http.ServeMux) {
	t.Helper()
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"head": map[string]any{"ref": "feature", "sha": "abc123"},
			"base": map[string]any{"ref": "main", "sha": "def456"},
			"user": map[string]any{"login": "mona"},
		}))
	})
}

func registerTruncatedRepoWithSchemaSubtree(t *testing.T, mux *http.ServeMux, subtreeEntries []map[string]any) {
	t.Helper()

	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("recursive") == "1" {
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
				"truncated": true,
				"tree":      []any{},
			}))
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
			map[string]any{"path": "apps", "type": "tree", "sha": "tree-apps"},
			map[string]any{"path": "README.md", "type": "blob", "sha": "blob-readme"},
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/tree-apps", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
			map[string]any{"path": "widgets", "type": "tree", "sha": "tree-widgets"},
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/tree-widgets", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
			map[string]any{"path": "schema", "type": "tree", "sha": "tree-schema"},
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/tree-schema", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": subtreeEntries}))
	})
}

func registerGitBlob(t *testing.T, mux *http.ServeMux, sha, content string) {
	t.Helper()

	mux.HandleFunc("GET /repos/octocat/hello-world/git/blobs/"+sha, func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(gh.Blob{
			Content:  new(base64.StdEncoding.EncodeToString([]byte(content))),
			Encoding: new("base64"),
		}))
	})
}

// testConfigDirHints implements ConfigDirHints for tests: the repo-wide scan
// and every database-scoped lookup return the same directories.
type testConfigDirHints struct {
	t          *testing.T
	dirs       []string
	exhaustive bool
}

func (h testConfigDirHints) SchemaDirHintsForRepo(repo string) ([]string, bool) {
	require.Equal(h.t, "octocat/hello-world", repo)
	return h.dirs, h.exhaustive
}

func (h testConfigDirHints) SchemaDirHintsForDatabase(repo, _ string) ([]string, bool) {
	require.Equal(h.t, "octocat/hello-world", repo)
	return h.dirs, h.exhaustive
}

func widgetsConfigDirHints(t *testing.T, dirs ...string) ConfigDirHints {
	t.Helper()
	return testConfigDirHints{t: t, dirs: dirs, exhaustive: true}
}

// A database that does not accept changes from the repository has no schema
// directory the truncated-tree probe may search, and the hints say so with an
// exhaustive empty answer. The miss then reports the policy, not a search of
// the repository: nothing in it was read, so nothing in it can be blamed.
func TestFindConfigByDatabaseNameInRepoTruncatedDatabaseRejectsRepository(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	registerConfigTestPullRequest(t, mux)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(testConfigDirHints{t: t, exhaustive: true})

	_, _, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "payments")

	var notFound *DatabaseNotFoundError
	require.ErrorAs(t, err, &notFound)
	assert.Equal(t, "payments", notFound.DatabaseName)
	assert.True(t, notFound.RepositoryNotAccepted())
	assert.Empty(t, notFound.SearchedDirs)
	assert.Contains(t, err.Error(), "database 'payments' accepts no schema changes from this repository")
}

// A repo-root schema path cannot be recovered through a subtree fetch when
// the repository tree is truncated — the root tree is the truncated listing
// itself — so schema-file loading keeps the truncation error instead of
// misreporting an empty schema directory.
func TestFetchSchemaFilesFromTreeTruncatedRepoRootFailsClosed(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, nil)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

	_, err := ic.fetchSchemaFilesFromTree(t.Context(), "octocat/hello-world", "abc123", ".")

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrGitTreeTruncated)
}

func TestFindAllConfigsTruncatedTreeFallsBackToConfigDirHints(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
		{"path": "main/widgets.sql", "type": "blob", "sha": "blob-sql", "mode": "100644"},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	result, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.NoError(t, err)
	require.Len(t, result.ValidConfigs, 1)
	assert.Equal(t, "widgets", result.ValidConfigs[0].Config.Database)
	assert.Equal(t, "apps/widgets/schema", result.ValidConfigs[0].SchemaDir)
	assert.Equal(t, "apps/widgets/schema/schemabot.yaml", result.ValidConfigs[0].Path)
	assert.Empty(t, result.InvalidConfigs)
}

// The repository tree is truncated and the configured schema directory is
// itself too large for GitHub to list. Discovery cannot bound where a config
// may live, so it fails as config discovery, whose remedy is an operator
// narrowing allowed_dirs, rather than as a schema-file listing the author
// could fix by moving files.
func TestFindAllConfigsTruncatedTreeFailsAsDiscoveryWhenHintDirIsTruncated(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	// Every recursive listing, of the repository and of apps, is truncated.
	for _, tree := range []string{"abc123", "tree-apps"} {
		mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/"+tree, func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("recursive") == "1" {
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"truncated": true, "tree": []any{}}))
				return
			}
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
				map[string]any{"path": "apps", "type": "tree", "sha": "tree-apps"},
			}}))
		})
	}

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps"))

	_, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.ErrorIs(t, err, ErrConfigDiscoveryTruncated)
	assert.ErrorIs(t, err, ErrGitTreeTruncated)
}

func TestFindAllConfigsTruncatedTreeFindsConfigNestedBelowHintDir(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "payments/schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
		{"path": "payments/transactions.sql", "type": "blob", "sha": "blob-sql", "mode": "100644"},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/payments/schemabot.yaml", "database: payments\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	result, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.NoError(t, err)
	require.Len(t, result.ValidConfigs, 1)
	assert.Equal(t, "payments", result.ValidConfigs[0].Config.Database)
	assert.Equal(t, "apps/widgets/schema/payments", result.ValidConfigs[0].SchemaDir)
}

func TestFindAllConfigsTruncatedTreeSkipsMissingHintDir(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/gone/schema", "apps/widgets/schema"))

	result, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.NoError(t, err)
	require.Len(t, result.ValidConfigs, 1)
	assert.Equal(t, "widgets", result.ValidConfigs[0].Config.Database)
}

func TestFindAllConfigsTruncatedTreeFailsClosedWhenHintDirsHaveNoConfigs(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "main/widgets.sql", "type": "blob", "sha": "blob-sql", "mode": "100644"},
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	_, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrGitTreeTruncated)
}

func TestFindAllConfigsTruncatedTreeFailsClosedWhenNoHintsForRepo(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, nil)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t))

	_, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrGitTreeTruncated)
}

// A database-scoped lookup on a truncated repo probes only the named
// database's configured directories: the config is found without scanning
// every configured directory in the repo.
func TestFindConfigByDatabaseNameInRepoTruncatedUsesScopedProbe(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")
	registerConfigTestPullRequest(t, mux)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	config, configDir, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "widgets")

	require.NoError(t, err)
	assert.Equal(t, "widgets", config.Database)
	assert.Equal(t, "apps/widgets/schema", configDir)
}

// A scoped probe that lists the database's configured directories completely
// and finds no config for it is authoritative: the caller gets a clear
// not-found error naming the directories that were searched, with no
// misleading available-databases list (other databases were never
// enumerated).
func TestFindConfigByDatabaseNameInRepoTruncatedScopedProbeNotFound(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")
	registerConfigTestPullRequest(t, mux)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	_, _, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "payments")

	var notFound *DatabaseNotFoundError
	require.ErrorAs(t, err, &notFound)
	assert.Equal(t, "payments", notFound.DatabaseName)
	assert.Equal(t, []string{"apps/widgets/schema"}, notFound.SearchedDirs)
	assert.True(t, notFound.SearchScoped)
	assert.False(t, notFound.RepositoryNotAccepted())
	assert.Empty(t, notFound.AvailableDatabases)
	assert.Contains(t, err.Error(), "configured schema directories: apps/widgets/schema")
	assert.NotContains(t, err.Error(), "Available databases")
}

// A database whose own directories cannot be probed exhaustively keeps the
// fail-closed truncation error for scoped lookups, exactly like the
// repo-wide scan.
func TestFindConfigByDatabaseNameInRepoTruncatedNotExhaustiveFailsClosed(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, nil)
	registerConfigTestPullRequest(t, mux)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(testConfigDirHints{t: t, dirs: []string{"apps/widgets/schema"}, exhaustive: false})

	_, _, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "widgets")

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrConfigDiscoveryTruncated)
	assert.ErrorIs(t, err, ErrGitTreeTruncated)
}

// A database that allows configs outside every probe-able directory (no
// allowed_dirs, a wildcard, or a repo-root entry) makes the hint list
// non-exhaustive: a partial probe could return a confidently wrong result, so
// discovery must keep the truncation error even when other hinted directories
// would have yielded configs.
func TestFindAllConfigsTruncatedTreeFailsClosedWhenHintsNotExhaustive(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(testConfigDirHints{t: t, dirs: []string{"apps/widgets/schema"}, exhaustive: false})

	_, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrGitTreeTruncated)
}

func TestFindAllConfigsTruncatedTreeReportsInvalidHintDirConfig(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "type: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	result, err := ic.FindAllConfigs(t.Context(), "octocat/hello-world", "abc123")

	require.NoError(t, err)
	assert.Empty(t, result.ValidConfigs)
	require.Len(t, result.InvalidConfigs, 1)
	assert.Equal(t, "apps/widgets/schema/schemabot.yaml", result.InvalidConfigs[0].Path)
	assert.Contains(t, result.InvalidConfigs[0].Error, "database is required")
}

func TestFindConfigByDatabaseNameTruncatedTreeUsesConfigDirHints(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerPullRequest(t, mux, "abc123")
	registerPullRequestFiles(t, mux, []*gh.CommitFile{{
		Filename:  new("docs/readme.md"),
		Status:    new("modified"),
		Additions: new(3),
		Deletions: new(2),
	}})
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	config, schemaDir, err := ic.FindConfigByDatabaseName(t.Context(), "octocat/hello-world", 1, "widgets")

	require.NoError(t, err)
	assert.Equal(t, "widgets", config.Database)
	assert.Equal(t, "apps/widgets/schema", schemaDir)
}

func TestFetchSchemaFilesFromTreeTruncatedRootUsesSchemaSubtree(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
		{"path": "main/widgets.sql", "type": "blob", "sha": "blob-sql", "mode": "100644"},
	})
	registerGitBlob(t, mux, "blob-sql", "CREATE TABLE `widgets` (`id` BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY);")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	files, err := ic.fetchSchemaFilesFromTree(t.Context(), "octocat/hello-world", "abc123", "apps/widgets/schema")

	require.NoError(t, err)
	require.Len(t, files, 1)
	assert.Equal(t, "apps/widgets/schema/main/widgets.sql", files[0].Path)
	assert.Equal(t, "widgets.sql", files[0].Name)
	assert.Contains(t, files[0].Content, "CREATE TABLE")
	assert.Contains(t, files[0].Content, "widgets")
}

func TestFetchSchemaFilesFromTreeTruncatedRootFailsClosedOnSubtreeSymlink(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "linked", "type": "blob", "sha": "blob-link", "mode": "120000"},
		{"path": "main/widgets.sql", "type": "blob", "sha": "blob-sql", "mode": "100644"},
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.fetchSchemaFilesFromTree(t.Context(), "octocat/hello-world", "abc123", "apps/widgets/schema")

	require.Error(t, err)
	assert.Contains(t, err.Error(), "symlink")
}

func TestFetchSchemaFilesFromTreeTruncatedRootMissingSchemaDirReturnsNoFiles(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, nil)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	files, err := ic.fetchSchemaFilesFromTree(t.Context(), "octocat/hello-world", "abc123", "apps/gone/schema")

	require.NoError(t, err)
	assert.Empty(t, files)
}

func TestFetchSchemaFilesFromTreeFailsClosedWhenSubtreeAlsoTruncated(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("recursive") == "1" {
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"truncated": true, "tree": []any{}}))
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
			map[string]any{"path": "apps", "type": "tree", "sha": "tree-huge"},
		}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/tree-huge", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("recursive") == "1" {
			require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"truncated": true, "tree": []any{}}))
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{}}))
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	_, err := ic.fetchSchemaFilesFromTree(t.Context(), "octocat/hello-world", "abc123", "apps")

	require.Error(t, err)
	assert.ErrorIs(t, err, ErrGitTreeTruncated)
}

func TestSchemabotConfigParsesIgnoreTables(t *testing.T) {
	yamlData := `
database: testdb
type: mysql
ignore_tables:
  - flyway_schema_history
  - legacy_audit_log
  - /^relay_\d+_feed$/
`
	var config SchemabotConfig
	decoder := yaml.NewDecoder(strings.NewReader(yamlData))
	decoder.KnownFields(true)
	require.NoError(t, decoder.Decode(&config))
	assert.Equal(t, []string{"flyway_schema_history", "legacy_audit_log", `/^relay_\d+_feed$/`}, config.IgnoreTables,
		"a pattern entry is read as written, backslashes included")
}

// The exclusion keys are validated where the config is read, not where it is
// used: an entry that cannot match — one carrying whitespace the target's
// catalog can never spell — withholds nothing, and matching is exact, so the
// table it names would still be planned as a drop with only a warning to say
// so. Both keys are covered here because the validation is
// the fetch's, and a call that goes missing from it is invisible to the
// validators' own tests.
func TestFetchConfigRejectsUnusableExclusionEntries(t *testing.T) {
	for name, tc := range map[string]struct {
		yaml string
		want string
	}{
		"padded ignore_tables entry": {
			yaml: "database: payments\ntype: mysql\nignore_tables:\n  - \" flyway_schema_history\"\n",
			want: "ignore_tables",
		},
		"ignore_tables pattern that does not compile": {
			yaml: "database: payments\ntype: mysql\nignore_tables:\n  - /^relay_(\\d+_feed$/\n",
			want: `ignore_tables entry "/^relay_(\d+_feed$/" is not a valid regular expression`,
		},
		"drop_tables pattern": {
			yaml: "database: payments\ntype: mysql\ndrop_tables:\n  - /^_.*_old$/\n",
			want: `drop_tables entry "/^_.*_old$/" must be an exact table name`,
		},
		"drop_tables entry naming the cutover sentinel": {
			yaml: "database: payments\ntype: mysql\ndrop_tables:\n  - _spirit_sentinel\n",
			want: `drop_tables entry "_spirit_sentinel" is the table that holds a deferred cutover`,
		},
		"padded ignore_namespaces entry": {
			yaml: "database: payments\ntype: mysql\nignore_namespaces:\n  - \" local_fixtures\"\n",
			want: "ignore_namespaces",
		},
	} {
		t.Run(name, func(t *testing.T) {
			client, mux := setupConfigTestGitHubServer(t)
			registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml", tc.yaml)

			ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
			_, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", "abc123")

			require.ErrorIs(t, err, ErrInvalidConfig)
			assert.Contains(t, err.Error(), "invalid schemabot.yaml")
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}

// A schemabot.yaml can carry the database's agent policy. The server reads it
// like any other key and does not act on it, and refuses one an agent could
// misread at the commit that carries it, so the team sees the mistake on its
// pull request instead of an agent guessing.
func TestFetchConfigReadsAndValidatesTheAgentPolicy(t *testing.T) {
	t.Run("accepts a policy", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml",
			"database: orders\ntype: mysql\nagents:\n  apply:\n    environments:\n      - staging\n    when:\n      - approved\n      - checks_passed\n")

		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
		config, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", "abc123")

		require.NoError(t, err)
		require.NotNil(t, config.Agents)
		require.NotNil(t, config.Agents.Apply)
		assert.Equal(t, []string{"staging"}, config.Agents.Apply.Environments)
		assert.Equal(t, []string{"approved", "checks_passed"}, config.Agents.Apply.When)
	})

	t.Run("refuses production", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml",
			"database: orders\ntype: mysql\nagents:\n  apply:\n    environments:\n      - production\n")

		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
		_, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", "abc123")

		require.ErrorIs(t, err, ErrInvalidConfig)
		assert.Contains(t, err.Error(), `invalid schemabot.yaml at schema/schemabot.yaml: agents.apply.environments lists "production"`)
	})
}

// A schemabot.yaml that was read and is not a valid config is the answer for
// that commit, since its content never changes, so every such failure matches
// ErrInvalidConfig and keeps its own message. A file GitHub could not return
// says nothing about the config, so it never matches ErrInvalidConfig and stays
// a read failure a caller can retry.
func TestFetchConfigReportsInvalidConfigsApartFromReadFailures(t *testing.T) {
	for name, tc := range map[string]struct {
		yaml string
		want string
	}{
		"yaml that does not parse": {
			yaml: "database: [payments\n",
			want: "invalid schemabot.yaml at schema/schemabot.yaml: yaml:",
		},
		"unknown field": {
			yaml: "database: payments\ntype: mysql\nenvironment: staging\n",
			want: "invalid schemabot.yaml at schema/schemabot.yaml: yaml:",
		},
		"missing database": {
			yaml: "type: mysql\n",
			want: "invalid schemabot.yaml at schema/schemabot.yaml: database is required",
		},
		"missing type": {
			yaml: "database: payments\n",
			want: "invalid schemabot.yaml at schema/schemabot.yaml: type is required",
		},
		"unknown type": {
			yaml: "database: payments\ntype: SQLite\n",
			want: "invalid schemabot.yaml at schema/schemabot.yaml: unknown type 'SQLite'",
		},
	} {
		t.Run(name, func(t *testing.T) {
			client, mux := setupConfigTestGitHubServer(t)
			registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml", tc.yaml)

			ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
			_, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", "abc123")

			require.ErrorIs(t, err, ErrInvalidConfig)
			assert.Contains(t, err.Error(), tc.want)
			_, isRead := errors.AsType[*ConfigReadError](err)
			assert.False(t, isRead)
		})
	}

	// The plan, unlock, and error-comment paths find a PR's configs through
	// FindConfigsForPRFiles, so a changed schemabot.yaml that is not valid must
	// reach them as ErrInvalidConfig, not as a generic discovery failure.
	t.Run("a changed config in the PR", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerFileContent(t, mux, "/repos/octocat/hello-world/contents/schema/schemabot.yaml", "database: payments\ntype: mysql\nenvironment: staging\n")

		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
		_, err := ic.FindConfigsForPRFiles(t.Context(), "octocat/hello-world", "abc123", []PRFile{{Filename: "schema/schemabot.yaml", Status: "modified"}})

		require.ErrorIs(t, err, ErrInvalidConfig)
		assert.Contains(t, err.Error(), "invalid schemabot.yaml at schema/schemabot.yaml")
	})

	t.Run("GitHub cannot return the file", func(t *testing.T) {
		setGitHubUnavailableReadRetryDelay(t, time.Millisecond)
		client, mux := setupConfigTestGitHubServer(t)
		mux.HandleFunc("GET /repos/octocat/hello-world/contents/schema/schemabot.yaml", func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		})

		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
		_, err := ic.FetchConfig(t.Context(), "octocat/hello-world", "schema/schemabot.yaml", "abc123")

		require.Error(t, err)
		assert.NotErrorIs(t, err, ErrInvalidConfig)
		require.ErrorIs(t, err, ErrGitHubUnavailable)
		readErr, ok := errors.AsType[*ConfigReadError](err)
		require.True(t, ok, "want a *ConfigReadError, got %v", err)
		assert.Equal(t, "schema/schemabot.yaml", readErr.Path)
	})
}

// widgetsSchemaDirWithUnreadableConfig lays out the widgets database's schema
// directory with its own config and a second config that cannot be read.
func widgetsSchemaDirWithUnreadableConfig(t *testing.T, mux *http.ServeMux) {
	t.Helper()
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
		{"path": "legacy/schemabot.yaml", "type": "blob", "sha": "blob-legacy", "mode": "100644"},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/legacy/schemabot.yaml", "type: mysql\n")
}

// A lookup confined to a database's own directories finds its config there,
// and reports that the directories bounded the search.
func TestFindConfigByDatabaseNameInItsDirsFindsTheConfig(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	config, configDir, scoped, err := ic.FindConfigByDatabaseNameInItsDirs(t.Context(), "octocat/hello-world", "abc123", "widgets")

	require.NoError(t, err)
	assert.True(t, scoped)
	assert.Equal(t, "widgets", config.Database)
	assert.Equal(t, "apps/widgets/schema", configDir)
}

// A database allowed anywhere in the repository has no directories that bound
// its config, so the lookup reads nothing and leaves the search to the caller.
func TestFindConfigByDatabaseNameInItsDirsLeavesAnUnboundedDatabaseToTheCaller(t *testing.T) {
	for name, hints := range map[string]ConfigDirHints{
		"no hints":       nil,
		"not exhaustive": testConfigDirHints{t: t, dirs: []string{"apps/widgets/schema"}, exhaustive: false},
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := setupConfigTestGitHubServer(t)
			ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if hints != nil {
				ic.SetConfigDirHints(hints)
			}

			config, _, scoped, err := ic.FindConfigByDatabaseNameInItsDirs(t.Context(), "octocat/hello-world", "abc123", "widgets")

			require.NoError(t, err)
			assert.False(t, scoped)
			assert.Nil(t, config)
		})
	}
}

// The directories belong to the database being looked up, so a config there
// that cannot be read may be its own: the lookup fails rather than reporting
// the database missing.
func TestFindConfigByDatabaseNameInItsDirsFailsOnAnUnreadableConfig(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	widgetsSchemaDirWithUnreadableConfig(t, mux)

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	_, _, scoped, err := ic.FindConfigByDatabaseNameInItsDirs(t.Context(), "octocat/hello-world", "abc123", "payments")

	assert.True(t, scoped)
	require.ErrorIs(t, err, ErrInvalidConfig)
	assert.Contains(t, err.Error(), "apps/widgets/schema/legacy/schemabot.yaml")
	var notFound *DatabaseNotFoundError
	assert.NotErrorAs(t, err, &notFound)
}

// Searching every directory and finding nothing establishes that the database
// is not there. A miss that skipped a config it could not read does not, so
// it carries the unreadable paths and is not conclusive.
func TestDatabaseNotFoundIsConclusiveOnlyWhenEveryConfigWasRead(t *testing.T) {
	t.Run("every config read", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
			{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
		})
		registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")
		registerConfigTestPullRequest(t, mux)
		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

		_, _, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "payments")

		var notFound *DatabaseNotFoundError
		require.ErrorAs(t, err, &notFound)
		assert.Empty(t, notFound.UnreadableConfigs)
		assert.True(t, notFound.Conclusive())
	})
	t.Run("a config could not be read", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		widgetsSchemaDirWithUnreadableConfig(t, mux)
		registerConfigTestPullRequest(t, mux)
		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

		_, _, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "payments")

		var notFound *DatabaseNotFoundError
		require.ErrorAs(t, err, &notFound)
		assert.Equal(t, []string{"apps/widgets/schema/legacy/schemabot.yaml"}, notFound.UnreadableConfigs)
		assert.False(t, notFound.Conclusive())
	})
}

// A config in the database's directories that GitHub cannot return is not a
// rejected config: the lookup fails with the read error, which a caller can
// retry, and never with ErrInvalidConfig. A config that was read and failed
// to parse still reports ErrInvalidConfig.
func TestFindConfigByDatabaseNameInItsDirsKeepsReadFailuresApartFromInvalidConfigs(t *testing.T) {
	setGitHubUnavailableReadRetryDelay(t, time.Millisecond)

	client, mux := setupConfigTestGitHubServer(t)
	registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
		{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
	})
	requests := 0
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", func(w http.ResponseWriter, _ *http.Request) {
		requests++
		http.Error(w, "service unavailable", http.StatusServiceUnavailable)
	})

	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

	_, _, scoped, err := ic.FindConfigByDatabaseNameInItsDirs(t.Context(), "octocat/hello-world", "abc123", "widgets")

	assert.True(t, scoped)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrInvalidConfig)
	require.ErrorIs(t, err, ErrGitHubUnavailable)
	readErr, ok := errors.AsType[*ConfigReadError](err)
	require.True(t, ok, "want a *ConfigReadError, got %v", err)
	assert.Equal(t, "apps/widgets/schema/schemabot.yaml", readErr.Path)
	assert.Equal(t, githubUnavailableReadRetryMaxAttempts, requests)

	t.Run("a config that does not parse", func(t *testing.T) {
		client, mux := setupConfigTestGitHubServer(t)
		registerTruncatedRepoWithSchemaSubtree(t, mux, []map[string]any{
			{"path": "schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
		})
		registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: [widgets\n")
		ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ic.SetConfigDirHints(widgetsConfigDirHints(t, "apps/widgets/schema"))

		_, _, _, err := ic.FindConfigByDatabaseNameInItsDirs(t.Context(), "octocat/hello-world", "abc123", "widgets")

		require.ErrorIs(t, err, ErrInvalidConfig)
		_, isRead := errors.AsType[*ConfigReadError](err)
		assert.False(t, isRead)
	})
}

// The repository-wide search reads only files named schemabot.yaml. A file
// whose name merely ends that way, such as a backup copy, is not a config, so
// it is never read and cannot make a miss inconclusive.
func TestFindConfigByDatabaseNameInRepoReadsOnlyFilesNamedSchemabotYAML(t *testing.T) {
	client, mux := setupConfigTestGitHubServer(t)
	registerConfigTestPullRequest(t, mux)
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": []any{
			map[string]any{"path": "apps/widgets/schema/schemabot.yaml", "type": "blob", "sha": "blob-config", "mode": "100644"},
			map[string]any{"path": "apps/widgets/schema/backup-schemabot.yaml", "type": "blob", "sha": "blob-backup", "mode": "100644"},
		}}))
	})
	registerFileContent(t, mux, "/repos/octocat/hello-world/contents/apps/widgets/schema/schemabot.yaml", "database: widgets\ntype: mysql\n")
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/apps/widgets/schema/backup-schemabot.yaml", func(w http.ResponseWriter, _ *http.Request) {
		t.Error("the backup file is not a config and must not be read")
		http.Error(w, "unexpected read", http.StatusInternalServerError)
	})
	ic := NewInstallationClient(client, slog.New(slog.NewTextHandler(io.Discard, nil)))

	_, _, err := ic.FindConfigByDatabaseNameInRepo(t.Context(), "octocat/hello-world", 1, "payments")

	var notFound *DatabaseNotFoundError
	require.ErrorAs(t, err, &notFound)
	assert.True(t, notFound.Conclusive())
	assert.Equal(t, []string{"widgets"}, notFound.AvailableDatabases)
}
