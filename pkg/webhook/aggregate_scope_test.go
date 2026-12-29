package webhook

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// serveAggregateScopeInputs exposes a changed root config and distinct head/base
// trees, so the real GitHub discovery client verifies the PR's own proposal.
func serveAggregateScopeInputs(t *testing.T, mux *http.ServeMux, paths []string, schemaConfig string) {
	t.Helper()
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		files := make([]map[string]string, 0, len(paths))
		for _, path := range paths {
			files = append(files, map[string]string{"filename": path, "status": "modified"})
		}
		require.NoError(t, json.NewEncoder(w).Encode(files))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]string{"default_branch": "main"}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"object": map[string]string{"sha": "base"}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/{range}", func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Accept"), "diff") {
			writeRegularFilesDiff(t, w, paths)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"merge_base_commit": map[string]string{"sha": "base"}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/", func(w http.ResponseWriter, req *http.Request) {
		entries := []map[string]string{}
		if strings.HasSuffix(req.URL.Path, "/abc123") {
			entries = append(entries, map[string]string{"path": "schemabot.yaml", "type": "blob", "sha": "config-head"})
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": entries, "truncated": false}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/schemabot.yaml", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]string{
			"type": "file", "encoding": "base64", "content": base64.StdEncoding.EncodeToString([]byte(schemaConfig)),
		}))
	})
}

// writeRegularFilesDiff answers a compare diff request with a diff in which
// every path is a modified regular file, so reading the changed files' modes
// finds no symlink.
func writeRegularFilesDiff(t *testing.T, w http.ResponseWriter, paths []string) {
	t.Helper()
	files := make([]*gh.CommitFile, 0, len(paths))
	for _, p := range paths {
		files = append(files, &gh.CommitFile{Filename: new(p), Status: new("modified")})
	}
	writeCommitFilesDiff(t, w, files)
}

// writeCommitFilesDiff answers a compare diff request with the git diff
// headers of files, the way GitHub writes them, so reading the changed files'
// modes sees each file's status. Every file is a regular file except the
// paths in symlinks, which are symlinks on every side they exist.
func writeCommitFilesDiff(t *testing.T, w http.ResponseWriter, files []*gh.CommitFile, symlinks ...string) {
	t.Helper()
	mode := func(p string) string {
		if slices.Contains(symlinks, p) {
			return "120000"
		}
		return "100644"
	}
	var diff strings.Builder
	for _, f := range files {
		name, previous := f.GetFilename(), f.GetPreviousFilename()
		switch f.GetStatus() {
		case "added":
			fmt.Fprintf(&diff, "diff --git a/%s b/%s\nnew file mode %s\nindex 0000000..2222222\n", name, name, mode(name))
		case "removed":
			fmt.Fprintf(&diff, "diff --git a/%s b/%s\ndeleted file mode %s\nindex 1111111..0000000\n", name, name, mode(name))
		case "renamed":
			fmt.Fprintf(&diff, "diff --git a/%s b/%s\nsimilarity index 90%%\nrename from %s\nrename to %s\nindex 1111111..2222222 %s\n", previous, name, previous, name, mode(name))
		default:
			fmt.Fprintf(&diff, "diff --git a/%s b/%s\nindex 1111111..2222222 %s\n", name, name, mode(name))
		}
		diff.WriteString("@@ -1 +1 @@\n")
	}
	_, err := io.WriteString(w, diff.String())
	require.NoError(t, err)
}

// Publication follows repository registrations. Applicable work without a
// current result stays blocking, including before the planner stores a row.
func TestAggregateApplicableEnvironmentScope(t *testing.T) {
	for _, tc := range []struct {
		name         string
		served       []string
		databaseEnvs []string
		row          *storage.Check
		docs         bool
		blocked      string
	}{
		{name: "production only, planner pending", served: []string{"sandbox", "production"}, databaseEnvs: []string{"production"}, blocked: "production"},
		{name: "production only, plan succeeded", served: []string{"sandbox", "production"}, databaseEnvs: []string{"production"}, row: &storage.Check{HeadSHA: "abc123", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess}},
		{name: "production only, stale plan", served: []string{"sandbox", "production"}, databaseEnvs: []string{"production"}, row: &storage.Check{HeadSHA: "old", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess}, blocked: "production"},
		{name: "staging only, three required names", served: []string{"staging", "sandbox", "production"}, databaseEnvs: []string{"staging"}, blocked: "staging"},
		{name: "known database only on another publisher", served: []string{"sandbox", "production"}, databaseEnvs: []string{"staging"}},
		{name: "documentation", served: []string{"sandbox", "production"}, databaseEnvs: []string{"production"}, docs: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			environments := map[string]api.EnvironmentConfig{}
			for _, env := range tc.databaseEnvs {
				environments[env] = api.EnvironmentConfig{}
			}
			cfg := &api.ServerConfig{AllowedEnvironments: tc.served, Repos: map[string]api.RepoConfig{"octocat/hello-world": {}}, Databases: map[string]api.DatabaseConfig{"orders": {Type: "mysql", Environments: environments}}}
			store := &foldCheckStore{}
			if tc.row != nil {
				row := *tc.row
				row.DatabaseName = "orders"
				row.DatabaseType = "mysql"
				row.Environment = tc.databaseEnvs[0]
				store.byPR = []*storage.Check{&row}
			}
			h, mux, client := newFoldHandler(t, cfg, store)
			serveHeadSHA(t, mux, "abc123")
			paths := []string{"schemabot.yaml"}
			if tc.docs {
				paths = []string{"README.md"}
			}
			serveAggregateScopeInputs(t, mux, paths, "database: orders\ntype: mysql\n")
			serveCheckRunCreate(t, mux)
			_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
			require.NoError(t, err)
			expectedEnvironments := []string{}
			for _, env := range tc.served {
				for _, registered := range tc.databaseEnvs {
					if env == registered {
						expectedEnvironments = append(expectedEnvironments, env)
					}
				}
			}
			require.Len(t, store.upserted, len(expectedEnvironments))
			published := []string{}
			for _, check := range store.upserted {
				published = append(published, check.Environment)
			}
			assert.ElementsMatch(t, expectedEnvironments, published)
			for _, check := range store.upserted {
				assert.Equal(t, "abc123", check.HeadSHA)
				if check.Environment == tc.blocked {
					assert.Equal(t, checkStatusInProgress, check.Status)
					assert.Empty(t, check.Conclusion)
				} else {
					assert.Equal(t, checkStatusCompleted, check.Status)
					assert.Equal(t, checkConclusionSuccess, check.Conclusion)
					assert.False(t, check.HasChanges)
				}
			}
		})
	}
}

// refuseSchemaReadsOutsidePublication stands in for an installation whose quota
// is down to its reserve: it refuses every schema file, blob and tree read the
// way the reserve does, except reads made for a check publication.
type refuseSchemaReadsOutsidePublication struct {
	refused atomic.Int64
	// resetAt is the reset every refusal names. Zero names an hour from the
	// refusal.
	resetAt time.Time
	// lifted makes the transport send every read, as the reserve does once
	// the quota has reset.
	lifted atomic.Bool
}

func (rt *refuseSchemaReadsOutsidePublication) RoundTrip(req *http.Request) (*http.Response, error) {
	schemaRead := req.Method == http.MethodGet &&
		(strings.Contains(req.URL.Path, "/contents/") || strings.Contains(req.URL.Path, "/git/trees/") || strings.Contains(req.URL.Path, "/git/blobs/"))
	if schemaRead && !ghclient.CheckPublicationReads(req.Context()) && !rt.lifted.Load() {
		rt.refused.Add(1)
		resetAt := rt.resetAt
		if resetAt.IsZero() {
			resetAt = time.Now().Add(time.Hour)
		}
		return nil, &ghclient.QuotaReservedError{Operation: req.URL.Path, Remaining: 50, Reserve: 100, ResetAt: resetAt}
	}
	return http.DefaultTransport.RoundTrip(req)
}

// newQuotaReserveFoldHandler builds a fold handler for an environment-scoped
// deployment whose orders database does not pin its repositories, so
// resolving coverage reads the repository's configs, served at head abc123
// through refuseSchemaReadsOutsidePublication.
func newQuotaReserveFoldHandler(t *testing.T, store *foldCheckStore) (*Handler, *http.ServeMux, *ghclient.InstallationClient, *refuseSchemaReadsOutsidePublication) {
	t.Helper()
	cfg := &api.ServerConfig{
		AllowedEnvironments: []string{"sandbox", "production"},
		Repos:               map[string]api.RepoConfig{"octocat/hello-world": {}},
		Databases:           map[string]api.DatabaseConfig{"orders": {Type: "mysql", Environments: map[string]api.EnvironmentConfig{"production": {}}}},
	}
	plain, mux := setupGitHubServer(t)
	reserve := &refuseSchemaReadsOutsidePublication{}
	client := newGitHubClient(t, gh.WithTransport(reserve), gh.WithURLs(new(plain.BaseURL()), nil))
	installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
	h := &Handler{
		service:   api.New(&foldStorage{checks: store}, cfg, nil, testLogger()),
		ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:    testLogger(),
	}
	serveHeadSHA(t, mux, "abc123")
	serveAggregateScopeInputs(t, mux, []string{"schemabot.yaml"}, "database: orders\ntype: mysql\n")

	_, err := installClient.FetchFileContent(t.Context(), "octocat/hello-world", "schemabot.yaml", "abc123")
	require.ErrorIs(t, err, ghclient.ErrGitHubQuotaReserved, "a plan's read of the same file is refused")
	reserve.refused.Store(0)
	return h, mux, installClient, reserve
}

// An environment-scoped deployment whose production plan has succeeded folds
// its aggregate while the installation's quota is down to its reserve. The
// fold reads the PR's trees and its schemabot.yaml to decide what the
// aggregate says, and those reads go out, so the aggregate is published as
// passing instead of failing on "coverage could not be verified".
func TestAggregateFoldPublishesAtTheQuotaReserve(t *testing.T) {
	store := &foldCheckStore{byPR: []*storage.Check{{
		DatabaseName: "orders", DatabaseType: "mysql", Environment: "production",
		HeadSHA: "abc123", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess,
	}}}
	h, mux, client, reserve := newQuotaReserveFoldHandler(t, store)
	serveCheckRunCreate(t, mux)

	_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.NoError(t, err)
	assert.Zero(t, reserve.refused.Load(), "the fold's reads are sent at the reserve")
	require.Len(t, store.upserted, 1)
	assert.Equal(t, "production", store.upserted[0].Environment)
	assert.Equal(t, checkStatusCompleted, store.upserted[0].Status)
	assert.Equal(t, checkConclusionSuccess, store.upserted[0].Conclusion)
}

// A merge-queue head gets its passing aggregate while the installation's quota
// is down to its reserve, whether the merge_group webhook posts it or an
// operator backfills it: the config reads that decide which environments it
// covers go out, so the queue entry is not left waiting on a required check.
func TestMergeGroupPublishesAtTheQuotaReserve(t *testing.T) {
	for name, post := range map[string]func(h *Handler, ctx context.Context, client *ghclient.InstallationClient) error{
		"merge_group webhook": func(h *Handler, ctx context.Context, client *ghclient.InstallationClient) error {
			return h.postPassingAggregateChecks(ctx, client, "octocat/hello-world", "abc123", mergeGroupCheckContent())
		},
		"checks backfill": func(h *Handler, ctx context.Context, client *ghclient.InstallationClient) error {
			head := backfillGroupHead
			head.HeadSHA = "abc123"
			_, err := h.postMissingMergeQueueChecks(ctx, client, mergeGroupOfQueueHead("octocat/hello-world", head), api.MergeQueueCheckScope{})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			h, mux, client, reserve := newQuotaReserveFoldHandler(t, &foldCheckStore{byPR: []*storage.Check{
				storedAggregate("production", checkStatusCompleted, checkConclusionSuccess),
				storedDatabaseRow("production", checkStatusCompleted, checkConclusionSuccess),
			}})
			serveTrustedCheckRuns(t, mux, "octocat/hello-world", "abc123")
			var names []string
			mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
				var opts ghclient.CheckRunOptions
				require.NoError(t, json.NewDecoder(r.Body).Decode(&opts))
				names = append(names, opts.Name)
				w.WriteHeader(http.StatusCreated)
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 555}))
			})

			require.NoError(t, post(h, t.Context(), client))
			assert.Zero(t, reserve.refused.Load(), "the coverage reads are sent at the reserve")
			assert.Equal(t, []string{"SchemaBot (production)"}, names)
		})
	}
}

// Participant path selection and environment coverage are independent: a
// production-only participant never contributes a sandbox read, while a selected
// sandbox participant with no result holds the sandbox aggregate open.
func TestAggregateParticipantEnvironmentScope(t *testing.T) {
	for _, tc := range []struct {
		name, path         string
		wantSandboxBlocked bool
	}{
		{name: "production participant only", path: "services/a/README.md"},
		{name: "sandbox participant selected", path: "services/b/README.md", wantSandboxBlocked: true},
		{name: "neither selected", path: "README.md"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &api.ServerConfig{AllowedEnvironments: []string{"sandbox", "production"}, EnvironmentOrder: []string{"sandbox", "production"}, Repos: map[string]api.RepoConfig{"octocat/hello-world": {Aggregate: &api.AggregateConfig{Role: api.AggregateRoleLeader, ExpectedTenants: []api.ExpectedTenant{
				{Tenant: "a", Paths: []string{"services/a"}, CheckName: "SchemaBot A", Environments: []string{"production"}},
				{Tenant: "b", Paths: []string{"services/b"}, CheckName: "SchemaBot B", Environments: []string{"sandbox", "production"}},
			}}}}}
			store := &foldCheckStore{}
			h, mux, client := newFoldHandler(t, cfg, store)
			serveHeadSHA(t, mux, "abc123")
			serveAggregateScopeInputs(t, mux, []string{tc.path}, "")
			reads := []string{}
			mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, req *http.Request) {
				reads = append(reads, req.URL.Query().Get("check_name"))
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"total_count": 0, "check_runs": []any{}}))
			})
			serveCheckRunCreate(t, mux)
			_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
			require.NoError(t, err)
			require.Len(t, store.upserted, 2)
			assert.NotContains(t, reads, "SchemaBot A (sandbox)")
			if tc.wantSandboxBlocked {
				assert.Contains(t, reads, "SchemaBot B (sandbox)")
				assert.Equal(t, checkStatusInProgress, store.upserted[0].Status)
			} else {
				assert.Equal(t, checkConclusionSuccess, store.upserted[0].Conclusion)
			}
		})
	}
}

func TestAggregateParticipantOrderAllowsLocalOverrides(t *testing.T) {
	for _, otherEnvironment := range []string{"production", "canary"} {
		t.Run("unselected participant covers "+otherEnvironment, func(t *testing.T) {
			cfg := &api.ServerConfig{
				AllowedEnvironments: []string{"canary", "production"},
				EnvironmentOrder:    []string{"production"},
				Databases: map[string]api.DatabaseConfig{"orders": {
					Type: "mysql", AllowedRepos: []string{"octocat/hello-world"}, AllowedDirs: []string{"services/local"},
					EnvironmentOrder: []string{"canary", "production"},
					Environments: map[string]api.EnvironmentConfig{
						"canary": {DSN: "root@tcp(localhost:3306)/orders"}, "production": {DSN: "root@tcp(localhost:3307)/orders"},
					},
				}},
				Repos: map[string]api.RepoConfig{"octocat/hello-world": {Aggregate: &api.AggregateConfig{
					Role: api.AggregateRoleLeader,
					ExpectedTenants: []api.ExpectedTenant{
						{Tenant: "remote", Paths: []string{"services/remote"}, CheckName: "SchemaBot Remote", Environments: []string{"production"}},
						{Tenant: "other", Paths: []string{"services/other"}, CheckName: "SchemaBot Other", Environments: []string{otherEnvironment}},
					},
				}}},
			}
			require.NoError(t, cfg.Validate())
			store := &foldCheckStore{}
			h, mux, client := newFoldHandler(t, cfg, store)
			serveHeadSHA(t, mux, "abc123")
			serveAggregateScopeInputs(t, mux, []string{"services/remote/README.md"}, "")
			mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, r *http.Request) {
				name := r.URL.Query().Get("check_name")
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"total_count": 1, "check_runs": []map[string]any{{
					"id": 1, "name": name, "head_sha": "abc123", "status": checkStatusCompleted, "conclusion": checkConclusionSuccess,
					"app": map[string]any{"slug": "schemabot"},
				}}}))
			})
			serveCheckRunCreate(t, mux)
			_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
			require.NoError(t, err)
			require.Len(t, store.upserted, 2)
			for _, check := range store.upserted {
				assert.Equal(t, checkConclusionSuccess, check.Conclusion)
			}
		})
	}
}

func TestAggregateScopeKeepsRetainedBlockers(t *testing.T) {
	for _, tc := range []struct {
		name             string
		store            *foldCheckStore
		discoveryFailure bool
		wantError        bool
	}{
		{name: "stored apply blocker", store: &foldCheckStore{byPR: []*storage.Check{{Environment: "sandbox", DatabaseType: "mysql", DatabaseName: "orders", ApplyID: 42, Status: checkStatusInProgress}}}},
		{name: "aggregate guard blocker", store: &foldCheckStore{get: &storage.Check{BlockingReason: "config_discovery_failed"}}},
		{name: "state read failed", store: &foldCheckStore{byPRErr: assert.AnError}, wantError: true},
		{name: "discovery failed", store: &foldCheckStore{}, discoveryFailure: true, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &api.ServerConfig{AllowedEnvironments: []string{"sandbox"}, Repos: map[string]api.RepoConfig{"octocat/hello-world": {}}}
			h, mux, client := newFoldHandler(t, cfg, tc.store)
			serveHeadSHA(t, mux, "abc123")
			if tc.discoveryFailure {
				mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "unavailable", http.StatusForbidden) })
			} else {
				serveAggregateScopeInputs(t, mux, []string{"README.md"}, "")
			}
			serveCheckRunCreate(t, mux)
			_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
			if tc.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			for _, check := range tc.store.upserted {
				assert.NotEqual(t, checkConclusionSuccess, check.Conclusion)
			}
		})
	}
}

func TestAggregateScopePendingDatabaseResults(t *testing.T) {
	scope := &aggregatePRScope{local: []*storage.Check{
		{Environment: "production", DatabaseType: "mysql", DatabaseName: "orders"},
		{Environment: "production", DatabaseType: "mysql", DatabaseName: "payments"},
	}}
	checks := scope.withPendingChecks([]*storage.Check{{Environment: "production", DatabaseType: "mysql", DatabaseName: "orders", HeadSHA: "abc123", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess}}, "octocat/hello-world", 1, "abc123")
	require.Len(t, checks, 2)
	assert.Equal(t, "payments", checks[1].DatabaseName)
	conclusion, status := computeAggregate(checks, nil)
	assert.Empty(t, conclusion)
	assert.Equal(t, checkStatusInProgress, status)
}

func TestParticipantSelectedPathsWithoutSchemaWork(t *testing.T) {
	cfg := &api.ServerConfig{AllowedEnvironments: []string{"sandbox"}, Repos: map[string]api.RepoConfig{"octocat/hello-world": {Aggregate: &api.AggregateConfig{Role: api.AggregateRoleParticipant}}}, Databases: map[string]api.DatabaseConfig{"orders": {Type: "mysql", AllowedRepos: []string{"octocat/hello-world"}, AllowedDirs: []string{"services/a"}, Environments: map[string]api.EnvironmentConfig{"sandbox": {}}}}}
	for _, path := range []string{"services/a/README.md", "README.md"} {
		t.Run(path, func(t *testing.T) {
			store := &foldCheckStore{}
			h, mux, client := newFoldHandler(t, cfg, store)
			serveHeadSHA(t, mux, "abc123")
			serveAggregateScopeInputs(t, mux, []string{path}, "")
			serveCheckRunCreate(t, mux)
			_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
			require.NoError(t, err)
			if strings.HasPrefix(path, "services/a/") {
				require.Len(t, store.upserted, 1)
				assert.Equal(t, checkConclusionSuccess, store.upserted[0].Conclusion)
			} else {
				assert.Empty(t, store.upserted)
			}
		})
	}
}

// A changed or unreadable PR stops publication for the inputs the fold read.
// A new fold can publish once it verifies an eligible target.
func TestAggregateScopeRejectsMovingPR(t *testing.T) {
	tests := []struct {
		change       string
		wantErr      bool
		wantFollowUp aggregateFoldFollowUp
	}{
		{change: "head", wantFollowUp: aggregateFoldScheduleRefold},
		{change: "eligible base", wantErr: true, wantFollowUp: aggregateFoldScheduleParticipantRefold},
		{change: "excluded base", wantErr: true, wantFollowUp: aggregateFoldScheduleParticipantRefold},
		{change: "unreadable", wantErr: true, wantFollowUp: aggregateFoldScheduleParticipantRefold},
	}
	for _, tt := range tests {
		t.Run(tt.change, func(t *testing.T) {
			store := &foldCheckStore{}
			cfg := &api.ServerConfig{SkipUnrequiredBranches: true, AllowedEnvironments: []string{"sandbox"}, Repos: map[string]api.RepoConfig{"octocat/hello-world": {}}}
			h, mux, client := newFoldHandler(t, cfg, store)
			reads := 0
			mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
				reads++
				head, base := "abc123", "main"
				if reads >= 2 {
					switch tt.change {
					case "head":
						head = "newsha"
					case "eligible base":
						base = "release"
					case "excluded base":
						base = "parent"
					case "unreadable":
						http.Error(w, "denied", http.StatusForbidden)
						return
					}
				}
				require.NoError(t, json.NewEncoder(w).Encode(gh.PullRequest{
					AuthorAssociation: new("MEMBER"),
					Head:              &gh.PullRequestBranch{SHA: new(head)},
					Base:              &gh.PullRequestBranch{Ref: new(base), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
				}))
			})
			serveAggregateScopeInputs(t, mux, []string{"README.md"}, "")
			serveUnrequiredTarget(t, mux)
			mux.HandleFunc("GET /repos/octocat/hello-world/rules/branches/release", func(w http.ResponseWriter, _ *http.Request) {
				_, err := fmt.Fprint(w, `[{"type":"required_status_checks","parameters":{"required_status_checks":[{"context":"SchemaBot (sandbox)"}]}}]`)
				require.NoError(t, err)
			})
			mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/release", func(w http.ResponseWriter, _ *http.Request) {
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
					"ref": "refs/heads/release", "object": map[string]string{"sha": "def456"},
				}))
			})
			conclusions := make(chan string, 4)
			mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
				var body gh.CreateCheckRunOptions
				require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				conclusions <- body.GetConclusion()
				w.WriteHeader(http.StatusCreated)
				require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 555}))
			})

			followUp, err := h.updateAggregateCheckOnce(ghclient.WithPRInfoCache(t.Context()), client, "octocat/hello-world", 1, "abc123")
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tt.wantFollowUp, followUp)
			assert.Empty(t, conclusions)
			assert.Empty(t, store.upserted)

			switch tt.change {
			case "eligible base":
				_, err = h.updateAggregateCheckOnce(ghclient.WithPRInfoCache(t.Context()), client, "octocat/hello-world", 1, "abc123")
				require.NoError(t, err)
				require.Len(t, conclusions, 1)
				assert.Equal(t, checkConclusionSuccess, <-conclusions)
			case "excluded base":
				followUp, err = h.updateAggregateCheckOnce(ghclient.WithPRInfoCache(t.Context()), client, "octocat/hello-world", 1, "abc123")
				require.NoError(t, err)
				assert.Equal(t, aggregateFoldNoFollowUp, followUp)
				assert.Empty(t, conclusions)
				assert.Empty(t, store.upserted)
			}
		})
	}
}

// Successful discovery cannot attribute a changed config to no owner merely
// because the leader's registry lacks the database.
func TestAggregateScopeRejectsUnknownOwnership(t *testing.T) {
	store := &foldCheckStore{}
	cfg := &api.ServerConfig{AllowedEnvironments: []string{"sandbox", "production"}, EnvironmentOrder: []string{"sandbox", "production"}, Repos: map[string]api.RepoConfig{"octocat/hello-world": {Aggregate: &api.AggregateConfig{
		Role:            api.AggregateRoleLeader,
		ExpectedTenants: []api.ExpectedTenant{{Tenant: "b", Paths: []string{"services/b"}, CheckName: "SchemaBot B", Environments: []string{"production"}}},
	}}}}
	h, mux, client := newFoldHandler(t, cfg, store)
	serveHeadSHA(t, mux, "abc123")
	serveAggregateScopeInputs(t, mux, []string{"schemabot.yaml"}, "database: unknown\ntype: mysql\n")
	serveCheckRunCreate(t, mux)
	_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.ErrorContains(t, err, "cannot resolve ownership")
	for _, check := range store.upserted {
		assert.NotEqual(t, checkConclusionSuccess, check.Conclusion)
	}
}
