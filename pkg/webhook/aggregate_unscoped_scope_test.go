package webhook

import (
	"encoding/base64"
	"encoding/json"
	"maps"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// serveUnscopedPRInputs serves a PR whose changed files are paths, each
// present at head abc123 and absent from the default branch tip, so the
// comparison against the default branch reads every path as the PR's own
// proposal. configs maps a changed schemabot.yaml path to its content. It
// returns the number of times the PR's files were listed.
func serveUnscopedPRInputs(t *testing.T, mux *http.ServeMux, paths []string, configs map[string]string) *atomic.Int64 {
	t.Helper()
	const defaultTip, subtreePrefix = "default-tip", "tree~"
	var listings atomic.Int64
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		listings.Add(1)
		files := make([]map[string]string, 0, len(paths))
		for _, p := range paths {
			files = append(files, map[string]string{"filename": p, "status": "modified"})
		}
		require.NoError(t, json.NewEncoder(w).Encode(files))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]string{"default_branch": "main"}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"object": map[string]string{"sha": defaultTip}}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/compare/{range}", func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.Header.Get("Accept"), "diff") {
			writeRegularFilesDiff(t, w, paths)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"merge_base_commit": map[string]string{"sha": "merge-base"}}))
	})
	// A commit SHA serves the root level; a subtree SHA names its directory.
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/", func(w http.ResponseWriter, req *http.Request) {
		treeSHA := strings.TrimPrefix(req.URL.Path, "/repos/octocat/hello-world/git/trees/")
		entries := []map[string]string{}
		seen := map[string]bool{}
		if treeSHA != defaultTip {
			dir := ""
			if subtree, isSubtree := strings.CutPrefix(treeSHA, subtreePrefix); isSubtree {
				dir = strings.ReplaceAll(subtree, "~", "/")
			}
			for _, p := range paths {
				rest := p
				if dir != "" {
					var under bool
					rest, under = strings.CutPrefix(p, dir+"/")
					if !under {
						continue
					}
				}
				segment, _, isDir := strings.Cut(rest, "/")
				if seen[segment] {
					continue
				}
				seen[segment] = true
				if isDir {
					entries = append(entries, map[string]string{"path": segment, "type": "tree", "sha": subtreePrefix + strings.ReplaceAll(strings.TrimPrefix(dir+"/"+segment, "/"), "/", "~")})
				} else {
					entries = append(entries, map[string]string{"path": segment, "type": "blob", "sha": "head-file"})
				}
			}
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{"tree": entries, "truncated": false}))
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/contents/{path...}", func(w http.ResponseWriter, req *http.Request) {
		content, ok := configs[req.PathValue("path")]
		if !ok {
			http.NotFound(w, req)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]string{
			"type": "file", "encoding": "base64", "content": base64.StdEncoding.EncodeToString([]byte(content)),
		}))
	})
	return &listings
}

// unscopedTwoDatabaseConfig is a deployment with no allowed_environments that
// manages orders and payments in production.
func unscopedTwoDatabaseConfig() *api.ServerConfig {
	production := map[string]api.EnvironmentConfig{"production": {}}
	return &api.ServerConfig{
		Repos: map[string]api.RepoConfig{"octocat/hello-world": {}},
		Databases: map[string]api.DatabaseConfig{
			"orders":   {Type: "mysql", Environments: production},
			"payments": {Type: "mysql", Environments: production},
		},
	}
}

// passingProductionRow is a stored passing plan result for database on head
// abc123.
func passingProductionRow(database string) *storage.Check {
	return &storage.Check{
		Repository: "octocat/hello-world", PullRequest: 1, HeadSHA: "abc123",
		Environment: "production", DatabaseType: "mysql", DatabaseName: database,
		Status: checkStatusCompleted, Conclusion: checkConclusionSuccess,
	}
}

var twoDatabasePRPaths = []string{"orders/schemabot.yaml", "orders/users.sql", "payments/schemabot.yaml", "payments/accounts.sql"}

var twoDatabasePRConfigs = map[string]string{
	"orders/schemabot.yaml":   "database: orders\ntype: mysql\n",
	"payments/schemabot.yaml": "database: payments\ntype: mysql\n",
}

// A deployment with no allowed_environments folds one aggregate for a PR that
// changes the schema of orders and payments. Only orders has a stored result:
// the payments plan row is missing, as it is after the PR's rows were deleted
// on close and the reopened PR's plan of payments has not stored a result.
// The aggregate must keep blocking until payments has a result on the head,
// never pass on the orders result alone. With neither result stored, the
// aggregate is published as blocking rather than left unpublished.
func TestUnscopedAggregateBlocksOnMissingDatabaseResult(t *testing.T) {
	for name, stored := range map[string][]*storage.Check{
		"payments result missing": {passingProductionRow("orders")},
		"every result missing":    nil,
	} {
		t.Run(name, func(t *testing.T) {
			store := &foldCheckStore{byPR: stored}
			h, mux, client := newFoldHandler(t, unscopedTwoDatabaseConfig(), store)
			serveHeadSHA(t, mux, "abc123")
			serveUnscopedPRInputs(t, mux, twoDatabasePRPaths, twoDatabasePRConfigs)
			serveCheckRunCreate(t, mux)

			_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
			require.NoError(t, err)

			require.Len(t, store.upserted, 1)
			aggregate := store.upserted[0]
			assert.Equal(t, aggregateSentinel, aggregate.Environment)
			assert.Equal(t, "abc123", aggregate.HeadSHA)
			assert.Equal(t, checkStatusInProgress, aggregate.Status, "a database the PR changes with no stored result keeps the aggregate blocking")
			assert.Empty(t, aggregate.Conclusion)
		})
	}
}

// The same PR passes once every database it changes has a passing result on
// the head: verifying which databases the head expects adds nothing for a
// database that already has its result.
func TestUnscopedAggregatePassesWhenEveryDatabaseHasAResult(t *testing.T) {
	store := &foldCheckStore{byPR: []*storage.Check{passingProductionRow("orders"), passingProductionRow("payments")}}
	h, mux, client := newFoldHandler(t, unscopedTwoDatabaseConfig(), store)
	serveHeadSHA(t, mux, "abc123")
	serveUnscopedPRInputs(t, mux, twoDatabasePRPaths, twoDatabasePRConfigs)
	serveCheckRunCreate(t, mux)

	followUp, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.NoError(t, err)
	assert.Equal(t, aggregateFoldClearParticipantRefoldBudget, followUp)

	require.Len(t, store.upserted, 1)
	aggregate := store.upserted[0]
	assert.Equal(t, aggregateSentinel, aggregate.Environment)
	assert.Equal(t, checkStatusCompleted, aggregate.Status)
	assert.Equal(t, checkConclusionSuccess, aggregate.Conclusion)
}

// On a repository whose databases are split across deployments, a PR also
// changes the schema of billing, which another deployment registers. This
// deployment expects no result for billing, so its aggregate passes on the
// results of the databases it manages and leaves billing to its owner.
func TestUnscopedAggregateExpectsNoResultForAnotherDeploymentsDatabase(t *testing.T) {
	cfg := unscopedTwoDatabaseConfig()
	cfg.Repos["octocat/hello-world"] = api.RepoConfig{Aggregate: &api.AggregateConfig{Role: api.AggregateRoleParticipant}}
	paths := append([]string{"billing/schemabot.yaml", "billing/invoices.sql"}, twoDatabasePRPaths...)
	configs := map[string]string{"billing/schemabot.yaml": "database: billing\ntype: mysql\n"}
	maps.Copy(configs, twoDatabasePRConfigs)
	store := &foldCheckStore{byPR: []*storage.Check{passingProductionRow("orders"), passingProductionRow("payments")}}
	h, mux, client := newFoldHandler(t, cfg, store)
	serveHeadSHA(t, mux, "abc123")
	serveUnscopedPRInputs(t, mux, paths, configs)
	serveCheckRunCreate(t, mux)

	_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.NoError(t, err)

	require.Len(t, store.upserted, 1)
	aggregate := store.upserted[0]
	assert.Equal(t, checkStatusCompleted, aggregate.Status)
	assert.Equal(t, checkConclusionSuccess, aggregate.Conclusion, "billing belongs to another deployment, so no pending result is expected for it here")
}

// When the fold cannot read which files the PR changes, it cannot tell which
// databases the head expects a result from. The stored orders result alone
// must not pass the aggregate: it fails and the fold schedules a re-fold.
func TestUnscopedAggregateFailsWhenScopeDiscoveryFails(t *testing.T) {
	store := &foldCheckStore{byPR: []*storage.Check{passingProductionRow("orders")}}
	h, mux, client := newFoldHandler(t, unscopedTwoDatabaseConfig(), store)
	serveHeadSHA(t, mux, "abc123")
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "unavailable", http.StatusForbidden)
	})
	serveCheckRunCreate(t, mux)

	followUp, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.ErrorContains(t, err, "list files for aggregate scope")
	assert.Equal(t, aggregateFoldScheduleParticipantRefold, followUp)

	require.NotEmpty(t, store.upserted, "the failing aggregate is published so a passing Check Run on the head cannot stand")
	for _, check := range store.upserted {
		assert.Equal(t, aggregateSentinel, check.Environment)
		assert.Equal(t, checkStatusCompleted, check.Status)
		assert.Equal(t, checkConclusionFailure, check.Conclusion)
	}
}

// A fold that blocks on its stored results publishes the block without
// reading which files the PR changes: only a fold about to pass has to prove
// that no expected result is missing, so a blocking fold costs no extra
// GitHub requests.
func TestUnscopedBlockingAggregateSkipsScopeDiscovery(t *testing.T) {
	pending := passingProductionRow("payments")
	pending.Conclusion = checkConclusionActionRequired
	pending.HasChanges = true
	store := &foldCheckStore{byPR: []*storage.Check{passingProductionRow("orders"), pending}}
	h, mux, client := newFoldHandler(t, unscopedTwoDatabaseConfig(), store)
	serveHeadSHA(t, mux, "abc123")
	var listings atomic.Int64
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		listings.Add(1)
		http.Error(w, "the blocking fold must not list files", http.StatusInternalServerError)
	})
	serveCheckRunCreate(t, mux)

	_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.NoError(t, err)

	assert.Zero(t, listings.Load(), "a blocking fold does not read the PR's files")
	require.Len(t, store.upserted, 1)
	assert.Equal(t, checkStatusCompleted, store.upserted[0].Status)
	assert.Equal(t, checkConclusionActionRequired, store.upserted[0].Conclusion)
}

// An unscoped aggregate leader reads the PR's files once to select its
// participants. When its own orders result would pass the aggregate, the
// proof that no expected result is missing reuses those files rather than
// listing them again, and still finds the missing payments result.
func TestUnscopedLeaderProvesPassWithTheFilesItAlreadyRead(t *testing.T) {
	cfg := unscopedTwoDatabaseConfig()
	cfg.Repos["octocat/hello-world"] = api.RepoConfig{Aggregate: &api.AggregateConfig{
		Role:            api.AggregateRoleLeader,
		ExpectedTenants: []api.ExpectedTenant{{Tenant: "tenant-b", Paths: []string{"tenant-b/schema"}, CheckName: "SchemaBot Tenant B"}},
	}}
	store := &foldCheckStore{byPR: []*storage.Check{passingProductionRow("orders")}}
	h, mux, client := newFoldHandler(t, cfg, store)
	serveHeadSHA(t, mux, "abc123")
	listings := serveUnscopedPRInputs(t, mux, twoDatabasePRPaths, twoDatabasePRConfigs)
	serveCheckRunCreate(t, mux)

	_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.NoError(t, err)

	assert.Equal(t, int64(1), listings.Load(), "the leader lists the PR's files once")
	require.Len(t, store.upserted, 1)
	assert.Equal(t, checkStatusInProgress, store.upserted[0].Status, "payments has no stored result, so the aggregate keeps blocking")
	assert.Empty(t, store.upserted[0].Conclusion)
}
