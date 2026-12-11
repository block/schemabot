package webhook

import (
	"encoding/base64"
	"encoding/json"
	"errors"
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

// passingUnscopedAggregateRow is the stored passing aggregate for head abc123,
// as a fold that passed before the PR's per-database rows were removed left it.
func passingUnscopedAggregateRow() *storage.Check {
	return &storage.Check{
		Repository: "octocat/hello-world", PullRequest: 1, HeadSHA: "abc123",
		Environment: aggregateSentinel, DatabaseType: aggregateSentinel, DatabaseName: aggregateSentinel,
		Status: checkStatusCompleted, Conclusion: checkConclusionSuccess,
	}
}

// requireBlockingUnscopedAggregate asserts the fold published one unscoped
// aggregate that blocks as pending.
func requireBlockingUnscopedAggregate(t *testing.T, store *foldCheckStore, msg string) {
	t.Helper()
	require.Len(t, store.upserted, 1)
	assert.Equal(t, aggregateSentinel, store.upserted[0].Environment)
	assert.Equal(t, checkStatusInProgress, store.upserted[0].Status, msg)
	assert.Empty(t, store.upserted[0].Conclusion)
}

// An unscoped leader whose PR has no stored per-database rows, such as after
// they were removed on close, would settle its earlier passing aggregate as
// having no proposed work. The head still changes orders and payments, so the
// leader publishes the aggregate as blocking on both instead.
func TestUnscopedLeaderWithNoStoredRowsBlocksOnExpectedResults(t *testing.T) {
	cfg := unscopedTwoDatabaseConfig()
	cfg.Repos["octocat/hello-world"] = api.RepoConfig{Aggregate: &api.AggregateConfig{
		Role:            api.AggregateRoleLeader,
		ExpectedTenants: []api.ExpectedTenant{{Tenant: "tenant-b", Paths: []string{"tenant-b/schema"}, CheckName: "SchemaBot Tenant B"}},
	}}
	store := &foldCheckStore{byPR: []*storage.Check{passingUnscopedAggregateRow()}}
	h, mux, client := newFoldHandler(t, cfg, store)
	serveHeadSHA(t, mux, "abc123")
	serveUnscopedPRInputs(t, mux, twoDatabasePRPaths, twoDatabasePRConfigs)
	serveCheckRunCreate(t, mux)

	_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.NoError(t, err)

	requireBlockingUnscopedAggregate(t, store, "orders and payments have no stored result, so the earlier pass is replaced by a block")
}

// A re-fold after an earlier fold blocked reads the rows as they are now.
// Only orders has a passing result, so a re-fold that published from the rows
// alone would pass; it proves which databases the head expects a result from
// first and keeps blocking on payments.
func TestUnscopedAggregateRefoldProvesScopeBeforePassing(t *testing.T) {
	store := &foldCheckStore{byPR: []*storage.Check{passingProductionRow("orders")}}
	h, mux, client := newFoldHandler(t, unscopedTwoDatabaseConfig(), store)
	serveHeadSHA(t, mux, "abc123")
	serveUnscopedPRInputs(t, mux, twoDatabasePRPaths, twoDatabasePRConfigs)
	serveCheckRunCreate(t, mux)

	repo := "octocat/hello-world"
	err := h.refoldAggregateFromCurrentState(t.Context(), client, repo, 1, "abc123", nil, h.aggregateCheckNameForRepo(repo), aggregateSentinel)
	require.NoError(t, err)

	requireBlockingUnscopedAggregate(t, store, "payments has no stored result, so the re-fold keeps blocking")
}

// Scope discovery takes several GitHub reads. When the payments plan stores a
// result that needs review while discovery runs, the fold publishes that
// result rather than the earlier snapshot in which both databases passed.
func TestUnscopedAggregateFoldsAResultStoredDuringDiscovery(t *testing.T) {
	needsReview := passingProductionRow("payments")
	needsReview.Conclusion = checkConclusionActionRequired
	needsReview.HasChanges = true
	var listings *atomic.Int64
	store := &foldCheckStore{rows: func() []*storage.Check {
		if listings != nil && listings.Load() > 0 {
			return []*storage.Check{passingProductionRow("orders"), needsReview}
		}
		return []*storage.Check{passingProductionRow("orders"), passingProductionRow("payments")}
	}}
	h, mux, client := newFoldHandler(t, unscopedTwoDatabaseConfig(), store)
	serveHeadSHA(t, mux, "abc123")
	listings = serveUnscopedPRInputs(t, mux, twoDatabasePRPaths, twoDatabasePRConfigs)
	serveCheckRunCreate(t, mux)

	_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.NoError(t, err)

	require.Len(t, store.upserted, 1)
	assert.Equal(t, checkStatusCompleted, store.upserted[0].Status)
	assert.Equal(t, checkConclusionActionRequired, store.upserted[0].Conclusion, "the payments result stored during discovery blocks the aggregate")
}

// With no stored per-database rows and a guard block holding the aggregate,
// the fold could not publish over the block, so it stays silent without
// reading which files the PR changes.
func TestUnscopedAggregateHeldByGuardBlockSkipsScopeDiscovery(t *testing.T) {
	held := passingUnscopedAggregateRow()
	held.Status, held.Conclusion = checkStatusCompleted, checkConclusionFailure
	held.BlockingReason = "config discovery failed"
	store := &foldCheckStore{get: held}
	h, mux, client := newFoldHandler(t, unscopedTwoDatabaseConfig(), store)
	serveHeadSHA(t, mux, "abc123")
	listings := serveUnscopedPRInputs(t, mux, twoDatabasePRPaths, twoDatabasePRConfigs)

	followUp, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.NoError(t, err)

	assert.Equal(t, aggregateFoldNoFollowUp, followUp)
	assert.Zero(t, listings.Load(), "a held aggregate does not read the PR's files")
	assert.Empty(t, store.upserted)
}

// When the stored aggregate cannot be read, the fold cannot tell whether a
// guard block holds it, so it publishes nothing and schedules a re-fold.
func TestUnscopedAggregateWithUnreadableGuardPublishesNothing(t *testing.T) {
	store := &foldCheckStore{getErr: errors.New("storage unavailable")}
	h, mux, client := newFoldHandler(t, unscopedTwoDatabaseConfig(), store)
	serveHeadSHA(t, mux, "abc123")
	listings := serveUnscopedPRInputs(t, mux, twoDatabasePRPaths, twoDatabasePRConfigs)

	followUp, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.ErrorContains(t, err, "storage unavailable")

	assert.Equal(t, aggregateFoldScheduleParticipantRefold, followUp)
	assert.Zero(t, listings.Load())
	assert.Empty(t, store.upserted)
}

// An unscoped leader about to pass finds that the PR also changes billing,
// which neither this deployment nor a declared participant manages. Nobody is
// known to plan billing, so the leader cannot prove its result is not missing
// and fails the aggregate instead of passing on orders and payments.
func TestUnscopedLeaderFailsOnADatabaseNoDeploymentOwns(t *testing.T) {
	cfg := unscopedTwoDatabaseConfig()
	cfg.Repos["octocat/hello-world"] = api.RepoConfig{Aggregate: &api.AggregateConfig{
		Role:            api.AggregateRoleLeader,
		ExpectedTenants: []api.ExpectedTenant{{Tenant: "tenant-b", Paths: []string{"tenant-b/schema"}, CheckName: "SchemaBot Tenant B"}},
	}}
	paths := append([]string{"billing/schemabot.yaml", "billing/invoices.sql"}, twoDatabasePRPaths...)
	configs := map[string]string{"billing/schemabot.yaml": "database: billing\ntype: mysql\n"}
	maps.Copy(configs, twoDatabasePRConfigs)
	store := &foldCheckStore{byPR: []*storage.Check{passingProductionRow("orders"), passingProductionRow("payments")}}
	h, mux, client := newFoldHandler(t, cfg, store)
	serveHeadSHA(t, mux, "abc123")
	serveUnscopedPRInputs(t, mux, paths, configs)
	serveCheckRunCreate(t, mux)

	_, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.ErrorContains(t, err, `cannot resolve ownership for database "billing"`)

	require.NotEmpty(t, store.upserted)
	for _, check := range store.upserted {
		assert.Equal(t, checkConclusionFailure, check.Conclusion, "an unowned database fails the aggregate")
	}
}

// A push that lands while the fold proves its scope makes the proof stale.
// The fold publishes nothing for the old head and schedules a re-fold, which
// reads the new head.
func TestUnscopedAggregateStopsWhenHeadMovesDuringDiscovery(t *testing.T) {
	store := &foldCheckStore{byPR: []*storage.Check{passingProductionRow("orders"), passingProductionRow("payments")}}
	h, mux, client := newFoldHandler(t, unscopedTwoDatabaseConfig(), store)
	var listings *atomic.Int64
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		head := "abc123"
		if listings != nil && listings.Load() > 0 {
			head = "def999"
		}
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"head": map[string]any{"sha": head, "ref": "feature-branch"},
			"base": map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user": map[string]any{"login": "testuser"},
		}))
	})
	listings = serveUnscopedPRInputs(t, mux, twoDatabasePRPaths, twoDatabasePRConfigs)
	serveCheckRunCreate(t, mux)

	followUp, err := h.updateAggregateCheckOnce(t.Context(), client, "octocat/hello-world", 1, "abc123")
	require.NoError(t, err)

	assert.Equal(t, aggregateFoldScheduleRefold, followUp)
	assert.Positive(t, listings.Load(), "the fold reached scope discovery")
	assert.Empty(t, store.upserted, "nothing is published for the superseded head")
}
