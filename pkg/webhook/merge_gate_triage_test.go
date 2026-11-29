package webhook

import (
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// prKey builds the discovery key for one head of a PR.
func prKey(pr int, headSHA string) prPlanDiscoveryKey {
	return prPlanDiscoveryKey{repo: "octocat/hello-world", pr: pr, revision: prSchemaRevision{Head: headSHA}}
}

// The cache answers a PR head it has seen, misses a new head of the same PR
// (a push must be discovered again), and remembers nothing when nil.
func TestPRChangesCacheIsKeyedByHead(t *testing.T) {
	cache := newPRChangesCache()
	orders := newCheckDatabaseKey("orders", "mysql")
	first := prKey(7, "abc123")
	cache.put(first, prSchemaReach{databases: map[checkDatabaseKey]bool{orders: true}})

	reach, ok := cache.get(first)
	require.True(t, ok)
	assert.True(t, reach.databases[orders])
	assert.False(t, reach.databases[newCheckDatabaseKey("users", "mysql")])

	_, ok = cache.get(prKey(7, "def456"))
	assert.False(t, ok, "a new head of the same PR is not answered from the cache")

	var nilCache *prChangesCache
	nilCache.put(first, prSchemaReach{databases: map[checkDatabaseKey]bool{orders: true}})
	_, ok = nilCache.get(first)
	assert.False(t, ok)
}

// A cache that would grow past its bound starts over with only the newest
// head, so memory stays bounded and the cost is one more discovery per head.
func TestPRChangesCacheStartsOverWhenFull(t *testing.T) {
	cache := newPRChangesCache()
	for i := range maxCachedPRHeads {
		cache.put(prKey(i, "abc123"), prSchemaReach{})
	}
	newest := prKey(maxCachedPRHeads, "abc123")
	cache.put(newest, prSchemaReach{})

	_, ok := cache.get(newest)
	assert.True(t, ok)
	_, ok = cache.get(prKey(0, "abc123"))
	assert.False(t, ok)
	assert.Len(t, cache.byKey, 1)
}

// A remembered answer that discovery compared against the default branch is
// reused as is while the branch tip is the one it was compared against. Once
// the tip moves, it is carried to the new tip only for a PR on the default
// branch whose compared paths the move left alone; otherwise the PR is
// discovered again. A PR that changes no schema or config file depends on its
// own commits alone and is reused without resolving the tip.
func TestRememberedPRSchemaReachFollowsTheDefaultBranchTip(t *testing.T) {
	req := &storage.MergeGateRequest{ApplyIdentifier: "apply_tip", Environment: "staging", DatabaseType: "mysql", DatabaseName: "orders"}
	prInfo := &ghclient.PullRequestInfo{HeadSHA: "abc123"}
	pinned := func(tip string) *defaultTipMemo {
		tips := newDefaultTipMemo()
		tips.byRepo["octocat/hello-world"] = tip
		return tips
	}
	newHandler := func() *Handler {
		return &Handler{logger: slog.New(slog.DiscardHandler), mergeGatePRChanges: newPRChangesCache()}
	}

	t.Run("reused while the tip is unchanged", func(t *testing.T) {
		h := newHandler()
		h.mergeGatePRChanges.put(prKey(7, "abc123"), prSchemaReach{defaultTip: "tip-1"})
		_, ok, err := h.rememberedPRSchemaReach(t.Context(), nil, req, prKey(7, "abc123"), prInfo, pinned("tip-1"))
		require.NoError(t, err)
		assert.True(t, ok)
	})

	t.Run("discovered again once the tip moves under a PR that targets another branch", func(t *testing.T) {
		h := newHandler()
		h.mergeGatePRChanges.put(prKey(7, "abc123"), prSchemaReach{defaultTip: "tip-1", inputPaths: []string{"schema/orders/users.sql"}, carryable: true})
		stacked := &ghclient.PullRequestInfo{HeadSHA: "abc123", BaseRef: "feature-base", DefaultBranch: "main"}
		_, ok, err := h.rememberedPRSchemaReach(t.Context(), nil, req, prKey(7, "abc123"), stacked, pinned("tip-2"))
		require.NoError(t, err)
		assert.False(t, ok)
	})

	// Each move below is one the PR's remembered answer cannot be carried
	// across, so it is discovered again before any merge base is read.
	onMain := &ghclient.PullRequestInfo{HeadSHA: "abc123", BaseRef: "main", DefaultBranch: "main"}
	for name, move := range map[string]defaultBranchMove{
		"the move changed a path the discovery compared":     {paths: []string{"README.md", "schema/orders/users.sql"}},
		"the move changed a directory above a compared path": {paths: []string{"schema/orders"}},
		"the move changed a file below a compared path":      {paths: []string{"schema/orders/users.sql/v2.sql"}},
		"the move changed a schema symlink":                  {paths: []string{"schema/payments/current"}, symlinks: true},
		"the move could not be read":                         {err: errors.New("compare default branch tips tip-1...tip-2: not linear")},
	} {
		t.Run("discovered again when "+name, func(t *testing.T) {
			h := newHandler()
			h.mergeGatePRChanges.put(prKey(7, "abc123"), prSchemaReach{defaultTip: "tip-1", inputPaths: []string{"schema/orders/users.sql"}, carryable: true})
			tips := pinned("tip-2")
			read := &memoizedMove{}
			read.once.Do(func() { read.move = move })
			tips.moves[defaultBranchMoveKey{repo: "octocat/hello-world", from: "tip-1", to: "tip-2"}] = read
			_, ok, err := h.rememberedPRSchemaReach(t.Context(), nil, req, prKey(7, "abc123"), onMain, tips)
			require.NoError(t, err)
			assert.False(t, ok)
		})
	}

	// A reach whose discovery saw the tip move between listing the PR's files
	// and comparing them is discovered again, even across a move that changed
	// nothing it compared.
	t.Run("discovered again when the tip moved during its discovery", func(t *testing.T) {
		h := newHandler()
		h.mergeGatePRChanges.put(prKey(7, "abc123"), prSchemaReach{defaultTip: "tip-1", inputPaths: []string{"schema/orders/users.sql"}})
		tips := pinned("tip-2")
		read := &memoizedMove{}
		read.once.Do(func() { read.move = defaultBranchMove{paths: []string{"README.md"}} })
		tips.moves[defaultBranchMoveKey{repo: "octocat/hello-world", from: "tip-1", to: "tip-2"}] = read
		_, ok, err := h.rememberedPRSchemaReach(t.Context(), nil, req, prKey(7, "abc123"), onMain, tips)
		require.NoError(t, err)
		assert.False(t, ok)
	})

	t.Run("a PR with no schema or config file needs no tip", func(t *testing.T) {
		h := newHandler()
		h.mergeGatePRChanges.put(prKey(7, "abc123"), prSchemaReach{})
		_, ok, err := h.rememberedPRSchemaReach(t.Context(), nil, req, prKey(7, "abc123"), prInfo, newDefaultTipMemo())
		require.NoError(t, err)
		assert.True(t, ok)
	})
}

// A move changes a path when it changes that path, a directory above it, or a
// path below it, never a sibling whose name merely starts with the same
// characters.
func TestDefaultBranchMoveChangesAnyPath(t *testing.T) {
	inputs := []string{"schema/orders/users.sql", "schema/orders/schemabot.yaml"}
	for _, tc := range []struct {
		changed []string
		want    bool
	}{
		{changed: []string{"schema/orders/users.sql"}, want: true},
		{changed: []string{"schema/orders"}, want: true},
		{changed: []string{"schema"}, want: true},
		{changed: []string{"schema/orders/users.sql/v2.sql"}, want: true},
		{changed: []string{"schema/orders/schemabot.yaml/nested/file"}, want: true},
		{changed: []string{"schema/orders2/users.sql"}, want: false},
		{changed: []string{"schema/order"}, want: false},
		{changed: []string{"README.md", "schema/payments/users.sql"}, want: false},
		{changed: nil, want: false},
	} {
		_, got := defaultBranchMove{paths: tc.changed}.changesAnyPath(inputs)
		assert.Equal(t, tc.want, got, "changed %v", tc.changed)
	}
}

// A panic while triaging one sibling PR is contained on that PR's goroutine
// and comes back as a retryable error naming the PR and the apply.
func TestSafeTriageSiblingRecoversPanic(t *testing.T) {
	h := &Handler{
		logger:    slog.New(slog.DiscardHandler),
		ghClients: ghclient.NewSingleClientSet(defaultAppName, panickingClientFactory{}),
	}
	req := &storage.MergeGateRequest{
		ApplyIdentifier: "apply_panic",
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    "orders",
	}
	check := &storage.Check{Repository: "octocat/hello-world", PullRequest: 7, Status: checkStatusCompleted}

	var gated bool
	var err error
	require.NotPanics(t, func() { gated, err = h.safeTriageSibling(t.Context(), req, check, nil) })
	require.Error(t, err)
	assert.False(t, gated)
	assert.Contains(t, err.Error(), "panic triaging octocat/hello-world#7 for merge gate of apply apply_panic: client factory defect")
}
