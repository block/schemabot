package webhook

import (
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
// reused only while the branch tip is the one it was compared against. Once the
// tip moves, the PR can differ from it in a file the old answer left out, so the
// PR is discovered again. A PR that changes no schema or config file depends on
// its own commits alone and is reused without resolving the tip.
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

	t.Run("discovered again once the tip moves", func(t *testing.T) {
		h := newHandler()
		h.mergeGatePRChanges.put(prKey(7, "abc123"), prSchemaReach{defaultTip: "tip-1"})
		_, ok, err := h.rememberedPRSchemaReach(t.Context(), nil, req, prKey(7, "abc123"), prInfo, pinned("tip-2"))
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
