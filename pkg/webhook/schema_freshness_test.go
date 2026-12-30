package webhook

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/webhook/templates"
)

func TestAssertSchemaStillCurrent_MatchProceeds(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	schema := &ghclient.SchemaRequestResult{
		Repository: "octocat/hello-world",
		Database:   "testdb",
		Type:       "mysql",
		HeadSHA:    "sha-abc",
	}

	rejected := h.assertSchemaStillCurrent(
		t.Context(),
		"octocat/hello-world", 1, int64(12345),
		schema,
		"sha-abc",
		"staging",
		"alice",
		"apply-confirm",
	)

	assert.False(t, rejected, "matching SHAs must not reject")

	select {
	case body := <-comments:
		require.FailNow(t, fmt.Sprintf("no comment should be posted on a match; got: %s", body))
	case <-time.After(100 * time.Millisecond):
	}
}

func TestAssertSchemaStillCurrent_MismatchRejectsAndPostsComment(t *testing.T) {
	h, comments, _ := newTestHandler(t)

	schema := &ghclient.SchemaRequestResult{
		Repository: "octocat/hello-world",
		Database:   "testdb",
		Type:       "mysql",
		HeadSHA:    "discovery-sha",
	}

	rejected := h.assertSchemaStillCurrent(
		t.Context(),
		"octocat/hello-world", 1, int64(12345),
		schema,
		"current-sha",
		"staging",
		"alice",
		"apply-confirm",
	)

	require.True(t, rejected, "differing SHAs must reject")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Rejected", "title should call out rejection")
		assert.Contains(t, body, "new commits since discovery", "should explain why")
		assert.Contains(t, body, "discovery-sha", "must include discovery SHA")
		assert.Contains(t, body, "current-sha", "must include current SHA")
		assert.Contains(t, body, "testdb", "must include database")
		assert.Contains(t, body, "staging", "must include environment")
		assert.Contains(t, body, "schemabot apply -e staging", "an apply-confirm's retry hint must send the reader to plan again with apply")
		assert.NotContains(t, body, "schemabot apply-confirm", "confirming the stale plan again is refused, so the hint must not suggest it")
		assert.Contains(t, body, "alice", "must attribute the requester")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for rejection comment")
	}
}

func TestMetricActionKey(t *testing.T) {
	cases := map[string]string{
		"plan":          "plan",
		"apply":         "apply",
		"apply-confirm": "apply_confirm",
	}
	for in, want := range cases {
		assert.Equal(t, want, metricActionKey(in), "input=%q", in)
	}
}

// A stale rejection names the changed link target only when the path it shows
// was changed through a symlink, so a direct change to the schema directory
// never reads as a link target change, and a peer's path carries its own.
func TestStalePathToShowNamesTheChangedLinkTarget(t *testing.T) {
	// The PR repoints the environment link db/staging-link at db/staging, the
	// resolved schema directory; at the base tip it pointed elsewhere.
	schema := &ghclient.SchemaRequestResult{SchemaPath: "db/staging", SchemaLinkPath: "db/staging-link"}
	peerOfPath := map[string]string{"db/peer": "peerdb"}

	tests := []struct {
		name           string
		changed        []string
		linkTargets    map[string]string
		wantPath       string
		wantPeer       string
		wantLinkTarget string
	}{
		{
			name:     "schema directory changed directly",
			changed:  []string{"db/staging"},
			wantPath: "db/staging",
		},
		{
			name:           "schema directory changed under a link target",
			changed:        []string{"db/staging"},
			linkTargets:    map[string]string{"db/staging": "shared/orders"},
			wantPath:       "db/staging",
			wantLinkTarget: "shared/orders",
		},
		{
			// The link, not the directory it resolves to at the head, read the
			// target, so the rejection must not say db/staging reads it.
			name:           "environment link changed under a link target names the link",
			changed:        []string{"db/staging-link"},
			linkTargets:    map[string]string{"db/staging-link": "shared/orders"},
			wantPath:       "db/staging-link",
			wantLinkTarget: "shared/orders",
		},
		{
			name:     "environment link retargeted directly names the schema directory",
			changed:  []string{"db/staging-link"},
			wantPath: "db/staging",
		},
		{
			name:        "a direct change leads a link target change of the same database",
			changed:     []string{"db/staging", "db/staging-link"},
			linkTargets: map[string]string{"db/staging-link": "shared/orders"},
			wantPath:    "db/staging",
		},
		{
			name:           "peer path changed under a link target",
			changed:        []string{"db/peer"},
			linkTargets:    map[string]string{"db/peer": "shared/peer"},
			wantPath:       "db/peer",
			wantPeer:       "peerdb",
			wantLinkTarget: "shared/peer",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path, peer, linkTarget := stalePathToShow(schema, tt.changed, peerOfPath, tt.linkTargets)

			assert.Equal(t, tt.wantPath, path)
			assert.Equal(t, tt.wantPeer, peer)
			assert.Equal(t, tt.wantLinkTarget, linkTarget)
		})
	}
}

// The base-schema check cannot read the PR, so it knows neither the base
// branch nor the merge base. Every environment of the plan says the check
// could not run, with no base branch to name, rather than passing as current.
func TestPlanBaseSchemasUnverifiedWhenPullRequestReadFails(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := newFakeGitHubClient(t, server.URL)
	h := &Handler{logger: testLogger()}

	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql", SchemaPath: "schema", HeadSHA: "abc123"}
	results := h.planBaseSchemas(t.Context(), ghclient.NewInstallationClient(client, testLogger()), "octocat/hello-world", 1,
		map[string]*ghclient.SchemaRequestResult{"staging": schema, "production": schema})

	require.Len(t, results, 2)
	for _, env := range []string{"staging", "production"} {
		assert.Equal(t, &templates.BaseSchemaData{Unverified: true}, results[env], env)
	}
}
