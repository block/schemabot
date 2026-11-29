package webhook

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
)

// newClosedPRTestHandler builds a handler whose GitHub reports PR #1 at
// head abc123 in the given state.
func newClosedPRTestHandler(t *testing.T, state string, merged bool) (*Handler, *ghclient.InstallationClient) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"number": 1,
			"state":  state,
			"merged": merged,
			"head":   map[string]any{"sha": "abc123", "ref": "feature"},
			"base":   map[string]any{"sha": "def456", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user":   map[string]any{"login": "octocat"},
		}))
	})
	installClient := ghclient.NewInstallationClient(client, testLogger())
	h := &Handler{
		service:   api.New(&emptyStorage{}, &api.ServerConfig{}, nil, testLogger()),
		ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:    testLogger(),
	}
	return h, installClient
}

func prInfoInState(state string) *ghclient.PullRequestInfo {
	return &ghclient.PullRequestInfo{State: state, HeadSHA: "abc123", BaseRef: "main", DefaultBranch: "main"}
}

// A plan that finishes after its PR was closed stores no check state. Close
// cleanup already removed the PR's rows and does not run again, so a row
// written now would be orphaned.
func TestPlanCheckRecordRefusesClosedPR(t *testing.T) {
	h, client := newClosedPRTestHandler(t, "closed", false)
	schema := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql", HeadSHA: "abc123"}

	_, check, _, err := h.upsertPlanCheckRecord(t.Context(), client, "octocat/hello-world", 1, schema, &apitypes.PlanResponse{}, "staging", reviewDriftOutcome{}, "")

	require.ErrorIs(t, err, errPRClosed)
	assert.Nil(t, check)
}

// A check publication from work that started while the PR was open is
// discarded once the PR is closed, so a plan racing the close cannot
// recreate check state close cleanup removed. An apply's outcome still
// publishes when the PR merges while it is being published, and so does work
// that started on a PR already closed, unless that work is a plan: a plan
// never publishes on a closed PR.
func TestCheckPublicationAfterClose(t *testing.T) {
	t.Run("work that started while the PR was open is discarded", func(t *testing.T) {
		h, client := newClosedPRTestHandler(t, "closed", false)
		ctx := withExpectedPRTarget(t.Context(), "octocat/hello-world", 1, prInfoInState("open"))

		current, err := h.verifyHeadSHACurrency(ctx, client, "octocat/hello-world", 1, "abc123", "aggregate_check_sync")

		require.NoError(t, err)
		assert.False(t, current)
	})

	t.Run("an apply outcome still publishes when the PR merges during publication", func(t *testing.T) {
		h, client := newClosedPRTestHandler(t, "closed", true)
		ctx := withExpectedPRTarget(withApplyOutcomePublication(t.Context()), "octocat/hello-world", 1, prInfoInState("open"))

		current, err := h.verifyHeadSHACurrency(ctx, client, "octocat/hello-world", 1, "abc123", "aggregate_check_sync")

		require.NoError(t, err)
		assert.True(t, current)
	})

	t.Run("a plan's publication is discarded on a closed PR", func(t *testing.T) {
		h, client := newClosedPRTestHandler(t, "closed", false)
		ctx := withPlanPublication(t.Context())

		current, err := h.verifyHeadSHACurrency(ctx, client, "octocat/hello-world", 1, "abc123", "aggregate_check_sync")

		require.NoError(t, err)
		assert.False(t, current)
	})

	t.Run("a plan's publication on an open PR publishes", func(t *testing.T) {
		h, client := newClosedPRTestHandler(t, "open", false)
		ctx := withPlanPublication(t.Context())

		current, err := h.verifyHeadSHACurrency(ctx, client, "octocat/hello-world", 1, "abc123", "aggregate_check_sync")

		require.NoError(t, err)
		assert.True(t, current)
	})

	t.Run("work that started after a merge still publishes", func(t *testing.T) {
		h, client := newClosedPRTestHandler(t, "closed", true)
		ctx := withExpectedPRTarget(t.Context(), "octocat/hello-world", 1, prInfoInState("closed"))

		current, err := h.verifyHeadSHACurrency(ctx, client, "octocat/hello-world", 1, "abc123", "aggregate_check_sync")

		require.NoError(t, err)
		assert.True(t, current)
	})
}

// A failing aggregate post that runs on its own budget, because the run that
// found the failure is near its deadline, keeps the PR snapshot that run
// started from. A PR that closed during the run is then discarded like any
// other publication racing a close, instead of looking like a PR that was
// already closed when the work began.
func TestFailClosedPostKeepsPRSnapshot(t *testing.T) {
	h, client := newClosedPRTestHandler(t, "closed", false)
	runCtx, cancelRun := context.WithTimeout(withRunParent(t.Context()), time.Second)
	defer cancelRun()
	runCtx = withExpectedPRTarget(runCtx, "octocat/hello-world", 1, prInfoInState("open"))

	postCtx, cancelPost := h.failClosedPostContext(runCtx, "octocat/hello-world", 1, "abc123")
	defer cancelPost()

	deadline, ok := postCtx.Deadline()
	require.True(t, ok)
	assert.Greater(t, time.Until(deadline), time.Second, "the post runs on its own budget, not the run's")
	current, err := h.verifyHeadSHACurrency(postCtx, client, "octocat/hello-world", 1, "abc123", "aggregate_check_sync")
	require.NoError(t, err)
	assert.False(t, current, "the PR was open when the run started and is closed now")
}

// A plan's failing aggregate post that runs on its own budget keeps the plan
// marker, so it is dropped on a closed PR like the plan's other publications,
// even when the PR was already closed when the plan started.
func TestFailClosedPostKeepsPlanMarker(t *testing.T) {
	h, client := newClosedPRTestHandler(t, "closed", false)
	runCtx, cancelRun := context.WithTimeout(withRunParent(t.Context()), time.Second)
	defer cancelRun()
	runCtx = withPlanPublication(runCtx)

	postCtx, cancelPost := h.failClosedPostContext(runCtx, "octocat/hello-world", 1, "abc123")
	defer cancelPost()

	assert.True(t, isPlanPublication(postCtx))
	current, err := h.verifyHeadSHACurrency(postCtx, client, "octocat/hello-world", 1, "abc123", "aggregate_check_sync")
	require.NoError(t, err)
	assert.False(t, current, "a plan never publishes on a closed PR")
}
