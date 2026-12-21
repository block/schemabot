package webhook

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
)

func TestIsAggregateCheckName(t *testing.T) {
	cases := []struct {
		name          string
		checkName     string
		aggregateBase string
		want          bool
	}{
		{name: "base name matches", checkName: "SchemaBot", aggregateBase: "SchemaBot", want: true},
		{name: "environment-scoped name matches", checkName: "SchemaBot (staging)", aggregateBase: "SchemaBot", want: true},
		{name: "custom base environment-scoped name matches", checkName: "SchemaBot X (production)", aggregateBase: "SchemaBot X", want: true},
		{name: "different base does not match", checkName: "SchemaBot X (staging)", aggregateBase: "SchemaBot", want: false},
		{name: "prefix without parenthesized suffix does not match", checkName: "SchemaBot Lint", aggregateBase: "SchemaBot", want: false},
		{name: "unrelated CI check does not match", checkName: "CI / unit-tests", aggregateBase: "SchemaBot", want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, isAggregateCheckName(tc.checkName, tc.aggregateBase))
		})
	}
}

// TestFlagUntrustedAggregateNamedChecks verifies that the spoof/misconfig
// signal states the check's actual gating impact: when required_checks
// narrowing excludes a non-required untrusted aggregate-named check from the
// gate, the warning says so instead of claiming the check will block applies.
func TestFlagUntrustedAggregateNamedChecks(t *testing.T) {
	newHandler := func(buf *bytes.Buffer) *Handler {
		return &Handler{logger: slog.New(slog.NewTextHandler(buf, nil))}
	}
	untrustedAggregate := api.PRCheck{
		Name: "SchemaBot (production)", Status: "completed", Conclusion: "action_required", App: "github-actions",
	}

	t.Run("gating check is reported as blocking", func(t *testing.T) {
		var buf bytes.Buffer
		h := newHandler(&buf)

		h.flagUntrustedAggregateNamedChecks(t.Context(),
			[]api.PRCheck{untrustedAggregate},
			nil, false, "octocat/hello-world", 1, "abc123", "staging")

		assert.Contains(t, buf.String(), "will block applies unless passing")
		assert.Contains(t, buf.String(), "app_slug=github-actions")
	})

	t.Run("check excluded by required_checks narrowing is reported as non-gating", func(t *testing.T) {
		var buf bytes.Buffer
		h := newHandler(&buf)
		config := &api.ServerConfig{RequiredChecks: []string{"Owner Owl"}}
		statuses := []api.PRCheck{
			untrustedAggregate,
			{Name: "Owner Owl", Status: "completed", Conclusion: "success"},
		}

		h.flagUntrustedAggregateNamedChecks(t.Context(),
			statuses, config, true, "octocat/hello-world", 1, "abc123", "staging")

		assert.Contains(t, buf.String(), "required_checks narrowing keeps it from gating applies")
		assert.NotContains(t, buf.String(), "will block applies unless passing")
	})
}

// checkStatusNode is a single check run or commit status used by tests to build
// mock REST responses. Set Typename to "CheckRun" or "StatusContext" and
// populate the matching fields.
type checkStatusNode struct {
	Typename   string
	Name       string // CheckRun.name
	Status     string // CheckRun.status
	Conclusion string // CheckRun.conclusion
	AppSlug    string // CheckRun.checkSuite.app.slug
	Context    string // StatusContext.context
	State      string // StatusContext.state
}

// registerCheckStatusRESTHandlers registers REST responses for commit statuses
// and check runs on the standard apply-gating test repository/ref.
func registerCheckStatusRESTHandlers(mux *http.ServeMux, nodes []checkStatusNode) {
	registerCheckStatusRESTHandlersForRef(mux, "abc123", func() []checkStatusNode { return nodes })
}

func registerCheckStatusRESTHandlersForRef(mux *http.ServeMux, ref string, nodes func() []checkStatusNode) {
	base := "/repos/octocat/hello-world/commits/" + ref
	mux.HandleFunc("GET "+base+"/status", func(w http.ResponseWriter, _ *http.Request) {
		writeCommitStatusResponse(w, nodes())
	})
	mux.HandleFunc("GET "+base+"/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		writeCheckRunsResponse(w, nodes())
	})
}

func writeCommitStatusResponse(w http.ResponseWriter, nodes []checkStatusNode) {
	statuses := make([]map[string]any, 0)
	for _, n := range nodes {
		if n.Typename != "StatusContext" {
			continue
		}
		statuses = append(statuses, map[string]any{"context": n.Context, "state": n.State})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"statuses": statuses, "total_count": len(statuses)})
}

func writeCheckRunsResponse(w http.ResponseWriter, nodes []checkStatusNode) {
	checkRuns := make([]map[string]any, 0)
	for _, n := range nodes {
		if n.Typename != "CheckRun" {
			continue
		}
		checkRuns = append(checkRuns, map[string]any{
			"name":       n.Name,
			"status":     n.Status,
			"conclusion": n.Conclusion,
			"app":        map[string]any{"slug": n.AppSlug},
		})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"check_runs": checkRuns, "total_count": len(checkRuns)})
}

func TestEnforcePassingChecks(t *testing.T) {
	t.Run("permission error returns error with actionable message", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/status", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{"message": "Resource not accessible by integration"})
		})
		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{"message": "Resource not accessible by integration"})
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.Error(t, err)
		assert.False(t, blocked)

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked")
			assert.Contains(t, body, "PR check statuses")
			assert.Contains(t, body, "Checks")
			assert.Contains(t, body, "Commit statuses")
			assert.NotContains(t, body, "Resource not accessible", "should not expose raw GitHub API error")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for permission error comment")
		}
	})

	t.Run("API failure returns error", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/status", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.Error(t, err)
		assert.False(t, blocked)

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked")
			assert.Contains(t, body, "Unable to verify")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for API failure comment")
		}
	})

	t.Run("durable attempt suppresses the read-failure comment", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/status", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", true)
		require.Error(t, err)
		assert.False(t, blocked)
		assert.Empty(t, comments, "a durable attempt must not post per-retry read-failure comments")
	})

	t.Run("failing checks block apply", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "CI / tests", Status: "completed", Conclusion: "failure", AppSlug: "github-actions"},
			{Typename: "CheckRun", Name: "CI / lint", Status: "completed", Conclusion: "success", AppSlug: "github-actions"},
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.True(t, blocked, "should block when checks are failing")

		select {
		case body := <-comments:
			assert.Contains(t, body, "CI / tests")
			assert.Contains(t, body, "failure")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for failing-checks comment")
		}
	})

	// A push or concurrency-group rule can cancel a CI run after the apply
	// command was issued. The cancelled run never verified the PR, so the
	// apply is blocked and the comment names the cancelled check.
	t.Run("cancelled checks block apply", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "CI / tests", Status: "completed", Conclusion: "cancelled", AppSlug: "github-actions"},
			{Typename: "CheckRun", Name: "CI / lint", Status: "completed", Conclusion: "success", AppSlug: "github-actions"},
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.True(t, blocked, "should block when a check was cancelled")

		select {
		case body := <-comments:
			assert.Contains(t, body, "CI / tests")
			assert.Contains(t, body, "cancelled")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for cancelled-checks comment")
		}
	})

	t.Run("required checks ignore unlisted failures when configured check is present", func(t *testing.T) {
		client, mux := setupGitHubServer(t)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "Required Review", Status: "completed", Conclusion: "success", AppSlug: "review-gate"},
			{Typename: "CheckRun", Name: "CI / tests", Status: "completed", Conclusion: "failure", AppSlug: "github-actions"},
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{RequiredChecks: []string{"Required Review"}}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.False(t, blocked, "should allow when configured checks pass")
	})

	t.Run("required status check avoids unrelated check-run read", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		checkRunsCalled := false

		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/status", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"statuses": []map[string]any{{"context": "Required Review", "state": "success"}},
			})
		})
		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
			checkRunsCalled = true
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{"message": "Resource not accessible by integration"})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{RequiredChecks: []string{"Required Review"}}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.False(t, blocked, "status-only required gate should pass without reading check runs")
		assert.False(t, checkRunsCalled, "unrelated check runs should not be fetched once required statuses are found")
	})

	t.Run("required checks fall back to all checks when none are present", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "CI / tests", Status: "completed", Conclusion: "failure", AppSlug: "github-actions"},
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{RequiredChecks: []string{"Required Review"}}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.True(t, blocked, "should block on all checks when configured checks are absent")

		select {
		case body := <-comments:
			assert.Contains(t, body, "CI / tests")
			assert.Contains(t, body, "failure")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for failing-checks comment")
		}
	})

	// With two required checks configured, an apply must wait until every one
	// has reported. When only the first has reported (and passed), the apply is
	// blocked because the second required check has not reported yet, and the
	// comment names the missing check so the operator knows what to wait for.
	t.Run("absent required check blocks even when present required check passes", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "Required Review", Status: "completed", Conclusion: "success", AppSlug: "review-gate"},
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{RequiredChecks: []string{"Required Review", "Security scan"}}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.True(t, blocked, "should block when a required check has not reported")

		select {
		case body := <-comments:
			assert.Contains(t, body, "have not reported on this commit")
			assert.Contains(t, body, "| `Security scan` | not reported |")
			assert.Contains(t, body, "Verify the name in `required_checks` matches the check exactly and that it runs on this PR")
			assert.NotContains(t, body, "Cannot apply while PR checks are still running",
				"a never-reported check must not get the wait-and-retry remediation")
			assert.NotContains(t, body, "Required Review", "the passing required check should not be listed as blocking")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for missing-required-check comment")
		}
	})

	// Required checks are configured but none has reported on the commit; only
	// an unrelated incidental check has passed. The apply must not slip through
	// on incidental success — every configured required check still has to
	// report, so the apply is blocked and the comment names each missing check.
	t.Run("no required check reported blocks despite passing incidental check", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "CI / lint", Status: "completed", Conclusion: "success", AppSlug: "github-actions"},
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{RequiredChecks: []string{"Required Review", "Security scan"}}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.True(t, blocked, "should block when no required check has reported")

		select {
		case body := <-comments:
			assert.Contains(t, body, "have not reported on this commit")
			assert.Contains(t, body, "| `Required Review` | not reported |")
			assert.Contains(t, body, "| `Security scan` | not reported |")
			assert.Contains(t, body, "Verify the name in `required_checks` matches the check exactly and that it runs on this PR")
			assert.NotContains(t, body, "Cannot apply while PR checks are still running",
				"never-reported required checks must not get the wait-and-retry remediation")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for missing-required-checks comment")
		}
	})

	// Triage must be able to identify which required check blocked the apply
	// from the logs alone, without reproducing the gate. The block log names the
	// never-reported required checks rather than only counting them.
	t.Run("block log names the never-reported required checks", func(t *testing.T) {
		client, mux := setupGitHubServer(t)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "Required Review", Status: "completed", Conclusion: "success", AppSlug: "review-gate"},
		})
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		installClient := ghclient.NewInstallationClient(client, logger)
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{RequiredChecks: []string{"Required Review", "Security scan"}}, nil, logger)
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    logger,
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.True(t, blocked, "should block when a required check has not reported")

		logs := logBuf.String()
		assert.Contains(t, logs, "apply blocked: PR checks have not finished verifying this commit")
		assert.Contains(t, logs, "missing_required_count=1")
		assert.Contains(t, logs, "in_progress_count=0")
		assert.Contains(t, logs, "missing_required_checks")
		assert.Contains(t, logs, "Security scan", "the block log must name the never-reported required check")
		assert.NotContains(t, logs, "Required Review", "the reported required check must not be named as missing")
	})

	// A still-running non-required check and a never-reported required check can
	// block the same apply. The single comment surfaces both causes with their
	// own remediation: wait-and-retry for the running check, verify-the-name for
	// the never-reported required check.
	t.Run("in-progress and never-reported checks each get their own remediation", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "Required Review", Status: "in_progress", Conclusion: "", AppSlug: "review-gate"},
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{RequiredChecks: []string{"Required Review", "Security scan"}}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.True(t, blocked, "should block when a required check is running and another has not reported")

		select {
		case body := <-comments:
			assert.Contains(t, body, "Cannot apply while PR checks are still running:")
			assert.Contains(t, body, "| `Required Review` | in_progress |")
			assert.Contains(t, body, "Wait for checks to complete and retry:")
			assert.Contains(t, body, "These required checks have not reported on this commit:")
			assert.Contains(t, body, "| `Security scan` | not reported |")
			assert.Contains(t, body, "Verify the name in `required_checks` matches the check exactly and that it runs on this PR")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for combined in-progress and not-reported comment")
		}
	})

	// When every configured required check has reported and passed, the apply
	// proceeds even though unrelated incidental checks are not in the required
	// set.
	t.Run("all required checks present and passing allows apply", func(t *testing.T) {
		client, mux := setupGitHubServer(t)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "Required Review", Status: "completed", Conclusion: "success", AppSlug: "review-gate"},
			{Typename: "CheckRun", Name: "Security scan", Status: "completed", Conclusion: "success", AppSlug: "security-app"},
			{Typename: "CheckRun", Name: "CI / tests", Status: "in_progress", Conclusion: "", AppSlug: "github-actions"},
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{RequiredChecks: []string{"Required Review", "Security scan"}}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.False(t, blocked, "should allow when all required checks reported and passed")
	})

	t.Run("all passing allows apply", func(t *testing.T) {
		client, mux := setupGitHubServer(t)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "CI / tests", Status: "completed", Conclusion: "success", AppSlug: "github-actions"},
			{Typename: "CheckRun", Name: "SchemaBot (staging)", Status: "completed", Conclusion: "action_required", AppSlug: "schemabot"},
		})

		installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.False(t, blocked, "should allow when all non-SchemaBot checks pass")
	})

	t.Run("in-progress checks block apply", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "CI / tests", Status: "in_progress", Conclusion: "", AppSlug: "github-actions"},
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.True(t, blocked, "should block when checks are in-progress")

		select {
		case body := <-comments:
			assert.Contains(t, body, "still running")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for in-progress-checks comment")
		}
	})

	// A check run that is waiting on an environment approval, requested but
	// not yet queued, or in a status GitHub adds later has not concluded, so
	// apply must block and name the check with its status rather than proceed.
	for _, status := range []string{"waiting", "requested", "some_future_status"} {
		t.Run("unfinished status "+status+" blocks apply", func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := make(chan string, 10)

			registerCheckStatusRESTHandlers(mux, []checkStatusNode{
				{Typename: "CheckRun", Name: "Deploy / production-approval", Status: status, Conclusion: "", AppSlug: "github-actions"},
				{Typename: "CheckRun", Name: "CI / tests", Status: "completed", Conclusion: "success", AppSlug: "github-actions"},
			})

			mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					Body string `json:"body"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				comments <- body.Body
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
			})

			installClient := ghclient.NewInstallationClient(client, testLogger())
			factory := &fakeClientFactory{client: installClient}

			service := api.New(nil, &api.ServerConfig{}, nil, testLogger())
			h := &Handler{
				service:   service,
				ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
				logger:    testLogger(),
			}

			blocked, err := h.enforcePassingChecks(t.Context(), installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
			require.NoError(t, err)
			assert.True(t, blocked, "a check in status %q has not concluded and must block apply", status)

			select {
			case body := <-comments:
				assert.Contains(t, body, "Cannot apply while PR checks are still running:")
				assert.Contains(t, body, "| `Deploy / production-approval` | "+status+" |")
				assert.NotContains(t, body, "CI / tests")
			case <-time.After(2 * time.Second):
				require.FailNow(t, "timed out waiting for in-progress-checks comment")
			}
		})
	}

	t.Run("variant app slug excluded from gate", func(t *testing.T) {
		client, mux := setupGitHubServer(t)

		registerCheckStatusRESTHandlers(mux, []checkStatusNode{
			{Typename: "CheckRun", Name: "CI / tests", Status: "completed", Conclusion: "success", AppSlug: "github-actions"},
			{Typename: "CheckRun", Name: "SchemaBot (staging)", Status: "completed", Conclusion: "failure", AppSlug: "schemabot-at-acme-staging"},
		})

		installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot-at-acme-staging")
		factory := &fakeClientFactory{client: installClient}

		service := api.New(nil, &api.ServerConfig{}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.False(t, blocked, "should not block on own failed check with variant slug")
	})

	// Another deployment in the promotion chain publishes its aggregate under
	// a different GitHub App. When that App is trusted the aggregate is
	// SchemaBot's own and never gates; when it is not, the same name is
	// ordinary external CI and its failure blocks, so a spoofed aggregate
	// name cannot hide a failing check.
	for slug, wantBlocked := range map[string]bool{"schemabot-production": false, "github-actions": true} {
		t.Run("sibling aggregate from "+slug, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			registerCheckStatusRESTHandlers(mux, []checkStatusNode{
				{Typename: "CheckRun", Name: "SchemaBot (production)", Status: "completed", Conclusion: "failure", AppSlug: slug},
			})
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
			})
			installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot", "schemabot-production")
			h := &Handler{
				service:   api.New(nil, &api.ServerConfig{}, nil, testLogger()),
				ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
				logger:    testLogger(),
			}

			blocked, err := h.enforcePassingChecks(t.Context(), installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
			require.NoError(t, err)
			assert.Equal(t, wantBlocked, blocked)
		})
	}

	t.Run("disabled by config", func(t *testing.T) {
		client, _ := setupGitHubServer(t)
		installClient := ghclient.NewInstallationClient(client, testLogger())

		falseVal := false
		service := api.New(nil, &api.ServerConfig{RequirePassingChecks: &falseVal}, nil, testLogger())
		h := &Handler{
			service: service,
			logger:  testLogger(),
		}

		ctx := t.Context()
		blocked, err := h.enforcePassingChecks(ctx, installClient, "octocat/hello-world", 1, 12345, "abc123", "staging", false)
		require.NoError(t, err)
		assert.False(t, blocked, "should not block when disabled")
	})
}

// TestEnforcePRReadyToApply pins the ready-to-apply gate's disposition: a PR
// fetch failure is a gate evaluation error (not blocked, error returned so
// the command is retryable), a closed or draft PR is a merit block (blocked,
// no error), and an open PR that is ready for review passes. The evaluation-failure comment must carry
// retry guidance without leaking raw GitHub error text into PR markdown.
func TestEnforcePRReadyToApply(t *testing.T) {
	newReadyGateHandler := func(t *testing.T) (*Handler, *ghclient.InstallationClient, *http.ServeMux, chan string) {
		t.Helper()
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		factory := &fakeClientFactory{client: installClient}
		service := api.New(nil, &api.ServerConfig{}, nil, testLogger())
		h := &Handler{
			service:   service,
			ghClients: ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:    testLogger(),
		}
		return h, installClient, mux, comments
	}

	registerPRStateEndpoint := func(mux *http.ServeMux, state string, merged bool, draft ...bool) {
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"state":  state,
				"merged": merged,
				"draft":  len(draft) > 0 && draft[0],
				"head":   map[string]any{"ref": "feature-branch", "sha": "abc123"},
				"base":   map[string]any{"ref": "main", "sha": "def456", "repo": map[string]any{"default_branch": "main"}},
				"user":   map[string]any{"login": "alice"},
			})
		})
	}

	t.Run("PR fetch failure returns error without blocking and posts retry guidance", func(t *testing.T) {
		h, installClient, mux, comments := newReadyGateHandler(t)
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{"message": "Resource not accessible by integration"})
		})

		blocked, err := h.enforcePRReadyToApply(t.Context(), installClient, "octocat/hello-world", 1, 12345, "apply", "staging", "alice", false)
		require.Error(t, err)
		assert.False(t, blocked, "evaluation failure must not report a merit block")

		select {
		case body := <-comments:
			assert.Contains(t, body, "Could not verify the pull request state")
			assert.Contains(t, body, "Retry")
			assert.NotContains(t, body, "Resource not accessible", "raw GitHub error text must never render in PR markdown")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for evaluation-failure comment")
		}
	})

	t.Run("durable attempt suppresses the fetch-failure retry comment", func(t *testing.T) {
		h, installClient, mux, comments := newReadyGateHandler(t)
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_ = json.NewEncoder(w).Encode(map[string]any{"message": "Resource not accessible by integration"})
		})

		blocked, err := h.enforcePRReadyToApply(t.Context(), installClient, "octocat/hello-world", 1, 12345, "apply", "staging", "alice", true)
		require.Error(t, err)
		assert.False(t, blocked, "evaluation failure must not report a merit block")
		assert.Empty(t, comments, "a durable attempt must not post per-retry evaluation-failure comments")
	})

	t.Run("closed PR blocks on the merits even on a durable attempt", func(t *testing.T) {
		h, installClient, mux, comments := newReadyGateHandler(t)
		registerPRStateEndpoint(mux, "closed", false)

		blocked, err := h.enforcePRReadyToApply(t.Context(), installClient, "octocat/hello-world", 1, 12345, "apply", "staging", "alice", true)
		require.NoError(t, err)
		assert.True(t, blocked)

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked: PR Is Closed")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for closed-PR block comment")
		}
	})

	t.Run("closed PR blocks on the merits without error", func(t *testing.T) {
		h, installClient, mux, comments := newReadyGateHandler(t)
		registerPRStateEndpoint(mux, "closed", false)

		blocked, err := h.enforcePRReadyToApply(t.Context(), installClient, "octocat/hello-world", 1, 12345, "apply", "staging", "alice", false)
		require.NoError(t, err)
		assert.True(t, blocked)

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked: PR Is Closed")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for closed-PR block comment")
		}
	})

	t.Run("merged PR blocks on the merits without error", func(t *testing.T) {
		h, installClient, mux, comments := newReadyGateHandler(t)
		registerPRStateEndpoint(mux, "closed", true)

		blocked, err := h.enforcePRReadyToApply(t.Context(), installClient, "octocat/hello-world", 1, 12345, "apply", "staging", "alice", false)
		require.NoError(t, err)
		assert.True(t, blocked)

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked: PR Is Merged")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for merged-PR block comment")
		}
	})

	// A draft PR is open, but its author has not said it is ready for review,
	// so its apply is refused on the merits, on a durable attempt too.
	for _, durable := range []bool{false, true} {
		t.Run(fmt.Sprintf("draft PR blocks on the merits (durable=%v)", durable), func(t *testing.T) {
			h, installClient, mux, comments := newReadyGateHandler(t)
			registerPRStateEndpoint(mux, "open", false, true)

			blocked, err := h.enforcePRReadyToApply(t.Context(), installClient, "octocat/hello-world", 1, 12345, "apply", "staging", "alice", durable)
			require.NoError(t, err)
			assert.True(t, blocked)

			select {
			case body := <-comments:
				assert.Contains(t, body, "Apply Blocked: PR Is a Draft")
				assert.Contains(t, body, "Mark this PR ready for review, then run the command again.")
			case <-time.After(2 * time.Second):
				require.FailNow(t, "timed out waiting for draft-PR block comment")
			}
		})
	}

	// A closed draft PR gets the closed-PR answer, since marking it ready for
	// review would not let it apply.
	t.Run("closed draft PR gets the closed-PR answer", func(t *testing.T) {
		h, installClient, mux, comments := newReadyGateHandler(t)
		registerPRStateEndpoint(mux, "closed", false, true)

		blocked, err := h.enforcePRReadyToApply(t.Context(), installClient, "octocat/hello-world", 1, 12345, "apply", "staging", "alice", false)
		require.NoError(t, err)
		assert.True(t, blocked)

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked: PR Is Closed")
			assert.NotContains(t, body, "Draft")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for closed-PR block comment")
		}
	})

	t.Run("open PR passes without comment", func(t *testing.T) {
		h, installClient, mux, comments := newReadyGateHandler(t)
		registerPRStateEndpoint(mux, "open", false)

		blocked, err := h.enforcePRReadyToApply(t.Context(), installClient, "octocat/hello-world", 1, 12345, "apply", "staging", "alice", false)
		require.NoError(t, err)
		assert.False(t, blocked)
		assert.Empty(t, comments, "an open PR must not draw a gate comment")
	})
}
