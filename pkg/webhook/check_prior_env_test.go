package webhook

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// testApplyRetry is the retry an unscoped `schemabot apply -e production`
// carries into the prior-environment gate.
var testApplyRetry = templates.ApplyRetry("production", "", templates.ApplyCommandOptions{})

// TestPromotionGateEnvironments covers per-database promotion order
// resolution in the apply gate: on a scoped instance each database's
// environment_order override determines which prior environments gate an
// apply, so databases with disjoint promotion sequences coexist on one
// instance without gating each other on environments they do not have.
func TestPromotionGateEnvironments(t *testing.T) {
	scoped := &api.ServerConfig{
		AllowedEnvironments: []string{"qa", "staging", "load", "sandbox"},
		EnvironmentOrder:    []string{"qa", "staging", "load", "production"},
		Databases: map[string]api.DatabaseConfig{
			"bureau": {
				EnvironmentOrder: []string{"qa", "sandbox", "production"},
				Environments:     map[string]api.EnvironmentConfig{"qa": {}, "sandbox": {}},
			},
			"orders": {
				Environments: map[string]api.EnvironmentConfig{"qa": {}, "staging": {}, "load": {}},
			},
		},
	}

	t.Run("override gates a sandbox apply on qa only", func(t *testing.T) {
		got := promotionGateEnvironments(scoped, "bureau", "sandbox", []string{"qa", "sandbox"})

		assert.Equal(t, []string{"qa", "sandbox", "production"}, got)
	})

	t.Run("database without an override keeps the server order", func(t *testing.T) {
		got := promotionGateEnvironments(scoped, "orders", "staging", []string{"qa", "staging", "load"})

		assert.Equal(t, []string{"qa", "staging", "load", "production"}, got)
	})

	t.Run("unscoped instance orders enabled environments by the override", func(t *testing.T) {
		unscoped := &api.ServerConfig{
			EnvironmentOrder: []string{"qa", "staging", "production"},
			Databases: map[string]api.DatabaseConfig{
				"bureau": {
					EnvironmentOrder: []string{"qa", "sandbox", "production"},
					Environments:     map[string]api.EnvironmentConfig{"qa": {}, "sandbox": {}},
				},
			},
		}

		got := promotionGateEnvironments(unscoped, "bureau", "sandbox", []string{"sandbox", "qa"})

		assert.Equal(t, []string{"qa", "sandbox"}, got)
	})

	t.Run("nil config passes environments through", func(t *testing.T) {
		got := promotionGateEnvironments(nil, "bureau", "staging", []string{"staging", "qa"})

		assert.Equal(t, []string{"staging", "qa"}, got)
	})
}

// TestScopedTargetMissingFromPromotionOrder verifies the fail-closed guard
// resolves the promotion order per database: an environment in one database's
// override is a valid target for that database, while a database whose
// effective order omits the target environment stays blocked.
func TestScopedTargetMissingFromPromotionOrder(t *testing.T) {
	cfg := &api.ServerConfig{
		AllowedEnvironments: []string{"qa", "staging", "sandbox"},
		EnvironmentOrder:    []string{"qa", "staging", "production"},
		Databases: map[string]api.DatabaseConfig{
			"bureau": {
				EnvironmentOrder: []string{"qa", "sandbox", "production"},
				Environments:     map[string]api.EnvironmentConfig{"qa": {}, "sandbox": {}},
			},
		},
	}

	t.Run("override target is listed for its database", func(t *testing.T) {
		assert.False(t, scopedTargetMissingFromPromotionOrder(cfg, "bureau", "sandbox"))
	})

	t.Run("same target fails closed for a database without it", func(t *testing.T) {
		assert.True(t, scopedTargetMissingFromPromotionOrder(cfg, "orders", "sandbox"))
	})

	t.Run("override omitting a server-order environment fails closed", func(t *testing.T) {
		assert.True(t, scopedTargetMissingFromPromotionOrder(cfg, "bureau", "staging"))
	})

	t.Run("unscoped instance never fails closed here", func(t *testing.T) {
		unscoped := &api.ServerConfig{EnvironmentOrder: []string{"qa", "production"}}

		assert.False(t, scopedTargetMissingFromPromotionOrder(unscoped, "bureau", "sandbox"))
	})
}

func TestCheckPriorEnvViaLocalReturnsStorageError(t *testing.T) {
	const (
		repo    = "octocat/hello-world"
		pr      = 1
		headSHA = "abc123"
	)

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	installClient := ghclient.NewInstallationClient(client, testLogger())
	service := api.New(&failingStorage{}, &api.ServerConfig{}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })

	h := &Handler{
		service:                    service,
		ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                     testLogger(),
		priorEnvCheckMaxAttempts:   1,
		priorEnvCheckRetryInterval: time.Nanosecond,
	}

	blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, headSHA, "orders", "mysql", "production", "staging", 12345, false, testApplyRetry)
	require.Error(t, err)
	assert.False(t, blocked)

	select {
	case body := <-comments:
		assert.Contains(t, body, "Apply Blocked")
		assert.Contains(t, body, "Could not verify staging status")
		assert.Contains(t, body, "_See server logs for details._")
		assert.NotContains(t, body, "storage read failed",
			"raw error text must never render in PR markdown")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for fail-closed comment")
	}
}

// TestCheckPriorEnvViaLocalDurableAttemptSuppressesErrorComment covers a
// non-final durable dispatch attempt hitting a storage failure while
// verifying the prior environment. The attempt still fails closed (blocked
// apply, error returned) so the durable layer retries, but no retryable-error
// comment is posted — the terminal comment is owned by the final attempt.
func TestCheckPriorEnvViaLocalDurableAttemptSuppressesErrorComment(t *testing.T) {
	const (
		repo    = "octocat/hello-world"
		pr      = 1
		headSHA = "abc123"
	)

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	installClient := ghclient.NewInstallationClient(client, testLogger())
	service := api.New(&failingStorage{}, &api.ServerConfig{}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })

	h := &Handler{
		service:                    service,
		ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                     testLogger(),
		priorEnvCheckMaxAttempts:   1,
		priorEnvCheckRetryInterval: time.Nanosecond,
	}

	blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, headSHA, "orders", "mysql", "production", "staging", 12345, true, testApplyRetry)
	require.Error(t, err)
	assert.False(t, blocked)

	select {
	case body := <-comments:
		require.FailNow(t, fmt.Sprintf("no comment should be posted when retry comments are suppressed, got: %s", body))
	case <-time.After(200 * time.Millisecond):
	}
}

// TestCheckPriorEnvViaLocalMissingCheckBlocksWithActionableGuidance covers an
// apply to a later environment when this SchemaBot instance owns the required
// prior environment, but no stored check state exists for it. The apply must
// fail closed and tell the operator how to create the missing prior-environment
// status instead of suggesting a blind retry of the later apply.
func TestCheckPriorEnvViaLocalMissingCheckBlocksWithActionableGuidance(t *testing.T) {
	const (
		repo    = "octocat/hello-world"
		pr      = 1
		headSHA = "abc123"
	)

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	installClient := ghclient.NewInstallationClient(client, testLogger())
	service := api.New(&emptyStorage{}, &api.ServerConfig{}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })

	h := &Handler{
		service:                    service,
		ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                     testLogger(),
		priorEnvCheckMaxAttempts:   1,
		priorEnvCheckRetryInterval: time.Nanosecond,
	}

	blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, headSHA, "orders", "mysql", "production", "staging", 12345, false, testApplyRetry)
	require.NoError(t, err)
	assert.True(t, blocked, "missing prior check should block apply")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Apply Blocked")
		assert.Contains(t, body, "could not find a completed `staging` check")
		assert.Contains(t, body, "schemabot plan -e staging")
		assert.NotContains(t, body, "Retry the apply command")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for missing-check comment")
	}
}

// TestCheckPriorEnvViaLocalRetriesBeforeFailClosed covers the race where a
// later-environment apply starts just before the prior environment's local check
// state is visible in storage. SchemaBot should retry, accept the later success,
// and only use the missing-check fail-closed path if the state stays missing.
func TestCheckPriorEnvViaLocalRetriesBeforeFailClosed(t *testing.T) {
	const (
		repo    = "octocat/hello-world"
		pr      = 1
		headSHA = "abc123"
	)

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	checks := &sequenceCheckStore{
		results: []*storage.Check{
			nil,
			{HeadSHA: headSHA, Status: checkStatusCompleted, Conclusion: checkConclusionSuccess},
		},
	}
	installClient := ghclient.NewInstallationClient(client, testLogger())
	service := api.New(&sequenceStorage{checks: checks}, &api.ServerConfig{}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })

	h := &Handler{
		service:                    service,
		ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                     testLogger(),
		priorEnvCheckMaxAttempts:   2,
		priorEnvCheckRetryInterval: time.Nanosecond,
	}

	blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, headSHA, "orders", "mysql", "production", "staging", 12345, false, testApplyRetry)
	require.NoError(t, err)
	assert.False(t, blocked, "retry should observe the prior environment success and allow apply")
	assert.Equal(t, 2, checks.calls)

	select {
	case body := <-comments:
		require.FailNow(t, fmt.Sprintf("unexpected comment posted: %s", body))
	default:
	}
}

// TestCheckPriorEnvViaLocalRequiresCheckOnPRHead covers a production apply
// sent right after a push: staging's stored check state still records the
// success from the previous commit, while the plan for the new commit has not
// landed yet. Only a staging success recorded on the PR's current head may
// allow the apply; a success from the earlier commit is retried briefly and
// then blocks with guidance to re-check staging on the latest commit.
func TestCheckPriorEnvViaLocalRequiresCheckOnPRHead(t *testing.T) {
	const (
		repo      = "octocat/hello-world"
		pr        = 1
		commitA   = "0123456789abcdef0123456789abcdef01234567"
		commitB   = "abcdef1234567890abcdef1234567890abcdef12"
		attempts  = 3
		stagingDB = "orders"
	)

	rowOn := func(sha, status, conclusion string) *storage.Check {
		return &storage.Check{
			ID: 7, HeadSHA: sha, Environment: "staging", DatabaseType: "mysql", DatabaseName: stagingDB,
			Status: status, Conclusion: conclusion,
		}
	}
	successOn := func(sha string) *storage.Check {
		return rowOn(sha, checkStatusCompleted, checkConclusionSuccess)
	}
	// repeat returns the same row for every attempt, so the retry window is
	// exhausted without the row ever moving to the head.
	repeat := func(check *storage.Check) []*storage.Check {
		return []*storage.Check{check, check, check}
	}
	// The block comment for a completed row on another commit names both
	// commits without saying which is newer: the head can move while the
	// command runs, so the comparison commit is not always the latest.
	const staleRowGuidance = "The `staging` check for this PR was recorded on commit `0123456`, but this apply read the schema at commit `abcdef1`."

	setup := func(t *testing.T, results []*storage.Check) (*Handler, *sequenceCheckStore, chan string) {
		t.Helper()
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 1)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 99}))
		})

		checks := &sequenceCheckStore{results: results}
		installClient := ghclient.NewInstallationClient(client, testLogger())
		service := api.New(&sequenceStorage{checks: checks}, &api.ServerConfig{}, nil, testLogger())
		t.Cleanup(func() { utils.CloseAndLog(service) })

		return &Handler{
			service:                    service,
			ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
			logger:                     testLogger(),
			priorEnvCheckMaxAttempts:   attempts,
			priorEnvCheckRetryInterval: time.Nanosecond,
		}, checks, comments
	}

	t.Run("success on an earlier commit blocks", func(t *testing.T) {
		h, checks, comments := setup(t, repeat(successOn(commitA)))

		blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, commitB, stagingDB, "mysql", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked, "a staging success recorded on an earlier commit must not allow a production apply")
		assert.Equal(t, attempts, checks.calls, "a row for another commit is retried before blocking")

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked")
			assert.Contains(t, body, staleRowGuidance)
			assert.Contains(t, body, "schemabot plan -e staging")
			assert.NotContains(t, body, "could not find a completed")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for earlier-commit block comment")
		}
	})

	// A completed non-success row on another commit gets the re-check guidance,
	// not the outcome it recorded: that outcome was for a commit other than the
	// one being applied, so fixing or applying staging as it stands would be
	// the wrong first step.
	for _, tc := range []struct {
		name       string
		conclusion string
		outcome    string
	}{
		{name: "failure on an earlier commit asks for a re-check on the head", conclusion: checkConclusionFailure, outcome: "Fix the issue and re-apply staging"},
		{name: "action_required on an earlier commit asks for a re-check on the head", conclusion: checkConclusionActionRequired, outcome: "Apply staging first"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, checks, comments := setup(t, repeat(rowOn(commitA, checkStatusCompleted, tc.conclusion)))

			blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, commitB, stagingDB, "mysql", "production", "staging", 12345, false, testApplyRetry)
			require.NoError(t, err)
			assert.True(t, blocked)
			assert.Equal(t, attempts, checks.calls, "a completed row for another commit is retried before blocking")

			select {
			case body := <-comments:
				assert.Contains(t, body, staleRowGuidance)
				assert.Contains(t, body, "schemabot plan -e staging")
				assert.NotContains(t, body, tc.outcome,
					"the outcome recorded for another commit is not the reason to give")
			case <-time.After(2 * time.Second):
				require.FailNow(t, "timed out waiting for earlier-commit block comment")
			}
		})
	}

	// A running check is reported as running whichever commit it names: its
	// row is about to change, so waiting is the operator's next step either
	// way, and the head comparison applies once the row has completed.
	t.Run("in_progress on an earlier commit reports the check as running", func(t *testing.T) {
		h, checks, comments := setup(t, repeat(rowOn(commitA, checkStatusInProgress, "")))

		blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, commitB, stagingDB, "mysql", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked)
		assert.Equal(t, attempts, checks.calls, "a running row is retried before blocking")

		select {
		case body := <-comments:
			assert.Contains(t, body, "Staging is currently in progress. Wait for it to complete before applying to production.")
			assert.NotContains(t, body, "recorded on commit")
			assert.NotContains(t, body, "schemabot plan -e staging")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for in-progress block comment")
		}
	})

	// A completed non-success row on the head keeps reporting its own outcome:
	// the head comparison only changes the guidance for rows on another commit.
	t.Run("failure on the head commit reports the failure", func(t *testing.T) {
		h, checks, comments := setup(t, []*storage.Check{rowOn(commitB, checkStatusCompleted, checkConclusionFailure)})

		blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, commitB, stagingDB, "mysql", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked)
		assert.Equal(t, 1, checks.calls, "a completed row on the head is not retried")

		select {
		case body := <-comments:
			assert.Contains(t, body, "Staging failed. Fix the issue and re-apply staging before applying to production.")
			assert.NotContains(t, body, "recorded on commit")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for failed-prior-environment block comment")
		}
	})

	t.Run("success on the head commit allows", func(t *testing.T) {
		h, checks, comments := setup(t, []*storage.Check{successOn(commitB)})

		blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, commitB, stagingDB, "mysql", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.False(t, blocked, "a staging success recorded on the PR head must allow a production apply")
		assert.Equal(t, 1, checks.calls, "a success on the head commit needs no retry")

		select {
		case body := <-comments:
			require.FailNow(t, fmt.Sprintf("unexpected comment posted: %s", body))
		default:
		}
	})

	t.Run("row moving to the head commit during retries allows", func(t *testing.T) {
		h, checks, comments := setup(t, []*storage.Check{successOn(commitA), successOn(commitB)})

		blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, commitB, stagingDB, "mysql", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.False(t, blocked, "the plan for the new head landing within the retry window must allow the apply")
		assert.Equal(t, 2, checks.calls)

		select {
		case body := <-comments:
			require.FailNow(t, fmt.Sprintf("unexpected comment posted: %s", body))
		default:
		}
	})

	t.Run("unknown head commit stops the apply", func(t *testing.T) {
		h, checks, comments := setup(t, []*storage.Check{successOn(commitA)})

		blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, "", stagingDB, "mysql", "production", "staging", 12345, false, testApplyRetry)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "head commit is empty")
		assert.False(t, blocked)
		assert.Equal(t, 0, checks.calls, "the stored check state is not read when there is no head to compare it with")

		select {
		case body := <-comments:
			assert.Contains(t, body, "Could not verify staging status: failed to resolve the PR head commit.")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for fail-closed comment")
		}
	})

	// A durable attempt that cannot resolve the PR head still stops the apply,
	// but leaves the comment to the attempt that is allowed to post one, like
	// every other read failure in the gate.
	t.Run("unknown head commit on a durable attempt posts no comment", func(t *testing.T) {
		h, checks, comments := setup(t, []*storage.Check{successOn(commitA)})

		blocked, err := h.checkPriorEnvViaLocal(t.Context(), repo, pr, "", stagingDB, "mysql", "production", "staging", 12345, true, testApplyRetry)
		require.ErrorContains(t, err, "head commit is empty")
		assert.False(t, blocked)
		assert.Equal(t, 0, checks.calls)

		select {
		case body := <-comments:
			require.FailNow(t, fmt.Sprintf("no comment should be posted when retry comments are suppressed, got: %s", body))
		case <-time.After(200 * time.Millisecond):
		}
	})
}

func TestCheckPriorEnvironmentsWithProductionOnlyServerConfigChecksStaging(t *testing.T) {
	const (
		repo    = "octocat/hello-world"
		pr      = 1
		headSHA = "abc123"
	)

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)
	checkRunRequests := make(chan struct{}, 10)

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"head": map[string]any{"sha": headSHA, "ref": "feature"},
			"base": map[string]any{"sha": "base123", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user": map[string]any{"login": "testuser"},
		})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, r *http.Request) {
		checkRunRequests <- struct{}{}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total_count": 1,
			"check_runs": []map[string]any{
				{"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "action_required", "app": map[string]any{"slug": "schemabot"}},
			},
		})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
	service := api.New(&emptyStorage{}, &api.ServerConfig{
		AllowedEnvironments: []string{"production"},
		EnvironmentOrder:    []string{"staging", "production"},
		Databases: map[string]api.DatabaseConfig{
			"orders": {
				Type: "mysql",
				Environments: map[string]api.EnvironmentConfig{
					"production": {Deployment: "default", Target: "orders"},
				},
			},
		},
	}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })

	h := &Handler{
		service:                    service,
		ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                     testLogger(),
		priorEnvCheckMaxAttempts:   1,
		priorEnvCheckRetryInterval: time.Nanosecond,
	}

	blocked, err := h.checkPriorEnvironments(t.Context(), repo, pr, headSHA,
		"orders", "mysql", "production", []string{"staging", "production"}, 12345, false, testApplyRetry)
	require.NoError(t, err)
	assert.True(t, blocked, "production blocks when the environment list includes staging before production")

	select {
	case <-checkRunRequests:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "expected staging GitHub check lookup")
	}
	select {
	case body := <-comments:
		assert.Contains(t, body, "staging")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for staging block comment")
	}

	schemaResult := &ghclient.SchemaRequestResult{Database: "orders", Type: "mysql"}
	require.NoError(t, h.attachServerEnvironments(schemaResult, "production"))
	assert.Equal(t, []string{"production"}, schemaResult.Environments)

	blocked, err = h.checkPriorEnvironments(t.Context(), repo, pr, headSHA,
		"orders", "mysql", "production", schemaResult.Environments, 12345, false, testApplyRetry)
	require.NoError(t, err)
	assert.True(t, blocked, "production blocks on staging even when this server only has a production target for the database")

	select {
	case <-checkRunRequests:
	case <-time.After(2 * time.Second):
		require.FailNow(t, "expected staging GitHub check lookup")
	}
	select {
	case body := <-comments:
		assert.Contains(t, body, "staging")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for staging block comment")
	}
}

// TestCheckPriorEnvironmentsWithDatabaseOverrideGatesOnOverrideOrder covers a
// production-owning scoped deployment whose database overrides the server-wide
// promotion order (qa → sandbox → production instead of qa → staging →
// production): a production apply must verify the override's prior
// environments through peer aggregate Check Runs — blocking on sandbox even
// while the server order's staging check is green — and an apply targeting an
// environment absent from the override must fail closed with the override
// order in the comment so the operator sees which list gated the apply.
func TestCheckPriorEnvironmentsWithDatabaseOverrideGatesOnOverrideOrder(t *testing.T) {
	const (
		repo    = "octocat/hello-world"
		pr      = 1
		headSHA = "abc123"
	)

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 10)

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"head": map[string]any{"sha": headSHA, "ref": "feature"},
			"base": map[string]any{"sha": "base123", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user": map[string]any{"login": "testuser"},
		})
	})
	// Real GitHub filters check runs server-side by the check_name query
	// param; the gate depends on that filter, so the mock must honor it.
	checkRunsByName := map[string]map[string]any{
		"SchemaBot (qa)":      {"id": 1, "name": "SchemaBot (qa)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
		"SchemaBot (staging)": {"id": 2, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
		"SchemaBot (sandbox)": {"id": 3, "name": "SchemaBot (sandbox)", "status": "completed", "conclusion": "action_required", "app": map[string]any{"slug": "schemabot"}},
	}
	checkRunLookups := make(chan string, 10)
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, r *http.Request) {
		name := r.URL.Query().Get("check_name")
		checkRunLookups <- name
		runs := []map[string]any{}
		if run, ok := checkRunsByName[name]; ok {
			runs = append(runs, run)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total_count": len(runs),
			"check_runs":  runs,
		})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
	service := api.New(&emptyStorage{}, &api.ServerConfig{
		AllowedEnvironments: []string{"production"},
		EnvironmentOrder:    []string{"qa", "staging", "production"},
		Databases: map[string]api.DatabaseConfig{
			"bureau": {
				Type:             "mysql",
				EnvironmentOrder: []string{"qa", "sandbox", "production"},
				Environments: map[string]api.EnvironmentConfig{
					"production": {Deployment: "default", Target: "bureau"},
				},
			},
		},
	}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })

	h := &Handler{
		service:                    service,
		ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                     testLogger(),
		priorEnvCheckMaxAttempts:   1,
		priorEnvCheckRetryInterval: time.Nanosecond,
	}

	// A production apply walks the override's prior environments: qa passes,
	// sandbox blocks — the server order's green staging check must not
	// satisfy the gate.
	blocked, err := h.checkPriorEnvironments(t.Context(), repo, pr, headSHA,
		"bureau", "mysql", "production", []string{"production"}, 12345, false, testApplyRetry)
	require.NoError(t, err)
	assert.True(t, blocked, "sandbox action_required must block production despite a green staging check")

	for _, checkName := range []string{"SchemaBot (qa)", "SchemaBot (sandbox)"} {
		select {
		case name := <-checkRunLookups:
			assert.Equal(t, checkName, name, "gate must look up the override's prior environment check")
		case <-time.After(2 * time.Second):
			require.FailNow(t, fmt.Sprintf("expected GitHub check lookup for %s", checkName))
		}
	}
	select {
	case body := <-comments:
		assert.Contains(t, body, "[Open the sandbox check](https://github.com/octocat/hello-world/runs/3)")
		assert.NotContains(t, body, "schemabot apply -e sandbox")
		assert.NotContains(t, body, "staging")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for sandbox block comment")
	}

	// An apply targeting an environment absent from the override fails closed
	// with the database's effective order rendered in the comment.
	blocked, err = h.checkPriorEnvironments(t.Context(), repo, pr, headSHA,
		"bureau", "mysql", "staging", []string{"production"}, 12345, false, testApplyRetry)
	require.NoError(t, err)
	assert.True(t, blocked, "environment absent from the database override must fail closed")

	select {
	case body := <-comments:
		assert.Contains(t, body, "`staging` is not in the configured promotion order")
		assert.Contains(t, body, "Configured promotion order: `qa` → `sandbox` → `production`")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for unlisted-environment block comment")
	}
	select {
	case name := <-checkRunLookups:
		require.FailNow(t, fmt.Sprintf("unlisted-environment guard must fail closed before any GitHub check lookup, got lookup for %s", name))
	default:
	}
}

// TestCheckPriorEnvironmentsCrossDeploymentAppTrust covers the split-deployment
// topology where each environment is owned by a separate SchemaBot deployment
// with its own GitHub App: the production deployment verifies staging through
// the "SchemaBot (staging)" aggregate Check Run, which was created by the
// staging deployment's App, not its own. The promotion gate must accept that
// sibling App's check when its slug is configured as trusted — and must keep
// failing closed when it is not, so an unconfigured deployment never trusts a
// check it cannot attribute to a SchemaBot App.
func TestCheckPriorEnvironmentsCrossDeploymentAppTrust(t *testing.T) {
	const (
		repo        = "octocat/hello-world"
		pr          = 1
		headSHA     = "abc123"
		ownSlug     = "schemabot-production"
		siblingSlug = "schemabot-staging"
	)

	productionScopedConfig := func() *api.ServerConfig {
		return &api.ServerConfig{
			AllowedEnvironments: []string{"production"},
			EnvironmentOrder:    []string{"staging", "production"},
			Databases: map[string]api.DatabaseConfig{
				"orders": {
					Type: "mysql",
					Environments: map[string]api.EnvironmentConfig{
						"production": {Deployment: "default", Target: "orders"},
					},
				},
			},
		}
	}

	setup := func(t *testing.T, installClient *ghclient.InstallationClient) (*Handler, chan string) {
		t.Helper()
		comments := make(chan string, 10)

		service := api.New(&emptyStorage{}, productionScopedConfig(), nil, testLogger())
		t.Cleanup(func() { utils.CloseAndLog(service) })

		return &Handler{
			service:                    service,
			ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
			logger:                     testLogger(),
			priorEnvCheckMaxAttempts:   1,
			priorEnvCheckRetryInterval: time.Nanosecond,
		}, comments
	}

	registerGitHubEndpoints := func(t *testing.T, mux *http.ServeMux, comments chan string) {
		t.Helper()
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"head": map[string]any{"sha": headSHA, "ref": "feature"},
				"base": map[string]any{"sha": "base123", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
				"user": map[string]any{"login": "testuser"},
			})
		})
		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 1,
				"check_runs": []map[string]any{
					{"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": siblingSlug}},
				},
			})
		})
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})
	}

	t.Run("trusted sibling app check satisfies the promotion gate", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), ownSlug, siblingSlug)
		h, comments := setup(t, installClient)
		registerGitHubEndpoints(t, mux, comments)

		blocked, err := h.checkPriorEnvironments(t.Context(), repo, pr, headSHA,
			"orders", "mysql", "production", []string{"production"}, 12345, false, testApplyRetry)

		require.NoError(t, err)
		assert.False(t, blocked, "a passing staging aggregate check from the trusted staging deployment App must allow production apply")
		select {
		case body := <-comments:
			require.FailNow(t, fmt.Sprintf("unexpected comment posted: %s", body))
		default:
		}
	})

	t.Run("unconfigured sibling app check fails closed", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), ownSlug)
		h, comments := setup(t, installClient)
		registerGitHubEndpoints(t, mux, comments)

		blocked, err := h.checkPriorEnvironments(t.Context(), repo, pr, headSHA,
			"orders", "mysql", "production", []string{"production"}, 12345, false, testApplyRetry)

		require.NoError(t, err)
		assert.True(t, blocked, "a staging aggregate check from an unconfigured App must not satisfy the promotion gate")
		select {
		case body := <-comments:
			assert.Contains(t, body, "`schemabot-staging`")
			assert.Contains(t, body, "trusted-check-app-slugs")
			assert.NotContains(t, body, "could not find a completed `staging` check")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "timed out waiting for staging block comment")
		}
	})
}

// TestCheckPriorEnvironmentsScopedTargetMissingFromOrderFailsClosed covers a
// scoped SchemaBot instance (allowed_environments is configured) applying to an
// environment that this instance handles but that the operator omitted from the
// configured promotion order. The command reaches the gate because the target
// environment is allowed, yet the promotion order cannot place it among its
// prior environments. SchemaBot cannot determine which environments must be
// applied first, so it cannot enforce staging-first ordering. The apply must
// fail closed with a configuration error instead of falling back to this
// instance's local environment list, which would silently skip prior
// environments owned by other instances.
func TestCheckPriorEnvironmentsScopedTargetMissingFromOrderFailsClosed(t *testing.T) {
	const (
		repo    = "octocat/hello-world"
		pr      = 1
		headSHA = "abc123"
	)

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	installClient := ghclient.NewInstallationClient(client, testLogger())
	service := api.New(&emptyStorage{}, &api.ServerConfig{
		AllowedEnvironments: []string{"production", "canary"},
		EnvironmentOrder:    []string{"staging", "production"},
		Databases: map[string]api.DatabaseConfig{
			"orders": {
				Type: "mysql",
				Environments: map[string]api.EnvironmentConfig{
					"canary": {Deployment: "default", Target: "orders"},
				},
			},
		},
	}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })

	h := &Handler{
		service:                    service,
		ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                     testLogger(),
		priorEnvCheckMaxAttempts:   1,
		priorEnvCheckRetryInterval: time.Nanosecond,
	}

	blocked, err := h.checkPriorEnvironments(t.Context(), repo, pr, headSHA,
		"orders", "mysql", "canary", []string{"canary"}, 12345, false, testApplyRetry)
	require.NoError(t, err)
	assert.True(t, blocked, "scoped instance must fail closed when an allowed target environment is absent from the promotion order")

	select {
	case body := <-comments:
		assert.Contains(t, body, "Apply Blocked")
		assert.Contains(t, body, "`canary` is not in the configured promotion order")
		assert.Contains(t, body, "cannot enforce staging-first ordering")
		assert.Contains(t, body, "environment_order")
		assert.Contains(t, body, "`staging` → `production`")
	case <-time.After(2 * time.Second):
		require.FailNow(t, "timed out waiting for unlisted-environment config error comment")
	}

	dp := requirePromotionConfigErrorBlockDataPoint(t, reader)
	assert.Equal(t, int64(1), dp.Value, "the config-error block must increment the metric exactly once")
	assertStringAttr(t, dp.Attributes, "repository", repo)
	assertStringAttr(t, dp.Attributes, "database", "orders")
	assertStringAttr(t, dp.Attributes, "environment", "canary")
}

// requirePromotionConfigErrorBlockDataPoint collects metrics from the reader and
// returns the single data point for the promotion config-error block counter,
// failing the test if the metric is absent or has more than one data point.
func requirePromotionConfigErrorBlockDataPoint(t *testing.T, reader *sdkmetric.ManualReader) metricdata.DataPoint[int64] {
	t.Helper()

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))

	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "schemabot.promotion.config_error_blocks_total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "promotion config error block metric must be an int64 sum")
			require.Len(t, sum.DataPoints, 1, "expected exactly one promotion config error block data point")
			return sum.DataPoints[0]
		}
	}

	require.FailNow(t, "schemabot.promotion.config_error_blocks_total metric not found")
	return metricdata.DataPoint[int64]{}
}

func assertStringAttr(t *testing.T, set attribute.Set, key, want string) {
	t.Helper()
	got, ok := set.Value(attribute.Key(key))
	assert.True(t, ok, "metric data point must carry the %q attribute", key)
	assert.Equal(t, want, got.AsString(), "metric attribute %q", key)
}

// TestCheckPriorEnvironmentsScopedTargetInOrderAllowsApply covers a scoped
// SchemaBot instance applying to an environment that is in the configured
// promotion order, with all prior environments verified successfully. The
// staging-first config-error gate must not trip: the apply proceeds and no
// configuration-error comment is posted.
func TestCheckPriorEnvironmentsScopedTargetInOrderAllowsApply(t *testing.T) {
	const (
		repo    = "octocat/hello-world"
		pr      = 1
		headSHA = "abc123"
	)

	client, mux := setupGitHubServer(t)
	comments := make(chan string, 1)

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"head": map[string]any{"sha": headSHA, "ref": "feature"},
			"base": map[string]any{"sha": "base123", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user": map[string]any{"login": "testuser"},
		})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total_count": 1,
			"check_runs": []map[string]any{
				{"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
			},
		})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})

	installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
	service := api.New(&emptyStorage{}, &api.ServerConfig{
		AllowedEnvironments: []string{"production"},
		EnvironmentOrder:    []string{"staging", "production"},
		Databases: map[string]api.DatabaseConfig{
			"orders": {
				Type: "mysql",
				Environments: map[string]api.EnvironmentConfig{
					"production": {Deployment: "default", Target: "orders"},
				},
			},
		},
	}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })

	h := &Handler{
		service:                    service,
		ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
		logger:                     testLogger(),
		priorEnvCheckMaxAttempts:   1,
		priorEnvCheckRetryInterval: time.Nanosecond,
	}

	blocked, err := h.checkPriorEnvironments(t.Context(), repo, pr, headSHA,
		"orders", "mysql", "production", []string{"production"}, 12345, false, testApplyRetry)
	require.NoError(t, err)
	assert.False(t, blocked, "in-order target with a passing prior environment check should be allowed")

	select {
	case body := <-comments:
		require.FailNow(t, fmt.Sprintf("unexpected comment posted: %s", body))
	case <-time.After(100 * time.Millisecond):
	}
}

func TestCheckPriorEnvViaGitHub(t *testing.T) {
	const (
		repo    = "octocat/hello-world"
		pr      = 1
		headSHA = "abc123"
	)

	// setupCheckRunServer creates a mock GitHub server with PR fetch and optional
	// comment capture, plus a check-runs endpoint that returns the given check runs.
	setupCheckRunServerWithMux := func(t *testing.T, checkRuns []map[string]any, configs ...*api.ServerConfig) (*Handler, chan string, *http.ServeMux) {
		t.Helper()

		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"head": map[string]any{"sha": headSHA, "ref": "feature"},
				"base": map[string]any{"sha": "base123", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
				"user": map[string]any{"login": "testuser"},
			})
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, r *http.Request) {
			// GitHub applies the check_name query parameter server-side; the
			// gate depends on that filter, so the mock must honor it too.
			matched := checkRuns
			if name := r.URL.Query().Get("check_name"); name != "" {
				matched = nil
				for _, run := range checkRuns {
					if run["name"] == name {
						matched = append(matched, run)
					}
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": len(matched),
				"check_runs":  matched,
			})
		})

		installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
		factory := &fakeClientFactory{client: installClient}
		config := &api.ServerConfig{}
		if len(configs) > 0 {
			config = configs[0]
		}
		service := api.New(&emptyStorage{}, config, nil, testLogger())
		t.Cleanup(func() { utils.CloseAndLog(service) })

		h := &Handler{
			service:                    service,
			ghClients:                  ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                     testLogger(),
			priorEnvCheckMaxAttempts:   1,
			priorEnvCheckRetryInterval: time.Nanosecond,
		}

		return h, comments, mux
	}
	setupCheckRunServer := func(t *testing.T, checkRuns []map[string]any, configs ...*api.ServerConfig) (*Handler, chan string) {
		t.Helper()
		h, comments, _ := setupCheckRunServerWithMux(t, checkRuns, configs...)
		return h, comments
	}

	// servePushedHead serves the PR's commits, oldest first and ending at the
	// head, and the staging Check Runs on the commits before the head, keyed by
	// commit SHA. It counts the check-run reads on earlier commits so a test can
	// pin how far back the gate looks.
	servePushedHead := func(t *testing.T, mux *http.ServeMux, commits []string, earlierRuns map[string][]map[string]any) *atomic.Int32 {
		t.Helper()
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/commits", func(w http.ResponseWriter, _ *http.Request) {
			listed := make([]map[string]any, 0, len(commits))
			for _, sha := range commits {
				listed = append(listed, map[string]any{"sha": sha})
			}
			_ = json.NewEncoder(w).Encode(listed)
		})
		var earlierReads atomic.Int32
		mux.HandleFunc("GET /repos/octocat/hello-world/commits/{sha}/check-runs", func(w http.ResponseWriter, r *http.Request) {
			earlierReads.Add(1)
			runs := earlierRuns[r.PathValue("sha")]
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": len(runs),
				"check_runs":  runs,
			})
		})
		return &earlierReads
	}

	t.Run("staging check success allows proceed", func(t *testing.T) {
		h, comments := setupCheckRunServer(t, []map[string]any{
			{"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
		})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.False(t, blocked)

		select {
		case body := <-comments:
			require.FailNow(t, fmt.Sprintf("unexpected comment posted: %s", body))
		default:
		}
	})

	t.Run("custom check name success allows proceed", func(t *testing.T) {
		h, comments := setupCheckRunServer(t, []map[string]any{
			{"id": 1, "name": "SchemaBot X (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
		}, &api.ServerConfig{GitHub: api.GitHubConfig{CheckName: "SchemaBot X"}})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.False(t, blocked)

		select {
		case body := <-comments:
			require.FailNow(t, fmt.Sprintf("unexpected comment posted: %s", body))
		default:
		}
	})

	// Several scoped deployments can promote from one shared prior-environment
	// deployment that publishes its aggregate Check Run under a different base
	// name. The promotion-check-name override points the gate at that
	// deployment's Check Run instead of this deployment's own base, so the
	// shared prior environment's passing check unblocks the apply.
	t.Run("promotion check name override queries the shared deployment's check", func(t *testing.T) {
		h, comments := setupCheckRunServer(t, []map[string]any{
			{"id": 1, "name": "SchemaBot Shared (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
		}, &api.ServerConfig{GitHub: api.GitHubConfig{
			CheckName:            "SchemaBot X",
			PromotionCheckName:   "SchemaBot Shared",
			TrustedCheckAppSlugs: []string{"schemabot"},
		}})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.False(t, blocked)

		select {
		case body := <-comments:
			require.FailNow(t, fmt.Sprintf("unexpected comment posted: %s", body))
		default:
		}
	})

	// With the override configured the gate queries only the overridden name:
	// a passing check under this deployment's own base is not the shared prior
	// environment's aggregate and must not satisfy the gate.
	t.Run("override redirects the gate away from the deployment's own check name", func(t *testing.T) {
		h, _ := setupCheckRunServer(t, []map[string]any{
			{"id": 1, "name": "SchemaBot X (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
		}, &api.ServerConfig{GitHub: api.GitHubConfig{
			CheckName:            "SchemaBot X",
			PromotionCheckName:   "SchemaBot Shared",
			TrustedCheckAppSlugs: []string{"schemabot"},
		}})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked, "the gate must query only the overridden check name")
	})

	for _, tc := range []struct {
		name          string
		secondPending bool
		tenant        string
		want          []string
	}{
		{"one other database", false, "payments", []string{"**Staging database with pending schema changes**: `accounts`", "\n```\nschemabot apply -e staging -d accounts --tenant payments\n```"}},
		{"several databases", true, "", []string{"**2 staging databases have pending schema changes.**", "| `accounts` | `schemabot apply -e staging -d accounts` |\n| `ledger` | `schemabot apply -e staging -d ledger` |"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pending := &storage.Check{DatabaseName: "accounts", DatabaseType: "mysql", Environment: "staging", HasChanges: true, Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired}
			checks := []*storage.Check{{DatabaseName: "orders", Environment: "staging", Status: checkStatusCompleted, Conclusion: checkConclusionSuccess}, pending}
			if tc.secondPending {
				second := *pending
				second.DatabaseName = "ledger"
				checks = append([]*storage.Check{&second, pending, &second}, checks...)
			}
			title, summary := (aggregateRender{Contributions: checks, Conclusion: checkConclusionActionRequired, Tenant: tc.tenant}).text()
			h, comments := setupCheckRunServer(t, []map[string]any{{
				"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "action_required",
				"output": map[string]any{"title": title, "summary": summary}, "app": map[string]any{"slug": "schemabot"},
			}})
			blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
			require.NoError(t, err)
			require.True(t, blocked)
			require.Len(t, comments, 1)
			body := <-comments
			assert.Contains(t, body, "**Production database requested**: `orders`")
			assert.NotContains(t, body, "-d orders")
			for _, fragment := range tc.want {
				assert.Contains(t, body, fragment)
			}
		})
	}

	t.Run("staging check pending blocks apply", func(t *testing.T) {
		h, comments := setupCheckRunServer(t, []map[string]any{
			{"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "action_required", "app": map[string]any{"slug": "schemabot"}},
		})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked)
		assert.Contains(t, requireComment(t, comments, "legacy aggregate"), "[Open the staging check](https://github.com/octocat/hello-world/runs/1)")
	})

	// A staging aggregate that concluded action_required because an apply is
	// stopped blocks production the same way, but the remedy is to start that
	// apply again: a fresh staging apply would be refused while the stopped one
	// holds the database. Other markerless results link to the check for guidance.
	for _, tc := range []struct {
		name    string
		title   string
		want    string
		notWant string
	}{
		{name: "one stopped apply asks for it to be started", title: "1 apply stopped",
			want: "Staging has a stopped apply. Start it again with the command on its progress comment.", notWant: "Apply staging first"},
		{name: "several stopped applies ask for them to be started", title: "3 applies stopped",
			want: "Staging has a stopped apply.", notWant: "Apply staging first"},
		{name: "legacy pending check", title: "1 apply pending",
			want: "The staging check is blocking this apply.", notWant: "has pending changes"},
		{name: "mixed pending and stopped", title: "1 apply pending (1 stopped)",
			want: "[Open the staging check](https://github.com/octocat/hello-world/runs/1)", notWant: "has pending changes"},
		{name: "missing participant report", title: "1 participant deployment has not reported",
			want: "**Production database requested**: `orders`", notWant: "has pending changes"},
	} {
		t.Run("staging check action_required: "+tc.name, func(t *testing.T) {
			h, comments := setupCheckRunServer(t, []map[string]any{
				{"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "action_required",
					"output": map[string]any{"title": tc.title}, "app": map[string]any{"slug": "schemabot"}},
			})

			blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
			require.NoError(t, err)
			assert.True(t, blocked, "an action_required staging aggregate blocks production whatever holds it")

			select {
			case body := <-comments:
				assert.Contains(t, body, "Apply Blocked")
				assert.Contains(t, body, tc.want)
				assert.NotContains(t, body, tc.notWant)
				assert.NotContains(t, body, "schemabot apply -e staging")
			default:
				require.FailNow(t, "expected a comment explaining the blocked apply")
			}
		})
	}

	t.Run("no staging check blocks apply", func(t *testing.T) {
		h, comments := setupCheckRunServer(t, []map[string]any{})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked)

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked")
			assert.Contains(t, body, "could not find a completed `staging` check")
			assert.Contains(t, body, "schemabot plan -e staging")
			assert.NotContains(t, body, "Retry the apply command")
		default:
			require.FailNow(t, "expected a comment explaining the missing prior environment check")
		}
	})

	// A push lands moments before an operator applies production. The staging
	// deployment checked the previous head and is still planning the new one,
	// so the head has no staging Check Run yet. The apply stays blocked, and
	// the comment says to wait for the staging check on the new commit rather
	// than to plan staging by hand.
	t.Run("staging check on an earlier commit but not yet on the head says to wait", func(t *testing.T) {
		h, comments, mux := setupCheckRunServerWithMux(t, []map[string]any{})
		earlierReads := servePushedHead(t, mux, []string{"first111", "prev222", headSHA}, map[string][]map[string]any{
			"prev222": {{"id": 7, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}}},
		})

		scoped := templates.ApplyRetry("production", "orders", templates.ApplyCommandOptions{Target: "us-east-1"})
		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, scoped)
		require.NoError(t, err)
		assert.True(t, blocked, "a staging check on an earlier commit must not satisfy the gate for the head")
		assert.Equal(t, int32(1), earlierReads.Load(), "the gate stops at the newest earlier commit that has a staging check")

		select {
		case body := <-comments:
			assert.Contains(t, body, "⏳ Apply Blocked")
			assert.Contains(t, body, "The `SchemaBot (staging)` check last ran on commit `prev222`. It has not run on the latest commit `abc123` yet.")
			assert.Contains(t, body, "Wait for the `SchemaBot (staging)` check on `abc123` to finish.")
			assert.Contains(t, body, "schemabot apply -e production -d orders --target us-east-1",
				"the retry names the apply the operator sent, scope and options included")
			assert.Contains(t, body, "If the check has not appeared on `abc123` within a few minutes, plan `staging` to create it:")
			assert.NotContains(t, body, "could not find a completed")
		default:
			require.FailNow(t, "expected a comment explaining the blocked apply")
		}
	})

	// The gate looks back only a few commits for an earlier staging check, so a
	// PR that staging has never checked costs a bounded number of reads and
	// gets the guidance to plan staging.
	t.Run("no staging check on the commits before the head asks for a staging plan", func(t *testing.T) {
		h, comments, mux := setupCheckRunServerWithMux(t, []map[string]any{})
		earlierReads := servePushedHead(t, mux, []string{"c1", "c2", "c3", "c4", "c5", headSHA}, map[string][]map[string]any{
			"c1": {{"id": 7, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}}},
		})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked)
		assert.Equal(t, int32(maxEarlierCommitsForPriorEnvCheck), earlierReads.Load())

		select {
		case body := <-comments:
			assert.Contains(t, body, "could not find a completed `staging` check")
			assert.Contains(t, body, "schemabot plan -e staging")
		default:
			require.FailNow(t, "expected a comment explaining the missing prior environment check")
		}
	})

	// Only a trusted SchemaBot App's check on an earlier commit shows that the
	// staging deployment checks this PR. A same-named run from another App does
	// not, so the comment keeps the guidance to plan staging.
	t.Run("untrusted staging check on an earlier commit asks for a staging plan", func(t *testing.T) {
		h, comments, mux := setupCheckRunServerWithMux(t, []map[string]any{})
		servePushedHead(t, mux, []string{"prev222", headSHA}, map[string][]map[string]any{
			"prev222": {{"id": 7, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "github-actions"}}},
		})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked)

		select {
		case body := <-comments:
			assert.Contains(t, body, "could not find a completed `staging` check")
			assert.NotContains(t, body, "last ran on commit")
		default:
			require.FailNow(t, "expected a comment explaining the missing prior environment check")
		}
	})

	// The head can move between the gate's PR read and its commit list. A list
	// that ends at another commit says nothing about the head the gate read, so
	// the comment keeps the guidance to plan staging.
	t.Run("commit list ending at another head asks for a staging plan", func(t *testing.T) {
		h, comments, mux := setupCheckRunServerWithMux(t, []map[string]any{})
		earlierReads := servePushedHead(t, mux, []string{"prev222", headSHA, "newer333"}, map[string][]map[string]any{
			"prev222": {{"id": 7, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}}},
		})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked)
		assert.Zero(t, earlierReads.Load())

		select {
		case body := <-comments:
			assert.Contains(t, body, "could not find a completed `staging` check")
		default:
			require.FailNow(t, "expected a comment explaining the missing prior environment check")
		}
	})

	t.Run("staging check in progress blocks apply", func(t *testing.T) {
		h, _ := setupCheckRunServer(t, []map[string]any{
			{"id": 1, "name": "SchemaBot (staging)", "status": "in_progress", "conclusion": "", "app": map[string]any{"slug": "schemabot"}},
		})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked)
	})

	// A repository contributor can create a GitHub Actions job whose name matches
	// the staging instance's aggregate Check Run. The promotion gate must only
	// trust Check Runs created by trusted SchemaBot GitHub Apps, so a passing
	// same-named run from another app blocks the production apply — and the
	// blocked comment names the untrusted app and points at the trust config
	// instead of suggesting a staging re-plan that cannot fix it.
	t.Run("same-named foreign-app success run blocks apply", func(t *testing.T) {
		h, comments := setupCheckRunServer(t, []map[string]any{
			{"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "github-actions"}},
		})

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.True(t, blocked, "a foreign-app check run must not satisfy the promotion gate")

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked")
			assert.Contains(t, body, "`github-actions`")
			assert.Contains(t, body, "does not trust")
			assert.Contains(t, body, "trusted-check-app-slugs")
			assert.Contains(t, body, "will not resolve this")
			assert.NotContains(t, body, "could not find a completed `staging` check")
		default:
			require.FailNow(t, "expected a comment explaining the untrusted prior environment check")
		}
	})

	// When SchemaBot does not know its own GitHub App slug it cannot verify
	// which app created the staging Check Run, so the promotion gate returns an
	// error even though a same-named passing run exists.
	t.Run("unknown own app slug returns error", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"head": map[string]any{"sha": headSHA, "ref": "feature"},
				"base": map[string]any{"sha": "base123", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
				"user": map[string]any{"login": "testuser"},
			})
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": 1,
				"check_runs": []map[string]any{
					{"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
				},
			})
		})

		installClient := ghclient.NewInstallationClient(client, testLogger())
		h := &Handler{
			ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
			logger:                     testLogger(),
			priorEnvCheckMaxAttempts:   1,
			priorEnvCheckRetryInterval: time.Nanosecond,
		}

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.Error(t, err)
		assert.False(t, blocked)

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked")
			assert.Contains(t, body, "staging")
		default:
			require.FailNow(t, "expected a comment explaining the verification failure")
		}
	})

	// This covers the cross-instance race where the production SchemaBot instance
	// checks GitHub before the staging instance's aggregate Check Run has become
	// visible. SchemaBot should retry briefly, accept the staging success, and
	// still fail closed if the check never appears.
	t.Run("missing staging check retries before allowing success", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)
		checkCalls := 0

		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"head": map[string]any{"sha": headSHA, "ref": "feature"},
				"base": map[string]any{"sha": "base123", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
				"user": map[string]any{"login": "testuser"},
			})
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
			checkCalls++
			checkRuns := []map[string]any{}
			if checkCalls > 1 {
				checkRuns = []map[string]any{
					{"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "success", "app": map[string]any{"slug": "schemabot"}},
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": len(checkRuns),
				"check_runs":  checkRuns,
			})
		})

		installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
		h := &Handler{
			ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: installClient}),
			logger:                     testLogger(),
			priorEnvCheckMaxAttempts:   2,
			priorEnvCheckRetryInterval: time.Nanosecond,
		}

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.NoError(t, err)
		assert.False(t, blocked, "retry should observe the prior environment success and allow apply")
		assert.Equal(t, 2, checkCalls)

		select {
		case body := <-comments:
			require.FailNow(t, fmt.Sprintf("unexpected comment posted: %s", body))
		default:
		}
	})

	t.Run("GitHub API failure returns error", func(t *testing.T) {
		client, mux := setupGitHubServer(t)
		comments := make(chan string, 10)

		// PR fetch succeeds
		mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"head": map[string]any{"sha": headSHA, "ref": "feature"},
				"base": map[string]any{"sha": "base123", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
				"user": map[string]any{"login": "testuser"},
			})
		})

		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
			var body struct {
				Body string `json:"body"`
			}
			require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
			comments <- body.Body
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
		})

		// Check runs endpoint returns a server error
		mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		})

		installClient := ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")
		factory := &fakeClientFactory{client: installClient}

		h := &Handler{
			ghClients:                  ghclient.NewSingleClientSet(defaultAppName, factory),
			logger:                     testLogger(),
			priorEnvCheckMaxAttempts:   1,
			priorEnvCheckRetryInterval: time.Nanosecond,
		}

		blocked, err := h.checkPriorEnvViaGitHub(t.Context(), repo, pr, "orders", "production", "staging", 12345, false, testApplyRetry)
		require.Error(t, err)
		assert.False(t, blocked)

		select {
		case body := <-comments:
			assert.Contains(t, body, "Apply Blocked")
			assert.Contains(t, body, "staging")
		default:
			require.FailNow(t, "expected a comment explaining the API failure")
		}
	})
}
