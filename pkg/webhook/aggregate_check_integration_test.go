//go:build integration

// Aggregate check-run and check-run-rerequest webhook integration tests.

package webhook

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/checkstate"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// TestE2EAggregateCheck verifies that a multi-env plan creates a single aggregate
// "SchemaBot" check run that rolls up per-database checks, and that the aggregate
// record is persisted in storage with the correct conclusion.
func TestE2EAggregateCheck(t *testing.T) {
	dbName := "webhook_aggregate_check"
	svc := setupE2EServiceMultiEnv(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	h := newE2EHandler(t, svc, client)

	// Trigger multi-env plan
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot plan",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// Drain the comment
	select {
	case <-result.comments:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for plan comment")
	}

	// Collect the aggregate check run (only aggregates are created, no per-database)
	var aggCR checkRunCapture
	select {
	case aggCR = <-result.checkRuns:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for aggregate check run")
	}

	assert.Equal(t, "SchemaBot", aggCR.Name)
	assert.Equal(t, "completed", aggCR.Status)
	assert.Equal(t, "action_required", aggCR.Conclusion)

	// Verify aggregate check record persisted in storage
	ctx := t.Context()
	aggCheck, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1,
		aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, aggCheck, "expected aggregate check record in storage")
	assert.Equal(t, "action_required", aggCheck.Conclusion)
	assert.Equal(t, "completed", aggCheck.Status)
	assert.True(t, aggCheck.HasChanges)
	assert.Equal(t, "abc123", aggCheck.HeadSHA)
}

// TestE2EAggregateCheckStaleCleanup verifies that when a new commit removes all schema
// changes from a PR, the stale per-database checks and aggregate check are re-created
// on the new HEAD SHA with "success" conclusion. This reproduces the scenario where a
// user pushes a commit that reverts their schema change.
func TestE2EAggregateCheckStaleCleanup(t *testing.T) {
	dbName := "webhook_aggregate_stale"
	svc := setupE2EServiceMultiEnv(t, dbName)
	ctx := t.Context()

	// Seed per-database checks and aggregate as if a plan already ran on the first commit.
	for _, env := range []string{"staging", "production"} {
		check := &storage.Check{
			Repository:   "octocat/hello-world",
			PullRequest:  1,
			HeadSHA:      "oldsha111",
			Environment:  env,
			DatabaseType: "mysql",
			DatabaseName: dbName,
			CheckRunID:   100,
			HasChanges:   true,
			Status:       checkStatusCompleted,
			Conclusion:   checkConclusionActionRequired,
		}
		require.NoError(t, svc.Storage().Checks().Upsert(ctx, check))
	}
	aggCheck := &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  aggregateSentinel,
		DatabaseType: aggregateSentinel,
		DatabaseName: aggregateSentinel,
		CheckRunID:   200,
		HasChanges:   true,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionActionRequired,
	}
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, aggCheck))

	// Set up fake GitHub server that returns NO changed files (simulating revert commit)
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// PR info with new HEAD SHA
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{
				Ref: new("feature-branch"),
				SHA: new("newsha222"),
			},
			Base: &gh.PullRequestBranch{
				Ref:  new("main"),
				SHA:  new("def456"),
				Repo: &gh.Repository{DefaultBranch: new("main")},
			},
			User: &gh.User{Login: new("testuser")},
		})
	})

	// Empty PR files — the revert commit means no schema files changed
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]*gh.CommitFile{})
	})

	// Capture check run creates and updates on the new SHA
	checkRuns := make(chan checkRunCapture, 10)
	stalePlanChecksCleaned := func() bool {
		for _, env := range []string{"staging", "production"} {
			check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, env, "mysql", dbName)
			if err != nil || check == nil {
				return false
			}
			if check.HeadSHA != "newsha222" || check.Conclusion != checkConclusionSuccess || check.HasChanges {
				return false
			}
		}
		return true
	}
	var prematurePassingAggregate atomic.Bool
	var checkRunIDCounter atomic.Int64
	checkRunIDCounter.Store(300)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Name == aggregateCheckName && body.Conclusion == checkConclusionSuccess && !stalePlanChecksCleaned() {
			prematurePassingAggregate.Store(true)
		}
		checkRuns <- body
		id := checkRunIDCounter.Add(1)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id})
	})
	mux.HandleFunc("PATCH /repos/octocat/hello-world/check-runs/", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.Name == aggregateCheckName && body.Conclusion == checkConclusionSuccess && !stalePlanChecksCleaned() {
			prematurePassingAggregate.Store(true)
		}
		checkRuns <- body
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	h := newE2EHandler(t, svc, client)

	// Send synchronize event with new HEAD SHA
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "synchronize",
		headSHA: "newsha222",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// cleanupStaleChecks marks the plan-only records as success and publishes the
	// aggregate. The passing-aggregate path should not race ahead while stale
	// action_required records still exist.
	select {
	case cr := <-checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, checkConclusionSuccess, cr.Conclusion)
		assert.False(t, prematurePassingAggregate.Load(), "passing aggregate was published before stale per-database records were cleaned")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for aggregate check run")
	}

	// Poll for per-database storage records to be updated by cleanupStaleChecks.
	for _, env := range []string{"staging", "production"} {
		deadline := time.After(5 * time.Second)
		for {
			check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, env, "mysql", dbName)
			if err == nil && check != nil && check.HeadSHA == "newsha222" {
				assert.Equal(t, checkConclusionSuccess, check.Conclusion)
				assert.False(t, check.HasChanges)
				assert.Empty(t, check.BlockingReason)
				break
			}
			select {
			case <-deadline:
				require.FailNow(t, fmt.Sprintf("timed out waiting for %s check to update to new SHA", env))
			case <-time.After(100 * time.Millisecond):
			}
		}
	}

	// Poll for aggregate storage update.
	var storedAgg *storage.Check
	deadline2 := time.After(5 * time.Second)
	for {
		storedAgg, _ = svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1,
			aggregateSentinel, aggregateSentinel, aggregateSentinel)
		if storedAgg != nil && storedAgg.HeadSHA == "newsha222" {
			break
		}
		select {
		case <-deadline2:
			require.FailNow(t, "timed out waiting for aggregate storage update")
		case <-time.After(100 * time.Millisecond):
		}
	}
	assert.Equal(t, checkConclusionSuccess, storedAgg.Conclusion)
	assert.False(t, storedAgg.HasChanges)
	assert.False(t, prematurePassingAggregate.Load(), "passing aggregate was published before stale per-database records were cleaned")
}

// TestE2ENewHeadPlanPreservesInProgressApplyOwnership verifies the case where
// an older commit has a running apply, then a newer commit is pushed and
// auto-planned. The running apply remains authoritative for the stored check
// state: the new commit's plan result must not take ownership or overwrite it,
// the aggregate on the new commit stays in_progress (blocking merge), and the
// apply's own completion still lands its real result.
func TestE2ENewHeadPlanPreservesInProgressApplyOwnership(t *testing.T) {
	dbName := "webhook_new_head_replans"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// Seed the old commit's running apply. In production this is the apply that
	// started before the author pushed a newer commit to the PR branch.
	apply := &storage.Apply{
		ApplyIdentifier: "apply-old-head",
		Database:        dbName,
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Running,
		Engine:          "spirit",
	}
	applyID, err := svc.Storage().Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply, err = svc.Storage().Applies().Get(ctx, applyID)
	require.NoError(t, err)
	require.NotNil(t, apply)

	// Seed old check state owned by that apply. ApplyID makes terminal updates
	// conditional, so the apply can only complete the check state it owns.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   100,
		ApplyID:      applyID,
		HasChanges:   true,
		Status:       checkStatusInProgress,
		Conclusion:   "",
	}))
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  aggregateSentinel,
		DatabaseType: aggregateSentinel,
		DatabaseName: aggregateSentinel,
		CheckRunID:   200,
		HasChanges:   true,
		Status:       checkStatusInProgress,
		Conclusion:   "",
	}))

	// Fake GitHub now serves the newer PR commit and schema files. Auto-plan
	// produces a plan result for the new commit, but the running apply keeps
	// ownership of the stored check state.
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "synchronize",
		headSHA: "abc123",
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// The aggregate is re-created on the new commit and stays in_progress
	// because the apply-owned per-database row still blocks it.
	select {
	case cr := <-result.checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, "abc123", cr.HeadSHA)
		assert.Equal(t, checkStatusInProgress, cr.Status)
		assert.Empty(t, cr.Conclusion)
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for new-head aggregate check run")
	}

	// The running apply keeps ownership: the new commit's plan result must not
	// overwrite the in-progress check state or clear the apply ID.
	check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, "oldsha111", check.HeadSHA)
	assert.Equal(t, checkStatusInProgress, check.Status)
	assert.Empty(t, check.Conclusion)
	assert.Equal(t, applyID, check.ApplyID)

	// The apply still owns the check state, so its completion lands the real
	// terminal result instead of missing ownership.
	apply.State = state.Apply.Completed
	updated, err := h.updateCheckRecordForApplyResult(ctx, "octocat/hello-world", 1, apply)
	require.NoError(t, err)
	assert.True(t, updated, "apply completion should update the check state it owns")

	check, err = svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionSuccess, check.Conclusion)
	assert.Equal(t, applyID, check.ApplyID)
}

func TestE2EAggregateCheckStaleCleanupBlocksStartedApply(t *testing.T) {
	dbName := "webhook_aggregate_stale_apply"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	apply := &storage.Apply{
		ApplyIdentifier: "apply-reverted-commit",
		Database:        dbName,
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Running,
		Engine:          "spirit",
	}
	applyID, err := svc.Storage().Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply, err = svc.Storage().Applies().Get(ctx, applyID)
	require.NoError(t, err)
	require.NotNil(t, apply)

	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   100,
		ApplyID:      applyID,
		HasChanges:   true,
		Status:       checkStatusInProgress,
		Conclusion:   "",
	}))

	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  aggregateSentinel,
		DatabaseType: aggregateSentinel,
		DatabaseName: aggregateSentinel,
		CheckRunID:   200,
		HasChanges:   true,
		Status:       checkStatusInProgress,
		Conclusion:   "",
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{
				Ref: new("feature-branch"),
				SHA: new("newsha222"),
			},
			Base: &gh.PullRequestBranch{
				Ref:  new("main"),
				SHA:  new("def456"),
				Repo: &gh.Repository{DefaultBranch: new("main")},
			},
			User: &gh.User{Login: new("testuser")},
		})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]*gh.CommitFile{})
	})

	checkRuns := make(chan checkRunCapture, 10)
	checkRunState := &fakeCheckRunStore{}
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		id := checkRunState.create(body)
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id})
	})
	mux.HandleFunc("PATCH /repos/octocat/hello-world/check-runs/", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		id, err := strconv.ParseInt(path.Base(r.URL.Path), 10, 64)
		if err != nil {
			http.Error(w, "invalid check run id", http.StatusBadRequest)
			return
		}
		checkRunState.update(id, body)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id})
	})
	registerCheckStatusRESTHandlersForAnyRef(mux, func() []checkStatusNode { return nil }, checkRunState)

	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "synchronize",
		headSHA: "newsha222",
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case cr := <-checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, "newsha222", cr.HeadSHA)
		assert.Equal(t, checkStatusInProgress, cr.Status)
		assert.Empty(t, cr.Conclusion)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for in-progress aggregate check run")
	}

	installClient := ghclient.NewInstallationClientWithSlug(client, h.logger, "schemabot")
	h.postPassingAggregates(ctx, installClient, "octocat/hello-world", 1, "newsha222", nil)
	select {
	case cr := <-checkRuns:
		require.NotEqual(t, checkConclusionSuccess, cr.Conclusion, "passing aggregate must not be published while a started apply blocks the PR")
	case <-time.After(250 * time.Millisecond):
	}

	check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, "newsha222", check.HeadSHA)
	assert.Equal(t, checkStatusInProgress, check.Status)
	assert.Empty(t, check.Conclusion)
	assert.True(t, check.HasChanges)
	assert.Equal(t, applyID, check.ApplyID)
	assert.Equal(t, schemaRemovedAfterApplyBlock.blockingReason, check.BlockingReason)
	assert.Equal(t, schemaRemovedAfterApplyBlock.message, check.ErrorMessage)

	apply.State = state.Apply.Completed
	updated, err := h.updateCheckRecordForApplyResult(ctx, "octocat/hello-world", 1, apply)
	require.NoError(t, err)
	assert.True(t, updated, "old apply completion should finish the owning row without marking it successful")

	check, err = svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionActionRequired, check.Conclusion)
	assert.Equal(t, schemaRemovedAfterApplyBlock.blockingReason, check.BlockingReason)
	assert.Equal(t, schemaRemovedAfterApplyBlock.message, check.ErrorMessage)

	h.updateAggregateCheck(ctx, installClient, "octocat/hello-world", 1, "newsha222")
	select {
	case cr := <-checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, checkStatusCompleted, cr.Status)
		assert.Equal(t, checkConclusionActionRequired, cr.Conclusion)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for terminal blocking aggregate check run")
	}
}

// TestE2EPassingAggregateOnNonSchemaPR verifies that when a PR doesn't touch schema
// files and allowed_environments is configured, passing aggregate checks are posted
// so branch protection isn't blocked. A one-line edit and a symlink between two
// documentation files could be symlinks by their line counts, so the listing reads
// their modes and the link's target, and neither is a schema input. When GitHub
// cannot build the PR's diff in time, the modes come from listing the changed
// files' directories instead, and the PR still passes.
func TestE2EPassingAggregateOnNonSchemaPR(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files []*gh.CommitFile
		// root is the head commit's root tree.
		root []*gh.TreeEntry
		// diffUnavailable makes GitHub answer the PR's compare diff with
		// 422 "The diff is taking too long to generate.", the same on
		// every delivery, so file modes have to come from directory
		// listings.
		diffUnavailable bool
	}{
		{
			name:  "multi-line documentation edit",
			files: []*gh.CommitFile{{Filename: new("README.md"), Status: new("modified"), Additions: new(3), Deletions: new(2)}},
		},
		{
			name:  "one-line documentation edit when GitHub cannot build the diff in time",
			files: []*gh.CommitFile{{Filename: new("README.md"), Status: new("modified"), Additions: new(1), Deletions: new(1)}},
			root: []*gh.TreeEntry{
				{Path: new("README.md"), Mode: new("100644"), Type: new("blob"), SHA: new("readme-blob")},
			},
			diffUnavailable: true,
		},
		{
			name: "one-line documentation edit and a documentation symlink",
			files: []*gh.CommitFile{
				{Filename: new("README.md"), Status: new("modified"), Additions: new(1), Deletions: new(1)},
				{Filename: new("CLAUDE.md"), Status: new("added"), Additions: new(1)},
			},
			root: []*gh.TreeEntry{
				{Path: new("README.md"), Mode: new("100644"), Type: new("blob"), SHA: new("readme-blob")},
				{Path: new("AGENTS.md"), Mode: new("100644"), Type: new("blob"), SHA: new("agents-blob")},
				{Path: new("CLAUDE.md"), Mode: new("120000"), Type: new("blob"), SHA: new("claude-link-blob")},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging", "production"})

			mux := http.NewServeMux()
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)

			client := gh.NewClient(nil)
			client.BaseURL, _ = url.Parse(server.URL + "/")

			// PR info
			mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(gh.PullRequest{
					Head: &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new("abc123")},
					Base: &gh.PullRequestBranch{Ref: new("main"), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
					User: &gh.User{Login: new("testuser")},
				})
			})

			// PR changed files — no schema files
			mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(tc.files)
			})

			// Git tree — no schemabot.yaml at the head or at the merge base
			mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(gh.Tree{SHA: new("abc123"), Entries: tc.root, Truncated: new(false)})
			})
			mux.HandleFunc("GET /repos/octocat/hello-world/git/ref/heads/main", func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(gh.Reference{Ref: new("refs/heads/main"), Object: &gh.GitObject{Type: new("commit"), SHA: new("tip123")}})
			})
			mux.HandleFunc("GET /repos/octocat/hello-world/compare/tip123...abc123", func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{"merge_base_commit": map[string]any{"sha": "def456"}})
			})
			mux.HandleFunc("GET /repos/octocat/hello-world/compare/def456...abc123", func(w http.ResponseWriter, _ *http.Request) {
				if tc.diffUnavailable {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusUnprocessableEntity)
					_, _ = io.WriteString(w, `{"message":"The diff is taking too long to generate.","status":"422"}`)
					return
				}
				writeCommitFilesDiff(t, w, tc.files, "CLAUDE.md")
			})
			// Directory listings answer the file modes the diff could not:
			// every directory asked for, at either commit, is the root.
			mux.HandleFunc("POST /graphql", func(w http.ResponseWriter, r *http.Request) {
				assert.True(t, tc.diffUnavailable, "file modes come from the diff when GitHub serves it")
				var body struct {
					Variables map[string]any `json:"variables"`
				}
				assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				ref, _ := body.Variables["ref"].(string)
				repository := map[string]any{"ref": map[string]any{"oid": ref}}
				for name := range body.Variables {
					if !strings.HasPrefix(name, "e") {
						continue
					}
					var entries []map[string]any
					for _, entry := range tc.root {
						mode, err := strconv.ParseInt(entry.GetMode(), 8, 0)
						assert.NoError(t, err)
						entries = append(entries, map[string]any{"name": entry.GetPath(), "mode": mode})
					}
					repository["d"+strings.TrimPrefix(name, "e")] = map[string]any{"entries": entries}
				}
				_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"repository": repository}})
			})
			mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/def456", func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(gh.Tree{SHA: new("def456"), Entries: []*gh.TreeEntry{
					{Path: new("README.md"), Mode: new("100644"), Type: new("blob"), SHA: new("old-readme-blob")},
				}, Truncated: new(false)})
			})
			mux.HandleFunc("GET /repos/octocat/hello-world/git/blobs/claude-link-blob", func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(gh.Blob{Content: new("AGENTS.md"), Encoding: new("utf-8")})
			})

			// Capture check runs
			checkRuns := make(chan checkRunCapture, 10)
			mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
				var body checkRunCapture
				_ = json.NewDecoder(r.Body).Decode(&body)
				checkRuns <- body
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
			})

			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			installClient := ghclient.NewInstallationClient(client, logger)
			factory := &fakeClientFactory{client: installClient}

			h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

			req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
				action:  "opened",
				headSHA: "abc123",
				headRef: "feature-branch",
			}, nil)

			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)

			require.Equal(t, http.StatusOK, rr.Code)
			assert.Contains(t, rr.Body.String(), "auto-plan started")

			// Wait for both passing aggregates (staging + production)
			seen := map[string]bool{}
			for i := range 2 {
				select {
				case cr := <-checkRuns:
					seen[cr.Name] = true
					assert.Equal(t, "completed", cr.Status)
					assert.Equal(t, "success", cr.Conclusion)
				case <-time.After(10 * time.Second):
					require.FailNow(t, fmt.Sprintf("timed out waiting for passing aggregate check run %d/2, seen: %v", i+1, seen))
				}
			}
			assert.True(t, seen["SchemaBot (staging)"], "expected SchemaBot (staging) check")
			assert.True(t, seen["SchemaBot (production)"], "expected SchemaBot (production) check")
		})
	}
}

// An aggregate participant does not own the required check on a repo — the
// leader does. On a PR that touches none of its schema, a participant posts no
// check run at all (rather than a passing "No schema files changed" aggregate
// that would add a per-tenant row near the merge button).
func TestE2EParticipantSilentOnNonSchemaPR(t *testing.T) {
	svc := setupE2EServiceWithConfig(t, &api.ServerConfig{
		AllowedEnvironments: []string{"staging", "production"},
		Repos: map[string]api.RepoConfig{
			"octocat/hello-world": {Aggregate: &api.AggregateConfig{Role: api.AggregateRoleParticipant}},
		},
	})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new("abc123")},
			Base: &gh.PullRequestBranch{Ref: new("main"), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
			User: &gh.User{Login: new("testuser")},
		})
	})

	// PR changed files — no schema files.
	filesFetched := make(chan struct{})
	var filesFetchedOnce sync.Once
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		filesFetchedOnce.Do(func() { close(filesFetched) })
		_ = json.NewEncoder(w).Encode([]*gh.CommitFile{
			{Filename: new("README.md"), Status: new("modified"), Additions: new(3), Deletions: new(2)},
		})
	})

	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.Tree{SHA: new("abc123"), Entries: []*gh.TreeEntry{}, Truncated: new(false)})
	})

	// Any check-run POST here is a failure — a participant must stay silent.
	checkRuns := make(chan checkRunCapture, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	// Wait until async config discovery reads the PR files, then drain
	// briefly to confirm the participant stayed silent instead of publishing an
	// aggregate on a PR with no managed schema changes.
	select {
	case <-filesFetched:
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for participant auto-plan discovery")
	}
	select {
	case cr := <-checkRuns:
		require.FailNow(t, fmt.Sprintf("participant posted a check run on a non-schema PR: %q", cr.Name))
	case <-time.After(2 * time.Second):
	}
}

// TestE2ECheckRunRerequestReplansCurrentPR verifies that rerunning a SchemaBot
// Check Run from GitHub reuses auto-plan discovery and republishes aggregate
// check state for the current PR head.
func TestE2ECheckRunRerequestReplansCurrentPR(t *testing.T) {
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging"})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			State: new("open"),
			Head:  &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new("abc123")},
			Base:  &gh.PullRequestBranch{Ref: new("main"), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
			User:  &gh.User{Login: new("testuser")},
		})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]*gh.CommitFile{
			{Filename: new("README.md"), Status: new("modified"), Additions: new(3), Deletions: new(2)},
		})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.Tree{
			SHA:       new("abc123"),
			Entries:   []*gh.TreeEntry{},
			Truncated: new(false),
		})
	})

	checkRuns := make(chan checkRunCapture, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	h := newE2EHandler(t, svc, client)
	req := buildCheckRunWebhookRequest(t, checkRunWebhookPayloadOpts{
		checkName: "SchemaBot (staging)",
		headSHA:   "abc123",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "no schema files in PR")

	select {
	case cr := <-checkRuns:
		assert.Equal(t, "SchemaBot (staging)", cr.Name)
		assert.Equal(t, "abc123", cr.HeadSHA)
		assert.Equal(t, checkStatusCompleted, cr.Status)
		assert.Equal(t, checkConclusionSuccess, cr.Conclusion)
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for rerun aggregate check")
	}
}

// TestE2ECheckRunRerequestIgnoresStaleHeadSHA verifies that rerunning an old
// Check Run cannot publish check state for a commit that is no longer the PR
// head.
func TestE2ECheckRunRerequestIgnoresStaleHeadSHA(t *testing.T) {
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging"})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	var fileListCalls atomic.Int64
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			State: new("open"),
			Head:  &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new("newsha222")},
			Base:  &gh.PullRequestBranch{Ref: new("main"), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
			User:  &gh.User{Login: new("testuser")},
		})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		fileListCalls.Add(1)
		_ = json.NewEncoder(w).Encode([]*gh.CommitFile{
			{Filename: new("README.md"), Status: new("modified"), Additions: new(3), Deletions: new(2)},
		})
	})

	checkRuns := make(chan checkRunCapture, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	h := newE2EHandler(t, svc, client)
	req := buildCheckRunWebhookRequest(t, checkRunWebhookPayloadOpts{
		checkName: "SchemaBot (staging)",
		headSHA:   "oldsha111",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "stale head SHA")
	assert.Equal(t, int64(0), fileListCalls.Load(), "stale check reruns should stop before config discovery")

	select {
	case cr := <-checkRuns:
		require.FailNow(t, fmt.Sprintf("stale check rerun should not publish a check run, got: %+v", cr))
	case <-time.After(250 * time.Millisecond):
	}
}

// TestE2EPassingAggregateSynchronizeUpdatesNewSHA verifies that when a non-schema PR
// receives a synchronize event (force push / new commit), the passing aggregate check
// is recreated on the new HEAD SHA — not left stale on the old commit.
func TestE2EPassingAggregateSynchronizeUpdatesNewSHA(t *testing.T) {
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging"})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	var currentHead atomic.Value
	currentHead.Store("sha1aaa")

	// PR info. This endpoint represents the current head SHA for the PR, so
	// update it before sending each webhook event.
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		headSHA := currentHead.Load().(string)
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: &headSHA},
			Base: &gh.PullRequestBranch{Ref: new("main"), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
			User: &gh.User{Login: new("testuser")},
		})
	})

	// PR changed files — no schema files
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]*gh.CommitFile{
			{Filename: new("README.md"), Status: new("modified"), Additions: new(3), Deletions: new(2)},
		})
	})

	// Git tree — no schemabot.yaml
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/sha1aaa", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.Tree{
			SHA: new("sha1aaa"), Entries: []*gh.TreeEntry{}, Truncated: new(false),
		})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/sha2bbb", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.Tree{
			SHA: new("sha2bbb"), Entries: []*gh.TreeEntry{}, Truncated: new(false),
		})
	})

	// Capture check runs with HEAD SHA
	checkRuns := make(chan checkRunCapture, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	// Step 1: PR opened with sha1
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "sha1aaa",
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case cr := <-checkRuns:
		assert.Equal(t, "sha1aaa", cr.HeadSHA, "first aggregate should be on the opened SHA")
		assert.Equal(t, "success", cr.Conclusion)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for check run on opened event")
	}

	// Step 2: synchronize with sha2 (force push)
	currentHead.Store("sha2bbb")
	req = buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "synchronize",
		headSHA: "sha2bbb",
	}, nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case cr := <-checkRuns:
		assert.Equal(t, "sha2bbb", cr.HeadSHA, "aggregate must be recreated on the new SHA after synchronize")
		assert.Equal(t, "success", cr.Conclusion)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out — aggregate was not recreated on new SHA after synchronize")
	}
}

// TestE2EAggregateUpdateSkipsStaleHeadSHA verifies that aggregate updates are
// gated by the current PR commit SHA. A stale driver must not publish a check
// run for an older commit after the PR branch has moved.
func TestE2EAggregateUpdateSkipsStaleHeadSHA(t *testing.T) {
	dbName := "webhook_stale_sha_guard"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// Seed per-database check state from an older commit. The aggregate update
	// below will try to use this old SHA.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		HasChanges:   true,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionActionRequired,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// GitHub reports that the PR is now on a newer commit.
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{
				Ref: new("feature-branch"),
				SHA: new("newsha222"),
			},
			Base: &gh.PullRequestBranch{
				Ref:  new("main"),
				SHA:  new("def456"),
				Repo: &gh.Repository{DefaultBranch: new("main")},
			},
			User: &gh.User{Login: new("testuser")},
		})
	})

	checkRuns := make(chan checkRunCapture, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)
	h.updateAggregateCheck(ctx, installClient, "octocat/hello-world", 1, "oldsha111")

	// The old-SHA aggregate update should be skipped entirely: no GitHub check
	// run and no stored aggregate row.
	select {
	case cr := <-checkRuns:
		require.FailNow(t, fmt.Sprintf("stale aggregate update should not publish a check run, got: %+v", cr))
	case <-time.After(250 * time.Millisecond):
	}

	aggregate, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	assert.Nil(t, aggregate)
}

// TestE2EDisabledRepoChecksSkipAggregatePublishing verifies that a server-side
// repository safety hatch suppresses GitHub Check Runs while preserving stored
// per-database check state for SchemaBot's own safety decisions.
func TestE2EDisabledRepoChecksSkipAggregatePublishing(t *testing.T) {
	dbName := "webhook_disabled_repo_checks"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	enableChecks := false
	svc.Config().Repos = map[string]api.RepoConfig{
		"octocat/hello-world": {EnableChecks: &enableChecks},
	}

	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "abc123",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		HasChanges:   true,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionActionRequired,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	var githubCalls atomic.Int64
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		githubCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		githubCalls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	})

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)

	h.updateAggregateCheck(ctx, installClient, "octocat/hello-world", 1, "abc123")
	h.postPassingAggregates(ctx, installClient, "octocat/hello-world", 1, "abc123", nil)
	h.postFailingAggregates(ctx, installClient, "octocat/hello-world", 1, "abc123", map[string]string{
		"staging": "Plan failed",
	})

	assert.Equal(t, int64(0), githubCalls.Load(), "disabled check publishing should not call GitHub")

	storedCheck, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, storedCheck, "per-database check state should remain available")
	assert.Equal(t, checkConclusionActionRequired, storedCheck.Conclusion)

	aggregate, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	assert.Nil(t, aggregate, "disabled check publishing should not store aggregate check state")
}

// TestE2EPassingAggregateRequiresGitHubHeadVerification verifies that passing
// aggregate paths still verify the current PR commit before publishing a check.
func TestE2EPassingAggregateRequiresGitHubHeadVerification(t *testing.T) {
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging"})
	ctx := t.Context()

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// The helper cannot verify the PR head because GitHub is unavailable.
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	})

	checkRuns := make(chan checkRunCapture, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)
	h.postPassingAggregates(ctx, installClient, "octocat/hello-world", 1, "abc123", nil)

	// Without head verification, SchemaBot must not publish or store a passing
	// aggregate check that could incorrectly unblock branch protection.
	select {
	case cr := <-checkRuns:
		require.FailNow(t, fmt.Sprintf("passing aggregate should not publish without current head verification, got: %+v", cr))
	case <-time.After(250 * time.Millisecond):
	}

	aggregate, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	assert.Nil(t, aggregate)
}

// TestE2EPassingAggregateOnSQLWithoutSchemabotYAML verifies that when a PR touches
// .sql files but the directory has no schemabot.yaml (not onboarded), passing
// aggregate checks are still posted.
func TestE2EPassingAggregateOnSQLWithoutSchemabotYAML(t *testing.T) {
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging"})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// PR info
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new("abc123")},
			Base: &gh.PullRequestBranch{Ref: new("main"), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
			User: &gh.User{Login: new("testuser")},
		})
	})

	// PR changed files — .sql file but in a directory without schemabot.yaml
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]*gh.CommitFile{
			{Filename: new("legacy-service/schema/users.sql"), Status: new("modified")},
		})
	})

	// Git tree — has the .sql file but no schemabot.yaml anywhere
	registerRepositoryTrees(t, mux, repositoryTreeFixture{
		headSHA: "abc123",
		headEntries: []*gh.TreeEntry{
			{
				Path: new("legacy-service/schema/users.sql"),
				Mode: new("100644"),
				Type: new("blob"),
				SHA:  new("blobsha001"),
				Size: new(100),
			},
		},
	})

	// Capture check runs
	checkRuns := make(chan checkRunCapture, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	// Should post passing aggregate even though .sql files changed
	select {
	case cr := <-checkRuns:
		assert.Equal(t, "SchemaBot (staging)", cr.Name)
		assert.Equal(t, "completed", cr.Status)
		assert.Equal(t, "success", cr.Conclusion)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for passing aggregate check run")
	}
}

// TestE2EPassingAggregateWithoutAllowedEnvs verifies that when allowed_environments
// is not configured (single instance mode), a global "SchemaBot" passing aggregate
// is posted for non-schema PRs.
func TestE2EPassingAggregateWithoutAllowedEnvs(t *testing.T) {
	dbName := "webhook_no_aggregate"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// PR info
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new("abc123")},
			Base: &gh.PullRequestBranch{Ref: new("main"), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
			User: &gh.User{Login: new("testuser")},
		})
	})

	// PR changed files — no schema files
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode([]*gh.CommitFile{
			{Filename: new("README.md"), Status: new("modified"), Additions: new(3), Deletions: new(2)},
		})
	})

	// Git tree — empty
	mux.HandleFunc("GET /repos/octocat/hello-world/git/trees/abc123", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.Tree{
			SHA:       new("abc123"),
			Entries:   []*gh.TreeEntry{},
			Truncated: new(false),
		})
	})

	// Capture check runs
	checkRuns := make(chan checkRunCapture, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	// Single-instance mode posts a global "SchemaBot" passing aggregate
	select {
	case cr := <-checkRuns:
		assert.Equal(t, "SchemaBot", cr.Name)
		assert.Equal(t, "completed", cr.Status)
		assert.Equal(t, "success", cr.Conclusion)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for passing aggregate check run")
	}
}

// TestE2EFailingAggregateOnPlanError verifies that when a plan fails for all
// environments (e.g., database not configured), a failing aggregate check is
// posted so branch protection shows a clear failure instead of waiting forever.
// The database here is discovered from the PR's own schemabot.yaml, not named
// by -d, so the failing aggregate, not a registry answer, is what reports it.
func TestE2EFailingAggregateOnPlanError(t *testing.T) {
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging"})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// schemabot.yaml references a database not configured on the server
	schemabotConfig := "database: unconfigured-db\ntype: mysql\n"
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, "unconfigured-db")

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// Should get a comment with the error
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Database Not Configured")
		assert.Contains(t, body, "`unconfigured-db`")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for error comment")
	}

	// Should also get a failing aggregate check run
	select {
	case cr := <-result.checkRuns:
		assert.Equal(t, "SchemaBot (staging)", cr.Name)
		assert.Equal(t, "completed", cr.Status)
		assert.Equal(t, "failure", cr.Conclusion)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for failing aggregate check run")
	}
}

// A failing aggregate's summary carries error text that can contain internal
// endpoints, control sequences, and markup. The publish path must sanitize
// that text before it reaches the GitHub Check Run, so the visible summary
// never leaks infrastructure detail, renders injected HTML, or forms Markdown
// links, images, or code spans that could carry a payload. Emphasis-style
// formatting is left intact: it can restyle text but not inject content.
func TestE2EFailingAggregateSanitizesErrorSummary(t *testing.T) {
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging"})
	ctx := t.Context()

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	checkRuns := setupFakeGitHubHeadAndCheckRuns(t, mux, "abc123")

	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)
	h.postFailingAggregates(ctx, installClient, "octocat/hello-world", 1, "abc123", map[string]string{
		"staging": "plan failed:\n\x1b[31mdial tcp db-primary.internal:3306: connect & retry <5s>",
	})

	select {
	case cr := <-checkRuns:
		assert.Equal(t, "SchemaBot (staging)", cr.Name)
		require.NotNil(t, cr.Output)
		assert.Equal(t, "Plan failed", cr.Output.Title)
		assert.Equal(t, "plan failed: dial tcp &#91;endpoint redacted&#93;: connect &amp; retry &lt;5s&gt;", cr.Output.Summary)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for failing aggregate check run")
	}
}

// setupFakeGitHubHeadAndCheckRuns registers a fake PR endpoint that always
// reports headSHA as the PR HEAD, plus check-run create/update capture.
func setupFakeGitHubHeadAndCheckRuns(t *testing.T, mux *http.ServeMux, headSHA string) chan checkRunCapture {
	t.Helper()

	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new(headSHA)},
			Base: &gh.PullRequestBranch{Ref: new("main"), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
			User: &gh.User{Login: new("testuser")},
		})
	})

	checkRuns := make(chan checkRunCapture, 10)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 300})
	})
	mux.HandleFunc("PATCH /repos/octocat/hello-world/check-runs/", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 300})
	})
	return checkRuns
}

// A PR-level guard failure (for example a schema change under a managed
// directory whose schemabot.yaml was removed) records a blocking reason on the
// stored aggregate state. A later recompute that does not re-verify the guard
// — an apply finishing on another database in the same PR is the typical
// trigger — must not replace the failing aggregate with a passing one. The
// fold skips publishing entirely: no Check Run write, no storage write, and
// the stored block stays authoritative until the auto-plan guards re-verify
// the PR.
func TestE2EAggregateBlockedStateSurvivesRecompute(t *testing.T) {
	dbName := "webhook_agg_blocked_recompute"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// The guard's failing aggregate, blocked on the current commit.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		HeadSHA:        "abc123",
		Environment:    aggregateSentinel,
		DatabaseType:   aggregateSentinel,
		DatabaseName:   aggregateSentinel,
		CheckRunID:     200,
		HasChanges:     false,
		Status:         checkStatusCompleted,
		Conclusion:     checkConclusionFailure,
		BlockingReason: managedDirMissingConfigBlock.blockingReason,
		ErrorMessage:   managedDirMissingConfigBlock.message,
	}))
	// Another database in the PR applied successfully on the same commit. On
	// its own this row would fold to a passing aggregate.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "abc123",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   100,
		HasChanges:   false,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionSuccess,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	checkRuns := setupFakeGitHubHeadAndCheckRuns(t, mux, "abc123")

	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)

	h.updateAggregateCheck(ctx, installClient, "octocat/hello-world", 1, "abc123")

	// updateAggregateCheck is synchronous: any Check Run write would already be
	// on the channel. Nothing may be published over the blocked state.
	select {
	case cr := <-checkRuns:
		require.FailNow(t, fmt.Sprintf("aggregate check run published over blocked stored state: %+v", cr))
	default:
	}

	stored, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1,
		aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, stored)
	assert.Equal(t, managedDirMissingConfigBlock.blockingReason, stored.BlockingReason)
	assert.Equal(t, managedDirMissingConfigBlock.message, stored.ErrorMessage)
	assert.Equal(t, checkConclusionFailure, stored.Conclusion)
	assert.Equal(t, "abc123", stored.HeadSHA)
}

// A push lands while an apply is running, and the apply then fails. The
// failure is stored on the commit the apply started on, which is now older
// than the PR head. The aggregate on the head reports the failure and names
// the plan that clears it, rather than reading "Awaiting results for the
// latest commit" as if results were still on their way. The failure blocks the
// merge gate either way, so the older commit never passes the newer head.
func TestE2EAggregateReportsFailedApplyFromEarlierCommit(t *testing.T) {
	dbName := "webhook_agg_failed_apply_sha"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	apply := &storage.Apply{
		ApplyIdentifier: "apply-failed-earlier-commit",
		Database:        dbName,
		DatabaseType:    "mysql",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Engine:          storage.EngineSpirit,
		State:           state.Apply.Running,
	}
	applyID, err := svc.Storage().Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID

	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   100,
		ApplyID:      applyID,
		HasChanges:   true,
		Status:       checkStatusInProgress,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	checkRuns := setupFakeGitHubHeadAndCheckRuns(t, mux, "newsha222")

	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)

	apply.State = state.Apply.Failed
	updated, err := h.updateCheckRecordForApplyResult(ctx, "octocat/hello-world", 1, apply)
	require.NoError(t, err)
	require.True(t, updated)

	failed, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, failed)
	assert.Equal(t, "oldsha111", failed.HeadSHA, "the terminal write keeps the row on the apply's commit")
	assert.Equal(t, applyID, failed.ApplyID)
	assert.Equal(t, checkConclusionFailure, failed.Conclusion)

	h.updateAggregateCheck(ctx, installClient, "octocat/hello-world", 1, "newsha222")

	select {
	case cr := <-checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, "newsha222", cr.HeadSHA)
		assert.Equal(t, checkStatusCompleted, cr.Status)
		assert.Equal(t, checkConclusionFailure, cr.Conclusion)
		require.NotNil(t, cr.Output)
		assert.Equal(t, "Apply failed", cr.Output.Title)
		assert.Contains(t, cr.Output.Summary, "| `"+dbName+"` | mysql |")
		assert.Contains(t, cr.Output.Summary, "| Failed |")
		assert.Contains(t, cr.Output.Summary, "**To clear this:** "+checkstate.ReconciliationRemedy(checkstate.PlanCommand("staging", dbName, "")))
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for the failed aggregate check run on the new commit")
	}

	stored, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1,
		aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, stored)
	assert.Equal(t, "newsha222", stored.HeadSHA)
	assert.Equal(t, checkStatusCompleted, stored.Status)
	assert.Equal(t, checkConclusionFailure, stored.Conclusion)
}

// An apply fails, leaving a settled failure on the commit it started on, and
// the PR head has since moved on. SchemaBot never re-plans that environment on
// its own (MG-10). Once a person has reconciled the target and comments the
// plan the check names, that plan replaces the failed row on the new head:
// it passes only when the plan finds nothing left to do, and otherwise
// records the work that still differs, which keeps the PR blocked.
func TestE2EManualPlanReplacesSettledFailedApplyOnlyWhenTargetMatches(t *testing.T) {
	dbName := "webhook_manual_plan_after_failed_apply"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	setupFakeGitHubHeadAndCheckRuns(t, mux, "newsha222")

	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)
	schema := &ghclient.SchemaRequestResult{
		Repository:  "octocat/hello-world",
		PullRequest: 1,
		Database:    dbName,
		Type:        "mysql",
		HeadSHA:     "newsha222",
	}

	seedSettledFailure := func(t *testing.T) int64 {
		t.Helper()
		ctx := t.Context()
		applyID, err := svc.Storage().Applies().Create(ctx, &storage.Apply{
			ApplyIdentifier: "apply-failed-" + t.Name(),
			Database:        dbName,
			DatabaseType:    "mysql",
			Repository:      "octocat/hello-world",
			PullRequest:     1,
			Environment:     "staging",
			Engine:          storage.EngineSpirit,
			State:           state.Apply.Failed,
		})
		require.NoError(t, err)
		require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
			Repository:   "octocat/hello-world",
			PullRequest:  1,
			HeadSHA:      "oldsha111",
			Environment:  "staging",
			DatabaseType: "mysql",
			DatabaseName: dbName,
			CheckRunID:   100,
			ApplyID:      applyID,
			HasChanges:   true,
			Status:       checkStatusCompleted,
			Conclusion:   checkConclusionFailure,
		}))
		return applyID
	}

	t.Run("a plan that still finds work keeps the PR blocked", func(t *testing.T) {
		seedSettledFailure(t)
		planResp := &apitypes.PlanResponse{
			Changes: []*apitypes.SchemaChangeResponse{{
				Namespace: dbName,
				TableChanges: []*apitypes.TableChangeResponse{{
					TableName:  "orders",
					DDL:        "ALTER TABLE `orders` ADD COLUMN `note` varchar(255)",
					ChangeType: "alter",
				}},
			}},
		}

		_, check, _, err := h.upsertPlanCheckRecord(t.Context(), installClient, "octocat/hello-world", 1, schema, planResp, "staging", reviewDriftOutcome{}, "")
		require.NoError(t, err)
		require.NotNil(t, check)

		stored, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "newsha222", stored.HeadSHA)
		assert.True(t, stored.HasChanges)
		assert.Equal(t, checkConclusionActionRequired, stored.Conclusion, "the target still differs from the PR, so the merge stays blocked")
	})

	t.Run("a plan that finds nothing left to do clears the block", func(t *testing.T) {
		seedSettledFailure(t)
		planResp := &apitypes.PlanResponse{
			Changes: []*apitypes.SchemaChangeResponse{{Namespace: dbName}},
		}

		_, check, _, err := h.upsertPlanCheckRecord(t.Context(), installClient, "octocat/hello-world", 1, schema, planResp, "staging", reviewDriftOutcome{}, "")
		require.NoError(t, err)
		require.NotNil(t, check)

		stored, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.Equal(t, "newsha222", stored.HeadSHA)
		assert.False(t, stored.HasChanges)
		assert.Equal(t, checkConclusionSuccess, stored.Conclusion, "the target matches the PR, so the reconciled environment passes")
	})

	// A plan that reported errors beside a change stores the failed-plan
	// summary rather than the change's, so its row and the aggregate title
	// say the plan failed instead of reading as a plan that only refused a
	// change.
	t.Run("a plan with errors beside a change reads as a failed plan", func(t *testing.T) {
		seedSettledFailure(t)
		planResp := &apitypes.PlanResponse{
			Changes: []*apitypes.SchemaChangeResponse{{
				Namespace: dbName,
				TableChanges: []*apitypes.TableChangeResponse{{
					TableName:  "orders",
					DDL:        "ALTER TABLE `orders` ADD COLUMN `note` varchar(255)",
					ChangeType: "alter",
				}},
			}},
			Errors: []string{"lint failed for table payments"},
		}

		_, check, _, err := h.upsertPlanCheckRecord(t.Context(), installClient, "octocat/hello-world", 1, schema, planResp, "staging", reviewDriftOutcome{}, "")
		require.NoError(t, err)
		require.NotNil(t, check)

		stored, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
		require.NoError(t, err)
		require.NotNil(t, stored)
		assert.True(t, stored.HasChanges)
		assert.Equal(t, checkConclusionFailure, stored.Conclusion)
		assert.Equal(t, planFailedCheckSummary, stored.ChangeSummary)
		assert.False(t, stored.PlanRefused, "a plan with errors is never stored as refused")
		assert.Equal(t, planFailedCheckText, failedAggregateTitle([]*storage.Check{stored}))
	})
}

// Stored per-database results are keyed to the commit they were computed for.
// When the aggregate is recomputed on a newer commit — for example a CI
// check_run completion arriving right after a push, before auto-plan has
// stored anything for the new commit — rows from the previous commit must not
// carry their old conclusions forward: they hold the aggregate open as
// blocking in-progress placeholders until the new commit's own plan or apply
// results land.
func TestE2EAggregateStaleCommitRowsHoldAggregateOpen(t *testing.T) {
	dbName := "webhook_agg_stale_sha"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// A successful result recorded for the previous commit.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   100,
		HasChanges:   false,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionSuccess,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	checkRuns := setupFakeGitHubHeadAndCheckRuns(t, mux, "newsha222")

	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)

	h.updateAggregateCheck(ctx, installClient, "octocat/hello-world", 1, "newsha222")

	select {
	case cr := <-checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, "newsha222", cr.HeadSHA)
		assert.Equal(t, checkStatusInProgress, cr.Status)
		assert.Empty(t, cr.Conclusion, "a conclusion computed for a previous commit must not pass the aggregate on the current one")
		require.NotNil(t, cr.Output)
		assert.Equal(t, awaitingCurrentCommitTitle, cr.Output.Title)
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for blocking aggregate check run on the new commit")
	}

	stored, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1,
		aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, stored)
	assert.Equal(t, "newsha222", stored.HeadSHA)
	assert.Equal(t, checkStatusInProgress, stored.Status)
	assert.Empty(t, stored.Conclusion)

	// The previous commit's row is untouched — only its fold contribution is
	// normalized, so the apply history stays intact.
	dbCheck, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, dbCheck)
	assert.Equal(t, "oldsha111", dbCheck.HeadSHA)
	assert.Equal(t, checkConclusionSuccess, dbCheck.Conclusion)
}

// A stored aggregate block is released only by the auto-plan guard path: when
// a commit passes config discovery, the managed-directory guard, and
// environment coverage, the block is cleared and the fresh plan results drive
// the aggregate again. This keeps a previously blocked PR from being stuck
// forever once the author fixes the configuration and pushes (or re-runs the
// checks).
func TestE2EAggregateBlockClearedByReplan(t *testing.T) {
	dbName := "webhook_agg_block_clear"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// The guard's failing aggregate from the previous commit.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		HeadSHA:        "oldsha111",
		Environment:    aggregateSentinel,
		DatabaseType:   aggregateSentinel,
		DatabaseName:   aggregateSentinel,
		CheckRunID:     200,
		HasChanges:     false,
		Status:         checkStatusCompleted,
		Conclusion:     checkConclusionFailure,
		BlockingReason: managedDirMissingConfigBlock.blockingReason,
		ErrorMessage:   managedDirMissingConfigBlock.message,
	}))

	// The new commit restores the config: discovery now finds schema files and
	// a valid schemabot.yaml at the PR HEAD ("abc123").
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "synchronize",
		headSHA: "abc123",
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// The guards release the block and the new commit's plan result drives the
	// aggregate: pending changes on the new HEAD, no blocking reason.
	deadline := time.After(webhookIntegrationPollDeadline)
	for {
		stored, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1,
			aggregateSentinel, aggregateSentinel, aggregateSentinel)
		require.NoError(t, err)
		if stored != nil && stored.HeadSHA == "abc123" && stored.BlockingReason == "" &&
			stored.Conclusion == checkConclusionActionRequired {
			assert.Equal(t, checkStatusCompleted, stored.Status)
			assert.Empty(t, stored.ErrorMessage)
			assert.True(t, stored.HasChanges)
			break
		}
		select {
		case <-deadline:
			require.FailNow(t, fmt.Sprintf("timed out waiting for the aggregate block to clear and the re-plan result to land; last stored state: %+v", stored))
		case <-time.After(100 * time.Millisecond):
		}
	}
}
