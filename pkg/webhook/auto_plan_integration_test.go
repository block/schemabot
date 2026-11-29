//go:build integration

// Automatic plan-on-push webhook integration tests (PR opened/reopened/synchronize),
// as opposed to the explicit /schemabot plan command tests in plan_integration_test.go.

package webhook

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mysql "github.com/block/mysql"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

func TestE2EAutoPlan(t *testing.T) {
	dbName := "webhook_autoplan"
	svc := setupE2EService(t, dbName)
	svc.Config().Tenant = "alpha"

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

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	// Send a pull_request "opened" webhook instead of an issue_comment
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	// Auto-plan runs in a background goroutine — wait for the plan comment
	select {
	case body := <-result.comments:
		firstLine, _, _ := strings.Cut(body, "\n")
		assert.Equal(t, "## Schema Change Plan — Staging", firstLine)
		assert.Contains(t, body, "**Tenant**: `alpha`")
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, dbName)
		// One config is discovered, so the apply this comment offers resolves
		// without being told which database it means.
		assert.Contains(t, body, "schemabot apply -e staging --tenant alpha")
		assert.NotContains(t, body, " -d ")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for auto-plan comment")
	}

	// Verify check run was created
	select {
	case cr := <-result.checkRuns:
		assert.Contains(t, cr.Name, "SchemaBot")
		assert.Equal(t, "completed", cr.Status)
		assert.Equal(t, "action_required", cr.Conclusion)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for check run")
	}
}

// A push that only changes non-schema inputs still refreshes SchemaBot checks
// for the new PR commit without adding another plan comment to the PR timeline.
func TestE2EAutoPlanSynchronizeApplicationOnlyChangeSkipsComment(t *testing.T) {
	dbName := "webhook_autoplan_app_only_sync"
	svc := setupE2EService(t, dbName)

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
	result.HeadSHAs = []string{"newsha"}
	registerFreshBaseComparison(t, mux, "newsha")
	registerCompareFiles(t, mux, "oldsha", "newsha", []*gh.CommitFile{{
		Filename: new("app/service.go"),
		Status:   new("modified"),
	}})
	require.NoError(t, svc.Storage().PlanComments().Insert(t.Context(), &storage.PlanComment{
		Repository:       "octocat/hello-world",
		PullRequest:      1,
		DatabaseName:     dbName,
		DatabaseType:     "mysql",
		EnvironmentScope: "staging",
		HeadSHA:          "oldsha",
		GitHubCommentID:  98,
		GitHubNodeID:     "IC_98",
	}))

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:    "synchronize",
		beforeSHA: "oldsha",
		headSHA:   "newsha",
		headRef:   "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	select {
	case cr := <-result.checkRuns:
		assert.Contains(t, cr.Name, "SchemaBot")
		assert.Equal(t, "completed", cr.Status)
		assert.Equal(t, "action_required", cr.Conclusion)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for check run")
	}

	select {
	case body := <-result.comments:
		require.FailNow(t, fmt.Sprintf("expected no comment for application-only synchronize, got: %s", body))
	case <-time.After(3 * time.Second):
	}
}

// A non-schema push posts a replacement plan when the visible plan predates
// schema changes, covering a schema-changing webhook that was never processed
// followed by an empty retrigger commit.
func TestE2EAutoPlanSynchronizeApplicationOnlyChangeRefreshesStalePlan(t *testing.T) {
	dbName := "webhook_autoplan_app_only_sync_stale_plan"
	svc := setupE2EService(t, dbName)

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
	result.HeadSHAs = []string{"newsha"}
	registerFreshBaseComparison(t, mux, "newsha")
	registerCompareFiles(t, mux, "oldsha", "newsha", []*gh.CommitFile{{
		Filename: new("app/service.go"),
		Status:   new("modified"),
	}})
	registerCompareFiles(t, mux, "plannedsha", "newsha", []*gh.CommitFile{{
		Filename: new("schema/" + dbName + "/users.sql"),
		Status:   new("modified"),
	}})
	require.NoError(t, svc.Storage().PlanComments().Insert(t.Context(), &storage.PlanComment{
		Repository:       "octocat/hello-world",
		PullRequest:      1,
		DatabaseName:     dbName,
		DatabaseType:     "mysql",
		EnvironmentScope: "staging",
		HeadSHA:          "plannedsha",
		GitHubCommentID:  97,
		GitHubNodeID:     "IC_97",
	}))

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	h := NewHandler(svc, &fakeClientFactory{client: installClient}, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:    "synchronize",
		beforeSHA: "oldsha",
		headSHA:   "newsha",
		headRef:   "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "## Schema Change Plan")
		assert.Contains(t, body, dbName)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for replacement auto-plan comment")
	}
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		comments, err := svc.Storage().PlanComments().ListUnretiredForSlot(
			t.Context(), "octocat/hello-world", 1, dbName, "mysql")
		if !assert.NoError(collect, err) || !assert.NotEmpty(collect, comments) {
			return
		}
		assert.Equal(collect, "newsha", comments[len(comments)-1].HeadSHA)
	}, webhookIntegrationPollDeadline, 100*time.Millisecond)
}

// A non-schema push posts a plan comment when no tracked plan comment exists
// for the managed database. Suppression requires proof that a visible plan
// already covers the schema inputs; without tracking there is no proof, so the
// safe outcome is a fresh comment rather than preserved silence.
func TestE2EAutoPlanSynchronizeApplicationOnlyChangeWithoutTrackedPlanPostsComment(t *testing.T) {
	dbName := "webhook_autoplan_app_only_sync_untracked"
	svc := setupE2EService(t, dbName)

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
	result.HeadSHAs = []string{"newsha"}
	registerFreshBaseComparison(t, mux, "newsha")
	registerCompareFiles(t, mux, "oldsha", "newsha", []*gh.CommitFile{{
		Filename: new("app/service.go"),
		Status:   new("modified"),
	}})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	h := NewHandler(svc, &fakeClientFactory{client: installClient}, nil, logger, WithInsecureSkipSignatureVerification())

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:    "synchronize",
		beforeSHA: "oldsha",
		headSHA:   "newsha",
		headRef:   "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "## Schema Change Plan")
		assert.Contains(t, body, dbName)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for auto-plan comment")
	}
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		comments, err := svc.Storage().PlanComments().ListUnretiredForSlot(
			t.Context(), "octocat/hello-world", 1, dbName, "mysql")
		if !assert.NoError(collect, err) || !assert.NotEmpty(collect, comments) {
			return
		}
		assert.Equal(collect, "newsha", comments[len(comments)-1].HeadSHA)
	}, webhookIntegrationPollDeadline, 100*time.Millisecond)
}

// TestE2EAutoPlanNoticesUnmanagedConfigOnNonAggregateRepo verifies that when a
// PR's schema config resolves but its directory is outside the deployment's
// allowed_dirs on a repo with no aggregate role, auto-plan posts a PR-visible
// notice naming the ignored path and database. This deployment is the repo's
// only responder, so without the notice the author sees no plan comment and no
// check for the change and can merge schema nothing will ever apply.
func TestE2EAutoPlanNoticesUnmanagedConfigOnNonAggregateRepo(t *testing.T) {
	dbName := "webhook_autoplan_unmanaged_notice"
	svc := setupE2EService(t, dbName)
	dbConfig := svc.Config().Databases[dbName]
	dbConfig.AllowedRepos = []string{"octocat/hello-world"}
	dbConfig.AllowedDirs = []string{"approved"}
	svc.Config().Databases[dbName] = dbConfig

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
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Schema Changes Not Managed by SchemaBot")
		assert.Contains(t, body, "`schema`")
		assert.Contains(t, body, fmt.Sprintf("declares database `%s`", dbName))
		assert.Contains(t, body, "will **not** be planned or applied in any environment")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for unmanaged schema config notice")
	}

	// The passing aggregate names the unmanaged schema rather than claiming
	// the PR changed no schema files.
	select {
	case run := <-result.checkRuns:
		assert.Equal(t, "completed", run.Status)
		assert.Equal(t, "success", run.Conclusion)
		require.NotNil(t, run.Output)
		assert.Equal(t, "No schema changes managed by SchemaBot", run.Output.Title)
		assert.Contains(t, run.Output.Summary, "This PR changes schema only under paths SchemaBot does not manage in any environment")
		assert.Contains(t, run.Output.Summary, fmt.Sprintf("- `schema` declares database `%s`", dbName))
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the passing aggregate check")
	}

	plans, err := svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, plan := range plans {
		assert.NotEqual(t, dbName, plan.Database, "unmanaged config must not produce a plan")
	}
}

// TestE2EAutoPlanNamesUnmanagedSchemaOnEnvironmentScopedPlanComment verifies a
// PR that changes one directory a staging-scoped deployment manages and one it
// does not. The deployment posts no separate notice, since a deployment serving
// another environment may manage the second directory, so its plan comment is
// where the PR shows what was left out: the comment plans the managed database
// and names the other directory and its database beneath the plan.
func TestE2EAutoPlanNamesUnmanagedSchemaOnEnvironmentScopedPlanComment(t *testing.T) {
	dbName := "webhook_autoplan_mixed_scoped"
	svc := setupE2EService(t, dbName)
	svc.Config().AllowedEnvironments = []string{"staging"}
	dbConfig := svc.Config().Databases[dbName]
	dbConfig.AllowedRepos = []string{"octocat/hello-world"}
	dbConfig.AllowedDirs = []string{"schema/" + dbName}
	svc.Config().Databases[dbName] = dbConfig

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	configs := map[string]string{
		"schema/" + dbName + "/schemabot.yaml": fmt.Sprintf("database: %s\ntype: mysql\n", dbName),
		"schema/ledger_sandbox/schemabot.yaml": "database: ledger_sandbox\ntype: mysql\n",
	}
	schemaFiles := map[string]string{
		dbName + "/users.sql":        "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
		"ledger_sandbox/entries.sql": "CREATE TABLE `entries` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlanWithConfigs(t, mux, schemaFiles, configs, dbName, nil)

	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		require.Contains(t, body, "Schema Change Plan", "the first comment is the plan, not a separate notice")
		assert.Contains(t, body, "`users`")
		assert.NotContains(t, body, "`entries`", "the unmanaged directory is not planned")
		assert.NotContains(t, body, "Schema Changes Not Managed by SchemaBot")
		assert.Contains(t, body, "This PR also changes schema under paths SchemaBot does not manage in `staging`, so this plan does not cover them:")
		assert.Contains(t, body, "- `schema/ledger_sandbox` declares database `ledger_sandbox`")
		assert.Less(t, strings.Index(body, "`users`"), strings.Index(body, "does not manage in `staging`"), "the note follows the plan")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the auto-plan comment")
	}

	select {
	case body := <-result.comments:
		require.FailNow(t, fmt.Sprintf("expected the plan comment alone, got another comment: %s", body))
	case <-time.After(500 * time.Millisecond):
	}
}

// TestE2EAutoPlanStaysSilentOnUnmanagedConfigOnAggregateRepo verifies the
// fan-out contract: on an aggregate-role repo a schema config outside this
// deployment's allowed_dirs is expected to belong to another deployment, which
// posts its own plan comment and check — so this deployment must not post an
// unmanaged-config notice there.
func TestE2EAutoPlanStaysSilentOnUnmanagedConfigOnAggregateRepo(t *testing.T) {
	dbName := "webhook_autoplan_unmanaged_agg"
	svc := setupE2EService(t, dbName)
	dbConfig := svc.Config().Databases[dbName]
	dbConfig.AllowedRepos = []string{"octocat/hello-world"}
	dbConfig.AllowedDirs = []string{"approved"}
	svc.Config().Databases[dbName] = dbConfig
	if svc.Config().Repos == nil {
		svc.Config().Repos = map[string]api.RepoConfig{}
	}
	svc.Config().Repos["octocat/hello-world"] = api.RepoConfig{
		Aggregate: &api.AggregateConfig{Role: api.AggregateRoleParticipant},
	}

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
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// A participant posts neither a comment nor a check run here: the config
	// belongs to another deployment and the leader owns the aggregate check.
	select {
	case body := <-result.comments:
		require.FailNow(t, fmt.Sprintf("expected no comment for unmanaged config on aggregate repo, got: %s", body))
	case cr := <-result.checkRuns:
		require.FailNow(t, fmt.Sprintf("expected no check run for unmanaged config on aggregate participant, got: %s (%s)", cr.Name, cr.Conclusion))
	case <-time.After(3 * time.Second):
	}
}

// TestE2EAutoPlanSourcePolicyBlocksWithFailingAggregate verifies auto-plan
// source-policy failures create a failing aggregate Check Run for branch
// protection instead of only posting a PR comment.
func TestE2EAutoPlanSourcePolicyBlocksWithFailingAggregate(t *testing.T) {
	dbName := "webhook_autoplan_source_policy_block"
	svc := setupE2EService(t, dbName)
	dbConfig := svc.Config().Databases[dbName]
	dbConfig.AllowedRepos = []string{"octocat/orders"}
	dbConfig.AllowedDirs = []string{"schema"}
	svc.Config().Databases[dbName] = dbConfig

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
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "failed to plan")
		assert.Contains(t, body, "repo &#34;octocat/hello-world&#34; is not authorized")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for source policy auto-plan comment")
	}

	var aggregateCheck checkRunCapture
	select {
	case aggregateCheck = <-result.checkRuns:
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for source policy aggregate check run")
	}
	assert.Equal(t, aggregateCheckName, aggregateCheck.Name)
	assert.Equal(t, "completed", aggregateCheck.Status)
	assert.Equal(t, "failure", aggregateCheck.Conclusion)
	require.NotNil(t, aggregateCheck.Output)
	assert.Contains(t, aggregateCheck.Output.Summary, "source policy")

	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, check, "source-policy-blocked auto-plan should store a failing aggregate check")
	assert.Equal(t, "abc123", check.HeadSHA)
	assert.Equal(t, "completed", check.Status)
	assert.Equal(t, "failure", check.Conclusion)

	plans, err := svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, plan := range plans {
		assert.NotEqual(t, dbName, plan.Database, "source-policy-blocked auto-plan should not store a plan")
	}

	checks, err := svc.Storage().Checks().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, c := range checks {
		assert.NotEqual(t, dbName, c.DatabaseName, "source-policy-blocked auto-plan should not store a per-database check for %s", c.Environment)
	}
}

// TestE2EAutoPlanEmptySchemaRootNamesDatabase verifies that when a PR empties
// a managed schema root (removing every schema file), the auto-plan failure
// comment still identifies the database and type it failed to plan. No
// environment produces a schema request, so the comment's identity falls back
// to the config-resolved database and the deployment's registry type instead
// of rendering an empty database and a defaulted type.
func TestE2EAutoPlanEmptySchemaRootNamesDatabase(t *testing.T) {
	dbName := "webhook_autoplan_empty_root"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	prFiles := []*gh.CommitFile{{
		Filename: new("schema/" + dbName + "/users.sql"),
		Status:   new("removed"),
	}}
	result := setupFakeGitHubForPlanWithPRFiles(t, mux, map[string]string{}, schemabotConfig, dbName, prFiles)
	// The file this PR removes is one the default branch still holds.
	result.baseHolds("schema/" + dbName + "/users.sql")

	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "failed to plan")
		assert.Contains(t, body, "no schema files found")
		assert.Contains(t, body, "removes the last schema files under it")
		assert.Contains(t, body, "**Database**: `"+dbName+"`")
		assert.Contains(t, body, "**Type**: `MySQL`")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for empty schema root auto-plan failure comment")
	}
}

// TestE2EReopenedPRAutoPlansCurrentHead verifies that reopening a PR follows
// the same auto-plan path as a new PR and records checks on the current commit.
func TestE2EReopenedPRAutoPlansCurrentHead(t *testing.T) {
	dbName := "webhook_reopened_autoplan"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	// Fake GitHub returns schema files and PR metadata for the reopened commit.
	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "reopened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Schema Change Plan")
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, dbName)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for reopened auto-plan comment")
	}

	select {
	case cr := <-result.checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, "abc123", cr.HeadSHA)
		assert.Equal(t, checkStatusCompleted, cr.Status)
		assert.Equal(t, checkConclusionActionRequired, cr.Conclusion)
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for reopened auto-plan check run")
	}

	// The stored check state must be tied to the reopened commit SHA, not any
	// stale SHA from before the PR was closed.
	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, "abc123", check.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, check.Conclusion)
}

// TestE2ERetargetedPRAutoPlansAgainstTheNewBase verifies that moving a PR's
// base branch re-plans it, and that an ordinary title or body edit does not.
// The diff against the base decides which databases a PR touches, so a retarget
// can change that answer — a plan and its merge-blocking check must not outlive
// the base they were computed against. Both arrive as the same action, so the
// retarget is told apart by the previous base ref GitHub reports with it.
func TestE2ERetargetedPRAutoPlansAgainstTheNewBase(t *testing.T) {
	dbName := "webhook_retarget_autoplan"
	svc := setupE2EService(t, dbName)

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

	editedReq := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "edited",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)
	editedRR := httptest.NewRecorder()
	h.ServeHTTP(editedRR, editedReq)
	require.Equal(t, http.StatusOK, editedRR.Code)
	assert.Contains(t, editedRR.Body.String(), "pull_request action ignored")

	retargetReq := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:      "edited",
		headSHA:     "abc123",
		headRef:     "feature-branch",
		baseRefFrom: "stacked-parent",
	}, nil)
	retargetRR := httptest.NewRecorder()
	h.ServeHTTP(retargetRR, retargetReq)
	require.Equal(t, http.StatusOK, retargetRR.Code)
	assert.Contains(t, retargetRR.Body.String(), "auto-plan started")

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Schema Change Plan")
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, dbName)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for retargeted auto-plan comment")
	}

	select {
	case cr := <-result.checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, "abc123", cr.HeadSHA)
		assert.Equal(t, checkStatusCompleted, cr.Status)
		assert.Equal(t, checkConclusionActionRequired, cr.Conclusion)
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for retargeted auto-plan check run")
	}
}

// TestE2EAutoPlanIgnoresSchemaFilesTheDefaultBranchAlreadyHolds verifies that a
// PR is planned for the schema it proposes, not for everything its changed-file
// list happens to carry. A branch whose base lags, or briefly points elsewhere,
// is reported as changing files it only inherited from history — and one
// inherited schema file is enough to resolve another team's database and block
// the PR with a plan for schema it never touched. A file the default branch
// already holds at the same content is not this PR's change, so it resolves no
// database and the PR is left to merge.
func TestE2EAutoPlanIgnoresSchemaFilesTheDefaultBranchAlreadyHolds(t *testing.T) {
	dbName := "webhook_autoplan_inherited_file"
	svc := setupE2EService(t, dbName)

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
	result.baseHolds("schema/" + dbName + "/users.sql")
	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	select {
	case cr := <-result.checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, "abc123", cr.HeadSHA)
		assert.Equal(t, checkStatusCompleted, cr.Status)
		assert.Equal(t, checkConclusionSuccess, cr.Conclusion)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the passing aggregate check run")
	}

	select {
	case body := <-result.comments:
		require.FailNow(t, fmt.Sprintf("expected no plan comment for a file the default branch already holds, got: %s", body))
	case <-time.After(3 * time.Second):
	}
}

// TestE2EAutoPlanDiscardsAPlanWhoseBaseMovedDuringDiscovery verifies that a plan
// is published only for the PR it was computed from. Retargeting a PR changes
// which commits it proposes and so which databases it touches, and that can land
// while discovery is still running. Publishing then would post a plan — and a
// merge-blocking check — describing a base the PR no longer has, so the plan is
// discarded and the retarget's own delivery plans the PR against its new base.
func TestE2EAutoPlanDiscardsAPlanWhoseBaseMovedDuringDiscovery(t *testing.T) {
	dbName := "webhook_autoplan_base_moved"
	svc := setupE2EService(t, dbName)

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

	// Discovery reads the default branch tip after the base ref was snapshotted
	// and before the plan would be published, so retargeting the PR from that
	// read lands the new base squarely in the middle of the flow.
	var retarget sync.Once
	moveBaseDuringDiscovery := func() string {
		retarget.Do(func() { result.BaseRef.Store(new("release-1")) })
		return "def456"
	}
	result.BaseTip.Store(&moveBaseDuringDiscovery)

	// The release branch remains enforced, so its retarget delivery must plan.
	serveUnrequiredTarget(t, mux)
	mux.HandleFunc("GET /repos/octocat/hello-world/rules/branches/release-1", func(w http.ResponseWriter, _ *http.Request) {
		_, err := fmt.Fprint(w, `[{"type":"required_status_checks","parameters":{"required_status_checks":[{"context":"SchemaBot (staging)"}]}}]`)
		require.NoError(t, err)
	})

	h := newE2EHandler(t, svc, client)

	openedReq := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)
	openedRR := httptest.NewRecorder()
	h.ServeHTTP(openedRR, openedReq)
	require.Equal(t, http.StatusOK, openedRR.Code)
	assert.Contains(t, openedRR.Body.String(), "auto-plan started")

	require.Eventually(t, func() bool { return result.BaseRef.Load() != nil },
		webhookIntegrationPollDeadline, 50*time.Millisecond,
		"discovery never read the default branch tip, so the base never moved under it")

	select {
	case body := <-result.comments:
		require.FailNow(t, fmt.Sprintf("expected no plan comment for a base the PR no longer has, got: %s", body))
	case <-time.After(3 * time.Second):
	}

	// The retarget's own delivery plans the PR against the base it now has.
	retargetReq := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:      "edited",
		headSHA:     "abc123",
		headRef:     "feature-branch",
		baseRefFrom: "main",
	}, nil)
	retargetRR := httptest.NewRecorder()
	h.ServeHTTP(retargetRR, retargetReq)
	require.Equal(t, http.StatusOK, retargetRR.Code)
	assert.Contains(t, retargetRR.Body.String(), "auto-plan started")

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Schema Change Plan")
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, dbName)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the plan comment on the retargeted PR")
	}
}

// A push lands while discovery is still running, so the DDL a plan computed
// describes a commit the PR no longer has. Publishing it would post a plan — and
// a merge-blocking check — for schema that is no longer proposed, so the plan is
// discarded and the push's own delivery plans the PR at its new head.
func TestE2EAutoPlanDiscardsAPlanWhoseHeadMovedDuringDiscovery(t *testing.T) {
	dbName := "webhook_autoplan_head_moved"
	svc := setupE2EService(t, dbName)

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

	// The head the delivery carries is served to the snapshot read at the top of
	// discovery; every later read reports the commit that landed under it, which
	// is what the uncached re-verification before publishing sees.
	result.HeadSHAs = []string{"abc123", "newsha456"}

	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	select {
	case body := <-result.comments:
		require.FailNow(t, fmt.Sprintf("expected no plan comment for a head the PR no longer has, got: %s", body))
	case <-time.After(3 * time.Second):
	}

	// The push's own delivery plans the PR at the head it now has.
	pushReq := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "synchronize",
		headSHA: "newsha456",
		headRef: "feature-branch",
	}, nil)
	pushRR := httptest.NewRecorder()
	h.ServeHTTP(pushRR, pushReq)
	require.Equal(t, http.StatusOK, pushRR.Code)
	assert.Contains(t, pushRR.Body.String(), "auto-plan started")

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Schema Change Plan")
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, dbName)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the plan comment on the pushed head")
	}
}

// SchemaBot loses PR access after discovery. Without a fresh head and target,
// it publishes neither a plan nor a Check Run. The required result stays absent,
// and the returned verification error remains retryable rather than becoming
// evidence that this target is excluded.
func TestE2EAutoPlanFailsClosedWhenThePRCannotBeReVerifiedBeforePublishing(t *testing.T) {
	dbName := "webhook_autoplan_reverify_fails"
	svc := setupE2EService(t, dbName)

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
	result.FailPRReadsAfterFirstFetch.Store(true)

	h := newE2EHandler(t, svc, client)

	ctx := ghclient.WithPRInfoCache(t.Context())
	message, err := h.runAutoPlanForPR(ctx, ghclient.NewInstallationClient(client, testLogger()), "octocat/hello-world", 1, "abc123", 12345, "pull_request", "opened", "", "")
	require.ErrorContains(t, err, "re-verify")
	assert.Equal(t, "plan publish verification failed", message)
	assert.Empty(t, result.checkRuns, "no result is published without fresh PR evidence")
	assert.Empty(t, result.comments, "an unverified plan is never shown")

}

func TestE2EAutoPlanWithLintViolations(t *testing.T) {
	dbName := "webhook_autoplan_lint"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	// Use a FLOAT column (triggers has_float linter at warning severity, not unsafe).
	schemaFiles := map[string]string{
		"bad_table.sql": "CREATE TABLE `bad_table` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `amount` float NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	factory := &fakeClientFactory{client: installClient}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())

	// Send a pull_request "opened" webhook to trigger auto-plan
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	// Wait for the plan comment — should include lint violations from LintSchema
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "Schema Change Plan")
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, "Lint Warnings", "plan comment should include lint violations section")
		assert.Contains(t, body, "bad_table", "lint warning should reference the table name")
	case <-time.After(30 * time.Second):
		require.FailNow(t, "timed out waiting for auto-plan comment with lint violations")
	}

	// Verify check run was created
	select {
	case cr := <-result.checkRuns:
		assert.Contains(t, cr.Name, "SchemaBot")
		assert.Equal(t, "completed", cr.Status)
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for check run")
	}
}

// autoPlanCommentFixture is a PR whose schema files create one table. When
// upToDate is set the table already exists on the live database, so every
// auto-plan on the PR resolves to no changes; otherwise it plans the CREATE
// TABLE. deleted receives the ID of each plan comment the handler deletes from
// the timeline.
type autoPlanCommentFixture struct {
	svc      *api.Service
	mux      *http.ServeMux
	result   *planFlowResult
	h        *Handler
	deleted  chan string
	upToDate bool
}

func setupNoChangesAutoPlan(t *testing.T, dbName string) *autoPlanCommentFixture {
	t.Helper()
	return setupAutoPlanCommentFixture(t, dbName, true)
}

func setupAutoPlanCommentFixture(t *testing.T, dbName string, upToDate bool) *autoPlanCommentFixture {
	t.Helper()
	svc := setupE2EService(t, dbName)
	if upToDate {
		preCreateUsersTable(t, dbName)
	}

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": usersTableDDL + ";",
	}
	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)

	deleted := make(chan string, 4)
	mux.HandleFunc("DELETE /repos/octocat/hello-world/issues/comments/{id}", func(w http.ResponseWriter, r *http.Request) {
		deleted <- r.PathValue("id")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /graphql", func(w http.ResponseWriter, _ *http.Request) {
		t.Error("an unactioned plan comment must be deleted, not minimized")
		w.WriteHeader(http.StatusInternalServerError)
	})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	h := NewHandler(svc, &fakeClientFactory{client: installClient}, nil, logger, WithInsecureSkipSignatureVerification())

	return &autoPlanCommentFixture{svc: svc, mux: mux, result: result, h: h, deleted: deleted, upToDate: upToDate}
}

// usersTableDDL is the table the fixture's schema files declare.
const usersTableDDL = "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"

// preCreateUsersTable creates the fixture's table on the live database so the
// PR's schema files already match it.
func preCreateUsersTable(t *testing.T, dbName string) {
	t.Helper()
	appDSN := strings.Replace(e2eTargetDSN, "/target_test", "/"+dbName, 1) + "&multiStatements=true"
	db, err := sql.Open("block-mysql", appDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	_, err = db.ExecContext(t.Context(), usersTableDDL)
	require.NoError(t, err)
}

// synchronize delivers a synchronize webhook moving the PR from beforeSHA to
// headSHA and waits for the auto-plan's check run: passing when the PR is up
// to date, action required when it still has changes.
func (f *autoPlanCommentFixture) synchronize(t *testing.T, beforeSHA, headSHA string) {
	t.Helper()
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:    "synchronize",
		beforeSHA: beforeSHA,
		headSHA:   headSHA,
		headRef:   "feature-branch",
	}, nil)
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	select {
	case cr := <-f.result.checkRuns:
		assert.Equal(t, "completed", cr.Status)
		if f.upToDate {
			assert.Equal(t, "success", cr.Conclusion)
		} else {
			assert.Equal(t, "action_required", cr.Conclusion)
		}
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for check run")
	}
}

// requireNoCommentActivity fails if the handler posts or deletes a comment
// within a short settling window.
func (f *autoPlanCommentFixture) requireNoCommentActivity(t *testing.T) {
	t.Helper()
	select {
	case body := <-f.result.comments:
		require.FailNow(t, fmt.Sprintf("expected no comment for auto-plan with no changes, but got: %s", body))
	case id := <-f.deleted:
		require.FailNow(t, fmt.Sprintf("expected no plan comment to be deleted, but comment %s was", id))
	case <-time.After(3 * time.Second):
	}
}

// A user ran `schemabot plan` and got an answer, then a push that touches the
// schema files lands and its auto-plan resolves to no changes. The PR already
// showed a plan, so it must keep showing a current one: the auto-plan posts its
// no-changes plan comment, which supersedes the prior head's comment through
// the normal tracked-post path. No apply acted on the prior head, so its
// comment is deleted rather than minimized — but only after its replacement is
// on the PR.
func TestE2EAutoPlanNoChangesSupersedesPriorHeadPlan(t *testing.T) {
	dbName := "webhook_autoplan_nochange"
	f := setupNoChangesAutoPlan(t, dbName)
	registerCompareFiles(t, f.mux, "priorsha", "abc123", []*gh.CommitFile{{
		Filename: new("schema/" + dbName + "/users.sql"),
		Status:   new("modified"),
	}})
	insertPlanCommentRow(t, f.svc.Storage(), "octocat/hello-world", 1, dbName, "staging", "priorsha", 9001, "IC_stale_prior")

	f.synchronize(t, "priorsha", "abc123")

	select {
	case body := <-f.result.comments:
		firstLine, _, _ := strings.Cut(body, "\n")
		assert.Equal(t, "## Schema Change Plan — Staging", firstLine)
		assert.Contains(t, body, "No schema changes detected")
		assert.Contains(t, body, dbName)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the no-changes plan comment")
	}
	select {
	case id := <-f.deleted:
		assert.Equal(t, "9001", id)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the prior head's plan comment to be deleted")
	}
	requireOnlyVisiblePlanComment(t, f, dbName, "abc123", true)
}

// A PR planned two databases at its prior head, then a push drops one of
// them. The push's auto-plan posts a fresh comment for the database it still
// plans, which retires that database's prior comment, but nothing is posted for
// the dropped database. Its prior-head comment is deleted too, so the PR stops
// showing DDL and an apply prompt for a database it no longer changes.
func TestE2EAutoPlanRetiresPlanCommentOfDroppedDatabase(t *testing.T) {
	dbName := "webhook_autoplan_dropped_sibling"
	f := setupNoChangesAutoPlan(t, dbName)
	registerCompareFiles(t, f.mux, "priorsha", "abc123", []*gh.CommitFile{{
		Filename: new("schema/" + dbName + "/users.sql"),
		Status:   new("modified"),
	}})
	insertPlanCommentRow(t, f.svc.Storage(), "octocat/hello-world", 1, dbName, "staging", "priorsha", 9001, "IC_kept_prior")
	insertPlanCommentRow(t, f.svc.Storage(), "octocat/hello-world", 1, "dropped_db", "staging", "priorsha", 9002, "IC_dropped_prior")

	f.synchronize(t, "priorsha", "abc123")

	var deleted []string
	for len(deleted) < 2 {
		select {
		case id := <-f.deleted:
			deleted = append(deleted, id)
		case <-time.After(webhookIntegrationPollDeadline):
			require.FailNow(t, fmt.Sprintf("timed out waiting for both prior-head plan comments to be deleted; deleted so far: %v", deleted))
		}
	}
	assert.ElementsMatch(t, []string{"9001", "9002"}, deleted)
	assert.Empty(t, unretiredHeads(t, f.svc.Storage(), "octocat/hello-world", 1, "dropped_db", "mysql"),
		"the dropped database has no visible plan comment")
	requireOnlyVisiblePlanComment(t, f, dbName, "abc123", true)
}

// requireOnlyVisiblePlanComment waits until the slot's only visible plan
// comment is the one posted at headSHA, recorded with the given outcome.
func requireOnlyVisiblePlanComment(t *testing.T, f *autoPlanCommentFixture, dbName, headSHA string, upToDate bool) {
	t.Helper()
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		comments, err := f.svc.Storage().PlanComments().ListUnretiredForSlot(
			t.Context(), "octocat/hello-world", 1, dbName, "mysql")
		if !assert.NoError(collect, err) || !assert.Len(collect, comments, 1) {
			return
		}
		assert.Equal(collect, headSHA, comments[0].HeadSHA)
		assert.Equal(collect, upToDate, comments[0].UpToDate)
	}, webhookIntegrationPollDeadline, 100*time.Millisecond)
}

// A PR whose auto-plan resolves to no changes and that has never shown a plan
// comment stays quiet: the passing check run alone reports the green state.
func TestE2EAutoPlanNoChangesWithoutPriorPlanSkipsComment(t *testing.T) {
	dbName := "webhook_autoplan_nochange_quiet"
	f := setupNoChangesAutoPlan(t, dbName)

	f.synchronize(t, "", "abc123")

	f.requireNoCommentActivity(t)
	assert.Empty(t, unretiredHeads(t, f.svc.Storage(), "octocat/hello-world", 1, dbName, "mysql"))
}

// schemaNeutralSync lays out a push from oldsha to newsha that touches no
// schema input, as a merge of the default branch does.
func schemaNeutralSync(t *testing.T, f *autoPlanCommentFixture) {
	t.Helper()
	f.result.HeadSHAs = []string{"newsha"}
	registerFreshBaseComparison(t, f.mux, "newsha")
	registerCompareFiles(t, f.mux, "oldsha", "newsha", []*gh.CommitFile{{
		Filename: new("app/service.go"),
		Status:   new("modified"),
	}})
}

// A user ran `schemabot plan` and got a no-changes answer, then pushed a
// schema-neutral commit (a merge of the default branch) whose auto-plan also
// resolves to no changes. The visible plan comment covers the current schema
// inputs and still matches the plan, so it stays on the PR as the answer
// instead of being deleted, and no new comment is posted for the push.
func TestE2EAutoPlanNoChangesSchemaNeutralSyncKeepsVisiblePlan(t *testing.T) {
	dbName := "webhook_autoplan_nochange_neutral"
	f := setupNoChangesAutoPlan(t, dbName)
	schemaNeutralSync(t, f)
	insertPlanCommentRowWithOutcome(t, f.svc.Storage(), "octocat/hello-world", 1, dbName, "staging", "oldsha", 9001, "IC_command_reply", true)

	f.synchronize(t, "oldsha", "newsha")

	f.requireNoCommentActivity(t)
	assert.Equal(t, []string{"oldsha"}, unretiredHeads(t, f.svc.Storage(), "octocat/hello-world", 1, dbName, "mysql"),
		"the visible plan comment stays on the PR")
}

// The visible plan comment shows DDL, and the change is applied outside the PR
// before a schema-neutral push. The schema inputs did not change, but the plan
// did: the auto-plan resolves to no changes, so the comment still offering the
// DDL and its apply prompt no longer matches. The auto-plan posts its
// no-changes comment, which supersedes the outdated one.
func TestE2EAutoPlanNoChangesSchemaNeutralSyncReplacesOutdatedPlan(t *testing.T) {
	dbName := "webhook_autoplan_nochange_neutral_outdated"
	f := setupNoChangesAutoPlan(t, dbName)
	schemaNeutralSync(t, f)
	insertPlanCommentRowWithOutcome(t, f.svc.Storage(), "octocat/hello-world", 1, dbName, "staging", "oldsha", 9001, "IC_shows_ddl", false)

	f.synchronize(t, "oldsha", "newsha")

	select {
	case body := <-f.result.comments:
		assert.Contains(t, body, "No schema changes detected")
		assert.NotContains(t, body, "CREATE TABLE")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the no-changes plan comment")
	}
	select {
	case id := <-f.deleted:
		assert.Equal(t, "9001", id)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the outdated plan comment to be deleted")
	}
	requireOnlyVisiblePlanComment(t, f, dbName, "newsha", true)
}

// The visible plan comment says the schema is up to date, and the live table
// is dropped outside the PR before a schema-neutral push. The auto-plan now
// plans the CREATE TABLE, so the comment saying there is nothing to do no
// longer matches. The auto-plan posts the plan with the DDL, which supersedes
// the outdated comment.
func TestE2EAutoPlanSchemaNeutralSyncReplacesOutdatedUpToDatePlan(t *testing.T) {
	dbName := "webhook_autoplan_neutral_outdated_up_to_date"
	f := setupAutoPlanCommentFixture(t, dbName, false)
	schemaNeutralSync(t, f)
	insertPlanCommentRowWithOutcome(t, f.svc.Storage(), "octocat/hello-world", 1, dbName, "staging", "oldsha", 9001, "IC_shows_no_changes", true)

	f.synchronize(t, "oldsha", "newsha")

	select {
	case body := <-f.result.comments:
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, "users")
		assert.NotContains(t, body, "No schema changes detected")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the replacement plan comment")
	}
	select {
	case id := <-f.deleted:
		assert.Equal(t, "9001", id)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the outdated plan comment to be deleted")
	}
	requireOnlyVisiblePlanComment(t, f, dbName, "newsha", false)
}

func TestE2EAutoPlanNoSchemaFiles(t *testing.T) {
	dbName := "webhook_autoplan_noschema"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// PR info
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{
				Ref: new("feature-branch"),
				SHA: new("abc123"),
			},
			Base: &gh.PullRequestBranch{
				Ref:  new("main"),
				SHA:  new("def456"),
				Repo: &gh.Repository{DefaultBranch: new("main")},
			},
			User: &gh.User{Login: new("testuser")},
		})
	})

	// PR changed files — only non-schema files
	filesFetched := make(chan struct{})
	var filesFetchedOnce sync.Once
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, r *http.Request) {
		filesFetchedOnce.Do(func() { close(filesFetched) })
		files := []*gh.CommitFile{
			{Filename: new("README.md"), Status: new("modified"), Additions: new(6), Deletions: new(2)},
			{Filename: new("main.go"), Status: new("modified"), Additions: new(14), Deletions: new(3)},
		}
		_ = json.NewEncoder(w).Encode(files)
	})
	checkRuns := make(chan checkRunCapture, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})
	comments := make(chan string, 1)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", commentRecorder(t, comments))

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
	select {
	case <-filesFetched:
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for no-schema auto-plan discovery")
	}
	select {
	case cr := <-checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, checkStatusCompleted, cr.Status)
		assert.Equal(t, checkConclusionSuccess, cr.Conclusion)
		assert.Equal(t, "abc123", cr.HeadSHA)
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for no-schema passing aggregate check run")
	}
	var check *storage.Check
	var checkErr error
	require.Eventually(t, func() bool {
		check, checkErr = svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, aggregateSentinel, aggregateSentinel, aggregateSentinel)
		return checkErr == nil && check != nil
	}, webhookIntegrationCheckRunDeadline, 100*time.Millisecond, "no-schema auto-plan should store a passing aggregate check")
	require.NoError(t, checkErr)
	require.NotNil(t, check)
	assert.Equal(t, "abc123", check.HeadSHA)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionSuccess, check.Conclusion)
	select {
	case body := <-comments:
		require.FailNow(t, fmt.Sprintf("expected no plan comment for no-schema auto-plan, got: %s", body))
	case <-time.After(250 * time.Millisecond):
	}
}

// TestE2EAutoPlanBootstrapDoesNotBlockWebhookAck verifies that pull-request
// auto-plan acknowledges the webhook before GitHub client construction runs.
// Client construction can perform remote GitHub calls, so the response path must
// not depend on it being fast or available.
func TestE2EAutoPlanBootstrapDoesNotBlockWebhookAck(t *testing.T) {
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging"})
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	bootstrapStarted := make(chan struct{})
	bootstrapRelease := make(chan struct{})
	factory := &fakeClientFactory{
		forInstallationStarted: bootstrapStarted,
		forInstallationRelease: bootstrapRelease,
		forInstallationErr:     errors.New("github unavailable"),
	}

	h := NewHandler(svc, factory, nil, logger, WithInsecureSkipSignatureVerification())
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	served := make(chan struct{})
	go func() {
		h.ServeHTTP(rr, req)
		close(served)
	}()

	select {
	case <-served:
	case <-time.After(time.Second):
		require.FailNow(t, "webhook response waited for auto-plan bootstrap")
	}
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	select {
	case <-bootstrapStarted:
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for async auto-plan bootstrap")
	}
	close(bootstrapRelease)
}

// TestE2EGitHubUnavailableDuringConfigDiscoveryPublishesFailingAggregates
// verifies that SchemaBot fails closed when it can verify the PR commit but
// cannot inspect changed files because GitHub returns an availability error.
func TestE2EGitHubUnavailableDuringConfigDiscoveryPublishesFailingAggregates(t *testing.T) {
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging", "production"})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// PR metadata is available, so SchemaBot knows the current commit SHA and
	// can safely publish failing aggregate checks against that SHA.
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{
				Ref: new("feature-branch"),
				SHA: new("abc123"),
			},
			Base: &gh.PullRequestBranch{
				Ref:  new("main"),
				SHA:  new("def456"),
				Repo: &gh.Repository{DefaultBranch: new("main")},
			},
			User: &gh.User{Login: new("testuser")},
		})
	})

	// Changed-file discovery fails after the PR commit is known. This is a
	// fail-closed condition for every configured environment.
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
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

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	seen := map[string]bool{}
	for i := range 2 {
		select {
		case cr := <-checkRuns:
			seen[cr.Name] = true
			assert.Equal(t, checkStatusCompleted, cr.Status)
			assert.Equal(t, checkConclusionFailure, cr.Conclusion)
			assert.Equal(t, "abc123", cr.HeadSHA)
		case <-time.After(webhookIntegrationCheckRunDeadline):
			require.FailNow(t, fmt.Sprintf("timed out waiting for failing aggregate check run %d/2, seen: %v", i+1, seen))
		}
	}
	assert.True(t, seen["SchemaBot (staging)"])
	assert.True(t, seen["SchemaBot (production)"])

	// Each aggregate stores a machine-readable GitHub-unavailable blocking
	// reason so operators can distinguish this from a schema/config error.
	for _, env := range []string{"staging", "production"} {
		var check *storage.Check
		var checkErr error
		require.Eventually(t, func() bool {
			check, checkErr = svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, env, aggregateSentinel, aggregateSentinel)
			return checkErr == nil && check != nil
		}, webhookIntegrationCheckRunDeadline, 100*time.Millisecond, "stored aggregate check should be visible for %s", env)
		require.NoError(t, checkErr)
		require.NotNil(t, check)
		assert.Equal(t, githubConfigDiscoveryUnavailableBlock.blockingReason, check.BlockingReason)
		assert.Contains(t, check.ErrorMessage, githubConfigDiscoveryUnavailableBlock.message)
	}
}

// TestE2EPRFileCapPublishesFailingAggregatesNamingTheCap verifies what a PR
// author sees when their PR changes more files than GitHub will report for a
// single pull request. SchemaBot never plans from a truncated changed-file
// list — the part GitHub withheld could contain a schema change — so the
// aggregate fails closed in every configured environment whether or not the
// reported files include a schema change. The block is distinct from a GitHub
// outage and from a configuration error, and the check text names the cap and
// the remedy instead of telling the author to retry a check that will keep
// returning the same incomplete list, or leaving the author staring at a
// required check that never reports.
func TestE2EPRFileCapPublishesFailingAggregatesNamingTheCap(t *testing.T) {
	scenarios := []struct {
		name          string
		schemaFile    string
		schemaVisible bool
	}{
		{name: "schema change visible in reported files", schemaFile: "apps/orders/schema/users.sql", schemaVisible: true},
		{name: "no schema change visible (refactor shape)", schemaFile: "", schemaVisible: false},
	}
	for _, tc := range scenarios {
		t.Run(tc.name, func(t *testing.T) {
			metricsReader := newDispatchMetricsReader(t)
			svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging", "production"})

			mux := http.NewServeMux()
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)

			client := gh.NewClient(nil)
			client.BaseURL, _ = url.Parse(server.URL + "/")

			// PR metadata is available, so SchemaBot knows the current commit SHA and
			// can publish the failing aggregates against that SHA.
			mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(gh.PullRequest{
					Head: &gh.PullRequestBranch{
						Ref: new("feature-branch"),
						SHA: new("abc123"),
					},
					Base: &gh.PullRequestBranch{
						Ref:  new("main"),
						SHA:  new("def456"),
						Repo: &gh.Repository{DefaultBranch: new("main")},
					},
					User: &gh.User{Login: new("testuser")},
				})
			})

			var filePages atomic.Int64
			servePRFileListPastCap(t, mux, 1, &filePages, tc.schemaFile)

			checkRuns := make(chan checkRunCapture, 10)
			mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
				var body checkRunCapture
				_ = json.NewDecoder(r.Body).Decode(&body)
				checkRuns <- body
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
			})

			h := newE2EHandler(t, svc, client)

			req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
				action:  "opened",
				headSHA: "abc123",
				headRef: "feature-branch",
			}, nil)

			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)

			require.Equal(t, http.StatusOK, rr.Code)

			seen := map[string]bool{}
			for i := range 2 {
				select {
				case cr := <-checkRuns:
					seen[cr.Name] = true
					assert.Equal(t, checkStatusCompleted, cr.Status)
					assert.Equal(t, checkConclusionFailure, cr.Conclusion)
					assert.Equal(t, "abc123", cr.HeadSHA)
					assert.Contains(t, cr.Output.Summary, "more files than GitHub will report for a single pull request",
						"the check must name the cap that stopped the plan")
					assert.Contains(t, cr.Output.Summary, "smaller PR",
						"the check must tell the author how to get a plan")
				case <-time.After(webhookIntegrationCheckRunDeadline):
					require.FailNow(t, fmt.Sprintf("timed out waiting for failing aggregate check run %d/2, seen: %v", i+1, seen))
				}
			}
			assert.True(t, seen["SchemaBot (staging)"])
			assert.True(t, seen["SchemaBot (production)"])
			assert.Positive(t, filePages.Load(), "auto-plan must have listed PR files before failing closed")

			// Each aggregate stores the file-cap blocking reason, so an operator can
			// tell this apart from a GitHub outage or a broken SchemaBot configuration.
			for _, env := range []string{"staging", "production"} {
				var check *storage.Check
				var checkErr error
				require.Eventually(t, func() bool {
					check, checkErr = svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, env, aggregateSentinel, aggregateSentinel)
					return checkErr == nil && check != nil
				}, webhookIntegrationCheckRunDeadline, 100*time.Millisecond, "stored aggregate check should be visible for %s", env)
				require.NoError(t, checkErr)
				require.NotNil(t, check)
				assert.Equal(t, prFileCapExceededBlock.blockingReason, check.BlockingReason)
				assert.Equal(t, prFileCapExceededBlock.message, check.ErrorMessage)
			}

			// Both shapes get the same check, so the counter's schema_visible
			// label is the only place an operator can see how many cap hits look
			// schema-related versus pure refactors.
			capPoints := collectCounterPoints(t, metricsReader, "schemabot.github.pr_file_cap_exceeded_total")
			require.Len(t, capPoints, 1, "the cap must be counted exactly once per auto-plan run")
			assertStringAttr(t, capPoints[0].Attributes, "repository", "octocat/hello-world")
			schemaVisible, ok := capPoints[0].Attributes.Value("schema_visible")
			require.True(t, ok, "the cap counter must carry the schema_visible label")
			assert.Equal(t, tc.schemaVisible, schemaVisible.AsBool(),
				"schema_visible must reflect whether the reported prefix showed a schema or config path")

			// Discovery reports the cap as blocked rather than error, keeping a
			// deterministic property of the PR out of the discovery-error signal
			// operators watch for outages and broken configuration.
			var discoveryStatuses []string
			for _, point := range collectCounterPoints(t, metricsReader, "schemabot.status_check_operations_total") {
				if operation, found := point.Attributes.Value("operation"); found && operation.AsString() == "schema_config_discovery" {
					status, hasStatus := point.Attributes.Value("status")
					require.True(t, hasStatus, "a status-check operation must carry a status")
					discoveryStatuses = append(discoveryStatuses, status.AsString())
				}
			}
			assert.Equal(t, []string{"blocked"}, discoveryStatuses,
				"the cap must be reported as blocked, never as a discovery error")
		})
	}
}

// TestE2EGitHubUnavailableDuringAutoPlanDoesNotPublishCheckRun verifies that
// SchemaBot does not create or store a check run when it cannot verify the
// current PR commit SHA at all.
func TestE2EGitHubUnavailableDuringAutoPlanDoesNotPublishCheckRun(t *testing.T) {
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"staging"})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// The initial PR lookup fails, so SchemaBot does not know which commit SHA
	// a check run should target.
	prFetchAttempted := make(chan struct{})
	var prFetchAttemptedOnce sync.Once
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		prFetchAttemptedOnce.Do(func() { close(prFetchAttempted) })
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

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")
	select {
	case <-prFetchAttempted:
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for auto-plan to verify PR head")
	}

	// Publishing a check run without a verified head SHA could mark the wrong
	// commit, so no GitHub or stored aggregate check should be created.
	select {
	case cr := <-checkRuns:
		require.FailNow(t, fmt.Sprintf("GitHub outage should not publish a check run, got: %+v", cr))
	case <-time.After(250 * time.Millisecond):
	}

	aggregate, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	assert.Nil(t, aggregate)
}

// TestE2EAutoPlanFailureCommentAttributesAutomaticTrigger verifies the
// failure comment for an auto-plan that fails after dispatch: config
// discovery succeeds, but the dispatched plan's own GitHub reads fail. The
// comment must attribute the plan to the automatic pull request trigger and
// name the deployment's environment scope — an auto-plan has no requesting
// user and no single target environment, so the deployment's own scope is
// what tells the reader which SchemaBot instance failed. It must never
// render a bare @ mention or an empty environment code span.
func TestE2EAutoPlanFailureCommentAttributesAutomaticTrigger(t *testing.T) {
	dbName := "webhook_autoplan_failure_attribution"
	svc := setupE2EService(t, dbName)
	svc.Config().AllowedEnvironments = []string{"staging"}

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
	// Discovery reads the changed files once; the dispatched plan re-fetches
	// them with a fresh client and hits the outage.
	result.FailPRFilesAfterFirstFetch.Store(true)

	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "## ❌ Plan Failed")
		assert.Contains(t, body, "**Environment**: `staging`",
			"an auto-plan is not scoped to one environment, so the header must name the deployment's environment scope")
		assert.Contains(t, body, "Triggered automatically by a pull request update",
			"a system-triggered plan must be attributed to the pull request update")
		assert.NotContains(t, body, "**Environment**: ``")
		assert.NotContains(t, body, "Requested by @")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the auto-plan failure comment")
	}
}

// TestE2EAutoPlanWithOnlySchemaBotConfigChangeClearsRollbackCheck verifies the
// self-serve reconciliation path for a PR whose live database already matches
// the current schema files. A no-op schemabot.yaml edit should make config
// discovery deterministic, auto-plan no changes, and clear the
// rollback-created blocking check state without operator intervention.
func TestE2EAutoPlanWithOnlySchemaBotConfigChangeClearsRollbackCheck(t *testing.T) {
	dbName := "webhook_noop_config_reconcile"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	schemaSQL := "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"
	cfg, err := mysql.ParseDSN(e2eTargetDSN)
	require.NoError(t, err)
	cfg.DBName = dbName
	db, err := sql.Open("block-mysql", cfg.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	require.NoError(t, db.PingContext(ctx))
	_, err = db.ExecContext(ctx, strings.TrimSuffix(schemaSQL, ";"))
	require.NoError(t, err)

	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		HeadSHA:        "abc123",
		Environment:    "staging",
		DatabaseType:   "mysql",
		DatabaseName:   dbName,
		CheckRunID:     100,
		HasChanges:     true,
		Status:         checkStatusCompleted,
		Conclusion:     checkConclusionActionRequired,
		BlockingReason: rollbackCompletedBlock.blockingReason,
		ErrorMessage:   rollbackCompletedBlock.message,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	setupFakeGitHubForPlanWithPRFiles(t, mux, map[string]string{"users.sql": schemaSQL}, schemabotConfig, dbName, []*gh.CommitFile{
		{
			Filename: new("schema/schemabot.yaml"),
			Status:   new("modified"),
		},
	})

	h := newE2EHandler(t, svc, client)
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "synchronize"}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	var check *storage.Check
	require.Eventually(t, func() bool {
		check, err = svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
		return err == nil && check != nil && check.Status == checkStatusCompleted && check.Conclusion == checkConclusionSuccess
	}, webhookIntegrationPollDeadline, 500*time.Millisecond, "no-op config auto-plan should clear rollback-created blocking check")
	assert.Equal(t, "abc123", check.HeadSHA)
	assert.False(t, check.HasChanges)
	assert.Zero(t, check.ApplyID)
	assert.Empty(t, check.BlockingReason)
	assert.Empty(t, check.ErrorMessage)
}

// TestE2EMultiAppAutoPlan simulates a monorepo with multiple apps, each with their
// own schema directory and database. Verifies that a PR touching one app only creates
// checks for that app's database, not for others.
func TestE2EMultiAppAutoPlan(t *testing.T) {
	// Create two databases simulating two apps in a monorepo
	paymentsSvc := setupE2EService(t, "payments")
	ordersSvc := setupE2EService(t, "orders")
	_ = ordersSvc // orders is configured but not touched by this PR

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// Simulate a monorepo with two apps, each with their own schema dir:
	//   payments-service/mysql/schema/schemabot.yaml  → database: payments
	//   orders-service/mysql/schema/schemabot.yaml    → database: orders
	// The PR only changes payments — orders should NOT be planned.
	paymentsConfig := "database: payments\ntype: mysql\n"
	ordersConfig := "database: orders\ntype: mysql\n"
	transactionsSQL := "CREATE TABLE `transactions` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `amount_cents` bigint NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"
	auditLogSQL := "CREATE TABLE `audit_log` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `action` varchar(50) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"

	result := &planFlowResult{
		comments:  make(chan string, 10),
		reactions: make(chan string, 10),
		checkRuns: make(chan checkRunCapture, 10),
	}

	// PR info
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(gh.PullRequest{
			Head: &gh.PullRequestBranch{Ref: new("feature-branch"), SHA: new("abc123")},
			Base: &gh.PullRequestBranch{Ref: new("main"), SHA: new("def456"), Repo: &gh.Repository{DefaultBranch: new("main")}},
			User: &gh.User{Login: new("testuser")},
		})
	})

	// PR changed files in payments-service only (two namespaces: payments + payments_audit)
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1/files", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode([]*gh.CommitFile{
			{Filename: new("payments-service/mysql/schema/payments/transactions.sql"), Status: new("added")},
			{Filename: new("payments-service/mysql/schema/payments_audit/audit_log.sql"), Status: new("added")},
		})
	})

	// Git tree contains BOTH apps' schema files (full repo tree)
	treeEntries := []*gh.TreeEntry{
		// payments app (two namespaces)
		{Path: new("payments-service/mysql/schema/schemabot.yaml"), Mode: new("100644"), Type: new("blob"), SHA: new("configsha_payments"), Size: new(len(paymentsConfig))},
		{Path: new("payments-service/mysql/schema/payments/transactions.sql"), Mode: new("100644"), Type: new("blob"), SHA: new("blobsha_transactions"), Size: new(len(transactionsSQL))},
		{Path: new("payments-service/mysql/schema/payments_audit/audit_log.sql"), Mode: new("100644"), Type: new("blob"), SHA: new("blobsha_audit"), Size: new(len(auditLogSQL))},
		// orders app (not in changed files)
		{Path: new("orders-service/mysql/schema/schemabot.yaml"), Mode: new("100644"), Type: new("blob"), SHA: new("configsha_orders"), Size: new(len(ordersConfig))},
	}

	blobContents := map[string]string{
		"configsha_payments":   paymentsConfig,
		"blobsha_transactions": transactionsSQL,
		"blobsha_audit":        auditLogSQL,
		"configsha_orders":     ordersConfig,
	}

	registerRepositoryTrees(t, mux, repositoryTreeFixture{headSHA: "abc123", headEntries: treeEntries})

	mux.HandleFunc("GET /repos/octocat/hello-world/git/blobs/", func(w http.ResponseWriter, r *http.Request) {
		sha := r.URL.Path[len("/repos/octocat/hello-world/git/blobs/"):]
		if _, ok := blobContents[sha]; !ok {
			http.NotFound(w, r)
			return
		}
		encoded := base64.StdEncoding.EncodeToString([]byte(blobContents[sha]))
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `{"sha":"%s","content":"%s","encoding":"base64","size":%d}`, sha, encoded, len(blobContents[sha]))
	})

	mux.HandleFunc("GET /repos/octocat/hello-world/contents/", func(w http.ResponseWriter, r *http.Request) {
		filePath := r.URL.Path[len("/repos/octocat/hello-world/contents/"):]
		if filePath == "payments-service/mysql/schema/schemabot.yaml" {
			_ = json.NewEncoder(w).Encode(gh.RepositoryContent{
				Name:     new("schemabot.yaml"),
				Path:     new("payments-service/mysql/schema/schemabot.yaml"),
				Content:  new(base64.StdEncoding.EncodeToString([]byte(paymentsConfig))),
				Encoding: new("base64"),
			})
			return
		}
		http.NotFound(w, r)
	})

	// Capture comments, reactions, check runs
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		result.comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 99})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/comments/42/reactions", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/check-runs", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		result.checkRuns <- body
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})
	mux.HandleFunc("PATCH /repos/octocat/hello-world/check-runs/", func(w http.ResponseWriter, r *http.Request) {
		var body checkRunCapture
		_ = json.NewDecoder(r.Body).Decode(&body)
		result.checkRuns <- body
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{"id": 1})
	})

	// Wire up BOTH databases in the service
	h := newE2EHandler(t, paymentsSvc, client)

	// Send PR opened webhook (triggers auto-plan)
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "opened"}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	// Should get a plan comment for payments only, showing both namespaces
	select {
	case body := <-result.comments:
		assert.Contains(t, body, "payments", "plan comment should be for payments database")
		assert.NotContains(t, body, "orders", "should NOT plan orders database")
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, "transactions", "should include payments namespace table")
		assert.Contains(t, body, "audit_log", "should include payments_audit namespace table")
	case <-time.After(10 * time.Second):
		require.FailNow(t, "timed out waiting for plan comment")
	}

	// Only the aggregate check run should be created.
	hasAggregate := false
	deadline := time.After(5 * time.Second)
	for {
		select {
		case cr := <-result.checkRuns:
			if cr.Name == aggregateCheckName {
				hasAggregate = true
				goto checksDone
			}
		case <-deadline:
			goto checksDone
		}
	}
checksDone:
	assert.True(t, hasAggregate, "expected aggregate check run")
}

// A documentation PR preserves the registered production requirement without
// publishing an unregistered optional environment.
func TestE2EAutoPlanUsesRepositoryEnvironmentCoverage(t *testing.T) {
	dbName := "webhook_no_owned_envs"
	svc := setupE2EServiceWithAllowedEnvs(t, []string{"sandbox", "production"})
	configureE2EServiceEnvironments(t, svc, dbName, "staging", "production")
	client, mux := setupGitHubServer(t)
	result := setupFakeGitHubForPlanWithPRFiles(t, mux, map[string]string{
		"users.sql": "CREATE TABLE users (id BIGINT PRIMARY KEY)",
	}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName, []*gh.CommitFile{{Filename: new("README.md"), Status: new("modified"), Additions: new(3), Deletions: new(2)}})
	h := newE2EHandler(t, svc, client)
	drainWebhookWorkOnCleanup(t, h)
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "opened", headSHA: "abc123", headRef: "feature-branch"}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	cr := collectAggregateConclusion(t, result.checkRuns, "SchemaBot (production)", checkConclusionSuccess)
	assert.Equal(t, "abc123", cr.HeadSHA)
	assert.Equal(t, checkStatusCompleted, cr.Status)
	require.NotNil(t, cr.Output)
	assert.Equal(t, "No schema files changed", cr.Output.Title)
	require.Eventually(t, func() bool {
		aggregate, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "production", aggregateSentinel, aggregateSentinel)
		return err == nil && aggregate != nil && aggregate.Conclusion == checkConclusionSuccess && aggregate.BlockingReason == ""
	}, webhookIntegrationCheckRunDeadline, 10*time.Millisecond)
}

// Schema PRs publish only applicable environment names, on new commits and
// guarded backfill as well as their first plan.
func TestE2EAutoPlanPublishesApplicableEnvironmentChecks(t *testing.T) {
	for _, tc := range []struct {
		name        string
		served      []string
		databaseEnv string
	}{
		{name: "production only", served: []string{"sandbox", "production"}, databaseEnv: "production"},
		{name: "staging only", served: []string{"staging", "sandbox", "production"}, databaseEnv: "staging"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbName := "webhook_served_scope"
			svc := setupE2EServiceMultiEnv(t, dbName)
			svc.Config().AllowedEnvironments = tc.served
			dbConfig := svc.Config().Databases[dbName]
			for environment := range dbConfig.Environments {
				if environment != tc.databaseEnv {
					delete(dbConfig.Environments, environment)
				}
			}
			svc.Config().Databases[dbName] = dbConfig
			client, mux := setupGitHubServer(t)
			result := setupFakeGitHubForPlan(t, mux, map[string]string{
				"orders.sql": "CREATE TABLE `orders` (\n  `id` bigint unsigned NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
			}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
			h := newE2EHandler(t, svc, client)
			drainWebhookWorkOnCleanup(t, h)
			for _, action := range []string{"opened", "synchronize"} {
				headSHA := "abc123"
				if action == "synchronize" {
					ctx, cancel := context.WithTimeout(t.Context(), webhookIntegrationCheckRunDeadline)
					h.DrainInProcessWebhookWork(ctx)
					require.NoError(t, ctx.Err())
					cancel()
					headSHA = "newsha222"
					result.HeadSHAs = []string{headSHA}
				}
				req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: action, headSHA: headSHA, headRef: "feature-branch"}, nil)
				rr := httptest.NewRecorder()
				h.ServeHTTP(rr, req)
				require.Equal(t, http.StatusOK, rr.Code)
				collectAggregateConclusion(t, result.checkRuns, aggregateCheckNameForEnv("SchemaBot", tc.databaseEnv), checkConclusionActionRequired)
				require.Eventually(t, func() bool {
					for _, env := range tc.served {
						check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, env, aggregateSentinel, aggregateSentinel)
						if env != tc.databaseEnv {
							if err != nil || check != nil {
								return false
							}
							continue
						}
						if err != nil || check == nil || check.HeadSHA != headSHA {
							return false
						}
						want := checkConclusionSuccess
						if env == tc.databaseEnv {
							want = checkConclusionActionRequired
						}
						if check.Conclusion != want {
							return false
						}
					}
					return true
				}, webhookIntegrationCheckRunDeadline, 10*time.Millisecond)
			}
			ctx, cancel := context.WithTimeout(t.Context(), webhookIntegrationCheckRunDeadline)
			defer cancel()
			h.DrainInProcessWebhookWork(ctx)
			require.NoError(t, ctx.Err())
			// Backfill restores the applicable name without inventing coverage.
			missing, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, tc.databaseEnv, aggregateSentinel, aggregateSentinel)
			require.NoError(t, err)
			require.NotNil(t, missing)
			require.NoError(t, svc.Storage().Checks().Delete(ctx, missing.ID))
			// Without a plan request the schema PR is deferred, and nothing is
			// written: its check stays missing, so the merge stays blocked.
			deferred, err := h.BackfillPRCheckRuns(ctx, "octocat/hello-world", 1, 12345, api.CheckRunBackfillOptions{})
			require.NoError(t, err)
			assert.Equal(t, api.CheckRunBackfillResult{
				Outcome:      "deferred: PR changes managed schema",
				Deferred:     true,
				Databases:    []string{dbName},
				ChangedFiles: 1,
			}, deferred)
			h.DrainInProcessWebhookWork(ctx)
			require.NoError(t, ctx.Err())
			stillMissing, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, tc.databaseEnv, aggregateSentinel, aggregateSentinel)
			require.NoError(t, err)
			assert.Nil(t, stillMissing)
			backfilled, err := h.BackfillPRCheckRuns(ctx, "octocat/hello-world", 1, 12345, api.CheckRunBackfillOptions{Plan: true})
			require.NoError(t, err)
			assert.Equal(t, api.CheckRunBackfillResult{Outcome: "auto-plan started"}, backfilled)
			require.Eventually(t, func() bool {
				check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, tc.databaseEnv, aggregateSentinel, aggregateSentinel)
				return err == nil && check != nil && check.HeadSHA == "newsha222" && check.Conclusion == checkConclusionActionRequired
			}, webhookIntegrationCheckRunDeadline, 10*time.Millisecond)
		})
	}
}

// A PR that changes schema files under a directory the server config manages
// (databases.<db>.allowed_dirs) but contains no schemabot.yaml must fail closed:
// dropping or omitting the config cannot silently land DDL ungated. SchemaBot
// publishes a blocking aggregate instead of a passing one. To offboard a
// directory an operator removes it from allowed_dirs in the server config.
func TestE2EAutoPlanManagedDirMissingConfigBlocks(t *testing.T) {
	dbName := "webhook_autoplan_managed_dir_missing_config"
	svc := setupE2EService(t, dbName)
	dbConfig := svc.Config().Databases[dbName]
	dbConfig.AllowedRepos = []string{"octocat/hello-world"}
	dbConfig.AllowedDirs = []string{"schema"}
	svc.Config().Databases[dbName] = dbConfig

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	// Empty schemabotConfig: the schema directory is server-managed via
	// allowed_dirs, but no schemabot.yaml resolves for it (as if removed).
	result := setupFakeGitHubForPlan(t, mux, schemaFiles, "", dbName)

	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	var aggregateCheck checkRunCapture
	select {
	case aggregateCheck = <-result.checkRuns:
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for managed-dir-missing-config aggregate check run")
	}
	assert.Equal(t, aggregateCheckName, aggregateCheck.Name)
	assert.Equal(t, "completed", aggregateCheck.Status)
	assert.Equal(t, "failure", aggregateCheck.Conclusion)
	require.NotNil(t, aggregateCheck.Output)
	assert.Contains(t, aggregateCheck.Output.Summary, "schemabot.yaml")
	assert.Contains(t, aggregateCheck.Output.Summary, "allowed_dirs")

	var check *storage.Check
	var checkErr error
	require.Eventually(t, func() bool {
		check, checkErr = svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, aggregateSentinel, aggregateSentinel, aggregateSentinel)
		return checkErr == nil && check != nil
	}, webhookIntegrationCheckRunDeadline, 100*time.Millisecond, "managed-dir-missing-config auto-plan must store a failing aggregate check")
	require.NoError(t, checkErr)
	require.NotNil(t, check)
	assert.Equal(t, "abc123", check.HeadSHA)
	assert.Equal(t, "completed", check.Status)
	assert.Equal(t, "failure", check.Conclusion)
	assert.Equal(t, "managed_dir_missing_config", check.BlockingReason)

	plans, err := svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, plan := range plans {
		assert.NotEqual(t, dbName, plan.Database, "a blocked auto-plan must not store a plan for the managed database")
	}
}

// Moving a managed schema directory in one PR — the schemabot.yaml and its
// schema files relocate together — must not be mistaken for an unmanaged schema
// change. The destination files stay covered by the moved config, so auto-plan
// proceeds normally instead of failing closed. Both the old and new directories
// are in allowed_dirs, as for an operator-gated move.
func TestE2EAutoPlanSchemaDirMoveNotBlocked(t *testing.T) {
	dbName := "webhook_autoplan_schema_dir_move"
	svc := setupE2EService(t, dbName)
	dbConfig := svc.Config().Databases[dbName]
	dbConfig.AllowedRepos = []string{"octocat/hello-world"}
	dbConfig.AllowedDirs = []string{"schema", "old/schema"}
	svc.Config().Databases[dbName] = dbConfig

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	// The PR relocates the config and schema file out of old/schema; the moved
	// config lands at schema/schemabot.yaml (served by the helper) and covers the
	// new schema/<db>/users.sql.
	prFiles := []*gh.CommitFile{
		{Filename: new("old/schema/schemabot.yaml"), Status: new("removed")},
		{Filename: new("old/schema/users.sql"), Status: new("removed")},
		{Filename: new("schema/schemabot.yaml"), Status: new("added")},
		{Filename: new("schema/" + dbName + "/users.sql"), Status: new("added")},
	}
	result := setupFakeGitHubForPlanWithPRFiles(t, mux, schemaFiles, schemabotConfig, dbName, prFiles)

	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	// A normal plan-with-changes check, not a fail-closed failure, proves the
	// move was not mistaken for an unmanaged schema change.
	select {
	case cr := <-result.checkRuns:
		assert.Contains(t, cr.Name, "SchemaBot")
		assert.Equal(t, "action_required", cr.Conclusion)
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for check run")
	}

	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	if check != nil {
		assert.NotEqual(t, "managed_dir_missing_config", check.BlockingReason, "a clean move must not be blocked as a missing-config change")
	}
}

// TestE2EAutoPlanFailsClosedWhenTheBaseBranchCannotBeRead verifies that a plan
// is never published on a base SchemaBot could not establish. The base branch
// is snapshotted before discovery so a retarget landing mid-flow can be caught
// at publish time; without that snapshot the retarget would go unnoticed and
// the plan would be published against a base the PR no longer has. Being
// unable to read it is therefore a discovery failure that fails the check
// closed, not a reason to proceed with only the head verified.
func TestE2EAutoPlanFailsClosedWhenTheBaseBranchCannotBeRead(t *testing.T) {
	dbName := "webhook_autoplan_base_unreadable"
	svc := setupE2EService(t, dbName)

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
	result.FailFirstPRRead.Store(true)
	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case cr := <-result.checkRuns:
		assert.Equal(t, checkStatusCompleted, cr.Status)
		assert.Equal(t, checkConclusionFailure, cr.Conclusion,
			"a base branch that cannot be read must fail the check closed")
		require.NotNil(t, cr.Output)
		assert.Equal(t, configDiscoveryFailedBlock.message, cr.Output.Summary,
			"the check must report a discovery failure, not a plan result")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the discovery-failure check run")
	}

	select {
	case body := <-result.comments:
		require.FailNow(t, fmt.Sprintf("expected no plan comment when the base branch could not be read, got: %s", body))
	case <-time.After(3 * time.Second):
	}
}

// A pull request touches two databases, but only one of its files is a change
// the pull request proposes — the other is one its branch carries unchanged
// from the default branch. Auto-plan narrows to what the pull request proposes
// and plans that one database, while the command an operator would paste is
// resolved over the pull request's raw changed-file list, across every
// deployment, and reaches both. So the comment names the database it planned:
// bare, the command it offers would resolve somewhere the comment never
// mentioned, or come back rejected as ambiguous.
func TestE2EAutoPlanScopesItsCommandWhenABareOneReachesMore(t *testing.T) {
	dbName := "webhook_autoplan_scope"
	peerDB := "webhook_autoplan_scope_peer"
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// Two schema directories, each managed by its own config, so the raw
	// changed-file list resolves two databases.
	configs := map[string]string{
		"schema/" + dbName + "/schemabot.yaml": fmt.Sprintf("database: %s\ntype: mysql\n", dbName),
		"schema/" + peerDB + "/schemabot.yaml": fmt.Sprintf("database: %s\ntype: mysql\n", peerDB),
	}
	schemaFiles := map[string]string{
		dbName + "/users.sql":    "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
		peerDB + "/invoices.sql": "CREATE TABLE `invoices` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}

	result := setupFakeGitHubForPlanWithConfigs(t, mux, schemaFiles, configs, dbName, nil)
	// The peer database's file is one the default branch already holds, so
	// auto-plan drops it and plans this database alone. A pasted command still
	// sees it.
	result.baseHolds("schema/" + peerDB + "/invoices.sql")

	h := newE2EHandler(t, svc, client)

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{
		action:  "opened",
		headSHA: "abc123",
		headRef: "feature-branch",
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		require.Contains(t, body, "Schema Change Plan")
		require.Contains(t, body, "`users`", "the comment plans this database alone")
		require.NotContains(t, body, "`invoices`", "the inherited file is not this PR's change")
		assert.Contains(t, body, "schemabot apply -e staging -d "+dbName,
			"a bare command would reach the peer database too, so the comment names its own")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for auto-plan comment")
	}
}
