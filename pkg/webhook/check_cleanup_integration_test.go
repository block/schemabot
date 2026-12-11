//go:build integration

// Stale check cleanup, reconciliation, and PR-close webhook integration tests.

package webhook

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/checkstate"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// waitForStoredAggregate polls until the stored global-aggregate check row for
// the PR reports the given status and conclusion, then returns it for further
// assertions. The aggregate Check Run is created on GitHub before the stored
// row is upserted, so a test that has just observed the Check Run must poll
// for the stored state instead of reading it once.
func waitForStoredAggregate(t *testing.T, svc *api.Service, repo string, pr int, status, conclusion string) *storage.Check {
	t.Helper()
	var aggregate *storage.Check
	require.Eventuallyf(t, func() bool {
		var err error
		aggregate, err = svc.Storage().Checks().Get(t.Context(), repo, pr, aggregateSentinel, aggregateSentinel, aggregateSentinel)
		return err == nil && aggregate != nil && aggregate.Status == status && aggregate.Conclusion == conclusion
	}, webhookIntegrationPollDeadline, 100*time.Millisecond,
		"stored aggregate check state should report status %q and conclusion %q after the aggregate Check Run is published", status, conclusion)
	return aggregate
}

// TestE2EPRCloseCleanup verifies PR-close cleanup against real storage. While
// the PR has a running apply, closing it retains the database lock (so no other
// PR can start a concurrent apply on the same database) and retains stored
// check state (so a close-and-reopen cannot turn in-flight apply state into a
// passing check). Once the apply reaches a terminal state, closing the PR
// releases the lock and deletes the stored check state.
func TestE2EPRCloseCleanup(t *testing.T) {
	dbName := "webhook_pr_close"
	svc := setupE2EService(t, dbName)

	// Seed a lock and check record for this PR
	err := svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		Owner:        "octocat/hello-world#1",
	})
	require.NoError(t, err)

	err = svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "abc123",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   42,
		HasChanges:   true,
		Status:       "completed",
		Conclusion:   "action_required",
	})
	require.NoError(t, err)

	applyID, err := svc.Storage().Applies().Create(t.Context(), &storage.Apply{
		ApplyIdentifier: "apply-close-running",
		Database:        dbName,
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Running,
		Engine:          "spirit",
	})
	require.NoError(t, err)

	factory, _ := prClosedGitHub(t, "closed", 0)
	h := NewHandler(svc, factory, nil, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})), WithInsecureSkipSignatureVerification())
	drainWebhookWorkOnCleanup(t, h)

	// Close the PR while the apply is running. Cleanup is invoked directly (not
	// through the async webhook goroutine) so the retention assertions below
	// observe a finished cleanup pass.
	ran, err := h.runPRCloseCleanup(t.Context(), "octocat/hello-world", 1, 12345, false)
	require.NoError(t, err)
	require.True(t, ran, "cleanup runs for a PR that is still closed")

	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock, "lock must be retained while the apply is running")
	assert.Equal(t, "octocat/hello-world#1", lock.Owner)

	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check, "stored check state must be retained while the apply is running")
	assert.Equal(t, "action_required", check.Conclusion)

	// Finish the apply, then close the PR again through the webhook path.
	apply, err := svc.Storage().Applies().Get(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, apply)
	apply.State = state.Apply.Completed
	require.NoError(t, svc.Storage().Applies().Update(t.Context(), apply))

	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "closed"}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)
	assert.Contains(t, rr.Body.String(), "PR close cleanup started")

	// Poll until lock is released (cleanup runs async)
	require.Eventually(t, func() bool {
		lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
		return err == nil && lock == nil
	}, 5*time.Second, 100*time.Millisecond, "lock should be released on PR close once the apply is terminal")

	// Poll until check is deleted
	require.Eventually(t, func() bool {
		check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
		return err == nil && check == nil
	}, 5*time.Second, 100*time.Millisecond, "check should be deleted on PR close once the apply is terminal")
}

// TestE2EPRCloseCleanupSkipsReopenedPR verifies PR-close cleanup against real
// storage when the PR was reopened after the close: an operator took a lock
// owned by repo#pr and plan-only check state exists. The live PR is open, so a
// close delivery that runs now releases nothing and deletes nothing. Once the
// PR closes again, cleanup runs as usual.
func TestE2EPRCloseCleanupSkipsReopenedPR(t *testing.T) {
	dbName := "webhook_pr_close_reopened"
	svc := setupE2EService(t, dbName)

	require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
		DatabaseName: dbName,
		DatabaseType: "mysql",
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		Owner:        "octocat/hello-world#1",
	}))
	require.NoError(t, svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "abc123",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   42,
		HasChanges:   true,
		Status:       "completed",
		Conclusion:   "action_required",
	}))

	reopened, _ := prClosedGitHub(t, "open", 0)
	h := NewHandler(svc, reopened, nil, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})), WithInsecureSkipSignatureVerification())
	ran, err := h.runPRCloseCleanup(t.Context(), "octocat/hello-world", 1, 12345, false)
	require.NoError(t, err)
	require.False(t, ran, "cleanup reports that it did not run for a PR that is open again")

	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock, "the lock must stay held while the PR is open")
	assert.Equal(t, "octocat/hello-world#1", lock.Owner)
	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check, "stored check state must stay while the PR is open")

	closed, _ := prClosedGitHub(t, "closed", 0)
	h = NewHandler(svc, closed, nil, slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError})), WithInsecureSkipSignatureVerification())
	ran, err = h.runPRCloseCleanup(t.Context(), "octocat/hello-world", 1, 12345, false)
	require.NoError(t, err)
	require.True(t, ran, "cleanup runs for a PR that is still closed")

	lock, err = svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "the lock is released once the PR is closed")
	check, err = svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	assert.Nil(t, check, "plan-only check state is deleted once the PR is closed")
}

// TestE2EStaleCheckCleanup verifies that checks for databases no longer in the PR
// are marked as success on synchronize. The earlier commit's plan of the removed
// database said "1 alter" on 2 of 3 targets; once the database leaves the PR its
// row carries no change summary or rollout counts, so the aggregate does not show
// a schema change the PR no longer makes.
func TestE2EStaleCheckCleanup(t *testing.T) {
	dbName := "webhook_stale_check"
	svc := setupE2EService(t, dbName)

	// Seed a check for a database that WON'T be in the next auto-plan
	err := svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "old-sha",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: "removed_database",
		CheckRunID:   42,
		HasChanges:   true,
		Status:       "completed",
		Conclusion:   "action_required",
		// The earlier commit's plan of the removed database.
		ChangeSummary:          "1 alter",
		RolloutTargets:         3,
		RolloutTargetsWithWork: 2,
	})
	require.NoError(t, err)

	// Also seed a check for the database that WILL be in the auto-plan
	err = svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "old-sha",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   43,
		HasChanges:   true,
		Status:       "completed",
		Conclusion:   "action_required",
	})
	require.NoError(t, err)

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

	// Send synchronize event (simulates new commits pushed)
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "synchronize"}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	require.Equal(t, http.StatusOK, rr.Code)

	// The stale check (removed_database) should be updated to success
	require.Eventually(t, func() bool {
		check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", "removed_database")
		if err != nil || check == nil {
			return false
		}
		return check.Conclusion == "success"
	}, 10*time.Second, 200*time.Millisecond, "stale check should be updated to success")
	removed, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", "removed_database")
	require.NoError(t, err)
	require.NotNil(t, removed)
	assert.False(t, removed.HasChanges)
	assert.Empty(t, removed.ChangeSummary, "a database the PR no longer touches has no change summary")
	assert.Zero(t, removed.RolloutTargets)
	assert.Zero(t, removed.RolloutTargetsWithWork)
	assert.Equal(t, "—", changeSummaryLabel(removed))

	// The active check (dbName) should still exist (may be updated by auto-plan)
	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check, "active check should still exist")
}

// strataConfigsFor returns the discovered configs of a PR whose databases have
// been converted to Strata: the PR plans each database under its new type.
func strataConfigsFor(dbNames ...string) []ghclient.DiscoveredConfig {
	configs := make([]ghclient.DiscoveredConfig, 0, len(dbNames))
	for _, dbName := range dbNames {
		configs = append(configs, ghclient.DiscoveredConfig{
			Config: &ghclient.SchemabotConfig{Database: dbName, Type: ghclient.DatabaseTypeStrata},
		})
	}
	return configs
}

// seedPlanCheck stores a completed, plan-only per-database check row.
func seedPlanCheck(t *testing.T, svc *api.Service, headSHA, environment, dbType, dbName string, checkRunID int64, hasChanges bool, conclusion string) {
	t.Helper()
	require.NoError(t, svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      headSHA,
		Environment:  environment,
		DatabaseType: dbType,
		DatabaseName: dbName,
		CheckRunID:   checkRunID,
		HasChanges:   hasChanges,
		Status:       checkStatusCompleted,
		Conclusion:   conclusion,
	}))
}

// finishStrataPlan does what the end of a database's plan under Strata does on
// headSHA: it stores the plan's result for each environment in stored, settles
// the rows the database left on earlier commits, and folds the aggregate.
func finishStrataPlan(t *testing.T, h *Handler, svc *api.Service, headSHA, dbName string, stored []string, checkRunID int64, hasChanges bool, conclusion string) {
	t.Helper()
	finishPlan(t, h, svc, headSHA, storage.DatabaseTypeStrata, dbName, stored, checkRunID, hasChanges, conclusion)
}

// finishPlan does what the end of a database's plan under dbType does on
// headSHA: it stores the plan's result for each environment in stored, settles
// the rows the database left on earlier commits, and folds the aggregate.
func finishPlan(t *testing.T, h *Handler, svc *api.Service, headSHA, dbType, dbName string, stored []string, checkRunID int64, hasChanges bool, conclusion string) {
	t.Helper()
	for _, env := range stored {
		seedPlanCheck(t, svc, headSHA, env, dbType, dbName, checkRunID, hasChanges, conclusion)
	}
	ghClient, err := h.clientForRepo("octocat/hello-world", 0)
	require.NoError(t, err)
	require.NoError(t, h.settleLeftBehindChecks(t.Context(), ghClient, "octocat/hello-world", 1, headSHA, dbName, dbType))
	h.updateAggregateCheck(t.Context(), ghClient, "octocat/hello-world", 1, headSHA)
}

// requireAggregateCheckRun waits for the next aggregate Check Run the fake
// GitHub API receives.
func requireAggregateCheckRun(t *testing.T, checkRuns chan checkRunCapture) checkRunCapture {
	t.Helper()
	select {
	case cr := <-checkRuns:
		require.Equal(t, aggregateCheckName, cr.Name)
		return cr
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for the aggregate check run")
		return checkRunCapture{}
	}
}

// A database is converted from MySQL to Strata while a PR is open. The PR's
// earlier commit left a plan-only stored check row for (database, mysql), and
// the new commit plans the database under (database, strata). Stale cleanup
// leaves the MySQL row on its earlier commit, where it holds the aggregate
// open, and publishes nothing. The Strata plan stores its result, then settles
// the MySQL row, and its fold reflects the Strata plan's pending changes
// instead of waiting forever on a row no future plan refreshes.
func TestE2EStaleCheckCleanupDatabaseTypeChanged(t *testing.T) {
	dbName := "webhook_stale_type_changed"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()
	seedPlanCheck(t, svc, "oldsha111", "staging", storage.DatabaseTypeMySQL, dbName, 100, true, checkConclusionActionRequired)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	checkRuns := setupFakeGitHubHeadAndCheckRuns(t, mux, "newsha222")

	h := newE2EHandler(t, svc, client)
	h.cleanupStaleChecks("octocat/hello-world", 1, "newsha222", 0, checkDatabaseKeysForConfigs(strataConfigsFor(dbName)))

	mysqlCheck, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", storage.DatabaseTypeMySQL, dbName)
	require.NoError(t, err)
	require.NotNil(t, mysqlCheck)
	assert.Equal(t, "oldsha111", mysqlCheck.HeadSHA, "cleanup leaves the row under the old type to the plan of the new type")
	assert.Equal(t, checkConclusionActionRequired, mysqlCheck.Conclusion)
	select {
	case cr := <-checkRuns:
		require.FailNow(t, fmt.Sprintf("stale cleanup published an aggregate before the Strata plan stored a result: status=%s conclusion=%s", cr.Status, cr.Conclusion))
	default:
	}

	finishStrataPlan(t, h, svc, "newsha222", dbName, []string{"staging"}, 101, true, checkConclusionActionRequired)

	mysqlCheck, err = svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", storage.DatabaseTypeMySQL, dbName)
	require.NoError(t, err)
	require.NotNil(t, mysqlCheck)
	assert.Equal(t, "newsha222", mysqlCheck.HeadSHA, "the Strata plan settles the row under the old type onto the new commit")
	assert.Equal(t, checkStatusCompleted, mysqlCheck.Status)
	assert.Equal(t, checkConclusionSuccess, mysqlCheck.Conclusion)
	assert.False(t, mysqlCheck.HasChanges)
	assert.Empty(t, mysqlCheck.BlockingReason)

	cr := requireAggregateCheckRun(t, checkRuns)
	assert.Equal(t, "newsha222", cr.HeadSHA)
	assert.Equal(t, checkStatusCompleted, cr.Status)
	assert.Equal(t, checkConclusionActionRequired, cr.Conclusion, "the aggregate folds the Strata plan's pending changes")
	require.NotNil(t, cr.Output)
	assert.NotEqual(t, awaitingCurrentCommitTitle, cr.Output.Title)
	stored := waitForStoredAggregate(t, svc, "octocat/hello-world", 1, checkStatusCompleted, checkConclusionActionRequired)
	assert.Equal(t, "newsha222", stored.HeadSHA)
}

// Two databases are converted from MySQL to Strata while a PR is open, and
// their plans run concurrently. The first plan to finish folds while the
// second database has stored nothing under Strata yet. That fold must not
// pass: the second database's MySQL row is still on the earlier commit, so it
// holds the aggregate open until the second plan stores its result and
// settles it.
func TestE2EStaleCheckCleanupTwoDatabasesTypeChangedWaitsForBothPlans(t *testing.T) {
	first := "webhook_stale_type_changed_first"
	second := "webhook_stale_type_changed_second"
	svc := setupE2EService(t, first)
	configureE2EServiceEnvironments(t, svc, second, "staging")
	seedPlanCheck(t, svc, "oldsha111", "staging", storage.DatabaseTypeMySQL, first, 100, true, checkConclusionActionRequired)
	seedPlanCheck(t, svc, "oldsha111", "staging", storage.DatabaseTypeMySQL, second, 101, true, checkConclusionActionRequired)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	checkRuns := setupFakeGitHubHeadAndCheckRuns(t, mux, "newsha222")
	servePRWithoutSchemaFiles(t, mux)
	// The second fold looks up the aggregate the first one published.
	serveParticipantCheckRunsEmpty(t, mux, "newsha222")

	h := newE2EHandler(t, svc, client)
	h.cleanupStaleChecks("octocat/hello-world", 1, "newsha222", 0, checkDatabaseKeysForConfigs(strataConfigsFor(first, second)))

	finishStrataPlan(t, h, svc, "newsha222", first, []string{"staging"}, 102, false, checkConclusionSuccess)
	cr := requireAggregateCheckRun(t, checkRuns)
	assert.Equal(t, "newsha222", cr.HeadSHA)
	assert.Equal(t, checkStatusInProgress, cr.Status, "the second database has no Strata result yet, so the first plan's fold must not pass")
	assert.Empty(t, cr.Conclusion)
	require.NotNil(t, cr.Output)
	assert.Equal(t, awaitingCurrentCommitTitle, cr.Output.Title)

	finishStrataPlan(t, h, svc, "newsha222", second, []string{"staging"}, 103, false, checkConclusionSuccess)
	cr = requireAggregateCheckRun(t, checkRuns)
	assert.Equal(t, "newsha222", cr.HeadSHA)
	assert.Equal(t, checkStatusCompleted, cr.Status)
	assert.Equal(t, checkConclusionSuccess, cr.Conclusion, "both Strata plans stored a result with no changes")
}

// A database is converted from MySQL to Strata, and its Strata plan succeeds
// in staging but fails in production. The MySQL row in staging is settled,
// since the Strata result replaces it there. The MySQL row in production stays
// on the earlier commit and keeps the aggregate open, because nothing has yet
// replaced it.
func TestE2EStaleCheckCleanupDatabaseTypeChangedKeepsFailedEnvironmentBlocking(t *testing.T) {
	dbName := "webhook_stale_type_changed_failed_env"
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "staging", "production")
	ctx := t.Context()
	seedPlanCheck(t, svc, "oldsha111", "staging", storage.DatabaseTypeMySQL, dbName, 100, true, checkConclusionActionRequired)
	seedPlanCheck(t, svc, "oldsha111", "production", storage.DatabaseTypeMySQL, dbName, 101, true, checkConclusionActionRequired)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	checkRuns := setupFakeGitHubHeadAndCheckRuns(t, mux, "newsha222")

	h := newE2EHandler(t, svc, client)
	h.cleanupStaleChecks("octocat/hello-world", 1, "newsha222", 0, checkDatabaseKeysForConfigs(strataConfigsFor(dbName)))
	finishStrataPlan(t, h, svc, "newsha222", dbName, []string{"staging"}, 102, false, checkConclusionSuccess)

	staging, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", storage.DatabaseTypeMySQL, dbName)
	require.NoError(t, err)
	require.NotNil(t, staging)
	assert.Equal(t, "newsha222", staging.HeadSHA)
	assert.Equal(t, checkConclusionSuccess, staging.Conclusion)
	production, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "production", storage.DatabaseTypeMySQL, dbName)
	require.NoError(t, err)
	require.NotNil(t, production)
	assert.Equal(t, "oldsha111", production.HeadSHA, "no Strata result is stored for production, so the production row is not settled")
	assert.Equal(t, checkConclusionActionRequired, production.Conclusion)

	cr := requireAggregateCheckRun(t, checkRuns)
	assert.Equal(t, "newsha222", cr.HeadSHA)
	assert.Equal(t, checkStatusInProgress, cr.Status, "the production row under the old type keeps the aggregate open")
	assert.Empty(t, cr.Conclusion)
}

// A database is converted from MySQL to Strata, and its Strata plan finishes
// only after the PR has moved to a newer commit. The plan settles nothing: the
// newer commit's cleanup and plans own the rows, and a write from the older
// plan would move them back onto a commit the PR no longer points at.
func TestE2EStaleCheckCleanupDatabaseTypeChangedPlanOnSupersededCommitSettlesNothing(t *testing.T) {
	dbName := "webhook_stale_type_changed_superseded"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()
	seedPlanCheck(t, svc, "oldsha111", "staging", storage.DatabaseTypeMySQL, dbName, 100, true, checkConclusionActionRequired)
	seedPlanCheck(t, svc, "newsha222", "staging", storage.DatabaseTypeStrata, dbName, 101, false, checkConclusionSuccess)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	setupFakeGitHubHeadAndCheckRuns(t, mux, "newsha333")

	h := newE2EHandler(t, svc, client)
	ghClient, err := h.clientForRepo("octocat/hello-world", 0)
	require.NoError(t, err)
	require.NoError(t, h.settleLeftBehindChecks(ctx, ghClient, "octocat/hello-world", 1, "newsha222", dbName, storage.DatabaseTypeStrata))

	mysqlCheck, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", storage.DatabaseTypeMySQL, dbName)
	require.NoError(t, err)
	require.NotNil(t, mysqlCheck)
	assert.Equal(t, "oldsha111", mysqlCheck.HeadSHA, "a plan on a superseded commit must not move the row")
	assert.Equal(t, checkConclusionActionRequired, mysqlCheck.Conclusion)
}

// A database whose type never changed is planned. Its plan has no row under
// an old type to settle, so it does not read the PR head from GitHub: a
// GitHub that cannot serve the PR does not fail the plan's settle step.
func TestE2EStaleCheckCleanupPlanWithoutOldTypeRowsReadsNoPullRequest(t *testing.T) {
	dbName := "webhook_stale_type_unchanged"
	svc := setupE2EService(t, dbName)
	seedPlanCheck(t, svc, "newsha222", "staging", storage.DatabaseTypeMySQL, dbName, 101, true, checkConclusionActionRequired)

	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	h := newE2EHandler(t, svc, client)
	ghClient, err := h.clientForRepo("octocat/hello-world", 0)
	require.NoError(t, err)
	require.NoError(t, h.settleLeftBehindChecks(t.Context(), ghClient, "octocat/hello-world", 1, "newsha222", dbName, storage.DatabaseTypeMySQL))
}

// newFakeGitHubWithHead serves a PR whose head is headSHA and captures the
// Check Runs SchemaBot creates or updates.
func newFakeGitHubWithHead(t *testing.T, headSHA string) (*gh.Client, chan checkRunCapture) {
	t.Helper()
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	servePRWithoutSchemaFiles(t, mux)
	return client, setupFakeGitHubHeadAndCheckRuns(t, mux, headSHA)
}

// An operator removes the sandbox environment from a database's server config
// while a PR is open. The PR's earlier commit planned the database in staging,
// sandbox, and production, and the sandbox plan failed. The new commit's plan
// stores only staging and production, so no plan will ever store sandbox
// again. The plan removes the plan-only sandbox row, and the aggregate folds
// to the plan's real result instead of staying in progress for good. Removing
// the row rather than passing it means that if sandbox is configured again,
// its missing result reads like any newly configured environment, never as a
// pass.
func TestE2EPlanRemovesPlanOnlyCheckInEnvironmentRemovedFromConfig(t *testing.T) {
	for _, tc := range []struct {
		name       string
		hasChanges bool
		conclusion string
	}{
		{name: "clean plans pass", hasChanges: false, conclusion: checkConclusionSuccess},
		{name: "pending changes need action", hasChanges: true, conclusion: checkConclusionActionRequired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dbName := "webhook_removed_env_plan_only"
			svc := setupE2EService(t, dbName)
			configureE2EServiceEnvironments(t, svc, dbName, "staging", "production")
			seedPlanCheck(t, svc, "oldsha111", "staging", storage.DatabaseTypeMySQL, dbName, 100, true, checkConclusionActionRequired)
			seedPlanCheck(t, svc, "oldsha111", "sandbox", storage.DatabaseTypeMySQL, dbName, 101, false, checkConclusionFailure)
			seedPlanCheck(t, svc, "oldsha111", "production", storage.DatabaseTypeMySQL, dbName, 102, true, checkConclusionActionRequired)
			client, checkRuns := newFakeGitHubWithHead(t, "newsha222")
			h := newE2EHandler(t, svc, client)

			finishPlan(t, h, svc, "newsha222", storage.DatabaseTypeMySQL, dbName, []string{"staging", "production"}, 103, tc.hasChanges, tc.conclusion)

			requireNoStoredCheck(t, svc, "sandbox", storage.DatabaseTypeMySQL, dbName)

			cr := requireAggregateCheckRun(t, checkRuns)
			assert.Equal(t, "newsha222", cr.HeadSHA)
			assert.Equal(t, checkStatusCompleted, cr.Status)
			assert.Equal(t, tc.conclusion, cr.Conclusion, "the aggregate folds the staging and production plans")
			waitForStoredAggregate(t, svc, "octocat/hello-world", 1, checkStatusCompleted, tc.conclusion)
		})
	}
}

// The same removal of the sandbox environment, run through `schemabot plan`.
// The plan stores staging and production, removes the plan-only sandbox row
// before its fold, and the aggregate reports the plan's pending changes.
func TestE2EMultiEnvPlanRemovesCheckInEnvironmentRemovedFromConfig(t *testing.T) {
	dbName := "webhook_plan_settles_removed_env"
	svc := setupE2EServiceMultiEnv(t, dbName)
	seedPlanCheck(t, svc, "oldsha111", "sandbox", storage.DatabaseTypeMySQL, dbName, 101, false, checkConclusionFailure)
	h, result := newPlanHandler(t, svc, dbName)

	runPlanCommand(t, h, result, "schemabot plan")

	cr := requireAggregateCheckRun(t, result.checkRuns)
	assert.Equal(t, "abc123", cr.HeadSHA)
	assert.Equal(t, checkStatusCompleted, cr.Status)
	assert.Equal(t, checkConclusionActionRequired, cr.Conclusion, "the aggregate folds the plan's pending changes")
	requireNoStoredCheck(t, svc, "sandbox", storage.DatabaseTypeMySQL, dbName)
}

// An apply had started in sandbox before the operator removed sandbox from the
// database's server config. The live sandbox database may already have
// changed, so the plan on the new commit moves the row onto that commit as a
// block (schema_removed_after_apply_started) that keeps the apply's ownership,
// and the aggregate does not pass.
func TestE2EPlanKeepsStartedApplyInEnvironmentRemovedFromConfigBlocking(t *testing.T) {
	dbName := "webhook_removed_env_apply"
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "staging", "production")
	ctx := t.Context()
	applyID, err := svc.Storage().Applies().Create(ctx, &storage.Apply{
		ApplyIdentifier: "apply-before-env-removed",
		Database:        dbName,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "sandbox",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Running,
		Engine:          "spirit",
	})
	require.NoError(t, err)
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  "sandbox",
		DatabaseType: storage.DatabaseTypeMySQL,
		DatabaseName: dbName,
		CheckRunID:   100,
		ApplyID:      applyID,
		HasChanges:   true,
		Status:       checkStatusInProgress,
	}))
	client, checkRuns := newFakeGitHubWithHead(t, "newsha222")
	h := newE2EHandler(t, svc, client)

	finishPlan(t, h, svc, "newsha222", storage.DatabaseTypeMySQL, dbName, []string{"staging", "production"}, 101, false, checkConclusionSuccess)

	sandbox := requireStoredCheck(t, svc, "sandbox", storage.DatabaseTypeMySQL, dbName)
	assert.Equal(t, "newsha222", sandbox.HeadSHA)
	assert.Equal(t, checkStatusInProgress, sandbox.Status)
	assert.Empty(t, sandbox.Conclusion)
	assert.Equal(t, applyID, sandbox.ApplyID, "the started apply keeps ownership of its row")
	assert.Equal(t, schemaRemovedAfterApplyBlock.blockingReason, sandbox.BlockingReason)

	cr := requireAggregateCheckRun(t, checkRuns)
	assert.Equal(t, "newsha222", cr.HeadSHA)
	assert.Equal(t, checkStatusInProgress, cr.Status)
	assert.Empty(t, cr.Conclusion, "a started apply in the removed environment must keep the aggregate blocking")
}

// The operator removed sandbox from the database's server config, and a plan
// finishes only after the PR has moved to a newer commit. The plan settles
// nothing: the newer commit's plans own the rows, and a write from the older
// plan would move them onto a commit the PR no longer points at.
func TestE2EPlanOnSupersededCommitSettlesNoCheckInEnvironmentRemovedFromConfig(t *testing.T) {
	dbName := "webhook_removed_env_superseded"
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "staging", "production")
	seedPlanCheck(t, svc, "oldsha111", "sandbox", storage.DatabaseTypeMySQL, dbName, 100, false, checkConclusionFailure)
	seedPlanCheck(t, svc, "newsha222", "staging", storage.DatabaseTypeMySQL, dbName, 101, false, checkConclusionSuccess)
	seedPlanCheck(t, svc, "newsha222", "production", storage.DatabaseTypeMySQL, dbName, 102, false, checkConclusionSuccess)
	client, _ := newFakeGitHubWithHead(t, "newsha333")
	h := newE2EHandler(t, svc, client)
	ghClient, err := h.clientForRepo("octocat/hello-world", 0)
	require.NoError(t, err)

	require.NoError(t, h.settleLeftBehindChecks(t.Context(), ghClient, "octocat/hello-world", 1, "newsha222", dbName, storage.DatabaseTypeMySQL))

	sandbox := requireStoredCheck(t, svc, "sandbox", storage.DatabaseTypeMySQL, dbName)
	assert.Equal(t, "oldsha111", sandbox.HeadSHA, "a plan on a superseded commit must not move the row")
	assert.Equal(t, checkConclusionFailure, sandbox.Conclusion)
}

// The operator removed sandbox from the database's server config, and the
// plan of staging on the new commit could not store its result. Settling the
// sandbox row then would leave the aggregate with no result of the database
// on this commit at all, so the row stays on its earlier commit and keeps the
// aggregate open until a plan whose result is stored.
func TestE2EPlanWithUnstoredResultSettlesNoCheckInEnvironmentRemovedFromConfig(t *testing.T) {
	dbName := "webhook_removed_env_unstored"
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "staging")
	seedPlanCheck(t, svc, "oldsha111", "sandbox", storage.DatabaseTypeMySQL, dbName, 100, false, checkConclusionFailure)
	client, checkRuns := newFakeGitHubWithHead(t, "newsha222")
	h := newE2EHandler(t, svc, client)

	finishPlan(t, h, svc, "newsha222", storage.DatabaseTypeMySQL, dbName, nil, 101, false, checkConclusionSuccess)

	sandbox := requireStoredCheck(t, svc, "sandbox", storage.DatabaseTypeMySQL, dbName)
	assert.Equal(t, "oldsha111", sandbox.HeadSHA, "without a stored result on this commit the row is not settled")
	assert.Equal(t, checkConclusionFailure, sandbox.Conclusion)
	cr := requireAggregateCheckRun(t, checkRuns)
	assert.Equal(t, "newsha222", cr.HeadSHA)
	assert.NotEqual(t, checkConclusionSuccess, cr.Conclusion, "the aggregate must not pass without a stored result of the database")
}

// A database's plan stores staging on the new commit while its production row
// is still on the earlier commit. Production is still in the database's
// server config, so the row is left for production's next plan and is not a
// row to settle: the plan does not read the PR head from GitHub, and a GitHub
// that cannot serve the PR does not fail the plan's settle step.
func TestE2EPlanWithRowsOnlyInConfiguredEnvironmentsReadsNoPullRequest(t *testing.T) {
	dbName := "webhook_removed_env_none"
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "staging", "production")
	seedPlanCheck(t, svc, "oldsha111", "production", storage.DatabaseTypeMySQL, dbName, 100, true, checkConclusionActionRequired)
	seedPlanCheck(t, svc, "newsha222", "staging", storage.DatabaseTypeMySQL, dbName, 101, true, checkConclusionActionRequired)

	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	h := newE2EHandler(t, svc, client)
	ghClient, err := h.clientForRepo("octocat/hello-world", 0)
	require.NoError(t, err)
	require.NoError(t, h.settleLeftBehindChecks(t.Context(), ghClient, "octocat/hello-world", 1, "newsha222", dbName, storage.DatabaseTypeMySQL))

	production := requireStoredCheck(t, svc, "production", storage.DatabaseTypeMySQL, dbName)
	assert.Equal(t, "oldsha111", production.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, production.Conclusion)
}

// The operator plans one environment with `schemabot plan -e staging` on a
// PR's new commit. Production is still in the database's server config, so
// its row on the earlier commit is not settled: it keeps the aggregate open
// until production's own plan stores a result on this commit.
func TestE2EPlanOneEnvironmentKeepsConfiguredEnvironmentBlocking(t *testing.T) {
	dbName := "webhook_plan_env_keeps_configured_env"
	svc := setupE2EServiceMultiEnv(t, dbName)
	seedPlanCheck(t, svc, "oldsha111", "production", storage.DatabaseTypeMySQL, dbName, 100, true, checkConclusionActionRequired)
	h, result := newPlanHandler(t, svc, dbName)

	runPlanCommand(t, h, result, "schemabot plan -e staging")

	cr := requireAggregateCheckRun(t, result.checkRuns)
	assert.Equal(t, "abc123", cr.HeadSHA)
	assert.Equal(t, checkStatusInProgress, cr.Status, "the production row on the earlier commit keeps the aggregate open")
	assert.Empty(t, cr.Conclusion)
	assert.Equal(t, "abc123", requireStoredCheck(t, svc, "staging", storage.DatabaseTypeMySQL, dbName).HeadSHA)
	production := requireStoredCheck(t, svc, "production", storage.DatabaseTypeMySQL, dbName)
	assert.Equal(t, "oldsha111", production.HeadSHA, "production is still configured, so its row is left for production's next plan")
	assert.Equal(t, checkConclusionActionRequired, production.Conclusion)
}

// seedOldTypeChecks stores a plan-only row under a database's previous type,
// Strata, for each environment, as a PR's earlier commit leaves them before
// the database is planned as MySQL.
func seedOldTypeChecks(t *testing.T, svc *api.Service, dbName string, environments ...string) {
	t.Helper()
	for i, env := range environments {
		seedPlanCheck(t, svc, "oldsha111", env, storage.DatabaseTypeStrata, dbName, int64(200+i), true, checkConclusionActionRequired)
	}
}

// requireStoredCheck reads a per-database stored check row that must exist.
func requireStoredCheck(t *testing.T, svc *api.Service, env, dbType, dbName string) *storage.Check {
	t.Helper()
	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, env, dbType, dbName)
	require.NoError(t, err)
	require.NotNil(t, check, "expected stored check state for %s/%s/%s", env, dbType, dbName)
	return check
}

func requireNoStoredCheck(t *testing.T, svc *api.Service, env, dbType, dbName string) {
	t.Helper()
	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, env, dbType, dbName)
	require.NoError(t, err)
	require.Nil(t, check, "expected no stored check state for %s/%s/%s", env, dbType, dbName)
}

// newPlanHandler serves a PR whose schemabot.yaml plans dbName as MySQL, and
// returns a handler wired to it with the captured comments and Check Runs.
func newPlanHandler(t *testing.T, svc *api.Service, dbName string) (*Handler, *planFlowResult) {
	t.Helper()
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	return newE2EHandler(t, svc, client), result
}

// runPlanCommand posts a plan command comment and waits for its plan comment.
func runPlanCommand(t *testing.T, h *Handler, result *planFlowResult, comment string) {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: comment, isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	select {
	case <-result.comments:
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, fmt.Sprintf("timed out waiting for the plan comment of %q", comment))
	}
}

// A database planned as Strata on a PR's earlier commit is now planned as
// MySQL. `schemabot plan` plans both environments; each environment's MySQL
// result replaces the Strata row there, so the plan settles both Strata rows
// onto the new commit and its aggregate reflects the MySQL plan's changes.
func TestE2EMultiEnvPlanSettlesChecksUnderDatabasesOldType(t *testing.T) {
	dbName := "webhook_plan_settles_old_type"
	svc := setupE2EServiceMultiEnv(t, dbName)
	seedOldTypeChecks(t, svc, dbName, "staging", "production")
	h, result := newPlanHandler(t, svc, dbName)

	runPlanCommand(t, h, result, "schemabot plan")

	cr := requireAggregateCheckRun(t, result.checkRuns)
	assert.Equal(t, "abc123", cr.HeadSHA)
	assert.Equal(t, checkStatusCompleted, cr.Status)
	assert.Equal(t, checkConclusionActionRequired, cr.Conclusion, "the aggregate folds the MySQL plan's pending changes")
	for _, env := range []string{"staging", "production"} {
		assert.Equal(t, "abc123", requireStoredCheck(t, svc, env, storage.DatabaseTypeMySQL, dbName).HeadSHA)
		strata := requireStoredCheck(t, svc, env, storage.DatabaseTypeStrata, dbName)
		assert.Equal(t, "abc123", strata.HeadSHA, "the MySQL result replaces the %s Strata row", env)
		assert.Equal(t, checkStatusCompleted, strata.Status)
		assert.Equal(t, checkConclusionSuccess, strata.Conclusion)
	}
}

// A database planned as MySQL, then as Strata on a PR's earlier commits, is
// planned as MySQL again, and the operator plans one environment with
// `schemabot plan -e staging`. The staging MySQL result replaces the staging
// Strata row, so that row is settled. Production's only MySQL result is from
// before the Strata commit, which replaces nothing on this commit, so its
// Strata row stays on the earlier commit and keeps the aggregate open.
func TestE2EPlanOneEnvironmentSettlesChecksUnderDatabasesOldTypeInThatEnvironment(t *testing.T) {
	dbName := "webhook_plan_env_settles_old_type"
	svc := setupE2EServiceMultiEnv(t, dbName)
	seedPlanCheck(t, svc, "oldsha000", "production", storage.DatabaseTypeMySQL, dbName, 199, false, checkConclusionSuccess)
	seedOldTypeChecks(t, svc, dbName, "staging", "production")
	h, result := newPlanHandler(t, svc, dbName)

	runPlanCommand(t, h, result, "schemabot plan -e staging")

	cr := requireAggregateCheckRun(t, result.checkRuns)
	assert.Equal(t, "abc123", cr.HeadSHA)
	assert.Equal(t, checkStatusInProgress, cr.Status, "the production Strata row keeps the aggregate open")
	assert.Empty(t, cr.Conclusion)
	staging := requireStoredCheck(t, svc, "staging", storage.DatabaseTypeStrata, dbName)
	assert.Equal(t, "abc123", staging.HeadSHA, "the staging MySQL result replaces the staging Strata row")
	assert.Equal(t, checkConclusionSuccess, staging.Conclusion)
	production := requireStoredCheck(t, svc, "production", storage.DatabaseTypeStrata, dbName)
	assert.Equal(t, "oldsha111", production.HeadSHA, "no MySQL result is stored for production, so the production row is not settled")
	assert.Equal(t, checkConclusionActionRequired, production.Conclusion)
}

// A PR's later commit drops its only schema change, so the PR plans no
// database. No plan runs to fold the aggregate, so stale cleanup publishes it
// itself once it settles the plan-only row: the commit's aggregate passes
// instead of waiting on a row that no longer belongs to the PR.
func TestE2EStaleCheckCleanupWithNothingPlannedPublishesAggregate(t *testing.T) {
	dbName := "webhook_stale_nothing_planned"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  "staging",
		DatabaseType: storage.DatabaseTypeMySQL,
		DatabaseName: dbName,
		CheckRunID:   100,
		HasChanges:   true,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionActionRequired,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	checkRuns := setupFakeGitHubHeadAndCheckRuns(t, mux, "newsha222")
	servePRWithoutSchemaFiles(t, mux)

	h := newE2EHandler(t, svc, client)
	h.cleanupStaleChecks("octocat/hello-world", 1, "newsha222", 0, checkDatabaseKeysForConfigs(nil))

	select {
	case cr := <-checkRuns:
		assert.Equal(t, aggregateCheckName, cr.Name)
		assert.Equal(t, "newsha222", cr.HeadSHA)
		assert.Equal(t, checkStatusCompleted, cr.Status)
		assert.Equal(t, checkConclusionSuccess, cr.Conclusion)
	case <-time.After(webhookIntegrationCheckRunDeadline):
		require.FailNow(t, "timed out waiting for the aggregate check run stale cleanup publishes")
	}
}

// releaseBeforeStaleBlockStore runs release just before each stale cleanup
// block reaches storage, standing in for an apply driver on another pod that
// writes between cleanup's read and its write.
type releaseBeforeStaleBlockStore struct {
	storage.CheckStore
	release func(ctx context.Context)
}

func (s *releaseBeforeStaleBlockStore) BlockStaleStartedApply(ctx context.Context, check *storage.Check, headSHA string) (bool, error) {
	s.release(ctx)
	return s.CheckStore.BlockStaleStartedApply(ctx, check, headSHA)
}

type releaseBeforeStaleBlockStorage struct {
	storage.Storage
	checks *releaseBeforeStaleBlockStore
}

func (s *releaseBeforeStaleBlockStorage) Checks() storage.CheckStore { return s.checks }

// A PR's later commit drops its only schema change while a completed rollback
// still owns its row. Stale cleanup reads the row as in_progress, and the
// rollback releases it as action_required before cleanup writes. Cleanup
// leaves the rollback's outcome in place and does not count the row as one it
// cleaned, so it publishes no aggregate on the strength of a write it never
// made.
func TestE2EStaleCheckCleanupLeavesRowReleasedAfterRead(t *testing.T) {
	dbName := "webhook_stale_released_after_read"
	ctx := t.Context()
	var rollback *storage.Apply
	wrapper := &releaseBeforeStaleBlockStore{}
	svc := setupE2EServiceWithStorage(t, dbName, func(st storage.Storage) storage.Storage {
		wrapper.CheckStore = st.Checks()
		return &releaseBeforeStaleBlockStorage{Storage: st, checks: wrapper}
	})
	wrapper.release = func(ctx context.Context) {
		released := &storage.Check{
			Repository: "octocat/hello-world", PullRequest: 1, HeadSHA: "oldsha111",
			Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: dbName,
			CheckRunID: 100, HasChanges: true, Status: checkStatusCompleted,
			Conclusion: checkConclusionActionRequired, BlockingReason: rollbackCompletedBlock.blockingReason,
		}
		updated, err := svc.Storage().Checks().MarkActionRequiredForApply(ctx, released, rollback)
		assert.NoError(t, err)
		assert.True(t, updated, "the rollback must release its row before cleanup writes")
	}

	rollbackID, err := svc.Storage().Applies().Create(ctx, &storage.Apply{
		ApplyIdentifier: "rollback-released-after-read",
		Database:        dbName,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Completed,
		Engine:          "spirit",
	})
	require.NoError(t, err)
	rollback, err = svc.Storage().Applies().Get(ctx, rollbackID)
	require.NoError(t, err)
	require.NotNil(t, rollback)
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  "staging",
		DatabaseType: storage.DatabaseTypeMySQL,
		DatabaseName: dbName,
		CheckRunID:   100,
		ApplyID:      rollbackID,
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
	h.cleanupStaleChecks("octocat/hello-world", 1, "newsha222", 0, checkDatabaseKeysForConfigs(nil))

	select {
	case cr := <-checkRuns:
		assert.Failf(t, "stale cleanup published a Check Run for a row it did not write", "check run %q on %s", cr.Name, cr.HeadSHA)
	default:
	}
	stored := requireStoredCheck(t, svc, "staging", storage.DatabaseTypeMySQL, dbName)
	assert.Equal(t, "oldsha111", stored.HeadSHA)
	assert.Equal(t, checkStatusCompleted, stored.Status)
	assert.Equal(t, checkConclusionActionRequired, stored.Conclusion)
	assert.Equal(t, rollbackCompletedBlock.blockingReason, stored.BlockingReason)
	assert.Zero(t, stored.ApplyID, "the rollback's release stays in place")
}

// A database is converted from MySQL to Strata while an apply started under
// the old type is still running. Stale cleanup leaves the MySQL row to the
// Strata plan. When the Strata plan settles it, the row keeps blocking with the
// schema-removed-after-apply reason instead of passing, because an apply owns
// it: the live database may already have changed, and only the apply or an
// operator settles it. The Strata plan's fold stays blocked on the started
// apply.
func TestE2EStaleCheckCleanupDatabaseTypeChangedKeepsStartedApplyBlocking(t *testing.T) {
	dbName := "webhook_stale_type_changed_apply"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	applyID, err := svc.Storage().Applies().Create(ctx, &storage.Apply{
		ApplyIdentifier: "apply-before-type-change",
		Database:        dbName,
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Running,
		Engine:          "spirit",
	})
	require.NoError(t, err)
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  "staging",
		DatabaseType: storage.DatabaseTypeMySQL,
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
	h.cleanupStaleChecks("octocat/hello-world", 1, "newsha222", 0, checkDatabaseKeysForConfigs(strataConfigsFor(dbName)))
	finishStrataPlan(t, h, svc, "newsha222", dbName, []string{"staging"}, 101, false, checkConclusionSuccess)

	mysqlCheck, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", storage.DatabaseTypeMySQL, dbName)
	require.NoError(t, err)
	require.NotNil(t, mysqlCheck)
	assert.Equal(t, "newsha222", mysqlCheck.HeadSHA)
	assert.Equal(t, checkStatusInProgress, mysqlCheck.Status)
	assert.Empty(t, mysqlCheck.Conclusion)
	assert.Equal(t, applyID, mysqlCheck.ApplyID, "the started apply keeps ownership of its row")
	assert.Equal(t, schemaRemovedAfterApplyBlock.blockingReason, mysqlCheck.BlockingReason)

	cr := requireAggregateCheckRun(t, checkRuns)
	assert.Equal(t, "newsha222", cr.HeadSHA)
	assert.Equal(t, checkStatusInProgress, cr.Status)
	assert.Empty(t, cr.Conclusion, "a started apply under the old type must keep the aggregate blocking")
}

// TestE2EReconcileStaleInProgressCheck verifies that when a check is stuck at
// "in_progress" from a crashed apply, the next plan or apply command reconciles
// it to the apply's terminal state. The reconciled result belongs to the
// commit the apply ran against, so on the PR's newer HEAD the aggregate stays
// open (blocking) rather than passing on the old result; the plan that
// triggered reconciliation stores the current commit's own results and drives
// the aggregate to its real conclusion.
func TestE2EReconcileStaleInProgressCheck(t *testing.T) {
	dbName := "webhook_stale_inprogress"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// Seed a completed apply (simulates an apply that finished but the goroutine died)
	apply := &storage.Apply{
		ApplyIdentifier: "apply-stale-test",
		Database:        dbName,
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Completed,
		Engine:          "spirit",
	}
	applyID, err := svc.Storage().Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID

	// Seed a check stuck at "in_progress" (the goroutine died before updating it)
	err = svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha999",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   42,
		ApplyID:      applyID,
		HasChanges:   true,
		Status:       checkStatusInProgress,
		Conclusion:   "",
	})
	require.NoError(t, err)

	// Seed an aggregate also stuck at in_progress
	err = svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha999",
		Environment:  aggregateSentinel,
		DatabaseType: aggregateSentinel,
		DatabaseName: aggregateSentinel,
		CheckRunID:   100,
		HasChanges:   true,
		Status:       checkStatusInProgress,
		Conclusion:   "",
	})
	require.NoError(t, err)

	// Set up fake GitHub
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	result := setupFakeGitHubForPlan(t, mux, nil, "", dbName)
	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)

	require.NoError(t, h.reconcileStaleChecks(ctx, installClient, "octocat/hello-world", 1))

	check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionSuccess, check.Conclusion)
	assert.Equal(t, applyID, check.ApplyID)

	// The reconciled success belongs to the previous commit, so the aggregate
	// published on the current HEAD holds it as a blocking placeholder instead
	// of passing on a result the current commit never produced.
	select {
	case checkRun := <-result.checkRuns:
		assert.Equal(t, aggregateCheckName, checkRun.Name)
		assert.Equal(t, "abc123", checkRun.HeadSHA)
		assert.Equal(t, checkStatusInProgress, checkRun.Status)
		assert.Empty(t, checkRun.Conclusion)
		require.NotNil(t, checkRun.Output)
		assert.Equal(t, awaitingCurrentCommitTitle, checkRun.Output.Title)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for aggregate check run")
	}

	aggregate := waitForStoredAggregate(t, svc, "octocat/hello-world", 1, checkStatusInProgress, "")
	assert.Equal(t, "abc123", aggregate.HeadSHA)
}

// TestE2EReconcileStaleInProgressCheckFailure verifies startup/webhook
// reconciliation for a check that is still in_progress even though its apply
// already failed. Reconciliation records the failure on the stored
// per-database state; because that result belongs to the commit the apply ran
// against, the aggregate on the PR's newer HEAD keeps blocking as a
// placeholder until the current commit's own results land.
func TestE2EReconcileStaleInProgressCheckFailure(t *testing.T) {
	dbName := "webhook_stale_inprogress_failed"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// Seed the terminal apply. This models a driver that reached a failed apply
	// state, then crashed before it updated GitHub check state.
	apply := &storage.Apply{
		ApplyIdentifier: "apply-stale-failed",
		Database:        dbName,
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Failed,
		Engine:          "spirit",
	}
	applyID, err := svc.Storage().Applies().Create(ctx, apply)
	require.NoError(t, err)
	apply.ID = applyID

	// The stored per-database and aggregate check state still say in_progress.
	// The per-database row points at the failed apply that reconciliation should
	// use as the source of truth.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha999",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   42,
		ApplyID:      applyID,
		HasChanges:   true,
		Status:       checkStatusInProgress,
		Conclusion:   "",
	}))
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha999",
		Environment:  aggregateSentinel,
		DatabaseType: aggregateSentinel,
		DatabaseName: aggregateSentinel,
		CheckRunID:   100,
		HasChanges:   true,
		Status:       checkStatusInProgress,
		Conclusion:   "",
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// Fake GitHub provides current PR metadata so reconciliation can safely
	// update the aggregate check on the current commit SHA.
	result := setupFakeGitHubForPlan(t, mux, nil, "", dbName)
	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)

	require.NoError(t, h.reconcileStaleChecks(ctx, installClient, "octocat/hello-world", 1))

	// Reconciliation should copy the failed apply result into the stored
	// per-database check while preserving ownership by the original apply.
	check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionFailure, check.Conclusion)
	assert.Equal(t, applyID, check.ApplyID)

	// The reconciled failure belongs to the previous commit, but it still
	// describes the target, so the aggregate on the current HEAD reports the
	// failure and names the plan that clears it rather than waiting on results
	// for the newer commit.
	select {
	case checkRun := <-result.checkRuns:
		assert.Equal(t, aggregateCheckName, checkRun.Name)
		assert.Equal(t, "abc123", checkRun.HeadSHA)
		assert.Equal(t, checkStatusCompleted, checkRun.Status)
		assert.Equal(t, checkConclusionFailure, checkRun.Conclusion)
		require.NotNil(t, checkRun.Output)
		assert.Equal(t, "Apply failed", checkRun.Output.Title)
		assert.Contains(t, checkRun.Output.Summary, "**To clear this:** "+checkstate.ReconciliationRemedy(checkstate.PlanCommand("staging", dbName, "")))
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for blocking aggregate check run")
	}
}

// TestE2EReconcileRollbackThatNeverClaimedCheck verifies reconciliation for a
// rollback that completed without ever claiming the stored check row: the
// rollback was queued, but the claim failed (or the driver crashed before it
// landed), so the row still says success and is owned by the apply the
// rollback reverted. The reverted change is gone from the environment, so the
// next plan or apply command must converge the row to action_required — the PR
// must not stay mergeable on the strength of the pre-rollback success.
func TestE2EReconcileRollbackThatNeverClaimedCheck(t *testing.T) {
	dbName := "webhook_rollback_unclaimed"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// The original apply completed and its terminal update recorded success while
	// retaining ownership of the row.
	priorApply := &storage.Apply{
		ApplyIdentifier: "apply-before-rollback",
		Database:        dbName,
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Completed,
		Engine:          "spirit",
	}
	priorApplyID, err := svc.Storage().Applies().Create(ctx, priorApply)
	require.NoError(t, err)

	// The rollback reached Completed, but no check row points at it.
	rollbackApply := &storage.Apply{
		ApplyIdentifier: "rollback-unclaimed",
		Database:        dbName,
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Completed,
		Engine:          "spirit",
		Options:         storage.MarshalApplyOptions(storage.ApplyOptions{AllowUnsafe: true, Rollback: true}),
	}
	rollbackApplyID, err := svc.Storage().Applies().Create(ctx, rollbackApply)
	require.NoError(t, err)
	require.Greater(t, rollbackApplyID, priorApplyID)

	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha999",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   42,
		ApplyID:      priorApplyID,
		HasChanges:   false,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionSuccess,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	setupFakeGitHubForPlan(t, mux, nil, "", dbName)
	h := newE2EHandler(t, svc, client)
	installClient := ghclient.NewInstallationClient(client, h.logger)

	require.NoError(t, h.reconcileStaleChecks(ctx, installClient, "octocat/hello-world", 1))

	check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionActionRequired, check.Conclusion, "the pre-rollback success must not keep the PR mergeable")
	assert.Equal(t, rollbackCompletedBlock.blockingReason, check.BlockingReason)
	assert.True(t, check.HasChanges, "the PR's reverted change is still outstanding")
	assert.Zero(t, check.ApplyID, "rollback finalization releases check ownership so a re-apply can take over")
}

// TestE2EPRCloseReopenRetainsStartedApplyBlock verifies that closing and
// reopening a PR cannot bypass a block that requires operator reconciliation.
// Scenario: an apply for the PR completes, then a later commit removes the
// schema change from the PR, leaving the stored check state terminal,
// action_required, and still owned by the apply — the live database no longer
// matches the PR contents. Closing the PR deletes the PR's plan-only check
// state but retains the blocked apply-owned row. Reopening the PR (whose net
// diff no longer touches schema files) folds the retained row back into the
// aggregate on the current head SHA, which reports action_required instead of
// passing.
func TestE2EPRCloseReopenRetainsStartedApplyBlock(t *testing.T) {
	dbName := "webhook_close_reopen_block"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// The apply completed before the schema change was removed from the PR.
	applyID, err := svc.Storage().Applies().Create(ctx, &storage.Apply{
		ApplyIdentifier: "apply-close-reopen",
		Database:        dbName,
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Completed,
		Engine:          "spirit",
	})
	require.NoError(t, err)

	// Stored check state after stale cleanup blocked the removed schema change:
	// terminal, action_required, still owned by the apply.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		HeadSHA:        "oldsha111",
		Environment:    "staging",
		DatabaseType:   "mysql",
		DatabaseName:   dbName,
		CheckRunID:     42,
		ApplyID:        applyID,
		HasChanges:     true,
		Status:         checkStatusCompleted,
		Conclusion:     checkConclusionActionRequired,
		BlockingReason: schemaRemovedAfterApplyBlock.blockingReason,
		ErrorMessage:   schemaRemovedAfterApplyBlock.message,
	}))

	// Plan-only check state for another database on the same PR: PR close
	// deletes it because no apply ever started for it.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha111",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: "webhook_close_reopen_planonly",
		CheckRunID:   43,
		HasChanges:   true,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionActionRequired,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// Fake GitHub serves a PR whose current diff has no schema files, matching
	// a PR whose later commit reverted the applied schema change.
	result := setupFakeGitHubForPlan(t, mux, nil, "", dbName)
	h := newE2EHandler(t, svc, client)

	// Close the PR. Close cleanup runs async, so wait for the plan-only row to
	// be deleted before asserting on the retained row.
	// Cleanup reads the live PR, so fake GitHub serves it as closed.
	result.PRState.Store(new("closed"))
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "closed"}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	require.Eventually(t, func() bool {
		check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", "webhook_close_reopen_planonly")
		return err == nil && check == nil
	}, webhookIntegrationPollDeadline, 100*time.Millisecond, "plan-only check state should be deleted on PR close")

	// The blocked apply-owned row survives the close with its block intact.
	check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check, "blocked apply-owned check state must survive PR close")
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionActionRequired, check.Conclusion)
	assert.Equal(t, applyID, check.ApplyID)
	assert.Equal(t, schemaRemovedAfterApplyBlock.blockingReason, check.BlockingReason)

	// Reopen the PR. Auto-plan finds no schema files, and stale-check cleanup
	// re-blocks the retained row on the current head SHA.
	result.PRState.Store(new("open"))
	req = buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "reopened"}, nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	require.Eventually(t, func() bool {
		check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
		return err == nil && check != nil && check.HeadSHA == "abc123"
	}, webhookIntegrationPollDeadline, 100*time.Millisecond, "retained check state should be re-blocked on the reopened PR's head SHA")

	check, err = svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionActionRequired, check.Conclusion)
	assert.Equal(t, applyID, check.ApplyID)
	assert.Equal(t, schemaRemovedAfterApplyBlock.blockingReason, check.BlockingReason)

	// The aggregate on the reopened head SHA folds the retained block in and
	// stays action_required — never success.
	deadline := time.After(webhookIntegrationPollDeadline)
	for {
		var blocked bool
		select {
		case checkRun := <-result.checkRuns:
			require.NotEqual(t, checkConclusionSuccess, checkRun.Conclusion,
				"close and reopen must not produce a passing check run while the block stands")
			blocked = checkRun.Name == aggregateCheckName &&
				checkRun.Conclusion == checkConclusionActionRequired &&
				checkRun.HeadSHA == "abc123"
		case <-deadline:
			require.FailNow(t, "timed out waiting for blocking aggregate check run after reopen")
		}
		if blocked {
			break
		}
	}

	aggregate := waitForStoredAggregate(t, svc, "octocat/hello-world", 1, checkStatusCompleted, checkConclusionActionRequired)
	assert.Equal(t, "abc123", aggregate.HeadSHA)
}

// TestE2EUnmergedCloseRetainsSuccessfulApplyOwnedCheck verifies that closing a
// PR without merging cannot bypass a started apply's block via a stale success
// conclusion. Scenario: an apply for the PR completes and its stored check
// state concludes success, then a later commit removes the applied schema
// change and the PR is closed — without merging — before stale cleanup runs,
// so the row still reads success at close time. The unmerged close retains the
// apply-owned success row: the stored success only proves the database matched
// the PR when the row was written, and the unmerged branch means the change
// never landed. Reopening the PR (whose diff no longer touches schema files)
// runs stale cleanup, which converts the retained row to action_required and
// folds it into an aggregate that blocks merge instead of passing.
func TestE2EUnmergedCloseRetainsSuccessfulApplyOwnedCheck(t *testing.T) {
	dbName := "webhook_unmerged_close_success"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()

	// The apply completed before the schema change was removed from the PR.
	applyID, err := svc.Storage().Applies().Create(ctx, &storage.Apply{
		ApplyIdentifier: "apply-unmerged-close",
		Database:        dbName,
		DatabaseType:    "mysql",
		Environment:     "staging",
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		State:           state.Apply.Completed,
		Engine:          "spirit",
	})
	require.NoError(t, err)

	// Stored check state as the apply left it: terminal, success, still owned
	// by the apply. Stale cleanup for the commit that removed the schema change
	// has not run, so nothing has converted the row yet.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha222",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		CheckRunID:   42,
		ApplyID:      applyID,
		HasChanges:   true,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionSuccess,
	}))

	// Plan-only check state for another database on the same PR. The unmerged
	// close deletes it, which doubles as the signal that the async close
	// cleanup pass finished before the retention assertions below run.
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "oldsha222",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: "webhook_unmerged_close_planonly",
		CheckRunID:   43,
		HasChanges:   true,
		Status:       checkStatusCompleted,
		Conclusion:   checkConclusionActionRequired,
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	// Fake GitHub serves a PR whose current diff has no schema files, matching
	// a PR whose later commit reverted the applied schema change.
	result := setupFakeGitHubForPlan(t, mux, nil, "", dbName)
	h := newE2EHandler(t, svc, client)

	// Close the PR without merging. Close cleanup runs async, so wait for the
	// plan-only row to be deleted — the same cleanup statement decides the
	// retained row's fate — before asserting on the retained row.
	// Cleanup reads the live PR, so fake GitHub serves it as closed.
	result.PRState.Store(new("closed"))
	req := buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "closed", merged: false}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	require.Eventually(t, func() bool {
		check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", "webhook_unmerged_close_planonly")
		return err == nil && check == nil
	}, webhookIntegrationPollDeadline, 100*time.Millisecond, "plan-only check state should be deleted on unmerged PR close")

	// The apply-owned success row survives the unmerged close untouched.
	check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check, "apply-owned success row must survive an unmerged close")
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionSuccess, check.Conclusion)
	assert.Equal(t, applyID, check.ApplyID)

	// Reopen the PR. Auto-plan finds no schema files; stale-check cleanup
	// converts the retained row on the current head SHA before the aggregate
	// for that commit is published.
	result.PRState.Store(new("open"))
	req = buildPRWebhookRequest(t, prWebhookPayloadOpts{action: "reopened"}, nil)
	rr = httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	require.Eventually(t, func() bool {
		check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
		return err == nil && check != nil && check.Conclusion == checkConclusionActionRequired
	}, webhookIntegrationPollDeadline, 100*time.Millisecond, "retained success row should be converted to action_required on reopen")

	check, err = svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Equal(t, "abc123", check.HeadSHA)
	assert.Equal(t, checkStatusCompleted, check.Status)
	assert.Equal(t, checkConclusionActionRequired, check.Conclusion)
	assert.Equal(t, applyID, check.ApplyID)
	assert.Equal(t, schemaRemovedAfterApplyBlock.blockingReason, check.BlockingReason)

	// The aggregate on the reopened head SHA folds the converted block in and
	// reports action_required — never success, even though the "no managed
	// schema changes" path also runs for this reopen: the retained apply-owned
	// row blocks the passing aggregate until it is converted.
	deadline := time.After(webhookIntegrationPollDeadline)
	for {
		var blocked bool
		select {
		case checkRun := <-result.checkRuns:
			require.NotEqual(t, checkConclusionSuccess, checkRun.Conclusion,
				"unmerged close and reopen must not produce a passing check run while the block stands")
			blocked = checkRun.Name == aggregateCheckName &&
				checkRun.Conclusion == checkConclusionActionRequired &&
				checkRun.HeadSHA == "abc123"
		case <-deadline:
			require.FailNow(t, "timed out waiting for blocking aggregate check run after reopen")
		}
		if blocked {
			break
		}
	}

	aggregate := waitForStoredAggregate(t, svc, "octocat/hello-world", 1, checkStatusCompleted, checkConclusionActionRequired)
	assert.Equal(t, "abc123", aggregate.HeadSHA)
}
