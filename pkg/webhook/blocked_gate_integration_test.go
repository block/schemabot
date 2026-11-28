//go:build integration

package webhook

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// pkSwapSchema is a schema file declaring a composite primary key on a table
// the target holds with a single-column key, so the plan diff is exactly the
// primary-key reshape that the schema change engine refuses.
const pkSwapSchema = "CREATE TABLE `users` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `tenant_id` bigint unsigned NOT NULL,\n" +
	"  PRIMARY KEY (`id`,`tenant_id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"

// seedPKSwapTargetTable creates the pre-change `users` table on the app
// database so the plan produces the refused primary-key reshape.
func seedPKSwapTargetTable(t *testing.T, dbName string) {
	t.Helper()
	db, err := sql.Open("block-mysql", driftDSN(t, dbName))
	require.NoError(t, err)
	defer func() { _ = db.Close() }()
	_, err = db.ExecContext(t.Context(), "CREATE TABLE `users` (\n"+
		"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n"+
		"  `tenant_id` bigint unsigned NOT NULL,\n"+
		"  PRIMARY KEY (`id`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
	require.NoError(t, err, "seed pre-change users table")
}

// An apply on a plan containing an engine-blocked change is rejected before
// any lock is taken: the PR gets a ⛔ rejection comment naming the table and
// the refusal, with no retry or --allow-unsafe coaching, and the database
// lock stays free. The server opts out of direct execution, so the refused
// statement blocks rather than running as native DDL.
func TestE2EApplyRejectedOnBlockedPlan(t *testing.T) {
	dbName := "webhook_blocked_gate"
	svc := setupE2EService(t, dbName)
	svc.Config().DirectExecution = &api.DirectExecutionConfig{Enabled: false}
	seedPKSwapTargetTable(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": pkSwapSchema}, schemabotConfig, dbName)

	h := newE2EHandler(t, svc, client)
	req := buildWebhookRequest(t, webhookPayloadOpts{
		comment: "schemabot apply -e staging",
		isPR:    true,
	}, nil)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "⛔ Apply rejected")
		assert.Contains(t, body, "the engine refuses to execute")
		assert.Contains(t, body, "`users`")
		assert.NotContains(t, body, "--allow-unsafe", "a guaranteed failure must not coach an unsafe override")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the apply rejection comment")
	}

	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "a rejected apply must not leave the database locked")
}

// pkNarrowSchema is the users table keyed on `id` alone, the shape
// seedPKSwapTargetTable creates.
const pkNarrowSchema = "CREATE TABLE `users` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `tenant_id` bigint unsigned NOT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"

// A PR's apply narrowed the primary key on users, running as direct execution
// while the table was empty. The table then grows past the direct execution
// bound, so rolling the apply back would widen the key again with a statement
// the schema change engine refuses and the policy no longer runs directly. The rollback is rejected before anything is pinned: the PR gets a
// ⛔ rejection naming the table, with no rollback-confirm to run, and the
// database lock stays free.
func TestE2ERollbackRejectedOnBlockedReversePlan(t *testing.T) {
	dbName := "webhook_rb_blocked_gate"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()
	svc.Config().DirectExecution = &api.DirectExecutionConfig{Enabled: true, MaxTableRows: 5}
	seedPKSwapTargetTable(t, dbName)

	// Widen the target's key first so the PR's apply narrows it back.
	prNumber := int32(1)
	widen, err := svc.ExecutePlan(ctx, api.PlanRequest{
		Database: dbName, Environment: "staging", Type: "mysql",
		SchemaFiles: map[string]*ternv1.SchemaFiles{dbName: {Files: map[string]string{"users.sql": pkSwapSchema}}},
	})
	require.NoError(t, err)
	widenResp, widenID, err := svc.ExecuteApply(ctx, api.ApplyRequest{PlanID: widen.PlanID, Environment: "staging", Options: map[string]string{"allow_unsafe": "true"}})
	require.NoError(t, err)
	require.True(t, widenResp.Accepted, widenResp.ErrorMessage)
	awaitApplyState(t, svc, widenID, "completed")

	narrow, err := svc.ExecutePlan(ctx, api.PlanRequest{
		Database: dbName, Environment: "staging", Type: "mysql",
		Repository: "octocat/hello-world", PullRequest: &prNumber,
		SchemaFiles: map[string]*ternv1.SchemaFiles{dbName: {Files: map[string]string{"users.sql": pkNarrowSchema}}},
	})
	require.NoError(t, err)
	narrowResp, narrowID, err := svc.ExecuteApply(ctx, api.ApplyRequest{PlanID: narrow.PlanID, Environment: "staging", Options: map[string]string{"allow_unsafe": "true"}})
	require.NoError(t, err)
	require.True(t, narrowResp.Accepted, narrowResp.ErrorMessage)
	awaitApplyState(t, svc, narrowID, "completed")
	narrowApply, err := svc.Storage().Applies().Get(ctx, narrowID)
	require.NoError(t, err)
	require.NotNil(t, narrowApply)

	growUsersPastDirectBound(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": pkNarrowSchema},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	h := newE2EHandler(t, svc, client)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{
		comment: fmt.Sprintf("schemabot rollback %s -e staging", narrowApply.ApplyIdentifier),
		isPR:    true,
	}, nil))
	require.Equal(t, http.StatusOK, rr.Code)

	body := awaitCommentContaining(t, result, "Rollback rejected")
	assert.Contains(t, body, "## Schema Rollback Plan")
	assert.Contains(t, body, "the engine refuses to execute")
	assert.Contains(t, body, "`users`")
	assert.NotContains(t, body, "rollback-confirm", "a rollback that cannot run offers no confirmation")
	assert.NotContains(t, body, "--allow-unsafe", "a guaranteed failure must not coach an unsafe override")

	lock, err := svc.Storage().Locks().Get(ctx, dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "a rejected rollback must not leave the database locked")
}

// growUsersPastDirectBound inserts more rows into users than the test's
// direct execution bound allows.
func growUsersPastDirectBound(t *testing.T, dbName string) {
	t.Helper()
	db, err := sql.Open("block-mysql", driftDSN(t, dbName))
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	for i := 1; i <= 10; i++ {
		_, err := db.ExecContext(t.Context(), "INSERT INTO `users` (`tenant_id`) VALUES (?)", i)
		require.NoError(t, err, "insert users row %d", i)
	}
	_, err = db.ExecContext(t.Context(), "ANALYZE TABLE `users`")
	require.NoError(t, err, "refresh users statistics")
}

// awaitApplyState waits for the apply to reach the given state.
func awaitApplyState(t *testing.T, svc *api.Service, applyID int64, want string) {
	t.Helper()
	require.Eventually(t, func() bool {
		a, err := svc.Storage().Applies().Get(t.Context(), applyID)
		return err == nil && a != nil && a.State == want
	}, webhookIntegrationPollDeadline, 200*time.Millisecond, "apply %d should reach %s", applyID, want)
}
