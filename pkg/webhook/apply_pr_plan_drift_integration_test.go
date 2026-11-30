//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A PR plans an index on `events`. Before anyone applies, a comment is put on
// a column of `events` outside SchemaBot, so the same schema files now plan a different
// statement. An automatic apply of that PR does not run the statement nobody
// was shown: it waits for apply-confirm against a comment that names what
// changed since the PR's plan, and the target is left as it was.
func TestE2EAutomaticApplyPausesWhenTheDatabaseChangedSinceThePRPlan(t *testing.T) {
	const dbName = "webhook_apply_pr_plan_drift"
	svc := setupE2EService(t, dbName)
	seedPreChangeEvents(t, dbName)
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"events.sql": indexAddSchema},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	handler := newE2EHandler(t, svc, client)

	comment := func(command, waitingFor string) string {
		t.Helper()
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: command, isPR: true}, nil))
		require.Equal(t, http.StatusOK, rr.Code)
		select {
		case body := <-result.comments:
			return body
		case <-time.After(webhookIntegrationPollDeadline):
			require.FailNow(t, "timed out waiting for "+waitingFor)
			return ""
		}
	}

	planned := comment("schemabot plan -e staging", "the PR's plan comment")
	require.Contains(t, planned, "idx_actor_id", "the PR's plan shows the index it adds")
	require.NotContains(t, planned, "MODIFY COLUMN")

	db, err := sql.Open("block-mysql", driftDSN(t, dbName))
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()), "connect to target")
	_, err = db.ExecContext(t.Context(), "ALTER TABLE `events` MODIFY COLUMN `actor_id` bigint unsigned NOT NULL COMMENT 'who acted'")
	require.NoError(t, err, "change the target outside SchemaBot")

	applied := comment("schemabot apply -e staging", "the paused apply comment")
	assert.Contains(t, applied, "**The database changed since this PR's plan at ",
		"the comment says the plan differs from the one the PR showed")
	assert.Contains(t, applied, ", so the apply plans different changes**\n- `events` (alter) now runs a different statement\n",
		"the comment names the table whose statement changed")
	assert.Contains(t, applied, "MODIFY COLUMN `actor_id`", "the comment shows the statement the apply would now run")
	assert.Contains(t, applied, "**Confirmation required** — review the plan above, then confirm manually:\n")
	assert.Contains(t, applied, "schemabot apply-confirm -e staging")

	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock, "the paused apply keeps the database locked for this PR")
	assert.Equal(t, "octocat/hello-world#1", lock.Owner)
	require.NotEmpty(t, lock.PendingPlanID, "the lock pins the plan apply-confirm loads")
	pinned, err := svc.Storage().Plans().Get(t.Context(), lock.PendingPlanID)
	require.NoError(t, err)
	require.NotNil(t, pinned)
	ddl := pinned.FlatDDLChanges()
	require.Len(t, ddl, 1)
	assert.Contains(t, ddl[0].DDL, "MODIFY COLUMN `actor_id`", "apply-confirm runs the plan the paused comment shows")

	var columnComment string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COLUMN_COMMENT FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'events' AND COLUMN_NAME = 'actor_id'",
		dbName).Scan(&columnComment))
	assert.Equal(t, "who acted", columnComment, "the change made outside SchemaBot is still on the target")
	var indexes int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'events' AND INDEX_NAME = 'idx_actor_id'",
		dbName).Scan(&indexes))
	assert.Zero(t, indexes, "nothing ran before the operator confirms")
}
