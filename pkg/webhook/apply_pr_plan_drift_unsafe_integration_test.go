//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// usersWithoutAuthorsSchema declares `users` as it was before another PR
// added `created_by` and `published_by` to it, and nothing else, so a target
// that also has `legacy_audit` plans dropping that table.
const usersWithoutAuthorsSchema = "CREATE TABLE `users` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `name` varchar(255) NOT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"

// Two PRs change one database. This PR was branched before another PR added
// `created_by` and `published_by` to `users`, and its own change is to drop
// `legacy_audit`, so its plan comment shows only that DROP TABLE. The other PR
// then applies its columns. This PR's `apply --allow-unsafe` was given for the
// DROP TABLE, but its re-plan also drops the two columns, which this PR's
// schema files never declared. The apply pauses, names the column drops as not
// in the plan this PR showed, and offers an apply-confirm without
// --allow-unsafe. An apply-confirm without the flag is refused and drops
// nothing; one with the flag runs the plan the paused comment shows.
func TestE2EPausedApplyAsksForUnsafeConsentAgainWhenThePlanGainedUnsafeChanges(t *testing.T) {
	const dbName = "webhook_apply_pr_plan_drift_unsafe"
	svc := setupE2EService(t, dbName)
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	db, err := sql.Open("block-mysql", driftDSN(t, dbName))
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(db) })
	require.NoError(t, db.PingContext(t.Context()), "connect to target")
	for _, ddl := range []string{
		usersWithoutAuthorsSchema,
		"CREATE TABLE `legacy_audit` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, PRIMARY KEY (`id`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
	} {
		_, err := db.ExecContext(t.Context(), ddl)
		require.NoError(t, err, "seed the target")
	}

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": usersWithoutAuthorsSchema},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	handler := newE2EHandler(t, svc, client)
	comment := func(command string) {
		t.Helper()
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: command, isPR: true}, nil))
		require.Equal(t, http.StatusOK, rr.Code)
	}

	comment("schemabot plan -e staging")
	planned := awaitCommentContaining(t, result, "## Schema Change Plan")
	require.Contains(t, planned, "DROP TABLE `legacy_audit`", "the PR's plan shows the table drop it means to make")
	require.NotContains(t, planned, "DROP COLUMN", "the PR's plan drops no column")

	// The other PR's apply adds its columns to the target.
	_, err = db.ExecContext(t.Context(), "ALTER TABLE `users` ADD COLUMN `created_by` varchar(255) NULL, ADD COLUMN `published_by` varchar(255) NULL")
	require.NoError(t, err, "the other PR adds its columns")

	comment("schemabot apply -e staging --allow-unsafe")
	paused := awaitCommentContaining(t, result, "## Schema Change Apply")
	assert.Contains(t, paused, "**The database changed since this PR's plan at ", "the apply pauses on the changed plan")
	_, notShown, found := strings.Cut(paused, "⚠️ **Not in the plan this PR showed**: 2 unsafe changes\n")
	require.True(t, found, "the comment names the unsafe changes the PR's plan did not have")
	notShown, _, _ = strings.Cut(notShown, "\n\n")
	assert.Contains(t, notShown, "1. `users`: ", "the column drops are named on `users`")
	assert.Contains(t, notShown, "`created_by`")
	assert.Contains(t, notShown, "`published_by`")
	assert.NotContains(t, notShown, "legacy_audit", "the table drop was on the PR's plan, so it is not named as new")
	assert.Contains(t, paused, "so the command below leaves it out.\n")
	assert.Contains(t, paused, "Add `--allow-unsafe` to confirm 3 unsafe changes on `users` and `legacy_audit`:\n   ```\n   schemabot apply-confirm -e staging\n   ```\n")
	assert.NotContains(t, paused, "schemabot apply-confirm -e staging --allow-unsafe", "the copyable apply-confirm never carries the earlier consent")
	requireTargetUntouched(t, db, dbName)
	lock, err := svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock, "the paused apply keeps the database locked for this PR")
	pinned := lock.PendingPlanID
	require.NotEmpty(t, pinned)

	// Pasting the copyable command consents to nothing.
	comment("schemabot apply-confirm -e staging")
	refused := awaitCommentContaining(t, result, "Apply rejected")
	assert.Contains(t, refused, "unsafe change", "the confirm is refused for its unsafe changes")
	requireTargetUntouched(t, db, dbName)
	requireNoApplyOn(t, svc, dbName)
	lock, err = svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	require.NotNil(t, lock, "the refusal keeps the pending confirmation")
	assert.Equal(t, pinned, lock.PendingPlanID, "the lock still pins the plan the paused comment shows")

	// Typing the flag after reading the comment runs the plan it shows.
	comment("schemabot apply-confirm -e staging --allow-unsafe")
	awaitApplyOn(t, svc, result, dbName, func(a *storage.Apply) bool { return a.State == state.Apply.Completed }, "the confirmed apply completes")
	assert.False(t, tableExists(t, db, dbName, "legacy_audit"), "the confirmed apply drops the table")
	assert.False(t, columnExists(t, db, dbName, "users", "created_by"), "the confirmed apply drops the columns")
	assert.False(t, columnExists(t, db, dbName, "users", "published_by"))
}

// requireTargetUntouched checks the table and both columns are still on the
// target, so nothing was dropped.
func requireTargetUntouched(t *testing.T, db *sql.DB, dbName string) {
	t.Helper()
	assert.True(t, tableExists(t, db, dbName, "legacy_audit"), "the table is still on the target")
	assert.True(t, columnExists(t, db, dbName, "users", "created_by"), "the column is still on the target")
	assert.True(t, columnExists(t, db, dbName, "users", "published_by"), "the column is still on the target")
}

func tableExists(t *testing.T, db *sql.DB, dbName, table string) bool {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?", dbName, table).Scan(&n))
	return n > 0
}

func columnExists(t *testing.T, db *sql.DB, dbName, table, column string) bool {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND COLUMN_NAME = ?", dbName, table, column).Scan(&n))
	return n > 0
}

// requireNoApplyOn checks the PR created no apply on the database.
func requireNoApplyOn(t *testing.T, svc *api.Service, dbName string) {
	t.Helper()
	applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, a := range applies {
		assert.NotEqual(t, dbName, a.Database, "no apply runs on the database")
	}
}

// awaitApplyOn waits for the PR's apply on the database to satisfy done,
// draining the comments the apply posts meanwhile so none of them blocks it.
func awaitApplyOn(t *testing.T, svc *api.Service, result *planFlowResult, dbName string, done func(*storage.Apply) bool, msg string) {
	t.Helper()
	require.Eventually(t, func() bool {
		select {
		case posted := <-result.comments:
			require.NotContains(t, posted, "Apply rejected", "the confirm with the flag must run the apply")
		default:
		}
		applies, err := svc.Storage().Applies().GetByPR(t.Context(), "octocat/hello-world", 1)
		if err != nil {
			return false
		}
		for _, a := range applies {
			if a.Database == dbName && done(a) {
				return true
			}
		}
		return false
	}, webhookIntegrationPollDeadline, 100*time.Millisecond, msg)
}
