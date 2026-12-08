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
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// replanCommentUsersSchema is the `users` table as the sibling PR's branch
// declares it: from before another PR added the `created_by` and
// `published_by` columns.
const replanCommentUsersSchema = "CREATE TABLE `users` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `name` varchar(255) NOT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"

// A PR whose branch drops `legacy_sessions` shows a plan comment with that
// DROP TABLE alone. Another PR's apply then adds two columns to `users`, which
// the first PR's branch does not declare, and the merge gate re-plans the first
// PR against the changed schema. The re-plan now also drops those columns, so
// the PR gets a plan comment showing the DROP COLUMN statements, in place of
// the comment that showed only the DROP TABLE, before anyone can apply it. A
// later apply that leaves the re-plan unchanged posts no comment and sends
// GitHub nothing beyond the re-plan's own requests.
func TestE2EMergeGateReplanThatChangesThePlanPostsAPlanComment(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_plan_comment"
	svc := setupE2EService(t, dbName)
	t.Cleanup(func() {
		_ = svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	target, err := sql.Open("block-mysql", driftDSN(t, dbName))
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(target) })
	require.NoError(t, target.PingContext(t.Context()), "connect to target")
	_, err = target.ExecContext(t.Context(), strings.TrimSuffix(replanCommentUsersSchema, ";"))
	require.NoError(t, err, "seed users")
	_, err = target.ExecContext(t.Context(), "CREATE TABLE `legacy_sessions` (\n"+
		"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n"+
		"  PRIMARY KEY (`id`)\n"+
		") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci")
	require.NoError(t, err, "seed legacy_sessions")

	requests := &gitHubRequestLog{}
	mux := http.NewServeMux()
	server := httptest.NewServer(requests.wrap(mux))
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": replanCommentUsersSchema},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	result.DistinctCommentIDs.Store(true)
	var deleted atomic.Int64
	mux.HandleFunc("DELETE /repos/octocat/hello-world/issues/comments/{id}", func(w http.ResponseWriter, _ *http.Request) {
		deleted.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	// The check runs are counted as requests, not inspected.
	go func() {
		for {
			select {
			case <-result.checkRuns:
			case <-t.Context().Done():
				return
			}
		}
	}()
	h := newE2EHandler(t, svc, client)

	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	planned := receiveComment(t, result, "the PR's plan comment")
	require.Contains(t, planned, "DROP TABLE `legacy_sessions`", "the PR's plan shows the table its branch drops")
	require.NotContains(t, planned, "DROP COLUMN", "the PR's plan drops no column yet")
	visible := func() []*storage.PlanComment {
		t.Helper()
		comments, err := svc.Storage().PlanComments().ListUnretiredForSlot(t.Context(), "octocat/hello-world", 1, dbName, "mysql")
		require.NoError(t, err)
		return comments
	}
	require.Eventually(t, func() bool { return len(visible()) == 1 }, webhookIntegrationPollDeadline, 50*time.Millisecond,
		"the PR's plan comment is recorded")
	shownComment := visible()[0]

	drain := func(applyID int64) []string {
		t.Helper()
		requests.take()
		recordRefreshRequest(t, svc, &storage.MergeGateRequest{
			ApplyID:         applyID,
			ApplyIdentifier: fmt.Sprintf("apply_mergegate_plan_comment_%d_%d", applyID, time.Now().UnixNano()),
			Environment:     "staging",
			DatabaseType:    "mysql",
			DatabaseName:    dbName,
			Repository:      "octocat/hello-world",
			ChangeKey:       "2",
			RequestedBy:     "cli:tester@host",
		})
		h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)
		finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
		require.NoError(t, err)
		require.NotNil(t, finished)
		require.Equal(t, storage.MergeGateCompleted, finished.State)
		return requests.take()
	}

	// requireNoComment checks that a drain whose re-plan applies the changes
	// the PR already shows posted, read and retired no comment.
	requireNoComment := func(drained []string, deletedBefore int64) {
		t.Helper()
		select {
		case body := <-result.comments:
			assert.Failf(t, "unexpected comment", "a re-plan that changes nothing the PR shows posts no comment, got:\n%s", body)
		default:
		}
		for _, route := range drained {
			assert.NotContains(t, route, "/issues/", "an unchanged re-plan reads and writes no PR comment")
		}
		assert.Equal(t, deletedBefore, deleted.Load(), "an unchanged re-plan retires no comment")
	}

	// An apply that leaves `users` alone re-plans the PR to the DROP TABLE it
	// already shows.
	before := drain(91000301)
	requireNoComment(before, 0)
	assert.Equal(t, shownComment.ID, visible()[0].ID, "the PR keeps the comment that shows its plan")

	// Another PR's apply adds two columns to `users`.
	_, err = target.ExecContext(t.Context(), "ALTER TABLE `users` ADD COLUMN `created_by` bigint unsigned NULL, ADD COLUMN `published_by` bigint unsigned NULL")
	require.NoError(t, err, "apply the other PR's columns")

	changed := drain(91000302)
	refreshed := receiveComment(t, result, "the re-planned PR's plan comment")
	assert.Contains(t, refreshed, "DROP COLUMN `created_by`", "the refreshed comment shows the columns the re-plan drops")
	assert.Contains(t, refreshed, "DROP COLUMN `published_by`")
	assert.Contains(t, refreshed, "DROP TABLE `legacy_sessions`", "the refreshed comment still shows the table the branch drops")
	assert.Contains(t, refreshed, "schemabot apply -e staging -d "+dbName, "the refreshed comment's command names the database it was planned for")
	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Contains(t, check.ChangeSummary, "re-planned: schema for "+dbName+" in staging changed")

	// The refreshed comment replaces the one that showed only the DROP TABLE.
	require.Eventually(t, func() bool {
		comments := visible()
		return len(comments) == 1 && comments[0].ID != shownComment.ID
	}, webhookIntegrationPollDeadline, 50*time.Millisecond, "the refreshed comment is the PR's only visible plan comment")
	assert.Equal(t, int64(1), deleted.Load(), "the comment that showed only the DROP TABLE is deleted")
	plans, err := svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	var shownReplans int
	for _, plan := range plans {
		if plan.Database == dbName && plan.ShownAt != nil && len(plan.FlatDDLChanges()) == 2 {
			shownReplans++
		}
	}
	assert.Equal(t, 1, shownReplans, "the re-plan is recorded as the plan the PR shows")

	// A later apply on the database leaves the re-plan's changes as the PR now
	// shows them.
	after := drain(91000303)
	requireNoComment(after, 1)

	// The first drain also discovered the PR's head for the first time, so the
	// later ones send a subset of its requests. A changed re-plan sends what
	// an unchanged one does, plus its comment: the post and the retirement of
	// the comment it replaces, the PR reads that verify the head before each,
	// and the base-branch check every plan comment carries.
	assert.Empty(t, requestCountDifference(after, before), "an unchanged re-plan costs no more after a refresh than before it")
	assert.Empty(t, requestCountDifference(after, changed), "a changed re-plan sends every request an unchanged one does")
	assert.Equal(t, map[string]int{
		"GET /repos/octocat/hello-world/pulls/1":                                                          2,
		"POST /repos/octocat/hello-world/issues/1/comments":                                               1,
		fmt.Sprintf("DELETE /repos/octocat/hello-world/issues/comments/%d", shownComment.GitHubCommentID): 1,
		"GET /repos/octocat/hello-world/git/ref/heads/main":                                               1,
		"GET /repos/octocat/hello-world/git/trees/def456":                                                 1,
		"GET /repos/octocat/hello-world/compare/def456...abc123":                                          1,
	}, requestCountDifference(changed, after), "a changed re-plan adds only its comment's requests")
	t.Logf("GitHub requests: first re-plan %d, unchanged re-plan %d, changed re-plan %d", len(before), len(after), len(changed))
}

// requestCounts counts how many times each request was sent.
func requestCounts(sent []string) map[string]int {
	counts := map[string]int{}
	for _, r := range sent {
		counts[r]++
	}
	return counts
}

// receiveComment waits for the next comment the fake GitHub receives.
func receiveComment(t *testing.T, result *planFlowResult, waitingFor string) string {
	t.Helper()
	select {
	case body := <-result.comments:
		return body
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for "+waitingFor)
		return ""
	}
}

// requestCountDifference counts, per request, how many more times a sent it
// than b did, leaving out the requests b sent at least as often.
func requestCountDifference(a, b []string) map[string]int {
	counts := requestCounts(a)
	for _, r := range b {
		counts[r]--
	}
	for r, n := range counts {
		if n <= 0 {
			delete(counts, r)
		}
	}
	return counts
}
