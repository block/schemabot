//go:build integration

package webhook

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/engine"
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

// replanCommentLegacySessionsSchema is the table the sibling PR's branch drops.
const replanCommentLegacySessionsSchema = "CREATE TABLE `legacy_sessions` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"

// replanCommentUsersWithColumnsSchema is `users` after the other PR's apply.
const replanCommentUsersWithColumnsSchema = "CREATE TABLE `users` (\n" +
	"  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n" +
	"  `name` varchar(255) NOT NULL,\n" +
	"  `created_by` bigint unsigned DEFAULT NULL,\n" +
	"  `published_by` bigint unsigned DEFAULT NULL,\n" +
	"  PRIMARY KEY (`id`)\n" +
	") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"

// replanCommentScenario is a PR whose branch drops `legacy_sessions` and
// shows a plan comment with that DROP TABLE alone, and whose merge gate
// re-plans the test drives one at a time.
type replanCommentScenario struct {
	svc      *api.Service
	h        *Handler
	dbName   string
	target   *sql.DB
	mux      *http.ServeMux
	result   *planFlowResult
	requests *gitHubRequestLog
	deleted  atomic.Int64
	// onRequest, when set, runs before the fake GitHub serves each request.
	onRequest atomic.Pointer[func()]
	// shownComment is the PR's first plan comment.
	shownComment *storage.PlanComment
}

// startReplanCommentScenario seeds the target with `users` and
// `legacy_sessions`, lets configure adjust the server and the fake GitHub, and
// posts the PR's plan comment from a plan command commenter runs.
func startReplanCommentScenario(t *testing.T, dbName, commenter string, configure func(*api.ServerConfig, *http.ServeMux)) *replanCommentScenario {
	t.Helper()
	clearMergeGateRequests(t)
	s := &replanCommentScenario{dbName: dbName, requests: &gitHubRequestLog{}}
	s.svc = setupE2EService(t, dbName)
	resetOwnershipHistory(t, dbName)
	t.Cleanup(func() {
		_ = s.svc.Storage().Locks().ForceRelease(context.WithoutCancel(t.Context()), dbName, "mysql")
	})

	target, err := sql.Open("block-mysql", driftDSN(t, dbName))
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(target) })
	require.NoError(t, target.PingContext(t.Context()), "connect to target")
	s.target = target
	for _, table := range []string{replanCommentUsersSchema, replanCommentLegacySessionsSchema} {
		_, err = target.ExecContext(t.Context(), strings.TrimSuffix(table, ";"))
		require.NoError(t, err, "seed the target")
	}

	s.mux = http.NewServeMux()
	logged := s.requests.wrap(s.mux)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hook := s.onRequest.Load(); hook != nil {
			(*hook)()
		}
		logged.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	s.result = setupFakeGitHubForPlan(t, s.mux, map[string]string{"users.sql": replanCommentUsersSchema},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	s.result.DistinctCommentIDs.Store(true)
	s.mux.HandleFunc("DELETE /repos/octocat/hello-world/issues/comments/{id}", func(w http.ResponseWriter, _ *http.Request) {
		s.deleted.Add(1)
		w.WriteHeader(http.StatusNoContent)
	})
	// The check runs are counted as requests, not inspected.
	go func() {
		for {
			select {
			case <-s.result.checkRuns:
			case <-t.Context().Done():
				return
			}
		}
	}()
	if configure != nil {
		configure(s.svc.Config(), s.mux)
	}
	s.h = newE2EHandler(t, s.svc, client)

	rr := httptest.NewRecorder()
	s.h.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true, userLogin: commenter}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	planned := receiveComment(t, s.result, "the PR's plan comment")
	require.Contains(t, planned, "DROP TABLE `legacy_sessions`", "the PR's plan shows the table its branch drops")
	require.NotContains(t, planned, "DROP COLUMN", "the PR's plan drops no column yet")
	require.Eventually(t, func() bool { return len(s.visible(t)) == 1 }, webhookIntegrationPollDeadline, 50*time.Millisecond,
		"the PR's plan comment is recorded")
	s.shownComment = s.visible(t)[0]
	return s
}

// visible returns the PR's plan comments for the database that are still
// shown.
func (s *replanCommentScenario) visible(t *testing.T) []*storage.PlanComment {
	t.Helper()
	comments, err := s.svc.Storage().PlanComments().ListUnretiredForSlot(t.Context(), "octocat/hello-world", 1, s.dbName, "mysql")
	require.NoError(t, err)
	return comments
}

// drain records the merge gate request an apply on the database leaves and
// drains it, returning the GitHub requests the re-plan sent.
func (s *replanCommentScenario) drain(t *testing.T, applyID int64) []string {
	t.Helper()
	s.requests.take()
	recordRefreshRequest(t, s.svc, &storage.MergeGateRequest{
		ApplyID:         applyID,
		ApplyIdentifier: fmt.Sprintf("apply_mergegate_plan_comment_%d_%d", applyID, time.Now().UnixNano()),
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    s.dbName,
		Repository:      "octocat/hello-world",
		ChangeKey:       "2",
		RequestedBy:     "cli:tester@host",
	})
	s.h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)
	finished, err := s.svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), applyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	require.Equal(t, storage.MergeGateCompleted, finished.State)
	return s.requests.take()
}

// requireNoComment checks that a drain posted, read and retired no comment.
func (s *replanCommentScenario) requireNoComment(t *testing.T, drained []string, deletedBefore int64) {
	t.Helper()
	select {
	case body := <-s.result.comments:
		assert.Failf(t, "unexpected comment", "the re-plan posts no comment, got:\n%s", body)
	default:
	}
	for _, route := range drained {
		assert.NotContains(t, route, "/issues/", "the re-plan reads and writes no PR comment")
	}
	assert.Equal(t, deletedBefore, s.deleted.Load(), "the re-plan retires no comment")
}

// newestPlan returns the newest primary plan stored for the PR's database.
func (s *replanCommentScenario) newestPlan(ctx context.Context, t *testing.T) *storage.Plan {
	t.Helper()
	plans, err := s.svc.Storage().Plans().GetByPR(ctx, "octocat/hello-world", 1)
	require.NoError(t, err)
	var newest *storage.Plan
	for _, plan := range plans {
		if plan.Database == s.dbName && plan.PrimaryPlanIdentifier == "" && (newest == nil || plan.ID > newest.ID) {
			newest = plan
		}
	}
	require.NotNil(t, newest, "a plan is stored for the PR's database")
	return newest
}

// lastShownPlan returns the primary plan of the PR's database whose comment
// began posting last.
func (s *replanCommentScenario) lastShownPlan(ctx context.Context, t *testing.T) *storage.Plan {
	t.Helper()
	plans, err := s.svc.Storage().Plans().GetByPR(ctx, "octocat/hello-world", 1)
	require.NoError(t, err)
	var shown *storage.Plan
	for _, plan := range plans {
		if plan.Database == s.dbName && plan.PrimaryPlanIdentifier == "" && plan.PostingAt != nil && (shown == nil || postedAfter(plan, shown)) {
			shown = plan
		}
	}
	require.NotNil(t, shown, "the PR shows a plan of its database")
	return shown
}

// storeCopy stores a copy of plan under a new identifier, edited by edit, and
// returns its identifier.
func (s *replanCommentScenario) storeCopy(ctx context.Context, t *testing.T, plan *storage.Plan, name string, edit func(*storage.Plan)) string {
	t.Helper()
	copied := *plan
	copied.ID = 0
	copied.PlanIdentifier = fmt.Sprintf("plan_%s_%d", name, time.Now().UnixNano())
	copied.PostingAt, copied.ShownAt = nil, nil
	edit(&copied)
	_, err := s.svc.Storage().Plans().Create(ctx, &copied)
	require.NoError(t, err)
	return copied.PlanIdentifier
}

// replanCommentRequests are the requests a changed re-plan's comment adds to
// an unchanged re-plan's, with no table ownership recorded and PR command
// authorization off: the PR reads that verify the head before the post and
// before the retirement, the post, the retirement of the comment it replaces,
// and the base-branch check every plan comment carries. That check reads the
// base branch's tip and its root tree, compares it with the head, and follows
// the namespace symlinks schema discovery reads: it resolves the schema path
// at the head (one tree per directory level, one here) and lists the schema
// directory at the base tip and at the head.
func replanCommentRequests(retired int64) map[string]int {
	return map[string]int{
		"GET /repos/octocat/hello-world/pulls/1":                                     2,
		"POST /repos/octocat/hello-world/issues/1/comments":                          1,
		fmt.Sprintf("DELETE /repos/octocat/hello-world/issues/comments/%d", retired): 1,
		"GET /repos/octocat/hello-world/git/ref/heads/main":                          1,
		"GET /repos/octocat/hello-world/git/trees/def456":                            1,
		"GET /repos/octocat/hello-world/compare/def456...abc123":                     1,
		"GET /repos/octocat/hello-world/git/trees/abc123":                            1,
		"GET /repos/octocat/hello-world/git/trees/basetree~schema":                   1,
		"GET /repos/octocat/hello-world/git/trees/subtree~schema":                    1,
	}
}

// A PR whose branch drops `legacy_sessions` shows a plan comment with that
// DROP TABLE alone. Another PR's apply then adds two columns to `users`, which
// the first PR's branch does not declare, and the merge gate re-plans the first
// PR against the changed schema. The re-plan now also drops those columns, so
// the PR gets a plan comment showing the DROP COLUMN statements, and saying
// the database changed since the earlier plan, in place of the comment that
// showed only the DROP TABLE, before anyone can apply it. A later apply that
// leaves the re-plan unchanged posts no comment and sends GitHub nothing
// beyond the re-plan's own requests.
//
// The PR's plan comment also posts again when the plan it would be compared
// with began posting and was never recorded as posted, when the PR's last plan
// comment for the environment showed a plan narrowed to one target, and when
// a target that ran its own plan left the rollout. A changed re-plan posts
// nothing when a newer plan of the environment began posting while its comment
// was being built, so the newer comment stays the PR's answer.
func TestE2EMergeGateReplanThatChangesThePlanPostsAPlanComment(t *testing.T) {
	s := startReplanCommentScenario(t, "webhook_mergegate_plan_comment", "", nil)
	ctx := t.Context()

	// An apply that leaves `users` alone re-plans the PR to the DROP TABLE it
	// already shows.
	before := s.drain(t, 91000301)
	s.requireNoComment(t, before, 0)
	assert.Equal(t, s.shownComment.ID, s.visible(t)[0].ID, "the PR keeps the comment that shows its plan")

	// Another PR's apply adds two columns to `users`.
	_, err := s.target.ExecContext(ctx, "ALTER TABLE `users` ADD COLUMN `created_by` bigint unsigned NULL, ADD COLUMN `published_by` bigint unsigned NULL")
	require.NoError(t, err, "apply the other PR's columns")

	changed := s.drain(t, 91000302)
	refreshed := receiveComment(t, s.result, "the re-planned PR's plan comment")
	assert.Contains(t, refreshed, "DROP COLUMN `created_by`", "the refreshed comment shows the columns the re-plan drops")
	assert.Contains(t, refreshed, "DROP COLUMN `published_by`")
	assert.Contains(t, refreshed, "DROP TABLE `legacy_sessions`", "the refreshed comment still shows the table the branch drops")
	assert.Contains(t, refreshed, "schemabot apply -e staging -d "+s.dbName, "the refreshed comment's command names the database it was planned for")
	assert.Contains(t, refreshed, "**The database changed since this PR's plan at ", "the refreshed comment says why it replaces the earlier one")
	assert.Contains(t, refreshed, ", so this plan differs from it**\n- `users` (alter) is new\n", "the refreshed comment names the table whose statements changed")
	check, err := s.svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", "mysql", s.dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	assert.Contains(t, check.ChangeSummary, "re-planned: schema for "+s.dbName+" in staging changed")

	// The refreshed comment replaces the one that showed only the DROP TABLE.
	require.Eventually(t, func() bool {
		comments := s.visible(t)
		return len(comments) == 1 && comments[0].ID != s.shownComment.ID
	}, webhookIntegrationPollDeadline, 50*time.Millisecond, "the refreshed comment is the PR's only visible plan comment")
	assert.Equal(t, int64(1), s.deleted.Load(), "the comment that showed only the DROP TABLE is deleted")
	plans, err := s.svc.Storage().Plans().GetByPR(ctx, "octocat/hello-world", 1)
	require.NoError(t, err)
	var shownReplans int
	for _, plan := range plans {
		if plan.Database == s.dbName && plan.ShownAt != nil && len(plan.FlatDDLChanges()) == 2 {
			shownReplans++
		}
	}
	assert.Equal(t, 1, shownReplans, "the re-plan is recorded as the plan the PR shows")

	// A later apply on the database leaves the re-plan's changes as the PR now
	// shows them.
	after := s.drain(t, 91000303)
	s.requireNoComment(t, after, 1)

	// The first drain also discovered the PR's head for the first time, so the
	// later ones send a subset of its requests. A changed re-plan sends what
	// an unchanged one does, plus its comment's requests.
	assert.Empty(t, requestCountDifference(after, before), "an unchanged re-plan costs no more after a refresh than before it")
	assert.Empty(t, requestCountDifference(after, changed), "a changed re-plan sends every request an unchanged one does")
	assert.Equal(t, replanCommentRequests(s.shownComment.GitHubCommentID), requestCountDifference(changed, after),
		"a changed re-plan adds only its comment's requests")
	t.Logf("GitHub requests: first re-plan %d, unchanged re-plan %d, changed re-plan %d", len(before), len(after), len(changed))

	// The process posting the re-plan's comment stops after recording that it
	// began posting and before recording that it posted. The PR may still show
	// the earlier comment, so the next re-plan posts its comment even though
	// its changes are the same.
	unrecorded := s.lastShownPlan(ctx, t)
	db, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(db) })
	_, err = db.ExecContext(ctx, "UPDATE plans SET shown_at = NULL WHERE plan_identifier = ?", unrecorded.PlanIdentifier)
	require.NoError(t, err)
	s.drain(t, 91000304)
	reposted := receiveComment(t, s.result, "the plan comment posted again in place of one never recorded as posted")
	assert.Contains(t, reposted, "DROP COLUMN `created_by`")
	assert.NotContains(t, reposted, "differs from it", "a comment whose earlier plan is unknown names no difference")
	assert.Equal(t, int64(2), s.deleted.Load(), "the comment whose post was never recorded is retired")

	// The PR's last plan comment for the environment showed a plan narrowed to
	// one target. An unchanged re-plan of the whole rollout posts in its place.
	narrowed := s.storeCopy(ctx, t, s.lastShownPlan(ctx, t), "narrowed", func(p *storage.Plan) { p.NarrowedTo = "default/orders-replica" })
	require.NoError(t, s.svc.Storage().Plans().MarkPosting(ctx, []string{narrowed}))
	require.NoError(t, s.svc.Storage().Plans().MarkShown(ctx, []string{narrowed}))
	s.drain(t, 91000305)
	widened := receiveComment(t, s.result, "the plan comment of every target in place of a narrowed one")
	assert.Contains(t, widened, "covered only target `default/orders-replica`; this plan covers every target**")

	// The plan the PR shows ran on a second target with its own plan, which
	// has since left the rollout. The re-plan's primary statements are the
	// same, and it still posts, naming the target.
	shown := s.lastShownPlan(ctx, t)
	s.storeCopy(ctx, t, shown, "member", func(p *storage.Plan) {
		p.PrimaryPlanIdentifier = shown.PlanIdentifier
		p.Deployment, p.Target = "eu", "orders-eu"
	})
	s.drain(t, 91000306)
	shrunk := receiveComment(t, s.result, "the plan comment of a rollout a target left")
	assert.Contains(t, shrunk, "so this plan differs from it**\n"+
		"- Target `eu`: `legacy_sessions` (drop) is no longer planned\n"+
		"- Target `eu`: `users` (alter) is no longer planned\n")

	// The database now matches the branch, so the re-plan has nothing to
	// apply. Its comment replaces the one showing statements, and is recorded
	// as showing nothing to act on, so a later plan can tell it still matches.
	_, err = s.target.ExecContext(ctx, "DROP TABLE `legacy_sessions`")
	require.NoError(t, err)
	_, err = s.target.ExecContext(ctx, "ALTER TABLE `users` DROP COLUMN `created_by`, DROP COLUMN `published_by`")
	require.NoError(t, err)
	s.drain(t, 91000307)
	settled := receiveComment(t, s.result, "the plan comment of a re-plan with nothing to apply")
	assert.Contains(t, settled, "- `legacy_sessions` (drop) is no longer planned\n- `users` (alter) is no longer planned\n")
	require.Eventually(t, func() bool {
		comments := s.visible(t)
		return len(comments) == 1 && comments[0].UpToDate
	}, webhookIntegrationPollDeadline, 50*time.Millisecond, "the comment of a re-plan with nothing to apply is recorded as up to date")

	// Another apply adds a column, so the next re-plan changes. While its
	// comment is being built, a newer plan of the environment begins posting.
	// The re-plan's comment does not post, so it cannot retire the newer one.
	_, err = s.target.ExecContext(ctx, "ALTER TABLE `users` ADD COLUMN `approved_by` bigint unsigned NULL")
	require.NoError(t, err)
	lastStored := s.newestPlan(ctx, t).ID
	var newer atomic.Pointer[string]
	var once sync.Once
	hook := func() {
		ctx := context.WithoutCancel(ctx)
		plans, err := s.svc.Storage().Plans().GetByPR(ctx, "octocat/hello-world", 1)
		if !assert.NoError(t, err) {
			return
		}
		for _, plan := range plans {
			if plan.Database != s.dbName || plan.PrimaryPlanIdentifier != "" || plan.ID <= lastStored {
				continue
			}
			once.Do(func() {
				replan := *plan
				replan.ID = 0
				replan.PlanIdentifier = fmt.Sprintf("plan_newer_%d", time.Now().UnixNano())
				replan.PostingAt, replan.ShownAt = nil, nil
				_, err := s.svc.Storage().Plans().Create(ctx, &replan)
				if assert.NoError(t, err) && assert.NoError(t, s.svc.Storage().Plans().MarkPosting(ctx, []string{replan.PlanIdentifier})) {
					newer.Store(&replan.PlanIdentifier)
				}
			})
			return
		}
	}
	deletedBefore := s.deleted.Load()
	var logs bytes.Buffer
	logger := s.h.logger
	s.h.logger = slog.New(slog.NewJSONHandler(&logs, nil))
	s.onRequest.Store(&hook)
	fenced := s.drain(t, 91000308)
	s.onRequest.Store(nil)
	s.h.logger = logger
	require.NotNil(t, newer.Load(), "a newer plan began posting during the re-plan")
	s.requireNoComment(t, fenced, deletedBefore)
	assert.Contains(t, logs.String(), "not posting the plan comment: a plan of the environment stored after it has begun posting", "the refusal is logged as the expected outcome")
	assert.NotContains(t, logs.String(), "failed to post plan comment", "a refused claim is not reported as a failed post")
	visible := s.visible(t)
	require.Len(t, visible, 1)
	assert.NotContains(t, fenced, fmt.Sprintf("DELETE /repos/octocat/hello-world/issues/comments/%d", visible[0].GitHubCommentID))
}

// The same changed re-plan, with the costs a deployment adds when it records
// table ownership and turns on PR command authorization. The columns the
// re-plan drops were added by another open PR's apply, so the comment reads
// that PR's state to say it would undo that PR's work. The PR's author is in
// neither configured team, so the comment asks GitHub about each team before
// it says who can apply. A freeze in effect is disclosed from storage, at no
// GitHub cost.
func TestE2EMergeGateReplanCommentCostWithOwnershipAndAuthorization(t *testing.T) {
	dbName := "webhook_mergegate_plan_comment_owned"
	s := startReplanCommentScenario(t, dbName, "octo-admin", func(config *api.ServerConfig, mux *http.ServeMux) {
		config.PRCommandAuthorization.Enabled = true
		config.PRCommandAuthorization.AdminTeams = []string{"octocat/schema-admins"}
		db := config.Databases[dbName]
		db.OperatorTeams = []string{"octocat/orders-operators"}
		config.Databases[dbName] = db
		handleTeamMembers(t, mux, "octocat", "schema-admins", http.StatusOK, "octo-admin")
		handleTeamMembers(t, mux, "octocat", "orders-operators", http.StatusOK, "mona")
		registerOpenPullRequest(mux, 2)
	})

	before := s.drain(t, 91000401)
	s.requireNoComment(t, before, 0)

	// Another open PR applies the two columns, which records it as their owner.
	applyDeclaredSchemaForPullRequest(t, s.svc, dbName, 2, map[string]string{
		"users.sql":           replanCommentUsersWithColumnsSchema,
		"legacy_sessions.sql": replanCommentLegacySessionsSchema,
	})
	clearMergeGateRequests(t)

	// A freeze of the environment starts, which the comment discloses from
	// storage alone. The freeze covers only this test's database and is lifted
	// when the test ends, because the storage is shared with other tests.
	freezeID := engine.NewFreezeID()
	_, err := s.svc.Storage().Freezes().Create(t.Context(), &storage.EnvironmentFreeze{
		Identifier:  freezeID,
		Environment: "staging",
		Databases:   []string{dbName},
		Kind:        storage.FreezeKindOnDemand,
		Running:     storage.FreezeRunningContinue,
		StartsAt:    time.Now().Add(-time.Hour),
		Reason:      "incident 42",
		CreatedBy:   "alice",
		Source:      storage.FreezeSourceManual,
	})
	require.NoError(t, err)
	t.Cleanup(func() {
		_, _ = s.svc.Storage().Freezes().Lift(context.WithoutCancel(t.Context()), freezeID, "alice", "test done")
	})

	changed := s.drain(t, 91000403)
	refreshed := receiveComment(t, s.result, "the re-planned PR's plan comment")
	assert.Contains(t, refreshed, "DROP COLUMN `created_by`")
	assert.Contains(t, refreshed, "`"+freezeID+"`", "the comment discloses the freeze in effect")
	assert.Contains(t, refreshed, "(changed by open PR [#2](https://github.com/octocat/hello-world/pull/2))", "the comment names the PR whose columns it drops")
	assert.Contains(t, refreshed, "`testuser` cannot run `schemabot apply`", "the comment tells the PR author who can apply")

	after := s.drain(t, 91000404)
	s.requireNoComment(t, after, 1)

	want := replanCommentRequests(s.shownComment.GitHubCommentID)
	// The owning PR's state, then, for each configured team, the team and the
	// PR author's membership in it.
	want["GET /repos/octocat/hello-world/pulls/2"] = 1
	for _, team := range []string{"orders-operators", "schema-admins"} {
		want["GET /orgs/octocat/teams/"+team] = 1
		want["GET /orgs/octocat/teams/"+team+"/memberships/testuser"] = 1
	}
	assert.Equal(t, want, requestCountDifference(changed, after), "a changed re-plan adds its comment's requests")
	t.Logf("GitHub requests: unchanged re-plan %d, changed re-plan %d", len(after), len(changed))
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
