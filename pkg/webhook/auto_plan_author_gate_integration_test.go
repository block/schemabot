//go:build integration

package webhook

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// A PR from a fork whose author is not an owner, member, or collaborator is
// not planned automatically, even though its schema already matches the live
// database and a plan would pass. Its check fails and says how to start a plan,
// the database's stored check state is left pending so a later fold cannot
// pass the check either, and a plan someone comments then replaces that state
// and passes the check.
func TestE2EAutoPlanHoldsTheGateForAForkPRFromAnOutsideAuthor(t *testing.T) {
	const repo = "octocat/hello-world"
	dbName := "webhook_autoplan_fork_outsider"
	f := setupForkAutoPlan(t, dbName, "CONTRIBUTOR")

	rr := servePROpened(t, f.h)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	held := nextAggregateCheckRun(t, f.result.checkRuns)
	assert.Equal(t, checkStatusCompleted, held.Status)
	assert.Equal(t, checkConclusionFailure, held.Conclusion)
	require.NotNil(t, held.Output)
	assert.Equal(t, untrustedAuthorAutoPlanTitle, held.Output.Title)
	assert.Equal(t, untrustedAuthorAutoPlanMessage, held.Output.Summary)
	assert.Equal(t, templates.RenderAutoPlanNotRunForFork(templates.ForkPRData{Author: "testuser", HeadRepo: "stranger/hello-world"}),
		nextCommentContaining(t, f.result.comments, "Plan Not Generated"))

	pending, err := f.svc.Storage().Checks().Get(t.Context(), repo, 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, pending, "the skipped database must have stored check state")
	assert.Equal(t, "abc123", pending.HeadSHA)
	assert.Equal(t, checkStatusCompleted, pending.Status)
	assert.Equal(t, checkConclusionActionRequired, pending.Conclusion)
	assert.Equal(t, untrustedForkPendingSummary, pending.ChangeSummary)

	plans, err := f.svc.Storage().Plans().GetByPR(t.Context(), repo, 1)
	require.NoError(t, err)
	for _, plan := range plans {
		assert.NotEqual(t, dbName, plan.Database, "a skipped auto-plan must not plan the database")
	}

	// A fold from stored check state, whatever starts it, stays blocked.
	stored, err := f.svc.Storage().Checks().GetByPR(t.Context(), repo, 1)
	require.NoError(t, err)
	var perDatabase []*storage.Check
	for _, check := range stored {
		if check.Environment != aggregateSentinel {
			perDatabase = append(perDatabase, check)
		}
	}
	require.NotEmpty(t, perDatabase)
	conclusion, _ := computeAggregate(perDatabase, nil)
	assert.NotEqual(t, checkConclusionSuccess, conclusion, "a fold over the pending state must not pass")

	// A redelivery of the PR event finds every database already held and
	// posts no second comment.
	client, err := f.h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	_, err = f.h.dispatchAutoPlanForPR(t.Context(), client, repo, 1, "abc123", 12345, "pull_request", "opened", "", "delivery-redelivered", autoPlanOptions{})
	require.NoError(t, err)
	nextAggregateCheckRun(t, f.result.checkRuns)
	assertNoCommentContaining(t, f.result.comments, "Plan Not Generated")

	req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true, userLogin: "maintainer"}, nil)
	planned := httptest.NewRecorder()
	f.h.ServeHTTP(planned, req)
	require.Equal(t, http.StatusOK, planned.Code)

	waitForPassingAggregate(t, f.result.checkRuns)

	// A late redelivery of the PR event for the same commit finds the plan's
	// result and leaves it standing.
	dispatch, err := f.h.dispatchAutoPlanForPR(t.Context(), client, repo, 1, "abc123", 12345, "pull_request", "opened", "", "delivery-late", autoPlanOptions{})
	require.NoError(t, err)
	assert.Equal(t, "skipped: PR author is not trusted to auto-plan", dispatch.message)
	result, err := f.svc.Storage().Checks().Get(t.Context(), repo, 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, "abc123", result.HeadSHA)
	assert.Equal(t, checkConclusionSuccess, result.Conclusion, "a redelivered event must not take back a requested plan's result")
	assert.NotEqual(t, storage.PlanPendingSummary, result.ChangeSummary)
	waitForPassingAggregate(t, f.result.checkRuns)

	// The merge gate then blocks the plan's result because another PR changed
	// the live schema, and its Check Run update fails. The catch-up delivery
	// it queues for this head publishes the stored block.
	blocked := *result
	blocked.Conclusion = checkConclusionActionRequired
	blocked.BlockingReason = untrustedForkReplanDeferredBlock.blockingReason
	blocked.ErrorMessage = untrustedForkReplanDeferredBlock.message
	require.NoError(t, f.svc.Storage().Checks().Upsert(t.Context(), &blocked))
	_, err = f.h.dispatchAutoPlanForPR(t.Context(), client, repo, 1, "abc123", 12345, "pull_request", "synchronize", "", "delivery-merge-gate-catch-up", autoPlanOptions{})
	require.NoError(t, err)
	caughtUp := nextAggregateCheckRun(t, f.result.checkRuns)
	assert.Equal(t, checkStatusCompleted, caughtUp.Status)
	assert.NotEqual(t, checkConclusionSuccess, caughtUp.Conclusion, "the catch-up delivery must publish the merge gate's block")
	assertNoCommentContaining(t, f.result.comments, "Plan Not Generated")
}

// A fork PR delivery that stores its pending check state but cannot post the
// failing Check Run is retried. The retry posts the Check Run and the Plan
// Not Generated comment, and a later re-run for the same commit posts neither
// a second comment nor anything that passes.
func TestE2EAutoPlanHoldRetryAfterAFailedCheckRunPostsOneComment(t *testing.T) {
	const repo = "octocat/hello-world"
	dbName := "webhook_autoplan_fork_check_retry"
	f := setupForkAutoPlan(t, dbName, "NONE")
	client, err := f.h.clientForRepo(repo, 12345)
	require.NoError(t, err)

	f.result.FailCheckRunWrites.Store(true)
	_, err = f.h.dispatchAutoPlanForPR(t.Context(), client, repo, 1, "abc123", 12345, "pull_request", "opened", "", "delivery-first", autoPlanOptions{})
	require.Error(t, err, "a delivery that could not post its failing Check Run must be retried")
	assertNoCommentContaining(t, f.result.comments, "Plan Not Generated")

	f.result.FailCheckRunWrites.Store(false)
	_, err = f.h.dispatchAutoPlanForPR(t.Context(), client, repo, 1, "abc123", 12345, "pull_request", "opened", "", "delivery-first", autoPlanOptions{})
	require.NoError(t, err)
	held := nextAggregateCheckRun(t, f.result.checkRuns)
	assert.Equal(t, checkConclusionFailure, held.Conclusion)
	nextCommentContaining(t, f.result.comments, "Plan Not Generated")

	_, err = f.h.dispatchAutoPlanForPR(t.Context(), client, repo, 1, "abc123", 12345, "check_run", "rerequested", "", "delivery-rerun", autoPlanOptions{})
	require.NoError(t, err)
	assert.Equal(t, checkConclusionFailure, nextAggregateCheckRun(t, f.result.checkRuns).Conclusion)
	assertNoCommentContaining(t, f.result.comments, "Plan Not Generated")
}

// A fork PR whose database row already blocks from an earlier commit, here a
// requested plan that failed, gets a new commit. The new commit's first
// delivery posts the Plan Not Generated comment, and its re-runs do not post
// it again. The failed plan's row is left as it is.
func TestE2EAutoPlanHoldPostsOneCommentPerCommitOverAnEarlierBlock(t *testing.T) {
	const repo = "octocat/hello-world"
	dbName := "webhook_autoplan_fork_earlier_block"
	f := setupForkAutoPlan(t, dbName, "NONE")
	client, err := f.h.clientForRepo(repo, 12345)
	require.NoError(t, err)

	require.NoError(t, f.svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
		Repository: repo, PullRequest: 1, HeadSHA: "abc123", Environment: "staging",
		DatabaseType: "mysql", DatabaseName: dbName, HasChanges: true,
		Status: checkStatusCompleted, Conclusion: checkConclusionFailure, ChangeSummary: "plan failed",
	}))

	const newHead = "fed456"
	f.result.MovedHeadSHA.Store(new(newHead))
	registerFreshBaseComparison(t, f.mux, newHead)
	for i, delivery := range []string{"delivery-push", "delivery-rerun", "delivery-backfill"} {
		_, err = f.h.dispatchAutoPlanForPR(t.Context(), client, repo, 1, newHead, 12345, "pull_request", "opened", "", delivery, autoPlanOptions{})
		require.NoError(t, err)
		assert.Equal(t, checkConclusionFailure, nextAggregateCheckRun(t, f.result.checkRuns).Conclusion)
		if i == 0 {
			nextCommentContaining(t, f.result.comments, "Plan Not Generated")
		} else {
			assertNoCommentContaining(t, f.result.comments, "Plan Not Generated")
		}
	}

	row, err := f.svc.Storage().Checks().Get(t.Context(), repo, 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, "abc123", row.HeadSHA, "a row that already blocks keeps its head")
	assert.Equal(t, checkConclusionFailure, row.Conclusion)
}

// An apply comment on a PR from a fork whose author is not an owner, member,
// or collaborator is refused before anything is planned or locked. The
// refusal says applies run only on a branch of the repository, names the
// fork and its author, and says how to apply the change.
func TestE2EApplyRefusesAForkPRFromAnOutsideAuthor(t *testing.T) {
	dbName := "webhook_apply_fork_outsider"
	f := setupForkAutoPlan(t, dbName, "CONTRIBUTOR")

	req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot apply -e staging", isPR: true}, nil)
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	refusal := nextCommentContaining(t, f.result.comments, "Apply Blocked")
	assert.Contains(t, refusal, "## ⛔ Apply Blocked: PR Is From a Fork — Staging")
	assert.Contains(t, refusal, "Applies run only on a branch of this repository, or on a fork whose author is an owner, member, or collaborator.")
	assert.Contains(t, refusal, "This PR comes from the fork `stranger/hello-world`, and @testuser is not an owner, member, or collaborator of this repository.")
	assert.Contains(t, refusal, "Push this change to a branch of this repository, open a PR from that branch, and apply from there.")

	lock, err := f.svc.Storage().Locks().Get(t.Context(), dbName, "mysql")
	require.NoError(t, err)
	assert.Nil(t, lock, "a refused apply must not lock the database")
	plans, err := f.svc.Storage().Plans().GetByPR(t.Context(), "octocat/hello-world", 1)
	require.NoError(t, err)
	for _, plan := range plans {
		assert.NotEqual(t, dbName, plan.Database, "a refused apply must not plan the database")
	}
}

// A plan comment on a PR from a fork by an outside author runs only when an
// owner, member, or collaborator posts it. The author's own plan comment is
// refused, with a comment that says who can plan the PR, and nothing is
// planned. A member's plan comment on the same PR plans it.
func TestE2EPlanCommandOnAForkPRRequiresATrustedCommenter(t *testing.T) {
	const repo = "octocat/hello-world"
	dbName := "webhook_plan_fork_commenter"
	f := setupForkAutoPlan(t, dbName, "CONTRIBUTOR")

	req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true, authorAssociation: "CONTRIBUTOR"}, nil)
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	refusal := nextCommentContaining(t, f.result.comments, "Plan Blocked")
	assert.Contains(t, refusal, "## ⛔ Plan Blocked: PR Is From a Fork — Staging")
	assert.Contains(t, refusal, "This PR comes from the fork `stranger/hello-world`, and @testuser is not an owner, member, or collaborator of this repository.")
	assert.Contains(t, refusal, "On such a PR, a plan runs only when an owner, member, or collaborator comments `schemabot plan`.")
	plans, err := f.svc.Storage().Plans().GetByPR(t.Context(), repo, 1)
	require.NoError(t, err)
	for _, plan := range plans {
		assert.NotEqual(t, dbName, plan.Database, "a refused plan must not plan the database")
	}

	req = buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true, userLogin: "maintainer", authorAssociation: "MEMBER", commentID: 43}, nil)
	rr = httptest.NewRecorder()
	f.h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	waitForPassingAggregate(t, f.result.checkRuns)
}

// With staging and production checks, a member plans only staging on a fork
// PR from an outside author. A redelivery of the PR event for the same commit
// holds production alone, and staging's aggregate keeps the plan's result.
func TestE2EAutoPlanHoldLeavesAPlannedEnvironmentStanding(t *testing.T) {
	const repo = "octocat/hello-world"
	dbName := "webhook_autoplan_fork_partial"
	svc := setupE2EServiceMultiEnv(t, dbName)
	svc.Config().AllowedEnvironments = []string{"staging", "production"}
	mux, client := newFakeGitHub(t)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": usersTableDDL + ";"}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	result.ForkAuthorAssociation.Store(new("CONTRIBUTOR"))
	h := newE2EHandler(t, svc, client)
	drainWebhookWorkOnCleanup(t, h)

	servePROpened(t, h)
	collectAggregateConclusion(t, result.checkRuns, "SchemaBot (production)", checkConclusionFailure)
	nextCommentContaining(t, result.comments, "Plan Not Generated")

	req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true, userLogin: "maintainer", authorAssociation: "MEMBER"}, nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)
	collectAggregateConclusion(t, result.checkRuns, "SchemaBot (staging)", checkConclusionActionRequired)
	ctx, cancel := context.WithTimeout(t.Context(), webhookIntegrationCheckRunDeadline)
	defer cancel()
	h.DrainInProcessWebhookWork(ctx)
	require.NoError(t, ctx.Err())
	staging, err := svc.Storage().Checks().Get(t.Context(), repo, 1, "staging", aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, staging)
	require.Equal(t, checkConclusionActionRequired, staging.Conclusion)

	ghClient, err := h.clientForRepo(repo, 12345)
	require.NoError(t, err)
	_, err = h.dispatchAutoPlanForPR(t.Context(), ghClient, repo, 1, "abc123", 12345, "pull_request", "opened", "", "delivery-redelivered", autoPlanOptions{})
	require.NoError(t, err)
	collectAggregateConclusion(t, result.checkRuns, "SchemaBot (production)", checkConclusionFailure)

	after, err := svc.Storage().Checks().Get(t.Context(), repo, 1, "staging", aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, after)
	assert.Equal(t, staging.Conclusion, after.Conclusion, "the hold must not fail an environment a requested plan covers")
	assert.Equal(t, staging.CheckRunID, after.CheckRunID)
	assert.Equal(t, staging.ChangeSummary, after.ChangeSummary)
	production, err := svc.Storage().Checks().Get(t.Context(), repo, 1, "production", aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, production)
	assert.Equal(t, checkConclusionFailure, production.Conclusion)
}

// assertNoCommentContaining fails the test when a PR comment containing want
// is already queued.
func assertNoCommentContaining(t *testing.T, comments <-chan string, want string) {
	t.Helper()
	for {
		select {
		case comment := <-comments:
			assert.NotContains(t, comment, want)
		default:
			return
		}
	}
}

// waitForPassingAggregate waits for a passing aggregate Check Run.
func waitForPassingAggregate(t *testing.T, checkRuns <-chan checkRunCapture) {
	t.Helper()
	deadline := time.After(webhookIntegrationPollDeadline)
	for {
		select {
		case run := <-checkRuns:
			if run.Name == aggregateCheckName && run.Conclusion == checkConclusionSuccess {
				return
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for a passing aggregate check")
		}
	}
}

// nextCommentContaining returns the next PR comment posted that contains
// want, skipping others, and fails the test when none arrives in time.
func nextCommentContaining(t *testing.T, comments <-chan string, want string) string {
	t.Helper()
	deadline := time.After(webhookIntegrationPollDeadline)
	for {
		select {
		case body := <-comments:
			if strings.Contains(body, want) {
				return body
			}
		case <-deadline:
			require.FailNowf(t, "timed out waiting for a PR comment", "want a comment containing %q", want)
			return ""
		}
	}
}

// A PR from a fork whose author is a member of the organization is planned
// automatically, as a PR from a branch of the repository is.
func TestE2EAutoPlanPlansAForkPRFromAMember(t *testing.T) {
	dbName := "webhook_autoplan_fork_member"
	f := setupAutoPlanCommentFixture(t, dbName, false)
	f.result.ForkAuthorAssociation.Store(new("MEMBER"))

	rr := servePROpened(t, f.h)
	assert.Contains(t, rr.Body.String(), "auto-plan started")

	select {
	case body := <-f.result.comments:
		assert.Contains(t, body, "## Schema Change Plan")
		assert.Contains(t, body, "CREATE TABLE")
		assert.Contains(t, body, dbName)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the member's fork PR to be planned")
	}

	run := nextAggregateCheckRun(t, f.result.checkRuns)
	assert.Equal(t, checkConclusionActionRequired, run.Conclusion)
}

// nextAggregateCheckRun returns the next aggregate Check Run posted, skipping
// per-database runs, and fails the test when none arrives in time.
func nextAggregateCheckRun(t *testing.T, checkRuns <-chan checkRunCapture) checkRunCapture {
	t.Helper()
	deadline := time.After(webhookIntegrationPollDeadline)
	for {
		select {
		case run := <-checkRuns:
			if run.Name == aggregateCheckName {
				return run
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for the aggregate check run")
			return checkRunCapture{}
		}
	}
}

// An apply on another PR changes a database's live schema while a PR from a
// fork by an outside author holds a plan for it. The merge gate re-plans
// sibling PRs against the new schema, but not this one: SchemaBot does not plan
// such a PR on its own. Its check blocks instead, naming `schemabot plan` as the
// way out, so it never passes on a plan of a schema that no longer exists.
func TestE2EMergeGateBlocksAForkPRFromAnOutsideAuthorInsteadOfReplanning(t *testing.T) {
	dbName := "webhook_mergegate_fork_gate"
	svc, h, gateReq, _ := setupMergeGateForkSibling(t, dbName)
	applyIdentifier := gateReq.ApplyIdentifier

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	blocked, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, blocked)
	assert.Equal(t, checkStatusCompleted, blocked.Status)
	assert.Equal(t, checkConclusionActionRequired, blocked.Conclusion)
	assert.Equal(t, untrustedForkReplanDeferredBlock.blockingReason, blocked.BlockingReason)
	assert.Equal(t, untrustedForkReplanDeferredBlock.message, blocked.ErrorMessage)
	assert.Contains(t, blocked.ChangeSummary, "Comment schemabot plan to re-plan")
	assert.Contains(t, blocked.ChangeSummary, applyIdentifier)
	assert.NotContains(t, blocked.ChangeSummary, "re-planned:", "the merge gate must not re-plan a PR from an outside author")

	finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), gateReq.ApplyID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)

	// A maintainer's plan, read against the new live schema, releases the block.
	req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true}, nil)
	planned := httptest.NewRecorder()
	h.ServeHTTP(planned, req)
	require.Equal(t, http.StatusOK, planned.Code)
	require.Eventually(t, func() bool {
		replanned, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
		return err == nil && replanned != nil && replanned.BlockingReason == ""
	}, webhookIntegrationPollDeadline, 100*time.Millisecond, "a commented plan must release the merge gate's block")
}

// A PR from a fork by an outside author that falls past the merge gate's
// re-plan cap is blocked like any sibling past the cap, but its check names
// `schemabot plan` rather than re-running the check, since a re-run would not
// plan it either.
func TestE2EMergeGateBlocksAForkPRPastTheReplanCapWithThePlanCommand(t *testing.T) {
	dbName := "webhook_mergegate_fork_overcap"
	svc, h, gateReq, _ := setupMergeGateForkSibling(t, dbName)

	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	require.NoError(t, h.refreshPRPlanForTarget(t.Context(), gateReq, check, false, false, nil))

	blocked, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, blocked)
	assert.Equal(t, untrustedForkReplanDeferredBlock.blockingReason, blocked.BlockingReason)
	assert.Equal(t, untrustedForkReplanDeferredBlock.message, blocked.ErrorMessage)
	assert.Contains(t, blocked.ChangeSummary, "Comment schemabot plan to re-plan")
	assert.NotContains(t, blocked.ChangeSummary, "Re-run this check")
}

// The merge gate blocks a sibling PR past its re-plan cap and cannot read the
// PR's author. It stores the block with the plan comment wording, which holds
// whoever opened the PR, rather than telling a fork PR to re-run a check that
// would not re-plan it, and queues the Check Run update it could not make.
func TestE2EMergeGateBlocksPastTheReplanCapWithThePlanCommandWhenTheAuthorCannotBeRead(t *testing.T) {
	dbName := "webhook_mergegate_author_unread"
	svc, h, gateReq, github := setupMergeGateForkSibling(t, dbName)

	check, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, check)
	github.FailPRReadsAfterFirstFetch.Store(true)
	err = h.refreshPRPlanForTarget(t.Context(), gateReq, check, false, false, nil)
	require.ErrorIs(t, err, errCheckRunCatchUpQueued, "the stored block stands and its Check Run update is queued")

	blocked, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, blocked)
	assert.Equal(t, untrustedForkReplanDeferredBlock.blockingReason, blocked.BlockingReason)
	assert.Equal(t, untrustedForkReplanDeferredBlock.message, blocked.ErrorMessage)
	assert.NotContains(t, blocked.ChangeSummary, "Re-run this check")
}

// setupMergeGateForkSibling serves PR #1 as a PR from a fork by an outside
// author that holds a plan for dbName, and records a merge gate request for an
// apply on another PR that changed the database's live schema.
func setupMergeGateForkSibling(t *testing.T, dbName string) (*api.Service, *Handler, *storage.MergeGateRequest, *planFlowResult) {
	t.Helper()
	clearMergeGateRequests(t)
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := newFakeGitHubClient(t, server.URL)

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	result.ForkAuthorAssociation.Store(new("CONTRIBUTOR"))

	seedRefreshTargetCheck(t, svc, 1, "staging", dbName,
		checkStatusCompleted, checkConclusionActionRequired, "1 table created")
	h := newE2EHandler(t, svc, client)

	applyIdentifier := fmt.Sprintf("apply_%s_%d", dbName, time.Now().UnixNano())
	gateReq := recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         91000101,
		ApplyIdentifier: applyIdentifier,
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		Repository:      "octocat/hello-world",
		ChangeKey:       "2",
		RequestedBy:     "cli:tester@host",
	})
	return svc, h, gateReq, result
}

// setupForkAutoPlan serves PR #1 as a PR from the fork stranger/hello-world
// whose author has the given association, with schema files that already
// match the live database. The handler names its App, so a later plan can
// update the aggregate Check Run an earlier one created.
func setupForkAutoPlan(t *testing.T, dbName, association string) *autoPlanCommentFixture {
	t.Helper()
	svc := setupE2EService(t, dbName)
	preCreateUsersTable(t, dbName)
	mux, client := newFakeGitHub(t)
	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": usersTableDDL + ";"}, schemabotConfig, dbName)
	result.ForkAuthorAssociation.Store(new(association))
	h := newE2EHandler(t, svc, client)
	return &autoPlanCommentFixture{svc: svc, mux: mux, result: result, h: h, upToDate: true}
}
