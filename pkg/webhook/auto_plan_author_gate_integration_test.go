//go:build integration

package webhook

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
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

	pending, err := f.svc.Storage().Checks().Get(t.Context(), repo, 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, pending, "the skipped database must have stored check state")
	assert.Equal(t, "abc123", pending.HeadSHA)
	assert.Equal(t, checkStatusCompleted, pending.Status)
	assert.Equal(t, checkConclusionActionRequired, pending.Conclusion)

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

	req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true}, nil)
	planned := httptest.NewRecorder()
	f.h.ServeHTTP(planned, req)
	require.Equal(t, http.StatusOK, planned.Code)

	deadline := time.After(webhookIntegrationPollDeadline)
	for {
		select {
		case run := <-f.result.checkRuns:
			if run.Name == aggregateCheckName && run.Conclusion == checkConclusionSuccess {
				return
			}
		case <-deadline:
			require.FailNow(t, "timed out waiting for the commented plan to pass the aggregate check")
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
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_fork_gate"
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

	applyIdentifier := fmt.Sprintf("apply_mergegate_fork_gate_%d", time.Now().UnixNano())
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
