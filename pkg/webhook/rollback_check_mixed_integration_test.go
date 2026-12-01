//go:build integration

// An environment-wide plan comment settles the stored checks of databases the
// pull request no longer plans, the way a push does, so the plan a
// rolled-back check names clears it when other databases still change.

package webhook

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/checkstate"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// mixedRollbackFixture is a pull request that changed databases A and B and
// rolled A back: A's schema files are gone from the pull request, B's remain.
type mixedRollbackFixture struct {
	svc       *api.Service
	databaseA string
	databaseB string
	handler   *Handler
	comments  chan string
}

func newMixedRollbackFixture(t *testing.T, name string) *mixedRollbackFixture {
	t.Helper()
	f := &mixedRollbackFixture{databaseA: name + "_a", databaseB: name + "_b"}
	f.svc = setupE2EService(t, f.databaseB)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	baseURL, err := url.Parse(server.URL + "/")
	require.NoError(t, err)
	client.BaseURL = baseURL
	result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": ownershipUsersSchema}, "database: "+f.databaseB+"\ntype: mysql\n", f.databaseB)
	f.comments = result.comments
	f.handler = newE2EHandler(t, f.svc, client)
	return f
}

// storeRolledBackA stores A's check as a rollback left it: blocked as action
// required with no apply owning it.
func (f *mixedRollbackFixture) storeRolledBackA(t *testing.T) {
	t.Helper()
	require.NoError(t, f.svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
		Repository:     cancelledCheckRepo,
		PullRequest:    cancelledCheckPR,
		HeadSHA:        "oldsha111",
		Environment:    cancelledCheckEnv,
		DatabaseType:   storage.DatabaseTypeMySQL,
		DatabaseName:   f.databaseA,
		CheckRunID:     100,
		HasChanges:     true,
		Status:         checkStatusCompleted,
		Conclusion:     checkConclusionActionRequired,
		BlockingReason: rollbackCompletedBlock.blockingReason,
		ErrorMessage:   rollbackCompletedBlock.message,
	}))
}

// comment posts a PR comment and returns the plan comment it produces.
func (f *mixedRollbackFixture) comment(t *testing.T, comment string) string {
	t.Helper()
	rr := httptest.NewRecorder()
	f.handler.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: comment, isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)
	select {
	case body := <-f.comments:
		return body
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the plan comment")
		return ""
	}
}

func (f *mixedRollbackFixture) check(t *testing.T, database string) *storage.Check {
	t.Helper()
	return loadCancelledCheck(t, f.svc, database)
}

// A rolled-back database A leaves the pull request while database B still
// changes schema. The plan the check names, `schemabot plan -e staging`, plans
// B and settles A's row as a push would: A passes, B stays action required
// until it is applied, and the aggregate reflects B only.
func TestE2EEnvironmentPlanSettlesRolledBackDatabaseThePullRequestNoLongerPlans(t *testing.T) {
	f := newMixedRollbackFixture(t, "webhook_mixed_settle")
	f.storeRolledBackA(t)

	shown := checkstate.Diagnose(f.check(t, f.databaseA), "abc123", nil, "", "")
	command := checkstate.PlanEnvironmentCommand(cancelledCheckEnv, "")
	require.Contains(t, shown.Remedy, "`"+command+"`")

	body := f.comment(t, command)
	assert.Contains(t, body, "`"+f.databaseB+"`")
	assert.Contains(t, body, "1** table to create")

	a := f.check(t, f.databaseA)
	assert.Equal(t, checkConclusionSuccess, a.Conclusion, "A's rolled-back row settles once the pull request no longer plans A")
	assert.Equal(t, "abc123", a.HeadSHA)
	assert.Empty(t, a.BlockingReason)
	assert.Zero(t, a.ApplyID)
	assert.False(t, a.HasChanges)

	b := f.check(t, f.databaseB)
	assert.Equal(t, "abc123", b.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, b.Conclusion, "B's plan is pending apply")
	assert.True(t, b.HasChanges)

	aggregate, err := f.svc.Storage().Checks().Get(t.Context(), cancelledCheckRepo, cancelledCheckPR, aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, aggregate)
	assert.NotEqual(t, checkConclusionSuccess, aggregate.Conclusion, "B's pending change still holds the aggregate")
	assert.NotContains(t, aggregate.ErrorMessage, f.databaseA)
}

// With B already matching the target, the settled A row leaves nothing
// blocking, so the aggregate passes.
func TestE2EEnvironmentPlanWithCleanDatabaseLeavesAggregatePassing(t *testing.T) {
	f := newMixedRollbackFixture(t, "webhook_mixed_clean")
	resetOwnershipHistory(t, f.databaseB)
	applyDeclaredSchemaForPullRequest(t, f.svc, f.databaseB, 2, map[string]string{"users.sql": ownershipUsersSchema})
	f.storeRolledBackA(t)

	body := f.comment(t, checkstate.PlanEnvironmentCommand(cancelledCheckEnv, ""))
	assert.Contains(t, body, "No schema changes detected")

	a := f.check(t, f.databaseA)
	assert.Equal(t, checkConclusionSuccess, a.Conclusion)
	assert.Empty(t, a.BlockingReason)
	b := f.check(t, f.databaseB)
	assert.Equal(t, checkConclusionSuccess, b.Conclusion)
	aggregate := waitForStoredAggregate(t, f.svc, cancelledCheckRepo, cancelledCheckPR, checkStatusCompleted, checkConclusionSuccess)
	assert.Equal(t, "abc123", aggregate.HeadSHA)
}

// The settle rules are a push's: a row an apply still owns is never settled by
// a plan comment. A's row stays blocked, with the reason a removed schema after
// a started apply carries, while B is planned.
func TestE2EEnvironmentPlanKeepsBlockingARowAnApplyStillOwns(t *testing.T) {
	for _, tc := range []struct {
		name       string
		applyState string
		status     string
		conclusion string
	}{
		{name: "apply still running", applyState: state.Apply.Running, status: checkStatusInProgress},
		{name: "apply failed", applyState: state.Apply.Failed, status: checkStatusCompleted, conclusion: checkConclusionFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newMixedRollbackFixture(t, "webhook_mixed_owned_"+tc.applyState)
			applyID, err := f.svc.Storage().Applies().Create(t.Context(), &storage.Apply{
				ApplyIdentifier: "apply-mixed-owned",
				Database:        f.databaseA,
				DatabaseType:    storage.DatabaseTypeMySQL,
				Environment:     cancelledCheckEnv,
				Repository:      cancelledCheckRepo,
				PullRequest:     cancelledCheckPR,
				State:           tc.applyState,
				Engine:          storage.EngineSpirit,
			})
			require.NoError(t, err)
			require.NoError(t, f.svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
				Repository:   cancelledCheckRepo,
				PullRequest:  cancelledCheckPR,
				HeadSHA:      "oldsha111",
				Environment:  cancelledCheckEnv,
				DatabaseType: storage.DatabaseTypeMySQL,
				DatabaseName: f.databaseA,
				CheckRunID:   100,
				ApplyID:      applyID,
				HasChanges:   true,
				Status:       tc.status,
				Conclusion:   tc.conclusion,
			}))

			_ = f.comment(t, checkstate.PlanEnvironmentCommand(cancelledCheckEnv, ""))

			a := f.check(t, f.databaseA)
			assert.NotEqual(t, checkConclusionSuccess, a.Conclusion, "a started apply keeps the row blocking")
			assert.Equal(t, applyID, a.ApplyID, "the apply still owns the row")
			assert.Equal(t, schemaRemovedAfterApplyBlock.blockingReason, a.BlockingReason)
			assert.Equal(t, checkstate.ReasonReconciliationOwed, checkstate.Diagnose(a, "abc123", nil, "", "").Reason)
		})
	}
}

// A plan scoped to one database speaks for that database only, so it leaves
// the rows of other databases as they were.
func TestE2EDatabaseScopedPlanLeavesOtherDatabasesRowsAlone(t *testing.T) {
	f := newMixedRollbackFixture(t, "webhook_mixed_scoped")
	f.storeRolledBackA(t)

	_ = f.comment(t, "schemabot plan -e staging -d "+f.databaseB)

	a := f.check(t, f.databaseA)
	assert.Equal(t, "oldsha111", a.HeadSHA)
	assert.Equal(t, checkConclusionActionRequired, a.Conclusion)
	assert.Equal(t, rollbackCompletedBlock.blockingReason, a.BlockingReason)
}
