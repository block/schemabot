//go:build integration

// Plan paths that store blocking check state and then fold the aggregate Check
// Run. When that fold fails, the Check Run on the head can still show an earlier
// pass, so the plan queues a durable re-plan of the head.

package webhook

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// A PR head holds a passing aggregate Check Run and a stored passing row for
// the target. The target's schema has since drifted, so an operator's manual
// plan finds changes and stores a blocking row. GitHub then refuses the PR read
// the aggregate fold uses to verify the head, so the Check Run is never turned
// blocking, and this deployment has no scoped aggregate or leader to arm an
// in-memory re-fold. The plan queues a durable re-plan of the head, and
// processing it once GitHub answers leaves the Check Run blocking instead of
// passing over blocking stored check state (MG-1, MG-10).
func TestE2EManualPlanQueuesCatchUpWhenAggregateFoldFails(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_plan_fold_catchup", "webhook_plan_fold_catchup")

	installClient, err := m.handler.clientForRepo("octocat/hello-world", 1)
	require.NoError(t, err)
	m.handler.updateAggregateCheck(t.Context(), installClient, "octocat/hello-world", 1, m.seeded.HeadSHA)
	passing := awaitCompletedAggregateCheckRun(t, m.github)
	require.Equal(t, checkConclusionSuccess, passing.Conclusion, "the head starts on a passing aggregate Check Run")

	var githubRecovered atomic.Bool
	storedPlanBlocks := func() bool {
		if githubRecovered.Load() {
			return false
		}
		row, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
		return err == nil && row != nil && row.Conclusion == checkConclusionActionRequired
	}
	m.github.FailPRReadsWhile.Store(&storedPlanBlocks)

	req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan", isPR: true}, nil)
	rr := httptest.NewRecorder()
	m.handler.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	guid := synthesizedDeliveryGUID("octocat/hello-world", 1, m.seeded.HeadSHA, planFoldCatchUpIdentity(planFoldPathPlanFailures))
	var queued *storage.WebhookEvent
	require.Eventually(t, func() bool {
		queued, err = m.svc.Storage().WebhookEvents().GetByDeliveryID(t.Context(), storage.ProviderGitHub, guid)
		return err == nil && queued != nil
	}, webhookIntegrationPollDeadline, 50*time.Millisecond, "a durable re-plan of the head is queued")
	assert.Equal(t, "pull_request", queued.Event)
	assert.Equal(t, 1, queued.PullRequest)
	assert.Equal(t, m.seeded.HeadSHA, queued.HeadSHA)
	assert.NotEmpty(t, queued.TenantID)

	stored, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
	require.NoError(t, err)
	require.NotNil(t, stored)
	assert.Equal(t, checkConclusionActionRequired, stored.Conclusion, "the plan stored blocking check state")
	assert.Empty(t, m.github.checkRuns, "the failed fold left the Check Run on its earlier pass")

	githubRecovered.Store(true)
	retry, err := m.handler.processDurableWebhookEvent(t.Context(), queued)
	require.NoError(t, err)
	assert.False(t, retry)

	caughtUp := awaitCompletedAggregateCheckRun(t, m.github)
	assert.Equal(t, checkConclusionActionRequired, caughtUp.Conclusion, "the Check Run blocks once the head is re-planned")
}
