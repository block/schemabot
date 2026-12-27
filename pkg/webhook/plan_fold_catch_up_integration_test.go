//go:build integration

// Plan paths that store blocking check state and then fold the aggregate Check
// Run. When that fold fails, the Check Run on the head can still show an earlier
// pass, so the plan queues a durable re-plan of the head.

package webhook

import (
	"errors"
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
// the target. The target's schema has since drifted, so an operator's
// unscoped plan, which plans every environment and records their results
// together (recordPlanFailuresAndFold), stores a blocking row. GitHub then refuses the PR read
// the aggregate fold uses to verify the head, so the Check Run is never turned
// blocking, and this deployment has no scoped aggregate or leader to arm an
// in-memory re-fold. The plan queues a durable re-plan of the head, and
// processing it once GitHub answers leaves the Check Run blocking instead of
// passing over blocking stored check state (MG-1, MG-10).
func TestE2EUnscopedPlanQueuesCatchUpWhenAggregateFoldFails(t *testing.T) {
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

	guid := synthesizedDeliveryGUID("octocat/hello-world", 1, m.seeded.HeadSHA, planFoldCatchUpIdentity(planFoldPathPlanFailures, 0))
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

// An environment-scoped plan folds through the manual-plan path, and a failed
// fold there queues that path's catch-up.
func TestE2EScopedPlanQueuesCatchUpWhenAggregateFoldFails(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_plan_fold_scoped", "webhook_plan_fold_scoped")
	storedPlanBlocks := func() bool {
		row, err := m.svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", m.dbName)
		return err == nil && row != nil && row.Conclusion == checkConclusionActionRequired
	}
	m.github.FailPRReadsWhile.Store(&storedPlanBlocks)

	rr := httptest.NewRecorder()
	m.handler.ServeHTTP(rr, buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot plan -e staging", isPR: true}, nil))
	require.Equal(t, http.StatusOK, rr.Code)

	guid := synthesizedDeliveryGUID("octocat/hello-world", 1, m.seeded.HeadSHA, planFoldCatchUpIdentity(planFoldPathManualPlan, 0))
	require.Eventually(t, func() bool {
		queued, err := m.svc.Storage().WebhookEvents().GetByDeliveryID(t.Context(), storage.ProviderGitHub, guid)
		return err == nil && queued != nil
	}, webhookIntegrationPollDeadline, 50*time.Millisecond, "the manual-plan path queues its catch-up")
}

// A catch-up's own re-plan can fail its fold again. Each failure queues the
// next numbered catch-up with a backoff, so it never deduplicates against a
// catch-up still running or reopens a completed one at once. A catch-up that
// is queued and has not run yet covers a further failure, and no catch-up is
// queued past maxPlanFoldCatchUps.
func TestPlanFoldCatchUpQueuesTheNextCatchUpWithBackoffAndStops(t *testing.T) {
	m := newMergeGateSkipHarness(t, "webhook_plan_fold_chain", "webhook_plan_fold_chain")
	ctx := t.Context()
	client, err := m.handler.clientForRepo("octocat/hello-world", 1)
	require.NoError(t, err)
	store := m.svc.Storage().WebhookEvents()
	foldErr := errors.New("check run write refused")
	foldOn := func(path string) planFold {
		return planFold{repo: "octocat/hello-world", pr: 1, headSHA: m.seeded.HeadSHA, path: path}
	}
	catchUp := func(path string, generation int) *storage.WebhookEvent {
		guid := synthesizedDeliveryGUID("octocat/hello-world", 1, m.seeded.HeadSHA, planFoldCatchUpIdentity(path, generation))
		event, err := store.GetByDeliveryID(ctx, storage.ProviderGitHub, guid)
		require.NoError(t, err)
		return event
	}
	// claimNext claims the catch-up as a driver would. The harness can queue
	// other deliveries for the head, which it completes out of the way.
	claimNext := func(path string, generation int) *storage.WebhookEvent {
		want := catchUp(path, generation).DeliveryID
		for range 10 {
			claimed, err := store.FindNext(ctx, "test-driver", time.Minute)
			require.NoError(t, err)
			require.NotNil(t, claimed, "the catch-up is claimable")
			if claimed.DeliveryID == want {
				return claimed
			}
			require.NoError(t, store.MarkCompleted(ctx, claimed.ID, claimed.LeaseToken))
		}
		require.FailNow(t, "the catch-up was never claimed", want)
		return nil
	}

	t.Run("a queued catch-up that has not run covers a further failure", func(t *testing.T) {
		m.handler.queuePlanFoldCatchUp(ctx, client, foldOn(planFoldPathPlanFailures), foldErr)
		first := catchUp(planFoldPathPlanFailures, 0)
		require.NotNil(t, first)
		assert.Nil(t, first.RetryAfter, "the first catch-up runs at once")

		m.handler.queuePlanFoldCatchUp(ctx, client, foldOn(planFoldPathPlanFailures), foldErr)
		assert.Nil(t, catchUp(planFoldPathPlanFailures, 1))
	})

	t.Run("a completed catch-up is followed, not reopened", func(t *testing.T) {
		claimed := claimNext(planFoldPathPlanFailures, 0)
		require.NoError(t, store.MarkCompleted(ctx, claimed.ID, claimed.LeaseToken))

		m.handler.queuePlanFoldCatchUp(ctx, client, foldOn(planFoldPathPlanFailures), foldErr)
		completed := catchUp(planFoldPathPlanFailures, 0)
		assert.Equal(t, storage.WebhookEventCompleted, completed.State)
		assert.Zero(t, completed.Reopens, "the completed catch-up is not reopened")
		next := catchUp(planFoldPathPlanFailures, 1)
		require.NotNil(t, next)
		require.NotNil(t, next.RetryAfter)
		assert.WithinDuration(t, time.Now().Add(planFoldCatchUpBackoff), *next.RetryAfter, 10*time.Second, "the next catch-up waits its backoff")
	})

	t.Run("a catch-up still running is followed, not deduplicated against", func(t *testing.T) {
		m.handler.queuePlanFoldCatchUp(ctx, client, foldOn(planFoldPathPausedApply), foldErr)
		claimNext(planFoldPathPausedApply, 0)

		m.handler.queuePlanFoldCatchUp(ctx, client, foldOn(planFoldPathPausedApply), foldErr)
		next := catchUp(planFoldPathPausedApply, 1)
		require.NotNil(t, next, "a fold that fails while its catch-up runs queues the next one")
		assert.NotNil(t, next.RetryAfter)
	})

	t.Run("no catch-up is queued past the budget", func(t *testing.T) {
		for generation := range maxPlanFoldCatchUps {
			guid := synthesizedDeliveryGUID("octocat/hello-world", 1, m.seeded.HeadSHA, planFoldCatchUpIdentity(planFoldPathNamespacePlacement, generation))
			_, err := m.handler.enqueueSynthesizedHeadDelivery(ctx, guid, "octocat/hello-world", 1, m.seeded.HeadSHA, 1, nil)
			require.NoError(t, err)
			claimed := claimNext(planFoldPathNamespacePlacement, generation)
			require.NoError(t, store.MarkCompleted(ctx, claimed.ID, claimed.LeaseToken))
		}

		m.handler.queuePlanFoldCatchUp(ctx, client, foldOn(planFoldPathNamespacePlacement), foldErr)
		assert.Nil(t, catchUp(planFoldPathNamespacePlacement, maxPlanFoldCatchUps))
		for generation := range maxPlanFoldCatchUps {
			event := catchUp(planFoldPathNamespacePlacement, generation)
			assert.Equal(t, storage.WebhookEventCompleted, event.State)
			assert.Zero(t, event.Reopens)
		}
	})
}
