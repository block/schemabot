//go:build integration

package webhook

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// setupOriginatingPRTwoEnvironments configures dbName in staging and
// production, with production gated on staging, and stores the PR's
// production result as a passing plan.
func setupOriginatingPRTwoEnvironments(t *testing.T, svc *api.Service, dbName string) {
	t.Helper()
	configureE2EServiceEnvironments(t, svc, dbName, "production")
	svc.Config().AllowedEnvironments = []string{"staging", "production"}
	svc.Config().EnvironmentOrder = []string{"staging", "production"}
	seedRefreshTargetCheck(t, svc, 1, "production", dbName, checkStatusCompleted, checkConclusionSuccess, "")
}

// seedOriginatingStagingCheck stores the PR's staging check state as held by
// the staging apply.
func seedOriginatingStagingCheck(t *testing.T, svc *api.Service, dbName string, apply *storage.Apply, status, conclusion string) {
	t.Helper()
	require.NoError(t, svc.Storage().Checks().Upsert(t.Context(), &storage.Check{
		Repository:   "octocat/hello-world",
		PullRequest:  1,
		HeadSHA:      "abc123",
		Environment:  "staging",
		DatabaseType: "mysql",
		DatabaseName: dbName,
		HasChanges:   true,
		Status:       status,
		Conclusion:   conclusion,
		ApplyID:      apply.ID,
	}))
}

// latestCheckRuns drains every Check Run write the fake GitHub has captured
// and returns the last one written under each name.
func latestCheckRuns(checkRuns chan checkRunCapture) map[string]checkRunCapture {
	latest := map[string]checkRunCapture{}
	for {
		select {
		case cr := <-checkRuns:
			latest[cr.Name] = cr
		default:
			return latest
		}
	}
}

// An apply finishes in staging on the PR that ran it. Production is gated on
// staging, so its aggregate Check Run waits until staging's result is
// published. The pod that finished the apply stops before it folds production:
// either right after storing staging's result, or before storing anything.
// The merge gate request the apply recorded then publishes the outcome on
// every environment's aggregate, so production passes without anyone
// commenting or pushing, and the request completes.
func TestE2EMergeGatePublishesOriginatingApplyOutcomeOnLaterEnvironments(t *testing.T) {
	for _, tc := range []struct {
		name string
		// storedBeforeStop is true when the terminal refresh stored the
		// staging result before the pod stopped.
		storedBeforeStop bool
	}{
		{name: "stopped after storing the staging result", storedBeforeStop: true},
		{name: "stopped before storing the staging result", storedBeforeStop: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clearMergeGateRequests(t)
			dbName := "webhook_mergegate_origin_publish"
			svc := setupE2EService(t, dbName)
			setupOriginatingPRTwoEnvironments(t, svc, dbName)

			client, mux := setupGitHubServer(t)
			result := setupFakeGitHubForPlan(t, mux, map[string]string{
				"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
			}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
			h := newE2EHandler(t, svc, client)
			drainWebhookWorkOnCleanup(t, h)

			apply := completedApplyAt(t, svc, dbName, fmt.Sprintf("apply_origin_publish_%d", time.Now().UnixNano()), time.Now())
			seedOriginatingStagingCheck(t, svc, dbName, apply, checkStatusInProgress, "")

			// While staging's apply holds its check, production waits on it.
			foldCtx, cancel, installClient, err := h.commandBootstrap(t.Context(), "octocat/hello-world", apply.InstallationID)
			require.NoError(t, err)
			_, err = h.updateAggregateCheckOnce(foldCtx, installClient, "octocat/hello-world", 1, "abc123")
			cancel()
			require.NoError(t, err)
			waiting := latestCheckRuns(result.checkRuns)["SchemaBot (production)"]
			assert.NotEqual(t, checkConclusionSuccess, waiting.Conclusion)
			require.NotNil(t, waiting.Output)
			assert.Contains(t, waiting.Output.Summary, "Waiting for staging")

			if tc.storedBeforeStop {
				seedOriginatingStagingCheck(t, svc, dbName, apply, checkStatusCompleted, checkConclusionSuccess)
			}
			recordRefreshRequest(t, svc, &storage.MergeGateRequest{
				ApplyID:         apply.ID,
				ApplyIdentifier: apply.ApplyIdentifier,
				Environment:     "staging",
				DatabaseType:    "mysql",
				DatabaseName:    dbName,
				Repository:      "octocat/hello-world",
				ChangeKey:       "1",
				RequestedBy:     apply.Caller,
			})

			h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

			staging, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
			require.NoError(t, err)
			require.NotNil(t, staging)
			assert.Equal(t, checkStatusCompleted, staging.Status)
			assert.Equal(t, checkConclusionSuccess, staging.Conclusion)
			assert.Equal(t, apply.ID, staging.ApplyID)

			published := latestCheckRuns(result.checkRuns)
			require.Contains(t, published, "SchemaBot (staging)")
			assert.Equal(t, checkConclusionSuccess, published["SchemaBot (staging)"].Conclusion)
			production := published["SchemaBot (production)"]
			assert.Equal(t, checkStatusCompleted, production.Status)
			assert.Equal(t, checkConclusionSuccess, production.Conclusion)
			require.NotNil(t, production.Output)
			assert.NotContains(t, production.Output.Summary, "Waiting for staging")
			productionAggregate, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "production", aggregateSentinel, aggregateSentinel)
			require.NoError(t, err)
			require.NotNil(t, productionAggregate)
			assert.Equal(t, "abc123", productionAggregate.HeadSHA)
			assert.Equal(t, checkConclusionSuccess, productionAggregate.Conclusion)

			finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), apply.ID)
			require.NoError(t, err)
			require.NotNil(t, finished)
			assert.Equal(t, storage.MergeGateCompleted, finished.State)
		})
	}
}

// When GitHub cannot be read while the merge gate publishes the originating
// PR's apply outcome, the request is kept for a retry instead of completing,
// so production's aggregate is not left waiting with nothing scheduled to
// re-fold it. The staging result is still stored, since that write needs no
// GitHub call.
func TestE2EMergeGateRetriesWhenOriginatingOutcomeCannotPublish(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_origin_retry"
	svc := setupE2EService(t, dbName)
	setupOriginatingPRTwoEnvironments(t, svc, dbName)

	// GitHub answers nothing, so the PR head cannot be read.
	server := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(server.Close)
	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")
	h := newE2EHandler(t, svc, client)
	drainWebhookWorkOnCleanup(t, h)

	apply := completedApplyAt(t, svc, dbName, fmt.Sprintf("apply_origin_retry_%d", time.Now().UnixNano()), time.Now())
	seedOriginatingStagingCheck(t, svc, dbName, apply, checkStatusInProgress, "")
	recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         apply.ID,
		ApplyIdentifier: apply.ApplyIdentifier,
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		Repository:      "octocat/hello-world",
		ChangeKey:       "1",
		RequestedBy:     apply.Caller,
	})

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	staging, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, staging)
	assert.Equal(t, checkStatusCompleted, staging.Status)
	assert.Equal(t, checkConclusionSuccess, staging.Conclusion)

	retrying, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), apply.ID)
	require.NoError(t, err)
	require.NotNil(t, retrying)
	assert.NotEqual(t, storage.MergeGateCompleted, retrying.State)
	assert.Equal(t, 1, retrying.Attempts)
	require.NotNil(t, retrying.RetryAfter)
	assert.Contains(t, retrying.LastError, "read head of octocat/hello-world#1 to publish outcome of apply "+apply.ApplyIdentifier)
}

// recordOriginatingStagingRequest records the merge gate request a completed
// staging apply on PR 1 leaves behind.
func recordOriginatingStagingRequest(t *testing.T, svc *api.Service, dbName string, apply *storage.Apply) {
	t.Helper()
	recordRefreshRequest(t, svc, &storage.MergeGateRequest{
		ApplyID:         apply.ID,
		ApplyIdentifier: apply.ApplyIdentifier,
		Environment:     "staging",
		DatabaseType:    "mysql",
		DatabaseName:    dbName,
		Repository:      "octocat/hello-world",
		ChangeKey:       "1",
		RequestedBy:     apply.Caller,
	})
}

// A rollback completes in staging and its pod records the rollback block.
// The operator then makes the PR match the target and plans staging, which
// clears the block. The merge gate request the rollback recorded runs after
// that, for example on a retry. It must not bring the rollback block back:
// the stored row keeps the plan's passing result and the request completes.
func TestE2EMergeGateKeepsAPlanThatSettledTheOriginatingCheck(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_origin_settled"
	svc := setupE2EService(t, dbName)
	setupOriginatingPRTwoEnvironments(t, svc, dbName)

	client, mux := setupGitHubServer(t)
	setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	h := newE2EHandler(t, svc, client)
	drainWebhookWorkOnCleanup(t, h)

	rollback := completedApplyAt(t, svc, dbName, fmt.Sprintf("apply_origin_settled_%d", time.Now().UnixNano()), time.Now())
	rollback.Options = storage.MarshalApplyOptions(storage.ApplyOptions{Rollback: true})
	require.NoError(t, svc.Storage().Applies().Update(t.Context(), rollback))
	// The plan that reconciled staging released the row and passed it.
	seedRefreshTargetCheck(t, svc, 1, "staging", dbName, checkStatusCompleted, checkConclusionSuccess, "")
	recordOriginatingStagingRequest(t, svc, dbName, rollback)

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	staging, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
	require.NoError(t, err)
	require.NotNil(t, staging)
	assert.Equal(t, checkStatusCompleted, staging.Status)
	assert.Equal(t, checkConclusionSuccess, staging.Conclusion)
	assert.Empty(t, staging.BlockingReason, "the rollback block the plan cleared must stay cleared")

	finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), rollback.ID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)
}

// The apply's terminal refresh already stored its result, so the merge gate's
// held write finds the row settled and changes nothing. That is the usual
// order, not a lost race, so it records no ownership miss for an operator to
// chase.
func TestE2EMergeGateRecordsNoOwnershipMissWhenTheRefreshStoredTheOutcome(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	prevMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(prevMP)
		require.NoError(t, mp.Shutdown(t.Context()))
	})

	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_origin_refreshed"
	svc := setupE2EService(t, dbName)
	setupOriginatingPRTwoEnvironments(t, svc, dbName)

	client, mux := setupGitHubServer(t)
	setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	h := newE2EHandler(t, svc, client)
	drainWebhookWorkOnCleanup(t, h)

	apply := completedApplyAt(t, svc, dbName, fmt.Sprintf("apply_origin_refreshed_%d", time.Now().UnixNano()), time.Now())
	seedOriginatingStagingCheck(t, svc, dbName, apply, checkStatusCompleted, checkConclusionSuccess)
	recordOriginatingStagingRequest(t, svc, dbName, apply)

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), apply.ID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "schemabot.check_ownership_misses_total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok)
			for _, dp := range sum.DataPoints {
				database, _ := dp.Attributes.Value(attribute.Key("database"))
				assert.NotEqual(t, dbName, database.AsString(), "a row the terminal refresh settled is not an ownership miss")
			}
		}
	}
}

// The PR head moves while the merge gate publishes the originating PR's
// apply outcome, so the fold stops without publishing. The request is kept
// for a retry instead of completing, because the re-fold the fold scheduled
// lives only in this pod's memory.
func TestE2EMergeGateRetriesWhenTheOriginatingFoldNeedsAnotherPass(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_origin_moved"
	svc := setupE2EService(t, dbName)
	setupOriginatingPRTwoEnvironments(t, svc, dbName)

	client, mux := setupGitHubServer(t)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	// The publish reads abc123; the fold's own reads see the pushed head.
	result.HeadSHAs = []string{"abc123", "newsha456"}
	h := newE2EHandler(t, svc, client)
	drainWebhookWorkOnCleanup(t, h)

	apply := completedApplyAt(t, svc, dbName, fmt.Sprintf("apply_origin_moved_%d", time.Now().UnixNano()), time.Now())
	seedOriginatingStagingCheck(t, svc, dbName, apply, checkStatusInProgress, "")
	recordOriginatingStagingRequest(t, svc, dbName, apply)

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	retrying, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), apply.ID)
	require.NoError(t, err)
	require.NotNil(t, retrying)
	assert.NotEqual(t, storage.MergeGateCompleted, retrying.State)
	assert.Equal(t, 1, retrying.Attempts)
	require.NotNil(t, retrying.RetryAfter)
	assert.Contains(t, retrying.LastError, "aggregate fold on octocat/hello-world#1@abc123 for apply "+apply.ApplyIdentifier+" needs another pass")
}

// An earlier attempt stored staging's result and then failed before it could
// fold, and the PR head has since moved. The retry finds the result already
// stored, so it writes nothing, but it still runs the re-plan the PR is owed:
// no plan result covers the new head, and nothing else would re-plan it.
func TestE2EMergeGateReplansTheOriginatingPRWhenAnEarlierAttemptStoredTheResult(t *testing.T) {
	clearMergeGateRequests(t)
	dbName := "webhook_mergegate_origin_replan"
	svc := setupE2EService(t, dbName)
	setupOriginatingPRTwoEnvironments(t, svc, dbName)

	client, mux := setupGitHubServer(t)
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	result.HeadSHAs = []string{"newsha456"}
	registerFreshBaseComparison(t, mux, "newsha456")
	h := newE2EHandler(t, svc, client)
	drainWebhookWorkOnCleanup(t, h)

	apply := completedApplyAt(t, svc, dbName, fmt.Sprintf("apply_origin_replan_%d", time.Now().UnixNano()), time.Now())
	seedOriginatingStagingCheck(t, svc, dbName, apply, checkStatusCompleted, checkConclusionSuccess)
	recordOriginatingStagingRequest(t, svc, dbName, apply)

	h.drainMergeGateRequests(t.Context(), mergeGateTestLeaseOwner)

	finished, err := svc.Storage().MergeGateRequests().GetByApplyID(t.Context(), apply.ID)
	require.NoError(t, err)
	require.NotNil(t, finished)
	assert.Equal(t, storage.MergeGateCompleted, finished.State)

	require.Eventually(t, func() bool {
		staging, err := svc.Storage().Checks().Get(t.Context(), "octocat/hello-world", 1, "staging", "mysql", dbName)
		return err == nil && staging != nil && staging.HeadSHA == "newsha456"
	}, webhookIntegrationPollDeadline, 100*time.Millisecond, "the re-plan must store a result for the new head")
}
