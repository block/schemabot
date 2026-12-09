//go:build integration

package webhook

import (
	"database/sql"
	"encoding/json"
	"log/slog"
	"net/http"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// A PR closes without merging while GitHub is down: every live read of the PR
// gets a 502. The close delivery is claimed more times than its attempt
// budget, and each claim releases nothing and goes back to the inbox without
// spending an attempt, so it never dead-letters and the PR's lock stays held.
// Once GitHub answers again and says the PR is closed, the next claim releases
// the lock, deletes the PR's plan check state, and completes the delivery.
func TestE2EPRCloseCleanupWaitsOutGitHubOutage(t *testing.T) {
	dbName := "webhook_close_github_outage"
	svc := setupE2EService(t, dbName)
	inbox := svc.Storage().WebhookEvents()
	ctx := t.Context()

	// The inbox is shared across this package's tests, so leftover rows from
	// earlier tests would otherwise be claimed ahead of this test's delivery.
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabotDB) })
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM webhook_events")
	require.NoError(t, err)

	githubDown := &atomic.Bool{}
	githubDown.Store(true)
	client, mux := setupGitHubServer(t)
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		if githubDown.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"number": 1,
			"state":  "closed",
			"head":   map[string]any{"sha": "head-sha", "ref": "feature"},
		}))
	})
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	factory := &fakeClientFactory{client: ghclient.NewInstallationClientWithSlug(client, logger, "schemabot")}
	h := NewHandler(svc, factory, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
	drainWebhookWorkOnCleanup(t, h)

	require.NoError(t, svc.Storage().Locks().Acquire(ctx, &storage.Lock{
		DatabaseName: dbName, DatabaseType: storage.DatabaseTypeMySQL,
		Repository: "octocat/hello-world", PullRequest: 1, Owner: "octocat/hello-world#1",
	}))
	require.NoError(t, svc.Storage().Checks().Upsert(ctx, &storage.Check{
		Repository: "octocat/hello-world", PullRequest: 1, HeadSHA: "head-sha",
		Environment: "staging", DatabaseType: storage.DatabaseTypeMySQL, DatabaseName: dbName,
		CheckRunID: 42, HasChanges: true, Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired,
	}))

	event := durableClosedEventWithMerged(false)
	event.DeliveryID = "delivery-close-github-outage"
	event.ReceivedAt = time.Now()
	inserted, err := inbox.Create(ctx, event)
	require.NoError(t, err)
	require.True(t, inserted)

	makeDue := func() {
		t.Helper()
		_, err := schemabotDB.ExecContext(ctx,
			"UPDATE webhook_events SET retry_after = NOW() - INTERVAL 1 SECOND WHERE delivery_id = ?", event.DeliveryID)
		require.NoError(t, err)
	}

	for claim := 1; claim <= storage.MaxWebhookEventAttempts+2; claim++ {
		require.True(t, h.driveNextDurableWebhook(ctx, 0, "test-host/1/webhook-driver-0"), "claim %d", claim)

		row, err := inbox.GetByDeliveryID(ctx, storage.ProviderGitHub, event.DeliveryID)
		require.NoError(t, err)
		require.NotNil(t, row)
		assert.Equal(t, storage.WebhookEventFailedRetryable, row.State, "claim %d leaves the delivery retryable", claim)
		assert.Equal(t, 0, row.Attempts, "claim %d spends no attempt", claim)
		require.NotNil(t, row.RetryAfter, "claim %d schedules a retry", claim)
		assert.True(t, row.RetryAfter.After(time.Now()), "claim %d waits before the retry", claim)

		lock, err := svc.Storage().Locks().Get(ctx, dbName, storage.DatabaseTypeMySQL)
		require.NoError(t, err)
		require.NotNil(t, lock, "claim %d keeps the lock while GitHub cannot say the PR is closed", claim)
		makeDue()
	}

	githubDown.Store(false)
	require.True(t, h.driveNextDurableWebhook(ctx, 0, "test-host/1/webhook-driver-0"))

	row, err := inbox.GetByDeliveryID(ctx, storage.ProviderGitHub, event.DeliveryID)
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, storage.WebhookEventCompleted, row.State)
	lock, err := svc.Storage().Locks().Get(ctx, dbName, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	assert.Nil(t, lock, "the lock is released once GitHub says the PR is closed")
	check, err := svc.Storage().Checks().Get(ctx, "octocat/hello-world", 1, "staging", storage.DatabaseTypeMySQL, dbName)
	require.NoError(t, err)
	assert.Nil(t, check, "the PR's plan check state is deleted once GitHub says the PR is closed")
}
