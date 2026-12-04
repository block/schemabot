//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// Two server pods share one inbox. An apply comment's reads are refused by
// the quota reserve on both claims: the first pod defers it and tells the PR
// it waits for the reset; the second pod defers it again and posts nothing,
// because the note is recorded on the delivery's inbox row, not in either
// pod's memory.
func TestDurableCommandQuotaWaitNoteIsPostedOnceAcrossPods(t *testing.T) {
	svc := setupE2EService(t, "quota_wait_note")
	store := svc.Storage().WebhookEvents()

	// The inbox is shared across this package's tests, so leftover rows from
	// earlier tests would otherwise be claimed ahead of this test's delivery.
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabotDB) })
	_, err = schemabotDB.ExecContext(t.Context(), "DELETE FROM webhook_events")
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	comments := make(chan string, 8)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/7/comments", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Body string `json:"body"`
		}
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		comments <- body.Body
		w.WriteHeader(http.StatusCreated)
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 99}))
	})
	client := gh.NewClient(nil)
	client.BaseURL, err = url.Parse(server.URL + "/")
	require.NoError(t, err)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	factory := &fakeClientFactory{client: ghclient.NewInstallationClient(client, logger)}

	resetAt := time.Date(2026, 11, 22, 15, 4, 30, 0, time.UTC)
	newPod := func() *Handler {
		h := NewHandler(svc, factory, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
		pinQuotaReserveJitter(h)
		h.durableWebhookProcessOverride = func(context.Context, *storage.WebhookEvent) (bool, error) {
			return true, quotaReserveRefusalError(resetAt)
		}
		return h
	}
	podA, podB := newPod(), newPod()

	event := durableIssueCommentEvent("schemabot apply -e staging")
	event.DeliveryID = "delivery-quota-wait-note"
	inserted, err := store.Create(t.Context(), event)
	require.NoError(t, err)
	require.True(t, inserted)

	require.True(t, podA.driveNextDurableWebhook(t.Context(), 0, "pod-a/webhook-driver-0"))
	body := requireComment(t, comments, "the first deferral notes the wait")
	assert.Equal(t, "ℹ️ `apply` for `staging` is waiting: SchemaBot is holding back its remaining GitHub API quota for check runs. "+
		"It will retry after the quota resets at 15:05 UTC, so there is nothing to do.", body)
	assert.NotContains(t, body, "requests remain")

	deferred, err := store.GetByDeliveryID(t.Context(), storage.ProviderGitHub, event.DeliveryID)
	require.NoError(t, err)
	require.NotNil(t, deferred)
	assert.Equal(t, storage.WebhookEventFailedRetryable, deferred.State)
	assert.Equal(t, 0, deferred.Attempts, "the wait costs no attempt")
	require.NotNil(t, deferred.QuotaWaitNotedAt, "the note is recorded on the inbox row")

	// Move the row an hour into the past, as if the wait for the reset had
	// passed, so the second pod can claim it and its writes land on values
	// that differ from the first pod's.
	_, err = schemabotDB.ExecContext(t.Context(),
		"UPDATE webhook_events SET retry_after = NOW() - INTERVAL 1 SECOND, quota_wait_noted_at = quota_wait_noted_at - INTERVAL 1 HOUR WHERE delivery_id = ?",
		event.DeliveryID)
	require.NoError(t, err)
	require.True(t, podB.driveNextDurableWebhook(t.Context(), 0, "pod-b/webhook-driver-0"))

	redeferred, err := store.GetByDeliveryID(t.Context(), storage.ProviderGitHub, event.DeliveryID)
	require.NoError(t, err)
	require.NotNil(t, redeferred)
	assert.Equal(t, storage.WebhookEventFailedRetryable, redeferred.State, "the second pod deferred it again")
	assert.Equal(t, 0, redeferred.Attempts)
	assert.Empty(t, comments, "the second pod posts no second note")
}
