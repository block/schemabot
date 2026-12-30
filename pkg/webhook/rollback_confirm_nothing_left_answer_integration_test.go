//go:build integration

package webhook

import (
	"database/sql"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// A durable rollback-confirm finds that its pinned rollback plan has nothing
// left to roll back, so it releases the pinned lock and answers that the
// database is already rolled back. GitHub fails to take the answer, so the
// delivery stays retryable with the answer recorded on it. Before the driver
// claims it again, another rollback command for the same PR pins a newer lock.
// The re-drive posts the recorded answer once, without releasing or reading any
// lock, so the newer lock survives and the PR is told what the first attempt
// decided.
func TestE2EDurableRollbackConfirmNothingLeftAnswerSurvivesAFailedPost(t *testing.T) {
	dbName := "webhook_rb_nothing_left_answer"
	svc := setupE2EService(t, dbName)
	ctx := t.Context()
	inbox := svc.Storage().WebhookEvents()

	// The inbox is shared across this package's tests, so leftover rows from
	// earlier tests would otherwise be claimed ahead of this test's delivery.
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabotDB) })
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM webhook_events")
	require.NoError(t, err)

	const owner = "octocat/hello-world#1"
	const pinnedPlanID = "rbplan-nothing-left"
	_, err = svc.Storage().Plans().Create(ctx, &storage.Plan{
		PlanIdentifier: pinnedPlanID,
		Database:       dbName,
		DatabaseType:   storage.DatabaseTypeMySQL,
		Deployment:     dbName,
		Target:         dbName,
		Repository:     "octocat/hello-world",
		PullRequest:    1,
		Environment:    "staging",
		HeadSHA:        "abc123",
		CreatedAt:      time.Now().Add(-time.Hour),
	})
	require.NoError(t, err)
	require.NoError(t, svc.Storage().Locks().Acquire(ctx, &storage.Lock{
		DatabaseName: dbName, DatabaseType: storage.DatabaseTypeMySQL,
		Repository: "octocat/hello-world", PullRequest: 1, Owner: owner,
		PendingPlanID: rollbackPendingPlanID(pinnedPlanID),
	}))

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	transport := &failFirstCommentTransport{next: http.DefaultTransport}
	client := newFakeGitHubClient(t, server.URL, gh.WithTransport(transport))
	result := setupFakeGitHubForPlan(t, mux, map[string]string{
		"users.sql": rollbackTestSchemaWithIndex,
	}, fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	factory := &fakeClientFactory{client: ghclient.NewInstallationClientWithSlug(client, logger, "schemabot")}
	h := NewHandler(svc, factory, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
	drainWebhookWorkOnCleanup(t, h)

	req := buildWebhookRequest(t, webhookPayloadOpts{comment: "schemabot rollback-confirm -e staging", isPR: true}, nil)
	req.Header.Set(headerDeliveryID, "delivery-nothing-left")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	require.Equal(t, http.StatusOK, rr.Code)

	transport.armed.Store(true)
	require.True(t, h.driveNextDurableWebhook(ctx, 0, "test-host/1/webhook-driver-0"), "expected the queued confirm to be claimed")

	row, err := inbox.GetByDeliveryID(ctx, storage.ProviderGitHub, "delivery-nothing-left")
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, storage.WebhookEventFailedRetryable, row.State, "an answer GitHub failed to take keeps the delivery retryable")
	require.NotEmpty(t, row.CommandAnswer, "the answer is recorded on the delivery before its first post")
	released, err := svc.Storage().Locks().Get(ctx, dbName, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	assert.Nil(t, released, "the first attempt released the pinned lock")

	require.NoError(t, svc.Storage().Locks().Acquire(ctx, &storage.Lock{
		DatabaseName: dbName, DatabaseType: storage.DatabaseTypeMySQL,
		Repository: "octocat/hello-world", PullRequest: 1, Owner: owner,
		PendingPlanID: rollbackPendingPlanID("rbplan-newer"),
	}))
	_, err = schemabotDB.ExecContext(ctx,
		"UPDATE webhook_events SET retry_after = NOW() - INTERVAL 1 SECOND WHERE delivery_id = ?", "delivery-nothing-left")
	require.NoError(t, err)
	require.True(t, h.driveNextDurableWebhook(ctx, 0, "test-host/1/webhook-driver-0"), "expected the re-drive to be claimed")

	row, err = inbox.GetByDeliveryID(ctx, storage.ProviderGitHub, "delivery-nothing-left")
	require.NoError(t, err)
	require.NotNil(t, row)
	assert.Equal(t, storage.WebhookEventCompleted, row.State, "the answer landed, so the delivery is done")
	body := awaitCommentContaining(t, result, "Already Rolled Back")
	assert.Equal(t, row.CommandAnswer, body, "the re-drive posts the recorded answer")
	lock, err := svc.Storage().Locks().Get(ctx, dbName, storage.DatabaseTypeMySQL)
	require.NoError(t, err)
	require.NotNil(t, lock, "the re-drive leaves the newer lock alone")
	assert.Equal(t, rollbackPendingPlanID("rbplan-newer"), lock.PendingPlanID)
}
