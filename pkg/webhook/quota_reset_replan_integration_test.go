//go:build integration

package webhook

import (
	"database/sql"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	mysql "github.com/block/mysql"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// A discovery the GitHub quota reserve refuses, where nothing the caller runs
// plans the head again, fails the aggregate closed with the quota wait and
// queues a re-plan of the head in the durable inbox for the quota reset. Two
// callers are walked through it: a plan command's admission under the PR
// database limit, and a checks backfill run with planning. Before the reset no
// driver can claim the re-plan. Once the reset passes, a driver claims it and
// re-plans the head through the ordinary auto-plan flow, and that plan lifts
// the block — with no comment and no push.
func TestE2EQuotaReserveBlockIsReplannedAfterTheReset(t *testing.T) {
	for _, tc := range []struct {
		name   string
		dbName string
		refuse func(t *testing.T, h *Handler, installClient *ghclient.InstallationClient, repo string) error
	}{
		{
			name:   "plan command admission",
			dbName: "quota_reset_replan",
			refuse: func(t *testing.T, h *Handler, installClient *ghclient.InstallationClient, repo string) error {
				_, err := h.admitPRSchemaCommand(t.Context(), installClient, repo, 1, prPlanDiscoveryKey{})
				return err
			},
		},
		{
			name:   "checks backfill with planning",
			dbName: "quota_reset_replan_backfill",
			refuse: func(t *testing.T, h *Handler, _ *ghclient.InstallationClient, repo string) error {
				_, err := h.BackfillPRCheckRuns(t.Context(), repo, 1, 12345, api.CheckRunBackfillOptions{Plan: true})
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testQuotaReserveBlockIsReplannedAfterTheReset(t, tc.dbName, tc.refuse)
		})
	}
}

func testQuotaReserveBlockIsReplannedAfterTheReset(t *testing.T, dbName string, refuse func(*testing.T, *Handler, *ghclient.InstallationClient, string) error) {
	t.Helper()
	svc := setupE2EService(t, dbName)
	ctx := t.Context()
	repo := "octocat/hello-world"
	svc.Config().Repos = map[string]api.RepoConfig{repo: {PRSchemaCap: &api.PRSchemaCapConfig{}}}

	// The inbox is shared across this package's tests, so leftover rows from
	// earlier tests would otherwise be claimed ahead of this test's re-plan.
	schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabotDB) })
	_, err = schemabotDB.ExecContext(ctx, "DELETE FROM webhook_events")
	require.NoError(t, err)

	schemaSQL := "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"
	cfg, err := mysql.ParseDSN(e2eTargetDSN)
	require.NoError(t, err)
	cfg.DBName = dbName
	db, err := sql.Open("block-mysql", cfg.FormatDSN())
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	require.NoError(t, db.PingContext(ctx))
	_, err = db.ExecContext(ctx, strings.TrimSuffix(schemaSQL, ";"))
	require.NoError(t, err)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	resetAt := time.Now().Add(40 * time.Minute).Truncate(time.Second)
	reserve := &refuseSchemaReadsOutsidePublication{resetAt: resetAt}
	client := gh.NewClient(&http.Client{Transport: reserve})
	client.BaseURL, err = url.Parse(server.URL + "/")
	require.NoError(t, err)
	setupFakeGitHubForPlanWithPRFiles(t, mux, map[string]string{"users.sql": schemaSQL}, "database: "+dbName+"\ntype: mysql\n", dbName,
		[]*gh.CommitFile{{Filename: new("schema/schemabot.yaml"), Status: new("modified")}})

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClientWithSlug(client, logger, "schemabot")
	installClient.SetInstallationIDForTest(12345)
	h := NewHandler(svc, &fakeClientFactory{client: installClient}, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
	pinQuotaReserveJitter(h)
	drainWebhookWorkOnCleanup(t, h)

	require.ErrorIs(t, refuse(t, h, installClient, repo), ghclient.ErrGitHubQuotaReserved)

	aggregate, err := svc.Storage().Checks().Get(ctx, repo, 1, aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, aggregate, "the refused discovery stores a failing aggregate")
	assert.Equal(t, githubQuotaReservedBlock.blockingReason, aggregate.BlockingReason)
	assert.Equal(t, checkConclusionFailure, aggregate.Conclusion)
	assert.Contains(t, aggregate.ErrorMessage, "It will retry after the quota resets at "+quotaResetTime(resetAt)+".")

	guid := synthesizedDeliveryGUID(repo, 1, "abc123", quotaResetReplanIdentity(resetAt))
	queued, err := svc.Storage().WebhookEvents().GetByDeliveryID(ctx, storage.ProviderGitHub, guid)
	require.NoError(t, err)
	require.NotNil(t, queued, "a re-plan of the head is queued for the reset")
	assert.Equal(t, storage.WebhookEventPending, queued.State)
	assert.Equal(t, "abc123", queued.HeadSHA)
	require.NotNil(t, queued.RetryAfter)
	assert.False(t, queued.RetryAfter.Before(resetAt), "the re-plan waits for the reset %s, not before it: %s", resetAt, queued.RetryAfter)

	refusedBeforeReset := reserve.refused.Load()
	assert.False(t, h.driveNextDurableWebhook(ctx, 0, "test-host/1/webhook-driver-0"), "no driver claims the re-plan while the quota is held in reserve")
	assert.Equal(t, refusedBeforeReset, reserve.refused.Load(), "nothing reads GitHub again before the reset")

	// The quota resets: the reserve sends every read again, and the row's
	// not-before time is moved into the past as if the wait had passed.
	reserve.lifted.Store(true)
	_, err = schemabotDB.ExecContext(ctx, "UPDATE webhook_events SET retry_after = NOW() - INTERVAL 1 SECOND WHERE delivery_id = ?", guid)
	require.NoError(t, err)
	require.True(t, h.driveNextDurableWebhook(ctx, 0, "test-host/1/webhook-driver-0"), "a driver claims the re-plan after the reset")

	replanned, err := svc.Storage().WebhookEvents().GetByDeliveryID(ctx, storage.ProviderGitHub, guid)
	require.NoError(t, err)
	require.NotNil(t, replanned)
	assert.Equal(t, storage.WebhookEventCompleted, replanned.State)
	require.Eventually(t, func() bool {
		check, err := svc.Storage().Checks().Get(ctx, repo, 1, "staging", "mysql", dbName)
		return err == nil && check != nil && check.Status == checkStatusCompleted && check.Conclusion == checkConclusionSuccess
	}, webhookIntegrationPollDeadline, 100*time.Millisecond, "the re-plan stores a passing plan for the database")
	aggregate, err = svc.Storage().Checks().Get(ctx, repo, 1, aggregateSentinel, aggregateSentinel, aggregateSentinel)
	require.NoError(t, err)
	require.NotNil(t, aggregate)
	assert.Empty(t, aggregate.BlockingReason, "the re-plan lifts the quota wait")
}
