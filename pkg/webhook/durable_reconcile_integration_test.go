//go:build integration

package webhook

import (
	"database/sql"
	"fmt"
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

// setupSynthesizedDispatchTest builds the fake-GitHub plan harness and a
// durable-dispatch handler, then enqueues a synthesized recovery delivery for
// PR 1 at headSHA exactly as the reconciler does and returns the stored row
// ready to hand to the dispatcher. Each test uses its own head SHA because
// the synthesized delivery GUID is deterministic per (repo, PR, head) and the
// integration storage is shared across tests; the GUID embeds only a
// truncated head prefix, so the SHAs must differ near their start to mint
// distinct GUIDs.
func setupSynthesizedDispatchTest(t *testing.T, dbName, headSHA string) (*Handler, *planFlowResult, *storage.WebhookEvent) {
	t.Helper()
	svc := setupE2EService(t, dbName)

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	client := gh.NewClient(nil)
	client.BaseURL, _ = url.Parse(server.URL + "/")

	schemabotConfig := fmt.Sprintf("database: %s\ntype: mysql\n", dbName)
	schemaFiles := map[string]string{
		"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
	}
	result := setupFakeGitHubForPlan(t, mux, schemaFiles, schemabotConfig, dbName)
	result.HeadSHAs = []string{headSHA}
	registerFreshBaseComparison(t, mux, headSHA)

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	installClient := ghclient.NewInstallationClient(client, logger)
	h := NewHandler(svc, &fakeClientFactory{client: installClient}, nil, logger,
		WithDurableWebhookDispatch(), WithWebhookReconciler(), WithWebhookReconcileSynthesis(), WithInsecureSkipSignatureVerification())

	inserted, resynthesized, err := h.synthesizeMissingHeadDelivery(t.Context(), "OctoCat/Hello-World", 1, headSHA, 12345)
	require.NoError(t, err)
	require.True(t, inserted)
	require.False(t, resynthesized, "first synthesis for a head must not be labeled a resynthesis")

	row, err := svc.Storage().WebhookEvents().GetByDeliveryID(t.Context(), storage.ProviderGitHub,
		synthesizedDeliveryGUID("octocat/hello-world", 1, headSHA))
	require.NoError(t, err)
	require.NotNil(t, row)
	require.Equal(t, storage.WebhookEventPending, row.State)
	require.Equal(t, "octocat/hello-world", row.Repository)
	return h, result, row
}

// TestE2EDurableDispatchPlansSynthesizedRecoveryDelivery drives a synthesized
// recovery delivery through the durable dispatcher: for an open PR head that
// was never planned, the minimal pull_request row the reconciler enqueues must
// route through the ordinary auto-plan flow and post the plan comment the lost
// organic delivery would have produced.
func TestE2EDurableDispatchPlansSynthesizedRecoveryDelivery(t *testing.T) {
	dbName := "webhook_synth_dispatch_plan"
	h, result, row := setupSynthesizedDispatchTest(t, dbName, "one-recovered-head-sha")

	retry, err := h.processDurableWebhookEvent(t.Context(), row)
	require.NoError(t, err)
	require.False(t, retry)

	select {
	case body := <-result.comments:
		assert.Contains(t, body, "## Schema Change Plan")
		assert.Contains(t, body, dbName)
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the synthesized recovery delivery's plan comment")
	}
	select {
	case cr := <-result.checkRuns:
		assert.Contains(t, cr.Name, "SchemaBot")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the synthesized recovery delivery's check run")
	}
}

// TestE2EDurableDispatchSynthesizedDeliverySkipsCommentWhenPlanCurrent covers
// the head that was planned while its inbox delivery went missing: a tracked
// plan comment already rendered at the same head SHA proves the visible plan
// current, so the recovery dispatch refreshes checks without posting a
// duplicate plan comment.
func TestE2EDurableDispatchSynthesizedDeliverySkipsCommentWhenPlanCurrent(t *testing.T) {
	dbName := "webhook_synth_dispatch_current"
	h, result, row := setupSynthesizedDispatchTest(t, dbName, "two-recovered-head-sha")
	require.NoError(t, h.service.Storage().PlanComments().Insert(t.Context(), &storage.PlanComment{
		Repository:       "octocat/hello-world",
		PullRequest:      1,
		DatabaseName:     dbName,
		DatabaseType:     "mysql",
		EnvironmentScope: "staging",
		HeadSHA:          "two-recovered-head-sha",
		GitHubCommentID:  98,
		GitHubNodeID:     "IC_98",
	}))

	retry, err := h.processDurableWebhookEvent(t.Context(), row)
	require.NoError(t, err)
	require.False(t, retry)

	select {
	case cr := <-result.checkRuns:
		assert.Contains(t, cr.Name, "SchemaBot")
	case <-time.After(webhookIntegrationPollDeadline):
		require.FailNow(t, "timed out waiting for the recovery delivery's refreshed check run")
	}
	select {
	case body := <-result.comments:
		require.FailNow(t, fmt.Sprintf("expected no duplicate plan comment for an already-planned head, got: %s", body))
	case <-time.After(3 * time.Second):
	}
}

// TestE2EDurableDispatchRecoveryDeliveryForMovedHeadPlansNothing covers a
// delivery whose head the PR has already moved past when it is processed, such
// as a recovery delivery enqueued just before a push. Nothing is planned for the
// old head, and processing reports the moved head so the driver ends the row
// superseded rather than completed: a completed row would count as coverage
// for a head that was never evaluated as the PR's head.
func TestE2EDurableDispatchRecoveryDeliveryForMovedHeadPlansNothing(t *testing.T) {
	dbName := "webhook_synth_dispatch_moved"
	h, result, row := setupSynthesizedDispatchTest(t, dbName, "three-old-head-sha")
	result.HeadSHAs = []string{"three-new-head-sha"}

	retry, err := h.processDurableWebhookEvent(t.Context(), row)
	require.ErrorIs(t, err, errAutoPlanHeadMoved)
	assert.False(t, retry, "a moved head is an outcome, not a failure to retry")

	select {
	case body := <-result.comments:
		require.FailNow(t, fmt.Sprintf("expected no plan comment for a head the PR moved past, got: %s", body))
	case cr := <-result.checkRuns:
		require.FailNow(t, fmt.Sprintf("expected no check run for a head the PR moved past, got: %s", cr.Name))
	case <-time.After(3 * time.Second):
	}
}

// TestE2EReconcilerReplansOnceAfterRetentionDeletesObservedRetarget covers a
// PR that was opened against one branch and retargeted to another at the same
// commit. The retarget's edited delivery planned the head and is the delivery
// the PR's target observation names, but it does not count as head coverage,
// so the retention purge deletes it once it ages out while keeping the opened
// delivery. The next reconciler scan can no longer prove the current target
// was evaluated, so it queues exactly one recovery delivery. Driving that
// recovery posts the plan again and records it as the observed delivery, and
// the scan after it finds the PR covered and queues nothing more. When the
// retarget's plan had failed for good, the recovery replays that failure
// exactly once, as a failing Check Run with no plan comment, and then stops.
// The retention window after that keeps the recovery and deletes the opened
// delivery, so the bound holds across windows rather than only within one.
//
// The retarget itself is seeded, not driven: the test records the target
// observation naming its delivery directly. The fake PR list reports the same
// update time on every scan, so the activity that brings a quiet PR back into
// a scan is not modelled either; each scan starts from a fresh cursor instead.
func TestE2EReconcilerReplansOnceAfterRetentionDeletesObservedRetarget(t *testing.T) {
	const (
		repo     = "octocat/hello-world"
		driver   = "retarget-test/webhook-driver-0"
		retarget = "retarget-edited-delivery"
	)
	for _, tc := range []struct {
		name          string
		dbName        string
		headSHA       string
		retargetState string
		config        string
		replayState   string
		// replayConclusion is the Check Run conclusion the recovery posts, and
		// planComment whether it posts the plan comment as well.
		replayConclusion string
		planComment      bool
	}{
		{
			name:             "planned retarget",
			dbName:           "webhook_retarget_purged_planned",
			headSHA:          "four-retargeted-head-sha",
			retargetState:    storage.WebhookEventCompleted,
			replayState:      storage.WebhookEventCompleted,
			replayConclusion: "action_required",
			planComment:      true,
		},
		{
			name:             "dead-lettered retarget",
			dbName:           "webhook_retarget_purged_failed",
			headSHA:          "five-retargeted-head-sha",
			retargetState:    storage.WebhookEventFailedPermanent,
			config:           "database: [unclosed\n",
			replayState:      storage.WebhookEventFailedPermanent,
			replayConclusion: "failure",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			svc := setupE2EService(t, tc.dbName)
			store := svc.Storage().WebhookEvents()

			// The inbox and settings are shared across this package's tests,
			// so clear the rows this scenario reads before seeding it.
			schemabotDB, err := sql.Open("block-mysql", e2eSchemabotDSN)
			require.NoError(t, err)
			t.Cleanup(func() { utils.CloseAndLog(schemabotDB) })
			_, err = schemabotDB.ExecContext(ctx, "DELETE FROM webhook_events")
			require.NoError(t, err)
			_, err = schemabotDB.ExecContext(ctx, "DELETE FROM settings WHERE setting_key = ?", prTargetObservationKey(repo, 1))
			require.NoError(t, err)

			mux := http.NewServeMux()
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)
			client := gh.NewClient(nil)
			client.BaseURL, _ = url.Parse(server.URL + "/")
			config := tc.config
			if config == "" {
				config = fmt.Sprintf("database: %s\ntype: mysql\n", tc.dbName)
			}
			schemaFiles := map[string]string{
				"users.sql": "CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
			}
			result := setupFakeGitHubForPlan(t, mux, schemaFiles, config, tc.dbName)
			result.HeadSHAs = []string{tc.headSHA}
			registerFreshBaseComparison(t, mux, tc.headSHA)
			mux.HandleFunc("GET /repos/octocat/hello-world/pulls", func(w http.ResponseWriter, _ *http.Request) {
				writeOpenPRs(t, w, openPR(1, tc.headSHA, time.Now().Add(-time.Hour)))
			})

			logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
			installClient := ghclient.NewInstallationClient(client, logger)
			h := NewHandler(svc, &fakeClientFactory{client: installClient}, nil, logger,
				WithDurableWebhookDispatch(), WithWebhookReconciler(), WithWebhookReconcileSynthesis(), WithInsecureSkipSignatureVerification())
			h.webhookReconcileScanClaim = 0

			// scan runs one reconciler pass from a fresh scan cursor, so every
			// pass examines the PR rather than resuming past it.
			scan := func() (scanned, missing, synthesized int) {
				t.Helper()
				_, err := schemabotDB.ExecContext(ctx, "DELETE FROM settings WHERE setting_key = ?", webhookReconcileScanCursorKey(repo))
				require.NoError(t, err)
				return h.reconcileRepoWebhookInbox(ctx, store, repo)
			}
			recoveryRows := func() int {
				t.Helper()
				var n int
				require.NoError(t, schemabotDB.QueryRowContext(ctx,
					"SELECT COUNT(*) FROM webhook_events WHERE delivery_id LIKE ?", storage.SynthesizedWebhookDeliveryIDPrefix+"%").Scan(&n))
				return n
			}

			// The PR was opened against release, then retargeted to main at
			// the same commit. The edited delivery planned the head and is the
			// delivery the target observation names.
			// seedFinished stores a delivery a driver already finished in state.
			seedFinished := func(deliveryID, action, state string) {
				t.Helper()
				inserted, err := store.Create(ctx, &storage.WebhookEvent{Provider: storage.ProviderGitHub, DeliveryID: deliveryID, Event: "pull_request", Action: action,
					Repository: repo, PullRequest: 1, HeadSHA: tc.headSHA, Payload: []byte(`{}`)})
				require.NoError(t, err)
				require.True(t, inserted)
				_, err = schemabotDB.ExecContext(ctx, "UPDATE webhook_events SET state = ?, completed_at = NOW() WHERE delivery_id = ?", state, deliveryID)
				require.NoError(t, err)
			}
			seedFinished("retarget-opened-delivery", "opened", storage.WebhookEventCompleted)
			seedFinished(retarget, "edited", tc.retargetState)
			info := &ghclient.PullRequestInfo{HeadSHA: tc.headSHA, BaseRef: "main", DefaultBranch: "main"}
			decision, err := h.evaluatePRTarget(ctx, installClient, repo, info)
			require.NoError(t, err)
			require.NoError(t, h.recordPRTargetObservation(ctx, repo, 1, info, decision, retarget))

			scanned, missing, synthesized := scan()
			require.Equal(t, 1, scanned)
			require.Zero(t, missing, "while the retarget delivery is stored, it proves the current target was evaluated")
			require.Zero(t, synthesized)

			// Four days later both deliveries are past the retention window.
			_, err = schemabotDB.ExecContext(ctx, "UPDATE webhook_events SET received_at = NOW() - INTERVAL 4 DAY")
			require.NoError(t, err)
			deleted, _, err := store.DeleteTerminalOlderThan(ctx, 72*time.Hour, storage.MaxWebhookEventPurgeBatch, storage.WebhookEventPurgeCursor{})
			require.NoError(t, err)
			assert.Equal(t, int64(1), deleted, "only the retarget delivery is purgeable")
			gone, err := store.GetByDeliveryID(ctx, storage.ProviderGitHub, retarget)
			require.NoError(t, err)
			require.Nil(t, gone, "the edited delivery does not count as head coverage, so the purge deletes it on age")
			kept, err := store.GetByDeliveryID(ctx, storage.ProviderGitHub, "retarget-opened-delivery")
			require.NoError(t, err)
			require.NotNil(t, kept, "the newest covering delivery of the PR is kept")

			recoveryGUID, err := h.recoveryDeliveryGUID(ctx, repo, 1, tc.headSHA, prTargetObservation(info, decision))
			require.NoError(t, err)
			scanned, missing, synthesized = scan()
			assert.Equal(t, 1, scanned)
			assert.Equal(t, 1, missing, "without the observed delivery the scan cannot prove the current target was evaluated")
			assert.Equal(t, 1, synthesized)
			require.Equal(t, 1, recoveryRows())

			claimed, err := store.FindNext(ctx, driver, time.Minute)
			require.NoError(t, err)
			require.NotNil(t, claimed)
			require.Equal(t, recoveryGUID, claimed.DeliveryID)
			h.driveClaimedDurableWebhook(ctx, 0, store, claimed)
			// The plan finishes after the delivery completes, so wait for what
			// it posts before reading its outcome or tearing the test down.
			select {
			case cr := <-result.checkRuns:
				assert.Equal(t, tc.replayConclusion, cr.Conclusion, "the recovery's Check Run")
			case <-time.After(webhookIntegrationPollDeadline):
				require.FailNow(t, "timed out waiting for the recovery's Check Run")
			}
			if tc.planComment {
				select {
				case body := <-result.comments:
					assert.Contains(t, body, "## Schema Change Plan")
					assert.Contains(t, body, tc.dbName)
				case <-time.After(webhookIntegrationPollDeadline):
					require.FailNow(t, "timed out waiting for the recovery's plan comment")
				}
			} else {
				select {
				case body := <-result.comments:
					require.FailNow(t, fmt.Sprintf("expected no plan comment for a failure replayed from the inbox, got: %s", body))
				case <-time.After(3 * time.Second):
				}
			}
			replayed, err := store.GetByDeliveryID(ctx, storage.ProviderGitHub, recoveryGUID)
			require.NoError(t, err)
			require.NotNil(t, replayed)
			assert.Equal(t, tc.replayState, replayed.State)
			observed, err := h.loadPRTargetObservation(ctx, repo, 1)
			require.NoError(t, err)
			require.NotNil(t, observed)
			assert.Equal(t, recoveryGUID, observed.DeliveryID, "the recovery is now the delivery the target observation names")

			scanned, missing, synthesized = scan()
			assert.Equal(t, 1, scanned)
			assert.Zero(t, missing, "the recovery proves the current target was evaluated")
			assert.Zero(t, synthesized)
			assert.Equal(t, 1, recoveryRows(), "the PR is planned once more, not once per scan")

			// Another retention window later, the recovery is the newest
			// delivery covering the head, so the purge keeps it and deletes
			// the opened delivery it supersedes.
			_, err = schemabotDB.ExecContext(ctx, "UPDATE webhook_events SET received_at = NOW() - INTERVAL 4 DAY")
			require.NoError(t, err)
			deleted, _, err = store.DeleteTerminalOlderThan(ctx, 72*time.Hour, storage.MaxWebhookEventPurgeBatch, storage.WebhookEventPurgeCursor{})
			require.NoError(t, err)
			assert.Equal(t, int64(1), deleted, "only the opened delivery is purgeable")
			kept, err = store.GetByDeliveryID(ctx, storage.ProviderGitHub, recoveryGUID)
			require.NoError(t, err)
			require.NotNil(t, kept, "the recovery covers the head and is the observed delivery, so the purge keeps it")
			gone, err = store.GetByDeliveryID(ctx, storage.ProviderGitHub, "retarget-opened-delivery")
			require.NoError(t, err)
			assert.Nil(t, gone, "the opened delivery is superseded by the recovery")
			scanned, missing, synthesized = scan()
			assert.Equal(t, 1, scanned)
			assert.Zero(t, missing, "the kept recovery still proves the current target was evaluated")
			assert.Zero(t, synthesized)
			assert.Equal(t, 1, recoveryRows(), "a later retention window plans the PR no more")
		})
	}
}
