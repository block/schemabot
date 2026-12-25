//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// A production command is refused because staging has pending changes, and
// GitHub answers the refusal with a 503. Staging goes clean before the durable
// driver retries, and for apply-confirm a newer plan is pinned on the lock
// meanwhile. The first attempt recorded its refusal on the delivery, so the
// retry posts that refusal and starts no production apply: the command was
// refused, and nobody confirmed the newer plan (RV-3).
func TestE2ERefusedProductionCommandDoesNotApplyOnRedrive(t *testing.T) {
	cores := map[string]issueCommentCommandCore{
		action.Apply: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
			return h.applyCommandCore(ctx, c.repo, c.pr, "production", "", c.installationID, c.requestedBy, c.result)
		},
		action.ApplyConfirm: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
			return h.applyConfirmCommandCore(ctx, c.repo, c.pr, "production", "", c.installationID, c.requestedBy, c.result)
		},
	}
	for command, core := range cores {
		t.Run(command, func(t *testing.T) {
			dbName := "refused_redrive_" + map[string]string{action.Apply: "apply", action.ApplyConfirm: "confirm"}[command]
			svc := setupE2EService(t, dbName)
			configureE2EServiceEnvironments(t, svc, dbName, "production")
			seedCheck(t, svc, dbName, "staging", "action_required")
			seedCheck(t, svc, dbName, "production", "action_required")
			if command == action.ApplyConfirm {
				seedPendingConfirmation(t, svc, dbName, dbName+"_p1", "production")
			}

			mux := http.NewServeMux()
			posts := &atomic.Int32{}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Path == "/repos/octocat/hello-world/issues/1/comments" && posts.Add(1) == 1 {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				mux.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			result := setupFakeGitHubForPlan(t, mux, map[string]string{"users.sql": confirmEnvironmentUsersSQL},
				fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
			h := newE2EHandler(t, svc, newFakeGitHubClient(t, server.URL))

			// The inbox is shared across this package's tests, so leftover
			// rows would otherwise be claimed ahead of this delivery.
			schemabot, err := sql.Open("block-mysql", e2eSchemabotDSN)
			require.NoError(t, err)
			t.Cleanup(func() { utils.CloseAndLog(schemabot) })
			_, err = schemabot.ExecContext(t.Context(), "DELETE FROM webhook_events")
			require.NoError(t, err)
			events := svc.Storage().WebhookEvents()
			event := durableIssueCommentEvent("schemabot " + command + " -e production")
			event.DeliveryID = "redrive-" + command
			inserted, err := events.Create(t.Context(), event)
			require.NoError(t, err)
			require.True(t, inserted)
			claim := func() *storage.WebhookEvent {
				claimed, err := events.FindNext(t.Context(), "refused-redrive/webhook-driver-0", time.Minute)
				require.NoError(t, err)
				require.NotNil(t, claimed)
				return claimed
			}
			attempt := func(claimed *storage.WebhookEvent) (bool, error) {
				return h.runDurableCommandCore(t.Context(), core, durableCommand{
					repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "testuser",
					result: CommandResult{Action: command, Environment: "production", CommentID: 42,
						DeliveryID: claimed.DeliveryID, Delivery: claimed, RequestedAt: time.Now(), SuppressRetryComments: true},
				})
			}

			first := claim()
			retry, err := attempt(first)
			require.ErrorIs(t, err, errAnswerNotPosted)
			require.True(t, retry, "a refusal GitHub did not take is re-driven")
			require.Empty(t, appliesForDatabase(t, svc, dbName), "the first attempt is refused")

			seedCheck(t, svc, dbName, "staging", "success")
			if command == action.ApplyConfirm {
				seedConfirmationPlan(t, svc, dbName, dbName+"_p2", "production")
				require.NoError(t, svc.Storage().Locks().ForceRelease(t.Context(), dbName, "mysql"))
				require.NoError(t, svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
					DatabaseName: dbName, DatabaseType: "mysql", Repository: "octocat/hello-world",
					PullRequest: 1, Owner: "octocat/hello-world#1", PendingPlanID: dbName + "_p2",
				}))
			}

			require.NoError(t, events.Release(t.Context(), first.ID, first.LeaseToken))
			second := claim()
			require.NotEmpty(t, second.CommandAnswer, "the first attempt recorded its refusal on the delivery")
			retry, err = attempt(second)
			require.NoError(t, err)
			assert.False(t, retry)

			assert.Empty(t, appliesForDatabase(t, svc, dbName), "the retry of a refused command started a production apply")
			assert.EqualValues(t, 2, posts.Load(), "the retry posts only the recorded refusal")
			assert.Equal(t, second.CommandAnswer, awaitCommentContaining(t, result, "staging"), "the retry posts the refusal the first attempt decided")
		})
	}
}
