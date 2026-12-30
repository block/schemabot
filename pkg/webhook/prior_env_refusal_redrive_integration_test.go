//go:build integration

package webhook

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// refusedProductionCommandCores are the production commands a refusal must
// settle: apply, and apply-confirm of the plan the lock pins.
var refusedProductionCommandCores = map[string]issueCommentCommandCore{
	action.Apply: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.applyCommandCore(ctx, c.repo, c.pr, "production", "", c.installationID, c.requestedBy, c.result)
	},
	action.ApplyConfirm: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
		return h.applyConfirmCommandCore(ctx, c.repo, c.pr, "production", "", c.installationID, c.requestedBy, c.result)
	},
}

// refusedRedrive is one durable delivery of a production command whose first
// refusal GitHub answers with a 503, run through runDurableCommandCore the way
// the driver runs it.
type refusedRedrive struct {
	svc    *api.Service
	h      *Handler
	result *planFlowResult
	posts  *atomic.Int32
	events storage.WebhookEventStore
	core   issueCommentCommandCore
	first  *storage.WebhookEvent
	// requestedAt is when the command's comment was written. Every attempt at
	// the delivery carries the same time, and the comment is written after the
	// plan it confirms. Storage rounds a plan's time to the nearest second, and
	// apply-confirm refuses a plan stored in its own comment's second or later.
	requestedAt time.Time
	// mux serves GitHub routes a test adds beyond the plan's.
	mux *http.ServeMux
}

// newRefusedRedrive queues "schemabot <command> -e production" for dbName on
// a fresh inbox. configure runs on the service before the handler is built.
func newRefusedRedrive(t *testing.T, command, dbName string, configure func(*api.Service)) *refusedRedrive {
	t.Helper()
	svc := setupE2EService(t, dbName)
	configureE2EServiceEnvironments(t, svc, dbName, "production")
	if configure != nil {
		configure(svc)
	}
	if command == action.ApplyConfirm {
		seedPendingConfirmation(t, svc, dbName, dbName+"_p1", "production")
	}
	r := &refusedRedrive{svc: svc, posts: &atomic.Int32{}, core: refusedProductionCommandCores[command], mux: http.NewServeMux()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == http.MethodPost && req.URL.Path == "/repos/octocat/hello-world/issues/1/comments" && r.posts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		r.mux.ServeHTTP(w, req)
	}))
	t.Cleanup(server.Close)
	r.result = setupFakeGitHubForPlan(t, r.mux, map[string]string{"users.sql": confirmEnvironmentUsersSQL},
		fmt.Sprintf("database: %s\ntype: mysql\n", dbName), dbName)
	r.h = newE2EHandler(t, svc, newFakeGitHubClient(t, server.URL))

	// The inbox is shared across this package's tests, so leftover rows
	// would otherwise be claimed ahead of this delivery.
	schemabot, err := sql.Open("block-mysql", e2eSchemabotDSN)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(schemabot) })
	_, err = schemabot.ExecContext(t.Context(), "DELETE FROM webhook_events")
	require.NoError(t, err)
	r.events = svc.Storage().WebhookEvents()
	event := durableIssueCommentEvent("schemabot " + command + " -e production")
	event.DeliveryID = "redrive-" + command
	inserted, err := r.events.Create(t.Context(), event)
	require.NoError(t, err)
	require.True(t, inserted)
	return r
}

func (r *refusedRedrive) claim(t *testing.T) *storage.WebhookEvent {
	t.Helper()
	claimed, err := r.events.FindNext(t.Context(), "refused-redrive/webhook-driver-0", time.Minute)
	require.NoError(t, err)
	require.NotNil(t, claimed)
	return claimed
}

func (r *refusedRedrive) attempt(t *testing.T, command string, claimed *storage.WebhookEvent) (bool, error) {
	t.Helper()
	return r.h.runDurableCommandCore(t.Context(), r.core, durableCommand{
		repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "testuser",
		result: CommandResult{Action: command, Environment: "production", CommentID: 42,
			DeliveryID: claimed.DeliveryID, Delivery: claimed, RequestedAt: r.requestedAt, SuppressRetryComments: true},
	})
}

// refuseFirst runs the first attempt, which must be refused with its answer
// unposted and start no apply.
func (r *refusedRedrive) refuseFirst(t *testing.T, command, dbName string) {
	t.Helper()
	r.requestedAt = time.Now().Add(2 * time.Second)
	r.first = r.claim(t)
	retry, err := r.attempt(t, command, r.first)
	require.ErrorIs(t, err, errAnswerNotPosted)
	require.True(t, retry, "a refusal GitHub did not take is re-driven")
	require.Empty(t, appliesForDatabase(t, r.svc, dbName), "the first attempt is refused")
}

// redriveAfterRepin pins a newer plan on the lock for apply-confirm, as a
// later apply does, then runs the re-drive. It must post the recorded refusal
// once and start no production apply.
func (r *refusedRedrive) redriveAfterRepin(t *testing.T, command, dbName, want string) {
	t.Helper()
	if command == action.ApplyConfirm {
		seedConfirmationPlan(t, r.svc, dbName, dbName+"_p2", "production")
		require.NoError(t, r.svc.Storage().Locks().ForceRelease(t.Context(), dbName, "mysql"))
		require.NoError(t, r.svc.Storage().Locks().Acquire(t.Context(), &storage.Lock{
			DatabaseName: dbName, DatabaseType: "mysql", Repository: "octocat/hello-world",
			PullRequest: 1, Owner: "octocat/hello-world#1", PendingPlanID: dbName + "_p2",
		}))
	}
	require.NoError(t, r.events.Release(t.Context(), r.first.ID, r.first.LeaseToken))
	second := r.claim(t)
	require.NotEmpty(t, second.CommandAnswer, "the first attempt recorded its refusal on the delivery")
	retry, err := r.attempt(t, command, second)
	require.NoError(t, err)
	assert.False(t, retry)

	assert.Empty(t, appliesForDatabase(t, r.svc, dbName), "the retry of a refused command started a production apply")
	assert.EqualValues(t, 2, r.posts.Load(), "the retry posts only the recorded refusal")
	assert.Equal(t, second.CommandAnswer, awaitCommentContaining(t, r.result, want), "the retry posts the refusal the first attempt decided")
}

// A production command is refused because staging has pending changes, and
// GitHub answers the refusal with a 503. Staging goes clean before the durable
// driver retries, and for apply-confirm a newer plan is pinned on the lock
// meanwhile. The first attempt recorded its refusal on the delivery, so the
// retry posts that refusal and starts no production apply: the command was
// refused, and nobody confirmed the newer plan (RV-3).
func TestE2ERefusedProductionCommandDoesNotApplyOnRedrive(t *testing.T) {
	for command := range refusedProductionCommandCores {
		t.Run(command, func(t *testing.T) {
			dbName := "refused_redrive_" + map[string]string{action.Apply: "apply", action.ApplyConfirm: "confirm"}[command]
			r := newRefusedRedrive(t, command, dbName, func(svc *api.Service) {
				seedCheck(t, svc, dbName, "staging", "action_required")
				seedCheck(t, svc, dbName, "production", "action_required")
			})

			r.refuseFirst(t, command, dbName)
			seedCheck(t, r.svc, dbName, "staging", "success")
			r.redriveAfterRepin(t, command, dbName, "staging")
		})
	}
}

// A production command from someone outside the database's operator team is
// refused, and GitHub answers the refusal with a 503. They join the team
// before the durable driver retries, and for apply-confirm a newer plan is
// pinned on the lock meanwhile. The first attempt recorded the refusal on the
// delivery, so the retry posts it and starts no production apply: a refusal
// ends the command, and a later comment is what runs it once they may (RV-3).
func TestE2EUnauthorizedProductionCommandDoesNotApplyOnRedrive(t *testing.T) {
	for command := range refusedProductionCommandCores {
		t.Run(command, func(t *testing.T) {
			dbName := "denied_redrive_" + map[string]string{action.Apply: "apply", action.ApplyConfirm: "confirm"}[command]
			r := newRefusedRedrive(t, command, dbName, func(svc *api.Service) {
				config := svc.Config()
				config.PRCommandAuthorization.Enabled = true
				db := config.Databases[dbName]
				db.OperatorTeams = []string{"octocat/operators"}
				config.Databases[dbName] = db
				seedCheck(t, svc, dbName, "staging", "success")
				seedCheck(t, svc, dbName, "production", "action_required")
			})
			if command == action.Apply {
				t.Cleanup(func() { _ = r.svc.Storage().Locks().ForceRelease(t.Context(), dbName, "mysql") })
			}
			member := &atomic.Bool{}
			r.mux.HandleFunc("GET /orgs/octocat/teams/operators/memberships/testuser", func(w http.ResponseWriter, _ *http.Request) {
				if !member.Load() {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]string{"state": "active"}))
			})
			r.mux.HandleFunc("GET /orgs/octocat/teams/operators", func(w http.ResponseWriter, _ *http.Request) {
				assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{"id": 1, "slug": "operators"}))
			})

			r.refuseFirst(t, command, dbName)
			member.Store(true)
			r.redriveAfterRepin(t, command, dbName, "is not authorized")
		})
	}
}
