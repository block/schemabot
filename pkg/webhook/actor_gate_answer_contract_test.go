package webhook

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// actorGateAnswerHandler is a handler whose actor gate admits only hubot, so
// mona is refused. The first failures comment posts are answered with 503 and
// every later one is recorded; posts counts every post. A listen-only handler
// has a GitHub client that refuses every write the way a listen-only
// repository does.
func actorGateAnswerHandler(t *testing.T, store storage.Storage, failures int, listenOnly bool) (h *Handler, comments chan string, posts *atomic.Int32) {
	t.Helper()
	cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
		cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
	})
	posts = &atomic.Int32{}
	comments = make(chan string, 4)
	if listenOnly {
		client := newGitHubClient(t, gh.WithTransport(refusingTransport{err: ghclient.ErrListenOnlyRepository}))
		return actorAuthStorageTestHandler(cfg, store, ghclient.NewInstallationClient(client, testLogger())), comments, posts
	}
	client, mux := setupGitHubServer(t)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, http.StatusServiceUnavailable, failures))
	return actorAuthStorageTestHandler(cfg, store, ghclient.NewInstallationClient(client, testLogger())), comments, posts
}

// A refusal from the actor gate is the command's answer, so a durable run
// whose answer post GitHub fails with a 503 reports it: the gate still blocks
// the command, and its error carries errAnswerNotPosted so the caller asks the
// driver to re-drive. A post that lands, a listen-only repository, and a run
// that is not durable (nothing re-drives it) block the command with no error.
// The not-authorized refusal and the database-not-configured refusal take the
// same path.
func TestEnforcePRCommandActorAuthorizationAnswerContract(t *testing.T) {
	cases := map[string]struct {
		database   string
		durable    bool
		failures   int
		listenOnly bool
		wantErr    bool
		wantPosts  int32
		wantAnswer string
	}{
		"a denied actor, durable, 503 on the post": {
			database: "orders", durable: true, failures: 1,
			wantErr: true, wantPosts: 1,
		},
		"a denied actor, durable, the post lands": {
			database: "orders", durable: true,
			wantPosts: 1, wantAnswer: "@mona is not authorized",
		},
		"a denied actor, durable, listen-only": {
			database: "orders", durable: true, listenOnly: true,
		},
		"a denied actor, synchronous, 503 on the post": {
			database: "orders", failures: 1,
			wantPosts: 1,
		},
		"an unconfigured database, durable, 503 on the post": {
			database: "payments", durable: true, failures: 1,
			wantErr: true, wantPosts: 1,
		},
		"an unconfigured database, durable, the post lands": {
			database: "payments", durable: true,
			wantPosts: 1, wantAnswer: "database `payments` is not configured",
		},
		"an unconfigured database, durable, listen-only": {
			database: "payments", durable: true, listenOnly: true,
		},
		"an unconfigured database, synchronous, 503 on the post": {
			database: "payments", failures: 1,
			wantPosts: 1,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h, comments, posts := actorGateAnswerHandler(t, nil, tc.failures, tc.listenOnly)
			cmd := CommandResult{Action: action.Apply, SuppressRetryComments: tc.durable}

			blocked, err := h.enforcePRCommandActorAuthorization(t.Context(), nil, "octocat/hello-world", 1, 12345, "mona", tc.database, storage.DatabaseTypeMySQL, "staging", action.Apply, cmd)

			assert.True(t, blocked, "a refusal always blocks the command")
			if tc.wantErr {
				require.ErrorIs(t, err, errAnswerNotPosted)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantPosts, posts.Load())
			if tc.wantAnswer != "" {
				assert.Contains(t, requireComment(t, comments, "gate refusal"), tc.wantAnswer)
			}
			assert.Empty(t, comments, "the refusal posts at most once")
		})
	}
}

// Every durable command the actor gate guards settles on the refusal its first
// attempt decided. mona is refused and GitHub answers the refusal with a 503.
// She is made an admin before the driver re-drives the delivery, so a re-drive
// that asked the gate again would now run the command. The re-drive posts the
// refusal the first attempt recorded on the delivery instead, and the command
// never runs (RV-3): a refusal ends the command, and a later comment is what
// runs it once she may.
func TestActorGateRefusalIsPostedNotDecidedAgainOnReDrive(t *testing.T) {
	cases := map[string]struct {
		store  func() *actorAuthStorage
		mux    func(*testing.T, *http.ServeMux)
		result CommandResult
		core   issueCommentCommandCore
		// unchanged checks that the command changed nothing.
		unchanged func(*testing.T, *actorAuthStorage)
	}{
		action.Apply: {
			store:  func() *actorAuthStorage { return &actorAuthStorage{locks: &actorAuthLockStore{}} },
			mux:    func(t *testing.T, mux *http.ServeMux) { registerApplyDiscoveryEndpoints(t, mux, "orders") },
			result: CommandResult{Action: action.Apply, Environment: "staging"},
			core: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
				return h.applyCommandCore(ctx, c.repo, c.pr, "staging", "", c.installationID, c.requestedBy, c.result)
			},
			unchanged: func(t *testing.T, st *actorAuthStorage) {
				assert.Empty(t, st.locks.acquired, "a refused apply takes no lock")
			},
		},
		action.Cutover: {
			store: func() *actorAuthStorage {
				apply := actorAuthRollbackApply()
				apply.State = state.Apply.WaitingForCutover
				apply.CompletedAt = nil
				return &actorAuthStorage{apply: apply, locks: &actorAuthLockStore{}}
			},
			result: CommandResult{Action: action.Cutover, ApplyID: "apply_abcd1234", Environment: "staging"},
			core: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
				return h.cutoverCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
			},
		},
		action.Rollback: {
			store: func() *actorAuthStorage {
				return &actorAuthStorage{apply: actorAuthRollbackApply(), locks: &actorAuthLockStore{}}
			},
			result: CommandResult{Action: action.Rollback, ApplyID: "apply_abcd1234", Environment: "staging"},
			core: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
				return h.rollbackCommandCore(ctx, c.repo, c.pr, c.installationID, c.requestedBy, c.result)
			},
			unchanged: func(t *testing.T, st *actorAuthStorage) {
				assert.Empty(t, st.locks.acquired, "a refused rollback takes no lock")
			},
		},
		action.RollbackConfirm: {
			store: func() *actorAuthStorage {
				return &actorAuthStorage{plan: rollbackAuthPlan(), locks: &actorAuthLockStore{locks: []*storage.Lock{{
					DatabaseName: "orders", DatabaseType: storage.DatabaseTypeMySQL, Owner: "octocat/hello-world#1",
					Repository: "octocat/hello-world", PullRequest: 1, PendingPlanID: rollbackPendingPlanID("rollback-plan-auth"),
				}}}}
			},
			result: CommandResult{Action: action.RollbackConfirm, Environment: "staging"},
			core: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
				return h.rollbackConfirmCommandCore(ctx, c.repo, c.pr, "staging", c.installationID, c.requestedBy, c.result)
			},
			unchanged: func(t *testing.T, st *actorAuthStorage) {
				assert.Empty(t, st.locks.releasedIfPending, "a refused rollback-confirm runs nothing and keeps the pinned lock")
			},
		},
		action.Unlock: {
			store: func() *actorAuthStorage {
				return &actorAuthStorage{locks: &actorAuthLockStore{locks: []*storage.Lock{{
					DatabaseName: "orders", DatabaseType: storage.DatabaseTypeMySQL, Owner: "cli:dev@workstation",
				}}}}
			},
			result: CommandResult{Action: action.Unlock, Force: true, Database: "orders"},
			core: func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
				return h.unlockCommandCore(ctx, time.Now(), c.repo, c.pr, c.installationID, c.requestedBy, c.result)
			},
			unchanged: func(t *testing.T, st *actorAuthStorage) {
				assert.Empty(t, st.locks.releasedByID, "a refused unlock releases no lock")
			},
		},
	}
	for command, tc := range cases {
		t.Run(command, func(t *testing.T) {
			cfg := actorAuthTestConfig(true, func(cfg *api.ServerConfig) {
				cfg.PRCommandAuthorization.AdminUsers = []string{"hubot"}
			})
			client, mux := setupGitHubServer(t)
			posts := &atomic.Int32{}
			comments := make(chan string, 4)
			mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, http.StatusServiceUnavailable, 1))
			if tc.mux != nil {
				tc.mux(t, mux)
			}
			events := &answerRecordingEvents{}
			st := tc.store()
			st.events = events
			h := actorAuthStorageTestHandler(cfg, st, ghclient.NewInstallationClient(client, testLogger()))
			result := tc.result
			result.SuppressRetryComments = true
			result.Delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
			result.DeliveryID = result.Delivery.DeliveryID
			c := durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "mona", result: result}

			retry, err := h.runDurableCommandCore(t.Context(), tc.core, c)
			require.ErrorIs(t, err, errAnswerNotPosted)
			require.True(t, retry, "a refusal GitHub did not take is re-driven")
			require.Len(t, events.recorded, 1, "the refusal is recorded before its first post")

			cfg.PRCommandAuthorization.AdminUsers = append(cfg.PRCommandAuthorization.AdminUsers, "mona")
			retry, err = h.runDurableCommandCore(t.Context(), tc.core, c)

			require.NoError(t, err)
			assert.False(t, retry)
			body := requireComment(t, comments, command+" re-driven refusal")
			assert.Contains(t, body, "@mona is not authorized")
			assert.Equal(t, events.recorded[0], body, "the re-drive posts the refusal the first attempt decided")
			assert.Empty(t, comments, "the refusal posts once")
			assert.EqualValues(t, 2, posts.Load())
			if tc.unchanged != nil {
				tc.unchanged(t, st)
			}
		})
	}
}
