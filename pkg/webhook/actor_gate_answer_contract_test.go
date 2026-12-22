package webhook

import (
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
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

// A durable unlock by a denied actor, whose refusal GitHub fails to take with
// a 503, returns retry=true with the error naming the unposted answer, so the
// delivery is re-driven instead of completing with nothing on the PR. The
// re-driven attempt, where the post lands, answers once and completes, and
// releases no lock.
func TestUnlockCommandCoreReDrivesAGateRefusalGitHubRefused(t *testing.T) {
	locks := &actorAuthLockStore{locks: []*storage.Lock{{
		DatabaseName: "orders",
		DatabaseType: storage.DatabaseTypeMySQL,
		Owner:        "cli:dev@workstation",
	}}}
	h, comments, posts := actorGateAnswerHandler(t, &actorAuthStorage{locks: locks}, 1, false)
	cmd := CommandResult{Action: action.Unlock, Force: true, Database: "orders", SuppressRetryComments: true}

	retry, err := h.unlockCommandCore(t.Context(), time.Now(), "octocat/hello-world", 1, 12345, "mona", cmd)
	require.ErrorIs(t, err, errAnswerNotPosted)
	assert.True(t, retry, "the refusal did not reach the PR, so the delivery must be retried")
	assert.Empty(t, comments)

	retry, err = h.unlockCommandCore(t.Context(), time.Now(), "octocat/hello-world", 1, 12345, "mona", cmd)
	require.NoError(t, err)
	assert.False(t, retry)
	assert.Contains(t, requireComment(t, comments, "unlock refusal"), "@mona is not authorized")
	assert.Empty(t, comments, "the refusal posts once")
	assert.EqualValues(t, 2, posts.Load())
	assert.Empty(t, locks.releasedByID, "a refused unlock must not release any lock")
}
