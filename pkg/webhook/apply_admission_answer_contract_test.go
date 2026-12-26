package webhook

import (
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// applyAdmissionAnswerCase is one terminal answer apply or apply-confirm gives
// during admission: the server config and storage that lead the command to it,
// the GitHub routes it needs, how to run the command core, and a line of the
// comment that answers it.
type applyAdmissionAnswerCase struct {
	name    string
	cfg     *api.ServerConfig
	store   storage.Storage
	serve   func(t *testing.T, mux *http.ServeMux)
	run     func(t *testing.T, h *Handler, result CommandResult) (bool, error)
	comment string
}

func runApplyCore(database string) func(*testing.T, *Handler, CommandResult) (bool, error) {
	return func(t *testing.T, h *Handler, result CommandResult) (bool, error) {
		result.Action = action.Apply
		return h.applyCommandCore(t.Context(), "octocat/hello-world", 1, "staging", database, 12345, "hubot", result)
	}
}

func runApplyConfirmCore(t *testing.T, h *Handler, result CommandResult) (bool, error) {
	result.Action = action.ApplyConfirm
	return h.applyConfirmCommandCore(t.Context(), "octocat/hello-world", 1, "staging", "", 12345, "hubot", result)
}

// applyAdmissionAnswerCases lists every refusal admission answers for a
// command: each ends the command with a comment and no further work.
func applyAdmissionAnswerCases() []applyAdmissionAnswerCase {
	serveGateDiscovery := func(t *testing.T, mux *http.ServeMux) {
		registerApplyDiscoveryEndpoints(t, mux, "orders")
		registerCheckStatusRESTHandlers(mux, nil)
	}
	return []applyAdmissionAnswerCase{
		{
			name:    "a database this deployment does not serve",
			cfg:     nonAggregateConfig(),
			store:   &emptyStorage{},
			serve:   func(*testing.T, *http.ServeMux) {},
			run:     runApplyCore("orders"),
			comment: "Database Not Configured",
		},
		{
			name:    "a schema request the PR's config fails",
			cfg:     nonAggregateConfig(),
			store:   &emptyStorage{},
			serve:   func(t *testing.T, mux *http.ServeMux) { serveSchemaConfigForDatabase(t, mux, "orders") },
			run:     runApplyCore(""),
			comment: "Database Not Configured",
		},
		{
			name:  "a PR whose target is excluded",
			cfg:   &api.ServerConfig{SkipUnrequiredBranches: true},
			store: &emptyStorage{},
			serve: func(t *testing.T, mux *http.ServeMux) {
				var base atomic.Value
				base.Store("parent")
				serveMutablePRTarget(t, mux, &base)
				serveUnrequiredTarget(t, mux)
			},
			run:     runApplyCore(""),
			comment: "This PR targets `parent`",
		},
		{
			name: "a PR without the approval the review gate needs",
			cfg: reviewGateTestConfig(func(cfg *api.ServerConfig) {
				db := cfg.Databases["orders"]
				db.OperatorUsers = []string{"bob"}
				cfg.Databases["orders"] = db
			}),
			store: &emptyStorage{},
			serve: func(t *testing.T, mux *http.ServeMux) {
				serveGateDiscovery(t, mux)
				registerReviewsEndpoint(mux, nil)
			},
			run:     runApplyCore(""),
			comment: "Review Required",
		},
		{
			name: "a lock another PR holds",
			cfg:  actorAuthTestConfig(false),
			store: &actorAuthStorage{locks: &actorAuthLockStore{locks: []*storage.Lock{
				func() *storage.Lock {
					lock := applyConfirmContractLock("octocat/hello-world#2", "plan_confirm123")
					lock.PullRequest = 2
					return lock
				}(),
			}}},
			serve: func(t *testing.T, mux *http.ServeMux) {
				serveGateDiscovery(t, mux)
				registerCurrentBaseSchema(t, mux)
			},
			run:     runApplyConfirmCore,
			comment: "**Locked by**: [octocat/hello-world#2]",
		},
	}
}

// failingPostApplyHandler is an apply handler whose first failures comment
// posts are answered with status. posts counts every post.
func failingPostApplyHandler(t *testing.T, tc applyAdmissionAnswerCase, status, failures int) (h *Handler, comments chan string, posts *atomic.Int32) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	tc.serve(t, mux)
	posts = &atomic.Int32{}
	comments = make(chan string, 4)
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, status, failures))
	installClient := ghclient.NewInstallationClient(client, testLogger())
	installClient.SetConfigDirHints(tc.cfg)
	return actorAuthStorageTestHandler(tc.cfg, tc.store, installClient), comments, posts
}

// When GitHub fails to take the comment that refuses an apply or apply-confirm
// during admission, a durable run reports the delivery as retryable instead of
// completing it with nothing on the PR. The next attempt reaches the same
// refusal, posts it once, and completes.
func TestApplyAdmissionAnswerIsReDrivenWhenGitHubRefusesIt(t *testing.T) {
	for _, tc := range applyAdmissionAnswerCases() {
		t.Run(tc.name, func(t *testing.T) {
			h, comments, posts := failingPostApplyHandler(t, tc, http.StatusServiceUnavailable, 1)
			durable := CommandResult{SuppressRetryComments: true}

			retry, err := tc.run(t, h, durable)

			require.Error(t, err)
			assert.True(t, retry, "an answer GitHub failed to take must keep the delivery retryable")
			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.Empty(t, comments)

			retry, err = tc.run(t, h, durable)

			require.NoError(t, err)
			assert.False(t, retry, "the answer landed, so the delivery is done")
			assert.Contains(t, requireComment(t, comments, "re-driven admission answer"), tc.comment)
			assert.Empty(t, comments, "the answer is posted once")
			assert.EqualValues(t, 2, posts.Load())
		})
	}
}

// Nothing re-drives a command run synchronously, so a failed answer post is
// logged and the command still ends.
func TestApplyAdmissionAnswerPostFailureIsNotRetriedSynchronously(t *testing.T) {
	for _, tc := range applyAdmissionAnswerCases() {
		t.Run(tc.name, func(t *testing.T) {
			h, comments, posts := failingPostApplyHandler(t, tc, http.StatusServiceUnavailable, 1)

			retry, err := tc.run(t, h, CommandResult{})

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Empty(t, comments)
			assert.EqualValues(t, 1, posts.Load())
		})
	}
}

// A post GitHub rejects outright is rejected the same way on every attempt, so
// the durable run ends the command instead of asking for a re-drive.
func TestApplyAdmissionAnswerRejectedByGitHubIsNotRetried(t *testing.T) {
	for _, tc := range applyAdmissionAnswerCases() {
		t.Run(tc.name, func(t *testing.T) {
			h, comments, posts := failingPostApplyHandler(t, tc, http.StatusUnprocessableEntity, 1)

			retry, err := tc.run(t, h, CommandResult{SuppressRetryComments: true})

			require.NoError(t, err)
			assert.False(t, retry)
			assert.Empty(t, comments)
			assert.EqualValues(t, 1, posts.Load())
		})
	}
}
