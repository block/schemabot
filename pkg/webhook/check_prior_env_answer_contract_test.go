package webhook

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
)

// priorEnvAnswerTestHandler is a handler for octocat/hello-world whose first
// failures comment posts are answered with status. The server owns production
// and canary, and its promotion order is staging then production, so canary is
// absent from the order and staging is a prior environment with no stored
// check. posts counts every comment post.
func priorEnvAnswerTestHandler(t *testing.T, listenOnly bool, status, failures int) (h *Handler, comments chan string, posts *atomic.Int32) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	comments = make(chan string, 2)
	posts = &atomic.Int32{}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, status, failures))

	if listenOnly {
		// The listen-only guard refuses the write in the transport, below the
		// client methods.
		client = newGitHubClient(t, gh.WithTransport(refusingTransport{
			err: fmt.Errorf("POST create_issue_comment for octocat/hello-world: %w", ghclient.ErrListenOnlyRepository),
		}))
	}

	service := api.New(&emptyStorage{}, &api.ServerConfig{
		AllowedEnvironments: []string{"production", "canary"},
		EnvironmentOrder:    []string{"staging", "production"},
	}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })

	h = &Handler{
		service:                    service,
		ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, testLogger())}),
		logger:                     testLogger(),
		priorEnvCheckMaxAttempts:   1,
		priorEnvCheckRetryInterval: time.Nanosecond,
	}
	return h, comments, posts
}

// A prior-environment block ends the command, so the block comment is its
// answer. When GitHub refuses that comment with a 503 under the durable driver,
// the gate still reports the block and also returns an error wrapping
// errAnswerNotPosted, which the apply callers return as a retryable error so
// the re-drive posts the answer again. A post that landed, a listen-only
// repository and a synchronous run end the command with no error.
func TestCheckPriorEnvironmentsAnswerPostFailureIsRetryable(t *testing.T) {
	const (
		repo = "octocat/hello-world"
		pr   = 1
	)
	unlisted := func(h *Handler, result CommandResult) (bool, error) {
		return h.checkPriorEnvironments(t.Context(), repo, pr, "abc123",
			"orders", "mysql", "canary", []string{"canary"}, 12345, result, testApplyRetry)
	}
	missingLocalCheck := func(h *Handler, result CommandResult) (bool, error) {
		return h.checkPriorEnvViaLocal(t.Context(), repo, pr, "abc123",
			"orders", "mysql", "production", "staging", 12345, result, testApplyRetry)
	}
	durable := CommandResult{SuppressRetryComments: true}

	cases := []struct {
		name       string
		gate       func(*Handler, CommandResult) (bool, error)
		result     CommandResult
		listenOnly bool
		status     int
		failures   int
		wantErr    bool
		wantPosts  int32
		wantBody   string
	}{
		{
			name: "unlisted environment, durable, GitHub answers 503", gate: unlisted, result: durable,
			status: http.StatusServiceUnavailable, failures: 1, wantErr: true, wantPosts: 1,
		},
		{
			name: "unlisted environment, durable, post lands", gate: unlisted, result: durable,
			wantPosts: 1, wantBody: "is not in the configured promotion order",
		},
		{
			name: "unlisted environment, durable, listen-only", gate: unlisted, result: durable, listenOnly: true,
		},
		{
			name: "unlisted environment, synchronous, GitHub answers 503", gate: unlisted,
			status: http.StatusServiceUnavailable, failures: 1, wantPosts: 1,
		},
		{
			name: "missing local prior check, durable, GitHub answers 503", gate: missingLocalCheck, result: durable,
			status: http.StatusServiceUnavailable, failures: 1, wantErr: true, wantPosts: 1,
		},
		{
			name: "missing local prior check, durable, post lands", gate: missingLocalCheck, result: durable,
			wantPosts: 1, wantBody: "staging",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, comments, posts := priorEnvAnswerTestHandler(t, tc.listenOnly, tc.status, tc.failures)

			blocked, err := tc.gate(h, tc.result)

			assert.True(t, blocked, "the gate's block must reach the caller whatever happened to the answer")
			if tc.wantErr {
				require.ErrorIs(t, err, errAnswerNotPosted)
				assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantPosts, posts.Load())
			if tc.wantBody != "" {
				assert.Contains(t, requireComment(t, comments, "prior environment block answer"), tc.wantBody)
			}
			assert.Empty(t, comments, "no further comment is posted")
		})
	}
}
