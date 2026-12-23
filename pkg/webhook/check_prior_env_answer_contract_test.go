package webhook

import (
	"context"
	"encoding/json"
	"errors"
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
	"github.com/block/schemabot/pkg/storage"
)

// answerRecordingEvents records the answers a command writes on its delivery.
// recordErr, when set, is returned in place of the write.
type answerRecordingEvents struct {
	storage.WebhookEventStore
	recordErr error
	recorded  []string
}

func (s *answerRecordingEvents) RecordCommandAnswer(_ context.Context, _ int64, _ string, answer string) error {
	if s.recordErr != nil {
		return s.recordErr
	}
	s.recorded = append(s.recorded, answer)
	return nil
}

// priorEnvAnswerStorage serves events as the webhook event store and nothing
// else, which is all the prior-environment gate reads from storage.
type priorEnvAnswerStorage struct {
	emptyStorage
	events storage.WebhookEventStore
}

func (s *priorEnvAnswerStorage) WebhookEvents() storage.WebhookEventStore { return s.events }

// priorEnvAnswerTestHandler is a handler for octocat/hello-world whose first
// failures comment posts are answered with status. The server owns production
// and canary, and its promotion order is staging then production, so canary is
// absent from the order and staging is a prior environment owned by another
// deployment. Its SchemaBot (staging) Check Run on the PR head failed, and
// SchemaBot keeps no stored check for it either. posts counts every comment
// post.
func priorEnvAnswerTestHandler(t *testing.T, events storage.WebhookEventStore, listenOnly bool, status, failures int) (h *Handler, comments chan string, posts *atomic.Int32) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	comments = make(chan string, 2)
	posts = &atomic.Int32{}
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, status, failures))
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"head": map[string]any{"sha": "abc123", "ref": "feature"},
			"base": map[string]any{"sha": "base123", "ref": "main", "repo": map[string]any{"default_branch": "main"}},
			"user": map[string]any{"login": "testuser"},
		})
	})
	mux.HandleFunc("GET /repos/octocat/hello-world/commits/abc123/check-runs", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total_count": 1,
			"check_runs": []map[string]any{
				{"id": 1, "name": "SchemaBot (staging)", "status": "completed", "conclusion": "failure", "app": map[string]any{"slug": "schemabot"}},
			},
		})
	})

	if listenOnly {
		// The listen-only guard refuses the write in the transport, below the
		// client methods.
		client = newGitHubClient(t, gh.WithTransport(refusingTransport{
			err: fmt.Errorf("POST create_issue_comment for octocat/hello-world: %w", ghclient.ErrListenOnlyRepository),
		}))
	}

	service := api.New(&priorEnvAnswerStorage{events: events}, &api.ServerConfig{
		AllowedEnvironments: []string{"production", "canary"},
		EnvironmentOrder:    []string{"staging", "production"},
	}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })

	h = &Handler{
		service:                    service,
		ghClients:                  ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")}),
		logger:                     testLogger(),
		priorEnvCheckMaxAttempts:   1,
		priorEnvCheckRetryInterval: time.Nanosecond,
	}
	return h, comments, posts
}

// A prior-environment block ends the command, so the block comment is its
// answer. Under the durable driver the gate records the block on the delivery
// before posting it. When GitHub refuses that comment with a 503, the gate
// still reports the block and also returns an error wrapping
// errAnswerNotPosted, which the apply callers return as a retryable error, and
// the re-drive posts the recorded block instead of running the gate again. A
// post that landed, a listen-only repository and a synchronous run end the
// command with no error. When the block cannot be recorded, it is posted once
// and the command ends, since a re-drive without the record would run the gate
// again.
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
	failedRemoteCheck := func(h *Handler, result CommandResult) (bool, error) {
		return h.checkPriorEnvironments(t.Context(), repo, pr, "abc123",
			"orders", "mysql", "production", []string{"staging", "production"}, 12345, result, testApplyRetry)
	}
	durable := CommandResult{SuppressRetryComments: true, Delivery: &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}}

	cases := []struct {
		name       string
		gate       func(*Handler, CommandResult) (bool, error)
		result     CommandResult
		listenOnly bool
		status     int
		failures   int
		recordErr  error
		wantErr    bool
		wantPosts  int32
		wantBody   string
		// wantRecorded is a phrase the recorded block holds, or "" when
		// nothing is recorded.
		wantRecorded string
	}{
		{
			name: "unlisted environment, durable, GitHub answers 503", gate: unlisted, result: durable,
			status: http.StatusServiceUnavailable, failures: 1, wantErr: true, wantPosts: 1,
			wantRecorded: "is not in the configured promotion order",
		},
		{
			name: "unlisted environment, durable, post lands", gate: unlisted, result: durable,
			wantPosts: 1, wantBody: "is not in the configured promotion order", wantRecorded: "is not in the configured promotion order",
		},
		{
			name: "unlisted environment, durable, listen-only", gate: unlisted, result: durable, listenOnly: true,
			wantRecorded: "is not in the configured promotion order",
		},
		{
			name: "unlisted environment, synchronous, GitHub answers 503", gate: unlisted,
			status: http.StatusServiceUnavailable, failures: 1, wantPosts: 1,
		},
		{
			name: "missing local prior check, durable, GitHub answers 503", gate: missingLocalCheck, result: durable,
			status: http.StatusServiceUnavailable, failures: 1, wantErr: true, wantPosts: 1, wantRecorded: "staging",
		},
		{
			name: "missing local prior check, durable, post lands", gate: missingLocalCheck, result: durable,
			wantPosts: 1, wantBody: "staging", wantRecorded: "staging",
		},
		{
			name: "failed prior check on another deployment, durable, GitHub answers 503", gate: failedRemoteCheck, result: durable,
			status: http.StatusServiceUnavailable, failures: 1, wantErr: true, wantPosts: 1, wantRecorded: "staging",
		},
		{
			name: "failed prior check on another deployment, durable, post lands", gate: failedRemoteCheck, result: durable,
			wantPosts: 1, wantBody: "staging", wantRecorded: "staging",
		},
		{
			name: "missing local prior check, durable, record fails, GitHub answers 503", gate: missingLocalCheck, result: durable,
			status: http.StatusServiceUnavailable, failures: 1, recordErr: errors.New("storage unavailable"), wantPosts: 1,
		},
		{
			name: "missing local prior check, durable, record fails, post lands", gate: missingLocalCheck, result: durable,
			recordErr: errors.New("storage unavailable"), wantPosts: 1, wantBody: "staging",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			events := &answerRecordingEvents{recordErr: tc.recordErr}
			h, comments, posts := priorEnvAnswerTestHandler(t, events, tc.listenOnly, tc.status, tc.failures)

			blocked, err := tc.gate(h, tc.result)

			assert.True(t, blocked, "the gate's block must reach the caller whatever happened to the answer")
			if tc.wantErr {
				require.ErrorIs(t, err, errAnswerNotPosted)
				assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.wantPosts, posts.Load())
			var body string
			if tc.wantBody != "" {
				body = requireComment(t, comments, "prior environment block answer")
				assert.Contains(t, body, tc.wantBody)
			}
			assert.Empty(t, comments, "no further comment is posted")
			if tc.wantRecorded == "" {
				assert.Empty(t, events.recorded, "nothing is recorded")
				return
			}
			require.Len(t, events.recorded, 1, "the block is recorded once, before the post")
			assert.Contains(t, events.recorded[0], tc.wantRecorded)
			if body != "" {
				assert.Equal(t, body, events.recorded[0], "the recorded block is the comment that was posted")
			}
		})
	}
}
