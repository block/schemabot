package webhook

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// gateTestPR is the pull request GitHub reports to the apply gate. The zero
// value is an open PR, ready for review, from a branch of the repository.
type gateTestPR struct {
	state    string
	merged   bool
	draft    bool
	fromFork bool
}

func (p gateTestPR) response() map[string]any {
	state, association, headRepo := p.state, "MEMBER", "octocat/hello-world"
	if state == "" {
		state = "open"
	}
	if p.fromFork {
		association, headRepo = "NONE", "stranger/hello-world"
	}
	return map[string]any{
		"state":              state,
		"merged":             p.merged,
		"draft":              p.draft,
		"author_association": association,
		"head":               map[string]any{"ref": "feature-branch", "sha": "abc123", "repo": map[string]any{"full_name": headRepo}},
		"base":               map[string]any{"ref": "main", "sha": "def456", "repo": map[string]any{"full_name": "octocat/hello-world", "default_branch": "main"}},
		"user":               map[string]any{"login": "alice"},
	}
}

// applyGateAnswerFixture is a handler and GitHub client for octocat/hello-world
// whose pull request reads as pr, which a test may change while it runs. The
// first failures comment posts are answered with 503 and every later one is
// recorded. posts counts every post.
type applyGateAnswerFixture struct {
	h        *Handler
	client   *ghclient.InstallationClient
	mux      *http.ServeMux
	pr       *atomic.Pointer[gateTestPR]
	comments chan string
	posts    *atomic.Int32
}

func newApplyGateAnswerFixture(t *testing.T, pr gateTestPR, events storage.WebhookEventStore, failures int) *applyGateAnswerFixture {
	t.Helper()
	client, mux := setupGitHubServer(t)
	f := &applyGateAnswerFixture{
		mux:      mux,
		pr:       &atomic.Pointer[gateTestPR]{},
		comments: make(chan string, 4),
		posts:    &atomic.Int32{},
	}
	f.pr.Store(&pr)
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		require.NoError(t, json.NewEncoder(w).Encode(f.pr.Load().response()))
	})
	mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, f.comments, f.posts, http.StatusServiceUnavailable, failures))

	f.client = ghclient.NewInstallationClient(client, testLogger())
	service := api.New(&priorEnvAnswerStorage{events: events}, &api.ServerConfig{}, nil, testLogger())
	t.Cleanup(func() { utils.CloseAndLog(service) })
	f.h = &Handler{
		service:   service,
		ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: f.client}),
		logger:    testLogger(),
	}
	return f
}

func (f *applyGateAnswerFixture) enforce(t *testing.T, cmd CommandResult) (blocked bool, err error) {
	t.Helper()
	return f.h.enforcePRMayApply(t.Context(), f.client, "octocat/hello-world", 1, 12345, action.Apply, "staging", "orders", storage.DatabaseTypeMySQL, "alice", cmd)
}

// applyGateRefusals are the refusals the apply gate gives before anything is
// planned, with the heading of the comment that carries each.
var applyGateRefusals = map[string]struct {
	pr      gateTestPR
	heading string
}{
	"draft PR":  {pr: gateTestPR{draft: true}, heading: "Apply Blocked: PR Is a Draft"},
	"closed PR": {pr: gateTestPR{state: "closed"}, heading: "Apply Blocked: PR Is Closed"},
	"merged PR": {pr: gateTestPR{state: "closed", merged: true}, heading: "Apply Blocked: PR Is Merged"},
	"fork PR":   {pr: gateTestPR{fromFork: true}, heading: "Apply Blocked: PR Is From a Fork"},
}

// An apply the gate refuses for the PR it comes from is answered by the
// refusal comment. When a durable attempt cannot post it because GitHub
// answers 503, the gate still blocks the command and returns an error wrapping
// errAnswerNotPosted, which the admission caller returns as retryable, so the
// delivery is not completed with nothing on the PR. A post that lands, and a
// run that is not durable (nothing re-drives it), block with no error.
func TestEnforcePRMayApplyRefusalAnswerContract(t *testing.T) {
	cases := map[string]struct {
		durable     bool
		failures    int
		wantErr     bool
		wantComment bool
	}{
		"durable, 503 on the post": {durable: true, failures: 1, wantErr: true},
		"durable, the post lands":  {durable: true, wantComment: true},
		"synchronous, 503":         {failures: 1},
	}
	for refusal, refused := range applyGateRefusals {
		for name, tc := range cases {
			t.Run(refusal+", "+name, func(t *testing.T) {
				f := newApplyGateAnswerFixture(t, refused.pr, &answerRecordingEvents{}, tc.failures)
				cmd := CommandResult{Action: action.Apply, SuppressRetryComments: tc.durable}

				blocked, err := f.enforce(t, cmd)

				assert.True(t, blocked, "a refusal always blocks the command")
				if tc.wantErr {
					require.ErrorIs(t, err, errAnswerNotPosted)
				} else {
					require.NoError(t, err)
				}
				assert.EqualValues(t, 1, f.posts.Load(), "the refusal is posted once")
				if tc.wantComment {
					assert.Contains(t, requireComment(t, f.comments, refusal+" refusal"), refused.heading)
				}
				assert.Empty(t, f.comments, "the refusal posts at most once")
			})
		}
	}
}

// A durable apply the gate refuses settles on the refusal its first attempt
// decided. GitHub answers the refusal comment with a 503, so the delivery stays
// retryable. Before the driver re-drives it, the author makes the PR pass the
// gate (marks the draft ready, reopens the PR, or the fork author becomes a
// member), so a re-drive that asked the gate again would let the apply go
// ahead. The re-drive posts the refusal the first attempt recorded on the
// delivery instead, exactly once, and the command does not run.
func TestApplyGateRefusalIsPostedNotDecidedAgainOnReDrive(t *testing.T) {
	for refusal, refused := range applyGateRefusals {
		if refused.pr.merged {
			// A merged PR cannot be reopened, so no re-drive finds it ready.
			continue
		}
		t.Run(refusal, func(t *testing.T) {
			events := &answerRecordingEvents{}
			f := newApplyGateAnswerFixture(t, refused.pr, events, 1)
			gatePassed := &atomic.Int32{}
			core := func(ctx context.Context, h *Handler, c durableCommand) (bool, error) {
				blocked, err := h.enforcePRMayApply(ctx, f.client, c.repo, c.pr, c.installationID, action.Apply, "staging", "orders", storage.DatabaseTypeMySQL, c.requestedBy, c.result)
				if err != nil {
					return true, err
				}
				if !blocked {
					gatePassed.Add(1)
				}
				return false, nil
			}
			result := CommandResult{Action: action.Apply, Environment: "staging", SuppressRetryComments: true}
			result.Delivery = &storage.WebhookEvent{ID: 7, DeliveryID: "delivery-1", LeaseToken: "token-7"}
			result.DeliveryID = result.Delivery.DeliveryID
			c := durableCommand{repo: "octocat/hello-world", pr: 1, installationID: 12345, requestedBy: "alice", result: result}

			retry, err := f.h.runDurableCommandCore(t.Context(), core, c)
			require.ErrorIs(t, err, errAnswerNotPosted)
			require.True(t, retry, "a refusal GitHub did not take is re-driven")
			require.Len(t, events.recorded, 1, "the refusal is recorded before its first post")

			f.pr.Store(&gateTestPR{})
			retry, err = f.h.runDurableCommandCore(t.Context(), core, c)

			require.NoError(t, err)
			assert.False(t, retry)
			body := requireComment(t, f.comments, refusal+" re-driven refusal")
			assert.Contains(t, body, refused.heading)
			assert.Equal(t, events.recorded[0], body, "the re-drive posts the refusal the first attempt decided")
			assert.Empty(t, f.comments, "the refusal posts once")
			assert.EqualValues(t, 2, f.posts.Load())
			assert.Zero(t, gatePassed.Load(), "the command does not run once its refusal is decided")
		})
	}
}
