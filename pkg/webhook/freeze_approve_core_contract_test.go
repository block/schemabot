package webhook

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bradleyfalzon/ghinstallation/v2"
	"github.com/gofri/go-github-ratelimit/v2/github_ratelimit/github_primary_ratelimit"
	gh "github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// freezeApproveOverrideStore serves the one override request a freeze approve
// command names, failing the read with getErr or the approval with
// approveErr when one is set. Like a real storage call, it fails once its
// context is done.
type freezeApproveOverrideStore struct {
	storage.FreezeOverrideStore
	request    *storage.FreezeOverrideRequest
	getErr     error
	approveErr error
}

func (s *freezeApproveOverrideStore) Get(ctx context.Context, _ string) (*storage.FreezeOverrideRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.getErr != nil {
		return nil, s.getErr
	}
	return s.request, nil
}

func (s *freezeApproveOverrideStore) Approve(ctx context.Context, _ string, _ string) (*storage.FreezeOverrideRequest, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.approveErr != nil {
		return nil, s.approveErr
	}
	return s.request, nil
}

type freezeApproveStorage struct {
	emptyStorage
	overrides storage.FreezeOverrideStore
}

func (s *freezeApproveStorage) FreezeOverrides() storage.FreezeOverrideStore { return s.overrides }

// freezeApproveTestRequest is an override request carol asked for on
// octocat/hello-world#1.
func freezeApproveTestRequest() *storage.FreezeOverrideRequest {
	return &storage.FreezeOverrideRequest{
		Identifier:  "ovr-1a2b3c",
		Repository:  "octocat/hello-world",
		PullRequest: 1,
		RequestedBy: storage.GitHubIdentity("carol"),
		Database:    "orders",
		Environment: "staging",
	}
}

// freezeApproveTestHandler is a handler whose freeze approvers are the
// octocat/freeze-approvers team, with dave as its one member unless teamStatus
// says the team cannot be read.
func freezeApproveTestHandler(t *testing.T, overrides storage.FreezeOverrideStore, teamStatus int) (*Handler, chan string) {
	t.Helper()
	return freezeApproveTestHandlerPosting(t, overrides, teamStatus, func(mux *http.ServeMux) chan string {
		return recordComments(t, mux)
	})
}

// freezeApproveTestHandlerPosting is freezeApproveTestHandler with the PR's
// comment route registered by postComments, which returns the channel that
// receives the comments that land.
func freezeApproveTestHandlerPosting(t *testing.T, overrides storage.FreezeOverrideStore, teamStatus int, postComments func(*http.ServeMux) chan string) (*Handler, chan string) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	comments := postComments(mux)
	handleTeamMembers(t, mux, "octocat", "freeze-approvers", teamStatus, "dave")
	h := unlockTestHandler(t, &freezeApproveStorage{overrides: overrides}, ghclient.NewInstallationClient(client, testLogger()))
	h.service.Config().Freeze.GitHubTeams = []string{"octocat/freeze-approvers"}
	return h, comments
}

func freezeApproveCommandResult(durable bool) CommandResult {
	return CommandResult{OverrideID: "ovr-1a2b3c", SuppressRetryComments: durable}
}

// An approval, every refusal SchemaBot words for the commenter, and a failure
// no retry of the same comment can clear, is the command's answer: the core
// posts it once even under the durable driver and asks for no re-drive.
func TestFreezeApproveCommandCoreAnswersAreTerminal(t *testing.T) {
	cases := map[string]struct {
		overrides storage.FreezeOverrideStore
		login     string
		comment   string
	}{
		"an approver approves": {
			overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()},
			login:     "dave",
			comment:   "@dave approved `ovr-1a2b3c`",
		},
		"a commenter outside the approver team is refused": {
			overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()},
			login:     "mallory",
			comment:   "is not a member of a team that may approve",
		},
		"a request already approved is refused": {
			overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest(), approveErr: storage.ErrFreezeOverrideAlreadyApproved},
			login:     "dave",
			comment:   "Override request `ovr-1a2b3c` is already approved.",
		},
		"an unknown request is refused": {
			overrides: &freezeApproveOverrideStore{getErr: storage.ErrFreezeOverrideNotFound},
			login:     "dave",
			comment:   "Override request `ovr-1a2b3c` was not found.",
		},
		"a comment whose author login cannot be read": {
			overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()},
			login:     "",
			comment:   "Nothing was approved. SchemaBot could not read who wrote this comment. Comment the command again.",
		},
		"a server with no freeze override storage": {
			overrides: nil,
			login:     "dave",
			comment:   "Nothing was approved. This SchemaBot server has no freeze override storage. An operator must configure it on the server, then you can comment the command again.",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h, comments := freezeApproveTestHandler(t, tc.overrides, http.StatusOK)

			retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, tc.login, freezeApproveCommandResult(true))

			require.NoError(t, err)
			assert.False(t, retry, "the command's answer must not be re-driven")
			body := requireComment(t, comments, "freeze approve answer")
			assert.Contains(t, body, tc.comment)
			assert.Empty(t, comments, "the command is answered once")
		})
	}
}

// Approver teams that could not be read, and a storage failure reading or
// approving the request, could succeed on a later attempt, so the core
// reports them as retryable with the cause. Run synchronously it tells the
// PR; run by the durable driver it stays silent, leaving the driver to post
// one answer.
func TestFreezeApproveCommandCoreTransientFailuresAreRetryable(t *testing.T) {
	cases := map[string]struct {
		overrides  func() *freezeApproveOverrideStore
		teamStatus int
		comment    string
	}{
		"the approver team cannot be read": {
			overrides: func() *freezeApproveOverrideStore {
				return &freezeApproveOverrideStore{request: freezeApproveTestRequest()}
			},
			teamStatus: http.StatusInternalServerError,
			comment:    "SchemaBot could not check whether @dave is a freeze approver.",
		},
		"storage fails to read the request": {
			overrides: func() *freezeApproveOverrideStore {
				return &freezeApproveOverrideStore{getErr: errors.New(rawInfrastructureError)}
			},
			teamStatus: http.StatusOK,
			comment:    "SchemaBot could not approve the override request.",
		},
		"storage fails to approve the request": {
			overrides: func() *freezeApproveOverrideStore {
				return &freezeApproveOverrideStore{request: freezeApproveTestRequest(), approveErr: errors.New(rawInfrastructureError)}
			},
			teamStatus: http.StatusOK,
			comment:    "SchemaBot could not approve the override request.",
		},
	}
	for name, tc := range cases {
		t.Run(name+"/synchronous", func(t *testing.T) {
			h, comments := freezeApproveTestHandler(t, tc.overrides(), tc.teamStatus)

			retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "dave", freezeApproveCommandResult(false))

			require.Error(t, err)
			assert.True(t, retry, "a failure a later attempt could clear must stay retryable")
			body := requireComment(t, comments, "freeze approve retryable failure")
			assert.Contains(t, body, tc.comment)
			requireNoInfrastructureDetail(t, body)
		})
		t.Run(name+"/durable", func(t *testing.T) {
			h, comments := freezeApproveTestHandler(t, tc.overrides(), tc.teamStatus)

			retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "dave", freezeApproveCommandResult(true))

			require.Error(t, err)
			assert.True(t, retry, "a failure a later attempt could clear must stay retryable")
			assert.Empty(t, comments, "the durable driver posts the answer once retries run out")
		})
	}
}

// A server serving repositories of two organizations lists approver teams of
// both. On a PR of one organization only that organization's teams decide the
// approval: the other organization's team is never read, so an approver in the
// PR's organization approves, and a server whose every team belongs to another
// organization says approval is not configured for the PR's repository.
func TestFreezeApproveCommandCoreReadsOnlyThePROrganizationsTeams(t *testing.T) {
	cases := map[string]struct {
		teams   []string
		comment string
	}{
		"a team of the PR's organization approves": {
			teams:   []string{"acme/release-managers", "octocat/freeze-approvers"},
			comment: "@dave approved `ovr-1a2b3c`",
		},
		"only another organization's team approves nobody": {
			teams:   []string{"acme/release-managers"},
			comment: "Approval from a pull request is not configured for this repository: `freeze.github_teams` lists no team of its organization.",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h, comments := freezeApproveTestHandler(t, &freezeApproveOverrideStore{request: freezeApproveTestRequest()}, http.StatusOK)
			h.service.Config().Freeze.GitHubTeams = tc.teams

			retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "dave", freezeApproveCommandResult(true))

			require.NoError(t, err, "the acme team has no route on the fake GitHub, so reading it would fail the command")
			assert.False(t, retry)
			assert.Contains(t, requireComment(t, comments, "freeze approve answer"), tc.comment)
		})
	}
}

// A GitHub App resolution failure while reading the approver teams reproduces
// on every attempt and leaves no client to post with, so the core returns it
// without asking for a re-drive.
func TestFreezeApproveCommandCoreAppResolutionFailureIsRecordedWithoutRedrive(t *testing.T) {
	st := &freezeApproveStorage{overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()}}
	h := actorAuthClientSetTestHandler(t, st, ghclient.NewSingleClientSet("unrelated-app", &fakeClientFactory{}))
	h.service.Config().Freeze.GitHubTeams = []string{"octocat/freeze-approvers"}

	retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "dave", freezeApproveCommandResult(true))

	require.Error(t, err)
	assert.ErrorIs(t, err, errGitHubAppResolution)
	assert.False(t, retry, "a deterministic GitHub App resolution failure must not be re-driven")
}

// On an aggregate participant, an unscoped command that names a request
// stored elsewhere, a malformed ID, or comes from a comment whose author login
// cannot be read is answered by another deployment: the core stays silent and
// asks for no re-drive.
func TestFreezeApproveCommandCoreFanOutSilenceIsTerminal(t *testing.T) {
	cases := map[string]struct {
		overrides *freezeApproveOverrideStore
		id        string
		login     string
	}{
		"a request stored on another deployment": {
			overrides: &freezeApproveOverrideStore{getErr: storage.ErrFreezeOverrideNotFound},
			id:        "ovr-1a2b3c",
			login:     "dave",
		},
		"a malformed ID": {
			overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()},
			id:        "not-an-id",
			login:     "dave",
		},
		"a comment whose author login cannot be read": {
			overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()},
			id:        "ovr-1a2b3c",
			login:     "",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h, comments := freezeApproveTestHandler(t, tc.overrides, http.StatusOK)
			h.service.Config().Repos = map[string]api.RepoConfig{
				"octocat/hello-world": {Aggregate: &api.AggregateConfig{Role: api.AggregateRoleParticipant}},
			}
			result := freezeApproveCommandResult(true)
			result.OverrideID = tc.id

			retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, tc.login, result)

			require.NoError(t, err)
			assert.False(t, retry, "silence on a fan-out is the command's answer and must not be re-driven")
			assert.Empty(t, comments)
		})
	}
}

// A deployment with no service answers once and asks for no re-drive.
func TestFreezeApproveCommandCoreWithoutServiceIsTerminal(t *testing.T) {
	h, comments := freezeApproveTestHandler(t, &freezeApproveOverrideStore{request: freezeApproveTestRequest()}, http.StatusOK)
	h.service = nil

	retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "dave", freezeApproveCommandResult(true))

	require.NoError(t, err)
	assert.False(t, retry)
	body := requireComment(t, comments, "freeze approve without a service")
	assert.Contains(t, body, "SchemaBot is not configured to approve overrides.")
}

// The parent context scopes the command: a run cancelled by lease loss or
// shutdown approves nothing and leaves the command retryable.
func TestFreezeApproveCommandCoreHonorsParentCancellation(t *testing.T) {
	h, comments := freezeApproveTestHandler(t, &freezeApproveOverrideStore{request: freezeApproveTestRequest()}, http.StatusOK)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	retry, err := h.freezeApproveCommandCore(ctx, "octocat/hello-world", 1, 12345, "dave", freezeApproveCommandResult(true))

	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
	assert.True(t, retry, "a cancelled run approved nothing, so the command must stay retryable")
	assert.Empty(t, comments, "the approval must not be announced")
}

// failingPostHandler is a freeze approve handler whose first failures comment
// posts are answered with status. posts counts every post.
func failingPostHandler(t *testing.T, overrides storage.FreezeOverrideStore, status, failures int) (h *Handler, comments chan string, posts *atomic.Int32) {
	t.Helper()
	posts = &atomic.Int32{}
	h, comments = freezeApproveTestHandlerPosting(t, overrides, http.StatusOK, func(mux *http.ServeMux) chan string {
		comments := make(chan string, 2)
		mux.HandleFunc("POST /repos/octocat/hello-world/issues/1/comments", failingCommentPoster(t, comments, posts, status, failures))
		return comments
	})
	return h, comments, posts
}

// When GitHub fails to take the command's answer with a 503, the durable core
// reports the delivery as retryable, and running the command again posts the
// answer exactly once. Every answer the command ends with goes out this way.
func TestFreezeApproveCommandCoreReDrivesAnAnswerGitHubRefused(t *testing.T) {
	cases := map[string]struct {
		overrides storage.FreezeOverrideStore
		noService bool
		login     string
		comment   string
	}{
		"a refusal":   {overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()}, login: "mallory", comment: "is not a member of a team that may approve"},
		"an approval": {overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()}, login: "dave", comment: "@dave approved `ovr-1a2b3c`"},
		"a deployment with no service": {
			overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()},
			noService: true,
			login:     "dave",
			comment:   "SchemaBot is not configured to approve overrides.",
		},
		"a comment whose author login cannot be read": {
			overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()},
			login:     "",
			comment:   "SchemaBot could not read who wrote this comment.",
		},
		"a server with no freeze override storage": {
			overrides: nil,
			login:     "dave",
			comment:   "This SchemaBot server has no freeze override storage.",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h, comments, posts := failingPostHandler(t, tc.overrides, http.StatusServiceUnavailable, 1)
			if tc.noService {
				h.service = nil
			}

			retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, tc.login, freezeApproveCommandResult(true))

			require.Error(t, err)
			assert.True(t, retry, "an answer GitHub failed to take must keep the delivery retryable")
			require.ErrorIs(t, err, errAnswerNotPosted)
			assert.True(t, ghclient.IsUnavailableError(err), "the cause must stay in the error chain")
			assert.Empty(t, comments)

			retry, err = h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, tc.login, freezeApproveCommandResult(true))

			require.NoError(t, err)
			assert.False(t, retry, "the answer landed, so the delivery is done")
			body := requireComment(t, comments, "re-driven freeze approve answer")
			assert.Contains(t, body, tc.comment)
			assert.Empty(t, comments, "the answer is posted once")
			assert.EqualValues(t, 2, posts.Load())
		})
	}
}

// Nothing re-drives a command run synchronously, so a failed answer post is
// logged and the command still ends, as before.
func TestFreezeApproveCommandCoreSynchronousAnswerPostFailureIsNotRetried(t *testing.T) {
	h, comments, posts := failingPostHandler(t, &freezeApproveOverrideStore{request: freezeApproveTestRequest()}, http.StatusServiceUnavailable, 1)

	retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "mallory", freezeApproveCommandResult(false))

	require.NoError(t, err)
	assert.False(t, retry)
	assert.Empty(t, comments)
	assert.EqualValues(t, 1, posts.Load())
}

// A post GitHub rejects outright is rejected the same way on every attempt, so
// the durable core ends the command instead of asking for a re-drive.
func TestFreezeApproveCommandCoreRejectedAnswerPostIsTerminal(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusNotFound, http.StatusUnprocessableEntity} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			h, comments, posts := failingPostHandler(t, &freezeApproveOverrideStore{request: freezeApproveTestRequest()}, status, 1)

			retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "mallory", freezeApproveCommandResult(true))

			require.NoError(t, err)
			assert.False(t, retry, "a rejection a retry would repeat must not be re-driven")
			assert.Empty(t, comments)
			assert.EqualValues(t, 1, posts.Load())
		})
	}
}

// The disposition of the durable answer post by the way the post fails: a
// listen-only repository is refused by design and a failure that is not
// GitHub being unavailable would repeat, so both end the command, as does a
// token request for an installation that no longer exists; a dropped
// connection, a timeout, a primary rate limit with or without a reported
// reset, and a token request GitHub answers with a 5xx or 429 may clear, so
// each keeps the delivery retryable.
func TestPostTerminalAnswerDispositionByPostFailure(t *testing.T) {
	tokenErr := func(status int) error {
		return &ghinstallation.HTTPError{
			Message:        fmt.Sprintf("received non 2xx response status %d when fetching access token", status),
			InstallationID: 12345,
			Response:       &http.Response{StatusCode: status},
		}
	}
	cases := map[string]struct {
		postErr   error
		wantRetry bool
	}{
		"a listen-only repository": {
			postErr: fmt.Errorf("POST create_issue_comment for octocat/hello-world: %w", ghclient.ErrListenOnlyRepository),
		},
		"a failure that would repeat": {
			postErr: errors.New("the App is suspended"),
		},
		"a dropped connection": {
			postErr:   &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")},
			wantRetry: true,
		},
		"a timeout": {
			postErr:   context.DeadlineExceeded,
			wantRetry: true,
		},
		"a primary rate limit with a reported reset": {
			postErr:   &gh.RateLimitError{Rate: gh.Rate{Reset: gh.Timestamp{Time: time.Now().Add(time.Hour)}}, Message: "API rate limit exceeded"},
			wantRetry: true,
		},
		"a primary rate limit with no reported reset": {
			postErr:   &github_primary_ratelimit.RateLimitReachedError{Category: "core"},
			wantRetry: true,
		},
		"a token request GitHub answers with 503": {
			postErr:   tokenErr(http.StatusServiceUnavailable),
			wantRetry: true,
		},
		"a token request GitHub answers with 429": {
			postErr:   tokenErr(http.StatusTooManyRequests),
			wantRetry: true,
		},
		"a token request for an installation that no longer exists": {
			postErr: tokenErr(http.StatusNotFound),
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			client := newGitHubClient(t, gh.WithTransport(refusingTransport{err: tc.postErr}))
			logger := testLogger()
			h := &Handler{
				ghClients: ghclient.NewSingleClientSet(defaultAppName, &fakeClientFactory{client: ghclient.NewInstallationClient(client, logger)}),
				logger:    logger,
			}

			retry, err := h.postTerminalAnswer("octocat/hello-world", 1, 12345, freezeApproveCommandResult(true), "answer")

			assert.Equal(t, tc.wantRetry, retry)
			if tc.wantRetry {
				require.ErrorIs(t, err, errAnswerNotPosted)
				return
			}
			require.NoError(t, err)
		})
	}
}
