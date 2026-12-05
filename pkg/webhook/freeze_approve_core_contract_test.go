package webhook

import (
	"context"
	"errors"
	"net/http"
	"testing"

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
// acme/freeze-approvers team, with dave as its one member unless teamStatus
// says the team cannot be read.
func freezeApproveTestHandler(t *testing.T, overrides storage.FreezeOverrideStore, teamStatus int) (*Handler, chan string) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	comments := recordComments(t, mux)
	handleTeamMembers(t, mux, "acme", "freeze-approvers", teamStatus, "dave")
	h := unlockTestHandler(t, &freezeApproveStorage{overrides: overrides}, ghclient.NewInstallationClient(client, testLogger()))
	h.service.Config().Freeze.GitHubTeams = []string{"acme/freeze-approvers"}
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

// A GitHub App resolution failure while reading the approver teams reproduces
// on every attempt and leaves no client to post with, so the core returns it
// without asking for a re-drive.
func TestFreezeApproveCommandCoreAppResolutionFailureIsRecordedWithoutRedrive(t *testing.T) {
	st := &freezeApproveStorage{overrides: &freezeApproveOverrideStore{request: freezeApproveTestRequest()}}
	h := actorAuthClientSetTestHandler(t, st, ghclient.NewSingleClientSet("unrelated-app", &fakeClientFactory{}))
	h.service.Config().Freeze.GitHubTeams = []string{"acme/freeze-approvers"}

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
