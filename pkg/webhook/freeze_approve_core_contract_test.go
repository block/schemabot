package webhook

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// freezeApproveOverrideStore serves the one override request a freeze approve
// command names, failing the read with getErr or the approval with
// approveErr when one is set.
type freezeApproveOverrideStore struct {
	storage.FreezeOverrideStore
	request    *storage.FreezeOverrideRequest
	getErr     error
	approveErr error
}

func (s *freezeApproveOverrideStore) Get(context.Context, string) (*storage.FreezeOverrideRequest, error) {
	if s.getErr != nil {
		return nil, s.getErr
	}
	return s.request, nil
}

func (s *freezeApproveOverrideStore) Approve(context.Context, string, string) (*storage.FreezeOverrideRequest, error) {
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

// An approval, and every refusal SchemaBot words for the commenter, is the
// command's answer: the core posts it even under the durable driver and asks
// for no re-drive.
func TestFreezeApproveCommandCoreAnswersAreTerminal(t *testing.T) {
	cases := map[string]struct {
		overrides *freezeApproveOverrideStore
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
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h, comments := freezeApproveTestHandler(t, tc.overrides, http.StatusOK)

			retry, err := h.freezeApproveCommandCore(t.Context(), "octocat/hello-world", 1, 12345, tc.login, freezeApproveCommandResult(true))

			require.NoError(t, err)
			assert.False(t, retry, "the command's answer must not be re-driven")
			body := requireComment(t, comments, "freeze approve answer")
			assert.Contains(t, body, tc.comment)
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
