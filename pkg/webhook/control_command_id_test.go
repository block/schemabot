package webhook

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
)

// settledReleaseControlStore serves one release request that an earlier run of
// a PR command already settled.
type settledReleaseControlStore struct {
	storage.ControlRequestStore
	release *storage.ApplyControlRequest
}

func (s *settledReleaseControlStore) GetByOperation(_ context.Context, _ int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op != storage.ControlOperationRelease {
		return nil, nil
	}
	return s.release, nil
}

type settledReleaseStorage struct {
	planControlStorage
	controls *settledReleaseControlStore
}

func (s *settledReleaseStorage) ControlRequests() storage.ControlRequestStore { return s.controls }

// commandIDTestApply is apply-123 stored under row 7, so the commands PR
// comments carry for it are named 7.<comment id>.
func commandIDTestApply() *storage.Apply {
	apply := controlOperationTestApply(storage.EngineSpirit)
	apply.ID = 7
	return apply
}

// A PR control command names the operator command it carries by its apply and
// its comment, so GitHub's redelivery of the comment is the same command and a
// new comment is a new one. A command with no comment names none.
func TestRunControlCommandNamesTheCommentsCommand(t *testing.T) {
	tests := []struct {
		name      string
		commentID int64
		want      string
	}{
		{name: "a PR comment", commentID: 4242, want: storage.NewControlCommandID(7, 4242)},
		{name: "no comment", commentID: 0, want: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, _ := setupGitHubServer(t)
			st := &planControlStorage{applies: &planControlApplyStore{apply: commandIDTestApply()}}
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
			result := planControlCommandResult()
			result.CommentID = tt.commentID
			var sent apitypes.ControlRequest

			outcome := runControlCommand(h, t.Context(), "octocat/hello-world", 1, 12345, "testuser", result, action.Release,
				func(_ context.Context, req apitypes.ControlRequest) (*apitypes.ReleaseResponse, error) {
					sent = req
					return &apitypes.ReleaseResponse{Accepted: true}, nil
				},
				func(r *apitypes.ReleaseResponse) bool { return r.Accepted },
				func(r *apitypes.ReleaseResponse) string { return r.ErrorMessage })

			require.NoError(t, outcome.err)
			assert.Equal(t, tt.want, sent.CommandID)
			assert.Equal(t, "apply-123", sent.ApplyID)
		})
	}
}

// GitHub redelivers a release comment that SchemaBot already ran. The reply
// names how the first run ended and never runs the release again: a release
// that took effect needs nothing more, and one that did not names the command
// that retries it. The failure's own text stays out of the comment.
func TestReleaseCommandRedeliveryAnswersWithTheFirstRun(t *testing.T) {
	tests := []struct {
		name       string
		status     storage.ControlRequestStatus
		errMessage string
		want       string
	}{
		{
			name:   "the release took effect",
			status: storage.ControlRequestCompleted,
			want:   "SchemaBot already ran this release command, and it released the paused rollout.",
		},
		{
			name:       "the release did not take effect",
			status:     storage.ControlRequestFailed,
			errMessage: "deployment eu-west is still failing",
			want:       "SchemaBot already ran this release command, and it did not take effect. To try again, comment `schemabot release apply-123 -e staging`.",
		},
		{
			name:   "the release did not take effect and recorded no reason",
			status: storage.ControlRequestFailed,
			want:   "SchemaBot already ran this release command, and it did not take effect.",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			metadata, err := storage.WithControlCommandID(nil, storage.NewControlCommandID(7, 4242))
			require.NoError(t, err)
			st := &settledReleaseStorage{
				planControlStorage: planControlStorage{applies: &planControlApplyStore{apply: commandIDTestApply()}},
				controls: &settledReleaseControlStore{release: &storage.ApplyControlRequest{
					ApplyID:      7,
					Operation:    storage.ControlOperationRelease,
					Status:       tt.status,
					ErrorMessage: tt.errMessage,
					Metadata:     metadata,
				}},
			}
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
			h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})
			result := durableControlCommandResult()
			result.CommentID = 4242

			retry, err := h.releaseCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", result)

			require.NoError(t, err)
			assert.False(t, retry, "a command that already ran must not be re-driven")
			body := requireComment(t, comments, "release already handled comment")
			assert.Contains(t, body, "## Release Already Handled")
			assert.Contains(t, body, tt.want)
			assert.NotContains(t, body, "eu-west")
		})
	}
}
