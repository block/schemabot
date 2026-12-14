package webhook

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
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

// UpdateMetadata rewrites the served release request's metadata, as the store
// does under the request's row lock.
func (s *settledReleaseControlStore) UpdateMetadata(ctx context.Context, _ int64, op storage.ControlOperation, update func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	if op != storage.ControlOperationRelease {
		return false, nil
	}
	return updateServedRequestMetadata(ctx, s.release, update)
}

// updateServedRequestMetadata applies update to the one request a test store
// serves, as ControlRequestStore.UpdateMetadata does. Like the SQL store, it
// refuses the write when ctx is cancelled.
func updateServedRequestMetadata(ctx context.Context, req *storage.ApplyControlRequest, update func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if req == nil {
		return false, nil
	}
	metadata, err := update(req)
	if err != nil {
		return true, err
	}
	if metadata != nil {
		req.Metadata = metadata
	}
	return true, nil
}

// commandMetadata is control request metadata recording commandID as the
// request's command and, when acknowledged is true, that its answer is on
// the PR.
func commandMetadata(t *testing.T, commandID string, acknowledged bool) []byte {
	t.Helper()
	metadata, err := storage.WithControlCommandID(nil, commandID)
	require.NoError(t, err)
	if !acknowledged {
		return metadata
	}
	fields := map[string]any{}
	require.NoError(t, json.Unmarshal(metadata, &fields))
	fields[prNoticeMetadataKey] = prNotice{AcknowledgedCommands: []string{commandID}}
	metadata, err = json.Marshal(fields)
	require.NoError(t, err)
	return metadata
}

// acknowledgedCommands returns the commands whose answer req records as on the
// PR.
func acknowledgedCommands(t *testing.T, req *storage.ApplyControlRequest) []string {
	t.Helper()
	notice, _, err := decodePRNotice(req)
	require.NoError(t, err)
	return notice.AcknowledgedCommands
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

// A PR control command carries when its comment was posted, so a start that
// waits to be delivered is ordered against a stop by when each was sent. A
// command with no comment carries no time, which the server reads as now.
func TestRunControlCommandCarriesWhenTheCommentWasPosted(t *testing.T) {
	posted := time.Date(2026, 1, 15, 14, 30, 5, 0, time.UTC)
	tests := []struct {
		name        string
		requestedAt time.Time
	}{
		{name: "a PR comment", requestedAt: posted},
		{name: "no comment", requestedAt: time.Time{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, _ := setupGitHubServer(t)
			st := &planControlStorage{applies: &planControlApplyStore{apply: commandIDTestApply()}}
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
			result := planControlCommandResult()
			result.RequestedAt = tt.requestedAt
			var sent apitypes.ControlRequest

			outcome := runControlCommand(h, t.Context(), "octocat/hello-world", 1, 12345, "testuser", result, action.Start,
				func(_ context.Context, req apitypes.ControlRequest) (*apitypes.StartResponse, error) {
					sent = req
					return &apitypes.StartResponse{Accepted: true}, nil
				},
				func(r *apitypes.StartResponse) bool { return r.Accepted },
				func(r *apitypes.StartResponse) string { return r.ErrorMessage })

			require.NoError(t, outcome.err)
			assert.True(t, tt.requestedAt.Equal(sent.SentAt), "sent %s, want %s", sent.SentAt, tt.requestedAt)
		})
	}
}

// A recorded answer covers a command only in the phase its check is for: the
// pending check covers a request still pending for the command, and the
// settled check covers one the command settled. A request in the other phase
// that records the command's answer leaves the command to be answered.
func TestRecordedAnswerCoversACommandOnlyInItsPhase(t *testing.T) {
	commandID := storage.NewControlCommandID(7, 4242)
	for _, tt := range []struct {
		name        string
		status      storage.ControlRequestStatus
		wantPending bool
		wantSettled bool
	}{
		{name: "pending", status: storage.ControlRequestPending, wantPending: true},
		{name: "settled", status: storage.ControlRequestCompleted, wantSettled: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client, _ := setupGitHubServer(t)
			apply := commandIDTestApply()
			st := &settledReleaseStorage{
				planControlStorage: planControlStorage{applies: &planControlApplyStore{apply: apply}},
				controls: &settledReleaseControlStore{release: &storage.ApplyControlRequest{
					ApplyID:   7,
					Operation: storage.ControlOperationRelease,
					Status:    tt.status,
					Metadata:  commandMetadata(t, commandID, true),
				}},
			}
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
			result := durableControlCommandResult()
			result.CommentID = 4242

			assert.Equal(t, tt.wantPending, h.controlCommandAlreadyAnswered(t.Context(), apply, storage.ControlOperationRelease, result))
			assert.Equal(t, tt.wantSettled, h.settledControlCommandAlreadyAnswered(t.Context(), apply, storage.ControlOperationRelease, result, true))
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
		applyState string
		// acknowledged records that the first run's acceptance is on the PR.
		acknowledged bool
		want         string
	}{
		{
			name:       "the release took effect and the rollout runs on",
			status:     storage.ControlRequestCompleted,
			applyState: state.Apply.Running,
			want:       "SchemaBot already handled this release command, and the rollout is released.",
		},
		{
			name:       "the release took effect and the schema change has since completed",
			status:     storage.ControlRequestCompleted,
			applyState: state.Apply.Completed,
			want:       "the rollout was released. The schema change is now `completed`",
		},
		{
			name:       "the release did not take effect and the rollout is still paused",
			status:     storage.ControlRequestFailed,
			errMessage: "deployment eu-west is still failing",
			applyState: state.Apply.Paused,
			want:       "it did not take effect. The rollout is still paused. To try again, comment `schemabot release apply-123 -e staging`.",
		},
		{
			name:         "the release did not take effect after its acceptance was answered",
			status:       storage.ControlRequestFailed,
			errMessage:   "deployment eu-west is still failing",
			applyState:   state.Apply.Paused,
			acknowledged: true,
			want:         "it did not take effect. The rollout is still paused. To try again, comment `schemabot release apply-123 -e staging`.",
		},
		{
			name:       "the release did not take effect and the rollout was since stopped",
			status:     storage.ControlRequestFailed,
			applyState: state.Apply.Stopped,
			want:       "it did not take effect. The schema change is now `stopped`, so release no longer applies to it",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			apply := commandIDTestApply()
			apply.State = tt.applyState
			metadata := commandMetadata(t, storage.NewControlCommandID(7, 4242), tt.acknowledged)
			st := &settledReleaseStorage{
				planControlStorage: planControlStorage{applies: &planControlApplyStore{apply: apply}},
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
