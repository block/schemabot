package webhook

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// settledCutoverControlStore serves one cutover request that an earlier run of
// a PR command already settled.
type settledCutoverControlStore struct {
	storage.ControlRequestStore
	cutover *storage.ApplyControlRequest
}

func (s *settledCutoverControlStore) GetByOperation(_ context.Context, _ int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op != storage.ControlOperationCutover {
		return nil, nil
	}
	return s.cutover, nil
}

// UpdateMetadata rewrites the served cutover request's metadata, as the store
// does under the request's row lock.
func (s *settledCutoverControlStore) UpdateMetadata(ctx context.Context, _ int64, op storage.ControlOperation, update func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	if op != storage.ControlOperationCutover {
		return false, nil
	}
	return updateServedRequestMetadata(ctx, s.cutover, update)
}

type settledCutoverStorage struct {
	planControlStorage
	controls *settledCutoverControlStore
}

func (s *settledCutoverStorage) ControlRequests() storage.ControlRequestStore { return s.controls }

// GitHub redelivers a cutover comment that SchemaBot already ran. The reply
// names how the first run ended and never runs the cutover again: a cutover
// that ran needs nothing more, and one that did not names the command that
// retries it while the schema change still waits for its cutover. The
// failure's own text stays out of the comment.
func TestCutoverCommandRedeliveryAnswersWithTheFirstRun(t *testing.T) {
	tests := []struct {
		name       string
		status     storage.ControlRequestStatus
		errMessage string
		applyState string
		want       string
		notWant    string
	}{
		{
			name:       "the cutover ran and the schema change is still running",
			status:     storage.ControlRequestCompleted,
			applyState: state.Apply.CuttingOver,
			want:       "SchemaBot already handled this cutover command, and the cutover ran. The PR progress comment shows where the schema change is now.",
		},
		{
			name:       "the cutover ran and the schema change has since completed",
			status:     storage.ControlRequestCompleted,
			applyState: state.Apply.Completed,
			want:       "the cutover ran. The schema change is now `completed`. The PR progress comment shows how it ended.",
		},
		{
			name:       "the cutover failed and the schema change still waits for it",
			status:     storage.ControlRequestFailed,
			errMessage: "lock wait timed out on db-eu-west-1.internal",
			applyState: state.Apply.WaitingForCutover,
			want:       "the cutover request failed. The schema change is still waiting for cutover. The PR progress comment shows what is still waiting. To try again, comment `schemabot cutover apply-123 -e staging`.",
		},
		{
			name:       "the cutover failed and the schema change was since stopped",
			status:     storage.ControlRequestFailed,
			errMessage: "lock wait timed out on db-eu-west-1.internal",
			applyState: state.Apply.Stopped,
			want:       "the cutover request failed. The schema change is now `stopped`. The PR progress comment shows whether the cutover ran.",
		},
		{
			name:       "the cutover's outcome was unconfirmed and the schema change has since completed",
			status:     storage.ControlRequestFailed,
			errMessage: "SchemaBot could not confirm the cutover: the database had not confirmed it 5 minutes after it was sent.",
			applyState: state.Apply.Completed,
			want:       "the cutover request failed. The schema change is now `completed`. The PR progress comment shows whether the cutover ran.",
			notWant:    "did not take effect",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			apply := commandIDTestApply()
			apply.State = tt.applyState
			metadata, err := storage.WithControlCommandID(nil, storage.NewControlCommandID(7, 4242))
			require.NoError(t, err)
			st := &settledCutoverStorage{
				planControlStorage: planControlStorage{applies: &planControlApplyStore{apply: apply}},
				controls: &settledCutoverControlStore{cutover: &storage.ApplyControlRequest{
					ApplyID:      7,
					Operation:    storage.ControlOperationCutover,
					Status:       tt.status,
					ErrorMessage: tt.errMessage,
					Metadata:     metadata,
				}},
			}
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
			h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})
			result := durableControlCommandResult()
			result.CommentID = 4242

			retry, err := h.cutoverCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", result)

			require.NoError(t, err)
			assert.False(t, retry, "a command that already ran must not be re-driven")
			body := requireComment(t, comments, "cutover already handled comment")
			assert.Contains(t, body, "## Cutover Already Handled")
			assert.Contains(t, body, tt.want)
			if tt.notWant != "" {
				assert.NotContains(t, body, tt.notWant)
			}
			assert.NotContains(t, body, "eu-west")
			assert.NotContains(t, body, "Cutover Request Accepted")
		})
	}
}
