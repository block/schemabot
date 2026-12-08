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

// settledRevertWindowControlStore serves one revert-window request that an
// earlier run of a PR command already settled.
type settledRevertWindowControlStore struct {
	storage.ControlRequestStore
	request *storage.ApplyControlRequest
}

func (s *settledRevertWindowControlStore) GetByOperation(_ context.Context, _ int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op != s.request.Operation {
		return nil, nil
	}
	return s.request, nil
}

// UpdateMetadata rewrites the served request's metadata, as the store does
// under the request's row lock.
func (s *settledRevertWindowControlStore) UpdateMetadata(ctx context.Context, _ int64, op storage.ControlOperation, update func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	if op != s.request.Operation {
		return false, nil
	}
	return updateServedRequestMetadata(ctx, s.request, update)
}

type settledRevertWindowStorage struct {
	planControlStorage
	controls *settledRevertWindowControlStore
}

func (s *settledRevertWindowStorage) ControlRequests() storage.ControlRequestStore {
	return s.controls
}

// GitHub redelivers a revert or skip-revert comment that SchemaBot already
// ran. The reply names how the first run ended and never sends the control
// again: one that ran needs nothing more, and one that did not names the
// command that retries it while the revert window is still open. The
// refusal's own text stays out of the comment.
func TestRevertWindowCommandRedeliveryAnswersWithTheFirstRun(t *testing.T) {
	type command struct {
		name      string
		heading   string
		operation storage.ControlOperation
		run       func(h *Handler, ctx context.Context, result CommandResult) (bool, error)
	}
	commands := []command{
		{
			name:      "revert",
			heading:   "## Revert Already Handled",
			operation: storage.ControlOperationRevert,
			run: func(h *Handler, ctx context.Context, result CommandResult) (bool, error) {
				return h.revertCommandCore(ctx, "octocat/hello-world", 1, 12345, "testuser", result)
			},
		},
		{
			name:      "skip-revert",
			heading:   "## Skip-Revert Already Handled",
			operation: storage.ControlOperationSkipRevert,
			run: func(h *Handler, ctx context.Context, result CommandResult) (bool, error) {
				return h.skipRevertCommandCore(ctx, "octocat/hello-world", 1, 12345, "testuser", result)
			},
		},
	}
	tests := []struct {
		name       string
		tenant     string
		status     storage.ControlRequestStatus
		errMessage string
		applyState string
		want       func(command string) string
		notWant    string
	}{
		{
			name:       "it ran and the schema change is still finishing",
			status:     storage.ControlRequestCompleted,
			applyState: state.Apply.Reverting,
			want: func(command string) string {
				return "SchemaBot already handled this " + command + " command, and the " + command + " ran. The PR progress comment shows where the schema change is now."
			},
		},
		{
			name:       "it ran and the schema change has since ended",
			status:     storage.ControlRequestCompleted,
			applyState: state.Apply.Completed,
			want: func(command string) string {
				return "the " + command + " ran. The schema change is now `completed`; the PR progress comment shows how it ended."
			},
		},
		{
			name:       "it was refused and the revert window is still open",
			status:     storage.ControlRequestFailed,
			errMessage: "deploy request closed on db-eu-west-1.internal",
			applyState: state.Apply.RevertWindow,
			want: func(command string) string {
				return "the " + command + " did not take effect. The schema change is still in its revert window. To try again, comment `schemabot " + command + " apply-123 -e staging`."
			},
		},
		{
			name:       "it was refused on a tenanted deployment and the revert window is still open",
			tenant:     "alpha",
			status:     storage.ControlRequestFailed,
			errMessage: "deploy request closed on db-eu-west-1.internal",
			applyState: state.Apply.RevertWindow,
			want: func(command string) string {
				return "To try again, comment `schemabot " + command + " apply-123 -e staging --tenant alpha`."
			},
		},
		{
			name:       "it was refused and the schema change has since left its revert window",
			status:     storage.ControlRequestFailed,
			errMessage: "deploy request closed on db-eu-west-1.internal",
			applyState: state.Apply.Reverting,
			want: func(command string) string {
				return "the " + command + " did not take effect. The schema change is now `reverting`"
			},
			notWant: "To try again",
		},
		{
			name:       "it was refused and the revert window has since closed",
			status:     storage.ControlRequestFailed,
			errMessage: "deploy request closed on db-eu-west-1.internal",
			applyState: state.Apply.Completed,
			want: func(command string) string {
				return "the " + command + " did not take effect. The schema change is now `completed`; the PR progress comment shows where it is."
			},
		},
	}
	for _, cmd := range commands {
		for _, tt := range tests {
			t.Run(cmd.name+": "+tt.name, func(t *testing.T) {
				client, mux := setupGitHubServer(t)
				comments := recordComments(t, mux)
				apply := commandIDTestApply()
				apply.Engine = storage.EnginePlanetScale
				apply.DatabaseType = storage.DatabaseTypeVitess
				apply.State = tt.applyState
				metadata, err := storage.WithControlCommandID(nil, storage.NewControlCommandID(7, 4242))
				require.NoError(t, err)
				st := &settledRevertWindowStorage{
					planControlStorage: planControlStorage{applies: &planControlApplyStore{apply: apply}},
					controls: &settledRevertWindowControlStore{request: &storage.ApplyControlRequest{
						ApplyID:      7,
						Operation:    cmd.operation,
						Status:       tt.status,
						ErrorMessage: tt.errMessage,
						Metadata:     metadata,
					}},
				}
				h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
				h.service.Config().Tenant = tt.tenant
				h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})
				result := durableControlCommandResult()
				result.CommentID = 4242

				retry, err := cmd.run(h, t.Context(), result)

				require.NoError(t, err)
				assert.False(t, retry, "a command that already ran must not be re-driven")
				body := requireComment(t, comments, cmd.name+" already handled comment")
				assert.Contains(t, body, cmd.heading)
				assert.Contains(t, body, tt.want(cmd.name))
				if tt.notWant != "" {
					assert.NotContains(t, body, tt.notWant)
				}
				assert.NotContains(t, body, "eu-west")
				assert.NotContains(t, body, "Request Accepted")
			})
		}
	}
}
