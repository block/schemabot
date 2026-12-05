package webhook

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// settledStartControlStore serves one start request that an earlier run of a
// PR command already settled, and counts metadata writes, which is how a start
// acknowledgement is recorded.
type settledStartControlStore struct {
	storage.ControlRequestStore
	start          *storage.ApplyControlRequest
	metadataWrites atomic.Int32
}

func (s *settledStartControlStore) GetByOperation(_ context.Context, _ int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op != storage.ControlOperationStart {
		return nil, nil
	}
	return s.start, nil
}

func (s *settledStartControlStore) UpdateMetadata(context.Context, int64, storage.ControlOperation, func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	s.metadataWrites.Add(1)
	return true, nil
}

type settledStartStorage struct {
	planControlStorage
	controls *settledStartControlStore
}

func (s *settledStartStorage) ControlRequests() storage.ControlRequestStore { return s.controls }

// GitHub redelivers a start comment that SchemaBot already handled. The reply
// says where the schema change is now and never queues the start again. A
// start that settled may be one a stop withdrew before it took effect, so the
// reply does not claim the schema change resumed, and it offers the start
// command only when a new start would be admitted. The failure's own text
// stays out of the comment, and no acknowledgement is recorded for the
// redelivery.
func TestStartCommandRedeliveryAnswersWithTheFirstRun(t *testing.T) {
	tests := []struct {
		name         string
		tenant       string
		status       storage.ControlRequestStatus
		errMessage   string
		applyState   string
		supersededBy string
		deferDeploy  bool
		want         string
		notWant      string
	}{
		{
			name:       "the start was handled and the schema change runs on",
			status:     storage.ControlRequestCompleted,
			applyState: state.Apply.Running,
			want:       "SchemaBot already handled this start command. The schema change is now `running`; the PR progress comment shows where it is.",
			notWant:    "To start it",
		},
		{
			name:       "the start was handled and the schema change has since completed",
			status:     storage.ControlRequestCompleted,
			applyState: state.Apply.Completed,
			want:       "SchemaBot already handled this start command. The schema change is now `completed`; the PR progress comment shows how it ended.",
			notWant:    "To start it",
		},
		{
			name:       "the start was handled and the schema change is stopped again",
			status:     storage.ControlRequestCompleted,
			applyState: state.Apply.Stopped,
			want:       "SchemaBot already handled this start command. The schema change is `stopped`. To start it, comment `schemabot start apply-123 -e staging`.",
		},
		{
			name:       "the start failed and the schema change is still stopped on a tenanted deployment",
			tenant:     "alpha",
			status:     storage.ControlRequestFailed,
			errMessage: "no stopped tasks on db-eu-west-1.internal",
			applyState: state.Apply.Stopped,
			want:       "it did not take effect. The schema change is `stopped`. To start it, comment `schemabot start apply-123 -e staging --tenant alpha`.",
		},
		{
			name:       "the start failed and the deploy still waits",
			status:     storage.ControlRequestFailed,
			errMessage: "no stopped tasks on db-eu-west-1.internal",
			applyState: state.Apply.WaitingForDeploy,
			want:       "To start it, comment `schemabot start apply-123 -e staging`.",
		},
		{
			name:         "the schema change is stopped but another apply superseded it",
			status:       storage.ControlRequestCompleted,
			applyState:   state.Apply.Stopped,
			supersededBy: "apply-456",
			want:         "The schema change is now `stopped`; the PR progress comment shows where it is.",
			notWant:      "To start it",
		},
		{
			name:        "the schema change is stopped and defers its deploy",
			status:      storage.ControlRequestCompleted,
			applyState:  state.Apply.Stopped,
			deferDeploy: true,
			want:        "The schema change is now `stopped`; the PR progress comment shows where it is.",
			notWant:     "To start it",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, mux := setupGitHubServer(t)
			comments := recordComments(t, mux)
			apply := commandIDTestApply()
			apply.State = tt.applyState
			apply.SupersededBy = tt.supersededBy
			if tt.deferDeploy {
				opts := apply.GetOptions()
				opts.DeferDeploy = true
				apply.SetOptions(opts)
			}
			metadata, err := storage.WithControlCommandID(nil, storage.NewControlCommandID(7, 4242))
			require.NoError(t, err)
			controls := &settledStartControlStore{start: &storage.ApplyControlRequest{
				ApplyID:      7,
				Operation:    storage.ControlOperationStart,
				Status:       tt.status,
				ErrorMessage: tt.errMessage,
				RequestedBy:  formatGitHubCaller("testuser", "octocat/hello-world", 1),
				Metadata:     metadata,
			}}
			st := &settledStartStorage{
				planControlStorage: planControlStorage{applies: &planControlApplyStore{apply: apply}},
				controls:           controls,
			}
			h := unlockTestHandler(t, st, ghclient.NewInstallationClient(client, testLogger()))
			h.service.Config().Tenant = tt.tenant
			h.service.RegisterTernClient(api.DefaultDeployment, "staging", &controlStubTernClient{})
			result := durableControlCommandResult()
			result.CommentID = 4242

			retry, err := h.startCommandCore(t.Context(), "octocat/hello-world", 1, 12345, "testuser", result)

			require.NoError(t, err)
			assert.False(t, retry, "a command that already ran must not be re-driven")
			body := requireComment(t, comments, "start already handled comment")
			assert.Contains(t, body, "## Start Already Handled")
			assert.Contains(t, body, tt.want)
			if tt.notWant != "" {
				assert.NotContains(t, body, tt.notWant)
			}
			assert.NotContains(t, body, "eu-west")
			assert.NotContains(t, body, "Request Accepted", "the redelivery does not acknowledge a start again")
			assert.Zero(t, controls.metadataWrites.Load(), "the redelivery records no start acknowledgement")
		})
	}
}
