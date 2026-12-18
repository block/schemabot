package tern

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// failingSettledStore fails the read of an apply's settled control requests.
// With hangUp set it first cancels the caller's context, as gRPC does when the
// caller disconnects during the read.
type failingSettledStore struct {
	storage.ControlRequestStore
	hangUp context.CancelFunc
}

func (s *failingSettledStore) ListSettled(ctx context.Context, _ int64) ([]*storage.ApplyControlRequest, error) {
	if s.hangUp != nil {
		s.hangUp()
		return nil, ctx.Err()
	}
	return nil, errors.New("storage unavailable")
}

// settledReadSite is one of the three progress paths that read settled
// control requests, set up on the shared apply fixture.
type settledReadSite struct {
	name             string
	tasks            func(fx *sharedApplyFixture) []*storage.Task
	applyOperationID string
}

var settledReadSites = []settledReadSite{
	{"an operation with tasks", func(fx *sharedApplyFixture) []*storage.Task { return []*storage.Task{fx.firstTask, fx.secondTask} }, "11"},
	{"a task-less operation", func(fx *sharedApplyFixture) []*storage.Task { return []*storage.Task{fx.firstTask} }, "12"},
	{"a task-less apply", func(*sharedApplyFixture) []*storage.Task { return nil }, ""},
}

func newSettledReadFixture(t *testing.T, site settledReadSite, store *failingSettledStore) (*sharedApplyFixture, *bytes.Buffer) {
	t.Helper()
	fx := newSharedApplyFixture(state.ApplyOperation.Running, state.ApplyOperation.Running, state.Task.Running, state.Task.Running)
	st := fx.client.storage.(*exactProgressStorage)
	st.tasks = &exactProgressTaskStore{tasks: site.tasks(fx)}
	st.controlRequests = store
	var logs bytes.Buffer
	fx.client.logger = slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return fx, &logs
}

// The control plane hangs up during a progress poll, for example because its
// pod shut down, and gRPC cancels the settled control request read. Nobody
// will receive the response, so on every path the poll ends with the
// cancellation instead of building one, and it logs at debug, not as an error.
func TestProgressStopsWhenTheCallerHangsUpDuringTheSettledRead(t *testing.T) {
	for _, site := range settledReadSites {
		t.Run(site.name, func(t *testing.T) {
			ctx, hangUp := context.WithCancel(t.Context())
			fx, logs := newSettledReadFixture(t, site, &failingSettledStore{hangUp: hangUp})

			resp, err := fx.client.Progress(ctx, &ternv1.ProgressRequest{ApplyId: fx.apply.ApplyIdentifier, Environment: "staging", ApplyOperationId: site.applyOperationID})
			require.ErrorIs(t, err, context.Canceled)
			assert.Nil(t, resp)
			assert.Contains(t, logs.String(), "the caller hung up while its settled control requests were being read")
			assert.NotContains(t, logs.String(), "level=ERROR")
		})
	}
}

// The settled control request read fails while the control plane is still
// waiting. The response is served without them, since the next poll reads
// them again, and the failure logs as an error naming the apply.
func TestProgressServesWithoutSettledRequestsWhenTheReadFails(t *testing.T) {
	for _, site := range settledReadSites {
		t.Run(site.name, func(t *testing.T) {
			fx, logs := newSettledReadFixture(t, site, &failingSettledStore{})

			resp, err := fx.client.Progress(t.Context(), &ternv1.ProgressRequest{ApplyId: fx.apply.ApplyIdentifier, Environment: "staging", ApplyOperationId: site.applyOperationID})
			require.NoError(t, err)
			assert.Equal(t, ternv1.State_STATE_RUNNING, resp.State)
			assert.Empty(t, resp.SettledControlRequests)
			assert.Contains(t, logs.String(), "level=ERROR")
			assert.Contains(t, logs.String(), "apply-shared-deployment")
		})
	}
}

// The control plane hangs up during a batch progress poll. The batch ends with
// the cancellation instead of answering each remaining operation with a
// warning.
func TestBatchProgressStopsWhenTheCallerHangsUp(t *testing.T) {
	ctx, hangUp := context.WithCancel(t.Context())
	fx, logs := newSettledReadFixture(t, settledReadSites[0], &failingSettledStore{hangUp: hangUp})

	resp, err := fx.client.BatchProgress(ctx, batchProgressRequest(fx, "11", "12"))
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, resp)
	assert.Contains(t, logs.String(), "batch progress: the caller hung up")
	assert.NotContains(t, logs.String(), "level=WARN")
	assert.NotContains(t, logs.String(), "level=ERROR")
}
