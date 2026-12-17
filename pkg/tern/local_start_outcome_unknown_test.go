package tern

import (
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// unknownStartFixture is a deferred deploy parked at waiting_for_deploy with a
// pending operator start whose first send loses its answer.
type unknownStartFixture struct {
	client          *LocalClient
	apply           *storage.Apply
	controlRequests *testControlRequestStore
	engine          *fakeControlEngine
	logs            *mockApplyLogStore
}

func newUnknownStartFixture() *unknownStartFixture {
	apply := &storage.Apply{
		ID:              141,
		ApplyIdentifier: "apply-start-outcome-unknown-local",
		Database:        "appdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		Environment:     "staging",
		State:           state.Apply.WaitingForDeploy,
	}
	task := &storage.Task{
		ID:             471,
		ApplyID:        apply.ID,
		TaskIdentifier: "task-start-outcome-unknown-local",
		Database:       "appdb",
		Namespace:      "appdb",
		DatabaseType:   storage.DatabaseTypeVitess,
		TableName:      "orders",
		State:          state.Task.Pending,
	}
	fx := &unknownStartFixture{
		apply: apply,
		controlRequests: &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
			ID:          1,
			ApplyID:     apply.ID,
			Operation:   storage.ControlOperationStart,
			Status:      storage.ControlRequestPending,
			RequestedBy: "cli:alice",
		}}},
		engine: &fakeControlEngine{startErr: engine.NewOutcomeUnknownError("deploy request #9: connection reset by peer")},
		logs:   &mockApplyLogStore{},
	}
	fx.client = &LocalClient{
		config:            LocalConfig{Database: "appdb", Type: storage.DatabaseTypeVitess},
		planetscaleEngine: fx.engine,
		storage: &exactProgressStorage{
			applies:         &exactProgressApplyStore{apply: apply},
			tasks:           &exactProgressTaskStore{tasks: []*storage.Task{task}},
			logs:            fx.logs,
			controlRequests: fx.controlRequests,
		},
		logger: slog.Default(),
	}
	return fx
}

// pending returns the stored pending start request, or nil.
func (fx *unknownStartFixture) pending(t *testing.T) *storage.ApplyControlRequest {
	t.Helper()
	req, err := fx.controlRequests.GetPending(t.Context(), fx.apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	return req
}

// A start whose engine cannot tell whether its backend began the deploy (the
// connection broke while the call was in flight) must not be failed: the
// deploy may be running. The request stays pending and records when its
// outcome became unknown, and the apply stays waiting_for_deploy. A resend
// that errs says nothing about the first send, so it keeps the request pending
// and keeps the time the outcome first became unknown.
func TestLocalClient_ProcessPendingStartKeepsRequestPendingWhenOutcomeUnknown(t *testing.T) {
	fx := newUnknownStartFixture()

	handled, err := fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
	require.NoError(t, err)
	assert.True(t, handled)
	assert.Equal(t, 1, fx.engine.startCount)
	pending := fx.pending(t)
	require.NotNil(t, pending, "an unknown outcome must keep the start request pending for a later drive")
	since, err := pending.CutoverOutcomeUnknownSince(0)
	require.NoError(t, err)
	assert.False(t, since.IsZero(), "the request row records when its outcome became unknown, so a later drive keeps the window")
	assert.Equal(t, state.Apply.WaitingForDeploy, fx.apply.State, "the deploy may be running, so the apply is not moved")

	fx.engine.startErr = errors.New("get deploy request #9: dial tcp 10.0.0.1:443: connect: connection refused")
	handled, err = fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
	require.NoError(t, err)
	assert.True(t, handled)
	assert.Equal(t, 2, fx.engine.startCount)
	pending = fx.pending(t)
	require.NotNil(t, pending, "a failed resend must not settle a request whose first send may have started the deploy")
	resent, err := pending.CutoverOutcomeUnknownSince(0)
	require.NoError(t, err)
	assert.True(t, since.Equal(resent), "a resend keeps the time the outcome first became unknown")
}

// A backend that stays unreachable for the whole window settles the request as
// unconfirmed instead of keeping it pending forever. The message does not claim
// the deploy failed.
func TestLocalClient_ProcessPendingStartSettlesAnUnknownOutcomeAfterTheWindow(t *testing.T) {
	fx := newUnknownStartFixture()
	stamped, err := fx.controlRequests.requests[0].WithCutoverOutcomeUnknownSince(0, time.Now().Add(-startOutcomeUnknownWindow-time.Minute))
	require.NoError(t, err)
	fx.controlRequests.requests[0].Metadata = stamped
	fx.engine.startErr = errors.New("get deploy request #9: dial tcp 10.0.0.1:443: connect: connection refused")

	handled, err := fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
	require.Error(t, err)
	assert.True(t, handled)
	assert.Nil(t, fx.pending(t), "the window bounds how long the request stays pending")
	require.Len(t, fx.controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, fx.controlRequests.requests[0].Status)
	assert.Equal(t, startOutcomeUnconfirmedMessage, fx.controlRequests.requests[0].ErrorMessage)
	assert.True(t, hasLogMessageContaining(fx.logs.logs, "could not confirm the start"))
	assert.Equal(t, state.Apply.WaitingForDeploy, fx.apply.State)
}

// An error that is not an unknown outcome, on a start nothing has lost an
// answer for, still fails the request at once: the deploy did not begin.
func TestLocalClient_ProcessPendingStartFailsRequestOnADefiniteError(t *testing.T) {
	fx := newUnknownStartFixture()
	fx.engine.startErr = errors.New("deploy request #9 not found")

	handled, err := fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
	require.Error(t, err)
	assert.True(t, handled)
	assert.Nil(t, fx.pending(t))
	require.Len(t, fx.controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, fx.controlRequests.requests[0].Status)
	assert.Contains(t, fx.controlRequests.requests[0].ErrorMessage, "deploy request #9 not found")
}
