package tern

import (
	"context"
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

// resendAfterTheWindowClosed records that operationID's send lost its answer
// longer ago than the window, and makes the next send fail with an ordinary
// network error, so that send closes the window.
func (fx *unknownStartFixture) resendAfterTheWindowClosed(t *testing.T, operationID int64) {
	t.Helper()
	stamped, err := fx.controlRequests.requests[0].WithCutoverOutcomeUnknownSince(operationID, time.Now().Add(-startOutcomeUnknownWindow-time.Minute))
	require.NoError(t, err)
	fx.controlRequests.requests[0].Metadata = stamped
	fx.engine.startErr = errors.New("get deploy request #9: dial tcp 10.0.0.1:443: connect: connection refused")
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
	fx.resendAfterTheWindowClosed(t, 0)

	handled, err := fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
	require.Error(t, err)
	assert.True(t, handled)
	assert.Nil(t, fx.pending(t), "the window bounds how long the request stays pending")
	require.Len(t, fx.controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, fx.controlRequests.requests[0].Status)
	assert.Equal(t, deferredStartUnconfirmedMessage, fx.controlRequests.requests[0].ErrorMessage)
	assert.True(t, hasLogMessageContaining(fx.logs.logs, "could not confirm the start"))
	assert.Equal(t, state.Apply.WaitingForDeploy, fx.apply.State)
}

// A resend that the engine accepts after an earlier send lost its answer
// completes the request, and the apply moves on with its deploy.
func TestLocalClient_ProcessPendingStartCompletesWhenAResendIsAccepted(t *testing.T) {
	fx := newUnknownStartFixture()
	_, err := fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
	require.NoError(t, err)
	require.NotNil(t, fx.pending(t), "the first send lost its answer, so the request is held")

	fx.engine.startErr = nil
	fx.engine.progressResult = &engine.ProgressResult{State: engine.StateCompleted}
	handled, err := fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
	require.NoError(t, err)
	assert.True(t, handled)
	assert.Equal(t, 2, fx.engine.startCount)
	assert.Nil(t, fx.pending(t), "the accepted resend answers the request")
	assert.Equal(t, storage.ControlRequestCompleted, fx.controlRequests.requests[0].Status)
	assert.Equal(t, state.Apply.Completed, fx.apply.State, "the deploy runs on to completion")
}

// A rollout's operations share one start request, and each sends it under its
// own operation lease. A lost answer stamps the operation that sent it, not
// the whole request, so another operation's first send that fails outright is
// not mistaken for an unknown outcome and fails the request at once.
func TestLocalClient_ProcessPendingStartStampsTheOperationThatSent(t *testing.T) {
	fx := newUnknownStartFixture()
	operation := func(id int64) context.Context {
		return storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: fx.apply.ID, OperationID: id, Owner: "driver", Token: "op-token"})
	}

	_, err := fx.client.processPendingStartControlRequest(operation(7), fx.apply, map[string]string{}, false)
	require.NoError(t, err)
	pending := fx.pending(t)
	require.NotNil(t, pending)
	stamped, err := pending.CutoverOutcomeUnknownSince(7)
	require.NoError(t, err)
	assert.False(t, stamped.IsZero(), "operation 7 lost its answer, so its stamp is recorded")
	whole, err := pending.CutoverOutcomeUnknownSince(0)
	require.NoError(t, err)
	assert.True(t, whole.IsZero(), "the stamp belongs to operation 7, not to the whole request")

	fx.engine.startErr = errors.New("deploy request #9 not found")
	_, err = fx.client.processPendingStartControlRequest(operation(8), fx.apply, map[string]string{}, false)
	require.Error(t, err)
	assert.Nil(t, fx.pending(t), "operation 8 never lost an answer, so its definite error fails the request")
	assert.Contains(t, fx.controlRequests.requests[0].ErrorMessage, "deploy request #9 not found")
}

// An operation whose stamp is older than the window settles the request as
// unconfirmed when its resend errs.
func TestLocalClient_ProcessPendingStartSettlesAnOperationsUnknownOutcomeAfterTheWindow(t *testing.T) {
	fx := newUnknownStartFixture()
	fx.resendAfterTheWindowClosed(t, 7)
	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: fx.apply.ID, OperationID: 7, Owner: "driver", Token: "op-token"})

	_, err := fx.client.processPendingStartControlRequest(ctx, fx.apply, map[string]string{}, false)
	require.Error(t, err)
	assert.Equal(t, storage.ControlRequestFailed, fx.controlRequests.requests[0].Status)
	assert.Equal(t, deferredStartUnconfirmedMessage, fx.controlRequests.requests[0].ErrorMessage)
}

// A send most often loses its answer because the drive's context ended. The
// stamp is still recorded, so the next drive keeps the window and does not
// read its own ordinary error as the outcome of the send that may have begun
// the deploy.
func TestLocalClient_ProcessPendingStartStampsWhenTheDriveWasCancelled(t *testing.T) {
	fx := newUnknownStartFixture()
	fx.client.storage.(*exactProgressStorage).controlRequests = contextAwareControlRequests{fx.controlRequests}
	ctx, cancel := context.WithCancel(t.Context())
	fx.client.planetscaleEngine = &hookedStartEngine{fakeControlEngine: fx.engine, beforeAnswer: func(context.Context) { cancel() }}

	_, err := fx.client.processPendingStartControlRequest(ctx, fx.apply, map[string]string{}, false)
	require.NoError(t, err, "the lost answer is held, not reported as a failure")
	since, err := fx.pending(t).CutoverOutcomeUnknownSince(0)
	require.NoError(t, err)
	assert.False(t, since.IsZero(), "the stamp is written even though the drive's context ended")

	fx.client.planetscaleEngine = fx.engine
	fx.engine.startErr = errors.New("deploy request #9 is not ready to deploy")
	_, err = fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
	require.NoError(t, err)
	assert.NotNil(t, fx.pending(t), "the next drive keeps the request pending inside the window")
}

// The window closes while an operator's new start is re-armed on the same row.
// The drive settles only the command it evaluated, so the new command stays
// pending with its own window and no unconfirmed event is logged against it.
func TestLocalClient_ProcessPendingStartLeavesARearmedRequestPending(t *testing.T) {
	fx := newUnknownStartFixture()
	fx.resendAfterTheWindowClosed(t, 0)
	fx.client.planetscaleEngine = &hookedStartEngine{fakeControlEngine: fx.engine, beforeAnswer: func(context.Context) {
		fx.controlRequests.requests[0].Revision++
		fx.controlRequests.requests[0].Metadata = nil
	}}

	_, err := fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
	require.ErrorContains(t, err, "re-armed by another command")
	require.NotNil(t, fx.pending(t), "the re-armed command is not failed with the old command's window")
	assert.Empty(t, fx.controlRequests.requests[0].ErrorMessage)
	assert.False(t, hasLogMessageContaining(fx.logs.logs, "could not confirm the start"))
}

// A drive that cannot read when an earlier send lost its answer, or cannot
// fail the request, reports both errors instead of dropping the second.
func TestLocalClient_ProcessPendingStartReportsBothErrorsWhenStorageFails(t *testing.T) {
	t.Run("the stamp cannot be read", func(t *testing.T) {
		fx := newUnknownStartFixture()
		fx.controlRequests.requests[0].Metadata = []byte("{")

		_, err := fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
		require.ErrorContains(t, err, "reading when an earlier send lost its answer also failed")
		assert.NotNil(t, fx.pending(t), "a request whose stamp cannot be read is not settled")
	})
	t.Run("the request cannot be failed", func(t *testing.T) {
		fx := newUnknownStartFixture()
		fx.client.storage.(*exactProgressStorage).controlRequests = failPendingRefusedControlRequests{fx.controlRequests}
		fx.engine.startErr = errors.New("deploy request #9 not found")

		_, err := fx.client.processPendingStartControlRequest(t.Context(), fx.apply, map[string]string{}, false)
		require.ErrorContains(t, err, "deploy request #9 not found")
		require.ErrorContains(t, err, "failing the pending start request also failed")
	})
}

// hookedStartEngine runs beforeAnswer inside Start, before the engine answers,
// standing in for what happens while the send is in flight.
type hookedStartEngine struct {
	*fakeControlEngine
	beforeAnswer func(context.Context)
}

func (e *hookedStartEngine) Start(ctx context.Context, req *engine.ControlRequest) (*engine.ControlResult, error) {
	e.beforeAnswer(ctx)
	return e.fakeControlEngine.Start(ctx, req)
}

// contextAwareControlRequests fails a metadata write whose context has ended,
// as a database connection does.
type contextAwareControlRequests struct{ *testControlRequestStore }

func (s contextAwareControlRequests) UpdateMetadata(ctx context.Context, applyID int64, operation storage.ControlOperation, update func(*storage.ApplyControlRequest) ([]byte, error)) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.testControlRequestStore.UpdateMetadata(ctx, applyID, operation, update)
}

// failPendingRefusedControlRequests fails every FailPending write.
type failPendingRefusedControlRequests struct{ *testControlRequestStore }

func (s failPendingRefusedControlRequests) FailPending(context.Context, int64, storage.ControlOperation, string) error {
	return errors.New("storage write failed")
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
