package tern

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// controlMissingRemoteFixture is a running apply with one running task and one
// pending control request, driven against a data plane that is scripted to
// answer the control RPC and the progress read a certain way.
type controlMissingRemoteFixture struct {
	client          *GRPCClient
	apply           *storage.Apply
	storedApply     *mockApplyStore
	task            *storage.Task
	controlRequests *testControlRequestStore
	operation       storage.ControlOperation
	scope           applyTaskScope
}

func newControlMissingRemoteFixture(t *testing.T, server *capturingTernServer, operation storage.ControlOperation) *controlMissingRemoteFixture {
	t.Helper()
	client, cleanup := testCapturingGRPCClient(t, server)
	t.Cleanup(cleanup)

	apply := &storage.Apply{
		ID:              7,
		ApplyIdentifier: "apply-grpc-missing-remote",
		ExternalID:      "remote-grpc-missing",
		PlanID:          99,
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Environment:     "staging",
		State:           state.Apply.Running,
	}
	task := &storage.Task{
		ID:             11,
		TaskIdentifier: "task-users",
		ApplyID:        apply.ID,
		Namespace:      "default",
		TableName:      "users",
		State:          state.Task.Running,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   operation,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	storedApply := *apply
	applyStore := &mockApplyStore{apply: &storedApply}
	client.storage = &mockStorage{
		applies:         applyStore,
		tasks:           &mockTaskStore{tasks: []*storage.Task{task}},
		logs:            &mockApplyLogStore{},
		controlRequests: controlRequests,
	}
	return &controlMissingRemoteFixture{
		client:          client,
		apply:           apply,
		storedApply:     applyStore,
		task:            task,
		controlRequests: controlRequests,
		operation:       operation,
		scope:           wholeApplyTaskScope(),
	}
}

func (f *controlMissingRemoteFixture) process(t *testing.T) (bool, error) {
	t.Helper()
	if f.operation == storage.ControlOperationStop {
		return f.client.processPendingStopControlRequest(t.Context(), f.apply, f.scope)
	}
	return f.client.processPendingCancelControlRequest(t.Context(), f.apply, f.scope)
}

func (f *controlMissingRemoteFixture) pending(t *testing.T) *storage.ApplyControlRequest {
	t.Helper()
	req, err := f.controlRequests.GetPending(t.Context(), f.apply.ID, f.operation)
	require.NoError(t, err)
	return req
}

// setControlErr scripts the data plane's answer to the stop or cancel RPC.
func setControlErr(server *capturingTernServer, operation storage.ControlOperation, err error) {
	if operation == storage.ControlOperationStop {
		server.stopErr = err
		return
	}
	server.cancelErr = err
}

// A stop or cancel for a remote apply the data plane no longer has must fail the
// apply on the claim that finds it, the same way the poll loop does, so the
// terminal sweep can answer the request. Left pending, every later claim would
// exit at the same point and the request would never resolve. The control RPC
// either answers with an error of its own, which for cancel is a plain Internal
// that says nothing about the remote apply, or accepts the request and leaves
// the following progress read to find the apply gone.
func TestGRPCClient_ControlRequestFailsApplyWhenRemoteApplyIsMissing(t *testing.T) {
	const (
		notFoundMessage = "was not found by data plane while processing a pending control request"
		noActiveMessage = "no active schema change while processing a pending control request"
	)
	progressAnswers := []struct {
		name     string
		err      error
		state    ternv1.State
		stateSet bool
		message  string
	}{
		{
			name:    "progress answers NotFound",
			err:     status.Error(codes.NotFound, "apply not found"),
			message: notFoundMessage,
		},
		{
			name:     "progress answers no active change",
			state:    ternv1.State_STATE_NO_ACTIVE_CHANGE,
			stateSet: true,
			message:  noActiveMessage,
		},
	}
	controlErrs := map[storage.ControlOperation]error{
		storage.ControlOperationStop:   status.Error(codes.NotFound, "apply not found"),
		storage.ControlOperationCancel: status.Error(codes.Internal, "cancel apply: lookup failed"),
	}

	for _, operation := range []storage.ControlOperation{storage.ControlOperationStop, storage.ControlOperationCancel} {
		for _, answer := range progressAnswers {
			for _, controlFails := range []bool{false, true} {
				name := string(operation) + " " + answer.name
				if controlFails {
					name = string(operation) + " errors and " + answer.name
				}
				t.Run(name, func(t *testing.T) {
					server := &capturingTernServer{
						progressErr:      answer.err,
						progressState:    answer.state,
						progressStateSet: answer.stateSet,
					}
					if controlFails {
						setControlErr(server, operation, controlErrs[operation])
					}
					f := newControlMissingRemoteFixture(t, server, operation)

					standDown, err := f.process(t)
					require.Error(t, err)
					assert.ErrorIs(t, err, errControlPathRemoteApplyMissing, "the caller must be able to tell the apply is already settled")
					assert.Contains(t, err.Error(), "remote-grpc-missing")
					assert.True(t, standDown, "the drive must end once the apply has failed")

					assert.Equal(t, state.Apply.Failed, f.storedApply.apply.State)
					assert.Contains(t, f.storedApply.apply.ErrorMessage, answer.message)
					assert.NotNil(t, f.storedApply.apply.CompletedAt)
					assert.Equal(t, state.Task.Failed, f.task.State)
					assert.Contains(t, f.task.ErrorMessage, answer.message)

					// The failed apply is terminal, so the drive tail's sweep resolves the
					// request instead of leaving it pending for every later claim.
					require.NoError(t, SettlePendingRequestsForTerminalApply(t.Context(), f.client.storage, discardLogger(), f.storedApply.apply))
					assert.Nil(t, f.pending(t), "the %s request must resolve once the apply has failed", operation)
				})
			}
		}
	}
}

// A drive scoped to one deployment of a multi-deployment apply owns only that
// deployment's operation. When the data plane no longer has that deployment's
// remote apply, the drive fails the operation's own task and leaves the parent
// apply, the sibling deployment's task, and the pending request to the rollout
// projection, which owns the parent verdict.
func TestGRPCClient_OperationScopedControlRequestFailsOnlyItsOperation(t *testing.T) {
	for _, operation := range []storage.ControlOperation{storage.ControlOperationStop, storage.ControlOperationCancel} {
		t.Run(string(operation), func(t *testing.T) {
			server := &capturingTernServer{progressErr: status.Error(codes.NotFound, "apply not found")}
			f := newControlMissingRemoteFixture(t, server, operation)
			const ownOperation, siblingOperation = int64(42), int64(43)
			f.task.ApplyOperationID = new(ownOperation)
			sibling := &storage.Task{
				ID: 12, TaskIdentifier: "task-orders", ApplyID: f.apply.ID, ApplyOperationID: new(siblingOperation),
				Namespace: "default", TableName: "orders", State: state.Task.Running,
			}
			f.client.storage.(*mockStorage).tasks = &mockTaskStore{tasks: []*storage.Task{f.task, sibling}}
			f.scope = applyTaskScope{
				applyOperationID:   ownOperation,
				operation:          &storage.ApplyOperation{ID: ownOperation, ApplyID: f.apply.ID, Deployment: "deployment-a", ExternalID: "remote-grpc-missing-a"},
				multiOperation:     true,
				operationLeaseOnly: true,
			}

			standDown, err := f.process(t)
			require.Error(t, err)
			assert.ErrorIs(t, err, errControlPathRemoteApplyMissing)
			assert.Contains(t, err.Error(), "remote-grpc-missing-a", "the drive reads its own deployment's remote apply")
			assert.True(t, standDown)

			assert.Equal(t, state.Task.Failed, f.task.State, "the operation's own task fails")
			assert.Equal(t, state.Task.Running, sibling.State, "the sibling deployment's task is left alone")
			assert.Equal(t, state.Apply.Running, f.storedApply.apply.State, "the rollout projection owns the parent verdict")
			assert.NotNil(t, f.pending(t), "the projection settles the %s request once the parent is terminal", operation)
		})
	}
}

// A cancel can be pending on an apply the operator already stopped. When the
// data plane no longer has that remote apply, the stopped apply fails too, so
// the cancel resolves instead of staying pending behind the stopped row.
func TestGRPCClient_CancelOnStoppedApplyFailsApplyWhenRemoteApplyIsMissing(t *testing.T) {
	server := &capturingTernServer{
		cancelErr:   status.Error(codes.Internal, "cancel apply: lookup failed"),
		progressErr: status.Error(codes.NotFound, "apply not found"),
	}
	f := newControlMissingRemoteFixture(t, server, storage.ControlOperationCancel)
	f.apply.State = state.Apply.Stopped
	f.storedApply.apply.State = state.Apply.Stopped

	standDown, err := f.process(t)
	require.Error(t, err)
	assert.True(t, standDown)

	assert.Equal(t, state.Apply.Failed, f.storedApply.apply.State)
	assert.Contains(t, f.storedApply.apply.ErrorMessage, "was not found by data plane while processing a pending control request")
	require.NoError(t, SettlePendingRequestsForTerminalApply(t.Context(), f.client.storage, discardLogger(), f.storedApply.apply))
	assert.Nil(t, f.pending(t), "the cancel must resolve once the stopped apply has failed")
}

// A remote apply that is unreachable is not a missing one. Unavailable and
// DeadlineExceeded keep the request pending and the apply running, so a later
// claim retries once the data plane answers again.
func TestGRPCClient_ControlRequestStaysPendingWhenRemoteIsUnreachable(t *testing.T) {
	for _, operation := range []storage.ControlOperation{storage.ControlOperationStop, storage.ControlOperationCancel} {
		for _, code := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
			t.Run(string(operation)+" "+code.String(), func(t *testing.T) {
				unreachable := status.Error(code, "data plane unreachable")
				server := &capturingTernServer{progressErr: unreachable}
				setControlErr(server, operation, unreachable)
				f := newControlMissingRemoteFixture(t, server, operation)

				standDown, err := f.process(t)
				require.Error(t, err)
				assert.True(t, standDown)

				assert.Equal(t, state.Apply.Running, f.storedApply.apply.State)
				assert.Equal(t, state.Task.Running, f.task.State)
				assert.NotNil(t, f.pending(t), "the %s request must stay pending while the remote is unreachable", operation)
			})
		}
	}
}

// A Cancel that fails with a plain Internal says nothing about whether the
// remote apply exists, so it is the progress read that decides. While progress
// shows the apply still running the request stays pending and the apply is not
// failed.
func TestGRPCClient_CancelInternalErrorDoesNotFailApplyWhileRemoteIsRunning(t *testing.T) {
	server := &capturingTernServer{
		cancelErr:        status.Error(codes.Internal, "cancel apply: transient failure"),
		progressState:    ternv1.State_STATE_RUNNING,
		progressStateSet: true,
		progressTables: []*ternv1.TableProgress{{
			Namespace: "default",
			TableName: "users",
			Status:    state.Task.Running,
		}},
	}
	f := newControlMissingRemoteFixture(t, server, storage.ControlOperationCancel)

	standDown, err := f.process(t)
	require.Error(t, err)
	assert.True(t, standDown)

	assert.Equal(t, state.Apply.Running, f.storedApply.apply.State)
	assert.Equal(t, state.Task.Running, f.task.State)
	assert.NotNil(t, f.pending(t))
}
