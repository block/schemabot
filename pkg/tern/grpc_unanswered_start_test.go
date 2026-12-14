package tern

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// newStoppedStartApply stores an apply the operator stopped and has asked to
// start again, with its task stopped, a pending start request, and a data
// plane that holds the remote apply stopped.
func newStoppedStartApply(t *testing.T, server *capturingTernServer) (*GRPCClient, *storage.Apply, *mockApplyStore, *testControlRequestStore, func()) {
	t.Helper()
	client, cleanup := testCapturingGRPCClient(t, server)
	apply := &storage.Apply{
		ID:              1,
		ApplyIdentifier: "apply-start-unanswered",
		Database:        "testdb",
		DatabaseType:    storage.DatabaseTypeVitess,
		Environment:     "staging",
		ExternalID:      "remote-start-unanswered",
		State:           state.Apply.Running,
	}
	storedApply := *apply
	applies := &mockApplyStore{apply: &storedApply}
	task := &storage.Task{
		ID:             2,
		TaskIdentifier: "task-start-unanswered",
		ApplyID:        apply.ID,
		Namespace:      "default",
		TableName:      "users",
		State:          state.Task.Stopped,
	}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStart,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	client.storage = &mockStorage{
		applies:         applies,
		tasks:           &mockTaskStore{tasks: []*storage.Task{task}},
		logs:            &mockApplyLogStore{},
		controlRequests: controlRequests,
	}
	return client, apply, applies, controlRequests, cleanup
}

func (s *capturingTernServer) getStartCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.startCalls
}

func stoppedUsersProgress() []*ternv1.TableProgress {
	return []*ternv1.TableProgress{{
		Namespace:       "default",
		TableName:       "users",
		Status:          state.Task.Stopped,
		PercentComplete: 35,
	}}
}

// A start call that ends without an answer may have resumed the remote apply,
// because the data plane records a start before it answers. The apply is not
// stored as stopped and the request is not failed: it stays pending with the
// loss stamped on it, and the next drive reads the remote progress, finds the
// apply running, and completes the request without sending another start.
func TestGRPCClient_ResumeApplyStartThatLosesItsAnswerStaysPending(t *testing.T) {
	tests := []struct {
		name string
		code codes.Code
	}{
		{name: "call timed out", code: codes.DeadlineExceeded},
		{name: "data plane unavailable", code: codes.Unavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := &capturingTernServer{
				progressState:    ternv1.State_STATE_STOPPED,
				progressStateSet: true,
				progressTables:   stoppedUsersProgress(),
				startErr:         status.Error(tt.code, "answer lost"),
			}
			client, apply, applies, controlRequests, cleanup := newStoppedStartApply(t, server)
			defer cleanup()

			err := client.ResumeApply(t.Context(), apply)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "outcome unknown, request left pending")
			assert.Equal(t, tt.code, status.Code(err))
			assert.Equal(t, state.Apply.Running, applies.apply.State, "the stored apply is not stored as stopped")
			assert.Empty(t, apply.ErrorMessage)
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
			since, err := controlRequests.requests[0].CutoverOutcomeUnknownSince(0)
			require.NoError(t, err)
			assert.False(t, since.IsZero(), "the first lost answer is stamped on the request")

			server.mu.Lock()
			server.startErr = nil
			server.progressStateSet = false
			server.progressStates = []ternv1.State{ternv1.State_STATE_RUNNING, ternv1.State_STATE_COMPLETED}
			server.progressTables = []*ternv1.TableProgress{{
				Namespace:       "default",
				TableName:       "users",
				Status:          state.Task.Completed,
				PercentComplete: 100,
			}}
			server.mu.Unlock()
			startCalls := server.getStartCalls()
			require.NoError(t, client.ResumeApply(t.Context(), apply))
			assert.Equal(t, startCalls, server.getStartCalls(), "the next drive adopts the running remote apply instead of starting it again")
			pending, err := controlRequests.GetPending(t.Context(), apply.ID, storage.ControlOperationStart)
			require.NoError(t, err)
			assert.Nil(t, pending)
			assert.Equal(t, storage.ControlRequestCompleted, controlRequests.requests[0].Status)
		})
	}
}

// A start whose answer stays lost for the whole window settles as unconfirmed
// instead of keeping the apply claimed forever, and says the data plane's
// progress shows whether it resumed.
func TestGRPCClient_ResumeApplyStartThatStaysUnansweredSettlesAfterTheWindow(t *testing.T) {
	server := &capturingTernServer{
		progressState:    ternv1.State_STATE_STOPPED,
		progressStateSet: true,
		progressTables:   stoppedUsersProgress(),
		startErr:         status.Error(codes.Unavailable, "answer lost"),
	}
	client, apply, _, controlRequests, cleanup := newStoppedStartApply(t, server)
	defer cleanup()
	metadata, err := controlRequests.requests[0].WithCutoverOutcomeUnknownSince(0, time.Now().Add(-startOutcomeUnknownWindow-time.Minute))
	require.NoError(t, err)
	controlRequests.requests[0].Metadata = metadata

	err = client.ResumeApply(t.Context(), apply)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not confirm the start")
	require.Len(t, controlRequests.requests, 1)
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
	assert.Equal(t, startOutcomeUnconfirmedMessage, controlRequests.requests[0].ErrorMessage)
}

// A start the data plane refuses, or fails with a server error before it
// records anything, is a definite answer. The request fails at once and the
// operator is told, rather than waiting out a window for an outcome that is
// known.
func TestGRPCClient_ResumeApplyStartRefusedByTheDataPlaneFailsAtOnce(t *testing.T) {
	for _, code := range []codes.Code{codes.FailedPrecondition, codes.Internal} {
		t.Run(code.String(), func(t *testing.T) {
			server := &capturingTernServer{
				progressState:    ternv1.State_STATE_STOPPED,
				progressStateSet: true,
				progressTables:   stoppedUsersProgress(),
				startErr:         status.Error(code, "not stopped"),
			}
			client, apply, _, controlRequests, cleanup := newStoppedStartApply(t, server)
			defer cleanup()

			err := client.ResumeApply(t.Context(), apply)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "outcome unknown")
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
			assert.Contains(t, controlRequests.requests[0].ErrorMessage, "remote start failed")
		})
	}
}

// newDeferredDeployStartApply stores an apply waiting for the operator to
// start its deferred deploy, with a pending start request.
func newDeferredDeployStartApply(client *GRPCClient) (*storage.Apply, *mockApplyStore, *testControlRequestStore) {
	apply := &storage.Apply{
		ID:              1,
		ApplyIdentifier: "apply-deferred-start",
		Database:        "testdb",
		Environment:     "staging",
		ExternalID:      "remote-deferred-start",
		State:           state.Apply.WaitingForDeploy,
	}
	storedApply := *apply
	applies := &mockApplyStore{apply: &storedApply}
	controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{{
		ApplyID:     apply.ID,
		Operation:   storage.ControlOperationStart,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}}}
	client.storage = &mockStorage{
		applies:         applies,
		tasks:           &mockTaskStore{},
		logs:            &mockApplyLogStore{},
		controlRequests: controlRequests,
	}
	return apply, applies, controlRequests
}

// A deferred deploy start that loses its answer stays pending. The data plane
// refuses a second start of an apply that already left waiting_for_deploy, so
// the next drive reads the remote progress first: an apply that left it took
// the first start and the request completes without another send, and one
// still waiting gets the start again.
func TestGRPCClient_DeferredDeployStartThatLosesItsAnswerStaysPending(t *testing.T) {
	server := &capturingTernServer{
		startErr:         status.Error(codes.Unavailable, "answer lost"),
		progressState:    ternv1.State_STATE_WAITING_FOR_DEPLOY,
		progressStateSet: true,
	}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	apply, applies, controlRequests := newDeferredDeployStartApply(client)

	err := client.processPendingStartControlRequest(t.Context(), apply, wholeApplyTaskScope())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "outcome unknown, request left pending")
	assert.Equal(t, state.Apply.WaitingForDeploy, applies.apply.State)
	assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
	since, err := controlRequests.requests[0].CutoverOutcomeUnknownSince(0)
	require.NoError(t, err)
	assert.False(t, since.IsZero(), "the first lost answer is stamped on the request")

	// The data plane is still waiting for deploy, so the start is sent again.
	err = client.processPendingStartControlRequest(t.Context(), apply, wholeApplyTaskScope())
	require.Error(t, err)
	assert.Equal(t, 2, server.getStartCalls(), "an apply still waiting for deploy gets the start again")
	assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)

	// The first start took: the data plane has left waiting_for_deploy.
	server.mu.Lock()
	server.startErr = nil
	server.progressState = ternv1.State_STATE_RUNNING
	server.mu.Unlock()
	require.NoError(t, client.processPendingStartControlRequest(t.Context(), apply, wholeApplyTaskScope()))
	assert.Equal(t, 2, server.getStartCalls(), "a remote apply that left waiting_for_deploy is not sent another start")
	assert.Equal(t, storage.ControlRequestCompleted, controlRequests.requests[0].Status)
	assert.NotEqual(t, state.Apply.WaitingForDeploy, applies.apply.State)
}

func TestGRPCClient_DeferredDeployStartThatStaysUnansweredSettlesAfterTheWindow(t *testing.T) {
	server := &capturingTernServer{startErr: status.Error(codes.Unavailable, "answer lost")}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	apply, _, controlRequests := newDeferredDeployStartApply(client)
	metadata, err := controlRequests.requests[0].WithCutoverOutcomeUnknownSince(0, time.Now().Add(-startOutcomeUnknownWindow-time.Minute))
	require.NoError(t, err)
	controlRequests.requests[0].Metadata = metadata
	server.mu.Lock()
	server.progressState = ternv1.State_STATE_WAITING_FOR_DEPLOY
	server.progressStateSet = true
	server.mu.Unlock()

	err = client.processPendingStartControlRequest(t.Context(), apply, wholeApplyTaskScope())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not confirm the start")
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
	assert.Equal(t, startOutcomeUnconfirmedMessage, controlRequests.requests[0].ErrorMessage)
}

func TestGRPCClient_DeferredDeployStartRefusedByTheDataPlaneFailsAtOnce(t *testing.T) {
	server := &capturingTernServer{startErr: status.Error(codes.FailedPrecondition, "not ready for deploy")}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	apply, applies, controlRequests := newDeferredDeployStartApply(client)

	err := client.processPendingStartControlRequest(t.Context(), apply, wholeApplyTaskScope())
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "outcome unknown")
	assert.Equal(t, state.Apply.WaitingForDeploy, applies.apply.State)
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
	assert.Contains(t, controlRequests.requests[0].ErrorMessage, "remote deferred deploy start failed")
}

// resumeStoppedTasklessOperation drives a stopped task-less operation, whose
// operator has asked to start it again, against server. It returns the control
// requests, the operation store, and the drive's error.
func resumeStoppedTasklessOperation(t *testing.T, server *capturingTernServer, requests []*storage.ApplyControlRequest) (*testControlRequestStore, *mockApplyOperationStore, error) {
	t.Helper()
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	apply := &storage.Apply{
		ID:              15,
		ApplyIdentifier: "apply-vschema-start-unanswered",
		PlanID:          82,
		Database:        "commerce",
		DatabaseType:    storage.DatabaseTypeVitess,
		Environment:     "staging",
		State:           state.Apply.Running,
	}
	operationID := int64(66)
	vschema := `{"sharded":true}`
	operations := &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		operationID: {
			ID:            operationID,
			ApplyID:       apply.ID,
			Deployment:    "commerce-deployment",
			OperationKind: storage.ApplyOperationKindWork,
			State:         state.ApplyOperation.Stopped,
			ExternalID:    "remote-vschema-start-unanswered",
		},
	}}
	controlRequests := &testControlRequestStore{requests: requests}
	storedApply := *apply
	client.storage = &mockStorage{
		applies: &mockApplyStore{apply: &storedApply},
		tasks:   &mockTaskStore{},
		logs:    &mockApplyLogStore{},
		plans: &mockPlanStore{plan: &storage.Plan{
			ID:             apply.PlanID,
			PlanIdentifier: "plan-vschema-start-unanswered",
			SchemaFiles: schema.SchemaFiles{
				"commerce": {Files: map[string]string{storage.VSchemaArtifactName: vschema}},
			},
			Namespaces: map[string]*storage.NamespacePlanData{
				"commerce": {Artifacts: map[string]string{storage.VSchemaArtifactName: vschema}},
			},
		}},
		operations:      operations,
		controlRequests: controlRequests,
	}
	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{
		ApplyID:     apply.ID,
		OperationID: operationID,
		Owner:       "host/1/driver-0",
		Token:       "operation-token",
	})
	err := client.ResumeApplyOperation(ctx, apply, operationID)
	return controlRequests, operations, err
}

func pendingStartRequest() *storage.ApplyControlRequest {
	return &storage.ApplyControlRequest{
		ID:          1,
		ApplyID:     15,
		Operation:   storage.ControlOperationStart,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}
}

// A start of a stopped task-less operation that loses its answer leaves the
// operation stopped and the request pending, with the loss stamped on it. The
// next drive reads the remote progress before sending anything: the data plane
// no longer holds the operation stopped, so the request is not sent again.
func TestGRPCClient_TasklessOperationStartThatLosesItsAnswerStaysPending(t *testing.T) {
	server := &capturingTernServer{
		remoteApplyID:    "remote-vschema-start-unanswered",
		progressState:    ternv1.State_STATE_STOPPED,
		progressStateSet: true,
		startErr:         status.Error(codes.Unavailable, "answer lost"),
	}
	controlRequests, operations, err := resumeStoppedTasklessOperation(t, server, []*storage.ApplyControlRequest{pendingStartRequest()})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "outcome unknown, request left pending")
	assert.Equal(t, 1, server.getStartCalls())
	assert.Equal(t, state.ApplyOperation.Stopped, operations.ops[66].State, "the operation is not changed while the start may have taken")
	assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
	since, err := controlRequests.requests[0].CutoverOutcomeUnknownSince(0)
	require.NoError(t, err)
	assert.False(t, since.IsZero(), "the first lost answer is stamped on the request")
}

func TestGRPCClient_TasklessOperationStartThatStaysUnansweredSettlesAfterTheWindow(t *testing.T) {
	server := &capturingTernServer{
		remoteApplyID:    "remote-vschema-start-unanswered",
		progressState:    ternv1.State_STATE_STOPPED,
		progressStateSet: true,
		startErr:         status.Error(codes.Unavailable, "answer lost"),
	}
	request := pendingStartRequest()
	metadata, err := request.WithCutoverOutcomeUnknownSince(0, time.Now().Add(-startOutcomeUnknownWindow-time.Minute))
	require.NoError(t, err)
	request.Metadata = metadata

	controlRequests, _, err := resumeStoppedTasklessOperation(t, server, []*storage.ApplyControlRequest{request})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not confirm the start")
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
	assert.Equal(t, startOutcomeUnconfirmedMessage, controlRequests.requests[0].ErrorMessage)
}

func TestGRPCClient_TasklessOperationStartRefusedByTheDataPlaneFailsAtOnce(t *testing.T) {
	server := &capturingTernServer{
		remoteApplyID:    "remote-vschema-start-unanswered",
		progressState:    ternv1.State_STATE_STOPPED,
		progressStateSet: true,
		startErr:         status.Error(codes.FailedPrecondition, "not stopped"),
	}
	controlRequests, _, err := resumeStoppedTasklessOperation(t, server, []*storage.ApplyControlRequest{pendingStartRequest()})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "outcome unknown")
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
}
