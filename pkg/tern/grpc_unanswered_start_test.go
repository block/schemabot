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
	operationID := tasklessStartOperationID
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

// tasklessStartOperationID is the stopped task-less operation resumeStoppedTasklessOperation
// drives. Its drive keys the lost-answer window by it.
const tasklessStartOperationID = int64(66)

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
	since, err := controlRequests.requests[0].CutoverOutcomeUnknownSince(tasklessStartOperationID)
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
	metadata, err := request.WithCutoverOutcomeUnknownSince(tasklessStartOperationID, time.Now().Add(-startOutcomeUnknownWindow-time.Minute))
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

// stampStartAnswerLost records that a send of request for operationID lost
// its answer age ago.
func stampStartAnswerLost(t *testing.T, request *storage.ApplyControlRequest, operationID int64, age time.Duration) {
	t.Helper()
	metadata, err := request.WithCutoverOutcomeUnknownSince(operationID, time.Now().Add(-age))
	require.NoError(t, err)
	request.Metadata = metadata
}

// startTimelineMessages is what the apply's timeline shows.
func startTimelineMessages(client *GRPCClient) []string {
	var messages []string
	for _, log := range client.storage.(*mockStorage).logs.logs {
		messages = append(messages, log.Message)
	}
	return messages
}

// After a start loses its answer, the next drive reads the data plane's
// progress before it sends the start again. When that read fails too, the
// outcome is still unknown: the request stays pending inside the window, and
// once the window closes it settles as unconfirmed and the timeline says so,
// instead of the apply staying claimed until the data plane answers.
func TestGRPCClient_ResumeApplyStartWithProgressUnreadableCountsAgainstTheWindow(t *testing.T) {
	tests := []struct {
		name          string
		lostFor       time.Duration
		wantStatus    storage.ControlRequestStatus
		wantErr       string
		wantTimeline  bool
		wantErrorText string
	}{
		{name: "inside the window", lostFor: time.Minute, wantStatus: storage.ControlRequestPending, wantErr: "outcome unknown, request left pending"},
		{name: "window closed", lostFor: startOutcomeUnknownWindow + time.Minute, wantStatus: storage.ControlRequestFailed, wantErr: "could not confirm the start", wantTimeline: true, wantErrorText: startOutcomeUnconfirmedMessage},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := &capturingTernServer{progressErr: status.Error(codes.Unavailable, "data plane down")}
			client, apply, applies, controlRequests, cleanup := newStoppedStartApply(t, server)
			defer cleanup()
			stampStartAnswerLost(t, controlRequests.requests[0], 0, tt.lostFor)

			err := client.ResumeApply(t.Context(), apply)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
			assert.Equal(t, 0, server.getStartCalls(), "nothing is sent while the data plane's progress cannot be read")
			assert.Equal(t, state.Apply.Running, applies.apply.State)
			assert.Equal(t, tt.wantStatus, controlRequests.requests[0].Status)
			assert.Equal(t, tt.wantErrorText, controlRequests.requests[0].ErrorMessage)
			if tt.wantTimeline {
				assert.Contains(t, startTimelineMessages(client), startOutcomeUnconfirmedMessage)
			} else {
				assert.NotContains(t, startTimelineMessages(client), startOutcomeUnconfirmedMessage)
			}
		})
	}
}

func TestGRPCClient_TasklessOperationStartWithProgressUnreadableSettlesAfterTheWindow(t *testing.T) {
	server := &capturingTernServer{
		remoteApplyID: "remote-vschema-start-unanswered",
		progressErr:   status.Error(codes.Unavailable, "data plane down"),
	}
	request := pendingStartRequest()
	stampStartAnswerLost(t, request, tasklessStartOperationID, startOutcomeUnknownWindow+time.Minute)

	controlRequests, operations, err := resumeStoppedTasklessOperation(t, server, []*storage.ApplyControlRequest{request})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "could not confirm the start")
	assert.Equal(t, 0, server.getStartCalls())
	assert.Equal(t, state.ApplyOperation.Stopped, operations.ops[tasklessStartOperationID].State)
	assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
	assert.Equal(t, startOutcomeUnconfirmedMessage, controlRequests.requests[0].ErrorMessage)
}

// An operator who re-issues start while a send is in flight re-arms the row
// for a new command. When the window closes for the old send, the drive leaves
// the new command pending for its own evaluation and writes nothing to the
// timeline for it.
func TestGRPCClient_StartWindowCloseLeavesACommandReArmedDuringTheSend(t *testing.T) {
	server := &capturingTernServer{
		progressState:    ternv1.State_STATE_STOPPED,
		progressStateSet: true,
		progressTables:   stoppedUsersProgress(),
	}
	client, apply, _, controlRequests, cleanup := newStoppedStartApply(t, server)
	defer cleanup()
	stampStartAnswerLost(t, controlRequests.requests[0], 0, startOutcomeUnknownWindow+time.Minute)
	server.startHook = func(int) error {
		controlRequests.requests[0].Revision++
		return status.Error(codes.Unavailable, "answer lost")
	}

	err := client.ResumeApply(t.Context(), apply)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "re-armed by another command")
	assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
	assert.Empty(t, controlRequests.requests[0].ErrorMessage)
	assert.NotContains(t, startTimelineMessages(client), startOutcomeUnconfirmedMessage)
}

// A rollout's operations share one start request, and each operation's drive
// measures its own window. Another operation's expired stamp does not settle
// the request for this one, which records its own lost answer.
func TestGRPCClient_TasklessOperationStartKeepsItsOwnWindow(t *testing.T) {
	server := &capturingTernServer{
		remoteApplyID:    "remote-vschema-start-unanswered",
		progressState:    ternv1.State_STATE_STOPPED,
		progressStateSet: true,
		startErr:         status.Error(codes.Unavailable, "answer lost"),
	}
	const siblingOperationID = int64(99)
	request := pendingStartRequest()
	stampStartAnswerLost(t, request, siblingOperationID, startOutcomeUnknownWindow+time.Minute)

	controlRequests, _, err := resumeStoppedTasklessOperation(t, server, []*storage.ApplyControlRequest{request})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "outcome unknown, request left pending")
	assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
	own, err := controlRequests.requests[0].CutoverOutcomeUnknownSince(tasklessStartOperationID)
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now(), own, time.Minute, "this operation's lost answer starts its own window")
	sibling, err := controlRequests.requests[0].CutoverOutcomeUnknownSince(siblingOperationID)
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now().Add(-startOutcomeUnknownWindow-time.Minute), sibling, time.Minute, "the other operation's stamp is left as it was")
}

// An answered start ends the run of lost answers, so its stamp is cleared and
// a later lost answer starts a fresh window.
func TestGRPCClient_TasklessOperationStartAnsweredClearsTheLostAnswer(t *testing.T) {
	server := &capturingTernServer{
		remoteApplyID:    "remote-vschema-start-unanswered",
		progressState:    ternv1.State_STATE_STOPPED,
		progressStateSet: true,
	}
	request := pendingStartRequest()
	stampStartAnswerLost(t, request, tasklessStartOperationID, time.Minute)

	controlRequests, _, err := resumeStoppedTasklessOperation(t, server, []*storage.ApplyControlRequest{request})
	require.NoError(t, err)
	assert.Equal(t, 1, server.getStartCalls())
	since, err := controlRequests.requests[0].CutoverOutcomeUnknownSince(tasklessStartOperationID)
	require.NoError(t, err)
	assert.True(t, since.IsZero(), "the answered send clears the record of the lost one")
}

// After a deferred deploy start loses its answer, a progress read that fails,
// or answers with a state SchemaBot cannot map, does not show whether the
// start took. The request stays pending and the start is not sent again, since
// a second start of a deploy that already began is refused as not ready.
func TestGRPCClient_DeferredDeployStartAfterALostAnswerHoldsWhileProgressIsUnclear(t *testing.T) {
	tests := []struct {
		name   string
		server *capturingTernServer
	}{
		{name: "progress read fails", server: &capturingTernServer{progressErr: status.Error(codes.Unavailable, "data plane down")}},
		{name: "progress state is unmapped", server: &capturingTernServer{progressState: ternv1.State(999), progressStateSet: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, cleanup := testCapturingGRPCClient(t, tt.server)
			defer cleanup()
			apply, applies, controlRequests := newDeferredDeployStartApply(client)
			stampStartAnswerLost(t, controlRequests.requests[0], 0, time.Minute)

			err := client.processPendingStartControlRequest(t.Context(), apply, wholeApplyTaskScope())
			require.Error(t, err)
			assert.Contains(t, err.Error(), "outcome unknown, request left pending")
			assert.Equal(t, 0, tt.server.getStartCalls())
			assert.Equal(t, state.Apply.WaitingForDeploy, applies.apply.State)
			assert.Equal(t, storage.ControlRequestPending, controlRequests.requests[0].Status)
		})
	}
}

// After a deferred deploy start loses its answer, a progress read that shows
// there is nothing to start is a definite answer. The request fails at once
// with the reason instead of waiting out the window for a message that says
// the data plane never confirmed.
func TestGRPCClient_DeferredDeployStartAfterALostAnswerFailsWhenNothingIsLeftToStart(t *testing.T) {
	tests := []struct {
		name   string
		server *capturingTernServer
		want   string
	}{
		{
			name:   "data plane has no such apply",
			server: &capturingTernServer{progressErr: status.Error(codes.NotFound, "no such apply")},
			want:   "the data plane has no remote apply",
		},
		{
			name:   "no schema change is active",
			server: &capturingTernServer{progressState: ternv1.State_STATE_NO_ACTIVE_CHANGE, progressStateSet: true},
			want:   "has no active schema change",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client, cleanup := testCapturingGRPCClient(t, tt.server)
			defer cleanup()
			apply, applies, controlRequests := newDeferredDeployStartApply(client)
			stampStartAnswerLost(t, controlRequests.requests[0], 0, time.Minute)

			err := client.processPendingStartControlRequest(t.Context(), apply, wholeApplyTaskScope())
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
			assert.Equal(t, 0, tt.server.getStartCalls())
			assert.Equal(t, state.Apply.WaitingForDeploy, applies.apply.State)
			assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status)
			assert.Contains(t, controlRequests.requests[0].ErrorMessage, "so the start was not carried out")
			assert.NotEqual(t, startOutcomeUnconfirmedMessage, controlRequests.requests[0].ErrorMessage)
		})
	}
}
