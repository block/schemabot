package tern

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// startCommandRefusal is what a data plane answers a re-send of a start it
// already failed.
const startCommandRefusal = "engine refused the start: the copy's checkpoint is gone"

// pendingStartCommand is an operator start, re-armed once, that the control
// plane sends to the data plane as command "7.1".
func pendingStartCommand(applyID int64) *storage.ApplyControlRequest {
	return &storage.ApplyControlRequest{
		ID:          7,
		Revision:    1,
		ApplyID:     applyID,
		Operation:   storage.ControlOperationStart,
		Status:      storage.ControlRequestPending,
		RequestedBy: "cli:alice",
	}
}

// A data plane that refuses a start without saying why still gives the
// operator something to act on: the refusal says where the cause is logged
// instead of ending on a blank reason.
func TestRemoteStartRefusalWithNoReasonSaysWhereTheCauseIs(t *testing.T) {
	err := remoteStartAnswer(&ternv1.StartResponse{Accepted: false}, nil)
	require.Error(t, err)
	assert.Equal(t, "the data plane did not accept the start: it gave no reason. The cause is in the data plane's server log", err.Error())

	err = remoteStartAnswer(&ternv1.StartResponse{Accepted: false, ErrorMessage: startCommandRefusal}, nil)
	require.EqualError(t, err, "the data plane did not accept the start: "+startCommandRefusal)
}

// Every send of one operator start carries the same command id, so a data
// plane that already failed the start answers a re-send with that failure
// instead of trying it again. The control plane reads the answer as a refusal:
// the request fails with the data plane's reason, and nothing is started.
func TestGRPCClient_StartSendsItsCommandIDAndFailsOnARefusal(t *testing.T) {
	stoppedUsers := []*ternv1.TableProgress{{Namespace: "default", TableName: "users", Status: state.Task.Stopped, PercentComplete: 35}}
	tests := []struct {
		name  string
		drive func(t *testing.T, server *capturingTernServer) (*testControlRequestStore, error)
	}{
		{
			name: "stopped apply",
			drive: func(t *testing.T, server *capturingTernServer) (*testControlRequestStore, error) {
				server.progressState = ternv1.State_STATE_STOPPED
				server.progressStateSet = true
				server.progressTables = stoppedUsers
				client, cleanup := testCapturingGRPCClient(t, server)
				defer cleanup()
				apply := &storage.Apply{ID: 1, ApplyIdentifier: "apply-start-command", Database: "testdb", DatabaseType: storage.DatabaseTypeVitess, Environment: "staging", ExternalID: "remote-start-command", State: state.Apply.Running}
				storedApply := *apply
				task := &storage.Task{ID: 2, TaskIdentifier: "task-start-command", ApplyID: apply.ID, Namespace: "default", TableName: "users", State: state.Task.Stopped}
				controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{pendingStartCommand(apply.ID)}}
				client.storage = &mockStorage{
					applies:         &mockApplyStore{apply: &storedApply},
					tasks:           &mockTaskStore{tasks: []*storage.Task{task}},
					logs:            &mockApplyLogStore{},
					controlRequests: controlRequests,
				}
				err := client.ResumeApply(t.Context(), apply)
				assert.Equal(t, state.Apply.Stopped, apply.State, "the apply stays stopped")
				return controlRequests, err
			},
		},
		{
			name: "deferred deploy",
			drive: func(t *testing.T, server *capturingTernServer) (*testControlRequestStore, error) {
				client, cleanup := testCapturingGRPCClient(t, server)
				defer cleanup()
				apply := &storage.Apply{ID: 1, ApplyIdentifier: "apply-deferred-start-command", Database: "testdb", Environment: "staging", ExternalID: "remote-deferred-start-command", State: state.Apply.WaitingForDeploy}
				storedApply := *apply
				applies := &mockApplyStore{apply: &storedApply}
				controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{pendingStartCommand(apply.ID)}}
				client.storage = &mockStorage{
					applies:         applies,
					tasks:           &mockTaskStore{},
					logs:            &mockApplyLogStore{},
					controlRequests: controlRequests,
				}
				err := client.processPendingStartControlRequest(t.Context(), apply, wholeApplyTaskScope())
				assert.Equal(t, state.Apply.WaitingForDeploy, applies.apply.State, "the deploy is not started")
				return controlRequests, err
			},
		},
		{
			name: "stopped task-less operation",
			drive: func(t *testing.T, server *capturingTernServer) (*testControlRequestStore, error) {
				server.remoteApplyID = "remote-vschema-start-command"
				server.progressState = ternv1.State_STATE_STOPPED
				server.progressStateSet = true
				client, cleanup := testCapturingGRPCClient(t, server)
				defer cleanup()
				apply := &storage.Apply{ID: 15, ApplyIdentifier: "apply-vschema-start-command", PlanID: 82, Database: "commerce", DatabaseType: storage.DatabaseTypeVitess, Environment: "staging", State: state.Apply.Running}
				const operationID = int64(66)
				vschema := `{"sharded":true}`
				operations := &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
					operationID: {ID: operationID, ApplyID: apply.ID, Deployment: "commerce-deployment", OperationKind: storage.ApplyOperationKindWork, State: state.ApplyOperation.Stopped, ExternalID: "remote-vschema-start-command"},
				}}
				controlRequests := &testControlRequestStore{requests: []*storage.ApplyControlRequest{pendingStartCommand(apply.ID)}}
				storedApply := *apply
				client.storage = &mockStorage{
					applies: &mockApplyStore{apply: &storedApply},
					tasks:   &mockTaskStore{},
					logs:    &mockApplyLogStore{},
					plans: &mockPlanStore{plan: &storage.Plan{
						ID:             apply.PlanID,
						PlanIdentifier: "plan-vschema-start-command",
						SchemaFiles:    schema.SchemaFiles{"commerce": {Files: map[string]string{storage.VSchemaArtifactName: vschema}}},
						Namespaces:     map[string]*storage.NamespacePlanData{"commerce": {Artifacts: map[string]string{storage.VSchemaArtifactName: vschema}}},
					}},
					operations:      operations,
					controlRequests: controlRequests,
				}
				ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: apply.ID, OperationID: operationID, Owner: "host/1/driver-0", Token: "operation-token"})
				err := client.ResumeApplyOperation(ctx, apply, operationID)
				assert.Equal(t, state.ApplyOperation.Stopped, operations.ops[operationID].State, "the operation stays stopped")
				return controlRequests, err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := &capturingTernServer{startRefusal: startCommandRefusal}
			controlRequests, err := tt.drive(t, server)
			require.Error(t, err)
			assert.Contains(t, err.Error(), startCommandRefusal)
			assert.Equal(t, []string{"7.1"}, server.startCommandIDs, "the start carries the request's command id")
			require.Len(t, controlRequests.requests, 1)
			assert.Equal(t, storage.ControlRequestFailed, controlRequests.requests[0].Status, "a refused start fails the request")
		})
	}
}
