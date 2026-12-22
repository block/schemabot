//go:build integration

package api

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
)

// An operator sends start to a stopped schema change whose checkpoint expired.
// SchemaBot refuses it and records nothing, so the stopped change holds no
// pending request on the database, and the new apply the refusal points to is
// admitted for the same target (CO-12).
func TestNewApplyIsAdmittedAfterStartRefusedForExpiredCheckpoint(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	ctx := t.Context()
	db := openMatrixStorage(t)
	stor := mysqlstore.New(db)
	resetMatrixTables(t, ctx, db)

	seed := seedGroupedApply(t, ctx, stor, multiOpSeed{
		applyIdentifier: "checkpoint-expired-stopped",
		parentState:     state.Apply.Stopped,
		cutoverPolicy:   storage.CutoverPolicyParallel,
		onFailure:       storage.OnFailureHalt,
		deployments:     []string{"eu"},
		opState:         state.ApplyOperation.Stopped,
		taskState:       state.Task.Stopped,
	})
	require.NoError(t, stor.ApplyOperations().SaveProgressMetadata(ctx, seed.opID("eu"),
		apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}.Metadata()))

	svc := newMatrixService(t, stor, matrixClients(stor, &driveRecorder{}, map[string]matrixOutcome{"eu": {taskState: state.Task.Completed}}))
	_, err := svc.ExecuteStart(ctx, apitypes.ControlRequest{
		ApplyID: "checkpoint-expired-stopped", Environment: "staging", Caller: "cli:alice", SentAt: time.Now(),
	})
	var expired *CheckpointExpiredError
	require.True(t, errors.As(err, &expired), "the start is refused for the expired checkpoint: %v", err)

	for _, operation := range []storage.ControlOperation{storage.ControlOperationStart, storage.ControlOperationCancel} {
		req, err := stor.ControlRequests().GetByOperation(ctx, seed.applyID, operation)
		require.NoError(t, err)
		assert.Nil(t, req, "the refusal records no %s request", operation)
	}
	stopped, err := stor.Applies().Get(ctx, seed.applyID)
	require.NoError(t, err)
	require.NotNil(t, stopped)
	assert.Equal(t, state.Apply.Stopped, stopped.State, "the refusal leaves the stopped change as it was")

	_, err = stor.Applies().Create(ctx, &storage.Apply{
		ApplyIdentifier: "checkpoint-expired-new-apply",
		Database:        "payments",
		DatabaseType:    storage.DatabaseTypeMySQL,
		Repository:      "octocat/hello-world",
		PullRequest:     1,
		Environment:     "staging",
		Deployment:      "eu",
		Caller:          "cli:alice",
		Engine:          storage.EngineForType(storage.DatabaseTypeMySQL),
		State:           state.Apply.Pending,
		Options:         storage.MarshalApplyOptions(storage.ApplyOptions{}),
	})
	require.NoError(t, err, "the new apply is admitted for the stopped change's target")
}
