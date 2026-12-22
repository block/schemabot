//go:build integration

package tern

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// startCommand sends a start for apply carrying commandID, as the control plane
// does on every send of one operator start.
func startCommand(t *testing.T, client *LocalClient, apply *storage.Apply, commandID string) (*ternv1.StartResponse, error) {
	t.Helper()
	return client.Start(t.Context(), &ternv1.StartRequest{
		ApplyId:     apply.ApplyIdentifier,
		Environment: localClientTestEnvironment,
		Caller:      "cli:alice",
		CommandId:   commandID,
	})
}

// startRequestState is the part of an apply's start request a re-send can
// change: its status, and how many times a new command has re-armed it.
type startRequestState struct {
	status   storage.ControlRequestStatus
	revision int64
}

// recordedStartRequest reads the apply's start request from the store.
func recordedStartRequest(t *testing.T, stor storage.Storage, applyID int64) startRequestState {
	t.Helper()
	req, err := stor.ControlRequests().GetByOperation(t.Context(), applyID, storage.ControlOperationStart)
	require.NoError(t, err)
	require.NotNil(t, req)
	return startRequestState{status: req.Status, revision: req.Revision}
}

// The data plane takes an operator's start and its drive resumes the copy, but
// the answer is lost and the control plane sends the same command again. Its
// task now reads running, so the start checks would refuse a new start. The
// re-send is answered before them, as accepted with the counts the first send
// recorded, and records nothing new.
func TestLocalClient_StartCommandReSentAfterTheStartTookEffect(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	client, stor := newStopSupersedesStartClient(t)
	_, apply, task := seedSingleTaskApply(t, stor, "start-command-took-effect", state.Apply.Stopped, state.Task.Stopped, "", "")

	first, err := startCommand(t, client, apply, "7.0")
	require.NoError(t, err)
	require.True(t, first.Accepted)
	require.Equal(t, int64(1), first.StartedCount)

	require.NoError(t, stor.ControlRequests().CompletePending(t.Context(), apply.ID, storage.ControlOperationStart))
	task.State = state.Task.Running
	require.NoError(t, stor.Tasks().Update(t.Context(), task))

	resent, err := startCommand(t, client, apply, "7.0")
	require.NoError(t, err, "a re-send of a completed command is answered, whatever the apply's state")
	assert.True(t, resent.Accepted)
	assert.Equal(t, first.StartedCount, resent.StartedCount, "the answer carries the counts the first send recorded")
	assert.Equal(t, first.SkippedCount, resent.SkippedCount)
	assert.Equal(t, startRequestState{status: storage.ControlRequestCompleted}, recordedStartRequest(t, stor, apply.ID), "the re-send records nothing new")
}

// The data plane takes an operator's start and its drive fails it. A re-send
// of the same command is answered with that failure and leaves the request
// failed, so no start runs again without the operator asking (CO-2). Only a
// new command, the operator's next start, re-arms it.
func TestLocalClient_StartCommandReSentAfterItFailedIsRefused(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}
	client, stor := newStopSupersedesStartClient(t)
	_, apply, _ := seedSingleTaskApply(t, stor, "start-command-failed", state.Apply.Stopped, state.Task.Stopped, "", "")
	const reason = "engine refused the start: the copy's checkpoint is gone"

	first, err := startCommand(t, client, apply, "7.0")
	require.NoError(t, err)
	require.True(t, first.Accepted)
	require.NoError(t, stor.ControlRequests().FailPending(t.Context(), apply.ID, storage.ControlOperationStart, reason))

	resent, err := startCommand(t, client, apply, "7.0")
	require.NoError(t, err)
	assert.False(t, resent.Accepted, "a re-send of a failed command is refused")
	assert.Equal(t, reason, resent.ErrorMessage)
	assert.Equal(t, startRequestState{status: storage.ControlRequestFailed}, recordedStartRequest(t, stor, apply.ID), "the re-send leaves the request failed")

	next, err := startCommand(t, client, apply, "7.1")
	require.NoError(t, err)
	assert.True(t, next.Accepted, "the operator's next start is a new command")
	assert.Equal(t, startRequestState{status: storage.ControlRequestPending, revision: 1}, recordedStartRequest(t, stor, apply.ID), "the new command re-arms the request")
}
