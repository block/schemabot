package api

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// cutoverCommandApplyID names the apply the cutover command tests act on.
const cutoverCommandApplyID = "apply-cutover-command"

// newCutoverCommandTestService returns a service whose one apply waits for its
// cutover, and the apply and control request store a test changes and reads.
func newCutoverCommandTestService(t *testing.T, control storage.ControlRequestStore) (*Service, *storage.Apply) {
	t.Helper()
	apply := activeTestApply(cutoverCommandApplyID)
	apply.State = state.Apply.WaitingForCutover
	svc := newControlTestService(&mockTernClient{}, apply)
	require.IsType(t, &mockStorageWithApplyStores{}, svc.storage)
	svc.storage.(*mockStorageWithApplyStores).controls = control
	return svc, apply
}

// sendCutoverCommand sends the cutover command commandID the way a PR comment
// does.
func sendCutoverCommand(t *testing.T, svc *Service, commandID string) (*apitypes.ControlResponse, error) {
	t.Helper()
	return svc.ExecuteCutover(t.Context(), apitypes.ControlRequest{
		ApplyID:     cutoverCommandApplyID,
		Environment: "staging",
		Caller:      "github:alice@octocat/hello-world#7",
		CommandID:   commandID,
	})
}

// storedCutoverCommand returns the apply's stored cutover request.
func storedCutoverCommand(t *testing.T, control storage.ControlRequestStore, applyID int64) *storage.ApplyControlRequest {
	t.Helper()
	stored, err := control.GetByOperation(t.Context(), applyID, storage.ControlOperationCutover)
	require.NoError(t, err)
	require.NotNil(t, stored)
	return stored
}

// A cutover command that names its operator command, as a redelivered PR
// comment does, runs once per command. A re-send of a command that already
// settled the cutover answers with that outcome, even after the schema change
// moved on from waiting for it, and never re-arms a failed cutover the
// operator did not ask to retry.
func TestExecuteCutover_RecordsEachCommandOnce(t *testing.T) {
	command := storage.NewControlCommandID(1, 1001)

	t.Run("records the cutover with the command it carries", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc, apply := newCutoverCommandTestService(t, control)

		resp, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Empty(t, resp.Status)
		stored := storedCutoverCommand(t, control, apply.ID)
		assert.Equal(t, storage.ControlRequestPending, stored.Status)
		commandID, err := stored.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, command, commandID)
	})

	t.Run("a re-send while the cutover is pending and running joins it", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc, apply := newCutoverCommandTestService(t, control)
		_, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err)
		pending := storedCutoverCommand(t, control, apply.ID)
		apply.State = state.Apply.CuttingOver

		resp, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status, "the command's own cutover is pending, so it is answered as requested rather than as one in progress")
		assert.Equal(t, pending.Revision, storedCutoverCommand(t, control, apply.ID).Revision, "the re-send records nothing")
	})

	t.Run("a re-send while the cutover is pending is answered before a pending stop", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc, apply := newCutoverCommandTestService(t, control)
		_, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err)
		_, _, err = control.RequestPending(t.Context(), &storage.ApplyControlRequest{
			ApplyID:     apply.ID,
			Operation:   storage.ControlOperationStop,
			Status:      storage.ControlRequestPending,
			RequestedBy: "cli:stopper",
		})
		require.NoError(t, err)

		resp, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err, "the stop arrived after this command recorded its cutover, so the re-send is not refused for it")
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
	})

	t.Run("a re-send after the cutover completed answers already handled once the schema change ended", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc, apply := newCutoverCommandTestService(t, control)
		_, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err)
		require.NoError(t, control.CompletePending(t.Context(), apply.ID, storage.ControlOperationCutover))
		completed := storedCutoverCommand(t, control, apply.ID)
		apply.State = state.Apply.Completed

		resp, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err, "a re-send of a settled command is answered, not rejected for the schema change's current state")
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Empty(t, resp.ErrorMessage)
		stored := storedCutoverCommand(t, control, apply.ID)
		assert.Equal(t, storage.ControlRequestCompleted, stored.Status)
		assert.Equal(t, completed.Revision, stored.Revision)
	})

	t.Run("a re-send after the cutover failed names the failure and does not retry it", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc, apply := newCutoverCommandTestService(t, control)
		_, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err)
		require.NoError(t, control.FailPending(t.Context(), apply.ID, storage.ControlOperationCutover, "cutover lock wait timed out"))
		failed := storedCutoverCommand(t, control, apply.ID)

		resp, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err)
		assert.False(t, resp.Accepted, "a re-send of a failed cutover reads as the failure, not as a cutover that will run")
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Equal(t, "cutover lock wait timed out", resp.ErrorMessage)
		stored := storedCutoverCommand(t, control, apply.ID)
		assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the failed cutover stays failed")
		assert.Equal(t, failed.Revision, stored.Revision)

		retried, err := sendCutoverCommand(t, svc, storage.NewControlCommandID(1, 1002))
		require.NoError(t, err)
		assert.True(t, retried.Accepted)
		assert.Empty(t, retried.Status, "a new command retries the failed cutover")
		stored = storedCutoverCommand(t, control, apply.ID)
		assert.Equal(t, storage.ControlRequestPending, stored.Status)
		assert.Equal(t, failed.Revision+1, stored.Revision)
	})

	t.Run("a later command that finds the cutover pending joins it and its re-send does not retry a failure", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc, apply := newCutoverCommandTestService(t, control)
		_, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err)
		pending := storedCutoverCommand(t, control, apply.ID)
		later := storage.NewControlCommandID(1, 1002)

		resp, err := sendCutoverCommand(t, svc, later)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
		joined := storedCutoverCommand(t, control, apply.ID)
		recorded, err := joined.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, later, recorded, "the later command is recorded on the cutover it joined")
		assert.Equal(t, storage.ControlRequestPending, joined.Status)
		assert.Equal(t, pending.Revision, joined.Revision, "joining keeps the request the driver settles")

		require.NoError(t, control.FailPending(t.Context(), apply.ID, storage.ControlOperationCutover, "cutover lock wait timed out"))
		failed := storedCutoverCommand(t, control, apply.ID)
		for _, resent := range []string{later, command} {
			resp, err := sendCutoverCommand(t, svc, resent)
			require.NoError(t, err)
			assert.False(t, resp.Accepted, "a re-send of %s reads as the failure", resent)
			assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
			assert.Equal(t, "cutover lock wait timed out", resp.ErrorMessage)
		}
		stored := storedCutoverCommand(t, control, apply.ID)
		assert.Equal(t, storage.ControlRequestFailed, stored.Status, "no re-send retries the failed cutover")
		assert.Equal(t, failed.Revision, stored.Revision)
	})

	t.Run("a command with no order against the recorded one leaves it recorded", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc, apply := newCutoverCommandTestService(t, control)
		_, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err)

		resp, err := sendCutoverCommand(t, svc, "external-command-7")
		require.NoError(t, err)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
		recorded, err := storedCutoverCommand(t, control, apply.ID).ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, command, recorded, "an unordered command does not replace the one that answers every earlier command from its origin")
	})

	t.Run("a delayed re-send of an earlier command answers with the newer command's outcome", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc, apply := newCutoverCommandTestService(t, control)
		_, err := sendCutoverCommand(t, svc, command)
		require.NoError(t, err)
		require.NoError(t, control.FailPending(t.Context(), apply.ID, storage.ControlOperationCutover, "cutover lock wait timed out"))

		resp, err := sendCutoverCommand(t, svc, storage.NewControlCommandID(1, 1000))
		require.NoError(t, err)
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Equal(t, storage.ControlRequestFailed, storedCutoverCommand(t, control, apply.ID).Status)
	})
}

// staleCutoverReadControlStore answers the first staleReads reads of an
// apply's cutover request as if none existed, the way a read taken before
// another pod's write does. Writes, and reads of other operations, see the
// real row.
type staleCutoverReadControlStore struct {
	*memoryControlRequestStore
	staleReads int
}

func (s *staleCutoverReadControlStore) GetByOperation(ctx context.Context, applyID int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op == storage.ControlOperationCutover && s.staleReads > 0 {
		s.staleReads--
		return nil, nil
	}
	return s.memoryControlRequestStore.GetByOperation(ctx, applyID, op)
}

// A cutover command can settle on another pod while a re-send of it is being
// handled. The write then finds the row the command settled and answers with
// its outcome: the failed cutover is not re-armed.
func TestExecuteCutover_CommandSettlingDuringAReSendIsAnswered(t *testing.T) {
	command := storage.NewControlCommandID(1, 1001)
	memory := &memoryControlRequestStore{}
	control := &staleCutoverReadControlStore{memoryControlRequestStore: memory}
	svc, apply := newCutoverCommandTestService(t, control)
	_, err := sendCutoverCommand(t, svc, command)
	require.NoError(t, err)
	require.NoError(t, memory.FailPending(t.Context(), apply.ID, storage.ControlOperationCutover, "cutover lock wait timed out"))
	failed := storedCutoverCommand(t, memory, apply.ID)

	control.staleReads = 1 // the settled-command read
	resp, err := sendCutoverCommand(t, svc, command)
	require.NoError(t, err)
	assert.False(t, resp.Accepted)
	assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
	assert.Equal(t, "cutover lock wait timed out", resp.ErrorMessage)
	stored := storedCutoverCommand(t, memory, apply.ID)
	assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the failed cutover is not re-armed")
	assert.Equal(t, failed.Revision, stored.Revision)
}

// beforeCutoverJoinControlStore runs beforeJoin just before a metadata write
// locks the apply's cutover request, the way a driver or another pod acts
// between the intake's read of the pending cutover and its join. A non-nil
// error from beforeJoin is returned as the write's own failure.
type beforeCutoverJoinControlStore struct {
	*memoryControlRequestStore
	beforeJoin func(ctx context.Context, applyID int64) error
}

func (s *beforeCutoverJoinControlStore) RecordCommandOnObserved(ctx context.Context, applyID int64, op storage.ControlOperation, observed int64, commandID string) (storage.CommandRecord, error) {
	if op == storage.ControlOperationCutover {
		if err := s.beforeJoin(ctx, applyID); err != nil {
			return storage.CommandRecord{}, err
		}
	}
	return s.memoryControlRequestStore.RecordCommandOnObserved(ctx, applyID, op, observed, commandID)
}

// A second comment reads the first comment's cutover as pending, and the
// driver fails that cutover before the second comment joins it. The second
// comment is recorded on the failed cutover and answered with the failure, so
// its redelivery is answered the same way instead of re-arming the cutover.
func TestExecuteCutover_JoinNeverReArmsACutoverThatSettled(t *testing.T) {
	first := storage.NewControlCommandID(1, 1001)
	second := storage.NewControlCommandID(1, 1002)
	memory := &memoryControlRequestStore{}
	control := &beforeCutoverJoinControlStore{memoryControlRequestStore: memory, beforeJoin: func(context.Context, int64) error { return nil }}
	svc, apply := newCutoverCommandTestService(t, control)
	_, err := sendCutoverCommand(t, svc, first)
	require.NoError(t, err)
	settledRevision := storedCutoverCommand(t, memory, apply.ID).Revision
	control.beforeJoin = func(ctx context.Context, applyID int64) error {
		return memory.FailPending(ctx, applyID, storage.ControlOperationCutover, "cutover lock wait timed out")
	}

	resp, err := sendCutoverCommand(t, svc, second)
	require.NoError(t, err)
	assert.False(t, resp.Accepted)
	assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status, "the join answers the cutover's outcome once it finds it settled")
	assert.Equal(t, "cutover lock wait timed out", resp.ErrorMessage)
	stored := storedCutoverCommand(t, memory, apply.ID)
	recorded, err := stored.ControlCommandID()
	require.NoError(t, err)
	assert.Equal(t, second, recorded, "the joining command is recorded on the failed cutover")

	control.beforeJoin = func(context.Context, int64) error { return nil }
	resp, err = sendCutoverCommand(t, svc, second)
	require.NoError(t, err)
	assert.False(t, resp.Accepted)
	assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status, "a redelivery of the joining command is answered with the failure")
	stored = storedCutoverCommand(t, memory, apply.ID)
	assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the redelivery does not retry the failed cutover")
	assert.Equal(t, settledRevision, stored.Revision)
}

// A second comment reads the first comment's cutover as pending, and before
// it joins, that cutover fails and a cutover sent over the HTTP route re-arms
// it. The re-armed cutover is a later request whose members the second comment
// was never checked against, so the comment is not recorded on it.
func TestExecuteCutover_JoinLeavesACutoverReArmedSinceTheRead(t *testing.T) {
	first := storage.NewControlCommandID(1, 1001)
	second := storage.NewControlCommandID(1, 1002)
	memory := &memoryControlRequestStore{}
	control := &beforeCutoverJoinControlStore{memoryControlRequestStore: memory, beforeJoin: func(context.Context, int64) error { return nil }}
	svc, apply := newCutoverCommandTestService(t, control)
	_, err := sendCutoverCommand(t, svc, first)
	require.NoError(t, err)
	readRevision := storedCutoverCommand(t, memory, apply.ID).Revision
	control.beforeJoin = func(ctx context.Context, applyID int64) error {
		if err := memory.FailPending(ctx, applyID, storage.ControlOperationCutover, "cutover lock wait timed out"); err != nil {
			return err
		}
		_, _, err := memory.RequestPending(ctx, &storage.ApplyControlRequest{ApplyID: applyID, Operation: storage.ControlOperationCutover, RequestedBy: "cli:bob"})
		return err
	}

	resp, err := sendCutoverCommand(t, svc, second)
	require.NoError(t, err)
	assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
	stored := storedCutoverCommand(t, memory, apply.ID)
	assert.Equal(t, storage.ControlRequestPending, stored.Status)
	assert.Equal(t, readRevision+1, stored.Revision)
	recorded, err := stored.ControlCommandID()
	require.NoError(t, err)
	assert.Equal(t, first, recorded, "the re-armed cutover keeps the command it carried and does not take the joining one")
}

// A command that cannot be recorded on the pending cutover it joins is an
// error, not an acceptance: answering it as already requested would leave its
// redelivery free to re-arm the cutover once it fails.
func TestExecuteCutover_FailedJoinWriteIsAnError(t *testing.T) {
	first := storage.NewControlCommandID(1, 1001)
	second := storage.NewControlCommandID(1, 1002)
	memory := &memoryControlRequestStore{}
	control := &beforeCutoverJoinControlStore{memoryControlRequestStore: memory, beforeJoin: func(context.Context, int64) error { return nil }}
	svc, apply := newCutoverCommandTestService(t, control)
	_, err := sendCutoverCommand(t, svc, first)
	require.NoError(t, err)
	pending := storedCutoverCommand(t, memory, apply.ID)
	control.beforeJoin = func(context.Context, int64) error { return errors.New("lock wait timeout exceeded") }

	_, err = sendCutoverCommand(t, svc, second)
	require.Error(t, err)
	assert.ErrorContains(t, err, "record command "+second+" on the pending cutover control request for apply "+apply.ApplyIdentifier)
	assert.ErrorContains(t, err, "lock wait timeout exceeded")
	stored := storedCutoverCommand(t, memory, apply.ID)
	recorded, err := stored.ControlCommandID()
	require.NoError(t, err)
	assert.Equal(t, first, recorded, "the request is untouched")
	assert.Equal(t, storage.ControlRequestPending, stored.Status)
	assert.Equal(t, pending.Revision, stored.Revision)
}

// A cutover that names no command, as the HTTP route sends, is recorded as a
// new command on every send: a failed cutover is re-armed by the next one.
func TestExecuteCutoverForApply_RequestWithoutCommandReArmsAFailedCutover(t *testing.T) {
	control := &memoryControlRequestStore{}
	svc, apply := newCutoverCommandTestService(t, control)
	_, httpStatus, err := svc.executeCutoverForApply(t.Context(), nil, apply, apply.ApplyIdentifier, "cli:alice", "", "")
	require.NoError(t, err)
	assert.Equal(t, http.StatusOK, httpStatus)
	require.NoError(t, control.FailPending(t.Context(), apply.ID, storage.ControlOperationCutover, "cutover lock wait timed out"))
	failed := storedCutoverCommand(t, control, apply.ID)

	resp, _, err := svc.executeCutoverForApply(t.Context(), nil, apply, apply.ApplyIdentifier, "cli:alice", "", "")
	require.NoError(t, err)
	assert.True(t, resp.Accepted)
	assert.Empty(t, resp.Status)
	stored := storedCutoverCommand(t, control, apply.ID)
	assert.Equal(t, storage.ControlRequestPending, stored.Status)
	assert.Equal(t, failed.Revision+1, stored.Revision)
}
