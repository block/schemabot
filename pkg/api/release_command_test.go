package api

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// pausedReleaseCommandApply is a rollout paused after an on_failure=pause
// failure, the one state a release command acts on.
func pausedReleaseCommandApply() *storage.Apply {
	return &storage.Apply{ID: 3, ApplyIdentifier: "apply-pause", State: state.Apply.Paused, Environment: "staging"}
}

// storedReleaseCommand returns the apply's stored release request.
func storedReleaseCommand(t *testing.T, control *memoryControlRequestStore, applyID int64) *storage.ApplyControlRequest {
	t.Helper()
	stored, err := control.GetByOperation(t.Context(), applyID, storage.ControlOperationRelease)
	require.NoError(t, err)
	require.NotNil(t, stored)
	return stored
}

// A release command that names its operator command, as a redelivered PR
// comment does, runs once per command. A re-send of a command that already
// settled the release answers with that outcome, even after the rollout moved
// on from the pause, and never re-arms a failed release the operator did not
// ask to retry.
func TestExecuteReleaseForApply_RecordsEachCommandOnce(t *testing.T) {
	command := storage.NewControlCommandID(3, 1001)

	t.Run("records the release with the command it carries", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), control)

		resp, httpStatus, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Empty(t, resp.Status)
		assert.Equal(t, http.StatusOK, httpStatus)
		stored := storedReleaseCommand(t, control, 3)
		assert.Equal(t, storage.ControlRequestPending, stored.Status)
		commandID, err := stored.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, command, commandID)
	})

	t.Run("a re-send while the release is pending joins it", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), control)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		first := storedReleaseCommand(t, control, 3)

		resp, httpStatus, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
		assert.Equal(t, http.StatusAccepted, httpStatus)
		assert.Equal(t, first.Revision, storedReleaseCommand(t, control, 3).Revision)
	})

	t.Run("a re-send while the release is pending and the rollout has resumed joins it", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), control)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		pending := storedReleaseCommand(t, control, 3)
		require.Equal(t, storage.ControlRequestPending, pending.Status)
		resumed := pausedReleaseCommandApply()
		resumed.State = state.Apply.Running

		resp, httpStatus, err := svc.executeReleaseForApply(t.Context(), resumed, "alice", command)
		require.NoError(t, err, "the release this command recorded is in effect, so the re-send is not refused for the rollout's current state")
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
		assert.Equal(t, http.StatusAccepted, httpStatus)
		assert.Equal(t, pending.Revision, storedReleaseCommand(t, control, 3).Revision, "the re-send records nothing")
	})

	t.Run("a new command while another command's release is pending and the rollout has resumed is refused", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), control)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", storage.NewControlCommandID(3, 1001))
		require.NoError(t, err)
		resumed := pausedReleaseCommandApply()
		resumed.State = state.Apply.Running

		_, _, err = svc.executeReleaseForApply(t.Context(), resumed, "alice", storage.NewControlCommandID(9, 2002))
		require.Error(t, err, "a command from another origin did not record the pending release, so the pause check still applies to it")
		assert.Contains(t, err.Error(), "not paused")
	})

	t.Run("a re-send after the release completed answers already handled once the rollout moved on", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), control)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		require.NoError(t, control.CompletePending(t.Context(), 3, storage.ControlOperationRelease))
		completed := storedReleaseCommand(t, control, 3)
		resumed := pausedReleaseCommandApply()
		resumed.State = state.Apply.Running

		resp, httpStatus, err := svc.executeReleaseForApply(t.Context(), resumed, "alice", command)
		require.NoError(t, err, "a re-send of a settled command is answered, not rejected for the rollout's current state")
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Empty(t, resp.ErrorMessage)
		assert.Equal(t, http.StatusAccepted, httpStatus)
		stored := storedReleaseCommand(t, control, 3)
		assert.Equal(t, storage.ControlRequestCompleted, stored.Status)
		assert.Equal(t, completed.Revision, stored.Revision)
	})

	t.Run("a re-send after the release failed names the failure and does not retry it", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), control)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		require.NoError(t, control.FailPending(t.Context(), 3, storage.ControlOperationRelease, "deployment eu-west is still failing"))
		failed := storedReleaseCommand(t, control, 3)

		resp, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		assert.False(t, resp.Accepted, "a re-send of a failed release reads as the failure, not as a release that will proceed")
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Equal(t, "deployment eu-west is still failing", resp.ErrorMessage)
		stored := storedReleaseCommand(t, control, 3)
		assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the failed release stays failed")
		assert.Equal(t, failed.Revision, stored.Revision)

		retried, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", storage.NewControlCommandID(3, 1002))
		require.NoError(t, err)
		assert.Empty(t, retried.Status, "a new command retries the failed release")
		stored = storedReleaseCommand(t, control, 3)
		assert.Equal(t, storage.ControlRequestPending, stored.Status)
		assert.Equal(t, failed.Revision+1, stored.Revision)
	})

	t.Run("a delayed re-send of an earlier command answers with the newer command's outcome", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), control)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		require.NoError(t, control.FailPending(t.Context(), 3, storage.ControlOperationRelease, "deployment eu-west is still failing"))

		resp, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", storage.NewControlCommandID(3, 1000))
		require.NoError(t, err)
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Equal(t, storage.ControlRequestFailed, storedReleaseCommand(t, control, 3).Status)
	})
}

// A release command that finds another release pending, with or without a
// command of its own, joins it: the pending release records the command
// without re-arming, and once that release fails, a redelivery of the joining
// command is answered with the failure instead of retrying the release the
// operator did not ask to retry.
func TestExecuteReleaseForApply_JoiningCommandIsRecorded(t *testing.T) {
	joining := storage.NewControlCommandID(3, 1002)

	tests := []struct {
		name  string
		first string
	}{
		{name: "another command's release", first: storage.NewControlCommandID(3, 1001)},
		{name: "a release with no command", first: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			control := &memoryControlRequestStore{}
			svc := newReleaseTestService(pauseRolloutOps(), control)
			_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", tc.first)
			require.NoError(t, err)
			pending := storedReleaseCommand(t, control, 3)

			resp, httpStatus, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "bob", joining)
			require.NoError(t, err)
			assert.True(t, resp.Accepted)
			assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
			assert.Equal(t, http.StatusAccepted, httpStatus)
			joined := storedReleaseCommand(t, control, 3)
			assert.Equal(t, storage.ControlRequestPending, joined.Status)
			assert.Equal(t, pending.Revision, joined.Revision, "joining does not re-arm the release")
			commandID, err := joined.ControlCommandID()
			require.NoError(t, err)
			assert.Equal(t, joining, commandID, "the pending release records the command that joined it")

			require.NoError(t, control.FailPending(t.Context(), 3, storage.ControlOperationRelease, "deployment eu-west is still failing"))
			failed := storedReleaseCommand(t, control, 3)

			resp, _, err = svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "bob", joining)
			require.NoError(t, err)
			assert.False(t, resp.Accepted, "a redelivery of the joining command reads as the failure")
			assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
			assert.Equal(t, "deployment eu-west is still failing", resp.ErrorMessage)
			stored := storedReleaseCommand(t, control, 3)
			assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the failed release is not re-armed")
			assert.Equal(t, failed.Revision, stored.Revision)
		})
	}

	// The release can settle on another pod between the latch read and the
	// join. The join never re-arms it: the command is recorded on the settled
	// release and answered with its outcome.
	t.Run("a release that completes before the join", func(t *testing.T) {
		memory := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), memory)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", storage.NewControlCommandID(3, 1001))
		require.NoError(t, err)
		pending := storedReleaseCommand(t, memory, 3)
		svc.storage.(*releaseTestStorage).control = &settlingControlStore{memoryControlRequestStore: memory}

		resp, httpStatus, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "bob", joining)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Equal(t, http.StatusAccepted, httpStatus)
		stored := storedReleaseCommand(t, memory, 3)
		assert.Equal(t, storage.ControlRequestCompleted, stored.Status, "the completed latch is not rewound to pending")
		assert.Equal(t, pending.Revision, stored.Revision)
		commandID, err := stored.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, joining, commandID)
	})
}

// beforeJoinControlStore runs beforeJoin once, just before the first metadata
// write locks the apply's request, the way a driver or intake on another pod
// changes the request between this intake's read of it and its join.
type beforeJoinControlStore struct {
	*memoryControlRequestStore
	beforeJoin func(ctx context.Context) error
}

func (s *beforeJoinControlStore) RecordCommandOnObserved(ctx context.Context, applyID int64, op storage.ControlOperation, observed int64, commandID string) (storage.CommandRecord, error) {
	if s.beforeJoin != nil {
		beforeJoin := s.beforeJoin
		s.beforeJoin = nil
		if err := beforeJoin(ctx); err != nil {
			return storage.CommandRecord{}, err
		}
	}
	return s.memoryControlRequestStore.RecordCommandOnObserved(ctx, applyID, op, observed, commandID)
}

// failAfterReleaseReadsControlStore fails the apply's pending release right
// after the intake's readsBeforeFail-th read of it, the way a driver on
// another pod does between two of the intake's reads.
type failAfterReleaseReadsControlStore struct {
	*memoryControlRequestStore
	readsBeforeFail int
}

func (s *failAfterReleaseReadsControlStore) GetByOperation(ctx context.Context, applyID int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	req, err := s.memoryControlRequestStore.GetByOperation(ctx, applyID, op)
	if err != nil || op != storage.ControlOperationRelease || s.readsBeforeFail == 0 {
		return req, err
	}
	s.readsBeforeFail--
	if s.readsBeforeFail == 0 {
		if err := s.FailPending(ctx, applyID, op, "deployment eu-west is still failing"); err != nil {
			return nil, err
		}
	}
	return req, nil
}

// A release command that read another command's release as pending is
// answered with that release's outcome when it fails before the command is
// recorded on it, whether it fails before the intake's second read of the
// latch or just before the join. The failed release is never re-armed for a
// command that arrived while it was pending, so it is not retried without the
// operator asking again.
func TestExecuteReleaseForApply_JoinAnswersAReleaseThatFailedBeforeTheJoin(t *testing.T) {
	joining := storage.NewControlCommandID(3, 1002)

	tests := []struct {
		name    string
		control func(memory *memoryControlRequestStore) storage.ControlRequestStore
	}{
		{
			name: "fails between the two latch reads",
			control: func(memory *memoryControlRequestStore) storage.ControlRequestStore {
				// The settled-command read and the first latch read.
				return &failAfterReleaseReadsControlStore{memoryControlRequestStore: memory, readsBeforeFail: 2}
			},
		},
		{
			name: "fails just before the join",
			control: func(memory *memoryControlRequestStore) storage.ControlRequestStore {
				return &beforeJoinControlStore{memoryControlRequestStore: memory, beforeJoin: func(ctx context.Context) error {
					return memory.FailPending(ctx, 3, storage.ControlOperationRelease, "deployment eu-west is still failing")
				}}
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			memory := &memoryControlRequestStore{}
			svc := newReleaseTestService(pauseRolloutOps(), memory)
			_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", storage.NewControlCommandID(3, 1001))
			require.NoError(t, err)
			pending := storedReleaseCommand(t, memory, 3)
			svc.storage.(*releaseTestStorage).control = tc.control(memory)

			resp, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "bob", joining)
			require.NoError(t, err)
			assert.False(t, resp.Accepted, "the command reads as the failure, not as a release that will proceed")
			assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
			assert.Equal(t, "deployment eu-west is still failing", resp.ErrorMessage)
			stored := storedReleaseCommand(t, memory, 3)
			assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the failed release is not re-armed")
			assert.Equal(t, pending.Revision, stored.Revision)
			commandID, err := stored.ControlCommandID()
			require.NoError(t, err)
			assert.Equal(t, joining, commandID, "the failed release records the command that reached it")
		})
	}
}

// A release command's join leaves alone a release that was re-armed or
// removed after the command read it. A re-armed release is a later request,
// which the command joins at its new revision; a removed one is gone, so the
// command records a release of its own.
func TestExecuteReleaseForApply_JoinFollowsAReleaseThatChangedSinceTheRead(t *testing.T) {
	joining := storage.NewControlCommandID(3, 1002)

	t.Run("a release re-armed since the read", func(t *testing.T) {
		memory := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), memory)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", storage.NewControlCommandID(3, 1001))
		require.NoError(t, err)
		pending := storedReleaseCommand(t, memory, 3)
		svc.storage.(*releaseTestStorage).control = &beforeJoinControlStore{memoryControlRequestStore: memory, beforeJoin: func(ctx context.Context) error {
			if err := memory.FailPending(ctx, 3, storage.ControlOperationRelease, "deployment eu-west is still failing"); err != nil {
				return err
			}
			_, _, err := memory.RequestPending(ctx, &storage.ApplyControlRequest{ApplyID: 3, Operation: storage.ControlOperationRelease, RequestedBy: "carol"})
			return err
		}}

		resp, httpStatus, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "bob", joining)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
		assert.Equal(t, http.StatusAccepted, httpStatus)
		stored := storedReleaseCommand(t, memory, 3)
		assert.Equal(t, storage.ControlRequestPending, stored.Status)
		assert.Equal(t, pending.Revision+1, stored.Revision, "the command does not re-arm the release again")
		commandID, err := stored.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, joining, commandID, "the command joins the re-armed release")
	})

	t.Run("a release removed since the read", func(t *testing.T) {
		memory := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), memory)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", storage.NewControlCommandID(3, 1001))
		require.NoError(t, err)
		svc.storage.(*releaseTestStorage).control = &beforeJoinControlStore{memoryControlRequestStore: memory, beforeJoin: func(context.Context) error {
			memory.mu.Lock()
			defer memory.mu.Unlock()
			memory.requests = nil
			return nil
		}}

		resp, httpStatus, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "bob", joining)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Empty(t, resp.Status, "the command records a release of its own")
		assert.Equal(t, http.StatusOK, httpStatus)
		stored := storedReleaseCommand(t, memory, 3)
		assert.Equal(t, storage.ControlRequestPending, stored.Status)
		commandID, err := stored.ControlCommandID()
		require.NoError(t, err)
		assert.Equal(t, joining, commandID)
	})
}

// staleReleaseReadControlStore answers the first staleReads reads of an
// apply's release request as if none existed, the way a read taken before
// another pod's write does. Writes, and reads of other operations, see the
// real row.
type staleReleaseReadControlStore struct {
	*memoryControlRequestStore
	staleReads int
}

func (s *staleReleaseReadControlStore) GetByOperation(ctx context.Context, applyID int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op == storage.ControlOperationRelease && s.staleReads > 0 {
		s.staleReads--
		return nil, nil
	}
	return s.memoryControlRequestStore.GetByOperation(ctx, applyID, op)
}

// A release command can settle on another pod while a re-send of it is being
// handled. Whichever read first sees the settled row answers the re-send with
// its outcome: it is never reported as a fresh or repeated release, and the
// stored row is left as the command settled it.
func TestExecuteReleaseForApply_CommandSettlingDuringAReSendIsAnswered(t *testing.T) {
	command := storage.NewControlCommandID(3, 1001)

	t.Run("a release that completes before the latch read", func(t *testing.T) {
		memory := &memoryControlRequestStore{}
		control := &staleReleaseReadControlStore{memoryControlRequestStore: memory}
		svc := newReleaseTestService(pauseRolloutOps(), control)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		require.NoError(t, memory.CompletePending(t.Context(), 3, storage.ControlOperationRelease))
		completed := storedReleaseCommand(t, memory, 3)

		control.staleReads = 1 // only the settled-command read is stale
		resp, httpStatus, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status, "not already_requested: the command already ran")
		assert.Equal(t, http.StatusAccepted, httpStatus)
		assert.Equal(t, completed.Revision, storedReleaseCommand(t, memory, 3).Revision)
	})

	t.Run("a release that fails before the write", func(t *testing.T) {
		memory := &memoryControlRequestStore{}
		control := &staleReleaseReadControlStore{memoryControlRequestStore: memory}
		svc := newReleaseTestService(pauseRolloutOps(), control)
		_, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		require.NoError(t, memory.FailPending(t.Context(), 3, storage.ControlOperationRelease, "deployment eu-west is still failing"))
		failed := storedReleaseCommand(t, memory, 3)

		control.staleReads = 2 // the settled-command read and the latch read
		resp, _, err := svc.executeReleaseForApply(t.Context(), pausedReleaseCommandApply(), "alice", command)
		require.NoError(t, err)
		assert.False(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Equal(t, "deployment eu-west is still failing", resp.ErrorMessage)
		stored := storedReleaseCommand(t, memory, 3)
		assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the failed release is not re-armed")
		assert.Equal(t, failed.Revision, stored.Revision)
	})
}

// A new release command is checked against the rollout's state like any
// release: it records nothing for a rollout that is not paused.
func TestExecuteReleaseForApply_NewCommandForARolloutNotPausedIsRefused(t *testing.T) {
	control := &memoryControlRequestStore{}
	svc := newReleaseTestService(pauseRolloutOps(), control)
	running := pausedReleaseCommandApply()
	running.State = state.Apply.Running

	_, _, err := svc.executeReleaseForApply(t.Context(), running, "alice", storage.NewControlCommandID(3, 1001))
	require.Error(t, err)
	assert.Equal(t, http.StatusConflict, ControlOperationHTTPStatus(err))
	stored, err := control.GetByOperation(t.Context(), 3, storage.ControlOperationRelease)
	require.NoError(t, err)
	assert.Nil(t, stored)
}

// createControlRequest tells a request it recorded, one already pending, and
// one its command already settled apart, so a caller never reads a settled
// row as freshly recorded.
func TestCreateControlRequest_Outcome(t *testing.T) {
	command := storage.NewControlCommandID(3, 1001)

	t.Run("records, then joins the pending request", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), control)

		_, outcome, err := svc.createControlRequest(t.Context(), pausedReleaseCommandApply(), storage.ControlOperationRelease, "alice", command, releaseControlRequestMetadata{})
		require.NoError(t, err)
		assert.Equal(t, controlRequestRecorded, outcome)

		_, outcome, err = svc.createControlRequest(t.Context(), pausedReleaseCommandApply(), storage.ControlOperationRelease, "alice", command, releaseControlRequestMetadata{})
		require.NoError(t, err)
		assert.Equal(t, controlRequestAlreadyPending, outcome)
	})

	t.Run("returns the row its command settled without re-arming it", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), control)
		_, _, err := svc.createControlRequest(t.Context(), pausedReleaseCommandApply(), storage.ControlOperationRelease, "alice", command, releaseControlRequestMetadata{})
		require.NoError(t, err)
		require.NoError(t, control.FailPending(t.Context(), 3, storage.ControlOperationRelease, "deployment eu-west is still failing"))

		settled, outcome, err := svc.createControlRequest(t.Context(), pausedReleaseCommandApply(), storage.ControlOperationRelease, "alice", command, releaseControlRequestMetadata{})
		require.NoError(t, err)
		assert.Equal(t, controlRequestSettledByCommand, outcome)
		assert.Equal(t, storage.ControlRequestFailed, settled.Status)
		assert.Equal(t, "deployment eu-west is still failing", settled.ErrorMessage)
	})

	t.Run("a request that names no command re-arms a settled row", func(t *testing.T) {
		control := &memoryControlRequestStore{}
		svc := newReleaseTestService(pauseRolloutOps(), control)
		_, _, err := svc.createControlRequest(t.Context(), pausedReleaseCommandApply(), storage.ControlOperationRelease, "alice", command, releaseControlRequestMetadata{})
		require.NoError(t, err)
		require.NoError(t, control.FailPending(t.Context(), 3, storage.ControlOperationRelease, "deployment eu-west is still failing"))

		rearmed, outcome, err := svc.createControlRequest(t.Context(), pausedReleaseCommandApply(), storage.ControlOperationRelease, "alice", "", releaseControlRequestMetadata{})
		require.NoError(t, err)
		assert.Equal(t, controlRequestRecorded, outcome)
		assert.Equal(t, storage.ControlRequestPending, rearmed.Status)
	})
}
