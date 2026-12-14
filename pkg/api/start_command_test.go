package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// startCommandApplyID names the apply the start command tests act on.
const startCommandApplyID = "apply-start-command"

// startCommandFixture is a service whose one apply is stopped with a stopped
// task, with the control request store a test drives and reads.
type startCommandFixture struct {
	svc     *Service
	apply   *storage.Apply
	control *memoryControlRequestStore
}

func newStartCommandFixture(t *testing.T) *startCommandFixture {
	t.Helper()
	apply := stoppedTestApply(startCommandApplyID)
	task := &storage.Task{
		ID:             20,
		TaskIdentifier: "task-start-command",
		ApplyID:        apply.ID,
		State:          state.Task.Stopped,
	}
	svc, stores := newControlTestServiceWithStores(&mockTernClient{}, apply, []*storage.Task{task})
	return &startCommandFixture{svc: svc, apply: apply, control: stores.controls}
}

// send sends the start command commandID the way a PR comment does.
func (f *startCommandFixture) send(t *testing.T, commandID string) (*apitypes.StartResponse, error) {
	t.Helper()
	return f.svc.ExecuteStart(t.Context(), apitypes.ControlRequest{
		ApplyID:     startCommandApplyID,
		Environment: "staging",
		Caller:      "github:alice@octocat/hello-world#7",
		CommandID:   commandID,
	})
}

// sendOverHTTP sends a start through the HTTP route, which names no command,
// and returns the status it answered with.
func (f *startCommandFixture) sendOverHTTP(t *testing.T) (*apitypes.StartResponse, int) {
	t.Helper()
	resp, httpStatus, err := f.svc.executeStartForApply(t.Context(), &mockTernClient{}, f.apply, "cli:bob", "", "", time.Time{})
	require.NoError(t, err)
	return resp, httpStatus
}

// stored returns the apply's stored start request.
func (f *startCommandFixture) stored(t *testing.T) *storage.ApplyControlRequest {
	t.Helper()
	stored, err := f.control.GetByOperation(t.Context(), f.apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	require.NotNil(t, stored)
	return stored
}

// storedCommand returns the operator command the stored start request carries.
func (f *startCommandFixture) storedCommand(t *testing.T) string {
	t.Helper()
	commandID, err := f.stored(t).ControlCommandID()
	require.NoError(t, err)
	return commandID
}

func assertWoken(t *testing.T, wake <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-wake:
	default:
		assert.Fail(t, msg)
	}
}

// A start that names its operator command, as a redelivered PR comment does,
// runs once per command. A re-send of a command whose start already settled
// answers with that outcome, whatever state the start left the schema change
// in, and never queues the start again without the operator asking.
func TestExecuteStart_RecordsEachCommandOnce(t *testing.T) {
	command := storage.NewControlCommandID(1, 1001)

	t.Run("records the start with the command it carries", func(t *testing.T) {
		f := newStartCommandFixture(t)

		resp, err := f.send(t, command)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, startResponseStatusQueued, resp.Status)
		assert.Equal(t, int64(1), resp.StartedCount)
		assert.Equal(t, storage.ControlRequestPending, f.stored(t).Status)
		assert.Equal(t, command, f.storedCommand(t))
	})

	t.Run("a re-send while its start is pending is answered before the state checks", func(t *testing.T) {
		f := newStartCommandFixture(t)
		_, err := f.send(t, command)
		require.NoError(t, err)
		pending := f.stored(t)
		f.apply.State = state.Apply.Completed
		wake := listenForOperatorWake(f.svc)

		resp, err := f.send(t, command)
		require.NoError(t, err, "the command's own start is pending, so the re-send is not refused for the state the apply reads now")
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
		assert.Equal(t, int64(1), resp.StartedCount, "the answer carries the counts the start was recorded with")
		assert.Equal(t, pending.Revision, f.stored(t).Revision, "the re-send records nothing")
		assertWoken(t, wake, "the re-send wakes the operator, so a start left by a pod that died is driven now rather than on the next poll")
	})

	t.Run("a re-send after the start ran answers already handled once the schema change finished", func(t *testing.T) {
		f := newStartCommandFixture(t)
		_, err := f.send(t, command)
		require.NoError(t, err)
		require.NoError(t, f.control.CompletePending(t.Context(), f.apply.ID, storage.ControlOperationStart))
		completed := f.stored(t)
		f.apply.State = state.Apply.Completed

		resp, httpStatus, err := f.svc.executeStartForApply(t.Context(), &mockTernClient{}, f.apply, "github:alice@octocat/hello-world#7", command, "", time.Time{})
		require.NoError(t, err, "a re-send of a settled command is answered, not rejected for the schema change's current state")
		assert.Equal(t, http.StatusAccepted, httpStatus)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Empty(t, resp.ErrorMessage)
		stored := f.stored(t)
		assert.Equal(t, storage.ControlRequestCompleted, stored.Status, "the start is not queued again")
		assert.Equal(t, completed.Revision, stored.Revision)
	})

	t.Run("a re-send after a stop withdrew the start does not queue it again", func(t *testing.T) {
		f := newStartCommandFixture(t)
		_, err := f.send(t, command)
		require.NoError(t, err)
		// A stop that withdraws a queued start completes it, and the schema
		// change stays stopped, where a new start would be admitted.
		require.NoError(t, f.control.CompletePending(t.Context(), f.apply.ID, storage.ControlOperationStart))

		resp, err := f.send(t, command)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Equal(t, storage.ControlRequestCompleted, f.stored(t).Status, "a redelivery does not undo the stop")

		retried, err := f.send(t, storage.NewControlCommandID(1, 1002))
		require.NoError(t, err)
		assert.Equal(t, startResponseStatusQueued, retried.Status, "a new command starts the schema change again")
		assert.Equal(t, storage.ControlRequestPending, f.stored(t).Status)
		assert.Equal(t, storage.NewControlCommandID(1, 1002), f.storedCommand(t))
	})

	t.Run("a re-send after the start failed names the failure and does not queue it again", func(t *testing.T) {
		f := newStartCommandFixture(t)
		_, err := f.send(t, command)
		require.NoError(t, err)
		require.NoError(t, f.control.FailPending(t.Context(), f.apply.ID, storage.ControlOperationStart, "no stopped tasks to resume"))
		failed := f.stored(t)

		resp, err := f.send(t, command)
		require.NoError(t, err)
		assert.False(t, resp.Accepted, "a re-send of a failed start reads as the failure, not as a start that will run")
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Equal(t, "no stopped tasks to resume", resp.ErrorMessage)
		stored := f.stored(t)
		assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the failed start stays failed")
		assert.Equal(t, failed.Revision, stored.Revision)
	})

	t.Run("a delayed re-send of an earlier command answers with the newer command's outcome", func(t *testing.T) {
		f := newStartCommandFixture(t)
		_, err := f.send(t, command)
		require.NoError(t, err)
		require.NoError(t, f.control.CompletePending(t.Context(), f.apply.ID, storage.ControlOperationStart))

		resp, err := f.send(t, storage.NewControlCommandID(1, 1000))
		require.NoError(t, err)
		assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
		assert.Equal(t, storage.ControlRequestCompleted, f.stored(t).Status)
	})

	t.Run("a start with no command queues a settled start again", func(t *testing.T) {
		f := newStartCommandFixture(t)
		_, err := f.send(t, command)
		require.NoError(t, err)
		require.NoError(t, f.control.CompletePending(t.Context(), f.apply.ID, storage.ControlOperationStart))

		resp, httpStatus := f.sendOverHTTP(t)
		assert.Equal(t, http.StatusOK, httpStatus)
		assert.Equal(t, startResponseStatusQueued, resp.Status, "a send with no command is a new start")
		assert.Equal(t, storage.ControlRequestPending, f.stored(t).Status)
	})
}

// A second start comment that arrives while an earlier start is pending joins
// it. Once that start settles, a redelivery of the second comment is answered
// as already handled. It is not taken as a new start, which after a stop
// would resume the schema change without the operator asking again.
func TestExecuteStart_CommandJoiningAPendingStartIsAnsweredOnceItSettles(t *testing.T) {
	first := storage.NewControlCommandID(1, 1001)
	second := storage.NewControlCommandID(1, 1002)

	t.Run("joins a start recorded by an earlier command", func(t *testing.T) {
		f := newStartCommandFixture(t)
		_, err := f.send(t, first)
		require.NoError(t, err)
		pending := f.stored(t)

		resp, err := f.send(t, second)
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
		stored := f.stored(t)
		assert.Equal(t, second, f.storedCommand(t), "the latest command to reach the pending start is recorded on it")
		assert.Equal(t, pending.Revision, stored.Revision, "joining leaves the revision a driver settles the start by")
		assert.Equal(t, pending.RequestedBy, stored.RequestedBy)

		require.NoError(t, f.control.CompletePending(t.Context(), f.apply.ID, storage.ControlOperationStart))
		for _, commandID := range []string{first, second} {
			resp, err := f.send(t, commandID)
			require.NoError(t, err)
			assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status, "a redelivery of either comment is answered as handled")
		}
		assert.Equal(t, storage.ControlRequestCompleted, f.stored(t).Status)
	})

	t.Run("joins a start recorded with no command", func(t *testing.T) {
		f := newStartCommandFixture(t)
		_, _ = f.sendOverHTTP(t)

		resp, err := f.send(t, second)
		require.NoError(t, err)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
		assert.Equal(t, second, f.storedCommand(t))
	})

	t.Run("an earlier command does not replace a later one", func(t *testing.T) {
		f := newStartCommandFixture(t)
		_, err := f.send(t, second)
		require.NoError(t, err)

		resp, err := f.send(t, first)
		require.NoError(t, err)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
		assert.Equal(t, second, f.storedCommand(t))
	})

	t.Run("joins a start pending while the deploy waits", func(t *testing.T) {
		f := newStartCommandFixture(t)
		f.apply.State = state.Apply.WaitingForDeploy
		_, err := f.send(t, first)
		require.NoError(t, err)

		resp, err := f.send(t, second)
		require.NoError(t, err)
		assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
		assert.Equal(t, second, f.storedCommand(t))
	})
}

// A start comment is redelivered after its start settled and a later start
// from the CLI re-armed the request. The CLI start names no command, so the
// request keeps the command it already carries. Once that start settles too,
// the redelivered comment is answered as handled and never starts the schema
// change again, and while the CLI start is still pending it is answered as
// already requested.
func TestExecuteStart_RedeliveredCommentAfterACLIReArmIsAnsweredAsHandled(t *testing.T) {
	f := newStartCommandFixture(t)
	comment100 := storage.NewControlCommandID(f.apply.ID, 100)

	_, err := f.send(t, comment100)
	require.NoError(t, err)
	require.NoError(t, f.control.CompletePending(t.Context(), f.apply.ID, storage.ControlOperationStart))

	resp, httpStatus := f.sendOverHTTP(t)
	assert.Equal(t, http.StatusOK, httpStatus)
	assert.Equal(t, startResponseStatusQueued, resp.Status, "the CLI start is a new start and re-arms the request")
	reArmed := f.stored(t)
	assert.Equal(t, storage.ControlRequestPending, reArmed.Status)
	assert.Equal(t, comment100, f.storedCommand(t), "the re-arm carries the command the request already holds")

	pendingResend, err := f.send(t, comment100)
	require.NoError(t, err)
	assert.Equal(t, apitypes.ControlStatusAlreadyRequested, pendingResend.Status, "the CLI start is still pending")
	assert.Equal(t, reArmed.Revision, f.stored(t).Revision)

	require.NoError(t, f.control.CompletePending(t.Context(), f.apply.ID, storage.ControlOperationStart))
	settled := f.stored(t)

	redelivered, err := f.send(t, comment100)
	require.NoError(t, err)
	assert.True(t, redelivered.Accepted)
	assert.Equal(t, apitypes.ControlStatusAlreadyHandled, redelivered.Status)
	stored := f.stored(t)
	assert.Equal(t, storage.ControlRequestCompleted, stored.Status, "the redelivery does not re-arm the start")
	assert.Equal(t, settled.Revision, stored.Revision)
}

// settlingControlStore completes the apply's pending request just before a
// metadata write locks it, the way a driver on another pod does between the
// intake's read of the pending request and its join.
type settlingControlStore struct {
	*memoryControlRequestStore
}

func (s *settlingControlStore) RecordCommandOnObserved(ctx context.Context, applyID int64, op storage.ControlOperation, observed int64, commandID string) (storage.CommandRecord, error) {
	if err := s.CompletePending(ctx, applyID, op); err != nil {
		return storage.CommandRecord{}, err
	}
	return s.memoryControlRequestStore.RecordCommandOnObserved(ctx, applyID, op, observed, commandID)
}

// staleStartReadControlStore answers the first read of the apply's start
// request as if none existed, the way a read taken before another pod's write
// does. Writes, and reads of other operations, see the real row.
type staleStartReadControlStore struct {
	*memoryControlRequestStore
	staleReads int
}

func (s *staleStartReadControlStore) GetByOperation(ctx context.Context, applyID int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op == storage.ControlOperationStart && s.staleReads > 0 {
		s.staleReads--
		return nil, nil
	}
	return s.memoryControlRequestStore.GetByOperation(ctx, applyID, op)
}

// A start command can settle on another pod while a re-send of it is being
// handled. The write then finds the start the command settled and answers
// with its outcome: the start is not queued again.
func TestExecuteStart_CommandSettlingDuringAReSendIsAnswered(t *testing.T) {
	command := storage.NewControlCommandID(1, 1001)
	f := newStartCommandFixture(t)
	_, err := f.send(t, command)
	require.NoError(t, err)
	require.NoError(t, f.control.FailPending(t.Context(), f.apply.ID, storage.ControlOperationStart, "no stopped tasks to resume"))
	failed := f.stored(t)
	f.svc.storage.(*mockStorageWithApplyStores).controls = &staleStartReadControlStore{memoryControlRequestStore: f.control, staleReads: 1}

	resp, err := f.send(t, command)
	require.NoError(t, err)
	assert.False(t, resp.Accepted)
	assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status)
	assert.Equal(t, "no stopped tasks to resume", resp.ErrorMessage)
	stored := f.stored(t)
	assert.Equal(t, storage.ControlRequestFailed, stored.Status, "the failed start is not re-armed")
	assert.Equal(t, failed.Revision, stored.Revision)
}

// A start can settle, for example when a stop withdraws it, after a second
// command read it as pending. That command's join never re-arms it: the
// command is recorded on the settled start and answered as already handled,
// and a redelivery of it finds the start settled instead of starting the
// schema change the stop was meant to keep stopped.
func TestExecuteStart_JoinNeverReArmsAStartThatSettled(t *testing.T) {
	first := storage.NewControlCommandID(1, 1001)
	second := storage.NewControlCommandID(1, 1002)
	f := newStartCommandFixture(t)
	_, err := f.send(t, first)
	require.NoError(t, err)
	settledRevision := f.stored(t).Revision
	f.svc.storage.(*mockStorageWithApplyStores).controls = &settlingControlStore{memoryControlRequestStore: f.control}

	resp, err := f.send(t, second)
	require.NoError(t, err)
	assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status, "the join answers the start's outcome once it finds it settled")
	stored := f.stored(t)
	assert.Equal(t, storage.ControlRequestCompleted, stored.Status, "the settled start is not re-armed")
	assert.Equal(t, settledRevision, stored.Revision)
	assert.Equal(t, second, f.storedCommand(t), "the joining command is recorded on the settled start")

	f.svc.storage.(*mockStorageWithApplyStores).controls = f.control
	resp, err = f.send(t, second)
	require.NoError(t, err)
	assert.Equal(t, apitypes.ControlStatusAlreadyHandled, resp.Status, "a redelivery of the joining command is answered as handled")
	stored = f.stored(t)
	assert.Equal(t, storage.ControlRequestCompleted, stored.Status, "the redelivery queues nothing")
	assert.Equal(t, settledRevision, stored.Revision)
}
