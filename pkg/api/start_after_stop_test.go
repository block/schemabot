package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// startAfterStopApplyID names the apply the start-after-stop tests act on.
const startAfterStopApplyID = "apply-start-after-stop"

// startAfterStopStopSentAt is when the operator sent the stop these tests
// order each start against.
var startAfterStopStopSentAt = time.Date(2026, 1, 15, 14, 30, 10, 0, time.UTC)

// startAfterStopFixture is a service whose one apply is running with a running
// task, with the control request store a test drives and reads.
type startAfterStopFixture struct {
	svc     *Service
	apply   *storage.Apply
	task    *storage.Task
	control *memoryControlRequestStore
}

func newStartAfterStopFixture(t *testing.T) *startAfterStopFixture {
	t.Helper()
	apply := activeTestApply(startAfterStopApplyID)
	task := &storage.Task{ID: 21, TaskIdentifier: "task-start-after-stop", ApplyID: apply.ID, State: state.Task.Running}
	client := &mockTernClient{stopResp: &ternv1.StopResponse{Accepted: true, StoppedCount: 1}}
	svc, stores := newControlTestServiceWithStores(client, apply, []*storage.Task{task})
	return &startAfterStopFixture{svc: svc, apply: apply, task: task, control: stores.controls}
}

// markStopped leaves the apply and its task stopped, as a driver does once it
// delivers a stop.
func (f *startAfterStopFixture) markStopped() {
	f.apply.State = state.Apply.Stopped
	f.task.State = state.Task.Stopped
}

// stopAndSettle stops the running apply with a stop sent at sentAt, then
// settles the stop the way its driver does, leaving the apply stopped.
func (f *startAfterStopFixture) stopAndSettle(t *testing.T, sentAt time.Time) {
	t.Helper()
	resp, err := f.svc.ExecuteStop(t.Context(), apitypes.ControlRequest{
		ApplyID: startAfterStopApplyID, Environment: "staging", Caller: "github:bob@octocat/hello-world#7", SentAt: sentAt,
	})
	require.NoError(t, err)
	require.True(t, resp.Accepted)
	require.NoError(t, f.control.CompletePending(t.Context(), f.apply.ID, storage.ControlOperationStop))
	f.markStopped()
}

// start sends a start sent at sentAt the way a PR comment does.
func (f *startAfterStopFixture) start(t *testing.T, sentAt time.Time) (*apitypes.StartResponse, error) {
	t.Helper()
	return f.svc.ExecuteStart(t.Context(), apitypes.ControlRequest{
		ApplyID: startAfterStopApplyID, Environment: "staging", Caller: "github:alice@octocat/hello-world#7", SentAt: sentAt,
	})
}

// stopSentAt returns when the apply's stop request says its latest stop was
// sent.
func (f *startAfterStopFixture) stopSentAt(t *testing.T) time.Time {
	t.Helper()
	stop, err := f.control.GetByOperation(t.Context(), f.apply.ID, storage.ControlOperationStop)
	require.NoError(t, err)
	require.NotNil(t, stop)
	sentAt, found, err := stop.StopSentAt()
	require.NoError(t, err)
	require.True(t, found, "the stop request records when its stop was sent")
	return sentAt
}

// startRecorded reports whether the apply has a start request at all.
func (f *startAfterStopFixture) startRecorded(t *testing.T) bool {
	t.Helper()
	start, err := f.control.GetByOperation(t.Context(), f.apply.ID, storage.ControlOperationStart)
	require.NoError(t, err)
	return start != nil
}

// An operator comments start, then stop. GitHub delivers the stop first, and
// the start reaches SchemaBot only once the apply has stopped. The stop was
// the operator's latest word, so the start is refused and the apply stays
// stopped (CO-4). A start sent after the stop resumes it as usual, and a tie
// goes to the stop.
func TestStartSentBeforeTheLatestStopIsRefused(t *testing.T) {
	t.Run("a start sent before the stop is refused and records nothing", func(t *testing.T) {
		f := newStartAfterStopFixture(t)
		f.stopAndSettle(t, startAfterStopStopSentAt)
		assert.True(t, startAfterStopStopSentAt.Equal(f.stopSentAt(t)), "the stop request records when the stop was sent")

		_, err := f.start(t, startAfterStopStopSentAt.Add(-5*time.Second))
		require.Error(t, err)
		assert.Equal(t, http.StatusConflict, ControlOperationHTTPStatus(err))
		assert.Equal(t, apitypes.ErrCodeStoppedAfterStart, ControlOperationErrorCode(err))
		assert.ErrorContains(t, err, "a stop sent after this start keeps the schema change stopped")
		assert.False(t, f.startRecorded(t), "a refused start records nothing")
		assert.Equal(t, state.Apply.Stopped, f.apply.State)
	})

	t.Run("a start sent in the same instant as the stop is refused", func(t *testing.T) {
		f := newStartAfterStopFixture(t)
		f.stopAndSettle(t, startAfterStopStopSentAt)

		_, err := f.start(t, startAfterStopStopSentAt)
		require.Error(t, err)
		assert.Equal(t, apitypes.ErrCodeStoppedAfterStart, ControlOperationErrorCode(err))
		assert.False(t, f.startRecorded(t))
	})

	t.Run("a start sent after the stop resumes the apply", func(t *testing.T) {
		f := newStartAfterStopFixture(t)
		f.stopAndSettle(t, startAfterStopStopSentAt)

		resp, err := f.start(t, startAfterStopStopSentAt.Add(time.Second))
		require.NoError(t, err)
		assert.True(t, resp.Accepted)
		assert.Equal(t, startResponseStatusQueued, resp.Status)
		assert.True(t, f.startRecorded(t))
	})

	t.Run("a start that names no sent time is not ordered against the stop", func(t *testing.T) {
		f := newStartAfterStopFixture(t)
		f.stopAndSettle(t, startAfterStopStopSentAt)

		resp, err := f.start(t, time.Time{})
		require.NoError(t, err, "a start from the CLI or HTTP route is sent now")
		assert.Equal(t, startResponseStatusQueued, resp.Status)
	})

	t.Run("a stop that names no sent time is recorded as sent now", func(t *testing.T) {
		f := newStartAfterStopFixture(t)
		before := time.Now().UTC()
		f.stopAndSettle(t, time.Time{})
		recorded := f.stopSentAt(t)
		assert.False(t, recorded.Before(before), "recorded %s, before the stop was sent at %s", recorded, before)

		_, err := f.start(t, before.Add(-time.Second))
		require.Error(t, err, "a PR start sent before a CLI stop is refused")
		assert.Equal(t, apitypes.ErrCodeStoppedAfterStart, ControlOperationErrorCode(err))
	})
}

// A stop that finds the apply's stop already pending writes no request of its
// own, but it is still the operator's latest stop, so its sent time moves the
// record forward. An earlier stop leaves the record as it is, and a freeze's
// sweep, which stops nothing on such an apply, records nothing.
func TestStopFindingAStopAlreadyPendingRecordsItsSentTime(t *testing.T) {
	f := newStartAfterStopFixture(t)
	first := startAfterStopStopSentAt
	metadata, _, err := storage.WithStopSentAt([]byte(`{"stopped_count":1}`), first)
	require.NoError(t, err)
	_, _, err = f.control.RequestPending(t.Context(), &storage.ApplyControlRequest{
		ApplyID: f.apply.ID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending,
		RequestedBy: "github:bob@octocat/hello-world#7", Metadata: metadata,
	})
	require.NoError(t, err)

	later := first.Add(3 * time.Second)
	resp, _, err := f.svc.executeStopForApply(t.Context(), &mockTernClient{}, f.apply, f.apply.ApplyIdentifier, "github:carol@octocat/hello-world#7", later)
	require.NoError(t, err)
	assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
	assert.True(t, later.Equal(f.stopSentAt(t)), "the later stop moves the record forward")

	_, _, err = f.svc.executeStopForApply(t.Context(), &mockTernClient{}, f.apply, f.apply.ApplyIdentifier, "github:bob@octocat/hello-world#7", first.Add(time.Second))
	require.NoError(t, err)
	assert.True(t, later.Equal(f.stopSentAt(t)), "an earlier stop does not move the record back")

	_, _, err = f.svc.stopApply(t.Context(), &mockTernClient{}, f.apply, f.apply.ApplyIdentifier, storage.FreezeStopCaller("freeze-abc"), time.Time{})
	require.NoError(t, err)
	assert.True(t, later.Equal(f.stopSentAt(t)), "a freeze's sweep records nothing on a stop already in effect")

	stop, err := f.control.GetByOperation(t.Context(), f.apply.ID, storage.ControlOperationStop)
	require.NoError(t, err)
	assert.Equal(t, "github:bob@octocat/hello-world#7", stop.RequestedBy, "recording the sent time leaves who requested the stop as it is")
	assert.Equal(t, storage.ControlRequestPending, stop.Status)
}

// stopRaceControlStore hides the apply's pending stop from the first lookup, as
// if another pod's stop recorded it just after this stop looked.
type stopRaceControlStore struct {
	*memoryControlRequestStore
	hidden bool
}

func (s *stopRaceControlStore) GetPending(ctx context.Context, applyID int64, op storage.ControlOperation) (*storage.ApplyControlRequest, error) {
	if op == storage.ControlOperationStop && !s.hidden {
		s.hidden = true
		return nil, nil
	}
	return s.memoryControlRequestStore.GetPending(ctx, applyID, op)
}

// Two stops race on a running apply: the other stop records its request after
// this one found none pending, so this one writes no request of its own. It is
// still the latest stop sent, so its sent time moves the record forward.
func TestStopLosingARaceToAnotherStopRecordsItsSentTime(t *testing.T) {
	f := newStartAfterStopFixture(t)
	first := startAfterStopStopSentAt
	metadata, _, err := storage.WithStopSentAt([]byte(`{"stopped_count":1}`), first)
	require.NoError(t, err)
	_, _, err = f.control.RequestPending(t.Context(), &storage.ApplyControlRequest{
		ApplyID: f.apply.ID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending,
		RequestedBy: "github:bob@octocat/hello-world#7", Metadata: metadata,
	})
	require.NoError(t, err)
	stores, ok := f.svc.storage.(*mockStorageWithApplyStores)
	require.True(t, ok)
	stores.controls = &stopRaceControlStore{memoryControlRequestStore: f.control}

	later := first.Add(3 * time.Second)
	resp, _, err := f.svc.executeStopForApply(t.Context(), &mockTernClient{}, f.apply, f.apply.ApplyIdentifier, "github:carol@octocat/hello-world#7", later)
	require.NoError(t, err)
	assert.Equal(t, apitypes.ControlStatusAlreadyRequested, resp.Status)
	assert.True(t, later.Equal(f.stopSentAt(t)), "the stop that lost the race moves the record forward")
}

// Only a stop that took effect and records when it was sent refuses a start:
// a stop that failed left the apply running, and a stop recorded by an older
// server has no sent time to order against. A record that does not parse
// fails the start rather than letting it through.
func TestStartIsOrderedOnlyAgainstAStopThatRecordsItsSentTime(t *testing.T) {
	seedStop := func(t *testing.T, f *startAfterStopFixture, metadata []byte, settle func(*memoryControlRequestStore) error) {
		t.Helper()
		_, _, err := f.control.RequestPending(t.Context(), &storage.ApplyControlRequest{
			ApplyID: f.apply.ID, Operation: storage.ControlOperationStop, Status: storage.ControlRequestPending,
			RequestedBy: "github:bob@octocat/hello-world#7", Metadata: metadata,
		})
		require.NoError(t, err)
		require.NoError(t, settle(f.control))
		f.markStopped()
	}
	complete := func(f *startAfterStopFixture) func(*memoryControlRequestStore) error {
		return func(c *memoryControlRequestStore) error {
			return c.CompletePending(t.Context(), f.apply.ID, storage.ControlOperationStop)
		}
	}
	early := startAfterStopStopSentAt.Add(-time.Minute)

	t.Run("no stop request at all", func(t *testing.T) {
		f := newStartAfterStopFixture(t)
		f.markStopped()

		resp, err := f.start(t, early)
		require.NoError(t, err)
		assert.Equal(t, startResponseStatusQueued, resp.Status)
		assert.True(t, f.startRecorded(t))
	})

	t.Run("a failed stop", func(t *testing.T) {
		f := newStartAfterStopFixture(t)
		metadata, _, err := storage.WithStopSentAt(nil, startAfterStopStopSentAt)
		require.NoError(t, err)
		seedStop(t, f, metadata, func(c *memoryControlRequestStore) error {
			return c.FailPending(t.Context(), f.apply.ID, storage.ControlOperationStop, "engine refused the stop")
		})

		resp, err := f.start(t, early)
		require.NoError(t, err)
		assert.Equal(t, startResponseStatusQueued, resp.Status)
	})

	t.Run("a stop with no sent time", func(t *testing.T) {
		f := newStartAfterStopFixture(t)
		seedStop(t, f, []byte(`{"stopped_count":1}`), complete(f))

		resp, err := f.start(t, early)
		require.NoError(t, err)
		assert.Equal(t, startResponseStatusQueued, resp.Status)
	})

	t.Run("a stop whose record does not parse", func(t *testing.T) {
		f := newStartAfterStopFixture(t)
		seedStop(t, f, []byte(`{"sent_at":"yesterday"}`), complete(f))

		_, err := f.start(t, early)
		require.Error(t, err)
		assert.GreaterOrEqual(t, ControlOperationHTTPStatus(err), http.StatusInternalServerError, "an unreadable record is a server failure, not a refusal")
		assert.False(t, f.startRecorded(t))
	})
}
