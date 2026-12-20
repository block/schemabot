package tern

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

func TestWithStopMetadata(t *testing.T) {
	earlierStop := map[string]string{
		"phase":                          "copy",
		apitypes.ResumeWindowMetadataKey: "open",
		apitypes.ResumeByMetadataKey:     "2026-06-13T12:00:00Z",
	}
	t.Run("a new window replaces the earlier one and keeps the progress fields", func(t *testing.T) {
		got := withStopMetadata(earlierStop, map[string]string{apitypes.ResumeWindowMetadataKey: "closed"})
		assert.Equal(t, map[string]string{"phase": "copy", apitypes.ResumeWindowMetadataKey: "closed"}, got)
	})
	t.Run("a stop without a window removes the earlier one", func(t *testing.T) {
		got := withStopMetadata(earlierStop, nil)
		assert.Equal(t, map[string]string{"phase": "copy"}, got)
	})
	t.Run("nothing stored", func(t *testing.T) {
		stop := map[string]string{apitypes.ResumeWindowMetadataKey: "open", apitypes.ResumeByMetadataKey: "2026-06-20T12:00:00Z"}
		assert.Equal(t, stop, withStopMetadata(nil, stop))
	})
	assert.Equal(t, "2026-06-13T12:00:00Z", earlierStop[apitypes.ResumeByMetadataKey], "the stored map is not modified")
}

// A stop stores how long the change can wait and still resume, and starting it
// again removes that window, so a later stop whose own write fails shows no
// deadline rather than the one from the stop before it.
func TestStartClearsTheStoredResumeWindow(t *testing.T) {
	operationID := int64(7)
	ops := &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		operationID: {ID: operationID, ApplyID: 100, ProgressMetadata: `{"phase":"copy"}`},
	}}
	client := &LocalClient{storage: &mockStorage{operations: ops}, logger: slog.New(slog.DiscardHandler)}
	task := &storage.Task{TaskIdentifier: "task-1", ApplyOperationID: &operationID}
	stored := func() map[string]string {
		md, err := ops.ops[operationID].ParseProgressMetadata()
		require.NoError(t, err)
		return md
	}

	client.recordStoppedResumeWindow(t.Context(), engineStop{task: task, metadata: map[string]string{
		apitypes.ResumeWindowMetadataKey: "open",
		apitypes.ResumeByMetadataKey:     "2099-06-20T12:00:00Z",
	}})
	assert.Equal(t, "2099-06-20T12:00:00Z", stored()[apitypes.ResumeByMetadataKey])

	client.clearResumeWindow(t.Context(), task)
	assert.Equal(t, map[string]string{"phase": "copy"}, stored())

	ops.saveErr = errors.New("storage unavailable")
	client.recordStoppedResumeWindow(t.Context(), engineStop{task: task, metadata: map[string]string{
		apitypes.ResumeWindowMetadataKey: "open",
		apitypes.ResumeByMetadataKey:     "2099-06-27T12:00:00Z",
	}})
	assert.Equal(t, map[string]string{"phase": "copy"}, stored(), "a failed write leaves no window rather than an earlier one")
}

// stopWindowOperationStore serves the operations of a stop test, which have no
// engine resume state stored.
type stopWindowOperationStore struct {
	*mockApplyOperationStore
}

func (s *stopWindowOperationStore) GetEngineResumeState(context.Context, int64) (*storage.EngineResumeState, error) {
	return nil, storage.ErrEngineResumeStateNotFound
}

// windowCheckingTaskStore records, when a task is written as stopped, whether
// its operation already carries a resume window.
type windowCheckingTaskStore struct {
	*controlTestTaskStore
	ops               *mockApplyOperationStore
	operationID       int64
	windowWhenStopped map[string]string
}

func (s *windowCheckingTaskStore) Update(ctx context.Context, task *storage.Task) error {
	if task.State == state.Task.Stopped && s.windowWhenStopped == nil {
		md, err := s.ops.ops[s.operationID].ParseProgressMetadata()
		if err != nil {
			return err
		}
		s.windowWhenStopped = resumeWindowMetadata(md)
	}
	return s.controlTestTaskStore.Update(ctx, task)
}

// A stop stores the deadline to resume before its task reads as stopped, so a
// PR comment or a control plane that sees the stopped apply also sees the
// deadline, rather than freezing a stopped comment without one.
func TestStopStoresTheResumeWindowBeforeTheTaskReadsStopped(t *testing.T) {
	operationID := int64(9)
	apply := &storage.Apply{
		ID: 42, ApplyIdentifier: "apply-stop-window-order", State: state.Apply.Running,
		Database: "testdb", DatabaseType: storage.DatabaseTypeMySQL, Environment: "staging",
	}
	task := &storage.Task{
		ID: 7, ApplyID: apply.ID, TaskIdentifier: "task-stop-window-order", Database: "testdb",
		Namespace: "testdb", TableName: "users", State: state.Task.Running, ApplyOperationID: &operationID,
	}
	window := map[string]string{apitypes.ResumeWindowMetadataKey: "open", apitypes.ResumeByMetadataKey: "2099-06-20T12:00:00Z"}
	eng := &controlCaptureEngine{stopMetadata: window}
	client := newMySQLControlTestClient(apply, []*storage.Task{task}, eng)
	ops := &mockApplyOperationStore{ops: map[int64]*storage.ApplyOperation{
		operationID: {ID: operationID, ApplyID: apply.ID},
	}}
	cs := client.storage.(*controlTestStorage)
	tasks := &windowCheckingTaskStore{controlTestTaskStore: cs.tasks.(*controlTestTaskStore), ops: ops, operationID: operationID}
	cs.tasks = tasks
	cs.applyOperations = &stopWindowOperationStore{ops}

	resp, err := client.stopOwnedApply(t.Context(), &ternv1.StopRequest{ApplyId: apply.ApplyIdentifier}, "")

	require.NoError(t, err)
	assert.True(t, resp.Accepted)
	assert.Equal(t, window, tasks.windowWhenStopped, "the window is stored before the task reads as stopped")
}
