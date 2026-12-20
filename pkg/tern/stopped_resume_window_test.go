package tern

import (
	"errors"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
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
