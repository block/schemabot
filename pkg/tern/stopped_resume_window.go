package tern

import (
	"context"
	"maps"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/storage"
)

// recordStoppedResumeWindow stores the display metadata an engine's stop
// produced, such as how long the stopped change can wait and still resume, on
// the stopped task's operation. The engine is not polled while the change is
// stopped, so this write is what the PR comment and the CLI read the window
// from. A window an earlier stop of the same apply left there is replaced, or
// removed when this stop reported none, so no surface shows a stale deadline.
//
// The stop has already taken effect, so a failed read or write is logged and
// leaves the stop standing: the surfaces then show no window, because starting
// the change again clears the window it stored (clearResumeWindow).
func (c *LocalClient) recordStoppedResumeWindow(ctx context.Context, stop engineStop) {
	if stop.task == nil {
		c.logger.Debug("no engine operation was stopped, so there is no resume window to record",
			"database", c.config.Database, "type", c.config.Type)
		return
	}
	c.replaceResumeWindow(ctx, stop.task, stop.metadata, "record the stopped schema change's resume window")
}

// clearResumeWindow removes the resume window a stop stored on the task's
// operation once the change is queued to start again. The window describes a
// stopped change, and leaving it in place would let a later stop whose own
// write failed show the deadline of the stop before it.
func (c *LocalClient) clearResumeWindow(ctx context.Context, task *storage.Task) {
	c.replaceResumeWindow(ctx, task, nil, "clear the resumed schema change's resume window")
}

// replaceResumeWindow lays the window in metadata over the one stored on the
// task's operation. A failed read or write is logged and skipped: the window
// is display metadata, and the control operation it belongs to has already
// taken effect.
func (c *LocalClient) replaceResumeWindow(ctx context.Context, task *storage.Task, metadata map[string]string, action string) {
	operationID, err := applyOperationIDForTask(task)
	if err != nil {
		c.logger.Warn("cannot "+action+": the task has no operation",
			append(task.LogAttrs(), "error", err)...)
		return
	}
	op, err := c.storage.ApplyOperations().Get(ctx, operationID)
	if err != nil {
		c.logger.Warn("cannot "+action+": reading its operation failed",
			append(task.LogAttrs(), "error", err)...)
		return
	}
	stored, err := op.ParseProgressMetadata()
	if err != nil {
		// Malformed stored metadata is replaced: what this call carries is
		// newer than anything in it.
		c.logger.Warn("the operation's stored progress metadata is malformed; replacing it with the resume window alone",
			append(op.LogAttrs(), "action", action, "error", err)...)
		stored = nil
	}
	updated := withStopMetadata(stored, metadata)
	if maps.Equal(stored, updated) {
		c.logger.Debug("the stored resume window is already current", append(op.LogAttrs(), "action", action)...)
		return
	}
	if err := c.storage.ApplyOperations().SaveProgressMetadata(ctx, operationID, updated); err != nil {
		c.logger.Warn("cannot "+action+": saving it failed",
			append(op.LogAttrs(), "error", err)...)
		return
	}
	c.logger.Info("stored the schema change's resume window",
		append(op.LogAttrs(), "action", action, "resume_window", updated[apitypes.ResumeWindowMetadataKey], "resume_by", updated[apitypes.ResumeByMetadataKey])...)
}

// withStopMetadata returns stored with the resume window of an earlier stop
// taken out and the metadata of this stop laid over it.
func withStopMetadata(stored, stop map[string]string) map[string]string {
	updated := maps.Clone(stored)
	if updated == nil {
		updated = make(map[string]string, len(stop))
	}
	delete(updated, apitypes.ResumeWindowMetadataKey)
	delete(updated, apitypes.ResumeByMetadataKey)
	maps.Copy(updated, stop)
	return updated
}

// resumeWindowMetadata returns only the resume window keys of md.
func resumeWindowMetadata(md map[string]string) map[string]string {
	window := make(map[string]string, 2)
	for _, key := range []string{apitypes.ResumeWindowMetadataKey, apitypes.ResumeByMetadataKey} {
		if value, ok := md[key]; ok {
			window[key] = value
		}
	}
	return window
}
