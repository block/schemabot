package tern

import (
	"context"
	"maps"

	"github.com/block/schemabot/pkg/apitypes"
)

// recordStoppedResumeWindow stores the display metadata an engine's stop
// produced, such as how long the stopped change can wait and still resume, on
// the stopped task's operation. The engine is not polled while the change is
// stopped, so this write is what the PR comment and the CLI read the window
// from. A window an earlier stop of the same apply left there is replaced, or
// removed when this stop reported none, so no surface shows a stale deadline.
//
// The stop has already taken effect, so a failed read or write is logged and
// leaves the stop standing: the surfaces then show no window.
func (c *LocalClient) recordStoppedResumeWindow(ctx context.Context, stop engineStop) {
	if stop.task == nil {
		c.logger.Debug("no engine operation was stopped, so there is no resume window to record",
			"database", c.config.Database, "type", c.config.Type)
		return
	}
	operationID, err := applyOperationIDForTask(stop.task)
	if err != nil {
		c.logger.Warn("cannot record the stopped schema change's resume window: the task has no operation; the PR comment and the CLI show none",
			append(stop.task.LogAttrs(), "error", err)...)
		return
	}
	op, err := c.storage.ApplyOperations().Get(ctx, operationID)
	if err != nil {
		c.logger.Warn("cannot record the stopped schema change's resume window: reading its operation failed; the PR comment and the CLI show none",
			append(stop.task.LogAttrs(), "error", err)...)
		return
	}
	stored, err := op.ParseProgressMetadata()
	if err != nil {
		// Malformed stored metadata is replaced: what the stop reported is
		// newer than anything in it.
		c.logger.Warn("the stopped operation's stored progress metadata is malformed; recording the stop's metadata in its place",
			append(op.LogAttrs(), "error", err)...)
		stored = nil
	}
	updated := withStopMetadata(stored, stop.metadata)
	if maps.Equal(stored, updated) {
		c.logger.Debug("the stop changed no stored display metadata", op.LogAttrs()...)
		return
	}
	if err := c.storage.ApplyOperations().SaveProgressMetadata(ctx, operationID, updated); err != nil {
		c.logger.Warn("cannot record the stopped schema change's resume window: saving it failed; the PR comment and the CLI show none",
			append(op.LogAttrs(), "error", err)...)
		return
	}
	c.logger.Info("recorded the stopped schema change's resume window",
		append(op.LogAttrs(), "resume_window", updated[apitypes.ResumeWindowMetadataKey], "resume_by", updated[apitypes.ResumeByMetadataKey])...)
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
