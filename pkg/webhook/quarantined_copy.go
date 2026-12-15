package webhook

import (
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// quarantinedCopyOf is what the summary says about the rows a task's DROP
// kept in pending drops, or nil when it kept none. A sharded table's shards
// each keep a copy under the same drop, so their copies count with the
// task's own. The expiry is the earliest of the copies', and unknown when any
// copy's is, since that copy may go first.
func quarantinedCopyOf(task *storage.Task, shards []*storage.Task) *templates.QuarantinedCopy {
	copies := append([]engine.MovedCopy(nil), task.MovedCopies...)
	for _, shard := range shards {
		if shard != task {
			copies = append(copies, shard.MovedCopies...)
		}
	}
	if len(copies) == 0 {
		return nil
	}
	kept := &templates.QuarantinedCopy{ExpiresAt: copies[0].ExpiresAt}
	for _, c := range copies {
		if kept.DropID == "" {
			kept.DropID = c.DropID
		}
		if c.ExpiresAt.IsZero() {
			kept.ExpiresAt = c.ExpiresAt
			continue
		}
		if !kept.ExpiresAt.IsZero() && c.ExpiresAt.Before(kept.ExpiresAt) {
			kept.ExpiresAt = c.ExpiresAt
		}
	}
	return kept
}
