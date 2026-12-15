package webhook

import (
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// quarantinedCopyOf is what the summary says about the rows a task's DROP
// kept in pending drops, or nil when it kept none. A sharded table's shards
// each keep a copy under the same drop, so their copies count with the
// task's own.
func quarantinedCopyOf(task *storage.Task, shards []*storage.Task) *templates.QuarantinedCopy {
	tasks := []*storage.Task{task}
	for _, shard := range shards {
		if shard != task {
			tasks = append(tasks, shard)
		}
	}
	return quarantinedCopyAcross(tasks)
}

// quarantinedCopyAcross is what the summary says about the rows one table's
// tasks kept in pending drops, or nil when they kept none. The expiry is the
// earliest of the copies', and unknown when any copy's is, since that copy
// may go first. The drop ID is the one the copies share, and empty when they
// were kept under more than one.
func quarantinedCopyAcross(tasks []*storage.Task) *templates.QuarantinedCopy {
	var kept *templates.QuarantinedCopy
	for _, task := range tasks {
		for _, c := range task.MovedCopies {
			if kept == nil {
				kept = &templates.QuarantinedCopy{DropID: c.DropID, ExpiresAt: c.ExpiresAt, Environment: task.Environment}
			}
			if c.DropID != kept.DropID {
				kept.DropID = ""
			}
			if c.ExpiresAt.IsZero() {
				kept.ExpiresAt = c.ExpiresAt
				continue
			}
			if !kept.ExpiresAt.IsZero() && c.ExpiresAt.Before(kept.ExpiresAt) {
				kept.ExpiresAt = c.ExpiresAt
			}
		}
	}
	return kept
}
