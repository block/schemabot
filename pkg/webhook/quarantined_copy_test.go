package webhook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// A DROP that kept a copy on each of a table's shards notes the drop ID and
// the earliest expiry. When one shard's copy reported no expiry, as a copy
// from an older data plane does, the note gives no date at all, since that
// copy may go first. A task that kept nothing gets no note.
func TestQuarantinedCopyOfADroppedTable(t *testing.T) {
	early := time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)
	late := early.Add(48 * time.Hour)
	copyAt := func(expires time.Time) []engine.MovedCopy {
		return []engine.MovedCopy{{SourceNamespace: "shop", SourceTable: "orders", DropID: "drop-orders", ExpiresAt: expires}}
	}
	task := &storage.Task{TableName: "orders", MovedCopies: copyAt(late)}
	shards := []*storage.Task{task, {TableName: "orders", MovedCopies: copyAt(early)}}

	assert.Equal(t, &templates.QuarantinedCopy{DropID: "drop-orders", ExpiresAt: early}, quarantinedCopyOf(task, shards))
	assert.Equal(t, &templates.QuarantinedCopy{DropID: "drop-orders", ExpiresAt: late}, quarantinedCopyOf(task, nil))

	unknown := []*storage.Task{task, shards[1], {TableName: "orders", MovedCopies: copyAt(time.Time{})}}
	assert.Equal(t, &templates.QuarantinedCopy{DropID: "drop-orders"}, quarantinedCopyOf(task, unknown))

	assert.Nil(t, quarantinedCopyOf(&storage.Task{TableName: "users"}, nil))
}
