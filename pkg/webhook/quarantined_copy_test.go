package webhook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// A DROP that kept a copy on each of a table's shards notes the drop ID they
// share and the earliest expiry. When one shard's copy reported no expiry, as a copy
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

	resharded := []*storage.Task{task, {TableName: "orders", MovedCopies: []engine.MovedCopy{{SourceNamespace: "shop", SourceTable: "orders", DropID: "drop-orders-2", ExpiresAt: early}}}}
	assert.Equal(t, &templates.QuarantinedCopy{ExpiresAt: early}, quarantinedCopyOf(task, resharded),
		"copies kept under two drops name no one drop ID, since no one restore brings them all back")

	assert.Nil(t, quarantinedCopyOf(&storage.Task{TableName: "users"}, nil))
}

// A DROP whose rows the deployment kept reads the same in every summary
// layout: one apply on one database, a rollout across deployments, and an
// apply across a keyspace's shards each put the note under the table's
// statement, with its expiry and the command that restores it.
func TestEverySummaryLayoutNotesADroppedTablesKeptCopy(t *testing.T) {
	expires := time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)
	note := "_Kept in quarantine until 2026-12-22 09:00 UTC. Restore it with `schemabot pending-drops restore drop-sessions -e staging`._"
	apply := &storage.Apply{ApplyIdentifier: "apply-1", Database: "shop", Environment: "staging", State: state.Apply.Completed, Engine: "spirit"}
	dropTask := func(id int64, opID *int64, namespace, shard string) *storage.Task {
		return &storage.Task{
			ID: id, ApplyID: 1, ApplyOperationID: opID, Namespace: namespace, Shard: shard, Environment: "staging",
			TableName: "legacy_sessions", DDL: "DROP TABLE `legacy_sessions`", DDLAction: "drop", State: state.Task.Completed,
			MovedCopies: []engine.MovedCopy{{SourceNamespace: namespace, SourceTable: "legacy_sessions", DropID: "drop-sessions", ExpiresAt: expires}},
		}
	}
	opID := func(id int64) *int64 { return &id }

	t.Run("one database", func(t *testing.T) {
		out := formatApplySummaryComment(apply, nil, false, []*storage.Task{dropTask(1, nil, "shop", "")}, nil, nil, nil, "", "", nil)
		assert.Contains(t, out, note)
	})

	t.Run("a rollout across deployments", func(t *testing.T) {
		ops := []*storage.ApplyOperation{
			{ID: 1, ApplyID: 1, Deployment: "eu", State: state.ApplyOperation.Completed},
			{ID: 2, ApplyID: 1, Deployment: "us", State: state.ApplyOperation.Completed},
		}
		tasks := []*storage.Task{dropTask(1, opID(1), "shop", ""), dropTask(2, opID(2), "shop", "")}
		out := formatApplySummaryComment(apply, ops, false, tasks, nil, nil, nil, "", "", nil)
		assert.Contains(t, out, note)
	})

	t.Run("an apply across shards", func(t *testing.T) {
		op := func(id int64, shard string) *storage.ApplyOperation {
			return &storage.ApplyOperation{
				ID: id, ApplyID: 1, Deployment: "main", OperationKey: "shop_sharded/" + shard + "/legacy_sessions",
				State: state.ApplyOperation.Completed, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt,
			}
		}
		ops := []*storage.ApplyOperation{op(1, "-80"), op(2, "80-")}
		tasks := []*storage.Task{dropTask(1, opID(1), "shop_sharded", "-80"), dropTask(2, opID(2), "shop_sharded", "80-")}
		out := formatApplySummaryComment(apply, ops, false, tasks, nil, nil, nil, "", "", nil)
		assert.Contains(t, out, note)
	})
}
