package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// A failed rollback's comments say the change it was undoing is still partly
// in place and finish the undo through the PR's schema files, since a new
// apply of them as they stand would plan the change again. Sharded progress
// and summary comments give the same steps. A failed apply
// that is not a rollback keeps the retry command.
func TestFailedRollbackFooterFinishesTheUndo(t *testing.T) {
	const finish = presentation.RollbackFailedLeftInPlace +
		" Once the failure above is resolved, make this PR's schema files describe the schema you want" +
		" and add or toggle a `# nonce` comment line in the database's `schemabot.yaml` so the directory is still planned." +
		" Push, then run:\n```\nschemabot apply -e staging\n```\n"

	summary := sampleSummaryData(state.Apply.Failed, sampleRollbackTables(state.Task.Failed))
	summary.Rollback = true
	rendered := RenderApplySummaryComment(summary)
	assert.Contains(t, rendered, "Rollback Failed")
	assert.Contains(t, rendered, "\n---\n\n"+finish)
	assert.NotContains(t, rendered, presentation.RetryLabel(""))

	progress := sampleApplyData(state.Apply.Failed, sampleRollbackTables(state.Task.Failed))
	progress.Rollback = true
	rendered = RenderApplyStatusComment(progress)
	assert.Contains(t, rendered, "\n---\n\n"+finish)
	assert.NotContains(t, rendered, presentation.RetryLabel(""))

	sharded := shardedRollbackFailedData()
	rendered = RenderShardedApplySummaryComment(sharded)
	assert.Contains(t, rendered, "\n---\n\n"+finish)
	assert.NotContains(t, rendered, presentation.RetryLabel(""))
	rendered = RenderShardedApplyComment(sharded)
	assert.Contains(t, rendered, "\n---\n\n"+finish)
	assert.NotContains(t, rendered, presentation.RetryLabel(""))

	sharded.Rollback = false
	rendered = RenderShardedApplySummaryComment(sharded)
	assert.Contains(t, rendered, presentation.RetryLabel("")+":\n```\nschemabot apply -e staging\n```\n")
	assert.NotContains(t, rendered, presentation.RollbackFailedLeftInPlace)

	apply := sampleSummaryData(state.Apply.Failed, sampleRollbackTables(state.Task.Failed))
	rendered = RenderApplySummaryComment(apply)
	assert.Contains(t, rendered, presentation.RetryLabel("")+":\n```\nschemabot apply -e staging\n```\n")
	assert.NotContains(t, rendered, presentation.RollbackFailedLeftInPlace)
}

// shardedRollbackFailedData is a rollback on one sharded keyspace whose first
// shard failed.
func shardedRollbackFailedData() ShardedApplyData {
	return ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "testapp",
		ApplyID: "apply-a1b2c3d4e5f6", Rollback: true,
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "testapp_sharded",
			Tables: []ShardedTableStatus{{
				Table: "users", Status: state.Task.Failed,
				Shards: []ShardProgressData{
					{Shard: "-80", Status: state.Task.Failed},
					{Shard: "80-", Status: state.Task.Pending},
				},
			}},
			Shards: previewShardStatuses(state.Apply.Failed, []presentation.Operation{
				{Deployment: "-80", State: state.ApplyOperation.Failed, Error: "lock wait timeout"},
				{Deployment: "80-", State: state.ApplyOperation.Pending},
			}),
		}},
	}
}
