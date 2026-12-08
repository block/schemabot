package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
)

// sharedCutoverProgress is one deploy across two keyspaces, held for one
// cutover: a sequence table and a new sharded table have finished on every
// shard, and an ALTER on a large table is still copying. Every table is still
// stored as running, since the deploy has not reached its cutover.
func sharedCutoverProgress() *apitypes.ProgressResponse {
	waiting := state.Task.WaitingForCutover
	return &apitypes.ProgressResponse{
		State:        state.Apply.Running,
		ApplyID:      "apply-shared-cutover",
		Database:     "commerce",
		DatabaseType: "vitess",
		Tables: []*apitypes.TableProgressResponse{
			{
				TableName: "orders_seq", Keyspace: "commerce", ChangeType: "create", Status: state.Task.Running,
				DDL:    "CREATE TABLE `orders_seq` (`id` bigint unsigned NOT NULL DEFAULT '0', `next_id` bigint unsigned, `cache` bigint unsigned, PRIMARY KEY (`id`)) COMMENT 'vitess_sequence'",
				Shards: []*apitypes.ShardProgressResponse{{Shard: "-", Status: waiting}},
			},
			{
				TableName: "orders", Keyspace: "commerce_sharded", ChangeType: "create", Status: state.Task.Running,
				DDL: "CREATE TABLE `orders` (`id` bigint NOT NULL, PRIMARY KEY (`id`))",
				Shards: []*apitypes.ShardProgressResponse{
					{Shard: "-80", Status: waiting},
					{Shard: "80-", Status: waiting},
				},
			},
			{
				TableName: "customers", Keyspace: "commerce_sharded", ChangeType: "alter", Status: state.Task.Running,
				DDL:        "ALTER TABLE `customers` ADD COLUMN `tier` varchar(32) NULL",
				RowsCopied: 3_000_000, RowsTotal: 20_000_000, PercentComplete: 15, ETASeconds: 9 * 3600,
				Shards: []*apitypes.ShardProgressResponse{
					{Shard: "-80", Status: state.Task.Running, RowsCopied: 1_500_000, RowsTotal: 10_000_000, ETASeconds: 9 * 3600},
					{Shard: "80-", Status: state.Task.Running, RowsCopied: 1_500_000, RowsTotal: 10_000_000, ETASeconds: 9 * 3600},
				},
			},
		},
	}
}

// The progress view leads with the table still copying, and the tables whose
// shards all wait for the shared cutover read as waiting for cutover below it
// rather than as applying ahead of it.
func TestWriteProgressLeadsWithTheCopyWhenOtherTablesWaitForTheSharedCutover(t *testing.T) {
	data := ParseProgressResponse(sharedCutoverProgress())
	byName := make(map[string]TableProgress, len(data.Tables))
	for _, tbl := range data.Tables {
		byName[tbl.TableName] = tbl
	}
	assert.Equal(t, state.Task.WaitingForCutover, byName["orders_seq"].Status)
	assert.Equal(t, state.Task.WaitingForCutover, byName["orders"].Status)
	assert.Equal(t, state.Task.Running, byName["customers"].Status, "a table still copying keeps its status")

	output := ansiEscape.ReplaceAllString(captureStdout(t, func() { WriteProgress(data) }), "")

	copying := strings.Index(output, "~ customers:")
	created := strings.Index(output, "+ orders:")
	sequence := strings.Index(output, "+ orders_seq:")
	require.NotEqual(t, -1, copying, "the copying table is listed:\n%s", output)
	require.NotEqual(t, -1, created, "the created table is listed:\n%s", output)
	require.NotEqual(t, -1, sequence, "the sequence table is listed:\n%s", output)
	assert.Less(t, copying, created, "the copy leads the tables waiting for cutover:\n%s", output)
	assert.Less(t, created, sequence, "the sharded keyspace leads the unsharded one:\n%s", output)
	assert.Less(t, strings.Index(output, "── commerce_sharded ──"), strings.Index(output, "── commerce ──"))

	assert.Contains(t, output, "+ orders: ")
	assert.Regexp(t, `\+ orders: \S+ Waiting for cutover`, output)
	assert.Regexp(t, `\+ orders_seq: \S+ Waiting for cutover`, output)
	assert.NotContains(t, output, "Applying...", "no table reads as applying while its shards wait")
}

// A table whose shard rows are only partly persisted keeps its running status
// in the progress view: its keyspace has reported a shard the table has not,
// and that shard may still be copying.
func TestParseProgressKeepsATableRunningWhileAShardOfItsKeyspaceHasNotReported(t *testing.T) {
	progress := sharedCutoverProgress()
	for _, tbl := range progress.Tables {
		if tbl.TableName == "orders" {
			tbl.Shards = tbl.Shards[:1]
		}
	}

	data := ParseProgressResponse(progress)
	byName := make(map[string]TableProgress, len(data.Tables))
	for _, tbl := range data.Tables {
		byName[tbl.TableName] = tbl
	}
	assert.Equal(t, state.Task.Running, byName["orders"].Status, "shard 80- of the keyspace has not reported for orders")
	assert.Equal(t, state.Task.WaitingForCutover, byName["orders_seq"].Status, "a keyspace's only shard has reported")
}
