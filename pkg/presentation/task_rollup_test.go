package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
)

// One deploy runs several tables and holds them all for one cutover. A table
// whose shards have all finished copying reads as waiting for cutover while
// another table still copies, rather than as running beside it.
func TestShardedTableStatusReadsAFinishedCopyAsItsShards(t *testing.T) {
	waiting, copying, queued := state.Task.WaitingForCutover, state.Task.Running, state.Task.Pending
	cases := []struct {
		name           string
		tableStatus    string
		shards         []string
		expectedShards int
		want           string
	}{
		{"every shard waits for cutover", copying, []string{waiting, waiting}, 2, waiting},
		{"the engine's own readiness status", copying, []string{"ready_to_complete"}, 1, waiting},
		{"some shards waiting, the rest completed", copying, []string{state.Task.Completed, waiting}, 2, waiting},
		{"the least advanced shard leads", copying, []string{state.Task.CuttingOver, state.Task.Checksumming}, 2, state.Task.Checksumming},
		{"a shard still copying", copying, []string{waiting, copying}, 2, copying},
		{"a shard still queued", copying, []string{waiting, queued}, 2, copying},
		{"an expected shard has not reported", copying, []string{waiting, waiting}, 4, copying},
		{"the shard count is unknown", copying, []string{waiting, waiting}, 0, copying},
		{"every shard completed", copying, []string{state.Task.Completed, state.Task.Completed}, 2, copying},
		{"a failed shard", copying, []string{waiting, state.Task.Failed}, 2, copying},
		{"no shards listed", copying, nil, 2, copying},
		{"a table stored past running keeps its status", state.Task.Stopped, []string{waiting, waiting}, 2, state.Task.Stopped},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ShardedTableStatus(tc.tableStatus, tc.shards, tc.expectedShards))
		})
	}
}

// A table's expected shard count is the larger of the plan's count and the
// shards its keyspace's tables list between them, so a table whose own shard
// rows are only partly persisted is checked against every shard its keyspace
// has reported.
func TestKeyspaceShardsExpectsEveryShardItsKeyspaceListed(t *testing.T) {
	shards := KeyspaceShards{}
	shards.Add("commerce_sharded", "-80", "80-")
	shards.Add("commerce_sharded", "-80")
	shards.Add("commerce", "-")
	shards.Add("lookup")

	assert.Equal(t, 2, shards.ExpectedTableShards("commerce_sharded", 0))
	assert.Equal(t, 4, shards.ExpectedTableShards("commerce_sharded", 4), "the plan's larger count wins")
	assert.Equal(t, 1, shards.ExpectedTableShards("commerce", 0))
	assert.Equal(t, 0, shards.ExpectedTableShards("lookup", 0), "a keyspace with no shard rows has no known count")
}
