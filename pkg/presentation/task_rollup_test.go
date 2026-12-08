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
		name          string
		tableStatus   string
		shards        []string
		plannedShards int
		want          string
	}{
		{"every shard waits for cutover", copying, []string{waiting, waiting}, 2, waiting},
		{"the engine's own readiness status", copying, []string{"ready_to_complete"}, 0, waiting},
		{"some shards waiting, the rest completed", copying, []string{state.Task.Completed, waiting}, 2, waiting},
		{"the least advanced shard leads", copying, []string{state.Task.CuttingOver, state.Task.Checksumming}, 2, state.Task.Checksumming},
		{"a shard still copying", copying, []string{waiting, copying}, 2, copying},
		{"a shard still queued", copying, []string{waiting, queued}, 2, copying},
		{"a planned shard has not reported", copying, []string{waiting, waiting}, 4, copying},
		{"every shard completed", copying, []string{state.Task.Completed, state.Task.Completed}, 2, copying},
		{"a failed shard", copying, []string{waiting, state.Task.Failed}, 2, copying},
		{"no shards listed", copying, nil, 0, copying},
		{"a table stored past running keeps its status", state.Task.Stopped, []string{waiting, waiting}, 2, state.Task.Stopped},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ShardedTableStatus(tc.tableStatus, tc.shards, tc.plannedShards))
		})
	}
}
