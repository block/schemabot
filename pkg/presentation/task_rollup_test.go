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
			assert.Equal(t, tc.want, shardedTableStatus(tc.tableStatus, tc.shards, tc.expectedShards))
		})
	}
}

// A table reads as its shards only when every shard it runs on is known to
// have reported: by the plan's count, or by its keyspace's listed shards
// covering the keyspace's whole key range. A shard no table has reported
// leaves a gap in that range, so the table keeps its stored status.
func TestShardedTableStatusesNeedEveryShardOfTheKeyspace(t *testing.T) {
	waiting, copying := state.Task.WaitingForCutover, state.Task.Running
	row := func(scope string, planned int, shards ...string) ShardedTableRow {
		r := ShardedTableRow{Scope: scope, Status: copying, PlannedShards: planned}
		for _, shard := range shards {
			r.ShardNames = append(r.ShardNames, shard)
			r.ShardStatuses = append(r.ShardStatuses, waiting)
		}
		return r
	}
	cases := []struct {
		name string
		rows []ShardedTableRow
		want []string
	}{
		{"the shards cover the key range", []ShardedTableRow{row("ks", 0, "-80", "80-")}, []string{waiting}},
		{"a keyspace with one shard", []ShardedTableRow{row("ks", 0, "-")}, []string{waiting}},
		{"finer shards cover the key range", []ShardedTableRow{row("ks", 0, "c0-", "-40", "80-c0", "40-80")}, []string{waiting}},
		{"a shard no table has reported", []ShardedTableRow{row("ks", 0, "-80")}, []string{copying}},
		{"a shard in the middle missing", []ShardedTableRow{row("ks", 0, "-40", "80-")}, []string{copying}},
		{"overlapping shards", []ShardedTableRow{row("ks", 0, "-80", "40-")}, []string{copying}},
		{"an unsharded keyspace's shard named 0", []ShardedTableRow{row("ks", 0, "0")}, []string{waiting}},
		{"a shard named 0 beside another", []ShardedTableRow{row("ks", 0, "0", "1")}, []string{copying}},
		{"a shard name that is not a key range", []ShardedTableRow{row("ks", 0, "main")}, []string{copying}},
		{"the plan counts more shards than reported", []ShardedTableRow{row("ks", 4, "-80", "80-")}, []string{copying}},
		{"the plan's count, without key ranges", []ShardedTableRow{row("ks", 2, "a", "b")}, []string{waiting}},
		{
			"a table that lists fewer shards than its keyspace",
			[]ShardedTableRow{row("ks", 0, "-80"), row("ks", 0, "-80", "80-")},
			[]string{copying, waiting},
		},
		{
			"keyspaces scoped apart",
			[]ShardedTableRow{row("a/ks", 0, "-80"), row("b/ks", 0, "80-")},
			[]string{copying, copying},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ShardedTableStatuses(tc.rows))
		})
	}
}
