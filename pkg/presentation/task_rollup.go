package presentation

import (
	"slices"

	"github.com/block/schemabot/pkg/state"
)

// inFlightRollupOrder is every task state between queued and complete, the
// least finished first: copying, then the phases in the order a target passes
// through them, then a revert still undoing the change, a revert window that
// is not final yet, and a revert that has finished.
var inFlightRollupOrder = []string{
	state.Task.Running,
	state.Task.WaitingForDeploy,
	state.Task.Recovering,
	state.Task.CatchingUp,
	state.Task.Checksumming,
	state.Task.PostChecksum,
	state.Task.WaitingForCutover,
	state.Task.CuttingOver,
	state.Task.Reverting,
	state.Task.RevertWindow,
	state.Task.Reverted,
}

// RollupTaskStatus is a table's status across the targets that run it, given
// the table's status on each of them: a failure or halt first (in the order of
// state.HaltedTaskStates), then the least finished state any target is in, so
// the table never reads further along than its slowest target, then queued,
// then complete. A table no target reports reads as complete.
func RollupTaskStatus(statuses []string) string {
	normalized := make([]string, len(statuses))
	for i, s := range statuses {
		normalized[i] = state.NormalizeTaskStatus(s)
	}
	for _, halting := range state.HaltedTaskStates() {
		if slices.Contains(normalized, halting) {
			return halting
		}
	}
	for _, phase := range inFlightRollupOrder {
		if slices.Contains(normalized, phase) {
			return phase
		}
	}
	if slices.Contains(normalized, state.Task.Pending) {
		return state.Task.Pending
	}
	return state.Task.Completed
}

// pastCopyPhases are the in-flight states a part reaches once its row copy
// has finished.
var pastCopyPhases = []string{
	state.Task.CatchingUp,
	state.Task.Checksumming,
	state.Task.PostChecksum,
	state.Task.WaitingForCutover,
	state.Task.CuttingOver,
}

// ShardedTableStatus is the status a sharded table is shown in, given its
// stored status, the status of each shard it lists, and how many shards it is
// expected to run on (ExpectedTableShards). Zero expected shards means the
// count is unknown, and the table keeps its stored status.
//
// A table's stored status follows its apply until the engine names a later
// phase for that table. When one deploy runs several tables and holds them
// all for one cutover, a table whose shards have all finished copying is
// still stored as running while another table copies. Shown that way, it
// reads, sorts and counts as active work and buries the copy that is actually
// running. So when the table is stored as running and every shard it runs on
// has reported a state past its copy, the table reads as the least advanced
// of those states. The stored status is left alone: control requests read
// it, and they must act on the deploy's own state.
func ShardedTableStatus(tableStatus string, shardStatuses []string, expectedShards int) string {
	if !state.IsState(state.NormalizeTaskStatus(tableStatus), state.Task.Running) {
		return tableStatus
	}
	if expectedShards == 0 || len(shardStatuses) < expectedShards {
		// Without a known shard count, or with a shard that has not reported,
		// a shard may still be copying.
		return tableStatus
	}
	for _, s := range shardStatuses {
		if !pastCopy(s) {
			return tableStatus
		}
	}
	rolled := RollupTaskStatus(shardStatuses)
	if !slices.Contains(pastCopyPhases, rolled) {
		// Every shard has completed. The table is still stored as running
		// because the deploy has not ended, so it keeps that status.
		return tableStatus
	}
	return rolled
}

// KeyspaceShards collects the shards each keyspace's tables list, so a table
// can be checked against every shard its keyspace has reported. A deploy that
// changes several tables in a keyspace runs each change on every shard of
// that keyspace, and its shard rows are persisted one at a time, so a table
// can list fewer shards than another table in the same keyspace.
type KeyspaceShards map[string]map[string]bool

// Add records the shards one table of the keyspace lists.
func (k KeyspaceShards) Add(keyspace string, shards ...string) {
	if len(shards) == 0 {
		return
	}
	seen := k[keyspace]
	if seen == nil {
		seen = make(map[string]bool, len(shards))
		k[keyspace] = seen
	}
	for _, shard := range shards {
		seen[shard] = true
	}
}

// ExpectedTableShards is how many shards a table of the keyspace is expected
// to run on: the plan's count for the table, or the number of distinct shards
// the keyspace's tables list between them when that is larger. Zero means
// neither is known.
func (k KeyspaceShards) ExpectedTableShards(keyspace string, plannedShards int) int {
	return max(plannedShards, len(k[keyspace]))
}

// pastCopy reports whether a part's status says its row copy has finished:
// it is in a later phase, or it has completed.
func pastCopy(status string) bool {
	normalized := state.NormalizeTaskStatus(status)
	return slices.Contains(pastCopyPhases, normalized) || normalized == state.Task.Completed
}
