package presentation

import (
	"slices"
	"strings"

	"vitess.io/vitess/go/vt/key"
	topodatapb "vitess.io/vitess/go/vt/proto/topodata"

	"github.com/block/schemabot/pkg/apitypes"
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

// ShardedTableRow is one table a surface lists, as ShardedTableStatuses reads
// it.
type ShardedTableRow struct {
	// Scope names the keyspace the table runs in, qualified by whatever else
	// on the surface tells two keyspaces of the same name apart, such as the
	// deployment and target or the apply operation.
	Scope string
	// Status is the table's stored status, as the surface normalizes it.
	Status string
	// ShardNames and ShardStatuses are the name and status of each shard the
	// table lists, in the same order.
	ShardNames    []string
	ShardStatuses []string
	// PlannedShards is how many shards the plan put the table on, or 0 when
	// the plan recorded no count.
	PlannedShards int
}

// ProgressTableRow is a progress response's table as ShardedTableStatuses
// reads it, scoped by its deployment, target and keyspace. status is the
// table's stored status as the surface normalizes it. The CLI and the PR
// comment built from a progress response both read their tables through it,
// so they scope a keyspace the same way.
func ProgressTableRow(tbl *apitypes.TableProgressResponse, status string) ShardedTableRow {
	row := ShardedTableRow{
		Scope:         tbl.Deployment + "\x00" + tbl.Target + "\x00" + tbl.Keyspace,
		Status:        status,
		ShardNames:    make([]string, len(tbl.Shards)),
		ShardStatuses: make([]string, len(tbl.Shards)),
		PlannedShards: int(tbl.PlannedShards),
	}
	for i, sh := range tbl.Shards {
		row.ShardNames[i], row.ShardStatuses[i] = sh.Shard, sh.Status
	}
	return row
}

// ShardedTableStatuses is the status each table is shown in, in the order
// given.
//
// A table's stored status follows its apply until the engine names a later
// phase for that table. When one deploy runs several tables and holds them
// all for one cutover, a table whose shards have all finished copying is
// still stored as running while another table copies. Shown that way, it
// reads, sorts and counts as active work and buries the copy that is actually
// running. So a table stored as running, whose every shard has reported a
// state past its copy, reads as the least advanced of those states. Every
// other table keeps its stored status. The stored status itself is left
// alone: control requests read it, and they must act on the deploy's own
// state.
//
// "Every shard" has to be known rather than taken from the shards the table
// happens to list, since its shard rows are persisted one at a time and a
// shard that has not reported may still be copying. The count is the plan's,
// when the plan recorded one. Otherwise it is the shards the keyspace's
// tables list between them, but only when their key ranges, put end to end,
// cover the keyspace's whole key range, so no shard of the keyspace is
// missing from them. When neither holds, the count is unknown and the table
// keeps its stored status.
func ShardedTableStatuses(rows []ShardedTableRow) []string {
	listed := make(map[string]map[string]bool)
	for _, row := range rows {
		for _, shard := range row.ShardNames {
			if listed[row.Scope] == nil {
				listed[row.Scope] = make(map[string]bool)
			}
			listed[row.Scope][shard] = true
		}
	}
	statuses := make([]string, len(rows))
	for i, row := range rows {
		statuses[i] = shardedTableStatus(row.Status, row.ShardStatuses, expectedTableShards(listed[row.Scope], row.PlannedShards))
	}
	return statuses
}

// expectedTableShards is how many shards a table is known to run on, given
// the shards its keyspace's tables list between them and the plan's count
// for it, or 0 when the count is unknown (see ShardedTableStatuses).
func expectedTableShards(keyspaceShards map[string]bool, plannedShards int) int {
	if plannedShards > 0 {
		return max(plannedShards, len(keyspaceShards))
	}
	if coversWholeKeyRange(keyspaceShards) {
		return len(keyspaceShards)
	}
	return 0
}

// unshardedShardName is the name Vitess gives the one shard of an unsharded
// keyspace when it does not name it "-".
const unshardedShardName = "0"

// coversWholeKeyRange reports whether the shards' key ranges, put end to
// end, cover the keyspace's whole key range. A shard name is its key range,
// start and end in hex around a dash, as Vitess names shards; "-" is the one
// shard of a keyspace with a single shard, and so is a lone shard named "0",
// which Vitess reads as no key range at all. A set with any other name that
// is not a key range, a gap, or an overlap does not cover it, so the shard
// count stays unknown.
func coversWholeKeyRange(shards map[string]bool) bool {
	if len(shards) == 1 && shards[unshardedShardName] {
		return true
	}
	ranges := make([]*topodatapb.KeyRange, 0, len(shards))
	for name := range shards {
		start, end, ok := strings.Cut(name, "-")
		if !ok {
			return false
		}
		keyRange, err := key.ParseKeyRangeParts(start, end)
		if err != nil {
			return false
		}
		ranges = append(ranges, keyRange)
	}
	if len(ranges) == 0 {
		return false
	}
	slices.SortFunc(ranges, key.KeyRangeStartCompare)
	covered := ranges[0]
	if !key.KeyRangeStartEqual(covered, key.NewCompleteKeyRange()) {
		return false
	}
	for _, next := range ranges[1:] {
		merged, ok := key.KeyRangeAdd(covered, next)
		if !ok {
			return false
		}
		covered = merged
	}
	return key.KeyRangeIsComplete(covered)
}

// shardedTableStatus is the status one table is shown in, given its stored
// status, the status of each shard it lists, and how many shards it is known
// to run on (0 when unknown). See ShardedTableStatuses.
func shardedTableStatus(tableStatus string, shardStatuses []string, expectedShards int) string {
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

// pastCopy reports whether a part's status says its row copy has finished:
// it is in a later phase, or it has completed.
func pastCopy(status string) bool {
	normalized := state.NormalizeTaskStatus(status)
	return slices.Contains(pastCopyPhases, normalized) || normalized == state.Task.Completed
}
