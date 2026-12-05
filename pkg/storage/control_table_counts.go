package storage

import "github.com/block/schemabot/pkg/state"

// ControlTableCounts counts the tables a stop or cancel acts on and the tables
// it leaves alone because they already finished. It counts tables, not tasks:
// one table can carry several tasks, such as the steps of a staged change or
// one task per shard, and the operator reads the count as tables. Every surface that reports a
// stop or cancel counts with it, so the PR comment, the CLI and the apply log
// state the same numbers. A table is
// acted on while any of its tasks is still active. A task that names no table
// covers several tables at once and counts as one.
func ControlTableCounts(tasks []*Task) (int64, int64) {
	type tableKey struct {
		namespace string
		table     string
		taskID    int64
	}
	active := make(map[tableKey]bool)
	for _, task := range tasks {
		key := tableKey{namespace: task.Namespace, table: task.TableName}
		if task.TableName == "" {
			key.taskID = task.ID
		}
		active[key] = active[key] || !state.IsTerminalTaskState(task.State)
	}
	var stoppedCount int64
	var skippedCount int64
	for _, isActive := range active {
		if isActive {
			stoppedCount++
			continue
		}
		skippedCount++
	}
	return stoppedCount, skippedCount
}
