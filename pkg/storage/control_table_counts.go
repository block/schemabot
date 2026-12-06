package storage

import (
	"strconv"

	"github.com/block/schemabot/pkg/state"
)

// ControlTableCounts counts the tables a stop or cancel acts on and the tables
// it leaves alone because they already finished. It counts tables, not tasks:
// one table can carry several tasks, such as the steps of a staged change or
// one task per shard, and the operator reads the count as tables. Every surface
// that reports a stop or cancel counts with it, so the PR comment, the CLI and
// the apply log state the same numbers. A table is acted on while any of its
// tasks is still active.
func ControlTableCounts(tasks []*Task) (int64, int64) {
	steps := make([]TableStep, 0, len(tasks))
	for _, task := range tasks {
		steps = append(steps, TableStep{
			Namespace: task.Namespace,
			Table:     task.TableName,
			ID:        strconv.FormatInt(task.ID, 10),
			Terminal:  state.IsTerminalTaskState(task.State),
		})
	}
	var stoppedCount, skippedCount int64
	for _, table := range GroupTableSteps(steps) {
		if table.AllTerminal {
			skippedCount++
		} else {
			stoppedCount++
		}
	}
	return stoppedCount, skippedCount
}

// TableStep is one task of an apply, as the control counts read it. ID tells
// apart tasks that name no table, each of which covers several tables at once
// and counts as one.
type TableStep struct {
	Namespace, Table, ID string
	Resumable, Terminal  bool
}

// TableSteps is what the steps of one table add up to.
type TableSteps struct{ Resumable, AllTerminal bool }

// GroupTableSteps groups steps by namespace and table, in first-seen order.
// It is the one grouping every control count uses.
func GroupTableSteps(steps []TableStep) []TableSteps {
	type tableKey struct{ namespace, table, id string }
	index := make(map[tableKey]int)
	var tables []TableSteps
	for _, step := range steps {
		key := tableKey{namespace: step.Namespace, table: step.Table}
		if step.Table == "" {
			key.id = step.ID
		}
		i, ok := index[key]
		if !ok {
			i = len(tables)
			index[key] = i
			tables = append(tables, TableSteps{AllTerminal: true})
		}
		tables[i].Resumable = tables[i].Resumable || step.Resumable
		tables[i].AllTerminal = tables[i].AllTerminal && step.Terminal
	}
	return tables
}
