package storage

import (
	"fmt"
	"strconv"

	"github.com/block/schemabot/pkg/state"
)

// ControlTableCounts counts the tables a stop or cancel acts on and the tables
// it leaves alone because they already finished. It counts tables, not tasks:
// one table can carry several tasks, such as the steps of a staged change or
// one task per shard, and the operator reads the count as tables. A table is
// one table on one rollout member, as the CLI's apply log reads it, so the same
// table on two targets counts twice. Every surface that reports a stop or
// cancel counts with it, so the PR comment, the CLI and the apply log state the
// same numbers. A table is acted on while any of its tasks is still active.
// ops are the apply operations the tasks belong to.
func ControlTableCounts(tasks []*Task, ops []*ApplyOperation) (int64, int64) {
	members := OperationMembers(ops)
	steps := make([]TableStep, 0, len(tasks))
	for _, task := range tasks {
		steps = append(steps, NewTableStep(task, members))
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

// OperationMembers maps each apply operation to the rollout member it runs on:
// its deployment and target. The shards of one table run as separate
// operations on the same member, so they share a member and count once.
func OperationMembers(ops []*ApplyOperation) map[int64]string {
	members := make(map[int64]string, len(ops))
	for _, op := range ops {
		members[op.ID] = fmt.Sprintf("%q/%q", op.Deployment, op.Target)
	}
	return members
}

// NewTableStep reads one task as a step of the control counts. A task with no
// apply operation belongs to the apply's only member.
func NewTableStep(task *Task, members map[int64]string) TableStep {
	step := TableStep{
		Namespace: task.Namespace,
		Table:     task.TableName,
		ID:        strconv.FormatInt(task.ID, 10),
		Terminal:  state.IsTerminalTaskState(task.State),
	}
	if task.ApplyOperationID != nil {
		step.Member = members[*task.ApplyOperationID]
	}
	return step
}

// TableStep is one task of an apply, as the control counts read it. Member is
// the rollout member that runs it (see OperationMembers), empty when the apply
// has one. ID tells apart tasks that name no table, each of which covers
// several tables at once and counts as one.
type TableStep struct {
	Member, Namespace, Table, ID string
	Resumable, Terminal          bool
}

// TableSteps is what the steps of one table add up to.
type TableSteps struct{ Resumable, AllTerminal bool }

// GroupTableSteps groups steps by member, namespace and table, in first-seen
// order.
// It is the one grouping every control count uses.
func GroupTableSteps(steps []TableStep) []TableSteps {
	type tableKey struct{ member, namespace, table, id string }
	index := make(map[tableKey]int)
	var tables []TableSteps
	for _, step := range steps {
		key := tableKey{member: step.Member, namespace: step.Namespace, table: step.Table}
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
