package tern

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/storage"
)

// A control that targets one apply moves and counts only that apply's tasks,
// though the database's task history holds other applies' tables too.
func TestTasksOfApplyKeepsOnlyTheTargetApply(t *testing.T) {
	own1 := &storage.Task{ID: 1, ApplyID: 7, TableName: "orders"}
	other := &storage.Task{ID: 2, ApplyID: 3, TableName: "users"}
	own2 := &storage.Task{ID: 3, ApplyID: 7, TableName: "lines"}
	tasks := []*storage.Task{own1, other, own2}

	assert.Equal(t, []*storage.Task{own1, own2}, tasksOfApply(tasks, 7))
	assert.Equal(t, tasks, tasksOfApply(tasks, 0), "a control on no one apply counts every task")
}
