package storage

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
)

// A stop or cancel reports how many tables it acts on and how many it leaves
// alone because they already finished. A table counts once however many tasks
// it carries: the steps of a staged change on one table, or one task per shard.
func TestControlTableCountsCountTables(t *testing.T) {
	task := func(id int64, namespace, table, taskState string) *Task {
		return &Task{ID: id, Namespace: namespace, TableName: table, State: taskState}
	}
	cases := map[string]struct {
		tasks       []*Task
		wantActive  int64
		wantSkipped int64
	}{
		"staged change on one table with one step done": {
			tasks: []*Task{
				task(1, "public", "users", state.Task.Completed),
				task(2, "public", "users", state.Task.FailedRetryable),
				task(3, "public", "users", state.Task.Pending),
				task(4, "public", "users", state.Task.Pending),
			},
			wantActive: 1,
		},
		"one table done and one still running": {
			tasks: []*Task{
				task(1, "app", "orders", state.Task.Completed),
				task(2, "app", "customers", state.Task.Running),
			},
			wantActive:  1,
			wantSkipped: 1,
		},
		"one table across shards": {
			tasks: []*Task{
				task(1, "commerce", "orders", state.Task.Running),
				task(2, "commerce", "orders", state.Task.Completed),
			},
			wantActive: 1,
		},
		"same table name in two namespaces": {
			tasks: []*Task{
				task(1, "billing", "accounts", state.Task.Running),
				task(2, "identity", "accounts", state.Task.Running),
			},
			wantActive: 2,
		},
		"tasks that name no table count one each": {
			tasks: []*Task{
				task(1, "app", "", state.Task.Running),
				task(2, "app", "", state.Task.Completed),
			},
			wantActive:  1,
			wantSkipped: 1,
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			active, skipped := ControlTableCounts(tc.tasks)
			assert.Equal(t, tc.wantActive, active, "tables acted on")
			assert.Equal(t, tc.wantSkipped, skipped, "tables already finished")
		})
	}
}
