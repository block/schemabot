package tern

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/storage"
)

// A grouped drive runs several DROPs in one engine call, so each task takes
// only the copies of its own table, spelled exactly as the task spells it. When copies of one table name come from
// more than one schema, the task's namespace picks its own, and a task whose
// namespace matches none of them records nothing rather than another
// schema's copy. A sequential drive runs one statement, so its task takes
// every copy, and a poll that reports none leaves the recorded copies alone.
func TestRecordTaskMovedCopies(t *testing.T) {
	ordersApp := engine.MovedCopy{SourceNamespace: "app", SourceTable: "orders", QuarantineNamespace: "_pd", QuarantineTable: "_orders_1", DropID: "drop_app"}
	ordersBilling := engine.MovedCopy{SourceNamespace: "billing", SourceTable: "orders", QuarantineNamespace: "_pd", QuarantineTable: "_orders_2", DropID: "drop_billing"}
	users := engine.MovedCopy{SourceNamespace: "app", SourceTable: "users", QuarantineNamespace: "_pd", QuarantineTable: "_users_1", DropID: "drop_users"}
	ordersUpper := engine.MovedCopy{SourceNamespace: "app", SourceTable: "Orders", QuarantineNamespace: "_pd", QuarantineTable: "_Orders_1", DropID: "drop_upper"}
	recorded := engine.MovedCopy{SourceNamespace: "app", SourceTable: "orders", QuarantineNamespace: "_pd", QuarantineTable: "_orders_0"}

	tests := []struct {
		name    string
		task    storage.Task
		copies  []engine.MovedCopy
		grouped bool
		want    []engine.MovedCopy
	}{
		{name: "grouped task takes its own table's copies", task: storage.Task{Namespace: "app", TableName: "users"}, copies: []engine.MovedCopy{ordersApp, users}, grouped: true, want: []engine.MovedCopy{users}},
		{name: "tables whose names differ only in case keep their own copies", task: storage.Task{Namespace: "app", TableName: "orders"}, copies: []engine.MovedCopy{ordersApp, ordersUpper}, grouped: true, want: []engine.MovedCopy{ordersApp}},
		{name: "the other spelling takes its own copy", task: storage.Task{Namespace: "app", TableName: "Orders"}, copies: []engine.MovedCopy{ordersApp, ordersUpper}, grouped: true, want: []engine.MovedCopy{ordersUpper}},
		{name: "namespace picks between schemas", task: storage.Task{Namespace: "billing", TableName: "orders"}, copies: []engine.MovedCopy{ordersApp, ordersBilling}, grouped: true, want: []engine.MovedCopy{ordersBilling}},
		{name: "no copy from the task's namespace records none", task: storage.Task{Namespace: "other", TableName: "orders", MovedCopies: []engine.MovedCopy{recorded}}, copies: []engine.MovedCopy{ordersApp, ordersBilling}, grouped: true, want: []engine.MovedCopy{recorded}},
		{name: "grouped task with no copy of its table keeps what it has", task: storage.Task{Namespace: "app", TableName: "orders", MovedCopies: []engine.MovedCopy{recorded}}, copies: []engine.MovedCopy{users}, grouped: true, want: []engine.MovedCopy{recorded}},
		{name: "sequential task takes every copy", task: storage.Task{Namespace: "app", TableName: "orders"}, copies: []engine.MovedCopy{ordersApp, ordersBilling}, want: []engine.MovedCopy{ordersApp, ordersBilling}},
		{name: "a poll with no copies keeps the recorded ones", task: storage.Task{Namespace: "app", TableName: "orders", MovedCopies: []engine.MovedCopy{recorded}}, want: []engine.MovedCopy{recorded}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task := tt.task
			recordTaskMovedCopies(slog.Default(), &task, tt.copies, tt.grouped)
			assert.Equal(t, tt.want, task.MovedCopies)
		})
	}
}
