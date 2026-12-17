package tern

import (
	"log/slog"
	"testing"
	"time"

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
	client := newResolveTestClient("examplesql", "examplesql://shop", nil)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task := tt.task
			client.recordTaskMovedCopies(slog.Default(), &task, tt.copies, tt.grouped)
			assert.Equal(t, tt.want, task.MovedCopies)
		})
	}
}

// Every path that records the engine's copies on a task, a stop's snapshot
// included, records each copy with its expiry, so the summary can say when
// the dropped table's rows go.
func TestRecordTaskMovedCopiesStampsTheExpiry(t *testing.T) {
	movedAt := time.Date(2026, 12, 13, 4, 5, 6, 0, time.UTC)
	copied := engine.MovedCopy{SourceNamespace: "app", SourceTable: "orders", QuarantineNamespace: "_pd", QuarantineTable: "20261213040506000_orders", DropID: "drop-1", QuarantinedAt: movedAt}
	client := newResolveTestClient("examplesql", "examplesql://shop", nil)
	client.config.Metadata = map[string]string{PendingDropsRetentionMetadataKey: "168h0m0s"}

	for _, grouped := range []bool{false, true} {
		task := storage.Task{Namespace: "app", TableName: "orders"}
		client.recordTaskMovedCopies(slog.Default(), &task, []engine.MovedCopy{copied}, grouped)
		if assert.Len(t, task.MovedCopies, 1, "grouped=%v", grouped) {
			assert.Equal(t, movedAt.Add(7*24*time.Hour), task.MovedCopies[0].ExpiresAt, "grouped=%v", grouped)
		}
	}
}

// A moved copy carries when its deployment may drop it, worked out from the
// deployment's retention, so the control plane can tell the PR when each copy
// expires. A copy whose name carries no time, and every copy of a deployment
// with no retention, carry no expiry. The engine's own copies are left as
// they were.
func TestWithExpiryStampsEachCopyFromTheRetention(t *testing.T) {
	movedAt := time.Date(2026, 12, 13, 4, 5, 6, 0, time.UTC)
	copies := []engine.MovedCopy{
		{SourceNamespace: "app", SourceTable: "orders", QuarantineTable: "20261213040506000_orders", DropID: "drop-1", QuarantinedAt: movedAt},
		{SourceNamespace: "app", SourceTable: "orders", QuarantineTable: "_orders_1", DropID: "drop-1"},
	}
	client := newResolveTestClient("examplesql", "examplesql://shop", nil)

	client.config.Metadata = map[string]string{PendingDropsRetentionMetadataKey: "72h0m0s"}
	got := client.withExpiry(copies)
	assert.Equal(t, movedAt.Add(72*time.Hour), got[0].ExpiresAt)
	assert.True(t, got[1].ExpiresAt.IsZero(), "a copy with no quarantine time has no expiry")
	assert.True(t, copies[0].ExpiresAt.IsZero(), "the engine's copies are not changed")

	client.config.Metadata = nil
	for _, c := range client.withExpiry(copies) {
		assert.True(t, c.ExpiresAt.IsZero(), "a deployment with no retention gives no expiry")
	}
	assert.Empty(t, client.withExpiry(nil))
}
