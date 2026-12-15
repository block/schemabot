package webhook

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// An apply that dropped orders on two targets and sessions on one lists each
// drop once: orders with the earlier of its two expiries and a count of its
// copies, sessions as its one copy reported it. A task that moved nothing
// adds nothing.
func TestQuarantinedTablesListsEachDropOnce(t *testing.T) {
	early := time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)
	late := early.Add(48 * time.Hour)
	tasks := []*storage.Task{
		{MovedCopies: []engine.MovedCopy{{SourceNamespace: "shop", SourceTable: "orders", QuarantineTable: "20261215090000000_orders", DropID: "drop-orders", ExpiresAt: late}}},
		{TableName: "users"},
		{MovedCopies: []engine.MovedCopy{{SourceNamespace: "shop", SourceTable: "orders", QuarantineTable: "20261215090100000_orders", DropID: "drop-orders", ExpiresAt: early}}},
		{MovedCopies: []engine.MovedCopy{{SourceNamespace: "shop", SourceTable: "sessions", QuarantineTable: "20261215090000000_sessions", DropID: "drop-sessions"}}},
	}
	assert.Equal(t, []templates.QuarantinedTable{
		{Namespace: "shop", Table: "orders", DropID: "drop-orders", ExpiresAt: early, Copies: 2},
		{Namespace: "shop", Table: "sessions", DropID: "drop-sessions", Copies: 1},
	}, quarantinedTables(tasks))
	assert.Empty(t, quarantinedTables([]*storage.Task{{TableName: "users"}}))
}
