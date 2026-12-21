package pendingdrops

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A record without an apply identifier could never be read back by the apply
// that made it, so it is refused before the target is touched.
func TestRecordQuarantinesRequiresAnApplyIdentifier(t *testing.T) {
	moved := []QuarantinedTable{{SchemaName: "app", TableName: "orders", QuarantineSchema: Database, QuarantineTable: TableName("app", "orders", time.Now())}}
	_, err := RecordQuarantines(t.Context(), nil, slog.Default(), "", moved, time.Now())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "apply identifier is required")
}

// A record without a drop identifier names a copy no one can restore by ID,
// so it is refused before the target is touched.
func TestRecordQuarantinesRequiresADropIdentifier(t *testing.T) {
	moved := []QuarantinedTable{{SchemaName: "app", TableName: "orders", QuarantineSchema: Database, QuarantineTable: TableName("app", "orders", time.Now())}}
	_, err := RecordQuarantines(t.Context(), nil, slog.Default(), "apply-a", moved, time.Now())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "drop identifier is required")
	assert.Contains(t, err.Error(), "app.orders")
}
