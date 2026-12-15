package sqlstore

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
)

// A recorded copy is the moved one when its quarantine schema and table both
// match. Two copies that keep one table name in different quarantine schemas
// are different copies, and a copy recorded without its schema is compared by
// its table alone.
func TestRecordsAnotherCopy(t *testing.T) {
	moved := engine.MovedCopy{QuarantineSchema: "quarantine_a", QuarantineTable: "orders"}
	assert.False(t, recordsAnotherCopy("quarantine_a", "orders", moved))
	assert.False(t, recordsAnotherCopy("", "orders", moved), "a copy recorded without its schema matches by table")
	assert.True(t, recordsAnotherCopy("quarantine_b", "orders", moved), "the same table in another schema is another copy")
	assert.True(t, recordsAnotherCopy("quarantine_a", "refunds", moved))
}
