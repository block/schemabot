package spirit

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/pendingdrops"
)

// The apply log line for a quarantined table names the drop identifier a
// restore takes, and still names the copy when the log recorded no
// identifier.
func TestQuarantinedLogLine(t *testing.T) {
	table := pendingdrops.QuarantinedTable{
		SchemaName: "shop", TableName: "users",
		QuarantineSchema: pendingdrops.Database, QuarantineTable: "20261208143022123_users",
	}
	assert.Equal(t, "table `shop`.`users` quarantined as `_pending_drops`.`20261208143022123_users`. It is recoverable until the pending drops retention period expires",
		quarantinedLogLine(table))

	table.DropID = "drop-3e9b0c7d21a4f586"
	assert.Equal(t, "table `shop`.`users` quarantined as `_pending_drops`.`20261208143022123_users` (drop-3e9b0c7d21a4f586). It is recoverable until the pending drops retention period expires",
		quarantinedLogLine(table))
}
