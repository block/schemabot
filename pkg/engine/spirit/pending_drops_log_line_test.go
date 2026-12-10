package spirit

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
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
	assert.Equal(t, "table `shop`.`users` quarantined as `_pending_drops`.`20261208143022123_users`; recoverable until the pending drops retention period expires",
		quarantinedLogLine(table))

	table.DropID = "drop-3e9b0c7d21a4f586"
	assert.Equal(t, "table `shop`.`users` quarantined as `_pending_drops`.`20261208143022123_users` (drop-3e9b0c7d21a4f586); recoverable until the pending drops retention period expires",
		quarantinedLogLine(table))
}

// Every target of one apply derives the same drop ID for a table, whatever its
// physical schema is called and whichever apply the target drives it under:
// the ID comes from the apply as the control plane names it and the schema
// repository's name for the schema.
func TestDropIdentityAgreesAcrossTargets(t *testing.T) {
	want := engine.PendingDropID("apply-control", "bikeshare", "orders")

	bundled := dropIdentity{applyIdentifier: "apply-control"}
	assert.Equal(t, want, bundled.dropID("bikeshare", "orders"), "a server that admits the apply derives from its own apply")

	eu := dropIdentity{
		applyIdentifier:       "apply-eu",
		originApplyIdentifier: "apply-control",
		canonicalSchemas:      map[string]string{"bikeshare_eu_qa": "bikeshare"},
	}
	us := dropIdentity{
		applyIdentifier:       "apply-us",
		originApplyIdentifier: "apply-control",
		canonicalSchemas:      map[string]string{"bikeshare_us_qa": "bikeshare"},
	}
	assert.Equal(t, want, eu.dropID("bikeshare_eu_qa", "orders"))
	assert.Equal(t, want, us.dropID("bikeshare_us_qa", "orders"))
}
