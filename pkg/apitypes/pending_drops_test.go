package apitypes

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A server sends a copy's source namespace under both its key and the key it
// had before it was named a namespace, so a CLI from before the rename still
// reads it, and a CLI reads either key, so it still reads an older server.
func TestPendingDropCopySourceNamespaceTravelsUnderBothKeys(t *testing.T) {
	encoded, err := json.Marshal(PendingDropCopy{Table: "20261208143022123_users", SourceNamespace: "shop", SourceTable: "users"})
	require.NoError(t, err)
	var keys map[string]any
	require.NoError(t, json.Unmarshal(encoded, &keys))
	assert.Equal(t, "shop", keys["source_namespace"])
	assert.Equal(t, "shop", keys["source_schema"])
	assert.Equal(t, "users", keys["source_table"])

	var fromOlderServer PendingDropCopy
	require.NoError(t, json.Unmarshal([]byte(`{"table":"20261208143022123_users","source_schema":"shop","source_table":"users","rows":3,"bytes":0}`), &fromOlderServer))
	assert.Equal(t, PendingDropCopy{Table: "20261208143022123_users", SourceNamespace: "shop", SourceTable: "users", Rows: 3}, fromOlderServer)

	var roundTrip PendingDropCopy
	require.NoError(t, json.Unmarshal(encoded, &roundTrip))
	assert.Equal(t, PendingDropCopy{Table: "20261208143022123_users", SourceNamespace: "shop", SourceTable: "users"}, roundTrip)
}
