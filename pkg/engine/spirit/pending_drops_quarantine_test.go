package spirit

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

// Every MySQL copy lives in the server's pending drops database, so a request
// that names any other quarantine namespace is about a copy this engine never
// made, and it fails before the engine connects. A request that names no
// namespace comes from a caller that predates the field and names the copy by
// its table alone.
func TestMySQLQuarantineNamespaceIsThePendingDropsDatabase(t *testing.T) {
	eng := New(Config{})
	creds := &engine.Credentials{DSN: "tern:secret@tcp(127.0.0.1:1)/"}
	other := "_pending_drops_20261203140509123_refunds"

	_, err := eng.DropPendingDrop(t.Context(), &engine.DropPendingDropRequest{Credentials: creds, Database: "shop",
		SourceNamespace: "shop", QuarantineNamespace: other, Table: "refunds", DropID: "drop-3e9b0c7d21a4f586"})
	require.ErrorContains(t, err, "quarantine namespace "+other+" holds no MySQL copy")

	_, err = eng.RestorePendingDrop(t.Context(), &engine.RestorePendingDropRequest{Credentials: creds, Database: "shop",
		DropID: "drop-3e9b0c7d21a4f586", Tables: []string{"refunds"}, QuarantineNamespaces: []string{other}})
	require.ErrorContains(t, err, "quarantine namespace "+other+" holds no MySQL copy")

	// A check ignores the request's namespaces, so it goes on to connect.
	_, err = eng.RestorePendingDrop(t.Context(), &engine.RestorePendingDropRequest{Credentials: creds, Database: "shop",
		DropID: "drop-3e9b0c7d21a4f586", CheckOnly: true, Tables: []string{"refunds"}, QuarantineNamespaces: []string{other}})
	require.ErrorContains(t, err, "connect to database shop to restore pending drop")
	assert.NotContains(t, err.Error(), "holds no MySQL copy")

	_, err = eng.PrunePendingDropRecords(t.Context(), &engine.PrunePendingDropRecordsRequest{Credentials: creds, Database: "shop",
		Records: []engine.PendingDropRecord{{QuarantineNamespace: other, Table: "refunds", DropID: "drop-3e9b0c7d21a4f586"}}})
	require.ErrorContains(t, err, "quarantine namespace "+other+" holds no MySQL copy")
}
