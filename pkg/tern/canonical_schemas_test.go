package tern

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/storage"
)

// A target whose schema overrides name its physical schemas differently from
// the schema repository tells the engine the repository's name for each, so
// the drop IDs it derives agree with every other target of the apply. The
// caller's request is left as it was.
func TestApplyRequestNamesTheRepositorysSchemas(t *testing.T) {
	overridden := &LocalClient{config: LocalConfig{SchemaOverrides: map[string]string{"bikeshare": "bikeshare_eu_qa"}}}
	req := &engine.ApplyRequest{ApplyIdentifier: "apply-eu"}
	named, err := overridden.applyRequestWithCanonicalSchemas(req)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"bikeshare_eu_qa": "bikeshare"}, named.CanonicalSchemas)
	assert.Equal(t, "apply-eu", named.ApplyIdentifier)
	assert.Nil(t, req.CanonicalSchemas, "the caller's request is not written through")

	plain := &LocalClient{}
	unchanged, err := plain.applyRequestWithCanonicalSchemas(req)
	require.NoError(t, err)
	assert.Same(t, req, unchanged, "a target without overrides passes the request through")
}

// A MySQL target whose DSN names its database runs the request's namespace in
// that database, so two targets that bind orders_eu and orders_us for the
// repository's orders schema both name it orders, and derive one drop ID.
func TestApplyRequestNamesTheRepositorysSchemaForADatabaseBoundDSN(t *testing.T) {
	req := &engine.ApplyRequest{ApplyIdentifier: "apply-orders", Changes: []engine.SchemaChange{{Namespace: "orders"}}}
	for _, database := range []string{"orders_eu", "orders_us"} {
		bound := &LocalClient{logger: slog.Default(), config: LocalConfig{Type: storage.DatabaseTypeMySQL, TargetDSN: "root@tcp(127.0.0.1:3306)/" + database}}
		named, err := bound.applyRequestWithCanonicalSchemas(req)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{database: "orders"}, named.CanonicalSchemas, database)
	}

	same := &LocalClient{logger: slog.Default(), config: LocalConfig{Type: storage.DatabaseTypeMySQL, TargetDSN: "root@tcp(127.0.0.1:3306)/orders"}}
	unchanged, err := same.applyRequestWithCanonicalSchemas(req)
	require.NoError(t, err)
	assert.Same(t, req, unchanged, "a DSN that names the repository's schema passes the request through")

	spanning := &engine.ApplyRequest{Changes: []engine.SchemaChange{{Namespace: "orders"}, {Namespace: "billing"}}}
	_, err = same.applyRequestWithCanonicalSchemas(spanning)
	require.ErrorContains(t, err, `the changes span namespaces "orders" and "billing"`)
}
