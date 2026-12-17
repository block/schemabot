//go:build integration

package spirit

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

// A restore whose caller names no schemas covers the schemas the target
// serves: the one its DSN is bound to, or else every schema its session can
// see that a schema pull reads, so the server's own schemas and SchemaBot's
// are never restored into.
func TestServedSchemas(t *testing.T) {
	_, db := setupTestMySQL(t)
	for _, name := range []string{"shop_eu", "_shop_internal"} {
		_, err := db.ExecContext(t.Context(), "CREATE DATABASE IF NOT EXISTS `"+name+"`")
		require.NoError(t, err)
		t.Cleanup(func() {
			if _, err := db.ExecContext(t.Context(), "DROP DATABASE IF EXISTS `"+name+"`"); err != nil {
				t.Logf("drop database %s: %v", name, err)
			}
		})
	}

	bound, err := mysqlServer{}.ServedSchemas(t.Context(), db, &engine.Credentials{DSN: "tern@tcp(127.0.0.1:3306)/shop_eu"})
	require.NoError(t, err)
	assert.Equal(t, []string{"shop_eu"}, bound)

	served, err := mysqlServer{}.ServedSchemas(t.Context(), db, &engine.Credentials{DSN: "tern@tcp(127.0.0.1:3306)/"})
	require.NoError(t, err)
	assert.Contains(t, served, "shop_eu")
	assert.Contains(t, served, testDatabase)
	for _, reserved := range []string{"mysql", "information_schema", "performance_schema", "sys", "_shop_internal"} {
		assert.NotContains(t, served, reserved)
	}
}
