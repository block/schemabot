//go:build integration

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/testutil"
)

// A pull names the objects in a namespace that schema files cannot declare,
// such as views, functions, triggers and partitions, so the developer knows a
// database built from the pulled files won't have them. The pulled tables are
// unaffected, and a namespace with none lists nothing.
func TestEnginePullSchemaNamesUnmanagedObjects(t *testing.T) {
	const database = "pull_unmanaged_objects_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE SCHEMA app;
		CREATE TABLE app.orders (id bigint PRIMARY KEY, status text NOT NULL, updated_at timestamptz);
		CREATE VIEW app.open_orders AS SELECT id FROM app.orders WHERE status = 'open';
		CREATE FUNCTION app.touch_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.updated_at := now(); RETURN NEW; END $$;
		CREATE TRIGGER orders_touch BEFORE UPDATE ON app.orders FOR EACH ROW EXECUTE FUNCTION app.touch_updated_at();
		CREATE TABLE app.events (id bigint, at timestamptz NOT NULL) PARTITION BY RANGE (at);
		CREATE TABLE app.events_2026 PARTITION OF app.events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
		CREATE SCHEMA plain;
		CREATE TABLE plain.accounts (id bigint PRIMARY KEY);`)
	require.NoError(t, err)
	eng := NewForTarget(0, 0, database, &engine.Credentials{DSN: dsn})

	response, err := eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "app"})
	require.NoError(t, err)
	pulled := response.Namespaces["app"]
	assert.Contains(t, pulled.GetTables(), "orders")
	var objects []string
	for _, object := range pulled.GetUnmanagedObjects() {
		objects = append(objects, object.GetKind()+" "+object.GetName())
	}
	assert.Equal(t, []string{
		"function touch_updated_at()",
		"partition events_2026",
		"trigger orders_touch on orders",
		"view open_orders",
	}, objects)

	response, err = eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "plain"})
	require.NoError(t, err)
	assert.Empty(t, response.Namespaces["plain"].GetUnmanagedObjects())
}
