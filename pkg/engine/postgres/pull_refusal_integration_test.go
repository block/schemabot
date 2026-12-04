//go:build integration

package postgres

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/testutil"
)

// pullRefusalText returns the text a pull refusal answers its caller with,
// failing the test when err is not a refusal: a refusal is answered as the
// request's own outcome, while any other error is reported as an internal
// failure the caller is told to retry.
func pullRefusalText(t *testing.T, err error) string {
	t.Helper()
	refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
	require.True(t, ok, "the pull is refused, not failed: %v", err)
	text, _ := refusal.AuthoredText()
	return text
}

// A pull that does not ask to skip the tables its schema files cannot
// describe is refused rather than returning part of the namespace. The
// refusal names each table with what it carries, and the request field that
// returns every other table, since a retry meets the same tables.
func TestEnginePullSchemaRefusesTablesItCannotDescribe(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pull_refusal_tables_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE SCHEMA app;
		CREATE TABLE app.customers (id bigint PRIMARY KEY);
		CREATE UNLOGGED TABLE app.audit_log (id bigint PRIMARY KEY);
		CREATE TABLE app.events (id bigint, at timestamptz);
		CREATE TABLE app.click_events (url text) INHERITS (app.events)`)
	require.NoError(t, err)

	eng := NewForTarget(0, 0, "pull_refusal_tables_test", &engine.Credentials{DSN: dsn})
	response, err := eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "app"})
	assert.Nil(t, response)
	assert.Equal(t, "3 tables cannot be described by a schema file, so the pull returns nothing rather than part of the database: "+
		"app.audit_log (unlogged tables cannot be rendered as a desired schema); "+
		"app.click_events (schema files cannot describe its table inheritance); "+
		"app.events (table inheritance cannot be rendered as a desired schema). "+
		"Pull again with skip_unrepresentable_tables to get every other table, with these listed in skipped_tables", pullRefusalText(t, err))
	assert.Contains(t, err.Error(), `refused incomplete baseline`, "the log keeps the engine's own account")
}

// A pull of a namespace that does not exist is refused, naming the schemas the
// pull can read, rather than failing as an internal error to retry.
func TestEnginePullSchemaRefusesANamespaceThatDoesNotExist(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pull_refusal_namespace_test")
	_, err := db.ExecContext(t.Context(), `CREATE SCHEMA app; CREATE SCHEMA billing`)
	require.NoError(t, err)

	eng := NewForTarget(0, 0, "pull_refusal_namespace_test", &engine.Credentials{DSN: dsn})
	response, err := eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "nosuch"})
	assert.Nil(t, response)
	assert.Equal(t, `schema "nosuch" does not exist. Pull one of app, billing, public, or pull without a namespace to get every schema`, pullRefusalText(t, err))
}
