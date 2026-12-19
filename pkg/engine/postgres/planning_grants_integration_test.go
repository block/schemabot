//go:build integration

package postgres

import (
	"errors"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// A team's DBA sets SchemaBot up with a least-privilege role: it owns the
// app schema and its table but holds only CONNECT on the database. Planning a
// change to an existing table, plain or with row security, builds the
// desired table in a scratch schema, which needs CREATE on the database. The
// plan is refused, not failed, and the refusal names the exact GRANT, so an
// operator or an agent runs it instead of retrying. After the GRANT the same
// plan succeeds.
func TestEnginePlanRefusesARoleWithoutCreateOnTheDatabase(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "planning_grants_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE ROLE lp_engine LOGIN PASSWORD 'lp_engine';
		GRANT CONNECT ON DATABASE planning_grants_test TO lp_engine;
		CREATE SCHEMA app AUTHORIZATION lp_engine;
		CREATE TABLE app.orders (id bigint PRIMARY KEY);
		ALTER TABLE app.orders OWNER TO lp_engine;
		CREATE SCHEMA bulk;
		CREATE TABLE bulk.items (id bigint PRIMARY KEY);
		GRANT CREATE ON SCHEMA bulk TO lp_engine`)
	require.NoError(t, err)
	engineDSN, err := url.Parse(dsn)
	require.NoError(t, err)
	engineDSN.User = url.UserPassword("lp_engine", "lp_engine")
	plan := func(t *testing.T, namespace, file, sql string) (*engine.PlanResult, error) {
		t.Helper()
		return New().Plan(t.Context(), &engine.PlanRequest{
			Database:    "planning_grants_test",
			SchemaFiles: schema.SchemaFiles{namespace: {Files: map[string]string{file: sql}}},
			Credentials: &engine.Credentials{DSN: engineDSN.String()},
		})
	}
	const createGrant = "Run `GRANT CREATE ON DATABASE \"planning_grants_test\" TO \"lp_engine\"`, then plan again"
	files := map[string]string{
		"a new column": "CREATE TABLE orders (id bigint PRIMARY KEY, note text)",
		"row security": "CREATE TABLE orders (id bigint PRIMARY KEY);\nALTER TABLE orders ENABLE ROW LEVEL SECURITY;\nCREATE POLICY own ON orders USING (true)",
	}
	for name, sql := range files {
		t.Run(name, func(t *testing.T) {
			_, err := plan(t, "app", "orders.sql", sql)
			var refused *engine.PlanRefusedError
			require.True(t, errors.As(err, &refused), "want a plan refusal, got %v", err)
			text, quotesRepository := refused.AuthoredText()
			assert.Equal(t, "the database role SchemaBot connects as lacks a grant planning needs. "+createGrant, text)
			assert.False(t, quotesRepository, "the refusal is SchemaBot's own wording")
		})
	}

	t.Run("no USAGE on the namespace", func(t *testing.T) {
		_, err := plan(t, "bulk", "items.sql", "CREATE TABLE items (id bigint PRIMARY KEY, note text)")
		var refused *engine.PlanRefusedError
		require.True(t, errors.As(err, &refused), "want a plan refusal, got %v", err)
		text, _ := refused.AuthoredText()
		assert.Equal(t, "the database role SchemaBot connects as lacks a grant planning needs. Run `GRANT USAGE ON SCHEMA \"bulk\" TO \"lp_engine\"`, then plan again", text)
	})

	_, err = db.ExecContext(t.Context(), `GRANT CREATE ON DATABASE planning_grants_test TO lp_engine`)
	require.NoError(t, err)
	result, err := plan(t, "app", "orders.sql", files["a new column"])
	require.NoError(t, err)
	require.Len(t, result.Changes, 1)
	require.Len(t, result.Changes[0].TableChanges, 1)
	assert.Contains(t, result.Changes[0].TableChanges[0].DDL, "ADD COLUMN")
	assert.Contains(t, result.Changes[0].TableChanges[0].DDL, "note")
}

// The app's tables in schema app belong to app_owner, and SchemaBot connects
// as sb_dep with no table_owner set. A plan that creates a table warns that
// sb_dep will own it and names table_owner: app_owner, since the app's grants
// follow app_owner and would not reach the new table. A new table declared
// with row security, which plans as one row security operation, warns the
// same way. With table_owner set,
// or for the first table in a schema, the plan carries no such warning.
func TestEnginePlanWarnsWhenANewTablesOwnerDiffersFromItsNeighbors(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "owner_warning_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE ROLE app_owner;
		CREATE ROLE sb_dep LOGIN PASSWORD 'sb_dep';
		GRANT CONNECT, CREATE ON DATABASE owner_warning_test TO sb_dep;
		GRANT app_owner TO sb_dep;
		CREATE SCHEMA app;
		GRANT USAGE, CREATE ON SCHEMA app TO app_owner, sb_dep;
		CREATE TABLE app.orders (id bigint PRIMARY KEY);
		ALTER TABLE app.orders OWNER TO app_owner;
		CREATE SCHEMA fresh;
		GRANT USAGE, CREATE ON SCHEMA fresh TO sb_dep`)
	require.NoError(t, err)
	engineDSN, err := url.Parse(dsn)
	require.NoError(t, err)
	engineDSN.User = url.UserPassword("sb_dep", "sb_dep")
	const items = "CREATE TABLE items (id bigint PRIMARY KEY)"
	const itemsWithRowSecurity = items + ";\nALTER TABLE items ENABLE ROW LEVEL SECURITY"
	orders := "CREATE TABLE orders (id bigint PRIMARY KEY)"
	ownerWarnings := func(t *testing.T, e *Engine, namespace, itemsFile string) []engine.LintViolation {
		t.Helper()
		files := map[string]string{"items.sql": itemsFile}
		if namespace == "app" {
			files["orders.sql"] = orders
		}
		result, err := e.Plan(t.Context(), &engine.PlanRequest{
			Database:    "owner_warning_test",
			SchemaFiles: schema.SchemaFiles{namespace: {Files: files}},
			Credentials: &engine.Credentials{DSN: engineDSN.String()},
		})
		require.NoError(t, err)
		require.Len(t, result.Changes, 1)
		require.Len(t, result.Changes[0].TableChanges, 1)
		assert.Equal(t, "items", result.Changes[0].TableChanges[0].Table)
		assert.Empty(t, result.Changes[0].TableChanges[0].ExecutionMode, "the create runs")
		var warnings []engine.LintViolation
		for _, v := range result.LintViolations {
			if v.Linter == linterTableOwner {
				warnings = append(warnings, v)
			}
		}
		return warnings
	}

	const want = `Table "items" will be owned by "sb_dep", the role SchemaBot connects as, but the other tables in schema "app" are owned by "app_owner". Set table_owner to "app_owner" so the app can use the new table`
	for name, itemsFile := range map[string]string{"plain table": items, "table with row security": itemsWithRowSecurity} {
		t.Run(name, func(t *testing.T) {
			warnings := ownerWarnings(t, New(), "app", itemsFile)
			require.Len(t, warnings, 1)
			assert.Equal(t, "items", warnings[0].Table)
			assert.Equal(t, "warning", warnings[0].Severity)
			assert.Equal(t, want, warnings[0].Message)

			assert.Empty(t, ownerWarnings(t, New().WithTableOwner("app_owner"), "app", itemsFile), "a configured owner is deliberate")
			assert.Empty(t, ownerWarnings(t, New(), "fresh", itemsFile), "the first table in a schema has no neighbors")
		})
	}
}
