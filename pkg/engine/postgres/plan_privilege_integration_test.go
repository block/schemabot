//go:build integration

package postgres

import (
	"database/sql"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// planningRoleDSN creates a login role with the grants given and returns the
// DSN that logs in as it. The password is the role's name.
func planningRoleDSN(t *testing.T, db *sql.DB, dsn, role, grants string) string {
	t.Helper()
	_, err := db.ExecContext(t.Context(), `CREATE ROLE `+role+` LOGIN PASSWORD '`+role+`'; `+grants)
	require.NoError(t, err)
	planner, err := url.Parse(dsn)
	require.NoError(t, err)
	planner.User = url.UserPassword(role, role)
	return planner.String()
}

// SchemaBot's role cannot read a table a foreign key references. The plan is
// refused with a reason that names the privilege and ends in the grant to
// make, rather than failing as an internal error that a retry would only
// repeat. The grants pg-sprite checks itself, such as USAGE on a schema or
// CREATE on the database, are covered by TestEnginePlanRefusesARoleWithoutCreateOnTheDatabase.
func TestEnginePlanRefusesWhatThePlanningRoleCannotRead(t *testing.T) {
	const database = "plan_privilege"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.customers (id bigint PRIMARY KEY);
		CREATE TABLE public.orders (id bigint PRIMARY KEY, customer_id bigint)`)
	require.NoError(t, err)

	plan := func(t *testing.T, plannerDSN string, files schema.SchemaFiles) error {
		t.Helper()
		_, err := New().Plan(t.Context(), &engine.PlanRequest{
			Database:    database,
			SchemaFiles: files,
			Credentials: &engine.Credentials{DSN: plannerDSN},
		})
		require.Error(t, err)
		return err
	}

	t.Run("a table a foreign key references that the role cannot read", func(t *testing.T) {
		planner := planningRoleDSN(t, db, dsn, "plan_no_select",
			`GRANT CONNECT, CREATE ON DATABASE `+database+` TO plan_no_select; GRANT USAGE ON SCHEMA public TO plan_no_select`)
		err := plan(t, planner, schema.SchemaFiles{"public": {Files: map[string]string{
			"orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY, customer_id bigint REFERENCES customers (id))",
		}}})
		assert.True(t, engine.IsPlanRefused(err), "%v", err)
		assert.EqualError(t, err, `grant SchemaBot's role SELECT on the table a foreign key references, then re-plan: permission denied for table customers (SQLSTATE 42501; file "public"/"orders.sql")`)
	})
}
