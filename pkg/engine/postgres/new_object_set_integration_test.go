//go:build integration

package postgres

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// newObjectSetFiles declares a new enum type, two new tables that use it (one
// with an index), and a new table that does not use it.
var newObjectSetFiles = map[string]string{
	"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
	"orders.sql": ordersTableFile + `
CREATE INDEX orders_status_idx ON orders (status);`,
	"refunds.sql": `CREATE TABLE refunds (
    id bigint PRIMARY KEY,
    order_status order_status NOT NULL
);`,
	"notes.sql": `CREATE TABLE notes (id bigint PRIMARY KEY, body text);`,
}

// planNewObjectSet plans newObjectSetFiles for namespace public against a
// fresh, empty database.
func planNewObjectSet(t *testing.T, database string) (string, *sql.DB, *Engine, *engine.PlanResult) {
	t.Helper()
	dsn, db := testutil.StartSharedPostgres(t, database)
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{
		Database:    database,
		SchemaFiles: schema.SchemaFiles{"public": {Files: newObjectSetFiles}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err)
	return dsn, db, eng, plan
}

// combinedChange returns the plan's one change that creates order_status.
func combinedChange(t *testing.T, plan *engine.PlanResult) engine.TableChange {
	t.Helper()
	var found []engine.TableChange
	for _, change := range plan.Changes {
		for _, tc := range change.TableChanges {
			if strings.Contains(tc.DDL, "CREATE TYPE") {
				found = append(found, tc)
			}
		}
	}
	require.Len(t, found, 1, "exactly one change creates the type")
	return found[0]
}

func relationExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT EXISTS (SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relname = $1)`,
		name).Scan(&exists))
	return exists
}

func typeExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT EXISTS (SELECT 1 FROM pg_type ty JOIN pg_namespace n ON n.oid = ty.typnamespace WHERE n.nspname = 'public' AND ty.typname = $1)`,
		name).Scan(&exists))
	return exists
}

// A change creates an enum type and two new tables that use it. The plan
// holds them as one change: the type first, then each table with its index,
// so the apply can run them in one transaction. A new table that does not use
// the type plans as its own change.
func TestEnginePlanGroupsANewTypeWithTheNewTablesThatUseIt(t *testing.T) {
	_, _, _, plan := planNewObjectSet(t, "plan_new_object_set_test")

	set := combinedChange(t, plan)
	assert.Equal(t, "orders", set.Table)
	assert.Equal(t, ddl.StatementCreateTable, set.Operation)
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	parsed, err := ddl.ParseNewObjectSet(parser, set.DDL)
	require.NoError(t, err)
	assert.Equal(t, []string{"order_status"}, parsed.Types)
	assert.Equal(t, []string{"orders", "refunds"}, parsed.Tables)
	require.Len(t, parsed.Statements, 4)
	assert.Contains(t, parsed.Statements[0], "CREATE TYPE")
	assert.Contains(t, parsed.Statements[1], "orders")
	assert.Contains(t, parsed.Statements[2], "orders_status_idx")
	assert.Contains(t, parsed.Statements[3], "refunds")

	var tables []string
	for _, change := range plan.Changes {
		for _, tc := range change.TableChanges {
			tables = append(tables, tc.Table)
		}
	}
	assert.ElementsMatch(t, []string{"orders", "notes"}, tables, "the type and refunds travel inside the combined change")
}

// The combined change applies as one step: afterward the type, both tables
// and the index exist, the tables take the type's labels, and a fresh plan is
// empty.
func TestEngineApplyCreatesANewTypeAndItsTablesTogether(t *testing.T) {
	const database = "apply_new_object_set_test"
	dsn, db, eng, plan := planNewObjectSet(t, database)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 2)
	for _, outcome := range outcomes {
		assert.Equal(t, engine.StateCompleted, outcome.State, outcome.ErrorMessage)
	}
	assert.True(t, typeExists(t, db, "order_status"))
	for _, name := range []string{"orders", "orders_status_idx", "refunds", "notes"} {
		assert.True(t, relationExists(t, db, name), "%s exists", name)
	}
	_, err := db.ExecContext(t.Context(), `INSERT INTO public.refunds (id, order_status) VALUES (1, 'shipped')`)
	require.NoError(t, err, "the table takes the type's labels")

	replan, err := eng.Plan(t.Context(), &engine.PlanRequest{
		Database:    database,
		SchemaFiles: schema.SchemaFiles{"public": {Files: newObjectSetFiles}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err)
	assert.Empty(t, replan.Changes)
}

// A table of the set appears on the target after planning. The apply refuses
// the combined change before running anything, so the type and the other
// table are not left behind.
func TestEngineApplyNewObjectSetRefusedWhenATableAppears(t *testing.T) {
	dsn, db, eng, plan := planNewObjectSet(t, "apply_new_object_set_taken_test")
	_, err := db.ExecContext(t.Context(), `CREATE TABLE public.refunds (id bigint PRIMARY KEY)`)
	require.NoError(t, err)

	set := combinedChange(t, plan)
	outcomes := applyPlannedSteps(t, eng, dsn, &engine.PlanResult{Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{set}}}})
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateFailed, outcomes[0].State)
	assert.Contains(t, outcomes[0].ErrorMessage, `a name the create set for "orders" needs is already occupied`)
	assert.False(t, typeExists(t, db, "order_status"), "the type was never created")
	assert.False(t, relationExists(t, db, "orders"), "orders was never created")
}

// planSetAgainst plans files for namespace public against a fresh database
// seeded with the given SQL.
func planSetAgainst(t *testing.T, database, seed string, files map[string]string) (string, *sql.DB, *Engine, *engine.PlanResult, error) {
	t.Helper()
	dsn, db := testutil.StartSharedPostgres(t, database)
	if seed != "" {
		_, err := db.ExecContext(t.Context(), seed)
		require.NoError(t, err)
	}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{
		Database:    database,
		SchemaFiles: schema.SchemaFiles{"public": {Files: files}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	return dsn, db, eng, plan, err
}

// Two new tables share a new type, and only orders references a live table.
// pg-sprite runs the tables that reference a live table last, so the plan
// lists refunds before orders and the apply runs exactly that sequence.
func TestEnginePlanListsASetInTheOrderTheApplyRunsIt(t *testing.T) {
	files := map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
		"customers.sql":    `CREATE TABLE customers (id bigint PRIMARY KEY);`,
		"orders.sql": `CREATE TABLE orders (
    id bigint PRIMARY KEY,
    customer_id bigint NOT NULL REFERENCES customers (id),
    status order_status NOT NULL
);`,
		"refunds.sql": `CREATE TABLE refunds (
    id bigint PRIMARY KEY,
    order_status order_status NOT NULL
);`,
	}
	dsn, db, eng, plan, err := planSetAgainst(t, "plan_new_object_set_order_test",
		`CREATE TABLE public.customers (id bigint PRIMARY KEY)`, files)
	require.NoError(t, err)

	set := combinedChange(t, plan)
	assert.Equal(t, "refunds", set.Table, "the set is named after the table that runs first")
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	parsed, err := ddl.ParseNewObjectSet(parser, set.DDL)
	require.NoError(t, err)
	assert.Equal(t, []string{"refunds", "orders"}, parsed.Tables)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateCompleted, outcomes[0].State, outcomes[0].ErrorMessage)
	assert.True(t, typeExists(t, db, "order_status"))
	assert.True(t, relationExists(t, db, "orders"))
	assert.True(t, relationExists(t, db, "refunds"))
}

// Two new tables that share a new type each declare an index named
// shared_idx. pg-sprite would refuse the set at apply, so the plan lists both
// tables under Cannot apply, each with its file, naming the rename that fixes
// it, and still plans the type's create.
func TestEnginePlanBlocksASetWhoseTablesClaimOneName(t *testing.T) {
	files := map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
		"orders.sql": ordersTableFile + `
CREATE INDEX shared_idx ON orders (status);`,
		"refunds.sql": `CREATE TABLE refunds (
    id bigint PRIMARY KEY,
    order_status order_status NOT NULL
);
CREATE INDEX shared_idx ON refunds (order_status);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "plan_new_object_set_dup_test", "", files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 2, "both tables of the set are blocked: %v", blocked)
	for _, table := range []string{"orders", "refunds"} {
		assert.True(t, strings.HasPrefix(blocked[table], "public/"+table+".sql: `orders` and `refunds` can't be created in one change"), blocked[table])
		assert.Contains(t, blocked[table], "shared_idx")
		assert.Contains(t, blocked[table], "Rename the object in one of the files.")
	}
	assert.Equal(t, []string{"CREATE TYPE public.order_status AS ENUM ('new', 'shipped')"}, plannedStatements(plan),
		"the type's create stays in the plan, apart from the refused set")
}

// The existing customers table adds a column of the new order_status type,
// which joins it to the orders and refunds set that pg-sprite refuses for its
// duplicate index name. customers' change runs only inside that set, so it is
// blocked with it, saying why, rather than left out of the plan.
func TestEnginePlanBlocksAnExistingTableWithItsRefusedSet(t *testing.T) {
	files := map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
		"customers.sql": `CREATE TABLE customers (
    id bigint PRIMARY KEY,
    last_order_status order_status
);`,
		"orders.sql": ordersTableFile + `
CREATE INDEX shared_idx ON orders (status);`,
		"refunds.sql": `CREATE TABLE refunds (
    id bigint PRIMARY KEY,
    order_status order_status NOT NULL
);
CREATE INDEX shared_idx ON refunds (order_status);`,
	}
	_, _, _, plan, err := planSetAgainst(t, "plan_new_object_set_dup_alter_test",
		`CREATE TABLE public.customers (id bigint PRIMARY KEY)`, files)
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 3, "the existing table is blocked with the set: %v", blocked)
	for _, table := range []string{"customers", "orders", "refunds"} {
		assert.True(t, strings.HasPrefix(blocked[table], "public/"+table+".sql: `orders` and `refunds` can't be created in one change"), blocked[table])
		assert.True(t, strings.HasSuffix(blocked[table], "`customers` adds columns of an enum type the same change creates, so it waits with those tables."), blocked[table])
	}
	assert.Equal(t, []string{"CREATE TYPE public.order_status AS ENUM ('new', 'shipped')"}, plannedStatements(plan),
		"only the type's create stays in the plan")
}

// order_status appears on the target after a set named after orders was
// planned. The apply refuses before running anything and names the type that
// was taken, not the table the set is stored under.
func TestEngineApplyNewObjectSetNamesTheTypeThatAppeared(t *testing.T) {
	dsn, db, eng, plan := planNewObjectSet(t, "apply_new_object_set_type_taken_test")
	_, err := db.ExecContext(t.Context(), `CREATE TYPE public.order_status AS ENUM ('new')`)
	require.NoError(t, err)

	set := combinedChange(t, plan)
	outcomes := applyPlannedSteps(t, eng, dsn, &engine.PlanResult{Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{set}}}})
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateFailed, outcomes[0].State)
	assert.Contains(t, outcomes[0].ErrorMessage, "order_status")
	assert.NotContains(t, outcomes[0].ErrorMessage, "enum type `orders`")
	assert.False(t, relationExists(t, db, "orders"), "orders was never created")
}
