//go:build integration

package postgres

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/testutil"
)

// An owner changes a table past the deployment's size ceiling in the ways
// teams change their largest tables most: a new column defaulting to now(), a
// default on an existing column, a CHECK and a foreign key. None of them reads
// the rows under a lock: the column and the default change only the catalog,
// and each constraint is added NOT VALID, which is catalog-only, then
// validated while reads and writes continue. So the plan runs every step,
// labels each catalog-only one, and leaves the validations unlabelled, and
// applying it builds every change.
func TestEnginePlanAndApplyCatalogOnlyChangesPastTheSizeCeiling(t *testing.T) {
	const database = "size_ceiling_catalog_only_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.accounts (id bigint PRIMARY KEY);
		CREATE TABLE public.orders (id bigint PRIMARY KEY, account_id bigint NOT NULL, total numeric NOT NULL, note text);
		INSERT INTO public.accounts SELECT g FROM generate_series(1, 100) g;
		INSERT INTO public.orders SELECT g, 1 + g % 100, g, NULL FROM generate_series(1, 1000) g`)
	require.NoError(t, err)
	files := map[string]string{
		"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY)",
		"orders.sql": `CREATE TABLE orders (
			id bigint PRIMARY KEY,
			account_id bigint NOT NULL CONSTRAINT orders_account_id_fkey REFERENCES accounts (id),
			total numeric NOT NULL CONSTRAINT orders_total_check CHECK (total >= 0),
			note text DEFAULT '',
			created_at timestamptz DEFAULT now()
		)`,
	}
	eng := NewWithTableSizeLimit(1)

	plan := planForeignKeyFiles(t, eng, database, dsn, files)
	require.Len(t, plan.Changes, 1)
	steps := plan.Changes[0].TableChanges
	require.NotEmpty(t, steps)
	labelled := map[string]bool{}
	for _, step := range steps {
		assert.Empty(t, step.ExecutionMode, "%s: %s", step.DDL, step.ModeReason)
		labelled[step.DDL] = step.CatalogOnly
	}
	assertStepLabel(t, labelled, "ADD COLUMN created_at", true)
	assertStepLabel(t, labelled, "SET DEFAULT", true)
	assertStepLabel(t, labelled, "ADD CONSTRAINT orders_total_check", true)
	assertStepLabel(t, labelled, "ADD CONSTRAINT orders_account_id_fkey", true)
	assertStepLabel(t, labelled, `VALIDATE CONSTRAINT "orders_total_check"`, false)
	assertStepLabel(t, labelled, `VALIDATE CONSTRAINT "orders_account_id_fkey"`, false)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, len(steps))
	for _, outcome := range outcomes {
		assert.Equal(t, engine.StateCompleted, outcome.State, outcome.ErrorMessage)
	}
	assert.True(t, foreignKeyValidated(t, db, "orders_account_id_fkey"))
	var checkValidated bool
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT convalidated FROM pg_constraint WHERE conname = 'orders_total_check' AND contype = 'c'`).Scan(&checkValidated))
	assert.True(t, checkValidated)
	var noteDefault, createdDefault string
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
		 WHERE d.adrelid = 'public.orders'::regclass AND a.attname = 'note'`).Scan(&noteDefault))
	assert.Equal(t, "''::text", noteDefault)
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT pg_get_expr(d.adbin, d.adrelid) FROM pg_attrdef d JOIN pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
		 WHERE d.adrelid = 'public.orders'::regclass AND a.attname = 'created_at'`).Scan(&createdDefault))
	assert.Equal(t, "now()", createdDefault)
}

// assertStepLabel finds the one planned step whose DDL contains fragment and
// checks whether the plan labels it catalog-only.
func assertStepLabel(t *testing.T, labelled map[string]bool, fragment string, want bool) {
	t.Helper()
	var matches []string
	for ddl := range labelled {
		if strings.Contains(ddl, fragment) {
			matches = append(matches, ddl)
		}
	}
	require.Len(t, matches, 1, "one planned step contains %q; planned: %v", fragment, labelled)
	assert.Equal(t, want, labelled[matches[0]], "catalog-only label of %s", matches[0])
}
