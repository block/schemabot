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
	require.Len(t, matches, 1, "one planned step contains %q. Planned: %v", fragment, labelled)
	assert.Equal(t, want, labelled[matches[0]], "catalog-only label of %s", matches[0])
}

// A table past the size ceiling already carries a validated CHECK (note IS NOT
// NULL) under a name of its own, and the file declares the column NOT NULL. A
// bare SET NOT NULL would read no row, but the plan runs the online sequence,
// which adds a helper of its own and validates it against every row. Every
// step runs, the validation online, and the plan labels the steps around the
// validation catalog-only but never the validation itself.
func TestEnginePlanDoesNotLabelASetNotNullsOwnValidationCatalogOnly(t *testing.T) {
	const database = "size_ceiling_set_not_null_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.notes (id bigint PRIMARY KEY, note text CONSTRAINT notes_note_present CHECK (note IS NOT NULL));
		INSERT INTO public.notes SELECT g, 'n' FROM generate_series(1, 1000) g`)
	require.NoError(t, err)
	files := map[string]string{
		"notes.sql": "CREATE TABLE notes (id bigint PRIMARY KEY, note text NOT NULL CONSTRAINT notes_note_present CHECK (note IS NOT NULL))",
	}
	eng := NewWithTableSizeLimit(1)

	plan := planForeignKeyFiles(t, eng, database, dsn, files)
	require.Len(t, plan.Changes, 1)
	labelled := map[string]bool{}
	modes := map[string]string{}
	for _, step := range plan.Changes[0].TableChanges {
		labelled[step.DDL] = step.CatalogOnly
		modes[step.DDL] = step.ExecutionMode
	}
	require.Len(t, labelled, 4, "helper, validate, SET NOT NULL, drop helper: %v", labelled)
	assertStepLabel(t, labelled, `ADD CONSTRAINT "notes_note_not_null_check"`, true)
	assertStepLabel(t, labelled, `VALIDATE CONSTRAINT "notes_note_not_null_check"`, false)
	assertStepLabel(t, labelled, "SET NOT NULL", true)
	assertStepLabel(t, labelled, `DROP CONSTRAINT "notes_note_not_null_check"`, true)
	for ddl, mode := range modes {
		assert.Empty(t, mode, "%s runs: the validation is online, so the ceiling admits it", ddl)
	}
}
