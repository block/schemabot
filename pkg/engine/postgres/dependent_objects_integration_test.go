//go:build integration

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/testutil"
)

// An owner drops a column that a publication names in its column list.
// PostgreSQL refuses that drop while the publication depends on the column,
// so the plan blocks the step and names the publication and the fix, rather
// than offer a step the apply would fail on.
func TestEnginePlanBlocksADropOfAColumnAPublicationNames(t *testing.T) {
	const database = "plan_dependent_publication_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.orders (id bigint PRIMARY KEY, amt numeric NOT NULL, note text);
		CREATE PUBLICATION orders_pub FOR TABLE public.orders (id, note)`)
	require.NoError(t, err)

	plan := planForeignKeyFiles(t, New(), database, dsn, map[string]string{
		"orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY, amt numeric NOT NULL)",
	})
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	change := plan.Changes[0].TableChanges[0]
	assert.Equal(t, "ALTER TABLE public.orders DROP note", change.DDL)
	assert.Equal(t, engine.ExecutionModeBlocked, change.ExecutionMode)
	assert.Equal(t, `statement for table "orders" is refused: it drops a column that publication "orders_pub" names in a column list or row filter, which PostgreSQL refuses. Take the column out of the publication's column list and row filter outside SchemaBot with ALTER PUBLICATION ... SET TABLE, then plan again`, change.ModeReason)
}

// A publication that names a column in its column list is created after the
// plan to drop that column was reviewed. The apply sees that the column's
// dependents no longer match the reviewed plan and refuses before it runs
// anything. It ends at once rather than retrying, since a fresh plan is what
// names the publication and blocks the drop. The column stays.
func TestEngineApplyDropOfAColumnAPublicationNames(t *testing.T) {
	const database = "apply_dependent_objects_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.orders (id bigint PRIMARY KEY, amt numeric NOT NULL, note text);
		INSERT INTO public.orders VALUES (1, 10, 'first')`)
	require.NoError(t, err)
	eng := New()

	plan := planForeignKeyFiles(t, eng, database, dsn, map[string]string{
		"orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY, amt numeric NOT NULL)",
	})
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	require.Equal(t, "ALTER TABLE public.orders DROP note", plan.Changes[0].TableChanges[0].DDL)
	_, err = db.ExecContext(t.Context(), `CREATE PUBLICATION orders_pub FOR TABLE public.orders (id, note)`)
	require.NoError(t, err)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateFailed, outcomes[0].State)
	assert.False(t, outcomes[0].Retryable, "the reviewed plan no longer matches the target, so a retry meets the same refusal")
	assert.Equal(t, `the object the planned drop on "orders" removes changed after planning. Re-plan against the current schema`, outcomes[0].ErrorMessage)

	var columns int
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'orders' AND column_name = 'note'`).Scan(&columns))
	assert.Equal(t, 1, columns, "the column stays")
}
