//go:build integration

package postgres

import (
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// A schema file that narrows a text column to varchar(4) plans one blocked
// step. Its reason names the column and the new type, and hands the owner a
// query that lists exactly the live rows whose value varchar(4) cannot hold:
// 'pending' and 'cancelled', and not 'ok', 'done', or a NULL.
func TestEnginePlanNarrowingTypeChangeNamesTheValuesThatDoNotFit(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "plan_type_fit_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.orders (id bigint PRIMARY KEY, status text);
		INSERT INTO public.orders VALUES (1, 'ok'), (2, 'pending'), (3, 'done'), (4, 'cancelled'), (5, NULL)`)
	require.NoError(t, err)
	req := &engine.PlanRequest{
		Database: "plan_type_fit_test",
		SchemaFiles: schema.SchemaFiles{
			"public": {Files: map[string]string{
				"orders.sql": "CREATE TABLE orders (\n    id bigint PRIMARY KEY,\n    status varchar(4)\n);",
			}},
		},
		Credentials: &engine.Credentials{DSN: dsn},
	}

	result, err := New().Plan(t.Context(), req)
	require.NoError(t, err)
	var changes []engine.TableChange
	for _, sc := range result.Changes {
		changes = append(changes, sc.TableChanges...)
	}
	require.Len(t, changes, 1)
	change := changes[0]
	assert.Equal(t, engine.ExecutionModeBlocked, change.ExecutionMode)
	finder := "SELECT * FROM public.orders WHERE length(rtrim(status::text, ' ')) > 4 LIMIT 20"
	assert.Equal(t, "statement for table \"orders\" changes column \"status\" to varchar(4), which fails on any existing value varchar(4) cannot hold. "+
		"List them with `"+finder+"`. Change those values so they fit, then reach the same schema without rewriting the table, such as a new column filled in batches. "+
		"You can also make this change outside SchemaBot, since SchemaBot's PostgreSQL support does not run a full copy of the table yet", change.ModeReason)

	rows, err := db.QueryContext(t.Context(), "SELECT id FROM ("+finder+") AS f ORDER BY id")
	require.NoError(t, err)
	defer utils.CloseAndLog(rows)
	var ids []int64
	for rows.Next() {
		var id int64
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, []int64{2, 4}, ids, "the query lists the rows whose value is longer than four characters")
}
