//go:build integration

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/testutil"
)

// An owner adds a MATCH FULL foreign key while a row sets one of its two
// columns and leaves the other NULL. MATCH FULL refuses that row for the NULL
// alone, whatever the parent table holds, so the failure says to set every
// column of the key or none of them, rather than to add missing parent rows,
// and hands the owner a query that lists the row.
func TestEngineApplyMatchFullForeignKeyOverAPartlyNullRow(t *testing.T) {
	const database = "apply_match_full_mixed_nulls_test"
	dsn, db := testutil.StartPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.orders (shop_id bigint NOT NULL, id bigint NOT NULL, PRIMARY KEY (shop_id, id));
		CREATE TABLE public.lines (id bigint PRIMARY KEY, shop_id bigint, order_id bigint);
		INSERT INTO public.orders VALUES (1, 10);
		INSERT INTO public.lines VALUES (100, 1, 10), (101, 1, NULL)`)
	require.NoError(t, err)
	files := map[string]string{
		"orders.sql": "CREATE TABLE orders (shop_id bigint NOT NULL, id bigint NOT NULL, PRIMARY KEY (shop_id, id))",
		"lines.sql": "CREATE TABLE lines (id bigint PRIMARY KEY, shop_id bigint, order_id bigint, " +
			"CONSTRAINT lines_order_fkey FOREIGN KEY (shop_id, order_id) REFERENCES orders (shop_id, id) MATCH FULL)",
	}
	eng := New()

	outcomes := applyPlannedSteps(t, eng, dsn, planForeignKeyFiles(t, eng, database, dsn, files))
	require.Len(t, outcomes, 2, "the add completes and the validation fails")
	require.Equal(t, engine.StateCompleted, outcomes[0].State, outcomes[0].ErrorMessage)
	require.Equal(t, engine.StateFailed, outcomes[1].State)
	assert.Equal(t, `existing rows in "lines" set some but not all columns of foreign key "lines_order_fkey", which MATCH FULL does not allow; `+
		"list them with `SELECT \"shop_id\", \"order_id\" FROM \"public\".\"lines\" WHERE num_nulls(\"shop_id\", \"order_id\") BETWEEN 1 AND 1 LIMIT 20`; "+
		"set every column of the key or none of them, then apply again", outcomes[1].ErrorMessage)
	assert.False(t, outcomes[1].Retryable, "a retry cannot pass until someone fixes the row")
	assert.Equal(t, []string{"1"}, finderQueryRows(t, db, outcomes[1].ErrorMessage), "the query lists the partly NULL row")
}

// An owner adds a unique index while two rows hold the same email. The
// concurrent build fails on the duplicates, and the failure hands the owner a
// query that lists the duplicated key, built from the reviewed index, so the
// email the server quotes in its own message never reaches the failure.
func TestEngineApplyUniqueIndexOverDuplicateRows(t *testing.T) {
	const database = "apply_unique_index_duplicates_test"
	dsn, db := testutil.StartPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY, email text);
		INSERT INTO public.users VALUES (1, 'ada@example.com'), (2, 'ada@example.com'), (3, NULL), (4, NULL)`)
	require.NoError(t, err)
	files := map[string]string{
		"users.sql": "CREATE TABLE users (id bigint PRIMARY KEY, email text);\nCREATE UNIQUE INDEX users_email_key ON users (email);",
	}
	eng := New()

	outcomes := applyPlannedSteps(t, eng, dsn, planForeignKeyFiles(t, eng, database, dsn, files))
	require.NotEmpty(t, outcomes)
	failed := outcomes[len(outcomes)-1]
	require.Equal(t, engine.StateFailed, failed.State)
	assert.Contains(t, failed.ErrorMessage,
		"list them with `SELECT \"email\", count(*) FROM \"public\".\"users\" WHERE \"email\" IS NOT NULL GROUP BY \"email\" HAVING count(*) > 1 LIMIT 20`")
	assert.NotContains(t, failed.ErrorMessage, "ada@example.com")
	assert.Equal(t, []string{"ada@example.com"}, finderQueryRows(t, db, failed.ErrorMessage), "the query lists the duplicated email, not the NULLs")
}
