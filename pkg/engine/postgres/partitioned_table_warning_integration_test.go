//go:build integration

package postgres

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// A schema file declares a partitioned table but cannot declare its
// partitions, so a plan that creates the table warns that every insert into it
// fails until a partition exists, and still plans the create. A plan that
// changes a partitioned table that already exists warns while it has no
// partition, and a plan that leaves it alone does not repeat the warning. One
// with partitions, and a plain table, which takes rows as soon as it exists,
// are not warned about.
func TestEnginePlanWarnsThatAPartitionedTableHasNoPartitions(t *testing.T) {
	const database = "partitioned_warning"
	dsn, db := testutil.StartSharedPostgres(t, database)
	ctx, cancel := context.WithTimeout(t.Context(), postgresApplyDeadline)
	defer cancel()
	_, err := db.ExecContext(ctx, `
  CREATE TABLE public.visits (id bigint, at timestamptz NOT NULL) PARTITION BY RANGE (at);
  CREATE TABLE public.visits_2026 PARTITION OF public.visits FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');
 `)
	require.NoError(t, err)

	plan := func(files map[string]string) *engine.PlanResult {
		t.Helper()
		result, err := New().Plan(ctx, &engine.PlanRequest{
			Database: database, Credentials: &engine.Credentials{DSN: dsn},
			SchemaFiles: schema.SchemaFiles{"public": {Files: files}},
		})
		require.NoError(t, err)
		return result
	}
	const visits = "CREATE TABLE visits (id bigint, at timestamptz NOT NULL) PARTITION BY RANGE (at);\n"

	t.Run("a new partitioned table", func(t *testing.T) {
		result := plan(map[string]string{
			"visits.sql": visits,
			"events.sql": "CREATE TABLE events (id bigint, region text NOT NULL) PARTITION BY LIST (region);\n",
		})

		require.Len(t, result.Changes, 1)
		require.Len(t, result.Changes[0].TableChanges, 1)
		change := result.Changes[0].TableChanges[0]
		assert.Equal(t, "events", change.Table)
		assert.Equal(t, ddl.StatementCreateTable, change.Operation)
		assert.False(t, change.IsUnsafe, "the warning does not block the create")
		assert.Equal(t, []engine.LintViolation{{
			Table:    "events",
			Linter:   linterPartitionedTableWithoutPartitions,
			Message:  `Table "events" has no partitions, so every insert into it fails until one exists. Create its partitions outside SchemaBot, with CREATE TABLE ... PARTITION OF, before the application writes to it`,
			Severity: "warning",
		}}, result.LintViolations)
	})

	t.Run("a partitioned table that exists", func(t *testing.T) {
		result := plan(map[string]string{"visits.sql": visits})

		assert.Empty(t, result.Changes)
		assert.Empty(t, result.LintViolations)
	})

	t.Run("a partitioned table that exists with no partitions", func(t *testing.T) {
		_, err := db.ExecContext(ctx, `CREATE TABLE public.clicks (id bigint, at timestamptz NOT NULL) PARTITION BY RANGE (at)`)
		require.NoError(t, err)
		defer func() {
			_, err := db.ExecContext(t.Context(), `DROP TABLE public.clicks`)
			require.NoError(t, err)
		}()

		unchanged := plan(map[string]string{
			"visits.sql": visits,
			"clicks.sql": "CREATE TABLE clicks (id bigint, at timestamptz NOT NULL) PARTITION BY RANGE (at);\n",
		})
		assert.Empty(t, unchanged.Changes)
		assert.Empty(t, unchanged.LintViolations, "a plan that leaves the table alone does not repeat the warning")

		result := plan(map[string]string{
			"visits.sql": visits,
			"clicks.sql": "CREATE TABLE clicks (id bigint, at timestamptz NOT NULL, ref text) PARTITION BY RANGE (at);\n",
		})

		require.Len(t, result.Changes, 1)
		assert.Equal(t, []engine.LintViolation{{
			Table:    "clicks",
			Linter:   linterPartitionedTableWithoutPartitions,
			Message:  `Table "clicks" has no partitions, so every insert into it fails until one exists. Create its partitions outside SchemaBot, with CREATE TABLE ... PARTITION OF, to accept writes`,
			Severity: "warning",
		}}, result.LintViolations)
	})

	t.Run("a new plain table", func(t *testing.T) {
		result := plan(map[string]string{
			"visits.sql":   visits,
			"accounts.sql": "CREATE TABLE accounts (id bigint PRIMARY KEY);\n",
		})

		require.Len(t, result.Changes, 1)
		assert.Empty(t, result.LintViolations)
	})
}
