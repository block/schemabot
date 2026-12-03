//go:build integration

package postgres

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// partitionedUniqueIndexReplacement creates public.events with a unique index
// on (id, day) and returns a plan request whose schema file adds INCLUDE
// (kind) to it, a change PostgreSQL makes only by replacing the index.
func partitionedUniqueIndexReplacement(t *testing.T, database string) (string, *sql.DB, *engine.PlanRequest) {
	t.Helper()
	dsn, db := testutil.StartSharedPostgres(t, database)
	createPartitionedEvents(t, db)
	_, err := db.ExecContext(t.Context(), `CREATE UNIQUE INDEX events_id_day_uq ON public.events (id, day)`)
	require.NoError(t, err)
	return dsn, db, &engine.PlanRequest{
		Database: database,
		SchemaFiles: schema.SchemaFiles{
			"public": {Files: map[string]string{
				"events.sql": `CREATE TABLE events (id bigint NOT NULL, day date NOT NULL, kind text) PARTITION BY RANGE (day);
CREATE UNIQUE INDEX events_id_day_uq ON events (id, day) INCLUDE (kind);`,
			}},
		},
		Credentials: &engine.Credentials{DSN: dsn},
	}
}

// requireExecutableSteps fails unless the plan holds one change whose every
// step can apply, and returns its steps.
func requireExecutableSteps(t *testing.T, plan *engine.PlanResult) []engine.TableChange {
	t.Helper()
	require.Len(t, plan.Changes, 1)
	steps := plan.Changes[0].TableChanges
	for _, step := range steps {
		require.NotEqual(t, engine.ExecutionModeBlocked, step.ExecutionMode, "step %q is blocked: %s", step.DDL, step.ModeReason)
	}
	return steps
}

// An operator adds INCLUDE (kind) to a unique index of a partitioned table.
// The plan builds the new definition first, drops the old index, and renames
// the new one, and every step applies: the old index enforces uniqueness
// until the new one is valid on every partition, so the table is never
// without it. The applied index has the new definition on every partition,
// still rejects a duplicate, and a second plan finds nothing left to do.
func TestEngineApplyReplacesAPartitionedUniqueIndexBuildFirst(t *testing.T) {
	dsn, db, req := partitionedUniqueIndexReplacement(t, "partitioned_index_replace_test")
	eng := New()
	plan, err := eng.Plan(t.Context(), req)
	require.NoError(t, err)
	steps := requireExecutableSteps(t, plan)
	ddls := make([]string, 0, len(steps))
	for _, step := range steps {
		ddls = append(ddls, step.DDL)
	}
	assert.Contains(t, ddls, "DROP INDEX public.events_id_day_uq", "the old index's drop applies once its replacement is built")

	for _, progress := range applyPlannedSteps(t, eng, dsn, plan) {
		require.Equal(t, engine.StateCompleted, progress.State, "progress: %+v", progress)
	}

	assert.Contains(t, indexDefinition(t, db, "events_id_day_uq"), "INCLUDE (kind)")
	assert.Empty(t, indexDefinition(t, db, "events_id_day_uq_new"), "the replacement takes the index's name")
	assertPartitionedIndexComplete(t, db, "events_id_day_uq", "events_2025", "events_2026")
	_, err = db.ExecContext(t.Context(), `INSERT INTO public.events (id, day, kind) VALUES (1, DATE '2025-01-02', 'dup')`)
	require.Error(t, err, "the replaced index still enforces uniqueness")
	assert.Contains(t, err.Error(), "duplicate key value")

	converged, err := eng.Plan(t.Context(), req)
	require.NoError(t, err)
	assert.True(t, converged.NoChanges, "the replaced index must converge the plan: %+v", converged.Changes)
}

// A partitioned unique index's replacement goes missing between the build
// and the old index's drop. The drop refuses before it drops anything, so
// the old index stays and keeps enforcing uniqueness, and the apply says the
// old index was kept.
func TestEngineApplyKeepsThePartitionedIndexWhenItsReplacementIsGone(t *testing.T) {
	dsn, db, req := partitionedUniqueIndexReplacement(t, "partitioned_index_replace_gone_test")
	eng := New()
	plan, err := eng.Plan(t.Context(), req)
	require.NoError(t, err)
	steps := requireExecutableSteps(t, plan)
	drop := -1
	for i, step := range steps {
		if step.DDL == "DROP INDEX public.events_id_day_uq" {
			drop = i
		}
	}
	require.Positive(t, drop, "the plan builds the replacement before the drop")

	build := *plan
	build.Changes = []engine.SchemaChange{{Namespace: plan.Changes[0].Namespace, TableChanges: steps[:drop]}}
	for _, progress := range applyPlannedSteps(t, eng, dsn, &build) {
		require.Equal(t, engine.StateCompleted, progress.State, "progress: %+v", progress)
	}
	_, err = db.ExecContext(t.Context(), `DROP INDEX public.events_id_day_uq_new`)
	require.NoError(t, err)

	dropOnly := *plan
	dropOnly.Changes = []engine.SchemaChange{{Namespace: plan.Changes[0].Namespace, TableChanges: steps[drop : drop+1]}}
	outcomes := applyPlannedSteps(t, eng, dsn, &dropOnly)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateFailed, outcomes[0].State, "progress: %+v", outcomes[0])
	assert.Contains(t, outcomes[0].ErrorMessage, "changed before the drop, so the old index was kept")

	definition := indexDefinition(t, db, "events_id_day_uq")
	assert.Contains(t, definition, "CREATE UNIQUE INDEX events_id_day_uq ON ONLY public.events USING btree (id, day)", "the old index stays")
	assertPartitionedIndexComplete(t, db, "events_id_day_uq", "events_2025", "events_2026")
}

// partitionIndexNames returns the names of the partition indexes attached to
// a partitioned index, in name order.
func partitionIndexNames(t *testing.T, db *sql.DB, index string) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), `
		SELECT c.relname FROM pg_inherits h JOIN pg_class c ON c.oid = h.inhrelid
		WHERE h.inhparent = to_regclass($1) ORDER BY c.relname`, "public."+index)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	var names []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		names = append(names, name)
	}
	require.NoError(t, rows.Err())
	return names
}

// An operator changes a partitioned table's unique index, applies, and then
// changes it again. Each replacement builds under the index's temporary name,
// and its partition indexes take names derived from it. The rename that
// completes the first replacement renames those partition indexes with the
// parent, so the second replacement finds the temporary names free, applies,
// and leaves the second definition on every partition.
func TestEngineApplyReplacesAPartitionedUniqueIndexTwice(t *testing.T) {
	dsn, db, req := partitionedUniqueIndexReplacement(t, "partitioned_index_replace_twice_test")
	eng := New()
	first, err := eng.Plan(t.Context(), req)
	require.NoError(t, err)
	requireExecutableSteps(t, first)
	for _, progress := range applyPlannedSteps(t, eng, dsn, first) {
		require.Equal(t, engine.StateCompleted, progress.State, "first replacement: %+v", progress)
	}
	for _, name := range partitionIndexNames(t, db, "events_id_day_uq") {
		assert.NotContains(t, name, "_new", "the rename takes the partition indexes' temporary names with it")
	}

	req.SchemaFiles["public"].Files["events.sql"] = `CREATE TABLE events (id bigint NOT NULL, day date NOT NULL, kind text) PARTITION BY RANGE (day);
CREATE UNIQUE INDEX events_id_day_uq ON events (id, day);`
	second, err := eng.Plan(t.Context(), req)
	require.NoError(t, err)
	requireExecutableSteps(t, second)
	for _, progress := range applyPlannedSteps(t, eng, dsn, second) {
		require.Equal(t, engine.StateCompleted, progress.State, "second replacement: %+v", progress)
	}

	assert.Equal(t, "CREATE UNIQUE INDEX events_id_day_uq ON ONLY public.events USING btree (id, day)", indexDefinition(t, db, "events_id_day_uq"))
	assertPartitionedIndexComplete(t, db, "events_id_day_uq", "events_2025", "events_2026")
	converged, err := eng.Plan(t.Context(), req)
	require.NoError(t, err)
	assert.True(t, converged.NoChanges, "the second replacement must converge the plan: %+v", converged.Changes)
}
