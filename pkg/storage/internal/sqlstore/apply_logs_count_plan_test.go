//go:build integration

package sqlstore

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The retention dry run counts the apply log entries a purge could delete in
// one statement, on a table that grows by an entry per apply event. These tests
// seed many settled applies, most of them recent, each with several entries,
// and read the count's plan on each database: it must read applies through the
// completed_at index and probe apply_logs once per eligible apply by apply_id,
// never scan every log entry. A plan that scans apply_logs reads the entries of
// every apply the purge keeps, on every dry run, however few entries it counts.
const (
	countPlanApplies      = 20000
	countPlanLogsPerApply = 10
	// countPlanEligibleEvery makes one apply in this many old enough to purge.
	countPlanEligibleEvery = 10
	countPlanWindow        = 90 * 24 * time.Hour
)

func TestMySQLSettledApplyLogCountReadsEligibleAppliesFirst(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), planGuardDeadline)
	defer cancel()
	clearTables(t)
	// The seed is large, so the test removes it rather than leaving it for the
	// next test's clearTables.
	defer clearTables(t)

	// The recursive CTEs that generate the rows run deeper than MySQL's default
	// recursion limit, which is a session setting, so the seed runs on one
	// connection.
	conn, err := testDB.Conn(ctx)
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	_, err = conn.ExecContext(ctx, fmt.Sprintf(`SET SESSION cte_max_recursion_depth = %d`, countPlanApplies))
	require.NoError(t, err)
	// Closing a *sql.Conn returns it to the pool, so the session setting is
	// restored first, whether or not the test got to the end, on a context the
	// test's deadline cannot cancel.
	defer func() {
		_, err := conn.ExecContext(context.WithoutCancel(t.Context()), `SET SESSION cte_max_recursion_depth = DEFAULT`)
		assert.NoError(t, err, "restore cte_max_recursion_depth before the connection returns to the pool")
	}()
	_, err = conn.ExecContext(ctx, fmt.Sprintf(`
		INSERT INTO applies (apply_identifier, lock_id, plan_id, database_name, database_type,
			repository, pull_request, environment, engine, state, options, completed_at)
		WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d)
		SELECT CONCAT('apply-', i), 1, 1, 'db', 'mysql', 'r', 1, 'production', 'spirit', 'completed', '{}',
			CASE WHEN i %% %d = 0 THEN NOW() - INTERVAL 200 DAY ELSE NOW() - INTERVAL 1 DAY END
		FROM n`, countPlanApplies, countPlanEligibleEvery))
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, fmt.Sprintf(`
		INSERT INTO apply_logs (apply_id, event_type, message)
		WITH RECURSIVE n (i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < %d)
		SELECT a.id, 'state_change', 'entry' FROM applies a CROSS JOIN n`, countPlanLogsPerApply))
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `ANALYZE TABLE applies, apply_logs, apply_operations`)
	require.NoError(t, err)

	eligible, args := settledApplyLogEligibility(MySQLDialect{}, countPlanWindow)
	plan := explainPlan(ctx, t, testDB, "FORMAT=TREE "+settledApplyLogCountQuery(eligible), args...)

	// The primary check: the plan never reads the whole of apply_logs, either
	// row by row ("Table scan on l") or through a full pass over one of its
	// indexes ("Index scan on l", "Covering index scan on l").
	assert.NotContains(t, plan, "Table scan on l ",
		"the count must not read every log entry: %s", plan)
	assert.NotContains(t, strings.ToLower(plan), "index scan on l ",
		"the count must not read every log entry: %s", plan)
	// The secondary checks name the indexes the plan is expected to use, so
	// they follow the planner's wording more closely.
	assert.Contains(t, plan, "on a using idx_completed_at_state",
		"the count must read applies through the completed_at index: %s", plan)
	assert.Contains(t, plan, "on l using idx_apply_created",
		"the count must probe apply_logs by apply id: %s", plan)

	var counted int64
	require.NoError(t, conn.QueryRowContext(ctx, settledApplyLogCountQuery(eligible), args...).Scan(&counted))
	assert.Equal(t, int64(countPlanApplies/countPlanEligibleEvery*countPlanLogsPerApply), counted)
}

func TestPostgresSettledApplyLogCountReadsEligibleAppliesFirst(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), planGuardDeadline)
	defer cancel()
	db, fixtureDB, _ := startStoragePostgres(t, "apply_logs_count_plan")
	applyPostgresTestSchema(t, fixtureDB)
	clearPostgresTables(t, db)

	_, err := db.ExecContext(ctx, fmt.Sprintf(`
		INSERT INTO applies (apply_identifier, lock_id, plan_id, database_name, database_type,
			repository, pull_request, environment, engine, state, options, completed_at)
		SELECT 'apply-' || n, 1, 1, 'db', 'mysql', 'r', 1, 'production', 'spirit', 'completed', '{}',
			CASE WHEN n %% %d = 0 THEN now() - interval '200 days' ELSE now() - interval '1 day' END
		FROM generate_series(1, %d) AS n`, countPlanEligibleEvery, countPlanApplies))
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, fmt.Sprintf(`
		INSERT INTO apply_logs (apply_id, event_type, message)
		SELECT a.id, 'state_change', 'entry' FROM applies a CROSS JOIN generate_series(1, %d)`, countPlanLogsPerApply))
	require.NoError(t, err)
	for _, table := range []string{"applies", "apply_logs", "apply_operations"} {
		_, err = db.ExecContext(ctx, "ANALYZE "+table)
		require.NoError(t, err)
	}

	eligible, args := settledApplyLogEligibility(PostgresDialect{}, countPlanWindow)
	query := PostgresDialect{}.Rebind(settledApplyLogCountQuery(eligible))
	plan := explainPlan(ctx, t, db, query, args...)

	// The primary check: the plan never reads the whole of apply_logs.
	assert.NotContains(t, plan, "Seq Scan on apply_logs",
		"the count must not read every log entry: %s", plan)
	// The secondary checks name the indexes and the probe the plan is expected
	// to use, so they follow the planner's wording more closely.
	assert.Contains(t, plan, "on idx_applies_completed_at_state",
		"the count must read applies through the completed_at index: %s", plan)
	assert.Contains(t, plan, "Index Cond: (apply_id = a.id)",
		"the count must probe apply_logs by apply id: %s", plan)
	assert.Contains(t, plan, "idx_apply_logs_apply_created",
		"the count must probe apply_logs by apply id: %s", plan)

	var counted int64
	require.NoError(t, db.QueryRowContext(ctx, query, args...).Scan(&counted))
	assert.Equal(t, int64(countPlanApplies/countPlanEligibleEvery*countPlanLogsPerApply), counted)
}
