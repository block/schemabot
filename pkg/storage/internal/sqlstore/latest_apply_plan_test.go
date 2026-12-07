//go:build integration

package sqlstore

import (
	"context"
	"database/sql"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// latestApplyPlanSeed fills applies with a history in which no plan over the
// indexes on the database and its type, on the environment, or on creation
// time alone stays cheap. Most databases hold a short history spread over both
// environments, created after every apply of the other two. "busy" holds a
// long history, so reading every apply of it and sorting them is expensive.
// "quiet" holds a few applies older than every other apply in its environment,
// so walking the environment's applies newest first until one of it turns up
// is expensive. The history has to be this long: with a tenth of it, MySQL
// prices walking idx_created_id backwards below the new index for the lookup
// that names the type, and the guard stops guarding.
type latestApplyPlanSeed struct {
	spread, busy, quiet string
}

var mysqlLatestApplyPlanSeed = latestApplyPlanSeed{
	spread: `
		INSERT INTO applies (apply_identifier, lock_id, plan_id, database_name, database_type,
			repository, pull_request, environment, engine, state, options, created_at)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 30000)
		SELECT CONCAT('spread-', n), 1, 1, CONCAT('db_', n % 300), 'mysql', 'r', 1,
		       IF(n % 2 = 0, 'staging', 'production'), 'spirit', 'completed', '{}',
		       TIMESTAMP '2026-01-01 00:00:00' + INTERVAL n SECOND
		FROM seq`,
	busy: `
		INSERT INTO applies (apply_identifier, lock_id, plan_id, database_name, database_type,
			repository, pull_request, environment, engine, state, options, created_at)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 20000)
		SELECT CONCAT('busy-', n), 1, 1, 'busy', 'mysql', 'r', 1,
		       IF(n % 2 = 0, 'staging', 'production'), 'spirit', 'completed', '{}',
		       TIMESTAMP '2025-12-15 00:00:00' + INTERVAL n SECOND
		FROM seq`,
	quiet: `
		INSERT INTO applies (apply_identifier, lock_id, plan_id, database_name, database_type,
			repository, pull_request, environment, engine, state, options, created_at)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 50)
		SELECT CONCAT('quiet-', n), 1, 1, 'quiet', 'mysql', 'r', 1,
		       'production', 'spirit', 'completed', '{}',
		       TIMESTAMP '2025-12-01 00:00:00' + INTERVAL n SECOND
		FROM seq`,
}

var postgresLatestApplyPlanSeed = latestApplyPlanSeed{
	spread: `
		INSERT INTO applies (apply_identifier, lock_id, plan_id, database_name, database_type,
			repository, pull_request, environment, engine, state, options, created_at)
		SELECT 'spread-' || n, 1, 1, 'db_' || (n % 300), 'mysql', 'r', 1,
		       CASE WHEN n % 2 = 0 THEN 'staging' ELSE 'production' END, 'spirit', 'completed', '{}',
		       TIMESTAMP '2026-01-01 00:00:00' + n * INTERVAL '1 second'
		FROM generate_series(1, 30000) AS n`,
	busy: `
		INSERT INTO applies (apply_identifier, lock_id, plan_id, database_name, database_type,
			repository, pull_request, environment, engine, state, options, created_at)
		SELECT 'busy-' || n, 1, 1, 'busy', 'mysql', 'r', 1,
		       CASE WHEN n % 2 = 0 THEN 'staging' ELSE 'production' END, 'spirit', 'completed', '{}',
		       TIMESTAMP '2025-12-15 00:00:00' + n * INTERVAL '1 second'
		FROM generate_series(1, 20000) AS n`,
	quiet: `
		INSERT INTO applies (apply_identifier, lock_id, plan_id, database_name, database_type,
			repository, pull_request, environment, engine, state, options, created_at)
		SELECT 'quiet-' || n, 1, 1, 'quiet', 'mysql', 'r', 1,
		       'production', 'spirit', 'completed', '{}',
		       TIMESTAMP '2025-12-01 00:00:00' + n * INTERVAL '1 second'
		FROM generate_series(1, 50) AS n`,
}

// latestApplyLookups are the lookups GetLatestByDatabase serves with an
// environment: the logs handler's, which names no type, for both histories,
// and one that names the type over the long history. Over a short history
// MySQL may instead read the few applies idx_database_env finds for the type
// and sort them, which is the cheaper plan while there are few to sort.
var latestApplyLookups = []struct {
	name, database, dbType, environment string
}{
	{"long history without a type", "busy", "", "production"},
	{"long history with a type", "busy", storage.DatabaseTypeMySQL, "production"},
	{"old newest apply without a type", "quiet", "", "production"},
}

// The logs lookup for a database's latest apply reads one index entry however
// long the database's history is, and however long ago its newest apply was
// created. MySQL reads the database's applies in the environment newest first
// on idx_database_environment_created_id and stops at the first, rather than
// sorting every apply of the database.
func TestMySQLLatestApplyLookupStaysIndexed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), planGuardDeadline)
	defer cancel()
	clearTables(t)

	conn, err := testDB.Conn(ctx)
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	_, err = conn.ExecContext(ctx, "SET SESSION cte_max_recursion_depth = 100000")
	require.NoError(t, err)
	seedLatestApplyPlan(ctx, t, conn, mysqlLatestApplyPlanSeed)
	_, err = conn.ExecContext(ctx, "ANALYZE TABLE applies")
	require.NoError(t, err)

	for _, lookup := range latestApplyLookups {
		t.Run(lookup.name, func(t *testing.T) {
			query, args := latestByDatabaseQuery(lookup.database, lookup.dbType, lookup.environment)
			plan := explainPlan(ctx, t, testDB, "FORMAT=TREE "+query, args...)
			assert.Contains(t, plan, "Index lookup on applies using idx_database_environment_created_id",
				"the lookup must read the database's applies in the environment on the per-database index: %s", plan)
			assert.Contains(t, plan, "(reverse)", "the lookup must read the index newest first: %s", plan)
			assert.Contains(t, plan, "Limit: 1 row(s)", "the lookup must stop at the first match: %s", plan)
			assert.NotContains(t, plan, "Sort", "the lookup must not sort the database's applies: %s", plan)
		})
	}
}

// PostgreSQL answers the same lookup with a backward scan of
// idx_applies_database_environment_created_id under a Limit.
func TestPostgresLatestApplyLookupStaysIndexed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), planGuardDeadline)
	defer cancel()
	db, _, _ := startStoragePostgres(t, "latest_apply_plan")
	applyPostgresTestSchema(t, db)
	clearPostgresTables(t, db)

	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	seedLatestApplyPlan(ctx, t, conn, postgresLatestApplyPlanSeed)
	_, err = conn.ExecContext(ctx, "ANALYZE applies")
	require.NoError(t, err)

	for _, lookup := range latestApplyLookups {
		t.Run(lookup.name, func(t *testing.T) {
			query, args := latestByDatabaseQuery(lookup.database, lookup.dbType, lookup.environment)
			plan := explainPlan(ctx, t, db, PostgresDialect{}.Rebind(query), args...)
			assert.Contains(t, plan, "Index Scan Backward using idx_applies_database_environment_created_id on applies",
				"the lookup must read the database's applies in the environment newest first on the per-database index: %s", plan)
			assert.Contains(t, plan, "Limit", "the lookup must stop at the first match: %s", plan)
			assert.NotContains(t, plan, "Sort", "the lookup must not sort the database's applies: %s", plan)
		})
	}
}

func seedLatestApplyPlan(ctx context.Context, t *testing.T, conn *sql.Conn, seed latestApplyPlanSeed) {
	t.Helper()
	for _, stmt := range []string{seed.spread, seed.busy, seed.quiet} {
		_, err := conn.ExecContext(ctx, stmt)
		require.NoError(t, err)
	}
}
