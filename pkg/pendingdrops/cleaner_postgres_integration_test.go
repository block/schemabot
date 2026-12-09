//go:build integration

package pendingdrops

import (
	"database/sql"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/testutil"
)

// pgCleanerNow is the time every PostgreSQL cleaner pass in these tests runs
// at, so a quarantine's age is exact.
var pgCleanerNow = time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)

// quarantinePostgresTable moves public.<table> into the quarantine schema
// the apply would name for it at quarantinedAt, records the move in the
// quarantine log, and returns the schema.
func quarantinePostgresTable(t *testing.T, dsn string, db *sql.DB, table string, quarantinedAt time.Time) string {
	t.Helper()
	_, err := db.ExecContext(t.Context(), "CREATE TABLE "+pgx.Identifier{"public", table}.Sanitize()+" (id bigserial PRIMARY KEY, email text)")
	require.NoError(t, err)
	quarantine := QuarantineSchemaName("public", table, quarantinedAt, 0)
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	defer pool.Close()
	require.NoError(t, RecordPostgresQuarantine(t.Context(), pool, "apply-1", QuarantinedTable{
		SchemaName: "public", TableName: table, QuarantineSchema: quarantine, QuarantineTable: table,
	}, quarantinedAt))
	_, err = db.ExecContext(t.Context(), "CREATE SCHEMA "+pgx.Identifier{quarantine}.Sanitize()+
		"; ALTER TABLE "+pgx.Identifier{"public", table}.Sanitize()+" SET SCHEMA "+pgx.Identifier{quarantine}.Sanitize())
	require.NoError(t, err)
	return quarantine
}

func postgresCleaner(dsn string, dryRun bool) *Cleaner {
	c := NewCleaner([]Target{{
		Database: "app", Environment: "staging", DSN: dsn, Postgres: true, Locker: namedlock.Postgres{},
	}}, DefaultRetention, dryRun, slog.Default())
	c.nowFunc = func() time.Time { return pgCleanerNow }
	return c
}

func schemaExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)", name).Scan(&exists))
	return exists
}

func postgresLogRecordNames(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), "SELECT quarantine_schema FROM _pending_drops.schemabot_quarantine_log ORDER BY quarantine_schema")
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

// A PostgreSQL target holds a table quarantined eight days ago, one
// quarantined yesterday, and a schema with the quarantine prefix but no
// timestamp. Its log also records two moves that never landed, one past
// retention and one within it. A dry run changes nothing. The real pass drops
// the expired schema with its table and sequence, keeps the other two
// schemas and the log's own schema, and prunes only the record past
// retention whose schema is gone.
func TestCleanerDropsExpiredPostgresQuarantineSchemas(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_cleaner")
	expired := quarantinePostgresTable(t, dsn, db, "legacy_users", pgCleanerNow.Add(-8*24*time.Hour))
	fresh := quarantinePostgresTable(t, dsn, db, "legacy_orders", pgCleanerNow.Add(-24*time.Hour))
	_, err := db.ExecContext(t.Context(), `CREATE SCHEMA "_pending_drops_handmade"; CREATE TABLE "_pending_drops_handmade".keep (id int)`)
	require.NoError(t, err)
	goneExpired := QuarantineSchemaName("public", "never_moved", pgCleanerNow.Add(-9*24*time.Hour), 0)
	goneFresh := QuarantineSchemaName("public", "still_moving", pgCleanerNow.Add(-time.Hour), 0)
	_, err = db.ExecContext(t.Context(),
		"INSERT INTO _pending_drops.schemabot_quarantine_log VALUES ($1, 'public', 'never_moved', 'apply-0', now()), ($2, 'public', 'still_moving', 'apply-2', now())",
		goneExpired, goneFresh)
	require.NoError(t, err)

	require.NoError(t, postgresCleaner(dsn, true).Run(t.Context()))
	assert.True(t, schemaExists(t, db, expired), "a dry run drops nothing")
	assert.Len(t, postgresLogRecordNames(t, db), 4, "a dry run prunes nothing")

	require.NoError(t, postgresCleaner(dsn, false).Run(t.Context()))
	assert.False(t, schemaExists(t, db, expired), "the expired quarantine schema is dropped")
	var sequences int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT count(*) FROM pg_catalog.pg_class WHERE relname = 'legacy_users_id_seq'").Scan(&sequences))
	assert.Zero(t, sequences, "the table's sequence goes with it")
	assert.True(t, testutil.PostgresTableExists(t, db, fresh, "legacy_orders"), "a schema within retention stays")
	assert.True(t, testutil.PostgresTableExists(t, db, "_pending_drops_handmade", "keep"), "a schema with no timestamp is never dropped")
	assert.True(t, testutil.PostgresTableExists(t, db, Database, LogTable), "the log's schema is not a quarantine")
	assert.ElementsMatch(t, []string{fresh, goneFresh}, postgresLogRecordNames(t, db))
}

// After their quarantine expired, someone made a view in another schema
// read one quarantined table and created a second table in another table's
// quarantine schema. The cleaner never cascades, so it removes neither: both
// tables, the view, and the extra table remain, and the pass reports that it
// was incomplete.
func TestCleanerLeavesAPostgresQuarantineSchemaThatHoldsMoreThanItsTable(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_cleaner_refuse")
	read := quarantinePostgresTable(t, dsn, db, "legacy_users", pgCleanerNow.Add(-8*24*time.Hour))
	crowded := quarantinePostgresTable(t, dsn, db, "legacy_orders", pgCleanerNow.Add(-8*24*time.Hour))
	_, err := db.ExecContext(t.Context(),
		"CREATE VIEW public.recovered AS SELECT email FROM "+pgx.Identifier{read, "legacy_users"}.Sanitize()+
			"; CREATE TABLE "+pgx.Identifier{crowded, "scratch"}.Sanitize()+" (id int)")
	require.NoError(t, err)

	err = postgresCleaner(dsn, false).Run(t.Context())
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrQuarantineSchemaHoldsOtherObjects)
	assert.ErrorContains(t, err, "drop quarantined table "+read+".legacy_users", "the refused drop of the table the view reads is reported too")
	assert.True(t, testutil.PostgresTableExists(t, db, read, "legacy_users"), "a table a view reads is not dropped")
	assert.True(t, testutil.PostgresTableExists(t, db, crowded, "legacy_orders"))
	assert.True(t, testutil.PostgresTableExists(t, db, crowded, "scratch"), "a table the quarantine did not put there is not dropped")
	var views int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_catalog.pg_views WHERE viewname = 'recovered'").Scan(&views))
	assert.Equal(t, 1, views)
	assert.ElementsMatch(t, []string{read, crowded}, postgresLogRecordNames(t, db), "records of schemas that remain are kept")
}
