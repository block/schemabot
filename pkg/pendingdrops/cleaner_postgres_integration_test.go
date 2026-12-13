//go:build integration

package pendingdrops

import (
	"database/sql"
	"log/slog"
	"net/url"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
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
// read one quarantined table, gave a live table a foreign key into a second,
// and created another table in a third table's quarantine schema. The
// cleaner never cascades, so it removes none of them: every quarantined
// table, the view, the foreign key, and the extra table remain, and the pass
// reports that it was incomplete.
func TestCleanerLeavesAPostgresQuarantineSchemaThatHoldsMoreThanItsTable(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_cleaner_refuse")
	read := quarantinePostgresTable(t, dsn, db, "legacy_users", pgCleanerNow.Add(-8*24*time.Hour))
	referenced := quarantinePostgresTable(t, dsn, db, "legacy_invoices", pgCleanerNow.Add(-8*24*time.Hour))
	crowded := quarantinePostgresTable(t, dsn, db, "legacy_orders", pgCleanerNow.Add(-8*24*time.Hour))
	_, err := db.ExecContext(t.Context(),
		"CREATE VIEW public.recovered AS SELECT email FROM "+pgx.Identifier{read, "legacy_users"}.Sanitize()+
			"; CREATE TABLE public.payments (id int, invoice_id bigint REFERENCES "+pgx.Identifier{referenced, "legacy_invoices"}.Sanitize()+" (id))"+
			"; CREATE TABLE "+pgx.Identifier{crowded, "scratch"}.Sanitize()+" (id int)")
	require.NoError(t, err)

	err = postgresCleaner(dsn, false).Run(t.Context())
	require.Error(t, err)
	assert.ErrorIs(t, err, ErrQuarantineSchemaHoldsOtherObjects)
	assert.ErrorContains(t, err, "drop quarantined table "+read+".legacy_users", "the refused drop of the table the view reads is reported too")
	assert.ErrorContains(t, err, "drop quarantined table "+referenced+".legacy_invoices", "the refused drop of the table a foreign key references is reported too")
	assert.True(t, testutil.PostgresTableExists(t, db, read, "legacy_users"), "a table a view reads is not dropped")
	assert.True(t, testutil.PostgresTableExists(t, db, referenced, "legacy_invoices"), "a table a live foreign key references is not dropped")
	assert.True(t, testutil.PostgresTableExists(t, db, crowded, "legacy_orders"))
	assert.True(t, testutil.PostgresTableExists(t, db, crowded, "scratch"), "a table the quarantine did not put there is not dropped")
	var views, foreignKeys int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT count(*) FROM pg_catalog.pg_views WHERE viewname = 'recovered'").Scan(&views))
	assert.Equal(t, 1, views)
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT count(*) FROM pg_catalog.pg_constraint WHERE contype = 'f' AND conrelid = 'public.payments'::regclass").Scan(&foreignKeys))
	assert.Equal(t, 1, foreignKeys, "the live table keeps its foreign key")
	assert.ElementsMatch(t, []string{read, referenced, crowded}, postgresLogRecordNames(t, db), "records of schemas that remain are kept")
}

// Someone made a schema that looks exactly like an expired quarantine, with a
// valid timestamp and one table nothing depends on, but no apply quarantined
// anything there, so the quarantine log has no record of it. The cleaner
// keeps it and drops only the expired quarantine the log records.
func TestCleanerKeepsAPostgresQuarantineSchemaTheLogDoesNotRecord(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_cleaner_unrecorded")
	recorded := quarantinePostgresTable(t, dsn, db, "legacy_users", pgCleanerNow.Add(-8*24*time.Hour))
	lookalike := QuarantineSchemaName("public", "app_archive", pgCleanerNow.Add(-30*24*time.Hour), 0)
	_, err := db.ExecContext(t.Context(), "CREATE SCHEMA "+pgx.Identifier{lookalike}.Sanitize()+
		"; CREATE TABLE "+pgx.Identifier{lookalike, "app_archive"}.Sanitize()+" (id int)")
	require.NoError(t, err)

	require.NoError(t, postgresCleaner(dsn, false).Run(t.Context()))

	assert.False(t, schemaExists(t, db, recorded), "the expired quarantine the log records is dropped")
	assert.True(t, testutil.PostgresTableExists(t, db, lookalike, "app_archive"), "a schema the log does not record is never dropped")
}

// Another instance holds this target's cleanup lock when the pass starts.
// The pass skips the target without error and drops nothing, so two
// instances never drop on one target at once.
func TestCleanerSkipsAPostgresTargetWhoseCleanupLockIsHeld(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_cleaner_locked")
	expired := quarantinePostgresTable(t, dsn, db, "legacy_users", pgCleanerNow.Add(-8*24*time.Hour))
	cleaner := postgresCleaner(dsn, false)

	holder, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(holder)
	acquired, err := namedlock.Postgres{}.Acquire(t.Context(), holder, serverLockName, 0)
	require.NoError(t, err)
	require.True(t, acquired, "the other instance takes the cleanup lock first")

	require.NoError(t, cleaner.Run(t.Context()))
	assert.True(t, schemaExists(t, db, expired), "a target whose cleanup lock another instance holds is left alone")
}

// The target is reached through a transaction-mode pooler, where the
// session-scoped cleanup lock does not exclude another instance. The pass
// refuses the target before taking the lock and drops nothing.
func TestCleanerRefusesAPostgresTargetBehindTransactionPooling(t *testing.T) {
	pooledDSN, directDSN := testutil.StartPostgresBehindPgBouncer(t, "pending_drops_pooled", testutil.PgBouncerTransactionPooling)
	db, err := sql.Open("pgx", directDSN)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()))
	expired := quarantinePostgresTable(t, directDSN, db, "legacy_users", pgCleanerNow.Add(-8*24*time.Hour))

	err = postgresCleaner(pooledDSN, false).Run(t.Context())

	require.Error(t, err)
	assert.ErrorIs(t, err, namedlock.ErrNoSessionAffinity)
	assert.True(t, schemaExists(t, db, expired), "nothing is dropped without the cleanup lock's exclusion")
}

// A control plane records one expired quarantine schema, and a second whose
// schema its drop driver has already dropped. A third expired schema
// predates the rows. The cleaner drops only the third and keeps both records
// of the first two, for the drop driver that expires them.
func TestCleanerLeavesThePostgresQuarantinesAControlPlaneRecords(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_cleaner_recorded")
	recordedSchema := quarantinePostgresTable(t, dsn, db, "legacy_users", pgCleanerNow.Add(-8*24*time.Hour))
	unrecordedSchema := quarantinePostgresTable(t, dsn, db, "legacy_orders", pgCleanerNow.Add(-8*24*time.Hour))
	droppedByDriver := QuarantineSchemaName("public", "legacy_invoices", pgCleanerNow.Add(-9*24*time.Hour), 0)
	_, err := db.ExecContext(t.Context(),
		"INSERT INTO _pending_drops.schemabot_quarantine_log VALUES ($1, 'public', 'legacy_invoices', 'apply-1', now(), true)", droppedByDriver)
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(),
		"UPDATE _pending_drops.schemabot_quarantine_log SET recorded = true WHERE quarantine_schema = $1", recordedSchema)
	require.NoError(t, err)

	require.NoError(t, postgresCleaner(dsn, false).Run(t.Context()))

	assert.True(t, testutil.PostgresTableExists(t, db, recordedSchema, "legacy_users"), "a recorded quarantine is the drop driver's to expire")
	assert.False(t, schemaExists(t, db, unrecordedSchema), "a quarantine that predates the rows is still the cleaner's")
	assert.ElementsMatch(t, []string{recordedSchema, droppedByDriver}, postgresLogRecordNames(t, db))
}

// A control plane marks a record after the pass read the log, so the pass
// holds it as unrecorded. The prune deletes the record of an unrecorded
// schema that is gone and keeps the record the control plane marked, because
// each delete re-checks the mark on the row.
func TestCleanerPruneKeepsAPostgresRecordMarkedAfterThePassReadTheLog(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_cleaner_marked_late")
	current := quarantinePostgresTable(t, dsn, db, "legacy_users", pgCleanerNow)
	markedLate := QuarantineSchemaName("public", "legacy_orders", pgCleanerNow.Add(-9*24*time.Hour), 0)
	unrecorded := QuarantineSchemaName("public", "legacy_invoices", pgCleanerNow.Add(-9*24*time.Hour), 0)
	_, err := db.ExecContext(t.Context(),
		"INSERT INTO _pending_drops.schemabot_quarantine_log VALUES ($1, 'public', 'legacy_orders', 'apply-1', now(), true), ($2, 'public', 'legacy_invoices', 'apply-1', now(), false)",
		markedLate, unrecorded)
	require.NoError(t, err)
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	cleaner := postgresCleaner(dsn, false)
	readBeforeTheMark := postgresLog{names: []string{markedLate, unrecorded}, recorded: map[string]struct{}{}, hasMark: true}

	pruned, err := cleaner.prunePostgresQuarantineLog(t.Context(), conn, cleaner.targets[0], readBeforeTheMark, []string{current}, pgCleanerNow.Add(-DefaultRetention))

	require.NoError(t, err)
	assert.Equal(t, 1, pruned)
	assert.ElementsMatch(t, []string{current, markedLate}, postgresLogRecordNames(t, db))
}

// A cleaner role owns an expired quarantine schema but may read only the
// log's quarantine_schema column, so information_schema would not show it the
// recorded mark. The pass reads the mark anyway, fails on the denied read,
// and drops nothing, since the control plane records that schema.
func TestCleanerStopsWhenItCannotReadThePostgresRecordedMark(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_cleaner_hidden_mark")
	recordedSchema := quarantinePostgresTable(t, dsn, db, "legacy_users", pgCleanerNow.Add(-8*24*time.Hour))
	_, err := db.ExecContext(t.Context(),
		"UPDATE _pending_drops.schemabot_quarantine_log SET recorded = true WHERE quarantine_schema = $1", recordedSchema)
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), "CREATE ROLE cleaner_no_mark LOGIN PASSWORD 'cleaner_no_mark'"+
		"; GRANT USAGE ON SCHEMA _pending_drops TO cleaner_no_mark"+
		"; GRANT SELECT (quarantine_schema) ON _pending_drops.schemabot_quarantine_log TO cleaner_no_mark"+
		"; ALTER SCHEMA "+pgx.Identifier{recordedSchema}.Sanitize()+" OWNER TO cleaner_no_mark")
	require.NoError(t, err)
	u, err := url.Parse(dsn)
	require.NoError(t, err)
	u.User = url.UserPassword("cleaner_no_mark", "cleaner_no_mark")

	err = postgresCleaner(u.String(), false).Run(t.Context())

	require.Error(t, err)
	assert.Contains(t, err.Error(), "permission denied")
	assert.True(t, schemaExists(t, db, recordedSchema), "a recorded quarantine is never dropped")
}

// A PostgreSQL log written before the recorded mark existed marks nothing,
// so the cleaner drops its expired quarantine as it always has, and the next
// move adds the mark to the log.
func TestCleanerReadsAPostgresLogWrittenBeforeTheRecordedMark(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_cleaner_premark")
	expired := QuarantineSchemaName("public", "legacy_users", pgCleanerNow.Add(-8*24*time.Hour), 0)
	_, err := db.ExecContext(t.Context(), "CREATE SCHEMA _pending_drops"+
		"; CREATE TABLE _pending_drops.schemabot_quarantine_log (quarantine_schema text PRIMARY KEY, source_schema text NOT NULL,"+
		" source_table text NOT NULL, apply_identifier text NOT NULL, quarantined_at timestamptz NOT NULL)"+
		"; CREATE SCHEMA "+pgx.Identifier{expired}.Sanitize()+
		"; CREATE TABLE "+pgx.Identifier{expired, "legacy_users"}.Sanitize()+" (id int)")
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(),
		"INSERT INTO _pending_drops.schemabot_quarantine_log VALUES ($1, 'public', 'legacy_users', 'apply-0', now())", expired)
	require.NoError(t, err)

	require.NoError(t, postgresCleaner(dsn, false).Run(t.Context()))
	assert.False(t, schemaExists(t, db, expired))

	quarantinePostgresTable(t, dsn, db, "legacy_orders", pgCleanerNow)
	var has bool
	require.NoError(t, db.QueryRowContext(t.Context(), postgresLogHasRecordedSQL, Database, LogTable, recordedColumn).Scan(&has))
	assert.True(t, has, "the next move adds the recorded mark")
}
