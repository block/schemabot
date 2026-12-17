//go:build integration

package pendingdrops

import (
	"database/sql"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/testutil"
)

// pgDropRetention is the retention every PostgreSQL drop in these tests runs
// under.
const pgDropRetention = 7 * 24 * time.Hour

// quarantineRecordedPostgresCopy moves public.<table> into its quarantine
// schema as of at, the way a PostgreSQL DROP moves it, and marks its record
// recorded, as a control plane's settle does. It returns the schema.
func quarantineRecordedPostgresCopy(t *testing.T, db *sql.DB, table string, at time.Time) string {
	t.Helper()
	schema := quarantinePostgresTable(t, db, table, at)
	_, err := db.ExecContext(t.Context(), "UPDATE _pending_drops.schemabot_quarantine_log SET recorded = true WHERE quarantine_schema = $1", schema)
	require.NoError(t, err)
	return schema
}

func postgresDropRequest(schema, table string) DropRequest {
	return DropRequest{
		Database:         "app",
		Environment:      "staging",
		SourceSchema:     "public",
		Table:            table,
		QuarantineSchema: schema,
		DropID:           engine.PendingDropID("apply-1", "public", table),
		Retention:        pgDropRetention,
		Cleanup:          CleanupDrops,
	}
}

func postgresRecordStatus(t *testing.T, db *sql.DB, schema string) string {
	t.Helper()
	status := postgresRecordStatusIfAny(t, db, schema)
	require.NotEmpty(t, status, "the log holds a record of schema %s", schema)
	return status
}

// A PostgreSQL target holds public.orders, quarantined eight days ago and
// recorded by a control plane. The drop removes the table and its quarantine
// schema and marks the record dropped in one step. A retry after a lost
// response finds the copy gone and reports it already dropped, changing
// nothing.
func TestDropPostgresRemovesAnExpiredRecordedCopy(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_drop")
	schema := quarantineRecordedPostgresCopy(t, db, "orders", time.Now().UTC().Add(-8*24*time.Hour))
	req := postgresDropRequest(schema, "orders")

	result, err := DropPostgres(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	assert.False(t, result.AlreadyDropped)
	assert.False(t, result.LogRecordKept)
	assert.Equal(t, schema, result.Copy.Schema)
	assert.Equal(t, "orders", result.Copy.Table)
	assert.Equal(t, "public", result.Copy.SourceSchema)
	assert.Equal(t, "orders", result.Copy.SourceTable)
	assert.Equal(t, "apply-1", result.Copy.ApplyIdentifier)
	assert.Equal(t, req.DropID, result.Copy.DropID)
	assert.False(t, schemaExists(t, db, schema), "the quarantine schema goes with its table")
	assert.Equal(t, statusDropped, postgresRecordStatus(t, db, schema))

	retried, err := DropPostgres(t.Context(), db, slog.Default(), req)
	require.NoError(t, err)
	assert.True(t, retried.AlreadyDropped)
	assert.Equal(t, schema, retried.Copy.Schema)
}

// A drop refuses, changing nothing, every PostgreSQL copy that is not the
// caller's expired recorded copy, with the reason a MySQL drop gives for the
// same state.
func TestDropPostgresRefusals(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_drop_refusals")
	expired := time.Now().UTC().Add(-8 * 24 * time.Hour)

	tests := []struct {
		name   string
		table  string
		at     time.Time
		setup  func(t *testing.T, schema string)
		change func(req *DropRequest)
		reason error
	}{
		{name: "cleanup off", table: "off", at: expired, change: func(req *DropRequest) { req.Cleanup = CleanupOff }, reason: ErrCleanupOff},
		{name: "cleanup dry run", table: "dry", at: expired, change: func(req *DropRequest) { req.Cleanup = CleanupDryRun }, reason: ErrCleanupDryRun},
		{name: "another drop", table: "other", at: expired, change: func(req *DropRequest) { req.DropID = "drop_someone_else" }, reason: ErrRecordChanged},
		{name: "another source schema", table: "source", at: expired, change: func(req *DropRequest) { req.SourceSchema = "billing" }, reason: ErrRecordChanged},
		{name: "not recorded", table: "unrecorded", at: expired, setup: func(t *testing.T, schema string) {
			_, err := db.ExecContext(t.Context(), "UPDATE _pending_drops.schemabot_quarantine_log SET recorded = false WHERE quarantine_schema = $1", schema)
			require.NoError(t, err)
		}, reason: ErrRecordChanged},
		{name: "not expired", table: "young", at: time.Now().UTC().Add(-24 * time.Hour), reason: ErrCopyNotExpired},
		{name: "expected server", table: "server", at: expired, change: func(req *DropRequest) { req.ExpectedServerIdentity = "server-a" }, reason: ErrServerChanged},
		{name: "schema holds another table", table: "crowded", at: expired, setup: func(t *testing.T, schema string) {
			_, err := db.ExecContext(t.Context(), "CREATE TABLE "+pgx.Identifier{schema, "intruder"}.Sanitize()+" (id int)")
			require.NoError(t, err)
		}, reason: ErrQuarantineSchemaHoldsOtherObjects},
		{name: "restored", table: "restored", at: expired, setup: func(t *testing.T, schema string) {
			_, err := db.ExecContext(t.Context(), "ALTER TABLE "+pgx.Identifier{schema, "restored"}.Sanitize()+" SET SCHEMA public")
			require.NoError(t, err)
			_, err = db.ExecContext(t.Context(), "DROP SCHEMA "+pgx.Identifier{schema}.Sanitize())
			require.NoError(t, err)
			_, err = db.ExecContext(t.Context(), "UPDATE _pending_drops.schemabot_quarantine_log SET status = 'restored' WHERE quarantine_schema = $1", schema)
			require.NoError(t, err)
		}, reason: ErrCopyRestored},
		{name: "another table in the schema", table: "replaced", at: expired, setup: func(t *testing.T, schema string) {
			_, err := db.ExecContext(t.Context(), "DROP TABLE "+pgx.Identifier{schema, "replaced"}.Sanitize())
			require.NoError(t, err)
			_, err = db.ExecContext(t.Context(), "CREATE TABLE "+pgx.Identifier{schema, "replacement"}.Sanitize()+" (id int)")
			require.NoError(t, err)
		}, change: func(req *DropRequest) { req.Table = "replacement" }, reason: ErrRecordChanged},
		{name: "schema holds a view", table: "viewed", at: expired, setup: func(t *testing.T, schema string) {
			_, err := db.ExecContext(t.Context(), "CREATE VIEW "+pgx.Identifier{schema, "constant"}.Sanitize()+" AS SELECT 1 AS one")
			require.NoError(t, err)
		}, reason: ErrQuarantineSchemaHoldsOtherObjects},
		{name: "a view depends on the copy", table: "depended", at: expired, setup: func(t *testing.T, schema string) {
			_, err := db.ExecContext(t.Context(), "CREATE VIEW public.depended_view AS SELECT * FROM "+pgx.Identifier{schema, "depended"}.Sanitize())
			require.NoError(t, err)
		}, reason: ErrCopyHasDependents},
		{name: "no record", table: "unlogged", at: expired, setup: func(t *testing.T, schema string) {
			_, err := db.ExecContext(t.Context(), "DELETE FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1", schema)
			require.NoError(t, err)
		}, reason: ErrRecordChanged},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := quarantineRecordedPostgresCopy(t, db, tt.table, tt.at)
			if tt.setup != nil {
				tt.setup(t, schema)
			}
			before := postgresRecordStatusIfAny(t, db, schema)
			req := postgresDropRequest(schema, tt.table)
			if tt.change != nil {
				tt.change(&req)
			}

			result, err := DropPostgres(t.Context(), db, slog.Default(), req)
			require.ErrorIs(t, err, tt.reason)
			_, refused := errors.AsType[*RefusedError](err)
			assert.True(t, refused, "the drop is refused, not failed: %v", err)
			assert.Nil(t, result)
			assert.Equal(t, before, postgresRecordStatusIfAny(t, db, schema), "a refused drop leaves the record as it was")
		})
	}
}

// postgresRecordStatusIfAny returns the status of the schema's record, or ""
// when the log has none.
func postgresRecordStatusIfAny(t *testing.T, db *sql.DB, schema string) string {
	t.Helper()
	var status string
	err := db.QueryRowContext(t.Context(),
		"SELECT status FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1", schema).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return ""
	}
	require.NoError(t, err)
	return status
}

// A PostgreSQL target holds public.orders quarantined two days ago and
// recorded by a control plane, and public.users quarantined yesterday with a
// record no control plane marked. Its log also records a move whose schema
// never appeared. Someone created a table in orders' quarantine schema; a
// view over the users copy, a table with a column of the copy's array type,
// and a table whose default draws from the copy's sequence; and a policy on
// the copy itself. The list shows the two copies, newest first, each with its
// quarantine schema, its source and drop from the log, and whether it is
// recorded; the move that never landed is not listed. The stray table is not
// a copy: it is named as an object sharing orders' schema, and the three
// objects outside the users copy as objects that depend on it, since each
// keeps that copy from being dropped. Neither copy's own sequence, default or
// policy counts.
func TestListPostgresPairsEachCopyWithItsRecord(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_list")
	now := time.Now().UTC().Truncate(time.Millisecond)
	orders := quarantineRecordedPostgresCopy(t, db, "orders", now.Add(-48*time.Hour))
	users := quarantinePostgresTable(t, db, "users", now.Add(-24*time.Hour))
	_, err := db.ExecContext(t.Context(), "INSERT INTO "+pgx.Identifier{users, "users"}.Sanitize()+" (email) SELECT 'u' || g FROM generate_series(1, 50) AS g")
	require.NoError(t, err)
	require.NoError(t, RecordPostgresQuarantine(t.Context(), db, slog.Default(), "apply-1", QuarantinedTable{
		SchemaName: "public", TableName: "ghost", QuarantineSchema: QuarantineSchemaName("public", "ghost", now, 0), QuarantineTable: "ghost",
		DropID: engine.PendingDropID("apply-1", "public", "ghost"),
	}, now))
	_, err = db.ExecContext(t.Context(), "CREATE TABLE "+pgx.Identifier{orders, "scratch"}.Sanitize()+" (id int)")
	require.NoError(t, err)
	usersCopy := pgx.Identifier{users, "users"}.Sanitize()
	for _, stmt := range []string{
		"CREATE VIEW public.user_emails AS SELECT email FROM " + usersCopy,
		"CREATE TABLE public.user_lists (members " + usersCopy + "[])",
		"CREATE TABLE public.tickets (id bigint DEFAULT nextval('" + users + ".users_id_seq'))",
		"ALTER TABLE " + usersCopy + " ENABLE ROW LEVEL SECURITY",
		"CREATE POLICY own_rows ON " + usersCopy + " USING (email IS NOT NULL)",
	} {
		_, err = db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}

	copies, err := ListPostgres(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, copies, 2, "a table the move did not put in a recorded schema is not a copy")

	assert.Equal(t, users, copies[0].Schema)
	assert.Equal(t, "users", copies[0].Table)
	assert.Equal(t, "public", copies[0].SourceSchema)
	assert.Equal(t, "users", copies[0].SourceTable)
	assert.Equal(t, engine.PendingDropID("apply-1", "public", "users"), copies[0].DropID)
	assert.False(t, copies[0].Recorded)
	assert.Equal(t, now.Add(-24*time.Hour), copies[0].QuarantinedAt)
	assert.Positive(t, copies[0].Bytes)
	assert.Equal(t, []string{
		"default value for column id of table public.tickets",
		"table public.user_lists",
		"view public.user_emails",
	}, copies[0].Dependents, "each name carries its schema; the copy's own policy and column default go with it")
	assert.Empty(t, copies[0].NamespaceObjects, "the copy's identity sequence and row type go with it")

	assert.Equal(t, orders, copies[1].Schema)
	assert.Equal(t, "orders", copies[1].Table)
	assert.Equal(t, engine.PendingDropID("apply-1", "public", "orders"), copies[1].DropID)
	assert.True(t, copies[1].Recorded)
	assert.Equal(t, now.Add(-48*time.Hour), copies[1].QuarantinedAt)
	assert.Equal(t, []string{"table " + orders + ".scratch"}, copies[1].NamespaceObjects)
	assert.Empty(t, copies[1].Dependents)
	assert.True(t, copies[0].BlockersRead && copies[1].BlockersRead, "the list says it read what keeps each copy")
}

// A PostgreSQL target restored public.refunds from quarantine, but the
// restore left the quarantine schema in place because someone had created a
// table there. With the copy gone, nothing names that table as a blocker, so
// the list shows it as an unrecorded copy rather than hiding it.
func TestListPostgresShowsATableLeftInARestoredSchema(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_list_restored")
	schema := quarantineRecordedPostgresCopy(t, db, "refunds", time.Now().UTC().Add(-48*time.Hour))
	for _, stmt := range []string{
		"CREATE TABLE " + pgx.Identifier{schema, "scratch"}.Sanitize() + " (id int)",
		"ALTER TABLE " + pgx.Identifier{schema, "refunds"}.Sanitize() + " SET SCHEMA public",
		"UPDATE _pending_drops.schemabot_quarantine_log SET status = 'restored' WHERE quarantine_schema = '" + schema + "'",
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}

	copies, err := ListPostgres(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, copies, 1)
	assert.Equal(t, schema, copies[0].Schema)
	assert.Equal(t, "scratch", copies[0].Table)
	assert.Empty(t, copies[0].DropID, "the table is not the restored copy")
	assert.False(t, copies[0].Recorded)
}

// A view in use reads a copy whose retention ended. The drop finds the view
// before it runs and refuses, naming it, without waiting on the lock the
// view's reader holds: a DROP would queue behind that reader, and every later
// reader of the view behind the DROP, until its lock wait ran out.
func TestDropPostgresRefusesACopyAViewReadsWithoutLockingTheView(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_drop_busy_view")
	schema := quarantineRecordedPostgresCopy(t, db, "ledger", time.Now().UTC().Add(-8*24*time.Hour))
	_, err := db.ExecContext(t.Context(), "CREATE VIEW public.ledger_totals AS SELECT count(*) AS n FROM "+pgx.Identifier{schema, "ledger"}.Sanitize())
	require.NoError(t, err)

	reader, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Rollback() })
	var n int
	require.NoError(t, reader.QueryRowContext(t.Context(), "SELECT n FROM public.ledger_totals").Scan(&n))

	result, err := DropPostgres(t.Context(), db, slog.Default(), postgresDropRequest(schema, "ledger"))
	require.ErrorIs(t, err, ErrCopyHasDependents)
	_, refused := errors.AsType[*RefusedError](err)
	assert.True(t, refused, "the drop is refused, not failed on a lock wait: %v", err)
	assert.Contains(t, err.Error(), "objects depend on it: view public.ledger_totals")
	assert.Nil(t, result)
	assert.Equal(t, statusQuarantined, postgresRecordStatus(t, db, schema))
}

// A PostgreSQL database that never quarantined a table has no log and no
// quarantine schema, and lists no copy.
func TestListPostgresWithNoQuarantine(t *testing.T) {
	_, db := testutil.StartSharedPostgres(t, "pending_drops_pg_list_empty")
	copies, err := ListPostgres(t.Context(), db)
	require.NoError(t, err)
	assert.Empty(t, copies)
}

// quarantinePostgresTable moves public.<table> into the quarantine schema
// the apply would name for it at quarantinedAt, records the move in the
// quarantine log, and returns the schema.
func quarantinePostgresTable(t *testing.T, db *sql.DB, table string, quarantinedAt time.Time) string {
	t.Helper()
	_, err := db.ExecContext(t.Context(), "CREATE TABLE "+pgx.Identifier{"public", table}.Sanitize()+" (id bigserial PRIMARY KEY, email text)")
	require.NoError(t, err)
	quarantine := QuarantineSchemaName("public", table, quarantinedAt, 0)
	require.NoError(t, RecordPostgresQuarantine(t.Context(), db, slog.Default(), "apply-1", QuarantinedTable{
		SchemaName: "public", TableName: table, QuarantineSchema: quarantine, QuarantineTable: table,
		DropID: engine.PendingDropID("apply-1", "public", table),
	}, quarantinedAt))
	_, err = db.ExecContext(t.Context(), "CREATE SCHEMA "+pgx.Identifier{quarantine}.Sanitize()+
		"; ALTER TABLE "+pgx.Identifier{"public", table}.Sanitize()+" SET SCHEMA "+pgx.Identifier{quarantine}.Sanitize())
	require.NoError(t, err)
	return quarantine
}

func schemaExists(t *testing.T, db *sql.DB, name string) bool {
	t.Helper()
	var exists bool
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1)", name).Scan(&exists))
	return exists
}
