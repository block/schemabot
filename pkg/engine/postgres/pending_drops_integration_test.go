//go:build integration

package postgres

import (
	"database/sql"
	"log/slog"
	"testing"
	"time"

	"github.com/block/pg-sprite/pkg/progress"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/testutil"
)

// quarantineSchemas lists the schemas on the target whose names carry the
// quarantine prefix, in name order.
func quarantineSchemas(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(),
		"SELECT nspname FROM pg_catalog.pg_namespace WHERE starts_with(nspname, $1) ORDER BY nspname", pendingdrops.QuarantineSchemaPrefix)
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

// An operator deletes the schema file of legacy_users and applies the drop
// on a deployment with pending drops on. The table leaves public with its
// rows and index intact, in a quarantine schema of its own whose name says
// when it was quarantined, and the target's quarantine log ties that schema
// to the apply and the table it came from.
func TestEngineApplyQuarantinesADroppedTableWithPendingDrops(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_apply")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY, email text);
		CREATE INDEX legacy_users_email ON public.legacy_users (email);
		INSERT INTO public.legacy_users VALUES (1, 'a@example.com'), (2, 'b@example.com')`)
	require.NoError(t, err)

	result := planUndeclaredDrops(t, dsn)
	eng := New().WithPendingDrops(true)
	before := time.Now()
	accepted, err := eng.Apply(t.Context(), &engine.ApplyRequest{
		Database:        "app",
		ApplyIdentifier: "apply-quarantine-1",
		Changes:         result.Changes,
		Credentials:     &engine.Credentials{DSN: dsn},
		ResumeState:     &engine.ResumeState{MigrationContext: "pending-drops-apply"},
	})
	require.NoError(t, err)
	require.True(t, accepted.Accepted, accepted.Message)
	outcome := awaitPostgresProgressFor(t, eng, "pending-drops-apply")
	require.Equal(t, engine.StateCompleted, outcome.State, outcome.ErrorMessage)

	assert.False(t, testutil.PostgresTableExists(t, db, "public", "legacy_users"), "the table leaves its schema")
	schemas := quarantineSchemas(t, db)
	require.Len(t, schemas, 1)
	quarantine := schemas[0]
	quarantinedAt, ok := pendingdrops.ParseQuarantineSchemaTimestamp(quarantine)
	require.True(t, ok, "the quarantine schema %q must carry its timestamp", quarantine)
	assert.WithinRange(t, quarantinedAt, before.Add(-time.Millisecond), time.Now())
	assert.True(t, testutil.PostgresTableExists(t, db, quarantine, "legacy_users"), "the table keeps its name in the quarantine schema")

	var rows int
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT count(*) FROM "`+quarantine+`".legacy_users`).Scan(&rows))
	assert.Equal(t, 2, rows, "the quarantined table keeps its rows")
	var indexSchema string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT schemaname FROM pg_catalog.pg_indexes WHERE indexname = 'legacy_users_email'").Scan(&indexSchema))
	assert.Equal(t, quarantine, indexSchema, "the table's index moves with it")

	var sourceSchema, sourceTable, applyIdentifier string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT source_schema, source_table, apply_identifier FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1",
		quarantine).Scan(&sourceSchema, &sourceTable, &applyIdentifier))
	assert.Equal(t, []string{"public", "legacy_users", "apply-quarantine-1"}, []string{sourceSchema, sourceTable, applyIdentifier})
	assert.True(t, testutil.PostgresTableExists(t, db, "public", "users"), "the declared table stays")
}

// The first name the quarantine would use is already a schema on the
// target, and the second is recorded in the quarantine log for another
// table. Neither is touched: the table moves under the third name, and its
// record names the third schema. Recording that quarantine again for the
// same apply is accepted, and recording it for another apply is refused.
func TestQuarantineTableTriesTheNextNameWhenOneIsTaken(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_taken_names")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY);
		INSERT INTO public.legacy_users VALUES (1)`)
	require.NoError(t, err)
	result := planUndeclaredDrops(t, dsn)
	definition := result.Changes[0].TableChanges[0].Metadata[reviewedTableDropMetadataKey]
	require.NotEmpty(t, definition)

	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	now := time.Date(2026, 12, 9, 10, 30, 0, 123*int(time.Millisecond), time.UTC)
	names := []string{
		pendingdrops.QuarantineSchemaName("public", "legacy_users", now, 0),
		pendingdrops.QuarantineSchemaName("public", "legacy_users", now, 1),
		pendingdrops.QuarantineSchemaName("public", "legacy_users", now, 2),
	}
	_, err = db.ExecContext(t.Context(), `CREATE SCHEMA "`+names[0]+`"`)
	require.NoError(t, err)
	require.NoError(t, pendingdrops.RecordPostgresQuarantine(t.Context(), pool, "apply-other", pendingdrops.QuarantinedTable{
		SchemaName: "billing", TableName: "legacy_users", QuarantineSchema: names[1], QuarantineTable: "legacy_users",
	}, now))

	tracker, err := progress.NewTracker(progress.WallClock{})
	require.NoError(t, err)
	change := nativeApply{
		database: "app", namespace: "public", table: "legacy_users",
		droppedTable: definition, applyIdentifier: "apply-quarantine-2", quarantineDrop: true,
	}
	require.NoError(t, quarantineTable(t.Context(), pool, change, tracker, slog.Default(), now))

	assert.False(t, testutil.PostgresTableExists(t, db, "public", "legacy_users"))
	assert.False(t, testutil.PostgresTableExists(t, db, names[0], "legacy_users"), "the existing schema is left alone")
	assert.True(t, testutil.PostgresTableExists(t, db, names[2], "legacy_users"), "the table moves under the first free name")
	assert.ElementsMatch(t, []string{names[0], names[2]}, quarantineSchemas(t, db), "the move creates only the schema it uses")
	var recordedApply string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT apply_identifier FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1", names[2]).Scan(&recordedApply))
	assert.Equal(t, "apply-quarantine-2", recordedApply)

	moved := pendingdrops.QuarantinedTable{SchemaName: "public", TableName: "legacy_users", QuarantineSchema: names[2], QuarantineTable: "legacy_users"}
	require.NoError(t, pendingdrops.RecordPostgresQuarantine(t.Context(), pool, "apply-quarantine-2", moved, now), "a retry of the same record converges")
	require.ErrorIs(t, pendingdrops.RecordPostgresQuarantine(t.Context(), pool, "apply-other", moved, now), pendingdrops.ErrQuarantineNameTaken)
}
