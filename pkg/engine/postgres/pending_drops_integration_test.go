//go:build integration

package postgres

import (
	"context"
	"database/sql"
	"log/slog"
	"testing"
	"time"

	"github.com/block/pg-sprite/pkg/executor"
	"github.com/block/pg-sprite/pkg/progress"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/schema"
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
	assert.Equal(t, []engine.MovedCopy{{
		SourceNamespace:     "public",
		SourceTable:         "legacy_users",
		QuarantineNamespace: quarantine,
		QuarantineTable:     "legacy_users",
		DropID:              engine.PendingDropID("apply-quarantine-1", "public", "legacy_users"),
		QuarantinedAt:       quarantinedAt,
	}}, outcome.MovedCopies, "the apply reports the copy, so the control plane records and expires it")
}

// A developer deletes the schema file of legacy_users on a deployment with
// pending drops on. The plan still marks the drop unsafe, since the
// application loses the table at once, but says the rows are kept in
// quarantine and can be restored, not that every row is deleted. The same
// plan on a deployment with pending drops off says the rows are deleted.
func TestEnginePlanSaysAQuarantinedDropKeepsItsRows(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_plan_reason")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	plan := func(eng *Engine) engine.TableChange {
		t.Helper()
		result, err := eng.Plan(t.Context(), &engine.PlanRequest{
			Database: "app",
			SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
				"users.sql": "CREATE TABLE users (id bigint PRIMARY KEY)",
			}}},
			Credentials: &engine.Credentials{DSN: dsn},
		})
		require.NoError(t, err)
		require.Len(t, result.Changes, 1)
		require.Len(t, result.Changes[0].TableChanges, 1)
		return result.Changes[0].TableChanges[0]
	}

	quarantined := plan(New().WithPendingDrops(true))
	assert.True(t, quarantined.IsUnsafe)
	assert.Equal(t, `statement drops table "legacy_users": the application loses the table at once, and its rows are kept in quarantine, where they can be restored until its retention ends`, quarantined.UnsafeReason)

	dropped := plan(New())
	assert.Equal(t, `statement drops table "legacy_users": every row in it is deleted, and reverting the schema file creates the table again empty`, dropped.UnsafeReason)
}

// A data plane drives the apply under an apply identifier of its own, and its
// target names the schema differently from the schema repository. The copy
// still carries the drop ID the admitting control plane recorded, derived
// from that control plane's apply and the repository's schema name, so the
// control plane finds its pending drop and expires the copy.
func TestEngineNamesADataPlaneCopyByTheControlPlaneDrop(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_engine_origin")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	result := planUndeclaredDrops(t, dsn)
	eng := New().WithPendingDrops(true)
	accepted, err := eng.Apply(t.Context(), &engine.ApplyRequest{
		Database:              "app",
		ApplyIdentifier:       "apply-dataplane-1",
		OriginApplyIdentifier: "apply-control-1",
		CanonicalSchemas:      map[string]string{"public": "storefront"},
		Changes:               result.Changes,
		Credentials:           &engine.Credentials{DSN: dsn},
		ResumeState:           &engine.ResumeState{MigrationContext: "apply-dataplane-1"},
	})
	require.NoError(t, err)
	require.True(t, accepted.Accepted, accepted.Message)
	outcome := awaitPostgresProgressFor(t, eng, "apply-dataplane-1")
	require.Equal(t, engine.StateCompleted, outcome.State, outcome.ErrorMessage)

	want := engine.PendingDropID("apply-control-1", "storefront", "legacy_users")
	require.Len(t, outcome.MovedCopies, 1)
	assert.Equal(t, want, outcome.MovedCopies[0].DropID, "the copy is named by the control plane's drop")
	var recordedDropID, applyIdentifier string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT drop_identifier, apply_identifier FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1",
		outcome.MovedCopies[0].QuarantineNamespace).Scan(&recordedDropID, &applyIdentifier))
	assert.Equal(t, want, recordedDropID, "the quarantine log records the control plane's drop")
	assert.Equal(t, "apply-dataplane-1", applyIdentifier, "the move still belongs to the apply this target drives")
}

// applyLegacyUsersDrop applies the drop of public.legacy_users through eng
// with pending drops on and returns the copy the apply reports.
func applyLegacyUsersDrop(t *testing.T, eng *Engine, dsn, applyIdentifier string) engine.MovedCopy {
	t.Helper()
	result := planUndeclaredDrops(t, dsn)
	accepted, err := eng.Apply(t.Context(), &engine.ApplyRequest{
		Database:        "app",
		ApplyIdentifier: applyIdentifier,
		Changes:         result.Changes,
		Credentials:     &engine.Credentials{DSN: dsn},
		ResumeState:     &engine.ResumeState{MigrationContext: applyIdentifier},
	})
	require.NoError(t, err)
	require.True(t, accepted.Accepted, accepted.Message)
	outcome := awaitPostgresProgressFor(t, eng, applyIdentifier)
	require.Equal(t, engine.StateCompleted, outcome.State, outcome.ErrorMessage)
	require.Len(t, outcome.MovedCopies, 1)
	return outcome.MovedCopies[0]
}

// A control plane records the copy an apply reports, and once the copy's
// retention passes it drops it through the engine, as it does on MySQL: the
// settle marks the copy recorded, the list shows it, and the drop removes
// the table with its quarantine schema.
func TestEngineExpiresAQuarantinedTable(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_engine_expire")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	eng := New().WithPendingDrops(true)
	copied := applyLegacyUsersDrop(t, eng, dsn, "apply-expire-1")
	creds := &engine.Credentials{DSN: dsn}

	settled, err := eng.SettlePendingDrop(t.Context(), &engine.SettlePendingDropRequest{
		Credentials: creds, Database: "app", Environment: "staging",
		SourceNamespace: "public", SourceTable: "legacy_users", DropID: copied.DropID,
		Mode: engine.PendingDropSettleFinal, Record: true,
	})
	require.NoError(t, err)
	require.Equal(t, engine.PendingDropSettleMoved, settled.Outcome)
	assert.Equal(t, copied.QuarantineNamespace, settled.Copy.QuarantineNamespace)

	listed, err := eng.ListPendingDrops(t.Context(), creds)
	require.NoError(t, err)
	require.Len(t, listed, 1)
	assert.Equal(t, copied.QuarantineNamespace, listed[0].QuarantineNamespace)
	assert.Equal(t, "legacy_users", listed[0].Table)
	assert.Equal(t, "public", listed[0].SourceNamespace)
	assert.Equal(t, "apply-expire-1", listed[0].ApplyIdentifier)
	assert.True(t, listed[0].Recorded, "the settle marked the copy recorded")

	dropped, err := eng.DropPendingDrop(t.Context(), &engine.DropPendingDropRequest{
		Credentials: creds, Database: "app", Environment: "staging",
		SourceNamespace: "public", QuarantineNamespace: copied.QuarantineNamespace,
		Table: "legacy_users", DropID: copied.DropID,
		Retention: time.Nanosecond, Cleanup: engine.PendingDropsCleanupDrops,
	})
	require.NoError(t, err)
	assert.Empty(t, dropped.ServerIdentity, "a PostgreSQL target reports no server identity")
	assert.Empty(t, quarantineSchemas(t, db), "the drop removes the quarantine schema with its table")
}

// An operator restores the table an apply quarantined: the restore moves it
// back into public under its own name, and the quarantine is empty again.
func TestEngineRestoresAQuarantinedTable(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_engine_restore")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY);
		INSERT INTO public.legacy_users VALUES (1)`)
	require.NoError(t, err)
	eng := New().WithPendingDrops(true)
	copied := applyLegacyUsersDrop(t, eng, dsn, "apply-restore-1")

	restored, err := eng.RestorePendingDrop(t.Context(), &engine.RestorePendingDropRequest{
		Credentials: &engine.Credentials{DSN: dsn}, Database: "app", Environment: "staging",
		DropID: copied.DropID, Namespaces: []string{"public"},
		Tables: []string{"legacy_users"}, QuarantineNamespaces: []string{copied.QuarantineNamespace},
	})
	require.NoError(t, err)
	require.Len(t, restored.Copies, 1)
	assert.Equal(t, copied.QuarantineNamespace, restored.Copies[0].QuarantineNamespace)
	assert.True(t, testutil.PostgresTableExists(t, db, "public", "legacy_users"), "the table is back in public")
	var rows int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT count(*) FROM public.legacy_users").Scan(&rows))
	assert.Equal(t, 1, rows, "the restored table keeps its rows")
	assert.Empty(t, quarantineSchemas(t, db), "the restore leaves no quarantine schema behind")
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
	require.NoError(t, pendingdrops.RecordPostgresQuarantine(t.Context(), db, slog.Default(), "apply-other", pendingdrops.QuarantinedTable{
		SchemaName: "billing", TableName: "legacy_users", QuarantineSchema: names[1], QuarantineTable: "legacy_users",
		DropID: engine.PendingDropID("apply-other", "billing", "legacy_users"),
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

	moved := pendingdrops.QuarantinedTable{SchemaName: "public", TableName: "legacy_users", QuarantineSchema: names[2], QuarantineTable: "legacy_users",
		DropID: engine.PendingDropID("apply-quarantine-2", "public", "legacy_users")}
	var recordedDropID string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT drop_identifier FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1", names[2]).Scan(&recordedDropID))
	assert.Equal(t, moved.DropID, recordedDropID, "the move records the drop it belongs to")
	require.NoError(t, pendingdrops.RecordPostgresQuarantine(t.Context(), db, slog.Default(), "apply-quarantine-2", moved, now), "a retry of the same record converges")
	other := moved
	other.DropID = engine.PendingDropID("apply-other", "public", "legacy_users")
	require.ErrorIs(t, pendingdrops.RecordPostgresQuarantine(t.Context(), db, slog.Default(), "apply-other", other, now), pendingdrops.ErrQuarantineNameTaken)
}

// legacyUsersQuarantine plans the drop of public.legacy_users, the one table
// the plan's schema files leave out, and returns it as the quarantine an
// apply named applyIdentifier would run, with a pool on the target.
func legacyUsersQuarantine(t *testing.T, dsn, applyIdentifier string) (nativeApply, *pgxpool.Pool) {
	t.Helper()
	result := planUndeclaredDrops(t, dsn)
	require.Len(t, result.Changes[0].TableChanges, 1)
	definition := result.Changes[0].TableChanges[0].Metadata[reviewedTableDropMetadataKey]
	require.NotEmpty(t, definition)
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return nativeApply{
		database: "app", namespace: "public", table: "legacy_users",
		droppedTable: definition, applyIdentifier: applyIdentifier, quarantineDrop: true,
	}, pool
}

// newDropTracker returns a progress tracker for one table drop.
func newDropTracker(t *testing.T) *progress.Tracker {
	t.Helper()
	tracker, err := progress.NewTracker(progress.WallClock{})
	require.NoError(t, err)
	return tracker
}

// legacy_users references users, and the operator applies its drop with
// pending drops on. Afterwards the users row it referenced can be deleted,
// as it could after a plain drop: the quarantined copy keeps its rows, but
// no longer constrains the live schema.
func TestEngineApplyQuarantineDoesNotBlockDeletesOnTheReferencedTable(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_outgoing_fk")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY, user_id bigint REFERENCES public.users (id));
		INSERT INTO public.users VALUES (1);
		INSERT INTO public.legacy_users VALUES (1, 1)`)
	require.NoError(t, err)

	result := planUndeclaredDrops(t, dsn)
	eng := New().WithPendingDrops(true)
	accepted, err := eng.Apply(t.Context(), &engine.ApplyRequest{
		Database: "app", ApplyIdentifier: "apply-quarantine-fk", Changes: result.Changes,
		Credentials: &engine.Credentials{DSN: dsn}, ResumeState: &engine.ResumeState{MigrationContext: "pending-drops-fk"},
	})
	require.NoError(t, err)
	require.True(t, accepted.Accepted, accepted.Message)
	outcome := awaitPostgresProgressFor(t, eng, "pending-drops-fk")
	require.Equal(t, engine.StateCompleted, outcome.State, outcome.ErrorMessage)

	schemas := quarantineSchemas(t, db)
	require.Len(t, schemas, 1)
	var rows int
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT count(*) FROM "`+schemas[0]+`".legacy_users`).Scan(&rows))
	assert.Equal(t, 1, rows, "the quarantined table keeps its rows")
	_, err = db.ExecContext(t.Context(), `DELETE FROM public.users WHERE id = 1`)
	require.NoError(t, err, "the referenced row is deletable, as it would be after a drop")
}

// A view reads legacy_users, so its drop would be refused. The quarantine is
// refused the same way: the table stays in public with its rows, and no
// quarantine schema is created.
func TestQuarantineTableIsRefusedWhereTheDropWouldBe(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_refused")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY);
		INSERT INTO public.legacy_users VALUES (1)`)
	require.NoError(t, err)
	change, pool := legacyUsersQuarantine(t, dsn, "apply-quarantine-refused")
	_, err = db.ExecContext(t.Context(), `CREATE VIEW public.legacy_user_ids AS SELECT id FROM public.legacy_users`)
	require.NoError(t, err)

	err = executeTableDrop(t.Context(), pool, change, newDropTracker(t), slog.Default())
	require.ErrorIs(t, err, executor.ErrDroppedTableHasDependents)
	r, known := refusalForOutcome(executor.OutcomeCode(err), change.table)
	require.True(t, known)
	require.NotNil(t, r, "the apply refuses rather than retrying")
	assert.True(t, testutil.PostgresTableExists(t, db, "public", "legacy_users"), "the table stays where it was")
	assert.Empty(t, quarantineSchemas(t, db), "nothing is moved, so no quarantine schema is made")
}

// An apply's move landed but the apply never learned it, so the drive runs
// the step again. The table is already gone from public, so the step
// completes without moving anything, the table stays in the schema the
// first attempt recorded for it, and the step reports that copy, since no
// poll of the first attempt may have named it.
func TestQuarantineTableReplayedAfterTheMoveLandedCompletes(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_replay")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	change, pool := legacyUsersQuarantine(t, dsn, "apply-quarantine-replay")

	var reported []engine.MovedCopy
	change.reportMovedCopy = func(copied engine.MovedCopy) { reported = append(reported, copied) }

	require.NoError(t, executeTableDrop(t.Context(), pool, change, newDropTracker(t), slog.Default()))
	schemas := quarantineSchemas(t, db)
	require.Len(t, schemas, 1)
	require.Len(t, reported, 1)
	first := reported[0]
	assert.Equal(t, schemas[0], first.QuarantineNamespace)

	reported = nil
	require.NoError(t, executeTableDrop(t.Context(), pool, change, newDropTracker(t), slog.Default()), "the replay completes")
	assert.Equal(t, schemas, quarantineSchemas(t, db), "the replay creates no second quarantine schema")
	assert.Equal(t, []engine.MovedCopy{first}, reported, "the replay reports the copy the first attempt moved")
	assert.True(t, testutil.PostgresTableExists(t, db, schemas[0], "legacy_users"), "the table stays where the first attempt moved it")
	var recordedApply string
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT apply_identifier FROM _pending_drops.schemabot_quarantine_log WHERE quarantine_schema = $1", schemas[0]).Scan(&recordedApply))
	assert.Equal(t, "apply-quarantine-replay", recordedApply, "the first attempt's record still ties the schema to its apply")
}

// A schema change that names no apply still quarantines the table, but there
// is no apply to tie it to, so nothing is written to the quarantine log.
func TestQuarantineTableWithNoApplyIdentifierMovesTheTableUnrecorded(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_no_apply")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	change, pool := legacyUsersQuarantine(t, dsn, "")

	require.NoError(t, executeTableDrop(t.Context(), pool, change, newDropTracker(t), slog.Default()))
	schemas := quarantineSchemas(t, db)
	require.Len(t, schemas, 1)
	assert.True(t, testutil.PostgresTableExists(t, db, schemas[0], "legacy_users"))
	var logTable sql.NullString
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT to_regclass('_pending_drops.schemabot_quarantine_log')::text").Scan(&logTable))
	assert.False(t, logTable.Valid, "no quarantine log is created when no apply is named")
}

// The apply's pool allows one connection. The cleanup lock takes connections
// of its own, so the quarantine still runs: the lock never holds the only
// slot the move needs.
func TestQuarantineTableRunsOnAOneConnectionPool(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "pending_drops_one_conn")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		CREATE TABLE public.legacy_users (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	change, _ := legacyUsersQuarantine(t, dsn, "apply-quarantine-one-conn")
	config, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	config.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(t.Context(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	require.NoError(t, executeTableDrop(ctx, pool, change, newDropTracker(t), slog.Default()))
	schemas := quarantineSchemas(t, db)
	require.Len(t, schemas, 1)
	assert.True(t, testutil.PostgresTableExists(t, db, schemas[0], "legacy_users"))
}
