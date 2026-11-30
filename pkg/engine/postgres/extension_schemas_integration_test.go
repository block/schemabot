//go:build integration

package postgres

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// A database that keeps its extensions in their own schema, on a search_path
// of "$user", public, extensions, accepts an extension's type, function and
// operator class written unqualified, the way its own examples write them.
// SchemaBot resolves the schema files' names the same way: each edit plans,
// applies, and then plans no changes. That holds for a column on an existing
// table, a column default, an index's operator class, and a new table.
func TestEngineResolvesExtensionNamesTheWayTheTargetDoes(t *testing.T) {
	const database = "extension_names"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE SCHEMA extensions;
		CREATE EXTENSION hstore SCHEMA extensions;
		CREATE EXTENSION pg_trgm SCHEMA extensions;
		CREATE EXTENSION "uuid-ossp" SCHEMA extensions;
		ALTER DATABASE extension_names SET search_path = "$user", public, extensions;
		CREATE TABLE public.docs (id bigint PRIMARY KEY, title text NOT NULL)`)
	require.NoError(t, err)

	const docs = "CREATE TABLE docs (id bigint PRIMARY KEY, title text NOT NULL, extra hstore, ext_id uuid DEFAULT uuid_generate_v4());\n" +
		"CREATE INDEX docs_title_trgm ON docs USING gin (title gin_trgm_ops);"
	files := schema.SchemaFiles{"public": {Files: map[string]string{
		"docs.sql":  docs,
		"notes.sql": "CREATE TABLE notes (id bigint PRIMARY KEY, tags hstore);",
	}}}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	for _, outcome := range applyPlannedSteps(t, eng, dsn, plan) {
		require.Equal(t, engine.StateCompleted, outcome.State, outcome.ErrorMessage)
	}

	var extra, extID, opclass, tags string
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT pg_catalog.format_type(a.atttypid, a.atttypmod)
		FROM pg_catalog.pg_attribute a WHERE a.attrelid = 'public.docs'::regclass AND a.attname = 'extra'`).Scan(&extra))
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT pg_catalog.pg_get_expr(d.adbin, d.adrelid)
		FROM pg_catalog.pg_attrdef d JOIN pg_catalog.pg_attribute a ON a.attrelid = d.adrelid AND a.attnum = d.adnum
		WHERE d.adrelid = 'public.docs'::regclass AND a.attname = 'ext_id'`).Scan(&extID))
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT n.nspname || '.' || o.opcname
		FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_opclass o ON o.oid = i.indclass[0]
		JOIN pg_catalog.pg_namespace n ON n.oid = o.opcnamespace
		WHERE i.indexrelid = 'public.docs_title_trgm'::regclass`).Scan(&opclass))
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT pg_catalog.format_type(a.atttypid, a.atttypmod)
		FROM pg_catalog.pg_attribute a WHERE a.attrelid = 'public.notes'::regclass AND a.attname = 'tags'`).Scan(&tags))
	// This connection opened before the database's search_path changed, so
	// it prints each extension object qualified: each name resolved to the
	// extension's own object.
	assert.Equal(t, "extensions.hstore", extra)
	assert.Equal(t, "extensions.uuid_generate_v4()", extID)
	assert.Equal(t, "extensions.gin_trgm_ops", opclass)
	assert.Equal(t, "extensions.hstore", tags)

	replan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	assert.True(t, replan.NoChanges, "the applied tables match their files, got %+v", replan.Changes)
}

// Only the target's own search_path widens what a name resolves to. An
// extension installed in a schema that path does not reach is not found from
// psql either, so the plan refuses the file as written, naming the type.
func TestEngineLeavesAnExtensionOffTheSearchPathUnresolved(t *testing.T) {
	const database = "extension_off_path"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE SCHEMA extensions;
		CREATE EXTENSION hstore SCHEMA extensions;
		CREATE TABLE public.docs (id bigint PRIMARY KEY)`)
	require.NoError(t, err)

	files := schema.SchemaFiles{"public": {Files: map[string]string{"docs.sql": "CREATE TABLE docs (id bigint PRIMARY KEY, extra hstore);"}}}
	_, err = New().Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
	require.True(t, ok, "want a refusal, got %v", err)
	assert.Contains(t, refusal.Error(), `type "hstore" does not exist`)
}

// A new table's reviewed CREATE reads the same whatever its unqualified names
// bind to, so the plan records the extension schemas it resolved them
// against. When the target's search_path reaches different ones by the time
// the apply runs, here a schema put ahead of the one the plan used, the
// apply refuses and creates nothing, asking for a re-plan.
func TestEngineApplyRefusesWhenTheExtensionSchemasChangedSinceThePlan(t *testing.T) {
	const database = "extension_path_changed"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE SCHEMA extensions;
		CREATE SCHEMA more;
		CREATE EXTENSION hstore SCHEMA extensions;
		CREATE EXTENSION citext SCHEMA more;
		ALTER DATABASE extension_path_changed SET search_path = "$user", public, extensions`)
	require.NoError(t, err)

	files := schema.SchemaFiles{"public": {Files: map[string]string{"notes.sql": "CREATE TABLE notes (id bigint PRIMARY KEY, tags hstore);"}}}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	assert.Equal(t, `["extensions"]`, plan.Changes[0].TableChanges[0].Metadata[extensionSchemasMetadataKey])

	_, err = db.ExecContext(t.Context(), `ALTER DATABASE extension_path_changed SET search_path = "$user", public, more, extensions`)
	require.NoError(t, err)
	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateFailed, outcomes[0].State)
	assert.Contains(t, outcomes[0].ErrorMessage, "against the extension schemas extensions, but the target's search_path now reaches more, extensions; re-plan")

	var exists bool
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT pg_catalog.to_regclass('public.notes') IS NOT NULL`).Scan(&exists))
	assert.False(t, exists, "the refused apply creates nothing")
}

// The approval comparison replays every version of a file the way the plan
// does, so a file that names an extension's type unqualified compares on its
// statements rather than failing to run and counting as changed.
func TestEngineCompareSchemaFileChangeResolvesExtensionNames(t *testing.T) {
	const database = "extension_compare"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE SCHEMA extensions;
		CREATE EXTENSION hstore SCHEMA extensions;
		ALTER DATABASE extension_compare SET search_path = "$user", public, extensions`)
	require.NoError(t, err)

	eng := NewForTarget(0, 0, database, &engine.Credentials{DSN: dsn})
	resp, err := eng.CompareSchemaFileChange(t.Context(), &ternv1.CompareSchemaFileChangeRequest{
		Database: database, Type: "postgres", Environment: "test",
		ApprovedBase: "CREATE TABLE docs (id bigint PRIMARY KEY, extra hstore);",
		Approved:     "CREATE TABLE docs (id bigint PRIMARY KEY, extra hstore, note text);",
		HeadBase:     "CREATE TABLE docs (id bigint PRIMARY KEY, extra hstore, total bigint);",
		Head:         "CREATE TABLE docs (id bigint PRIMARY KEY, extra hstore, total bigint, note text);",
	})
	require.NoError(t, err)
	assert.True(t, resp.GetSame(), resp.GetReason())
}

// A namespace can hold an extension beside the application's own objects.
// The plan runs the namespace's files there, so their unqualified names
// resolve to its own objects first, and the namespace is not an extension
// schema. The approval comparison replays the files in the same namespace, so
// a default that calls the application's make_id() beside the namespace's own
// hstore compares on its statements rather than being refused.
func TestEngineCompareSchemaFileChangeRunsTheFileInItsNamespace(t *testing.T) {
	const database = "extension_namespace_compare"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE SCHEMA app;
		CREATE EXTENSION hstore SCHEMA app;
		CREATE FUNCTION app.make_id() RETURNS bigint LANGUAGE sql AS 'SELECT 1';
		ALTER DATABASE extension_namespace_compare SET search_path = "$user", public, app`)
	require.NoError(t, err)

	docs := func(columns string) string {
		return "CREATE TABLE docs (id bigint PRIMARY KEY DEFAULT make_id(), extra hstore" + columns + ");"
	}
	eng := NewForTarget(0, 0, database, &engine.Credentials{DSN: dsn})
	resp, err := eng.CompareSchemaFileChange(t.Context(), &ternv1.CompareSchemaFileChangeRequest{
		Database: database, Type: "postgres", Environment: "test", Namespace: "app",
		ApprovedBase: docs(""),
		Approved:     docs(", note text"),
		HeadBase:     docs(", total bigint"),
		Head:         docs(", total bigint, note text"),
	})
	require.NoError(t, err)
	assert.True(t, resp.GetSame(), resp.GetReason())
}

// A schema the target keeps extensions in can also hold the application's own
// objects. The schema files may use only an extension's objects there, so a
// column default that resolves to the application's make_id() refuses the
// plan and names the function, on an existing table and on a new one, while a
// new table that uses only the extension's type plans.
func TestEnginePlanRefusesAnApplicationObjectInAnExtensionSchema(t *testing.T) {
	const database = "extension_mixed"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE SCHEMA extensions;
		CREATE EXTENSION hstore SCHEMA extensions;
		CREATE FUNCTION extensions.make_id() RETURNS bigint LANGUAGE sql AS 'SELECT 1';
		ALTER DATABASE extension_mixed SET search_path = "$user", public, extensions;
		CREATE TABLE public.docs (id bigint PRIMARY KEY)`)
	require.NoError(t, err)

	plan := func(files map[string]string) (*engine.PlanResult, error) {
		return New().Plan(t.Context(), &engine.PlanRequest{Database: database,
			SchemaFiles: schema.SchemaFiles{"public": {Files: files}}, Credentials: &engine.Credentials{DSN: dsn}})
	}
	const docs = "CREATE TABLE docs (id bigint PRIMARY KEY);"
	for name, files := range map[string]map[string]string{
		"existing table": {"docs.sql": "CREATE TABLE docs (id bigint PRIMARY KEY, n bigint DEFAULT make_id());"},
		"new table":      {"docs.sql": docs, "notes.sql": "CREATE TABLE notes (id bigint PRIMARY KEY DEFAULT make_id(), tags hstore);"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := plan(files)
			refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
			require.True(t, ok, "want a refusal, got %v", err)
			assert.Contains(t, refusal.Error(), "the table uses an object in an extension schema that no extension installs: function make_id() in schema extensions")
		})
	}

	result, err := plan(map[string]string{"docs.sql": docs, "notes.sql": "CREATE TABLE notes (id bigint PRIMARY KEY, tags hstore);"})
	require.NoError(t, err)
	require.Len(t, result.Changes, 1)
	require.Len(t, result.Changes[0].TableChanges, 1)
	assert.Equal(t, "notes", result.Changes[0].TableChanges[0].Table)
	assert.Equal(t, ddl.StatementCreateTable, result.Changes[0].TableChanges[0].Operation)
}

// The plan cannot see an object that moves after it. Here the reviewed
// create's make_id() resolved to the application's function in public when
// it was planned, and by the time the apply runs that function lives in the
// extension schema instead. The create refuses with a detail that names the
// function and what to change, creates nothing, and is not retried.
func TestEngineApplyRefusesAnApplicationObjectMovedIntoAnExtensionSchema(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "app")
	_, err := db.ExecContext(t.Context(), `
		CREATE SCHEMA extensions;
		CREATE EXTENSION hstore SCHEMA extensions;
		CREATE FUNCTION public.make_id() RETURNS bigint LANGUAGE sql AS 'SELECT 1';
		ALTER DATABASE app SET search_path = "$user", public, extensions`)
	require.NoError(t, err)

	files := schema.SchemaFiles{"public": {Files: map[string]string{"notes.sql": "CREATE TABLE notes (id bigint PRIMARY KEY DEFAULT make_id(), tags hstore);"}}}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: "app", SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)

	_, err = db.ExecContext(t.Context(), `
		DROP FUNCTION public.make_id();
		CREATE FUNCTION extensions.make_id() RETURNS bigint LANGUAGE sql AS 'SELECT 1'`)
	require.NoError(t, err)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateFailed, outcomes[0].State)
	assert.Equal(t, `table "notes" uses function make_id() in extension schema "extensions", which no extension installs; `+
		"move the object out of that schema, or stop listing the schema as an extension schema, then re-plan against the current schema",
		outcomes[0].ErrorMessage)
	var exists bool
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT to_regclass('public.notes') IS NOT NULL").Scan(&exists))
	assert.False(t, exists)
}
