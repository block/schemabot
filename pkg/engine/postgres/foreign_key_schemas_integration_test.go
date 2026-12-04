//go:build integration

package postgres

import (
	"maps"
	"testing"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/block/pg-sprite/pkg/statement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// platformAuthSchema stands in for a schema a hosting platform owns and no
// schema file manages: its users table is the one an application's
// profiles reference.
const platformAuthSchema = `
	CREATE SCHEMA auth;
	CREATE TABLE auth.users (id uuid PRIMARY KEY, email text NOT NULL);
	CREATE SCHEMA app;`

// An application table whose foreign key references a table in a schema no
// schema file manages, such as a hosting platform's users, pulls with the
// reference schema-qualified. The pulled files plan nothing against the same
// database, and a change to one captures a rollback baseline that carries the
// key.
func TestPullAndPlanAForeignKeyIntoAnUnmanagedSchema(t *testing.T) {
	const database = "fk_unmanaged_pull_test"
	eng, credentials := pullForeignKeyTarget(t, database, platformAuthSchema+`
		CREATE TABLE app.profiles (id bigint PRIMARY KEY, user_id uuid NOT NULL REFERENCES auth.users (id) ON DELETE CASCADE)`)

	response, err := eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Namespace: "app"})
	require.NoError(t, err)
	pulled := response.Namespaces["app"]
	require.NotNil(t, pulled)
	assert.Empty(t, pulled.SkippedTables)
	require.Contains(t, pulled.Tables, "profiles")
	assert.Contains(t, pulled.Tables["profiles"], `REFERENCES auth.users(id) ON DELETE CASCADE`)

	files := pulledSchemaFiles(response)
	unchanged, err := New().Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: credentials})
	require.NoError(t, err)
	assert.Empty(t, unchanged.Changes, "the pulled files describe the database, the key included, so they plan nothing")

	files["app"].Files["profiles.sql"] = withColumn(t, pulled.Tables["profiles"], `"user_id" uuid NOT NULL`, `"bio" text`)
	planned, err := New().Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: credentials})
	require.NoError(t, err)
	require.Len(t, planned.Changes, 1)
	require.Len(t, planned.Changes[0].TableChanges, 1)
	assert.Contains(t, planned.Changes[0].TableChanges[0].DDL, "bio")
	assert.Empty(t, planned.Changes[0].RollbackBlockers, "the key into the unmanaged schema renders in the rollback baseline")
	assert.Contains(t, planned.Changes[0].OriginalFiles["profiles.sql"], `REFERENCES auth.users(id) ON DELETE CASCADE`)
}

// A foreign key a schema file adds into a schema no schema file manages
// plans as any foreign key does, added NOT VALID and then validated, and
// applies bound to the live referenced table, not to a copy.
func TestApplyAForeignKeyIntoAnUnmanagedSchema(t *testing.T) {
	const database = "fk_unmanaged_apply_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), platformAuthSchema+`
		CREATE TABLE app.profiles (id bigint PRIMARY KEY, user_id uuid NOT NULL)`)
	require.NoError(t, err)
	credentials := &engine.Credentials{DSN: dsn}

	files := schema.SchemaFiles{"app": {Files: map[string]string{
		"profiles.sql": `CREATE TABLE profiles (id bigint PRIMARY KEY, user_id uuid NOT NULL REFERENCES auth.users (id))`,
	}}}
	eng := New()
	planned, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: credentials})
	require.NoError(t, err)
	require.Len(t, planned.Changes, 1)
	steps := planned.Changes[0].TableChanges
	require.Len(t, steps, 2, "the key is added NOT VALID, then validated in a step of its own")
	assert.Equal(t, "profiles", steps[0].Table)
	assert.Contains(t, steps[0].DDL, "FOREIGN KEY (user_id) REFERENCES auth.users (id) NOT VALID")
	assert.Contains(t, steps[1].DDL, "VALIDATE CONSTRAINT")

	outcomes := applyPlannedSteps(t, eng, dsn, planned)
	require.Len(t, outcomes, 2)
	for _, outcome := range outcomes {
		assert.Equal(t, engine.StateCompleted, outcome.State, outcome.ErrorMessage)
	}

	var referenced string
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT confrelid::regclass::text FROM pg_catalog.pg_constraint
		WHERE conrelid = 'app.profiles'::regclass AND contype = 'f'`).Scan(&referenced))
	assert.Equal(t, "auth.users", referenced)
}

// A foreign key may reach only a schema no schema file manages. One into
// another namespace the plan manages, into a schema the target lacks, or
// into a schema SchemaBot or the server reserves is refused as a plan
// refusal, with what to change. So is one into public, from public itself
// or from another namespace, since public is on every plan's search path.
// A file that also declares row security is held to the same rule.
func TestPlanRefusesAForeignKeyIntoASchemaItMayNotReach(t *testing.T) {
	const database = "fk_unreachable_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), platformAuthSchema+`
		CREATE SCHEMA billing;
		CREATE TABLE billing.accounts (id bigint PRIMARY KEY);
		CREATE TABLE public.users (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	credentials := &engine.Credentials{DSN: dsn}
	billing := map[string]string{"accounts.sql": `CREATE TABLE accounts (id bigint PRIMARY KEY)`}

	tests := []struct {
		name      string
		namespace string
		reference string
		managed   schema.SchemaFiles
		sentinel  error
		wantErr   string
	}{
		{
			name:      "another managed namespace",
			reference: "billing.accounts (id)",
			managed:   schema.SchemaFiles{"billing": {Files: billing}},
			sentinel:  errForeignKeyIntoManagedNamespace,
			wantErr:   `the foreign key on "orders" references "billing"."accounts", and "billing" has schema files of its own`,
		},
		{
			name:      "a schema the target lacks",
			reference: "ledger.entries (id)",
			sentinel:  errForeignKeyIntoMissingSchema,
			wantErr:   `references "ledger"."entries", and schema "ledger" does not exist on the target. Create the schema and its table on the target first, or remove the key`,
		},
		{
			name:      "public from another namespace",
			reference: "public.users (id)",
			sentinel:  schemadiff.ErrForeignKeySchemaNotAllowed,
		},
		{
			name:      "public from public, qualified",
			namespace: "public",
			reference: "public.users (id)",
			sentinel:  schemadiff.ErrForeignKeySchemaNotAllowed,
		},
		{
			name:      "a schema SchemaBot reserves",
			reference: "_jobs.runs (id)",
			sentinel:  errForeignKeyIntoReservedSchema,
			wantErr:   `the foreign key on "orders" references "_jobs"."runs". Remove the key`,
		},
		{
			name:      "a system schema",
			reference: "pg_catalog.pg_class (oid)",
			sentinel:  statement.ErrForeignKeyIntoSystemSchema,
			wantErr:   `app/orders.sql, line 1: A foreign key cannot reference a table in a system schema`,
		},
	}
	security := map[string]string{
		"without row security": "",
		"with row security":    "\nALTER TABLE orders ENABLE ROW LEVEL SECURITY;\nCREATE POLICY readers ON orders FOR SELECT USING (true);\n",
	}
	for _, tt := range tests {
		for kind, rowSecurity := range security {
			t.Run(tt.name+" "+kind, func(t *testing.T) {
				namespace := tt.namespace
				if namespace == "" {
					namespace = "app"
				}
				files := schema.SchemaFiles{namespace: {Files: map[string]string{
					"orders.sql": `CREATE TABLE orders (id bigint PRIMARY KEY, ref_id bigint REFERENCES ` + tt.reference + `);` + rowSecurity,
				}}}
				maps.Copy(files, tt.managed)
				_, err := New().Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: credentials})
				require.Error(t, err)
				assert.True(t, engine.IsPlanRefused(err), "the refusal must be typed: %v", err)
				assert.ErrorIs(t, err, tt.sentinel)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.NotContains(t, err.Error(), "add a schema file for the referenced table",
					"the referenced table exists, so declaring it is not the remedy")
			})
		}
	}
}

// A table file with row security and a foreign key into a schema no schema
// file manages creates the table, its key, and its policy in one change. The
// apply rebuilds the table from its file and binds the key to the live
// referenced table, as the plan did. A later plan of the same file finds
// nothing to change.
func TestApplyARowSecurityTableWithAForeignKeyIntoAnUnmanagedSchema(t *testing.T) {
	const database = "fk_unmanaged_rls_apply_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), platformAuthSchema)
	require.NoError(t, err)
	credentials := &engine.Credentials{DSN: dsn}

	files := schema.SchemaFiles{"app": {Files: map[string]string{
		"profiles.sql": "CREATE TABLE profiles (id bigint PRIMARY KEY, user_id uuid NOT NULL REFERENCES auth.users (id));\n" +
			"ALTER TABLE profiles ENABLE ROW LEVEL SECURITY;\n" +
			"CREATE POLICY owners ON profiles FOR SELECT USING (true);\n",
	}}}
	eng := New()
	planned, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: credentials})
	require.NoError(t, err)
	require.Len(t, planned.Changes, 1)
	steps := planned.Changes[0].TableChanges
	require.Len(t, steps, 1, "the table, its key, and its policy are one change")
	assert.Contains(t, steps[0].DDL, "REFERENCES auth.users")
	assert.Contains(t, steps[0].DDL, `CREATE POLICY "owners"`)

	const key = "app-profiles-rls"
	accepted, err := eng.Apply(t.Context(), &engine.ApplyRequest{
		Database:    database,
		Changes:     []engine.SchemaChange{{Namespace: "app", TableChanges: steps}},
		SchemaFiles: files,
		Credentials: credentials,
		ResumeState: &engine.ResumeState{MigrationContext: key},
	})
	require.NoError(t, err)
	require.True(t, accepted.Accepted, accepted.Message)
	progress := awaitPostgresProgressFor(t, eng, key)
	require.Equal(t, engine.StateCompleted, progress.State, progress.ErrorMessage)

	var referenced string
	var secured bool
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT c.confrelid::regclass::text, t.relrowsecurity
		FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class t ON t.oid = c.conrelid
		WHERE c.conrelid = 'app.profiles'::regclass AND c.contype = 'f'`).Scan(&referenced, &secured))
	assert.Equal(t, "auth.users", referenced)
	assert.True(t, secured)

	replanned, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: credentials})
	require.NoError(t, err)
	assert.Empty(t, replanned.Changes, "the applied table matches its file")
}

// An import that pulls app and billing one call at a time names both in every
// call. app.orders references billing.accounts, a key between two namespaces
// the import manages, which a plan refuses, so the pull skips orders rather
// than writing a file the plan would refuse, and skips billing.accounts, which
// only orders references. app.profiles references the unmanaged auth schema
// and is written with its key. The files from both calls, with the skipped
// tables in ignore_tables, plan nothing.
func TestPullEachNamespaceOfAnImportAndPlanThemTogether(t *testing.T) {
	const database = "fk_import_namespaces_test"
	eng, credentials := pullForeignKeyTarget(t, database, platformAuthSchema+`
		CREATE SCHEMA billing;
		CREATE TABLE billing.accounts (id bigint PRIMARY KEY);
		CREATE TABLE app.orders (id bigint PRIMARY KEY, account_id bigint NOT NULL REFERENCES billing.accounts (id));
		CREATE TABLE app.profiles (id bigint PRIMARY KEY, user_id uuid NOT NULL REFERENCES auth.users (id))`)

	importNamespaces := []string{"app", "billing"}
	files := schema.SchemaFiles{}
	var skipped []string
	for _, namespace := range importNamespaces {
		response, err := eng.PullSchema(t.Context(), &ternv1.PullSchemaRequest{
			Namespace:                 namespace,
			SkipUnrepresentableTables: true,
			ImportNamespaces:          importNamespaces,
		})
		require.NoError(t, err)
		maps.Copy(files, pulledSchemaFiles(response))
		pulled := response.Namespaces[namespace]
		require.Len(t, pulled.SkippedTables, 1)
		skipped = append(skipped, pulled.SkippedTables[0].Table)
	}
	assert.Equal(t, []string{"orders", "accounts"}, skipped)
	assert.Contains(t, files["app"].Files["profiles.sql"], "REFERENCES auth.users(id)")

	planned, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: database, SchemaFiles: files, Credentials: credentials, IgnoreTables: skipped,
	})
	require.NoError(t, err)
	assert.Empty(t, planned.Changes, "the files every call wrote describe the database together")
}

// An existing table with a foreign key into a schema no schema file manages
// gets its first policy. The apply re-derives the reviewed change from the
// table's file, which declares the key, and binds the key the way the plan
// did, so the policy lands.
func TestApplyAPolicyToATableWithAForeignKeyIntoAnUnmanagedSchema(t *testing.T) {
	const database = "fk_unmanaged_rls_policy_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), platformAuthSchema+`
		CREATE TABLE app.profiles (id bigint PRIMARY KEY, user_id uuid NOT NULL REFERENCES auth.users (id));
		ALTER TABLE app.profiles ENABLE ROW LEVEL SECURITY`)
	require.NoError(t, err)
	credentials := &engine.Credentials{DSN: dsn}

	files := schema.SchemaFiles{"app": {Files: map[string]string{
		"profiles.sql": "CREATE TABLE profiles (id bigint PRIMARY KEY, user_id uuid NOT NULL REFERENCES auth.users (id));\n" +
			"ALTER TABLE profiles ENABLE ROW LEVEL SECURITY;\n" +
			"CREATE POLICY owners ON profiles FOR SELECT USING (true);\n",
	}}}
	eng := New()
	planned, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: credentials})
	require.NoError(t, err)
	require.Len(t, planned.Changes, 1)
	steps := planned.Changes[0].TableChanges
	require.Len(t, steps, 1)
	assert.Contains(t, steps[0].DDL, `CREATE POLICY "owners"`)
	assert.NotContains(t, steps[0].DDL, "FOREIGN KEY", "the key is already live")

	const key = "app-profiles-policy"
	accepted, err := eng.Apply(t.Context(), &engine.ApplyRequest{
		Database:    database,
		Changes:     []engine.SchemaChange{{Namespace: "app", TableChanges: steps}},
		SchemaFiles: files,
		Credentials: credentials,
		ResumeState: &engine.ResumeState{MigrationContext: key},
	})
	require.NoError(t, err)
	require.True(t, accepted.Accepted, accepted.Message)
	progress := awaitPostgresProgressFor(t, eng, key)
	require.Equal(t, engine.StateCompleted, progress.State, progress.ErrorMessage)

	var policies int
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT count(*) FROM pg_catalog.pg_policies WHERE schemaname = 'app' AND tablename = 'profiles' AND policyname = 'owners'`).Scan(&policies))
	assert.Equal(t, 1, policies)
}
