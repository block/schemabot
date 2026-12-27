package api

import (
	"io"
	"log/slog"
	"testing"

	pgproto "github.com/pganalyze/pg_query_go/v6"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	pgquery "github.com/wasilibs/go-pgquery"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/schema"
)

// The bootstrapper opens its pool through postgresconn, which parses the DSN
// eagerly: a malformed DSN must fail at open, before any dial or ping is
// attempted, so a misconfigured deployment fails startup with a parse error
// rather than a confusing connection failure.
func TestEnsurePostgresSchema_MalformedDSNFailsAtOpen(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	err := ensurePostgresSchema(t.Context(), "postgres://user@host:notaport/db", logger, ensureSchemaOptions{}, nil)
	require.Error(t, err)
	require.ErrorContains(t, err, "open storage database")
}

// unverifiableLocker takes locks but cannot say whether the session they live
// on is the session its caller keeps reaching.
type unverifiableLocker struct{ namedlock.Locker }

// The bootstrap's cross-instance exclusion is only as good as the guarantee
// that a lock stays on a session the pod can reach. A locker that cannot
// establish that guarantee leaves the bootstrap unable to tell an exclusive
// convergence from a concurrent one, so startup refuses rather than assuming
// the favorable case.
func TestVerifyStorageSessionAffinity_RefusesLockerThatCannotVerify(t *testing.T) {
	t.Parallel()

	err := verifyStorageSessionAffinity(t.Context(), nil, unverifiableLocker{}, "schemabot")

	require.Error(t, err)
	assert.ErrorContains(t, err, "Refusing to bootstrap storage database \"schemabot\" without cross-instance exclusion")
}

// The embedded PostgreSQL schema files are the source of truth for the
// storage tables the bootstrapper converges: reading them must yield one
// table per file with non-empty content and sorted table names.
func TestReadEmbeddedPostgresSchemaFiles(t *testing.T) {
	t.Parallel()

	tables, files, err := readEmbeddedPostgresSchemaFiles()
	require.NoError(t, err)
	require.NotEmpty(t, tables)
	require.Len(t, files, len(tables))
	require.IsIncreasing(t, tables)
	for _, table := range tables {
		require.NotEmpty(t, files[table], "schema file for table %q is empty", table)
		require.Contains(t, files[table], "CREATE TABLE "+table+" (",
			"schema file for table %q must create the table it is named after", table)
	}
}

func TestPostgresCreateTableColumns_EmbeddedFiles(t *testing.T) {
	t.Parallel()

	_, files, err := readEmbeddedPostgresSchemaFiles()
	require.NoError(t, err)
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)

	settingsStatements, err := parser.Split(files["settings"])
	require.NoError(t, err)
	settings, err := parser.CreateTableColumns(settingsStatements[0])
	require.NoError(t, err)
	assert.Equal(t, []string{"id", "setting_key", "setting_value", "created_at", "updated_at"}, settings)

	appliesStatements, err := parser.Split(files["applies"])
	require.NoError(t, err)
	applies, err := parser.CreateTableColumns(appliesStatements[0])
	require.NoError(t, err)
	assert.Equal(t, []string{
		"id", "apply_identifier", "lock_id", "plan_id", "database_name", "database_type",
		"repository", "pull_request", "environment", "deployment", "caller", "installation_id",
		"external_id", "idempotency_key", "expected_operation_keys", "engine", "state", "error_message", "options", "attempt",
		"lease_owner", "lease_token", "lease_acquired_at", "started_at", "completed_at",
		"revert_skipped_at", "superseded_by", "resumed_at", "expected_pending_plan_id", "plan_comment_id", "created_at", "updated_at",
	}, applies)

	for table, content := range files {
		statements, err := parser.Split(content)
		require.NoError(t, err, "table %s", table)
		columns, err := parser.CreateTableColumns(statements[0])
		require.NoError(t, err, "table %s", table)
		assert.NotEmpty(t, columns, "table %s", table)
	}
}

// The bootstrap runs a planned statement only when it adds what the storage
// files declare. Everything that changes, replaces, or removes an existing
// object is left alone with a reason, so an older binary rolled back over a
// newer schema, and a live object whose definition drifted, are both
// tolerated rather than rebuilt.
func TestPostgresStorageDisposition(t *testing.T) {
	t.Parallel()

	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	declared := map[string]postgresTableExpectations{
		"settings": {indexes: []postgresIndexExpectation{{name: "idx_settings_setting_key", unique: true}}},
	}

	cases := []struct {
		name      string
		change    engine.TableChange
		operation string
		runs      bool
		manual    bool
		reason    string
	}{
		{
			name:      "a missing table is created",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementCreateTable, DDL: "CREATE TABLE public.settings (id bigint)"},
			operation: postgresOpCreateTable,
			runs:      true,
		},
		{
			name:      "a missing column is added",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE public.settings ADD COLUMN setting_value text DEFAULT ''"},
			operation: postgresOpAddColumn,
			runs:      true,
		},
		{
			name:      "a declared index is built",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementCreateIndex, DDL: "CREATE UNIQUE INDEX CONCURRENTLY idx_settings_setting_key ON public.settings USING btree (setting_key)"},
			operation: postgresOpCreateIndex,
			runs:      true,
		},
		{
			name:      "the build half of an index replacement is left alone",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementCreateIndex, DDL: "CREATE UNIQUE INDEX CONCURRENTLY idx_settings_setting_key_new ON public.settings USING btree (setting_key)"},
			operation: postgresOpCreateIndex,
			reason:    `builds index "idx_settings_setting_key_new", which no storage schema file declares`,
		},
		{
			name:      "the rename half of an index replacement is left alone",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementAlterTable, DDL: "ALTER INDEX public.idx_settings_setting_key_new RENAME TO idx_settings_setting_key"},
			operation: ddl.StatementAlterTable.String(),
			reason:    "changes or removes an object that already exists",
		},
		{
			name:      "a changed column default is left alone",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE public.settings ALTER COLUMN updated_at SET DEFAULT current_timestamp"},
			operation: ddl.StatementAlterTable.String(),
			reason:    "changes or removes an object that already exists",
		},
		{
			name:      "a column added with a constraint of its own is the operator's",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE public.settings ADD COLUMN owner bigint CONSTRAINT settings_owner_key UNIQUE"},
			operation: ddl.StatementAlterTable.String(),
			manual:    true,
			reason:    `adds a constraint to storage table "settings", which startup never does on its own`,
		},
		{
			name:      "a foreign key added to an existing table is the operator's",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE public.settings ADD CONSTRAINT settings_owner_fkey FOREIGN KEY (owner) REFERENCES public.owners (id) NOT VALID"},
			operation: ddl.StatementAlterTable.String(),
			manual:    true,
			reason:    `adds a constraint to storage table "settings"`,
		},
		{
			name:      "validating a foreign key is the operator's",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE public.settings VALIDATE CONSTRAINT settings_owner_fkey"},
			operation: ddl.StatementAlterTable.String(),
			manual:    true,
			reason:    `adds a constraint to storage table "settings"`,
		},
		{
			name:      "a constraint the files no longer declare is kept",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE public.settings DROP CONSTRAINT settings_owner_fkey"},
			operation: ddl.StatementAlterTable.String(),
			reason:    "changes or removes an object that already exists",
		},
		{
			name:      "an index the files no longer declare is kept",
			change:    engine.TableChange{Table: "settings", Operation: ddl.StatementDropIndex, DDL: "DROP INDEX CONCURRENTLY public.idx_settings_retired"},
			operation: ddl.StatementDropIndex.String(),
			reason:    "removes an object the storage schema files no longer declare",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			disposition, err := postgresStorageDisposition(parser, declared, tc.change)
			require.NoError(t, err)
			assert.Equal(t, tc.operation, disposition.operation)
			switch {
			case tc.runs:
				assert.Empty(t, disposition.withheldReason)
				assert.Empty(t, disposition.manualReason)
			case tc.manual:
				assert.Empty(t, disposition.withheldReason)
				assert.Contains(t, disposition.manualReason, tc.reason)
			default:
				assert.Empty(t, disposition.manualReason)
				assert.Contains(t, disposition.withheldReason, tc.reason)
			}
		})
	}
}

// A statement the bootstrap would run but the engine refuses, and a file the
// engine could not plan, both block the convergence and are named together in
// one error, so an operator fixes them all in one restart. A statement the
// bootstrap leaves alone never blocks it, however the engine marked it.
func TestPostgresStorageConvergenceRefusal(t *testing.T) {
	t.Parallel()

	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	plan := &postgresStorageConvergence{}
	sc := engine.SchemaChange{Namespace: "public"}
	changes := []engine.TableChange{
		{Table: "settings", Operation: ddl.StatementCreateTable, DDL: "CREATE TABLE public.settings (id bigint)"},
		{
			Table: "applies", Operation: ddl.StatementAlterTable, DDL: "ALTER TABLE public.applies ADD COLUMN lock_id bigint NOT NULL",
			ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "statement for table \"applies\" is refused: it adds `NOT NULL` column \"lock_id\" with no default",
		},
		{Table: "locks", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: `schema file "locks.sql" declares a trigger`},
		{
			Table: "applies", Operation: ddl.StatementDropTable, DDL: "DROP TABLE public.retired",
			IsUnsafe: true, ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "the table holds rows",
		},
	}
	// No storage file declares these tables here, so the refused locks file
	// cannot be shown to hold back nothing and needs an operator; the
	// integration tests cover a refused file on a declared table.
	for _, change := range changes {
		require.NoError(t, plan.sortChange(t.Context(), nil, parser, nil, sc, change))
	}

	require.Len(t, plan.steps, 1)
	assert.Equal(t, "settings", plan.steps[0].TableChanges[0].Table)
	require.Len(t, plan.outstanding, 1)
	assert.Equal(t, postgresOpCreateTable, plan.outstanding[0].Operation)
	require.Len(t, plan.withheld, 1)
	assert.Equal(t, "DROP TABLE public.retired", plan.withheld[0].DDL)

	err = plan.refusal(postgresStorageTarget{database: "schemabot", schema: "public"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), `storage schema on database "schemabot" cannot converge without an operator`)
	assert.Contains(t, err.Error(), "adds `NOT NULL` column \"lock_id\" with no default")
	assert.Contains(t, err.Error(), `schema file "locks.sql" declares a trigger`)
	assert.NotContains(t, err.Error(), "the table holds rows")

	runs := plan.runs()
	require.Len(t, runs, 1)
	require.NotNil(t, runs[0].resume)
	assert.Equal(t, "storage-schema-1-settings", runs[0].resume.MigrationContext)
}

// A live index satisfies an expectation only when PostgreSQL can use it: an
// invalid index is reported regardless of uniqueness, a non-unique index
// cannot stand in for a unique one, and a unique index answers a non-unique
// expectation's reads. An invalid index still under construction is told
// apart from one a failed build abandoned, since only the latter needs the
// operator to act.
func TestPostgresLiveIndexManualReason(t *testing.T) {
	t.Parallel()

	unique := postgresIndexExpectation{name: "idx_settings_setting_key", unique: true}
	nonUnique := postgresIndexExpectation{name: "idx_apply_logs_task_id"}

	assert.Empty(t, postgresLiveIndexManualReason(unique, postgresLiveIndex{unique: true, valid: true}))
	assert.Empty(t, postgresLiveIndexManualReason(nonUnique, postgresLiveIndex{unique: false, valid: true}))
	assert.Empty(t, postgresLiveIndexManualReason(nonUnique, postgresLiveIndex{unique: true, valid: true}))

	assert.Equal(t, "not unique where the storage schema requires a unique index",
		postgresLiveIndexManualReason(unique, postgresLiveIndex{unique: false, valid: true}))
	failedBuild := postgresLiveIndexManualReason(unique, postgresLiveIndex{unique: true, valid: false})
	assert.Contains(t, failedBuild, "invalid, and no build is visible building it")
	assert.Contains(t, failedBuild, "Restart SchemaBot so startup rebuilds it")
	assert.Contains(t, postgresLiveIndexManualReason(nonUnique, postgresLiveIndex{unique: false, valid: false}), "invalid, and no build is visible building it")

	inFlight := postgresLiveIndexManualReason(unique, postgresLiveIndex{unique: true, valid: false, building: true})
	assert.Contains(t, inFlight, "invalid because a CREATE INDEX CONCURRENTLY is still building it")
	assert.Contains(t, inFlight, "Startup succeeds once that build finishes")
	assert.NotContains(t, inFlight, "Restart")
}

// The expectations parser fails closed on schema-file statements the additive
// convergence cannot create or verify — an unnamed index or a non-index
// trailing statement — so a schema file can never silently stop being the
// source of truth for the live schema.
func TestPostgresExpectationsFor_RejectsUntrackableStatements(t *testing.T) {
	t.Parallel()

	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)

	tests := []struct {
		name string
		file string
		want string
	}{
		{
			name: "unnamed index",
			file: "CREATE TABLE settings (id bigint);\nCREATE INDEX ON settings (id);",
			want: "cannot track",
		},
		{
			name: "non-index trailing statement",
			file: "CREATE TABLE settings (id bigint);\nCOMMENT ON TABLE settings IS 'x';",
			want: "cannot track",
		},
		{
			name: "index on another table",
			file: "CREATE TABLE settings (id bigint);\nCREATE INDEX idx_other ON other (id);",
			want: `declares index "idx_other" on table "other"`,
		},
		{
			// The file's name is the table's identity for the whole
			// convergence, so a file that creates a different relation would
			// have every check run against one table and the DDL create
			// another.
			name: "creates a different table than it is named for",
			file: "CREATE TABLE other (id bigint);",
			want: `schema file for table "settings" declares table "other"`,
		},
		{
			name: "does not begin with CREATE TABLE",
			file: "CREATE INDEX idx_settings_id ON settings (id);",
			want: "must begin with CREATE TABLE",
		},
		{
			// The bare name matches, so the identity check above passes while
			// the DDL targets a relation the convergence never looks at: it
			// resolves existence, columns and indexes through the connection's
			// current schema, so the table this file is named for would stay
			// missing on every boot.
			name: "creates the table in another schema",
			file: "CREATE TABLE archive.settings (id bigint);",
			want: `declares table settings in schema "archive"`,
		},
		{
			// The same reasoning for the index: qualified here, unqualified
			// everywhere the convergence looks for it.
			name: "creates the index in another schema",
			file: "CREATE TABLE settings (id bigint);\nCREATE INDEX idx_settings_id ON archive.settings (id);",
			want: `declares index idx_settings_id in schema "archive"`,
		},
		{
			// Naming the schema the convergence happens to be pointed at is
			// refused too. Whether it matches depends on the connection's
			// search_path, which the parser cannot see and the file cannot
			// promise, so an agreement here would be a coincidence.
			name: "creates the table in the public schema explicitly",
			file: "CREATE TABLE public.settings (id bigint);",
			want: `declares table settings in schema "public"`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := postgresExpectationsFor(parser, "settings", tt.file)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}

// Every embedded PostgreSQL schema file must parse into trackable
// expectations: a CREATE TABLE followed only by named CREATE INDEX statements
// on the file's own table.
func TestPostgresExpectationsFor_EmbeddedFiles(t *testing.T) {
	t.Parallel()

	tables, files, err := readEmbeddedPostgresSchemaFiles()
	require.NoError(t, err)
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	for _, table := range tables {
		expected, err := postgresExpectationsFor(parser, table, files[table])
		require.NoError(t, err, "table %s", table)
		assert.NotEmpty(t, expected.columns, "table %s", table)
	}
}

// The bootstrap skips the engine's plan when the live shape satisfies every
// storage file, and the shape check reads tables, columns, and indexes, not
// constraints. A storage file that declared a foreign key, a check, a unique
// constraint, or an exclusion constraint would let a boot that lacks it pass
// that check. Before adding one, teach verifyPostgresSchemaShape to check it.
func TestPostgresStorageFilesDeclareOnlyPrimaryKeys(t *testing.T) {
	t.Parallel()
	tables, files, err := readEmbeddedPostgresSchemaFiles()
	require.NoError(t, err)

	tracked := map[pgproto.ConstrType]bool{
		pgproto.ConstrType_CONSTR_PRIMARY:   true,
		pgproto.ConstrType_CONSTR_NOTNULL:   true,
		pgproto.ConstrType_CONSTR_NULL:      true,
		pgproto.ConstrType_CONSTR_DEFAULT:   true,
		pgproto.ConstrType_CONSTR_IDENTITY:  true,
		pgproto.ConstrType_CONSTR_GENERATED: true,
	}
	for _, table := range tables {
		tree, err := pgquery.Parse(files[table])
		require.NoError(t, err, "parse the storage file for table %q", table)
		for _, raw := range tree.GetStmts() {
			create := raw.GetStmt().GetCreateStmt()
			if create == nil {
				continue
			}
			for _, element := range create.GetTableElts() {
				var constraints []*pgproto.Node
				if column := element.GetColumnDef(); column != nil {
					constraints = column.GetConstraints()
				} else {
					constraints = []*pgproto.Node{element}
				}
				for _, node := range constraints {
					c := node.GetConstraint()
					if c == nil {
						continue
					}
					assert.True(t, tracked[c.GetContype()],
						"storage table %q declares a %s constraint, which the shape check cannot see", table, c.GetContype())
				}
			}
		}
	}
}
