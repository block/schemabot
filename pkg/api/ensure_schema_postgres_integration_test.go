//go:build integration

package api

import (
	"bytes"
	"database/sql"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	postgresengine "github.com/block/schemabot/pkg/engine/postgres"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/postgresconn"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// startPostgresStorage starts a PostgreSQL container playing the role of
// SchemaBot's storage database and returns its DSN plus an open connection
// for assertions.
func startPostgresStorage(t *testing.T) (string, *sql.DB) {
	t.Helper()
	return testutil.StartSharedPostgres(t, "schemabot")
}

// requireStorageTables asserts that every embedded PostgreSQL schema file's
// table exists in the storage database.
func requireStorageTables(t *testing.T, db *sql.DB) {
	t.Helper()
	tables, _, err := readEmbeddedPostgresSchemaFiles()
	require.NoError(t, err)
	for _, table := range tables {
		require.True(t, testutil.PostgresTableExists(t, db, "public", table),
			"storage table %q missing after bootstrap", table)
	}
}

// A fresh PostgreSQL storage database bootstraps to the full storage schema:
// every embedded schema file's table exists afterwards, so the server can
// start accepting traffic against a database that began empty.
func TestEnsureSchemaPostgres_BootstrapsFreshDatabase(t *testing.T) {
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))

	requireStorageTables(t, db)
}

// A second bootstrap of an already-converged storage database is a no-op:
// the fast path finds every table present and returns without acquiring the
// advisory lock or executing DDL.
func TestEnsureSchemaPostgres_Idempotent(t *testing.T) {
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))

	requireStorageTables(t, db)
}

// Startup restores an additive column from the embedded CREATE TABLE and a
// second startup observes the converged shape without executing more DDL.
func TestEnsureSchemaPostgres_ConvergesMissingColumn(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "ALTER TABLE applies DROP COLUMN caller")
	require.NoError(t, err)

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	columns, err := postgresTableColumns(ctx, db, "applies")
	require.NoError(t, err)
	assert.True(t, columns["caller"])
}

// An operator tunes autovacuum on webhook_events by hand, and a later release
// adds a column to applies. The engine cannot plan webhook_events as written,
// because its storage parameters differ from its file, but the table already
// has everything the file declares. Startup adds the column to applies and
// leaves the tuning in place, rather than crashlooping until the tuning is
// reset.
func TestEnsureSchemaPostgres_LeavesHandTunedStorageParametersAlone(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "ALTER TABLE webhook_events SET (autovacuum_vacuum_scale_factor = 0.01)")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "ALTER TABLE applies DROP COLUMN caller")
	require.NoError(t, err)

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))

	columns, err := postgresTableColumns(ctx, db, "applies")
	require.NoError(t, err)
	assert.True(t, columns["caller"], "the column the files add is added")
	var options string
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT coalesce(array_to_string(reloptions, ','), '') FROM pg_class WHERE oid = 'webhook_events'::regclass").Scan(&options))
	assert.Equal(t, "autovacuum_vacuum_scale_factor=0.01", options, "the hand tuning is left in place")
}

// The same drift on a table that also lacks a column its file declares does
// stop startup: the engine's refusal holds back an addition the files need,
// and the refusal names what the engine could not plan.
func TestEnsureSchemaPostgres_RefusesWhenARefusedTableLacksAColumn(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "ALTER TABLE applies SET (autovacuum_vacuum_scale_factor = 0.01)")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "ALTER TABLE applies DROP COLUMN caller")
	require.NoError(t, err)

	err = EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "cannot converge without an operator")
	assert.Contains(t, err.Error(), `storage table "applies" is missing expected columns: caller`)
	assert.Contains(t, err.Error(), "storage parameters")
	assert.Contains(t, err.Error(), "or add what is missing by hand, then restart")

	columns, err := postgresTableColumns(ctx, db, "applies")
	require.NoError(t, err)
	assert.False(t, columns["caller"], "nothing runs once a change needs an operator")
}

// A storage database converged by a binary that did not record lock acquirers
// gains the nullable acquirer columns on the next startup — both are
// metadata-only, so they converge without manual remediation — and the locks
// already held read back with no acquirer recorded.
func TestEnsureSchemaPostgres_AddsLockAcquirerColumns(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "ALTER TABLE locks DROP COLUMN acquired_by, DROP COLUMN acquired_by_operator_groups")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO locks (database_name, database_type, repository, pull_request, owner) VALUES ('orders', 'postgresql', 'org/repo', 7, 'org/repo#7')")
	require.NoError(t, err)

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))

	columns, err := postgresTableColumns(ctx, db, "locks")
	require.NoError(t, err)
	assert.True(t, columns["acquired_by"])
	assert.True(t, columns["acquired_by_operator_groups"])
	var acquiredBy, acquiredByGroups sql.NullString
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT acquired_by, acquired_by_operator_groups FROM locks WHERE database_name = 'orders'").Scan(&acquiredBy, &acquiredByGroups))
	assert.False(t, acquiredBy.Valid, "a lock held across the schema change records no acquirer")
	assert.False(t, acquiredByGroups.Valid)
}

// A convergence changes the shape of SchemaBot's storage and nothing else in
// it: it records no row about itself in the database it is converging. That is
// what lets one implementation serve both a boot against a database with no
// schema at all — where a table to record into does not exist yet — and a
// deliberate convergence an operator asked for.
//
// The census reads the live catalog rather than a list of tables, so a table
// added to the embedded schema is covered the day it lands rather than when
// someone remembers this test.
func TestEnsureSchemaPostgres_RecordsNothingInTheStorageItConverges(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))

	// Rows for a spurious write to be visible against.
	for i := range 3 {
		_, err := db.ExecContext(ctx,
			"INSERT INTO settings (setting_key, setting_value) VALUES ($1, $2)",
			fmt.Sprintf("census-key-%d", i), fmt.Sprintf("census-value-%d", i))
		require.NoError(t, err, "seed settings row %d", i)
	}
	before := postgresStorageRowCensus(t, db)

	// Drift that makes the convergence do real DDL rather than exercise the
	// no-op path.
	_, err := db.ExecContext(ctx, "ALTER TABLE applies DROP COLUMN caller")
	require.NoError(t, err, "introduce drift on applies")

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	columns, err := postgresTableColumns(ctx, db, "applies")
	require.NoError(t, err)
	require.True(t, columns["caller"],
		"the convergence must have run the DDL whose side effects this test measures")

	assert.Equal(t, before, postgresStorageRowCensus(t, db),
		"a convergence must not add, remove, or lose a row in the storage it converges")
}

// postgresStorageRowCensus counts the rows in every table the storage database
// holds.
func postgresStorageRowCensus(t *testing.T, db *sql.DB) map[string]int64 {
	t.Helper()

	rows, err := db.QueryContext(t.Context(),
		"SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
	require.NoError(t, err, "list storage tables")
	var tables []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name), "scan table name")
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err(), "iterate storage tables")
	require.NoError(t, rows.Close(), "close table listing")
	require.NotEmpty(t, tables, "a converged storage database has tables to count")

	census := make(map[string]int64, len(tables))
	for _, table := range tables {
		var count int64
		require.NoError(t, db.QueryRowContext(t.Context(),
			fmt.Sprintf("SELECT COUNT(*) FROM %q", table)).Scan(&count),
			"count rows in %s", table)
		census[table] = count
	}
	return census
}

// Startup tolerates columns unknown to the running binary so an older binary
// can use a storage database previously bootstrapped with a newer shape.
func TestEnsureSchemaPostgres_AllowsExtraColumn(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "ALTER TABLE settings ADD COLUMN future_value text")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "CREATE INDEX idx_settings_future_value ON settings (future_value)")
	require.NoError(t, err)

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	indexes, err := postgresTableIndexes(ctx, db, "settings")
	require.NoError(t, err)
	assert.Contains(t, indexes, "idx_settings_future_value")
}

// A table beside the storage tables whose name differs from one of them only
// in case, such as "Settings" next to settings, is a distinct table that the
// storage files do not declare. Startup and the storage plan both leave it
// alone, and neither treats it as a contradiction of the storage table it
// resembles.
func TestEnsureSchemaPostgres_LeavesAMixedCaseNamesakeTableAlone(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, `CREATE TABLE "Settings" (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `ALTER TABLE settings DROP COLUMN updated_at`)
	require.NoError(t, err)

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	columns, err := postgresTableColumns(ctx, db, "settings")
	require.NoError(t, err)
	assert.True(t, columns["updated_at"], "startup must still converge the storage table beside its namesake")
	assert.True(t, testutil.PostgresTableExists(t, db, "public", "Settings"), "startup must never drop a table the storage files do not declare")
	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
}

// A storage role that owns its tables and may create in its schema, but holds
// no CREATE on the database, starts as it always has once its storage is
// converged: a converged boot never plans through the engine, whose planning
// builds the files in a scratch schema. When a release has storage work to
// do, startup fails before any DDL with the GRANT that lets it plan, and once
// that is granted the same startup converges the storage.
func TestEnsureSchemaPostgres_StorageRoleWithoutCreateOnTheDatabase(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))

	var database string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT current_database()").Scan(&database))
	_, err := db.ExecContext(ctx, `
		CREATE ROLE storage_owner LOGIN PASSWORD 'storage_owner';
		GRANT USAGE, CREATE ON SCHEMA public TO storage_owner;
		REVOKE CREATE ON DATABASE `+pgx.Identifier{database}.Sanitize()+` FROM PUBLIC`)
	require.NoError(t, err)
	tables, _, err := readEmbeddedPostgresSchemaFiles()
	require.NoError(t, err)
	for _, table := range tables {
		_, err := db.ExecContext(ctx, "ALTER TABLE "+pgx.Identifier{table}.Sanitize()+" OWNER TO storage_owner")
		require.NoError(t, err)
	}
	ownerDSN, err := url.Parse(dsn)
	require.NoError(t, err)
	ownerDSN.User = url.UserPassword("storage_owner", "storage_owner")

	require.NoError(t, EnsureSchema(ownerDSN.String(), logger, WithDialect(schema.DialectPostgres)),
		"a converged boot needs no privilege beyond owning the storage tables")

	_, err = db.ExecContext(ctx, "DROP INDEX idx_settings_setting_key")
	require.NoError(t, err)
	err = EnsureSchema(ownerDSN.String(), logger, WithDialect(schema.DialectPostgres))
	require.ErrorContains(t, err, fmt.Sprintf("Run `GRANT CREATE ON DATABASE %q TO \"storage_owner\"`", database))
	indexes, err := postgresTableIndexes(ctx, db, "settings")
	require.NoError(t, err)
	assert.NotContains(t, indexes, "idx_settings_setting_key", "a refused plan runs no DDL")

	_, err = db.ExecContext(ctx, "GRANT CREATE ON DATABASE "+pgx.Identifier{database}.Sanitize()+" TO storage_owner")
	require.NoError(t, err)
	require.NoError(t, EnsureSchema(ownerDSN.String(), logger, WithDialect(schema.DialectPostgres)))
	indexes, err = postgresTableIndexes(ctx, db, "settings")
	require.NoError(t, err)
	assert.Equal(t, postgresLiveIndex{unique: true, valid: true}, indexes["idx_settings_setting_key"])
}

// A storage file that gives an existing table a new foreign key column plans
// as an added column plus the constraint's own steps. The column alone would
// leave the table without the key while startup reported success, so the
// constraint is named as the operator's work and nothing in the plan runs.
func TestPlanPostgresStorageConvergence_RefusesAForeignKeyOnAnExistingTable(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	_, err := db.ExecContext(ctx, `
		CREATE TABLE owners (id bigint PRIMARY KEY);
		CREATE TABLE pets (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	files := map[string]string{
		"owners": "CREATE TABLE owners (\n  id bigint NOT NULL,\n  PRIMARY KEY (id)\n);\n",
		"pets":   "CREATE TABLE pets (\n  id bigint NOT NULL,\n  owner_id bigint,\n  PRIMARY KEY (id),\n  CONSTRAINT pets_owner_id_fkey FOREIGN KEY (owner_id) REFERENCES owners (id)\n);\n",
	}
	target, err := readPostgresStorageTarget(ctx, db)
	require.NoError(t, err)

	plan, err := planPostgresStorageConvergence(ctx, postgresengine.New(), db, dsn, target, []string{"owners", "pets"}, files)
	require.NoError(t, err)

	refusal := plan.refusal(target)
	require.Error(t, refusal, "a constraint startup will not add must stop the convergence before any statement runs")
	assert.Contains(t, refusal.Error(), `adds a constraint to storage table "pets", which startup never does on its own`)
	assert.Contains(t, refusal.Error(), "pets_owner_id_fkey")
}

// Startup rebuilds a missing index on an existing table with CREATE INDEX
// CONCURRENTLY, through the schema change engine, so the build never blocks
// the writes of the pods still serving and nobody has to create it by hand
// before a rollout.
func TestEnsureSchemaPostgres_ConvergesMissingNonUniqueIndex(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "DROP INDEX idx_apply_logs_task_id")
	require.NoError(t, err)

	var logs bytes.Buffer
	convergeLogger := slog.New(slog.NewTextHandler(&logs, nil))
	require.NoError(t, EnsureSchema(dsn, convergeLogger, WithDialect(schema.DialectPostgres)))
	indexes, err := postgresTableIndexes(ctx, db, "apply_logs")
	require.NoError(t, err)
	assert.Contains(t, indexes, "idx_apply_logs_task_id")
	assert.Contains(t, logs.String(), "CREATE INDEX CONCURRENTLY idx_apply_logs_task_id ON public.apply_logs")
}

// Startup recreates a missing unique index, concurrently, before accepting
// traffic that depends on its write constraint.
func TestEnsureSchemaPostgres_ConvergesMissingUniqueIndex(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "DROP INDEX idx_settings_setting_key")
	require.NoError(t, err)

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	indexes, err := postgresTableIndexes(ctx, db, "settings")
	require.NoError(t, err)
	assert.Equal(t, postgresLiveIndex{unique: true, valid: true}, indexes["idx_settings_setting_key"])
}

// Startup refuses to add a NOT NULL column with no default to a table that
// holds rows, because the rows already there would hold NULL. The error is the
// engine's own, and it names the safe way to ship the column.
func TestEnsureSchemaPostgres_RejectsMissingNotNullColumnWithoutDefault(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	seedSettingsRow(t, db)
	_, err := db.ExecContext(ctx, "ALTER TABLE settings DROP COLUMN setting_value")
	require.NoError(t, err)

	err = EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres))
	require.ErrorContains(t, err, `storage schema on database "schemabot" cannot converge without an operator`)
	require.ErrorContains(t, err, "adds `NOT NULL` column \"setting_value\" with no default, but the table has rows that would hold `NULL`")
	require.ErrorContains(t, err, "Give the column a default")
}

// The same column on a table with no rows is safe to add, so startup adds it:
// there is no row that could hold NULL.
func TestEnsureSchemaPostgres_AddsNotNullColumnToAnEmptyTable(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "ALTER TABLE settings DROP COLUMN setting_value")
	require.NoError(t, err)

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	assert.True(t, testutil.PostgresColumnExists(t, db, "public", "settings", "setting_value"))
}

// seedSettingsRow gives the settings table a row, so a change that is only
// safe on an empty table is refused.
func seedSettingsRow(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), "INSERT INTO settings (setting_key, setting_value) VALUES ('seeded', 'row')")
	require.NoError(t, err)
}

// A change that needs manual remediation aborts the whole convergence before
// any DDL executes: automatic drift on another table must stay untouched
// rather than being half-applied ahead of the failure, so a crashloop never
// repeats a partial convergence.
func TestEnsureSchemaPostgres_ManualRemediationBlocksAllDDL(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	seedSettingsRow(t, db)
	// "applies" sorts before "settings": without the whole-set gate its
	// automatic change would commit before the settings failure surfaced.
	_, err := db.ExecContext(ctx, "ALTER TABLE applies DROP COLUMN caller")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "ALTER TABLE settings DROP COLUMN setting_value")
	require.NoError(t, err)

	err = EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres))
	require.ErrorContains(t, err, "adds `NOT NULL` column \"setting_value\" with no default")

	columns, err := postgresTableColumns(ctx, db, "applies")
	require.NoError(t, err)
	assert.False(t, columns["caller"], "no DDL may run when any change needs manual remediation")
}

// A live non-unique index under a name the storage schema requires to be
// unique is not converged automatically — making it unique fails while rows
// repeat its key, and which rows to keep is the operator's call — so startup
// fails closed rather than silently accepting the weaker index. The problem goes through the same
// whole-set gate as column remediation: automatic drift elsewhere stays
// untouched, and every manual problem is named in the one error.
func TestEnsureSchemaPostgres_RejectsNonUniqueIndexWhereUniqueRequired(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "DROP INDEX idx_settings_setting_key")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "CREATE INDEX idx_settings_setting_key ON settings (setting_key)")
	require.NoError(t, err)
	// "apply_logs" sorts before "settings": without the whole-set gate its
	// automatic index change would commit before the settings failure surfaced.
	_, err = db.ExecContext(ctx, "DROP INDEX idx_apply_logs_task_id")
	require.NoError(t, err)
	seedSettingsRow(t, db)
	_, err = db.ExecContext(ctx, "ALTER TABLE settings DROP COLUMN setting_value")
	require.NoError(t, err)

	err = EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres))
	require.ErrorContains(t, err, `storage table "settings" has index "idx_settings_setting_key", which is not unique where the storage schema requires a unique index`)
	require.ErrorContains(t, err, "drop the index so startup rebuilds it as unique")
	require.ErrorContains(t, err, "adds `NOT NULL` column \"setting_value\" with no default")

	indexes, err := postgresTableIndexes(ctx, db, "apply_logs")
	require.NoError(t, err)
	assert.NotContains(t, indexes, "idx_apply_logs_task_id", "no DDL may run when any change needs manual remediation")
}

// Drift that needs manual remediation is refused before the bootstrap queues
// for the EnsureSchema advisory lock: the decision depends only on the scan,
// so a pod that will fail anyway must not park behind a leader for the whole
// lock timeout first. The refusal still logs every detected change with its
// DDL, because the joined error names the object but not the statement, and
// those lines are what the operator triages the crashloop from.
func TestEnsureSchemaPostgres_RefusesManualRemediationWithoutWaitingForLock(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	seedSettingsRow(t, db)
	_, err := db.ExecContext(ctx, "ALTER TABLE settings DROP COLUMN setting_value")
	require.NoError(t, err)
	// An automatic change alongside the manual one proves the refusal logs
	// the whole plan, not only the problem it names.
	_, err = db.ExecContext(ctx, "ALTER TABLE applies DROP COLUMN caller")
	require.NoError(t, err)

	// Hold the EnsureSchema advisory lock the way a leading pod would, for
	// the rest of the test; a bootstrap that queued for it could not return
	// before EnsureSchemaTimeout.
	lockConn, err := acquirePostgresEnsureSchemaLock(ctx, dsn, logger, namedlock.Postgres{}, EnsureSchemaTimeout)
	require.NoError(t, err)
	defer utils.CloseAndLog(lockConn)

	var logs bytes.Buffer
	refusalLogger := slog.New(slog.NewTextHandler(&logs, nil))
	done := make(chan error, 1)
	go func() {
		done <- EnsureSchema(dsn, refusalLogger, WithDialect(schema.DialectPostgres))
	}()
	select {
	case err := <-done:
		require.ErrorContains(t, err, "adds `NOT NULL` column \"setting_value\" with no default")
		require.NotContains(t, err.Error(), "advisory lock")
	case <-time.After(30 * time.Second):
		t.Fatal("bootstrap did not refuse manual remediation while the advisory lock was held")
	}

	assert.Contains(t, logs.String(), "storage schema change needs an operator")
	assert.Contains(t, logs.String(), "ALTER TABLE public.settings ADD COLUMN setting_value")
	assert.Contains(t, logs.String(), "storage schema change planned")
	assert.Contains(t, logs.String(), "ALTER TABLE public.applies ADD COLUMN caller")
	assert.NotContains(t, logs.String(), "acquiring EnsureSchema advisory lock")
	columns, err := postgresTableColumns(ctx, db, "applies")
	require.NoError(t, err)
	assert.False(t, columns["caller"], "no DDL may run when any change needs manual remediation")
}

// A CREATE INDEX CONCURRENTLY that fails part-way leaves an invalid index
// under the expected name. PostgreSQL never uses it for reads and it may not
// cover every row, so startup does not read it as converged: it rebuilds it.
// While the rows still repeat the key, the rebuild fails, and the error names
// the index and the query that lists the repeated keys. Once those rows are
// gone, the next start builds a valid unique index with no hand-run step.
func TestEnsureSchemaPostgres_RebuildsInvalidIndex(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "DROP INDEX idx_settings_setting_key")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO settings (setting_key, setting_value) VALUES ('dup', 'a'), ('dup', 'b')")
	require.NoError(t, err)
	// Duplicate keys make the concurrent unique build fail after the index has
	// been catalogued, which is exactly how an invalid index arises in practice.
	_, err = db.ExecContext(ctx, "CREATE UNIQUE INDEX CONCURRENTLY idx_settings_setting_key ON settings (setting_key)")
	require.Error(t, err)
	indexes, err := postgresTableIndexes(ctx, db, "settings")
	require.NoError(t, err)
	require.Equal(t, postgresLiveIndex{unique: true, valid: false}, indexes["idx_settings_setting_key"])

	err = EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres))
	require.ErrorContains(t, err, `storage schema change to table "settings" failed`)
	require.ErrorContains(t, err, `index "public"."idx_settings_setting_key" was not built: rows duplicate its key`)
	require.ErrorContains(t, err, "SELECT setting_key, count(*) FROM ONLY public.settings")

	_, err = db.ExecContext(ctx, "DELETE FROM settings WHERE setting_key = 'dup' AND setting_value = 'b'")
	require.NoError(t, err)
	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))

	indexes, err = postgresTableIndexes(ctx, db, "settings")
	require.NoError(t, err)
	assert.Equal(t, postgresLiveIndex{unique: true, valid: true}, indexes["idx_settings_setting_key"],
		"startup must rebuild the invalid index once the rows no longer repeat its key")
}

// While another session builds an expected index with CREATE INDEX
// CONCURRENTLY, the index sits invalid under its name until the build ends.
// Startup fails closed rather than drop a build that is still running, and
// the error says the build is in progress and to wait for it rather than
// prescribe a recovery. Once the build completes, the next startup converges
// with no DDL of its own.
func TestEnsureSchemaPostgres_ReportsIndexBuildInProgress(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	_, err := db.ExecContext(ctx, "DROP INDEX idx_settings_setting_key")
	require.NoError(t, err)

	// An open write transaction on the table parks the concurrent build in
	// its wait for writers, after the index has been catalogued invalid.
	writer, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	_, err = writer.ExecContext(ctx, "INSERT INTO settings (setting_key, setting_value) VALUES ('held', 'open')")
	require.NoError(t, err)

	build := make(chan error, 1)
	go func() {
		_, err := db.ExecContext(ctx, "CREATE UNIQUE INDEX CONCURRENTLY idx_settings_setting_key ON settings (setting_key)")
		build <- err
	}()
	require.Eventually(t, func() bool {
		indexes, err := postgresTableIndexes(ctx, db, "settings")
		if err != nil {
			t.Logf("poll live indexes: %v", err)
			return false
		}
		return indexes["idx_settings_setting_key"] == postgresLiveIndex{unique: true, valid: false, building: true}
	}, 30*time.Second, 50*time.Millisecond, "concurrent build never became visible as in progress")

	err = EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres))
	require.ErrorContains(t, err, `an invalid index "public"."idx_settings_setting_key" occupies the name and backend`)
	require.ErrorContains(t, err, "is still building it. Wait for that build to finish or fail, then retry")
	require.NotContains(t, err.Error(), "DROP INDEX")

	require.NoError(t, writer.Commit())
	select {
	case err := <-build:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("concurrent index build did not finish after the writer committed")
	}

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	indexes, err := postgresTableIndexes(ctx, db, "settings")
	require.NoError(t, err)
	assert.Equal(t, postgresLiveIndex{unique: true, valid: true}, indexes["idx_settings_setting_key"])
}

// The post-convergence shape check is the last line before the server takes
// traffic, so every expected index it cannot accept is named with its cause:
// an absent index, a non-unique index where the schema requires uniqueness,
// and an invalid index each read differently to the operator recovering the
// crashloop, and a healthy database passes.
func TestVerifyPostgresSchemaShape_ReportsUnsatisfiedIndexes(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))
	tables, files, err := readEmbeddedPostgresSchemaFiles()
	require.NoError(t, err)
	require.NoError(t, verifyPostgresSchemaShape(ctx, db, tables, files))

	_, err = db.ExecContext(ctx, "DROP INDEX idx_settings_setting_key")
	require.NoError(t, err)
	err = verifyPostgresSchemaShape(ctx, db, tables, files)
	require.ErrorContains(t, err, `storage table "settings" has expected indexes that are missing, invalid, or mismatched: idx_settings_setting_key (missing)`)

	_, err = db.ExecContext(ctx, "CREATE INDEX idx_settings_setting_key ON settings (setting_key)")
	require.NoError(t, err)
	err = verifyPostgresSchemaShape(ctx, db, tables, files)
	require.ErrorContains(t, err, `storage table "settings" has expected indexes that are missing, invalid, or mismatched: idx_settings_setting_key (not unique where the storage schema requires a unique index`)

	_, err = db.ExecContext(ctx, "DROP INDEX idx_settings_setting_key")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "INSERT INTO settings (setting_key, setting_value) VALUES ('dup', 'a'), ('dup', 'b')")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "CREATE UNIQUE INDEX CONCURRENTLY idx_settings_setting_key ON settings (setting_key)")
	require.Error(t, err)
	err = verifyPostgresSchemaShape(ctx, db, tables, files)
	require.ErrorContains(t, err, `storage table "settings" has expected indexes that are missing, invalid, or mismatched: idx_settings_setting_key (invalid, and no build is visible building it`)
}

// A storage database missing a subset of tables converges back to the full
// schema: the bootstrapper creates only the missing tables and leaves the
// existing ones — and their data — untouched.
func TestEnsureSchemaPostgres_CreatesMissingTables(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))

	// Seed a row in a surviving table, then drop another table.
	_, err := db.ExecContext(ctx, "INSERT INTO settings (setting_key, setting_value) VALUES ('k', 'v')")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, "DROP TABLE tasks")
	require.NoError(t, err)

	require.NoError(t, EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres)))

	requireStorageTables(t, db)
	var value string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT setting_value FROM settings WHERE setting_key = 'k'").Scan(&value),
		"existing table data must survive re-convergence")
	require.Equal(t, "v", value)
}

// Concurrent pod startups bootstrap the same empty storage database safely:
// the advisory lock serializes table creation, the trailing pod re-checks
// under the lock and finds the leader's tables, and both startups succeed.
func TestEnsureSchemaPostgres_ConcurrentPods(t *testing.T) {
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	var g errgroup.Group
	for range 4 {
		g.Go(func() error {
			return EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres))
		})
	}
	require.NoError(t, g.Wait())

	requireStorageTables(t, db)
}

// A bootstrap that finds tables missing must park on the advisory lock while
// another pod holds it — creating nothing in the meantime — then proceed
// under the lock once the holder releases and converge the schema. The lock
// contention is pinned deterministically: the test holds the production lock,
// proves the bootstrap is waiting on it via pg_locks, and only then releases.
func TestEnsureSchemaPostgres_WaitsForAdvisoryLock(t *testing.T) {
	ctx := t.Context()
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	// Hold the EnsureSchema advisory lock the way a leading pod would.
	lockConn, err := acquirePostgresEnsureSchemaLock(ctx, dsn, logger, namedlock.Postgres{}, EnsureSchemaTimeout)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() {
		done <- EnsureSchema(dsn, logger, WithDialect(schema.DialectPostgres))
	}()

	// Wait until the bootstrap is provably parked on the advisory lock: its
	// pg_advisory_lock call shows up in pg_locks as an ungranted advisory
	// lock request.
	require.Eventually(t, func() bool {
		var waiters int
		if err := db.QueryRowContext(ctx,
			"SELECT COUNT(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted").Scan(&waiters); err != nil {
			t.Logf("poll pg_locks for advisory-lock waiters: %v", err)
			return false
		}
		return waiters > 0
	}, 30*time.Second, 50*time.Millisecond, "bootstrap never waited on the advisory lock")

	// While parked, the bootstrap must not have created any tables.
	require.False(t, testutil.PostgresTableExists(t, db, "public", "tasks"),
		"bootstrap created tables while waiting for the advisory lock")

	// Closing the lock connection ends its session, releasing the lock.
	utils.CloseAndLog(lockConn)

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		t.Fatal("bootstrap did not complete after the advisory lock was released")
	}
	requireStorageTables(t, db)
}

// A platform-imposed statement_timeout must not reach SchemaBot's bootstrap.
// Hosted PostgreSQL providers set one at the role or database level and tune
// it for API queries; a value far below what a CREATE TABLE run needs would
// otherwise cancel the bootstrap and crashloop the pod. SchemaBot's own
// budgets take precedence, so a fresh database still converges to the full
// storage schema under a deliberately hostile 1ms database default.
func TestEnsureSchemaPostgres_OverridesHostileDatabaseStatementTimeout(t *testing.T) {
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	// 1ms is below what the bootstrap's own catalog reads take, so a pod that
	// inherited this value could not even complete its drift scan. That is what
	// makes the bootstrap's success below evidence of precedence rather than of
	// a budget that simply never had to bite.
	_, err := db.ExecContext(t.Context(),
		`ALTER DATABASE schemabot SET statement_timeout = '1ms'`)
	require.NoError(t, err)

	// Baseline: the hostile default really does reach a fresh session, so the
	// bootstrap below is proving precedence rather than a no-op.
	fresh, err := postgresconn.Open(dsn)
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(fresh) })
	var inherited string
	require.NoError(t, fresh.QueryRowContext(t.Context(), "SHOW statement_timeout").Scan(&inherited))
	require.Equal(t, "1ms", inherited)

	// No statement timeout option: the bootstrap's own default has to be what
	// displaces the hostile value. This is the surface an embedder gets when
	// it calls EnsureSchema without opting in, so a default of "inherit
	// whatever the platform set" would fail here rather than in production.
	require.NoError(t, EnsureSchema(dsn, logger,
		WithDialect(schema.DialectPostgres)))

	requireStorageTables(t, db)
}

// The bootstrap's advisory-lock connection runs with no statement budget so a
// trailing pod can block inside pg_advisory_lock for the leader's whole
// bootstrap. A platform statement_timeout below that wait would otherwise
// cancel a legitimate queue and fail the trailing pod's startup. Both pods
// bootstrap the same database concurrently under a hostile 50ms default; both
// must succeed.
func TestEnsureSchemaPostgres_HostileTimeoutDoesNotTruncateLockWait(t *testing.T) {
	dsn, db := startPostgresStorage(t)
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))

	_, err := db.ExecContext(t.Context(),
		`ALTER DATABASE schemabot SET statement_timeout = '50ms'`)
	require.NoError(t, err)

	var g errgroup.Group
	for range 2 {
		g.Go(func() error {
			return EnsureSchema(dsn, logger,
				WithDialect(schema.DialectPostgres),
				WithPostgresStatementTimeout(DefaultPostgresStatementTimeout))
		})
	}
	require.NoError(t, g.Wait())

	requireStorageTables(t, db)
}
