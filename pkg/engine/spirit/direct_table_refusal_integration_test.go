//go:build integration

package spirit

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

// createForeignKeyPair creates the shape a declarative onboarding meets when
// an environment kept a foreign key the schema files later dropped: a parent
// table, a child holding a foreign key to it, and a table outside the
// relationship. Every table carries a TIMESTAMP column the schema files
// declare as DATETIME.
func createForeignKeyPair(t *testing.T, db *sql.DB) {
	t.Helper()
	dropTablesOnCleanup(t, db, "fk_owners", "fk_groups", "fk_standalone")
	for _, stmt := range []string{
		"CREATE TABLE fk_groups (id BIGINT NOT NULL AUTO_INCREMENT, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id))",
		"CREATE TABLE fk_owners (id BIGINT NOT NULL AUTO_INCREMENT, group_id BIGINT NOT NULL, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, " +
			"PRIMARY KEY (id), KEY idx_group_id (group_id), " +
			"CONSTRAINT fk_owners_group_id FOREIGN KEY (group_id) REFERENCES fk_groups (id) ON DELETE CASCADE)",
		"CREATE TABLE fk_standalone (id BIGINT NOT NULL AUTO_INCREMENT, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id))",
		"INSERT INTO fk_groups (id) VALUES (1), (2)",
		"INSERT INTO fk_owners (group_id) VALUES (1), (2)",
		"INSERT INTO fk_standalone (id) VALUES (1)",
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	for _, table := range []string{"fk_groups", "fk_owners", "fk_standalone"} {
		_, err := db.ExecContext(t.Context(), "ANALYZE TABLE `"+table+"`")
		require.NoError(t, err, "analyze %s", table)
	}
}

// foreignKeyPairSchema is the declared schema: DATETIME columns and no foreign
// key.
func foreignKeyPairSchema() map[string]string {
	return map[string]string{
		"fk_groups.sql": "CREATE TABLE fk_groups (id BIGINT NOT NULL AUTO_INCREMENT, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id))",
		"fk_owners.sql": "CREATE TABLE fk_owners (id BIGINT NOT NULL AUTO_INCREMENT, group_id BIGINT NOT NULL, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, " +
			"PRIMARY KEY (id), KEY idx_group_id (group_id))",
		"fk_standalone.sql": "CREATE TABLE fk_standalone (id BIGINT NOT NULL AUTO_INCREMENT, created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id))",
	}
}

func planForeignKeyPair(t *testing.T, dsn string, metadata map[string]string) map[string]engine.TableChange {
	t.Helper()
	changes := planTables(t, dsn, metadata, foreignKeyPairSchema())
	require.Len(t, changes, 3, "the plan alters all three tables")
	return changes
}

// planTables plans files against the target and returns the plan's changes
// keyed by table.
func planTables(t *testing.T, dsn string, metadata map[string]string, files map[string]string) map[string]engine.TableChange {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	eng := New(Config{Logger: logger})
	result, err := eng.Plan(t.Context(), &engine.PlanRequest{
		Database:    "testdb",
		SchemaFiles: testSchemaFiles(files),
		Credentials: &engine.Credentials{DSN: dsn, Metadata: metadata},
	})
	require.NoError(t, err, "Plan()")
	changes := make(map[string]engine.TableChange)
	for _, change := range result.FlatTableChanges() {
		changes[change.Table] = change
	}
	return changes
}

// applyAlters runs the plan's ALTER statements for tables, in that order,
// through the engine's apply path under policy, and requires the schema
// change to complete. It returns the target's database name.
func applyAlters(t *testing.T, dsn string, changes map[string]engine.TableChange, tables []string, policy directPolicy) string {
	t.Helper()
	ddlStatements := make([]string, 0, len(tables))
	for _, table := range tables {
		require.NotEmpty(t, changes[table].DDL, "the plan alters table %s", table)
		ddlStatements = append(ddlStatements, changes[table].DDL)
	}
	database, finalState, errorMessage := runAlters(t, dsn, tables, ddlStatements, policy)
	require.Equal(t, engine.StateCompleted, finalState, "schema change error: %s", errorMessage)
	return database
}

// runAlters runs ddlStatements on tables through the alter phase and returns
// the target's schema name with the schema change's final state and error
// message.
func runAlters(t *testing.T, dsn string, tables, ddlStatements []string, policy directPolicy) (string, engine.State, string) {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelDebug}))
	eng := New(Config{Logger: logger})
	host, username, password, database, err := parseDSN(dsn)
	require.NoError(t, err, "parseDSN")

	eng.mu.Lock()
	eng.runningSchemaChange = &runningSchemaChange{
		database: database,
		tables:   tables,
		state:    engine.StateRunning,
		started:  time.Now(),
	}
	eng.mu.Unlock()

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	eng.executeSchemaChange(ctx, host, username, password, database, ddlStatements, false, policy)

	eng.mu.Lock()
	defer eng.mu.Unlock()
	return database, eng.runningSchemaChange.state, eng.runningSchemaChange.errorMessage
}

// foreignKeyCount returns how many foreign keys table holds on the target.
func foreignKeyCount(t *testing.T, db *sql.DB, database, table string) int {
	t.Helper()
	var foreignKeys int
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT COUNT(*) FROM information_schema.REFERENTIAL_CONSTRAINTS
		WHERE CONSTRAINT_SCHEMA = ? AND TABLE_NAME = ?`, database, table).Scan(&foreignKeys))
	return foreignKeys
}

// rowCount returns the number of rows in table.
func rowCount(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var rows int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM `"+table+"`").Scan(&rows))
	return rows
}

// A plan that alters both ends of a foreign key, and drops the key, routes
// both tables to direct execution when they are within the policy's bound:
// the copy process refuses either end of a foreign key, and the plan says so
// before the operator confirms. The table outside the relationship stays on
// the engine's default path.
func TestEngine_Plan_ForeignKeyTablesRouteDirect(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)

	changes := planForeignKeyPair(t, dsn, byteBoundPolicyMetadata(100<<20))

	assert.Contains(t, changes["fk_owners"].DDL, "DROP FOREIGN KEY `fk_owners_group_id`")
	for _, table := range []string{"fk_groups", "fk_owners"} {
		assert.Equal(t, engine.ExecutionModeDirect, changes[table].ExecutionMode, "table %s", table)
		assert.Regexp(t, `^the table has .+ of data and indexes$`, changes[table].ModeReason, "table %s", table)
	}
	assert.Empty(t, changes["fk_standalone"].ExecutionMode, "a table outside the relationship stays on the default path")
	assert.Empty(t, changes["fk_standalone"].ModeReason)
}

// Above the policy's bound, a table the copy process refuses is blocked only
// when the engine's default path is certain to fail it. The child holds a
// foreign key of its own, which only its own statement could drop, and a
// TIMESTAMP to DATETIME change requires a copy, so the plan blocks it and says
// why. The parent is refused only because the child's
// foreign key references it, which a direct statement on the child can drop
// before the engine runs, so it stays on the default path with no verdict, as
// does the table outside the relationship.
func TestEngine_Plan_ForeignKeyTablesAboveBound(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)

	changes := planForeignKeyPair(t, dsn, byteBoundPolicyMetadata(1))

	assert.Equal(t, engine.ExecutionModeBlocked, changes["fk_owners"].ExecutionMode)
	assert.Equal(t, "tables with existing foreign key constraints are not supported, "+
		"and the schema change engine cannot make the change with native MySQL DDL either, because it changes the type of column `created_at`; "+
		"direct execution is enabled but the table is above the configured limit of 1 B of data and indexes; raise direct_execution.max_table_bytes to change a table this size, then plan again",
		changes["fk_owners"].ModeReason)
	for _, table := range []string{"fk_groups", "fk_standalone"} {
		assert.Empty(t, changes[table].ExecutionMode, "table %s", table)
		assert.Empty(t, changes[table].ModeReason, "table %s", table)
	}
}

// ownersWithColumns is the child's declared schema with its foreign key kept
// and the given column definitions between id and the key.
func ownersWithColumns(columns string) map[string]string {
	files := foreignKeyPairSchema()
	files["fk_groups.sql"] = "CREATE TABLE fk_groups (id BIGINT NOT NULL AUTO_INCREMENT, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id))"
	files["fk_owners.sql"] = "CREATE TABLE fk_owners (id BIGINT NOT NULL AUTO_INCREMENT, " + columns + ", " +
		"PRIMARY KEY (id), KEY idx_group_id (group_id), " +
		"CONSTRAINT fk_owners_group_id FOREIGN KEY (group_id) REFERENCES fk_groups (id) ON DELETE CASCADE)"
	files["fk_standalone.sql"] = "CREATE TABLE fk_standalone (id BIGINT NOT NULL AUTO_INCREMENT, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id))"
	return files
}

// columnOrder returns table's column names in their order on the target.
func columnOrder(t *testing.T, db *sql.DB, table string) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), `
		SELECT COLUMN_NAME FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION`, table)
	require.NoError(t, err)
	defer utils.CloseAndLog(rows)
	var columns []string
	for rows.Next() {
		var column string
		require.NoError(t, rows.Scan(&column))
		columns = append(columns, column)
	}
	require.NoError(t, rows.Err())
	return columns
}

// Reordering a column of a foreign key's child above the policy's bound is
// blocked at plan time: the copy process refuses the table, the move requires a
// copy, and direct execution cannot take a table that large.
// The plan says so before the operator confirms, instead of the apply failing
// part-way through.
func TestEngine_Plan_ForeignKeyChildReorderAboveBoundBlocked(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)

	changes := planTables(t, dsn, byteBoundPolicyMetadata(1),
		ownersWithColumns("created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, group_id BIGINT NOT NULL"))
	require.Len(t, changes, 1, "the plan alters only the child")
	change := changes["fk_owners"]
	assert.Contains(t, change.DDL, "AFTER")
	assert.Equal(t, engine.ExecutionModeBlocked, change.ExecutionMode)
	assert.Regexp(t, "^tables with existing foreign key constraints are not supported, "+
		"and the schema change engine cannot make the change with native MySQL DDL either, because it moves column `(group_id|created_at)`; "+
		"direct execution is enabled but the table is above the configured limit of 1 B of data and indexes; raise direct_execution\\.max_table_bytes to change a table this size, then plan again$",
		change.ModeReason)
}

// A metadata-only change on the same child stays on the engine's default path
// and completes there: an added nullable column is INSTANT, so MySQL's native
// DDL finishes it before the copy process would refuse the table.
func TestEngine_ForeignKeyChildMetadataChangeAboveBoundCompletesOnEngine(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)

	changes := planTables(t, dsn, byteBoundPolicyMetadata(1),
		ownersWithColumns("group_id BIGINT NOT NULL, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, note VARCHAR(20) DEFAULT NULL"))
	require.Len(t, changes, 1, "the plan alters only the child")
	assert.Contains(t, changes["fk_owners"].DDL, "ADD COLUMN `note`")
	assert.Empty(t, changes["fk_owners"].ExecutionMode)
	assert.Empty(t, changes["fk_owners"].ModeReason)

	database := applyAlters(t, dsn, changes, []string{"fk_owners"}, directPolicy{Enabled: true, MaxTableBytes: 1})

	assert.Equal(t, "varchar(20)", columnType(t, db, "fk_owners", "note"))
	assert.Equal(t, 2, rowCount(t, db, "fk_owners"))
	assert.Equal(t, 1, foreignKeyCount(t, db, database, "fk_owners"), "the foreign key is untouched")
}

// The same added column is blocked at plan time once the child has used all
// its instant row versions: MySQL then needs a rebuild to add a column, the
// copy process refuses the table, and direct execution cannot take a table
// that large. The judgement reads the row versions from the target, so the plan
// says so before the operator confirms, instead of the apply failing part-way
// through.
func TestEngine_Plan_ForeignKeyChildAddColumnAtRowVersionLimitBlocked(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)
	var version string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT VERSION()").Scan(&version))
	if utils.CompareMySQLVersions(version, "8.0.29") < 0 || utils.CompareMySQLVersions(version, "9.0.0") >= 0 {
		t.Skipf("MySQL %s does not have a 64 instant row version limit", version)
	}
	for range 32 {
		for _, stmt := range []string{
			"ALTER TABLE fk_owners ALGORITHM=INSTANT, ADD COLUMN burn INT",
			"ALTER TABLE fk_owners ALGORITHM=INSTANT, DROP COLUMN burn",
		} {
			_, err := db.ExecContext(t.Context(), stmt)
			require.NoError(t, err, stmt)
		}
	}

	changes := planTables(t, dsn, byteBoundPolicyMetadata(1),
		ownersWithColumns("group_id BIGINT NOT NULL, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, note VARCHAR(20) DEFAULT NULL"))
	require.Len(t, changes, 1, "the plan alters only the child")
	change := changes["fk_owners"]
	assert.Contains(t, change.DDL, "ADD COLUMN `note`")
	assert.Equal(t, engine.ExecutionModeBlocked, change.ExecutionMode)
	assert.Equal(t, "tables with existing foreign key constraints are not supported, "+
		"and the schema change engine cannot make the change with native MySQL DDL either, because it adds or drops a column on a table that has used all 64 instant row versions MySQL "+version+" allows; "+
		"direct execution is enabled but the table is above the configured limit of 1 B of data and indexes; raise direct_execution.max_table_bytes to change a table this size, then plan again",
		change.ModeReason)
}

// createNonASCIIForeignKeyChild creates a parent and a child holding a
// foreign key to it, the child named `café`. INFORMATION_SCHEMA.INNODB_TABLES
// encodes a name with a character outside ASCII in a form SchemaBot cannot
// look up, so the table's instant row versions cannot be read.
func createNonASCIIForeignKeyChild(t *testing.T, db *sql.DB) {
	t.Helper()
	dropTablesOnCleanup(t, db, "café", "fk_groups")
	for _, stmt := range []string{
		"CREATE TABLE fk_groups (id BIGINT NOT NULL AUTO_INCREMENT, PRIMARY KEY (id))",
		"CREATE TABLE `café` (id BIGINT NOT NULL AUTO_INCREMENT, group_id BIGINT NOT NULL, " +
			"PRIMARY KEY (id), KEY idx_group_id (group_id), " +
			"CONSTRAINT `café_group_id` FOREIGN KEY (group_id) REFERENCES fk_groups (id))",
		"INSERT INTO fk_groups (id) VALUES (1)",
		"INSERT INTO `café` (group_id) VALUES (1)",
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
	for _, table := range []string{"fk_groups", "café"} {
		_, err := db.ExecContext(t.Context(), "ANALYZE TABLE `"+table+"`")
		require.NoError(t, err, "analyze %s", table)
	}
}

// nonASCIIForeignKeyChildSchema declares the child with a new column and its
// foreign key kept, so the only change is an ADD COLUMN on the child.
func nonASCIIForeignKeyChildSchema() map[string]string {
	return map[string]string{
		"fk_groups.sql": "CREATE TABLE fk_groups (id BIGINT NOT NULL AUTO_INCREMENT, PRIMARY KEY (id))",
		"café.sql": "CREATE TABLE `café` (id BIGINT NOT NULL AUTO_INCREMENT, group_id BIGINT NOT NULL, note VARCHAR(20) DEFAULT NULL, " +
			"PRIMARY KEY (id), KEY idx_group_id (group_id), " +
			"CONSTRAINT `café_group_id` FOREIGN KEY (group_id) REFERENCES fk_groups (id))",
	}
}

// A foreign key child within the policy's bound routes direct when it gains
// a column, even when its name keeps SchemaBot from reading its instant row
// versions: direct execution runs the statement with MySQL's native DDL
// whatever a copy would need, so the plan never asks.
func TestEngine_Plan_NonASCIIForeignKeyChildWithinBoundRoutesDirect(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createNonASCIIForeignKeyChild(t, db)

	changes := planTables(t, dsn, byteBoundPolicyMetadata(100<<20), nonASCIIForeignKeyChildSchema())
	require.Len(t, changes, 1, "the plan alters only the child")
	change := changes["café"]
	assert.Contains(t, change.DDL, "ADD COLUMN `note`")
	assert.Equal(t, engine.ExecutionModeDirect, change.ExecutionMode)
	assert.Regexp(t, `^the table has .+ of data and indexes$`, change.ModeReason)
}

// The same child gains its column at apply time: the apply routes the
// statement direct without reading the table's instant row versions, and the
// foreign key and the row are kept.
func TestEngine_ExecuteAlterPhase_NonASCIIForeignKeyChildWithinBoundRunsDirect(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createNonASCIIForeignKeyChild(t, db)

	changes := planTables(t, dsn, byteBoundPolicyMetadata(100<<20), nonASCIIForeignKeyChildSchema())
	database := applyAlters(t, dsn, changes, []string{"café"}, directPolicy{Enabled: true, MaxTableBytes: 100 << 20})

	assert.Equal(t, "varchar(20)", columnType(t, db, "café", "note"))
	assert.Equal(t, 1, rowCount(t, db, "café"), "the child keeps its row")
	assert.Equal(t, 1, foreignKeyCount(t, db, database, "café"), "the foreign key is kept")
}

// A parent refused only because a child's foreign key references it stays on
// the default path even for a change that requires a copy: a direct
// statement on the child in the same apply may drop that foreign key before
// the engine runs, so the failure is not certain at plan time.
func TestEngine_Plan_ForeignKeyParentReorderAboveBoundStaysOnEngine(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)

	files := ownersWithColumns("group_id BIGINT NOT NULL, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP")
	files["fk_groups.sql"] = "CREATE TABLE fk_groups (created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, id BIGINT NOT NULL AUTO_INCREMENT, PRIMARY KEY (id))"
	changes := planTables(t, dsn, byteBoundPolicyMetadata(1), files)
	require.Len(t, changes, 1, "the plan alters only the parent")
	assert.Contains(t, changes["fk_groups"].DDL, "FIRST")
	assert.Empty(t, changes["fk_groups"].ExecutionMode)
	assert.Empty(t, changes["fk_groups"].ModeReason)
}

// The apply re-judges every ALTER before running any. A reorder on the child,
// above the bound, fails the apply before the table outside the relationship
// is altered, with a reason the pull request can show, and both tables are as
// they were.
func TestEngine_ExecuteAlterPhase_ForeignKeyChildReorderAboveBoundRefused(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)
	before := columnOrder(t, db, "fk_owners")

	_, state, errorMessage := runAlters(t, dsn, []string{"fk_standalone", "fk_owners"},
		[]string{
			"ALTER TABLE `fk_standalone` MODIFY COLUMN `created_at` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP",
			"ALTER TABLE `fk_owners` MODIFY COLUMN `group_id` bigint NOT NULL AFTER `created_at`",
		},
		directPolicy{Enabled: true, MaxTableBytes: 1})

	require.Equal(t, engine.StateFailed, state)
	assert.Equal(t, `Statement on table "fk_owners" cannot run on the schema change engine or directly: `+
		"tables with existing foreign key constraints are not supported, "+
		"and the schema change engine cannot make the change with native MySQL DDL either, because it moves column `group_id`; "+
		"direct execution is enabled but the table is above the configured limit of 1 B of data and indexes; raise direct_execution.max_table_bytes to change a table this size, then plan again",
		errorMessage)
	assert.Equal(t, before, columnOrder(t, db, "fk_owners"), "the child is untouched")
	assert.Equal(t, "timestamp", columnType(t, db, "fk_standalone", "created_at"), "no other table ran")
}

// Without a direct execution policy the table check does not apply, and the
// plan records no verdict for any of the tables.
func TestEngine_Plan_ForeignKeyTablesPolicyOff(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)

	changes := planForeignKeyPair(t, dsn, nil)

	for table, change := range changes {
		assert.Empty(t, change.ExecutionMode, "table %s", table)
	}
}

// An apply that alters both ends of a foreign key and drops the key completes
// under an enabled policy: both ends run as native DDL, so the copy process
// never meets the foreign key, and the table outside the relationship runs
// through the engine as before. Every row survives, the columns land as
// DATETIME, and the foreign key is gone.
func TestEngine_ExecuteAlterPhase_ForeignKeyTablesRunDirect(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)

	changes := planForeignKeyPair(t, dsn, byteBoundPolicyMetadata(100<<20))
	database := applyAlters(t, dsn, changes, []string{"fk_groups", "fk_owners", "fk_standalone"},
		directPolicy{Enabled: true, MaxTableBytes: 100 << 20})

	for table, wantRows := range map[string]int{"fk_groups": 2, "fk_owners": 2, "fk_standalone": 1} {
		assert.Equal(t, "datetime", columnType(t, db, table, "created_at"), "table %s", table)
		assert.Equal(t, wantRows, rowCount(t, db, table), "table %s keeps its rows", table)
	}
	assert.Zero(t, foreignKeyCount(t, db, database, "fk_owners"), "the foreign key is dropped")
}

// A foreign key's parent above the policy's bound, gaining a nullable column,
// completes through the schema change engine at apply time: the copy process
// would refuse the table, but the engine completes the statement with MySQL's
// native DDL first, so leaving it on the default path, as the plan said, is
// what lets it run. The foreign key is untouched.
func TestEngine_ExecuteAlterPhase_ForeignKeyParentAboveBoundCompletesOnEngine(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)

	files := map[string]string{
		"fk_groups.sql": "CREATE TABLE fk_groups (id BIGINT NOT NULL AUTO_INCREMENT, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, " +
			"note VARCHAR(20) DEFAULT NULL, PRIMARY KEY (id))",
		"fk_owners.sql": "CREATE TABLE fk_owners (id BIGINT NOT NULL AUTO_INCREMENT, group_id BIGINT NOT NULL, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, " +
			"PRIMARY KEY (id), KEY idx_group_id (group_id), " +
			"CONSTRAINT fk_owners_group_id FOREIGN KEY (group_id) REFERENCES fk_groups (id) ON DELETE CASCADE)",
		"fk_standalone.sql": "CREATE TABLE fk_standalone (id BIGINT NOT NULL AUTO_INCREMENT, created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id))",
	}
	changes := planTables(t, dsn, byteBoundPolicyMetadata(1), files)
	require.Len(t, changes, 1, "the plan alters only the parent")
	assert.Contains(t, changes["fk_groups"].DDL, "ADD COLUMN `note`")
	assert.Empty(t, changes["fk_groups"].ExecutionMode, "above the bound, the plan leaves the parent on the default path")

	database := applyAlters(t, dsn, changes, []string{"fk_groups"}, directPolicy{Enabled: true, MaxTableBytes: 1})

	assert.Equal(t, "varchar(20)", columnType(t, db, "fk_groups", "note"))
	assert.Equal(t, 2, rowCount(t, db, "fk_groups"))
	assert.Equal(t, 1, foreignKeyCount(t, db, database, "fk_owners"), "the foreign key is untouched")
}

// A small child dropping its foreign key runs directly, and the parent above
// the policy's bound is copied by the schema change engine afterwards. Direct
// statements run first, so by the time the engine checks the parent its foreign
// key is gone and the copy proceeds. The plan says the same: a direct verdict
// on the child, none on the parent.
func TestEngine_ExecuteAlterPhase_ForeignKeyChildDirectBeforeParentCopies(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)
	_, err := db.ExecContext(t.Context(), "INSERT INTO fk_groups (id) VALUES (3), (4), (5), (6), (7), (8), (9), (10), (11), (12)")
	require.NoError(t, err, "seed the parent above the row bound")

	const maxRows = 5
	changes := planForeignKeyPair(t, dsn, directPolicyMetadata(maxRows))
	assert.Equal(t, engine.ExecutionModeDirect, changes["fk_owners"].ExecutionMode, "the child is within the bound")
	assert.Empty(t, changes["fk_groups"].ExecutionMode, "the parent is above the bound and stays on the default path")
	assert.Empty(t, changes["fk_standalone"].ExecutionMode)

	database := applyAlters(t, dsn, changes, []string{"fk_groups", "fk_owners", "fk_standalone"},
		directPolicy{Enabled: true, MaxTableRows: maxRows})

	for table, wantRows := range map[string]int{"fk_groups": 12, "fk_owners": 2, "fk_standalone": 1} {
		assert.Equal(t, "datetime", columnType(t, db, table, "created_at"), "table %s", table)
		assert.Equal(t, wantRows, rowCount(t, db, table), "table %s keeps its rows", table)
	}
	assert.Zero(t, foreignKeyCount(t, db, database, "fk_owners"), "the foreign key is dropped")
}

// Any ALTER on a foreign key's parent also waits for the metadata locks of
// the tables that reference it. A transaction left open on the child blocks a
// direct column add on the parent, but it holds no lock on the parent, so the
// kill, scoped to the altered table, never reaches it. The apply fails as busy
// after the first bounded attempt, and the message names the child as a table
// whose lock the change can wait for. The open transaction keeps its
// session, and the parent is untouched.
func TestEngine_ExecuteAlterPhase_LockOnForeignKeyChildFailsBusy(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)

	reader, err := db.Conn(t.Context())
	require.NoError(t, err, "acquire the reading session")
	defer utils.CloseAndLog(reader)
	_, err = reader.ExecContext(t.Context(), "BEGIN")
	require.NoError(t, err, "open the transaction")
	// Ending the transaction first lets the conn return to the pool on an
	// early failure while it still holds the child's metadata lock.
	defer func() { _, _ = reader.ExecContext(t.Context(), "ROLLBACK") }()
	var readerID int64
	require.NoError(t, reader.QueryRowContext(t.Context(), "SELECT CONNECTION_ID()").Scan(&readerID))
	var rows int
	require.NoError(t, reader.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM `fk_owners`").Scan(&rows),
		"read the child, taking its shared metadata lock until the transaction ends")
	require.Equal(t, 2, rows)

	const lockWaitSeconds = 1
	_, state, errorMessage := runAlters(t, dsn, []string{"fk_groups"},
		[]string{"ALTER TABLE `fk_groups` ADD COLUMN `note` varchar(20) DEFAULT NULL"},
		directPolicy{Enabled: true, MaxTableBytes: 100 << 20, LockAcquisitionTimeoutSeconds: lockWaitSeconds})

	require.Equal(t, engine.StateFailed, state)
	assert.Contains(t, errorMessage, `Table "fk_groups" is busy`)
	assert.Contains(t, errorMessage, fmt.Sprintf("Each attempt waits up to %ds, and SchemaBot makes up to %d attempts,", lockWaitSeconds, directMaxAttempts))
	assert.Contains(t, errorMessage, `The change can also wait for the metadata locks of "fk_owners", linked to "fk_groups" by a foreign key. SchemaBot never kills a transaction holding one of those, and stops at the first attempt that waits for one.`)
	assert.Contains(t, errorMessage, `the server log names any session on "fk_groups" that blocked the change`)
	assert.NotContains(t, errorMessage, "Lock wait timeout exceeded",
		"the driver's own words are for the server log, not the pull request")

	assert.True(t, sessionExists(t, db, readerID), "the transaction open on the child is not killed")
	_, err = reader.ExecContext(t.Context(), "ROLLBACK")
	require.NoError(t, err, "end the child's transaction")
	var notes int
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT COUNT(*) FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'fk_groups' AND COLUMN_NAME = 'note'`).Scan(&notes))
	assert.Zero(t, notes, "the parent is untouched")
}

// createTriggerTable creates a table whose trigger fills a column on insert,
// with a TIMESTAMP column the schema files declare as DATETIME.
func createTriggerTable(t *testing.T, db *sql.DB) {
	t.Helper()
	dropTablesOnCleanup(t, db, "trg_audited")
	for _, stmt := range []string{
		"CREATE TABLE trg_audited (id BIGINT NOT NULL AUTO_INCREMENT, note VARCHAR(20) NOT NULL DEFAULT '', " +
			"created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id))",
		"CREATE TRIGGER trg_audited_bi BEFORE INSERT ON trg_audited FOR EACH ROW SET NEW.note = 'fired'",
		"INSERT INTO trg_audited (id) VALUES (1), (2)",
		"ANALYZE TABLE trg_audited",
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
}

// A table with a trigger, within the policy's bound, routes to direct
// execution: the plan records a direct verdict, and the apply runs the
// statement as native DDL, which keeps the trigger. Rows survive, the column
// lands as DATETIME, and a row inserted afterwards still fires the trigger.
func TestEngine_TriggerTableRunsDirect(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createTriggerTable(t, db)

	files := map[string]string{
		"trg_audited.sql": "CREATE TABLE trg_audited (id BIGINT NOT NULL AUTO_INCREMENT, note VARCHAR(20) NOT NULL DEFAULT '', " +
			"created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, PRIMARY KEY (id))",
	}
	changes := planTables(t, dsn, byteBoundPolicyMetadata(100<<20), files)
	require.Len(t, changes, 1)
	assert.Equal(t, engine.ExecutionModeDirect, changes["trg_audited"].ExecutionMode)
	assert.Regexp(t, `^the table has .+ of data and indexes$`, changes["trg_audited"].ModeReason)

	database := applyAlters(t, dsn, changes, []string{"trg_audited"}, directPolicy{Enabled: true, MaxTableBytes: 100 << 20})

	assert.Equal(t, "datetime", columnType(t, db, "trg_audited", "created_at"))
	assert.Equal(t, 2, rowCount(t, db, "trg_audited"))

	var triggers int
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT COUNT(*) FROM information_schema.TRIGGERS
		WHERE TRIGGER_SCHEMA = ? AND EVENT_OBJECT_TABLE = 'trg_audited'`, database).Scan(&triggers))
	assert.Equal(t, 1, triggers, "the trigger survives the statement")

	_, err := db.ExecContext(t.Context(), "INSERT INTO trg_audited (id) VALUES (3)")
	require.NoError(t, err)
	var note string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT note FROM trg_audited WHERE id = 3").Scan(&note))
	assert.Equal(t, "fired", note, "the trigger still fires")
}

// addOwnerColumn adds a column to the foreign key's child, where the copy
// process refuses the table and statements run direct. It runs in a session
// without the zero-date checks, so a zero-date default can be declared, the
// way a table created long ago under a laxer server sql_mode holds one.
func addOwnerColumn(t *testing.T, db *sql.DB, column, update string) {
	t.Helper()
	conn, err := db.Conn(t.Context())
	require.NoError(t, err, "acquire a session")
	defer utils.CloseAndLog(conn)
	for _, stmt := range []string{
		"SET SESSION sql_mode = 'NO_ENGINE_SUBSTITUTION'",
		"ALTER TABLE `fk_owners` ADD COLUMN " + column,
		update,
	} {
		_, err := conn.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}
}

// A direct statement that would rewrite rows fails rather than losing data:
// narrowing a column on the foreign key's child, below a value it holds, is
// refused by MySQL and the apply fails naming the error code. The column and
// the value are as they were. The plan does not flag narrowing as unsafe,
// since the engine's copy refuses a row that would change, so the direct path
// has to refuse it too.
func TestEngine_ExecuteAlterPhase_DirectNarrowingThatTruncatesFails(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)
	addOwnerColumn(t, db, "`label` varchar(20) DEFAULT NULL", "UPDATE `fk_owners` SET `label` = 'hello world' WHERE `group_id` = 1")

	_, state, errorMessage := runAlters(t, dsn, []string{"fk_owners"},
		[]string{"ALTER TABLE `fk_owners` MODIFY COLUMN `label` varchar(5) DEFAULT NULL"},
		directPolicy{Enabled: true, MaxTableBytes: 100 << 20})

	require.Equal(t, engine.StateFailed, state)
	assert.Contains(t, errorMessage, "(error 1265)")
	assert.NotContains(t, errorMessage, "hello world")
	assert.Equal(t, "varchar(20)", columnType(t, db, "fk_owners", "label"))
	var label string
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT `label` FROM `fk_owners` WHERE `group_id` = 1").Scan(&label))
	assert.Equal(t, "hello world", label, "the value is not truncated")
}

// A direct statement on a table that holds and defaults to a zero date runs:
// direct statements refuse to rewrite rows, but they keep the zero-date checks
// off, as the engine's own sessions do, so a table from a laxer server
// sql_mode can still be altered, and its zero dates stay as they were.
func TestEngine_ExecuteAlterPhase_DirectAlterOnZeroDateTableRuns(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	createForeignKeyPair(t, db)
	addOwnerColumn(t, db, "`legacy_at` datetime NOT NULL DEFAULT '0000-00-00 00:00:00'", "UPDATE `fk_owners` SET `legacy_at` = '0000-00-00 00:00:00'")

	_, state, errorMessage := runAlters(t, dsn, []string{"fk_owners"},
		[]string{"ALTER TABLE `fk_owners` ADD COLUMN `note` varchar(20) DEFAULT NULL"},
		directPolicy{Enabled: true, MaxTableBytes: 100 << 20})

	require.Equal(t, engine.StateCompleted, state, "schema change error: %s", errorMessage)
	assert.Equal(t, "varchar(20)", columnType(t, db, "fk_owners", "note"))
	var zeroDates int
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT COUNT(*) FROM `fk_owners` WHERE CAST(`legacy_at` AS CHAR) = '0000-00-00 00:00:00'").Scan(&zeroDates))
	assert.Equal(t, 2, zeroDates, "the zero dates are kept")
}
