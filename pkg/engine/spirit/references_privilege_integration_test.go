//go:build integration

package spirit

import (
	"context"
	"database/sql"
	"log/slog"
	"os"
	"testing"

	"github.com/block/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

const (
	refPrivUser     = "refpriv_user"
	refPrivPassword = "refpriv-pw"
	refPrivParent   = "CREATE TABLE `refpriv_parent` (`id` int NOT NULL, PRIMARY KEY (`id`))"
	refPrivChild    = "CREATE TABLE `refpriv_child` (`id` int NOT NULL, `parent_id` int NOT NULL, " +
		"PRIMARY KEY (`id`), KEY `parent_id` (`parent_id`), " +
		"CONSTRAINT `refpriv_child_parent` FOREIGN KEY (`parent_id`) REFERENCES `refpriv_parent` (`id`))"
	refPrivReason = "`REFERENCES` privilege on `testdb`.`refpriv_parent`"
)

// setupReferencesPrivilegeTarget creates refpriv_parent and a user that holds
// every privilege on the test database except REFERENCES, and returns that
// user's DSN.
func setupReferencesPrivilegeTarget(t *testing.T) (*sql.DB, string) {
	t.Helper()
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	_, err := db.ExecContext(t.Context(), refPrivParent)
	require.NoError(t, err, "create refpriv_parent")
	// Children before the parent, so a child a failed test left behind does
	// not block the parent's drop.
	dropTablesOnCleanup(t, db, "refpriv_child", "refpriv_plain", "refpriv_parent")

	_, err = db.ExecContext(t.Context(), "CREATE USER IF NOT EXISTS '"+refPrivUser+"'@'%' IDENTIFIED BY '"+refPrivPassword+"'")
	require.NoError(t, err, "create user")
	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		_, err := db.ExecContext(cleanupCtx, "DROP USER IF EXISTS '"+refPrivUser+"'@'%'")
		assert.NoError(t, err, "drop user")
	})
	for _, stmt := range []string{
		"GRANT ALL PRIVILEGES ON `testdb`.* TO '" + refPrivUser + "'@'%'",
		"REVOKE REFERENCES ON `testdb`.* FROM '" + refPrivUser + "'@'%'",
	} {
		_, err = db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}

	cfg, err := mysql.ParseDSN(dsn)
	require.NoError(t, err, "parse DSN")
	cfg.User = refPrivUser
	cfg.Passwd = refPrivPassword
	return db, cfg.FormatDSN()
}

func planReferencesPrivilege(t *testing.T, dsn string) engine.TableChange {
	t.Helper()
	eng := New(Config{Logger: slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))})
	result, err := eng.Plan(t.Context(), &engine.PlanRequest{
		Database: testDatabase,
		SchemaFiles: testSchemaFiles(map[string]string{
			"refpriv_parent.sql": refPrivParent,
			"refpriv_child.sql":  refPrivChild,
		}),
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "Plan()")
	changes := result.FlatTableChanges()
	require.Len(t, changes, 1)
	require.Equal(t, "refpriv_child", changes[0].Table)
	return changes[0]
}

// A new table with a foreign key needs REFERENCES on the table it references,
// and MySQL refuses the CREATE TABLE without it however the statement runs.
// The plan blocks the statement and names the grant to add, so the operator
// fixes the target's grants before an apply fails on them. Once the grant is
// given, the same plan carries no verdict.
func TestEngine_Plan_BlocksCreateTableWithoutReferencesPrivilege(t *testing.T) {
	db, dsn := setupReferencesPrivilegeTarget(t)

	change := planReferencesPrivilege(t, dsn)
	assert.Equal(t, engine.ExecutionModeBlocked, change.ExecutionMode)
	assert.Equal(t, "refpriv_child", change.Table)
	assert.Contains(t, change.ModeReason, refPrivReason)

	_, err := db.ExecContext(t.Context(), "GRANT REFERENCES ON `testdb`.`refpriv_parent` TO '"+refPrivUser+"'@'%'")
	require.NoError(t, err, "grant REFERENCES on refpriv_parent")
	change = planReferencesPrivilege(t, dsn)
	assert.Empty(t, change.ExecutionMode, "the grant clears the verdict")
	assert.Empty(t, change.ModeReason)
}

// REFERENCES granted to a role the user activates at login counts the same
// as a direct grant, so the plan does not block a statement MySQL will run.
func TestEngine_Plan_CountsReferencesHeldThroughDefaultRole(t *testing.T) {
	db, dsn := setupReferencesPrivilegeTarget(t)

	const role = "refpriv_role"
	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		_, err := db.ExecContext(cleanupCtx, "DROP ROLE IF EXISTS '"+role+"'")
		assert.NoError(t, err, "drop role")
	})
	for _, stmt := range []string{
		"CREATE ROLE IF NOT EXISTS '" + role + "'",
		"GRANT REFERENCES ON `testdb`.`refpriv_parent` TO '" + role + "'",
		"GRANT '" + role + "' TO '" + refPrivUser + "'@'%'",
		"SET DEFAULT ROLE '" + role + "' TO '" + refPrivUser + "'@'%'",
	} {
		_, err := db.ExecContext(t.Context(), stmt)
		require.NoError(t, err, stmt)
	}

	change := planReferencesPrivilege(t, dsn)
	assert.Empty(t, change.ExecutionMode, "a default role's grant clears the verdict")
	assert.Empty(t, change.ModeReason)
}

// An apply whose CREATE TABLE needs a privilege the target's user lacks fails
// before it creates any table, with a permanent failure that names the grant
// to add rather than MySQL's generic access-denied error. The table listed
// before it is not created either, so granting the privilege and applying
// again starts from the same target.
func TestEngine_Apply_FailsCreateTableWithoutReferencesPrivilege(t *testing.T) {
	db, dsn := setupReferencesPrivilegeTarget(t)

	eng := newDrainOutcomeTestEngine()
	result, err := eng.Apply(t.Context(), &engine.ApplyRequest{
		Database: testDatabase,
		Changes: []engine.SchemaChange{{
			Namespace: testDatabase,
			TableChanges: []engine.TableChange{
				{Table: "refpriv_plain", DDL: "CREATE TABLE `refpriv_plain` (`id` int NOT NULL, PRIMARY KEY (`id`))"},
				{Table: "refpriv_child", DDL: refPrivChild},
			},
		}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "Apply()")
	require.True(t, result.Accepted, "apply not accepted: %s", result.Message)
	defer eng.Drain()

	progress := waitForTerminalOutcome(t, eng, engine.StateFailed)
	assert.Contains(t, progress.ErrorMessage, "`refpriv_child`: ")
	assert.Contains(t, progress.ErrorMessage, refPrivReason)
	assert.False(t, progress.Retryable, "a retry fails the same way until the privilege is granted")
	assert.False(t, tableExists(t, db, "refpriv_plain"), "no table is created before the privilege check passes")
	assert.False(t, tableExists(t, db, "refpriv_child"))
}
