//go:build integration

package pendingdrops

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"os"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"

	"github.com/block/schemabot/pkg/testutil"

	_ "github.com/block/mysql"
)

var sharedDSN string

func TestMain(m *testing.M) {
	ctx := context.Background()

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testutil.MySQLContainerRequest("mysql:8.0", "testdb"),
		Started:          true,
	})
	if err != nil {
		log.Fatalf("start mysql container: %v", err)
	}

	sharedDSN, err = testutil.MySQLDSN(ctx, container, "testdb", "parseTime=true")
	if err != nil {
		log.Fatalf("build mysql dsn: %v", err)
	}

	code := m.Run()

	if err := container.Terminate(ctx); err != nil {
		log.Printf("terminate mysql container: %v", err)
	}
	os.Exit(code)
}

// setupPendingDropsTest connects to the shared server and removes its pending
// drops database, so each test starts with an empty quarantine.
func setupPendingDropsTest(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("block-mysql", sharedDSN)
	require.NoError(t, err, "connect to mysql")
	t.Cleanup(func() { utils.CloseAndLog(db) })
	require.NoError(t, testutil.PingMySQL(t.Context(), db), "reach mysql")

	_, err = db.ExecContext(t.Context(), fmt.Sprintf("DROP DATABASE IF EXISTS `%s`", Database))
	require.NoError(t, err, "reset quarantine database")
	return db
}

// createQuarantinedTable creates a table in the quarantine database named as
// if it was quarantined at the given time.
func createQuarantinedTable(t *testing.T, db *sql.DB, table string, quarantinedAt time.Time) string {
	t.Helper()
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", Database))
	require.NoError(t, err, "create quarantine database")

	name := TableName("testdb", table, quarantinedAt)
	_, err = db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT)", Database, name))
	require.NoError(t, err, "create quarantined table")
	return name
}

// createUnparseableQuarantineTable creates a table in the quarantine database
// whose name carries no timestamp prefix.
func createUnparseableQuarantineTable(t *testing.T, db *sql.DB, name string) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), fmt.Sprintf("CREATE DATABASE IF NOT EXISTS `%s`", Database))
	require.NoError(t, err, "create quarantine database")
	_, err = db.ExecContext(t.Context(), fmt.Sprintf("CREATE TABLE `%s`.`%s` (id INT)", Database, name))
	require.NoError(t, err, "create unparseable quarantined table")
}

func quarantinedTables(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(),
		"SELECT table_name FROM information_schema.tables WHERE table_schema = ? ORDER BY table_name",
		Database)
	require.NoError(t, err, "query quarantined tables")
	defer utils.CloseAndLog(rows)

	var tables []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name), "scan table name")
		tables = append(tables, name)
	}
	require.NoError(t, rows.Err(), "iterate quarantined tables")
	return tables
}
