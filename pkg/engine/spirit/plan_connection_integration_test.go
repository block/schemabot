//go:build integration

package spirit

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"

	drivermysql "github.com/block/mysql"
	"github.com/block/spirit/pkg/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

// planDialNetwork is a dial network that counts the connections opened through
// it, so a test can tell how many times a plan dialled the target.
const planDialNetwork = "plan-dial-count"

var planDials atomic.Int64

func init() {
	drivermysql.RegisterDialContext(planDialNetwork, func(ctx context.Context, addr string) (net.Conn, error) {
		planDials.Add(1)
		var d net.Dialer
		return d.DialContext(ctx, "tcp", addr)
	})
}

// fetchCurrentSchemaFromDSN reads the live schema the way a plan does, over a
// target connection the test owns and closes.
func fetchCurrentSchemaFromDSN(t *testing.T, eng *Engine, dsn, database string) (*liveSchema, error) {
	t.Helper()
	target := &lazyTargetDB{dsn: dsn}
	t.Cleanup(target.close)
	return eng.fetchCurrentSchema(t.Context(), target, database, engine.IgnoredTables{}, engine.DroppedTables{})
}

// A plan that alters a table reads the live schema, then probes the table's
// size, judges the ALTER against the direct execution policy, and looks for a
// copy an earlier apply left behind. The schema read overlaps its table reads
// over a pool of at most table.SchemaLoadConcurrency connections, and every
// step after it reuses that pool, so a database with more tables than that
// still costs no more dials than the pool holds.
func TestEngine_Plan_ReadsTheTargetOverOnePool(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)

	// More tables than the loader reads at once, so the read has to overlap
	// and the pool fills.
	tables := []string{"users"}
	for i := range 2 * table.SchemaLoadConcurrency {
		tables = append(tables, fmt.Sprintf("pool_probe_%02d", i))
	}
	// The other tests in this package plan the whole test database, so the
	// tables must not outlive this one.
	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		for _, name := range tables {
			_, err := db.ExecContext(cleanupCtx, "DROP TABLE IF EXISTS `"+name+"`")
			assert.NoError(t, err, "drop table %s", name)
		}
	})
	_, err := db.ExecContext(t.Context(), `CREATE TABLE users (
		id INT PRIMARY KEY AUTO_INCREMENT,
		name VARCHAR(100) NOT NULL
	)`)
	require.NoError(t, err, "create table users")
	files := map[string]string{
		"users.sql": `CREATE TABLE users (
			id INT PRIMARY KEY AUTO_INCREMENT,
			name VARCHAR(100) NOT NULL,
			email VARCHAR(255) NULL
		)`,
	}
	for _, name := range tables[1:] {
		ddl := "CREATE TABLE `" + name + "` (\n  `id` int NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci"
		_, err := db.ExecContext(t.Context(), ddl)
		require.NoError(t, err, "create table %s", name)
		files[name+".sql"] = ddl
	}

	cfg, err := drivermysql.ParseDSN(dsn)
	require.NoError(t, err, "parse DSN")
	cfg.Net = planDialNetwork

	before := planDials.Load()
	result, err := New(Config{}).Plan(t.Context(), &engine.PlanRequest{
		Database:    "testdb",
		SchemaFiles: testSchemaFiles(files),
		Credentials: &engine.Credentials{DSN: cfg.FormatDSN()},
	})
	require.NoError(t, err, "Plan()")

	require.Len(t, result.FlatDDL(), 1)
	assert.True(t, containsAddColumn(result.FlatDDL()[0], "email"), "plan should add the email column: %s", result.FlatDDL()[0])
	assert.True(t, result.ExistingCopiesChecked, "the plan should have looked for an existing copy")
	dials := planDials.Load() - before
	assert.GreaterOrEqual(t, dials, int64(1), "the plan should dial the target")
	assert.LessOrEqual(t, dials, int64(table.SchemaLoadConcurrency), "the plan should open no more connections than its one pool holds")
}
