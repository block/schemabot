//go:build integration

package spirit

import (
	"context"
	"net"
	"sync/atomic"
	"testing"

	drivermysql "github.com/block/mysql"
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
// copy an earlier apply left behind. Every one of those reads goes over the
// connection the schema read dialled, so planning a rollout member costs one
// connection handshake to its target rather than one per step.
func TestEngine_Plan_ReadsTheTargetOverOneConnection(t *testing.T) {
	dsn, db := setupTestMySQL(t)
	cleanupTables(t, db)
	// The other tests in this package plan the whole test database, so the
	// table must not outlive this one.
	cleanupCtx := context.WithoutCancel(t.Context())
	t.Cleanup(func() {
		_, err := db.ExecContext(cleanupCtx, "DROP TABLE IF EXISTS `users`")
		assert.NoError(t, err, "drop users table")
	})
	_, err := db.ExecContext(t.Context(), `CREATE TABLE users (
		id INT PRIMARY KEY AUTO_INCREMENT,
		name VARCHAR(100) NOT NULL
	)`)
	require.NoError(t, err, "create table")

	cfg, err := drivermysql.ParseDSN(dsn)
	require.NoError(t, err, "parse DSN")
	cfg.Net = planDialNetwork

	before := planDials.Load()
	result, err := New(Config{}).Plan(t.Context(), &engine.PlanRequest{
		Database: "testdb",
		SchemaFiles: testSchemaFiles(map[string]string{
			"users.sql": `CREATE TABLE users (
				id INT PRIMARY KEY AUTO_INCREMENT,
				name VARCHAR(100) NOT NULL,
				email VARCHAR(255) NULL
			)`,
		}),
		Credentials: &engine.Credentials{DSN: cfg.FormatDSN()},
	})
	require.NoError(t, err, "Plan()")

	require.Len(t, result.FlatDDL(), 1)
	assert.True(t, containsAddColumn(result.FlatDDL()[0], "email"), "plan should add the email column: %s", result.FlatDDL()[0])
	assert.True(t, result.ExistingCopiesChecked, "the plan should have looked for an existing copy")
	assert.Equal(t, int64(1), planDials.Load()-before, "the plan should dial the target once")
}
