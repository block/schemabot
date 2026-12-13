//go:build integration

package sqlstore

import (
	"context"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/storagetest"
)

// TestPendingDropStore_StaleLeaseIsTakenOver verifies on MySQL that a driver
// that stopped heartbeating gives its pending drop up to the next claim.
func TestPendingDropStore_StaleLeaseIsTakenOver(t *testing.T) {
	clearTables(t)
	storagetest.TestStalePendingDropLeaseIsTakenOver(t, NewMySQL(testDB), func(t *testing.T, pendingDropID int64) {
		t.Helper()
		_, err := testDB.ExecContext(t.Context(), `
			UPDATE pending_drops SET lease_heartbeat = NOW() - INTERVAL ? SECOND
			WHERE id = ?
		`, int64(storage.ApplyLeaseStaleAfter.Seconds())+1, pendingDropID)
		require.NoError(t, err)
	})
}

// A confirm claim reads only the drops that still have an expected copy, so a
// long history of settled drops costs it nothing: MySQL finds the expected
// copies on the copy state index instead of walking every drop by its key.
func TestMySQLPendingDropConfirmClaimStaysIndexed(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), planGuardDeadline)
	defer cancel()
	clearTables(t)

	conn, err := testDB.Conn(ctx)
	require.NoError(t, err)
	defer utils.CloseAndLog(conn)
	_, err = conn.ExecContext(ctx, "SET SESSION cte_max_recursion_depth = 100000")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `
		INSERT INTO pending_drops (drop_identifier, apply_id, database_name, database_type, environment, schema_name, table_name)
		WITH RECURSIVE seq (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < 20000)
		SELECT CONCAT('drop-', n), n, 'shop', 'mysql', 'production', 'shop', CONCAT('t_', n)
		FROM seq`)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, `
		INSERT INTO pending_drop_targets (pending_drop_id, deployment, target, state)
		SELECT id, 'primary', 'db-a', IF(id = 20000, ?, ?) FROM pending_drops`,
		storage.PendingDropTargetExpected, storage.PendingDropTargetQuarantined)
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "ANALYZE TABLE pending_drops, pending_drop_targets")
	require.NoError(t, err)

	query, args, err := claimablePendingDropQuery(MySQLDialect{}, storage.PendingDropArmConfirm, 0)
	require.NoError(t, err)
	plan := explainPlan(ctx, t, testDB, "FORMAT=TREE "+query, args...)
	assert.Contains(t, plan, "using idx_pending_drop_target_state",
		"the claim must find the expected copies on the copy state index: %s", plan)
	assert.NotContains(t, plan, "Index scan on d using PRIMARY",
		"the claim must not walk every drop by its key: %s", plan)
}
