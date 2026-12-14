//go:build integration

package tern

import (
	"log/slog"
	"testing"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/testutil"
)

// A server with pending drops turned on hands its PostgreSQL deployments the
// pending_drops metadata. A pull request deletes legacy_orders.sql, and the
// approved drop is applied through that deployment's local client. The table
// is not dropped: it sits, rows and all, in a quarantine schema of its own,
// and the quarantine log names that schema, so it can be moved back until
// the retention period ends.
func TestLocalClientPostgresQuarantinesADropWhenPendingDropsIsOn(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	const database = "pending_drops_quarantine"
	_, storageDSN := setupMySQLContainer(t)
	setupStorageSchema(t, storageDSN)
	cleanupTasks(t, storageDSN)
	targetDSN, targetDB := testutil.StartSharedPostgres(t, database)
	for _, stmt := range []string{
		`CREATE TABLE public.orders (id bigint PRIMARY KEY)`,
		`CREATE TABLE public.legacy_orders (id bigint PRIMARY KEY)`,
		`INSERT INTO public.legacy_orders VALUES (1), (2), (3)`,
	} {
		_, err := targetDB.ExecContext(t.Context(), stmt)
		require.NoError(t, err)
	}

	stor := createStorage(t, storageDSN)
	defer utils.CloseAndLog(stor)
	client, err := NewLocalClient(LocalConfig{
		Database:  database,
		Type:      storage.DatabaseTypePostgres,
		TargetDSN: targetDSN,
		Metadata:  map[string]string{"pending_drops": "true"},
	}, stor, slog.Default())
	require.NoError(t, err)
	defer utils.CloseAndLog(client)

	plan, err := client.Plan(t.Context(), &ternv1.PlanRequest{
		Database:    database,
		Type:        storage.DatabaseTypePostgres,
		Environment: localClientTestEnvironment,
		SchemaFiles: map[string]*ternv1.SchemaFiles{"public": {Files: map[string]string{
			"orders.sql": `CREATE TABLE orders (id bigint PRIMARY KEY);`,
		}}},
	})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	require.Equal(t, "legacy_orders", plan.Changes[0].TableChanges[0].GetTableName())

	applyResponse, err := client.Apply(t.Context(), &ternv1.ApplyRequest{
		PlanId:      plan.PlanId,
		Environment: localClientTestEnvironment,
		DdlChanges:  plan.Changes[0].TableChanges,
		Options:     map[string]string{"allow_unsafe": "true"},
	})
	require.NoError(t, err)
	require.True(t, applyResponse.Accepted, applyResponse.ErrorMessage)
	driveQueuedApply(t, stor, client, applyResponse.ApplyId)
	apply, err := stor.Applies().GetByApplyIdentifier(t.Context(), applyResponse.ApplyId)
	require.NoError(t, err)
	require.NotNil(t, apply)
	require.Equal(t, state.Apply.Completed, apply.State, apply.ErrorMessage)

	var inPublic bool
	require.NoError(t, targetDB.QueryRowContext(t.Context(),
		`SELECT to_regclass('public.legacy_orders') IS NOT NULL`).Scan(&inPublic))
	assert.False(t, inPublic, "the table left the namespace it was dropped from")

	var quarantineSchema string
	require.NoError(t, targetDB.QueryRowContext(t.Context(),
		`SELECT quarantine_schema FROM _pending_drops.schemabot_quarantine_log
		 WHERE source_schema = 'public' AND source_table = 'legacy_orders'`).Scan(&quarantineSchema))
	assert.Regexp(t, `^_pending_drops_\d{17}_legacy_orders$`, quarantineSchema)

	var rows int
	require.NoError(t, targetDB.QueryRowContext(t.Context(),
		`SELECT count(*) FROM "`+quarantineSchema+`".legacy_orders`).Scan(&rows))
	assert.Equal(t, 3, rows, "the quarantined table keeps its rows")
}
