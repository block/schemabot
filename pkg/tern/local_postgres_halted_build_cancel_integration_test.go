//go:build integration

package tern

import (
	"context"
	"database/sql"
	"log/slog"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/testutil"
)

// invalidIndexesOn counts the invalid indexes on public.orders.
func invalidIndexesOn(t *testing.T, db *sql.DB) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT count(*) FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON c.oid = i.indrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'public' AND c.relname = 'orders' AND NOT i.indisvalid`).Scan(&n))
	return n
}

// A pod halts for shutdown while its CREATE INDEX CONCURRENTLY is building. A
// halt records no operator cancel, so the build's invalid index stays and the
// apply waits as failed_retryable for another drive. The operator then cancels,
// and a new engine instance serves the cancel: it tracks no apply, so it has
// no build to end and no way to know one left an index. The cancel records the
// apply cancelled, and its release must drop the invalid index the halted
// build left, as the cancel of a build running in the same process does.
func TestLocalClientPostgresCancelAfterAHaltDropsTheHaltedBuildsIndex(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	const database = "halted_build_cancel"
	_, storageDSN := setupMySQLContainer(t)
	setupStorageSchema(t, storageDSN)
	cleanupTasks(t, storageDSN)
	targetDSN, targetDB := testutil.StartSharedPostgres(t, database)
	_, err := targetDB.ExecContext(t.Context(), `
		CREATE TABLE public.orders (id bigint PRIMARY KEY, note text);
		INSERT INTO public.orders SELECT g, 'note ' || g FROM pg_catalog.generate_series(1, 1000) g`)
	require.NoError(t, err)

	stor := createStorage(t, storageDSN)
	t.Cleanup(func() { utils.CloseAndLog(stor) })
	config := LocalConfig{Database: database, Type: storage.DatabaseTypePostgres, TargetDSN: targetDSN,
		SchemaOverrides: map[string]string{"logical": "public"}}
	clientA, err := NewLocalClient(config, stor, slog.Default())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(clientA) })

	plan, err := clientA.Plan(t.Context(), &ternv1.PlanRequest{Database: database, Type: storage.DatabaseTypePostgres,
		SchemaFiles: map[string]*ternv1.SchemaFiles{"logical": {Files: map[string]string{
			"orders.sql": "CREATE TABLE orders (id bigint PRIMARY KEY, note text);\nCREATE INDEX orders_note_idx ON orders (note);",
		}}}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)

	blocker := holdOlderWriter(t, targetDB)

	result, err := clientA.Apply(t.Context(), &ternv1.ApplyRequest{PlanId: plan.PlanId, Environment: localClientTestEnvironment,
		DdlChanges: plan.Changes[0].TableChanges})
	require.NoError(t, err)
	require.True(t, result.Accepted, result.ErrorMessage)

	// Drive once by hand, the way a pod drives a claim, so no continuous
	// operator claims the apply again after the halt.
	apply := resolveDispatchedApply(t, stor, result.ApplyId)
	claimed := claimApplyForDrive(t, stor, apply.ID)
	driveCtx := storage.WithApplyLease(t.Context(), claimed.Lease())
	driveDone := make(chan error, 1)
	go func() { driveDone <- clientA.ResumeApply(driveCtx, claimed) }()

	// The build reports progress before its catalog entry is visible, so the
	// halt waits for both: halted earlier, it would leave no index to drop.
	require.Eventually(t, func() bool { return indexBuildsRunning(t, targetDB) == 1 && invalidIndexesOn(t, targetDB) == 1 },
		postgresCancelDeadline, 50*time.Millisecond, "the index build never created its invalid catalog entry")

	haltCtx, haltCancel := context.WithTimeout(t.Context(), postgresCancelDeadline)
	defer haltCancel()
	require.NoError(t, clientA.HaltForShutdown(haltCtx))
	require.Eventually(t, func() bool { return indexBuildsRunning(t, targetDB) == 0 },
		postgresCancelDeadline, 50*time.Millisecond, "the halt must end the build")
	require.NoError(t, blocker.Rollback())

	select {
	case err := <-driveDone:
		require.NoError(t, err, "the halted drive hands the apply back")
	case <-time.After(postgresCancelDeadline):
		t.Fatal("the halted drive never returned")
	}

	afterHalt := resolveDispatchedApply(t, stor, result.ApplyId)
	require.False(t, state.IsTerminalApplyState(afterHalt.State), "the halt leaves the apply active for another drive")
	require.Equal(t, 1, invalidIndexesOn(t, targetDB), "the halted build leaves its invalid index")

	// A new process: a second LocalClient owns a second engine tracking nothing.
	clientB, err := NewLocalClient(config, stor, slog.Default())
	require.NoError(t, err)
	t.Cleanup(func() { utils.CloseAndLog(clientB) })
	require.NotSame(t, clientA.getEngine(), clientB.getEngine())

	cancelResp, err := clientB.Cancel(t.Context(), &ternv1.CancelRequest{ApplyId: result.ApplyId, Environment: localClientTestEnvironment})
	require.NoError(t, err)
	require.True(t, cancelResp.Accepted, cancelResp.ErrorMessage)

	expireApplyLease(t, storageDSN, afterHalt.ID)
	claimed2 := claimApplyForDrive(t, stor, afterHalt.ID)
	driveCtx2 := storage.WithApplyLease(t.Context(), claimed2.Lease())
	require.NoError(t, clientB.ResumeApply(driveCtx2, claimed2))

	settled := resolveDispatchedApply(t, stor, result.ApplyId)
	assert.Equal(t, state.Apply.Cancelled, settled.State, settled.ErrorMessage)
	tasks, err := stor.Tasks().GetByApplyID(t.Context(), settled.ID)
	require.NoError(t, err)
	require.Len(t, tasks, 1)
	assert.Equal(t, state.Task.Cancelled, tasks[0].State)
	assert.Zero(t, invalidIndexesOn(t, targetDB), "a cancelled apply leaves no invalid index behind")
}
