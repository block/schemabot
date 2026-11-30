//go:build integration

package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// An operator applies a reviewed DROP TABLE public.orders while a writer holds
// the table open, sees the apply waiting on that writer, and cancels. The
// drop never requests the table's lock: the apply settles cancelled and the
// table, with its rows, is still there once the writer ends.
func TestEngineCancelTableDropWaitingForItsLock(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "cancel_table_drop_wait")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.orders (id bigint PRIMARY KEY, ref text);
		CREATE TABLE public.users (id bigint PRIMARY KEY);
		INSERT INTO public.orders (id, ref) VALUES (2, 'kept')`)
	require.NoError(t, err)
	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: "app",
		SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
			"users.sql": "CREATE TABLE users (id bigint PRIMARY KEY)",
		}}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err)
	require.Len(t, result.Changes, 1)
	require.Len(t, result.Changes[0].TableChanges, 1)
	drop := result.Changes[0].TableChanges[0]
	require.Equal(t, "DROP TABLE public.orders", drop.DDL)
	require.NotEmpty(t, drop.Metadata[reviewedTableDropMetadataKey], "the plan records the table it drops")

	writer := holdOrdersWriter(t, db)
	defer writer.release(t)
	got := cancelPlannedStepWaitingForItsLock(t, dsn, drop)
	assert.Equal(t, engine.StateCancelled, got.State)
	assert.Equal(t, stepCancelledDetail, got.ErrorMessage)

	writer.release(t)
	assert.True(t, testutil.PostgresTableExists(t, db, "public", "orders"), "a cancelled drop must leave the table")
	var rows int
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT count(*) FROM public.orders`).Scan(&rows))
	assert.Equal(t, 1, rows, "the table keeps its committed rows")
}

// An operator applies a reviewed drop of users.legacy while a writer holds
// the table open, sees the apply waiting on that writer, and cancels. The
// drop never runs: the apply settles cancelled and the column is still there
// once the writer ends.
func TestEngineCancelReviewedDropWaitingForItsLock(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "cancel_reviewed_drop_wait")
	_, err := db.ExecContext(t.Context(), "CREATE TABLE public.users (id bigint PRIMARY KEY, legacy text)")
	require.NoError(t, err)
	drop := planReviewedDrop(t, dsn)

	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	tx, err := conn.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	// A defer rather than a t.Cleanup: closing the conn waits for its open
	// transaction, so the rollback has to run first.
	defer func() {
		_ = tx.Rollback()
		utils.CloseAndLog(conn)
	}()
	_, err = tx.ExecContext(t.Context(), "INSERT INTO public.users (id, legacy) VALUES (1, 'held')")
	require.NoError(t, err)

	got := cancelPlannedStepWaitingForItsLock(t, dsn, drop)
	assert.Equal(t, engine.StateCancelled, got.State)
	assert.Equal(t, stepCancelledDetail, got.ErrorMessage)

	require.NoError(t, tx.Rollback())
	assert.True(t, legacyColumnExists(t, db), "a cancelled drop must leave the column")
}

// cancelPlannedStepWaitingForItsLock applies change, waits until its progress
// names the session holding the table, cancels it, and returns the settled
// progress.
func cancelPlannedStepWaitingForItsLock(t *testing.T, dsn string, change engine.TableChange) *engine.ProgressResult {
	t.Helper()
	eng := New()
	applied, err := eng.Apply(t.Context(), plannedApplyRequest(dsn, change))
	require.NoError(t, err)
	require.True(t, applied.Accepted)
	require.Eventually(t, func() bool {
		got, progressErr := eng.Progress(t.Context(), progressRequestFor(change.Table))
		return progressErr == nil && got.Metadata["lock_holder_pid"] != ""
	}, postgresApplyDeadline, 10*time.Millisecond, "the drop never reported waiting for the open writer")

	cancelCtx, cancel := context.WithTimeout(t.Context(), postgresApplyDeadline)
	defer cancel()
	result, err := eng.Cancel(cancelCtx, cancelRequestFor(change.Table))
	require.NoError(t, err)
	assert.True(t, result.Accepted)
	assert.Equal(t, "Schema change cancelled before its statement committed", result.Message)
	return awaitPostgresProgress(t, eng, change.Table)
}
