//go:build integration

package postgres

import (
	"log/slog"
	"testing"
	"time"

	"github.com/block/pg-sprite/pkg/dbconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/testutil"
)

// Two SchemaBot instances with separate storage point at the same database.
// While one of them holds the table lock on public.widgets, the other's
// apply of the same table is refused before it runs anything, and the
// refusal names the apply in its way. Once the first lets go, the same apply
// runs, and its drive releases the lock when it ends.
func TestApplyRefusesATableAnotherApplyHolds(t *testing.T) {
	dsn, _ := testutil.StartSharedPostgres(t, "table_lock_test")
	admin, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	t.Cleanup(admin.Close)

	other, err := dbconn.AcquireTableLock(t.Context(),
		dbconn.Config{URL: dsn, ApplicationName: applyApplicationName("apply_other_instance")}, "public", "widgets")
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Release(t.Context()) })

	change := nativeApply{applyIdentifier: "apply_this_instance", namespace: "public", table: "widgets",
		sql: "CREATE TABLE widgets (id serial PRIMARY KEY)"}
	apply := func() error {
		return executeOptimistic(t.Context(), targetConn{dsn: dsn}, change,
			DefaultNativeSafeTableSizeLimitBytes, newTestTracker(t), slog.Default(), "")
	}

	err = apply()
	var lockedErr *tableLockedError
	require.ErrorAs(t, err, &lockedErr)
	r := classifyRefusal(err, "widgets")
	require.NotNil(t, r)
	assert.Equal(t, "table-locked-by-another-apply", r.reason)
	assert.Contains(t, r.detail, "another SchemaBot apply (apply_other_instance) holds the lock on table public.widgets")
	assert.Contains(t, r.detail, "wait for that apply to finish, or stop it where it runs, then apply again")
	var created bool
	require.NoError(t, admin.QueryRow(t.Context(), `SELECT to_regclass('public.widgets') IS NOT NULL`).Scan(&created))
	assert.False(t, created, "a refused apply runs nothing")

	require.NoError(t, other.Release(t.Context()))
	require.NoError(t, apply())
	require.NoError(t, admin.QueryRow(t.Context(), `SELECT to_regclass('public.widgets') IS NOT NULL`).Scan(&created))
	assert.True(t, created)
	_, held, err := dbconn.LookupTableLockHolder(t.Context(), admin, "public", "widgets")
	require.NoError(t, err)
	assert.False(t, held, "the drive releases its table lock when it ends")
}

// A partitioned index build takes the table lock through pg-sprite's own
// build rather than through the drive, and is refused the same way: while
// another apply holds public.events, the build creates no index and the
// refusal names that apply.
func TestPartitionedIndexBuildRefusesATableAnotherApplyHolds(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "table_lock_partitioned_test")
	createPartitionedEvents(t, db)

	other, err := dbconn.AcquireTableLock(t.Context(),
		dbconn.Config{URL: dsn, ApplicationName: applyApplicationName("apply_other_instance")}, "public", "events")
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Release(t.Context()) })

	change := nativeApply{applyIdentifier: "apply_this_instance", namespace: "public", table: "events",
		sql: plannedPartitionedIndexDDL, partitionedIndex: true, concurrentIndexMaxDuration: time.Minute}
	err = executeOptimistic(t.Context(), targetConn{dsn: dsn}, change,
		DefaultNativeSafeTableSizeLimitBytes, newTestTracker(t), slog.Default(), "")

	var lockedErr *tableLockedError
	require.ErrorAs(t, err, &lockedErr)
	r := classifyRefusal(err, "events")
	require.NotNil(t, r)
	assert.Equal(t, "table-locked-by-another-apply", r.reason)
	assert.Contains(t, r.detail, "another SchemaBot apply (apply_other_instance) holds the lock on table public.events")
	var built bool
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT to_regclass('public.events_kind_idx') IS NOT NULL`).Scan(&built))
	assert.False(t, built, "a refused build creates no index")
}
