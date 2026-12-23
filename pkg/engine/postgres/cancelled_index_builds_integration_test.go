//go:build integration

package postgres

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/testutil"
)

const orderNoteIndexBuild = "CREATE UNIQUE INDEX CONCURRENTLY orders_note_idx ON public.orders (note)"

// invalidIndexCount returns how many indexes of public.<table> are invalid.
func invalidIndexCount(t *testing.T, db *sql.DB, table string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT count(*) FROM pg_catalog.pg_index
		WHERE indrelid = pg_catalog.to_regclass('public.' || pg_catalog.quote_ident($1)) AND NOT indisvalid`, table).Scan(&n))
	return n
}

// leaveAnInvalidIndex builds a unique index over rows that duplicate the key.
// The build fails and leaves the invalid entry a stopped build leaves.
func leaveAnInvalidIndex(t *testing.T, db *sql.DB, table, name string) {
	t.Helper()
	_, err := db.ExecContext(t.Context(), "CREATE UNIQUE INDEX CONCURRENTLY "+name+" ON public."+table+" (note)")
	require.Error(t, err, "the duplicate rows fail the build")
	require.Equal(t, 1, invalidIndexCount(t, db, table))
}

// A concurrent index build the stopped apply began leaves an invalid index
// that goes on rejecting writes that duplicate its key. Either release drops
// it, when the apply states the build. It never drops a valid index, and it
// leaves an invalid index of the same name that sits on another table. A
// release that is told no started statements, as one from an older plane is,
// drops nothing.
func TestEngineReleaseDropsTheInvalidIndexOfAStartedBuild(t *testing.T) {
	for _, tc := range []struct {
		name    string
		release func(*Engine, context.Context, *engine.ReleaseArtifactsRequest) (*engine.ReleaseArtifactsResult, error)
	}{
		{name: "cancelled", release: (*Engine).ReleaseCancelledArtifacts},
		{name: "failed", release: (*Engine).ReleaseFailedArtifacts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dsn, db := testutil.StartSharedPostgres(t, "release_index_build_"+tc.name+"_test")
			_, err := db.ExecContext(t.Context(), `
				CREATE TABLE public.orders (id bigint PRIMARY KEY, note text);
				CREATE TABLE public.archive (id bigint PRIMARY KEY, note text);
				INSERT INTO public.orders VALUES (1, 'a'), (2, 'a');
				INSERT INTO public.archive VALUES (1, 'a'), (2, 'a')`)
			require.NoError(t, err)
			eng := New()
			req := &engine.ReleaseArtifactsRequest{Database: "public", Tables: []string{"orders"}, Credentials: &engine.Credentials{DSN: dsn}}

			leaveAnInvalidIndex(t, db, "archive", "orders_note_idx")
			req.StartedStatements = map[string][]string{"orders": {orderNoteIndexBuild}}
			result, err := tc.release(eng, t.Context(), req)
			require.NoError(t, err)
			assert.Empty(t, result.RemovedIndexes, "an invalid index of that name on another table is not the build's")
			assert.Empty(t, result.RemainingIndexes)
			assert.Equal(t, 1, invalidIndexCount(t, db, "archive"))
			_, err = db.ExecContext(t.Context(), "DROP INDEX public.orders_note_idx")
			require.NoError(t, err)

			leaveAnInvalidIndex(t, db, "orders", "orders_note_idx")
			req.StartedStatements = nil
			result, err = tc.release(eng, t.Context(), req)
			require.NoError(t, err)
			assert.Empty(t, result.RemovedIndexes, "the apply stated no started statement, so nothing is removed on its account")
			assert.Equal(t, 1, invalidIndexCount(t, db, "orders"))

			req.StartedStatements = map[string][]string{"orders": {"CREATE UNIQUE INDEX orders_note_idx ON public.orders (note)"}}
			result, err = tc.release(eng, t.Context(), req)
			require.NoError(t, err)
			assert.Empty(t, result.RemovedIndexes, "a build that is not concurrent leaves no invalid index, so the release drops nothing on its account")
			assert.Empty(t, result.RemainingIndexes)
			assert.Equal(t, 1, invalidIndexCount(t, db, "orders"))

			req.StartedStatements = map[string][]string{"orders": {"ALTER TABLE public.orders ADD COLUMN extra text", orderNoteIndexBuild}}
			result, err = tc.release(eng, t.Context(), req)
			require.NoError(t, err)
			assert.Equal(t, []string{`"public"."orders_note_idx"`}, result.RemovedIndexes)
			assert.Empty(t, result.RemainingIndexes)
			assert.Zero(t, invalidIndexCount(t, db, "orders"), "the release drops the invalid index the build left")

			_, err = db.ExecContext(t.Context(), `UPDATE public.orders SET note = 'b' WHERE id = 2`)
			require.NoError(t, err)
			_, err = db.ExecContext(t.Context(), orderNoteIndexBuild)
			require.NoError(t, err)
			result, err = tc.release(eng, t.Context(), req)
			require.NoError(t, err)
			assert.Empty(t, result.RemovedIndexes, "a valid index is never dropped")
			assert.Zero(t, invalidIndexCount(t, db, "orders"))
			var valid int
			require.NoError(t, db.QueryRowContext(t.Context(),
				`SELECT count(*) FROM pg_catalog.pg_indexes WHERE schemaname = 'public' AND indexname = 'orders_note_idx'`).Scan(&valid))
			assert.Equal(t, 1, valid)
		})
	}
}

// startedIndexBuildRelease is a cancel's release of the orders_note_idx build
// on public.orders, which the stopped apply began.
func startedIndexBuildRelease(dsn string) *engine.ReleaseArtifactsRequest {
	return &engine.ReleaseArtifactsRequest{Database: "public", Tables: []string{"orders"}, Credentials: &engine.Credentials{DSN: dsn},
		StartedStatements: map[string][]string{"orders": {orderNoteIndexBuild}}}
}

// A transaction holding orders keeps the drop from getting the table lock
// that proves the build's index abandoned. The index stays, and the release
// names it, with what to check before removing it, rather than a statement to
// run, since nothing proved it safe to drop.
func TestEngineReleaseNamesTheIndexItCouldNotLockToDrop(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "release_index_build_locked_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.orders (id bigint PRIMARY KEY, note text);
		INSERT INTO public.orders VALUES (1, 'a'), (2, 'a')`)
	require.NoError(t, err)
	leaveAnInvalidIndex(t, db, "orders", "orders_note_idx")
	holder, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Rollback() })
	_, err = holder.ExecContext(t.Context(), "LOCK TABLE public.orders IN SHARE MODE")
	require.NoError(t, err)

	result, err := New().ReleaseCancelledArtifacts(t.Context(), startedIndexBuildRelease(dsn))
	require.Error(t, err)
	assert.Empty(t, result.RemovedIndexes)
	assert.Equal(t, []engine.EngineIndex{{Name: `"public"."orders_note_idx"`, Reason: indexUnprovenReason}}, result.RemainingIndexes)
	assert.Equal(t, 1, invalidIndexCount(t, db, "orders"))
}

// Another backend is still building orders_note_idx when the release runs.
// pg-sprite refuses to drop an index a live build is writing, and the release
// says to wait for that build, with no statement to run: once the build
// finishes, the index is valid.
func TestEngineReleaseLeavesAnIndexStillBeingBuilt(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "release_index_build_in_flight_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.orders (id bigint PRIMARY KEY, note text);
		INSERT INTO public.orders VALUES (1, 'a'), (2, 'b')`)
	require.NoError(t, err)
	// An older writer keeps the build waiting after its catalog entry exists.
	blocker, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = blocker.Rollback() })
	_, err = blocker.ExecContext(t.Context(), "UPDATE public.orders SET note = 'x' WHERE id = 1")
	require.NoError(t, err)
	buildDone := make(chan error, 1)
	go func() {
		_, err := db.ExecContext(t.Context(), orderNoteIndexBuild)
		buildDone <- err
	}()
	require.Eventually(t, func() bool { return invalidIndexCount(t, db, "orders") == 1 },
		20*time.Second, 50*time.Millisecond, "the build never created its catalog entry")

	result, err := New().ReleaseCancelledArtifacts(t.Context(), startedIndexBuildRelease(dsn))
	require.Error(t, err)
	assert.Empty(t, result.RemovedIndexes)
	assert.Equal(t, []engine.EngineIndex{{Name: `"public"."orders_note_idx"`, Reason: indexStillBuildingReason}}, result.RemainingIndexes)

	require.NoError(t, blocker.Rollback())
	require.NoError(t, <-buildDone, "the build the release left alone finishes")
	assert.Zero(t, invalidIndexCount(t, db, "orders"), "the index is valid once its build finishes")
}
