//go:build integration

package postgres

import (
	"context"
	"database/sql"
	"testing"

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
