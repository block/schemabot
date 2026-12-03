//go:build integration

package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// A unique index whose concurrent build failed on duplicate names is left
// invalid. A schema file that declares the index plans its create again, and
// the planned change tells the reviewer that the create rebuilds the invalid
// entry and that the build fails while names repeat.
func TestEnginePlanNotesAnInvalidUniqueIndexRebuild(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "invalid_index_rebuild_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.events (id bigint PRIMARY KEY, name text NOT NULL);
		INSERT INTO public.events VALUES (1, 'signup'), (2, 'signup')`)
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), "CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON public.events (name)")
	require.Error(t, err, "the build must fail on the duplicate names")
	var valid bool
	require.NoError(t, db.QueryRowContext(t.Context(),
		"SELECT indisvalid FROM pg_index WHERE indexrelid = 'public.events_name_key'::regclass").Scan(&valid))
	require.False(t, valid, "the failed build must leave an invalid index")

	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: "app",
		SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
			"events.sql": `CREATE TABLE events (id bigint PRIMARY KEY, name text NOT NULL);
CREATE UNIQUE INDEX events_name_key ON events (name);`,
		}}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err)
	require.Len(t, result.Changes, 1)
	require.Len(t, result.Changes[0].TableChanges, 1)
	change := result.Changes[0].TableChanges[0]
	assert.Contains(t, change.DDL, "CREATE UNIQUE INDEX CONCURRENTLY events_name_key")
	assert.Equal(t, []string{
		concurrentIndexNote,
		"Rebuilds invalid index `public.events_name_key`:\n" +
			"Once no build is running on it, the apply drops the invalid copy and builds it again.\n" +
			"The build fails while rows repeat its key (`name`).",
	}, change.Notes)
}
