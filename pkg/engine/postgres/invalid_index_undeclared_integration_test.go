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

// An invalid index that no schema file declares is neither built nor dropped
// by the plan. A plan that changes nothing still warns about each one, saying
// whether writes still update it and how to keep or drop it, so "no schema
// changes" does not read as a clean table. A failed unique build that never
// became ready costs no write; the old copy a cancelled REINDEX CONCURRENTLY
// leaves behind is still updated by every write. An index pg-sprite set aside
// after an abandoned build is pg-sprite's to drop and is not listed.
func TestEnginePlanWarnsAboutAnInvalidIndexNoFileDeclares(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "invalid_index_undeclared_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.events (id bigint PRIMARY KEY, name text NOT NULL);
		INSERT INTO public.events VALUES (1, 'signup'), (2, 'signup');
		CREATE INDEX events_name_idx_ccold ON public.events (name);
		UPDATE pg_catalog.pg_index SET indisvalid = false WHERE indexrelid = 'public.events_name_idx_ccold'::regclass;
		CREATE INDEX pgsprite_abandoned_1 ON public.events (id);
		UPDATE pg_catalog.pg_index SET indisvalid = false WHERE indexrelid = 'public.pgsprite_abandoned_1'::regclass`)
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), "CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON public.events (name)")
	require.Error(t, err, "the build must fail on the duplicate names")

	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: "app",
		SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
			"events.sql": "CREATE TABLE events (id bigint PRIMARY KEY, name text NOT NULL);",
		}}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err)
	assert.True(t, result.NoChanges, "the plan neither builds nor drops an invalid index")
	var warnings []engine.LintViolation
	for _, w := range result.LintViolations {
		if w.Linter == linterInvalidIndexUndeclared {
			warnings = append(warnings, w)
		}
	}
	assert.Equal(t, []engine.LintViolation{
		{
			Table: "events", Linter: linterInvalidIndexUndeclared, Severity: "warning",
			Message: "Invalid index `public.events_name_idx_ccold` is not in any schema file, so this plan leaves it in place. " +
				"Its concurrent build did not finish, but every write to the table still updates it. No query uses it. " +
				"To keep it, declare it in the table's schema file and the apply builds it again. " +
				"Otherwise drop it with DROP INDEX CONCURRENTLY public.events_name_idx_ccold.",
		},
		{
			Table: "events", Linter: linterInvalidIndexUndeclared, Severity: "warning",
			Message: "Invalid index `public.events_name_key` is not in any schema file, so this plan leaves it in place. " +
				"Its concurrent build did not finish, so no write updates it and no query uses it. " +
				"To keep it, resolve the rows with duplicate keys, then declare it in the table's schema file and the apply builds it again. " +
				"Otherwise drop it with DROP INDEX CONCURRENTLY public.events_name_key.",
		},
	}, warnings)
}
