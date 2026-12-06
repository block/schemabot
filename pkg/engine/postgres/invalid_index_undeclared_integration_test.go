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
// leaves behind is still updated by every write, and is offered only as one
// to drop, since keeping it would duplicate the index it is a copy of. An index pg-sprite set aside
// after an abandoned build is pg-sprite's to drop and is not listed.
func TestEnginePlanWarnsAboutAnInvalidIndexNoFileDeclares(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "invalid_index_undeclared_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.events (id bigint PRIMARY KEY, name text NOT NULL);
		INSERT INTO public.events VALUES (1, 'signup'), (2, 'signup');
		CREATE INDEX events_name_idx ON public.events (name);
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
			"events.sql": "CREATE TABLE events (id bigint PRIMARY KEY, name text NOT NULL);\nCREATE INDEX events_name_idx ON events (name);",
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
				"It is a copy a cancelled REINDEX CONCURRENTLY of `public.events_name_idx` left behind. " +
				"Every write to the table still updates it. " +
				"It only duplicates that index, so drop it with DROP INDEX CONCURRENTLY public.events_name_idx_ccold.",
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

// A schema file that changes a table's row security policy is planned as one
// policy replacement, apart from the table's other changes. The plan still
// warns about an invalid index on that table that no schema file declares,
// as it does for any other planned table.
func TestEnginePlanWarnsAboutAnInvalidIndexOnARowSecurityTable(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "invalid_index_rls_test")
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.documents (id bigint PRIMARY KEY, owner_id bigint NOT NULL);
		INSERT INTO public.documents VALUES (1, 7), (2, 7);
		ALTER TABLE public.documents ENABLE ROW LEVEL SECURITY;
		CREATE POLICY readers ON public.documents FOR SELECT USING (owner_id = 1)`)
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), "CREATE UNIQUE INDEX CONCURRENTLY documents_owner_id_key ON public.documents (owner_id)")
	require.Error(t, err, "the build must fail on the duplicate owners")

	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: "app",
		SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
			"documents.sql": `
				CREATE TABLE documents (id bigint PRIMARY KEY, owner_id bigint NOT NULL);
				ALTER TABLE documents ENABLE ROW LEVEL SECURITY;
				CREATE POLICY readers ON documents FOR SELECT USING (true);`,
		}}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err)
	require.Len(t, result.Changes, 1)
	require.Len(t, result.Changes[0].TableChanges, 1)
	assert.Contains(t, result.Changes[0].TableChanges[0].DDL, `CREATE POLICY "readers"`, "the file changes the policy")
	var warnings []engine.LintViolation
	for _, w := range result.LintViolations {
		if w.Linter == linterInvalidIndexUndeclared {
			warnings = append(warnings, w)
		}
	}
	assert.Equal(t, []engine.LintViolation{{
		Table: "documents", Linter: linterInvalidIndexUndeclared, Severity: "warning",
		Message: "Invalid index `public.documents_owner_id_key` is not in any schema file, so this plan leaves it in place. " +
			"Its concurrent build did not finish, so no write updates it and no query uses it. " +
			"To keep it, resolve the rows with duplicate keys, then declare it in the table's schema file and the apply builds it again. " +
			"Otherwise drop it with DROP INDEX CONCURRENTLY public.documents_owner_id_key.",
	}}, warnings)
}
