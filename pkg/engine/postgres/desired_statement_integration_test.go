//go:build integration

package postgres

import (
	"errors"
	"strings"
	"testing"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// A schema file whose own statement the server rejects while the planner
// builds the table on its scratch schema is a plan refusal, not an internal
// error: the file is what needs fixing, and planning it again gets the same
// answer. The refusal names the file, the server's reason, and the statement,
// so the author knows which line to change. Two such files are a second
// index declared under a name the file already uses, and a btree index left
// on a column retyped to point, which has no btree operator class.
func TestEnginePlanRefusesAStatementTheServerRejects(t *testing.T) {
	dsn, db := testutil.StartSharedPostgres(t, "plan_desired_statement_rejected_test")
	_, err := db.ExecContext(t.Context(), `CREATE TABLE public.groups (id bigint PRIMARY KEY, area text NOT NULL);
		CREATE INDEX groups_area_idx ON public.groups (area)`)
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		file      string
		reason    string
		statement string
	}{
		"the same index declared twice": {
			file: `CREATE TABLE groups (id bigint PRIMARY KEY, area text NOT NULL);
CREATE INDEX groups_area_idx ON groups (area);
CREATE INDEX groups_area_idx ON groups (area);`,
			reason:    `relation "groups_area_idx" already exists (SQLSTATE 42P07)`,
			statement: "CREATE INDEX groups_area_idx",
		},
		"a btree index on a column retyped to point": {
			file: `CREATE TABLE groups (id bigint PRIMARY KEY, area point NOT NULL);
CREATE INDEX groups_area_idx ON groups (area);`,
			reason:    `data type point has no default operator class for access method "btree" (SQLSTATE 42704)`,
			statement: "CREATE INDEX groups_area_idx",
		},
	} {
		t.Run(name, func(t *testing.T) {
			req := &engine.PlanRequest{
				Database:    "plan_desired_statement_rejected_test",
				SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{"groups.sql": tc.file}}},
				Credentials: &engine.Credentials{DSN: dsn},
			}

			_, err := New().Plan(t.Context(), req)
			require.Error(t, err)
			assert.True(t, engine.IsPlanRefused(err), "a rejected statement of the file is a plan refusal: %v", err)
			assert.ErrorIs(t, err, schemadiff.ErrDesiredStatementRejected)
			assert.Contains(t, err.Error(), `plan PostgreSQL schema in "public"/"groups.sql"`)
			assert.Contains(t, err.Error(), tc.reason)
			assert.Contains(t, err.Error(), tc.statement)
			refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
			require.True(t, ok)
			text, authored := refusal.AuthoredText()
			assert.True(t, authored, "a rejection the server raised keeps the planner's own text")
			assert.Contains(t, text, tc.reason)
			assert.NotContains(t, text, "event trigger", "a rejection the server raised is never blamed on database code")
		})
	}
}

// An event trigger on the target fires on the planner's scratch replay too,
// and can raise any SQLSTATE with any text, including data its owners keep
// private. When such code rejects a statement of the file, the refusal is
// SchemaBot's own text naming the SQLSTATE and the fix, and the raised
// message stays in the cause, which only the server log records.
func TestEnginePlanRefusalKeepsAMessageCodeRaisedOutOfTheRefusalText(t *testing.T) {
	for _, code := range []string{"22023", "42501", "XX000", "23514", "57014"} {
		t.Run(code, func(t *testing.T) {
			database := "plan_raised_" + strings.ToLower(code)
			dsn, db := testutil.StartSharedPostgres(t, database)
			_, err := db.ExecContext(t.Context(), `CREATE TABLE public.groups (id bigint PRIMARY KEY, area text NOT NULL);
		CREATE FUNCTION public.refuse_index() RETURNS event_trigger LANGUAGE plpgsql AS $$
		BEGIN
			RAISE EXCEPTION 'customer secret@example.com' USING ERRCODE = '`+code+`';
		END $$;
		CREATE EVENT TRIGGER refuse_index ON ddl_command_end WHEN TAG IN ('CREATE INDEX') EXECUTE FUNCTION public.refuse_index()`)
			require.NoError(t, err)

			req := &engine.PlanRequest{
				Database: database,
				SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{"groups.sql": `CREATE TABLE groups (id bigint PRIMARY KEY, area text NOT NULL);
CREATE INDEX groups_area_idx ON groups (area);`}}},
				Credentials: &engine.Credentials{DSN: dsn},
			}

			_, err = New().Plan(t.Context(), req)
			require.Error(t, err)
			require.True(t, engine.IsPlanRefused(err), "code rejecting a statement of the file is a plan refusal: %v", err)
			refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
			require.True(t, ok)
			text, authored := refusal.AuthoredText()
			assert.False(t, authored, "the refusal is SchemaBot's own text")
			assert.Contains(t, text, "raised SQLSTATE "+code)
			assert.Contains(t, text, "pgsprite_scratch_")
			assert.Contains(t, text, "CREATE SCHEMA", "the fix covers the scratch schema's own creation")
			assert.Contains(t, text, "session_user", "the fix limits the exemption to SchemaBot's role")
			assert.NotContains(t, text, "secret")
			assert.Contains(t, err.Error(), "secret@example.com", "the raised message stays in the cause for the server log")
		})
	}
}
