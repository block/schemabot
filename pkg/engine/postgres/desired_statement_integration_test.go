//go:build integration

package postgres

import (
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
	dsn, db := testutil.StartPostgres(t, "plan_desired_statement_rejected_test")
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
		})
	}
}
