//go:build integration

package postgres

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// Three table files each ask for something the planner refuses as written:
// two widen a serial key to bigserial, which leaves the sequence integer
// until it is widened on the target, and one gives a column a default that
// calls a function that does not exist. A fourth file adds a column. Each
// refused file is fixed in its own file or on the target, so the plan blocks
// each refused table with its file and the refusal's own words, rather than
// failing as a whole, and still plans the fourth file. No refused table is
// dropped, since its file still declares it.
func TestEnginePlanBlocksEveryTableWhoseFileItRefusesAsWritten(t *testing.T) {
	const database = "plan_every_file_refusal_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `CREATE TABLE public.accounts (id serial PRIMARY KEY, name text);
		CREATE TABLE public.ledgers (id serial PRIMARY KEY, name text);
		CREATE TABLE public.notes (id bigint PRIMARY KEY, body text);
		CREATE TABLE public.posts (id bigint PRIMARY KEY)`)
	require.NoError(t, err)

	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: database,
		SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
			"accounts.sql": `CREATE TABLE accounts (id bigserial PRIMARY KEY, name text);`,
			"ledgers.sql":  `CREATE TABLE ledgers (id bigserial PRIMARY KEY, name text);`,
			"notes.sql":    `CREATE TABLE notes (id bigint PRIMARY KEY, body text DEFAULT nosuch279());`,
			"posts.sql":    `CREATE TABLE posts (id bigint PRIMARY KEY, title text);`,
		}}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "files the planner refuses as written block their tables, not the plan")
	require.Len(t, result.Changes, 1)

	blocked := map[string]string{}
	var planned []string
	for _, change := range result.Changes[0].TableChanges {
		if change.ExecutionMode == engine.ExecutionModeBlocked {
			assert.Empty(t, change.DDL, "the planner produced no statement for a refused file")
			blocked[change.Table] = change.ModeReason
			continue
		}
		planned = append(planned, change.DDL)
	}
	assert.Equal(t, []string{"ALTER TABLE public.posts ADD COLUMN title text"}, planned, "the file the planner accepts still plans, and no refused table is dropped")
	require.Len(t, blocked, 3, "every refused file blocks its own table")
	assert.Equal(t, "public/accounts.sql: unsupported schema change: column \"id\" owns a sequence of type integer, and the file declares it bigserial. Changing the column's type rewrites the table, which SchemaBot's PostgreSQL support does not run yet, and it never retypes the column's sequence. Make both changes outside SchemaBot through a separately reviewed process: change the column to bigint, and run ALTER SEQUENCE public.accounts_id_seq AS bigint. Then plan again.",
		blocked["accounts"])
	assert.Contains(t, blocked["ledgers"], "change the column to bigint, and run ALTER SEQUENCE public.ledgers_id_seq AS bigint")
	assert.True(t, strings.HasPrefix(blocked["notes"], "public/notes.sql, at CREATE TABLE notes"), "a problem located by its statement names it: %s", blocked["notes"])
	assert.Contains(t, blocked["notes"], "PostgreSQL rejects this statement: function nosuch279() does not exist")
	for table, reason := range blocked {
		assert.NotContains(t, reason, "plan PostgreSQL schema in", "%s reads in the file's terms, not the planner's wraps", table)
		assert.NotContains(t, reason, "plan PostgreSQL table")
	}
}

// blockedReasons is each blocked table in the plan with its reason, every
// namespace together.
func blockedReasons(t *testing.T, plan *engine.PlanResult) map[string]string {
	t.Helper()
	blocked := map[string]string{}
	for _, change := range plan.Changes {
		for _, tc := range change.TableChanges {
			if tc.ExecutionMode == engine.ExecutionModeBlocked {
				blocked[tc.Table] = tc.ModeReason
			}
		}
	}
	return blocked
}

// plannedStatements is the DDL of every change in the plan that is not
// blocked, every namespace together, in plan order.
func plannedStatements(plan *engine.PlanResult) []string {
	var planned []string
	for _, change := range plan.Changes {
		for _, tc := range change.TableChanges {
			if tc.ExecutionMode != engine.ExecutionModeBlocked {
				planned = append(planned, tc.DDL)
			}
		}
	}
	return planned
}

// Two enum type files and a table file each ask for something the planner
// refuses as written: each type file declares its labels in a new order,
// which PostgreSQL cannot do, and the table widens a serial key to bigserial. A
// fourth file adds a column. The plan blocks each refused type and table with
// its file, rather than failing at the first type file, and still plans the
// fourth file.
func TestEnginePlanBlocksEveryEnumTypeWhoseFileItRefusesAsWritten(t *testing.T) {
	const database = "plan_every_enum_file_refusal_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `CREATE TYPE public.order_status AS ENUM ('new', 'paid', 'shipped');
		CREATE TYPE public.order_kind AS ENUM ('retail', 'wholesale');
		CREATE TABLE public.accounts (id serial PRIMARY KEY, name text);
		CREATE TABLE public.posts (id bigint PRIMARY KEY)`)
	require.NoError(t, err)

	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: database,
		SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
			"order_status.sql": `CREATE TYPE order_status AS ENUM ('paid', 'new', 'shipped');`,
			"order_kind.sql":   `CREATE TYPE order_kind AS ENUM ('wholesale', 'retail');`,
			"accounts.sql":     `CREATE TABLE accounts (id bigserial PRIMARY KEY, name text);`,
			"posts.sql":        `CREATE TABLE posts (id bigint PRIMARY KEY, title text);`,
		}}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "files the planner refuses as written block their objects, not the plan")

	blocked := blockedReasons(t, result)
	require.Len(t, blocked, 3, "every refused file blocks its own type or table: %v", blocked)
	assert.True(t, strings.HasPrefix(blocked["order_status"], "public/order_status.sql"), "the type's problem names its file: %s", blocked["order_status"])
	assert.True(t, strings.HasPrefix(blocked["order_kind"], "public/order_kind.sql"), "the type's problem names its file: %s", blocked["order_kind"])
	assert.Contains(t, blocked["accounts"], "change the column to bigint, and run ALTER SEQUENCE public.accounts_id_seq AS bigint")
	var planned []string
	for _, change := range result.Changes[0].TableChanges {
		if change.ExecutionMode != engine.ExecutionModeBlocked {
			planned = append(planned, change.DDL)
		}
	}
	assert.Equal(t, []string{"ALTER TABLE public.posts ADD COLUMN title text"}, planned, "the file the planner accepts still plans")
}

// An owner adds a schema the target does not have yet, with two new tables in
// it where one references the other, a new enum type with a table that uses
// it, and an index name two of the tables share. Every table is blocked until
// the schema exists, each naming it rather than the shared index name, and
// the plan still plans the file in public: a missing schema is something the
// operator supplies, not an error to retry.
func TestEnginePlanBlocksTablesThatReachNewObjectsInAMissingSchema(t *testing.T) {
	const database = "plan_missing_schema_new_objects_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `CREATE TABLE public.posts (id bigint PRIMARY KEY)`)
	require.NoError(t, err)

	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: database,
		SchemaFiles: schema.SchemaFiles{
			"app": {Files: map[string]string{
				"par.sql":    `CREATE TABLE par (a bigint, b bigint, PRIMARY KEY (a, b)); CREATE INDEX dup_idx ON par (b);`,
				"ch1.sql":    `CREATE TABLE ch1 (id bigint PRIMARY KEY, a bigint, b bigint, FOREIGN KEY (a, b) REFERENCES par (a, b) MATCH FULL);`,
				"status.sql": `CREATE TYPE status AS ENUM ('new', 'done');`,
				"tasks.sql":  `CREATE TABLE tasks (id bigint PRIMARY KEY, state status); CREATE INDEX dup_idx ON tasks (state);`,
			}},
			"public": {Files: map[string]string{
				"posts.sql": `CREATE TABLE posts (id bigint PRIMARY KEY, title text);`,
			}},
		},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.NoError(t, err, "a missing schema blocks its tables, not the plan")

	assert.Equal(t, []string{"ALTER TABLE public.posts ADD COLUMN title text"}, plannedStatements(result))
	assert.Equal(t, map[string]string{
		"par":    `the schema that would hold table "par" does not exist on the target; create the schema first`,
		"ch1":    `the schema that would hold table "ch1" does not exist on the target; create the schema first`,
		"status": `the schema that would hold enum type "status" does not exist on the target; create the schema first`,
		"tasks":  `the schema that would hold table "tasks" does not exist on the target; create the schema first`,
	}, blockedReasons(t, result))
}
