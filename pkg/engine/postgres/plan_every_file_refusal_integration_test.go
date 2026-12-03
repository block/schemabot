//go:build integration

package postgres

import (
	"errors"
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
// calls a function that does not exist. Each is fixed in its own file or on
// the target, so one plan lists all three, each under its own file, in the
// refusal's own words rather than the planner's wraps. The author fixes them
// in one round instead of one plan per table.
func TestEnginePlanListsEveryFileItRefusesAsWritten(t *testing.T) {
	const database = "plan_every_file_refusal_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `CREATE TABLE public.accounts (id serial PRIMARY KEY, name text);
		CREATE TABLE public.ledgers (id serial PRIMARY KEY, name text);
		CREATE TABLE public.notes (id bigint PRIMARY KEY, body text)`)
	require.NoError(t, err)

	_, err = New().Plan(t.Context(), &engine.PlanRequest{
		Database: database,
		SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
			"accounts.sql": `CREATE TABLE accounts (id bigserial PRIMARY KEY, name text);`,
			"ledgers.sql":  `CREATE TABLE ledgers (id bigserial PRIMARY KEY, name text);`,
			"notes.sql":    `CREATE TABLE notes (id bigint PRIMARY KEY, body text DEFAULT nosuch279());`,
		}}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.Error(t, err)
	assert.True(t, engine.IsPlanRefused(err), "files the planner refuses as written are a plan refusal: %v", err)
	refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
	require.True(t, ok)

	var files []string
	for _, problem := range refusal.Problems {
		files = append(files, problem.File)
	}
	assert.Equal(t, []string{"public/accounts.sql", "public/ledgers.sql", "public/notes.sql"}, files, "every refused file is listed, in file order")
	assert.Equal(t, `unsupported schema change: column "id" owns a sequence of type integer, but the desired column's sequence is bigint, and changing the column's type never retypes its sequence; run ALTER SEQUENCE public.accounts_id_seq AS bigint on the target first, and the next plan retypes the column.`,
		refusal.Problems[0].Message)
	assert.Contains(t, refusal.Problems[1].Message, "run ALTER SEQUENCE public.ledgers_id_seq AS bigint on the target first")
	assert.Contains(t, refusal.Problems[2].Message, "PostgreSQL rejects this statement: function nosuch279() does not exist")

	text := err.Error()
	assert.NotContains(t, text, "plan PostgreSQL schema in", "the refusal reads in the files' terms, not the planner's wraps")
	assert.NotContains(t, text, "plan PostgreSQL table")
	assert.Contains(t, text, "SchemaBot can't plan the schema files. Fix these 3 problems, then plan again:\n- public/accounts.sql: unsupported schema change: ")
}
