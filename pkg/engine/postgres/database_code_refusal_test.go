package postgres

import (
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

// Code on the target that raises during planning is refused in SchemaBot's
// words, even when a planner already declined the statement with text that
// quotes the raised message. Any other failure passes through unchanged.
func TestDatabaseCodeRefusal(t *testing.T) {
	raised := &pgconn.PgError{Code: "P0001", Message: "CREATE INDEX must use CONCURRENTLY on db-7.internal"}
	const want = `code on database "app" raised SQLSTATE P0001 while SchemaBot planned. ` +
		`Planning builds the declared tables in a schema named pgsprite_scratch_<suffix>, in a transaction it always rolls back, ` +
		`so an event trigger on DDL fires there too, on its CREATE SCHEMA and on the DDL inside it. ` +
		`Have the trigger allow both for a schema whose name starts with pgsprite_scratch_, ` +
		`and only when session_user is the role SchemaBot connects as, since any role that can create a schema can pick that name ` +
		`(at ddl_command_start, check current_schema(), and let CREATE SCHEMA through, since its new name is not visible until ddl_command_end, ` +
		`and at ddl_command_end, check each command's schema_name, ` +
		`and the object_identity of a CREATE SCHEMA), then plan again`

	for name, err := range map[string]error{
		"raised":                    fmt.Errorf("execute desired statement on scratch schema: %w", raised),
		"already declined, quoting": &engine.PlanRefusedError{Err: fmt.Errorf("the server rejected a statement: %w", raised)},
	} {
		got := databaseCodeRefusal("app", err)
		refusal, ok := errors.AsType[*engine.PlanRefusedError](got)
		require.True(t, ok, name)
		text, _ := refusal.AuthoredText()
		assert.Equal(t, want, text, name)
		assert.ErrorIs(t, got, raised, "%s: the cause stays for the server log", name)
	}

	_, ok := errors.AsType[*engine.PlanRefusedError](databaseCodeRefusal("app", &pgconn.PgError{Code: "P0004"}))
	assert.True(t, ok, "a failed ASSERT is database code too")

	privilege := fmt.Errorf("create scratch schema: %w", &pgconn.PgError{Code: "42501"})
	assert.Same(t, privilege, databaseCodeRefusal("app", privilege), "a missing privilege is not database code")
	other := errors.New("connection reset")
	assert.Same(t, other, databaseCodeRefusal("app", other))
	assert.NoError(t, databaseCodeRefusal("app", nil))
}

// Code that raises any SQLSTATE during planning is refused, because the
// server names the raising function in the error's context. A context the
// server writes for its own error names no function, so a timeout in a
// parallel worker or a tuple lock wait passes through as it came.
func TestRaisedWhilePlanning(t *testing.T) {
	for name, tc := range map[string]struct {
		err    *pgconn.PgError
		raised bool
	}{
		"PL/pgSQL frame":                    {err: &pgconn.PgError{Code: "42501", Where: "PL/pgSQL function public.guard() line 3 at RAISE"}, raised: true},
		"SQL function frame":                {err: &pgconn.PgError{Code: "23514", Where: `SQL function "guard" statement 1`}, raised: true},
		"frame below a statement line":      {err: &pgconn.PgError{Code: "XX000", Where: "SQL statement \"SELECT 1\"\nPL/pgSQL function public.guard() line 5 at PERFORM"}, raised: true},
		"raise exception without a context": {err: &pgconn.PgError{Code: "P0001"}, raised: true},
		"parallel worker":                   {err: &pgconn.PgError{Code: "57014", Where: "parallel worker"}},
		"tuple lock wait":                   {err: &pgconn.PgError{Code: "57014", Where: `while locking tuple (0,1) in relation "groups"`}},
		"server's own error":                {err: &pgconn.PgError{Code: "42P07"}},
	} {
		t.Run(name, func(t *testing.T) {
			code, ok := raisedWhilePlanning(fmt.Errorf("introspect: %w", tc.err))
			assert.Equal(t, tc.raised, ok)
			if tc.raised {
				assert.Equal(t, tc.err.Code, code)
			}
		})
	}
}
