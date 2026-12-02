package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/block/pg-sprite/pkg/executor"
	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/planner"
	"github.com/block/pg-sprite/pkg/preflight"
	"github.com/block/pg-sprite/pkg/router"
	"github.com/block/pg-sprite/pkg/schemadiff"
	pgstatement "github.com/block/pg-sprite/pkg/statement"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
)

// An enum type's plan renders only label additions to that type in its own
// schema. A statement of any other kind, or one that targets a different
// type or the same type name in another schema, fails the plan instead of
// reaching review under a name SchemaBot never checked.
func TestEnumTypeChangesFailsClosedOnUnexpectedStatements(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)

	t.Run("a statement that is not a label addition", func(t *testing.T) {
		report := pgplan.Report{Type: "order_status", Statements: []pgplan.Statement{
			{Kind: schemadiff.ChangeAddColumn, SQL: "ALTER TABLE public.orders ADD COLUMN note text"},
		}}
		_, err := enumTypeChanges("app", "public", report, parser)
		require.ErrorContains(t, err, `plan for enum type "order_status" holds a statement of kind add-column`)
	})

	t.Run("a label addition to another type", func(t *testing.T) {
		report := pgplan.Report{Type: "order_status", Statements: []pgplan.Statement{
			{Kind: schemadiff.ChangeAddEnumValue, SQL: "ALTER TYPE public.payment_state ADD VALUE 'refunded'"},
		}}
		_, err := enumTypeChanges("app", "public", report, parser)
		require.EqualError(t, err, `planned statement for enum type "order_status" classified as ALTER TYPE on "payment_state"`)
	})

	t.Run("a label addition to the same type name in another schema", func(t *testing.T) {
		report := pgplan.Report{Type: "order_status", Statements: []pgplan.Statement{
			{Kind: schemadiff.ChangeAddEnumValue, SQL: "ALTER TYPE billing.order_status ADD VALUE 'refunded'"},
		}}
		_, err := enumTypeChanges("app", "public", report, parser)
		require.EqualError(t, err, `planned statement for enum type "order_status" in schema "public" names "order_status" in schema "billing"`)
	})

	t.Run("a create among other statements", func(t *testing.T) {
		report := pgplan.Report{Type: "order_status", Statements: []pgplan.Statement{
			enumCreateStatement("CREATE TYPE public.order_status AS ENUM ('new')"),
			enumLabelStatement("ALTER TYPE public.order_status ADD VALUE 'paid'"),
		}}
		_, err := enumTypeChanges("app", "public", report, parser)
		require.EqualError(t, err, `plan for enum type "order_status" creates the type among 2 statements; a create is the only statement planned for a type`)
	})

	t.Run("a create of another type", func(t *testing.T) {
		report := pgplan.Report{Type: "order_status", Statements: []pgplan.Statement{
			enumCreateStatement("CREATE TYPE public.payment_state AS ENUM ('new')"),
		}}
		_, err := enumTypeChanges("app", "public", report, parser)
		require.EqualError(t, err, `planned statement for enum type "order_status" classified as CREATE TYPE on "payment_state"`)
	})

	t.Run("a converged type renders nothing", func(t *testing.T) {
		changes, err := enumTypeChanges("app", "public", pgplan.Report{Type: "order_status"}, parser)
		require.NoError(t, err)
		assert.Empty(t, changes)
	})
}

// enumLabelStatement is a label addition as the planner routes it: native,
// executed as written.
func enumLabelStatement(sql string) pgplan.Statement {
	return pgplan.Statement{Kind: schemadiff.ChangeAddEnumValue, SQL: sql, ExecSQL: []string{sql},
		Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionExecute}
}

// enumCreateStatement is an enum type's create as the planner routes it:
// native, executed as written.
func enumCreateStatement(sql string) pgplan.Statement {
	return pgplan.Statement{Kind: schemadiff.ChangeCreateEnumType, SQL: sql, ExecSQL: []string{sql},
		Route: planner.RouteNative, Backend: router.BackendNative, Disposition: router.DispositionExecute}
}

// A label addition the planner routes native is executable, in planned
// order. One routed anywhere else is blocked with a reason that names the
// type and the label, never applied.
func TestEnumTypeChangesTakeThePlannerVerdict(t *testing.T) {
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)

	t.Run("native label additions are executable in order", func(t *testing.T) {
		report := pgplan.Report{FormatVersion: pgplan.FormatVersion, Schema: "public", Type: "order_status", Statements: []pgplan.Statement{
			enumLabelStatement("ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'"),
			enumLabelStatement("ALTER TYPE public.order_status ADD VALUE 'delivered'"),
		}}
		changes, err := enumTypeChanges("app", "public", report, parser)
		require.NoError(t, err)
		require.Len(t, changes, 2)
		for i, want := range []string{
			"ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'",
			"ALTER TYPE public.order_status ADD VALUE 'delivered'",
		} {
			assert.Equal(t, "order_status", changes[i].Table)
			assert.Equal(t, ddl.StatementAlterType, changes[i].Operation)
			assert.Equal(t, want, changes[i].DDL)
			assert.Empty(t, changes[i].ExecutionMode, "a native label addition runs on the engine's default path")
			assert.Empty(t, changes[i].ModeReason)
		}
		assert.Equal(t, []string{"Rollback keeps the label `'paid'` on `order_status`: PostgreSQL can't remove an enum label."}, changes[0].Notes)
		assert.Equal(t, []string{"Rollback keeps the label `'delivered'` on `order_status`: PostgreSQL can't remove an enum label."}, changes[1].Notes)
	})

	t.Run("a native create is executable", func(t *testing.T) {
		report := pgplan.Report{FormatVersion: pgplan.FormatVersion, Schema: "public", Type: "order_status", Statements: []pgplan.Statement{
			enumCreateStatement("CREATE TYPE public.order_status AS ENUM ('new', 'shipped')"),
		}}
		changes, err := enumTypeChanges("app", "public", report, parser)
		require.NoError(t, err)
		assert.Equal(t, []engine.TableChange{{
			Table:     "order_status",
			Operation: ddl.StatementCreateType,
			DDL:       "CREATE TYPE public.order_status AS ENUM ('new', 'shipped')",
			Notes:     []string{"Rollback keeps the type `order_status`: a rollback reverses only table changes."},
		}}, changes)
		assert.True(t, createsEnumType(changes))
	})

	t.Run("a create routed elsewhere is blocked", func(t *testing.T) {
		statement := enumCreateStatement("CREATE TYPE public.order_status AS ENUM ('new')")
		statement.Disposition = router.DispositionUnavailable
		report := pgplan.Report{FormatVersion: pgplan.FormatVersion, Schema: "public", Type: "order_status", Statements: []pgplan.Statement{statement}}
		changes, err := enumTypeChanges("app", "public", report, parser)
		require.NoError(t, err)
		require.Len(t, changes, 1)
		assert.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
		assert.Equal(t, `creating enum type "order_status" needs an execution path SchemaBot's PostgreSQL support does not provide yet`, changes[0].ModeReason)
	})

	t.Run("a label addition routed elsewhere is blocked", func(t *testing.T) {
		statement := enumLabelStatement("ALTER TYPE public.order_status ADD VALUE 'paid'")
		statement.Disposition = router.DispositionUnavailable
		report := pgplan.Report{FormatVersion: pgplan.FormatVersion, Schema: "public", Type: "order_status", Statements: []pgplan.Statement{statement}}
		changes, err := enumTypeChanges("app", "public", report, parser)
		require.NoError(t, err)
		require.Len(t, changes, 1)
		assert.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
		assert.Equal(t, `adding label 'paid' to enum type "order_status" needs an execution path SchemaBot's PostgreSQL support does not provide yet`, changes[0].ModeReason)
	})

	t.Run("a label that does not print on one line reads as an escape string", func(t *testing.T) {
		statement := enumLabelStatement(`ALTER TYPE public.order_status ADD VALUE E'paid\nlate\tback\\slash'`)
		statement.Disposition = router.DispositionUnavailable
		report := pgplan.Report{FormatVersion: pgplan.FormatVersion, Schema: "public", Type: "order_status", Statements: []pgplan.Statement{statement}}
		changes, err := enumTypeChanges("app", "public", report, parser)
		require.NoError(t, err)
		require.Len(t, changes, 1)
		assert.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
		assert.Equal(t, `adding label E'paid\nlate\tback\\slash' to enum type "order_status" needs an execution path SchemaBot's PostgreSQL support does not provide yet`, changes[0].ModeReason)
	})
}

// The plan proves the engine role may alter the type before it offers the
// label additions as executable. A missing grant blocks every executable
// step and names the grant; a type that is no longer an enum, or a check
// that cannot answer, fails the plan rather than leave the steps
// executable while access is unknown. A plan with nothing executable is
// not probed.
func TestBlockEnumTypeWithoutAccess(t *testing.T) {
	report := pgplan.Report{Schema: "public", Type: "order_status"}
	executable := func() []engine.TableChange {
		return []engine.TableChange{
			{Table: "order_status", Operation: ddl.StatementAlterType, DDL: "ALTER TYPE public.order_status ADD VALUE 'paid'"},
			{Table: "order_status", Operation: ddl.StatementAlterType, DDL: "ALTER TYPE public.order_status ADD VALUE 'delivered'"},
		}
	}

	t.Run("access proven keeps the steps executable", func(t *testing.T) {
		changes, err := blockEnumTypeWithoutAccess(t.Context(), "app", report, executable(), false, func(context.Context) error { return nil })
		require.NoError(t, err)
		for _, change := range changes {
			assert.Empty(t, change.ExecutionMode)
		}
	})

	t.Run("a missing grant blocks every step and names the grant", func(t *testing.T) {
		missing := &preflight.PrivilegeError{Tier: preflight.TierAlterInPlace,
			Check: "pg_has_role(app, owner, 'USAGE')", Grant: `GRANT "owner" TO "app"`}
		changes, err := blockEnumTypeWithoutAccess(t.Context(), "app", report, executable(), false, func(context.Context) error { return missing })
		require.NoError(t, err)
		require.Len(t, changes, 2)
		for _, change := range changes {
			assert.Equal(t, engine.ExecutionModeBlocked, change.ExecutionMode)
			assert.Equal(t, `the engine role lacks access to alter enum type "order_status"; provision with: GRANT "owner" TO "app"`, change.ModeReason)
		}
	})

	t.Run("a missing schema grant blocks the create and names the grant", func(t *testing.T) {
		create := []engine.TableChange{{Table: "order_status", Operation: ddl.StatementCreateType, DDL: "CREATE TYPE public.order_status AS ENUM ('new')"}}
		missing := &preflight.PrivilegeError{Tier: preflight.TierCreateTable,
			Check: "has_schema_privilege(app, public, 'CREATE')", Grant: `GRANT CREATE ON SCHEMA "public" TO "app"`}
		changes, err := blockEnumTypeWithoutAccess(t.Context(), "app", report, create, true, func(context.Context) error { return missing })
		require.NoError(t, err)
		require.Len(t, changes, 1)
		assert.Equal(t, engine.ExecutionModeBlocked, changes[0].ExecutionMode)
		assert.Equal(t, `the engine role lacks access to create enum type "order_status"; provision with: GRANT CREATE ON SCHEMA "public" TO "app"`, changes[0].ModeReason)
	})

	t.Run("a type that is no longer an enum fails the plan", func(t *testing.T) {
		gone := fmt.Errorf("%w: no type public.order_status; nothing was executed", preflight.ErrEnumTypeNotFound)
		_, err := blockEnumTypeWithoutAccess(t.Context(), "app", report, executable(), false, func(context.Context) error { return gone })
		require.ErrorIs(t, err, preflight.ErrEnumTypeNotFound)
		assert.ErrorContains(t, err, `check access to PostgreSQL enum type "public"."order_status"`)
	})

	t.Run("a check that cannot answer fails the plan", func(t *testing.T) {
		down := errors.New("connection reset")
		_, err := blockEnumTypeWithoutAccess(t.Context(), "app", report, executable(), false, func(context.Context) error { return down })
		require.ErrorIs(t, err, down)
	})

	t.Run("nothing executable is not probed", func(t *testing.T) {
		blocked := []engine.TableChange{{Table: "order_status", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "earlier verdict"}}
		changes, err := blockEnumTypeWithoutAccess(t.Context(), "app", report, blocked, false, func(context.Context) error {
			assert.Fail(t, "a plan with nothing executable must not be probed")
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, "earlier verdict", changes[0].ModeReason)
	})
}

// enumApplyRequest is an apply request for one planned enum type step.
func enumApplyRequest(namespace, typeName, statement string) *engine.ApplyRequest {
	operation := ddl.StatementAlterType
	if strings.HasPrefix(statement, "CREATE TYPE") {
		operation = ddl.StatementCreateType
	}
	return &engine.ApplyRequest{
		Database: "app",
		Changes: []engine.SchemaChange{{
			Namespace:    namespace,
			TableChanges: []engine.TableChange{{Table: typeName, Operation: operation, DDL: statement}},
		}},
		Credentials: &engine.Credentials{DSN: "postgres://app@localhost/app"},
	}
}

// Apply admits a label addition only as it was planned: qualified with the
// schema the apply targets and named by the type it changes. Anything else
// is refused before work is queued.
func TestValidateOptimisticApplyEnumValueAdd(t *testing.T) {
	t.Run("a planned label addition is admitted", func(t *testing.T) {
		change, err := validateOptimisticApply(enumApplyRequest("public", "order_status", "ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'"))
		require.NoError(t, err)
		assert.True(t, change.enumValueAdd)
		assert.False(t, change.concurrentIndex)
		assert.Equal(t, "public", change.namespace)
		assert.Equal(t, "order_status", change.table)
		assert.Equal(t, 1, change.steps)
	})

	t.Run("a planned create is admitted", func(t *testing.T) {
		change, err := validateOptimisticApply(enumApplyRequest("public", "order_status", "CREATE TYPE public.order_status AS ENUM ('new', 'shipped')"))
		require.NoError(t, err)
		assert.True(t, change.enumTypeCreate)
		assert.False(t, change.enumValueAdd)
		assert.Equal(t, "public", change.namespace)
		assert.Equal(t, "order_status", change.table)
		assert.Equal(t, 1, change.steps)
	})

	refusals := []struct {
		name      string
		namespace string
		typeName  string
		statement string
		want      string
	}{
		{
			name: "a create in another schema", namespace: "billing", typeName: "order_status",
			statement: "CREATE TYPE public.order_status AS ENUM ('new')",
			want:      `apply PostgreSQL enum type "order_status": the planned statement names schema "public" but the apply targets schema "billing"; the target's schema route changed after planning, so plan again`,
		},
		{
			name: "an unqualified create", namespace: "public", typeName: "order_status",
			statement: "CREATE TYPE order_status AS ENUM ('new')",
			want:      `apply PostgreSQL enum type "order_status": the planned statement does not name the type's schema, so plan again`,
		},
		{
			name: "a create of another type", namespace: "public", typeName: "order_status",
			statement: "CREATE TYPE public.payment_state AS ENUM ('new')",
			want:      `apply PostgreSQL enum type "order_status": the planned statement creates type "payment_state"`,
		},
		{
			name: "another schema", namespace: "billing", typeName: "order_status",
			statement: "ALTER TYPE public.order_status ADD VALUE 'paid'",
			want:      `apply PostgreSQL enum type "order_status": the planned statement names schema "public" but the apply targets schema "billing"; the target's schema route changed after planning, so plan again`,
		},
		{
			name: "an unqualified type", namespace: "public", typeName: "order_status",
			statement: "ALTER TYPE order_status ADD VALUE 'paid'",
			want:      `apply PostgreSQL enum type "order_status": the planned statement does not name the type's schema, so plan again`,
		},
		{
			name: "another type", namespace: "public", typeName: "order_status",
			statement: "ALTER TYPE public.payment_state ADD VALUE 'refunded'",
			want:      `apply PostgreSQL enum type "order_status": the planned statement adds a label to type "payment_state"`,
		},
	}
	for _, tt := range refusals {
		t.Run(tt.name, func(t *testing.T) {
			_, err := validateOptimisticApply(enumApplyRequest(tt.namespace, tt.typeName, tt.statement))
			require.EqualError(t, err, tt.want)
		})
	}
}

// An enum step's failures reach the operator as refusals that name the
// type: a missing grant, a type that is gone, a label another change added
// after planning, a placement label another change removed, and a
// broken engine invariant, each with what to do next. A type name that moved
// to another type is pg-sprite's typed drift, refused by the shared
// mapping. None of them is retried.
func TestEnumTypeRefusals(t *testing.T) {
	tests := []struct {
		name   string
		err    error
		reason string
		detail string
	}{
		{
			name: "missing grant",
			err: &enumTypeError{err: fmt.Errorf("check enum type: %w", &preflight.PrivilegeError{Tier: preflight.TierAlterInPlace,
				Check: "pg_has_role(app, owner, 'USAGE')", Grant: `GRANT "owner" TO "app"`, Hint: "if the owner is an administrative role, transfer the type instead"})},
			reason: "insufficient-privileges",
			detail: `the engine role lacks access to alter enum type "order_status"; provision with: GRANT "owner" TO "app"; if the owner is an administrative role, transfer the type instead`,
		},
		{
			name:   "type gone",
			err:    &enumTypeError{err: fmt.Errorf("check enum type: %w", preflight.ErrEnumTypeNotFound)},
			reason: "planned-object-drift",
			detail: `"order_status" is no longer an enum type on the target; re-plan against the current schema`,
		},
		{
			name: "label added after planning",
			err: &enumTypeError{label: "paid", err: fmt.Errorf("add label: %w: %w", executor.ErrEnumLabelExists,
				&pgconn.PgError{Code: "42710", Message: `enum label "paid" already exists`})},
			reason: "planned-object-drift",
			detail: `enum type "order_status" already has label 'paid', which another change added after planning; re-plan against the current schema`,
		},
		{
			name: "placement label renamed after planning",
			err: &enumTypeError{label: "packed", neighbor: "shipped", err: fmt.Errorf("add label: %w: %w", executor.ErrEnumNeighborMissing,
				&pgconn.PgError{Code: "22023", Message: `"shipped" is not an existing enum label`})},
			reason: "planned-object-drift",
			detail: `'packed' is placed next to label 'shipped', which another change renamed or removed from enum type "order_status" after planning; re-plan against the current schema`,
		},
		{
			name: "label whose constant outgrows a plain one is cut",
			err: &enumTypeError{label: strings.Repeat("\a", maxIdentifierLength), err: fmt.Errorf("add label: %w: %w", executor.ErrEnumLabelExists,
				&pgconn.PgError{Code: "42710", Message: "enum label already exists"})},
			reason: "planned-object-drift",
			detail: `enum type "order_status" already has label E'` + strings.Repeat(`\x07`, 14) + `...', which another change added after planning; re-plan against the current schema`,
		},
		{
			name:   "engine invariant violated",
			err:    &enumTypeError{err: fmt.Errorf("add label: %w", executor.ErrInvariantViolation)},
			reason: "engine-invariant-violation",
			detail: `the engine's safety invariants did not hold while changing enum type "order_status"; inspect the target and server logs before re-running`,
		},
		{
			name: "missing schema grant for a create",
			err: &enumTypeError{create: true, err: fmt.Errorf("check creation access: %w", &preflight.PrivilegeError{Tier: preflight.TierCreateTable,
				Check: "has_schema_privilege(app, public, 'CREATE')", Grant: `GRANT CREATE ON SCHEMA "public" TO "app"`})},
			reason: "insufficient-privileges",
			detail: `the engine role lacks access to create enum type "order_status"; provision with: GRANT CREATE ON SCHEMA "public" TO "app"`,
		},
		{
			name:   "configured owner missing for a create",
			err:    &enumTypeError{create: true, err: fmt.Errorf("check creation access: %w", preflight.ErrCreateOwnerNotFound)},
			reason: "insufficient-privileges",
			detail: `the configured table owner, which would own enum type "order_status", is not a role on the target; create the role or correct the target's table_owner, then re-plan`,
		},
		{
			name:   "schema missing for a create",
			err:    &enumTypeError{create: true, err: fmt.Errorf("check creation access: %w", preflight.ErrSchemaNotFound)},
			reason: "schema-not-found",
			detail: `the schema that would hold enum type "order_status" does not exist on the target; create the schema first`,
		},
		{
			name:   "name taken before the create",
			err:    &enumTypeError{create: true, err: fmt.Errorf("verify absent: %w", preflight.ErrTypeExists)},
			reason: "create-collision",
			detail: `another type or a table took the name of enum type "order_status" after planning; re-plan, and if it recurs drop or rename the type or table that holds the name`,
		},
		{
			name:   "name taken during the create",
			err:    &enumTypeError{create: true, err: fmt.Errorf("create: %w", executor.ErrCreateCollision)},
			reason: "create-collision",
			detail: `another type or a table took the name of enum type "order_status" after planning; re-plan, and if it recurs drop or rename the type or table that holds the name`,
		},
		{
			name:   "create did not produce the checked type",
			err:    &enumTypeError{create: true, err: fmt.Errorf("create: %w", executor.ErrEnumTypeCreateMismatch)},
			reason: "engine-invariant-violation",
			detail: `creating enum type "order_status" did not produce the type, labels and owner the engine checked, so nothing was created; inspect the target and server logs before re-running`,
		},
		{
			name:   "engine invariant violated during a create",
			err:    &enumTypeError{create: true, err: fmt.Errorf("create: %w", executor.ErrInvariantViolation)},
			reason: "engine-invariant-violation",
			detail: `the engine's safety invariants did not hold while creating enum type "order_status"; inspect the target and server logs before re-running`,
		},
		{
			name:   "type name moved to another type",
			err:    &enumTypeError{err: fmt.Errorf("add label: %w", executor.ErrEnumTypeDrift)},
			reason: "planned-object-drift",
			detail: `the enum type the planned statement for "order_status" names is a different type than the one checked; re-plan against the current schema`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := classifyRefusal(tt.err, "order_status")
			require.NotNil(t, r, "an enum step's permanent outcome is a refusal, never a retry")
			assert.Equal(t, tt.reason, r.reason)
			assert.Equal(t, tt.detail, r.detail)
		})
	}

	t.Run("the server error stays in the log text", func(t *testing.T) {
		err := &enumTypeError{label: "paid", err: fmt.Errorf("add label: %w: %w", executor.ErrEnumLabelExists,
			&pgconn.PgError{Code: "42710", Message: `enum label "paid" already exists`})}
		assert.Contains(t, err.Error(), `enum label "paid" already exists`)
	})
}

// An enum label renders as the string constant PostgreSQL reads back as the
// same label: a standard constant while every character prints, and an
// escape string constant once one does not, so the reason stays on one line.
func TestEnumLabelLiteral(t *testing.T) {
	for name, tc := range map[string]struct {
		label string
		want  string
	}{
		"plain":                  {label: "paid", want: `'paid'`},
		"embedded single quote":  {label: "it's", want: `'it''s'`},
		"backslash that prints":  {label: `back\slash`, want: `'back\slash'`},
		"unicode that prints":    {label: "café", want: `'café'`},
		"newline and backslash":  {label: "a\nb\\c", want: `E'a\nb\\c'`},
		"bell":                   {label: "a\ab", want: `E'a\x07b'`},
		"zero-width space":       {label: "a\u200bb", want: `E'a\u200bb'`},
		"bidi override":          {label: "a\u202eb", want: `E'a\u202eb'`},
		"byte that is not UTF-8": {label: "caf\xe9", want: `E'caf\xe9'`},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, enumLabelLiteral(tc.label))
		})
	}
}

// The label and the type come from the PR's schema files, so the note puts
// each in a code span sized past any backtick run inside it, the label as the
// SQL literal the statement uses. A label that reads as a mention, a link, or
// a fence, and a type name holding a backtick, then render as written.
func TestEnumStepRollbackNoteQuotesTheLabel(t *testing.T) {
	for name, tc := range map[string]struct {
		statement, typeName, want string
	}{
		"quote": {
			statement: "ALTER TYPE public.mood ADD VALUE 'it''s fine'",
			typeName:  "mood",
			want:      "Rollback keeps the label `'it''s fine'` on `mood`: PostgreSQL can't remove an enum label.",
		},
		"mention and link": {
			statement: "ALTER TYPE public.mood ADD VALUE '@octocat [x](https://example.com)'",
			typeName:  "mood",
			want:      "Rollback keeps the label `'@octocat [x](https://example.com)'` on `mood`: PostgreSQL can't remove an enum label.",
		},
		"fence on a new line": {
			statement: "ALTER TYPE public.mood ADD VALUE E'ok\\n```\\n**bold**'",
			typeName:  "mood",
			want:      "Rollback keeps the label ```` E'ok\\n```\\n**bold**' ```` on `mood`: PostgreSQL can't remove an enum label.",
		},
		"backtick in the type name": {
			statement: "ALTER TYPE public.\"mo`od\" ADD VALUE 'ok'",
			typeName:  "mo`od",
			want:      "Rollback keeps the label `'ok'` on `` \"mo`od\" ``: PostgreSQL can't remove an enum label.",
		},
	} {
		t.Run(name, func(t *testing.T) {
			parsed, err := pgstatement.ParseOne(tc.statement)
			require.NoError(t, err)
			assert.Equal(t, tc.want, enumStepRollbackNote(tc.typeName, ddl.StatementAlterType, parsed))
		})
	}
}

// The label a kept enum label addition names is quoted as the SQL string
// constant the statement wrote, so a rollback reply names it the way the
// schema file does, and a statement that adds no label is an error rather
// than an empty name.
func TestAddedEnumLabelLiteral(t *testing.T) {
	label, err := AddedEnumLabelLiteral("ALTER TYPE app.mood ADD VALUE 'meh' BEFORE 'ok'")
	require.NoError(t, err)
	assert.Equal(t, "'meh'", label)

	label, err = AddedEnumLabelLiteral("ALTER TYPE app.mood ADD VALUE IF NOT EXISTS 'it''s'")
	require.NoError(t, err)
	assert.Equal(t, "'it''s'", label)

	_, err = AddedEnumLabelLiteral("ALTER TYPE app.mood RENAME TO feeling")
	require.ErrorContains(t, err, "adds no enum label")

	_, err = AddedEnumLabelLiteral("ALTER TYPE app.mood ADD VALUE")
	require.ErrorContains(t, err, "parse enum label addition")
}

// A retained label's warning spells the label and the type exactly as SQL
// would, a semicolon included, so the operator stops writing the value the
// rows actually hold. A label that does not print renders as an escape
// string, so the warning stays on one line.
// The same type name in two schemas keeps the same label in each. Each
// warning names its type's schema, so a reviewer can tell which types still
// accept the label and a rollout comment does not merge the two into one.
func TestEnumLabelKeptWarningsNameTheTypesSchema(t *testing.T) {
	kept := []schemadiff.Advisory{{Kind: schemadiff.AdvisoryEnumLabelKept, Label: "paid"}}
	app := enumLabelKeptWarnings("shop", "app", pgplan.Report{Schema: "app", Type: "order_status", Advisories: kept})
	audit := enumLabelKeptWarnings("shop", "audit", pgplan.Report{Schema: "audit", Type: "order_status", Advisories: kept})
	require.Len(t, app, 1)
	require.Len(t, audit, 1)
	assert.Contains(t, app[0].Message, `stays on enum type "app"."order_status"`)
	assert.Contains(t, audit[0].Message, `stays on enum type "audit"."order_status"`)
	assert.NotEqual(t, app[0].Message, audit[0].Message)
}

func TestEnumLabelKeptWarningsSpellTheLabelAndTypeAsWritten(t *testing.T) {
	report := pgplan.Report{Schema: "public", Type: "review; state", Advisories: []schemadiff.Advisory{
		{Kind: schemadiff.AdvisoryEnumLabelKept, Label: "in; review"},
		{Kind: schemadiff.AdvisoryEnumLabelKept, Label: "line\nbreak"},
	}}
	warnings := enumLabelKeptWarnings("app", "public", report)
	require.Len(t, warnings, 2)
	assert.Equal(t, `PostgreSQL cannot drop an enum label, so label 'in; review' stays on enum type "public"."review; state", and rows can still hold it. Remove it from any code that still writes it`, warnings[0].Message)
	assert.Equal(t, `PostgreSQL cannot drop an enum label, so label E'line\nbreak' stays on enum type "public"."review; state", and rows can still hold it. Remove it from any code that still writes it`, warnings[1].Message)
	for _, w := range warnings {
		assert.Equal(t, "review; state", w.Table)
		assert.Equal(t, linterEnumLabelKept, w.Linter)
		assert.Equal(t, "warning", w.Severity)
	}
}
