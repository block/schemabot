//go:build integration

package postgres

import (
	"database/sql"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/testutil"
)

// ordersTableFile declares a table whose status column uses the enum type,
// matching the live table each test creates, so the table plans clean and
// only the types file can produce a change.
const ordersTableFile = `CREATE TABLE orders (
    id bigint PRIMARY KEY,
    status order_status NOT NULL
);`

// planEnumFiles plans the given schema files for namespace public against a
// fresh database seeded with the live enum type and a table that uses it.
func planEnumFiles(t *testing.T, database, liveLabels string, files map[string]string) (*engine.PlanResult, error) {
	t.Helper()
	return planEnumFilesAgainst(t, database, `
		CREATE TYPE public.order_status AS ENUM `+liveLabels+`;
		CREATE TABLE public.orders (id bigint PRIMARY KEY, status public.order_status NOT NULL)`, files)
}

// planEnumFilesAgainst plans the given schema files for namespace public
// against a fresh database seeded by setup, which may be empty.
func planEnumFilesAgainst(t *testing.T, database, setup string, files map[string]string) (*engine.PlanResult, error) {
	t.Helper()
	dsn, db := testutil.StartSharedPostgres(t, database)
	if setup != "" {
		_, err := db.ExecContext(t.Context(), setup)
		require.NoError(t, err)
	}
	return New().Plan(t.Context(), &engine.PlanRequest{
		Database:    database,
		SchemaFiles: schema.SchemaFiles{"public": {Files: files}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
}

// A schema directory keeps its enum type in a file next to the table that
// uses it. When the live type already carries every label the file lists,
// the plan is empty: the types file is reviewed like any other schema file,
// not refused.
func TestEnginePlanConvergedEnumTypeFile(t *testing.T) {
	result, err := planEnumFiles(t, "plan_enum_converged_test", `('new', 'shipped')`, map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
		"orders.sql":       ordersTableFile,
	})
	require.NoError(t, err)
	assert.True(t, result.NoChanges, "a converged types file plans no change, got %+v", result.Changes)
}

// A types file that lists labels the live type lacks plans one ALTER TYPE
// ... ADD VALUE per label, in declared order and placed before the next live
// label, named by the type. Each step is executable: the engine role owns
// the type, so nothing blocks it. The table that uses the type is
// untouched.
func TestEnginePlanEnumTypeFileAddsLabels(t *testing.T) {
	result, err := planEnumFiles(t, "plan_enum_add_test", `('new', 'shipped')`, map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped', 'delivered');`,
		"orders.sql":       ordersTableFile,
	})
	require.NoError(t, err)
	require.False(t, result.NoChanges)
	require.Len(t, result.Changes, 1)
	assert.Equal(t, "public", result.Changes[0].Namespace)

	changes := result.Changes[0].TableChanges
	require.Len(t, changes, 2, "one change per added label and nothing for the table")
	wantDDL := []string{
		"ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'",
		"ALTER TYPE public.order_status ADD VALUE 'delivered'",
	}
	for i, change := range changes {
		assert.Equal(t, "order_status", change.Table)
		assert.Equal(t, ddl.StatementAlterType, change.Operation)
		assert.Equal(t, wantDDL[i], change.DDL)
		assert.False(t, change.IsUnsafe, "adding a label destroys nothing")
		assert.Empty(t, change.ExecutionMode, "a label addition runs on the engine's default path")
		assert.Empty(t, change.ModeReason)
	}
}

// A types file that no longer lists a live label, often a reverted label
// addition, still plans: PostgreSQL cannot drop the label, so it stays on
// the type, and the plan adds the labels the file lists and warns that the
// dropped one stays.
func TestEnginePlanEnumTypeFileKeepsADroppedLabel(t *testing.T) {
	result, err := planEnumFiles(t, "plan_enum_keep_test", `('new', 'paid', 'shipped')`, map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped', 'delivered');`,
		"orders.sql":       ordersTableFile,
	})
	require.NoError(t, err)
	require.False(t, result.NoChanges)
	require.Len(t, result.Changes, 1)
	changes := result.Changes[0].TableChanges
	require.Len(t, changes, 1, "the added label is the only change")
	assert.Equal(t, "ALTER TYPE public.order_status ADD VALUE 'delivered'", changes[0].DDL)
	assert.Equal(t, []engine.LintViolation{{
		Table:    "order_status",
		Linter:   "enum_label_kept",
		Severity: "warning",
		Message:  `PostgreSQL cannot drop an enum label, so label 'paid' stays on enum type "public"."order_status", and rows can still hold it. Remove it from any code that still writes it`,
	}}, result.LintViolations)
}

// A types file whose only difference from the live type is a dropped label
// plans no change, and the warning still says the label stays, so the plan
// does not read as if the file matched the type.
func TestEnginePlanEnumTypeFileOnlyDroppingALabelWarns(t *testing.T) {
	result, err := planEnumFiles(t, "plan_enum_keep_only_test", `('new', 'paid', 'shipped')`, map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
		"orders.sql":       ordersTableFile,
	})
	require.NoError(t, err)
	assert.True(t, result.NoChanges, "a dropped label plans no change, got %+v", result.Changes)
	require.Len(t, result.LintViolations, 1)
	assert.Equal(t, "enum_label_kept", result.LintViolations[0].Linter)
	assert.Contains(t, result.LintViolations[0].Message, "label 'paid' stays on enum type")
}

// An engine role that is not a member of the type's owner cannot add a
// label, so the plan blocks every label addition and names the grant that
// fixes it, rather than offer steps the apply would refuse.
func TestEnginePlanEnumTypeFileBlockedWithoutOwnership(t *testing.T) {
	const database = "plan_enum_owner_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
		CREATE ROLE app_owner;
		ALTER TYPE public.order_status OWNER TO app_owner;
		CREATE ROLE planner LOGIN PASSWORD 'planner';
		GRANT CONNECT ON DATABASE `+database+` TO planner;
		GRANT USAGE ON SCHEMA public TO planner`)
	require.NoError(t, err)

	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: database,
		SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
			"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped', 'delivered');`,
		}}},
		Credentials: &engine.Credentials{DSN: dsnAs(t, dsn, "planner", "planner")},
	})
	require.NoError(t, err)
	require.Len(t, result.Changes, 1)
	changes := result.Changes[0].TableChanges
	require.Len(t, changes, 2)
	for _, change := range changes {
		assert.Equal(t, engine.ExecutionModeBlocked, change.ExecutionMode)
		assert.Contains(t, change.ModeReason, `the engine role lacks access to alter enum type "order_status"`)
		assert.Contains(t, change.ModeReason, `Provision with: GRANT "app_owner" TO "planner"`)
	}
}

// dsnAs returns dsn with its credentials replaced by user and password.
func dsnAs(t *testing.T, dsn, user, password string) string {
	t.Helper()
	parsed, err := url.Parse(dsn)
	require.NoError(t, err)
	parsed.User = url.UserPassword(user, password)
	return parsed.String()
}

// liveLabels returns the labels of public.order_status in sort order.
func liveLabels(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.QueryContext(t.Context(), `
		SELECT e.enumlabel FROM pg_enum e
		WHERE e.enumtypid = 'public.order_status'::regtype
		ORDER BY e.enumsortorder`)
	require.NoError(t, err)
	defer utils.CloseAndLog(rows)
	var labels []string
	for rows.Next() {
		var label string
		require.NoError(t, rows.Scan(&label))
		labels = append(labels, label)
	}
	require.NoError(t, rows.Err())
	return labels
}

// applyPlannedSteps applies a plan's changes one at a time through the
// engine, in the order the plan lists them, as the drive does, and returns
// each step's terminal progress. It stops at the first step that does not
// complete.
func applyPlannedSteps(t *testing.T, eng *Engine, dsn string, result *engine.PlanResult) []*engine.ProgressResult {
	t.Helper()
	var outcomes []*engine.ProgressResult
	for _, change := range result.Changes {
		for i, tc := range change.TableChanges {
			key := fmt.Sprintf("%s-%s-%d", change.Namespace, tc.Table, i)
			accepted, err := eng.Apply(t.Context(), &engine.ApplyRequest{
				Database:    "app",
				Changes:     []engine.SchemaChange{{Namespace: change.Namespace, TableChanges: []engine.TableChange{tc}}},
				Credentials: &engine.Credentials{DSN: dsn},
				ResumeState: &engine.ResumeState{MigrationContext: key},
			})
			require.NoError(t, err)
			require.True(t, accepted.Accepted, accepted.Message)
			progress := awaitPostgresProgressFor(t, eng, key)
			outcomes = append(outcomes, progress)
			if progress.State != engine.StateCompleted {
				return outcomes
			}
		}
	}
	return outcomes
}

// awaitPostgresProgressFor waits for the apply keyed by key to finish.
func awaitPostgresProgressFor(t *testing.T, eng *Engine, key string) *engine.ProgressResult {
	t.Helper()
	var result *engine.ProgressResult
	finished := assert.Eventually(t, func() bool {
		var err error
		result, err = eng.Progress(t.Context(), &engine.ProgressRequest{ResumeState: &engine.ResumeState{MigrationContext: key}})
		require.NoError(t, err)
		return result.State.IsTerminal()
	}, postgresApplyDeadline, 10*time.Millisecond)
	require.True(t, finished, "PostgreSQL apply %s did not finish. Last progress: %+v", key, result)
	return result
}

// The apply adds every label the plan lists, one committed step at a time
// and in planned order, so a label placed BEFORE another lands in its
// declared position and an appended label lands last. Afterward the live
// type matches the file and a fresh plan is empty.
func TestEngineApplyEnumTypeFileAddsLabelsInOrder(t *testing.T) {
	const database = "apply_enum_order_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
		CREATE TABLE public.orders (id bigint PRIMARY KEY, status public.order_status NOT NULL)`)
	require.NoError(t, err)
	files := schema.SchemaFiles{"public": {Files: map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'packed', 'paid', 'shipped', 'delivered');`,
		"orders.sql":       ordersTableFile,
	}}}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	var planned []string
	for _, change := range plan.Changes[0].TableChanges {
		planned = append(planned, change.DDL)
	}
	require.Equal(t, []string{
		"ALTER TYPE public.order_status ADD VALUE 'packed' BEFORE 'shipped'",
		"ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'",
		"ALTER TYPE public.order_status ADD VALUE 'delivered'",
	}, planned)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 3)
	for _, progress := range outcomes {
		assert.Equal(t, engine.StateCompleted, progress.State, progress.ErrorMessage)
	}
	assert.Equal(t, []string{"new", "packed", "paid", "shipped", "delivered"}, liveLabels(t, db))

	replan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	assert.True(t, replan.NoChanges, "the applied type matches the file, got %+v", replan.Changes)
}

// Label additions lead their namespace's changes, even when a table's file
// sorts ahead of the types file, and the drive runs the changes in that
// order, each committed before the next. A mixed plan therefore adds the
// label first and then changes the table, and both converge.
func TestEngineApplyEnumLabelsBeforeTableChanges(t *testing.T) {
	const database = "apply_enum_mixed_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
		CREATE TABLE public.orders (id bigint PRIMARY KEY, status public.order_status NOT NULL)`)
	require.NoError(t, err)
	files := schema.SchemaFiles{"public": {Files: map[string]string{
		"orders.sql": `CREATE TABLE orders (
    id bigint PRIMARY KEY,
    status order_status NOT NULL,
    note text
);`,
		"status_types.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped');`,
	}}}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	changes := plan.Changes[0].TableChanges
	require.Len(t, changes, 2, "one label addition and one table change")
	assert.Equal(t, "order_status", changes[0].Table, "the label addition leads the namespace")
	assert.Equal(t, "ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'", changes[0].DDL)
	assert.Equal(t, "orders", changes[1].Table)
	assert.Equal(t, "ALTER TABLE public.orders ADD COLUMN note text", changes[1].DDL)
	assert.Empty(t, changes[1].ExecutionMode, changes[1].ModeReason)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 2)
	for _, progress := range outcomes {
		assert.Equal(t, engine.StateCompleted, progress.State, progress.ErrorMessage)
	}
	assert.Equal(t, []string{"new", "paid", "shipped"}, liveLabels(t, db))
	_, err = db.ExecContext(t.Context(), `INSERT INTO public.orders (id, status, note) VALUES (1, 'paid', 'first')`)
	require.NoError(t, err, "the new label and the new column are both usable")

	replan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	assert.True(t, replan.NoChanges, "the applied schema matches the files, got %+v", replan.Changes)
}

// A plan that adds a label can use it in the same plan: a table's default,
// a partial index predicate, and a CHECK name the new label, and a new table
// defaults to it. Each table plans against the type as the label additions
// leave it. The additions lead the namespace and each commits before the
// table changes run, since PostgreSQL refuses a label in the transaction
// that adds it, so the apply converges in one pass.
func TestEngineApplyTableChangesThatNameALabelTheSamePlanAdds(t *testing.T) {
	const database = "apply_enum_uses_new_label_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
		CREATE TABLE public.orders (id bigint PRIMARY KEY, status public.order_status NOT NULL);
		INSERT INTO public.orders VALUES (1, 'new'), (2, 'shipped')`)
	require.NoError(t, err)
	files := schema.SchemaFiles{"public": {Files: map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped');`,
		"orders.sql": `CREATE TABLE orders (
    id bigint PRIMARY KEY,
    status order_status NOT NULL DEFAULT 'paid',
    CONSTRAINT orders_status_check CHECK (status <> 'paid' OR id > 0)
);
CREATE INDEX orders_paid_idx ON orders (id) WHERE status = 'paid';`,
		"refunds.sql": `CREATE TABLE refunds (
    id bigint PRIMARY KEY,
    status order_status NOT NULL DEFAULT 'paid'
);`,
	}}}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	var planned []string
	for _, change := range plan.Changes[0].TableChanges {
		assert.Empty(t, change.ExecutionMode, "%s: %s", change.DDL, change.ModeReason)
		planned = append(planned, change.Table+": "+change.DDL)
	}
	require.NotEmpty(t, planned)
	assert.Equal(t, "order_status: ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'", planned[0], "the label addition leads the namespace")
	assert.ElementsMatch(t, []string{
		"orders: ALTER TABLE public.orders ALTER COLUMN status SET DEFAULT 'paid'::order_status",
		"orders: ALTER TABLE public.orders ADD CONSTRAINT orders_status_check CHECK (status <> 'paid'::order_status OR id > 0) NOT VALID",
		`orders: ALTER TABLE "public"."orders" VALIDATE CONSTRAINT "orders_status_check"`,
		"orders: CREATE INDEX CONCURRENTLY orders_paid_idx ON public.orders USING btree (id) WHERE status = 'paid'::order_status",
		"refunds: CREATE TABLE public.refunds (id bigint PRIMARY KEY, status order_status NOT NULL DEFAULT 'paid')",
	}, planned[1:])

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, len(planned))
	for _, progress := range outcomes {
		assert.Equal(t, engine.StateCompleted, progress.State, progress.ErrorMessage)
	}
	assert.Equal(t, []string{"new", "paid", "shipped"}, liveLabels(t, db))
	_, err = db.ExecContext(t.Context(), `INSERT INTO public.orders (id) VALUES (3); INSERT INTO public.refunds (id) VALUES (1)`)
	require.NoError(t, err, "both defaults name the new label")
	var paid int
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT count(*) FROM public.orders WHERE status = 'paid'`).Scan(&paid))
	assert.Equal(t, 1, paid)

	replan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	assert.True(t, replan.NoChanges, "the applied schema matches the files, got %+v", replan.Changes)
}

// A plan that adds a label leaves alone a table that does not use it, even
// one whose foreign key references a live table's column of the enum type
// and one whose CHECK calls a function that takes the type. Such a table
// binds to the live type, so it plans against the live type, as it would in
// a plan that adds no label.
func TestEnginePlanLabelAdditionLeavesTablesBoundToTheLiveType(t *testing.T) {
	plan, err := planEnumFilesAgainst(t, "plan_enum_label_live_bound_test", `
		CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
		CREATE FUNCTION public.is_open(s public.order_status) RETURNS boolean
			LANGUAGE sql IMMUTABLE AS $$ SELECT s = 'new' $$;
		CREATE TABLE public.statuses (status public.order_status PRIMARY KEY);
		CREATE TABLE public.orders (
			id bigint PRIMARY KEY,
			status public.order_status NOT NULL REFERENCES public.statuses (status),
			CONSTRAINT orders_open_check CHECK (public.is_open(status) OR id > 0)
		)`, map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped');`,
		"statuses.sql": `CREATE TABLE statuses (
    status order_status PRIMARY KEY
);`,
		"orders.sql": `CREATE TABLE orders (
    id bigint PRIMARY KEY,
    status order_status NOT NULL REFERENCES statuses (status),
    CONSTRAINT orders_open_check CHECK (public.is_open(status) OR id > 0)
);`,
	})
	require.NoError(t, err)
	assert.Empty(t, blockedReasons(t, plan))
	assert.Equal(t, []string{"ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'"}, plannedStatements(plan))
}

// A new table defaults to a label the same plan adds, and its foreign key
// references a live table's column of the type. The planner stands a
// different type in for order_status while planning against the added
// label, and the key cannot reference the live column from it, so the table
// is blocked with its file, naming the enum and the step that fixes it,
// rather than with the server's error and advice to correct the file. A
// table that misspells a label the file does not list keeps the server's
// error, and the label and the unrelated table still plan.
func TestEnginePlanTableNamingANewLabelWithAKeyToTheTypeIsBlocked(t *testing.T) {
	plan, err := planEnumFilesAgainst(t, "plan_enum_label_key_to_type_test", `
		CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
		CREATE TABLE public.statuses (status public.order_status PRIMARY KEY)`, map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped');`,
		"statuses.sql": `CREATE TABLE statuses (
    status order_status PRIMARY KEY
);`,
		"refunds.sql": `CREATE TABLE refunds (
    id bigint PRIMARY KEY,
    status order_status NOT NULL DEFAULT 'paid' REFERENCES statuses (status)
);`,
		"returns.sql": `CREATE TABLE returns (
    id bigint PRIMARY KEY,
    status order_status NOT NULL DEFAULT 'payd'
);`,
		"notes.sql": `CREATE TABLE notes (id bigint PRIMARY KEY, body text);`,
	})
	require.NoError(t, err)
	blocked := blockedReasons(t, plan)
	require.Len(t, blocked, 2, "%v", blocked)
	assert.Equal(t, "public/refunds.sql: `refunds` uses a label this change adds to the enum `order_status`, and its foreign key references a column of that type. SchemaBot can't plan both in one change. Apply `order_status` first, then this table.",
		blocked["refunds"])
	assert.Contains(t, blocked["returns"], "SQLSTATE 22P02", "a misspelled label keeps the server's error")
	planned := plannedStatements(plan)
	require.Len(t, planned, 2, "%v", planned)
	assert.Equal(t, "ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'", planned[0])
	assert.Contains(t, planned[1], "CREATE TABLE public.notes")
}

// One plan creates the enum kind and adds 'paid' to order_status. A new
// orders table has a kind column and a foreign key to a live column of
// order_status, and names no new label. It is planned with kind against the
// live order_status, which its key binds to, so it plans as one create with
// kind's, as it would in a plan that adds no label.
func TestEnginePlanTableUsingANewTypeKeepsItsKeyToAnAlteredType(t *testing.T) {
	plan, err := planEnumFilesAgainst(t, "plan_enum_new_type_key_to_altered_test", `
		CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
		CREATE TABLE public.statuses (status public.order_status PRIMARY KEY)`, map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped');`,
		"kind.sql":         `CREATE TYPE kind AS ENUM ('retail', 'wholesale');`,
		"statuses.sql": `CREATE TABLE statuses (
    status order_status PRIMARY KEY
);`,
		"orders.sql": `CREATE TABLE orders (
    id bigint PRIMARY KEY,
    kind kind NOT NULL,
    status order_status NOT NULL REFERENCES statuses (status)
);`,
	})
	require.NoError(t, err)
	assert.Empty(t, blockedReasons(t, plan))
	planned := plannedStatements(plan)
	require.Len(t, planned, 2, "%v", planned)
	assert.Equal(t, "ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'", planned[0])
	assert.Contains(t, planned[1], "CREATE TYPE public.kind AS ENUM ('retail', 'wholesale')")
	assert.Contains(t, planned[1], "CREATE TABLE public.orders")
}

// A table whose CHECK calls a function declared on the live enum type, and
// whose default names a label the same plan adds, is blocked with its file:
// the planner stands a different type in for order_status while planning
// against the added label, and the function does not take it. The entry
// names the enum and the step that fixes it, and the label still plans.
func TestEnginePlanTableNamingANewLabelWithAFunctionOnTheTypeIsBlocked(t *testing.T) {
	plan, err := planEnumFilesAgainst(t, "plan_enum_label_function_on_type_test", `
		CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
		CREATE FUNCTION public.is_open(s public.order_status) RETURNS boolean
			LANGUAGE sql IMMUTABLE AS $$ SELECT s = 'new' $$`, map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped');`,
		"refunds.sql": `CREATE TABLE refunds (
    id bigint PRIMARY KEY,
    status order_status NOT NULL DEFAULT 'paid',
    CONSTRAINT refunds_open_check CHECK (public.is_open(status) OR id > 0)
);`,
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{
		"refunds": "public/refunds.sql: `refunds` uses a label this change adds to the enum `order_status`, and SchemaBot can't plan the table against that type as this change leaves it. Apply `order_status` first, then this table.",
	}, blockedReasons(t, plan))
	assert.Equal(t, []string{"ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'"}, plannedStatements(plan))
}

// A table with row-level security is planned against the live type, so a
// change to it that names a label the same plan adds is blocked, naming its
// file, the enum, and the step that fixes it. That holds whether the live
// table already has row security on or the file turns it on. The label
// still plans: it lands in this apply, and the table change that uses it in
// the next.
func TestEnginePlanRowSecurityTableNamingANewLabelIsBlocked(t *testing.T) {
	for _, tc := range []struct {
		name, database, liveRowSecurity string
	}{
		{"row security already on", "plan_enum_rls_on_new_label_test", "ALTER TABLE public.orders ENABLE ROW LEVEL SECURITY"},
		{"the file turns row security on", "plan_enum_rls_turned_on_new_label_test", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, err := planEnumFilesAgainst(t, tc.database, `
				CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
				CREATE TABLE public.orders (id bigint PRIMARY KEY, status public.order_status NOT NULL);
				`+tc.liveRowSecurity, map[string]string{
				"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped');`,
				"orders.sql": `CREATE TABLE orders (
    id bigint PRIMARY KEY,
    status order_status NOT NULL DEFAULT 'paid'
);
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;`,
			})
			require.NoError(t, err)
			assert.Equal(t, "public/orders.sql: `orders` uses a label this change adds to the enum `order_status`. "+
				"A table with row-level security is planned against the enum as it is now, so apply `order_status` first, then this table.",
				blockedReasons(t, plan)["orders"])
			assert.Contains(t, plannedStatements(plan), "ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'")
		})
	}
}

// Another session adds a planned label after the plan was made. The step
// that would add it again is refused, permanently, with a detail that names
// the label and says to re-plan; nothing is changed. A fresh plan then
// shows only what is still missing, and applying it converges the type.
func TestEngineApplyEnumLabelAddedAfterPlanning(t *testing.T) {
	const database = "apply_enum_stale_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `CREATE TYPE public.order_status AS ENUM ('new', 'shipped')`)
	require.NoError(t, err)
	files := schema.SchemaFiles{"public": {Files: map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped', 'delivered');`,
	}}}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 2)

	_, err = db.ExecContext(t.Context(), `ALTER TYPE public.order_status ADD VALUE 'paid' BEFORE 'shipped'`)
	require.NoError(t, err)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1, "the apply stops at the refused step")
	refused := outcomes[0]
	assert.Equal(t, engine.StateFailed, refused.State)
	assert.Equal(t, "refused", refused.Metadata["phase"])
	assert.False(t, refused.Retryable, "running the same statement again meets the same label")
	assert.Equal(t, `enum type "order_status" already has label 'paid', which another change added after planning. Re-plan against the current schema`, refused.ErrorMessage)
	assert.Equal(t, []string{"new", "paid", "shipped"}, liveLabels(t, db), "the refused step changed nothing")

	fresh, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, fresh.Changes, 1)
	require.Len(t, fresh.Changes[0].TableChanges, 1)
	assert.Equal(t, "ALTER TYPE public.order_status ADD VALUE 'delivered'", fresh.Changes[0].TableChanges[0].DDL)
	outcomes = applyPlannedSteps(t, eng, dsn, fresh)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateCompleted, outcomes[0].State, outcomes[0].ErrorMessage)
	assert.Equal(t, []string{"new", "paid", "shipped", "delivered"}, liveLabels(t, db))
}

// Another session renames the label a planned step places its new label
// BEFORE, after the plan was made. Running the same statement again can
// never succeed, so the step is refused, permanently, with a detail that
// names the label it adds and the label that is gone, and says to re-plan;
// nothing is changed.
func TestEngineApplyEnumPlacementLabelRenamedAfterPlanning(t *testing.T) {
	const database = "apply_enum_neighbor_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `CREATE TYPE public.order_status AS ENUM ('new', 'shipped')`)
	require.NoError(t, err)
	files := schema.SchemaFiles{"public": {Files: map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'packed', 'shipped');`,
	}}}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	require.Equal(t, "ALTER TYPE public.order_status ADD VALUE 'packed' BEFORE 'shipped'", plan.Changes[0].TableChanges[0].DDL)

	_, err = db.ExecContext(t.Context(), `ALTER TYPE public.order_status RENAME VALUE 'shipped' TO 'sent'`)
	require.NoError(t, err)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	refused := outcomes[0]
	assert.Equal(t, engine.StateFailed, refused.State)
	assert.Equal(t, "refused", refused.Metadata["phase"])
	assert.False(t, refused.Retryable, "running the same statement again meets the same missing label")
	assert.Equal(t, `'packed' is placed next to label 'shipped', which another change renamed or removed from enum type "order_status" after planning. Re-plan against the current schema`, refused.ErrorMessage)
	assert.Equal(t, []string{"new", "sent"}, liveLabels(t, db), "the refused step changed nothing")
}

// The apply proves access again in the session that executes, because a
// grant held at plan time can be revoked before the apply. A role that no
// longer belongs to the type's owner is refused before anything runs, with
// the grant that fixes it.
func TestEngineApplyEnumLabelRefusedWithoutOwnership(t *testing.T) {
	const database = "apply_enum_owner_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
		CREATE ROLE app_owner;
		ALTER TYPE public.order_status OWNER TO app_owner;
		CREATE ROLE applier LOGIN PASSWORD 'applier';
		GRANT CONNECT ON DATABASE `+database+` TO applier;
		GRANT USAGE ON SCHEMA public TO applier`)
	require.NoError(t, err)

	eng := New()
	key := "public-order_status-0"
	_, err = eng.Apply(t.Context(), &engine.ApplyRequest{
		Database: "app",
		Changes: []engine.SchemaChange{{Namespace: "public", TableChanges: []engine.TableChange{{
			Table: "order_status", Operation: ddl.StatementAlterType, DDL: "ALTER TYPE public.order_status ADD VALUE 'paid'",
		}}}},
		Credentials: &engine.Credentials{DSN: dsnAs(t, dsn, "applier", "applier")},
		ResumeState: &engine.ResumeState{MigrationContext: key},
	})
	require.NoError(t, err)
	progress := awaitPostgresProgressFor(t, eng, key)
	assert.Equal(t, engine.StateFailed, progress.State)
	assert.Equal(t, "refused", progress.Metadata["phase"])
	assert.False(t, progress.Retryable)
	assert.Contains(t, progress.ErrorMessage, `the engine role lacks access to alter enum type "order_status"`)
	assert.Contains(t, progress.ErrorMessage, `Provision with: GRANT "app_owner" TO "applier"`)
	assert.Equal(t, []string{"new", "shipped"}, liveLabels(t, db))
}

// A types file the live type cannot converge onto has no plan that reaches
// it: PostgreSQL cannot drop or move an enum label, and a plan never
// replaces a type. Each case blocks the type with a reason naming the schema
// file, the type, and what blocks it, as a problem of that file, and plans
// no partial change to the type, not even the labels it could add. The
// other files still plan.
func TestEnginePlanEnumTypeFileRefusals(t *testing.T) {
	ordersTable := func(labels string) string {
		return `CREATE TYPE public.order_status AS ENUM ` + labels + `;
			CREATE TABLE public.orders (id bigint PRIMARY KEY, status public.order_status NOT NULL)`
	}
	tests := []struct {
		name     string
		database string
		setup    string
		files    map[string]string
		reason   string
	}{
		{
			name:     "replaced label",
			database: "plan_enum_replace_test",
			setup:    ordersTable(`('new', 'paid', 'shipped')`),
			files: map[string]string{
				"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'settled', 'shipped');`,
				"orders.sql":       ordersTableFile,
			},
			reason: "enum type public.order_status carries 'paid', which the file no longer lists, and the file lists 'settled' in its place",
		},
		{
			name:     "reordered labels",
			database: "plan_enum_reorder_test",
			setup:    ordersTable(`('new', 'shipped')`),
			files: map[string]string{
				"order_status.sql": `CREATE TYPE order_status AS ENUM ('shipped', 'new', 'delivered');`,
				"orders.sql":       ordersTableFile,
			},
			reason: "enum type public.order_status sorts its labels as ('new', 'shipped'), and the file lists them as ('shipped', 'new')",
		},
		{
			name:     "name held by a composite type",
			database: "plan_enum_kind_test",
			setup:    `CREATE TYPE public.order_status AS (code text)`,
			files: map[string]string{
				"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
			},
			reason: "public.order_status is a type that is not an enum, and a plan never replaces a type",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := planEnumFilesAgainst(t, tt.database, tt.setup, tt.files)
			require.NoError(t, err, "a refused types file blocks its type, not the plan")
			blocked := blockedReasons(t, result)
			require.Contains(t, blocked, "order_status")
			assert.Contains(t, blocked["order_status"], "public/order_status.sql: unsupported schema change: "+tt.reason)
			assert.NotContains(t, blocked["order_status"], "plan PostgreSQL schema in", "the refusal names the file, not the planner's wraps")
			for _, change := range result.Changes {
				for _, tc := range change.TableChanges {
					assert.Empty(t, tc.DDL, "the refused type plans no partial change, and the other files plan none: %s", tc.Table)
				}
			}
		})
	}
}

// Several types files in one namespace each declare their own type, and none
// declares a table, so they never read as one table declared twice. Two
// files that declare the same type fail the plan, naming both files.
func TestEnginePlanEnumTypeFileDeclarations(t *testing.T) {
	t.Run("distinct types plan side by side", func(t *testing.T) {
		dsn, db := testutil.StartSharedPostgres(t, "plan_enum_distinct_test")
		_, err := db.ExecContext(t.Context(), `
			CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
			CREATE TYPE public.payment_state AS ENUM ('pending', 'settled')`)
		require.NoError(t, err)
		result, err := New().Plan(t.Context(), &engine.PlanRequest{
			Database: "plan_enum_distinct_test",
			SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
				"order_status.sql":  `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
				"payment_state.sql": `CREATE TYPE payment_state AS ENUM ('pending', 'settled', 'refunded');`,
			}}},
			Credentials: &engine.Credentials{DSN: dsn},
		})
		require.NoError(t, err)
		require.Len(t, result.Changes, 1)
		changes := result.Changes[0].TableChanges
		require.Len(t, changes, 1, "only the type that lacks a label changes")
		assert.Equal(t, "payment_state", changes[0].Table)
		assert.Equal(t, "ALTER TYPE public.payment_state ADD VALUE 'refunded'", changes[0].DDL)
	})

	t.Run("one type declared twice fails the plan", func(t *testing.T) {
		_, err := planEnumFiles(t, "plan_enum_twice_test", `('new', 'shipped')`, map[string]string{
			"order_status.sql":    `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
			"order_status_v2.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped');`,
			"orders.sql":          ordersTableFile,
		})
		require.EqualError(t, err, `plan PostgreSQL namespace "public": enum type "order_status" is declared by both schema files "order_status.sql" and "order_status_v2.sql". Declare each type in exactly one schema file`)
	})
}

// A types file for a type the schema lacks plans one CREATE TYPE that lists
// the file's labels in declared order. The apply creates the type, owned by
// the role that ran it, and a fresh plan is empty.
func TestEngineApplyEnumTypeFileCreatesAMissingType(t *testing.T) {
	const database = "apply_enum_create_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	files := schema.SchemaFiles{"public": {Files: map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'paid', 'shipped');`,
	}}}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	assert.Equal(t, []engine.TableChange{{
		Table:     "order_status",
		Operation: ddl.StatementCreateType,
		DDL:       "CREATE TYPE public.order_status AS ENUM ('new', 'paid', 'shipped')",
		Notes:     []string{presentation.RollbackKeepsTypeNote},
	}}, plan.Changes[0].TableChanges)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateCompleted, outcomes[0].State, outcomes[0].ErrorMessage)
	assert.Equal(t, []string{"new", "paid", "shipped"}, liveLabels(t, db))

	replan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	assert.True(t, replan.NoChanges, "the created type matches the file, got %+v", replan.Changes)
}

// An engine role that may not create in the schema cannot create the type,
// so the plan blocks the create and names the grant that fixes it, rather
// than offer a step the apply would refuse.
func TestEnginePlanEnumTypeCreateBlockedWithoutCreateAccess(t *testing.T) {
	const database = "plan_enum_create_access_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		REVOKE CREATE ON SCHEMA public FROM PUBLIC;
		CREATE ROLE planner LOGIN PASSWORD 'planner';
		GRANT CONNECT ON DATABASE `+database+` TO planner;
		GRANT USAGE ON SCHEMA public TO planner`)
	require.NoError(t, err)

	result, err := New().Plan(t.Context(), &engine.PlanRequest{
		Database: database,
		SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
			"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
		}}},
		Credentials: &engine.Credentials{DSN: dsnAs(t, dsn, "planner", "planner")},
	})
	require.NoError(t, err)
	require.Len(t, result.Changes, 1)
	require.Len(t, result.Changes[0].TableChanges, 1)
	change := result.Changes[0].TableChanges[0]
	assert.Equal(t, ddl.StatementCreateType, change.Operation)
	assert.Equal(t, engine.ExecutionModeBlocked, change.ExecutionMode)
	assert.Contains(t, change.ModeReason, `the engine role lacks access to create enum type "order_status"`)
	assert.Contains(t, change.ModeReason, `GRANT CREATE ON SCHEMA "public" TO "planner"`)
}

// Another change can create the type between the plan and the apply. The
// apply proves the name is free in the session that executes, so it refuses
// the create without touching the type the other change made, and tells the
// operator to re-plan.
func TestEngineApplyEnumTypeCreateRefusedWhenTheNameIsTaken(t *testing.T) {
	const database = "apply_enum_create_taken_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	files := schema.SchemaFiles{"public": {Files: map[string]string{
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
	}}}
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: files, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	_, err = db.ExecContext(t.Context(), `CREATE TYPE public.order_status AS ENUM ('draft')`)
	require.NoError(t, err)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	refused := outcomes[0]
	assert.Equal(t, engine.StateFailed, refused.State)
	assert.Equal(t, "refused", refused.Metadata["phase"])
	assert.False(t, refused.Retryable, "running the same create again meets the same occupied name")
	assert.Contains(t, refused.ErrorMessage, `another type or a table took the name of enum type "order_status" after planning. Re-plan`)
	assert.Equal(t, []string{"draft"}, liveLabels(t, db))
}

// A change creates an enum type. An existing table adds a column of it and
// indexes that column, another adds a NOT NULL column of it with no default,
// and a new table that uses it also declares row security. None of them can
// join the type's create in one transaction, so each is blocked under Cannot
// apply with its file, naming the type and saying to apply it first. The
// type's create still plans, so the plan shows the step that unblocks them,
// and a new table that does not use the type plans its create.
func TestEnginePlanBlocksTablesThatUseATypeTheSameChangeCreates(t *testing.T) {
	plan, err := planEnumFilesAgainst(t, "plan_enum_new_type_tables_test", `
		CREATE TABLE public.customers (id bigint PRIMARY KEY);
		CREATE TABLE public.accounts (id bigint PRIMARY KEY)`, map[string]string{
		"accounts.sql": `CREATE TABLE accounts (
    id bigint PRIMARY KEY,
    status order_status NOT NULL
);`,
		"customers.sql": `CREATE TABLE customers (
    id bigint PRIMARY KEY,
    last_status order_status
);
CREATE INDEX customers_last_status_idx ON customers (last_status);`,
		"notes.sql":        `CREATE TABLE notes (id bigint PRIMARY KEY, body text);`,
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
		"orders.sql": ordersTableFile + `
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;
CREATE POLICY orders_read ON orders FOR SELECT USING (true);`,
	})
	require.NoError(t, err)
	refusal := func(table string) string {
		return "public/" + table + ".sql: `" + table + "` uses the enum `order_status`, which this change also creates. Apply `order_status` first, then this table."
	}
	assert.Equal(t, map[string]string{
		"accounts":  refusal("accounts"),
		"customers": refusal("customers"),
		"orders":    refusal("orders"),
	}, blockedReasons(t, plan))
	assert.Equal(t, []string{
		"CREATE TYPE public.order_status AS ENUM ('new', 'shipped')",
		"CREATE TABLE public.notes (id bigint PRIMARY KEY, body text)",
	}, plannedStatements(plan), "neither existing table is dropped")
}

// A change creates an enum type, a new table that uses it, and a column of it
// on an existing table. The plan shows one change that creates the type, then
// the table, then adds the column, and the apply runs all three in one
// transaction.
func TestEngineApplyAddsAColumnOfANewTypeToAnExistingTableWithTheTypesCreate(t *testing.T) {
	const database = "apply_enum_new_type_live_column_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.customers (id bigint PRIMARY KEY);
		INSERT INTO public.customers (id) VALUES (1)`)
	require.NoError(t, err)
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
		"customers.sql": `CREATE TABLE customers (
    id bigint PRIMARY KEY,
    last_status order_status
);`,
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
		"orders.sql":       ordersTableFile,
	}}}, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)

	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	change := plan.Changes[0].TableChanges[0]
	assert.Equal(t, "orders", change.Table)
	assert.Equal(t, ddl.StatementCreateTable, change.Operation)
	assert.Empty(t, change.ExecutionMode)
	assert.Equal(t, []string{
		"CREATE TYPE public.order_status AS ENUM ('new', 'shipped')",
		"CREATE TABLE public.orders (id bigint PRIMARY KEY, status order_status NOT NULL)",
		"ALTER TABLE public.customers ADD COLUMN last_status order_status",
	}, splitStatements(t, change.DDL))

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateCompleted, outcomes[0].State, outcomes[0].ErrorMessage)
	assert.Equal(t, []string{"new", "shipped"}, liveLabels(t, db))
	_, err = db.ExecContext(t.Context(), `UPDATE public.customers SET last_status = 'shipped' WHERE id = 1`)
	require.NoError(t, err, "the existing table takes the type's labels")
	_, err = db.ExecContext(t.Context(), `INSERT INTO public.orders (id, status) VALUES (1, 'new')`)
	require.NoError(t, err, "the new table takes the type's labels")
}

// A change creates an enum type and adds a column of it to an existing table,
// and between the plan and the apply someone adds a column of that name by
// hand. The column add fails inside the set's transaction, so the type's
// create rolls back with it and the database is left as the plan found it.
func TestEngineApplyLeavesNoTypeWhenTheExistingTableRefusesItsColumn(t *testing.T) {
	const database = "apply_enum_new_type_live_column_fails_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `CREATE TABLE public.customers (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
		"customers.sql": `CREATE TABLE customers (
    id bigint PRIMARY KEY,
    last_status order_status
);`,
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
	}}}, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	change := plan.Changes[0].TableChanges[0]
	assert.Equal(t, "customers", change.Table)
	assert.Equal(t, ddl.StatementAlterTable, change.Operation)
	assert.Equal(t, []string{
		"CREATE TYPE public.order_status AS ENUM ('new', 'shipped')",
		"ALTER TABLE public.customers ADD COLUMN last_status order_status",
	}, splitStatements(t, change.DDL))
	_, err = db.ExecContext(t.Context(), `ALTER TABLE public.customers ADD COLUMN last_status text`)
	require.NoError(t, err)

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateFailed, outcomes[0].State)
	assert.Equal(t, "PostgreSQL schema change failed (SQLSTATE 42701). See the server logs", outcomes[0].ErrorMessage)
	var types int
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT count(*) FROM pg_type WHERE typname = 'order_status'`).Scan(&types))
	assert.Zero(t, types, "the type's create rolled back with the column add")
}

// A change creates an enum type and adds a column of it to an existing table
// larger than the engine's table size limit. Adding a nullable column is a
// catalog-only change, so neither the plan nor the apply refuses the table
// for its size, and the apply runs the type and the column together.
func TestEngineApplyAddsAColumnOfANewTypeToATableOverTheSizeLimit(t *testing.T) {
	const database = "apply_enum_new_type_large_table_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.customers (id bigint PRIMARY KEY);
		INSERT INTO public.customers (id) SELECT generate_series(1, 1000)`)
	require.NoError(t, err)
	eng := NewWithTableSizeLimit(1)
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
		"customers.sql": `CREATE TABLE customers (
    id bigint PRIMARY KEY,
    last_status order_status
);`,
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
	}}}, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	assert.Empty(t, plan.Changes[0].TableChanges[0].ExecutionMode, "a catalog-only column passes the size gate")

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateCompleted, outcomes[0].State, outcomes[0].ErrorMessage)
	assert.Equal(t, []string{"new", "shipped"}, liveLabels(t, db))
}

// A change creates an enum type and adds two columns to an existing table: one
// of the new type and a plain one. The differ writes one ALTER TABLE per
// column, and the table's changes are judged together, so both columns join
// the type's set and the apply adds them in one transaction.
func TestEngineApplyAddsAPlainColumnBesideAColumnOfANewType(t *testing.T) {
	const database = "apply_enum_new_type_mixed_columns_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `CREATE TABLE public.customers (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
		"customers.sql": `CREATE TABLE customers (
    id bigint PRIMARY KEY,
    last_status order_status,
    note text
);`,
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
	}}}, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	change := plan.Changes[0].TableChanges[0]
	assert.Equal(t, ddl.StatementAlterTable, change.Operation)
	assert.Empty(t, change.ExecutionMode)
	statements := splitStatements(t, change.DDL)
	require.Len(t, statements, 3)
	assert.Equal(t, "CREATE TYPE public.order_status AS ENUM ('new', 'shipped')", statements[0])
	assert.ElementsMatch(t, []string{
		"ALTER TABLE public.customers ADD COLUMN last_status order_status",
		"ALTER TABLE public.customers ADD COLUMN note text",
	}, statements[1:])

	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateCompleted, outcomes[0].State, outcomes[0].ErrorMessage)
	_, err = db.ExecContext(t.Context(), `UPDATE public.customers SET last_status = 'new', note = 'first'`)
	require.NoError(t, err, "both columns exist")
}

// splitStatements splits a planned change's DDL into its statements.
func splitStatements(t *testing.T, script string) []string {
	t.Helper()
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	statements, err := parser.Split(script)
	require.NoError(t, err)
	return statements
}

// The type on its own plans and applies, and the table that uses it then
// plans in the next change.
func TestEngineApplyCreatesATypeThenATableThatUsesIt(t *testing.T) {
	const database = "apply_enum_type_then_table_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	eng := New()
	typeFile := map[string]string{"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`}
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: schema.SchemaFiles{"public": {Files: typeFile}}, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	outcomes := applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateCompleted, outcomes[0].State, outcomes[0].ErrorMessage)

	typeFile["orders.sql"] = ordersTableFile
	plan, err = eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: schema.SchemaFiles{"public": {Files: typeFile}}, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	assert.Equal(t, "orders", plan.Changes[0].TableChanges[0].Table)
	assert.Equal(t, ddl.StatementCreateTable, plan.Changes[0].TableChanges[0].Operation)
	outcomes = applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateCompleted, outcomes[0].State, outcomes[0].ErrorMessage)
	_, err = db.ExecContext(t.Context(), `INSERT INTO public.orders (id, status) VALUES (1, 'shipped')`)
	require.NoError(t, err, "the table takes the type's labels")
}

// A change declares a new enum type and a new table under the same name. The
// table's row type would take that name, so the type's create would commit
// and the table's create would then fail. The plan refuses the pair, naming
// both files, and nothing reaches the database.
func TestEnginePlanRefusesAnEnumTypeNamedLikeANewTable(t *testing.T) {
	_, err := planEnumFilesAgainst(t, "plan_enum_type_table_name_test", "", map[string]string{
		"status.sql":      `CREATE TABLE status (id bigint PRIMARY KEY);`,
		"status_type.sql": `CREATE TYPE status AS ENUM ('new', 'shipped');`,
	})
	require.Error(t, err)
	var refused *engine.PlanRefusedError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "`status` is declared as an enum type in `status_type.sql` and as a table in `status.sql`. A table's row type takes its name, so the two cannot share it. Rename one of them.", err.Error())
}

// Schema public holds an enum type `order_status`, and a change to namespace
// app declares a new `order_status` there. A table file in app that names
// `order_status` unqualified was reviewed against the public type, but the
// create runs first, so the table would bind to the new type instead. The plan
// refuses the create.
func TestEnginePlanRefusesAnEnumTypeThatShadowsAPublicType(t *testing.T) {
	const database = "plan_enum_type_shadows_public_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TYPE public.order_status AS ENUM ('new', 'shipped');
		CREATE SCHEMA app`)
	require.NoError(t, err)

	_, err = New().Plan(t.Context(), &engine.PlanRequest{
		Database: database,
		SchemaFiles: schema.SchemaFiles{"app": {Files: map[string]string{
			"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped', 'returned');`,
			"orders.sql":       `CREATE TABLE orders (id bigint PRIMARY KEY, status order_status NOT NULL);`,
		}}},
		Credentials: &engine.Credentials{DSN: dsn},
	})
	require.Error(t, err)
	var refused *engine.PlanRefusedError
	require.ErrorAs(t, err, &refused)
	assert.Equal(t, "`order_status` already names a type in schema `public`, which this namespace's files also resolve names against. Creating `app.order_status` would change which type `order_status` means in a table file. Rename the new type.", err.Error())
}

// A change creates an enum type and adds a column of it to two existing
// tables, and another session holds a lock on the table altered last. The
// lock is one a maintenance command takes, which the set does not wait out
// before its transaction the way it waits out long-lived reads and writes. The
// first table's exclusive lock is held while the second alter waits, since
// the set runs in one transaction. When the wait runs out, the transaction
// rolls back: the first table has no new column and the type does not exist,
// and the step fails as lock contention the drive retries. Once the lock is
// released, applying again completes.
func TestEngineApplyRollsBackTheFirstAlterWhenALaterTablesLockWaitRunsOut(t *testing.T) {
	const database = "apply_enum_new_type_second_table_locked_test"
	dsn, db := testutil.StartSharedPostgres(t, database)
	_, err := db.ExecContext(t.Context(), `
		CREATE TABLE public.accounts (id bigint PRIMARY KEY);
		CREATE TABLE public.customers (id bigint PRIMARY KEY)`)
	require.NoError(t, err)
	eng := New()
	plan, err := eng.Plan(t.Context(), &engine.PlanRequest{Database: database, SchemaFiles: schema.SchemaFiles{"public": {Files: map[string]string{
		"accounts.sql": `CREATE TABLE accounts (
    id bigint PRIMARY KEY,
    last_status order_status
);`,
		"customers.sql": `CREATE TABLE customers (
    id bigint PRIMARY KEY,
    last_status order_status
);`,
		"order_status.sql": `CREATE TYPE order_status AS ENUM ('new', 'shipped');`,
	}}}, Credentials: &engine.Credentials{DSN: dsn}})
	require.NoError(t, err)
	require.Len(t, plan.Changes, 1)
	require.Len(t, plan.Changes[0].TableChanges, 1)
	statements := splitStatements(t, plan.Changes[0].TableChanges[0].DDL)
	require.Len(t, statements, 3)
	assert.Equal(t, "CREATE TYPE public.order_status AS ENUM ('new', 'shipped')", statements[0])
	first, second := alteredTable(t, statements[1]), alteredTable(t, statements[2])
	require.ElementsMatch(t, []string{"accounts", "customers"}, []string{first, second})

	holder, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer utils.CloseAndLog(holder)
	tx, err := holder.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	released := false
	defer func() {
		if !released {
			_ = tx.Rollback()
		}
	}()
	_, err = tx.ExecContext(t.Context(), "LOCK TABLE public."+second+" IN SHARE UPDATE EXCLUSIVE MODE")
	require.NoError(t, err)

	done := make(chan []*engine.ProgressResult, 1)
	go func() { done <- applyPlannedSteps(t, eng, dsn, plan) }()
	require.Eventually(t, func() bool {
		var held bool
		err := db.QueryRowContext(t.Context(), `
			SELECT EXISTS (SELECT 1 FROM pg_locks l JOIN pg_class c ON c.oid = l.relation
			WHERE c.relname = $1 AND l.mode = 'AccessExclusiveLock' AND l.granted)`, first).Scan(&held)
		return err == nil && held
	}, 30*time.Second, 20*time.Millisecond, "the first table's lock is held while the second alter waits")

	var outcomes []*engine.ProgressResult
	select {
	case outcomes = <-done:
	case <-time.After(30 * time.Second):
		require.FailNow(t, "the apply did not end after its lock waits ran out")
	}
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateFailed, outcomes[0].State)
	assert.True(t, outcomes[0].Retryable, "lock contention is retried: %s", outcomes[0].ErrorMessage)
	var types, columns int
	require.NoError(t, db.QueryRowContext(t.Context(), `SELECT count(*) FROM pg_type WHERE typname = 'order_status'`).Scan(&types))
	assert.Zero(t, types, "the type's create rolled back with the alters")
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' AND column_name = 'last_status'`).Scan(&columns))
	assert.Zero(t, columns, "the first table's column add rolled back with the second's lock wait")

	require.NoError(t, tx.Rollback())
	released = true
	outcomes = applyPlannedSteps(t, eng, dsn, plan)
	require.Len(t, outcomes, 1)
	assert.Equal(t, engine.StateCompleted, outcomes[0].State, outcomes[0].ErrorMessage)
	require.NoError(t, db.QueryRowContext(t.Context(), `
		SELECT count(*) FROM information_schema.columns WHERE table_schema = 'public' AND column_name = 'last_status'`).Scan(&columns))
	assert.Equal(t, 2, columns)
}

// alteredTable returns the unqualified table an ALTER TABLE statement on the
// public schema names.
func alteredTable(t *testing.T, statement string) string {
	t.Helper()
	rest, ok := strings.CutPrefix(statement, "ALTER TABLE public.")
	require.True(t, ok, "an ALTER TABLE on the public schema: %s", statement)
	table, _, ok := strings.Cut(rest, " ")
	require.True(t, ok, statement)
	return table
}
