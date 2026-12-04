package postgres

import (
	"testing"

	pgplan "github.com/block/pg-sprite/pkg/plan"
	"github.com/block/pg-sprite/pkg/planner"
	"github.com/block/pg-sprite/pkg/router"
	pgstatement "github.com/block/pg-sprite/pkg/statement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/ui"
)

const auditTrigger = `"orders_audit" ON "public"."orders" (function "public"."audit_orders"() line 3)`

// existingTableReport is a plan for the existing table orders whose single
// executable statement carries decisions.
func existingTableReport(sql string, decisions ...planner.Decision) pgplan.Report {
	exists := true
	report := pgplan.NewReport(pgplan.SourceDiff)
	report.Table = "orders"
	report.TableExists = &exists
	report.Statements = []pgplan.Statement{{
		SQL:         sql,
		Route:       planner.RouteNative,
		Backend:     router.BackendNative,
		Disposition: router.DispositionExecute,
		ExecSQL:     []string{sql},
		Decisions:   decisions,
	}}
	return report
}

func planOrders(t *testing.T, report pgplan.Report) engine.TableChange {
	t.Helper()
	parser, err := ddl.ParserForDialect(schema.DialectPostgres)
	require.NoError(t, err)
	changes, _, _, err := tableChanges(report, parser, nil)
	require.NoError(t, err)
	require.Len(t, changes, 1)
	return changes[0]
}

// A column type change that a trigger function reads as NEW.column runs in
// PostgreSQL, and the trigger then fails on every row it fires on. The plan
// marks the change unsafe and names the trigger and the fix.
func TestTableChangesMarksAChangeATriggerReadsUnsafe(t *testing.T) {
	change := planOrders(t, existingTableReport("ALTER TABLE public.orders ALTER COLUMN total TYPE bigint",
		planner.Decision{TriggerReads: []string{auditTrigger}}))

	assert.True(t, change.IsUnsafe)
	assert.Equal(t, `statement changes a column of table "orders" that trigger `+auditTrigger+` reads as NEW or OLD: PostgreSQL records no dependency for that read, so the change runs and the trigger then fails on every row it fires on. Change the trigger function first`, change.UnsafeReason)
	assert.Len(t, ui.LintReasons(change.UnsafeReason), 1, "the reason renders as one finding")
}

// A column drop on a table a subscription writes stops that subscription at
// the publisher's next change. The plan marks it unsafe with one finding for
// the dropped values and one for the subscription, which says to drop the
// column on the publisher first.
func TestTableChangesAddsAStoppedSubscriptionToADropsReason(t *testing.T) {
	report := existingTableReport("ALTER TABLE public.orders DROP COLUMN note",
		planner.Decision{Kind: pgstatement.OpDropColumn, StopsSubscriptions: []string{`"orders_sub"`}},
		planner.Decision{Kind: pgstatement.OpDropColumn, StopsSubscriptions: []string{`"orders_sub"`}})
	report.Statements[0].Destructive = true

	change := planOrders(t, report)

	assert.True(t, change.IsUnsafe)
	reasons := ui.LintReasons(change.UnsafeReason)
	require.Len(t, reasons, 2)
	assert.Equal(t, `statement removes live structure from table "orders"`, reasons[0])
	assert.Equal(t, `statement leaves table "orders" unable to take a change that subscription "orders_sub" still receives from the publisher: replication stops at that change and retries it in a loop, and the publisher keeps WAL until it catches up. Drop the column on the publisher first, or take it out of the publication, then run the change here`, reasons[1])
}

// Which side changes first depends on the operation: a wider type can go on
// the subscriber first, while an added NOT NULL column needs a DEFAULT
// rather than the publisher going first. Each operation's step is its own
// finding, and a step that joins two clauses stays one finding.
func TestStatementRiskReasonsGiveEachOperationsStepForAStoppedSubscription(t *testing.T) {
	reasons := statementRiskReasons(pgplan.Statement{Decisions: []planner.Decision{
		{Kind: pgstatement.OpAlterColumnType, StopsSubscriptions: []string{`"orders_sub"`}},
		{Kind: pgstatement.OpAddColumn, StopsSubscriptions: []string{`"orders_sub"`, `"audit_sub"`}},
	}}, "orders")

	require.Len(t, reasons, 2)
	assert.Equal(t, `statement leaves table "orders" unable to take a change that subscription "orders_sub" still receives from the publisher: replication stops at that change and retries it in a loop, and the publisher keeps WAL until it catches up. Run the change here first only if the new type accepts every value the publisher sends, as a wider type does, otherwise change the type on the publisher first, so it sends only values the new type accepts`, reasons[0])
	assert.Equal(t, `statement leaves table "orders" unable to take a change that subscriptions "orders_sub", "audit_sub" still receive from the publisher: replication stops at that change and retries it in a loop, and the publisher keeps WAL until it catches up. Give the column a DEFAULT, or add it without NOT NULL and set NOT NULL once the publisher sends it`, reasons[1])
	for _, reason := range reasons {
		assert.Len(t, ui.LintReasons(reason), 1, "each step renders as one finding")
	}
}

// A planner-rendered name that holds the finding separator does not split
// the finding.
func TestStatementRiskReasonsNeutralizeTheFindingSeparator(t *testing.T) {
	reasons := statementRiskReasons(pgplan.Statement{Decisions: []planner.Decision{
		{TriggerReads: []string{`"a; b" ON "public"."orders" (function "public"."f"() line 1)`, auditTrigger}},
	}}, "orders")

	require.Len(t, reasons, 1)
	assert.Contains(t, reasons[0], `triggers "a, b" ON "public"."orders" (function "public"."f"() line 1), `+auditTrigger+` read as NEW or OLD`)
	assert.Len(t, ui.LintReasons(reasons[0]), 1)
}

// A change no trigger reads and no subscription receives keeps its plain
// verdict.
func TestTableChangesLeavesAChangeWithoutOutsideRisksSafe(t *testing.T) {
	change := planOrders(t, existingTableReport("ALTER TABLE public.orders ADD COLUMN note text",
		planner.Decision{ReplicatingPublications: []string{`"orders_pub"`}}))

	assert.False(t, change.IsUnsafe)
	assert.Empty(t, change.UnsafeReason)
}

// Findings whose safety depends on something the plan cannot see are
// warnings for the reviewer, one of each kind for the table, naming every
// object the planner reported once and the planner's next step.
func TestPlannerWarningsNameWhatTheReviewerMustCheck(t *testing.T) {
	report := existingTableReport("ALTER TABLE public.orders ADD COLUMN note text",
		planner.Decision{
			Kind:                    pgstatement.OpAddColumn,
			UncheckedTriggers:       []string{`"orders_sync" ON "public"."orders" (function "public"."sync"() language plpython3u)`},
			MayStallSubscriptions:   []string{`"orders_sub"`},
			ReplicatingPublications: []string{`"orders_pub"`},
			ReplicationSlots:        []string{`"cdc"`, `"replica"`},
		},
		planner.Decision{Kind: pgstatement.OpAddColumn, ReplicatingPublications: []string{`"orders_pub"`}})

	assert.Equal(t, []engine.LintViolation{
		{
			Table: "orders", Linter: linterUncheckedTrigger, Severity: "warning",
			Message: `SchemaBot cannot check whether trigger "orders_sync" ON "public"."orders" (function "public"."sync"() language plpython3u) on table "orders" reads the changed column. Read the trigger function before applying`,
		},
		{
			Table: "orders", Linter: linterSubscriptionMayStall, Severity: "warning",
			Message: `Subscription "orders_sub" writes table "orders", and the new rule can reject a row the publisher sends later, which stops replication at that row. Add the same rule on the publisher first, so it never sends a row that breaks it`,
		},
		{
			Table: "orders", Linter: linterReplicatingPublication, Severity: "warning",
			Message: `Publication "orders_pub" sends this change to logical replication, read by slots "cdc", "replica". A subscriber that does not have the new column or table stops at the first change that carries it. Add the column on each subscriber first, then run the change here`,
		},
	}, plannerWarnings(report, "orders"))
}

// A created table reaches a subscriber only after its subscription is
// refreshed, so its publication warning gives that order instead of the
// added column's.
func TestPlannerWarningsGiveACreatedTablesOrderOfWork(t *testing.T) {
	report := existingTableReport("CREATE TABLE public.orders (id bigint PRIMARY KEY)",
		planner.Decision{Kind: pgstatement.OpCreateTable, ReplicatingPublications: []string{`"all_tables"`}, ReplicationSlots: []string{`"cdc"`}})

	assert.Equal(t, []engine.LintViolation{{
		Table: "orders", Linter: linterReplicatingPublication, Severity: "warning",
		Message: `Publication "all_tables" sends this change to logical replication, read by slot "cdc". A subscriber that does not have the new column or table stops at the first change that carries it. Create the table on each subscriber first, run the change here, then run ALTER SUBSCRIPTION ... REFRESH PUBLICATION on each subscriber`,
	}}, plannerWarnings(report, "orders"))
}

// A plan with no outside findings raises no warnings.
func TestPlannerWarningsEmptyWithoutFindings(t *testing.T) {
	assert.Empty(t, plannerWarnings(existingTableReport("ALTER TABLE public.orders ADD COLUMN note text", planner.Decision{}), "orders"))
}
