package commands

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/schema"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

const eventsTooLarge = "the table is 1.4 GiB with its indexes, over the 1.0 GiB limit SchemaBot sets for a change that reads or rewrites every row under a lock, not a PostgreSQL limit. Raise postgres.native_safe_table_size_limit_bytes to change a table this size, then plan again"

// eventsNotNullPlan makes events.kind NOT NULL on a table past the size limit:
// four statements, each refused for the same reason.
func eventsNotNullPlan() *apitypes.PlanResponse {
	var steps []*apitypes.TableChangeResponse
	for _, ddl := range []string{
		`ALTER TABLE "public"."events" ADD CONSTRAINT "events_kind_not_null_check" CHECK ("kind" IS NOT NULL) NOT VALID;`,
		`ALTER TABLE "public"."events" VALIDATE CONSTRAINT "events_kind_not_null_check";`,
		`ALTER TABLE "public"."events" ALTER COLUMN "kind" SET NOT NULL;`,
		`ALTER TABLE "public"."events" DROP CONSTRAINT "events_kind_not_null_check";`,
	} {
		steps = append(steps, &apitypes.TableChangeResponse{
			TableName: "events", DDL: ddl, ChangeType: "alter",
			ExecutionMode: engine.ExecutionModeBlocked, ModeReason: eventsTooLarge,
		})
	}
	plan := planWithTablesAndEngine("postgres", steps...)
	plan.DatabaseType = "postgres"
	return plan
}

// A plan the engine refuses reads the same on both surfaces: the CLI plan and
// the PR plan comment name the same table, the same count of refused
// statements, and the same reason, which ends in its fix. The CLI plan closes
// on that verdict, after its summary line, so a refused plan never ends
// reading as one that applies.
func TestBlockedPlanReadsTheSameInTheCLIAndThePRComment(t *testing.T) {
	plan := eventsNotNullPlan()

	cli := stripAnsi(captureStdout(func() { writePlanBody(plan, "", false) }))
	comment := webhooktemplates.RenderPlanComment(webhooktemplates.PlanCommentData{
		Database: "testapp", Environment: "staging", DatabaseType: "postgres",
		Changes:        []webhooktemplates.KeyspaceChangeData{refusedKeyspace("public", plan.Changes[0].TableChanges...)},
		BlockedChanges: webhooktemplates.BlockedChangesData(plan),
	})

	heading := "Cannot apply: 4 changes the engine refuses to execute"
	assert.Contains(t, cli, "⛔ "+heading+"\n  - events (4 steps): "+eventsTooLarge+"\n", cli)
	assert.Contains(t, strings.ReplaceAll(comment, "**", ""), "⛔ "+heading+"\n", comment)
	assert.Contains(t, comment, "`events` (4 steps)", comment)
	assert.Contains(t, comment, "Raise postgres.native_safe_table_size_limit_bytes", comment)

	assert.Contains(t, comment, "📋 **Plan**: **4** changes refused\n", "a refused statement is never counted as a table to alter:\n%s", comment)
	summaryAt := strings.Index(cli, "📋 Plan: 4 changes refused\n")
	verdictAt := strings.Index(cli, "⛔ "+heading)
	require.NotEqual(t, -1, summaryAt, cli)
	assert.Greater(t, verdictAt, summaryAt, "the verdict follows the summary:\n%s", cli)
	assert.Equal(t, `    - ALTER TABLE "public"."events" DROP CONSTRAINT "events_kind_not_null_check";`, lastLine(cli), "the plan ends on the refused statements:\n%s", cli)
}

// apply's preview of a refused plan ends on the same verdict, so the refusal
// that follows it repeats what the preview already showed.
func TestApplyPreviewOfABlockedPlanEndsOnTheVerdict(t *testing.T) {
	cli := stripAnsi(captureStdout(func() { writePlanBody(eventsNotNullPlan(), "", true) }))
	assert.Contains(t, cli, "⛔ Cannot apply: 4 changes the engine refuses to execute\n  - events (4 steps): ", cli)
	assert.Equal(t, `    - ALTER TABLE "public"."events" DROP CONSTRAINT "events_kind_not_null_check";`, lastLine(cli), cli)
}

// A change refused on one shard of a sharded plan names that shard on both
// surfaces.
func TestBlockedChangeOnOneShardNamesTheShardOnBothSurfaces(t *testing.T) {
	refused := &apitypes.TableChangeResponse{
		TableName: "orders", DDL: `ALTER TABLE "public"."orders" ADD COLUMN "note" text;`, ChangeType: "alter",
		ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "SchemaBot lacks a grant it needs",
	}
	runs := &apitypes.TableChangeResponse{TableName: "orders", DDL: refused.DDL, ChangeType: "alter"}
	plan := planWithTablesAndEngine("postgres", runs)
	plan.Changes[0].Namespace = "public"
	plan.Shards = []*apitypes.ShardPlanResponse{
		{Namespace: "public", Shard: "-80", Changes: []*apitypes.TableChangeResponse{runs}},
		{Namespace: "public", Shard: "80-", Changes: []*apitypes.TableChangeResponse{refused}},
	}

	cli := stripAnsi(captureStdout(func() { writePlanBody(plan, "", false) }))
	comment := webhooktemplates.RenderPlanComment(webhooktemplates.PlanCommentData{
		Database: "testapp", Environment: "staging", DatabaseType: "postgres",
		Changes:        []webhooktemplates.KeyspaceChangeData{{Keyspace: "public", Statements: []string{refused.DDL}}},
		BlockedChanges: webhooktemplates.BlockedChangesData(plan),
	})

	assert.Contains(t, cli, "⛔ Cannot apply: 1 change the engine refuses to execute\n  - orders (shard 80-): SchemaBot lacks a grant it needs\n", cli)
	assert.Contains(t, comment, "`orders` (shard `80-`)", comment)
	assert.Contains(t, cli, "📋 Plan: 1 change refused\n", "a statement one shard refuses is counted as refused, even where another shard's copy was rendered:\n%s", cli)
}

// refusedKeyspace is the PR comment's view of a namespace whose statements
// are changes, each marked refused when its engine refuses it.
func refusedKeyspace(namespace string, changes ...*apitypes.TableChangeResponse) webhooktemplates.KeyspaceChangeData {
	ks := webhooktemplates.KeyspaceChangeData{Keyspace: namespace, Refused: map[string]bool{}}
	for _, c := range changes {
		ks.Statements = append(ks.Statements, c.DDL)
		if c.EngineBlocked() {
			ks.Refused[c.DDL] = true
		}
	}
	return ks
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return lines[len(lines)-1]
}

// refusedFileReason is the blocked reason of a schema file the engine could
// not plan as written: its file, then what to change.
const refusedFileReason = "public/accounts.sql: unsupported schema change: run ALTER SEQUENCE public.accounts_id_seq AS bigint on the target first"

// refusedFilePlan is a plan where accounts.sql is refused as written and, when
// withOther is set, posts gains a column.
func refusedFilePlan(withOther bool) *apitypes.PlanResponse {
	tables := []*apitypes.TableChangeResponse{{TableName: "accounts", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: refusedFileReason}}
	if withOther {
		tables = append([]*apitypes.TableChangeResponse{{TableName: "posts", DDL: "ALTER TABLE public.posts ADD COLUMN title text", ChangeType: "alter"}}, tables...)
	}
	plan := planWithTablesAndEngine("postgres", tables...)
	plan.DatabaseType = "postgres"
	return plan
}

// A schema file the engine could not plan as written is listed under Cannot
// apply with the other refusals, and the rest of the plan still shows. It runs
// no statement, so the plan shows none for it, but its summary counts it as a
// refused change, as Cannot apply does. A plan made only of such files is not
// "no changes", and it has no summary.
func TestCLIPlanListsARefusedSchemaFileUnderCannotApply(t *testing.T) {
	mixed := stripAnsi(captureStdout(func() { writePlanBody(refusedFilePlan(true), "", false) }))
	assert.Contains(t, mixed, "ALTER TABLE public.posts\n           ADD COLUMN title text", mixed)
	assert.Contains(t, mixed, "⛔ Cannot apply: 1 change the engine refuses to execute\n  - accounts: "+refusedFileReason+"\n", mixed)
	assert.Contains(t, mixed, "📋 Plan: 1 table to alter, 1 change refused\n", mixed)
	assert.NotContains(t, mixed, "DDL statement", "the refused file is not counted as a statement")

	only := stripAnsi(captureStdout(func() { writePlanBody(refusedFilePlan(false), "", false) }))
	assert.Contains(t, only, "⛔ Cannot apply: 1 change the engine refuses to execute\n  - accounts: "+refusedFileReason+"\n", only)
	assert.NotContains(t, only, "No schema changes detected", "a refused file is not a plan with nothing to do")
	assert.NotContains(t, only, "📋 Plan:", "there is no statement to count")
	require.Error(t, planRefusalExit(map[string]*apitypes.PlanResponse{"staging": refusedFilePlan(false)}), "the plan exits as refused")
}

// A plan alters posts, refuses a statement on orders, and refuses
// accounts.sql as written, which carries no statement. Cannot apply counts
// both refusals, and the summary on each surface counts the same two, so the
// summary never reads as if the refused file were not there.
func TestPlanSummaryCountsARefusedFileAsCannotApplyDoes(t *testing.T) {
	tables := []*apitypes.TableChangeResponse{
		{TableName: "posts", DDL: "ALTER TABLE public.posts ADD COLUMN title text", ChangeType: "alter"},
		{TableName: "orders", DDL: "ALTER TABLE public.orders ADD COLUMN ext_id uuid DEFAULT gen_random_uuid()", ChangeType: "alter", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: "the default is volatile"},
		{TableName: "accounts", ExecutionMode: engine.ExecutionModeBlocked, ModeReason: refusedFileReason},
	}
	plan := planWithTablesAndEngine("postgres", tables...)
	plan.DatabaseType = "postgres"

	cli := stripAnsi(captureStdout(func() { writePlanBody(plan, "", false) }))
	comment := webhooktemplates.RenderPlanComment(webhooktemplates.PlanCommentData{
		Database: "testapp", Environment: "staging", DatabaseType: "postgres",
		Changes:        []webhooktemplates.KeyspaceChangeData{refusedKeyspace("public", tables[0], tables[1])},
		BlockedChanges: webhooktemplates.BlockedChangesData(plan),
	})

	assert.Contains(t, cli, "📋 Plan: 1 table to alter, 2 changes refused\n", cli)
	assert.Contains(t, cli, "⛔ Cannot apply: 2 changes the engine refuses to execute\n", cli)
	assert.Contains(t, comment, "📋 **Plan**: **1** table to alter, **2** changes refused\n", comment)
	assert.Contains(t, comment, "⛔ **Cannot apply**: 2 changes the engine refuses to execute\n", comment)
}

// Two rollout groups run the same ALTER on `orders`, and only the second
// group's engine refuses it. The rollout summary counts it as refused in
// either group order, as the PR comment does.
func TestRolloutSummaryCountsAStatementOneGroupRefusesAsRefused(t *testing.T) {
	runs := templates.DDLChange{ChangeType: "ALTER", Namespace: "public", TableName: "orders", DDL: `ALTER TABLE "public"."orders" ADD COLUMN "note" text`}
	refused := runs
	refused.Refused = true
	for _, order := range [][]templates.DDLChange{{runs, refused}, {refused, runs}} {
		groups := []planWork{{allChanges: []templates.DDLChange{order[0]}}, {allChanges: []templates.DDLChange{order[1]}}}
		combined := combinePlanWork(groups)
		require.Len(t, combined.changes, 1)
		assert.True(t, combined.changes[0].Refused)
		out := stripAnsi(captureStdout(func() { templates.WritePlanSummary(combined.changes) }))
		assert.Equal(t, "📋 Plan: 1 change refused\n\n", out)
	}
}

// Two rollout groups both refuse the schema file public/accounts.sql, and
// the second also refuses archive/ledgers.sql, so its Cannot apply names the
// first table public.accounts. The rollout summary still counts the file
// once, two refused files in all, since a table is keyed by its own name.
func TestRolloutSummaryCountsARefusedFileOnceAcrossGroups(t *testing.T) {
	refusedFile := func(name string) *apitypes.TableChangeResponse {
		return &apitypes.TableChangeResponse{TableName: name, ExecutionMode: engine.ExecutionModeBlocked, ModeReason: refusedFileReason}
	}
	onlyAccounts := &apitypes.PlanResponse{Engine: "postgres", Changes: []*apitypes.SchemaChangeResponse{
		{Namespace: "public", TableChanges: []*apitypes.TableChangeResponse{refusedFile("accounts")}},
	}}
	accountsAndLedgers := &apitypes.PlanResponse{Engine: "postgres", Changes: []*apitypes.SchemaChangeResponse{
		{Namespace: "public", TableChanges: []*apitypes.TableChangeResponse{refusedFile("accounts")}},
		{Namespace: "archive", TableChanges: []*apitypes.TableChangeResponse{refusedFile("ledgers")}},
	}}
	require.Equal(t, "public.accounts", accountsAndLedgers.BlockedChanges()[0].Table, "the second group qualifies the table it shows")

	combined := combinePlanWork([]planWork{collectPlanWork(onlyAccounts), collectPlanWork(accountsAndLedgers)})

	assert.Equal(t, 2, combined.withoutStatement)
}

// Each change the CLI summarizes carries the dialect of the plan's database,
// so the summary parses a change for a set of new objects only on PostgreSQL.
func TestCollectPlanWorkCarriesThePlanDialect(t *testing.T) {
	for databaseType, want := range map[string]schema.Dialect{
		"mysql":    schema.DialectMySQL,
		"vitess":   schema.DialectMySQL,
		"postgres": schema.DialectPostgres,
	} {
		result := &apitypes.PlanResponse{DatabaseType: databaseType, Changes: []*apitypes.SchemaChangeResponse{
			{Namespace: "shop", TableChanges: []*apitypes.TableChangeResponse{
				{TableName: "orders", ChangeType: "CREATE", DDL: "CREATE TABLE orders (id bigint)"},
			}},
		}}
		work := collectPlanWork(result)
		require.Len(t, work.allChanges, 1, databaseType)
		assert.Equal(t, want, work.allChanges[0].Dialect, databaseType)
	}
}
