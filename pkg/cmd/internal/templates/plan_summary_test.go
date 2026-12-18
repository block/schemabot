package templates

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	"github.com/charmbracelet/x/ansi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

func TestDDLSummaryParts_DeduplicatesTableChanges(t *testing.T) {
	changes := []DDLChange{
		{ChangeType: "ALTER", TableName: "users", DDL: "ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY(`id`, `tenant_id`)"},
		{ChangeType: "ALTER", TableName: "orders", DDL: "ALTER TABLE `orders` ADD CONSTRAINT `fk_orders_user` FOREIGN KEY (`user_id`) REFERENCES `users`(`id`)"},
		{ChangeType: "ALTER", TableName: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `notes` text"},
	}
	require.Equal(t, []string{"2 tables to alter"}, ddlSummaryParts(changes, 0))
}

// A change without a table name cannot be judged a duplicate of anything, so
// it is counted on its own rather than merged with every other nameless
// change. A named table alongside them still dedupes as usual.
func TestDDLSummaryParts_CountsNamelessChangesWithoutMerging(t *testing.T) {
	changes := []DDLChange{
		{ChangeType: "ALTER"},
		{ChangeType: "ALTER"},
		{ChangeType: "ALTER", TableName: "orders"},
		{ChangeType: "ALTER", TableName: "orders"},
	}
	require.Equal(t, []string{"3 tables to alter"}, ddlSummaryParts(changes, 0))
}

func TestPlanSummarySurfacesShareCounts(t *testing.T) {
	cliChanges := []DDLChange{
		{ChangeType: "CHANGE_TYPE_CREATE", TableName: "users"},
		{ChangeType: "CHANGE_TYPE_ALTER", TableName: "users"},
		{ChangeType: "ALTER", TableName: "users"},
		{ChangeType: "ALTER", TableName: "orders"},
		{ChangeType: "CREATE_INDEX", TableName: "orders"},
	}
	commentData := webhooktemplates.PlanCommentData{
		DatabaseType: "mysql",
		IsMySQL:      true,
		Changes: []webhooktemplates.KeyspaceChangeData{{Keyspace: "app", Statements: []string{
			"CREATE TABLE users (id INT)",
			"ALTER TABLE users ADD COLUMN name TEXT",
			"ALTER TABLE users ADD COLUMN email TEXT",
			"ALTER TABLE orders ADD COLUMN state TEXT",
			"CREATE INDEX orders_state ON orders (state)",
		}}},
	}

	assert.Equal(t, []string{"1 table to create", "2 tables to alter", "1 index to create"}, ddlSummaryParts(cliChanges, 0))
	assert.Equal(t, "1 create, 2 alters, 1 index create", webhooktemplates.SummarizeChanges(commentData))
}

// A CREATE INDEX on a table no other statement touches is one index to
// create on both surfaces, not a table to alter, and a PostgreSQL DROP INDEX
// is one index to drop on both even though only the CLI's change record
// carries the table the engine resolved for it.
func TestPlanSummarySurfacesShareIndexCounts(t *testing.T) {
	cliChanges := []DDLChange{
		{ChangeType: "CHANGE_TYPE_ALTER", TableName: "orders"},
		{ChangeType: "CHANGE_TYPE_CREATE_INDEX", TableName: "events"},
		{ChangeType: "CHANGE_TYPE_DROP_INDEX", TableName: "orders"},
	}
	commentData := webhooktemplates.PlanCommentData{
		DatabaseType: "postgres",
		Changes: []webhooktemplates.KeyspaceChangeData{{Keyspace: "app", Statements: []string{
			"ALTER TABLE orders ADD COLUMN state text",
			"CREATE INDEX CONCURRENTLY events_at_idx ON events (occurred_at)",
			"DROP INDEX CONCURRENTLY orders_legacy_idx",
		}}},
	}

	assert.Equal(t, []string{"1 table to alter", "1 index to create", "1 index to drop"}, ddlSummaryParts(cliChanges, 0))
	assert.Equal(t, "1 alter, 1 index create, 1 index drop", webhooktemplates.SummarizeChanges(commentData))
}

// A CREATE INDEX planned as its own step on a table the same plan creates is
// one table to create and one index to create on both surfaces: the index is
// its own apply task, and the table is never also counted as a table to alter.
func TestPlanSummarySurfacesCountIndexOnNewTableAsIndexWork(t *testing.T) {
	cliChanges := []DDLChange{
		{ChangeType: "CHANGE_TYPE_CREATE", TableName: "widgets"},
		{ChangeType: "CHANGE_TYPE_CREATE_INDEX", TableName: "widgets"},
	}
	commentData := webhooktemplates.PlanCommentData{
		DatabaseType: "postgres",
		Changes: []webhooktemplates.KeyspaceChangeData{{Keyspace: "app", Statements: []string{
			"CREATE TABLE widgets (id bigint PRIMARY KEY, sku text)",
			"CREATE INDEX CONCURRENTLY widgets_sku_idx ON widgets (sku)",
		}}},
	}

	assert.Equal(t, []string{"1 table to create", "1 index to create"}, ddlSummaryParts(cliChanges, 0))
	assert.Equal(t, "1 create, 1 index create", webhooktemplates.SummarizeChanges(commentData))
}

// The CLI plan summary counts every statement the plan will run, matching the
// PR comment: index work is named in its own clauses, statements outside every
// bucket are named in a mixed plan, and a plan made only of them reports its
// raw total, so a type-only plan never prints a blank summary.
func TestWritePlanSummary_CountsEveryStatement(t *testing.T) {
	tests := []struct {
		name    string
		changes []DDLChange
		want    string
	}{
		{
			name: "table changes only",
			changes: []DDLChange{
				{ChangeType: "create", TableName: "a"},
				{ChangeType: "alter", TableName: "b"},
				{ChangeType: "alter", TableName: "c"},
				{ChangeType: "drop", TableName: "d"},
			},
			want: "📋 Plan: 1 table to create, 2 tables to alter, 1 table to drop\n\n",
		},
		{
			name: "mixed table and other statements",
			changes: []DDLChange{
				{ChangeType: "alter", TableName: "orders"},
				{ChangeType: "create_index", TableName: "orders"},
				{ChangeType: "create_index", TableName: "events"},
				{ChangeType: "other", TableName: "order_state"},
			},
			want: "📋 Plan: 1 table to alter, 2 indexes to create, 1 other DDL statement\n\n",
		},
		{
			name: "index work only is named as index work",
			changes: []DDLChange{
				{ChangeType: "drop_index", TableName: "orders"},
			},
			want: "📋 Plan: 1 index to drop\n\n",
		},
		{
			name: "only unbucketed statements report the raw total",
			changes: []DDLChange{
				{ChangeType: "other", TableName: "order_state"},
			},
			want: "📋 Plan: 1 DDL statement\n\n",
		},
		{
			name: "no changes prints only the separator",
			want: "\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			out := captureStdout(t, func() { WritePlanSummary(tt.changes) })
			assert.Equal(t, tt.want, out)
		})
	}
}

// The vschema variant shares the DDL clauses with WritePlanSummary and appends
// the vschema count, so a per-shard index drop plus a vschema update names both.
func TestWritePlanSummaryWithVSchema_CountsEveryStatement(t *testing.T) {
	out := captureStdout(t, func() {
		WritePlanSummaryWithVSchema(
			[]DDLChange{{ChangeType: "drop_index", TableName: "orders"}},
			[]VSchemaChange{{Keyspace: "orders"}},
		)
	})
	assert.Equal(t, "📋 Plan: 1 index to drop, 1 VSchema change\n\n", out)
}

// A terminal does not render markdown, so the VSchema-aware summary writer
// prints the same plain summary line as WritePlanSummary for the same DDL.
func TestWritePlanSummaryWithVSchema_MatchesThePlainSummaryLine(t *testing.T) {
	changes := []DDLChange{{ChangeType: "CREATE", TableName: "orders"}, {ChangeType: "ALTER", TableName: "users"}}
	plain := captureStdout(t, func() { WritePlanSummary(changes) })
	withVSchema := captureStdout(t, func() { WritePlanSummaryWithVSchema(changes, nil) })
	assert.Equal(t, "📋 Plan: 1 table to create, 1 table to alter\n\n", plain)
	assert.Equal(t, plain, withVSchema)
}

// Six keyspaces add the same table and the engine finalizes each. The finalize
// is part of the DDL's work, so they fold like any keyspaces with identical
// DDL. Keyspaces whose only work is a finalize fold the same way.
func TestWriteNamespaceChangesCollapsesFinalizedKeyspacesWithTheSameDDL(t *testing.T) {
	changes := []DDLChange{{ChangeType: "create", TableName: "refunds", DDL: "CREATE TABLE `refunds` (`id` bigint NOT NULL, PRIMARY KEY (`id`))"}}
	var withDDL, finalizeOnly []NamespaceChange
	for _, ks := range []string{"payments_001", "payments_002", "payments_003", "payments_004", "payments_005", "payments_006"} {
		withDDL = append(withDDL, NamespaceChange{Namespace: ks, Changes: changes, Finalize: true})
		finalizeOnly = append(finalizeOnly, NamespaceChange{Namespace: ks, Finalize: true})
	}

	collapsed := ansi.Strip(captureStdout(t, func() { WriteNamespaceChanges(withDDL, false, "payments", schema.DialectMySQL) }))
	assert.Contains(t, collapsed, "── 6 keyspaces ──", "%s", collapsed)
	assert.Equal(t, 1, strings.Count(collapsed, "+ refunds"), "%s", collapsed)
	assert.NotContains(t, collapsed, "Finalized by the engine")

	listed := ansi.Strip(captureStdout(t, func() { WriteNamespaceChanges(finalizeOnly, false, "payments", schema.DialectMySQL) }))
	assert.Contains(t, listed, "── 6 keyspaces ──", "%s", listed)
	assert.Equal(t, 1, strings.Count(listed, "~ Finalized by the engine once every shard's DDL has landed"), "%s", listed)
}

// A PostgreSQL set of new objects is one change stored under its first table,
// and the summary names each type and each table it creates.
func TestDDLSummaryParts_CountsEachObjectOfANewObjectSet(t *testing.T) {
	changes := []DDLChange{
		{ChangeType: "CREATE", Namespace: "public", TableName: "orders", DDL: "CREATE TYPE order_status AS ENUM ('new'); " +
			"CREATE TABLE orders (id bigint, status order_status); CREATE INDEX orders_status_idx ON orders (status); " +
			"CREATE TABLE refunds (id bigint, status order_status)"},
		{ChangeType: "CREATE", Namespace: "public", TableName: "notes", DDL: "CREATE TABLE notes (id bigint)"},
	}
	require.Equal(t, []string{"3 tables to create", "1 type to create"}, ddlSummaryParts(changes, 0))
}

// Only a PostgreSQL plan holds a set of new objects, so the summary reads a
// change it knows runs on the MySQL family as one table without parsing it.
// A change whose dialect is unknown is parsed, as before.
func TestDDLSummaryParts_ParsesForASetOnlyWhenTheChangeCanHoldOne(t *testing.T) {
	const set = "CREATE TYPE order_status AS ENUM ('new'); " +
		"CREATE TABLE orders (id bigint, status order_status); CREATE TABLE refunds (id bigint)"
	for dialect, want := range map[schema.Dialect][]string{
		schema.DialectMySQL:    {"1 table to create"},
		schema.DialectPostgres: {"2 tables to create", "1 type to create"},
		"":                     {"2 tables to create", "1 type to create"},
	} {
		changes := []DDLChange{{ChangeType: "CREATE", Namespace: "public", TableName: "orders", DDL: set, Dialect: dialect}}
		assert.Equal(t, want, ddlSummaryParts(changes, 0), "dialect %q", dialect)
	}
}

// A PostgreSQL set of new objects, stored as one create under its first
// table, counts each type and each table it creates on both surfaces (UX-6):
// the CLI reads the set from the change record, and the PR comment from the
// statement it shows.
func TestPlanSummarySurfacesCountASetOfNewObjects(t *testing.T) {
	const set = `CREATE TYPE app.order_status AS ENUM ('pending', 'paid');
CREATE TABLE app.orders (id bigint PRIMARY KEY, status app.order_status NOT NULL);
CREATE INDEX orders_status_idx ON app.orders (status);
CREATE TABLE app.refunds (id bigint PRIMARY KEY, status app.order_status NOT NULL);`
	cliChanges := []DDLChange{{ChangeType: "CHANGE_TYPE_CREATE", Namespace: "app", TableName: "orders", DDL: set}}
	commentData := webhooktemplates.PlanCommentData{
		DatabaseType: "postgres",
		Changes:      []webhooktemplates.KeyspaceChangeData{{Keyspace: "app", Statements: []string{set}}},
	}

	assert.Equal(t, []string{"2 tables to create", "1 type to create"}, ddlSummaryParts(cliChanges, 0))
	assert.Contains(t, webhooktemplates.RenderPlanComment(commentData), "**2** tables to create, **1** type to create")
}

// A PostgreSQL set that also adds columns of its new type to existing tables
// counts each table it alters on both surfaces (UX-6). A set that creates no
// table is stored under its first altered table as an alter, and the CLI
// reads it as a set all the same.
func TestPlanSummarySurfacesCountTheTablesASetAlters(t *testing.T) {
	for name, tc := range map[string]struct {
		changeType string
		table      string
		set        string
		want       []string
		wantPR     string
	}{
		"a type and an existing table": {
			changeType: "CHANGE_TYPE_ALTER",
			table:      "orders",
			set: `CREATE TYPE app.order_status AS ENUM ('pending', 'paid');
ALTER TABLE app.orders ADD COLUMN status app.order_status;`,
			want:   []string{"1 table to alter", "1 type to create"},
			wantPR: "**1** table to alter, **1** type to create",
		},
		"a type, a new table and an existing table": {
			changeType: "CHANGE_TYPE_CREATE",
			table:      "refunds",
			set: `CREATE TYPE app.order_status AS ENUM ('pending', 'paid');
CREATE TABLE app.refunds (id bigint PRIMARY KEY, status app.order_status NOT NULL);
ALTER TABLE app.orders ADD COLUMN status app.order_status;`,
			want:   []string{"1 table to create", "1 table to alter", "1 type to create"},
			wantPR: "**1** table to create, **1** table to alter, **1** type to create",
		},
	} {
		t.Run(name, func(t *testing.T) {
			cliChanges := []DDLChange{{ChangeType: tc.changeType, Namespace: "app", TableName: tc.table, DDL: tc.set}}
			commentData := webhooktemplates.PlanCommentData{
				DatabaseType: "postgres",
				Changes:      []webhooktemplates.KeyspaceChangeData{{Keyspace: "app", Statements: []string{tc.set}}},
			}

			assert.Equal(t, tc.want, ddlSummaryParts(cliChanges, 0))
			assert.Contains(t, webhooktemplates.RenderPlanComment(commentData), tc.wantPR)
		})
	}
}

// schemaFileAttack is text a schema file can carry into a plan: it plants a
// hyperlink, clears the screen, returns to the start of the line, opens a
// control sequence with a C1 rune and reverses the text after it.
// schemaFileAttackCleaned is what is left of it once the control runes are
// removed.
const (
	schemaFileAttack        = "\x1b]8;;evil\x07\x1b[2J\r\u009b\u202e"
	schemaFileAttackCleaned = "]8;;evil[2J"
)

// sgrPattern matches the color codes the CLI writes itself.
var sgrPattern = regexp.MustCompile("\x1b\\[[0-9;]*m")

// A plan's table names, DDL, lint findings and errors come from the schema
// files, which whoever opened the PR wrote, not the operator running plan.
// None of them reach the operator's terminal with their control runes: the
// only escapes left in the plan are the CLI's own colors around the DDL.
func TestPlanOutputDropsTerminalEscapesFromSchemaFiles(t *testing.T) {
	cases := map[string]struct {
		render  func()
		want    string
		colored bool
	}{
		"a table name": {
			render: func() {
				WriteSQLChanges([]DDLChange{{ChangeType: "CREATE", TableName: "orders" + schemaFileAttack, DDL: "CREATE TABLE `orders` (`id` bigint)"}}, schema.DialectMySQL)
			},
			want: "orders" + schemaFileAttackCleaned + "\n",
		},
		"a statement": {
			render: func() {
				WriteSQLChanges([]DDLChange{{ChangeType: "CREATE", TableName: "orders", DDL: "CREATE TABLE `orders` (`id` bigint COMMENT 'x" + schemaFileAttack + "')"}}, schema.DialectMySQL)
			},
			// The MySQL formatter writes the carriage return back as the
			// escape `\r`, which the terminal shows as text.
			want:    "x" + schemaFileAttackCleaned + `\r'`,
			colored: true,
		},
		// The formatters decode some of a literal's escapes, so text that is
		// clean in the schema file becomes a control rune once formatted.
		"a PostgreSQL escape string literal": {
			render: func() {
				WriteSQLChanges([]DDLChange{{ChangeType: "ALTER", TableName: "orders", DDL: `ALTER TABLE orders ADD COLUMN note text DEFAULT E'a\x1b[2Jb'`}}, schema.DialectPostgres)
			},
			want:    "[2Jb",
			colored: true,
		},
		"a MySQL backslash escape": {
			render: func() {
				WriteSQLChanges([]DDLChange{{ChangeType: "ALTER", TableName: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `note` varchar(8) DEFAULT 'a\\bb'"}}, schema.DialectMySQL)
			},
			want:    "'ab'",
			colored: true,
		},
		"a progress table and statement": {
			render: func() {
				fmt.Print(FormatTableProgress(TableProgress{TableName: "orders" + schemaFileAttack, ChangeType: "alter", DDL: `ALTER TABLE orders ADD COLUMN note text DEFAULT E'a\x1b[2Jb'`, Dialect: schema.DialectPostgres, Status: state.Apply.Running}))
			},
			want: "orders" + schemaFileAttackCleaned,
		},
		"a rollback table and statement": {
			render: func() {
				WriteRollbackPlan(&apitypes.PlanResponse{Database: "shop", DatabaseType: "postgres", Environment: "staging", Changes: []*apitypes.SchemaChangeResponse{{Namespace: "public", TableChanges: []*apitypes.TableChangeResponse{
					{TableName: "orders" + schemaFileAttack, ChangeType: "alter", DDL: `ALTER TABLE orders ADD COLUMN note text DEFAULT E'a\x1b[2Jb'`},
				}}}}, "apply-example-85")
			},
			want:    "orders" + schemaFileAttackCleaned + " (alter):",
			colored: true,
		},
		"a lint finding's table": {
			render: func() {
				WriteLintViolations([]apitypes.LintViolationResponse{{Table: "orders" + schemaFileAttack, Message: "has no primary key"}}, presentation.NamespaceScope{})
			},
			want: "  • orders" + schemaFileAttackCleaned + ": has no primary key\n",
		},
		"a lint finding's message": {
			render: func() {
				WriteLintViolations([]apitypes.LintViolationResponse{{Table: "orders", Message: "column \"x" + schemaFileAttack + "\" is unused"}}, presentation.NamespaceScope{})
			},
			want: "  • orders: column \"x" + schemaFileAttackCleaned + "\" is unused\n",
		},
		"a plan error": {
			render: func() {
				WriteErrors([]string{"syntax error near 'x" + schemaFileAttack + "'"})
			},
			want: "  • syntax error near 'x" + schemaFileAttackCleaned + "'\n",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			setColors(t, true)
			output := captureStdout(t, tc.render)

			assert.Contains(t, output, tc.want)
			plain := sgrPattern.ReplaceAllString(output, "")
			for _, control := range []string{"\x1b", "\x07", "\r", "\u009b", "\u202e"} {
				assert.NotContains(t, plain, control)
			}
			if tc.colored {
				assert.Regexp(t, sgrPattern, output, "the DDL is colored after it is cleaned, so its colors are not removed with the escapes")
			}
		})
	}
}
