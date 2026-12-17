package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/ui"
)

// setColors pins the interactive-terminal color detection for the test, so
// assertions on styled or plain output don't depend on where the test runs.
func setColors(t *testing.T, on bool) {
	t.Helper()
	prev := ui.Colors
	ui.Colors = on
	t.Cleanup(func() { ui.Colors = prev })
}

// The pretty pull rendering is a summary box followed by the schema: tables
// print in name order as valid SQL with a ";" terminator whether or not the
// engine included one, and non-table artifacts follow under a comment header
// with their body printed raw so it can be copy-pasted from the terminal.
// JSON artifact bodies (often stored compactly) are re-indented for reading;
// non-JSON artifacts pass through unchanged.
func TestWritePullSchema_RendersSchemaAsExecutableSQL(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "mysql",
			Environment: "staging",
			TableCount:  2,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"orders": {
					Tables: map[string]string{
						"users":  "CREATE TABLE `users` (`id` bigint NOT NULL);\n",
						"orders": "CREATE TABLE `orders` (`order_id` bigint NOT NULL)\n",
					},
					Artifacts: map[string]string{
						"vschema.json": "{\"sharded\": false}\n",
						"README.txt":   "usage notes\r\nsecond line\n",
					},
				},
			},
		})
	})

	assert.Contains(t, out, "Database:")
	assert.Contains(t, out, "orders-db")
	assert.Contains(t, out, "Environment:")
	assert.Contains(t, out, "staging")
	assert.Contains(t, out, "Tables:")

	assert.Contains(t, out, "-- Namespace `orders` — 2 tables\n")
	assert.Contains(t, out, "CREATE TABLE `orders` (`order_id` bigint NOT NULL);\n")
	assert.Contains(t, out, "CREATE TABLE `users` (`id` bigint NOT NULL);\n")
	assert.NotContains(t, out, ");;", "an existing terminator must not be doubled")
	assert.Less(t, strings.Index(out, "CREATE TABLE `orders`"), strings.Index(out, "CREATE TABLE `users`"),
		"tables render in name order")

	assert.Contains(t, out, "-- Artifact `vschema.json`\n")
	assert.Contains(t, out, "{\n  \"sharded\": false\n}\n",
		"a compact JSON artifact re-indents and prints raw for copy-paste")
	assert.Contains(t, out, "-- Artifact `README.txt`\n")
	assert.Contains(t, out, "usage notes\nsecond line\n",
		"a non-JSON artifact passes through unchanged, with CRLF normalized")
}

// A PostgreSQL pull that carries enum types counts them in the summary box and
// prints them in a section of their own, ahead of the namespace's tables, so
// a table whose column uses a type can be created after it when the output
// runs as written. Each section first sets the namespace its unqualified
// statements run in.
func TestWritePullSchema_RendersEnumTypesBeforeTables(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "postgres",
			Environment: "staging",
			TableCount:  1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"app": {
					Tables: map[string]string{
						"orders": "CREATE TABLE orders (id bigint NOT NULL, status order_status NOT NULL);\n",
					},
					EnumTypes: map[string]string{
						"order_status": "CREATE TYPE order_status AS ENUM ('pending', 'shipped');\n",
						"currency":     "CREATE TYPE currency AS ENUM ('usd', 'eur')\n",
					},
				},
			},
		})
	})

	assert.Contains(t, out, "Enum types:")
	assert.Contains(t, out, "-- Namespace `app` — 2 enum types\nSET search_path TO app, public;\n")
	assert.Contains(t, out, "-- Namespace `app` — 1 table\nSET search_path TO app, public;\n")
	assert.Contains(t, out, "CREATE TYPE currency AS ENUM ('usd', 'eur');\n",
		"a missing terminator is added")
	assert.Contains(t, out, "CREATE TYPE order_status AS ENUM ('pending', 'shipped');\n")
	assert.NotContains(t, out, ");;", "an existing terminator must not be doubled")
	assert.Less(t, strings.Index(out, "CREATE TYPE currency"), strings.Index(out, "CREATE TYPE order_status"),
		"enum types render in name order")
	assert.Less(t, strings.Index(out, "CREATE TYPE order_status"), strings.Index(out, "CREATE TABLE orders"),
		"enum types render before the tables that use them")
}

// A table may use an enum type kept in another namespace, including one that
// sorts after its own. Every namespace's enum types print before any table,
// so the type exists by the time the table that uses it is created.
func TestWritePullSchema_RendersEveryNamespacesEnumTypesBeforeAnyTable(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:   "orders-db",
			Type:       "postgres",
			TableCount: 2,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"app": {Tables: map[string]string{
					"orders": "CREATE TABLE orders (id bigint NOT NULL, state billing.invoice_state NOT NULL);\n",
				}},
				"billing": {
					Tables:    map[string]string{"invoices": "CREATE TABLE invoices (id bigint NOT NULL);\n"},
					EnumTypes: map[string]string{"invoice_state": "CREATE TYPE invoice_state AS ENUM ('open', 'paid');\n"},
				},
			},
		})
	})

	enumType := strings.Index(out, "CREATE TYPE invoice_state")
	require.NotEqual(t, -1, enumType)
	assert.Less(t, strings.Index(out, "SET search_path TO billing, public;"), enumType,
		"the type is created in its own namespace")
	assert.Less(t, enumType, strings.Index(out, "CREATE TABLE orders"),
		"the type in billing renders before the table in app that uses it")
	assert.Less(t, enumType, strings.Index(out, "CREATE TABLE invoices"))
}

// Two namespaces may each keep an enum type of the same name. Each section
// sets its own namespace before its unqualified statements, so the two types
// are created in their own schemas rather than colliding in one.
func TestWritePullSchema_SetsTheNamespaceOfEachSection(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:   "orders-db",
			Type:       "postgres",
			TableCount: 2,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"app": {
					Tables:    map[string]string{"orders": "CREATE TABLE orders (id bigint NOT NULL, state status NOT NULL);\n"},
					EnumTypes: map[string]string{"status": "CREATE TYPE status AS ENUM ('pending', 'shipped');\n"},
				},
				"Billing": {
					Tables:    map[string]string{"invoices": "CREATE TABLE invoices (id bigint NOT NULL, state status NOT NULL);\n"},
					EnumTypes: map[string]string{"status": "CREATE TYPE status AS ENUM ('open', 'paid');\n"},
				},
			},
		})
	})

	assert.Equal(t, []string{
		`SET search_path TO "Billing", public;`,
		"CREATE TYPE status AS ENUM ('open', 'paid');",
		"SET search_path TO app, public;",
		"CREATE TYPE status AS ENUM ('pending', 'shipped');",
		`SET search_path TO "Billing", public;`,
		"CREATE TABLE invoices (id bigint NOT NULL, state status NOT NULL);",
		"SET search_path TO app, public;",
		"CREATE TABLE orders (id bigint NOT NULL, state status NOT NULL);",
	}, sqlStatements(out), "each statement runs in the namespace it was pulled from; a name that needs quoting is quoted")
}

// A MySQL pull names each table without its database too, but sets no
// namespace: the search path is a PostgreSQL statement.
func TestWritePullSchema_SetsNoSearchPathOutsidePostgres(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() { WritePullSchema(pullSchemaPreviewResponse()) })
	assert.NotContains(t, out, "search_path")
}

// sqlStatements returns the lines of a rendered pull that begin a SQL
// statement, leaving out the summary box, comments, and blank lines.
func sqlStatements(out string) []string {
	var statements []string
	for line := range strings.SplitSeq(out, "\n") {
		if strings.HasPrefix(line, "SET ") || strings.HasPrefix(line, "CREATE ") {
			statements = append(statements, line)
		}
	}
	return statements
}

// A pull with no enum types shows neither the box row nor the heading suffix.
func TestWritePullSchema_OmitsEnumTypesWhenNone(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:   "orders-db",
			Type:       "postgres",
			TableCount: 1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"app": {Tables: map[string]string{"orders": "CREATE TABLE orders (id bigint NOT NULL);\n"}},
			},
		})
	})

	assert.NotContains(t, out, "Enum types")
	assert.NotContains(t, out, "enum type")
	assert.Contains(t, out, "-- Namespace `app` — 1 table\n")
}

// A pull that asked for linting renders the audit as SQL comments under the
// namespace header, so the output stays executable. An explicit empty audit
// reads as clean; a pull without linting shows no lint line at all.
func TestWritePullSchema_LintAuditRendersAsComments(t *testing.T) {
	setColors(t, false)
	response := func(lint []*apitypes.LintViolationResponse) *apitypes.PullSchemaResponse {
		return &apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "mysql",
			Environment: "staging",
			TableCount:  1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"orders": {
					Tables: map[string]string{"users": "CREATE TABLE `users` (`id` bigint NOT NULL)\n"},
					Lint:   lint,
				},
			},
		}
	}

	violations := captureStdout(t, func() {
		WritePullSchema(response([]*apitypes.LintViolationResponse{
			{Table: "users", Severity: "warning", Message: `Column "created_at" uses "TIMESTAMP" which overflows on 2038-01-19. Consider using "DATETIME" instead.`},
			{Table: "users", Severity: "error", Message: "Primary key column \"id\" has type \"int\"\nUse BIGINT UNSIGNED instead."},
		}))
	})
	assert.Contains(t, violations, "-- Lint: 2 violations\n")
	assert.Contains(t, violations, "--   [warning] users: Column \"created_at\" uses \"TIMESTAMP\" which overflows on 2038-01-19. Consider using \"DATETIME\" instead.\n")
	assert.Contains(t, violations, "--   [error] users: Primary key column \"id\" has type \"int\"\n--   Use BIGINT UNSIGNED instead.\n",
		"every line of a multi-line message is a SQL comment")

	// The linter's advice is what makes a finding the pull will not fix
	// actionable, so it renders under the finding rather than being dropped,
	// and every line of it stays a SQL comment.
	advised := captureStdout(t, func() {
		WritePullSchema(response([]*apitypes.LintViolationResponse{
			{
				Table:      "orders",
				Column:     "id",
				Severity:   "warning",
				Message:    `Primary key column "id" in table "orders" uses "integer"`,
				Suggestion: "Change column \"id\" to a supported column type (\"bigint\", \"uuid\")\nor pick one the audit allows.",
			},
		}))
	})
	assert.Contains(t, advised, "--   [warning] orders: Primary key column \"id\" in table \"orders\" uses \"integer\"\n")
	assert.Contains(t, advised, "--     Change column \"id\" to a supported column type (\"bigint\", \"uuid\")\n--     or pick one the audit allows.\n",
		"advice is indented under its finding and every line stays a SQL comment")

	clean := captureStdout(t, func() {
		WritePullSchema(response([]*apitypes.LintViolationResponse{}))
	})
	assert.Contains(t, clean, "-- Lint: no violations\n")

	unaudited := captureStdout(t, func() {
		WritePullSchema(response(nil))
	})
	assert.NotContains(t, unaudited, "-- Lint")
}

// A lint pull leaves out a namespace that holds no tables and nothing else to
// report, since its section would only say that zero tables have no violations.
// A namespace that holds a table, or anything else a section reports, keeps its
// section, and a pull that did not ask for lint lists the empty namespace as it
// always has.
func TestWritePullSchemaLintSkipsEmptyNamespaces(t *testing.T) {
	setColors(t, false)
	response := func(emptyLint []*apitypes.LintViolationResponse, emptyNamespace *apitypes.PulledNamespace) *apitypes.PullSchemaResponse {
		emptyNamespace.Lint = emptyLint
		return &apitypes.PullSchemaResponse{
			Database: "orders", Type: "mysql", Environment: "production", TableCount: 1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"empty": emptyNamespace,
				"orders": {
					Tables: map[string]string{"users": "CREATE TABLE `users` (\n  `id` bigint NOT NULL\n)"},
					Lint:   []*apitypes.LintViolationResponse{},
				},
			},
		}
	}

	linted := captureStdout(t, func() {
		WritePullSchema(response([]*apitypes.LintViolationResponse{}, &apitypes.PulledNamespace{}))
	})
	assert.NotContains(t, linted, "`empty`", "an empty namespace has no section in a lint pull")
	assert.Contains(t, linted, "-- Namespace `orders` — 1 table\n-- Lint: no violations\n")

	skipped := captureStdout(t, func() {
		WritePullSchema(response([]*apitypes.LintViolationResponse{}, &apitypes.PulledNamespace{
			SkippedTables: []apitypes.SkippedTable{{Table: "audit_log", Reason: "unlogged tables cannot be rendered as a desired schema"}},
		}))
	})
	assert.Contains(t, skipped, "-- Namespace `empty` — 0 tables\n-- Lint: no violations\n",
		"a namespace that reports a skipped table keeps its section")

	unlinted := captureStdout(t, func() {
		WritePullSchema(response(nil, &apitypes.PulledNamespace{}))
	})
	assert.Contains(t, unlinted, "-- Namespace `empty` — 0 tables\n",
		"a pull that did not ask for lint still lists the empty namespace")
}

// A pull that asked for a detailed catalog surfaces the part of it the DDL
// cannot carry — the engine's row-count and size estimates — as a comment
// above each table's CREATE statement, so the output stays executable SQL.
// A view has no rows or storage of its own and gets no estimate line.
func TestWritePullSchema_DetailedCatalogRendersTableEstimates(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "mysql",
			Environment: "staging",
			TableCount:  2,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"orders": {
					Tables: map[string]string{
						"users":        "CREATE TABLE `users` (`id` bigint NOT NULL)\n",
						"active_users": "CREATE VIEW `active_users` AS select 1\n",
					},
					NamespaceCatalog: &apitypes.NamespaceCatalog{Name: "orders", Engine: "mysql", TableCount: 2},
					TableCatalog: map[string]*apitypes.TableCatalog{
						"users":        {Name: "users", Kind: "table", EstimatedRowCount: 18402551, DataSizeBytes: 4294967296},
						"active_users": {Name: "active_users", Kind: "view"},
					},
				},
			},
		})
	})

	assert.Contains(t, out, "-- Table `users` — rows ~18,402,551, size ~4.0 GiB (engine estimates)\nCREATE TABLE `users`",
		"the estimate line sits directly above the table's DDL")
	assert.NotContains(t, out, "-- Table `active_users`", "a view carries no row or size estimate")
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, "rows ~") {
			assert.True(t, strings.HasPrefix(line, "--"), "an estimate line must be a SQL comment: %q", line)
		}
	}
}

// A basic pull carries no catalog, so the schema renders without estimate
// lines rather than with zeroed ones.
func TestWritePullSchema_BasicPullRendersNoEstimates(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "mysql",
			Environment: "staging",
			TableCount:  1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"orders": {Tables: map[string]string{"users": "CREATE TABLE `users` (`id` bigint NOT NULL)\n"}},
			},
		})
	})

	assert.Contains(t, out, "CREATE TABLE `users`")
	assert.NotContains(t, out, "rows ~")
}

// A multi-namespace pull renders each namespace in name order and surfaces
// the namespace count in the summary box.
func TestWritePullSchema_MultipleNamespacesRenderInOrder(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "vitess",
			Environment: "production",
			TableCount:  2,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"shipping": {Tables: map[string]string{"shipments": "CREATE TABLE `shipments` (`id` bigint NOT NULL)\n"}},
				"billing":  {Tables: map[string]string{"invoices": "CREATE TABLE `invoices` (`id` bigint NOT NULL)\n"}},
			},
		})
	})

	assert.Contains(t, out, "Namespaces:")
	assert.Contains(t, out, "-- Namespace `billing` — 1 table\n")
	assert.Contains(t, out, "-- Namespace `shipping` — 1 table\n")
	assert.Less(t, strings.Index(out, "-- Namespace `billing`"), strings.Index(out, "-- Namespace `shipping`"),
		"namespaces render in name order")
}

// On an interactive terminal the rendering is styled: annotation lines dim
// with the names in bold, DDL syntax-highlighted, lint severities colored,
// and JSON artifacts colored jq-style. Piped output carries no escapes at
// all, so redirecting to a file stays byte-clean.
func TestWritePullSchema_StylesOutputOnInteractiveTerminals(t *testing.T) {
	response := &apitypes.PullSchemaResponse{
		Database:    "orders-db",
		Type:        "vitess",
		Environment: "production",
		TableCount:  1,
		Namespaces: map[string]*apitypes.PulledNamespace{
			"commerce": {
				Tables:    map[string]string{"users": "CREATE TABLE `users` (`id` bigint NOT NULL)\n"},
				Artifacts: map[string]string{"vschema.json": "{\"sharded\": true}\n"},
				Lint: []*apitypes.LintViolationResponse{
					{Table: "users", Severity: "warning", Message: "message"},
					{Table: "users", Severity: "error", Message: "message"},
				},
			},
		},
	}

	setColors(t, true)
	styled := captureStdout(t, func() { WritePullSchema(response) })
	assert.Contains(t, styled, ANSIDim()+"-- Namespace ", "annotation lines dim")
	assert.Contains(t, styled, ANSIBold()+"`commerce`", "namespace name bold")
	assert.Contains(t, styled, ANSIBold()+"`vschema.json`", "artifact name bold")
	assert.Contains(t, styled, ANSIYellow()+"[warning]"+ANSIReset(), "warning severity yellow")
	assert.Contains(t, styled, ANSIRed()+"[error]"+ANSIReset(), "error severity red")
	assert.Contains(t, styled, ANSIMagenta()+"`users`"+ANSIReset(), "DDL table name highlighted")
	assert.Contains(t, styled, ANSICyan()+"\"sharded\""+ANSIReset(), "JSON key cyan")

	setColors(t, false)
	plain := captureStdout(t, func() { WritePullSchema(response) })
	assert.NotContains(t, plain, "\033[", "piped output carries no ANSI escapes")
	assert.Contains(t, plain, "{\n  \"sharded\": true\n}\n")
}

// A pull of an environment whose targets each hold their own schema reports how
// every other target differs from the primary, whose schema is the DDL printed
// below. Every target is listed, the primary included: a converged target says
// so rather than being omitted, so "they agree" is distinguishable from "not
// checked", and an operator counting members against what they expect the
// environment to hold does not have to add the primary back. The whole section
// renders as "--" comments, so a redirected pull stays valid SQL.
func TestWritePullSchema_RendersPerTargetDivergence(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "mysql",
			Environment: "production",
			TableCount:  1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"orders": {Tables: map[string]string{"users": "CREATE TABLE `users` (`id` bigint NOT NULL);\n"}},
			},
			Targets: []*apitypes.TargetDivergence{
				{Deployment: "eu", Target: "orders-001", TableCount: 1, Primary: true},
				{Deployment: "eu", Target: "orders-002", TableCount: 2, DivergedTables: []apitypes.DivergedTable{
					{Namespace: "orders", Table: "audits", Difference: apitypes.DivergenceOnlyOnTarget},
					{Namespace: "orders", Table: "users", Difference: apitypes.DivergenceDiffers},
				}},
				{Deployment: "eu", Target: "orders-003", TableCount: 1},
			},
		})
	})

	assert.Contains(t, out, "-- Target `orders-001` — primary target, whose schema is below")
	assert.Contains(t, out, "-- Target `orders-002` — 2 tables differ from the primary target")
	assert.Contains(t, out, "--   orders.audits: extra")
	assert.Contains(t, out, "--   orders.users: differs")
	assert.Contains(t, out, "-- Target `orders-003` — same managed schema as the primary target")
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, "orders-001") || strings.Contains(line, "orders-002") || strings.Contains(line, "orders-003") || strings.Contains(line, "orders.audits") {
			assert.True(t, strings.HasPrefix(strings.TrimSpace(line), "--"),
				"divergence line %q must be a SQL comment", line)
		}
	}
}

// The two one-sided differences read as opposites from the primary's point of
// view: a table only the primary holds is missing from the other target, and a
// table only the other target holds is extra. Rendering either label for the
// other would tell the operator to change the wrong schema.
func TestWritePullSchema_RendersBothOneSidedDifferences(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "mysql",
			Environment: "production",
			TableCount:  2,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"orders": {Tables: map[string]string{"users": "CREATE TABLE `users` (`id` bigint NOT NULL);\n"}},
			},
			Targets: []*apitypes.TargetDivergence{
				{Deployment: "eu", Target: "orders-001", TableCount: 2, Primary: true},
				{Deployment: "eu", Target: "orders-002", TableCount: 2, DivergedTables: []apitypes.DivergedTable{
					{Namespace: "orders", Table: "audits", Difference: apitypes.DivergenceOnlyOnPrimary},
					{Namespace: "orders", Table: "receipts", Difference: apitypes.DivergenceOnlyOnTarget},
				}},
			},
		})
	})

	assert.Contains(t, out, "--   orders.audits: missing")
	assert.Contains(t, out, "--   orders.receipts: extra")
}

// A server newer than the CLI reading it can report a difference this client
// has no phrasing for. The row is still rendered, carrying the kind the server
// sent, because dropping it would tell the operator that targets which disagree
// about a table agree about it.
func TestWritePullSchema_UnphrasedDifferenceIsStillReported(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "mysql",
			Environment: "production",
			TableCount:  1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"orders": {Tables: map[string]string{"users": "CREATE TABLE `users` (`id` bigint NOT NULL);\n"}},
			},
			Targets: []*apitypes.TargetDivergence{
				{Deployment: "eu", Target: "orders-001", TableCount: 1, Primary: true},
				{Deployment: "eu", Target: "orders-002", TableCount: 2, DivergedTables: []apitypes.DivergedTable{
					{Namespace: "orders", Table: "audits", Difference: "collation_only"},
					{Namespace: "orders", Table: "users", Difference: apitypes.DivergenceDiffers},
				}},
			},
		})
	})

	assert.Contains(t, out, "--   orders.audits: collation_only",
		"a difference this client cannot phrase carries the kind the server sent")
	assert.Contains(t, out, "--   orders.users: differs",
		"a difference alongside it is still phrased")
	assert.Contains(t, out, "-- Target `orders-002` — 2 tables differ from the primary target",
		"the unphrased table counts toward the target's divergence")
}

// A target name is opaque and only unique within its deployment, so two
// deployments addressing the same name would render the same header twice. Such
// a target is named by its full member identity so the operator can tell which
// member a divergence belongs to.
func TestWritePullSchema_NamesTargetsThatShareANameByMember(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "mysql",
			Environment: "production",
			TableCount:  1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"orders": {Tables: map[string]string{"users": "CREATE TABLE `users` (`id` bigint NOT NULL);\n"}},
			},
			Targets: []*apitypes.TargetDivergence{
				{Deployment: "eu", Target: "orders", TableCount: 1, Primary: true},
				{Deployment: "us", Target: "orders", TableCount: 1, DivergedTables: []apitypes.DivergedTable{
					{Namespace: "orders", Table: "users", Difference: apitypes.DivergenceDiffers},
				}},
				{Deployment: "ap", Target: "orders-ap", TableCount: 1},
			},
		})
	})

	assert.Contains(t, out, "-- Target `eu/orders` — primary target, whose schema is below")
	assert.Contains(t, out, "-- Target `us/orders` — 1 table differs from the primary target")
	assert.Contains(t, out, "-- Target `orders-ap` — same managed schema as the primary target",
		"a target whose name is already unique keeps the bare name")
}

// An environment whose targets are expected to hold the same schema carries no
// divergence, and a pull of it renders exactly as it always did.
func TestWritePullSchema_NoDivergenceSectionWithoutTargets(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "mysql",
			Environment: "production",
			TableCount:  1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"orders": {Tables: map[string]string{"users": "CREATE TABLE `users` (`id` bigint NOT NULL);\n"}},
			},
		})
	})

	assert.NotContains(t, out, "-- Target ")
}

// An environment whose targets hold different namespaces, an unsharded schema on
// one cluster and a shard schema on each of the others, prints a schema
// assembled from several targets. Each target that supplied part of it names
// the namespaces it supplied, a second copy of a shard reads its difference
// against the schema below, and a target is never described as matching or
// missing a namespace its entry does not place on it.
func TestWritePullSchema_RendersNamespacePartitionedTargets(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "mysql",
			Environment: "production",
			TableCount:  3,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"orders":   {Tables: map[string]string{"sequences": "CREATE TABLE `sequences` (`id` bigint NOT NULL);\n"}},
				"orders_0": {Tables: map[string]string{"line_items": "CREATE TABLE `line_items` (`id` bigint NOT NULL);\n"}},
				"orders_1": {Tables: map[string]string{"line_items": "CREATE TABLE `line_items` (`id` bigint NOT NULL);\n"}},
			},
			Targets: []*apitypes.TargetDivergence{
				{Deployment: "eu", Target: "orders-001", TableCount: 1, Primary: true, Namespaces: []string{"orders"}},
				{Deployment: "eu", Target: "orders-002", TableCount: 1, Namespaces: []string{"orders_0"}},
				{Deployment: "eu", Target: "orders-003", TableCount: 1, Namespaces: []string{"orders_1"}},
				{Deployment: "eu", Target: "orders-004", TableCount: 1, Namespaces: []string{"orders_0"}, DivergedTables: []apitypes.DivergedTable{
					{Namespace: "orders_0", Table: "line_items", Difference: apitypes.DivergenceDiffers},
				}},
				{Deployment: "eu", Target: "orders-005", TableCount: 0, Namespaces: []string{"orders_2"}},
			},
		})
	})

	assert.Contains(t, out, "-- Target `orders-001` — primary target, schema below for `orders`\n")
	assert.Contains(t, out, "-- Target `orders-002` — schema below for `orders_0`\n")
	assert.Contains(t, out, "-- Target `orders-003` — schema below for `orders_1`\n")
	assert.Contains(t, out, "-- Target `orders-004` — 1 table differs from the schema below\n")
	assert.Contains(t, out, "--   orders_0.line_items: differs\n")
	assert.Contains(t, out, "-- Target `orders-005` — holds none of the namespaces below\n")
	assert.NotContains(t, out, "primary target, whose schema is below", "the schema below is not one target's")
}

// A table filter can drop a shard namespace from the schema below while keeping
// a difference inside it. That difference is from the shard's baseline target,
// not from the primary, so it must not be described as differing from the
// primary target.
func TestWritePullSchema_FilteredDifferenceKeepsItsNonPrimaryBaseline(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "shop-db",
			Type:        "mysql",
			Environment: "production",
			TableCount:  1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"shop": {Tables: map[string]string{"orders": "CREATE TABLE `orders` (`id` bigint NOT NULL);\n"}},
			},
			Targets: []*apitypes.TargetDivergence{
				{Deployment: "eu", Target: "shop-001", TableCount: 1, Primary: true, Namespaces: []string{"shop"}},
				{Deployment: "eu", Target: "shop-002", TableCount: 1, Namespaces: []string{"shop_0"}},
				{Deployment: "eu", Target: "shop-003", TableCount: 2, Namespaces: []string{"shop_0"}, DivergedTables: []apitypes.DivergedTable{
					{Namespace: "shop_0", Table: "orders", Difference: apitypes.DivergenceOnlyOnTarget},
				}},
			},
		})
	})

	assert.Contains(t, out, "-- Target `shop-001` — primary target, schema below for `shop`\n")
	assert.Contains(t, out, "-- Target `shop-003` — 1 table differs from the schema below\n")
	assert.Contains(t, out, "--   shop_0.orders: extra\n")
	assert.NotContains(t, out, "from the primary target", "the difference is from shop-002's shop_0, not the primary")
}

// Skipped tables render as SQL comments under the namespace header, so the
// output stays executable and still says which tables it left out and why.
func TestWritePullSchema_SkippedTablesRenderAsComments(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database: "app", Type: "postgres", Environment: "development", TableCount: 1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"public": {
					Tables: map[string]string{"orders": "CREATE TABLE orders (id bigint)\n"},
					SkippedTables: []apitypes.SkippedTable{
						{Table: "audit_log", Reason: "unlogged tables cannot be rendered as a desired schema"},
						{Table: "sessions", Reason: "schema files cannot describe its table inheritance"},
					},
				},
			},
		})
	})

	assert.Contains(t, out, "Skipped")
	assert.Contains(t, out, glyph.Attention+" 2 tables, not in the output")
	assert.Contains(t, out, "-- Namespace `public` — 1 table\n-- "+glyph.Attention+" Skipped 2 tables, not in the output:\n--   audit_log: unlogged tables cannot be rendered as a desired schema\n--   sessions: schema files cannot describe its table inheritance\n")
	assert.Contains(t, out, "CREATE TABLE orders (id bigint);\n")
}

// Onboarding names the tables it listed in ignore_tables instead of writing,
// with the reason for each.
func TestWriteOnboardSkippedTables(t *testing.T) {
	out := captureStdout(t, func() {
		WriteOnboardSkippedTables("public", []apitypes.SkippedTable{{Table: "audit_log", Reason: "unlogged tables cannot be rendered as a desired schema"}})
	})
	assert.Contains(t, out, "Not managed in namespace public: 1 table has no schema file, so schemabot.yaml lists it in ignore_tables:\n  audit_log: unlogged tables cannot be rendered as a desired schema\n")

	assert.Empty(t, captureStdout(t, func() { WriteOnboardSkippedTables("public", nil) }))
}

// A target whose enum types differ from the schema below says how many tables
// and how many enum types differ, and labels each enum type as one, so an
// operator does not go looking for a table that is not there.
func TestWritePullSchema_RendersEnumTypeDivergence(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "postgres",
			Environment: "production",
			TableCount:  1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"app": {Tables: map[string]string{"orders": "CREATE TABLE orders (id bigint PRIMARY KEY);\n"}},
			},
			Targets: []*apitypes.TargetDivergence{
				{Deployment: "eu", Target: "orders-001", TableCount: 1, Primary: true},
				{Deployment: "eu", Target: "orders-002", TableCount: 1, DivergedTables: []apitypes.DivergedTable{
					{Namespace: "app", Table: "orders", Difference: apitypes.DivergenceDiffers},
					{Namespace: "app", Table: "order_state", Kind: apitypes.DivergedEnumType, Difference: apitypes.DivergenceDiffers},
					{Namespace: "app", Table: "tier", Kind: apitypes.DivergedEnumType, Difference: apitypes.DivergenceOnlyOnTarget},
				}},
				{Deployment: "eu", Target: "orders-003", TableCount: 1, DivergedTables: []apitypes.DivergedTable{
					{Namespace: "app", Table: "order_state", Kind: apitypes.DivergedEnumType, Difference: apitypes.DivergenceOnlyOnPrimary},
				}},
			},
		})
	})

	assert.Contains(t, out, "-- Target `orders-002` — 1 table and 2 enum types differ from the primary target\n")
	assert.Contains(t, out, "--   app.orders: differs\n")
	assert.Contains(t, out, "--   app.order_state (enum type): differs\n")
	assert.Contains(t, out, "--   app.tier (enum type): extra\n")
	assert.Contains(t, out, "-- Target `orders-003` — 1 enum type differs from the primary target\n")
}

// A table outside public can use a type from public, such as citext. The
// pulled DDL names it unqualified, so the section keeps public on its search
// path, and the printed output runs as printed. public's own section sets
// public alone.
func TestWritePullSchema_KeepsPublicOnTheSearchPath(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:   "orders-db",
			Type:       "postgres",
			TableCount: 2,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"app": {Tables: map[string]string{"users": "CREATE TABLE users (id bigint NOT NULL, email citext NOT NULL, tier tier NOT NULL);\n"}},
				"public": {
					Tables:    map[string]string{"accounts": "CREATE TABLE accounts (id bigint NOT NULL);\n"},
					EnumTypes: map[string]string{"tier": "CREATE TYPE tier AS ENUM ('free', 'paid');\n"},
				},
			},
		})
	})

	assert.Equal(t, []string{
		"SET search_path TO public;",
		"CREATE TYPE tier AS ENUM ('free', 'paid');",
		"SET search_path TO app, public;",
		"CREATE TABLE users (id bigint NOT NULL, email citext NOT NULL, tier tier NOT NULL);",
		"SET search_path TO public;",
		"CREATE TABLE accounts (id bigint NOT NULL);",
	}, sqlStatements(out))
}

// An index the pull left out of its table's file is named in the namespace's
// section with its fix, as a SQL comment, so the output stays executable and
// the operator still learns of an index the table does not deliver.
func TestWritePullSchema_NamesLeftOutIndexes(t *testing.T) {
	setColors(t, false)
	out := captureStdout(t, func() {
		WritePullSchema(&apitypes.PullSchemaResponse{
			Database:    "orders-db",
			Type:        "postgres",
			Environment: "staging",
			TableCount:  1,
			Namespaces: map[string]*apitypes.PulledNamespace{
				"app": {
					Tables:         map[string]string{"events": "CREATE TABLE events (id bigint PRIMARY KEY);\n"},
					LeftOutIndexes: []apitypes.LeftOutIndex{{Table: "events", Index: "events_name_idx", Reason: "invalid. Drop it."}},
				},
			},
		})
	})

	assert.Contains(t, out, "-- ⚠️ Left out 1 invalid index, not in the output:\n--   events.events_name_idx: invalid. Drop it.\n")
	assert.Less(t, strings.Index(out, "Left out 1 invalid index"), strings.Index(out, "CREATE TABLE events"),
		"the notice heads the namespace's section")
}
