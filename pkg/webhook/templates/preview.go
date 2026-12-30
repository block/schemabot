package templates

import (
	"fmt"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/mysqlerr"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/action"
)

// Shared preview error messages — used by both PR comment and CLI preview functions
// to keep failure scenarios consistent across output formats.
const (
	PreviewErrorFirstFailed     = "Error 1061: Duplicate key name 'idx_user_id'"
	PreviewErrorMiddleFailed    = "lock wait timeout exceeded; try restarting transaction"
	PreviewErrorPreflightFailed = "preflight enumReorder check failed: reordering existing ENUM values on column `status` is unsafe: retained values must keep their relative order and new values must be appended at the end"
	previewRepository           = "block/schemabot"
	previewHeadSHA              = "abcdef1234567890abcdef1234567890abcdef12"
	previewStaleSHA             = "0123456789abcdef0123456789abcdef01234567"
	previewRequestedBy          = "jackjackbits"
)

func previewSupportChannel() SupportChannelData {
	return SupportChannelData{
		Name: "#schema-help",
		URL:  "https://chat.example.com/schema-help",
	}
}

// PreviewCommentPlan renders a sample plan comment with DDL changes and lint violations.
func PreviewCommentPlan() string {
	return RenderPlanComment(previewPlanData())
}

// previewPlanData is the sample plan the plan previews render from.
func previewPlanData() PlanCommentData {
	return PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `email` varchar(255) NOT NULL,\n  `created_at` timestamp DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY (`id`),\n  INDEX `idx_email` (`email`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
					"CREATE TABLE `orders` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `user_id` bigint NOT NULL,\n  `total_cents` bigint NOT NULL,\n  `status` varchar(50) NOT NULL DEFAULT 'pending',\n  PRIMARY KEY (`id`),\n  INDEX `idx_user_id` (`user_id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
					"ALTER TABLE `products` ADD INDEX `idx_category_price` (`category`, `price`);",
				},
				TableSizes: []TableSizeData{
					{Table: "products", EstimatedBytes: previewBytes(1_130_000_000)},
				},
			},
		},
		LintViolations: sampleLintWarnings(),
	}
}

// PreviewCommentPlanIgnoredNamespaces renders a sample plan from a schema root
// whose config withholds a namespace via ignore_namespaces, showing the
// exclusion disclosure alongside the remaining namespace's changes.
func PreviewCommentPlanIgnoredNamespaces() string {
	data := previewPlanData()
	data.LintViolations = nil
	data.IgnoredNamespaces = []string{"local_fixtures"}
	return RenderPlanComment(data)
}

// PreviewCommentPlanWhoCanApply renders a sample auto-plan on a deployment
// that turns on PR command authorization, for a PR whose author may not run
// the apply, so it says so under its heading and lists who can.
func PreviewCommentPlanWhoCanApply() string {
	data := previewPlanData()
	data.RequestedBy = ""
	data.LintViolations = nil
	data.ApplyAuthorization = &ApplyAuthorizationData{
		OperatorPrincipals: []string{"acme/testapp-operators"},
		OtherPrincipals:    []string{"acme/db-admins", "jdoe"},
		DeniedReader:       "octocat",
	}
	return RenderPlanComment(data)
}

// PreviewCommentPlanUnmanagedSchema renders the plan comment a staging-scoped
// deployment posts for a PR that also changes a schema directory it does not
// manage. It posts no separate notice, since a deployment serving another
// environment may manage that directory, so the plan closes with a note
// naming it.
func PreviewCommentPlanUnmanagedSchema() string {
	plan := previewPlanData()
	plan.LintViolations = nil
	return RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database:     plan.Database,
		SchemaName:   plan.SchemaName,
		HeadSHA:      plan.HeadSHA,
		Repository:   plan.Repository,
		DatabaseType: plan.DatabaseType,
		IsMySQL:      plan.IsMySQL,
		RequestedBy:  plan.RequestedBy,
		Environments: []string{"staging"},
		Plans:        map[string]*PlanCommentData{"staging": &plan},
		UnmanagedSchema: []UnmanagedSchemaConfigNoticeData{
			{Database: "inventory", SchemaPath: "services/inventory/schema"},
		},
		UnmanagedEnvironments: []string{"staging"},
	})
}

// PreviewCommentPlanExemptTables renders a plan with archive-named live tables.
func PreviewCommentPlanExemptTables() string {
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "app", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		DatabaseType: "postgres",
		Changes:      []KeyspaceChangeData{{Keyspace: "app", Statements: []string{"CREATE TABLE app.users (id bigint PRIMARY KEY);"}}},
		ExemptTables: []ExemptTablesData{{
			Namespace: "app",
			Tables:    []string{"events_archive_2025_01", "orders_archive_2024"},
			Reason:    engine.ExemptReasonArchiveNaming,
		}},
	})
}

// PreviewCommentPlanUnmanagedNamespace renders a PostgreSQL plan with nothing to
// run for a namespace whose schema directory was deleted after SchemaBot
// managed it. The comment names the tables left unmanaged and the two ways
// forward.
func PreviewCommentPlanUnmanagedNamespace() string {
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "app", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		DatabaseType: "postgres",
		ExemptTables: []ExemptTablesData{{
			Namespace: "orders",
			Tables:    []string{"line_items", "orders"},
			Reason:    engine.ExemptReasonUnmanagedNamespace,
		}},
	})
}

// PreviewCommentPlanRollbackBlockers renders a PostgreSQL plan whose namespace
// holds a table no schema file can describe, so the plan could not save the
// namespace's current schema and an apply of it cannot be rolled back. The
// comment says so before anyone applies, names the table and why, and says
// how to undo the change instead.
func PreviewCommentPlanRollbackBlockers() string {
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "app", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		DatabaseType: "postgres",
		Changes:      []KeyspaceChangeData{{Keyspace: "app", Statements: []string{"ALTER TABLE app.users ADD COLUMN email text;"}}},
		RollbackBlockers: []RollbackBlockersData{{
			Namespace: "app",
			Tables: []RollbackBlockerData{{
				Table:  "audit_log",
				Reason: "unlogged tables cannot be rendered as a desired schema",
			}},
		}},
	})
}

// PreviewCommentPlanCatalogOnly renders a PostgreSQL plan on two large
// tables where the change to one only touches the catalog and the change to
// the other builds an index. The label beneath the first tells the reviewer
// its cost does not grow with the table; the second carries the build's note
// instead, so the reviewer can see which one is the expensive change.
func PreviewCommentPlanCatalogOnly() string {
	add := "ALTER TABLE app.orders ADD COLUMN note text;"
	index := "CREATE INDEX CONCURRENTLY events_note_idx ON app.events (note);"
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "app", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{
			Keyspace:    "app",
			Statements:  []string{add, index},
			CatalogOnly: map[string]bool{add: true},
			Notes:       map[string][]string{index: {"Builds the index while reads and writes continue. The table is not rewritten."}},
		}},
	})
}

// PreviewCommentPlanSetNotNull renders a PostgreSQL plan that makes a column
// NOT NULL. The engine runs it in four steps: a CHECK added NOT VALID, its
// validation, the SET NOT NULL the validated CHECK proves, and the CHECK's
// drop. The steps show in one block, in the order the apply runs them, with
// one line beneath saying what the change does to the table.
func PreviewCommentPlanSetNotNull() string {
	add := "ALTER TABLE app.orders ADD CONSTRAINT orders_coupon_code_not_null_check CHECK (coupon_code IS NOT NULL) NOT VALID;"
	validate := "ALTER TABLE app.orders VALIDATE CONSTRAINT orders_coupon_code_not_null_check;"
	setNotNull := "ALTER TABLE app.orders ALTER COLUMN coupon_code SET NOT NULL;"
	drop := "ALTER TABLE app.orders DROP CONSTRAINT orders_coupon_code_not_null_check;"
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "app", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{
			Keyspace:    "app",
			Statements:  []string{add, validate, setNotNull, drop},
			CatalogOnly: map[string]bool{add: true, setNotNull: true, drop: true},
			Notes:       map[string][]string{validate: {"Scans the table to check its existing rows. Reads and writes continue, and the table is not rewritten."}},
		}},
	})
}

// PreviewCommentPlanInvalidIndexRebuild renders a PostgreSQL plan that
// declares a unique index whose live copy a failed concurrent build left
// invalid. The notes above the create tell the reviewer it replaces the
// invalid entry rather than adding a new index, and that the build fails
// while names repeat.
func PreviewCommentPlanInvalidIndexRebuild() string {
	create := "CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON app.events (name);"
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "app", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "app",
			Statements: []string{create},
			Notes: map[string][]string{create: {
				"Rebuilds invalid index `app.events_name_key`:\n" +
					"Once no build is running on it, the apply drops the invalid copy and builds it again.\n" +
					"The build fails while rows repeat its key (`name`).",
			}},
		}},
	})
}

// PreviewCommentPlanEnumLabels renders a PostgreSQL plan that adds two labels
// to an enum type. The note beneath the steps says, once, that a rollback
// keeps the labels, since PostgreSQL cannot remove one, so nobody applies it
// expecting a rollback to undo it.
func PreviewCommentPlanEnumLabels() string {
	meh := "ALTER TYPE app.mood ADD VALUE 'meh' BEFORE 'ok';"
	happy := "ALTER TYPE app.mood ADD VALUE 'happy';"
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "app", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "app",
			Statements: []string{meh, happy},
			Notes: map[string][]string{
				meh:   {presentation.RollbackKeepsLabelNote},
				happy: {presentation.RollbackKeepsLabelNote},
			},
		}},
	})
}

// PreviewCommentPlanIgnoreTables renders the plan a repository gets once its
// config withholds a live table nothing declares. The plan is clean, which is
// where the disclosures carry the most: they are the only evidence on the
// comment that the table was seen and deliberately left alone rather than
// missed. The disclosure names the config key the decision is recorded in, so
// a reviewer can tell a table the config withheld from one an engine exempted
// for reasons of its own, such as the leftover tables of an earlier online
// schema change that the MySQL planner skips by their leading underscore.
func PreviewCommentPlanIgnoreTables() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      nil,
		ExemptTables: []ExemptTablesData{{
			Namespace: "testapp",
			Tables:    []string{"flyway_schema_history"},
			Reason:    "ignore_tables",
		}, {
			Namespace: "testapp",
			Tables:    []string{"_orders_old", "_users_old"},
			Reason:    engine.ExemptReasonLeadingUnderscore,
		}},
	})
}

// PreviewCommentPlanIgnoreTablesSharded renders a clean plan for a sharded
// database whose shard schemas each hold the table the config ignores. The
// shards share one disclosure line that names the first three, and the full
// list of shards follows it, collapsed.
func PreviewCommentPlanIgnoreTablesSharded() string {
	var exempt []ExemptTablesData
	for i := 1; i <= 8; i++ {
		exempt = append(exempt, ExemptTablesData{
			Namespace: fmt.Sprintf("testapp_%02d", i),
			Tables:    []string{"flyway_schema_history"},
			Reason:    engine.ExemptReasonIgnoreTables,
		})
	}
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		ExemptTables: exempt,
	})
}

// PreviewCommentPlanDropTables renders the plan a repository gets once its
// config names a leftover table from an earlier online schema change under
// drop_tables. The MySQL planner otherwise skips the table by its leading
// underscore; the entry turns it into a DROP TABLE that is listed with the
// unsafe changes like any other drop, while the leftover the config does not
// name stays disclosed as skipped.
func PreviewCommentPlanDropTables() string {
	const drop = "DROP TABLE `_events_old`;"
	return RenderPlanComment(PlanCommentData{
		Database:         "testapp",
		SchemaName:       "testapp",
		Environment:      "staging",
		HeadSHA:          previewHeadSHA,
		Repository:       previewRepository,
		RequestedBy:      previewRequestedBy,
		IsMySQL:          true,
		DatabaseType:     "mysql",
		Changes:          []KeyspaceChangeData{{Keyspace: "testapp", Statements: []string{drop}}},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "_events_old", Reason: "DROP TABLE removes all data", ChangeType: "drop", DDL: drop},
		},
		ExemptTables: []ExemptTablesData{{
			Namespace: "testapp",
			Tables:    []string{"_orders_old"},
			Reason:    engine.ExemptReasonLeadingUnderscore,
		}},
	})
}

// PreviewCommentPlanDropTablesUnmatched renders the plan a repository gets
// when its drop_tables entry has a typo. The entry names no table, so the
// plan drops nothing and is otherwise clean, with the leftover the entry
// meant still disclosed as skipped by its leading underscore; the comment
// names the entry so the clean plan does not read as if the leftover was
// seen and kept.
func PreviewCommentPlanDropTablesUnmatched() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		ExemptTables: []ExemptTablesData{{
			Namespace: "testapp",
			Tables:    []string{"_events_old"},
			Reason:    engine.ExemptReasonLeadingUnderscore,
		}},
		UnmatchedDropTables: []string{"_events_olds"},
	})
}

// previewBytes returns a pointer to a sample byte estimate.
//
//go:fix inline
func previewBytes(n int64) *int64 {
	return new(n)
}

// PreviewCommentPlanColumnOnlyAlter renders a sample plan whose only alter
// adds a plain column — a metadata-only change whose cost doesn't scale with
// the table — so the comment carries no table-size section.
func PreviewCommentPlanColumnOnlyAlter() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `products` ADD COLUMN `discount_cents` bigint DEFAULT NULL;",
				},
			},
		},
	})
}

// PreviewCommentPlanPartitionedTables renders a plan for partitioned tables:
// a new table partitioned by month, a REORGANIZE PARTITION that splits the
// catch-all partition, and an ALTER that adds a column and repartitions. Each
// partition definition shows on its own line.
func PreviewCommentPlanPartitionedTables() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{{
			Keyspace: "testapp",
			Statements: []string{
				"CREATE TABLE `ledger_entries` (`id` bigint NOT NULL AUTO_INCREMENT, `settlement_date` date NOT NULL, `amount_cents` bigint NOT NULL, " +
					"PRIMARY KEY (`id`,`settlement_date`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci " +
					"PARTITION BY RANGE COLUMNS(`settlement_date`) (" +
					"PARTITION `p202601` VALUES LESS THAN ('2026-02-01') ENGINE = InnoDB," +
					"PARTITION `p202602` VALUES LESS THAN ('2026-03-01') ENGINE = InnoDB," +
					"PARTITION `p202603` VALUES LESS THAN ('2026-04-01') ENGINE = InnoDB," +
					"PARTITION `future` VALUES LESS THAN (MAXVALUE) ENGINE = InnoDB);",
				"ALTER TABLE `events` REORGANIZE PARTITION `future` INTO (" +
					"PARTITION `p202611` VALUES LESS THAN ('2026-12-01'), " +
					"PARTITION `p202612` VALUES LESS THAN ('2027-01-01'), " +
					"PARTITION `future` VALUES LESS THAN (MAXVALUE));",
				"ALTER TABLE `payouts` ADD COLUMN `note` varchar(64) NULL DEFAULT NULL " +
					"PARTITION BY RANGE COLUMNS (`settlement_date`) (" +
					"PARTITION `p2025` VALUES LESS THAN ('2026-01-01')," +
					"PARTITION `p2026` VALUES LESS THAN ('2027-01-01')," +
					"PARTITION `future` VALUES LESS THAN (MAXVALUE));",
			},
		}},
	})
}

// PreviewCommentPlanCollationChanges renders a plan that moves a table onto a
// new default collation, which re-collates the columns the ALTER redeclares,
// and makes one unique column case-sensitive. The collation section under the
// sizes says what each move does to how values compare.
func PreviewCommentPlanCollationChanges() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{{
			Keyspace: "testapp",
			Statements: []string{
				"ALTER TABLE `products` MODIFY COLUMN `sku` varchar(64) COLLATE utf8mb4_0900_ai_ci NOT NULL, MODIFY COLUMN `title` varchar(255) COLLATE utf8mb4_0900_ai_ci DEFAULT NULL, DEFAULT CHARSET=utf8mb4, COLLATE=utf8mb4_0900_ai_ci;",
				"ALTER TABLE `customers` MODIFY COLUMN `handle` varchar(64) COLLATE utf8mb4_bin NOT NULL;",
			},
			TableSizes: []TableSizeData{
				{Table: "products", EstimatedBytes: previewBytes(1_130_000_000)},
				{Table: "customers", EstimatedBytes: previewBytes(2_900_000_000)},
			},
			CollationChanges: []CollationChangeData{
				{
					Table: "products", Column: "sku", From: "utf8mb4_general_ci", To: "utf8mb4_0900_ai_ci",
					Case: engine.ComparisonUnchanged, TrailingSpaces: engine.ComparisonBecomesSensitive,
					CanMergeValues: true, UniqueIndexes: []string{"uk_sku"},
				},
				{
					Table: "products", Column: "title", From: "utf8mb4_general_ci", To: "utf8mb4_0900_ai_ci",
					Case: engine.ComparisonUnchanged, TrailingSpaces: engine.ComparisonBecomesSensitive,
					CanMergeValues: true,
				},
				{
					Table: "customers", Column: "handle", From: "utf8mb4_general_ci", To: "utf8mb4_bin",
					Case: engine.ComparisonBecomesSensitive, TrailingSpaces: engine.ComparisonUnchanged,
				},
			},
		}},
	})
}

// PreviewCommentPlanAcrossSchemas renders a plan for a database with one
// schema per tenant, where the same tables change in every schema. Each table
// is one line naming its schemas: its size in each, the collation move it makes
// in three of them, and the direct execution it runs in all of them.
func PreviewCommentPlanAcrossSchemas() string {
	schemas := []string{"testapp_1", "testapp_2", "testapp_3", "testapp_4"}
	orderSizes := []int64{8_400_000_000, 6_100_000_000, 7_300_000_000, 9_800_000_000}
	var changes []KeyspaceChangeData
	var direct []DirectChangeData
	for i, schema := range schemas {
		ks := KeyspaceChangeData{
			Keyspace: schema,
			Statements: []string{
				"ALTER TABLE `orders` ADD INDEX `idx_created_at` (`created_at`);",
				"ALTER TABLE `flags` ADD COLUMN `rollout_pct` int NOT NULL DEFAULT 0;",
			},
			TableSizes: []TableSizeData{{Table: "orders", EstimatedBytes: previewBytes(orderSizes[i])}},
		}
		if i < 3 {
			ks.Statements = append(ks.Statements, "ALTER TABLE `notes` MODIFY COLUMN `body` text COLLATE utf8mb4_0900_ai_ci;")
			ks.CollationChanges = []CollationChangeData{{
				Table: "notes", Column: "body", From: "utf8mb4_general_ci", To: "utf8mb4_0900_ai_ci",
				Case: engine.ComparisonUnchanged, TrailingSpaces: engine.ComparisonBecomesSensitive,
				CanMergeValues: true,
			}}
		}
		changes = append(changes, ks)
		direct = append(direct, DirectChangeData{Namespace: schema, Table: "flags", Reason: "the table has ~40 rows"})
	}
	return RenderPlanComment(PlanCommentData{
		Database:      "testapp",
		Environment:   "staging",
		HeadSHA:       previewHeadSHA,
		Repository:    previewRepository,
		RequestedBy:   previewRequestedBy,
		IsMySQL:       true,
		DatabaseType:  "mysql",
		Changes:       changes,
		DirectChanges: FoldDirectNamespaces(direct, presentation.SchemaNoun, len(schemas)),
	})
}

// previewManyTableSizes is the table set PreviewCommentPlanManyTables indexes:
// a spread of sizes from kilobytes to hundreds of gigabytes, in plan
// (alphabetical) order, with two tables whose size probe returned nothing.
var previewManyTableSizes = []struct {
	table string
	bytes int64
}{
	{"accounts", 610_000_000},
	{"addresses", 1_450_000_000},
	{"api_keys", 6_100_000},
	{"audit_events", 186_000_000_000},
	{"carts", 3_200_000_000},
	{"categories", 1_600_000},
	{"coupons", 41_000_000},
	{"customers", 2_900_000_000},
	{"disputes", 150_000_000},
	{"feature_flags", 180_000},
	{"fulfillments", 11_800_000_000},
	{"inventory", 5_300_000_000},
	{"invoices", 17_400_000_000},
	{"ledger_entries", 121_000_000_000},
	{"line_items", 58_000_000_000},
	{"locations", 4_200_000},
	{"notifications", 44_000_000_000},
	{"order_events", 0},
	{"orders", 26_500_000_000},
	{"payment_methods", 2_600_000_000},
	{"payments", 23_100_000_000},
	{"payouts", 820_000_000},
	{"prices", 210_000_000},
	{"products", 1_130_000_000},
	{"refunds", 1_300_000_000},
	{"reviews", 6_900_000_000},
	{"sessions", 0},
	{"settlements", 2_100_000_000},
	{"shipments", 10_900_000_000},
	{"subscriptions", 470_000_000},
	{"tax_rates", 2_300_000},
	{"transfers", 7_700_000_000},
	{"users", 3_600_000_000},
	{"webhooks", 540_000_000},
}

// PreviewCommentPlanManyTables renders a plan that adds a tenant index to every
// table in the schema, so the size section carries more tables than it lists
// inline and collapses, listing the tables largest first.
func PreviewCommentPlanManyTables() string {
	statements := make([]string, 0, len(previewManyTableSizes))
	sizes := make([]TableSizeData, 0, len(previewManyTableSizes))
	for _, t := range previewManyTableSizes {
		statements = append(statements, "ALTER TABLE `"+t.table+"` ADD INDEX `idx_tenant_id` (`tenant_id`);")
		size := TableSizeData{Table: t.table}
		if t.bytes > 0 {
			size.EstimatedBytes = previewBytes(t.bytes)
		}
		sizes = append(sizes, size)
	}
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: statements,
			TableSizes: sizes,
		}},
	})
}

// PreviewCommentPlanBlocked renders a sample plan containing a statement the
// engine deterministically refuses (execution-mode verdict "blocked").
func PreviewCommentPlanBlocked() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `tenant_id`)",
					"ALTER TABLE `orders` ADD CONSTRAINT `fk_orders_user` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`)",
					"ALTER TABLE `orders` ADD COLUMN `notes` TEXT",
				},
				Refused: map[string]bool{
					"ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `tenant_id`)":                              true,
					"ALTER TABLE `orders` ADD CONSTRAINT `fk_orders_user` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`)": true,
				},
			},
		},
		BlockedChanges: previewBlockedChanges(
			previewRefusedStatement("users", "ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `tenant_id`)", "dropping primary key is not supported. Direct execution is off for this database. Turn on `direct_execution` for it in the SchemaBot server config, then plan again."),
			previewRefusedStatement("orders", "ALTER TABLE `orders` ADD CONSTRAINT `fk_orders_user` FOREIGN KEY (`user_id`) REFERENCES `users` (`id`)", "adding foreign key constraints is not supported. Direct execution is off for this database. Turn on `direct_execution` for it in the SchemaBot server config, then plan again."),
		),
	})
}

// PreviewCommentPlanRefusedSchemaFiles renders a sample PostgreSQL plan where
// two schema files widen a serial key to bigserial, which the planner refuses
// as written until each sequence is widened on the target, and a third adds a
// column. Each refused file blocks its table under Cannot apply with its file
// and fix, and the third file's statement still shows.
func PreviewCommentPlanRefusedSchemaFiles() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "public",
			Statements: []string{"ALTER TABLE public.posts ADD COLUMN title text"},
		}},
		BlockedChanges: previewBlockedChanges(
			previewBlockedChange("accounts", `public/accounts.sql: unsupported schema change: column "id" owns a sequence of type integer, and the file declares it bigserial. Changing the column's type rewrites the table, which SchemaBot's PostgreSQL support does not run yet, and it never retypes the column's sequence. Make both changes outside SchemaBot through a separately reviewed process: change the column to bigint, and run ALTER SEQUENCE public.accounts_id_seq AS bigint. Then plan again.`),
			previewBlockedChange("ledgers", `public/ledgers.sql: unsupported schema change: column "id" owns a sequence of type integer, and the file declares it bigserial. Changing the column's type rewrites the table, which SchemaBot's PostgreSQL support does not run yet, and it never retypes the column's sequence. Make both changes outside SchemaBot through a separately reviewed process: change the column to bigint, and run ALTER SEQUENCE public.ledgers_id_seq AS bigint. Then plan again.`),
		),
	})
}

// PreviewCommentPlanBlockedPostgres renders a sample PostgreSQL plan whose
// refused table carries two independent causes — a planner refusal whose
// remedy is a numbered recipe, and the native-safe size ceiling — so the
// plan comment lists both at plan time, before any apply is attempted.
func PreviewCommentPlanBlockedPostgres() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      false,
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE users ALTER COLUMN email TYPE citext",
					"ALTER TABLE orders ADD COLUMN notes text",
				},
				Refused: map[string]bool{"ALTER TABLE users ALTER COLUMN email TYPE citext": true},
			},
		},
		BlockedChanges: previewBlockedChanges(previewRefusedStatement("users", "ALTER TABLE users ALTER COLUMN email TYPE citext", engine.JoinBlockedCauses([]string{
			engine.BlockedCauseWithSteps(`statement for table "users" is refused: it changes the type of a column that view "public"."user_emails" reads. Outside SchemaBot, in one transaction:`, []string{
				"Drop the view.",
				"Change the column.",
				"Recreate the view, restoring the view's grants, comment, owner, options such as security_barrier and security_invoker, rules, INSTEAD OF triggers, and column defaults.",
				"Commit, then plan again.",
			}),
			`statement for table "users": the table is 2.0 GiB with its indexes, over the 1.0 GiB limit SchemaBot sets for a change that reads or rewrites every row under a lock, not a PostgreSQL limit. Raise postgres.native_safe_table_size_limit_bytes to change a table this size, then plan again`,
		}))),
	})
}

// PreviewCommentPlanBlockedOneOfSeveral renders a PostgreSQL plan that adds
// three columns and an index to posts, where only the column with a volatile
// default is refused. The refusal names that statement and says the table's
// other statements apply once it is out of the plan.
func PreviewCommentPlanBlockedOneOfSeveral() string {
	statements := []string{
		"ALTER TABLE public.posts ADD COLUMN extra hstore",
		"ALTER TABLE public.posts ADD COLUMN ext_id uuid DEFAULT uuid_generate_v4()",
		"CREATE INDEX CONCURRENTLY posts_title_trgm ON public.posts USING gin (title gin_trgm_ops)",
	}
	refused := previewRefusedStatement("posts", statements[1], `statement for table "posts": the change needs a full copy of the table, which SchemaBot's PostgreSQL support does not run yet. `+
		"Reach the same schema without rewriting the table, such as a new column filled in batches, or make this change outside SchemaBot")
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "public",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		DatabaseType: "postgres",
		Changes:      []KeyspaceChangeData{{Keyspace: "public", Statements: statements, Refused: map[string]bool{statements[1]: true}}},
		BlockedChanges: previewBlockedChanges(
			&apitypes.TableChangeResponse{TableName: "posts", DDL: statements[0]},
			refused,
			&apitypes.TableChangeResponse{TableName: "posts", DDL: statements[2]},
		),
	})
}

// PreviewCommentPlanUnsafe renders a sample plan whose changes the unsafe gate
// holds until the apply carries --allow-unsafe. The footer states that
// requirement under the plain command, which never carries the flag itself.
func PreviewCommentPlanUnsafe() string {
	return RenderPlanComment(previewUnsafePlanData())
}

// previewUnsafePlanData is a plan with one unsafe change, a dropped column.
func previewUnsafePlanData() PlanCommentData {
	return PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `orders` DROP COLUMN `legacy_ref`;",
					"ALTER TABLE `refunds` ADD COLUMN `reason_code` varchar(32) NULL;",
				},
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "orders", Reason: "DROP COLUMN discards the column's data", DDL: "ALTER TABLE `orders` DROP COLUMN `legacy_ref`;"},
		},
	}
}

// PreviewCommentPlanManyUnsafeChanges renders a sample plan whose unsafe list
// is long and mixes destructive drops of a table, a column and an index with
// findings that destroy nothing: the drops lead the list, the rest fold past
// the first findings, and the apply instruction numbers each drop's safety
// step ahead of the consent.
func PreviewCommentPlanManyUnsafeChanges() string {
	timestamp := func(column string) string {
		return "Column `" + column + "` uses `TIMESTAMP` which overflows on 2038-01-19."
	}
	var statements []string
	var unsafe []UnsafeChangeData
	for _, table := range []string{"loans", "refunds", "ledger"} {
		statements = append(statements, "CREATE TABLE `"+table+"` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `created_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  `updated_at` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;")
		unsafe = append(unsafe,
			UnsafeChangeData{Table: table, Reason: timestamp("created_at"), ChangeType: "create"},
			UnsafeChangeData{Table: table, Reason: timestamp("updated_at"), ChangeType: "create"},
		)
	}
	statements = append(statements,
		"ALTER TABLE `transfer_events` DROP COLUMN `legacy_ref`;",
		"ALTER TABLE `payouts` DROP INDEX `idx_payouts_status`;",
		"DROP TABLE `refund_backfill`;",
	)
	unsafe = append(unsafe,
		UnsafeChangeData{Table: "transfer_events", Reason: "DROP COLUMN discards the column's data", ChangeType: "alter", DDL: "ALTER TABLE `transfer_events` DROP COLUMN `legacy_ref`;"},
		UnsafeChangeData{Table: "payouts", Reason: "DROP INDEX removes the index", ChangeType: "alter", DDL: "ALTER TABLE `payouts` DROP INDEX `idx_payouts_status`;"},
		UnsafeChangeData{Table: "refund_backfill", Reason: "DROP TABLE removes all data", ChangeType: "drop", DDL: "DROP TABLE `refund_backfill`;"},
	)
	return RenderPlanComment(PlanCommentData{
		Database:         "testapp",
		SchemaName:       "testapp",
		Environment:      "staging",
		HeadSHA:          previewHeadSHA,
		Repository:       previewRepository,
		RequestedBy:      previewRequestedBy,
		IsMySQL:          true,
		DatabaseType:     "mysql",
		Changes:          []KeyspaceChangeData{{Keyspace: "testapp", Statements: statements}},
		HasUnsafeChanges: true,
		UnsafeChanges:    unsafe,
	})
}

// PreviewCommentPlanAttributedChange renders a sample plan whose destructive
// changes target tables another open pull request applied but has not merged
// yet, so each finding that undoes an owner's work is annotated with that
// owner: the dropped column is one the owner added, and the dropped table is
// one the owner created.
func PreviewCommentPlanAttributedChange() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `orders` DROP COLUMN `notes`;",
					"DROP TABLE `reconcile_state`;",
				},
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "orders", Reason: "DROP COLUMN discards the column's data", DDL: "ALTER TABLE `orders` DROP COLUMN `notes`"},
			{Table: "reconcile_state", Reason: "DROP TABLE removes all data", DDL: "DROP TABLE `reconcile_state`"},
		},
		AttributedChanges: []AttributedChangeData{
			{
				Table: "orders", Repository: previewRepository, PullRequest: 4820,
				OwnerChanges: &ddl.ObjectChanges{Added: []ddl.SchemaObject{{Kind: ddl.ObjectColumn, Name: "notes"}}},
			},
			{
				Table: "reconcile_state", Repository: previewRepository, PullRequest: 4821,
				OwnerChanges: &ddl.ObjectChanges{Added: []ddl.SchemaObject{{Kind: ddl.ObjectTable, Name: "reconcile_state"}}},
			},
		},
	})
}

// PreviewCommentPlanDirect renders a sample locked apply comment for a plan
// whose refused statement the direct execution policy routes to native MySQL
// DDL (execution-mode verdict "direct"), showing the disclosure of how it runs.
// The policy approves the change, so the apply runs without a confirmation.
func PreviewCommentPlanDirect() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		IsLocked:     true,
		LockOwner:    previewRepository + "#42",
		LockAcquired: "2026-01-15 14:30:00 UTC",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `tenant_id`)",
					"ALTER TABLE `orders` ADD COLUMN `notes` TEXT",
				},
			},
		},
		DirectChanges: []DirectChangeData{
			{Table: "users", Reason: "the table has ~1,240 rows"},
		},
	})
}

// PreviewCommentPlanCopyDiscarded renders a sample plan comment for a plan
// whose apply will throw away an unfinished copy already on the target, showing
// what the operator would lose by applying while that decision is still theirs.
func PreviewCommentPlanCopyDiscarded() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`);",
				},
			},
		},
		DiscardedCopies: []ExistingCopyData{
			{
				Namespace: "testapp",
				Tables:    []string{"orders"},
				Reason:    "statement_differs",
				Age:       "3h 12m",
				Statement: "ALTER TABLE `orders` ADD INDEX `idx_user_created` (`user_id`, `created_at`)",
			},
		},
	})
}

// PreviewCommentPlanCopyDiscardedPaused renders the discard on the locked
// comment of an automatic apply that stopped for confirmation because of it.
// The copy is still on the target and confirming is what destroys it, so the
// section warns and names the remedy.
func PreviewCommentPlanCopyDiscardedPaused() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		IsLocked:     true,
		LockOwner:    previewRepository + "#42",
		LockAcquired: "2026-01-15 14:30:00 UTC",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`);",
				},
			},
		},
		DiscardedCopies: []ExistingCopyData{
			{
				Namespace: "testapp",
				Tables:    []string{"orders"},
				Reason:    "statement_differs",
				Age:       "3h 12m",
				Statement: "ALTER TABLE `orders` ADD INDEX `idx_user_created` (`user_id`, `created_at`)",
			},
		},
		PendingManualConfirmation: true,
	})
}

// PreviewCommentPlanCopyDiscardedStopped renders the same discard on the
// comment that stops an apply the operator confirmed themselves, when a copy
// appeared after the comment they confirmed was posted. Nothing automatic was
// in flight, so the notice names their own apply as what stopped.
func PreviewCommentPlanCopyDiscardedStopped() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		IsLocked:     true,
		LockOwner:    previewRepository + "#42",
		LockAcquired: "2026-01-15 14:30:00 UTC",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`);",
				},
			},
		},
		DiscardedCopies: []ExistingCopyData{
			{
				Namespace: "testapp",
				Tables:    []string{"orders"},
				Reason:    "statement_differs",
				Age:       "3h 12m",
				Statement: "ALTER TABLE `orders` ADD INDEX `idx_user_created` (`user_id`, `created_at`)",
			},
		},
		PendingManualConfirmation: true,
	})
}

// PreviewCommentPlanCopyDiscardedApplying renders the same discard on a
// comment that announces an apply already under way rather than asking for
// confirmation. Nothing is being asked of the reader and the copy is already
// gone, so the section is a record of what the apply threw away rather than a
// warning with a remedy.
//
// The copy-discard gate stops every automatic apply that would discard, so it
// is the paused rendering above that an operator meets in practice. This one is
// the shape the section takes on any locked comment carrying no confirmation
// request, and it is here so that shape stays correct: a comment posted after
// the copy is destroyed must not offer the remedy for saving it.
func PreviewCommentPlanCopyDiscardedApplying() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		IsLocked:     true,
		LockOwner:    previewRepository + "#42",
		LockAcquired: "2026-01-15 14:30:00 UTC",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`);",
				},
			},
		},
		DiscardedCopies: []ExistingCopyData{
			{
				Namespace: "testapp",
				Tables:    []string{"orders"},
				Reason:    "statement_differs",
				Age:       "3h 12m",
				Statement: "ALTER TABLE `orders` ADD INDEX `idx_user_created` (`user_id`, `created_at`)",
			},
		},
	})
}

// PreviewCommentPlanCopyAdopted renders a sample plan comment for a plan whose
// apply will resume an unfinished copy already on the target rather than
// starting it over.
func PreviewCommentPlanCopyAdopted() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`);",
					"ALTER TABLE `products` ADD COLUMN `sku` varchar(64);",
				},
			},
		},
		AdoptedCopies: []ExistingCopyData{
			{
				Namespace: "testapp",
				Tables:    []string{"orders", "products"},
				Age:       "3h 12m",
			},
		},
	})
}

// PreviewCommentPlanCopyRunning renders a sample plan comment for a plan whose
// apply will join a copy still being made on the target. Nothing stopped, so
// there is nothing to pick back up: the apply resolves the operator onto work
// already in flight and keeps every row of it.
func PreviewCommentPlanCopyRunning() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`);",
					"ALTER TABLE `products` ADD COLUMN `sku` varchar(64);",
				},
			},
		},
		RunningCopies: []ExistingCopyData{
			{
				Namespace: "testapp",
				Tables:    []string{"orders", "products"},
				Age:       "4s",
				Running:   true,
			},
		},
	})
}

// PreviewCommentPlanBlockedPrivilege renders a sample plan whose new table has
// a foreign key to a table the target's user holds no REFERENCES privilege on.
// The reason matches the wording in pkg/engine/spirit (TestRefusalReason).
func PreviewCommentPlanBlockedPrivilege() string {
	ddl := "CREATE TABLE `orders` (`id` bigint unsigned NOT NULL AUTO_INCREMENT, `customer_id` bigint unsigned NOT NULL, PRIMARY KEY (`id`), " +
		"KEY `customer_id` (`customer_id`), CONSTRAINT `fk_orders_customer` FOREIGN KEY (`customer_id`) REFERENCES `customers` (`id`))"
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      []KeyspaceChangeData{{Keyspace: "testapp", Statements: []string{ddl}, Refused: map[string]bool{ddl: true}}},
		BlockedChanges: previewBlockedChanges(previewRefusedStatement("orders", ddl,
			"to create its foreign key, the MySQL user SchemaBot connects as needs the `REFERENCES` privilege on `testapp`.`customers`.")),
	})
}

// PreviewCommentApplyBlockedRejected renders a sample apply rejection for a
// plan containing statements the engine refuses. The table carries two
// independent causes — a planner refusal and the native-safe size ceiling —
// which is a PostgreSQL shape: that engine's size gate adds its cause to a
// step the planner already refused, so both reach the operator at once.
func PreviewCommentApplyBlockedRejected() string {
	return RenderBlockedChangesApplyRejected(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      false,
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE users ADD COLUMN order_ref text UNIQUE",
					"ALTER TABLE orders ADD COLUMN notes text",
				},
				Refused: map[string]bool{"ALTER TABLE users ADD COLUMN order_ref text UNIQUE": true},
			},
		},
		BlockedChanges: previewBlockedChanges(previewRefusedStatement("users", "ALTER TABLE users ADD COLUMN order_ref text UNIQUE", engine.JoinBlockedCauses([]string{
			`statement for table "users": adds a column together with a constraint, which builds or checks the constraint while the table is locked. Add the column without the constraint and apply it. Then add the constraint with a name as its own change`,
			`statement for table "users": the table is 2.0 GiB with its indexes, over the 1.0 GiB limit SchemaBot sets for a change that reads or rewrites every row under a lock, not a PostgreSQL limit. Raise postgres.native_safe_table_size_limit_bytes to change a table this size, then plan again`,
		}))),
	})
}

// PreviewCommentPlanTenant renders a tenant-targeted plan comment.
func PreviewCommentPlanTenant() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		Tenant:       "alpha",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      samplePlanChanges(),
	})
}

// PreviewCommentPlanNoChanges renders a sample plan comment with no changes detected.
func PreviewCommentPlanNoChanges() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      nil,
	})
}

// PreviewCommentPlanNoChangesEnumLabelKept renders a PostgreSQL plan with
// nothing to run whose enum types file dropped a live label, which stays on
// the type.
func PreviewCommentPlanNoChangesEnumLabelKept() string {
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "app", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		DatabaseType: "postgres",
		LintViolations: []LintViolationData{{
			Table:      "order_status",
			LinterName: presentation.LinterEnumLabelKept,
			Message:    `PostgreSQL cannot drop an enum label, so label 'paid' stays on enum type "public"."order_status", and rows can still hold it. Remove it from any code that still writes it`,
		}},
	})
}

// PreviewCommentPlanNoChangesInvalidIndexUndeclared renders a PostgreSQL plan
// with nothing to run whose table carries an invalid index no schema file
// declares: the old copy a cancelled REINDEX CONCURRENTLY left, which every
// write still updates.
func PreviewCommentPlanNoChangesInvalidIndexUndeclared() string {
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "app", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		DatabaseType: "postgres",
		LintViolations: []LintViolationData{{
			Table:      "orders",
			LinterName: presentation.LinterInvalidIndexUndeclared,
			Message: "Invalid index `public.orders_status_idx_ccold` is not in any schema file, so this plan leaves it in place. " +
				"It is a copy a cancelled REINDEX CONCURRENTLY of `public.orders_status_idx` left behind. " +
				"Every write to the table still updates it. " +
				"It only duplicates that index, so drop it with DROP INDEX CONCURRENTLY public.orders_status_idx_ccold.",
		}},
	})
}

// PreviewCommentPlanBaseSchemaChanged renders a plan of a branch that is
// missing a newer change its base branch made to the environment's schema.
func PreviewCommentPlanBaseSchemaChanged() string {
	data := previewPlanData()
	data.BaseSchema = &BaseSchemaData{BaseBranch: "main", ChangedPaths: []string{"schema/staging"}}
	return RenderPlanComment(data)
}

// PreviewCommentPlanReplanChanged renders the plan comment the merge gate
// posts when another PR's apply changed what this PR's plan would run: it
// replaces the PR's earlier plan comment for the environment and says what
// differs from it.
func PreviewCommentPlanReplanChanged() string {
	data := previewPlanData()
	data.RequestedBy = ""
	data.ScopedDatabase = data.Database
	data.PlanChangedCause = &PausedApplyCauseData{
		Heading: "The database changed since this PR's plan at 2026-03-14 10:30 UTC, so this plan differs from it",
		Entries: []string{"`products` (alter) is new"},
	}
	return RenderPlanComment(data)
}

// PreviewCommentPlanBaseSchemaUnverified renders a plan whose base branch
// could not be checked for newer changes to the environment's schema.
func PreviewCommentPlanBaseSchemaUnverified() string {
	data := previewPlanData()
	data.BaseSchema = &BaseSchemaData{BaseBranch: "main", Unverified: true}
	return RenderPlanComment(data)
}

// previewFreezeEnd is when the preview freezes end.
var previewFreezeEnd = time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)

// PreviewCommentPlanFrozen renders a plan of a change a freeze in effect
// covers, under the default override policy: the apply would be refused now.
func PreviewCommentPlanFrozen() string {
	data := previewPlanData()
	data.Freezes = &PlanFreezeNotice{
		InEffect:         []RefusingFreeze{{ID: "freeze-3f9a1c2e7b4d8a06", Reason: "Holiday code freeze", EndsAt: &previewFreezeEnd}},
		OverrideOnReason: true,
	}
	return RenderPlanComment(data)
}

// PreviewCommentPlanFrozenUnsafe renders a plan of a frozen change that also
// carries an unsafe change: the --allow-unsafe instruction leads into the
// command that already carries --override, so one apply gives both consents.
func PreviewCommentPlanFrozenUnsafe() string {
	data := previewUnsafePlanData()
	data.Freezes = &PlanFreezeNotice{
		InEffect:         []RefusingFreeze{{ID: "freeze-3f9a1c2e7b4d8a06", Reason: "Holiday code freeze", EndsAt: &previewFreezeEnd}},
		OverrideOnReason: true,
	}
	return RenderPlanComment(data)
}

// PreviewCommentPlanFrozenDatabase renders a plan of a change a freeze of its
// one database covers: the notice names the database, not the whole
// environment, and the table shows each freeze's scope.
func PreviewCommentPlanFrozenDatabase() string {
	data := previewPlanData()
	data.Freezes = &PlanFreezeNotice{
		InEffect: []RefusingFreeze{{
			ID: "freeze-3f9a1c2e7b4d8a06", Reason: "Data repair on testapp", EndsAt: &previewFreezeEnd,
			Scope: ui.FreezeScope{Databases: []string{"testapp"}},
		}},
		OverrideOnReason: true,
	}
	return RenderPlanComment(data)
}

// PreviewCommentPlanFreezeScheduled renders a plan of a change a scheduled
// code freeze will cover once it starts.
func PreviewCommentPlanFreezeScheduled() string {
	data := previewPlanData()
	data.Freezes = &PlanFreezeNotice{
		Scheduled: []ScheduledFreeze{{
			ID: "freeze-8c41d2e9a7f03b56", Reason: "Holiday code freeze",
			StartsAt: time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC), EndsAt: &previewFreezeEnd,
		}},
		OverrideOnReason: true,
	}
	return RenderPlanComment(data)
}

// PreviewCommentPlanFrozenApproval renders a plan of a frozen change on a
// server whose override policy needs a second approver.
func PreviewCommentPlanFrozenApproval() string {
	data := previewPlanData()
	data.Freezes = &PlanFreezeNotice{
		InEffect:  []RefusingFreeze{{ID: "freeze-3f9a1c2e7b4d8a06", Reason: "INC-1234: payments latency"}},
		Approvers: []string{"acme/freeze-approvers"},
	}
	return RenderPlanComment(data)
}

// PreviewCommentPlanRunningApply renders a plan made while an apply from
// another pull request is already running on the database: the footer links
// that pull request and replaces the apply instruction with the command to plan
// again once it finishes.
func PreviewCommentPlanRunningApply() string {
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "testapp", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		IsMySQL: true, DatabaseType: "mysql",
		RunningApply: &RunningApplyNotice{ApplyID: "apply-9f2c41d7a3b8e605", State: "running", Repository: previewRepository, PullRequest: 482},
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `orders` ADD INDEX `idx_status` (`status`)"},
		}},
	})
}

// PreviewCommentPlanDriftClean renders a plan comment whose review-time drift
// rollup confirmed the primary plan on every deployment (uniform clean line).
func PreviewCommentPlanDriftClean() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "production",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      samplePlanChanges(),
		DeploymentDrift: &DeploymentDriftData{
			Computed: true,
			Clean:    true,
			Deployments: []DeploymentDriftEntry{
				{Deployment: "eu", Primary: true, Class: "match"},
				{Deployment: "au", Class: "match"},
				{Deployment: "us", Class: "match"},
			},
			TableSizes: previewDriftTargetSizes(),
		},
	})
}

// PreviewCommentPlanDriftCleanBlocked renders a plan comment whose review-time
// drift rollup confirmed the primary plan on every deployment while one
// deployment carries a change its target will refuse at apply: the uniform
// clean line followed by a per-deployment breakdown naming that deployment.
func PreviewCommentPlanDriftCleanBlocked() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "production",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      samplePlanChanges(),
		DeploymentDrift: &DeploymentDriftData{
			Computed: true,
			Clean:    true,
			Deployments: []DeploymentDriftEntry{
				{Deployment: "eu", Primary: true, Class: "match"},
				{Deployment: "au", Class: "match", Blocked: 1},
				{Deployment: "us", Class: "match"},
			},
			TableSizes: previewDriftTargetSizes(),
		},
	})
}

// previewDriftTargetSizes is each deployment's size for the table the drift
// previews' plan indexes. A clean rollup carries every target's sizes, since
// every target was planned.
func previewDriftTargetSizes() []TargetTableSize {
	return []TargetTableSize{
		previewTargetSize("eu", "products", 1_130_000_000),
		previewTargetSize("au", "products", 412_000_000),
		previewTargetSize("us", "products", 8_700_000_000),
	}
}

// PreviewCommentPlanDriftDetected renders a plan comment whose review-time drift
// rollup found deployments that no longer match the primary plan: a
// per-deployment breakdown naming the matching, diverged, and errored targets.
func PreviewCommentPlanDriftDetected() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "production",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      samplePlanChanges(),
		DeploymentDrift: &DeploymentDriftData{
			Computed: true,
			Clean:    false,
			Deployments: []DeploymentDriftEntry{
				{Deployment: "eu", Primary: true, Class: "match"},
				{Deployment: "au", Class: "diverged", Detail: "1 unexpected, 2 missing change(s) vs this plan"},
				{Deployment: "us", Class: "errored", Detail: "diff failed (see the server logs)"},
			},
		},
	})
}

// previewRolloutMembers is the three independent targets the rollout previews
// below are rendered for, in rollout order with the primary target first.
func previewRolloutMembers() []DeploymentDriftEntry {
	return []DeploymentDriftEntry{
		{Deployment: "us", Target: "testapp_1", Primary: true, Class: "planned"},
		{Deployment: "us", Target: "testapp_2", Class: "planned"},
		{Deployment: "us", Target: "testapp_3", Class: "planned"},
	}
}

// PreviewCommentPlanRolloutConverging renders a plan comment for a rollout of
// independent targets partway through converging: the primary target and one
// other still need the change, and the third already holds it. The plan renders
// under the two targets that run it, and the third is named as already there.
func PreviewCommentPlanRolloutConverging() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "production",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      samplePlanChanges(),
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: previewRolloutMembers(),
			Plans: []DeploymentPlanGroup{
				{Members: []string{"us/testapp_1", "us/testapp_2"}, Primary: true, Changes: samplePlanChanges()},
				{Members: []string{"us/testapp_3"}},
			},
		},
	})
}

// PreviewCommentPlanRolloutConvergedPrimary renders a plan comment for a rollout
// whose primary target already holds the desired schema while other targets do
// not. The primary target has no plan to show, so the comment renders the plan
// of the targets still missing the change and names the primary target as
// already there.
func PreviewCommentPlanRolloutConvergedPrimary() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "production",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      nil,
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: previewRolloutMembers(),
			Plans: []DeploymentPlanGroup{
				{Members: []string{"us/testapp_1"}, Primary: true},
				{Members: []string{"us/testapp_2", "us/testapp_3"}, Changes: samplePlanChanges()},
			},
		},
	})
}

// PreviewCommentPlanRolloutCopyDiscardedPaused renders the locked comment of
// an automatic apply on a rollout of independent targets that stopped for
// confirmation because applying throws away an unfinished copy on a target
// other than the primary. The copy is named under the plan of the target it
// is on, and confirming runs every target's plan, that one included.
func PreviewCommentPlanRolloutCopyDiscardedPaused() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "production",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		IsLocked:     true,
		LockOwner:    previewRepository + "#42",
		LockAcquired: "2026-01-15 14:30:00 UTC",
		Changes:      samplePlanChanges(),
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: previewRolloutMembers(),
			Plans: []DeploymentPlanGroup{
				{Members: []string{"us/testapp_1", "us/testapp_2", "us/testapp_3"}, Primary: true, Changes: samplePlanChanges()},
			},
			DiscardedCopies: []TargetExistingCopy{{
				Target: "us/testapp_3",
				Copy: ExistingCopyData{
					Namespace: "testapp",
					Tables:    []string{"products"},
					Reason:    "statement_differs",
					Age:       "3h 12m",
					Statement: "ALTER TABLE `products` ADD INDEX `idx_category` (`category`)",
				},
			}},
		},
		PendingManualConfirmation: true,
	})
}

// PreviewCommentPlanNarrowedToShards renders a plan of production narrowed to
// shard -80 with --shard: the metadata line names the shard, and the apply it
// offers carries the same --shard.
func PreviewCommentPlanNarrowedToShards() string {
	data := previewPlanData()
	data.Environment = "production"
	data.Shards = []string{"-80"}
	return RenderPlanComment(data)
}

// PreviewCommentPlanRolloutWide renders a plan comment for a 32-target rollout
// where 4 targets already hold the tables and 28 new targets are about to
// create them. The 28 targets' names sit in a collapsed grid. Lint names the
// targets that raised a finding once above the findings they share, names no
// targets for the finding every target raised, and keeps the names of a
// finding's targets on its own line when it is alone in its set.
func PreviewCommentPlanRolloutWide() string {
	return previewPlanRolloutWide(32)
}

// PreviewCommentPlanRolloutWider renders the same rollout across 128 targets,
// where the 124 new targets' names fill a longer collapsed grid and are still
// named once in the lint section.
func PreviewCommentPlanRolloutWider() string {
	return previewPlanRolloutWide(128)
}

// previewPlanRolloutWide renders a rollout of total targets where the first 4
// already hold the tables and the rest are about to create them.
func previewPlanRolloutWide(total int) string {
	var deployments []DeploymentDriftEntry
	var existing, created []string
	for n := 1; n <= total; n++ {
		target := fmt.Sprintf("testapp_%03d", n)
		deployments = append(deployments, DeploymentDriftEntry{Deployment: "us", Target: target, Primary: n == 1, Class: "planned"})
		if n <= 4 {
			existing = append(existing, "us/"+target)
		} else {
			created = append(created, "us/"+target)
		}
	}
	const sharedTimestamp = `Column "created_at" uses "TIMESTAMP" which overflows on 2038-01-19. Consider using "DATETIME" instead.`
	alter := []KeyspaceChangeData{{
		Keyspace:   "testapp",
		Statements: []string{"ALTER TABLE `orders` ADD COLUMN `notes` varchar(255) NULL;"},
	}}
	create := []KeyspaceChangeData{{
		Keyspace: "testapp",
		Statements: []string{
			"CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `email` varchar(255) NOT NULL,\n  `last_login_at` timestamp NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
			"CREATE TABLE `orders` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `user_id` bigint NOT NULL,\n  `notes` varchar(255) NULL,\n  `created_at` timestamp DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY (`id`),\n  INDEX `idx_user_status` (`user_id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
		},
	}}
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      alter,
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: deployments,
			Plans: []DeploymentPlanGroup{
				{Members: existing, Primary: true, Changes: alter, LintViolations: []LintViolationData{
					{Message: sharedTimestamp, Table: "orders", LinterName: "has_timestamp"},
					{Message: `Index "idx_user" on column "user_id" is redundant - covered by index "idx_user_status" on columns ("user_id", "status")`, Table: "orders", LinterName: "redundant_indexes"},
					{Message: `AUTO_INCREMENT value 1932735283 is above 85% of the capacity (2147483647) of the auto-inc column's "int" data type`, Table: "orders", LinterName: "auto_inc_capacity"},
				}},
				{Members: created, Changes: create, LintViolations: []LintViolationData{
					{Message: sharedTimestamp, Table: "orders", LinterName: "has_timestamp"},
					{Message: `Column "last_login_at" uses "TIMESTAMP" which overflows on 2038-01-19. Consider using "DATETIME" instead.`, Table: "users", LinterName: "has_timestamp"},
				}},
			},
		},
	})
}

// PreviewCommentPlanRolloutTargetRows renders a plan comment for a rollout of
// 200 targets that each carry a leftover index of their own to drop, so no two
// targets share a plan. A section per target would not fit in
// one comment, so each target is a row naming its schema, what its plan
// changes, and the stored plan to print, and the copy applying discards on one
// target is still disclosed under that target's heading.
func PreviewCommentPlanRolloutTargetRows() string {
	return previewPlanRolloutTargetRows(200)
}

// previewPlanRolloutTargetRows renders a rollout of total targets where
// target n holds the database as schema shop_n and runs its own plan: a new
// table and a drop of its leftover index idx_legacy_n, which is unsafe.
func previewPlanRolloutTargetRows(total int) string {
	return RenderPlanComment(planRolloutTargetRowsData(total))
}

// planRolloutTargetRowsData is the plan previewPlanRolloutTargetRows renders.
func planRolloutTargetRowsData(total int) PlanCommentData {
	changes := func(n int) []KeyspaceChangeData {
		return []KeyspaceChangeData{{
			Keyspace: fmt.Sprintf("shop_%03d", n),
			Statements: []string{
				// Each target's statements differ, so no statement is shared
				// across targets and the rollout keeps a plan per target.
				fmt.Sprintf("CREATE TABLE `refunds` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `order_id` bigint unsigned NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='refunds for shop %03d';", n),
				fmt.Sprintf("ALTER TABLE `orders` DROP INDEX `idx_legacy_%03d`;", n),
			},
		}}
	}
	unsafe := func(n int) []UnsafeChangeData {
		return []UnsafeChangeData{{
			Table:      "orders",
			Reason:     fmt.Sprintf("Index `idx_legacy_%03d` on columns (`status`) should be made invisible before dropping", n),
			DDL:        fmt.Sprintf("ALTER TABLE `orders` DROP INDEX `idx_legacy_%03d`", n),
			ChangeType: "drop",
		}}
	}
	var deployments []DeploymentDriftEntry
	var plans []DeploymentPlanGroup
	for n := 1; n <= total; n++ {
		target := fmt.Sprintf("shop_%03d", n)
		deployments = append(deployments, DeploymentDriftEntry{Deployment: "us", Target: target, Primary: n == 1, Class: "planned"})
		plans = append(plans, DeploymentPlanGroup{
			Members:       []string{"us/" + target},
			Primary:       n == 1,
			Changes:       changes(n),
			PlanID:        fmt.Sprintf("plan_%03d", n),
			UnsafeChanges: unsafe(n),
		})
	}
	return PlanCommentData{
		Database:         "shop",
		SchemaName:       "shop_001",
		Environment:      "production",
		HeadSHA:          previewHeadSHA,
		Repository:       previewRepository,
		RequestedBy:      previewRequestedBy,
		IsMySQL:          true,
		DatabaseType:     "mysql",
		Changes:          changes(1),
		PlanID:           "plan_001",
		HasUnsafeChanges: true,
		UnsafeChanges:    unsafe(1),
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: deployments,
			Plans:       plans,
			DiscardedCopies: []TargetExistingCopy{{
				Target: "us/shop_007",
				Copy: ExistingCopyData{
					Namespace: "shop_007",
					Tables:    []string{"orders"},
					Reason:    "statement_differs",
					Age:       "3h 12m",
					Statement: "ALTER TABLE `orders` ADD INDEX `idx_created_at` (`created_at`)",
				},
			}},
		},
	}
}

// PreviewCommentPlanRolloutOwnSchemas renders a plan comment for a rollout of
// 40 targets that each hold the database under a schema of their own and run
// the same DDL. The DDL renders once, and a collapsed table names the schema
// each target runs it under, the way every shard of a keyspace shares one plan.
func PreviewCommentPlanRolloutOwnSchemas() string {
	var deployments []DeploymentDriftEntry
	var members, namespaces []string
	for n := 1; n <= 40; n++ {
		target := fmt.Sprintf("shop-%03d", n)
		deployments = append(deployments, DeploymentDriftEntry{Deployment: "us", Target: target, Primary: n == 1, Class: "planned"})
		members = append(members, "us/"+target)
		namespaces = append(namespaces, fmt.Sprintf("shop_%d_production", n))
	}
	alter := []KeyspaceChangeData{{
		Keyspace:   namespaces[0],
		Statements: []string{"ALTER TABLE `orders` ADD COLUMN `gift_note` varchar(255) NULL;"},
	}}
	return RenderPlanComment(PlanCommentData{
		Database:     "shop",
		SchemaName:   "shop",
		Environment:  "production",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      alter,
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: deployments,
			Plans: []DeploymentPlanGroup{
				{Members: members, MemberNamespaces: namespaces, Primary: true, Changes: alter},
			},
		},
	})
}

// PreviewCommentPlanRolloutDistinctPlans renders a plan comment for a rollout of
// independent targets that need different work: the primary target and one
// other need the email column, and the third needs it with an index as well.
// Each target applies its own plan, so each plan renders under its targets.
func PreviewCommentPlanRolloutDistinctPlans() string {
	email := "ALTER TABLE `users` ADD COLUMN `email` varchar(255) NULL;"
	reviewed := []KeyspaceChangeData{{Keyspace: "testapp", Statements: []string{email}}}
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "production",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      reviewed,
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: previewRolloutMembers(),
			Plans: []DeploymentPlanGroup{
				{Members: []string{"us/testapp_1", "us/testapp_2"}, Primary: true, Changes: reviewed},
				{Members: []string{"us/testapp_3"}, Changes: []KeyspaceChangeData{{
					Keyspace:   "testapp",
					Statements: []string{email, "ALTER TABLE `users` ADD INDEX `idx_email` (`email`);"},
				}}},
			},
		},
	})
}

// PreviewCommentPlanRolloutTwoTargetTableSizes renders a plan comment for a
// rollout of two independent targets that run the same index builds. Each
// size line gives the total and names the target with the largest size, since
// the primary target is not always the one the build takes longest on.
func PreviewCommentPlanRolloutTwoTargetTableSizes() string {
	members := previewRolloutMembers()[:2]
	return previewRolloutTableSizes(members, []TargetTableSize{
		previewTargetSize("us/testapp_1", "orders", 610_000_000),
		previewTargetSize("us/testapp_1", "users", 95_000_000),
		previewTargetSize("us/testapp_2", "orders", 23_400_000_000),
		previewTargetSize("us/testapp_2", "users", 98_000_000),
	})
}

// PreviewCommentPlanRolloutTableSizes renders a plan comment for a rollout of
// three independent targets that run the same index builds. Each size line
// gives the total, the largest size with its target named, and the smallest,
// and names a target that reported no estimate, since the total then
// understates the table.
func PreviewCommentPlanRolloutTableSizes() string {
	return previewRolloutTableSizes(previewRolloutMembers(), []TargetTableSize{
		previewTargetSize("us/testapp_1", "orders", 610_000_000),
		previewTargetSize("us/testapp_1", "users", 95_000_000),
		previewTargetSize("us/testapp_2", "orders", 23_400_000_000),
		previewTargetSize("us/testapp_2", "users", 98_000_000),
		{Target: "us/testapp_3", Keyspace: "testapp", Size: TableSizeData{Table: "orders"}},
		previewTargetSize("us/testapp_3", "users", 104_000_000),
	})
}

// PreviewCommentPlanRolloutPrimaryTargetTableSizes renders a plan comment for
// a rollout whose third target could not be planned. The rollout carries no
// per-target sizes, so the section shows the primary plan's and names the
// primary target they were read from.
func PreviewCommentPlanRolloutPrimaryTargetTableSizes() string {
	members := previewRolloutMembers()
	members[2].Class = "errored"
	members[2].Detail = "diff failed (see the server logs)"
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "production",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{{
			Keyspace: "testapp",
			Statements: []string{
				"ALTER TABLE `orders` ADD INDEX `idx_created_at` (`created_at`);",
				"ALTER TABLE `users` ADD INDEX `idx_email` (`email`);",
			},
			TableSizes: []TableSizeData{
				{Table: "orders", EstimatedBytes: previewBytes(610_000_000)},
				{Table: "users", EstimatedBytes: previewBytes(95_000_000)},
			},
		}},
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: false, Independent: true,
			Deployments: members,
		},
	})
}

func previewTargetSize(target, table string, bytes int64) TargetTableSize {
	return TargetTableSize{Target: target, Keyspace: "testapp", Size: TableSizeData{Table: table, EstimatedBytes: &bytes}}
}

// previewRolloutTableSizes renders a rollout whose targets all run the same
// two index builds, with the given per-target sizes.
func previewRolloutTableSizes(members []DeploymentDriftEntry, sizes []TargetTableSize) string {
	var reviewedSizes []TableSizeData
	for _, ts := range sizes {
		if ts.Target == members[0].Deployment+"/"+members[0].Target {
			reviewedSizes = append(reviewedSizes, ts.Size)
		}
	}
	reviewed := []KeyspaceChangeData{{
		Keyspace: "testapp",
		Statements: []string{
			"ALTER TABLE `orders` ADD INDEX `idx_created_at` (`created_at`);",
			"ALTER TABLE `users` ADD INDEX `idx_email` (`email`);",
		},
		TableSizes: reviewedSizes,
	}}
	names := make([]string, 0, len(members))
	for _, m := range members {
		names = append(names, m.Deployment+"/"+m.Target)
	}
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "production",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      reviewed,
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: members,
			Plans:       []DeploymentPlanGroup{{Members: names, Primary: true, Changes: reviewed}},
			TableSizes:  sizes,
		},
	})
}

// PreviewCommentPlanDriftUnverified renders a plan comment whose review-time
// drift rollup could not be computed, so the plan check fails closed.
func PreviewCommentPlanDriftUnverified() string {
	return RenderPlanComment(PlanCommentData{
		Database:        "testapp",
		SchemaName:      "testapp",
		Environment:     "production",
		HeadSHA:         previewHeadSHA,
		Repository:      previewRepository,
		RequestedBy:     previewRequestedBy,
		IsMySQL:         true,
		DatabaseType:    "mysql",
		Changes:         samplePlanChanges(),
		DeploymentDrift: &DeploymentDriftData{Computed: false},
	})
}

// PreviewCommentNoManagedSchemaChanges renders the safe empty-diff comment when
// SchemaBot has no apply-owned state for the PR.
func PreviewCommentNoManagedSchemaChanges() string {
	return RenderNoManagedSchemaChanges(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-03-15 14:30:00",
		Environment: "staging",
		CommandName: action.Plan,
	})
}

// PreviewCommentNoManagedSchemaChangesChecksRefreshed renders the plan-command
// outcome for a PR with no managed schema changes and no apply-owned state:
// the SchemaBot checks were recreated as passing on the current head.
func PreviewCommentNoManagedSchemaChangesChecksRefreshed() string {
	return RenderNoManagedSchemaChangesChecksRefreshed(NoManagedSchemaChangesChecksRefreshedData{
		RequestedBy: previewRequestedBy,
		Repository:  previewRepository,
		HeadSHA:     previewHeadSHA,
	})
}

// PreviewCommentNoManagedSchemaChangesChecksRefreshedGatedOnTenants renders
// the aggregate-leader variant of the checks-refreshed comment: the refreshed
// check gates on tenant deployments' own checks for the touched schema paths.
func PreviewCommentNoManagedSchemaChangesChecksRefreshedGatedOnTenants() string {
	return RenderNoManagedSchemaChangesChecksRefreshed(NoManagedSchemaChangesChecksRefreshedData{
		RequestedBy:    previewRequestedBy,
		Repository:     previewRepository,
		HeadSHA:        previewHeadSHA,
		GatedOnTenants: true,
	})
}

// PreviewCommentSchemaReconciliationInProgress renders the reconciliation
// comment for a PR whose current diff no longer contains managed schema files
// while a stored apply from that PR is still running.
func PreviewCommentSchemaReconciliationInProgress() string {
	return RenderSupportChannelFooter(RenderSchemaChangeReconciliationRequired(SchemaChangeReconciliationData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-03-15 14:30:00",
		Items: []SchemaChangeReconciliationItem{
			{
				Database:    "testapp",
				Environment: "staging",
				ApplyID:     "apply-09f8ba28fb67492e",
				State:       state.Apply.Running,
				InProgress:  true,
			},
		},
	}), previewSupportChannel())
}

// PreviewCommentSchemaReconciliationCompleted renders the reconciliation
// comment for a PR whose current diff no longer contains managed schema files
// after a stored apply from that PR has completed.
func PreviewCommentSchemaReconciliationCompleted() string {
	return RenderSupportChannelFooter(RenderSchemaChangeReconciliationRequired(SchemaChangeReconciliationData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-03-15 14:30:00",
		Items: []SchemaChangeReconciliationItem{
			{
				Database:    "testapp",
				Environment: "staging",
				ApplyID:     "apply-09f8ba28fb67492e",
				State:       state.Apply.Completed,
			},
		},
	}), previewSupportChannel())
}

// PreviewCommentHelp renders the help command reference comment.
func PreviewCommentHelp() string {
	return RenderHelpComment()
}

// PreviewCommentAgentHint renders a sample plan comment as a deployment that
// configures an agent hint sends it.
func PreviewCommentAgentHint() string {
	data := previewPlanData()
	data.AgentHint = "Agents: fetch the SchemaBot command reference by commenting `schemabot help`."
	return RenderPlanComment(data)
}

// PreviewCommentSupportChannel renders a sample error comment with a support-channel footer.
func PreviewCommentSupportChannel() string {
	return "### Invalid command\n\n" +
		RenderSupportChannelFooter(RenderInvalidCommand(), previewSupportChannel()) +
		"\n\n### Apply failure\n\n" +
		RenderSupportChannelFooter(PreviewCommentApplyFailed(), previewSupportChannel())
}

// PreviewCommentOversized renders the notice posted in place of a comment
// larger than GitHub accepts, with the support-channel footer it offers.
func PreviewCommentOversized() string {
	return RenderSupportChannelFooter(RenderOversizedComment(OversizedCommentData{
		Title:         "## Schema Change Apply — Staging",
		RenderedBytes: 84801,
		Environment:   "staging",
	}), previewSupportChannel())
}

// PreviewCommentErrorNoConfig renders the "no config found" error comment.
func PreviewCommentErrorNoConfig() string {
	return RenderNoConfig(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		Environment: "staging",
		CommandName: action.Plan,
	})
}

// PreviewCommentErrorMultiple renders the "multiple databases" error comment.
func PreviewCommentErrorMultiple() string {
	return RenderMultipleConfigs(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		Environment: "staging",
		CommandName: action.Plan,
		AvailableConfigs: []AvailableConfigData{
			{Database: "testapp", SchemaPath: "schema/testapp"},
			{Database: "payments", SchemaPath: "schema/payments"},
		},
	})
}

// PreviewCommentErrorNotFound renders the "database not found" error comment.
func PreviewCommentErrorNotFound() string {
	return RenderDatabaseNotFound(SchemaErrorData{
		RequestedBy:  previewRequestedBy,
		Timestamp:    "2026-01-15 14:30:00",
		Environment:  "staging",
		DatabaseName: "nonexistent-db",
		CommandName:  action.Plan,
	})
}

// PreviewCommentErrorNotFoundScoped renders the "database not found" error
// comment for a repository too large to search in full, where only the
// database's configured schema directories were probed.
func PreviewCommentErrorNotFoundScoped() string {
	return RenderDatabaseNotFound(SchemaErrorData{
		RequestedBy:  previewRequestedBy,
		Timestamp:    "2026-01-15 14:30:00",
		Environment:  "staging",
		DatabaseName: "payments",
		CommandName:  action.Plan,
		SearchedDirs: []string{"services/payments/schema", "services/payments/legacy-schema"},
	})
}

// PreviewCommentErrorDatabaseNotConfigured renders the error comment for a
// command naming a database the SchemaBot server has no configuration for.
func PreviewCommentErrorDatabaseNotConfigured() string {
	return RenderDatabaseNotConfigured(SchemaErrorData{
		RequestedBy:  previewRequestedBy,
		Timestamp:    "2026-01-15 14:30:00",
		Environment:  "staging",
		DatabaseName: "payments",
		CommandName:  action.Apply,
	})
}

// PreviewCommentErrorDatabaseNotRegistered renders the error comment the
// staging aggregate leader posts for an unscoped command on a schemabot.yaml
// whose database it has not registered.
func PreviewCommentErrorDatabaseNotRegistered() string {
	return RenderDatabaseNotRegistered(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		Deployment:  "staging",
		CommandName: action.Plan,
		UnregisteredConfigs: []UnregisteredSchemaConfigData{
			{Database: "ledger", SchemaPath: "services/ledger/schema"},
		},
	})
}

// PreviewCommentErrorDatabasesNotRegistered renders the same error for a PR
// carrying several such schemabot.yaml files, which one reply names together.
func PreviewCommentErrorDatabasesNotRegistered() string {
	return RenderDatabaseNotRegistered(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		Deployment:  "staging",
		CommandName: action.Plan,
		UnregisteredConfigs: []UnregisteredSchemaConfigData{
			{Database: "ledger", SchemaPath: "services/ledger/schema"},
			{Database: "payments", SchemaPath: "services/payments/schema"},
		},
	})
}

// PreviewCommentErrorDatabaseRepoNotAllowed renders the error comment for a
// command naming a database the SchemaBot server configures for other
// repositories only.
func PreviewCommentErrorDatabaseRepoNotAllowed() string {
	return RenderDatabaseRepoNotAllowed(SchemaErrorData{
		RequestedBy:  previewRequestedBy,
		Timestamp:    "2026-01-15 14:30:00",
		Environment:  "staging",
		DatabaseName: "payments",
		CommandName:  action.Apply,
	})
}

// PreviewCommentErrorRepositoryTruncated renders the error comment for a
// database-scoped command on a repository whose tree GitHub truncated, where
// the server-side schema directories could not bound the search.
func PreviewCommentErrorRepositoryTruncated() string {
	return RenderRepositoryTreeTruncated(SchemaErrorData{
		RequestedBy:  previewRequestedBy,
		Timestamp:    "2026-01-15 14:30:00",
		Environment:  "staging",
		DatabaseName: "payments",
		CommandName:  action.Apply,
	})
}

// PreviewCommentErrorInvalid renders the "invalid config" error comment.
func PreviewCommentErrorInvalid() string {
	return RenderInvalidConfig(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		Environment: "staging",
		CommandName: action.Plan,
	})
}

// PreviewCommentErrorGeneric renders a generic plan failure error comment.
func PreviewCommentErrorGeneric() string {
	return RenderGenericError(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		Environment: "staging",
		CommandName: action.Plan,
		ErrorDetail: "failed to fetch repository contents: API rate limit exceeded",
	})
}

// PreviewCommentErrorGenericAutoPlan renders the plan failure error comment
// for a system-triggered auto-plan: no requesting user and no single target
// environment, so the header shows the deployment's environment scope.
func PreviewCommentErrorGenericAutoPlan() string {
	return RenderGenericError(SchemaErrorData{
		Timestamp:    "2026-01-15 14:30:00",
		Environments: []string{"staging"},
		CommandName:  action.Plan,
		ErrorDetail:  "failed to fetch repository contents: API rate limit exceeded",
	})
}

// PreviewCommentNothingToCancel renders the reply to a cancel of a schema
// change that already completed: nothing is left to cancel.
func PreviewCommentNothingToCancel() string {
	return RenderNothingToControl(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		Environment: "staging",
		CommandName: action.Cancel,
		ErrorDetail: "Schema change already completed, so there is nothing to cancel.",
	})
}

// PreviewCommentNothingToStop renders the reply to a stop of a schema change
// that is already stopped, which names the start that resumes it.
func PreviewCommentNothingToStop() string {
	return RenderNothingToControl(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		Environment: "staging",
		CommandName: action.Stop,
		ErrorDetail: "Apply `apply-a1b2c3d4e5f6` is already stopped. To resume it, comment `schemabot start apply-a1b2c3d4e5f6 -e staging`.",
	})
}

// PreviewCommentStoppedAfterStart renders the reply to a start that reached
// SchemaBot after a stop sent later than it: the stop wins, and the reply
// names the new start that resumes the schema change.
func PreviewCommentStoppedAfterStart() string {
	return RenderNothingToControl(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		Environment: "staging",
		CommandName: action.Start,
		ErrorDetail: "A stop sent after this start keeps apply `apply-a1b2c3d4e5f6` stopped. To resume it, comment `schemabot start apply-a1b2c3d4e5f6 -e staging` again.",
	})
}

// PreviewCommentStoppedAfterStartResumed renders the reply to a start that a
// later stop refused, when a start sent after that stop has already resumed
// the schema change: the reply says so and offers no start.
func PreviewCommentStoppedAfterStartResumed() string {
	return RenderNothingToControl(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		Environment: "staging",
		CommandName: action.Start,
		ErrorDetail: "A stop was sent after this start, so SchemaBot did not run it. Apply `apply-a1b2c3d4e5f6` is now `running`. The PR progress comment shows where it is.",
	})
}

// PreviewCommentCommandOutcomeUnknown renders the answer to a command whose
// driver stopped before it recorded what the command did.
func PreviewCommentCommandOutcomeUnknown() string {
	return RenderCommandOutcomeUnknown(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-01-15 14:30:00",
		CommandName: action.Unlock,
		ErrorDetail: "SchemaBot stopped before it recorded whether this command finished. " +
			"Check the latest SchemaBot comments on this PR for its result before you comment the command again.",
	})
}

// PreviewCommentStartCheckpointExpired renders the reply to a start on a
// stopped schema change whose checkpoint expired: SchemaBot refuses the start
// and names the new apply that begins the row copy over.
func PreviewCommentStartCheckpointExpired() string {
	return RenderNothingToControl(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Timestamp:   "2026-03-23 09:00:00",
		Environment: "staging",
		CommandName: action.Start,
		ErrorDetail: presentation.CheckpointExpiredRefusal(previewResumeBy, "Start a new apply with `schemabot apply -e staging`."),
	})
}

// PreviewCommentMissingEnv renders the "missing -e flag" error comment.
func PreviewCommentMissingEnv() string {
	return RenderMissingEnv(action.Plan)
}

// PreviewCommentControlMissingEnv renders the reply to a control command that
// names an apply but omits -e.
func PreviewCommentControlMissingEnv() string {
	return RenderControlMissingEnv(action.Stop, "apply-a1b2c3d4e5f6", "staging")
}

// PreviewCommentInvalidCmd renders the "invalid command" error comment.
func PreviewCommentInvalidCmd() string {
	return RenderInvalidCommand()
}

// =============================================================================
// Apply Command Previews
// =============================================================================

// PreviewCommentApplyStarted renders a sample "apply started" notification.
func PreviewCommentApplyStarted() string {
	return RenderApplyStarted(ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: previewRequestedBy,
		ApplyID:     "apply-a1b2c3d4e5f6",
		State:       state.Apply.Pending,
	})
}

// PreviewCommentUnlockSuccess renders a sample "lock released" confirmation.
func PreviewCommentUnlockSuccess() string {
	return RenderUnlockSuccess("testapp", "staging", previewRequestedBy, nil)
}

// PreviewCommentUnlockAppliedChange renders a sample "lock released"
// confirmation on a PR whose schema change was applied and has not merged.
func PreviewCommentUnlockAppliedChange() string {
	return RenderUnlockSuccess("testapp", "staging", previewRequestedBy, &UnlockedAppliedChange{
		Applies:  []StandingApply{{ApplyID: "apply-a1b2c3d4e5f6", Environment: "staging"}},
		HolderPR: 42, ThisPR: true,
	})
}

// PreviewCommentUnlockRollbackKept renders a sample "lock released"
// confirmation on a PostgreSQL PR whose rollback kept the types its apply
// changed.
func PreviewCommentUnlockRollbackKept() string {
	return RenderUnlockSuccess("testapp", "staging", previewRequestedBy, &UnlockedAppliedChange{
		Applies:  []StandingApply{{ApplyID: "apply-a1b2c3d4e5f6", Environment: "staging", RollbackKept: true}},
		HolderPR: 42, ThisPR: true,
	})
}

// PreviewCommentApplyBlockedByOtherPR renders a sample "blocked by other PR" comment.
func PreviewCommentApplyBlockedByOtherPR() string {
	return RenderApplyBlockedByOtherPR(ApplyLockConflictData{
		Database:     "testapp",
		DatabaseType: "mysql",
		Environment:  "staging",
		RequestedBy:  previewRequestedBy,
		LockOwner:    "block/myapp#42",
		LockRepo:     "block/myapp",
		LockPR:       42,
		LockCreated:  sampleTime().Add(-2 * time.Hour),
		LockedApply:  LockedDatabaseApply{Checked: true},
	})
}

// PreviewCommentApplyBlockedByCLI renders a sample "blocked by CLI session" comment.
func PreviewCommentApplyBlockedByCLI() string {
	return RenderApplyBlockedByOtherPR(ApplyLockConflictData{
		Database:     "testapp",
		DatabaseType: "mysql",
		Environment:  "staging",
		RequestedBy:  previewRequestedBy,
		LockOwner:    "cli:jackjackbits@macbook.local",
		LockPR:       0,
		LockCreated:  sampleTime().Add(-30 * time.Minute),
	})
}

// PreviewCommentApplyInProgress renders a sample "apply already in progress" comment.
func PreviewCommentApplyInProgress() string {
	return RenderApplyInProgress(ApplyLockConflictData{
		Database:          "testapp",
		DatabaseType:      "mysql",
		Environment:       "staging",
		RequestedBy:       previewRequestedBy,
		ApplyID:           "apply-a1b2c3d4e5f6",
		ApplyState:        "running",
		ApplyAgainCommand: ApplyCommand("staging", "", ApplyCommandOptions{}),
	})
}

// PreviewCommentApplyInProgressLatestCommit renders a sample "apply already in
// progress" comment where the running apply is applying the PR's latest commit.
func PreviewCommentApplyInProgressLatestCommit() string {
	return RenderApplyInProgress(ApplyLockConflictData{
		Database:            "testapp",
		DatabaseType:        "mysql",
		Environment:         "staging",
		RequestedBy:         previewRequestedBy,
		ApplyID:             "apply-a1b2c3d4e5f6",
		ApplyState:          "running",
		ApplyAgainCommand:   ApplyCommand("staging", "", ApplyCommandOptions{}),
		AppliesLatestCommit: true,
	})
}

// PreviewCommentApplyBlockedClosedPR renders a sample apply rejection for a
// closed-but-unmerged PR.
func PreviewCommentApplyBlockedClosedPR() string {
	return RenderApplyBlockedClosedPR("staging", previewRequestedBy, false)
}

// PreviewCommentApplyBlockedDraftPR renders a sample apply rejection for a
// draft PR.
func PreviewCommentApplyBlockedDraftPR() string {
	return RenderApplyBlockedDraftPR("staging", previewRequestedBy)
}

// PreviewCommentApplyBlockedMergedPR renders a sample apply rejection for a
// merged PR.
func PreviewCommentApplyBlockedMergedPR() string {
	return RenderApplyBlockedClosedPR("staging", previewRequestedBy, true)
}

// previewForkPR is the fork and author the fork PR previews name.
var previewForkPR = ForkPRData{Author: "stranger", HeadRepo: "stranger/orders-service"}

// PreviewCommentAutoPlanNotRunForFork renders a sample comment for a PR from a
// fork whose author the repository does not trust, which SchemaBot does not
// plan on its own.
func PreviewCommentAutoPlanNotRunForFork() string {
	return RenderAutoPlanNotRunForFork(previewForkPR)
}

// PreviewCommentPlanBlockedForkPR renders a sample plan rejection for a PR
// from a fork whose author the repository does not trust, commented by someone
// who is not an owner, member, or collaborator either.
func PreviewCommentPlanBlockedForkPR() string {
	return RenderPlanBlockedForkPR("staging", previewRequestedBy, previewForkPR)
}

// PreviewCommentApplyBlockedForkPR renders a sample apply rejection for a PR
// from a fork whose author the repository does not trust.
func PreviewCommentApplyBlockedForkPR() string {
	return RenderApplyBlockedForkPR("staging", previewRequestedBy, previewForkPR)
}

// PreviewCommentApplyConfirmNoLock renders a sample "no lock found" comment.
func PreviewCommentApplyConfirmNoLock() string {
	return RenderApplyConfirmNoLock("testapp", "staging")
}

// PreviewCommentConfirmationPlanForOtherEnvironment renders a sample refusal
// of an apply-confirm that named a different environment than the pending
// confirmation was planned for.
func PreviewCommentConfirmationPlanForOtherEnvironment() string {
	return RenderConfirmationPlanForOtherEnvironment(ConfirmationRefusalData{
		RequestedBy:          previewRequestedBy,
		Database:             "testapp",
		PlanEnvironment:      "staging",
		RequestedEnvironment: "production",
		Options:              ApplyCommandOptions{DeferCutover: true},
	})
}

// PreviewCommentConfirmationPlanUnavailable renders a sample refusal of an
// apply-confirm whose pending confirmation pins no plan that can be loaded.
func PreviewCommentConfirmationPlanUnavailable() string {
	return RenderConfirmationPlanUnavailable(ConfirmationRefusalData{
		RequestedBy:          previewRequestedBy,
		Database:             "testapp",
		RequestedEnvironment: "production",
		Options:              ApplyCommandOptions{DeferCutover: true},
	})
}

// PreviewCommentBaseSchemaFreshnessRejected renders a sample path-scoped base
// freshness rejection for a PR that must merge or rebase before applying.
func PreviewCommentBaseSchemaFreshnessRejected() string {
	return RenderBaseSchemaFreshnessRejection(BaseSchemaFreshnessRejectionData{
		RequestedBy: previewRequestedBy,
		Database:    "testapp",
		Environment: "production",
		SchemaPath:  "schema/testapp",
	})
}

// PreviewCommentBaseSchemaFreshnessRejectedLinkTarget renders a sample base
// freshness rejection where the base branch changed a directory that the
// schema directory reads through a symlink, so the schema directory's own
// files are unchanged.
func PreviewCommentBaseSchemaFreshnessRejectedLinkTarget() string {
	return RenderBaseSchemaFreshnessRejection(BaseSchemaFreshnessRejectionData{
		RequestedBy: previewRequestedBy,
		Database:    "testapp",
		Environment: "staging",
		SchemaPath:  "schema/staging",
		LinkTarget:  "schema/shared/orders",
	})
}

// PreviewCommentBaseSchemaFreshnessRejectedSharedSchemaPeer renders a sample
// base freshness rejection where the base branch changed the schema of a
// database that shares a schema with the one being applied.
func PreviewCommentBaseSchemaFreshnessRejectedSharedSchemaPeer() string {
	return RenderBaseSchemaFreshnessRejection(BaseSchemaFreshnessRejectionData{
		RequestedBy:      previewRequestedBy,
		Database:         "shop_sharded",
		Environment:      "production",
		SchemaPath:       "schema/shop",
		SharedSchemaPeer: "shop",
	})
}

// PreviewCommentReviewRequired renders a sample "review required" comment:
// the database's operators lead in their own section, with the broader
// authorized principals as an explicit fallback.
func PreviewCommentReviewRequired() string {
	return RenderReviewRequired(ReviewGateData{
		Database:          "testapp",
		Environment:       "staging",
		RequestedBy:       previewRequestedBy,
		OperatorReviewers: []string{"acme/testapp-operators"},
		OtherReviewers:    []string{"acme/schema-reviewers", "jdoe"},
		PRAuthor:          previewRequestedBy,
	})
}

// PreviewCommentReviewRequiredUnauthorizedApprover renders the "review
// required" comment when the PR's only approval comes from a reviewer who is
// not an authorized reviewer for the database.
func PreviewCommentReviewRequiredUnauthorizedApprover() string {
	return RenderReviewRequired(ReviewGateData{
		Database:              "testapp",
		Environment:           "production",
		RequestedBy:           previewRequestedBy,
		OperatorReviewers:     []string{"acme/testapp-operators"},
		OtherReviewers:        []string{"acme/schema-reviewers"},
		PRAuthor:              previewRequestedBy,
		UnauthorizedApprovers: []string{"jdoe"},
	})
}

// PreviewCommentReviewRequiredNoOperators renders the "review required"
// comment for a database with no configured operators: a single flat list of
// authorized reviewers.
func PreviewCommentReviewRequiredNoOperators() string {
	return RenderReviewRequired(ReviewGateData{
		Database:       "testapp",
		Environment:    "staging",
		RequestedBy:    previewRequestedBy,
		OtherReviewers: []string{"acme/schema-reviewers", "jdoe"},
		PRAuthor:       previewRequestedBy,
	})
}

// PreviewCommentReviewRequiredStaleApproval renders the "review required"
// comment when an authorized reviewer approved an earlier commit and the PR's
// schema change differs at the head, so that approval no longer counts. The
// author dropped a column comment after the review, and the collapsed block
// shows the DDL each commit runs.
func PreviewCommentReviewRequiredStaleApproval() string {
	return RenderReviewRequired(ReviewGateData{
		Database:          "testapp",
		Environment:       "staging",
		RequestedBy:       previewRequestedBy,
		OperatorReviewers: []string{"acme/testapp-operators"},
		OtherReviewers:    []string{"acme/schema-reviewers", "jdoe"},
		PRAuthor:          previewRequestedBy,
		ChangedApprovers:  []string{"jdoe"},
		ChangedPaths:      []string{"schema/testapp/orders.sql"},
		ChangedStatements: []ChangedStatements{{
			Path:        "schema/testapp/orders.sql",
			Dialect:     schema.DialectMySQL,
			ApprovedSHA: "4f1c2d9e8b7a",
			HeadSHA:     "9a3b5c7d1e2f",
			Approved:    []string{"ALTER TABLE `orders` MODIFY COLUMN `coupon_code` varchar(64) NULL DEFAULT NULL COMMENT 'NULL until a coupon is applied'"},
			Head:        []string{"ALTER TABLE `orders` MODIFY COLUMN `coupon_code` varchar(64) NULL DEFAULT NULL"},
		}},
	})
}

// PreviewCommentReviewRequiredStaleApprovalOtherBranch renders the "review
// required" comment for a PR targeting a branch other than the default, where
// changes that reach that branch count as a change to the PR's schema change.
func PreviewCommentReviewRequiredStaleApprovalOtherBranch() string {
	return RenderReviewRequired(ReviewGateData{
		Database:          "testapp",
		Environment:       "staging",
		RequestedBy:       previewRequestedBy,
		OperatorReviewers: []string{"acme/testapp-operators"},
		OtherReviewers:    []string{"acme/schema-reviewers", "jdoe"},
		PRAuthor:          previewRequestedBy,
		ChangedApprovers:  []string{"jdoe"},
		ChangedPaths:      []string{"schema/testapp/orders.sql"},
		BaseRef:           "release-1.2",
		DefaultBranch:     "main",
	})
}

// PreviewCommentReviewRequiredChangedBase renders the rejection of an
// earlier approval when identical files have different merge-base versions.
func PreviewCommentReviewRequiredChangedBase() string {
	return RenderReviewRequired(ReviewGateData{
		Database:          "testapp",
		Environment:       "staging",
		RequestedBy:       previewRequestedBy,
		OperatorReviewers: []string{"acme/testapp-operators"},
		OtherReviewers:    []string{"acme/schema-reviewers", "jdoe"},
		PRAuthor:          previewRequestedBy,
		ChangedApprovers:  []string{"jdoe"},
		ChangedBasePaths:  []string{"schema/testapp/orders.sql"},
	})
}

// PreviewCommentReviewGateError renders a sample review gate error comment (fail-closed).
func PreviewCommentReviewGateError() string {
	return RenderGenericError(SchemaErrorData{
		RequestedBy: previewRequestedBy,
		Environment: "staging",
		CommandName: action.Apply,
		ErrorDetail: "Review gate check failed. See the server logs for details. If approval is granted through a GitHub team, verify the GitHub App can read organization members and team membership.",
	})
}

// PreviewCommentReviewGateErrorApprovalNotComparable renders the review gate
// error comment when an approval on an earlier commit cannot be compared with
// the head, so it does not count and the apply is blocked (fail-closed).
func PreviewCommentReviewGateErrorApprovalNotComparable() string {
	return RenderReviewGateError(ReviewGateData{
		Database:            "testapp",
		Environment:         "staging",
		RequestedBy:         previewRequestedBy,
		OperatorReviewers:   []string{"acme/testapp-operators"},
		OtherReviewers:      []string{"acme/schema-reviewers", "jdoe"},
		PRAuthor:            previewRequestedBy,
		UncomparedApprovers: []string{"jdoe"},
	})
}

// PreviewCommentPRCommandNotAuthorized renders a sample actor authorization
// denial for apply/apply-confirm PR comments: the database's operators lead
// in their own section, with the broader admins as an explicit fallback.
func PreviewCommentPRCommandNotAuthorized() string {
	return RenderPRCommandNotAuthorized(ActorAuthorizationCommentData{
		RequestedBy:        "mona",
		CommandName:        action.Apply,
		Database:           "orders",
		Environment:        "staging",
		OperatorPrincipals: []string{"acme/orders-operators"},
		OtherPrincipals:    []string{"acme/db-admins", "jdoe"},
	})
}

// PreviewCommentPRCommandAuthorizationUnavailable renders a sample fail-closed
// actor authorization error for apply/apply-confirm PR comments.
func PreviewCommentPRCommandAuthorizationUnavailable() string {
	return RenderPRCommandAuthorizationUnavailable(ActorAuthorizationCommentData{
		RequestedBy: "mona",
		CommandName: action.ApplyConfirm,
		Database:    "orders",
		Environment: "production",
	})
}

// PreviewCommentPRCommandDatabaseNotConfigured renders a sample comment for a
// mutating PR command that targets a database not configured on this instance.
func PreviewCommentPRCommandDatabaseNotConfigured() string {
	return RenderPRCommandDatabaseNotConfigured(ActorAuthorizationCommentData{
		RequestedBy: "mona",
		CommandName: action.Unlock,
		Database:    "payments",
	})
}

// PreviewCommentApplyBlockedByPriorEnv renders a sample "production blocked by staging" comment.
func PreviewCommentApplyBlockedByPriorEnv() string {
	return RenderPendingPriorDatabases("testapp", "production", "staging", "", []string{"accounts", "ledger"})
}

// PreviewCommentPendingPriorTenant shows a scoped apply for one pending database.
func PreviewCommentPendingPriorTenant() string {
	return RenderPendingPriorDatabases("testapp", "production", "staging", "payments", []string{"accounts"})
}

// PreviewCommentBlockedByPriorCheck shows the fallback for incomplete evidence.
func PreviewCommentBlockedByPriorCheck() string {
	return RenderApplyBlockedByPriorCheck("testapp", "production", "staging", "https://github.com/example/app/runs/123")
}

// PreviewCommentApplyBlockedByPriorEnvFailed renders a sample "production blocked by failed staging" comment.
func PreviewCommentApplyBlockedByPriorEnvFailed() string {
	return RenderApplyBlockedByPriorEnv("testapp", "production", "staging", true)
}

// PreviewCommentApplyBlockedByPriorEnvInProgress renders a sample "production blocked by in-progress staging" comment.
func PreviewCommentApplyBlockedByPriorEnvInProgress() string {
	return RenderApplyBlockedByPriorEnvInProgress("testapp", "production", "staging", ApplyRetry("production", "", ApplyCommandOptions{}))
}

// PreviewCommentApplyBlockedByCheckStatusError renders a sample fail-closed
// block for a check-status read that failed because the GitHub App
// installation is missing permissions.
func PreviewCommentApplyBlockedByCheckStatusError() string {
	return RenderApplyBlockedByCheckStatusError("staging",
		fmt.Errorf("list check runs for ref: Resource not accessible by integration"),
		&CheckStatusAccessDetails{
			GitHubApp:          "schemabot-app",
			MissingPermissions: []string{"Checks: Read", "Commit statuses: Read"},
		})
}

// PreviewCommentApplyBlockedByPriorEnvNotOnHead renders a sample "production
// blocked until staging checks the latest commit" comment.
func PreviewCommentApplyBlockedByPriorEnvNotOnHead() string {
	return RenderApplyBlockedByPriorEnvNotOnHead("testapp", "production", "SchemaBot (staging)", previewStaleSHA, previewHeadSHA, ApplyRetry("production", "", ApplyCommandOptions{}))
}

// PreviewCommentApplyBlockedByStoppedPriorEnvApply renders a sample "production
// blocked by a stopped staging apply" comment.
func PreviewCommentApplyBlockedByStoppedPriorEnvApply() string {
	return RenderApplyBlockedByStoppedPriorEnvApply("testapp", "production", "staging", ApplyRetry("production", "", ApplyCommandOptions{}))
}

// PreviewCommentApplyBlockedByPriorEnvCheckError renders a sample fail-closed
// block for a prior-environment check that could not be read.
func PreviewCommentApplyBlockedByPriorEnvCheckError() string {
	return RenderApplyBlockedByPriorEnvCheckError("staging", "query check runs")
}

// PreviewCommentApplyBlockedByMissingPriorEnvCheck renders a sample block for
// a prior environment with no completed SchemaBot check on the PR.
func PreviewCommentApplyBlockedByMissingPriorEnvCheck() string {
	return RenderApplyBlockedByMissingPriorEnvCheck("staging")
}

// PreviewCommentApplyBlockedByStalePriorEnvCheck renders a sample block for a
// prior environment whose stored check state names a commit other than the one
// the apply read its schema from.
func PreviewCommentApplyBlockedByStalePriorEnvCheck() string {
	return RenderApplyBlockedByStalePriorEnvCheck("staging", previewStaleSHA, previewHeadSHA)
}

// PreviewCommentApplyBlockedByUntrustedPriorEnvCheck renders a sample block
// for a prior-environment check created only by untrusted GitHub Apps.
func PreviewCommentApplyBlockedByUntrustedPriorEnvCheck() string {
	return RenderApplyBlockedByUntrustedPriorEnvCheck("staging", "SchemaBot (staging)", []string{"acme-automation"})
}

// PreviewCommentApplyBlockedByUnlistedEnvironment renders a sample block for a
// target environment missing from the configured promotion order.
func PreviewCommentApplyBlockedByUnlistedEnvironment() string {
	return RenderApplyBlockedByUnlistedEnvironment("development", []string{"staging", "production"})
}

// PreviewCommentStaleSchemaRejected renders a sample rejection for schema
// files loaded at an older commit than the current PR HEAD.
func PreviewCommentStaleSchemaRejected() string {
	return RenderStaleSchemaRejection(StaleSchemaRejectionData{
		RequestedBy:  previewRequestedBy,
		Database:     "testapp",
		Environment:  "staging",
		DiscoverySHA: previewStaleSHA,
		CurrentSHA:   previewHeadSHA,
		Action:       "apply",
	})
}

// PreviewCommentApplyConfirmStaleSchemaRejected renders the same rejection
// for an apply-confirm, whose retry hint sends the reader to apply.
func PreviewCommentApplyConfirmStaleSchemaRejected() string {
	return RenderStaleSchemaRejection(StaleSchemaRejectionData{
		RequestedBy:  previewRequestedBy,
		Database:     "testapp",
		Environment:  "staging",
		DiscoverySHA: previewStaleSHA,
		CurrentSHA:   previewHeadSHA,
		Action:       action.ApplyConfirm,
	})
}

// PreviewCommentStalePlanRejected renders a sample rejection for a confirmed
// plan rendered against a commit that is no longer the PR HEAD.
func PreviewCommentStalePlanRejected() string {
	return RenderStalePlanRejection(StalePlanRejectionData{
		RequestedBy: previewRequestedBy,
		Database:    "testapp",
		Environment: "staging",
		PlanSHA:     previewStaleSHA,
		CurrentSHA:  previewHeadSHA,
	})
}

// sampleTime returns a fixed time for preview rendering consistency.
func sampleTime() time.Time {
	return time.Date(2026, 3, 15, 14, 30, 0, 0, time.UTC)
}

// samplePlanChanges returns reusable sample plan changes for preview functions.
func samplePlanChanges() []KeyspaceChangeData {
	return []KeyspaceChangeData{
		{
			Keyspace: "testapp",
			Statements: []string{
				"CREATE TABLE `users` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `email` varchar(255) NOT NULL,\n  `created_at` timestamp DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY (`id`),\n  INDEX `idx_email` (`email`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
				"CREATE TABLE `orders` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `user_id` bigint NOT NULL,\n  `total_cents` bigint NOT NULL,\n  `status` varchar(50) NOT NULL DEFAULT 'pending',\n  PRIMARY KEY (`id`),\n  INDEX `idx_user_id` (`user_id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
				"ALTER TABLE `products` ADD INDEX `idx_category_price` (`category`, `price`);",
			},
			TableSizes: []TableSizeData{
				{Table: "products", EstimatedBytes: previewBytes(1_130_000_000)},
			},
		},
	}
}

// sampleLintWarnings returns warning-severity lint findings that match the
// statements in samplePlanChanges, in the message format Spirit's linters emit.
func sampleLintWarnings() []LintViolationData {
	return []LintViolationData{
		{Message: `Column "created_at" uses "TIMESTAMP" which overflows on 2038-01-19. Consider using "DATETIME" instead.`, Table: "users", LinterName: "has_timestamp"},
		{
			Message:    `Index "idx_category" on column "category" is redundant - covered by index "idx_category_price" on columns ("category", "price")`,
			Table:      "products",
			LinterName: "redundant_indexes",
			Suggestion: `Consider dropping index "idx_category" as it is fully covered by "idx_category_price". The longer index can satisfy all queries that would use the shorter index.`,
		},
	}
}

// PreviewCommentPlanPrimaryKeyWarning renders an index addition on an existing
// table whose unchanged varchar primary key raises an advisory finding.
func PreviewCommentPlanPrimaryKeyWarning() string {
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "testapp", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		IsMySQL: true, DatabaseType: "mysql", LintRuleNames: []string{"primary_key"},
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `customers` ADD INDEX `idx_created_at` (`created_at`);"},
		}},
		LintViolations: []LintViolationData{{
			Table: "customers", LinterName: "primary_key",
			Message: `Primary key column "id" has type "varchar"`,
		}},
	})
}

// PreviewCommentPlanCollationTie renders a column added to a schema whose
// `email` columns split evenly between two collations across four tables.
// The linter reports the column once per table, and the comment lists the
// tie as one finding naming every table.
func PreviewCommentPlanCollationTie() string {
	tie := func(table, collation string) LintViolationData {
		return LintViolationData{
			Table: table, Column: "email", LinterName: "type_pedantic",
			Message: fmt.Sprintf(`Column "email" uses collation %q in table %q and a different collation in other tables. Collations in use: "utf8mb4_bin", "utf8mb4_general_ci". `+
				`Comparing columns with different collations of the same charset fails with ERROR 1267 (Illegal mix of collations)`, collation, table),
			Suggestion: `Pick one canonical collation for column "email" across all tables`,
			Context: map[string]string{
				"rule": "same_name_collation", "current_collation": collation, "current_charset": "utf8mb4",
				"conflicting_collations": "utf8mb4_bin,utf8mb4_general_ci",
			},
		}
	}
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "testapp", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		IsMySQL: true, DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `orders` ADD COLUMN `gift_note` varchar(255) NULL;"},
		}},
		LintViolations: []LintViolationData{
			tie("customers", "utf8mb4_bin"),
			tie("orders", "utf8mb4_general_ci"),
			tie("invoices", "utf8mb4_bin"),
			tie("shipments", "utf8mb4_general_ci"),
		},
	})
}

// PreviewCommentPlanPrimaryKeyIssue renders a new table whose varchar primary
// key requires explicit acknowledgement, with the same guide beside the issue.
func PreviewCommentPlanPrimaryKeyIssue() string {
	return RenderPlanComment(PlanCommentData{
		Database: "testapp", SchemaName: "testapp", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		IsMySQL: true, DatabaseType: "mysql", LintRuleNames: []string{"primary_key"},
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"CREATE TABLE `customers` (\n  `id` varchar(64) NOT NULL,\n  `created_at` datetime(3) NOT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{{
			Table: "customers", Reason: `[ERROR] primary_key: Primary key column "id" has type "varchar"`,
		}},
	})
}

// PreviewCommentPlanRelatedGuidance shows multiple rules contributing distinct
// guides while repeated primary key warnings contribute only one link.
func PreviewCommentPlanRelatedGuidance() string {
	data := PlanCommentData{
		Database: "testapp", SchemaName: "testapp", Environment: "staging",
		HeadSHA: previewHeadSHA, Repository: previewRepository, RequestedBy: previewRequestedBy,
		IsMySQL: true, DatabaseType: "mysql", LintRuleNames: []string{"rename_column"},
		HasUnsafeChanges: true,
		UnsafeChanges:    []UnsafeChangeData{{Table: "users", Reason: `[ERROR] rename_column: Column rename detected in table "users": "email" to "email_address". Renaming a column cannot be done atomically across application pods, and ORMs that generate column names at compile time (e.g. jOOQ) will break until code is recompiled`}},
	}
	change := KeyspaceChangeData{
		Keyspace: "testapp", Statements: []string{"ALTER TABLE `users` RENAME COLUMN `email` TO `email_address`;"},
	}
	for _, table := range []string{"customers", "orders", "invoices", "shipments", "sessions", "events"} {
		change.Statements = append(change.Statements, fmt.Sprintf("ALTER TABLE `%s` ADD INDEX `idx_created_at` (`created_at`);", table))
		data.LintRuleNames = append(data.LintRuleNames, "primary_key")
		data.LintViolations = append(data.LintViolations, LintViolationData{
			Table: table, LinterName: "primary_key", Message: `Primary key column "id" has type "varchar"`,
		})
	}
	data.Changes = []KeyspaceChangeData{change}
	return RenderPlanComment(data)
}

// PreviewCommentPlanManyLintWarnings renders a plan whose lint findings exceed
// the fold threshold, exercising the collapsed details block grouped by table.
func PreviewCommentPlanManyLintWarnings() string {
	return RenderPlanComment(PlanCommentData{
		Database:      "testapp",
		LintRuleNames: []string{"primary_key"},
		SchemaName:    "testapp",
		Environment:   "staging",
		HeadSHA:       previewHeadSHA,
		Repository:    previewRepository,
		RequestedBy:   previewRequestedBy,
		IsMySQL:       true,
		DatabaseType:  "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `orders` DROP INDEX `idx_legacy_status`;",
					"ALTER TABLE `order_events` DROP INDEX `idx_events_archived`;",
				},
			},
		},
		UnsafeChanges: []UnsafeChangeData{
			{Table: "orders", Reason: `Index "idx_legacy_status" on columns ("status") should be made invisible before dropping to ensure it's not needed`},
			{Table: "order_events", Reason: `Index "idx_events_archived" on columns ("archived") should be made invisible before dropping to ensure it's not needed`},
		},
		LintViolations: []LintViolationData{
			{Message: `Primary key column "order_ref" has type "varchar"`, Table: "orders", LinterName: "primary_key"},
			{Message: `Index "idx_status_created" has "DATETIME" column "created_at" in position 3 of 5. "DATETIME" columns are typically queried with range predicates (>, >=, <, <=, BETWEEN), and a range on a non-last index column prevents the optimizer from using subsequent columns for sorted access.`, Table: "order_events", LinterName: "datetime_index_position"},
			{Message: `Index "idx_region_created" has "DATETIME" column "created_at" in position 4 of 5. "DATETIME" columns are typically queried with range predicates (>, >=, <, <=, BETWEEN), and a range on a non-last index column prevents the optimizer from using subsequent columns for sorted access.`, Table: "order_events", LinterName: "datetime_index_position"},
			{Message: `Primary key column "event_id" has type "mediumint"`, Table: "order_events", LinterName: "primary_key"},
			{Message: `Index "idx_status_created" on columns ("status", "region", "created_at", "event_id", "order_pk") has a redundant PRIMARY KEY suffix "order_pk" — a leading prefix of the PRIMARY KEY appearing at the end of the index. InnoDB automatically appends the full PK columns ("order_pk", "event_id") to secondary indexes, so spelling out part of the PK at the end of the index is redundant.`, Table: "order_events", LinterName: "redundant_indexes"},
			{Message: `Column "event_id" in table "order_events" has type "mediumint(9)" but 2 other table(s) use type "int(11)" (e.g. shipments, invoices)`, Table: "order_events", LinterName: "type_pedantic"},
		},
	})
}

// PreviewCommentUnsafeBlocked renders a sample "unsafe changes blocked" comment.
func PreviewCommentUnsafeBlocked() string {
	return RenderUnsafeChangesBlocked(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `users` DROP INDEX `idx_email`",
					"ALTER TABLE `orders` DROP COLUMN `notes`",
				},
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "users", Reason: "DROP INDEX idx_email", DDL: "ALTER TABLE `users` DROP INDEX `idx_email`", ChangeType: "alter"},
			{Table: "orders", Reason: "DROP COLUMN notes", DDL: "ALTER TABLE `orders` DROP COLUMN `notes`", ChangeType: "alter"},
		},
	})
}

// PreviewCommentDropColumnBlocked renders a sample plan where a destructive
// column drop is blocked until the application rollout is safe.
func PreviewCommentDropColumnBlocked() string {
	return RenderUnsafeChangesBlocked(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `customers` DROP COLUMN `nickname`;",
				},
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{
				Table:      "customers",
				Reason:     "Unsafe operation detected: \"DROP COLUMN `nickname`\"",
				DDL:        "ALTER TABLE `customers` DROP COLUMN `nickname`",
				ChangeType: "alter",
			},
		},
	})
}

// PreviewCommentDropIndexBlocked renders a sample plan where a destructive
// index drop is blocked until query performance has been reviewed.
func PreviewCommentDropIndexBlocked() string {
	return RenderUnsafeChangesBlocked(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `customers` DROP INDEX `idx_customers_email`;",
				},
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{
				Table:      "customers",
				Reason:     "Unsafe operation detected: \"DROP INDEX `idx_customers_email`\"",
				DDL:        "ALTER TABLE `customers` DROP INDEX `idx_customers_email`",
				ChangeType: "alter",
			},
		},
	})
}

// PreviewCommentLintErrorsBlocked renders a sample plan where error-severity
// schema lint violations block the apply. The reasons carry the raw
// "[ERROR] linter:" prefixes engines report; the renderer strips them.
func PreviewCommentLintErrorsBlocked() string {
	return RenderUnsafeChangesBlocked(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `orders` MODIFY COLUMN `id` int NOT NULL AUTO_INCREMENT;",
					"ALTER TABLE `users` RENAME COLUMN `email` TO `email_address`;",
				},
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "orders", Reason: `[ERROR] primary_key: Primary key column "id" has type "int"; [WARNING] has_timestamp: Column "created_at" uses "TIMESTAMP" which overflows on 2038-01-19. Consider using "DATETIME" instead.`},
			{Table: "users", Reason: `[ERROR] rename_column: Column rename detected in table "users": "email" to "email_address". Renaming a column cannot be done atomically across application pods, and ORMs that generate column names at compile time (e.g. jOOQ) will break until code is recompiled`},
		},
		LintRuleNames: []string{"primary_key", "has_timestamp", "rename_column"},
		LintViolations: []LintViolationData{
			{Message: `Column "created_at" uses "TIMESTAMP" which overflows on 2038-01-19. Consider using "DATETIME" instead.`, Table: "orders", LinterName: "has_timestamp"},
		},
	})
}

// PreviewCommentApplyPlan renders a sample locked apply-plan comment.
func PreviewCommentApplyPlan() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      samplePlanChanges(),
		IsLocked:     true,
		LockOwner:    "acme/myapp#42",
		LockAcquired: "2026-03-14 10:30:00 UTC",
	})
}

// PreviewCommentApplyPlanOptions renders a locked apply-plan with options (defer cutover, skip revert).
func PreviewCommentApplyPlanOptions() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes:      samplePlanChanges(),
		DeferCutover: true,
		SkipRevert:   true,
		IsLocked:     true,
		LockOwner:    "acme/myapp#42",
		LockAcquired: "2026-03-14 10:30:00 UTC",
	})
}

// PreviewCommentApplyPlanUnsafe renders a sample locked apply-plan with unsafe warning.
func PreviewCommentApplyPlanUnsafe() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"ALTER TABLE `users` DROP INDEX `idx_email`",
					"ALTER TABLE `orders` DROP COLUMN `notes`",
				},
			},
		},
		HasUnsafeChanges: true,
		AllowUnsafe:      true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "users", Reason: "DROP INDEX idx_email", DDL: "ALTER TABLE `users` DROP INDEX `idx_email`", ChangeType: "alter"},
			{Table: "orders", Reason: "DROP COLUMN notes", DDL: "ALTER TABLE `orders` DROP COLUMN `notes`", ChangeType: "alter"},
		},
		IsLocked:     true,
		LockOwner:    "acme/myapp#42",
		LockAcquired: "2026-03-14 10:30:00 UTC",
	})
}

// PreviewCommentApplyPlanDowngraded renders a locked apply-plan that requires
// manual confirmation after automatic apply was downgraded by a safety recheck.
func PreviewCommentApplyPlanDowngraded() string {
	return RenderPlanComment(PlanCommentData{
		Database:                  "testapp",
		SchemaName:                "testapp",
		Environment:               "staging",
		HeadSHA:                   previewHeadSHA,
		Repository:                previewRepository,
		RequestedBy:               previewRequestedBy,
		IsMySQL:                   true,
		DatabaseType:              "mysql",
		Changes:                   samplePlanChanges(),
		IsLocked:                  true,
		LockOwner:                 "acme/myapp#42",
		LockAcquired:              "2026-03-14 10:30:00 UTC",
		PendingManualConfirmation: true,
		PausedApplyCause: &PausedApplyCauseData{
			Heading: "Schema changes differ from the plan this apply was started from",
			Entries: []string{
				"`orders` (alter) now runs a different statement",
				"`products` (alter) is new",
				"`shipments` (create) is no longer planned",
			},
		},
	})
}

// PreviewCommentApplyPlanGainedUnsafeChanges renders a locked apply-plan that
// carried --allow-unsafe for a table drop the PR's plan showed and paused
// because the plan changed since: it now also drops two columns, which the
// comment names as new, and its apply-confirm asks for the flag again.
func PreviewCommentApplyPlanGainedUnsafeChanges() string {
	dropTable := UnsafeChangeData{Table: "legacy_audit", Reason: "DROP TABLE removes all data", DDL: "DROP TABLE `legacy_audit`", ChangeType: "drop"}
	dropColumns := UnsafeChangeData{
		Table:      "users",
		Reason:     "DROP COLUMN created_by; DROP COLUMN published_by",
		DDL:        "ALTER TABLE `users` DROP COLUMN `created_by`, DROP COLUMN `published_by`",
		ChangeType: "alter",
	}
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{dropTable.DDL + ";", dropColumns.DDL + ";"},
		}},
		HasUnsafeChanges:          true,
		AllowUnsafe:               true,
		UnsafeChanges:             []UnsafeChangeData{dropTable, dropColumns},
		IsLocked:                  true,
		LockOwner:                 "acme/myapp#42",
		LockAcquired:              "2026-03-14 10:30:00 UTC",
		PendingManualConfirmation: true,
		PausedApplyCause: &PausedApplyCauseData{
			Heading: "The database changed since this PR's plan at 2026-03-14 09:00 UTC, so the apply plans different changes",
			Entries: []string{"`users` (alter) is new"},
		},
		UnsafeConsentComparedWith: UnsafeConsentGivenOnPRPlan,
		UnsafeChangesNotShown:     []UnsafeChangeData{dropColumns},
	})
}

// PreviewCommentApplyPlanUnsafeConsentUnchecked renders a locked apply-plan
// that carried --allow-unsafe for a table drop and paused because the plan the
// PR showed could not be read, so SchemaBot could not check its unsafe changes
// against that plan: its apply-confirm leaves the flag out.
func PreviewCommentApplyPlanUnsafeConsentUnchecked() string {
	dropTable := UnsafeChangeData{Table: "legacy_audit", Reason: "DROP TABLE removes all data", DDL: "DROP TABLE `legacy_audit`", ChangeType: "drop"}
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{dropTable.DDL + ";"},
		}},
		HasUnsafeChanges:          true,
		AllowUnsafe:               true,
		UnsafeChanges:             []UnsafeChangeData{dropTable},
		IsLocked:                  true,
		LockOwner:                 "acme/myapp#42",
		LockAcquired:              "2026-03-14 10:30:00 UTC",
		PendingManualConfirmation: true,
		PausedApplyCause: &PausedApplyCauseData{
			Heading: "The plan this PR showed before this apply could not be read",
		},
	})
}

// PreviewCommentApplyPlanChangeGateRefused renders the locked apply-plan of an
// automatic apply after a change gate refused it, as the comment reads once its
// footer is edited. The refusal itself posts as the comment below.
func PreviewCommentApplyPlanChangeGateRefused() string {
	return RenderPlanComment(PlanCommentData{
		Database:            "testapp",
		SchemaName:          "testapp",
		Environment:         "staging",
		HeadSHA:             previewHeadSHA,
		Repository:          previewRepository,
		RequestedBy:         previewRequestedBy,
		IsMySQL:             true,
		DatabaseType:        "mysql",
		Changes:             samplePlanChanges(),
		IsLocked:            true,
		LockOwner:           "acme/myapp#42",
		LockAcquired:        "2026-03-14 10:30:00 UTC",
		RefusedByChangeGate: true,
		LockReleased:        true,
		RefusalPosted:       true,
	})
}

// PreviewCommentApplyPlanRefusalUnposted renders the same edited
// comment when the refusal comment did not post and the lock was not released:
// no lock claim, and a footer that carries the reason to look and the next step.
func PreviewCommentApplyPlanRefusalUnposted() string {
	return RenderPlanComment(PlanCommentData{
		Database:            "testapp",
		SchemaName:          "testapp",
		Environment:         "staging",
		HeadSHA:             previewHeadSHA,
		Repository:          previewRepository,
		RequestedBy:         previewRequestedBy,
		IsMySQL:             true,
		DatabaseType:        "mysql",
		Changes:             samplePlanChanges(),
		IsLocked:            true,
		LockOwner:           "acme/myapp#42",
		LockAcquired:        "2026-03-14 10:30:00 UTC",
		RefusedByChangeGate: true,
	})
}

// PreviewCommentApplyPlanInterruptedAutomaticApply renders the comment that
// announced an automatic apply after a re-drive found the apply never started:
// the announcement collapses into a details block under a pointer to the
// pending confirmation the re-drive posted below it.
func PreviewCommentApplyPlanInterruptedAutomaticApply() string {
	return RenderInterruptedAutomaticApplyComment(SupersededProgressData{
		Repo:         "acme/myapp",
		PR:           42,
		NewCommentID: 2222222222,
		PreviousBody: PreviewCommentApplyPlan(),
	})
}

// PreviewCommentApplyPlanWithdrawnAutomaticApply renders the comment that
// announced an automatic apply after a re-drive found the apply never started
// and could not post its plan again: the announcement collapses into a details
// block under a headline that says to apply again.
func PreviewCommentApplyPlanWithdrawnAutomaticApply() string {
	return RenderWithdrawnAutomaticApplyComment(PreviewCommentApplyPlan())
}

// =============================================================================
// Vitess Plan Comment Previews
// =============================================================================

// sampleVitessPlanChanges returns sample Vitess plan changes with multiple keyspaces and VSchema.
func sampleVitessPlanChanges() []KeyspaceChangeData {
	return []KeyspaceChangeData{
		{
			Keyspace: "commerce",
			Statements: []string{
				"CREATE TABLE `address_seq` (\n  `id` tinyint unsigned NOT NULL DEFAULT '0',\n  `next_id` bigint unsigned DEFAULT NULL,\n  `cache` bigint unsigned DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci COMMENT='vitess_sequence';",
			},
			VSchemaChanged: true,
			VSchemaDiff: `--- a/commerce.json
+++ b/commerce.json
@@ -4,5 +4,8 @@
     "orders_seq": {
       "type": "sequence"
+    },
+    "address_seq": {
+      "type": "sequence"
     }
   }
 }`,
		},
		{
			Keyspace: "commerce_sharded",
			Statements: []string{
				"CREATE TABLE `addresses` (\n  `id` bigint unsigned NOT NULL,\n  `customer_id` bigint unsigned NOT NULL,\n  `street` varchar(255) NOT NULL,\n  `city` varchar(100) NOT NULL,\n  PRIMARY KEY (`id`),\n  INDEX `idx_customer_id` (`customer_id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;",
				"ALTER TABLE `customers` ADD INDEX `idx_loyalty_tier` (`loyalty_tier`);",
			},
			VSchemaChanged: true,
			VSchemaDiff: `--- a/commerce_sharded.json
+++ b/commerce_sharded.json
@@ -15,5 +15,16 @@
         }
       ]
     }
+    "addresses": {
+      "column_vindexes": [
+        {
+          "column": "customer_id",
+          "name": "hash"
+        }
+      ],
+      "auto_increment": {
+        "column": "id",
+        "sequence": "commerce.address_seq"
+      }
+    }
   }
 }`,
		},
	}
}

// PreviewCommentPostgresPlan renders a sample PostgreSQL plan comment whose
// statements are classified and formatted under the PostgreSQL grammar. The
// standalone index build on an existing table is named as an index to create
// in the plan summary.
func PreviewCommentPostgresPlan() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "testapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      false,
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "testapp",
				Statements: []string{
					"CREATE TABLE sessions (id uuid PRIMARY KEY, user_id bigint NOT NULL, payload jsonb, created_at timestamptz NOT NULL DEFAULT now())",
					"ALTER TABLE users ADD COLUMN last_seen_at timestamptz, ADD COLUMN preferences jsonb",
					"CREATE INDEX CONCURRENTLY idx_orders_placed_at ON orders USING btree (placed_at)",
				},
			},
		},
	})
}

// PreviewCommentVitessPlan renders a sample Vitess plan comment with keyspaces and VSchema diff.
func PreviewCommentVitessPlan() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "commerce",
		SchemaName:   "commerce",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      false,
		DatabaseType: "vitess",
		Changes:      sampleVitessPlanChanges(),
	})
}

// PreviewCommentVitessPlanVSchemaRemoval renders a sample Vitess plan comment
// where the VSchema change removes a lookup vindex and its column-vindex
// association — the removals surface in the Issues section as unsafe changes.
func PreviewCommentVitessPlanVSchemaRemoval() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "commerce",
		SchemaName:   "commerce",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      false,
		DatabaseType: "vitess",
		Changes: []KeyspaceChangeData{
			{
				Keyspace:       "commerce_sharded",
				VSchemaChanged: true,
				VSchemaDiff: `--- a/commerce_sharded.json
+++ b/commerce_sharded.json
@@ -3,10 +3,6 @@
     "hash": {
       "type": "hash"
-    },
-    "customers_email_lookup": {
-      "type": "consistent_lookup_unique",
-      "params": {
-        "table": "customers_email_lookup",
-        "from": "email",
-        "to": "keyspace_id"
-      },
-      "owner": "customers"
     }
   },
@@ -18,8 +14,4 @@
         {
           "column": "id",
           "name": "hash"
-        },
-        {
-          "column": "email",
-          "name": "customers_email_lookup"
         }
       ]
     }`,
			},
		},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{
				Table:            "commerce_sharded/vschema.json",
				VSchemaNamespace: "commerce_sharded",
				Reason:           `lookup vindex "customers_email_lookup" is removed: Vitess immediately stops maintaining its rows in backing table "customers_email_lookup", queries routed through it can fail or scatter, and the lookup data goes stale`,
			},
			{
				Table:            "commerce_sharded/vschema.json",
				VSchemaNamespace: "commerce_sharded",
				Reason:           `table "customers" no longer uses vindex "customers_email_lookup": routing for queries on its columns changes immediately and lookup rows stop being maintained`,
			},
		},
	})
}

// PreviewCommentVitessApplyPlan renders a sample locked Vitess apply-plan with options.
func PreviewCommentVitessApplyPlan() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "commerce",
		SchemaName:   "commerce",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      false,
		DatabaseType: "vitess",
		Changes:      sampleVitessPlanChanges(),
		DeferCutover: true,
		SkipRevert:   true,
		IsLocked:     true,
		LockOwner:    "acme/myapp#42",
		LockAcquired: "2026-03-14 10:30:00 UTC",
	})
}

// PreviewCommentMySQLMultiSchema renders a MySQL plan with multiple schema names.
func PreviewCommentMySQLMultiSchema() string {
	return RenderPlanComment(PlanCommentData{
		Database:     "myapp",
		Environment:  "staging",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		Changes: []KeyspaceChangeData{
			{
				Keyspace: "app_primary",
				Statements: []string{
					"ALTER TABLE `users` ADD INDEX `idx_email` (`email`)",
					"ALTER TABLE `sessions` ADD COLUMN `device` varchar(100) DEFAULT ''",
				},
			},
			{
				Keyspace: "app_analytics",
				Statements: []string{
					"CREATE TABLE `metrics` (\n  `id` bigint unsigned NOT NULL AUTO_INCREMENT,\n  `name` varchar(255) NOT NULL,\n  `value` double NOT NULL,\n  `recorded_at` timestamp DEFAULT CURRENT_TIMESTAMP,\n  PRIMARY KEY (`id`),\n  INDEX `idx_name_recorded` (`name`, `recorded_at`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci",
				},
			},
		},
	})
}

// =============================================================================
// Multi-Environment Plan Comment Previews
// =============================================================================

// PreviewCommentMultiEnvPlan renders a sample multi-environment plan comment
// where staging and production have identical changes (deduplicated).
func PreviewCommentMultiEnvPlan() string {
	changes := samplePlanChanges()
	return RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		IsMySQL:      true,
		DatabaseType: "mysql",
		RequestedBy:  previewRequestedBy,
		Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{
			"staging": {
				Database:     "testapp",
				Environment:  "staging",
				RequestedBy:  previewRequestedBy,
				IsMySQL:      true,
				DatabaseType: "mysql",
				Changes:      changes,
			},
			"production": {
				Database:     "testapp",
				Environment:  "production",
				RequestedBy:  previewRequestedBy,
				IsMySQL:      true,
				DatabaseType: "mysql",
				Changes:      changes,
			},
		},
		Errors: map[string]string{},
	})
}

// PreviewCommentMultiEnvPlanLint renders a sample multi-environment plan comment
// with lint violations included in each environment's plan.
func PreviewCommentMultiEnvPlanLint() string {
	changes := samplePlanChanges()
	lintViolations := sampleLintWarnings()
	return RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		IsMySQL:      true,
		DatabaseType: "mysql",
		RequestedBy:  "",
		Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{
			"staging":    {Database: "testapp", Environment: "staging", IsMySQL: true, DatabaseType: "mysql", Changes: changes, LintViolations: lintViolations},
			"production": {Database: "testapp", Environment: "production", IsMySQL: true, DatabaseType: "mysql", Changes: changes, LintViolations: lintViolations},
		},
		Errors: map[string]string{},
	})
}

// PreviewCommentMultiEnvPlanError renders a sample multi-environment plan comment
// where one environment has an error.
func PreviewCommentMultiEnvPlanError() string {
	changes := samplePlanChanges()
	return RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		IsMySQL:      true,
		DatabaseType: "mysql",
		RequestedBy:  previewRequestedBy,
		Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{
			"staging": {
				Database:     "testapp",
				Environment:  "staging",
				RequestedBy:  previewRequestedBy,
				IsMySQL:      true,
				DatabaseType: "mysql",
				Changes:      changes,
			},
		},
		Errors: map[string]string{
			"production": "tern client: resolve DSN for testapp/production: connection refused",
		},
	})
}

// PreviewCommentMultiEnvPlanRefusedStatements renders a sample
// multi-environment plan comment where staging's schema files declare
// statements the engine cannot plan: each one is listed with its file, line,
// fix and opening line, and the footer asks for a push rather than a re-run.
func PreviewCommentMultiEnvPlanRefusedStatements() string {
	refusal := "plan PostgreSQL schema: 3 statements in the schema files cannot be planned"
	return RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		IsMySQL:      false,
		DatabaseType: "postgres",
		RequestedBy:  previewRequestedBy,
		Environments: []string{"staging"},
		Plans:        map[string]*PlanCommentData{},
		Errors:       map[string]string{"staging": refusal},
		PlanProblems: map[string]RefusedStatements{
			"staging": {Problems: []engine.PlanProblem{
				{
					File:      "testapp/accounts.sql",
					Line:      7,
					Message:   "SchemaBot doesn't manage this comment. Remove the statement from the file, and manage the comment outside SchemaBot.",
					Statement: "COMMENT ON TABLE accounts IS 'People who can place orders'",
				},
				{
					File:      "testapp/orders.sql",
					Line:      12,
					Message:   "SchemaBot doesn't manage this function. Remove the statement from the file, and manage the function outside SchemaBot.",
					Statement: "CREATE FUNCTION set_updated_at() RETURNS trigger AS $$\nBEGIN\n  NEW.updated_at := now();\n  RETURN NEW;\nEND;\n$$ LANGUAGE plpgsql",
				},
				{
					File:      "testapp/orders.sql",
					Line:      19,
					Message:   "SchemaBot doesn't manage this trigger. Remove the statement from the file, and manage the trigger outside SchemaBot.",
					Statement: "CREATE TRIGGER orders_updated_at BEFORE UPDATE ON orders\n  FOR EACH ROW EXECUTE FUNCTION set_updated_at()",
				},
			}},
		},
	})
}

// PreviewCommentMultiEnvPlanDiff renders a sample multi-environment plan comment
// where staging and production have different changes (separate sections).
func PreviewCommentMultiEnvPlanDiff() string {
	return RenderMultiEnvPlanComment(MultiEnvPlanCommentData{
		Database:     "testapp",
		SchemaName:   "testapp",
		HeadSHA:      previewHeadSHA,
		Repository:   previewRepository,
		IsMySQL:      true,
		DatabaseType: "mysql",
		RequestedBy:  previewRequestedBy,
		Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{
			"staging": {
				Database:     "testapp",
				Environment:  "staging",
				RequestedBy:  previewRequestedBy,
				IsMySQL:      true,
				DatabaseType: "mysql",
				Changes:      nil,
			},
			"production": {
				Database:     "testapp",
				Environment:  "production",
				RequestedBy:  previewRequestedBy,
				IsMySQL:      true,
				DatabaseType: "mysql",
				Changes:      samplePlanChanges(),
			},
		},
		Errors: map[string]string{},
	})
}

// =============================================================================
// Apply Status Comment Previews (sequential progression)
// =============================================================================

// sampleApplyTables returns reusable sample tables for apply preview functions.
func sampleApplyTables() []TableProgressData {
	return []TableProgressData{
		{
			Namespace:      "testapp",
			TableName:      "orders",
			EstimatedBytes: new(int64(438_000_000)),
			EstimatedRows:  new(int64(1_620_000)),
			DDL:            "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)",
		},
		{
			Namespace:      "testapp",
			TableName:      "users",
			EstimatedBytes: new(int64(391_000_000)),
			EstimatedRows:  new(int64(1_480_000)),
			DDL:            "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)",
		},
		{
			Namespace:      "testapp",
			TableName:      "products",
			EstimatedBytes: new(int64(157_000_000)),
			EstimatedRows:  new(int64(612_000)),
			DDL:            "ALTER TABLE `products` ADD INDEX `idx_price` (`price_cents`)",
		},
	}
}

func sampleApplyData(s string, tables []TableProgressData) ApplyStatusCommentData {
	return ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: previewRequestedBy,
		State:       s,
		Engine:      "Spirit",
		ApplyID:     "apply-a1b2c3d4e5f6",
		StartedAt:   sampleTime().Add(-8 * time.Minute).UTC().Format(time.RFC3339),
		Tables:      tables,
	}
}

// PreviewCommentApplyAllPending renders an apply comment where all tables are queued.
func PreviewCommentApplyAllPending() string {
	tables := sampleApplyTables()
	for i := range tables {
		tables[i].Status = state.Task.Pending
	}
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Running, tables))
}

// PreviewCommentApplyFirstRunning renders an apply comment where the first table is running.
func PreviewCommentApplyFirstRunning() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Running
	tables[0].RowsCopied = 321450
	tables[0].RowsTotal = 1466232
	tables[0].PercentComplete = 22
	tables[0].ETASeconds = 340
	tables[1].Status = state.Task.Pending
	tables[2].Status = state.Task.Pending
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Running, tables))
}

// PreviewCommentApplyProgress renders an apply comment where the second table is running.
func PreviewCommentApplyProgress() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Running
	tables[1].RowsCopied = 914707
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 62
	tables[1].ETASeconds = 195
	tables[2].Status = state.Task.Pending
	data := sampleApplyData(state.Apply.Running, tables)
	data.UpdateCadence = 5 * time.Second
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplySeveralRunning renders an apply comment where two tables
// copy at once, so the summary shows the rows copied over the rows to copy
// across both rather than one table's percent.
func PreviewCommentApplySeveralRunning() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Running
	tables[1].RowsCopied = 914707
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 62
	tables[1].ETASeconds = 195
	tables[2].Status = state.Task.Running
	tables[2].RowsCopied = 122400
	tables[2].RowsTotal = 612000
	tables[2].PercentComplete = 20
	tables[2].ETASeconds = 410
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Running, tables))
}

// PreviewCommentApplyThrottled renders an apply comment where the active row
// copy is paused by the engine's throttler, so the stalled bar reads as a
// deliberate slowdown with its trigger named rather than a hang.
func PreviewCommentApplyThrottled() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Running
	tables[1].RowsCopied = 914707
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 62
	tables[1].ETASeconds = 195
	tables[1].Throttled = true
	tables[1].ThrottleReason = "commit-latency 112.4ms >= 100ms"
	tables[2].Status = state.Task.Pending
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Running, tables))
}

// PreviewCommentApplyCatchingUp renders an apply comment where a table has
// finished copying and is draining the changes that accumulated during the copy.
func PreviewCommentApplyCatchingUp() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.CatchingUp
	tables[1].RowsCopied = 1466232
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 100
	tables[2].Status = state.Task.Pending
	return RenderApplyStatusComment(sampleApplyData(state.Apply.CatchingUp, tables))
}

// PreviewCommentApplyChecksumming renders an apply comment where a table has
// finished copying and entered the checksum phase to verify the copied data.
func PreviewCommentApplyChecksumming() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Checksumming
	tables[1].ChecksumRowsChecked = 321450
	tables[1].ChecksumRowsTotal = 1466232
	tables[2].Status = state.Task.Pending
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Checksumming, tables))
}

// PreviewCommentApplyChecksummingDeferredCutover renders the checksumming
// comment for an apply started with --defer-cutover, which carries the
// deferred-cutover option.
func PreviewCommentApplyChecksummingDeferredCutover() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Checksumming
	tables[1].ChecksumRowsChecked = 321450
	tables[1].ChecksumRowsTotal = 1466232
	tables[2].Status = state.Task.Pending
	data := sampleApplyData(state.Apply.Checksumming, tables)
	data.DeferCutover = true
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyPostChecksum renders an apply comment where a table has
// passed the checksum and is draining the changes that accumulated during it.
func PreviewCommentApplyPostChecksum() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.PostChecksum
	tables[1].RowsCopied = 1466232
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 100
	tables[2].Status = state.Task.Pending
	return RenderApplyStatusComment(sampleApplyData(state.Apply.PostChecksum, tables))
}

// PreviewCommentApplyEstimateExceeded renders an apply comment where the active row copy has exceeded MySQL's initial estimate.
func PreviewCommentApplyEstimateExceeded() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Running
	tables[1].RowsCopied = 145000000
	tables[1].RowsTotal = 100000000
	tables[1].PercentComplete = 100
	tables[2].Status = state.Task.Pending
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Running, tables))
}

// PreviewCommentApplyThirdRunning renders an apply comment where the third table is running.
func PreviewCommentApplyThirdRunning() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Completed
	tables[2].Status = state.Task.Running
	tables[2].RowsCopied = 87231
	tables[2].RowsTotal = 523140
	tables[2].PercentComplete = 17
	tables[2].ETASeconds = 420
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Running, tables))
}

// PreviewCommentApplyVitessVSchemaOnly renders a VSchema-only Vitess apply,
// which has no per-table tasks — only the VSchema status section.
func PreviewCommentApplyVitessVSchemaOnly() string {
	data := sampleApplyData(state.Apply.Running, nil)
	data.Engine = "PlanetScale"
	data.VSchemaChanges = []apitypes.VSchemaChange{
		{Namespace: "myapp_sharded", Status: "applying", Diff: `+ "xxhash": {"type": "xxhash"}`},
	}
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyVitessDDLWithVSchema renders a Vitess apply where a DDL
// table has completed while the VSchema change is still applying.
func PreviewCommentApplyVitessDDLWithVSchema() string {
	tables := []TableProgressData{
		{
			TableName:       "users",
			DDL:             "ALTER TABLE `users` ADD COLUMN `phone` varchar(20) DEFAULT NULL",
			Status:          state.Task.Completed,
			RowsCopied:      50000,
			RowsTotal:       50000,
			PercentComplete: 100,
		},
	}
	data := sampleApplyData(state.Apply.Running, tables)
	data.Engine = "PlanetScale"
	data.DeployRequestURL = "https://app.planetscale.com/acme/myapp/deploy-requests/42"
	data.VSchemaChanges = []apitypes.VSchemaChange{
		{Namespace: "myapp_sharded", Status: "applying", Diff: `+ "xxhash": {"type": "xxhash"}`},
	}
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyVitessMultiKeyspaceVSchema renders a Vitess apply that
// changes VSchema in multiple keyspaces, each tracked independently — one
// already applied, one still applying.
func PreviewCommentApplyVitessMultiKeyspaceVSchema() string {
	data := sampleApplyData(state.Apply.Running, nil)
	data.Engine = "PlanetScale"
	data.VSchemaChanges = []apitypes.VSchemaChange{
		{Namespace: "commerce", Status: "applied", Diff: `+ "lookup_orders": {"type": "lookup_hash"}`},
		{Namespace: "commerce_sharded", Status: "applying", Diff: `+ "xxhash": {"type": "xxhash"}`},
	}
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyShardProgress renders a sharded apply where one table is
// copying across a handful of shards, exercising the inline per-shard summary
// (each shard listed, a percent on the actively-copying shards and a status
// word on the glyphs that need one).
func PreviewCommentApplyShardProgress() string {
	shards := []ShardProgressData{
		{Shard: "-40", Status: state.Task.Completed, PercentComplete: 100},
		{Shard: "40-80", Status: state.Task.WaitingForCutover, PercentComplete: 100},
		{Shard: "80-c0", Status: state.Task.Running, PercentComplete: 31},
		{Shard: "c0-", Status: state.Task.Pending},
	}
	return RenderApplyStatusComment(ApplyStatusCommentData{
		Database:    "commerce",
		Environment: "staging",
		RequestedBy: "jackjackbits",
		ApplyID:     "apply-7aa13cf03496454b",
		State:       state.Apply.Running,
		Engine:      "Vitess",
		Tables: []TableProgressData{{
			Namespace:       "commerce",
			TableName:       "users",
			DDL:             "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)",
			Status:          state.Task.Running,
			RowsCopied:      914707,
			RowsTotal:       1466232,
			PercentComplete: 62,
			ETASeconds:      195,
			Shards:          shards,
		}},
	})
}

// PreviewCommentApplyManyShardProgress renders a sharded apply where a table is
// copying across 256 shards, exercising the collapsed per-shard summary
// (per-state counts plus the slowest copier, so the line stays compact).
func PreviewCommentApplyManyShardProgress() string {
	const total = 256
	shards := make([]ShardProgressData, 0, total)
	for i := range total {
		sh := ShardProgressData{Shard: fmt.Sprintf("%02x-", i)}
		switch {
		case i < 200:
			sh.Status = state.Task.Completed
			sh.PercentComplete = 100
		case i == 247:
			sh.Status = state.Task.Running
			sh.PercentComplete = 12 // the laggard the collapsed line names
		case i < 252:
			sh.Status = state.Task.Running
			sh.PercentComplete = 55 + i%20
		default:
			sh.Status = state.Task.Pending
		}
		shards = append(shards, sh)
	}
	return RenderApplyStatusComment(ApplyStatusCommentData{
		Database:    "commerce",
		Environment: "staging",
		RequestedBy: "jackjackbits",
		ApplyID:     "apply-7aa13cf03496454b",
		State:       state.Apply.Running,
		Engine:      "Vitess",
		Tables: []TableProgressData{{
			Namespace:       "commerce",
			TableName:       "orders",
			DDL:             "ALTER TABLE `orders` ADD COLUMN `region` varchar(32)",
			Status:          state.Task.Running,
			RowsCopied:      4200000000,
			RowsTotal:       6000000000,
			PercentComplete: 70,
			ETASeconds:      5400,
			Shards:          shards,
		}},
	})
}

// PreviewCommentApplyCompleted renders a sample apply-completed comment.
func PreviewCommentApplyCompleted() string {
	tables := sampleApplyTables()
	for i := range tables {
		tables[i].Status = state.Task.Completed
	}
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Completed, tables))
}

// PreviewCommentApplyFirstFailed renders an apply comment where the first table failed.
func PreviewCommentApplyFirstFailed() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Failed
	tables[0].RowsCopied = 12045
	tables[0].RowsTotal = 1466232
	tables[0].PercentComplete = 1
	tables[1].Status = state.Task.Cancelled
	tables[2].Status = state.Task.Cancelled
	data := sampleApplyData(state.Apply.Failed, tables)
	data.ErrorMessage = PreviewErrorFirstFailed
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyFailed renders an apply comment where the middle table failed.
func PreviewCommentApplyFailed() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Failed
	tables[1].RowsCopied = 439870
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 30
	tables[2].Status = state.Task.Cancelled
	data := sampleApplyData(state.Apply.Failed, tables)
	data.ErrorMessage = PreviewErrorMiddleFailed
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyFailedBeforeRowCopy renders an apply comment where the
// first table was rejected by an engine preflight check before any rows were
// copied: the row renders without a progress bar and carries its own error
// detail, while the apply-level failure reason holds the table-qualified form
// promoted from the failed task.
func PreviewCommentApplyFailedBeforeRowCopy() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Failed
	tables[0].DDL = "ALTER TABLE `orders` MODIFY COLUMN `status` ENUM('NEW','PENDING','SHIPPED','DELIVERED') NOT NULL"
	tables[0].ErrorMessage = PreviewErrorPreflightFailed
	tables[1].Status = state.Task.Cancelled
	tables[2].Status = state.Task.Cancelled
	data := sampleApplyData(state.Apply.Failed, tables)
	data.ErrorMessage = presentation.TableFailedReason(tables[0].TableName, PreviewErrorPreflightFailed)
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyRetrying renders an apply comment where the middle table
// was interrupted by a retryable failure and the driver is redispatching it,
// with the attempt counter showing how much of the retry budget is used.
func PreviewCommentApplyRetrying() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.FailedRetryable
	tables[1].RowsCopied = 439870
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 30
	tables[1].ErrorMessage = PreviewErrorMiddleFailed
	tables[2].Status = state.Task.Pending
	data := sampleApplyData(state.Apply.FailedRetryable, tables)
	data.Attempt = 1
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyRemoteRetryablePause renders a sample comment for an
// active apply whose data plane is retrying a failed table on its own. The
// stored apply stays active through the pause, so the Retrying status is
// derived from the task rows, and no attempt count is shown — the data plane's
// attempt number does not cross the wire.
func PreviewCommentApplyRemoteRetryablePause() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.FailedRetryable
	tables[1].RowsCopied = 439870
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 30
	tables[1].ErrorMessage = PreviewErrorMiddleFailed
	tables[2].Status = state.Task.Pending
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Running, tables))
}

// PreviewCommentApplyStopped renders a sample apply-stopped comment.
func PreviewCommentApplyStopped() string {
	tables := sampleApplyTables()[:2]
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Stopped
	tables[1].RowsCopied = 1055687
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 72
	data := sampleApplyData(state.Apply.Stopped, tables)
	data.ResumeWindow = apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: previewResumeBy}
	return RenderApplyStatusComment(data)
}

// previewResumeBy is the deadline the stopped previews show for resuming.
var previewResumeBy = time.Date(2026, 3, 22, 14, 19, 0, 0, time.UTC)

// PreviewCommentApplyStoppedWindowClosed renders the stopped comment of an
// apply that can no longer resume from where it stopped, so it offers the
// cancel that lets a new apply begin the row copy over.
func PreviewCommentApplyStoppedWindowClosed() string {
	tables := sampleApplyTables()[:2]
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Stopped
	tables[1].RowsCopied = 1055687
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 72
	data := sampleApplyData(state.Apply.Stopped, tables)
	data.ResumeWindow = apitypes.ResumeWindow{State: apitypes.ResumeWindowClosed}
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyStoppedByFreeze renders the stopped comment of an apply
// that a freeze with running "stop" stopped: it names the freeze and says how
// the apply resumes.
func PreviewCommentApplyStoppedByFreeze() string {
	tables := sampleApplyTables()[:2]
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Stopped
	tables[1].RowsCopied = 1055687
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 72
	data := sampleApplyData(state.Apply.Stopped, tables)
	data.StoppedByFreeze = &apitypes.FreezeStopRef{ID: "freeze-a1b2c3", Reason: "SEV-1234: checkout errors"}
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyStoppedByEndedFreeze renders the stopped comment of an
// apply whose freeze has since ended, which says a plain start resumes it.
func PreviewCommentApplyStoppedByEndedFreeze() string {
	tables := sampleApplyTables()[:1]
	tables[0].Status = state.Task.Stopped
	data := sampleApplyData(state.Apply.Stopped, tables)
	data.StoppedByFreeze = &apitypes.FreezeStopRef{ID: "freeze-a1b2c3", Reason: "SEV-1234: checkout errors", Ended: true}
	return RenderApplyStatusComment(data)
}

// PreviewCommentStartWithdrawnByFreeze renders the comment posted when a
// freeze with running "stop" withdraws a start no driver had acted on.
func PreviewCommentStartWithdrawnByFreeze() string {
	return RenderStartWithdrawn(StartWithdrawnData{ApplyID: "apply-a1b2c3d4e5f6", Environment: "staging", StoppedByFreeze: "freeze-a1b2c3"})
}

// PreviewCommentApplyResuming renders a sample comment for an apply that has just
// been started again after a stop. During the resuming window the data plane has
// not yet reported whether the change continues from its checkpoint or restarts
// from scratch, so the row-copy percent is indeterminate: non-terminal tables
// render state-only ("Resuming…") despite carrying their pre-stop counters, while
// already-completed tables keep their final state.
func PreviewCommentApplyResuming() string {
	tables := sampleApplyTables()[:2]
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Running
	tables[1].RowsCopied = 1055687
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 72
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Resuming, tables))
}

// PreviewCommentApplyCancelled renders a sample apply-cancelled comment. A
// cancelled change is permanent (e.g. a PlanetScale deploy request cancellation)
// and cannot be resumed — the operator must open a new schema change.
func PreviewCommentApplyCancelled() string {
	tables := sampleApplyTables()[:2]
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Cancelled
	tables[1].RowsCopied = 1055687
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 72
	return RenderApplyStatusComment(sampleApplyData(state.Apply.Cancelled, tables))
}

// PreviewCommentApplyWaitingForCutover renders a sample waiting-for-cutover
// comment for a deferred apply, where cutover waits on an explicit operator
// trigger and the footer offers the pasteable cutover command.
func PreviewCommentApplyWaitingForCutover() string {
	tables := sampleApplyTables()
	for i := range tables {
		tables[i].Status = state.Task.WaitingForCutover
	}
	data := sampleApplyData(state.Apply.WaitingForCutover, tables)
	data.DeferCutover = true
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyWaitingForCutoverFrozen renders a deferred apply waiting
// for cutover while a freeze holds the cutover: the footer says so, and its
// command carries the --override placeholder, as the plan comment's does.
func PreviewCommentApplyWaitingForCutoverFrozen() string {
	tables := sampleApplyTables()
	for i := range tables {
		tables[i].Status = state.Task.WaitingForCutover
	}
	data := sampleApplyData(state.Apply.WaitingForCutover, tables)
	data.DeferCutover = true
	data.CutoverFreeze = CutoverFreeze{Held: true, OverrideOnReason: true}
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyWaitingForCutoverFirstLanded renders a deferred apply
// waiting for cutover after one table has already completed: the readiness
// line counts only the tables still facing the cutover, so the completed
// table is neither ready nor waited on.
func PreviewCommentApplyWaitingForCutoverFirstLanded() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.WaitingForCutover
	tables[2].Status = state.Task.WaitingForCutover
	data := sampleApplyData(state.Apply.WaitingForCutover, tables)
	data.DeferCutover = true
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyWaitingForCutoverAutomatic renders a sample
// waiting-for-cutover comment for a non-deferred apply, where the drive
// triggers cutover automatically and the footer tells the operator no action
// is needed.
func PreviewCommentApplyWaitingForCutoverAutomatic() string {
	tables := sampleApplyTables()
	for i := range tables {
		tables[i].Status = state.Task.WaitingForCutover
	}
	return RenderApplyStatusComment(sampleApplyData(state.Apply.WaitingForCutover, tables))
}

// PreviewCommentApplyCuttingOver renders a sample cutting-over comment.
func PreviewCommentApplyCuttingOver() string {
	tables := sampleApplyTables()
	for i := range tables {
		tables[i].Status = state.Task.CuttingOver
	}
	return RenderApplyStatusComment(sampleApplyData(state.Apply.CuttingOver, tables))
}

// PreviewCommentApplyRevertWindow renders a PlanetScale apply in its revert
// window: the change is deployed but still revertable, with a countdown to when
// it becomes permanent and the revert / skip-revert actions.
func PreviewCommentApplyRevertWindow() string {
	tables := sampleApplyTables()
	for i := range tables {
		tables[i].Status = state.Task.RevertWindow
	}
	data := sampleApplyData(state.Apply.RevertWindow, tables)
	data.Engine = "PlanetScale"
	data.DeployRequestURL = "https://app.planetscale.com/acme/myapp/deploy-requests/42"
	data.RevertExpiresAt = NowFunc().Add(28*time.Minute + 30*time.Second).UTC().Format(time.RFC3339)
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplySkippingRevert renders a PlanetScale apply after skip-revert
// was requested: the revert window is closing and the change is being made
// permanent, so no revert / skip-revert actions are offered.
func PreviewCommentApplySkippingRevert() string {
	tables := sampleApplyTables()
	for i := range tables {
		tables[i].Status = state.Task.RevertWindow
	}
	data := sampleApplyData(state.Apply.SkippingRevert, tables)
	data.Engine = "PlanetScale"
	data.DeployRequestURL = "https://app.planetscale.com/acme/myapp/deploy-requests/42"
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplyReverting renders a PlanetScale apply while its revert is in
// progress: the change is being undone, which can take minutes, so it surfaces
// as reverting rather than an ordinary in-progress apply.
func PreviewCommentApplyReverting() string {
	tables := sampleApplyTables()
	for i := range tables {
		tables[i].Status = state.Task.Reverting
	}
	data := sampleApplyData(state.Apply.Reverting, tables)
	data.Engine = "PlanetScale"
	data.DeployRequestURL = "https://app.planetscale.com/acme/myapp/deploy-requests/42"
	return RenderApplyStatusComment(data)
}

// =============================================================================
// Multi-Deployment Apply Previews (MD-10)
// =============================================================================
//
// These render the aggregate PR comment for an apply that fans out across more
// than one deployment of a single environment. The per-deployment <details>
// bodies reuse the single-deployment renderer, so each scenario seeds both the
// derived rollup (presentation.Derive) and the per-deployment detail data.

// sampleDeploymentDetail builds one deployment's single-deployment comment data
// for the per-deployment <details> body, with its own database name.
func sampleDeploymentDetail(database, applyState string, tables []TableProgressData) *ApplyStatusCommentData {
	return &ApplyStatusCommentData{
		Database:    database,
		Environment: "production",
		RequestedBy: "aparajon",
		State:       applyState,
		Engine:      "Spirit",
		ApplyID:     "apply-a1b2c3d4e5f6",
		StartedAt:   sampleTime().Add(-8 * time.Minute).UTC().Format(time.RFC3339),
		Tables:      tables,
	}
}

// PreviewCommentMultiDeploymentApplyInProgress renders a barrier rollout
// mid-flight: one deployment parked ready for cutover, one copying, two queued.
// SchemaBot cuts the parked deployment over itself, so no command is offered.
func PreviewCommentMultiDeploymentApplyInProgress() string {
	return previewBarrierRolloutInProgress(false)
}

// PreviewCommentMultiDeploymentApplyDeferredCutover renders the same barrier
// rollout started with --defer-cutover: the parked deployment waits for an
// operator, so the comment offers the cutover command.
func PreviewCommentMultiDeploymentApplyDeferredCutover() string {
	return previewBarrierRolloutInProgress(true)
}

func previewBarrierRolloutInProgress(deferCutover bool) string {
	model := presentation.Derive([]presentation.Operation{
		{Deployment: "eu", State: state.ApplyOperation.WaitingForCutover, Barrier: true},
		{Deployment: "us", State: state.ApplyOperation.Running, Barrier: true},
		{Deployment: "au", State: state.ApplyOperation.Pending, Barrier: true},
		{Deployment: "ca", State: state.ApplyOperation.Pending, Barrier: true},
	})

	euTables := sampleApplyTables()
	for i := range euTables {
		euTables[i].Status = state.Task.WaitingForCutover
	}

	usTables := sampleApplyTables()
	usTables[0].Status = state.Task.Completed
	usTables[1].Status = state.Task.Running
	usTables[1].RowsCopied = 914707
	usTables[1].RowsTotal = 1466232
	usTables[1].PercentComplete = 62
	usTables[1].ETASeconds = 195
	usTables[2].Status = state.Task.Pending

	details := []*ApplyStatusCommentData{
		sampleDeploymentDetail("payments_eu", state.Apply.WaitingForCutover, euTables),
		sampleDeploymentDetail("payments_us", state.Apply.Running, usTables),
	}
	for _, detail := range details {
		detail.DeferCutover = deferCutover
	}

	return RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-a1b2c3d4e5f6",
		Environment: "production",
		RequestedBy: "aparajon",
		StartedAt:   sampleTime().Add(-12 * time.Minute).UTC().Format(time.RFC3339),
		Details:     details,
	})
}

// PreviewCommentMultiTargetApplyInProgress renders a parallel rollout across
// two deployments of 64 targets each, with the apply's driver cap holding eight
// targets in flight and the rest queued. Each deployment rolls its targets up
// into one section: counts by status, one line per table naming the targets
// copying it, and the DDL once per distinct change. In us, eight targets also
// add a `note` column and one target failed; the rollout continues past it.
func PreviewCommentMultiTargetApplyInProgress() string {
	const addIndex = "ALTER TABLE `orders` ADD INDEX `idx_user_id`(`user_id`)"
	const addIndexAndColumn = "ALTER TABLE `orders` ADD INDEX `idx_user_id`(`user_id`), ADD COLUMN `note` text"
	const rows = 1_466_232
	var ops []presentation.Operation
	var details []*ApplyStatusCommentData
	add := func(deployment string, i int, opState, taskState, ddl string, copied, total, eta int64) {
		target := fmt.Sprintf("orders_%03d", i)
		op := presentation.Operation{Deployment: deployment, Target: target, State: opState, Parallel: true, ContinueOnFailure: true}
		if opState == state.ApplyOperation.Failed {
			op.Error = "Error 1062: Duplicate entry '12345' for key 'orders.idx_user_id'"
		}
		ops = append(ops, op)
		details = append(details, sampleDeploymentDetail(target, opState, []TableProgressData{
			{TableName: "orders", DDL: ddl, Status: taskState, RowsCopied: copied, RowsTotal: total, ETASeconds: eta},
		}))
	}
	queue := func(deployment string, i int, ddl string) {
		add(deployment, i, state.ApplyOperation.Pending, state.Task.Pending, ddl, 0, 0, 0)
	}
	for i := range 64 {
		ddl := addIndex
		if i >= 56 {
			ddl = addIndexAndColumn
		}
		switch {
		case i < 40:
			add("us", i, state.ApplyOperation.Completed, state.Task.Completed, ddl, rows, rows, 0)
		case i < 44:
			add("us", i, state.ApplyOperation.Running, state.Task.Running, ddl, 914_707, rows, 195)
		case i == 62:
			add("us", i, state.ApplyOperation.Failed, state.Task.Failed, ddl, 402_118, rows, 0)
		default:
			queue("us", i, ddl)
		}
	}
	for i := range 64 {
		if i < 4 {
			add("eu", i, state.ApplyOperation.Running, state.Task.Running, addIndex, 183_029, rows, 1_380)
			continue
		}
		queue("eu", i, addIndex)
	}

	model := presentation.Derive(ops)
	model.OperationsAtOnce = 8
	return RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-a1b2c3d4e5f6",
		Environment: "production",
		RequestedBy: "aparajon",
		StartedAt:   sampleTime().Add(-20 * time.Minute).UTC().Format(time.RFC3339),
		Details:     details,
	})
}

// PreviewCommentMultiTargetApplySummaryAlreadyHadIt renders the summary of a
// finished rollout across four targets, one of which already had the change
// when the apply was created: it ran nothing, so the comment neither names nor
// counts it.
func PreviewCommentMultiTargetApplySummaryAlreadyHadIt() string {
	const addIndex = "ALTER TABLE `orders` ADD INDEX `idx_user_id`(`user_id`)"
	const rows = 1_466_232
	var ops []presentation.Operation
	var details []*ApplyStatusCommentData
	for i := range 4 {
		target := fmt.Sprintf("orders_%03d", i)
		op := presentation.Operation{Deployment: "us", Target: target, State: state.ApplyOperation.Completed, Parallel: true, ContinueOnFailure: true}
		if i == 3 {
			op.NeverStarted = true
			op.AlreadyConverged = true
			ops = append(ops, op)
			details = append(details, sampleDeploymentDetail(target, state.Apply.Completed, nil))
			continue
		}
		ops = append(ops, op)
		details = append(details, sampleDeploymentDetail(target, state.Apply.Completed, []TableProgressData{
			{TableName: "orders", DDL: addIndex, Status: state.Task.Completed, RowsCopied: rows, RowsTotal: rows},
		}))
	}

	return RenderMultiDeploymentApplySummaryComment(MultiDeploymentApplyData{
		Model:       presentation.Derive(ops),
		ApplyID:     "apply-a1b2c3d4e5f6",
		Environment: "production",
		RequestedBy: "aparajon",
		StartedAt:   sampleTime().Add(-20 * time.Minute).UTC().Format(time.RFC3339),
		CompletedAt: sampleTime().UTC().Format(time.RFC3339),
		Details:     details,
	})
}

// PreviewCommentMultiTargetApplyInProgressOneDeployment renders a rollout
// whose one deployment addresses four targets: one done, one copying, one
// queued, and one that already had the change. With no other deployment to
// tell it apart from, the status is one line and the table lines sit under it.
func PreviewCommentMultiTargetApplyInProgressOneDeployment() string {
	const addIndex = "ALTER TABLE `orders` ADD INDEX `idx_user_id`(`user_id`)"
	const rows = 1_466_232
	target := func(i int, opState string) presentation.Operation {
		return presentation.Operation{Deployment: "us", Target: fmt.Sprintf("orders_%03d", i), State: opState, Parallel: true, ContinueOnFailure: true}
	}
	detail := func(i int, opState, taskState string, copied, eta int64) *ApplyStatusCommentData {
		return sampleDeploymentDetail(fmt.Sprintf("orders_%03d", i), opState, []TableProgressData{
			{TableName: "orders", DDL: addIndex, Status: taskState, RowsCopied: copied, RowsTotal: rows, ETASeconds: eta},
		})
	}
	converged := target(3, state.ApplyOperation.Completed)
	converged.NeverStarted = true
	converged.AlreadyConverged = true

	return RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model: presentation.Derive([]presentation.Operation{
			target(0, state.ApplyOperation.Completed),
			target(1, state.ApplyOperation.Running),
			target(2, state.ApplyOperation.Pending),
			converged,
		}),
		ApplyID:     "apply-a1b2c3d4e5f6",
		Environment: "production",
		RequestedBy: "aparajon",
		StartedAt:   sampleTime().Add(-20 * time.Minute).UTC().Format(time.RFC3339),
		Details: []*ApplyStatusCommentData{
			detail(0, state.ApplyOperation.Completed, state.Task.Completed, rows, 0),
			detail(1, state.ApplyOperation.Running, state.Task.Running, 914_707, 195),
			nil,
			sampleDeploymentDetail("orders_003", state.ApplyOperation.Completed, nil),
		},
	})
}

// PreviewCommentMultiTargetApplyStopped renders a rollout stopped part-way
// across three targets, the PR comment's side of the CLI's stopped rollout
// preview: one target had finished, the other two stopped mid-copy, so the
// table's line says how far the copy got across all three. The two stopped
// targets have their own deadlines to resume, and the one start command is
// bound by the earlier one.
func PreviewCommentMultiTargetApplyStopped() string {
	const addColumn = "ALTER TABLE `orders` ADD COLUMN `source` varchar(32) DEFAULT NULL"
	const rows = 80_000
	var ops []presentation.Operation
	var details []*ApplyStatusCommentData
	resumeBy := []time.Time{{}, previewResumeBy.Add(4 * 24 * time.Hour), previewResumeBy}
	for i, copied := range []int64{rows, 32_000, 20_000} {
		target := fmt.Sprintf("payments-%03d", i+1)
		opState, taskState := state.ApplyOperation.Stopped, state.Task.Stopped
		if copied == rows {
			opState, taskState = state.ApplyOperation.Completed, state.Task.Completed
		}
		ops = append(ops, presentation.Operation{Deployment: "prod", Target: target, State: opState, Parallel: true})
		detail := sampleDeploymentDetail(target, opState, []TableProgressData{
			{TableName: "orders", DDL: addColumn, Status: taskState, RowsCopied: copied, RowsTotal: rows, PercentComplete: int(copied * 100 / rows)},
		})
		if !resumeBy[i].IsZero() {
			detail.ResumeWindow = apitypes.ResumeWindow{State: apitypes.ResumeWindowOpen, ResumeBy: resumeBy[i]}
		}
		details = append(details, detail)
	}
	return RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       presentation.Derive(ops),
		ApplyID:     "apply-a1b2c3d4e5f6",
		Environment: "production",
		RequestedBy: "aparajon",
		StartedAt:   sampleTime().Add(-20 * time.Minute).UTC().Format(time.RFC3339),
		Details:     details,
	})
}

// PreviewCommentMultiDeploymentApplyDivergentPlans renders a rollout whose
// members were planned independently and so run different plans: `eu` is
// already at the desired schema bar one index, while `us` still needs all
// three. Each member's section names the plan it runs, so a reader can tie it
// back to the block they reviewed. The converged rollouts above name none.
func PreviewCommentMultiDeploymentApplyDivergentPlans() string {
	model := presentation.Derive([]presentation.Operation{
		{Deployment: "us", State: state.ApplyOperation.Running},
		{Deployment: "eu", State: state.ApplyOperation.Pending},
	})

	usTables := sampleApplyTables()
	usTables[0].Status = state.Task.Running
	usTables[0].RowsCopied = 914707
	usTables[0].RowsTotal = 1466232
	usTables[0].PercentComplete = 62
	usTables[0].ETASeconds = 195
	usTables[1].Status = state.Task.Pending
	usTables[2].Status = state.Task.Pending

	euTables := sampleApplyTables()[:1]
	euTables[0].Status = state.Task.Pending

	usDetail := sampleDeploymentDetail("payments_us", state.Apply.Running, usTables)
	usDetail.PlanID = "plan_7c41f9"
	euDetail := sampleDeploymentDetail("payments_eu", state.Apply.Pending, euTables)
	euDetail.PlanID = "plan_3344ab"

	return RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-a1b2c3d4e5f6",
		Environment: "production",
		RequestedBy: "aparajon",
		StartedAt:   sampleTime().Add(-6 * time.Minute).UTC().Format(time.RFC3339),
		Details:     []*ApplyStatusCommentData{usDetail, euDetail},
	})
}

// PreviewCommentMultiDeploymentApplyFailed renders a halt-on-failure rollout
// where one deployment failed: completed deployments stay completed, later
// deployments are halted, and the aggregate is failed with retry as next action.
func PreviewCommentMultiDeploymentApplyFailed() string {
	model := presentation.Derive([]presentation.Operation{
		{Deployment: "eu", State: state.ApplyOperation.Completed},
		{Deployment: "us", State: state.ApplyOperation.Failed, Error: PreviewErrorMiddleFailed},
		{Deployment: "au", State: state.ApplyOperation.Pending},
		{Deployment: "ca", State: state.ApplyOperation.Pending},
	})

	euTables := sampleApplyTables()
	for i := range euTables {
		euTables[i].Status = state.Task.Completed
	}

	usTables := sampleApplyTables()
	usTables[0].Status = state.Task.Completed
	usTables[1].Status = state.Task.Failed
	usTables[1].RowsCopied = 439870
	usTables[1].RowsTotal = 1466232
	usTables[1].PercentComplete = 30
	usTables[2].Status = state.Task.Cancelled
	usDetail := sampleDeploymentDetail("payments_us", state.Apply.Failed, usTables)
	usDetail.ErrorMessage = PreviewErrorMiddleFailed

	return RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-a1b2c3d4e5f6",
		Environment: "production",
		RequestedBy: "aparajon",
		StartedAt:   sampleTime().Add(-20 * time.Minute).UTC().Format(time.RFC3339),
		Details: []*ApplyStatusCommentData{
			sampleDeploymentDetail("payments_eu", state.Apply.Completed, euTables),
			usDetail,
		},
	})
}

// PreviewCommentMultiDeploymentApplyCompleted renders a fully completed rollout
// across all deployments — aggregate applied, no pending operator action.
func PreviewCommentMultiDeploymentApplyCompleted() string {
	model := presentation.Derive([]presentation.Operation{
		{Deployment: "eu", State: state.ApplyOperation.Completed},
		{Deployment: "us", State: state.ApplyOperation.Completed},
		{Deployment: "au", State: state.ApplyOperation.Completed},
	})

	completedTables := func() []TableProgressData {
		tables := sampleApplyTables()
		for i := range tables {
			tables[i].Status = state.Task.Completed
		}
		return tables
	}

	return RenderMultiDeploymentApplyComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-a1b2c3d4e5f6",
		Environment: "production",
		RequestedBy: "aparajon",
		StartedAt:   sampleTime().Add(-30 * time.Minute).UTC().Format(time.RFC3339),
		CompletedAt: sampleTime().Add(-2 * time.Minute).UTC().Format(time.RFC3339),
		Details: []*ApplyStatusCommentData{
			sampleDeploymentDetail("payments_eu", state.Apply.Completed, completedTables()),
			sampleDeploymentDetail("payments_us", state.Apply.Completed, completedTables()),
			sampleDeploymentDetail("payments_au", state.Apply.Completed, completedTables()),
		},
	})
}

// PreviewCommentMultiDeploymentApplySummaryCompleted renders the final summary
// comment for a fully completed rollout: the aggregate applied header with each
// deployment's terminal summary in its section.
func PreviewCommentMultiDeploymentApplySummaryCompleted() string {
	model := presentation.Derive([]presentation.Operation{
		{Deployment: "eu", State: state.ApplyOperation.Completed},
		{Deployment: "us", State: state.ApplyOperation.Completed},
		{Deployment: "au", State: state.ApplyOperation.Completed},
	})

	completedTables := func() []TableProgressData {
		tables := sampleApplyTables()
		for i := range tables {
			tables[i].Status = state.Task.Completed
		}
		return tables
	}

	return RenderMultiDeploymentApplySummaryComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-a1b2c3d4e5f6",
		Environment: "production",
		RequestedBy: "aparajon",
		StartedAt:   sampleTime().Add(-30 * time.Minute).UTC().Format(time.RFC3339),
		CompletedAt: sampleTime().Add(-2 * time.Minute).UTC().Format(time.RFC3339),
		Details: []*ApplyStatusCommentData{
			sampleDeploymentDetail("payments_eu", state.Apply.Completed, completedTables()),
			sampleDeploymentDetail("payments_us", state.Apply.Completed, completedTables()),
			sampleDeploymentDetail("payments_au", state.Apply.Completed, completedTables()),
		},
	})
}

// PreviewCommentMultiDeploymentApplySummaryFailed renders the final summary
// comment for a halt-on-failure rollout where one deployment failed: completed
// deployments carry their success summary, the failed deployment carries its
// error and retry guidance, and later deployments are halted.
func PreviewCommentMultiDeploymentApplySummaryFailed() string {
	model := presentation.Derive([]presentation.Operation{
		{Deployment: "eu", State: state.ApplyOperation.Completed},
		{Deployment: "us", State: state.ApplyOperation.Failed, Error: PreviewErrorMiddleFailed},
		{Deployment: "au", State: state.ApplyOperation.Pending},
		{Deployment: "ca", State: state.ApplyOperation.Pending},
	})

	euTables := sampleApplyTables()
	for i := range euTables {
		euTables[i].Status = state.Task.Completed
	}

	usTables := sampleApplyTables()
	usTables[0].Status = state.Task.Completed
	usTables[1].Status = state.Task.Failed
	usTables[2].Status = state.Task.Cancelled
	usDetail := sampleDeploymentDetail("payments_us", state.Apply.Failed, usTables)
	usDetail.ErrorMessage = PreviewErrorMiddleFailed

	return RenderMultiDeploymentApplySummaryComment(MultiDeploymentApplyData{
		Model:       model,
		ApplyID:     "apply-a1b2c3d4e5f6",
		Environment: "production",
		RequestedBy: "aparajon",
		StartedAt:   sampleTime().Add(-20 * time.Minute).UTC().Format(time.RFC3339),
		CompletedAt: sampleTime().Add(-1 * time.Minute).UTC().Format(time.RFC3339),
		Details: []*ApplyStatusCommentData{
			sampleDeploymentDetail("payments_eu", state.Apply.Completed, euTables),
			usDetail,
		},
	})
}

// =============================================================================
// Single-Table Apply Previews (most common case)
// =============================================================================

// sampleSingleTable returns a single table for single-table preview functions.
func sampleSingleTable() TableProgressData {
	return TableProgressData{
		TableName: "users",
		DDL:       "ALTER TABLE `users` ADD INDEX `idx_email_created` (`email`, `created_at`)",
	}
}

func sampleSingleApplyData(s string, table TableProgressData) ApplyStatusCommentData {
	return ApplyStatusCommentData{
		Database:    "testapp",
		Environment: "staging",
		RequestedBy: previewRequestedBy,
		State:       s,
		Engine:      "Spirit",
		ApplyID:     "apply-a1b2c3d4e5f6",
		StartedAt:   sampleTime().Add(-8 * time.Minute).UTC().Format(time.RFC3339),
		Tables:      []TableProgressData{table},
	}
}

// PreviewCommentApplySingleProgress renders a single-table apply in progress.
func PreviewCommentApplySingleProgress() string {
	table := sampleSingleTable()
	table.Status = state.Task.Running
	table.RowsCopied = 3500000
	table.RowsTotal = 7200000
	table.PercentComplete = 48
	table.ETASeconds = 330
	return RenderApplyStatusComment(sampleSingleApplyData(state.Apply.Running, table))
}

// PreviewCommentResumeSupersededProgress renders an old progress comment after
// a resume froze it: the final pre-stop progress collapses into a details
// block under a pointer to the fresh comment now tracking the apply.
func PreviewCommentResumeSupersededProgress() string {
	table := sampleSingleTable()
	table.Status = state.Task.Stopped
	table.RowsCopied = 2300000
	table.RowsTotal = 7200000
	table.PercentComplete = 32
	data := sampleSingleApplyData(state.Apply.Stopped, table)
	return RenderResumeSupersededProgressComment(SupersededProgressData{
		Repo:         "acme/testapp",
		PR:           42,
		NewCommentID: 2222222222,
		PreviousBody: RenderApplyStatusComment(data),
	})
}

// PreviewCommentRevertSupersededProgress renders an old progress comment after
// a user revert froze it: the final revert-window rendering collapses into a
// details block under a pointer to the fresh comment now tracking the revert.
func PreviewCommentRevertSupersededProgress() string {
	table := sampleSingleTable()
	table.Status = state.Task.RevertWindow
	table.RowsCopied = 7200000
	table.RowsTotal = 7200000
	table.PercentComplete = 100
	data := sampleSingleApplyData(state.Apply.RevertWindow, table)
	return RenderRevertSupersededProgressComment(SupersededProgressData{
		Repo:         "acme/testapp",
		PR:           42,
		NewCommentID: 2222222222,
		PreviousBody: RenderApplyStatusComment(data),
	})
}

// PreviewCommentSkipRevertSupersededProgress renders an old progress comment
// after a skip-revert froze it: the final revert-window rendering collapses
// into a details block under a pointer to the fresh comment now tracking the
// finalizing schema change.
func PreviewCommentSkipRevertSupersededProgress() string {
	table := sampleSingleTable()
	table.Status = state.Task.RevertWindow
	table.RowsCopied = 7200000
	table.RowsTotal = 7200000
	table.PercentComplete = 100
	data := sampleSingleApplyData(state.Apply.RevertWindow, table)
	return RenderSkipRevertSupersededProgressComment(SupersededProgressData{
		Repo:         "acme/testapp",
		PR:           42,
		NewCommentID: 2222222222,
		PreviousBody: RenderApplyStatusComment(data),
	})
}

// PreviewCommentCutoverCommandSupersededProgress renders the progress comment
// that waited at the deferred-cutover gate after the operator's cutover took
// effect: the waiting-for-cutover rendering collapses into a details block
// under a pointer to the fresh comment now tracking the cutover.
func PreviewCommentCutoverCommandSupersededProgress() string {
	table := sampleSingleTable()
	table.Status = state.Task.WaitingForCutover
	table.RowsCopied = 7200000
	table.RowsTotal = 7200000
	table.PercentComplete = 100
	data := sampleSingleApplyData(state.Apply.WaitingForCutover, table)
	data.DeferCutover = true
	return RenderCutoverCommandSupersededProgressComment(SupersededProgressData{
		Repo:         "acme/testapp",
		PR:           42,
		NewCommentID: 2222222222,
		PreviousBody: RenderApplyStatusComment(data),
	})
}

// PreviewCommentCutoverSuperseded renders a spent cutover prompt after a
// deferred cutover completed into a still-active apply: the prompt collapses
// into a details block under a pointer to the fresh comment now tracking the
// post-cutover phase.
func PreviewCommentCutoverSuperseded() string {
	table := sampleSingleTable()
	table.Status = state.Task.WaitingForCutover
	table.RowsCopied = 7200000
	table.RowsTotal = 7200000
	table.PercentComplete = 100
	data := sampleSingleApplyData(state.Apply.WaitingForCutover, table)
	data.DeferCutover = true
	return RenderCutoverSupersededComment(SupersededProgressData{
		Repo:         "acme/testapp",
		PR:           42,
		NewCommentID: 2222222222,
		PreviousBody: RenderApplyStatusComment(data),
	})
}

// PreviewCommentSupersededProgress renders an old progress comment after a
// freeze retry folded it without knowing which rotation superseded it: the
// final progress collapses into a details block under a pointer to the fresh
// comment now tracking the apply.
func PreviewCommentSupersededProgress() string {
	table := sampleSingleTable()
	table.Status = state.Task.Stopped
	table.RowsCopied = 2300000
	table.RowsTotal = 7200000
	table.PercentComplete = 32
	data := sampleSingleApplyData(state.Apply.Stopped, table)
	return RenderSupersededProgressComment(SupersededProgressData{
		Repo:         "acme/testapp",
		PR:           42,
		NewCommentID: 2222222222,
		PreviousBody: RenderApplyStatusComment(data),
	})
}

// PreviewCommentApplySingleCompleted renders a single-table apply completed.
func PreviewCommentApplySingleCompleted() string {
	table := sampleSingleTable()
	table.Status = state.Task.Completed
	return RenderApplyStatusComment(sampleSingleApplyData(state.Apply.Completed, table))
}

// PreviewCommentApplySingleFailed renders a single-table apply failed.
func PreviewCommentApplySingleFailed() string {
	table := sampleSingleTable()
	table.Status = state.Task.Failed
	table.PercentComplete = 1
	data := sampleSingleApplyData(state.Apply.Failed, table)
	data.ErrorMessage = PreviewErrorMiddleFailed
	return RenderApplyStatusComment(data)
}

// PreviewCommentApplySingleStopped renders a single-table apply stopped.
func PreviewCommentApplySingleStopped() string {
	table := sampleSingleTable()
	table.Status = state.Task.Stopped
	table.RowsCopied = 156342
	table.RowsTotal = 397453
	table.PercentComplete = 39
	return RenderApplyStatusComment(sampleSingleApplyData(state.Apply.Stopped, table))
}

// =============================================================================
// Apply Summary Comment Previews
// =============================================================================

// sampleSummaryData builds an ApplyStatusCommentData with both StartedAt and CompletedAt
// set so the summary shows a Duration. Default duration is 8 minutes.
func sampleSummaryData(s string, tables []TableProgressData) ApplyStatusCommentData {
	return sampleSummaryDataWithDuration(s, tables, 8*time.Minute)
}

func sampleSummaryDataWithDuration(s string, tables []TableProgressData, duration time.Duration) ApplyStatusCommentData {
	data := sampleApplyData(s, tables)
	data.StartedAt = sampleTime().Add(-duration).UTC().Format(time.RFC3339)
	data.CompletedAt = sampleTime().UTC().Format(time.RFC3339)
	return data
}

// PreviewCommentSummaryCompleted renders a sample completed summary comment.
func PreviewCommentSummaryCompleted() string {
	tables := sampleApplyTables()
	for i := range tables {
		tables[i].Status = state.Task.Completed
	}
	return RenderApplySummaryComment(sampleSummaryData(state.Apply.Completed, tables))
}

// PreviewCommentSummaryCompletedDroppedTable renders a completed summary for
// a schema change that dropped a table the pending drops quarantine kept.
func PreviewCommentSummaryCompletedDroppedTable() string {
	tables := sampleApplyTables()[:1]
	tables = append(tables, TableProgressData{
		Namespace:  "testapp",
		TableName:  "legacy_sessions",
		DDL:        "DROP TABLE `legacy_sessions`",
		ChangeType: "drop",
		Quarantine: &QuarantinedCopy{DropID: "drop-3e9b0c7d21a4f586", ExpiresAt: sampleTime().Add(7 * 24 * time.Hour)},
	})
	for i := range tables {
		tables[i].Status = state.Task.Completed
	}
	data := sampleSummaryData(state.Apply.Completed, tables)
	data.Tables[len(data.Tables)-1].Quarantine.Environment = data.Environment
	return RenderApplySummaryComment(data)
}

// sampleRollbackTables returns reverse-DDL table rows for rollback previews.
func sampleRollbackTables(status string) []TableProgressData {
	return []TableProgressData{
		{
			Namespace: "testapp",
			TableName: "users",
			DDL:       "ALTER TABLE `users` DROP INDEX `idx_email`",
			Status:    status,
		},
	}
}

// PreviewCommentRollbackStatus renders the in-place status comment for a
// running rollback apply — the headline carries rollback vocabulary for the
// apply's whole lifetime.
func PreviewCommentRollbackStatus() string {
	tables := sampleRollbackTables(state.Task.Running)
	tables[0].RowsCopied = 45000
	tables[0].RowsTotal = 100000
	tables[0].PercentComplete = 45
	data := sampleApplyData(state.Apply.Running, tables)
	data.Rollback = true
	return RenderApplyStatusComment(data)
}

// PreviewCommentRollbackOfRolloutUnsupported previews the refusal of a
// rollback of a schema change across multiple targets.
func PreviewCommentRollbackOfRolloutUnsupported() string {
	return RenderRollbackOfRolloutUnsupported(RollbackOfRolloutUnsupportedData{
		Environment:    "staging",
		Database:       "payments",
		ApplyID:        "apply-a1b2c3d4e5f6",
		RoutingChecked: true,
		PR:             PRStateOpen,
	})
}

// PreviewCommentRollbackBlockedMergedPR renders the refusal of a rollback
// command from a merged PR that holds no lock on the database.
func PreviewCommentRollbackBlockedMergedPR() string {
	return RenderRollbackBlockedMergedPR("staging", previewRequestedBy, "orders", "", RollbackLockHintNone)
}

// PreviewCommentRollbackBlockedMergedPRLockHeld renders the refusal of a
// rollback command from a merged PR that still holds the database lock.
func PreviewCommentRollbackBlockedMergedPRLockHeld() string {
	return RenderRollbackBlockedMergedPR("staging", previewRequestedBy, "orders", "", RollbackLockHintHeld)
}

// PreviewCommentRollbackBlockedMergedPRLockUnknown renders the refusal of a
// rollback command from a merged PR when the database lock could not be read.
func PreviewCommentRollbackBlockedMergedPRLockUnknown() string {
	return RenderRollbackBlockedMergedPR("staging", previewRequestedBy, "orders", "", RollbackLockHintUnknown)
}

// PreviewCommentRollbackSummaryCompleted renders the terminal summary for a
// completed rollback apply — announced as a rollback, never as an applied
// schema change.
func PreviewCommentRollbackSummaryCompleted() string {
	data := sampleSummaryData(state.Apply.Completed, sampleRollbackTables(state.Task.Completed))
	data.Rollback = true
	return RenderApplySummaryComment(data)
}

// PreviewCommentRollbackSummaryFailed renders the terminal summary for a
// rollback apply that failed. Its footer finishes the undo through the PR's
// schema files rather than offering a new apply of them as they stand, which
// would plan the change again.
func PreviewCommentRollbackSummaryFailed() string {
	data := sampleSummaryData(state.Apply.Failed, sampleRollbackTables(state.Task.Failed))
	data.Rollback = true
	data.ErrorMessage = "Lock wait timeout exceeded; try restarting transaction"
	return RenderApplySummaryComment(data)
}

// PreviewCommentRollbackNothingElse renders the reply to a rollback of an
// apply that only added enum labels. The rollback cannot remove them, so the
// reply names them rather than saying the schema matches its state before
// the apply.
func PreviewCommentRollbackNothingElse() string {
	return RenderRollbackNothingToDo("testapp", "staging", "apply-8c2f4e1a", "schemabot", RollbackKeptData{
		Changes: []*apitypes.RollbackKeptChange{
			{Namespace: "app", Name: "mood", DDL: "ALTER TYPE app.mood ADD VALUE 'meh' BEFORE 'ok'", Label: "'meh'"},
			{Namespace: "app", Name: "mood", DDL: "ALTER TYPE app.mood ADD VALUE 'happy'", Label: "'happy'"},
		},
		PlanID: "plan_5d9e3b7c",
	})
}

// PreviewCommentRollbackNotLatestApply renders the reply to a rollback of an
// apply a later schema change superseded, on the merged PR the apply came
// from: the refusal names the later apply and the way to undo this one.
func PreviewCommentRollbackNotLatestApply() string {
	return RenderRollbackRejected(RollbackRejectedData{
		ApplyID:     "apply-8c2f4e1a",
		Database:    "testapp",
		Environment: "staging",
		Reason: "apply-8c2f4e1a can't be rolled back: only the latest schema change on testapp in staging can be, and that is apply-3b7d9e2f (block/schemabot#42). " +
			RollbackUndoRemedy("apply-8c2f4e1a", PRStateMerged),
	})
}

// sampleRollbackPlanUnsafeData is a rollback plan for a PR whose apply added
// the audit_log table, so rolling it back drops the table again.
func sampleRollbackPlanUnsafeData() PlanCommentData {
	return PlanCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		ApplyID:      "apply-8c2f4e1a",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"DROP TABLE `audit_log`"},
		}},
		HasUnsafeChanges: true,
		UnsafeChanges: []UnsafeChangeData{
			{Table: "audit_log", Reason: "DROP TABLE removes all data", DDL: "DROP TABLE `audit_log`", ChangeType: "drop"},
		},
	}
}

// PreviewCommentRollbackPlanUnsafe renders a rollback plan comment whose
// rollback drops a table, naming the unsafe change and the --allow-unsafe
// consent its confirmation takes.
func PreviewCommentRollbackPlanUnsafe() string {
	return RenderRollbackPlanComment(sampleRollbackPlanUnsafeData())
}

// PreviewCommentRollbackPlanDirect renders a rollback plan comment whose
// reverse statement runs as direct execution, disclosing it on the comment
// rollback-confirm acts on.
func PreviewCommentRollbackPlanDirect() string {
	return RenderRollbackPlanComment(PlanCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		ApplyID:      "apply-8c2f4e1a",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`)"},
		}},
		DirectChanges: []DirectChangeData{
			{Table: "users", Reason: "the table has ~1,240 rows"},
		},
	})
}

// PreviewCommentRollbackPlanLeavesTablesAlone renders a rollback plan comment
// for an apply that added an index to users, where a column was added to
// orders outside SchemaBot since: the rollback drops only the index and names
// orders as a table it leaves as it is.
func PreviewCommentRollbackPlanLeavesTablesAlone() string {
	return RenderRollbackPlanComment(PlanCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		ApplyID:      "apply-8c2f4e1a",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `users` DROP INDEX `idx_email`"},
		}},
		RollbackKeeps: RollbackKeptData{LeftAlone: []*apitypes.RollbackLeftTable{{Namespace: "testapp", Name: "orders"}}},
	})
}

// sampleRollbackRestore is the quarantined copy of a refunds table that a
// rollback restores, as the rollback previews show it.
func sampleRollbackRestore() *apitypes.RollbackRestore {
	rows, bytes := int64(48_200), int64(9_437_184)
	expires := time.Date(2026, time.March, 22, 9, 30, 0, 0, time.UTC)
	return &apitypes.RollbackRestore{
		Namespace: "testapp", Table: "refunds", DropID: "drop-7d3e9f",
		EstimatedRows: &rows, EstimatedBytes: &bytes, ExpiresAt: &expires,
	}
}

// PreviewCommentRollbackPlanRestores renders a rollback plan comment for an
// apply that dropped refunds and added an index to users: the rollback
// restores refunds from quarantine with its rows, then drops the index.
func PreviewCommentRollbackPlanRestores() string {
	return RenderRollbackPlanComment(PlanCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		ApplyID:      "apply-8c2f4e1a",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `users` DROP INDEX `idx_email`"},
		}},
		RollbackRestores: []*apitypes.RollbackRestore{sampleRollbackRestore()},
	})
}

// PreviewCommentRollbackPlanEmptyTables renders a rollback plan comment for
// an apply that dropped refunds and audit_log: the copy of refunds is still
// quarantined, so the rollback restores it, but audit_log's copy was already
// dropped, so the rollback creates audit_log again without its rows.
func PreviewCommentRollbackPlanEmptyTables() string {
	return RenderRollbackPlanComment(PlanCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		ApplyID:      "apply-8c2f4e1a",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"CREATE TABLE `audit_log` (\n  `id` bigint NOT NULL,\n  `event` varchar(64) NOT NULL,\n  PRIMARY KEY (`id`)\n)"},
		}},
		RollbackRestores: []*apitypes.RollbackRestore{sampleRollbackRestore()},
		RollbackEmptyTables: []*apitypes.RollbackEmptyTable{{
			Namespace: "testapp", Table: "audit_log", Reason: apitypes.RollbackEmptyCopyDropped,
		}},
	})
}

// PreviewCommentRollbackRestoredOnly renders the comment rollback-confirm
// posts when restoring refunds was all the rollback had to do.
func PreviewCommentRollbackRestoredOnly() string {
	restore := sampleRollbackRestore()
	restore.ExpiresAt = nil
	return RenderRollbackRestored(RollbackRestoredData{
		Database: "testapp", Environment: "staging",
		Restored: []*apitypes.RollbackRestore{restore}, RestoredOnly: true,
	})
}

// PreviewCommentRollbackTablesRestored renders the comment rollback-confirm
// posts when it restored refunds and goes on to run the rest of the rollback.
func PreviewCommentRollbackTablesRestored() string {
	restore := sampleRollbackRestore()
	restore.ExpiresAt = nil
	return RenderRollbackRestored(RollbackRestoredData{
		Database: "testapp", Environment: "staging",
		Restored: []*apitypes.RollbackRestore{restore},
	})
}

// PreviewCommentRollbackBlockedRejected renders the rejection posted when a
// rollback's reverse plan contains a statement the engine refuses: the table
// grew past the direct execution bound since the apply ran, so restoring its
// composite primary key can run neither directly nor through Spirit.
func PreviewCommentRollbackBlockedRejected() string {
	return RenderBlockedChangesRollbackRejected(PlanCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  previewRequestedBy,
		IsMySQL:      true,
		DatabaseType: "mysql",
		ApplyID:      "apply-8c2f4e1a",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "testapp",
			Statements: []string{"ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `tenant_id`)"},
			Refused:    map[string]bool{"ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `tenant_id`)": true},
		}},
		BlockedChanges: previewBlockedChanges(previewRefusedStatement("users", "ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY (`id`, `tenant_id`)",
			"Spirit cannot change a primary key, and the table has ~48,200 rows, over the 10,000 row bound for direct execution")),
	})
}

// PreviewCommentRollbackBlockedRejectedKeptLabel renders the rejection of a
// PostgreSQL rollback whose apply also added an enum label and created a
// type. The rollback cannot run, and its fix is a PR that undoes the apply,
// so the comment names the label, which no PR can remove.
func PreviewCommentRollbackBlockedRejectedKeptLabel() string {
	return RenderBlockedChangesRollbackRejected(PlanCommentData{
		Database:     "testapp",
		Environment:  "staging",
		RequestedBy:  previewRequestedBy,
		DatabaseType: "postgres",
		ApplyID:      "apply-8c2f4e1a",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "app",
			Statements: []string{"DROP TABLE app.tickets", "ALTER TABLE app.metrics ALTER COLUMN value TYPE integer"},
			Refused:    map[string]bool{"ALTER TABLE app.metrics ALTER COLUMN value TYPE integer": true},
		}},
		BlockedChanges: previewBlockedChanges(previewRefusedStatement("metrics", "ALTER TABLE app.metrics ALTER COLUMN value TYPE integer",
			"retyping a column of a partitioned table rewrites every partition, which SchemaBot does not run online")),
		RollbackKeeps: RollbackKeptData{
			Changes: []*apitypes.RollbackKeptChange{
				{Namespace: "app", Name: "order_status", DDL: "ALTER TYPE app.order_status ADD VALUE 'on_hold'", Label: "'on_hold'"},
				{Namespace: "app", Name: "ticket_state", DDL: "CREATE TYPE app.ticket_state AS ENUM ('open', 'closed')"},
			},
			PlanID: "plan_5d9e3b7c",
		},
	})
}

// PreviewCommentRollbackUnsafeBlocked renders the refusal posted when
// rollback-confirm is given without --allow-unsafe on that rollback plan.
func PreviewCommentRollbackUnsafeBlocked() string {
	data := sampleRollbackPlanUnsafeData()
	data.ApplyID = ""
	return RenderRollbackUnsafeChangesBlocked(data)
}

// PreviewCommentSummaryCompletedVitessDDLWithVSchema renders a completed Vitess
// summary where the schema change included both table work and VSchema updates.
func PreviewCommentSummaryCompletedVitessDDLWithVSchema() string {
	tables := []TableProgressData{
		{
			TableName: "users",
			DDL:       "ALTER TABLE `users` ADD COLUMN `phone` varchar(20) DEFAULT NULL",
			Status:    state.Task.Completed,
		},
	}
	data := sampleSummaryData(state.Apply.Completed, tables)
	data.Engine = "PlanetScale"
	data.VSchemaChanges = []apitypes.VSchemaChange{
		{Namespace: "myapp_sharded", Status: "applied", Diff: `+ "xxhash": {"type": "xxhash"}`},
	}
	return RenderApplySummaryComment(data)
}

// PreviewCommentSummaryCompletedVitessVSchemaOnly renders a completed Vitess
// summary where only VSchema changed and there were no per-table tasks.
func PreviewCommentSummaryCompletedVitessVSchemaOnly() string {
	data := sampleSummaryData(state.Apply.Completed, nil)
	data.Engine = "PlanetScale"
	data.VSchemaChanges = []apitypes.VSchemaChange{
		{Namespace: "myapp_sharded", Status: "applied", Diff: `+ "xxhash": {"type": "xxhash"}`},
	}
	return RenderApplySummaryComment(data)
}

// PreviewCommentSummaryFailed renders a sample failed summary comment,
// including the collapsed recent-logs section every failed summary carries.
func PreviewCommentSummaryFailed() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Failed
	tables[1].DDL = "ALTER TABLE `users` DROP COLUMN `full_name`, MODIFY COLUMN `id` bigint(20) unsigned NOT NULL AUTO_INCREMENT, ADD COLUMN `name` varchar(255) NOT NULL AFTER `id`, MODIFY COLUMN `created_at` datetime NOT NULL DEFAULT current_timestamp(), DROP INDEX `idx_created_at`, DROP INDEX `idx_email`, DROP INDEX `idx_full_name`, ADD UNIQUE `idx_email`(`email`)"
	tables[1].RowsCopied = 439870
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 30
	tables[2].Status = state.Task.Cancelled
	data := sampleSummaryData(state.Apply.Failed, tables)
	// The engine reports a failure as a reason SchemaBot wrote, keyed off the
	// target's error code. The target's own words — which quote the row that
	// could not be copied — stay in the server logs.
	data.ErrorMessage = mysqlerr.ReasonFromText("(errno 1364)")
	return RenderApplySummaryComment(data) +
		RenderFailureLogs([]LogGroupData{
			{Entries: sampleFailureLogEntries("users", "unsafe warning: Field 'name' doesn't have a default value")},
		}, GitHubIssueCommentMaxChars)
}

// PreviewCommentSummaryStoppedAtCutoverOnOnlyShard renders the final summary
// of an apply on a keyspace's only shard that deferred its cutover across
// three tables. users failed while orders and products had copied and waited
// at the cutover, which could then never run, so SchemaBot stopped them,
// saved their copies, and failed the apply. The error is users' alone, and a
// note says a new apply resumes the stopped tables.
func PreviewCommentSummaryStoppedAtCutoverOnOnlyShard() string {
	tables := sampleApplyTables()
	tables[0].Status = state.Task.Stopped
	tables[1].Status = state.Task.Failed
	tables[1].RowsCopied = 439870
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 30
	tables[2].Status = state.Task.Stopped
	data := sampleSummaryData(state.Apply.Failed, tables)
	data.DeferCutover = true
	data.ErrorMessage = "lock wait timeout exceeded; try restarting transaction"
	data.StoppedAtCutover = presentation.StoppedAtCutover{Count: 2, EndedBy: "users"}
	return RenderApplySummaryComment(data)
}

// PreviewCommentSummaryFailedEngineLogs renders a failed summary for an apply
// a data plane drove. The one logs fold carries both accounts of it:
// SchemaBot's own, and the engine's account of why the copy stopped. The error
// block above them names the code and no more, because the target's own words
// quote the row it could not convert; the engine's line is what turns that
// code into something an operator can act on without leaving the PR, which is
// where the error block sends them.
func PreviewCommentSummaryFailedEngineLogs() string {
	tables := sampleApplyTables()[:2]
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Failed
	tables[1].DDL = "ALTER TABLE `users` MODIFY COLUMN `nickname` varchar(32) NOT NULL"
	tables[1].RowsCopied = 439870
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 30
	// The stored reason is what SchemaBot recorded and what its own log line
	// repeats. A reason chosen by code renders as is; only the generic sentence
	// is rewritten to point at the fold below.
	stored := mysqlerr.ReasonFromText("(errno 1265)")
	data := sampleSummaryData(state.Apply.Failed, tables)
	data.ErrorMessage = mysqlerr.PointToRenderedLogs(stored)
	return RenderApplySummaryComment(data) +
		RenderFailureLogs([]LogGroupData{
			{Label: "apply logs", Entries: sampleRemoteFailureLogEntries("users", stored)},
			{Label: "engine logs: shard-a", Entries: sampleEngineFailureLogEntries("users", "nickname")},
		}, GitHubIssueCommentMaxChars)
}

// PreviewCommentSummaryFailedEngineLogsMultiDeployment renders the logs fold
// for an apply that fanned out across two data planes. Every account keeps its
// own group: the clocks and log ids behind them are independent, so merging
// them into one stream would assert an ordering across machines.
func PreviewCommentSummaryFailedEngineLogsMultiDeployment() string {
	shardA := sampleEngineFailureLogEntries("users", "nickname")
	shardB := []LogEntryData{
		{CreatedAt: sampleTime().Add(-8*time.Minute + 30*time.Second), Level: "info", Message: "[users] copy starting: 1192044 rows estimated, 4 threads"},
		{CreatedAt: sampleTime().Add(-3 * time.Minute), Level: "info", Message: "[users] copy complete: 1192044 rows"},
		{CreatedAt: sampleTime().Add(-2 * time.Minute), Level: "info", Message: "[users] cutover complete"},
	}
	return RenderFailureLogs([]LogGroupData{
		{Label: "apply logs", Entries: sampleRemoteFailureLogEntries("users", mysqlerr.ReasonFromText("(errno 1265)"))},
		{Label: "engine logs: shard-a, target: payments-aurora-mysql-production-portfolios-001", Entries: shardA},
		{Label: "engine logs: shard-b, target: payments-aurora-mysql-production-portfolios-002", Entries: shardB},
	}, GitHubIssueCommentMaxChars)
}

// PreviewCommentSummaryStopped renders a sample stopped summary comment.
func PreviewCommentSummaryStopped() string {
	tables := sampleApplyTables()[:2]
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Stopped
	tables[1].RowsCopied = 1055687
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 72
	return RenderApplySummaryComment(sampleSummaryDataWithDuration(state.Apply.Stopped, tables, 45*time.Minute))
}

// PreviewCommentSummaryCancelled renders a sample cancelled summary comment. A
// cancelled change is permanent and cannot be resumed.
func PreviewCommentSummaryCancelled() string {
	tables := sampleApplyTables()[:2]
	tables[0].Status = state.Task.Completed
	tables[1].Status = state.Task.Cancelled
	tables[1].RowsCopied = 1055687
	tables[1].RowsTotal = 1466232
	tables[1].PercentComplete = 72
	return RenderApplySummaryComment(sampleSummaryDataWithDuration(state.Apply.Cancelled, tables, 45*time.Minute))
}

// PreviewCommentSummaryCompletedLarge renders a completed summary with 8 tables (rollup format).
func PreviewCommentSummaryCompletedLarge() string {
	tables := []TableProgressData{
		{Namespace: "testapp", TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "products", DDL: "ALTER TABLE `products` ADD INDEX `idx_price` (`price_cents`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "payments", DDL: "ALTER TABLE `payments` ADD INDEX `idx_order_id` (`order_id`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "addresses", DDL: "ALTER TABLE `addresses` ADD INDEX `idx_user_id` (`user_id`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "sessions", DDL: "ALTER TABLE `sessions` ADD INDEX `idx_expires_at` (`expires_at`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "audit_logs", DDL: "ALTER TABLE `audit_logs` ADD INDEX `idx_created_at` (`created_at`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "notifications", DDL: "ALTER TABLE `notifications` ADD INDEX `idx_user_status` (`user_id`, `status`)", Status: state.Task.Completed},
	}
	return RenderApplySummaryComment(sampleSummaryDataWithDuration(state.Apply.Completed, tables, 17*24*time.Hour+5*time.Hour))
}

// PreviewCommentSummaryFailedLarge renders a failed summary with 8 tables (rollup format).
func PreviewCommentSummaryFailedLarge() string {
	tables := []TableProgressData{
		{Namespace: "testapp", TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "users", DDL: "ALTER TABLE `users` ADD INDEX `idx_email` (`email`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "products", DDL: "ALTER TABLE `products` ADD INDEX `idx_price` (`price_cents`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "payments", DDL: "ALTER TABLE `payments` ADD INDEX `idx_order_id` (`order_id`)", Status: state.Task.Completed},
		{Namespace: "testapp", TableName: "addresses", DDL: "ALTER TABLE `addresses` ADD INDEX `idx_user_id` (`user_id`)", Status: state.Task.Failed, PercentComplete: 45},
		{Namespace: "testapp", TableName: "sessions", DDL: "ALTER TABLE `sessions` ADD INDEX `idx_expires_at` (`expires_at`)", Status: state.Task.Cancelled},
		{Namespace: "testapp", TableName: "audit_logs", DDL: "ALTER TABLE `audit_logs` ADD INDEX `idx_created_at` (`created_at`)", Status: state.Task.Cancelled},
		{Namespace: "testapp", TableName: "notifications", DDL: "ALTER TABLE `notifications` ADD INDEX `idx_user_status` (`user_id`, `status`)", Status: state.Task.Cancelled},
	}
	data := sampleSummaryDataWithDuration(state.Apply.Failed, tables, 3*time.Hour+30*time.Minute)
	data.ErrorMessage = "Error 1062: Duplicate entry '12345' for key 'addresses.idx_user_id'"
	return RenderApplySummaryComment(data) +
		RenderFailureLogs([]LogGroupData{{Entries: sampleFailureLogEntries("addresses", "Error 1062: Duplicate entry '12345' for key 'addresses.idx_user_id'")}}, GitHubIssueCommentMaxChars)
}

// PreviewCommentSummaryMultiNamespaceFailed renders a failed summary with tables from multiple namespaces.
func PreviewCommentSummaryMultiNamespaceFailed() string {
	tables := []TableProgressData{
		{Namespace: "commerce", TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: state.Task.Completed},
		{Namespace: "commerce", TableName: "payments", DDL: "ALTER TABLE `payments` ADD INDEX `idx_order_id` (`order_id`)", Status: state.Task.Completed},
		{Namespace: "customers", TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `phone` varchar(20) DEFAULT NULL", Status: state.Task.Completed},
		{Namespace: "customers", TableName: "addresses", DDL: "ALTER TABLE `addresses` ADD INDEX `idx_zip` (`zip_code`)", Status: state.Task.Failed, PercentComplete: 60},
		{Namespace: "analytics", TableName: "events", DDL: "ALTER TABLE `events` ADD INDEX `idx_created_at` (`created_at`)", Status: state.Task.Cancelled},
	}
	data := sampleSummaryData(state.Apply.Failed, tables)
	data.ErrorMessage = "table customers.addresses failed: Error 1205: Lock wait timeout exceeded"
	return RenderApplySummaryComment(data) +
		RenderFailureLogs([]LogGroupData{{Entries: sampleFailureLogEntries("addresses", "Error 1205: Lock wait timeout exceeded")}}, GitHubIssueCommentMaxChars)
}

// PreviewCommentSummaryMultiNamespaceCompleted renders a completed summary with tables from multiple namespaces.
func PreviewCommentSummaryMultiNamespaceCompleted() string {
	tables := []TableProgressData{
		{Namespace: "commerce", TableName: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_user_id` (`user_id`)", Status: state.Task.Completed},
		{Namespace: "commerce", TableName: "payments", DDL: "ALTER TABLE `payments` ADD INDEX `idx_order_id` (`order_id`)", Status: state.Task.Completed},
		{Namespace: "customers", TableName: "users", DDL: "ALTER TABLE `users` ADD COLUMN `phone` varchar(20) DEFAULT NULL", Status: state.Task.Completed},
		{Namespace: "customers", TableName: "addresses", DDL: "ALTER TABLE `addresses` ADD INDEX `idx_zip` (`zip_code`)", Status: state.Task.Completed},
		{Namespace: "analytics", TableName: "events", DDL: "ALTER TABLE `events` ADD INDEX `idx_created_at` (`created_at`)", Status: state.Task.Completed},
	}
	return RenderApplySummaryComment(sampleSummaryDataWithDuration(state.Apply.Completed, tables, 3*24*time.Hour+4*time.Hour))
}

// previewFreezeEnds is when the preview's scheduled freeze ends.
var previewFreezeEnds = time.Date(2026, 1, 15, 18, 0, 0, 0, time.UTC)

// previewFreezeApprovers are the preview deployment's freeze.github_teams.
var previewFreezeApprovers = []string{"acme/freeze-approvers", "acme/sre"}

// PreviewCommentFreezeRefused renders an apply refused by one freeze, with
// the next steps for a commenter who did not ask for an override.
func PreviewCommentFreezeRefused() string {
	return RenderChangeGateRefusal(ChangeGateRefusalData{
		TakesOverride: true,
		CommandName:   action.Apply, Environment: "production", RequestedBy: previewRequestedBy, Timestamp: "2026-01-15 14:30:00",
		Freezes:   []RefusingFreeze{{ID: "frz-7f3a", Reason: "SEV-1234: payments latency, page @payments-oncall"}},
		Approvers: previewFreezeApprovers,
	})
}

// PreviewCommentFreezeRefusedDatabase renders an apply refused by a freeze
// of the one database it changes, which names that database rather than the
// whole environment.
func PreviewCommentFreezeRefusedDatabase() string {
	return RenderChangeGateRefusal(ChangeGateRefusalData{
		TakesOverride: true,
		CommandName:   action.Apply, Environment: "production", RequestedBy: previewRequestedBy, Timestamp: "2026-01-15 14:30:00",
		Freezes: []RefusingFreeze{{
			ID: "frz-7f3a", Reason: "Data repair on testapp",
			Scope: ui.FreezeScope{Databases: []string{"testapp"}},
		}},
		Approvers: previewFreezeApprovers,
	})
}

// PreviewCommentFreezeRefusedParts renders a cutover refused by two freezes
// that cover different parts of the environment: one the database, one a
// deployment its rollout runs on.
func PreviewCommentFreezeRefusedParts() string {
	return RenderChangeGateRefusal(ChangeGateRefusalData{
		TakesOverride: true,
		CommandName:   action.Cutover, Environment: "production", RequestedBy: previewRequestedBy, Timestamp: "2026-01-15 14:30:00",
		Freezes: []RefusingFreeze{
			{ID: "frz-7f3a", Reason: "Data repair on testapp", Scope: ui.FreezeScope{Databases: []string{"testapp"}}},
			{ID: "frz-91c2", Reason: "EU maintenance window", EndsAt: &previewFreezeEnds, Scope: ui.FreezeScope{Deployments: []string{"eu"}}},
		},
		Approvers: previewFreezeApprovers,
	})
}

// PreviewCommentOverrideReasonMissing renders the reply to `--override` with
// no reason after it.
func PreviewCommentOverrideReasonMissing() string {
	return RenderInvalidOverrideReason(InvalidOverrideReasonData{Action: action.Apply, Problem: OverrideReasonMissing})
}

// PreviewCommentOverrideReasonPlaceholder renders the reply to an
// `--override` that still carries the placeholder of a command SchemaBot
// offered.
func PreviewCommentOverrideReasonPlaceholder() string {
	return RenderInvalidOverrideReason(InvalidOverrideReasonData{Action: action.Cutover, Problem: OverrideReasonPlaceholder})
}

// PreviewCommentOverrideReasonTooLong renders the reply to an `--override`
// reason over the length limit.
func PreviewCommentOverrideReasonTooLong() string {
	return RenderInvalidOverrideReason(InvalidOverrideReasonData{Action: action.Apply, Problem: OverrideReasonTooLong, Length: 520, Limit: 500})
}

// PreviewCommentFreezeRefusedSeveral renders a cutover refused by two
// freezes, one of which ends on its own.
func PreviewCommentFreezeRefusedSeveral() string {
	return RenderChangeGateRefusal(ChangeGateRefusalData{
		TakesOverride: true,
		CommandName:   action.Cutover, Environment: "production", RequestedBy: previewRequestedBy, Timestamp: "2026-01-15 14:30:00",
		Freezes: []RefusingFreeze{
			{ID: "frz-7f3a", Reason: "SEV-1234: payments latency"},
			{ID: "frz-91c2", Reason: "Holiday change freeze", EndsAt: &previewFreezeEnds},
		},
		Approvers: previewFreezeApprovers,
	})
}

// PreviewCommentFreezeOverrideRequested renders an apply refused with an
// override request recorded, and the two steps that let it through.
func PreviewCommentFreezeOverrideRequested() string {
	return RenderChangeGateRefusal(ChangeGateRefusalData{
		TakesOverride: true,
		CommandName:   action.Apply, Environment: "production", Tenant: "acme", RequestedBy: "carol", Timestamp: "2026-01-15 14:30:00",
		Freezes:   []RefusingFreeze{{ID: "frz-7f3a", Reason: "SEV-1234: payments latency"}},
		Override:  &RefusalOverrideRequest{ID: "ovr-0123456789abcdef", Requester: "carol", Author: "alice", Reason: "Index that fixes SEV-1234"},
		Approvers: previewFreezeApprovers,
	})
}

// PreviewCommentFreezeApplyConfirmRefused renders a refused apply-confirm,
// which keeps its pending confirmation, so its retry is the same command.
func PreviewCommentFreezeApplyConfirmRefused() string {
	return RenderChangeGateRefusal(ChangeGateRefusalData{
		TakesOverride: true,
		CommandName:   action.ApplyConfirm, Environment: "production", RequestedBy: previewRequestedBy, Timestamp: "2026-01-15 14:30:00",
		Freezes:   []RefusingFreeze{{ID: "frz-91c2", Reason: "Holiday change freeze", EndsAt: &previewFreezeEnds}},
		Approvers: previewFreezeApprovers,
	})
}

// previewBlockedChanges lists a sample plan's refused changes through the
// derivation a real plan's comment uses, so a preview reads the way the
// comment does.
func previewBlockedChanges(changes ...*apitypes.TableChangeResponse) []BlockedChangeData {
	return BlockedChangesData(&apitypes.PlanResponse{
		Database: "testapp",
		Changes:  []*apitypes.SchemaChangeResponse{{Namespace: "testapp", TableChanges: changes}},
	})
}

// previewRefusedStatement is a sample planned statement its engine refuses
// for the given reason. A preview marks the same statement refused in its
// keyspace's statements, so the summary counts it once.
func previewRefusedStatement(table, ddl, reason string) *apitypes.TableChangeResponse {
	change := previewBlockedChange(table, reason)
	change.DDL = ddl
	return change
}

// previewBlockedChange is a sample blocked change with no statement, such as
// a schema file the planner refuses as written, for the given reason.
func previewBlockedChange(table, reason string) *apitypes.TableChangeResponse {
	return &apitypes.TableChangeResponse{TableName: table, ExecutionMode: engine.ExecutionModeBlocked, ModeReason: reason}
}
