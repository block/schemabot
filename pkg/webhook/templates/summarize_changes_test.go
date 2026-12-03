package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// SummarizeChanges powers the aggregate check's Change column. It must never
// return an empty summary for a plan that has changes — an em dash there would
// read as "no changes" on a safety-critical surface — and its create/alter/drop
// and vschema counts must match the plan comment's summary.
func TestSummarizeChanges(t *testing.T) {
	t.Run("counts a refused statement apart from the work", func(t *testing.T) {
		const refused = "ALTER TABLE users ALTER COLUMN email TYPE citext"
		data := PlanCommentData{
			DatabaseType: "postgres",
			Changes: []KeyspaceChangeData{{
				Keyspace:   "public",
				Statements: []string{"ALTER TABLE orders ADD COLUMN note text", refused},
				Refused:    map[string]bool{refused: true},
			}},
		}
		assert.Equal(t, "1 alter, 1 refused", SummarizeChanges(data))
	})

	t.Run("counts refusals for a database type with no parser", func(t *testing.T) {
		const refused = "ALTER TABLE users ADD COLUMN email text"
		data := PlanCommentData{
			DatabaseType: "unknown",
			Changes: []KeyspaceChangeData{{
				Keyspace:   "app",
				Statements: []string{"ALTER TABLE orders ADD COLUMN note text", refused},
				Refused:    map[string]bool{refused: true},
			}},
		}
		assert.Equal(t, "1 DDL statement, 1 refused", SummarizeChanges(data))
	})

	t.Run("counts create, alter, drop", func(t *testing.T) {
		data := PlanCommentData{
			DatabaseType: "mysql",
			IsMySQL:      true,
			Changes: []KeyspaceChangeData{{
				Keyspace: "orders",
				Statements: []string{
					"CREATE TABLE a (id INT)",
					"CREATE TABLE b (id INT)",
					"ALTER TABLE c ADD COLUMN d INT",
					"DROP TABLE e",
				},
			}},
		}
		assert.Equal(t, "2 creates, 1 alter, 1 drop", SummarizeChanges(data))
	})

	t.Run("deduplicates alters by table", func(t *testing.T) {
		data := PlanCommentData{
			Database:     "testapp",
			DatabaseType: "mysql",
			IsMySQL:      true,
			Changes: []KeyspaceChangeData{{Keyspace: "testapp", Statements: []string{
				"ALTER TABLE `users` DROP PRIMARY KEY, ADD PRIMARY KEY(`id`, `tenant_id`)",
				"ALTER TABLE `orders` ADD CONSTRAINT `fk_orders_user` FOREIGN KEY (`user_id`) REFERENCES `users`(`id`)",
				"ALTER TABLE `orders` ADD COLUMN `notes` text",
			}}},
		}
		require.Equal(t, "2 alters", SummarizeChanges(data))
	})

	t.Run("counts rejected statements as other", func(t *testing.T) {
		data := PlanCommentData{Database: "app", DatabaseType: "mysql", IsMySQL: true,
			Changes: []KeyspaceChangeData{{Keyspace: "app", Statements: []string{
				"ALTER TABLE `orders` ADD COLUMN `a` text", "THIS IS NOT SQL AT ALL",
			}}}}
		require.Contains(t, RenderPlanComment(data), "**1** table to alter, 1 other DDL statement")
		require.Equal(t, "1 alter, 1 other DDL statement", SummarizeChanges(data))
	})

	t.Run("counts drop and create separately for one table", func(t *testing.T) {
		data := PlanCommentData{DatabaseType: "mysql", IsMySQL: true, Changes: []KeyspaceChangeData{{
			Keyspace: "app", Statements: []string{"DROP TABLE `orders`", "CREATE TABLE `orders` (`id` int) ENGINE=InnoDB"},
		}}}
		require.Equal(t, "1 create, 1 drop", SummarizeChanges(data))
	})

	t.Run("counts the same table in separate keyspaces", func(t *testing.T) {
		data := PlanCommentData{DatabaseType: "vitess", Changes: []KeyspaceChangeData{
			{Keyspace: "ks1", Statements: []string{"ALTER TABLE `orders` ADD COLUMN `a` text"}},
			{Keyspace: "ks2", Statements: []string{"ALTER TABLE `orders` ADD COLUMN `a` text"}},
		}}
		require.Equal(t, "2 alters", SummarizeChanges(data))
	})

	t.Run("names unbucketed DDL alongside a vschema update", func(t *testing.T) {
		data := PlanCommentData{DatabaseType: "vitess", Changes: []KeyspaceChangeData{{
			Keyspace: "app", VSchemaChanged: true, VSchemaDiff: "+ x",
			Statements: []string{"CREATE VIEW v AS SELECT 1", "TRUNCATE TABLE t"},
		}}}
		require.Contains(t, RenderPlanComment(data), "2 DDL statements, **1** vschema update")
		require.Equal(t, "2 DDL statements · 1 vschema update", SummarizeChanges(data))
	})

	t.Run("counts PostgreSQL DDL under its own grammar", func(t *testing.T) {
		// PostgreSQL column types the MySQL family's parser rejects must still
		// classify, so the summary counts them instead of undercounting the plan.
		data := PlanCommentData{
			DatabaseType: "postgres",
			Changes: []KeyspaceChangeData{{
				Keyspace: "orders",
				Statements: []string{
					"CREATE TABLE a (id uuid, payload jsonb, created_at timestamptz)",
					"ALTER TABLE b ADD COLUMN raw bytea",
				},
			}},
		}
		assert.Equal(t, "1 create, 1 alter", SummarizeChanges(data))
	})

	t.Run("counts labels added to a PostgreSQL enum type as one type alter", func(t *testing.T) {
		data := PlanCommentData{
			DatabaseType: "postgres",
			Changes: []KeyspaceChangeData{{
				Keyspace: "orders",
				Statements: []string{
					"ALTER TABLE b ADD COLUMN raw bytea",
					"ALTER TYPE orders.order_status ADD VALUE 'paid' BEFORE 'shipped'",
					"ALTER TYPE orders.order_status ADD VALUE 'delivered'",
				},
			}},
		}
		assert.Equal(t, "1 alter, 1 type alter", SummarizeChanges(data))
	})

	t.Run("counts a PostgreSQL create set as one create", func(t *testing.T) {
		data := PlanCommentData{
			DatabaseType: "postgres",
			Changes: []KeyspaceChangeData{{
				Keyspace: "orders",
				Statements: []string{
					"CREATE TABLE t (id bigint, v text); CREATE INDEX t_v_idx ON t (v)",
				},
			}},
		}
		counts := countStatementTypes(data.Changes, data.DatabaseType)
		assert.Equal(t, 1, counts.Created)
		assert.Zero(t, counts.Altered)
		assert.Zero(t, counts.Dropped)
		assert.Zero(t, counts.Other)
	})

	t.Run("counts a MySQL create index as an index to create", func(t *testing.T) {
		changes := []KeyspaceChangeData{{
			Keyspace:   "orders",
			Statements: []string{"CREATE INDEX `i` ON `t` (`v`)"},
		}}
		counts := countStatementTypes(changes, "mysql")
		assert.Zero(t, counts.Created)
		assert.Zero(t, counts.Altered)
		assert.Zero(t, counts.Dropped)
		assert.Equal(t, 1, counts.IndexesCreated)
		assert.Zero(t, counts.Other)
	})

	t.Run("counts each type and table a PostgreSQL set of new objects creates", func(t *testing.T) {
		// The set is one change, but a reviewer reads it as one type and two
		// tables to create; the index ships with its new table.
		changes := []KeyspaceChangeData{{
			Keyspace:   "public",
			Statements: []string{"CREATE TYPE order_status AS ENUM ('new', 'paid'); CREATE TABLE orders (id bigint, status order_status); CREATE INDEX orders_status_idx ON orders (status); CREATE TABLE refunds (id bigint, status order_status)"},
		}}
		counts := countStatementTypes(changes, "postgres")
		assert.Equal(t, 2, counts.Created)
		assert.Equal(t, 1, counts.TypesCreated)
		assert.Zero(t, counts.IndexesCreated)
		assert.Zero(t, counts.Other)
	})

	t.Run("counts a PostgreSQL table created with its row security as a table to create", func(t *testing.T) {
		// The create and its row security run as one change. A reviewer reads
		// it as one table to create, as the CLI counts it, not as another DDL
		// statement.
		changes := []KeyspaceChangeData{{
			Keyspace: "app",
			Statements: []string{
				"CREATE TABLE app.categories (id bigint PRIMARY KEY, name text NOT NULL)",
				"CREATE TABLE app.notes (id bigint PRIMARY KEY, owner text NOT NULL);\n" +
					"ALTER TABLE \"app\".\"notes\" ENABLE ROW LEVEL SECURITY;\n" +
					"ALTER TABLE \"app\".\"notes\" NO FORCE ROW LEVEL SECURITY;\n" +
					"CREATE POLICY \"notes_owner\" ON \"app\".\"notes\" AS PERMISSIVE FOR ALL TO PUBLIC USING ((owner = CURRENT_USER))",
			},
		}}
		counts := countStatementTypes(changes, "postgres")
		assert.Equal(t, 2, counts.Created)
		assert.Zero(t, counts.Other)
	})

	t.Run("counts a PostgreSQL index on an existing table beside a create set", func(t *testing.T) {
		// A greenfield create set is one table to create however many indexes
		// it carries; each concurrent index build on an existing table is one
		// index to create, whether or not the plan also alters that table, and
		// it never makes its table a table to alter.
		data := PlanCommentData{
			DatabaseType: "postgres",
			Changes: []KeyspaceChangeData{{
				Keyspace: "orders",
				Statements: []string{
					`ALTER TABLE "app"."settings" ADD COLUMN file_prefix text`,
					`ALTER TABLE "app"."payments" ALTER COLUMN amount TYPE numeric`,
					`CREATE TABLE "app"."recalls" (id bigint PRIMARY KEY, payment_id bigint); CREATE INDEX recalls_payment_idx ON "app"."recalls" (payment_id)`,
					`CREATE INDEX CONCURRENTLY payments_settled_idx ON "app"."payments" (settled_at)`,
					`CREATE INDEX CONCURRENTLY referrals_referred_idx ON "app"."referrals" (referred_at)`,
				},
			}},
		}
		assert.Equal(t, "1 create, 2 alters, 2 index creates", SummarizeChanges(data))
		var summary strings.Builder
		writePlanSummary(&summary, data, 5, 0)
		assert.Equal(t, "📋 **Plan**: **1** table to create, **2** tables to alter, **2** indexes to create\n\n", summary.String())
	})

	t.Run("names a PostgreSQL index-only plan as index work", func(t *testing.T) {
		data := PlanCommentData{
			DatabaseType: "postgres",
			Changes: []KeyspaceChangeData{{
				Keyspace: "orders",
				Statements: []string{
					`CREATE INDEX CONCURRENTLY payments_settled_idx ON "app"."payments" (settled_at)`,
					`DROP INDEX CONCURRENTLY payments_legacy_idx`,
				},
			}},
		}
		assert.Equal(t, "1 index create, 1 index drop", SummarizeChanges(data))
		var summary strings.Builder
		writePlanSummary(&summary, data, 2, 0)
		assert.Equal(t, "📋 **Plan**: **1** index to create, **1** index to drop\n\n", summary.String())
	})

	tests := []struct {
		name            string
		statements      []string
		wantSummary     string
		wantPlanSummary string
	}{
		{
			name: "mixed table and other statements",
			statements: []string{
				"ALTER TABLE orders ADD COLUMN state text",
				"CREATE EXTENSION IF NOT EXISTS citext",
				"COMMENT ON TABLE orders IS 'customer orders'",
			},
			wantSummary:     "1 alter, 2 other DDL statements",
			wantPlanSummary: "📋 **Plan**: **1** table to alter, 2 other DDL statements\n\n",
		},
		{
			name:            "one table change and one other statement",
			statements:      []string{"ALTER TABLE orders ADD COLUMN state text", "CREATE EXTENSION IF NOT EXISTS citext"},
			wantSummary:     "1 alter, 1 other DDL statement",
			wantPlanSummary: "📋 **Plan**: **1** table to alter, 1 other DDL statement\n\n",
		},
		{
			name:            "only unbucketed statements keep the raw total",
			statements:      []string{"CREATE EXTENSION IF NOT EXISTS citext", "COMMENT ON TABLE orders IS 'customer orders'"},
			wantSummary:     "2 DDL statements",
			wantPlanSummary: "📋 **Plan**: 2 DDL statements\n\n",
		},
		{
			name:            "a created type is counted as a type",
			statements:      []string{"ALTER TABLE orders ADD COLUMN state order_state", "CREATE TYPE order_state AS ENUM ('new', 'paid')"},
			wantSummary:     "1 alter, 1 type create",
			wantPlanSummary: "📋 **Plan**: **1** table to alter, **1** type to create\n\n",
		},
		{
			name:            "bucketed statements stay unchanged",
			statements:      []string{"ALTER TABLE orders ADD COLUMN state text"},
			wantSummary:     "1 alter",
			wantPlanSummary: "📋 **Plan**: **1** table to alter\n\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			data := PlanCommentData{
				DatabaseType: "postgres",
				Changes: []KeyspaceChangeData{{
					Keyspace:   "orders",
					Statements: tt.statements,
				}},
			}

			assert.Equal(t, tt.wantSummary, SummarizeChanges(data))
			var summary strings.Builder
			writePlanSummary(&summary, data, len(tt.statements), 0)
			assert.Equal(t, tt.wantPlanSummary, summary.String())
		})
	}

	t.Run("appends vschema updates for non-MySQL", func(t *testing.T) {
		data := PlanCommentData{
			DatabaseType: "vitess",
			IsMySQL:      false,
			Changes: []KeyspaceChangeData{{
				Keyspace:       "orders",
				Statements:     []string{"CREATE TABLE a (id INT)"},
				VSchemaChanged: true,
			}},
		}
		assert.Equal(t, "1 create · 1 vschema update", SummarizeChanges(data))
	})

	t.Run("vschema-only change for non-MySQL", func(t *testing.T) {
		data := PlanCommentData{
			IsMySQL: false,
			Changes: []KeyspaceChangeData{{Keyspace: "orders", VSchemaChanged: true}},
		}
		assert.Equal(t, "1 vschema update", SummarizeChanges(data))
	})

	t.Run("per-shard-only DDL is classified once per distinct statement", func(t *testing.T) {
		data := PlanCommentData{
			IsMySQL:      false,
			DatabaseType: "vitess",
			Changes: []KeyspaceChangeData{{
				Keyspace: "orders",
				Shards: []KeyspaceShardChange{
					{Shard: "-80", Statements: []string{"ALTER TABLE a ADD COLUMN b INT"}},
					{Shard: "80-", Statements: []string{"ALTER TABLE a ADD COLUMN b INT"}},
				},
			}},
		}
		assert.Equal(t, "1 alter", SummarizeChanges(data))
	})

	t.Run("a statement confined to one shard is counted", func(t *testing.T) {
		// The collapsed namespace-level Statements carry only the change every
		// shard shares; the CREATE INDEX on a second table exists on one drifted
		// shard alone. The comment renders the per-shard DDL, so the summary
		// counts from it and names that index instead of reporting the
		// collapsed view.
		data := PlanCommentData{
			IsMySQL:      false,
			DatabaseType: "vitess",
			Changes: []KeyspaceChangeData{{
				Keyspace:   "orders",
				Statements: []string{"ALTER TABLE a ADD COLUMN b INT"},
				Shards: []KeyspaceShardChange{
					{Shard: "-80", Statements: []string{"ALTER TABLE a ADD COLUMN b INT", "CREATE INDEX `i` ON `c` (`d`)"}},
					{Shard: "80-", Statements: []string{"ALTER TABLE a ADD COLUMN b INT"}},
				},
			}},
		}
		assert.Equal(t, "1 alter, 1 index create", SummarizeChanges(data))
		totalStatements, _ := countChanges(data.Changes)
		assert.Equal(t, 2, totalStatements)
	})

	t.Run("a table whose shards diverge is one table to alter", func(t *testing.T) {
		// Two shard groups render two different ALTER statements against the
		// same table; the summary counts tables, so it reports one alter while
		// the raw statement total still sees both.
		data := PlanCommentData{
			IsMySQL:      false,
			DatabaseType: "vitess",
			Changes: []KeyspaceChangeData{{
				Keyspace:   "orders",
				Statements: []string{"ALTER TABLE a ADD COLUMN b INT"},
				Shards: []KeyspaceShardChange{
					{Shard: "-80", Statements: []string{"ALTER TABLE a ADD COLUMN b INT"}},
					{Shard: "80-", Statements: []string{"ALTER TABLE a ADD COLUMN b INT, ADD COLUMN c INT"}},
				},
			}},
		}
		assert.Equal(t, "1 alter", SummarizeChanges(data))
		totalStatements, _ := countChanges(data.Changes)
		assert.Equal(t, 2, totalStatements)
	})

	t.Run("no changes returns empty", func(t *testing.T) {
		assert.Empty(t, SummarizeChanges(PlanCommentData{IsMySQL: true}))
	})
}
