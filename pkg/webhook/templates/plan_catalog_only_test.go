package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/glyph"
)

// A change the engine proved touches only the catalog carries an ℹ️ label
// beneath its SQL block, outside the SQL (UX-10), so a reviewer reading an
// ALTER on a large table can tell it costs the same at any size. A change
// whose statements all touch only the catalog carries the label once, under
// the one block that holds them. A change with a statement that rewrites the
// table is not labelled, since it costs what that statement costs.
func TestRenderPlanComment_LabelsCatalogOnlyChanges(t *testing.T) {
	setDefault := "ALTER TABLE public.orders ALTER COLUMN note SET DEFAULT ''"
	dropDefault := "ALTER TABLE public.orders ALTER COLUMN status DROP DEFAULT"
	retype := "ALTER TABLE public.items ALTER COLUMN note TYPE varchar(20)"
	retypedDefault := "ALTER TABLE public.items ALTER COLUMN note SET DEFAULT ''"
	out := RenderPlanComment(PlanCommentData{
		Database:     "shop",
		Environment:  "staging",
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{
			Keyspace:    "public",
			Statements:  []string{setDefault, dropDefault, retype, retypedDefault},
			CatalogOnly: map[string]bool{setDefault: true, dropDefault: true, retypedDefault: true},
		}},
	})

	assert.Contains(t, out, "```sql\n"+
		"ALTER TABLE public.orders ALTER COLUMN note SET DEFAULT '';\n"+
		"ALTER TABLE public.orders ALTER COLUMN status DROP DEFAULT;\n"+
		"```\n\n"+glyph.Info+" Changes the catalog only; no table rewrite.\n")
	assert.Contains(t, out, "```sql\n"+
		"ALTER TABLE public.items ALTER COLUMN note TYPE varchar(20);\n"+
		"ALTER TABLE public.items ALTER COLUMN note SET DEFAULT '';\n"+
		"```\n")
	assert.Equal(t, 2, strings.Count(out, "```sql"), "one block per table's change")
	assert.Equal(t, 1, strings.Count(out, "Changes the catalog only"), out)
}

// A NOT NULL PostgreSQL adds in four steps renders as one block holding every
// step in the order the apply runs them, with the one line beneath saying
// what the change does to the table. The long first step wraps beneath the
// table name so the block's copy button does not cover it.
func TestRenderPlanComment_ShowsAMultiStepChangeAsOneBlock(t *testing.T) {
	out := PreviewCommentPlanSetNotNull()
	assert.Equal(t, 1, strings.Count(out, "```sql"), out)
	assert.Contains(t, out, "```sql\n"+
		"ALTER TABLE app.orders\n"+
		"    ADD CONSTRAINT orders_coupon_code_not_null_check CHECK (coupon_code IS NOT NULL) NOT VALID;\n"+
		"ALTER TABLE app.orders VALIDATE CONSTRAINT orders_coupon_code_not_null_check;\n"+
		"ALTER TABLE app.orders ALTER COLUMN coupon_code SET NOT NULL;\n"+
		"ALTER TABLE app.orders DROP CONSTRAINT orders_coupon_code_not_null_check;\n"+
		"```\n\n"+glyph.Info+" Scans the table to check its existing rows; reads and writes continue, and the table is not rewritten.\n")
	assert.NotContains(t, out, "Changes the catalog only")
}

// An index swap PostgreSQL runs as a concurrent build, a drop and a rename
// renders as one block. The parser names no table for the drop or the rename,
// so the block groups them by the table the engine planned them under, as
// `schemabot plan` does.
func TestRenderPlanComment_GroupsAnIndexSwapByItsPlannedTable(t *testing.T) {
	build := "CREATE UNIQUE INDEX CONCURRENTLY orders_email_key_new ON public.orders USING btree (lower(email))"
	drop := "DROP INDEX CONCURRENTLY public.orders_email_key"
	rename := "ALTER INDEX public.orders_email_key_new RENAME TO orders_email_key"
	other := "ALTER TABLE public.items ADD COLUMN note text"
	out := RenderPlanComment(PlanCommentData{
		Database:     "shop",
		Environment:  "staging",
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "public",
			Statements: []string{build, drop, rename, other},
			Tables:     map[string]string{build: "orders", drop: "orders", rename: "orders", other: "items"},
		}},
	})

	assert.Equal(t, 2, strings.Count(out, "```sql"), out)
	assert.Contains(t, out, "```sql\n"+
		"CREATE UNIQUE INDEX CONCURRENTLY orders_email_key_new ON public.orders USING btree (lower(email));\n"+
		"DROP INDEX CONCURRENTLY public.orders_email_key;\n"+
		"ALTER INDEX public.orders_email_key_new RENAME TO orders_email_key;\n"+
		"```\n", out)
}

// A step of a PostgreSQL apply keeps a row of its own with its status, and a
// long one-clause ALTER TABLE in that row wraps beneath its table name as it
// does in the plan comment, so the block's copy button does not cover it.
func TestRenderApplyStatusComment_WrapsALongStepBeneathItsTable(t *testing.T) {
	out := RenderApplyStatusComment(ApplyStatusCommentData{
		ApplyID:  "apply-wrap",
		Database: "shop",
		Engine:   "postgres",
		State:    "running",
		Tables: []TableProgressData{{
			TableName: "orders",
			Status:    "pending",
			DDL:       "ALTER TABLE app.orders ADD CONSTRAINT orders_coupon_code_not_null_check CHECK (coupon_code IS NOT NULL) NOT VALID",
		}},
	})
	assert.Contains(t, out, "```sql\n"+
		"ALTER TABLE app.orders\n"+
		"    ADD CONSTRAINT orders_coupon_code_not_null_check CHECK (coupon_code IS NOT NULL) NOT VALID;\n"+
		"```", out)
}
