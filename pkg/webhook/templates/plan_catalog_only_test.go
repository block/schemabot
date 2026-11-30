package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/glyph"
)

// A change the engine proved touches only the catalog carries an ℹ️ label
// beneath its SQL block, outside the SQL (UX-10), so a reviewer reading an ALTER on a large table can tell it
// costs the same at any size; an unlabelled change on the same table does
// not.
func TestRenderPlanComment_LabelsCatalogOnlyChanges(t *testing.T) {
	setDefault := "ALTER TABLE public.orders ALTER COLUMN note SET DEFAULT ''"
	retype := "ALTER TABLE public.orders ALTER COLUMN note TYPE varchar(20)"
	out := RenderPlanComment(PlanCommentData{
		Database:     "shop",
		Environment:  "staging",
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{
			Keyspace:    "public",
			Statements:  []string{setDefault, retype},
			CatalogOnly: map[string]bool{setDefault: true},
		}},
	})

	assert.Contains(t, out, "```sql\nALTER TABLE public.orders ALTER COLUMN note SET DEFAULT '';\n```\n\n"+glyph.Info+" Changes the catalog only; no table rewrite.\n")
	assert.Equal(t, 1, strings.Count(out, "Changes the catalog only"), out)
}
