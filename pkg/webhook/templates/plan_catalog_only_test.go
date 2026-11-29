package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A change the engine proved touches only the catalog carries a label inside
// its SQL block, so a reviewer reading an ALTER on a large table can tell it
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

	assert.Contains(t, out, "```sql\n-- changes the catalog only; no table rewrite\nALTER TABLE public.orders ALTER COLUMN note SET DEFAULT '';\n```\n")
	assert.Equal(t, 1, strings.Count(out, "-- changes the catalog only; no table rewrite"), out)
}
