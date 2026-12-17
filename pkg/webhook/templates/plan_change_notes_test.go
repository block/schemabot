package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/glyph"
)

// The engine's notes about a statement render as one callout beneath its SQL
// block, an ℹ️ line with a bullet for each detail, never as comments inside
// the block, so the block holds only what the apply runs (UX-10). A newline
// inside a note stays on its one line.
func TestRenderPlanComment_NotesBeneathTheirStatement(t *testing.T) {
	create := "CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON public.events (name)"
	out := RenderPlanComment(PlanCommentData{
		Database:     "shop",
		Environment:  "staging",
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "public",
			Statements: []string{create},
			Notes: map[string][]string{create: {
				"Rebuilds invalid index `public.events_name_key`:\n" +
					"Once no build is running on it, the apply drops the invalid copy and builds it again.\n" +
					"The build fails while rows\u2028repeat its key (`name`).",
			}},
		}},
	})

	assert.Contains(t, out, "```sql\n"+
		"CREATE UNIQUE INDEX CONCURRENTLY events_name_key\n    ON public.events USING btree (name);\n```\n\n"+
		glyph.Info+" Rebuilds invalid index `public.events_name_key`:\n"+
		"- Once no build is running on it, the apply drops the invalid copy and builds it again.\n"+
		"- The build fails while rows repeat its key (`name`).\n")
}
