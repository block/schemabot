package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// The engine's notes about a change render inside its SQL block, one comment
// line each above the statement, so they stay with the statement they
// describe. A newline inside a note stays on its comment line.
func TestRenderPlanComment_NotesAboveTheirStatement(t *testing.T) {
	create := "CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON public.events (name)"
	out := RenderPlanComment(PlanCommentData{
		Database:     "shop",
		Environment:  "staging",
		DatabaseType: "postgres",
		Changes: []KeyspaceChangeData{{
			Keyspace:   "public",
			Statements: []string{create},
			Notes: map[string][]string{create: {
				`rebuilds invalid index "public"."events_name_key": once no build is running on it, drops the invalid copy and builds it again`,
				"the build fails while rows\nrepeat its key (\"name\")",
			}},
		}},
	})

	assert.Contains(t, out, "```sql\n"+
		`-- rebuilds invalid index "public"."events_name_key": once no build is running on it, drops the invalid copy and builds it again`+"\n"+
		`-- the build fails while rows repeat its key ("name")`+"\n"+
		"CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON public.events USING btree (name);\n```\n")
}
