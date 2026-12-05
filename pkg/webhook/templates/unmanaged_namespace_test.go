package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const unmanagedNamespaceAction = "Restore `ns85/` to keep managing them, or keep it with only a `schema.sql` holding `-- This namespace is empty. Add CREATE TABLE declarations here.` to plan their drop."

func unmanagedNamespacePlan(tables ...string) PlanCommentData {
	return PlanCommentData{
		Database: "testapp", Environment: "staging",
		ExemptTables: []ExemptTablesData{{Namespace: "ns85", Tables: tables, Reason: "unmanaged namespace"}},
	}
}

// A plan whose schema files no longer include a namespace SchemaBot managed
// stays a no-change plan and tells the reader the namespace's tables are no
// longer managed and the two ways forward.
func TestRenderPlanComment_UnmanagedNamespaceNotice(t *testing.T) {
	out := RenderPlanComment(unmanagedNamespacePlan("t85"))

	assert.Contains(t, out, "✅ **No schema changes detected**")
	assert.Contains(t, out, "ℹ️ Tables in `ns85` are no longer managed by SchemaBot (no schema directory): `t85`\n\n"+unmanagedNamespaceAction+"\n\n")
}

// A namespace with many tables folds its names and the way forward into one
// collapsed block, whose header still carries the count and the cause.
func TestRenderPlanComment_UnmanagedNamespaceNoticeFoldsManyTables(t *testing.T) {
	tables := make([]string, 8)
	for i := range tables {
		tables[i] = fmt.Sprintf("t%d", i)
	}
	out := RenderPlanComment(unmanagedNamespacePlan(tables...))

	assert.Contains(t, out, "<summary>ℹ️ 8 tables in <code>ns85</code> are no longer managed by SchemaBot (no schema directory)</summary>")
	assert.Contains(t, out, "`t0`, `t1`")
	_, body, found := strings.Cut(out, "</summary>")
	require.True(t, found)
	assert.Contains(t, body, unmanagedNamespaceAction)
	assert.Contains(t, body, "</details>")
}

// A namespace whose name carries the plan's environment came from a templated
// directory, so the comment names the namespace, not a directory of that name,
// in both the inline and the folded form.
func TestRenderPlanComment_UnmanagedNamespaceNoticeNamesTheTemplatedDirectory(t *testing.T) {
	const action = "Restore the schema directory that declared `nsx_development` to keep managing them, or keep it with only a `schema.sql` holding `-- This namespace is empty. Add CREATE TABLE declarations here.` to plan their drop."
	plan := func(tables ...string) PlanCommentData {
		return PlanCommentData{
			Database: "testapp", Environment: "development",
			ExemptTables: []ExemptTablesData{{Namespace: "nsx_development", Tables: tables, Reason: "unmanaged namespace"}},
		}
	}

	inline := RenderPlanComment(plan("t85"))
	assert.Contains(t, inline, "Tables in `nsx_development` are no longer managed by SchemaBot (no schema directory): `t85`\n\n"+action+"\n\n")
	assert.NotContains(t, inline, "nsx_development/")

	many := make([]string, 8)
	for i := range many {
		many[i] = fmt.Sprintf("t%d", i)
	}
	_, body, found := strings.Cut(RenderPlanComment(plan(many...)), "</summary>")
	require.True(t, found)
	assert.Contains(t, body, action)
}
