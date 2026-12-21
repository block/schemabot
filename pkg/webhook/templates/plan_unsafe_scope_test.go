package templates

import (
	"fmt"
	"testing"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/stretchr/testify/assert"
)

// A MySQL database drops the same table in several of its schemas. The plan
// comment lists the drop once and says which schemas it runs in: every one,
// a count against the schemas the plan changes when too many to name, the
// names when few, or the one schema. A plan that changes a single schema
// names none, since the heading already says where the drop runs.
func TestRenderPlanComment_UnsafeChangeNamesTheSchemasItRunsIn(t *testing.T) {
	cases := []struct {
		name  string
		drops int
		total int
		want  string
	}{
		{name: "every schema", drops: 3, total: 3, want: "1. `legacy` in all 3 schemas: drops a table"},
		{name: "too many to name", drops: 9, total: 12, want: "1. `legacy` in 9 of 12 schemas: drops a table"},
		{name: "a few", drops: 2, total: 4, want: "1. `legacy` in schemas `s0`, `s1`: drops a table"},
		{name: "one of several", drops: 1, total: 4, want: "1. `legacy` in schema `s0`: drops a table"},
		{name: "the only schema", drops: 1, total: 1, want: "1. `legacy`: drops a table"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var unsafe []UnsafeChangeData
			var changes []KeyspaceChangeData
			for i := range tc.total {
				ns := fmt.Sprintf("s%d", i)
				stmt := "ALTER TABLE `legacy` ADD COLUMN `note` text"
				if i < tc.drops {
					stmt = "DROP TABLE `legacy`"
					unsafe = append(unsafe, UnsafeChangeData{Namespace: ns, Table: "legacy", Reason: "drops a table", DDL: stmt, ChangeType: "drop"})
				}
				changes = append(changes, KeyspaceChangeData{Keyspace: ns, Statements: []string{stmt}})
			}
			out := RenderPlanComment(PlanCommentData{
				Database: "testapp", Environment: "staging", IsMySQL: true,
				HasUnsafeChanges: true,
				UnsafeChanges:    FoldUnsafeNamespaces(unsafe, presentation.SchemaNoun, tc.total),
				Changes:          changes,
			})
			assert.Contains(t, out, tc.want, "%s", out)
		})
	}
}
