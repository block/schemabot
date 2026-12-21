package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// estimatesChange is the change a database split into schemas runs in each of
// them: the same statement, which names no schema.
const estimatesChange = "ALTER TABLE `estimates` DROP COLUMN `held_version`, ADD COLUMN `pending_digest` varchar(64) NULL DEFAULT NULL"

// sixteenSchemas is a database split into sixteen schemas, every one of which
// runs estimatesChange except the one at odd, which runs another change.
func sixteenSchemas(odd int) []KeyspaceChangeData {
	var changes []KeyspaceChangeData
	for i := 1; i <= 16; i++ {
		stmt := estimatesChange
		if i == odd {
			stmt = "ALTER TABLE `estimates` ADD COLUMN `pending_digest` varchar(64) NULL DEFAULT NULL"
		}
		changes = append(changes, KeyspaceChangeData{
			Keyspace:   fmt.Sprintf("ledger_%d", i),
			Statements: []string{stmt},
			Tables:     map[string]string{stmt: "estimates"},
		})
	}
	return changes
}

// A database split into sixteen schemas runs the same change in fifteen of
// them and a different one in the twelfth. The plan shows the shared change
// once, headed by how many of the schemas run it with their names in a
// collapsed grid, and the twelfth schema's change once under its own name, so
// the one schema that differs is not lost among fifteen copies of the rest.
func TestPlanCommentShowsIdenticalSchemaChangesOnce(t *testing.T) {
	out := RenderPlanComment(PlanCommentData{
		Database: "ledger", Environment: "staging", DatabaseType: "mysql", IsMySQL: true,
		Changes: sixteenSchemas(12),
	})

	assert.Equal(t, 1, strings.Count(out, "DROP COLUMN `held_version`"), "%s", out)
	assert.Equal(t, 2, strings.Count(out, "ADD COLUMN `pending_digest`"), "%s", out)
	assert.Contains(t, out, "#### Schema Names: 15 of 16 schemas\n<details>\n<summary>Schema Names</summary>", "%s", out)
	assert.Contains(t, out, "#### Schema Name: `ledger_12`\n", "%s", out)
	assert.Less(t, strings.Index(out, "Schema Names: 15 of 16"), strings.Index(out, "Schema Name: `ledger_12`"),
		"the folds come in the order of their first schema")
	assert.Contains(t, out, "📋 **Plan**: **16** tables to alter", "the summary still counts the work in every schema")
}

// A few schemas that run the same change are named inline, and the change is
// shown once.
func TestPlanCommentNamesAFewIdenticalSchemasInline(t *testing.T) {
	out := RenderPlanComment(PlanCommentData{
		Database: "ledger", Environment: "staging", DatabaseType: "mysql", IsMySQL: true,
		Changes: sixteenSchemas(0)[:3],
	})

	assert.Equal(t, 1, strings.Count(out, "DROP COLUMN `held_version`"), "%s", out)
	assert.Contains(t, out, "#### Schema Names: `ledger_1`, `ledger_2`, `ledger_3`\n", "%s", out)
}

// The DDL budget is shared across the blocks the comment renders, so sixteen
// schemas that fold into two blocks count as two.
func TestCountPlanDDLBlocksCountsFoldedSchemasOnce(t *testing.T) {
	assert.Equal(t, 2, countPlanDDLBlocks(sixteenSchemas(12), true))
	assert.Equal(t, 1, countPlanDDLBlocks(sixteenSchemas(0), true))
}

// Sixteen keyspaces share one VSchema diff, so the comment renders it once and
// gives that one diff the whole VSchema budget rather than a sixteenth of it.
func TestPlanCommentGivesAFoldedVSchemaDiffTheWholeBudget(t *testing.T) {
	diff := "+" + strings.Repeat("v", maxCommentVSchemaDiffLen/4)
	var changes []KeyspaceChangeData
	for i := 1; i <= 16; i++ {
		changes = append(changes, KeyspaceChangeData{Keyspace: fmt.Sprintf("ledger_%d", i), VSchemaChanged: true, VSchemaDiff: diff})
	}
	out := RenderPlanComment(PlanCommentData{Database: "ledger", Environment: "staging", DatabaseType: "vitess", Changes: changes})

	assert.Equal(t, 1, strings.Count(out, diff), "the diff renders once and whole:\n%s", out)
}
