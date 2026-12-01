package templates

import (
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// sqlFence matches a sql code block in a rendered PR comment and captures
// what it holds.
var sqlFence = regexp.MustCompile("(?s)```sql\n(.*?)```")

// A plan's SQL holds only the statements the apply runs, on every surface
// (UX-10). A statement that carries every kind of callout, the catalog-only
// label, an engine note and a detail of that note, renders each one as text
// beneath the statement in both the PR comment and the CLI, and neither puts
// it inside the SQL.
func TestPlanSQLHoldsOnlyStatements(t *testing.T) {
	stmt := "ALTER TABLE public.orders ADD COLUMN note text"
	notes := []string{
		"Rebuilds invalid index `public.orders_note_key`:\n" +
			"Once no build is running on it, the apply drops the invalid copy and builds it again.",
	}
	callouts := presentation.StatementCallouts(true, notes)
	require.Len(t, callouts, 3)

	comment := webhooktemplates.RenderPlanComment(webhooktemplates.PlanCommentData{
		Database:     "shop",
		Environment:  "staging",
		DatabaseType: "postgres",
		Changes: []webhooktemplates.KeyspaceChangeData{{
			Keyspace:    "public",
			Statements:  []string{stmt},
			CatalogOnly: map[string]bool{stmt: true},
			Notes:       map[string][]string{stmt: notes},
		}},
	})
	blocks := sqlFence.FindAllStringSubmatch(comment, -1)
	require.NotEmpty(t, blocks, comment)
	for _, block := range blocks {
		assert.Equal(t, stmt+";\n", block[1], "a SQL block holds more than its statement:\n%s", comment)
	}
	outside := sqlFence.ReplaceAllString(comment, "")
	for _, line := range callouts {
		assert.Contains(t, outside, line, "the PR comment leaves out a callout")
	}

	cli := captureStdout(t, func() {
		WriteSQLChanges([]DDLChange{{
			ChangeType: "ALTER", TableName: "orders", DDL: stmt,
			CatalogOnly: true, Notes: notes,
		}}, schema.DialectPostgres)
	})
	lines := strings.Split(ansiEscape.ReplaceAllString(cli, ""), "\n")
	stmtLine := -1
	for i, line := range lines {
		if strings.Contains(line, stmt) {
			stmtLine = i
		}
		assert.False(t, strings.HasPrefix(strings.TrimSpace(line), "--"), "the CLI prints a SQL comment: %q", line)
	}
	require.GreaterOrEqual(t, stmtLine, 0, cli)
	after := strings.Join(lines[stmtLine+1:], "\n")
	for _, line := range callouts {
		assert.Contains(t, after, line, "the CLI does not print a callout beneath the statement")
	}
}
