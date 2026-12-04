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
		assert.Equal(t, "ALTER TABLE public.orders\n    ADD COLUMN note text;\n", block[1], "a SQL block holds more than its statement:\n%s", comment)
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
		if strings.Contains(line, "ADD COLUMN note text") {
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

// The CLI prints a change PostgreSQL runs in several steps under its table's
// name once, every step in order, with the change's one note beneath them.
func TestWriteSQLChangesPrintsAChangeOnceWithItsSteps(t *testing.T) {
	scan := "Scans the table to check its existing rows; reads and writes continue, and the table is not rewritten."
	cli := captureStdout(t, func() {
		WriteSQLChanges([]DDLChange{
			{ChangeType: "ALTER", TableName: "users", DDL: "ALTER TABLE public.users ADD CONSTRAINT users_name_not_null_check CHECK (name IS NOT NULL) NOT VALID", CatalogOnly: true},
			{ChangeType: "ALTER", TableName: "users", DDL: "ALTER TABLE public.users VALIDATE CONSTRAINT users_name_not_null_check", Notes: []string{scan}},
			{ChangeType: "ALTER", TableName: "users", DDL: "ALTER TABLE public.users ALTER COLUMN name SET NOT NULL", CatalogOnly: true},
			{ChangeType: "ALTER", TableName: "users", DDL: "ALTER TABLE public.users DROP CONSTRAINT users_name_not_null_check", CatalogOnly: true},
		}, schema.DialectPostgres)
	})
	plain := ansiEscape.ReplaceAllString(cli, "")
	assert.Equal(t, 1, strings.Count(plain, "~ users\n"), "the table's name prints once:\n%s", plain)
	assert.Equal(t, 1, strings.Count(plain, scan), plain)
	assert.NotContains(t, plain, "Changes the catalog only", "a change with a step that scans the table is not labelled catalog-only")
	assert.Less(t, strings.Index(plain, "ADD CONSTRAINT"), strings.Index(plain, "VALIDATE CONSTRAINT"))
	assert.Less(t, strings.Index(plain, "SET NOT NULL"), strings.Index(plain, "DROP CONSTRAINT"))
	assert.Greater(t, strings.Index(plain, scan), strings.Index(plain, "DROP CONSTRAINT"), "the note follows every step")
}
