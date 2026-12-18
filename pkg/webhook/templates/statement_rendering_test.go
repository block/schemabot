package templates

import (
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/schema"
)

// fileLocation matches the heading that names a line in a schema file, as in
// "**`testapp/orders.sql`, line 12:** ...".
var fileLocation = regexp.MustCompile("^\\*\\*`[^`]+`, line [0-9]+:\\*\\*")

// statementStart matches the first line of a statement in terminal output.
var statementStart = regexp.MustCompile(`^\s*(CREATE|ALTER|DROP|RENAME)\s+(TABLE|INDEX|UNIQUE|SCHEMA|VIEW|TYPE)\b`)

// Every statement a PR comment, check summary or CLI command shows reads
// exactly as the shared formatter renders it, so the same statement looks the
// same on every surface. A surface that printed a statement any other way,
// as the parser's canonical text or as the raw plan output, would show a form
// the formatter would change. The previews in TEMPLATES.md are generated from
// the production renderers, so a new surface that bypasses the formatter
// fails here.
func TestPreviewedStatementsReadAsTheSharedFormatterRendersThem(t *testing.T) {
	raw, err := os.ReadFile("../../../TEMPLATES.md")
	require.NoError(t, err, "read the generated previews")
	statements := previewedStatements(string(raw))
	require.NotEmpty(t, statements, "the previews show statements")
	for _, stmt := range statements {
		assert.True(t, rendersAsFormatted(t, stmt), "statement is not in the shared formatter's form:\n%s", stmt)
	}
}

// The scan finds statements in SQL fences and in terminal output, where the
// CLI indents them under a heading, including one that ends without a
// semicolon. A quote of a schema file line is the person's own text and is
// left out.
func TestPreviewedStatementsFindsSQLAndTerminalStatements(t *testing.T) {
	markdown := strings.Join([]string{
		"```sql",
		"ALTER TABLE `orders`",
		"    ADD COLUMN `note` text;",
		"ALTER TABLE `orders` ADD INDEX `idx_note` (`note`)",
		"```",
		"**`app/orders.sql`, line 3:** SchemaBot doesn't manage this trigger.",
		"```sql",
		"CREATE TRIGGER t BEFORE UPDATE ON orders …",
		"```",
		"```",
		"  Plan:",
		"    DROP TABLE `old`;",
		"  Done.",
		"```",
	}, "\n")
	assert.Equal(t, []string{
		"ALTER TABLE `orders`\n    ADD COLUMN `note` text;",
		"ALTER TABLE `orders` ADD INDEX `idx_note` (`note`)",
		"DROP TABLE `old`;",
	}, previewedStatements(markdown))
}

// previewedStatements returns every statement in markdown's SQL fences and
// bare terminal fences. A fence under a heading that names a schema file line
// quotes that file as the person wrote it, so they can find the line, and is
// not a statement SchemaBot renders.
func previewedStatements(markdown string) []string {
	var statements []string
	for _, f := range codeFences(markdown) {
		if f.quotesFile {
			continue
		}
		statements = append(statements, f.statements()...)
	}
	return statements
}

// codeFence is one fenced block of markdown: its lines, whether it is tagged
// as SQL, and whether it quotes a schema file under a heading naming a line.
type codeFence struct {
	sql, quotesFile bool
	lines           []string
}

// codeFences splits markdown into its fenced blocks.
func codeFences(markdown string) []codeFence {
	var fences []codeFence
	var open *codeFence
	before := ""
	for line := range strings.SplitSeq(markdown, "\n") {
		m := fenceLine.FindStringSubmatch(line)
		switch {
		case m != nil && open == nil:
			open = &codeFence{sql: strings.EqualFold(m[1], "sql"), quotesFile: fileLocation.MatchString(before)}
		case m != nil:
			fences = append(fences, *open)
			open, before = nil, ""
		case open != nil:
			open.lines = append(open.lines, line)
		case strings.TrimSpace(line) != "":
			before = line
		}
	}
	return fences
}

// statements returns the statements in the fence. A statement runs from a
// line that opens one to the line ending in a semicolon, a blank line, or the
// end of the fence, with the first line's indentation removed from every line.
// In terminal output, where the CLI prints other text around statements, only
// a statement keyword opens one.
func (f codeFence) statements() []string {
	var statements, current []string
	indent := ""
	end := func() {
		if current != nil {
			statements = append(statements, strings.Join(current, "\n"))
		}
		current = nil
	}
	for _, line := range f.lines {
		if current == nil {
			if !f.opensStatement(line) {
				continue
			}
			indent = line[:len(line)-len(strings.TrimLeft(line, " "))]
		}
		if strings.TrimSpace(line) == "" {
			end()
			continue
		}
		current = append(current, strings.TrimPrefix(line, indent))
		if strings.HasSuffix(strings.TrimSpace(line), ";") {
			end()
		}
	}
	end()
	return statements
}

// opensStatement reports whether line can be a statement's first line.
func (f codeFence) opensStatement(line string) bool {
	if strings.TrimSpace(line) == "" {
		return false
	}
	return f.sql || statementStart.MatchString(line)
}

// rendersAsFormatted reports whether stmt is the shared formatter's output
// under a dialect whose parser reads it. A statement a parser rejects comes
// back from the formatter unchanged, so that dialect proves nothing. A
// PostgreSQL statement can also parse as MySQL, so either dialect's form
// passes.
func rendersAsFormatted(t *testing.T, stmt string) bool {
	for _, dialect := range []schema.Dialect{schema.DialectMySQL, schema.DialectPostgres} {
		parser, err := ddl.ParserForDialect(dialect)
		require.NoError(t, err, "parser for %s", dialect)
		if _, _, err := parser.Classify(stmt); err != nil {
			continue
		}
		if ddl.FormatDDLForDialect(dialect, stmt) == stmt {
			return true
		}
	}
	return false
}
