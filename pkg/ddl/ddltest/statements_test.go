package ddltest

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The scan finds statements in SQL fences and in terminal output, where the
// CLI indents them under a heading, including one that ends without a
// semicolon. A quote of a schema file line is the person's own text and is
// left out.
func TestMarkdownStatementsFindsSQLAndTerminalStatements(t *testing.T) {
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
	}, MarkdownStatements(markdown))
}

// A statement the CLI prints under a table name keeps its own line breaks,
// with the indentation of its first line removed from each of them.
func TestTerminalStatementsRemovesTheCLIIndentation(t *testing.T) {
	output := strings.Join([]string{
		"     + orders:",
		"       CREATE TABLE `orders` (",
		"           `id` bigint NOT NULL",
		"       );",
		"",
		"  Plan: 1 to add.",
	}, "\n")
	assert.Equal(t, []string{"CREATE TABLE `orders` (\n    `id` bigint NOT NULL\n);"}, TerminalStatements(output))
}

// A statement the formatter would lay out differently, such as a schema
// file's own text, is not in the shared form.
func TestRendersAsFormattedRejectsAStatementTheFormatterWouldChange(t *testing.T) {
	formatted := "CREATE TABLE `orders` (\n    `id` bigint NOT NULL,\n    PRIMARY KEY (`id`)\n);"
	assert.True(t, RendersAsFormatted(t, formatted))
	assert.False(t, RendersAsFormatted(t, "CREATE TABLE `orders` (\n  `id` BIGINT NOT NULL,\n  PRIMARY KEY (`id`)\n);"))
}
