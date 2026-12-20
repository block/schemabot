package templates

import (
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/ddl/ddltest"
)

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
	statements := ddltest.MarkdownStatements(string(raw))
	require.NotEmpty(t, statements, "the previews show statements")
	for _, stmt := range statements {
		assert.True(t, ddltest.RendersAsFormatted(t, stmt), "statement is not in the shared formatter's form:\n%s", stmt)
	}
}
