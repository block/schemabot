package presentation

import (
	"strings"

	"github.com/block/schemabot/pkg/ui"
)

// maxStatementExcerptRunes bounds a refused statement's excerpt: enough to
// recognize the statement, never its whole body.
const maxStatementExcerptRunes = 120

// StatementExcerpt is a refused statement's first non-blank line, cut to a
// recognizable length, with "…" marking that more of the statement follows.
func StatementExcerpt(statement string) string {
	lines := strings.Split(strings.TrimSpace(ui.StripControlText(statement)), "\n")
	first := strings.TrimRight(lines[0], " \t\r")
	more := len(lines) > 1
	if runes := []rune(first); len(runes) > maxStatementExcerptRunes {
		first = strings.TrimRight(string(runes[:maxStatementExcerptRunes]), " ")
		more = true
	}
	if first == "" {
		return ""
	}
	if more {
		first += " …"
	}
	return first
}
