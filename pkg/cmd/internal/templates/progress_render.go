package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// SGR codes, the raw escape sequences. Output to stdout takes them through the
// ANSI functions below, which emit nothing when stdout does not take color.
// Output to another stream, such as an error line on stderr, applies them
// itself under that stream's own decision (see ui.SupportsColors).
const (
	SGRBold    = "\033[1m"
	SGRCyan    = "\033[36m"
	SGRGreen   = "\033[32m"
	SGRBlue    = "\033[34m"
	SGRMagenta = "\033[35m"
	SGRRed     = "\033[31m"
	SGROrange  = "\033[38;5;208m"
	SGRReset   = "\033[0m"
	SGRDim     = "\033[2m"
	SGRYellow  = "\033[33m"
)

// sgr returns code when stdout takes color and the empty string otherwise, so
// a template that wraps text in the ANSI functions renders it byte-for-byte
// plain in a pipe, in a redirect, and under NO_COLOR.
func sgr(code string) string {
	if !ui.Colors {
		return ""
	}
	return code
}

// ANSI styling codes for stdout. Each is empty unless ui.Colors is set.
func ANSIBold() string    { return sgr(SGRBold) }
func ANSICyan() string    { return sgr(SGRCyan) }
func ANSIGreen() string   { return sgr(SGRGreen) }
func ANSIBlue() string    { return sgr(SGRBlue) }
func ANSIMagenta() string { return sgr(SGRMagenta) }
func ANSIRed() string     { return sgr(SGRRed) }
func ANSIOrange() string  { return sgr(SGROrange) }
func ANSIReset() string   { return sgr(SGRReset) }
func ANSIDim() string     { return sgr(SGRDim) }
func ANSIYellow() string  { return sgr(SGRYellow) }

// StopKeyHint is the label shown to users for the stop keybinding.
const StopKeyHint = "s stop"

// sqlKeywords are the DDL keywords to highlight. The list covers MySQL and
// PostgreSQL alike, so a statement reads the same on a terminal whichever
// dialect it is in.
var sqlKeywords = []string{
	// Shared
	"CREATE", "TABLE", "ALTER", "DROP", "INDEX", "ADD", "KEY",
	"PRIMARY", "UNIQUE", "FOREIGN", "REFERENCES", "NOT", "NULL",
	"DEFAULT", "COLLATE",
	"VARCHAR", "BIGINT", "INT", "TEXT", "TIMESTAMP", "BOOLEAN",
	"ON", "UPDATE", "CURRENT_TIMESTAMP", "IF", "EXISTS",
	// MySQL
	"AUTO_INCREMENT", "ENGINE", "CHARSET",
	// PostgreSQL
	"COLUMN", "CONSTRAINT", "CHECK", "VALIDATE", "VALID", "SET", "TYPE",
	"ENUM", "SCHEMA", "SEQUENCE", "VIEW", "FUNCTION", "TRIGGER", "EXTENSION",
	"RENAME", "TO", "USING", "WITH", "WITHOUT", "ONLY", "TIME", "ZONE",
	"TIMESTAMPTZ", "SERIAL", "BIGSERIAL", "UUID", "JSON", "JSONB", "NUMERIC",
	"INTEGER", "SMALLINT", "CASCADE", "RESTRICT", "CONCURRENTLY", "INCLUDE",
	"WHERE", "GENERATED", "ALWAYS", "AS", "IDENTITY", "STORED",
	"DEFERRABLE", "INITIALLY", "DEFERRED", "IMMEDIATE",
}

// FormatSQL applies syntax highlighting to a SQL statement.
// Keywords are highlighted in blue, table name in magenta.
// IndentSQL formats and indents a SQL statement for display.
// Multi-line statements have each line indented with the given prefix.
func IndentSQL(sql, indent string) string {
	formatted := FormatSQL(sql)
	lines := strings.Split(formatted, "\n")
	if len(lines) <= 1 {
		return indent + formatted
	}
	for i, line := range lines {
		if line != "" {
			lines[i] = indent + line
		}
	}
	return strings.Join(lines, "\n")
}

func FormatSQL(sql string) string {
	if !ui.Colors {
		return sql
	}
	result := sql

	// First, highlight the table name (comes after "TABLE ") in cyan
	result = highlightTableName(result)

	// Then highlight keywords in blue
	for _, keyword := range sqlKeywords {
		// Match keyword as whole word (case insensitive)
		// Use simple replacement - keywords in backticks won't match
		result = highlightKeyword(result, keyword)
	}
	return result
}

// highlightTableName highlights the table name after "TABLE " in magenta.
func highlightTableName(s string) string {
	upper := strings.ToUpper(s)

	// Find "TABLE " (with space after)
	idx := strings.Index(upper, "TABLE ")
	if idx == -1 {
		return s
	}

	// Skip past "TABLE "
	tableStart := idx + 6

	// Find the table name - it's either backtick-quoted or ends at space/paren
	if tableStart >= len(s) {
		return s
	}

	var tableName string
	var tableEnd int

	if s[tableStart] == '`' {
		// Backtick-quoted: find closing backtick
		closeBacktick := strings.Index(s[tableStart+1:], "`")
		if closeBacktick == -1 {
			return s
		}
		tableEnd = tableStart + 1 + closeBacktick + 1
		tableName = s[tableStart:tableEnd] // Include backticks
	} else {
		// Unquoted: find end (whitespace or paren)
		tableEnd = tableStart
		for tableEnd < len(s) && s[tableEnd] != ' ' && s[tableEnd] != '\n' && s[tableEnd] != '\t' && s[tableEnd] != '\r' && s[tableEnd] != '(' {
			tableEnd++
		}
		tableName = s[tableStart:tableEnd]
	}

	// Build result with highlighted table name
	var result strings.Builder
	result.WriteString(s[:tableStart])
	result.WriteString(ANSIMagenta())
	result.WriteString(tableName)
	result.WriteString(ANSIReset())
	result.WriteString(s[tableEnd:])

	return result.String()
}

// highlightKeyword highlights a SQL keyword in the string.
func highlightKeyword(s, keyword string) string {
	// Simple case-insensitive word boundary replacement
	keywordUpper := strings.ToUpper(keyword)

	var result strings.Builder
	i := 0
	for i < len(s) {
		idx := strings.Index(strings.ToUpper(s[i:]), keywordUpper)
		if idx == -1 {
			result.WriteString(s[i:])
			break
		}

		// Check word boundaries
		absIdx := i + idx
		isWordStart := absIdx == 0 || !isAlphaNum(s[absIdx-1])
		isWordEnd := absIdx+len(keyword) >= len(s) || !isAlphaNum(s[absIdx+len(keyword)])

		if isWordStart && isWordEnd {
			result.WriteString(s[i : i+idx])
			result.WriteString(ANSIBlue())
			result.WriteString(s[absIdx : absIdx+len(keyword)])
			result.WriteString(ANSIReset())
			i = absIdx + len(keyword)
		} else {
			result.WriteString(s[i : i+idx+1])
			i = i + idx + 1
		}
	}
	return result.String()
}

func isAlphaNum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9') || b == '_'
}

// FormatStatusLine returns a styled status line with optional ETA.
// Example output: "🔄 Copying rows... ETA 5m 30s"
func FormatStatusLine(status, eta string) string {
	styled := fmt.Sprintf("%s🔄 %s%s", ANSIBold(), status, ANSIReset())
	if eta != "" && eta != "TBD" {
		styled += fmt.Sprintf(" %sETA %s%s", ANSIDim(), strings.TrimSpace(eta), ANSIReset())
	}
	return styled
}

// FormatApplyComplete returns the styled "Apply complete" message.
func FormatApplyComplete() string {
	return fmt.Sprintf("%s%s✓ Apply complete!%s", ANSIBold(), ANSIGreen(), ANSIReset())
}

// FormatApplyCompleteWithSummary returns the "Apply complete" message with the
// change summary and the apply ID, whose control runes are removed since it
// can come from a server response.
func FormatApplyCompleteWithSummary(summary, applyID string) string {
	msg := FormatApplyComplete()
	if summary != "" {
		msg = fmt.Sprintf("%s %s", msg, summary)
	}
	if applyID == "" {
		return msg
	}
	return fmt.Sprintf("%s Apply ID: %s", msg, ui.TerminalSafeLine(applyID))
}

// FormatApplyFailed returns the styled failure message with recovery
// guidance. A failed rollback is named as one, and its guidance finishes the
// undo rather than offering a new apply, which would plan the change again.
func FormatApplyFailed(rollback bool) string {
	if rollback {
		return fmt.Sprintf("%s%s✗ Rollback failed%s", ANSIBold(), ANSIRed(), ANSIReset()) + "\n\n" + presentation.RollbackFailedRecovery
	}
	return FormatApplyFailedHeadline() + "\n\nFix the issue above, then run a new apply.\nThe new apply " + presentation.NewApplyRunsWhatRemains + "."
}

// FormatApplyFailedHeadline returns the styled "Apply failed" line alone, for
// a view whose own footer names the command that recovers it.
func FormatApplyFailedHeadline() string {
	return fmt.Sprintf("%s%s✗ Apply failed%s", ANSIBold(), ANSIRed(), ANSIReset())
}

// FormatApplyStopped returns the styled "Apply stopped" message.
func FormatApplyStopped() string {
	return fmt.Sprintf("%s%s⏹️ Apply stopped%s", ANSIBold(), ANSIYellow(), ANSIReset())
}

// FormatWatchFooter returns the footer shown during apply watch mode.
func FormatWatchFooter() string {
	return fmt.Sprintf("%sESC detach • %s%s", ANSIDim(), StopKeyHint, ANSIReset())
}

func colorWrap(code string) func(string) string {
	return func(s string) string {
		return code + s + ANSIReset()
	}
}
