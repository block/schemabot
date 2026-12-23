package presentation

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/ddl"
)

// RetryRow is one statement of a failed apply, as the retry guidance reads
// it.
type RetryRow struct {
	Namespace string
	Table     string
	// ChangeType is the statement's recorded action, such as alter.
	ChangeType string
	// Done marks a statement whose change is in place.
	Done bool
}

// ChangesTable reports whether a statement with the recorded action
// changeType changes a table, rather than a type, a view or an index. A row
// with no recorded action predates the action column and is read as a table,
// as it always was.
func ChangesTable(changeType string) bool {
	if changeType == "" {
		return true
	}
	switch ddl.OpToStatementType(changeType) {
	case ddl.StatementCreateTable, ddl.StatementAlterTable, ddl.StatementDropTable,
		ddl.StatementRenameTable, ddl.StatementTruncateTable:
		return true
	}
	return false
}

// retryNamedRowsMax is the most rows the retry guidance names one by one.
// Past it, the guidance counts them, so a long apply's guidance stays one
// short line.
const retryNamedRowsMax = 5

// RetryScope says what the failed apply already changed and what a retry
// changes, so the reader knows what a retry will touch before running it.
// Every apply plans from the live schema, which is why a retry leaves the
// finished statements alone. It is empty when nothing is finished or nothing
// is left, where it would say nothing the reader can use. code formats a
// table name for the surface.
func RetryScope(rows []RetryRow, code func(string) string) string {
	var done, left []RetryRow
	for _, r := range rows {
		if r.Done {
			done = append(done, r)
		} else {
			left = append(left, r)
		}
	}
	if len(done) == 0 || len(left) == 0 {
		return ""
	}
	if !oneRowPerTable(rows) {
		return fmt.Sprintf("%s already ran. A retry runs only %s.",
			countNoun(len(done), "statement"), theOther(len(left), "statement"))
	}
	if len(rows) > retryNamedRowsMax {
		return fmt.Sprintf("%s already changed. A retry changes only %s.",
			countNounIs(len(done), "table"), theOther(len(left), "table"))
	}
	qualify := spansNamespaces(rows)
	name := func(r RetryRow) string {
		if qualify && r.Namespace != "" {
			return code(r.Namespace + "." + r.Table)
		}
		return code(r.Table)
	}
	verb := "is"
	if len(done) > 1 {
		verb = "are"
	}
	return fmt.Sprintf("%s %s already changed. A retry changes only %s.",
		joinNames(done, name), verb, joinNames(left, name))
}

// RetryLabel introduces the command that retries a failed apply. It opens
// with the apply's RetryScope, when there is one. The surface adds the colon
// that leads into the command.
func RetryLabel(scope string) string {
	const step = "After you fix the error above, retry with"
	if scope == "" {
		return step
	}
	return scope + " " + step
}

// oneRowPerTable reports whether each row changes a distinct table, the only
// shape in which a row reads as a table rather than a statement.
func oneRowPerTable(rows []RetryRow) bool {
	seen := make(map[[2]string]bool, len(rows))
	for _, r := range rows {
		key := [2]string{r.Namespace, r.Table}
		if !ChangesTable(r.ChangeType) || seen[key] {
			return false
		}
		seen[key] = true
	}
	return true
}

func spansNamespaces(rows []RetryRow) bool {
	for _, r := range rows[1:] {
		if r.Namespace != rows[0].Namespace {
			return true
		}
	}
	return false
}

func joinNames(rows []RetryRow, name func(RetryRow) string) string {
	names := make([]string, len(rows))
	for i, r := range rows {
		names[i] = name(r)
	}
	if len(names) == 1 {
		return names[0]
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}

func countNoun(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return fmt.Sprintf("%d %ss", n, noun)
}

func countNounIs(n int, noun string) string {
	if n == 1 {
		return "1 " + noun + " is"
	}
	return fmt.Sprintf("%d %ss are", n, noun)
}

func theOther(n int, noun string) string {
	if n == 1 {
		return "the other " + noun
	}
	return fmt.Sprintf("the other %d %ss", n, noun)
}
