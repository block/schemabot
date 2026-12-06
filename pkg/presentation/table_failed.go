package presentation

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/block/schemabot/pkg/storage"
)

// QualifiedTableName is a table's name prefixed with its namespace, the form
// an operator reads to tell apart same-named tables in different PostgreSQL
// schemas. A table with no namespace is named by itself. A component that
// holds a dot, a double quote or whitespace is double-quoted, with its own
// double quotes doubled, so two different pairs never render the same:
// a."b.t" and "a.b".t stay distinct. Ordinary names keep the plain dotted form.
func QualifiedTableName(namespace, table string) string {
	if namespace == "" || table == "" {
		return table
	}
	return quoteNameComponent(namespace) + "." + quoteNameComponent(table)
}

// quoteNameComponent double-quotes name when leaving it plain would let it be
// read as more than one name part or as a different one.
func quoteNameComponent(name string) string {
	if !strings.ContainsFunc(name, func(r rune) bool { return r == '.' || r == '"' || unicode.IsSpace(r) }) {
		return name
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// IsPostgresEngine reports whether engine is the PostgreSQL engine's name.
func IsPostgresEngine(engine string) bool {
	return strings.EqualFold(engine, storage.EnginePostgres)
}

// TableReasonNames lists the names a failure reason can call a table: its bare
// name and, for a PostgreSQL table with a namespace, its qualified name, the
// same split TaskReasonName makes. TableTaskError and RetryReason match a
// reason's prefix against these.
func TableReasonNames(postgres bool, namespace, table string) []string {
	if !postgres || namespace == "" {
		return []string{table}
	}
	return []string{table, QualifiedTableName(namespace, table)}
}

// TaskReasonName is the name a failure reason uses for a task's table. A
// PostgreSQL table is named with its schema, because one apply can change
// same-named tables in several schemas and the bare name would not say which
// one failed. A MySQL or Vitess table keeps its bare name: its namespace is
// the target's own database or keyspace, which the operator already knows.
func TaskReasonName(task *storage.Task) string {
	if task.DatabaseType == storage.DatabaseTypePostgres {
		return QualifiedTableName(task.Namespace, task.TableName)
	}
	return task.TableName
}

// TaskFailedReason is TableFailedReason for a failed task, naming its table by
// TaskReasonName.
func TaskFailedReason(task *storage.Task) string {
	return TableFailedReason(TaskReasonName(task), task.ErrorMessage)
}

// TableFailedReason is an apply's failure reason when one of its tables
// failed: the table's own error prefixed with the table's name. The data
// plane records it on the apply, and the PR comment compares a failed table's
// error against it to render the reason once.
func TableFailedReason(tableName, taskError string) string {
	return fmt.Sprintf("table %s failed: %s", tableName, taskError)
}

// TableTaskError is the table's own error inside an apply's failure reason:
// reason without its TableFailedReason prefix when the prefix names one of
// tableNames, and reason unchanged otherwise. A retrying apply records the
// same attempt's error both ways as it moves between states, so a watcher
// that compares reasons reads this form to see the error once.
func TableTaskError(reason string, tableNames ...string) string {
	for _, name := range tableNames {
		if taskError, ok := strings.CutPrefix(reason, TableFailedReason(name, "")); ok {
			return taskError
		}
	}
	return reason
}

// RetryReason is an apply's failure reason as a watcher shows it while its
// tables wait to retry. With at most one table retrying, that table is named
// on its own row, so the reason is the table's own error (TableTaskError).
// With several retrying, the prefix is the only thing that says which of them
// failed, so the reason is shown as recorded. tableNames are the apply's
// tables and retrying counts those waiting to retry.
func RetryReason(reason string, tableNames []string, retrying int) string {
	if retrying > 1 {
		return reason
	}
	return TableTaskError(reason, tableNames...)
}
