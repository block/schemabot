package presentation

import (
	"fmt"
	"strings"
)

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
