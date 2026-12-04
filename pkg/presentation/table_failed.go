package presentation

import "fmt"

// TableFailedReason is an apply's failure reason when one of its tables
// failed: the table's own error prefixed with the table's name. The data
// plane records it on the apply, and the PR comment compares a failed table's
// error against it to render the reason once.
func TableFailedReason(tableName, taskError string) string {
	return fmt.Sprintf("table %s failed: %s", tableName, taskError)
}
