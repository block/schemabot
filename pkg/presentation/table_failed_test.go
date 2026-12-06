package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// An apply's reason carries a failed table's error behind the table's name.
// TableTaskError takes that prefix off only for a table it is given, so a
// reason that names another table, or none, stays as it was.
func TestTableTaskErrorDropsTheFailedTablePrefix(t *testing.T) {
	const taskError = "the step did not run: another session held a lock on public.orders"
	reason := TableFailedReason("orders", taskError)

	assert.Equal(t, taskError, TableTaskError(reason, "users", "orders"))
	assert.Equal(t, taskError, TableTaskError(taskError, "orders"))
	assert.Equal(t, reason, TableTaskError(reason, "users"))
	assert.Equal(t, reason, TableTaskError(reason))
	assert.Equal(t, reason, TableTaskError(reason, "order"), "a table whose name is a prefix of the failed table's keeps the reason")
	assert.Empty(t, TableTaskError(TableFailedReason("orders", ""), "orders"), "a failed table with no error leaves nothing to show")
}

// A watcher shows the table's own error while one table waits to retry, as
// that table is named beside it, and the reason as recorded while several
// do, since only its prefix says which of them failed.
func TestRetryReasonKeepsTheTableOnlyWhenSeveralRetry(t *testing.T) {
	const taskError = "lock timeout"
	reason := TableFailedReason("orders", taskError)
	names := []string{"orders", "users"}

	assert.Equal(t, taskError, RetryReason(reason, names, 1))
	assert.Equal(t, taskError, RetryReason(reason, names, 0), "an apply waiting to retry with no table marked still shows the error")
	assert.Equal(t, reason, RetryReason(reason, names, 2))
	assert.Equal(t, taskError, RetryReason(taskError, names, 2))
}
