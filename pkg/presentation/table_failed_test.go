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
}
