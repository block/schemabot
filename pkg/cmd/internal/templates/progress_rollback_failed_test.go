package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// failedProgress is a single-table apply that failed while copying, with the
// options the apply was submitted with.
func failedProgress(options map[string]string) *apitypes.ProgressResponse {
	return &apitypes.ProgressResponse{
		ApplyID:      "apply-example-91",
		Database:     "orders",
		Environment:  "staging",
		State:        state.Apply.Failed,
		ErrorMessage: "lock wait timeout exceeded",
		Options:      options,
		Tables: []*apitypes.TableProgressResponse{
			{TableName: "orders", DDL: "ALTER TABLE `orders` DROP INDEX `idx_created_at`", Status: state.Task.Failed},
		},
	}
}

// A failed rollback left part of the change it was undoing in place. Its
// guidance finishes the undo with an apply of schema files that describe the
// wanted schema, and never offers the plain new apply, which would plan the
// change again from the files as they stand.
func TestWriteProgressFailedRollbackFinishesTheUndo(t *testing.T) {
	output := ansiEscape.ReplaceAllString(captureStdout(t, func() {
		WriteProgress(ParseProgressResponse(failedProgress(map[string]string{"rollback": "true"})))
	}), "")

	assert.Regexp(t, `State:\s+Rollback failed\s+│`, output, "the state names a failed rollback")
	assert.Contains(t, output, "To recover: "+presentation.RollbackFailedRecovery+"\n")
	assert.Contains(t, output, "The rollback did not finish, so part of the change it was undoing is still in place.")
	assert.Contains(t, output, "make the schema files describe the schema you want and apply them")
	assert.NotContains(t, output, "run a new apply")
}

// A failed apply that is not a rollback keeps the new-apply guidance.
func TestWriteProgressFailedApplyOffersANewApply(t *testing.T) {
	output := ansiEscape.ReplaceAllString(captureStdout(t, func() {
		WriteProgress(ParseProgressResponse(failedProgress(nil)))
	}), "")

	assert.Contains(t, output, "To recover: Fix the error above, then run a new apply.\n")
	assert.Regexp(t, `State:\s+Failed\s+│`, output, "a failed apply that is not a rollback reads as failed")
	assert.NotContains(t, output, "The rollback did not finish")
}

// The watch view's failure footer names a failed rollback as one and gives
// the same recovery as the progress output.
func TestFormatApplyFailedNamesARollback(t *testing.T) {
	rollback := ansiEscape.ReplaceAllString(FormatApplyFailed(true, nil), "")
	assert.Equal(t, "✗ Rollback failed\n\n"+presentation.RollbackFailedRecovery, rollback)

	apply := ansiEscape.ReplaceAllString(FormatApplyFailed(false, nil), "")
	assert.Equal(t, "✗ Apply failed\n\nFix the error above, then run a new apply.", apply)
}

// A failed apply that finished some tables names them, and the ones a retry
// changes, before the recovery step.
func TestFormatApplyFailedNamesWhatARetryChanges(t *testing.T) {
	tables := []TableProgress{
		{TableName: "orders", ChangeType: "alter", Status: "completed"},
		{TableName: "users", ChangeType: "alter", Status: "failed"},
		{TableName: "products", ChangeType: "alter", Status: "pending"},
	}

	out := ansiEscape.ReplaceAllString(FormatApplyFailed(false, tables), "")

	assert.Equal(t, "✗ Apply failed\n\n'orders' is already changed. A retry changes only 'users' and 'products'.\nFix the error above, then run a new apply.", out)
}

// An apply between automatic retries shows why the last attempt failed under
// its progress, so the operator watching a terminal reads the same reason the
// JSON output carries, worded as the watchers word it.
func TestWriteProgressShowsWhyAnApplyIsRetrying(t *testing.T) {
	const reason = "session 30338 held a lock on public.orders for the whole 30s the step waited, so the step did not run and did not block the table's reads or writes"
	resp := failedProgress(nil)
	resp.State = state.Apply.FailedRetryable
	resp.Tables[0].Status = state.Task.FailedRetryable
	for _, recorded := range []string{reason, presentation.TableFailedReason(resp.Tables[0].TableName, reason)} {
		resp.ErrorMessage = recorded
		output := ansiEscape.ReplaceAllString(captureStdout(t, func() {
			WriteProgress(ParseProgressResponse(resp))
		}), "")

		assert.Contains(t, output, "Retrying: "+reason+"\n", "the reason reads the same whether or not the server put the table's name in front")
	}
}
