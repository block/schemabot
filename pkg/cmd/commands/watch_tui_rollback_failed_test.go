package commands

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// A rollback that fails in the watch view ends on the steps that finish the
// undo, read from the apply's own options on the progress poll, and never on
// the new apply that would plan the change again. An apply that is not a
// rollback keeps the new-apply guidance.
func TestWatchModel_FailedRollbackFinishesTheUndo(t *testing.T) {
	render := func(options map[string]string) string {
		progress := apitypes.ProgressResponse{
			State:        state.Apply.Failed,
			ApplyID:      "apply-example-91",
			Database:     "orders",
			Environment:  "staging",
			ErrorMessage: "lock wait timeout exceeded",
			Options:      options,
			Tables: []*apitypes.TableProgressResponse{
				{TableName: "orders", DDL: "ALTER TABLE `orders` DROP INDEX `idx_created_at`", Status: state.Task.Failed},
			},
		}
		updated, _ := NewWatchModel("http://localhost:8080", "orders", "staging", false).Update(parseProgressResult(&progress))
		return updated.(WatchModel).View().Content
	}

	rollback := render(map[string]string{"rollback": "true"})
	assert.Contains(t, rollback, "✗ Rollback failed")
	assert.Contains(t, rollback, presentation.RollbackFailedRecovery)
	assert.NotContains(t, rollback, "run a new apply")

	apply := render(nil)
	assert.Contains(t, apply, "✗ Apply failed")
	assert.Contains(t, apply, "Fix the issue above, then run a new apply.")
	assert.NotContains(t, apply, "The rollback did not finish")
}
