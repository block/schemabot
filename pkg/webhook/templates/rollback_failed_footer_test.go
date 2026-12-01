package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// A failed rollback's comments say the change it was undoing is still partly
// in place and finish the undo through the PR's schema files, since a new
// apply of them as they stand would plan the change again. A failed apply
// that is not a rollback keeps the retry command.
func TestFailedRollbackFooterFinishesTheUndo(t *testing.T) {
	const finish = presentation.RollbackFailedLeftInPlace +
		" To finish undoing it once the failure above is resolved, revert the change in this PR's schema files" +
		" and add or toggle a `# nonce` comment line in the database's `schemabot.yaml` so the directory is still planned." +
		" Push, then run:\n```\nschemabot apply -e staging\n```\n"

	summary := sampleSummaryData(state.Apply.Failed, sampleRollbackTables(state.Task.Failed))
	summary.Rollback = true
	rendered := RenderApplySummaryComment(summary)
	assert.Contains(t, rendered, "Rollback Failed")
	assert.Contains(t, rendered, "\n---\n\n"+finish)
	assert.NotContains(t, rendered, presentation.RetryLabel)

	progress := sampleApplyData(state.Apply.Failed, sampleRollbackTables(state.Task.Failed))
	progress.Rollback = true
	rendered = RenderApplyStatusComment(progress)
	assert.Contains(t, rendered, "\n---\n\n"+finish)
	assert.NotContains(t, rendered, presentation.RetryLabel)

	apply := sampleSummaryData(state.Apply.Failed, sampleRollbackTables(state.Task.Failed))
	rendered = RenderApplySummaryComment(apply)
	assert.Contains(t, rendered, presentation.RetryLabel+":\n```\nschemabot apply -e staging\n```\n")
	assert.NotContains(t, rendered, presentation.RollbackFailedLeftInPlace)
}
