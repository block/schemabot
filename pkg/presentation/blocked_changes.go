package presentation

import "fmt"

// BlockedChangesHeading heads the CLI plan's and apply's list of changes an
// engine refuses to run.
const BlockedChangesHeading = "Cannot apply"

// RollbackBlockedChangesHeading heads a rollback's list of refused changes.
const RollbackBlockedChangesHeading = "Cannot roll back"

// RollbackBlockedChangesRemedy closes a rollback's list of refused changes.
// A rollback plans its own reversal each time it runs, so the next step is to
// run the rollback again rather than to plan.
const RollbackBlockedChangesRemedy = "A rollback will fail on these statements. Each reason names its fix: make it and run the rollback again, or contact your SchemaBot operators for help."

// BlockedChangeOthersUnrefused follows the refused statements of table whose
// other n planned statements no engine refuses, so the reader does not take
// the whole table for refused. It promises nothing about them applying: an
// apply still needs every refusal in the plan fixed and any unsafe change
// confirmed, which the list's heading and the plan's other sections say. table is formatted for the surface.
func BlockedChangeOthersUnrefused(table string, n int) string {
	if n == 1 {
		return fmt.Sprintf("The other statement on %s is not refused.", table)
	}
	return fmt.Sprintf("The other %d statements on %s are not refused.", n, table)
}
