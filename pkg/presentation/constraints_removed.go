package presentation

import "fmt"

// constraintNoun counts steps whose constraints were removed.
var constraintNoun = Noun{Singular: "constraint", Plural: "constraints"}

const constraintsRemovedTail = "added, then removed"

// ConstraintsRemovedLabel reads a completed step whose constraints SchemaBot
// removed after the apply failed or was cancelled
// (apitypes.TableProgressResponse.ConstraintsRemoved). The statement ran, but
// what it added is no longer on the table, so the step reads neither as
// completed nor in the count of completed steps. The CLI and the PR comment
// both use it, so the step reads the same in the terminal and on the pull
// request.
const ConstraintsRemovedLabel = "Constraint " + constraintsRemovedTail

// ConstraintsRemovedCount counts steps by the same reading: "1 constraint
// added, then removed", "2 constraints added, then removed".
func ConstraintsRemovedCount(steps int) string {
	return constraintNoun.Count(steps) + " " + constraintsRemovedTail
}

// ConstraintsRemovedClause reads a step run on several targets where SchemaBot
// removed the constraints it added on removed of them, whatever the rollup's
// outcome, so a completed, cancelled, or failed table never drops the targets
// that no longer have what the step added. It is empty when no target had them
// removed. A target with its constraints removed is counted here and not as
// completed, so the rest of the line counts only the targets that kept the
// step.
func ConstraintsRemovedClause(removed, targets int) string {
	if removed == 0 {
		return ""
	}
	return fmt.Sprintf("↩ %s on %s", ConstraintsRemovedLabel, CoveragePhrase(TargetNoun, removed, targets))
}
