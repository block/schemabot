package presentation

// ConstraintsRemovedLabel reads a completed step whose constraints SchemaBot
// removed after the apply failed or was cancelled
// (apitypes.TableProgressResponse.ConstraintsRemoved). The statement ran, but
// what it added is no longer on the table, so the step reads neither as
// completed nor in the count of completed steps. The CLI and the PR comment
// both use it, so the step reads the same in the terminal and on the pull
// request.
const ConstraintsRemovedLabel = "Constraint added, then removed"
