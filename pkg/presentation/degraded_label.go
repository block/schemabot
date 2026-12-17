package presentation

import "github.com/block/schemabot/pkg/state"

// DegradedQualifier follows the base word of a rollout that is still running
// while one of its deployments has failed. The CLI and the PR comment each name
// a running apply in their own words, and both add this qualifier so an operator
// reads the same fact on either surface (UX-5).
const DegradedQualifier = "(degraded)"

// WithDegradedQualifier returns label unchanged for every apply state except a
// degraded rollout, where it appends DegradedQualifier. Each surface passes the
// base word it uses for a running apply, so only the qualifier is shared.
func WithDegradedQualifier(applyState, label string) string {
	if state.NormalizeState(applyState) == state.Apply.RunningDegraded {
		return label + " " + DegradedQualifier
	}
	return label
}
