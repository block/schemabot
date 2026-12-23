package api

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A blocked rollout refuses before anything else. Another target's work runs
// only when the comment shows its plan; otherwise an empty primary plan with
// work left refuses, and the primary plan decides between running and nothing.
func TestDecideRollout(t *testing.T) {
	facts := []RolloutFacts{
		{OtherTargetsHaveWork: true, TargetsPending: true, ShowsEveryTargetPlan: true, PrimaryConverged: true},
		{Blocked: true, OtherTargetsHaveWork: true, TargetsPending: true, ShowsEveryTargetPlan: true},
		{OtherTargetsHaveWork: true, TargetsPending: true, PrimaryConverged: true},
		{OtherTargetsHaveWork: true, TargetsPending: true},
		{TargetsPending: true},
		{ShowsEveryTargetPlan: true, PrimaryConverged: true},
	}
	var got []RolloutDecision
	for _, f := range facts {
		got = append(got, DecideRollout(f))
	}
	assert.Equal(t, []RolloutDecision{RolloutRunsEveryTarget, RolloutBlocked, RolloutPending, RolloutRunsPrimary, RolloutRunsPrimary, RolloutUpToDate}, got)
	assert.Equal(t, RolloutBlocked, RolloutDecision(0), "an unset decision refuses")
}
