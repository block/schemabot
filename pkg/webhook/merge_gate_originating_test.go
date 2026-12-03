package webhook

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A merge gate request keeps its durable retry only for a fold that stopped
// before publishing. A fold that published and now waits on a participant's
// Check Run completes the request, because the participant's own completion
// re-folds the leader.
func TestAggregateFoldNeedsAnotherPass(t *testing.T) {
	for name, tc := range map[string]struct {
		followUp aggregateFoldFollowUp
		want     bool
	}{
		"head moved or unverified":       {followUp: aggregateFoldScheduleRefold, want: true},
		"published, participant pending": {followUp: aggregateFoldScheduleParticipantRefold, want: false},
		"published and converged":        {followUp: aggregateFoldClearParticipantRefoldBudget, want: false},
		"nothing to publish":             {followUp: aggregateFoldNoFollowUp, want: false},
		"unknown disposition":            {followUp: aggregateFoldFollowUp(255), want: true},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tc.want, aggregateFoldNeedsAnotherPass(tc.followUp))
		})
	}
}

// The terminal refresh and the merge gate request both owe the PR the same
// re-plan. On one server only the first starts it; once it finishes, the key
// is free for a later head or a later apply.
func TestClaimTerminalReplanRunsOneReplanPerHead(t *testing.T) {
	h := &Handler{}
	key := terminalReplanKey{repo: "octocat/hello-world", pr: 1, database: "orders", headSHA: "newsha456"}

	release, claimed := h.claimTerminalReplan(key)
	require.True(t, claimed)

	_, again := h.claimTerminalReplan(key)
	assert.False(t, again, "a second re-plan of the same head must not start while the first runs")

	otherHead := key
	otherHead.headSHA = "newsha789"
	releaseOther, claimedOther := h.claimTerminalReplan(otherHead)
	assert.True(t, claimedOther, "a re-plan of another head is independent")
	releaseOther()

	release()
	releaseAfter, claimedAfter := h.claimTerminalReplan(key)
	assert.True(t, claimedAfter, "the key is free once the first re-plan finishes")
	releaseAfter()
}
