package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
)

// A table reads as complete on some targets only while every other target is
// still queued: a target that reverted, failed or is still copying leaves the
// change in a state those words would misstate.
func TestPartlyCompletedAcrossTargets(t *testing.T) {
	cases := []struct {
		name              string
		statuses          []string
		completed, queued int
		ok                bool
	}{
		{name: "complete on one target and queued on another", statuses: []string{state.Task.Completed, state.Task.Pending}, completed: 1, queued: 1, ok: true},
		{name: "in its revert window on one target and queued on another", statuses: []string{state.Task.RevertWindow, state.Task.Pending}, completed: 1, queued: 1, ok: true},
		{name: "complete on every target", statuses: []string{state.Task.Completed, state.Task.Completed}, completed: 2},
		{name: "queued on every target", statuses: []string{state.Task.Pending, state.Task.Pending}, queued: 2},
		{name: "reverted on one target beside complete and queued", statuses: []string{state.Task.RevertWindow, state.Task.Reverted, state.Task.Pending}, completed: 1, queued: 1},
		{name: "copying on one target beside complete and queued", statuses: []string{state.Task.Completed, state.Task.Running, state.Task.Pending}, completed: 1, queued: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			completed, queued, ok := PartlyCompletedAcrossTargets(tc.statuses)
			assert.Equal(t, tc.completed, completed, "completed")
			assert.Equal(t, tc.queued, queued, "queued")
			assert.Equal(t, tc.ok, ok, "partly completed")
		})
	}
}
