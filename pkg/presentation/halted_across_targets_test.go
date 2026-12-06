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

// A target has begun a table once it reported a start or a copied row, is
// working on the change, or completed it. A target still queued, or one
// halted before any of that, has not.
func TestTargetBegan(t *testing.T) {
	cases := []struct {
		name    string
		part    Part
		started bool
		want    bool
	}{
		{name: "queued", part: Part{Status: state.Task.Pending}},
		{name: "stopped before it started", part: Part{Status: state.Task.Stopped}},
		{name: "cancelled before it started", part: Part{Status: state.Task.Cancelled}},
		{name: "stopped after it reported a start", part: Part{Status: state.Task.Stopped}, started: true, want: true},
		{name: "cancelled after copying rows", part: Part{Status: state.Task.Cancelled, RowsCopied: 10}, want: true},
		{name: "stopped with a percent but no row count", part: Part{Status: state.Task.Stopped, PercentComplete: 5}, want: true},
		{name: "running with no rows reported yet", part: Part{Status: state.Task.Running}, want: true},
		{name: "waiting for cutover", part: Part{Status: state.Task.WaitingForCutover}, want: true},
		{name: "complete", part: Part{Status: state.Task.Completed}, want: true},
		{name: "in its revert window with no rows copied", part: Part{Status: state.Task.RevertWindow}, want: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, TargetBegan(tc.part, tc.started))
		})
	}
}

// Each halt reads in its own words. A stop or cancel says "not started" only
// when no target began the table; a failure or retry reads the same either way.
func TestHaltedAcrossTargetsLabel(t *testing.T) {
	cases := []struct {
		status          string
		began, notBegan string
	}{
		{status: state.Task.Failed, began: "❌ Failed", notBegan: "❌ Failed"},
		{status: state.Task.FailedRetryable, began: InterruptedRetryingLabel, notBegan: InterruptedRetryingLabel},
		{status: state.Task.Stopped, began: "⏹️ Stopped", notBegan: "⏹️ Stopped (not started)"},
		{status: state.Task.Cancelled, began: "🚫 Cancelled", notBegan: "🚫 Cancelled (not started)"},
	}
	for _, tc := range cases {
		t.Run(tc.status, func(t *testing.T) {
			assert.Equal(t, tc.began, HaltedAcrossTargetsLabel(tc.status, true), "a target began the table")
			assert.Equal(t, tc.notBegan, HaltedAcrossTargetsLabel(tc.status, false), "no target began the table")
		})
	}
	for _, status := range state.HaltedTaskStates() {
		assert.True(t, HaltedAcrossTargets(status), "%s reads as a halt", status)
		assert.NotEqual(t, status, HaltedAcrossTargetsLabel(status, true), "%s needs a label of its own", status)
	}
	for _, status := range []string{state.Task.Pending, state.Task.Running, state.Task.Completed, state.Task.Reverted} {
		assert.False(t, HaltedAcrossTargets(status), "%s does not read as a halt", status)
	}
}

// A table keeps its bar while its targets are in different phases, and while
// an unsettled rollout has completed it on some targets and queued it on the
// rest. One phase past the copy on every target, or a revert on any target,
// speaks for the table instead.
func TestKeepsBarAcrossTargets(t *testing.T) {
	cases := []struct {
		name     string
		statuses []string
		settled  bool
		want     bool
	}{
		{name: "running beside complete", statuses: []string{state.Task.Running, state.Task.Completed}, want: true},
		{name: "every target waiting for cutover", statuses: []string{state.Task.WaitingForCutover, state.Task.WaitingForCutover}},
		{name: "reverting on one target", statuses: []string{state.Task.Running, state.Task.Reverting}},
		{name: "complete beside queued while the rollout can still run it", statuses: []string{state.Task.Completed, state.Task.Pending}, want: true},
		{name: "complete beside queued once the rollout has settled", statuses: []string{state.Task.Completed, state.Task.Pending}, settled: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, KeepsBarAcrossTargets(tc.statuses, tc.settled))
		})
	}
}
