package presentation

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// A table rolled up across targets reads as throttled while any target still
// in flight is held back, and names each distinct signal of those targets
// once, in the order the targets are listed, so ThrottleNotes explains every
// one.
func TestThrottleAcrossTargets(t *testing.T) {
	const latency = "commit-latency 112.4ms >= 100ms"
	const threads = "threads-running 41 >= 32"
	running := state.Task.Running
	held := func(reason string) TargetThrottle {
		return TargetThrottle{Status: running, Throttled: true, Reason: reason}
	}
	cases := []struct {
		name      string
		targets   []TargetThrottle
		throttled bool
		reason    string
	}{
		{name: "no target held back", targets: []TargetThrottle{{Status: running}, {Status: running, Reason: latency}}},
		{name: "one target held back", targets: []TargetThrottle{{Status: running}, held(latency), {Status: running}}, throttled: true, reason: latency},
		{name: "two targets on the same signal", targets: []TargetThrottle{held(latency), held(latency)}, throttled: true, reason: latency},
		{name: "two targets on the same signal with different observations", targets: []TargetThrottle{held(latency), held("commit-latency 340.0ms >= 100ms")}, throttled: true, reason: latency},
		{name: "two targets on different signals", targets: []TargetThrottle{held(threads), held(latency)}, throttled: true, reason: threads + "; " + latency},
		{name: "a held-back target with no reason", targets: []TargetThrottle{held("")}, throttled: true},
		{name: "a held-back target with no reason, then one with a reason", targets: []TargetThrottle{held(""), held(latency)}, throttled: true, reason: latency},
		{name: "a reason with a line break and a cell separator is sanitized", targets: []TargetThrottle{held("commit-latency 1ms >= 100ms\n| x")}, throttled: true, reason: "commit-latency 1ms >= 100ms / x"},
		{name: "a finished target's stale throttle is not read", targets: []TargetThrottle{{Status: state.Task.Completed, Throttled: true, Reason: latency}, {Status: running}}},
		{name: "a stopped target's stale throttle is not read", targets: []TargetThrottle{{Status: state.Task.Stopped, Throttled: true, Reason: latency}, held(threads)}, throttled: true, reason: threads},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			throttled, reason := ThrottleAcrossTargets(tc.targets)
			assert.Equal(t, tc.throttled, throttled)
			assert.Equal(t, tc.reason, reason)
		})
	}
}

// Many targets held back at once give a reason that stays within the bound
// of any one reason and ends on a whole signal, so ThrottleNotes still has a
// tip for it.
func TestThrottleAcrossTargetsBoundsManyTargets(t *testing.T) {
	var targets []TargetThrottle
	for i := range 30 {
		targets = append(targets,
			TargetThrottle{Status: state.Task.Running, Throttled: true, Reason: fmt.Sprintf("commit-latency %d.0ms >= 100ms", 100+i)},
			TargetThrottle{Status: state.Task.Running, Throttled: true, Reason: fmt.Sprintf("threads-running %d >= 32 %s", 33+i, strings.Repeat("x", 120))},
		)
	}

	throttled, reason := ThrottleAcrossTargets(targets)

	assert.True(t, throttled)
	assert.LessOrEqual(t, len(reason), 200)
	assert.NotContains(t, reason, "…", "the joined reason drops whole signals rather than cutting one")
	assert.True(t, strings.HasPrefix(reason, "commit-latency 100.0ms >= 100ms"), reason)
	assert.Equal(t, 1, strings.Count(reason, "commit-latency"), "one observation per signal")
	assert.NotEmpty(t, ui.ThrottleTip(reason))
}
