package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// A table rolled up across targets reads as throttled while any target is
// held back, and names each distinct signal of the held-back targets once, in
// the order the targets are listed, so ThrottleNote explains every one.
func TestThrottleAcrossTargets(t *testing.T) {
	const latency = "commit-latency 112.4ms >= 100ms"
	const threads = "threads-running 41 >= 32"
	cases := []struct {
		name      string
		targets   []TargetThrottle
		throttled bool
		reason    string
	}{
		{name: "no target held back", targets: []TargetThrottle{{}, {Reason: latency}}},
		{name: "one target held back", targets: []TargetThrottle{{}, {Throttled: true, Reason: latency}, {}}, throttled: true, reason: latency},
		{name: "two targets on the same signal", targets: []TargetThrottle{{Throttled: true, Reason: latency}, {Throttled: true, Reason: latency}}, throttled: true, reason: latency},
		{name: "two targets on different signals", targets: []TargetThrottle{{Throttled: true, Reason: threads}, {Throttled: true, Reason: latency}}, throttled: true, reason: threads + "; " + latency},
		{name: "a held-back target with no reason", targets: []TargetThrottle{{Throttled: true}}, throttled: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			throttled, reason := ThrottleAcrossTargets(tc.targets)
			assert.Equal(t, tc.throttled, throttled)
			assert.Equal(t, tc.reason, reason)
		})
	}
}
