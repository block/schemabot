package presentation

import (
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/engine"
)

// TargetThrottle says whether the engine's throttler is holding back one
// target's run of a table, and the signal it names.
type TargetThrottle struct {
	Throttled bool
	Reason    string
}

// ThrottleAcrossTargets reads the throttle of a table rolled up across its
// targets, the way the CLI and the PR comment both mark and explain it. The
// table reads as throttled while the throttler holds back any of its targets.
// Its reason names each distinct signal of the throttled targets, in the order
// the targets are listed, joined the way an engine joins signals that throttle
// at once, so ThrottleNote explains every one. A table held back on one target
// therefore reads with that target's own reason. The joined reason is bounded
// like any one reason, so many targets cannot break a surface's layout.
func ThrottleAcrossTargets(targets []TargetThrottle) (throttled bool, reason string) {
	var reasons []string
	for _, t := range targets {
		if !t.Throttled {
			continue
		}
		throttled = true
		if t.Reason != "" && !slices.Contains(reasons, t.Reason) {
			reasons = append(reasons, t.Reason)
		}
	}
	return throttled, engine.SanitizeThrottleReason(strings.Join(reasons, "; "))
}
