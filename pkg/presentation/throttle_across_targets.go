package presentation

import (
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
)

// maxThrottleSignals bounds how many signals a table rolled up across targets
// names in its reason, so the joined reason stays well inside the bound every
// reason has (engine.SanitizeThrottleReason) and is never cut mid-signal.
const maxThrottleSignals = 3

// TargetThrottle says whether the engine's throttler is holding back one
// target's run of a table, the signal it names, and the target's task status.
type TargetThrottle struct {
	Status    string
	Throttled bool
	Reason    string
}

// ThrottleAcrossTargets reads the throttle of a table rolled up across its
// targets, the way the CLI and the PR comment both mark and explain it. The
// table reads as throttled while the throttler holds back any target still in
// flight; a target that has finished, failed, or stopped is not held back,
// whatever its last report said, as a shard rollup reads it.
//
// Its reason names each distinct signal of the held-back targets once, in the
// order the targets are listed, with the first target's observation of it,
// joined the way an engine joins signals that throttle at once, so
// ThrottleNotes explains every one. A table held back on one target therefore
// reads with that target's own reason. At most maxThrottleSignals signals are
// named, and each part is bounded before it is joined, so the joined reason is
// never cut inside a signal, which would leave ThrottleNotes without its tip.
func ThrottleAcrossTargets(targets []TargetThrottle) (throttled bool, reason string) {
	var signals, parts []string
	for _, t := range targets {
		if !t.Throttled || !state.IsInFlightTaskState(t.Status) {
			continue
		}
		throttled = true
		part := engine.SanitizeThrottleReason(t.Reason)
		if part == "" || len(parts) == maxThrottleSignals {
			continue
		}
		signal, _, _ := strings.Cut(part, " ")
		if slices.Contains(signals, signal) {
			continue
		}
		signals = append(signals, signal)
		parts = append(parts, part)
	}
	return throttled, joinThrottleParts(parts)
}

// joinThrottleParts joins sanitized reason parts with "; ", dropping trailing
// parts rather than cutting one, so the result is within the bound
// engine.SanitizeThrottleReason gives a single reason.
func joinThrottleParts(parts []string) string {
	for n := len(parts); n > 1; n-- {
		joined := strings.Join(parts[:n], "; ")
		if engine.SanitizeThrottleReason(joined) == joined {
			return joined
		}
	}
	if len(parts) == 0 {
		return ""
	}
	return parts[0]
}
