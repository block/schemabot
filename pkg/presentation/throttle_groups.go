package presentation

import (
	"fmt"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// ThrottleGroup is the parts of a table the engine's throttler holds back on
// the same signal: how many there are, and the reason of the one furthest
// behind, whose reading is the one an operator waits on.
type ThrottleGroup struct {
	// Signal names what the throttler watches, the leading word of each part
	// of the reason (ThrottleSignal). It is empty for parts whose engine gave
	// no reason.
	Signal string
	// Reason is the full reason of the group's part furthest behind.
	Reason string
	// Parts is how many parts the group holds.
	Parts int

	slowest int
}

// ThrottleSignal is the signal a throttle reason names: the leading word of
// each of its parts, in the grammar ui.ThrottleTip reads ("commit-latency
// 112.4ms >= 100ms"), joined by ", " when an engine names several at once. It
// leaves out the readings, so parts held back on the same signal group
// together whatever each one measured.
func ThrottleSignal(reason string) string {
	var signals []string
	for part := range strings.SplitSeq(reason, ";") {
		signal, _, _ := strings.Cut(strings.TrimSpace(part), " ")
		if signal != "" && !slices.Contains(signals, signal) {
			signals = append(signals, signal)
		}
	}
	return strings.Join(signals, ", ")
}

// GroupThrottledParts groups the parts the throttler holds back while they
// work, by the signal each one names (ThrottleSignal). The largest group comes
// first, and groups of the same size keep the order of their first part, so a
// table's notes read the same on every poll while the counts stand.
func GroupThrottledParts(n int, part func(int) Part) []ThrottleGroup {
	var groups []ThrottleGroup
	for i := range n {
		p := part(i)
		if !p.Throttled || !state.IsInFlightTaskState(p.Status) {
			continue
		}
		signal := ThrottleSignal(p.ThrottleReason)
		g := slices.IndexFunc(groups, func(g ThrottleGroup) bool { return g.Signal == signal })
		if g < 0 {
			groups = append(groups, ThrottleGroup{Signal: signal, Reason: p.ThrottleReason, slowest: p.PercentComplete})
			g = len(groups) - 1
		}
		groups[g].Parts++
		if p.PercentComplete < groups[g].slowest {
			groups[g].Reason, groups[g].slowest = p.ThrottleReason, p.PercentComplete
		}
	}
	slices.SortStableFunc(groups, func(a, b ThrottleGroup) int { return b.Parts - a.Parts })
	return groups
}

// MixedThrottleSignals reports whether the held-back parts name more than one
// signal, so each part's line names its own (MarkThrottleSignal). Parts whose
// engine gave no reason name none, and do not make the signals mixed.
func MixedThrottleSignals(groups []ThrottleGroup) bool {
	named := 0
	for _, g := range groups {
		if g.Signal != "" {
			named++
		}
	}
	return named > 1
}

// MarkThrottleSignal sets the signal a part's line names when the table's
// held-back parts name more than one (MixedThrottleSignals); otherwise the
// line reads "throttled" alone and the table's note names the signal.
func MarkThrottleSignal(p Part, mixed bool) Part {
	if mixed {
		p.ThrottleSignal = ThrottleSignal(p.ThrottleReason)
	}
	return p
}

// ThrottleNotes explain a throttled table's label with the engine's reasons.
// A table whose parts are grouped (TableFacts.ThrottleGroups) has one note per
// signal, counting the parts it holds back: "Throttled on 28 shards:
// commit-latency 112.4ms >= 100ms · backing off while database writes commit
// slowly". Otherwise the table's own reason is the one note. The raw reason
// names the engine signal and the tip says what the pause protects. A reason
// whose signal has no tip reads alone, so a new engine signal shows as raw
// text rather than a wrong explanation. A throttle with no reason has no note,
// and the label's annotation stands alone.
func ThrottleNotes(f TableFacts) []TableDetail {
	if !f.Throttled {
		return nil
	}
	if len(f.ThrottleGroups) == 0 {
		if f.ThrottleReason == "" {
			return nil
		}
		return []TableDetail{throttleNote("Throttled", f.ThrottleReason)}
	}
	var notes []TableDetail
	for _, g := range f.ThrottleGroups {
		if g.Reason == "" {
			continue
		}
		notes = append(notes, throttleNote(fmt.Sprintf("Throttled on %d %s", g.Parts, ShardNoun.Label(g.Parts)), g.Reason))
	}
	return notes
}

// throttleNote is one note: the lead, the reason, and its tip when the signal
// has one.
func throttleNote(lead, reason string) TableDetail {
	if tip := ui.ThrottleTip(reason); tip != "" {
		return TableDetail{Text: lead + ": " + reason + " · " + tip, Note: true, DocsURL: ui.MySQLThrottleDocURL}
	}
	return TableDetail{Text: lead + ": " + reason, Note: true}
}

// CountThrottled counts the parts the throttler holds back while they work,
// for the counts line (PartCounts.Throttled).
func CountThrottled(groups []ThrottleGroup) int {
	n := 0
	for _, g := range groups {
		n += g.Parts
	}
	return n
}
