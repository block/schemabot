package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

// A table copying on many shards groups the held-back ones by signal: the
// largest group first, each with the reading of its shard furthest behind,
// since that shard is the one the table waits on. A shard that finished is no
// longer held back, whatever its last report said.
func TestGroupThrottledPartsBySignal(t *testing.T) {
	running := state.Task.Running
	parts := []Part{
		{Status: running, PercentComplete: 40, Throttled: true, ThrottleReason: "threads-running 405 >= 400"},
		{Status: running, PercentComplete: 50, Throttled: true, ThrottleReason: "commit-latency 104.0ms >= 100ms"},
		{Status: running, PercentComplete: 20, Throttled: true, ThrottleReason: "commit-latency 112.4ms >= 100ms"},
		{Status: running, PercentComplete: 60, Throttled: true, ThrottleReason: "commit-latency 101.2ms >= 100ms"},
		{Status: running, PercentComplete: 10},
		{Status: state.Task.Completed, Throttled: true, ThrottleReason: "threads-running 999 >= 400"},
	}

	groups := GroupThrottledParts(len(parts), func(i int) Part { return parts[i] })

	require.Len(t, groups, 2)
	assert.Equal(t, "commit-latency", groups[0].Signal)
	assert.Equal(t, 3, groups[0].Parts)
	assert.Equal(t, "commit-latency 112.4ms >= 100ms", groups[0].Reason)
	assert.Equal(t, "threads-running", groups[1].Signal)
	assert.Equal(t, 1, groups[1].Parts)
	assert.Equal(t, "threads-running 405 >= 400", groups[1].Reason)
	assert.Equal(t, 4, CountThrottled(groups))
	assert.True(t, MixedThrottleSignals(groups))
}

// A reason that names several signals at once groups by all of them, and a
// shard held back with no reason does not make the signals mixed, since it
// names none.
func TestThrottleSignalNamesEverySignal(t *testing.T) {
	assert.Equal(t, "commit-latency, threads-running", ThrottleSignal("commit-latency 112.4ms >= 100ms; threads-running 412 >= 400"))
	assert.Equal(t, "commit-latency", ThrottleSignal("commit-latency 112.4ms >= 100ms"))
	assert.Empty(t, ThrottleSignal(""))

	assert.False(t, MixedThrottleSignals([]ThrottleGroup{{Signal: "commit-latency", Parts: 3}, {Parts: 1}}))
}

// A sharded table has one note per signal, counting the shards it holds back,
// with the tip when the signal has one. A signal with no tip reads alone, and
// shards held back with no reason have no note.
func TestThrottleNotesPerSignal(t *testing.T) {
	notes := ThrottleNotes(TableFacts{Throttled: true, ThrottleGroups: []ThrottleGroup{
		{Signal: "commit-latency", Reason: "commit-latency 112.4ms >= 100ms", Parts: 28},
		{Signal: "replica-lag", Reason: "replica-lag 12s >= 10s", Parts: 1},
		{Parts: 2},
	}})

	require.Len(t, notes, 2)
	assert.Equal(t, "Throttled on 28 shards: commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly", notes[0].Text)
	assert.Equal(t, ui.MySQLThrottleDocURL, notes[0].DocsURL)
	assert.Equal(t, "Throttled on 1 shard: replica-lag 12s >= 10s", notes[1].Text)
	assert.Empty(t, notes[1].DocsURL)
}

// A table that is not sharded keeps its single note, named by its own reason.
func TestThrottleNotesForOneTable(t *testing.T) {
	notes := ThrottleNotes(TableFacts{Throttled: true, ThrottleReason: "threads-running 412 >= 400"})
	require.Len(t, notes, 1)
	assert.Equal(t, "Throttled: threads-running 412 >= 400 · backing off while the database's active threads exceed its budget", notes[0].Text)

	assert.Empty(t, ThrottleNotes(TableFacts{Throttled: true}))
	assert.Empty(t, ThrottleNotes(TableFacts{ThrottleReason: "threads-running 412 >= 400"}))
}

// The counts line names how many parts are held back after the counts by
// state, since a held-back part is also counted by its state.
func TestPartCountsSummaryNamesThrottled(t *testing.T) {
	c := PartCounts{Running: 226, WaitingForCutover: 30, Throttled: 31}
	assert.Equal(t, "226 copying, 30 waiting for cutover · 31 throttled", c.Summary())

	c.Throttled = 0
	assert.Equal(t, "226 copying, 30 waiting for cutover", c.Summary())
}
