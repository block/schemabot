package templates

import (
	"strings"
	"testing"

	"github.com/block/schemabot/pkg/state"
	"github.com/stretchr/testify/assert"
)

// A copying shard that hasn't reached 1% shows the true fraction computed
// from its row counts, so a shard's early progress on a huge table reads as
// the small fraction it is instead of a rounded-up 1%.
func TestFormatShardLineShowsSubPercentFraction(t *testing.T) {
	line := copyingShardLine(ShardProgress{
		Shard:           "-80",
		Status:          state.Task.Running,
		RowsCopied:      3_000,
		RowsTotal:       1_604_159,
		PercentComplete: 0,
	})

	assert.Contains(t, line, "0.19% · 3,000 / 1,604,159 rows")
	assert.NotContains(t, line, " 0%")
}

// A shard's copy ETA reads in days past a day, like every other duration, so a
// slow shard shows "1d 1h".
func TestFormatShardLineETAPastADay(t *testing.T) {
	line := copyingShardLine(ShardProgress{
		Shard:           "-80",
		Status:          state.Task.Running,
		RowsCopied:      400,
		RowsTotal:       1_000,
		PercentComplete: 40,
		ETASeconds:      90_000,
	})

	assert.Contains(t, line, "ETA: 1d 1h")
}

// copyingShardLine is s's line in a table whose shards are copying.
func copyingShardLine(s ShardProgress) string {
	return formatShardLine(s, listedPart(s, "copying"), "queued")
}

func TestIsPlanetScaleEngine(t *testing.T) {
	assert.True(t, state.IsPlanetScaleEngine("planetscale"))
	assert.True(t, state.IsPlanetScaleEngine("PlanetScale"))
	assert.True(t, state.IsPlanetScaleEngine("PLANETSCALE"))
	assert.True(t, state.IsPlanetScaleEngine("ENGINE_PLANETSCALE"))
	assert.False(t, state.IsPlanetScaleEngine("spirit"))
	assert.False(t, state.IsPlanetScaleEngine("Spirit"))
	assert.False(t, state.IsPlanetScaleEngine(""))
}

// With more copying shards than the detail view can show, the furthest-behind
// shards are the ones rendered, lowest percent first, so an operator always
// sees the laggards that gate cutover rather than the shards about to finish.
func TestFormatShardProgressShowsMostBehindCopyingShardsFirst(t *testing.T) {
	shards := []ShardProgress{
		{Shard: "s90", Status: state.Task.Running, PercentComplete: 90, RowsCopied: 900, RowsTotal: 1000},
		{Shard: "s10", Status: state.Task.Running, PercentComplete: 10, RowsCopied: 100, RowsTotal: 1000},
		{Shard: "s70", Status: state.Task.Running, PercentComplete: 70, RowsCopied: 700, RowsTotal: 1000},
		{Shard: "s30", Status: state.Task.Running, PercentComplete: 30, RowsCopied: 300, RowsTotal: 1000},
		{Shard: "s80", Status: state.Task.Running, PercentComplete: 80, RowsCopied: 800, RowsTotal: 1000},
		{Shard: "s50", Status: state.Task.Running, PercentComplete: 50, RowsCopied: 500, RowsTotal: 1000},
		{Shard: "s20", Status: state.Task.Running, PercentComplete: 20, RowsCopied: 200, RowsTotal: 1000},
		{Shard: "c1", Status: state.Task.Completed, RowsTotal: 1000},
		{Shard: "c2", Status: state.Task.Completed, RowsTotal: 1000},
	}
	out := FormatShardProgress(shards)

	// The four furthest-behind copying shards render individually, in
	// ascending percent order.
	shown := []string{"s10", "s20", "s30", "s50"}
	lastIdx := -1
	for _, shard := range shown {
		idx := strings.Index(out, shard)
		assert.Greater(t, idx, lastIdx, "shard %s should render after its slower neighbors", shard)
		lastIdx = idx
	}

	// The rest are counted in the heading.
	assert.Contains(t, out, "Shards: 9 (7 copying, 2 complete)")
	assert.Contains(t, out, "... 3 more copying shards")
	assert.NotContains(t, out, "s70")
}

// Only the shards the throttler holds back are marked on their lines, so an
// operator can tell which shard's host is under load while the others copy.
// The counts line says how many are held back, and while every held-back
// shard names the same signal the marks stay bare: the table's note names it.
func TestFormatShardProgressMarksEachThrottledShard(t *testing.T) {
	out := FormatShardProgress([]ShardProgress{
		{Shard: "-80", Status: state.Task.Running, PercentComplete: 30, RowsCopied: 300, RowsTotal: 1000, Throttled: true, ThrottleReason: "commit-latency 112.4ms >= 100ms"},
		{Shard: "80-", Status: state.Task.Running, PercentComplete: 70, RowsCopied: 700, RowsTotal: 1000},
	})

	assert.Contains(t, out, "Shards: 2 (2 copying · 1 throttled)")
	assert.Contains(t, shardLine(out, "-80"), "30.00% · 300 / 1,000 rows · throttled")
	assert.NotContains(t, shardLine(out, "-80"), "commit-latency")
	assert.Contains(t, shardLine(out, "80-"), "70.00% · 700 / 1,000 rows")
	assert.NotContains(t, shardLine(out, "80-"), "throttled")
}

// When the held-back shards name different signals, each shard's line names
// its own signal, without the reading, so the line stays short and the
// operator can tell which host is held back by what.
func TestFormatShardProgressNamesMixedThrottleSignals(t *testing.T) {
	out := FormatShardProgress([]ShardProgress{
		{Shard: "-80", Status: state.Task.Running, PercentComplete: 30, RowsCopied: 300, RowsTotal: 1000, Throttled: true, ThrottleReason: "commit-latency 112.4ms >= 100ms"},
		{Shard: "80-", Status: state.Task.Running, PercentComplete: 70, RowsCopied: 700, RowsTotal: 1000, Throttled: true, ThrottleReason: "threads-running 412 >= 400"},
	})

	assert.Contains(t, out, "Shards: 2 (2 copying · 2 throttled)")
	assert.Contains(t, shardLine(out, "-80"), "30.00% · 300 / 1,000 rows · throttled: commit-latency")
	assert.NotContains(t, shardLine(out, "-80"), "112.4ms")
	assert.Contains(t, shardLine(out, "80-"), "70.00% · 700 / 1,000 rows · throttled: threads-running")
	assert.NotContains(t, shardLine(out, "80-"), "412")
}

// shardLine is the line of out that lists the named shard.
func shardLine(out, shard string) string {
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, " "+shard+":") || strings.Contains(line, " "+shard+"\x1b") {
			return line
		}
	}
	return ""
}

// A sharded table explains its throttle with one note per signal, counting
// the shards each holds back, with the reading of the slowest of them, so a
// wide table's notes stay a line or two however many shards are held back.
func TestShardedTableNotesEachThrottleSignal(t *testing.T) {
	shards := []ShardProgress{
		{Shard: "-40", Status: state.Task.Running, PercentComplete: 30, RowsCopied: 300, RowsTotal: 1000, Throttled: true, ThrottleReason: "commit-latency 112.4ms >= 100ms"},
		{Shard: "40-80", Status: state.Task.Running, PercentComplete: 50, RowsCopied: 500, RowsTotal: 1000, Throttled: true, ThrottleReason: "commit-latency 101.0ms >= 100ms"},
		{Shard: "80-c0", Status: state.Task.Running, PercentComplete: 40, RowsCopied: 400, RowsTotal: 1000, Throttled: true, ThrottleReason: "threads-running 412 >= 400"},
		{Shard: "c0-", Status: state.Task.Running, PercentComplete: 70, RowsCopied: 700, RowsTotal: 1000},
	}
	out := formatShardedPhaseProgress(TableProgress{
		TableName: "orders", Status: state.Task.Running, RowsCopied: 1900, RowsTotal: 4000, PercentComplete: 47,
		Throttled: true, ThrottleReason: shards[0].ThrottleReason, Shards: shards,
	})

	assert.Contains(t, out, "Throttled on 2 shards: commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly")
	assert.Contains(t, out, "Throttled on 1 shard: threads-running 412 >= 400 · backing off while the database's active threads exceed its budget")
	assert.NotContains(t, out, "101.0ms")
	assert.Contains(t, out, "Shards: 4 (4 copying · 3 throttled)")
}
