package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// The PR comment marks the shard the throttler holds back on its own line and
// counts the held-back shards, as the CLI does. While every held-back shard
// names one signal, the mark stays bare and the table's note names it.
func TestMemberListMarksTheThrottledShard(t *testing.T) {
	var sb strings.Builder
	writeMemberList(&sb, presentation.ShardNoun, []ShardProgressData{
		{Shard: "-80", Status: state.Task.Running, PercentComplete: 30, RowsCopied: 300, RowsTotal: 1000, Throttled: true, ThrottleReason: "commit-latency 112.4ms >= 100ms"},
		{Shard: "80-", Status: state.Task.Running, PercentComplete: 70, RowsCopied: 700, RowsTotal: 1000},
	}, presentation.PendingQueued, presentation.RunningCopying, nil)

	out := sb.String()
	assert.Contains(t, out, "- Shards: 2 (2 copying · 1 throttled)\n")
	assert.Contains(t, out, "`-80`: 30.00% · 300 / 1,000 rows · throttled\n")
	assert.Contains(t, out, "`80-`: 70.00% · 700 / 1,000 rows\n")
}

// When the held-back shards name different signals, each line names its own
// signal without the reading, as the CLI does.
func TestMemberListNamesMixedThrottleSignals(t *testing.T) {
	var sb strings.Builder
	writeMemberList(&sb, presentation.ShardNoun, []ShardProgressData{
		{Shard: "-80", Status: state.Task.Running, PercentComplete: 30, RowsCopied: 300, RowsTotal: 1000, Throttled: true, ThrottleReason: "commit-latency 112.4ms >= 100ms"},
		{Shard: "80-", Status: state.Task.Running, PercentComplete: 70, RowsCopied: 700, RowsTotal: 1000, Throttled: true, ThrottleReason: "threads-running 412 >= 400"},
	}, presentation.PendingQueued, presentation.RunningCopying, nil)

	out := sb.String()
	assert.Contains(t, out, "- Shards: 2 (2 copying · 2 throttled)\n")
	assert.Contains(t, out, "`-80`: 30.00% · 300 / 1,000 rows · throttled: commit-latency\n")
	assert.Contains(t, out, "`80-`: 70.00% · 700 / 1,000 rows · throttled: threads-running\n")
}

// A throttle signal is the engine's text, so a link in it reaches the PR
// comment as plain text, as the table's throttle note renders it.
func TestMemberListEscapesTheThrottleReason(t *testing.T) {
	var sb strings.Builder
	writeMemberList(&sb, presentation.ShardNoun, []ShardProgressData{
		{Shard: "-80", Status: state.Task.Running, PercentComplete: 30, RowsCopied: 300, RowsTotal: 1000, Throttled: true, ThrottleReason: "[lag](https://example.com) @octocat"},
		{Shard: "80-", Status: state.Task.Running, PercentComplete: 70, RowsCopied: 700, RowsTotal: 1000, Throttled: true, ThrottleReason: "commit-latency 112.4ms >= 100ms"},
	}, presentation.PendingQueued, presentation.RunningCopying, nil)

	out := sb.String()
	assert.Contains(t, out, "throttled: "+engineReasonMarkdown("[lag](https://example.com)")+"\n")
	assert.NotContains(t, out, "[lag](https://example.com)")
	assert.NotContains(t, out, " @octocat")
}

// The PR comment explains a sharded table's throttle with one note per signal,
// counting the shards each holds back, as the CLI does.
func TestShardedTableNotesEachThrottleSignal(t *testing.T) {
	r := presentation.ReadInFlightTable(shardedTableFacts(ShardedTableStatus{
		RowsCopied: 1900, RowsTotal: 4000, Throttled: true, ShardsReporting: 3,
		Shards: []ShardProgressData{
			{Shard: "-40", Status: state.Task.Running, PercentComplete: 30, Throttled: true, ThrottleReason: "commit-latency 112.4ms >= 100ms"},
			{Shard: "40-80", Status: state.Task.Running, PercentComplete: 50, Throttled: true, ThrottleReason: "commit-latency 101.0ms >= 100ms"},
			{Shard: "80-", Status: state.Task.Running, PercentComplete: 40, Throttled: true, ThrottleReason: "threads-running 412 >= 400"},
		},
	}))

	var sb strings.Builder
	writeTableDetails(&sb, r.Details)
	out := sb.String()
	assert.Contains(t, out, "_Throttled on 2 shards: commit-latency 112.4ms >= 100ms · backing off while database writes commit slowly ([docs](")
	assert.Contains(t, out, "_Throttled on 1 shard: threads-running 412 >= 400 · backing off while the database's active threads exceed its budget ([docs](")
	assert.NotContains(t, out, "101.0ms")
}
