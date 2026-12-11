package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// The PR comment marks the shard the throttler holds back on its own line, and
// names the signal holding it back, as the CLI does.
func TestMemberListMarksTheThrottledShard(t *testing.T) {
	var sb strings.Builder
	writeMemberList(&sb, presentation.ShardNoun, []ShardProgressData{
		{Shard: "-80", Status: state.Task.Running, PercentComplete: 30, RowsCopied: 300, RowsTotal: 1000, Throttled: true, ThrottleReason: "replica lag 12s >= 10s"},
		{Shard: "80-", Status: state.Task.Running, PercentComplete: 70, RowsCopied: 700, RowsTotal: 1000},
	}, presentation.PendingQueued, presentation.RunningCopying, nil)

	out := sb.String()
	assert.Contains(t, out, "`-80`: 30.00% · 300 / 1,000 rows · throttled: replica lag 12s >= 10s\n")
	assert.Contains(t, out, "`80-`: 70.00% · 700 / 1,000 rows\n")
}

// A throttle reason is the engine's text, so a link or a mention in it reaches
// the PR comment as plain text, as the table's throttle note renders it.
func TestMemberListEscapesTheThrottleReason(t *testing.T) {
	var sb strings.Builder
	writeMemberList(&sb, presentation.ShardNoun, []ShardProgressData{
		{Shard: "-80", Status: state.Task.Running, PercentComplete: 30, RowsCopied: 300, RowsTotal: 1000, Throttled: true, ThrottleReason: "[lag](https://example.com) @octocat"},
		{Shard: "80-", Status: state.Task.Running, PercentComplete: 70, RowsCopied: 700, RowsTotal: 1000},
	}, presentation.PendingQueued, presentation.RunningCopying, nil)

	out := sb.String()
	assert.Contains(t, out, "throttled: "+engineReasonMarkdown("[lag](https://example.com) @octocat")+"\n")
	assert.NotContains(t, out, "[lag](https://example.com)")
	assert.NotContains(t, out, " @octocat")
}
