package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// The PR comment marks the shard the throttler holds back on its own line, as
// the CLI does. It leaves the signal to the table's throttle note, so a wide
// table's shard list stays short.
func TestMemberListMarksTheThrottledShard(t *testing.T) {
	var sb strings.Builder
	writeMemberList(&sb, presentation.ShardNoun, []ShardProgressData{
		{Shard: "-80", Status: state.Task.Running, PercentComplete: 30, RowsCopied: 300, RowsTotal: 1000, Throttled: true},
		{Shard: "80-", Status: state.Task.Running, PercentComplete: 70, RowsCopied: 700, RowsTotal: 1000},
	}, presentation.PendingQueued, presentation.RunningCopying, nil)

	out := sb.String()
	assert.Contains(t, out, "`-80`: 30.00% · 300 / 1,000 rows · throttled\n")
	assert.Contains(t, out, "`80-`: 70.00% · 700 / 1,000 rows\n")
}
