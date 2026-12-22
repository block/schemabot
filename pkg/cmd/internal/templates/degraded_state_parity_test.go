package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// A rollout where one deployment failed while another is still copying is in
// the running_degraded state. Each surface names a running apply in its own
// words: the CLI says "Running", the PR comment's status line "In Progress" (or
// "Retrying" while a table waits to retry), the apply history "Running" and the
// multi-deployment rollup "running". Every one of them carries the degraded
// qualifier, so an operator watching the same rollout from the terminal and from
// the PR reads that a deployment has failed on each, and a healthy running apply
// carries it on none (UX-5).
func TestDegradedRolloutStateReadsTheSameOnEverySurface(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ops      []presentation.Operation
		degraded bool
	}{
		{name: "a healthy running apply", ops: []presentation.Operation{
			{Deployment: "us-east", State: state.ApplyOperation.Running, ContinueOnFailure: true},
			{Deployment: "eu-west", State: state.ApplyOperation.Running, ContinueOnFailure: true},
		}},
		{name: "a running apply with a failed deployment", degraded: true, ops: []presentation.Operation{
			{Deployment: "us-east", State: state.ApplyOperation.Failed, ContinueOnFailure: true, Error: "boom"},
			{Deployment: "eu-west", State: state.ApplyOperation.Running, ContinueOnFailure: true},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			model := presentation.Derive(tc.ops)
			require.Equal(t, tc.degraded, state.IsState(model.State, state.Apply.RunningDegraded), "the rollout derives %s", model.State)

			surfaces := map[string]string{
				"the CLI status":         ansiEscape.ReplaceAllString(FormatProgressState(model.State), ""),
				"the apply history":      state.Label(model.State),
				"the rollup label":       model.Label,
				"the sharded status":     shardedStatusLine(t, model.State),
				"the retrying PR status": retryingStatusLine(t, model.State),
			}
			for surface, text := range surfaces {
				if tc.degraded {
					assert.Contains(t, text, state.DegradedQualifier, "%s says the rollout is degraded", surface)
					continue
				}
				assert.NotContains(t, text, state.DegradedQualifier, "%s does not call a healthy apply degraded", surface)
			}
		})
	}
}

// shardedStatusLine renders a sharded apply's PR comment in applyState, one
// shard still copying, and returns its status line.
func shardedStatusLine(t *testing.T, applyState string) string {
	t.Helper()
	out := webhooktemplates.RenderShardedApplyComment(webhooktemplates.ShardedApplyData{
		State: applyState, Environment: "staging", Database: "cdb", ApplyID: "apply-5e6f7a8b",
		Keyspaces: []webhooktemplates.ShardedKeyspace{{
			Keyspace: "cdb_sharded",
			Shards: []webhooktemplates.ShardStatus{
				{Shard: "-80", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
				{Shard: "80-", Emoji: "❌", Label: "failed", State: state.ApplyOperation.Failed},
			},
			Tables: []webhooktemplates.ShardedTableStatus{{Table: "mutes", Status: state.Task.Running}},
		}},
	})
	return requireStatusLine(t, out)
}

// retryingStatusLine renders a single-deployment PR comment in applyState with
// one table waiting to retry, and returns its status line.
func retryingStatusLine(t *testing.T, applyState string) string {
	t.Helper()
	out := webhooktemplates.RenderApplyStatusComment(webhooktemplates.ApplyStatusCommentData{
		ApplyID: "apply-5e6f7a8b", Database: "shop", Environment: "staging", State: applyState,
		Tables: []webhooktemplates.TableProgressData{{TableName: "orders", Status: state.Task.FailedRetryable}},
	})
	return requireStatusLine(t, out)
}

func requireStatusLine(t *testing.T, comment string) string {
	t.Helper()
	for line := range strings.SplitSeq(comment, "\n") {
		if strings.HasPrefix(line, "**Status**: ") {
			return line
		}
	}
	require.FailNow(t, "the comment has no status line", comment)
	return ""
}
