package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// A table on an unsharded keyspace runs on that keyspace's only shard, `-`, so
// its own line already says what the shard's line would. Neither the terminal
// nor the PR comment lists that one shard under it, while a table across two
// shards lists both on both surfaces (UX-8).
func TestATableOnOneShardListsNoShardsOnEverySurface(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shards []*apitypes.ShardProgressResponse
		listed bool
	}{
		{
			name:   "the keyspace's only shard",
			shards: []*apitypes.ShardProgressResponse{{Shard: "-", Status: state.Task.WaitingForCutover}},
		},
		{
			name: "two shards",
			shards: []*apitypes.ShardProgressResponse{
				{Shard: "-80", Status: state.Task.WaitingForCutover},
				{Shard: "80-", Status: state.Task.WaitingForCutover},
			},
			listed: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := apitypes.ProgressResponse{
				ApplyID: "apply-0a1b2c3d", Database: "commerce", Environment: "staging", Engine: "planetscale", State: state.Apply.Running,
				Tables: []*apitypes.TableProgressResponse{{
					Keyspace: "commerce", TableName: "orders_seq", ChangeType: "create", Status: state.Task.WaitingForCutover,
					DDL: "CREATE TABLE `orders_seq` (`id` bigint unsigned NOT NULL, PRIMARY KEY (`id`))", Shards: tc.shards,
				}},
			}

			cli := ansiEscape.ReplaceAllString(captureStdout(t, func() { WriteProgress(ParseProgressResponse(&resp)) }), "")
			pr := webhooktemplates.RenderApplyStatusComment(webhooktemplates.ApplyStatusFromProgress(&resp, "octocat"))

			if !tc.listed {
				assert.NotContains(t, cli, "Shards:", "the CLI lists no shards for a table on one shard")
				assert.NotContains(t, cli, "-: waiting for cutover", "the CLI names no shard for a table on one shard")
				assert.NotContains(t, pr, "Shards:", "the PR comment lists no shards for a table on one shard")
				return
			}
			assert.Contains(t, cli, "Shards: 2 (2 waiting for cutover)")
			assert.Contains(t, cli, "-80: waiting for cutover")
			assert.Contains(t, cli, "80-: waiting for cutover")
			assert.Contains(t, pr, "Shards: 2 (2 waiting for cutover)")
			assert.Contains(t, pr, "`-80`: waiting for cutover")
			assert.Contains(t, pr, "`80-`: waiting for cutover")
		})
	}
}
