package webhook

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/webhook/action"
)

// `--shard` narrows plan and apply to some shards of the environment's one
// target, as a comma-separated list or a repeated flag. Shard names often open
// with a dash, as `-80` does, so a value bound with `=` is the shard however
// it opens, while a dashed word after a space reads as a flag and leaves the
// shard missing. A missing or empty shard rejects the line as malformed rather
// than reading as prose, and shard names are forwarded as typed: the server
// checks each against the plan.
func TestParseCommandShardFlag(t *testing.T) {
	parser := NewCommandParser()

	tests := []struct {
		name     string
		body     string
		expected CommandResult
	}{
		{
			name: "apply narrowed to one shard bound with =",
			body: "schemabot apply -e staging --shard=-80",
			expected: CommandResult{
				Action: "apply", Environment: "staging", Shards: []string{"-80"},
				Found: true, IsMention: true,
			},
		},
		{
			name: "plan narrowed to several shards, in the order typed",
			body: "schemabot plan -e production -d payments --shard 80- --shard=-80",
			expected: CommandResult{
				Action: "plan", Environment: "production", Database: "payments", Shards: []string{"80-", "-80"},
				Found: true, IsMention: true,
			},
		},
		{
			name: "plan narrowed without an environment",
			body: "schemabot plan --shard 40-80",
			expected: CommandResult{
				Action: "plan", Shards: []string{"40-80"}, MissingEnv: true, IsMention: true,
			},
		},
		{
			name:     "dashed shard after a space reads as a flag",
			body:     "schemabot apply -e staging --shard -80",
			expected: CommandResult{IsMention: true},
		},
		{
			name:     "missing value",
			body:     "schemabot apply -e staging --shard",
			expected: CommandResult{IsMention: true},
		},
		{
			name:     "empty value after =",
			body:     "schemabot apply -e staging --shard=",
			expected: CommandResult{IsMention: true},
		},
		{
			name:     "autocorrected dash is refused, not read as prose",
			body:     "schemabot apply -e staging –shard 40-80",
			expected: CommandResult{IsMention: true},
		},
		{
			name: "comma-separated shards",
			body: "schemabot apply -e staging --shard=-80,80-c0,c0-",
			expected: CommandResult{
				Action: "apply", Environment: "staging", Shards: []string{"-80", "80-c0", "c0-"},
				Found: true, IsMention: true,
			},
		},
		{
			name: "a list and a repeated flag add up",
			body: "schemabot plan -e staging --shard=-80,80-c0 --shard c0-",
			expected: CommandResult{
				Action: "plan", Environment: "staging", Shards: []string{"-80", "80-c0", "c0-"},
				Found: true, IsMention: true,
			},
		},
		{
			name:     "doubled comma names an empty shard",
			body:     "schemabot apply -e staging --shard=-80,,c0-",
			expected: CommandResult{IsMention: true},
		},
		{
			name:     "trailing comma names an empty shard",
			body:     "schemabot apply -e staging --shard=-80,",
			expected: CommandResult{IsMention: true},
		},
		{
			name: "command that takes no shard parses without one",
			body: "schemabot apply-confirm -e staging --shard=-80",
			expected: CommandResult{
				Action: "apply-confirm", Environment: "staging", Found: true, IsMention: true,
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, parser.ParseCommand(tc.body))
		})
	}
}

func TestHasShardFlag(t *testing.T) {
	p := NewCommandParser()
	assert.True(t, p.HasShardFlag("schemabot apply-confirm -e staging --shard=-80"))
	assert.False(t, p.HasShardFlag("schemabot apply-confirm -e staging"))
	assert.False(t, p.HasShardFlag("schemabot apply-confirm -e staging\n\nlast time I passed --shard=-80"))
	assert.False(t, p.HasShardFlag("schemabot apply-confirm -e staging\n\n```\nschemabot apply -e staging --shard=-80\n```\n"))
}

func TestCommandSupportsShardFlag(t *testing.T) {
	assert.True(t, commandSupportsShardFlag(action.Plan))
	assert.True(t, commandSupportsShardFlag(action.Apply))
	assert.False(t, commandSupportsShardFlag(action.ApplyConfirm))
	assert.False(t, commandSupportsShardFlag(action.Rollback))
	assert.False(t, commandSupportsShardFlag("unknown"))
	assert.Contains(t, CommandFlags(), shardFlag)
}

// A failed plan narrowed to some shards speaks for those shards alone, so it
// leaves the environment's check as the last plan of every shard recorded it.
func TestNarrowedPlanFailureLeavesEnvironmentCheckForShards(t *testing.T) {
	failure := assert.AnError
	assert.True(t, narrowedPlanFailureLeavesEnvironmentCheck(failure, "", []string{"-80"}))
	assert.True(t, narrowedPlanFailureLeavesEnvironmentCheck(failure, "payments-002", nil))
	assert.False(t, narrowedPlanFailureLeavesEnvironmentCheck(failure, "", nil))
	assert.False(t, narrowedPlanFailureLeavesEnvironmentCheck(nil, "", []string{"-80"}))
}
