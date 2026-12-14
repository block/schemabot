package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func shardNarrowedPlan() PlanCommentData {
	data := planWithChanges()
	data.Environment = "production"
	data.Shards = []string{"-80", "80-c0"}
	return data
}

// A plan narrowed to some shards reads like any other plan: the metadata line
// names the shards beside the database, and its apply carries the same shards
// in one --shard list, bound with `=` so a shard named `-80` stays the shard.
// One line more says the apply changes those shards alone and names the apply
// that finishes the change on the rest.
func TestPlanCommentNarrowedToSomeShards(t *testing.T) {
	data := shardNarrowedPlan()
	data.ScopedDatabase = "orders"
	rendered := RenderPlanComment(data)
	everyShard := data
	everyShard.Shards = nil
	whole := RenderPlanComment(everyShard)

	assert.Contains(t, rendered, "**Database**: `orders` | **Type**: `MySQL` | **Shards**: `-80`, `80-c0`")
	assert.Contains(t, rendered, "schemabot apply -e production -d orders --shard=-80,80-c0")
	assert.Contains(t, rendered, "This apply changes only the shards named above. To finish the change on every other shard, comment `schemabot apply -e production -d orders` after it completes.\n")
	assert.Equal(t, strings.Count(whole, "\n")+1, strings.Count(rendered, "\n"), "narrowing adds only the line that says how to finish")
	assert.NotContains(t, whole, "--shard")
	assert.NotContains(t, whole, "**Shards")
	assert.NotContains(t, whole, "every other shard")
}

// apply-confirm on a shard-narrowed apply takes no --shard: the pending plan
// already names its shards.
func TestApplyCommentNarrowedToSomeShards(t *testing.T) {
	data := shardNarrowedPlan()
	data.IsLocked = true
	data.PendingManualConfirmation = true
	rendered := RenderPlanComment(data)

	assert.Contains(t, rendered, "schemabot apply-confirm -e production\n")
	assert.NotContains(t, rendered, "apply-confirm -e production --shard")
}

// The unsafe-change refusal of a shard-narrowed apply coaches a re-run of the
// same narrowed apply, not one of every shard.
func TestUnsafeRefusalNarrowedToSomeShards(t *testing.T) {
	data := shardNarrowedPlan()
	data.HasUnsafeChanges = true
	data.UnsafeChanges = []UnsafeChangeData{{Table: "users", Reason: "drops a column", ChangeType: "drop"}}
	rendered := RenderUnsafeChangesBlocked(data)

	assert.Contains(t, fencedCommands(t, rendered), "schemabot apply -e production --shard=-80,80-c0 --allow-unsafe")
}

// The shards a comment echoes are unvalidated text, so each stays inside a
// code span it cannot break out of.
func TestNarrowedShardStaysInsideItsCodeSpan(t *testing.T) {
	data := shardNarrowedPlan()
	data.Shards = []string{"-8`0"}
	rendered := RenderPlanComment(data)

	assert.Contains(t, rendered, "**Shards**: `` -8`0 ``")
}

func TestRenderShardFlagUsage(t *testing.T) {
	assert.Equal(t, "The `--shard` flag is not supported for `rollback`. Only `plan` and `apply` take it.",
		RenderUnsupportedShardFlag("rollback"))
	assert.Equal(t, "`--shard` picks shards inside one environment, so it needs `-e` too.\n\n"+
		"**Usage**: `schemabot plan -e <environment> --shard=-80,80-`",
		RenderShardMissingEnv("plan", []string{"-80", "80-"}))
}
