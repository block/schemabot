package planetscale

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/mysqlerr"
	"github.com/block/schemabot/pkg/state"
)

// The message a failed shard reports quotes the statement that failed, so it
// carries a row out of the customer's table. What reaches the pull request is
// assembled from SchemaBot's own sentences instead, keyed off the error code.
const notNullFailure = "Error 1048 (23000): vttablet: rpc error: code = Unknown desc = " +
	"Column 'lending_product' cannot be null (errno 1048) (sqlstate 23000) " +
	"during query: insert into `_vt_vrp_related_external_entities` " +
	"(`entity_token`,`customer_id`) values ('ent_abc123', 'cst_xyz789')"

// MySQL refuses an instant column drop once the table has used up its instant
// row versions. Vitess reports the refusal with the statement it ran quoted
// after it.
const instantRefusedFailure = "Error 4092 (HY000): vttablet: rpc error: code = Unknown desc = " +
	"Maximum row versions reached for table commerce/orders. No more columns can be added or dropped instantly. " +
	"Please use COPY/INPLACE. (errno 4092) (sqlstate HY000) " +
	"during query: ALTER TABLE `orders` DROP COLUMN `fax`, ALGORITHM = INSTANT"

func TestFailedShard(t *testing.T) {
	t.Run("reports the shard that stopped", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Failed, Message: notNullFailure},
		}

		failed, ok := failedShard(rows)
		require.True(t, ok)
		assert.Equal(t, "-80", failed.Shard)
		assert.Equal(t, notNullFailure, failed.Message, "the raw message is kept for the server log")
	})

	// A running shard carries a message too — a throttle note, a retry — and
	// none of them mean the schema change stopped.
	t.Run("no failed shard", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Running, Message: "throttled"},
			{Keyspace: "commerce", Shard: "80-", Table: "orders", Status: state.Vitess.Complete, Message: "done"},
		}
		_, ok := failedShard(rows)
		assert.False(t, ok)
	})

	t.Run("one shard failed among healthy shards", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Running, Message: "throttled"},
			{Keyspace: "commerce", Shard: "80-", Table: "orders", Status: state.Vitess.Failed, Message: notNullFailure},
		}

		failed, ok := failedShard(rows)
		require.True(t, ok)
		assert.Equal(t, "80-", failed.Shard)
	})

	t.Run("failed status in any casing", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{Keyspace: "commerce", Shard: "-80", Table: "orders", Status: "FAILED", Message: notNullFailure},
		}

		failed, ok := failedShard(rows)
		require.True(t, ok)
		assert.Equal(t, "-80", failed.Shard)
	})

	t.Run("failed shard Vitess left no message for", func(t *testing.T) {
		rows := []vitessMigrationRow{
			{Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Failed, Message: "   "},
		}
		_, ok := failedShard(rows)
		assert.False(t, ok)
	})

	// Shards report in whatever order the keyspaces answer, so an unstable pick
	// would make successive polls rewrite the pull request with a different
	// reason for the same failure.
	t.Run("picks the same shard whatever order the rows arrive in", func(t *testing.T) {
		forward := []vitessMigrationRow{
			{Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Failed, Message: "first"},
			{Keyspace: "commerce", Shard: "80-", Table: "orders", Status: state.Vitess.Failed, Message: "second"},
			{Keyspace: "zebra", Shard: "-80", Table: "orders", Status: state.Vitess.Failed, Message: "third"},
		}
		reversed := []vitessMigrationRow{forward[2], forward[1], forward[0]}

		first, ok := failedShard(forward)
		require.True(t, ok)
		assert.Equal(t, "first", first.Message)

		again, ok := failedShard(reversed)
		require.True(t, ok)
		assert.Equal(t, "first", again.Message)
	})
}

// A shard can stop while the deploy request is still working — Vitess retries
// it — and reporting that as the apply's failure would tell a pull request its
// change failed while the change is still running.
func TestAdoptedFailureReason(t *testing.T) {
	failed := vitessMigrationRow{
		Keyspace: "commerce", Shard: "-80", Table: "orders",
		Status: state.Vitess.Failed, Message: notNullFailure,
	}
	wantReason := mysqlerr.ReasonFromText(notNullFailure)
	refused := vitessMigrationRow{
		Keyspace: "commerce", Shard: "-80", Table: "orders",
		Status: state.Vitess.Failed, Message: instantRefusedFailure,
	}

	tests := []struct {
		name        string
		engineState engine.State
		row         vitessMigrationRow
		shardFailed bool
		instant     bool
		want        string
	}{
		{
			name:        "an instant deploy MySQL refused to run instantly",
			engineState: engine.StateFailed,
			row:         refused, shardFailed: true, instant: true,
			want: "The target would not run this change as instant DDL. Apply it again with `--defer-cutover` to run it with a row copy instead, then run the cutover when the copy finishes. (error 4092)",
		},
		{
			name:        "an instant deploy that failed for another reason",
			engineState: engine.StateFailed,
			row:         failed, shardFailed: true, instant: true,
			want: wantReason,
		},
		{
			name:        "a row-copy deploy reporting an instant refusal",
			engineState: engine.StateFailed,
			row:         refused, shardFailed: true,
			want: "The target would not run this change as instant DDL. (error 4092)",
		},
		{
			name:        "deploy request failed and a shard reported why",
			engineState: engine.StateFailed,
			row:         failed, shardFailed: true,
			want: wantReason,
		},
		{
			name:        "shard stopped while the change is still running",
			engineState: engine.StateRunning,
			row:         failed, shardFailed: true,
			want: "",
		},
		{
			name:        "shard stopped and the change went on to complete",
			engineState: engine.StateCompleted,
			row:         failed, shardFailed: true,
			want: "",
		},
		{
			name:        "deploy request failed with no shard to explain it",
			engineState: engine.StateFailed,
			shardFailed: false,
			want:        "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := adoptedFailureReason(tt.engineState, shardFailure{row: tt.row}, tt.shardFailed, tt.instant)
			assert.Equal(t, tt.want, got)
			assert.NotContains(t, got, "cst_xyz789", "a customer value reached the pull request")
			assert.NotContains(t, got, "lending_product")
		})
	}
}

// MySQL counts instant changes per physical table, so a keyspace whose shards
// were rebuilt at different times can refuse an instant column drop on one
// shard after another has already dropped the column for good. The reason
// names the shards that ran it, since applying the change again starts from
// shards that no longer agree. A keyspace with many shards names a few and
// counts the rest.
func TestAdoptedFailureReasonNamesShardsThatAlreadyRanTheChange(t *testing.T) {
	refused := vitessMigrationRow{
		Keyspace: "commerce", Shard: "80-", Table: "orders",
		Status: state.Vitess.Failed, Message: instantRefusedFailure,
	}
	rows := []vitessMigrationRow{
		refused,
		{Keyspace: "commerce", Shard: "-80", Table: "orders", Status: state.Vitess.Complete},
		{Keyspace: "commerce", Shard: "-80", Table: "customers", Status: state.Vitess.Complete},
		{Keyspace: "billing", Shard: "-80", Table: "orders", Status: state.Vitess.Complete},
	}
	failure := shardFailure{row: refused, completedShards: completedShards(rows, refused)}
	require.Equal(t, []string{"-80"}, failure.completedShards, "only the failed table's shards in its keyspace count")

	assert.Equal(t,
		"The target would not run this change as instant DDL on shard `80-`. It already ran on shard `-80`, so that shard keeps the change and the shards of `commerce` now differ. "+
			"Check their schema before applying the change again with `--defer-cutover`. (error 4092)",
		adoptedFailureReason(engine.StateFailed, failure, true, true))

	many := shardFailure{row: refused, completedShards: []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0"}}
	assert.Contains(t, adoptedFailureReason(engine.StateFailed, many, true, true),
		"It already ran on shards `-20`, `20-40`, `40-60`, `60-80` and 2 more, so those shards keep the change")

	assert.Equal(t, "`-40` and `40-80`", shardList([]string{"-40", "40-80"}))
}

// The reason points an operator at this log, so the log has to carry the
// target's words — bounded, because the statement quoted after them is as wide
// as the table.
func TestClampTargetMessage(t *testing.T) {
	t.Run("keeps a message whole", func(t *testing.T) {
		assert.Equal(t, notNullFailure, clampTargetMessage(notNullFailure))
	})

	t.Run("bounds a message a wide table made enormous", func(t *testing.T) {
		got := clampTargetMessage(strings.Repeat("x", maxLoggedTargetMessageLen*3))
		assert.True(t, strings.HasSuffix(got, "… (truncated)"))
		assert.Len(t, []rune(got), maxLoggedTargetMessageLen+len([]rune("… (truncated)")))
	})

	t.Run("does not split a rune", func(t *testing.T) {
		got := clampTargetMessage(strings.Repeat("é", maxLoggedTargetMessageLen*2))
		assert.True(t, utf8.ValidString(got))
	})
}
