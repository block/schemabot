package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/ui"
)

const mutesDDL = "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`);"

func mutesCell(shard string) ShardCell {
	return ShardCell{Shard: shard, Table: "mutes", Statements: []string{mutesDDL}}
}

// oneKeyspace wraps a single keyspace's shards and cells the way the webhook
// builder shapes a single-keyspace apply.
func oneKeyspace(shards []ShardStatus, cells []ShardCell) []ShardedKeyspace {
	return []ShardedKeyspace{{Keyspace: "cdb_resolute_sharded", Shards: shards, Cells: cells}}
}

// withTables gives a single-keyspace apply the per-table rollup lines the
// webhook builder derives from its shard operations, which the DDL renders under.
func withTables(keyspaces []ShardedKeyspace, tables ...string) []ShardedKeyspace {
	for _, table := range tables {
		keyspaces[0].Tables = append(keyspaces[0].Tables, ShardedTableStatus{Table: table, Status: state.Task.Pending})
	}
	return keyspaces
}

// A uniform sharded apply (every shard the same single change) renders one
// status table and no per-shard grouping.
func TestRenderShardedApplyComment_UniformSingleTable(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", RequestedBy: "morgo",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
			{Shard: "80-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
		}, []ShardCell{mutesCell("-40"), mutesCell("80-")}),
	})

	assert.Contains(t, out, "**Shards**: 1 running table copy, 1 queued")
	assert.Contains(t, out, "| Shard | Status |")
	assert.NotContains(t, out, "grouped by change", "a uniform apply is not grouped")
}

// A sharded apply alters mutes on eight shards and runs two operations at a
// time: two shards copy and six wait their turn. The Shards line states the
// limit, so the queued shards read as waiting on it rather than stalled. When
// each shard changes two tables, the limit counts table changes, since two
// operations at a time is then one shard's worth. Once the apply is done
// nothing waits its turn and the limit is gone.
func TestRenderShardedApplyComment_StatesHowManyRunAtOnce(t *testing.T) {
	shardNames := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	render := func(applyState string, tablesPerShard int) string {
		var shards []ShardStatus
		var cells []ShardCell
		for i, shard := range shardNames {
			status := ShardStatus{Shard: shard, Emoji: "⏳", Label: "queued", State: state.ApplyOperation.Pending, CompetesForSlot: true}
			if i < 2 {
				status = ShardStatus{Shard: shard, Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running, CompetesForSlot: true}
			}
			shards = append(shards, status)
			cells = append(cells, mutesCell(shard))
			if tablesPerShard == 2 {
				cells = append(cells, ShardCell{Shard: shard, Table: "follows", Statements: []string{"ALTER TABLE `follows` ADD COLUMN `muted` tinyint;"}})
			}
		}
		return RenderShardedApplyComment(ShardedApplyData{
			State: applyState, Environment: "staging", Database: "cdb_resolute",
			ApplyID: "apply-x", RequestedBy: "morgo", MaxOperationsAtOnce: 2,
			Keyspaces: oneKeyspace(shards, cells),
		})
	}

	assert.Contains(t, render(state.Apply.Running, 1), "**Shards**: 2 running table copy, 6 queued (2 at a time)\n")
	assert.Contains(t, render(state.Apply.Running, 2), "**Shards**: 2 running table copy, 6 queued (2 table changes at a time)\n")
	assert.NotContains(t, render(state.Apply.Failed, 1), "at a time", "a finished apply has nothing waiting its turn")
}

// A sharded apply alters mutes on eight shards and runs two operations at a
// time. Six shards have landed the change and the last two are copying, so
// nothing waits on the limit any more and the Shards line no longer states it.
// With one more shard still queued, the limit is holding it back and the line
// states it again.
func TestRenderShardedApplyComment_StatesHowManyRunAtOnceOnlyWhileWorkIsQueued(t *testing.T) {
	shardNames := []string{"-20", "20-40", "40-60", "60-80", "80-a0", "a0-c0", "c0-e0", "e0-"}
	render := func(landed int) string {
		var shards []ShardStatus
		var cells []ShardCell
		var progress []ShardProgressData
		for i, shard := range shardNames {
			status := ShardStatus{Shard: shard, Emoji: "⏳", Label: "queued", State: state.ApplyOperation.Pending, CompetesForSlot: true}
			taskState := state.Task.Pending
			switch {
			case i < landed:
				status = ShardStatus{Shard: shard, Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed}
				taskState = state.Task.Completed
			case i < landed+2:
				status = ShardStatus{Shard: shard, Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running, CompetesForSlot: true}
				taskState = state.Task.Running
			}
			shards = append(shards, status)
			cells = append(cells, mutesCell(shard))
			progress = append(progress, ShardProgressData{Shard: shard, Status: taskState})
		}
		keyspaces := oneKeyspace(shards, cells)
		keyspaces[0].Tables = []ShardedTableStatus{{Table: "mutes", Status: state.Task.Running, Shards: progress}}
		return RenderShardedApplyComment(ShardedApplyData{
			State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
			ApplyID: "apply-x", RequestedBy: "morgo", MaxOperationsAtOnce: 2,
			Keyspaces: keyspaces,
		})
	}

	assert.Contains(t, render(6), "**Shards**: 6 completed, 2 running table copy\n")
	assert.Contains(t, render(5), "**Shards**: 5 completed, 2 running table copy, 1 queued (2 at a time)\n")
}

// A sharded apply that has not started yet reads as queued and says it starts on
// its own, as a single-database apply does. Once it is running the explanation
// is gone, since the status line and shard counts then carry the progress.
func TestRenderShardedApplyComment_PendingExplainsItIsQueued(t *testing.T) {
	data := ShardedApplyData{
		State: state.Apply.Pending, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", RequestedBy: "morgo",
		Keyspaces: withTables(oneKeyspace([]ShardStatus{
			{Shard: "-80", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
			{Shard: "80-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
		}, []ShardCell{mutesCell("-80"), mutesCell("80-")}), "mutes"),
	}

	queued := RenderShardedApplyComment(data)
	assert.Contains(t, queued, "**Status**: Queued · 0 of 1 change applied")
	assert.Contains(t, queued, queuedApplyExplanation)

	data.State = state.Apply.Running
	running := RenderShardedApplyComment(data)
	assert.NotContains(t, running, queuedApplyExplanation)
}

// A sharded apply shows each table's DDL under its rollup line, as a MySQL or
// Vitess apply does, so the operator sees what is running without going back to
// the plan. A table running the same statement on every shard shows it once.
func TestRenderShardedApplyComment_ShowsEachTablesDDLOnce(t *testing.T) {
	keyspaces := withTables(oneKeyspace([]ShardStatus{
		{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
		{Shard: "80-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
	}, []ShardCell{mutesCell("-40"), mutesCell("80-")}), "mutes")
	data := ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", Keyspaces: keyspaces,
	}

	for name, out := range map[string]string{
		"status":  RenderShardedApplyComment(data),
		"summary": RenderShardedApplySummaryComment(data),
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, 1, strings.Count(out, "```sql"), "a uniform table's DDL renders once:\n%s", out)
			assert.Contains(t, out, "**`mutes`**: ⏳ Queued\n\n```sql\nALTER TABLE `mutes`\n    ADD INDEX `created_at` (`created_at`)",
				"the DDL follows the table's rollup line")
		})
	}
}

// A failed shard's error is lifted to the top and shown in its status row.
func TestRenderShardedApplyComment_FailedSurfacesError(t *testing.T) {
	const failErr = "resolve shard primary for `-40`: context deadline exceeded"
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "❌", Label: "failed", State: state.ApplyOperation.Failed, Error: failErr},
			{Shard: "80-", Emoji: "⏸️", Label: "not started", State: state.ApplyOperation.Pending},
		}, []ShardCell{mutesCell("-40"), mutesCell("80-")}),
	})

	assert.Contains(t, out, "## Schema Change Status")
	assert.Contains(t, out, "> ❌ **First failure:** shard <code>-40</code> — "+failErr)
	assert.Contains(t, out, failErr, "the error also appears in the failed shard's row")
	assert.Contains(t, out, presentation.RetryLabel("")+":")
}

// An auto-retrying (failed_retryable) shard surfaces its error and the apply
// offers the stop-retrying action, matching the single-deployment footer.
func TestRenderShardedApplyComment_FailedRetryableSurfacesErrorAndStop(t *testing.T) {
	const retryErr = "lost connection to shard primary; retrying"
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.FailedRetryable, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "🔁", Label: "retrying", State: state.ApplyOperation.FailedRetryable, Error: retryErr},
			{Shard: "80-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
		}, []ShardCell{mutesCell("-40"), mutesCell("80-")}),
	})

	assert.Contains(t, out, "> ⚠️ **First failure:** shard <code>-40</code> — "+retryErr,
		"a retrying shard's error is still lifted, with the attention glyph — SchemaBot is retrying, nothing has stopped")
	assert.NotContains(t, out, "❌", "no failure glyph while SchemaBot retries on its own")
	assert.Contains(t, out, "To stop retrying:")
	assert.Contains(t, out, "schemabot stop apply-x")
}

// When shards diverge, they are grouped by change signature so the applied
// comment shows which shards moved together, and the table's DDL names the
// shards each distinct statement runs on, as the plan comment does.
func TestRenderShardedApplyComment_DivergentGroupsByVariant(t *testing.T) {
	const driftDDL = "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`), ADD COLUMN `reason` varchar(255);"
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: withTables(oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
			{Shard: "40-80", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
			{Shard: "80-c0", Emoji: "⏳", Label: "queued", State: state.ApplyOperation.Pending},
		}, []ShardCell{
			mutesCell("-40"),
			{Shard: "40-80", Table: "mutes", Statements: []string{driftDDL}}, // different signature → its own group
			mutesCell("80-c0"),
		}), "mutes"),
	})

	assert.Contains(t, out, "Shards diverge — grouped by change:")
	assert.Contains(t, out, "**shards `-40`, `80-c0`**", "shards sharing the standard change are one group")
	assert.Contains(t, out, "**shard `40-80`**", "the drifted shard is its own group")
	assert.Equal(t, 2, strings.Count(out, "```sql"), "each distinct statement renders once:\n%s", out)
	assert.Contains(t, out, "**shards `-40`, `80-c0`**\n```sql\nALTER TABLE `mutes`\n    ADD INDEX `created_at` (`created_at`)",
		"the standard statement is headed by the shards that run it")
	assert.Contains(t, out, "**shard `40-80`**\n```sql\nALTER TABLE `mutes`\n    ADD INDEX `created_at` (`created_at`),\n    ADD COLUMN `reason` varchar(255);\n```",
		"the drifted statement is headed by its shard")
}

// A wide divergence group states its coverage against the keyspace's shard
// count instead of enumerating names — the group's status table right below
// still lists every shard. The fraction uses the keyspace total, so a subset
// can never read as covering all shards.
func TestRenderShardedApplyComment_DivergentWideGroupStatesCoverage(t *testing.T) {
	const driftDDL = "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`), ADD COLUMN `reason` varchar(255);"
	shards := make([]ShardStatus, 0, 16)
	cells := make([]ShardCell, 0, 16)
	for i := range 15 {
		shard := fmt.Sprintf("s%02d", i)
		shards = append(shards, ShardStatus{Shard: shard, Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending})
		cells = append(cells, mutesCell(shard))
	}
	shards = append(shards, ShardStatus{Shard: "s15", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending})
	cells = append(cells, ShardCell{Shard: "s15", Table: "mutes", Statements: []string{driftDDL}})

	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID:   "apply-x",
		Keyspaces: oneKeyspace(shards, cells),
	})

	assert.Contains(t, out, "**15 of 16 shards**", "the wide group states coverage, not names")
	assert.NotContains(t, out, "all 16 shards", "a divergent subset never reads as full coverage")
	assert.Contains(t, out, "**shard `s15`**", "the small group still names its shard inline")
	assert.Contains(t, out, "<summary>⏳ 15 queued</summary>", "the wide group's shards collapse under one line per state")
	assert.Contains(t, out, "s00  s01  s02", "the collapsed line expands into every shard's name")
	assert.NotContains(t, out, "| `s00` |", "a wide group writes no row per shard")
	assert.Contains(t, out, "| `s15` |", "the small group keeps its status table")
}

// A uniform multi-table change set is one group (no spurious "grouped by change"
// header), and each table's DDL renders once under its own line.
func TestRenderShardedApplyComment_UniformMultiTableIsOneGroup(t *testing.T) {
	blocks := func(shard string) ShardCell {
		return ShardCell{Shard: shard, Table: "blocks", Statements: []string{"ALTER TABLE `blocks` ADD INDEX `created_at`(`created_at`);"}}
	}
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
			{Shard: "80-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
		}, []ShardCell{mutesCell("-40"), blocks("-40"), mutesCell("80-"), blocks("80-")}),
	})

	assert.NotContains(t, out, "grouped by change", "identical multi-table change sets are one group")
	assert.Contains(t, out, "| Shard | Status |")

	withRollups := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: withTables(oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
			{Shard: "80-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
		}, []ShardCell{mutesCell("-40"), blocks("-40"), mutesCell("80-"), blocks("80-")}), "mutes", "blocks"),
	})
	assert.Equal(t, 2, strings.Count(withRollups, "```sql"), "one DDL block per table:\n%s", withRollups)
	assert.Less(t, strings.Index(withRollups, "ADD INDEX `created_at` (`created_at`)"), strings.Index(withRollups, "**`blocks`**"),
		"the mutes DDL renders under the mutes line, before the blocks line")
	assert.Contains(t, withRollups, "**`blocks`**: ⏳ Queued\n\n```sql\nALTER TABLE `blocks`\n    ADD INDEX", "the blocks DDL renders under its line")
}

// An apply spanning several keyspaces renders one section per keyspace in
// resolved order, and the shard histogram spans every keyspace's shards, so
// one comment tells the operator where the whole rollout stands.
func TestRenderShardedApplyComment_MultiKeyspaceSections(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{
			{
				Keyspace: "cdb_resolute",
				Shards:   []ShardStatus{{Shard: "-", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed}},
				Cells:    []ShardCell{{Shard: "-", Table: "outcomes", Statements: []string{"ALTER TABLE `outcomes` ADD COLUMN `verdict` varchar(32);"}}},
			},
			{
				Keyspace: "cdb_resolute_sharded",
				Shards: []ShardStatus{
					{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
					{Shard: "80-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
				},
				Cells: []ShardCell{mutesCell("-40"), mutesCell("80-")},
			},
		},
	})

	assert.Contains(t, out, "#### Keyspace `cdb_resolute`")
	assert.Contains(t, out, "#### Keyspace `cdb_resolute_sharded`")
	assert.Less(t, strings.Index(out, "#### Keyspace `cdb_resolute`"), strings.Index(out, "#### Keyspace `cdb_resolute_sharded`"),
		"keyspaces render in resolved order")
	assert.Contains(t, out, "**Shards**: 1 completed, 1 running table copy, 1 queued",
		"the histogram spans every keyspace's shards")
	assert.Contains(t, out, "| `-` | ✅ completed |", "an unsharded keyspace's lone shard renders under its own heading")
	assert.NotContains(t, out, "grouped by change", "uniform keyspaces are not grouped")
}

// A failure in one keyspace's shard is lifted to the top even when other
// keyspaces' shards are healthy, so the cross-keyspace comment still leads with
// the cause.
func TestRenderShardedApplyComment_MultiKeyspaceFailureLifted(t *testing.T) {
	const failErr = "resolve shard primary for `-40`: context deadline exceeded"
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{
			{
				Keyspace: "cdb_resolute",
				Shards:   []ShardStatus{{Shard: "-", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed}},
				Cells:    []ShardCell{{Shard: "-", Table: "outcomes", Statements: []string{"ALTER TABLE `outcomes` ADD COLUMN `verdict` varchar(32);"}}},
			},
			{
				Keyspace: "cdb_resolute_sharded",
				Shards:   []ShardStatus{{Shard: "-40", Emoji: "❌", Label: "failed", State: state.ApplyOperation.Failed, Error: failErr}},
				Cells:    []ShardCell{mutesCell("-40")},
			},
		},
	})

	assert.Contains(t, out, "> ❌ **First failure:** shard <code>-40</code> — "+failErr)
	assert.Contains(t, out, "**Shards**: 1 completed, 1 failed")
}

// A sharded rollback apply carries rollback vocabulary on the stable headline,
// matching the single-deployment status comment.
func TestRenderShardedApplyComment_Rollback(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", RequestedBy: "morgo",
		Rollback: true,
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
		}, []ShardCell{mutesCell("-40")}),
	})

	assert.Contains(t, out, "## Rollback Status")
	assert.NotContains(t, out, "Schema Change Status")
}

// A failed shard's raw engine error can carry internal endpoints, newlines, and
// table-cell separators. Both places it renders — the lifted first-failure line
// and the shard's status cell — must redact endpoints and keep the message on
// one Markdown line so it cannot break the comment layout.
func TestRenderShardedApplyComment_FailedErrorSanitized(t *testing.T) {
	const failErr = "dial tcp db-primary.internal:3306: connect refused\nretry | later"
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "❌", Label: "failed", State: state.ApplyOperation.Failed, Error: failErr},
		}, []ShardCell{mutesCell("-40")}),
	})

	assert.NotContains(t, out, "db-primary.internal", "internal endpoints are redacted")
	assert.Contains(t, out, "> ❌ **First failure:** shard <code>-40</code> — dial tcp [endpoint redacted]: connect refused retry | later\n",
		"the first-failure line stays on one line")
	assert.Contains(t, out, "| `-40` | ❌ failed — dial tcp [endpoint redacted]: connect refused retry / later |",
		"the status cell neutralizes the cell separator")
}

// A completed sharded apply's terminal summary reads as a verdict: the applied
// header and outcome line every other apply shape's summary leads with, over
// the final per-shard results — not another status-titled snapshot.
func TestRenderShardedApplySummaryComment_Completed(t *testing.T) {
	out := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Completed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", RequestedBy: "morgo",
		StartedAt: "2026-01-01T00:00:00Z", CompletedAt: "2026-01-01T00:28:00Z",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
			{Shard: "80-", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
		}, []ShardCell{mutesCell("-40"), mutesCell("80-")}),
	})

	assert.Contains(t, out, "## ✅ Schema Change Applied — Staging")
	assert.NotContains(t, out, "Schema Change Status", "the summary is a verdict, not a status snapshot")
	assert.Contains(t, out, "Applied successfully — your schema change is live!",
		"one table's change across shards reads as a single schema change")
	assert.Contains(t, out, "**Database**: `cdb_resolute` | **Type**: `Strata` | **Apply ID**: `apply-x` | **Duration**: 28m")
	assert.Contains(t, out, "**Shards**: 2 completed")
	assert.Contains(t, out, "| `-40` | ✅ completed |")
	assert.NotContains(t, out, "Last updated", "a terminal summary carries no last-updated line")
}

// A failed sharded apply's terminal summary carries the failed verdict header,
// the surfaced first failure, the final per-shard results, and the retry action.
func TestRenderShardedApplySummaryComment_FailedSurfacesErrorAndRetry(t *testing.T) {
	const failErr = "resolve shard primary for `-40`: context deadline exceeded"
	out := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "❌", Label: "failed", State: state.ApplyOperation.Failed, Error: failErr},
			{Shard: "80-", Emoji: "⏸️", Label: "not started", State: state.ApplyOperation.Pending},
		}, []ShardCell{mutesCell("-40"), mutesCell("80-")}),
	})

	assert.Contains(t, out, "## ❌ Schema Change Failed — Staging")
	assert.NotContains(t, out, "Applied successfully", "a failed apply writes no success line")
	assert.Contains(t, out, "> ❌ **First failure:** shard <code>-40</code> — "+failErr)
	assert.Contains(t, out, "| `80-` | ⏸️ not started |", "siblings that never started keep their final state in the results")
	assert.Contains(t, out, presentation.RetryLabel("")+":")
}

// A completed sharded apply's summary has the regular summary's shape: the
// outcome and shard counts stay in view, and the keyspace, table, DDL, and
// VSchema detail folds into a collapsed block labelled the way the regular
// summary labels it. A failed one leaves that detail open, since it is where
// the reader finds which shard to look at.
func TestRenderShardedApplySummaryComment_CompletedCollapsesDetail(t *testing.T) {
	shards := []ShardStatus{
		{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
		{Shard: "80-", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
	}
	cells := []ShardCell{mutesCell("-40"), mutesCell("80-")}
	out := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Completed, Environment: "staging", Database: "cdb_resolute",
		ApplyID:        "apply-x",
		Keyspaces:      oneKeyspace(shards, cells),
		VSchemaChanges: []apitypes.VSchemaChange{{Namespace: "cdb_resolute_sharded", Status: "applied"}},
	})

	const label = "<details><summary>Apply details (1 table, 1 VSchema update)</summary>"
	require.Contains(t, out, label)
	open := strings.Index(out, label)
	assert.Less(t, strings.Index(out, "**Shards**: 2 completed"), open, "shard counts stay above the collapsed detail")
	assert.Greater(t, strings.Index(out, "#### Keyspace `cdb_resolute_sharded`"), open, "the keyspace section is inside the block")
	assert.Greater(t, strings.Index(out, "**VSchema**: Applied"), open, "the VSchema line is inside the block")
	assert.Greater(t, strings.LastIndex(out, "</details>"), strings.Index(out, "**VSchema**: Applied"), "the block closes after the VSchema line")
	assert.Equal(t, label, "<details><summary>"+completedSummaryDetailsLabel(ApplyStatusCommentData{
		Tables:         []TableProgressData{{Namespace: "cdb_resolute_sharded", TableName: "mutes"}},
		VSchemaChanges: []apitypes.VSchemaChange{{Namespace: "cdb_resolute_sharded"}},
	})+"</summary>", "a sharded summary labels its detail the way a regular one does")

	shards[0] = ShardStatus{Shard: "-40", Emoji: "❌", Label: "failed", State: state.ApplyOperation.Failed, Error: "boom"}
	failed := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", Keyspaces: oneKeyspace(shards, cells),
	})
	assert.NotContains(t, failed, "Apply details (", "a failed summary keeps its detail open")
	assert.Contains(t, failed, "#### Keyspace `cdb_resolute_sharded`")
}

// A completed sharded apply across two keyspaces folds both keyspace sections
// into one collapsed block, labelled with the tables of both.
func TestRenderShardedApplySummaryComment_CompletedCollapsesEveryKeyspace(t *testing.T) {
	completed := []ShardStatus{{Shard: "-80", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed}}
	out := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Completed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{
			{Keyspace: "cdb_resolute_sharded", Shards: completed, Cells: []ShardCell{mutesCell("-80")}},
			{Keyspace: "cdb_resolute_lookup", Shards: completed, Cells: []ShardCell{{Shard: "-80", Table: "mutes_lookup", Statements: []string{mutesDDL}}}},
		},
	})

	const label = "<details><summary>Apply details (2 tables)</summary>"
	require.Contains(t, out, label)
	assert.Equal(t, 1, strings.Count(out, "<details><summary>Apply details ("), "both keyspaces share one block")
	open := strings.Index(out, label)
	closeAt := strings.LastIndex(out, "</details>")
	for _, keyspace := range []string{"cdb_resolute_sharded", "cdb_resolute_lookup"} {
		section := strings.Index(out, "#### Keyspace `"+keyspace+"`")
		assert.Greater(t, section, open, "keyspace %s is inside the block", keyspace)
		assert.Less(t, section, closeAt, "keyspace %s is inside the block", keyspace)
	}
}

// A completed sharded apply with no table and no VSchema detail has nothing to
// fold, so its summary carries no empty collapsed block.
func TestRenderShardedApplySummaryComment_CompletedWithNoDetailStaysExpanded(t *testing.T) {
	out := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Completed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
		}, nil),
	})

	assert.NotContains(t, out, "<details>")
	assert.NotContains(t, out, "Apply details (")
}

// A completed rollback's terminal summary keeps the rollback vocabulary in both
// the header and the outcome line.
func TestRenderShardedApplySummaryComment_Rollback(t *testing.T) {
	out := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Completed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", RequestedBy: "morgo",
		Rollback: true,
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
		}, []ShardCell{mutesCell("-40")}),
	})

	assert.Contains(t, out, "Rolled back successfully. The schema change has been reverted.")
	assert.NotContains(t, out, "Schema Change Status")

	const label = "<details><summary>Apply details (1 table)</summary>"
	require.Contains(t, out, label, "a completed rollback folds its detail like a completed apply")
	assert.Greater(t, strings.Index(out, "#### Keyspace `cdb_resolute_sharded`"), strings.Index(out, label))
}

// A cancelled sharded apply's terminal summary is permanent: it offers no
// resume command and directs the operator to open a new schema change.
func TestRenderShardedApplySummaryComment_CancelledOffersNoResume(t *testing.T) {
	out := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Cancelled, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "🚫", Label: "cancelled", State: state.ApplyOperation.Cancelled},
		}, []ShardCell{mutesCell("-40")}),
	})

	assert.Contains(t, out, "## 🚫 Schema Change Cancelled — Staging")
	assert.Contains(t, out, "This schema change was cancelled and cannot be resumed. Open a new schema change to apply it again.")
	assert.NotContains(t, out, "schemabot start", "a cancelled apply offers no resume command")
}

// A sharded apply can fail outside shard work (e.g. a finalizer operation),
// leaving no shard in a failure state. The failed verdict must still name the
// cause, so the apply-level error is lifted to the top in that case — sanitized
// like every other PR-facing error.
func TestRenderShardedApplySummaryComment_FailureOutsideShardWorkSurfacesApplyError(t *testing.T) {
	out := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "cdb_resolute",
		ApplyID:      "apply-x",
		ErrorMessage: "finalize vschema: dial tcp db-primary.internal:3306: connect refused retry | later\nsecond line",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
		}, []ShardCell{mutesCell("-40")}),
	})

	assert.Contains(t, out, "## ❌ Schema Change Failed — Staging")
	assert.Contains(t, out, "> ❌ **Failure:** finalize vschema: dial tcp [endpoint redacted]: connect refused retry | later second line",
		"the apply-level error is surfaced when no shard failed, sanitized to one line")
	assert.NotContains(t, out, "db-primary.internal", "internal endpoints never render in PR comments")
	assert.NotContains(t, out, "First failure:", "no shard failed, so there is no shard failure callout")
}

// When a shard did fail, the shard's error owns the failure callout and the
// apply-level error is not repeated below it.
func TestRenderShardedApplyComment_ShardFailureOwnsCallout(t *testing.T) {
	const failErr = "resolve shard primary for `-40`: context deadline exceeded"
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "cdb_resolute",
		ApplyID:      "apply-x",
		ErrorMessage: "apply failed",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "❌", Label: "failed", State: state.ApplyOperation.Failed, Error: failErr},
		}, []ShardCell{mutesCell("-40")}),
	})

	assert.Contains(t, out, "> ❌ **First failure:** shard <code>-40</code> — "+failErr)
	assert.NotContains(t, out, "**Failure:** apply failed")
}

// The duration is decoration: a completed timestamp earlier than the started
// timestamp (bad data, clock skew) drops it rather than rendering a negative
// duration.
func TestRenderShardedApplySummaryComment_NegativeDurationOmitted(t *testing.T) {
	out := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Completed, Environment: "staging", Database: "cdb_resolute",
		ApplyID:   "apply-x",
		StartedAt: "2026-01-01T01:00:00Z", CompletedAt: "2026-01-01T00:00:00Z",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
		}, []ShardCell{mutesCell("-40")}),
	})

	assert.NotContains(t, out, "**Duration**:")
}

// A sharded apply that carries a keyspace VSchema update renders it in its own
// VSchema section — the same section the single-deployment comment uses — with
// the keyspace and its display status, so the operator sees the finalizer's
// progress alongside the shard rollout.
func TestRenderShardedApplyComment_VSchemaSection(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
			{Shard: "80-", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
		}, []ShardCell{mutesCell("-40"), mutesCell("80-")}),
		VSchemaChanges: []apitypes.VSchemaChange{{Namespace: "cdb_resolute_sharded", Status: "applying", Diff: "--- current\n+++ new\n+ vindex hash"}},
	})

	assert.Contains(t, out, "**VSchema**: Applying...")
	assert.Greater(t, strings.Index(out, "**VSchema**: Applying..."), strings.Index(out, "#### Keyspace `cdb_resolute_sharded`"),
		"the VSchema change renders inside its keyspace's section")
	assert.Contains(t, out, "```diff\n--- current\n+++ new\n+ vindex hash\n```",
		"the stored plan's diff renders as a diff block under the keyspace entry")
}

// A completed sharded apply that landed both a table change and a VSchema
// update shows the applied VSchema section in the terminal summary and counts
// the VSchema update in the outcome line's grammar: two changes read as plural.
func TestRenderShardedApplySummaryComment_VSchemaSectionAndPluralGrammar(t *testing.T) {
	out := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Completed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", RequestedBy: "morgo",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
			{Shard: "80-", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
		}, []ShardCell{mutesCell("-40"), mutesCell("80-")}),
		VSchemaChanges: []apitypes.VSchemaChange{{Namespace: "cdb_resolute_sharded", Status: "applied"}},
	})

	assert.Contains(t, out, "Applied successfully — your schema changes are live!",
		"a table change plus a VSchema update reads as plural")
	assert.Contains(t, out, "**VSchema**: Applied")
}

// The outcome line's grammar counts distinct (keyspace, table) pairs and
// VSchema updates together: exactly one change in total reads as singular,
// anything else as plural.
func TestShardedChangeIsSingular_CountsVSchemaChanges(t *testing.T) {
	oneTable := oneKeyspace(nil, []ShardCell{mutesCell("-40"), mutesCell("80-")})
	oneVSchema := []apitypes.VSchemaChange{{Namespace: "ks", Status: "applied"}}

	assert.True(t, shardedChangeIsSingular(ShardedApplyData{Keyspaces: oneTable}),
		"one table across shards is one change")
	assert.False(t, shardedChangeIsSingular(ShardedApplyData{Keyspaces: oneTable, VSchemaChanges: oneVSchema}),
		"a table change plus a VSchema update is two changes")
	assert.True(t, shardedChangeIsSingular(ShardedApplyData{VSchemaChanges: oneVSchema}),
		"a lone VSchema update is one change")
	assert.False(t, shardedChangeIsSingular(ShardedApplyData{}),
		"no cells and no VSchema changes does not prove a single change")
	assert.False(t, shardedChangeIsSingular(ShardedApplyData{Keyspaces: []ShardedKeyspace{
		{Keyspace: "cdb_resolute", Cells: []ShardCell{mutesCell("-")}},
		{Keyspace: "cdb_resolute_sharded", Cells: []ShardCell{mutesCell("-40")}},
	}}), "the same table name in two keyspaces is two changes")
}

// The status comment is frozen at terminal with the same failure callout the
// summary uses, so a failure outside shard work must surface the apply-level
// error on the status path too — not just in the summary.
func TestRenderShardedApplyComment_FailureOutsideShardWorkSurfacesApplyError(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "cdb_resolute",
		ApplyID:      "apply-x",
		ErrorMessage: "finalize vschema: apply vschema to keyspace: context deadline exceeded",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
		}, []ShardCell{mutesCell("-40")}),
	})

	assert.Contains(t, out, "## Schema Change Status — Staging")
	assert.Contains(t, out, "> ❌ **Failure:** finalize vschema: apply vschema to keyspace: context deadline exceeded")
	assert.NotContains(t, out, "First failure:", "no shard failed, so there is no shard failure callout")
}

// An apply-level error on a still-retrying apply is surfaced with the
// attention glyph, not the failure glyph — SchemaBot is retrying on its own,
// so nothing has stopped and no triage is due yet.
func TestRenderShardedApplyComment_RetryingApplyErrorCarriesAttentionGlyph(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.FailedRetryable, Environment: "staging", Database: "cdb_resolute",
		ApplyID:      "apply-x",
		ErrorMessage: "finalize vschema: apply vschema to keyspace: context deadline exceeded",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
		}, []ShardCell{mutesCell("-40")}),
	})

	assert.Contains(t, out, "> ⚠️ **Failure:** finalize vschema: apply vschema to keyspace: context deadline exceeded")
	assert.NotContains(t, out, "❌", "no failure glyph while SchemaBot retries on its own")
}

// A keyspace carrying a table rollup renders per-table lines as its unit — the
// table's aggregate phrase plus the compact shard summary while it copies —
// and suppresses the per-shard status table while the keyspace is healthy and
// uniform, keeping the wide-fan-out comment at the table level.
func TestRenderShardedApplyComment_TableLinesReplaceShardTable(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", RequestedBy: "morgo",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Running,
				Shards: []ShardProgressData{
					{Shard: "-40", Status: state.Task.Running, PercentComplete: 45},
					{Shard: "80-", Status: state.Task.Pending},
				},
			}},
			Shards: []ShardStatus{
				{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
				{Shard: "80-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
			},
			Cells: []ShardCell{mutesCell("-40"), mutesCell("80-")},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: 🔄 Row copy in progress")
	assert.Contains(t, out, "- Shards: 2 (1 copying, 1 queued)\n  - ◉ `-40`: 45%\n  - ○ `80-`: queued\n", "the in-flight table lists its shards")
	assert.NotContains(t, out, "| Shard | Status |", "a healthy uniform keyspace renders no per-shard table")
}

// A copying table with every shard reporting renders the same progress bar,
// rows line, and ETA a single-target apply shows, with the compact shard
// summary underneath — the operator reads real copy progress, not just a
// state word.
func TestRenderShardedApplyComment_TableCopyProgressBar(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Running,
				RowsCopied: 914707, RowsTotal: 1466232, ETASeconds: 195,
				ShardsReporting: 2,
				Shards: []ShardProgressData{
					{Shard: "-40", Status: state.Task.Running, PercentComplete: 71},
					{Shard: "80-", Status: state.Task.Running, PercentComplete: 54},
				},
			}},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: "+ui.ProgressBarRowCopy(62)+" 62.38%")
	assert.Contains(t, out, "- Rows: 914,707 / 1,466,232 · ETA: 3m 15s")
	assert.Contains(t, out, "- Rows: 914,707 / 1,466,232 · ETA: 3m 15s\n- Shards: 2 (2 copying)\n  - ◉ `-40`: 71%\n  - ◉ `80-`: 54%\n",
		"the shard list sits below the rows line, the shards in their own order")
	assert.NotContains(t, out, "Row copy in progress", "the bar replaces the state phrase")
	assert.NotContains(t, out, "across", "full coverage needs no disclosure")
	assert.NotContains(t, out, "62% (", "full coverage carries no headline qualifier")
}

// A copying table with one shard held back by the throttler keeps the ETA of
// its slowest unthrottled shard (presentation.ShardedTableETA), and reads as
// throttled with the engine's reason, the way the CLI reads it, so the
// operator still sees the held-back shard.
func TestRenderShardedApplyComment_TableCopyThrottledShard(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "commerce",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "commerce_sharded",
			Tables: []ShardedTableStatus{{
				Table: "orders", Status: state.Task.Running,
				RowsCopied: 914707, RowsTotal: 1466232, ETASeconds: 195,
				ShardsReporting: 2, Throttled: true, ThrottleReason: "replica-lag 5s >= 2s",
				Shards: []ShardProgressData{
					{Shard: "-40", Status: state.Task.Running, PercentComplete: 71},
					{Shard: "80-", Status: state.Task.Running, PercentComplete: 54},
				},
			}},
		}},
	})

	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(62)+" 62.38% (throttled)")
	assert.Contains(t, out, "- Rows: 914,707 / 1,466,232 · ETA: 3m 15s")
	assert.Contains(t, out, "- Rows: 914,707 / 1,466,232 · ETA: 3m 15s\n- ℹ️ _Throttled: replica-lag 5s >= 2s_\n")
}

// While later dispatch waves have yet to start, the summed figures cover only
// the reporting shards; the headline and rows line both name that coverage
// and the ETA renders as a floor, so a wave's fraction is never passed off as
// the whole table's.
func TestRenderShardedApplyComment_TableCopyPartialCoverageDisclosed(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Running,
				RowsCopied: 914707, RowsTotal: 1466232, ETASeconds: 195,
				ShardsReporting: 1,
				Shards: []ShardProgressData{
					{Shard: "-40", Status: state.Task.Running, PercentComplete: 62},
					{Shard: "80-", Status: state.Task.Pending},
				},
			}},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: "+ui.ProgressBarRowCopy(62)+" 62.38% (1 of 2 shards)")
	assert.Contains(t, out, "- Rows: 914,707 / 1,466,232 across 1 of 2 shards · ETA: ≥ 3m 15s")
	assert.Contains(t, out, "- Shards: 2 (1 copying, 1 queued)\n  - ◉ `-40`: 62%\n  - ○ `80-`: queued\n", "the shard list sits below the rows line")
}

// A copying table carries its planned size beside its rows. With every shard
// reporting the line matches the single-deployment one; while later waves
// have yet to start, the size names the whole table's shard span so it does
// not read as the size of the reporting shards alone. The coverage and the
// span both count the plan's shards, which can exceed the shard operations
// attached so far.
func TestRenderShardedApplyComment_TableCopyShowsPlannedSize(t *testing.T) {
	render := func(reporting, plannedShards int, second ShardProgressData) string {
		return RenderShardedApplyComment(ShardedApplyData{
			State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
			ApplyID: "apply-x",
			Keyspaces: []ShardedKeyspace{{
				Keyspace: "cdb_resolute_sharded",
				Tables: []ShardedTableStatus{{
					Table: "mutes", Status: state.Task.Running,
					RowsCopied: 914707, RowsTotal: 1466232, ETASeconds: 195,
					ShardsReporting: reporting,
					EstimatedBytes:  new(int64(23_400_000_000)),
					PlannedShards:   plannedShards,
					Shards: []ShardProgressData{
						{Shard: "-40", Status: state.Task.Running, PercentComplete: 62},
						second,
					},
				}},
			}},
		})
	}

	full := render(2, 2, ShardProgressData{Shard: "80-", Status: state.Task.Running, PercentComplete: 54})
	assert.Contains(t, full, "- Rows: 914,707 / 1,466,232 · ~23.4 GB · ETA: 3m 15s\n")

	partial := render(1, 2, ShardProgressData{Shard: "80-", Status: state.Task.Pending})
	assert.Contains(t, partial, "- Rows: 914,707 / 1,466,232 across 1 of 2 shards · ~23.4 GB across all 2 shards · ETA: ≥ 3m 15s\n")

	stillAttaching := render(1, 4, ShardProgressData{Shard: "40-80", Status: state.Task.Pending})
	assert.Contains(t, stillAttaching, "**`mutes`**: 🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦🟦⬜⬜⬜⬜⬜⬜⬜⬜ 62.38% (1 of 4 shards)\n")
	assert.Contains(t, stillAttaching, "- Rows: 914,707 / 1,466,232 across 1 of 4 shards · ~23.4 GB across all 4 shards · ETA: ≥ 3m 15s\n",
		"the rows and the size name the plan's shards, not the operations attached so far")

	attachedAllReporting := render(2, 4, ShardProgressData{Shard: "40-80", Status: state.Task.Running, PercentComplete: 54})
	assert.Contains(t, attachedAllReporting, "- Rows: 914,707 / 1,466,232 across 2 of 4 shards · ~23.4 GB across all 4 shards · ETA: ≥ 3m 15s\n",
		"every attached shard reporting is not full coverage while the plan's other shards have yet to attach")

	unrecorded := render(1, 0, ShardProgressData{Shard: "80-", Status: state.Task.Pending})
	assert.Contains(t, unrecorded, "· ~23.4 GB across all shards ·",
		"a plan without a shard count names no number")
}

// A copy past its estimated total with later waves still unreported names the
// coverage on the finalizing headline too — "Finalizing copy" alone would
// read as the whole table wrapping up while most shards have not started.
func TestRenderShardedApplyComment_TableCopyFinalizingPartialCoverage(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Running,
				RowsCopied: 1600000, RowsTotal: 1466232,
				ShardsReporting: 1,
				Shards: []ShardProgressData{
					{Shard: "-40", Status: state.Task.Running, PercentComplete: 99},
					{Shard: "40-80", Status: state.Task.Pending},
					{Shard: "80-", Status: state.Task.Pending},
					{Shard: "c0-", Status: state.Task.Pending},
				},
			}},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: "+ui.ProgressBarActivity()+" Finalizing copy (1 of 4 shards)")
	assert.Contains(t, out, "- Rows copied: 1,600,000 so far")
}

// Before the first progress poll lands the copied count is still zero; the
// table line says the copy is starting rather than showing an empty bar.
func TestRenderShardedApplyComment_TableCopyStarting(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Running,
				RowsCopied: 0, RowsTotal: 1466232,
			}},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: ⏳ Starting copy...")
	assert.Contains(t, out, "- Rows: 0 / 1,466,232")
}

// A huge table early in its copy has real rows copied but a fraction that
// rounds down to zero percent; the bar keeps a one-cell floor and the label
// shows the fraction, so live progress is never misread as a copy that has
// not begun.
func TestRenderShardedApplyComment_TableCopySubPercentShowsFraction(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Running,
				RowsCopied: 4200, RowsTotal: 1466232, ETASeconds: 5400,
			}},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: "+ui.ProgressBarRowCopy(1)+" 0.29%")
	assert.Contains(t, out, "- Rows: 4,200 / 1,466,232")
	assert.NotContains(t, out, "Starting copy", "rows are already flowing")
}

// When copied rows exceed the estimated total, the table shows the activity
// bar and honest "so far" count instead of a >100% fraction.
func TestRenderShardedApplyComment_TableCopyEstimateExceeded(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Running,
				RowsCopied: 1600000, RowsTotal: 1466232, ETASeconds: 30,
			}},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: "+ui.ProgressBarActivity()+" Finalizing copy")
	assert.Contains(t, out, "- Rows copied: 1,600,000 so far")
	assert.Contains(t, out, "More rows than initially estimated", "the estimate tooltip explains the missing percentage")
	assert.NotContains(t, out, "ETA:", "an exceeded estimate has no trustworthy ETA")
}

// Row figures only qualify a table in the copy phase: a running table without
// a total (progress not yet reported) and non-copy in-flight phases keep their
// state phrases even when rows are present, so a checksum phase never renders
// a misleading copy bar.
func TestRenderShardedApplyComment_TableRowsGatedToRunning(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{
				{Table: "mutes", Status: state.Task.Running},
				{Table: "outbox_pending", Status: state.Task.Checksumming, RowsCopied: 1466232, RowsTotal: 1466232, ETASeconds: 10},
			},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: 🔄 Row copy in progress", "no reported total keeps the state phrase")
	assert.Contains(t, out, "**`outbox_pending`**: 🔍 Checksumming to verify data...")
	assert.NotContains(t, out, "- Rows:", "rows lines never accompany state phrases")
}

// A shard in a failure state promotes the keyspace's per-shard status table
// back into the section — the failed shard and the siblings it never started
// need naming — below the table rollup lines.
func TestRenderShardedApplyComment_ShardFailurePromotesShardTable(t *testing.T) {
	const failErr = "resolve shard primary for `-40`: context deadline exceeded"
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Failed,
				Shards: []ShardProgressData{
					{Shard: "-40", Status: state.Task.Failed},
					{Shard: "80-", Status: state.Task.Pending},
				},
			}},
			Shards: []ShardStatus{
				{Shard: "-40", Emoji: "❌", Label: "failed", State: state.ApplyOperation.Failed, Error: failErr},
				{Shard: "80-", Emoji: "⏸", Label: "not started", State: state.ApplyOperation.Pending},
			},
			Cells: []ShardCell{mutesCell("-40"), mutesCell("80-")},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: ❌ Failed")
	assert.Contains(t, out, "| Shard | Status |", "a failure promotes the per-shard table")
	assert.Contains(t, out, "| `-40` | ❌ failed — "+failErr+" |")
	assert.Contains(t, out, "| `80-` | ⏸ not started |")
}

// Divergent shards keep their grouped per-shard tables below the table rollup
// lines: which shards moved together is invisible at the table level.
func TestRenderShardedApplyComment_DivergenceKeepsGroupedShardTables(t *testing.T) {
	const driftDDL = "ALTER TABLE `mutes` ADD INDEX `created_at`(`created_at`), ADD COLUMN `reason` varchar(255);"
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Running,
				Shards: []ShardProgressData{
					{Shard: "-40", Status: state.Task.Running, PercentComplete: 45},
					{Shard: "80-", Status: state.Task.Pending},
				},
			}},
			Shards: []ShardStatus{
				{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
				{Shard: "80-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
			},
			Cells: []ShardCell{
				mutesCell("-40"),
				{Shard: "80-", Table: "mutes", Statements: []string{driftDDL}},
			},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: 🔄 Row copy in progress")
	assert.Contains(t, out, "Shards diverge — grouped by change:")
	assert.Contains(t, out, "| Shard | Status |", "divergence promotes the grouped per-shard tables")
}

// The status comment's at-a-glance line counts one change per (keyspace,
// table) unit plus one per VSchema update, matching the plan's arithmetic. A
// table counts as applied once every shard is completed or in its revert
// window; a lone change reads in the singular.
func TestRenderShardedApplyComment_StatusLineChangeFraction(t *testing.T) {
	tbl := func(table, status string) ShardedTableStatus {
		return ShardedTableStatus{Table: table, Status: status, Shards: []ShardProgressData{{Shard: "-", Status: status}}}
	}
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{
			{Keyspace: "cdb_resolute", Tables: []ShardedTableStatus{tbl("outcomes", state.Task.Completed), tbl("verdicts", state.Task.RevertWindow)},
				Shards: []ShardStatus{{Shard: "-", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed}},
				Cells:  []ShardCell{{Shard: "-", Table: "outcomes", Statements: []string{"ALTER ..."}}}},
			{Keyspace: "cdb_resolute_sharded", Tables: []ShardedTableStatus{tbl("mutes", state.Task.Running)},
				Shards: []ShardStatus{{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running}},
				Cells:  []ShardCell{mutesCell("-40")}},
		},
		VSchemaChanges: []apitypes.VSchemaChange{{Namespace: "cdb_resolute_sharded", Status: ""}},
	})

	assert.Contains(t, out, "**Status**: In Progress · 2 of 4 changes applied",
		"completed and revert-window tables count as applied; the running table and pending VSchema update do not")

	single := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables:   []ShardedTableStatus{tbl("mutes", state.Task.Running)},
			Shards:   []ShardStatus{{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running}},
			Cells:    []ShardCell{mutesCell("-40")},
		}},
	})
	assert.Contains(t, single, "**Status**: In Progress · 0 of 1 change applied", "a lone change reads in the singular")
}

// Under wave dispatch a table's aggregate status can hold in the revert
// window while later-wave shards have not started. The change fraction counts
// per-shard landings, so such a table is not yet applied — the status line
// must not overstate how much of the plan has landed.
func TestShardedChangeFraction_UndispatchedShardHoldsTheChange(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.RevertWindow,
				Shards: []ShardProgressData{
					{Shard: "-40", Status: state.Task.RevertWindow},
					{Shard: "40-80", Status: state.Task.Pending},
				},
			}},
			Shards: []ShardStatus{
				{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
				{Shard: "40-80", Emoji: "⏳", Label: "pending", State: state.ApplyOperation.Pending},
			},
			Cells: []ShardCell{mutesCell("-40"), mutesCell("40-80")},
		}},
	})

	assert.Contains(t, out, "**Status**: In Progress · 0 of 1 change applied",
		"a revert-window aggregate with a pending shard has not landed everywhere")
}

// Without a table rollup the status line is omitted — a fraction computed from
// no tables would read zero regardless of real progress — and the terminal
// summary never carries the line at all; its verdict header is the outcome.
func TestShardedStatusLine_OmittedWithoutTablesAndInSummary(t *testing.T) {
	noTables := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
		}, []ShardCell{mutesCell("-40")}),
	})
	assert.NotContains(t, noTables, "**Status**:", "no table rollup, no status line")

	summary := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Completed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", RequestedBy: "morgo",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Completed,
				Shards: []ShardProgressData{{Shard: "-40", Status: state.Task.Completed}, {Shard: "80-", Status: state.Task.Completed}},
			}},
			Shards: []ShardStatus{
				{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
				{Shard: "80-", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
			},
			Cells: []ShardCell{mutesCell("-40"), mutesCell("80-")},
		}},
	})
	assert.NotContains(t, summary, "**Status**:", "the verdict header is the summary's outcome")
	assert.Contains(t, summary, "**`mutes`**: ✅ Complete (2 shards)",
		"a completed sharded table names its shard count")
	assert.NotContains(t, summary, "| Shard | Status |", "a fully completed keyspace renders no per-shard table")
}

// A completed rollback's frozen status comment reads "Rolled Back", not
// "Applied" — the change was removed, not landed.
func TestRenderShardedApplyComment_RollbackStatusWord(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Completed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", Rollback: true,
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Completed,
				Shards: []ShardProgressData{{Shard: "-40", Status: state.Task.Completed}},
			}},
			Shards: []ShardStatus{{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed}},
			Cells:  []ShardCell{mutesCell("-40")},
		}},
	})

	assert.Contains(t, out, "**Status**: Rolled Back · 1 of 1 change rolled back",
		"a rollback apply's fraction counts changes rolled back, not applied")
}

// The revert-window phrase deliberately carries no checkmark: the change is
// applied but not final while the window is open, and a checkmark reads as
// "done, walk away".
func TestShardedTableStatusPhrase_RevertWindowWithoutCheckmark(t *testing.T) {
	phrase := shardedTableStatusPhrase(state.Task.RevertWindow)
	assert.Equal(t, "Complete (revert window open)", phrase)
	assert.NotContains(t, phrase, "✅")
}

// Terminal states must render their own phrase: a frozen summary that reads
// "In progress" for a reverted table, or for one waiting on a deploy request,
// misstates a state the operator has to act on.
func TestShardedTableStatusPhrase_TerminalStatesNamed(t *testing.T) {
	assert.Equal(t, "↩️ Reverted", shardedTableStatusPhrase(state.Task.Reverted))
	assert.Equal(t, "⏸️ Waiting for deploy", shardedTableStatusPhrase(state.Task.WaitingForDeploy))
}

// A stopped table reads with the stop glyph the comment's title and the CLI's
// table line use, so a stop looks the same wherever an operator reads it.
func TestShardedTableStatusPhrase_StoppedUsesTheStopGlyph(t *testing.T) {
	assert.Equal(t, "⏹️ Stopped", shardedTableStatusPhrase(state.Task.Stopped))
}

// An apply cancelled after part of the fleet landed must not read as if
// nothing happened: the table line states the landed coverage, and the
// divergent outcome promotes the per-shard status table so the summary names
// which shards carry the change and which do not.
func TestRenderShardedApplySummaryComment_DivergentOutcomePromotesShardTable(t *testing.T) {
	summary := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Cancelled, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", RequestedBy: "morgo",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Cancelled,
				Shards: []ShardProgressData{
					{Shard: "-40", Status: state.Task.Completed},
					{Shard: "40-80", Status: state.Task.Completed},
					{Shard: "80-c0", Status: state.Task.Cancelled},
					{Shard: "c0-", Status: state.Task.Cancelled},
				},
			}},
			Shards: []ShardStatus{
				{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
				{Shard: "40-80", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
				{Shard: "80-c0", Emoji: "🚫", Label: "cancelled", State: state.ApplyOperation.Cancelled},
				{Shard: "c0-", Emoji: "🚫", Label: "cancelled", State: state.ApplyOperation.Cancelled},
			},
			Cells: []ShardCell{mutesCell("-40"), mutesCell("40-80"), mutesCell("80-c0"), mutesCell("c0-")},
		}},
	})

	assert.Contains(t, summary, "**`mutes`**: 🚫 Cancelled — applied on 2 of 4 shards")
	assert.NotContains(t, summary, "(not started)", "the change is live on the landed shards")
	assert.Contains(t, summary, "| Shard | Status |", "divergent outcomes promote the per-shard table")
	assert.Contains(t, summary, "| `-40` | ✅ completed |")
	assert.Contains(t, summary, "| `80-c0` | 🚫 cancelled |")
}

// A failure in one keyspace promotes every keyspace's per-shard status table:
// the failed apply never starts sibling keyspaces' queued shards either, and
// their rows say so, so an operator sees which shards never ran.
func TestRenderShardedApplyComment_FailurePromotesSiblingKeyspaceShardTables(t *testing.T) {
	const failErr = "resolve shard primary for `-40`: context deadline exceeded"
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{
			{
				Keyspace: "cdb_resolute_sharded",
				Tables: []ShardedTableStatus{{
					Table: "mutes", Status: state.Task.Failed,
					Shards: []ShardProgressData{{Shard: "-40", Status: state.Task.Failed}},
				}},
				Shards: []ShardStatus{{Shard: "-40", Emoji: "❌", Label: "failed", State: state.ApplyOperation.Failed, Error: failErr}},
				Cells:  []ShardCell{mutesCell("-40")},
			},
			{
				Keyspace: "cdb_resolute",
				Tables: []ShardedTableStatus{{
					Table: "aliases", Status: state.Task.Pending,
					Shards: []ShardProgressData{{Shard: "-", Status: state.Task.Pending}},
				}},
				Shards: []ShardStatus{{Shard: "-", Emoji: "⏸", Label: "not started", State: state.ApplyOperation.Pending}},
				Cells:  []ShardCell{{Shard: "-", Table: "aliases", Statements: []string{"ALTER TABLE `aliases` ADD COLUMN `region` varchar(32);"}}},
			},
		},
	})

	assert.Contains(t, out, "| `-` | ⏸ not started |",
		"the sibling keyspace's shard rows say they never started")
}

// Between dispatch waves a partially-landed table aggregates to pending; the
// table line states the landed coverage so it never regresses to a bare
// "Queued" after earlier waves finished. An in-flight aggregate, including one
// waiting on its deploy request or reverting, stays suffix-free — its compact
// shard summary already carries the breakdown — and
// the routine wave rollout does not promote the per-shard table.
func TestRenderShardedApplyComment_PartialLandingStatesCoverage(t *testing.T) {
	mixed := func(tableStatus, inFlightStatus string) ShardedApplyData {
		return ShardedApplyData{
			State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
			ApplyID: "apply-x",
			Keyspaces: []ShardedKeyspace{{
				Keyspace: "cdb_resolute_sharded",
				Tables: []ShardedTableStatus{{
					Table: "mutes", Status: tableStatus,
					Shards: []ShardProgressData{
						{Shard: "-40", Status: state.Task.Completed},
						{Shard: "40-80", Status: state.Task.Completed},
						{Shard: "80-c0", Status: inFlightStatus},
						{Shard: "c0-", Status: inFlightStatus},
					},
				}},
				Shards: []ShardStatus{
					{Shard: "-40", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed, Landed: true},
					{Shard: "40-80", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed, Landed: true},
					{Shard: "80-c0", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
					{Shard: "c0-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
				},
				Cells: []ShardCell{mutesCell("-40"), mutesCell("40-80"), mutesCell("80-c0"), mutesCell("c0-")},
			}},
		}
	}

	betweenWaves := RenderShardedApplyComment(mixed(state.Task.Pending, state.Task.Pending))
	assert.Contains(t, betweenWaves, "**`mutes`**: ⏳ Queued — applied on 2 of 4 shards")
	assert.Contains(t, betweenWaves, "**Status**: In Progress · 0 of 1 change applied (done on 2 of 4 shards)",
		"a change counts only once it lands everywhere, so the status line says how far it has got")
	assert.NotContains(t, betweenWaves, "| Shard | Status |",
		"a routine wave rollout does not promote the per-shard table")

	// Waiting on a deploy request and reverting are in flight too, so the
	// shard summary carries the landed coverage there as well.
	for _, status := range []string{state.Task.Running, state.Task.WaitingForDeploy, state.Task.Reverting} {
		inFlight := RenderShardedApplyComment(mixed(status, status))
		assert.NotContainsf(t, inFlight, "applied on",
			"a %s aggregate's shard summary already carries the breakdown", status)
		assert.Containsf(t, inFlight, "- Shards: 4 (", "a %s aggregate lists its shards", status)
	}

	// A shard that reads as its revert window operation while another of its
	// changes is still queued has not landed, so it does not count.
	halfLanded := mixed(state.Task.Pending, state.Task.Pending)
	halfLanded.Keyspaces[0].Shards[1] = ShardStatus{Shard: "40-80", Emoji: "⏪", Label: "revert window", State: state.ApplyOperation.RevertWindow}
	assert.Contains(t, RenderShardedApplyComment(halfLanded), "(done on 1 of 4 shards)",
		"a shard counts as done only once every change it runs has landed")
}

// A table that changes on only some of the keyspace's shards names them above
// its DDL, so the statement never reads as running on every shard.
func TestRenderShardedApplyComment_NamesTheShardsOfAPartialTable(t *testing.T) {
	blocks := ShardCell{Shard: "-40", Table: "blocks", Statements: []string{"ALTER TABLE `blocks` ADD INDEX `created_at`(`created_at`);"}}
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: withTables(oneKeyspace([]ShardStatus{
			{Shard: "-40", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
			{Shard: "80-", Emoji: "⏳", Label: "queued — next in order", State: state.ApplyOperation.Pending},
		}, []ShardCell{mutesCell("-40"), blocks, mutesCell("80-")}), "mutes", "blocks"),
	})

	assert.Contains(t, out, "**`mutes`**: ⏳ Queued\n\n```sql\nALTER TABLE `mutes`", "a table on every shard shows its DDL without a heading")
	assert.Contains(t, out, "**`blocks`**: ⏳ Queued\n\n**shard `-40`**\n```sql\nALTER TABLE `blocks`", "a table on some shards names them")
}

// A table copying across shards reads like a Vitess apply: the progress bar
// aggregated across the shards, the DDL right under it, then the summed rows
// and the per-shard breakdown.
func TestRenderShardedApplyComment_CopyingTableReadsLikeVitess(t *testing.T) {
	keyspaces := oneKeyspace([]ShardStatus{
		{Shard: "-80", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
		{Shard: "80-", Emoji: "🔄", Label: "running table copy", State: state.ApplyOperation.Running},
	}, []ShardCell{mutesCell("-80"), mutesCell("80-")})
	keyspaces[0].Tables = []ShardedTableStatus{{
		Table: "mutes", Status: state.Task.Running,
		RowsCopied: 500, RowsTotal: 1000, ETASeconds: 60, ShardsReporting: 2,
		Shards: []ShardProgressData{
			{Shard: "-80", Status: state.Task.Running, PercentComplete: 40},
			{Shard: "80-", Status: state.Task.Running, PercentComplete: 60},
		},
	}}

	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x", Keyspaces: keyspaces,
	})

	bar := strings.Index(out, "**`mutes`**: 🟦")
	ddl := strings.Index(out, "```sql\nALTER TABLE `mutes`\n    ADD INDEX")
	rows := strings.Index(out, "- Rows: 500 / 1,000")
	shards := strings.Index(out, "- Shards:")
	require.NotEqual(t, -1, bar, "the aggregated progress bar renders:\n%s", out)
	assert.Contains(t, out, "50.00%", "the bar aggregates both shards' rows")
	assert.Less(t, bar, ddl, "the DDL follows the progress bar")
	assert.Less(t, ddl, rows, "the rows line follows the DDL")
	assert.Less(t, rows, shards, "the per-shard breakdown comes last")
}

// The sharded comment formats each statement set once, however many passes it
// takes to fit the comment, and hands later passes the same blocks.
func TestShardedDDLFormatterFormatsEachStatementSetOnce(t *testing.T) {
	formatter := newShardedDDLFormatter("apply-x")
	statements := []string{"ALTER TABLE `mutes` ADD COLUMN `note` varchar(255);"}

	first := formatter.format("mutes", statements)
	require.Len(t, first, 1)
	assert.Contains(t, first[0], "ALTER TABLE `mutes`")
	assert.Contains(t, first[0], "`note`")

	second := formatter.format("mutes", statements)
	require.Len(t, second, 1)
	assert.Same(t, &first[0], &second[0], "a later pass reuses the blocks already formatted")
	assert.Len(t, formatter.blocks, 1)

	other := formatter.format("blocks", []string{"ALTER TABLE `blocks` ADD INDEX `created_at`(`created_at`);"})
	require.Len(t, other, 1)
	assert.Contains(t, other[0], "ALTER TABLE `blocks`")
	assert.Len(t, formatter.blocks, 2)
}

// An index replaced by building the new definition, dropping the old index and
// renaming the new one is one change of its table. The drop and the rename
// name only indexes, so the formatter groups them by the table they were
// planned for and renders all three steps in one block.
func TestShardedDDLFormatterKeepsAnIndexReplacementInOneBlock(t *testing.T) {
	formatter := &shardedDDLFormatter{dialect: schema.DialectPostgres, blocks: make(map[string][]string)}
	statements := []string{
		"CREATE UNIQUE INDEX CONCURRENTLY events_uq_new ON public.events (id) INCLUDE (kind)",
		"DROP INDEX CONCURRENTLY public.events_uq",
		"ALTER INDEX public.events_uq_new RENAME TO events_uq",
	}

	blocks := formatter.format("events", statements)
	require.Len(t, blocks, 1, "the build, drop and rename are one change: %q", blocks)
	build := strings.Index(blocks[0], "events_uq_new\n    ON public.events")
	drop := strings.Index(blocks[0], "DROP INDEX CONCURRENTLY public.events_uq")
	rename := strings.Index(blocks[0], "RENAME TO events_uq")
	require.NotEqual(t, -1, build, blocks[0])
	assert.Less(t, build, drop, "the drop follows the build")
	assert.Less(t, drop, rename, "the rename follows the drop")
}

// A table with one shard waiting for cutover, one checksumming, and one still
// copying reads as its progress across all three, not as the phase of its most
// pressing shard: the bar holds short of complete and the shard list says
// where each shard stands.
func TestRenderShardedApplyComment_MixedShardPhasesKeepTheBar(t *testing.T) {
	out := RenderShardedApplyComment(ShardedApplyData{
		State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
		ApplyID: "apply-x",
		Keyspaces: []ShardedKeyspace{{
			Keyspace: "cdb_resolute_sharded",
			Tables: []ShardedTableStatus{{
				Table: "mutes", Status: state.Task.Checksumming, RowsCopied: 2500, RowsTotal: 3000, ShardsReporting: 3,
				Shards: []ShardProgressData{
					{Shard: "-40", Status: state.Task.WaitingForCutover, PercentComplete: 100, RowsCopied: 1000, RowsTotal: 1000},
					{Shard: "40-80", Status: state.Task.Checksumming, PercentComplete: 100, RowsCopied: 1000, RowsTotal: 1000, ChecksumRowsChecked: 250, ChecksumRowsTotal: 1000},
					{Shard: "80-", Status: state.Task.Running, PercentComplete: 50, RowsCopied: 500, RowsTotal: 1000},
				},
			}},
		}},
	})

	assert.Contains(t, out, "**`mutes`**: "+ui.ProgressBarRowCopy(83)+" 83%\n", "%s", out)
	assert.NotContains(t, out, shardedTableStatusPhrase(state.Task.Checksumming))
	assert.Contains(t, out, "  - ● `-40`: waiting for cutover\n  - ◉ `40-80`: checksumming 25.00% · 250 / 1,000 rows verified\n  - ◉ `80-`: 50.00% · 500 / 1,000 rows\n", "%s", out)
}

// A table's bar spans every shard it runs on, as a rollout's bar spans its
// targets: rows copied on the shards that reported count by their rows, and a
// shard that is queued or has not attached yet counts as nothing. One shard
// cutting over beside one copying halfway reads 75%, and one verified shard
// of four reads 25%, never the reporting shard's own figure.
func TestRenderShardedApplyComment_PhaseBarSpansEveryShard(t *testing.T) {
	render := func(table ShardedTableStatus) string {
		return RenderShardedApplyComment(ShardedApplyData{
			State: state.Apply.Running, Environment: "staging", Database: "shop", ApplyID: "apply-x",
			Keyspaces: []ShardedKeyspace{{Keyspace: "shop_001", Tables: []ShardedTableStatus{table}}},
		})
	}

	out := render(ShardedTableStatus{
		Table: "orders", Status: state.Task.CuttingOver, RowsCopied: 1500, RowsTotal: 2000, ShardsReporting: 2,
		Shards: []ShardProgressData{
			{Shard: "-80", Status: state.Task.CuttingOver, PercentComplete: 100, RowsCopied: 1000, RowsTotal: 1000},
			{Shard: "80-", Status: state.Task.Running, PercentComplete: 50, RowsCopied: 500, RowsTotal: 1000},
		},
	})
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(75)+" 75%\n", "%s", out)

	out = render(ShardedTableStatus{
		Table: "orders", Status: state.Task.Checksumming, RowsCopied: 1000, RowsTotal: 1000, ShardsReporting: 1, PlannedShards: 4,
		Shards: []ShardProgressData{
			{Shard: "-40", Status: state.Task.Checksumming, PercentComplete: 100, RowsCopied: 1000, RowsTotal: 1000, ChecksumRowsChecked: 250, ChecksumRowsTotal: 1000},
			{Shard: "40-80", Status: state.Task.Pending},
		},
	})
	assert.Contains(t, out, "**`orders`**: "+ui.ProgressBarRowCopy(25)+" 25%\n", "%s", out)
	assert.Contains(t, out, "- Rows: 1,000 / 1,000 across 1 of 4 shards\n", "%s", out)
}

// A sharded apply across two keyspaces deferred its cutover. Shard -80 of
// the second keyspace failed, so SchemaBot stopped the first keyspace's
// shard at the cutover. The first failure names the shard that failed, not
// the stopped shard listed before it, and the note under it explains the
// stopped shard.
func TestRenderShardedApplySummary_FirstFailureSkipsShardsStoppedAtCutover(t *testing.T) {
	got := RenderShardedApplySummaryComment(ShardedApplyData{
		State: state.Apply.Failed, Environment: "production", Database: "shop",
		Keyspaces: []ShardedKeyspace{
			{Keyspace: "shop_a", Shards: []ShardStatus{
				{Shard: "-", Emoji: "⏹️", Label: "stopped at cutover — copy saved after shop_b/-80 failed", State: state.ApplyOperation.Failed, StoppedAtCutover: true, EndedBy: "shop_b/-80"},
			}},
			{Keyspace: "shop_b", Shards: []ShardStatus{
				{Shard: "-80", Emoji: "❌", Label: "failed", State: state.ApplyOperation.Failed, Error: "duplicate key name"},
			}},
		},
	})

	assert.Contains(t, got, "**First failure:** shard <code>-80</code> — duplicate key name")
	assert.NotContains(t, got, "**First failure:** shard <code>-</code>")
	assert.Contains(t, got, "> ⏹️ 1 shard stopped at the cutover because <code>shop_b/-80</code> failed. Its copy is saved, so applying again resumes it.")
}

// A running table whose change copies no rows, such as a CREATE TABLE, reads
// as applying rather than as a row copy, and its shard list says the same.
func TestRenderShardedApplyComment_ChangeThatCopiesNoRowsReadsAsApplying(t *testing.T) {
	data := func(copiesNoRows bool) ShardedApplyData {
		return ShardedApplyData{
			State: state.Apply.Running, Environment: "staging", Database: "cdb_resolute",
			ApplyID: "apply-x",
			Keyspaces: []ShardedKeyspace{{
				Keyspace: "cdb_resolute_sharded",
				Tables: []ShardedTableStatus{{
					Table: "mutes", Status: state.Task.Running, CopiesNoRows: copiesNoRows,
					Shards: []ShardProgressData{
						{Shard: "-80", Status: state.Task.Completed},
						{Shard: "80-", Status: state.Task.Running},
					},
				}},
				Shards: []ShardStatus{
					{Shard: "-80", Emoji: "✅", Label: "completed", State: state.ApplyOperation.Completed},
					{Shard: "80-", Emoji: "🔄", Label: "applying", State: state.ApplyOperation.Running},
				},
				Cells: []ShardCell{mutesCell("-80"), mutesCell("80-")},
			}},
		}
	}

	create := RenderShardedApplyComment(data(true))
	assert.Contains(t, create, "**`mutes`**: 🔄 Applying\n")
	assert.NotContains(t, create, "Row copy in progress")
	assert.Contains(t, create, "**Shards**: 1 completed, 1 applying")

	alter := RenderShardedApplyComment(data(false))
	assert.Contains(t, alter, "**`mutes`**: 🔄 Row copy in progress\n")
}

// An apply across two unsharded keyspaces renders the sharded comment when it
// carries a VSchema change, but it has no ranged shard to count, so a retrying
// apply keeps its own status word, as the CLI reads it.
func TestShardedStatusLine_FullRangeKeyspacesKeepRetrying(t *testing.T) {
	data := ShardedApplyData{
		State: state.Apply.FailedRetryable, Environment: "staging", Database: "shop", ApplyID: "apply-a1b2c3d4e5f6",
		Keyspaces: []ShardedKeyspace{
			{Keyspace: "shop", Shards: []ShardStatus{{Shard: state.FullKeyRangeShard, State: state.ApplyOperation.FailedRetryable, Presentation: presentation.StateRetrying}},
				Tables: []ShardedTableStatus{{Table: "orders", Status: state.Task.FailedRetryable}}},
			{Keyspace: "shop_lookup", Shards: []ShardStatus{{Shard: state.FullKeyRangeShard, State: state.ApplyOperation.Running, Presentation: presentation.StateRunningCopy}},
				Tables: []ShardedTableStatus{{Table: "orders_lookup", Status: state.Task.Running}}},
		},
	}
	out := RenderShardedApplyComment(data)
	assert.Contains(t, out, "**Status**: Retrying · ")
	assert.NotContains(t, out, "waiting to retry")
}
