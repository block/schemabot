package prdemo

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

const (
	keyspace      = "shop"
	table         = "orders"
	vitessApplyID = "apply-7f3c91a2b8d4"
	// The change the docs' worked example makes: a column on a table sharded
	// on customer_id, so every shard runs its own copy.
	addNoteColumn = "ALTER TABLE `orders` ADD COLUMN `note` varchar(255) DEFAULT NULL"
	// deployRequest is the PlanetScale deploy request the apply drives. The
	// org, database and number are fictional.
	deployRequest = "https://app.planetscale.com/example-org/shop/deploy-requests/118"
)

// recordedShards are the four shards of a keyspace split on customer_id, with
// the row count each one holds. The counts differ so the recording reads as a
// real keyspace rather than an evenly divided one, and they are ordered the
// way Vitess names the ranges.
var recordedShards = []struct {
	name string
	rows int64
}{
	{"-40", 1_742_000},
	{"40-80", 1_905_000},
	{"80-c0", 1_688_000},
	{"c0-", 1_865_000},
}

// shardLead spreads the shards out so they do not advance in lockstep: each
// one runs a little ahead of or behind the table's overall percent, which is
// what a real keyspace looks like mid-copy.
var shardLead = []int{6, -4, 2, -7}

func vitessPlan(locked bool) string {
	data := templates.PlanCommentData{
		Database:     database,
		SchemaName:   database,
		Environment:  staging,
		HeadSHA:      headSHA,
		Repository:   repository,
		RequestedBy:  requestedBy,
		DatabaseType: "vitess",
		Changes:      []templates.KeyspaceChangeData{{Keyspace: keyspace, Statements: []string{addNoteColumn}}},
	}
	if locked {
		lock(&data)
	}
	return templates.RenderPlanComment(data)
}

// rowsTotal is every shard's rows added up: what the table's own progress
// counts, since each shard copies its own slice of it.
func rowsTotal() int64 {
	var total int64
	for _, s := range recordedShards {
		total += s.rows
	}
	return total
}

// clampPercent keeps a shard's spread-out percent inside the bar's range.
func clampPercent(p int) int {
	if p < 0 {
		return 0
	}
	if p > 100 {
		return 100
	}
	return p
}

// copyClock maps a recording frame, 0 to 100, onto the copy's own clock, which
// runs on until the slowest shard is done: at frame 100 every shard has copied
// its rows, so the last copy frame never shows a shard still behind.
func copyClock(frame int) int {
	slowest := 0
	for _, lead := range shardLead {
		slowest = min(slowest, lead)
	}
	return frame * (100 - slowest) / 100
}

// shards is the per-shard breakdown at a frame of the copy, each shard
// carrying its own share of the rows.
func shards(frame int, status string) []templates.ShardProgressData {
	out := make([]templates.ShardProgressData, 0, len(recordedShards))
	for i, s := range recordedShards {
		shardPercent := frame
		shardStatus := status
		if status == state.Task.Running {
			shardPercent = clampPercent(copyClock(frame) + shardLead[i])
			if shardPercent == 100 {
				shardStatus = state.Task.Completed
			}
		}
		out = append(out, templates.ShardProgressData{
			Shard:           s.name,
			Status:          shardStatus,
			PercentComplete: shardPercent,
			RowsCopied:      s.rows * int64(shardPercent) / 100,
			RowsTotal:       s.rows,
		})
	}
	return out
}

// apply is the progress comment for one apply state, with the table's shards
// at frame. The table's rows and percent are its shards' added up, so the
// table reads 100% only once every shard has finished. It carries the deploy
// request link on every state, since that is the operator's entry point into
// PlanetScale's own view of the same change.
func vitessApply(applyState, taskState string, frame int) templates.ApplyStatusCommentData {
	total := rowsTotal()
	perShard := shards(frame, taskState)
	var copied int64
	for _, s := range perShard {
		copied += s.RowsCopied
	}
	percent := int(copied * 100 / total)
	return templates.ApplyStatusCommentData{
		Database:         database,
		Environment:      staging,
		RequestedBy:      requestedBy,
		State:            applyState,
		Engine:           storage.EnginePlanetScale,
		ApplyID:          vitessApplyID,
		StartedAt:        startedAt.Format(time.RFC3339),
		DeployRequestURL: deployRequest,
		Tables: []templates.TableProgressData{{
			Namespace:       keyspace,
			TableName:       table,
			DDL:             addNoteColumn,
			Status:          taskState,
			ChangeType:      "alter",
			Started:         true,
			PercentComplete: percent,
			RowsCopied:      copied,
			RowsTotal:       total,
			PlannedShards:   len(recordedShards),
			Shards:          perShard,
		}},
	}
}

// TestVitessComments renders the comments of a column added to a sharded
// keyspace through a PlanetScale deploy request, from the plan to the summary.
func TestVitessComments(t *testing.T) {
	pinClock(t)
	progress := map[string]string{}
	for p := 0; p <= 100; p += percentStep {
		data := vitessApply(state.Apply.Running, state.Task.Running, p)
		data.Step, data.StepsTotal = 1, 1
		data.Statement = addNoteColumn
		progress[strconv.Itoa(p)] = templates.RenderApplyStatusComment(data)
	}

	// Cutover: every shard has copied its rows and Vitess is swapping them in.
	cutover := vitessApply(state.Apply.CuttingOver, state.Task.CuttingOver, 100)

	// The revert window: the change is live, the original tables are still
	// there, and the comment counts down to when that stops being true.
	revert := vitessApply(state.Apply.RevertWindow, state.Task.RevertWindow, 100)
	revert.RevertExpiresAt = startedAt.Add(36 * time.Minute).Format(time.RFC3339)

	complete := vitessApply(state.Apply.Completed, state.Task.Completed, 100)
	complete.CompletedAt = startedAt.Add(36 * time.Minute).Format(time.RFC3339)

	summary := complete

	plan := vitessPlan(false)
	writeComments(t, "vitess", map[string]any{
		"plan":     plan,
		"apply":    vitessPlan(true),
		"running":  progress,
		"cutover":  templates.RenderApplyStatusComment(cutover),
		"revert":   templates.RenderApplyStatusComment(revert),
		"complete": templates.RenderApplyStatusComment(complete),
		"summary":  templates.RenderApplySummaryComment(summary),
	})

	assert.Contains(t, plan, "`note`")
	assert.Len(t, progress, 100/percentStep+1)
	assert.Contains(t, progress["48"], "80-c0")
	assert.Contains(t, templates.RenderApplyStatusComment(revert), deployRequest)
}
