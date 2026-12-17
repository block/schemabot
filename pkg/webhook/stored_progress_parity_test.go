package webhook

import (
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// The CLI's progress for an apply served from storage and the PR comment's
// progress both read a stored task through the row the progress API serves;
// the comment then converts that row to its own type. A progress fact the driver saved has to reach both
// surfaces with the same value, or the CLI and the PR comment disagree about
// one table (UX-7). Both rows are spelled out here, including the facts the two
// types name differently, and every comment field is either checked or named as
// one a stored task does not carry, so a field added to either row fails this
// test until it is classified.
func TestStoredTaskReachesTheCLIAndThePRCommentAlike(t *testing.T) {
	started := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	bytes, rows := int64(55_000_000), int64(60_000)
	task := &storage.Task{
		TaskIdentifier: "task-orders", State: state.Task.Running, ErrorMessage: "lock wait timeout",
		Namespace: "shop", TableName: "orders", DDL: "ALTER TABLE `orders` ADD COLUMN `note` TEXT", DDLAction: "alter",
		RowsCopied: 2_000, RowsTotal: 60_000, ProgressPercent: 3, ETASeconds: 900,
		EstimatedBytes: &bytes, EstimatedRows: &rows, ChecksumRowsChecked: 10, ChecksumRowsTotal: 20,
		Throttled: true, ThrottleReason: "replica lag", IsInstant: true, ConstraintsRemoved: true, StartedAt: &started,
	}

	assert.Equal(t, apitypes.TableProgressResponse{
		TaskID: "task-orders", Status: state.Task.Running, Keyspace: "shop", TableName: "orders",
		DDL: task.DDL, ChangeType: "alter", RowsCopied: 2_000, RowsTotal: 60_000, PercentComplete: 3, ETASeconds: 900,
		EstimatedBytes: &bytes, EstimatedRows: &rows, ChecksumRowsChecked: 10, ChecksumRowsTotal: 20,
		Throttled: true, ThrottleReason: "replica lag", IsInstant: true, ConstraintsRemoved: true,
		StartedAt: "2026-01-02T03:04:05Z",
	}, *api.StoredTableProgress(task, nil))

	prRows := tableProgressFromTasks("fallback_db", []*storage.Task{task}, nil)
	require.Len(t, prRows, 1)
	assert.Equal(t, templates.TableProgressData{
		TaskID: "task-orders", Status: state.Task.Running, ErrorMessage: "lock wait timeout", Namespace: "shop", TableName: "orders",
		DDL: task.DDL, ChangeType: "alter", RowsCopied: 2_000, RowsTotal: 60_000, PercentComplete: 3, ETASeconds: 900,
		EstimatedBytes: &bytes, EstimatedRows: &rows, ChecksumRowsChecked: 10, ChecksumRowsTotal: 20,
		Throttled: true, ThrottleReason: "replica lag", IsInstant: true, ConstraintsRemoved: true,
		Started: true,
	}, prRows[0])

	// Fields the comment fills from something other than the stored task row:
	// statement splitting, shard tasks, kept copies, and the live engine.
	notFromStoredTask := map[string]bool{
		"ContinuesStep": true, "StatementOmitted": true, "Shards": true, "Quarantine": true,
		"RowsTotalPlanned": true, "PlannedShards": true,
	}
	row := reflect.ValueOf(prRows[0])
	for i := range row.NumField() {
		name := row.Type().Field(i).Name
		if !notFromStoredTask[name] {
			assert.False(t, row.Field(i).IsZero(), "comment field %s is neither checked above nor named as one a stored task does not carry", name)
		}
	}
}
