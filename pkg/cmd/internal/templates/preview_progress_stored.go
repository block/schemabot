package templates

import (
	"time"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// StoredRollout is a rollout as storage holds it: the apply, its operations,
// and the tasks their drivers last saved. A rollout's progress is served from
// these rows to the CLI and read from them by the PR comment.
type StoredRollout struct {
	Apply      *storage.Apply
	Operations []*storage.ApplyOperation
	Tasks      []*storage.Task
}

// LargeCopyRollout is `shop` adding a column to `orders` on two targets, each
// copy tens of billions of rows and tens of terabytes, as their drivers last
// saved it. The table's ETA is the slower target's, over a week.
func LargeCopyRollout() StoredRollout {
	startedAt := previewTime.Add(-3 * 24 * time.Hour)
	apply := &storage.Apply{
		ID: 75, ApplyIdentifier: "apply-example-75", Database: "shop", DatabaseType: storage.DatabaseTypeMySQL,
		Environment: "production", Engine: storage.EngineSpirit, State: state.Apply.Running, StartedAt: &startedAt,
	}
	const ddl = "ALTER TABLE `orders` ADD COLUMN `gift_message` varchar(255) DEFAULT NULL"
	target := func(id int64, name string) *storage.ApplyOperation {
		return &storage.ApplyOperation{
			ID: id, ApplyID: apply.ID, Deployment: "prod", Target: name, OperationKey: name,
			OperationKind: storage.ApplyOperationKindWork, State: state.ApplyOperation.Running,
			CutoverPolicy: storage.CutoverPolicyParallel, OnFailure: storage.OnFailureContinue, StartedAt: &startedAt,
		}
	}
	copying := func(op *storage.ApplyOperation, copied, total, bytes int64, eta time.Duration) *storage.Task {
		return &storage.Task{
			ApplyID: apply.ID, ApplyOperationID: &op.ID, TaskIdentifier: "task-" + op.Target, Database: "shop", Namespace: "shop",
			DatabaseType: storage.DatabaseTypeMySQL, Engine: storage.EngineSpirit, Environment: "production",
			TableName: "orders", DDLAction: "alter", DDL: ddl, State: state.Task.Running, StartedAt: &startedAt,
			RowsCopied: copied, RowsTotal: total, ProgressPercent: int(copied * 100 / total),
			EstimatedBytes: &bytes, EstimatedRows: &total, ETASeconds: int(eta / time.Second),
		}
	}
	first, second := target(751, "shop-001"), target(752, "shop-002")
	return StoredRollout{
		Apply:      apply,
		Operations: []*storage.ApplyOperation{first, second},
		Tasks: []*storage.Task{
			copying(first, 1_250_000_000, 30_000_000_000, 55_000_000_000_000, 9*24*time.Hour),
			copying(second, 750_000_000, 30_000_000_000, 55_000_000_000_000, 6*24*time.Hour),
		},
	}
}

// StoredRolloutProgressData is the CLI's progress of a stored rollout: the
// rows the API serves for it, read the way the CLI reads a progress response.
func StoredRolloutProgressData(rollout StoredRollout) ProgressData {
	operations, operationByID := api.ProgressOperationsFromRows(rollout.Operations)
	resp := &apitypes.ProgressResponse{
		State: rollout.Apply.State, Engine: rollout.Apply.Engine, ApplyID: rollout.Apply.ApplyIdentifier,
		Database: rollout.Apply.Database, DatabaseType: rollout.Apply.DatabaseType, Environment: rollout.Apply.Environment,
		Operations: operations,
	}
	if rollout.Apply.StartedAt != nil {
		resp.StartedAt = rollout.Apply.StartedAt.Format(time.RFC3339)
	}
	for _, task := range rollout.Tasks {
		resp.Tables = append(resp.Tables, api.StoredTableProgress(task, operationByID))
	}
	return ParseProgressResponse(resp)
}

// previewCLIMultiTargetRolloutLargeCopy is LargeCopyRollout as the CLI shows
// it, from the rows the API serves.
func previewCLIMultiTargetRolloutLargeCopy() {
	WriteProgress(StoredRolloutProgressData(LargeCopyRollout()))
}
