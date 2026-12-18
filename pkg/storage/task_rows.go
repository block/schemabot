package storage

import (
	"time"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/state"
)

// NewPlanTask is the pending task row for one of plan's changes, the one
// mapping every apply path uses. The caller sets the apply's environment,
// engine and options, and assigns the plan change ordinal once it holds every
// task of the apply.
// Documented in docs/storage-schema.md (What the `tasks.shard` column holds);
// update it in the same change.
func NewPlanTask(plan *Plan, change TableChange, shard string, now time.Time) *Task {
	return &Task{
		TaskIdentifier: engine.NewTaskID(),
		PlanID:         plan.ID,
		Database:       plan.Database,
		DatabaseType:   plan.DatabaseType,
		Repository:     plan.Repository,
		PullRequest:    plan.PullRequest,
		State:          state.Task.Pending,
		Namespace:      change.Namespace,
		TableName:      change.Table,
		Shard:          shard,
		DDL:            change.DDL,
		DDLAction:      change.Operation,
		ExecutionMode:  change.ExecutionMode,
		ModeReason:     change.ModeReason,
		EstimatedBytes: change.TaskEstimatedBytes(shard),
		EstimatedRows:  change.TaskEstimatedRows(shard),
		CreatedAt:      now,
		UpdatedAt:      now,
	}
}

// ShardTask is the per-shard row for one shard of t's table. It carries t's
// apply, operation, plan, target and statement; the caller sets the shard's
// state and progress. The store assigns the row's identifier from its key.
func (t *Task) ShardTask(shard string, now time.Time) *Task {
	return &Task{
		ApplyID:           t.ApplyID,
		ApplyOperationID:  t.ApplyOperationID,
		PlanID:            t.PlanID,
		Database:          t.Database,
		DatabaseType:      t.DatabaseType,
		Engine:            t.Engine,
		Repository:        t.Repository,
		PullRequest:       t.PullRequest,
		Environment:       t.Environment,
		Namespace:         t.Namespace,
		TableName:         t.TableName,
		Shard:             shard,
		DDL:               t.DDL,
		DDLAction:         t.DDLAction,
		PlanChangeOrdinal: t.PlanChangeOrdinal,
		ExecutionMode:     t.ExecutionMode,
		ModeReason:        t.ModeReason,
		CreatedAt:         now,
		UpdatedAt:         now,
	}
}
