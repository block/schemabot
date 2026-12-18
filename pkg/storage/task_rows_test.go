package storage

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/state"
)

func TestNewPlanTask(t *testing.T) {
	now := time.Now()
	bytes, rows := int64(23_400_000_000), int64(48_200_000)
	plan := &Plan{ID: 7, Database: "testdb", DatabaseType: DatabaseTypeMySQL, Repository: "octo/app", PullRequest: 12}
	change := TableChange{Namespace: "testdb", Table: "orders", DDL: "ALTER TABLE `orders` ADD INDEX `idx_created_at` (`created_at`)", Operation: "alter",
		ExecutionMode: "blocked", ModeReason: "requires privileges unavailable to the engine", EstimatedBytes: &bytes, EstimatedRows: &rows}

	got := NewPlanTask(plan, change, "", now)
	assert.True(t, strings.HasPrefix(got.TaskIdentifier, "task-"), got.TaskIdentifier)
	assert.Equal(t, &Task{TaskIdentifier: got.TaskIdentifier, PlanID: 7, Database: "testdb", DatabaseType: DatabaseTypeMySQL,
		Repository: "octo/app", PullRequest: 12, State: state.Task.Pending, Namespace: "testdb", TableName: "orders",
		DDL: change.DDL, DDLAction: "alter", ExecutionMode: "blocked", ModeReason: change.ModeReason,
		EstimatedBytes: &bytes, EstimatedRows: &rows, CreatedAt: now, UpdatedAt: now}, got)
}

func TestShardTask(t *testing.T) {
	now := time.Now()
	opID := int64(3)
	parent := &Task{ID: 9, TaskIdentifier: "task-orders", ApplyID: 2, ApplyOperationID: &opID, PlanID: 7, Database: "testdb", DatabaseType: DatabaseTypeVitess,
		Engine: EnginePlanetScale, Repository: "octo/app", PullRequest: 12, Environment: "production", Namespace: "resolute", TableName: "orders",
		DDL: "ALTER TABLE `orders` ADD COLUMN `note` text", DDLAction: "alter", PlanChangeOrdinal: 4, ExecutionMode: "direct", ModeReason: "fits the bound",
		State: state.Task.Running, RowsCopied: 500, Options: []byte(`{}`)}

	assert.Equal(t, &Task{ApplyID: 2, ApplyOperationID: &opID, PlanID: 7, Database: "testdb", DatabaseType: DatabaseTypeVitess,
		Engine: EnginePlanetScale, Repository: "octo/app", PullRequest: 12, Environment: "production", Namespace: "resolute", TableName: "orders",
		Shard: "-80", DDL: parent.DDL, DDLAction: "alter", PlanChangeOrdinal: 4, ExecutionMode: "direct", ModeReason: "fits the bound",
		CreatedAt: now, UpdatedAt: now}, parent.ShardTask("-80", now))
}
