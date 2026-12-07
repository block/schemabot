package tern

import (
	"testing"
	"time"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/stretchr/testify/assert"
)

// failedPostgresTask is a failed task for a table in one PostgreSQL schema.
func failedPostgresTask(namespace, table, taskState, errMsg string) *storage.Task {
	return &storage.Task{
		DatabaseType: storage.DatabaseTypePostgres,
		Namespace:    namespace,
		TableName:    table,
		State:        taskState,
		ErrorMessage: errMsg,
	}
}

// A PostgreSQL apply adds a check constraint to a table named dup in both the
// public and bulk schemas, and only bulk.dup holds a breaking row. The apply's
// failure reason names bulk.dup, so the operator knows which table to fix,
// whether the failure is permanent or waits for a retry.
func TestAdoptSequentialOutcomeNamesTheFailedTablesSchema(t *testing.T) {
	const taskError = `existing rows in "bulk"."dup" break check constraint "dup_w_ck"`
	now := time.Now()

	failed := &storage.Apply{}
	adoptSequentialOutcome(failed, failedPostgresTask("bulk", "dup", state.Task.Failed, taskError), false, now)
	assert.Equal(t, state.Apply.Failed, failed.State)
	assert.Equal(t, `table bulk.dup failed: `+taskError, failed.ErrorMessage)

	retrying := &storage.Apply{}
	adoptSequentialOutcome(retrying, failedPostgresTask("public", "dup", state.Task.FailedRetryable, taskError), false, now)
	assert.Equal(t, state.Apply.FailedRetryable, retrying.State)
	assert.Equal(t, `table public.dup failed: `+taskError, retrying.ErrorMessage)
}

// A MySQL apply's tables share the target's one database, so its failure
// reason keeps the bare table name.
func TestAdoptSequentialOutcomeKeepsTheBareTableNameForMySQL(t *testing.T) {
	task := &storage.Task{
		DatabaseType: storage.DatabaseTypeMySQL,
		Namespace:    "shop",
		TableName:    "orders",
		State:        state.Task.Failed,
		ErrorMessage: "lock wait timeout",
	}
	apply := &storage.Apply{}
	adoptSequentialOutcome(apply, task, false, time.Now())
	assert.Equal(t, "table orders failed: lock wait timeout", apply.ErrorMessage)
}

// The reason promoted from stored task rows names the failed task's schema
// when two schemas hold a table of the same name.
func TestFirstFailedTaskErrorNamesTheFailedTablesSchema(t *testing.T) {
	const taskError = `existing rows in "bulk"."dup" break check constraint "dup_w_ck"`
	tasks := []*storage.Task{
		failedPostgresTask("public", "dup", state.Task.Completed, ""),
		failedPostgresTask("bulk", "dup", state.Task.Failed, taskError),
	}
	assert.Equal(t, `table bulk.dup failed: `+taskError, firstFailedTaskError(tasks))
}

// A start refused over a failed task names the task's table the same way the
// failure itself did.
func TestStartRefusedMessageNamesTheFailedTablesSchema(t *testing.T) {
	task := failedPostgresTask("bulk", "dup", state.Task.Failed, "check constraint violated")
	assert.Contains(t, startRefusedForFailedTaskMessage(task), "start refused: table bulk.dup failed before the apply was stopped (")
}
