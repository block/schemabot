package tern

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A release hands the engine the statements the apply began and did not
// finish, since only those can have left debris on a table. A build halted
// mid-way is a started task in failed_retryable. A step that never started
// ran nothing, so its statement is not handed over, and neither is one that
// completed.
func TestCancelledArtifactTablesNamesTheStatementsTheApplyStartedWithoutFinishing(t *testing.T) {
	apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-7", Database: "shop"}
	startedAt := time.Now()
	task := func(table, ddl, taskState string, started *time.Time) *storage.Task {
		return &storage.Task{ApplyID: apply.ID, Namespace: "public", TableName: table, DDL: ddl, State: taskState, StartedAt: started}
	}
	tasks := []*storage.Task{
		task("orders", "CREATE INDEX CONCURRENTLY orders_note_idx ON public.orders (note)", state.Task.FailedRetryable, &startedAt),
		task("items", "CREATE INDEX CONCURRENTLY items_sku_idx ON public.items (sku)", state.Task.Pending, nil),
		task("users", "CREATE INDEX CONCURRENTLY users_name_idx ON public.users (name)", state.Task.Completed, &startedAt),
		task("users", "CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)", state.Task.Running, &startedAt),
	}
	c := &LocalClient{config: LocalConfig{Database: "shop", Type: storage.DatabaseTypePostgres}, logger: slog.Default()}

	byNamespace := c.cancelledArtifactTables(apply, tasks)
	require.Contains(t, byNamespace, "public")

	assert.Equal(t, map[string][]string{
		"orders": {"CREATE INDEX CONCURRENTLY orders_note_idx ON public.orders (note)"},
		"users":  {"CREATE INDEX CONCURRENTLY users_email_idx ON public.users (email)"},
	}, byNamespace["public"].startedStatements)
}
