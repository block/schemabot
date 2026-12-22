package tern

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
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

// The first release of a cancel hands the engine the statements the apply
// began, so the engine can drop what a halted build left. A retry runs only
// to drop the constraints the first release left, and an index it left is
// not tracked for one, so the retry hands over none.
func TestRetriedReleaseHandsTheEngineNoStartedStatements(t *testing.T) {
	apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-7", Database: "shop"}
	c, _ := newFailureLogTestClient(apply, nil)
	c.config.Type = storage.DatabaseTypePostgres
	started := map[string][]string{"orders": {"CREATE INDEX CONCURRENTLY orders_note_idx ON public.orders (note)"}}
	artifacts := &namespaceArtifacts{tables: []string{"orders"}, startedStatements: started}
	var sent []map[string][]string
	release := func(_ context.Context, _ engine.Engine, req *engine.ReleaseArtifactsRequest) (bool, *engine.ReleaseArtifactsResult, error) {
		sent = append(sent, req.StartedStatements)
		return true, &engine.ReleaseArtifactsResult{}, nil
	}

	first := artifactRelease{outcome: "cancelled", release: release}
	_, _, err := c.releaseNamespaceArtifacts(t.Context(), nil, apply, "public", artifacts, first)
	require.NoError(t, err)
	retry := artifactRelease{outcome: "cancelled", release: release, left: map[string]string{}, settled: map[string]bool{}}
	_, _, err = c.releaseNamespaceArtifacts(t.Context(), nil, apply, "public", artifacts, retry)
	require.NoError(t, err)

	assert.Equal(t, []map[string][]string{started, nil}, sent)
}

// An index the release dropped counts as something it reclaimed, and the
// apply log names it. One it did not drop is named with the engine's reason,
// at warning level, with no statement to run.
func TestRecordReleaseResultNamesTheIndexesItDroppedAndLeft(t *testing.T) {
	apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-7", Database: "shop"}
	c, logs := newFailureLogTestClient(apply, nil)

	reclaimed := c.recordReleaseResult(t.Context(), apply, "public", "cancelled", &engine.ReleaseArtifactsResult{
		RemovedIndexes:   []string{`"public"."orders_note_idx"`},
		RemainingIndexes: []engine.EngineIndex{{Name: `"public"."users_email_idx"`, Reason: "A backend is still building it."}},
	}, nil)

	assert.True(t, reclaimed, "a dropped index is something the release reclaimed")
	require.Len(t, logs.entries, 2)
	assert.Equal(t, storage.LogLevelInfo, logs.entries[0].Level)
	assert.Equal(t, `Removed invalid index "public"."orders_note_idx" after the cancelled schema change. A stopped index build left it, and PostgreSQL maintained it on every write.`, logs.entries[0].Message)
	assert.Equal(t, storage.LogLevelWarn, logs.entries[1].Level)
	assert.Equal(t, `SchemaBot did not drop index "public"."users_email_idx" after the cancelled schema change. A backend is still building it.`, logs.entries[1].Message)
}
