//go:build integration

package tern

import (
	"database/sql"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// storedTimeline writes an apply's timeline entries to real storage.
type storedTimeline struct {
	t       *testing.T
	stor    storage.Storage
	db      *sql.DB
	applyID int64
}

// recordDaysAgo appends a state change attributed to operationID to the
// apply's timeline, dated daysAgo days before the database clock's now.
func (s storedTimeline) recordDaysAgo(operationID int64, oldState, newState string, daysAgo int) {
	t := s.t
	t.Helper()
	entry := &storage.ApplyLog{
		ApplyID:          s.applyID,
		ApplyOperationID: &operationID,
		Level:            storage.LogLevelInfo,
		EventType:        storage.LogEventStateTransition,
		Source:           storage.LogSourceSchemaBot,
		Message:          "State changed to " + newState,
		OldState:         oldState,
		NewState:         newState,
	}
	require.NoError(t, s.stor.ApplyLogs().Append(t.Context(), entry))
	_, err := s.db.ExecContext(t.Context(), "UPDATE apply_logs SET created_at = created_at - INTERVAL ? DAY WHERE id = ?", daysAgo, entry.ID)
	require.NoError(t, err)
}

// A rollout apply runs two operations that each deferred their cutover. The
// first has waited 15 days, through a server restart 5 days ago. The second
// moved on 1 day ago. A new drive claim of the first operation reads from the
// stored timeline that its wait began 15 days ago, and the second operation's
// change does not end that wait, because the claim reads only the entries of
// its own operation and those about the whole apply.
func TestLocalClient_StoredManualWaitStartSpansDriveClaims(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	_, dsn := setupMySQLContainer(t)
	setupStorageSchema(t, dsn)
	cleanupTasks(t, dsn)

	stor := createStorage(t, dsn)
	defer utils.CloseAndLog(stor)
	db, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err)
	defer utils.CloseAndLog(db)
	require.NoError(t, db.PingContext(t.Context()))

	apply := createObserverTestApplyWithOperations(t, stor, state.Apply.WaitingForCutover, nil, 2)
	ops, err := stor.ApplyOperations().ListByApply(t.Context(), apply.ID)
	require.NoError(t, err)
	require.Len(t, ops, 2)
	waiting, sibling := ops[0].ID, ops[1].ID

	wait := state.Task.WaitingForCutover
	timeline := storedTimeline{t: t, stor: stor, db: db, applyID: apply.ID}
	timeline.recordDaysAgo(waiting, state.Task.Running, wait, 15)
	timeline.recordDaysAgo(waiting, wait, state.Task.Recovering, 5)
	timeline.recordDaysAgo(waiting, "", wait, 5)
	timeline.recordDaysAgo(sibling, wait, state.Task.CuttingOver, 1)

	client := &LocalClient{storage: stor}
	ctx := storage.WithOperationLease(t.Context(), storage.OperationLease{ApplyID: apply.ID, OperationID: waiting, Owner: "test", Token: "token"})

	start, err := client.storedManualWaitStart(ctx, apply, wait)
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now().Add(-15*24*time.Hour), start, time.Minute,
		"the wait began when the operation first reached its cutover")
}
