//go:build integration

package tern

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// A remote apply goes to failed_retryable when the control plane loses its
// progress polls for a few seconds, even though the data plane keeps copying.
// A driver then claims it again and polls the data plane, which reports the
// copy still running. The first poll must bring the stored apply back to
// running, so operators see the copy running rather than retrying for as long
// as it lasts, and the leased row stops looking claimable to another driver.
func TestGRPCClient_ReclaimedRetryableApplyShowsRunningAfterOnePoll(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test in short mode")
	}

	_, dsn := setupMySQLContainer(t)
	setupStorageSchema(t, dsn)
	cleanupTasks(t, dsn)
	cleanupTestTables(t, dsn)

	ctx := t.Context()
	stor := createStorage(t, dsn)
	defer utils.CloseAndLog(stor)
	localClient := newControlRequestClient(t, dsn, stor)
	apply := dispatchQueuedApplyWithOptions(t, stor, localClient, nil)
	parkRemoteApplyForRetry(t, dsn, apply.ID, "remote-reclaimed-1")

	claimed, err := stor.Applies().ClaimApplyByID(ctx, apply.ID, "driver-reclaim")
	require.NoError(t, err)
	require.NotNil(t, claimed, "a fresh failed_retryable apply must be claimable")
	require.Equal(t, state.Apply.FailedRetryable, claimed.State, "the claim hands the driver the apply as it was before the claim")

	server := &capturingTernServer{
		progressState:    ternv1.State_STATE_RUNNING,
		progressStateSet: true,
		progressTables: []*ternv1.TableProgress{{
			Namespace:       "testdb",
			TableName:       "users",
			Status:          state.Task.Running,
			RowsCopied:      400,
			RowsTotal:       1000,
			PercentComplete: 40,
		}},
	}
	client, cleanup := testCapturingGRPCClient(t, server)
	defer cleanup()
	client.storage = stor

	driveCtx, stopDrive := context.WithCancel(storage.WithApplyLease(ctx, claimed.Lease()))
	driveDone := make(chan error, 1)
	go func() { driveDone <- client.ResumeApply(driveCtx, claimed) }()
	defer func() {
		stopDrive()
		select {
		case err := <-driveDone:
			t.Logf("the drive stopped after its context was cancelled: %v", err)
		case <-time.After(observerPollDeadline):
			t.Error("the drive did not stop after its context was cancelled")
		}
	}()

	// The second progress call starts only after the first poll's result was
	// written, so reading the row then shows what one poll left behind.
	require.Eventually(t, func() bool {
		server.mu.Lock()
		defer server.mu.Unlock()
		return server.progressCalls >= 2
	}, observerPollDeadline, 10*time.Millisecond, "the drive must keep polling the running remote apply")

	stored, err := stor.Applies().Get(ctx, apply.ID)
	require.NoError(t, err)
	require.NotNil(t, stored)
	assert.Equal(t, state.Apply.Running, stored.State, "the data plane reports the copy running")
	assert.NotEqual(t, "Retrying", state.Label(stored.State), "operators must not see a running copy as retrying")
	assert.Equal(t, claimed.LeaseToken, stored.LeaseToken, "the driver that claimed the apply still holds it")
}

// parkRemoteApplyForRetry moves a queued apply to failed_retryable as a remote
// apply the data plane already accepted, as the control plane leaves it after
// its progress polls fail.
func parkRemoteApplyForRetry(t *testing.T, dsn string, applyID int64, remoteApplyID string) {
	t.Helper()
	db, err := sql.Open("block-mysql", dsn)
	require.NoError(t, err, "open database to park the apply for retry")
	defer utils.CloseAndLog(db)
	_, err = db.ExecContext(t.Context(), `
		UPDATE applies
		SET state = ?, external_id = ?, engine = ?, attempt = 0,
		    started_at = NOW(), updated_at = NOW(),
		    lease_owner = '', lease_token = '', lease_acquired_at = NULL,
		    error_message = 'remote progress polls failed'
		WHERE id = ?
	`, state.Apply.FailedRetryable, remoteApplyID, storage.EngineSpirit, applyID)
	require.NoError(t, err, "park the apply for retry")
}
