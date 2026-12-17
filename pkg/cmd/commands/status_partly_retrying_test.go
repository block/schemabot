package commands

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// partlyRetryingProgress is a sharded apply on two shards of shop_sharded:
// -80 waits to retry a timeout while 80- still copies.
func partlyRetryingProgress(applyID string) *apitypes.ProgressResponse {
	op := func(shard, opState string) *apitypes.ProgressOperationResponse {
		return &apitypes.ProgressOperationResponse{
			Deployment: "data-plane", OperationKey: "shop_sharded/" + shard + "/mutes",
			OperationKind: storage.ApplyOperationKindWork, State: opState,
		}
	}
	retrying := op("-80", state.ApplyOperation.FailedRetryable)
	retrying.ErrorMessage = "lock wait timeout exceeded"
	return &apitypes.ProgressResponse{
		ApplyID: applyID, Database: "shop", DatabaseType: storage.DatabaseTypeMySQL,
		Environment: "production", State: state.Apply.FailedRetryable, Sharded: true,
		Operations: []*apitypes.ProgressOperationResponse{retrying, op("80-", state.ApplyOperation.Running)},
		Tables: []*apitypes.TableProgressResponse{{
			TableName: "mutes", Keyspace: "shop_sharded", Deployment: "data-plane", ChangeType: "alter",
			DDL: "ALTER TABLE `mutes` ADD COLUMN `note` text", Status: state.Task.Running, PlannedShards: 2,
			Shards: []*apitypes.ShardProgressResponse{
				{Shard: "-80", Status: state.Task.Failed},
				{Shard: "80-", Status: state.Task.Running, RowsCopied: 400, RowsTotal: 1000},
			},
		}},
	}
}

const partlyRetryingApplyID = "apply-a1b2c3d4e5f6"

// partlyRetryingApply is the status row of the retrying apply.
func partlyRetryingApply() *apitypes.ActiveApplyResponse {
	return &apitypes.ActiveApplyResponse{
		ApplyID: partlyRetryingApplyID, Database: "shop", Environment: "production", Engine: "spirit",
		State: state.Apply.FailedRetryable, UpdatedAt: "2026-12-10T08:00:00Z",
	}
}

// partlyRetryingServer lists one retrying apply and serves its progress, or a
// server error for its progress when progressFails is set.
func partlyRetryingServer(t *testing.T, progressFails bool) *httptest.Server {
	t.Helper()
	return statusServer(t, progressFails, func(*http.Request) apitypes.StatusResponse {
		return apitypes.StatusResponse{
			ActiveCount: 1, State: state.Apply.FailedRetryable,
			Applies: []*apitypes.ActiveApplyResponse{partlyRetryingApply()},
		}
	})
}

// statusServer answers /api/status with listFor and serves the retrying
// apply's progress, or a server error for it when progressFails is set.
func statusServer(t *testing.T, progressFails bool, listFor func(*http.Request) apitypes.StatusResponse) *httptest.Server {
	t.Helper()
	t.Setenv("SCHEMABOT_TOKEN", "fictional-status-test")
	mux := http.NewServeMux()
	mux.HandleFunc("/api/status", func(w http.ResponseWriter, r *http.Request) {
		require.NoError(t, json.NewEncoder(w).Encode(listFor(r)))
	})
	mux.HandleFunc("/api/progress/apply/"+partlyRetryingApplyID, func(w http.ResponseWriter, r *http.Request) {
		if progressFails {
			http.Error(w, "progress unavailable", http.StatusInternalServerError)
			return
		}
		require.NoError(t, json.NewEncoder(w).Encode(partlyRetryingProgress(partlyRetryingApplyID)))
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

// A sharded apply with one shard waiting to retry while another still copies
// reads as running in the status list, as its progress view reads it, though
// its stored state stays retrying.
func TestStatusListReadsAPartlyRetryingApplyAsRunning(t *testing.T) {
	server := partlyRetryingServer(t, false)
	cmd := &StatusCmd{State: state.Apply.FailedRetryable}
	var runErr error
	output := captureOutput(t, func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) })
	require.NoError(t, runErr)
	assert.Contains(t, output, "Running · 1 shard waiting to retry")
}

// When the apply's progress cannot be read, the row keeps its stored state
// rather than guessing, and the list still renders.
func TestStatusListKeepsTheStoredStateWhenProgressFails(t *testing.T) {
	server := partlyRetryingServer(t, true)
	cmd := &StatusCmd{State: state.Apply.FailedRetryable}
	var runErr error
	output := captureOutput(t, func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) })
	require.NoError(t, runErr)
	assert.Contains(t, output, state.Label(state.Apply.FailedRetryable))
	assert.NotContains(t, output, "waiting to retry")
}

// The default view lists the retrying apply in its active section, and reads
// it as running there too.
func TestDefaultStatusViewReadsAPartlyRetryingApplyAsRunning(t *testing.T) {
	server := statusServer(t, false, func(r *http.Request) apitypes.StatusResponse {
		isActive := r.URL.Query().Get("active") == "true"
		if !isActive {
			return apitypes.StatusResponse{Active: &isActive}
		}
		return apitypes.StatusResponse{
			Active: &isActive, ActiveCount: 1,
			Applies: []*apitypes.ActiveApplyResponse{partlyRetryingApply()},
		}
	})
	cmd := &StatusCmd{}
	var runErr error
	output := captureOutput(t, func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) })
	require.NoError(t, runErr)
	assert.Contains(t, output, "Running · 1 shard waiting to retry")
}

// A server that predates the finished-only filter lists every apply for the
// default view, and the retrying apply in that list reads as running too.
func TestDefaultStatusViewOnAnOlderServerReadsAPartlyRetryingApplyAsRunning(t *testing.T) {
	server := partlyRetryingServer(t, false)
	cmd := &StatusCmd{}
	var runErr error
	output := captureOutput(t, func() { runErr = cmd.Run(&Globals{Endpoint: server.URL}) })
	require.NoError(t, runErr)
	assert.Contains(t, output, "Running · 1 shard waiting to retry")
}
