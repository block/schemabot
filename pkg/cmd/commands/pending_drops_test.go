package commands

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
)

// A restore that left a target holding its copy fails in JSON mode as it does
// in text mode, after printing the response, so a script cannot take a
// partial restore for success.
func TestPendingDropsRestoreFailsAPartialRestoreInJSONMode(t *testing.T) {
	partial := apitypes.PendingDropRestoreResponse{
		Database: "app", Environment: "staging", DropID: "drop-3e9b0c7d21a4f586", Complete: false,
		Targets: []apitypes.PendingDropRestoreTarget{
			{Deployment: "dataplane", Target: "app-shard-017", Outcome: apitypes.PendingDropRestoreNotRestored, Reason: "the target could not be reached"},
		},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/api/pending-drops/restore", r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(partial))
	}))
	t.Cleanup(server.Close)

	cmd := PendingDropsRestoreCmd{DropID: partial.DropID, Environment: "staging", JSON: true}
	var runErr error
	out := captureStdout(func() { runErr = cmd.Run(t.Context(), &Globals{Endpoint: server.URL}) })

	require.ErrorIs(t, runErr, ErrSilent, "the response is the output, so main prints nothing more")
	var printed apitypes.PendingDropRestoreResponse
	require.NoError(t, json.Unmarshal([]byte(out), &printed))
	assert.Equal(t, partial.DropID, printed.DropID)
	assert.False(t, printed.Complete)
}
