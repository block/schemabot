package client

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
)

// A restore searches the environment and then checks and renames on every
// target before the server answers, which takes longer than an ordinary
// request may. It waits on the operator budget, and an operator who presses
// Ctrl+C stops waiting at once instead of at the budget.
func TestRestorePendingDropWaitsOnTheOperatorBudgetAndStopsWhenCancelled(t *testing.T) {
	assert.Greater(t, operatorHTTPClient.Timeout, httpClient.Timeout, "a restore waits longer than an ordinary request")

	answered := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-answered:
		}
	}))
	t.Cleanup(func() {
		close(answered)
		server.Close()
	})

	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(50*time.Millisecond, cancel)
	started := time.Now()
	_, err := RestorePendingDrop(ctx, server.URL, apitypes.PendingDropRestoreRequest{Environment: "staging", DropID: "drop-3e9b0c7d21a4f586"})

	require.ErrorIs(t, err, context.Canceled)
	assert.Less(t, time.Since(started), 10*time.Second, "a cancelled restore stops waiting")
}
