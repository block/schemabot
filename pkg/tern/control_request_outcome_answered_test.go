package tern

import (
	"bytes"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
)

// An answered send clears its operation's lost-answer stamp only on the row
// it was sent for. A row re-armed for a newer command, or one that no longer
// exists, is left alone, and the log says the stamp was cleared only when it
// was.
func TestClearOutcomeUnknownReportsAClearOnlyWhenItWrote(t *testing.T) {
	const operationID = int64(1)
	tests := []struct {
		name        string
		change      func(row *storage.ApplyControlRequest, controls *testControlRequestStore)
		wantCleared bool
	}{
		{name: "row unchanged", change: func(*storage.ApplyControlRequest, *testControlRequestStore) {}, wantCleared: true},
		{name: "row re-armed", change: func(row *storage.ApplyControlRequest, _ *testControlRequestStore) { row.Revision++ }},
		{name: "row gone", change: func(_ *storage.ApplyControlRequest, controls *testControlRequestStore) { controls.requests = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			apply := &storage.Apply{ID: 7, ApplyIdentifier: "apply-1"}
			row := &storage.ApplyControlRequest{ID: 5, Revision: 3, ApplyID: apply.ID, Operation: storage.ControlOperationCutover, Status: storage.ControlRequestPending}
			metadata, err := row.WithCutoverOutcomeUnknownSince(operationID, time.Now().Add(-time.Minute))
			require.NoError(t, err)
			row.Metadata = metadata
			controls := &testControlRequestStore{requests: []*storage.ApplyControlRequest{row}}
			loaded := cloneTestControlRequest(row)
			tt.change(row, controls)

			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			require.NoError(t, clearOutcomeUnknown(t.Context(), &mockStorage{controlRequests: controls}, apply, loaded, operationID, logger))

			since, err := row.CutoverOutcomeUnknownSince(operationID)
			require.NoError(t, err)
			assert.Equal(t, tt.wantCleared, since.IsZero(), "the stamp is cleared only on the row the send was for")
			if tt.wantCleared {
				assert.Contains(t, logs.String(), "is cleared")
			} else {
				assert.NotContains(t, logs.String(), "is cleared", "the log does not claim a clear the row never got")
			}
		})
	}
}
