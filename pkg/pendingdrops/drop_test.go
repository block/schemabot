package pendingdrops

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// A request that does not name one copy, or carries no retention, is an
// error before the drop reaches the server.
func TestDropRejectsAnIncompleteRequest(t *testing.T) {
	full := DropRequest{SourceSchema: "shop", Table: "20260101000000000_users", DropID: "drop-id", Retention: time.Hour, Cleanup: CleanupDrops}
	for _, tc := range []struct {
		name   string
		mutate func(*DropRequest)
		want   string
	}{
		{"no table", func(r *DropRequest) { r.Table = "" }, "quarantine table is required"},
		{"no drop identifier", func(r *DropRequest) { r.DropID = "" }, "drop identifier is required"},
		{"no source schema", func(r *DropRequest) { r.SourceSchema = "" }, "source schema is required"},
		{"no retention", func(r *DropRequest) { r.Retention = 0 }, "a positive retention is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := full
			tc.mutate(&req)
			_, err := Drop(t.Context(), nil, slog.Default(), req)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// Only a deployment whose cleanup drops lets a drop reach the server.
func TestDropRefusesAPolicyThatKeepsCopies(t *testing.T) {
	for _, tc := range []struct {
		cleanup CleanupMode
		want    error
	}{
		{CleanupOff, ErrCleanupOff},
		{CleanupDryRun, ErrCleanupDryRun},
		{CleanupUnreported, ErrCleanupOff},
	} {
		req := DropRequest{SourceSchema: "shop", Table: "20260101000000000_users", DropID: "drop-id", Retention: time.Hour, Cleanup: tc.cleanup}
		_, err := Drop(t.Context(), nil, slog.Default(), req)
		require.ErrorIs(t, err, tc.want)
	}
}
