package pendingdrops

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A settle that does not name one move, or names no mode, is rejected before
// it touches the server.
func TestSettleRejectsAnIncompleteRequest(t *testing.T) {
	complete := SettleRequest{SourceSchema: "shop", SourceTable: "orders", DropID: "drop-1", Mode: SettleFinal}
	for name, tc := range map[string]struct {
		edit func(*SettleRequest)
		want string
	}{
		"no source schema": {func(r *SettleRequest) { r.SourceSchema = "" }, "source schema is required"},
		"no source table":  {func(r *SettleRequest) { r.SourceTable = "" }, "source table is required"},
		"no drop ID":       {func(r *SettleRequest) { r.DropID = "" }, "drop identifier is required"},
		"no mode":          {func(r *SettleRequest) { r.Mode = 0 }, "mode unknown(0) is not resume or final"},
	} {
		t.Run(name, func(t *testing.T) {
			req := complete
			tc.edit(&req)
			_, err := Settle(t.Context(), nil, slog.Default(), req)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}
