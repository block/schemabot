package pendingdrops

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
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

// Only a deployment whose cleanup drops lets a drop reach the server. A
// deployment that keeps copies is refused as such whether or not it reports a
// retention.
func TestDropRefusesAPolicyThatKeepsCopies(t *testing.T) {
	for _, tc := range []struct {
		cleanup CleanupMode
		want    error
	}{
		{CleanupOff, ErrCleanupOff},
		{CleanupDryRun, ErrCleanupDryRun},
		{CleanupUnreported, ErrCleanupOff},
	} {
		for _, retention := range []time.Duration{time.Hour, 0} {
			req := DropRequest{SourceSchema: "shop", Table: "20260101000000000_users", DropID: "drop-id", Retention: retention, Cleanup: tc.cleanup}
			_, err := Drop(t.Context(), nil, slog.Default(), req)
			var refused *RefusedError
			require.ErrorAs(t, err, &refused, "cleanup %d, retention %s", tc.cleanup, retention)
			require.ErrorIs(t, err, tc.want)
		}
	}
}

// A refusal names the copy it refuses where the copy is: a PostgreSQL copy in
// its own quarantine schema, and a MySQL copy in the pending drops database.
func TestRefusedErrorNamesTheCopyWhereItIs(t *testing.T) {
	postgres := &RefusedError{
		Copy:   Copy{Schema: "_pending_drops_20261215090000000_orders", Table: "orders", SourceSchema: "public", SourceTable: "orders"},
		Reason: ErrMoveFenced,
	}
	assert.Equal(t, "_pending_drops_20261215090000000_orders.orders, copy of public.orders: "+ErrMoveFenced.Error(), postgres.Error())

	mysql := &RefusedError{
		Copy:   Copy{Table: "20261215090000000_orders", SourceSchema: "shop", SourceTable: "orders"},
		Reason: ErrRecordChanged,
	}
	assert.Equal(t, Database+".20261215090000000_orders, copy of shop.orders: "+ErrRecordChanged.Error(), mysql.Error())
}
