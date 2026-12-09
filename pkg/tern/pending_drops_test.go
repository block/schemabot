package tern

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/pendingdrops"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
)

// pendingDropsAnsweringClient answers ListPendingDrops with a fixed response
// or error.
type pendingDropsAnsweringClient struct {
	Client
	resp *ternv1.ListPendingDropsResponse
	err  error
}

func (c *pendingDropsAnsweringClient) ListPendingDrops(context.Context, *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	return c.resp, c.err
}

// A control plane lists a data plane's quarantined tables over gRPC. It can
// tell a data plane that predates the RPC, which an upgrade fixes, from one
// whose target has no quarantine, which no upgrade changes.
func TestGRPCClientListPendingDrops(t *testing.T) {
	req := &ternv1.ListPendingDropsRequest{Database: "shop", Type: storage.DatabaseTypeMySQL, Environment: "staging", Target: "shop-eu"}
	logger := slog.New(slog.DiscardHandler)

	t.Run("a list passes through", func(t *testing.T) {
		want := &ternv1.ListPendingDropsResponse{
			QuarantineEnabled: true,
			RetentionSeconds:  int64((7 * 24 * time.Hour).Seconds()),
			Cleanup:           ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS,
			Copies: []*ternv1.PendingDropCopy{{
				Table: "20261208143022123_users", QuarantinedAt: "2026-12-08T14:30:22.123Z",
				SourceSchema: "shop", SourceTable: "users", ApplyIdentifier: "apply_abc", Rows: 12, Bytes: 16384,
			}},
		}
		client := newRetryTestClient(t, NewServer(&pendingDropsAnsweringClient{resp: want}, logger))
		resp, err := client.ListPendingDrops(t.Context(), req)
		require.NoError(t, err)
		assert.True(t, resp.GetQuarantineEnabled())
		assert.Equal(t, want.GetRetentionSeconds(), resp.GetRetentionSeconds())
		assert.Equal(t, ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS, resp.GetCleanup())
		require.Len(t, resp.GetCopies(), 1)
		assert.Equal(t, "20261208143022123_users", resp.GetCopies()[0].GetTable())
		assert.Equal(t, "users", resp.GetCopies()[0].GetSourceTable())
		assert.Equal(t, "apply_abc", resp.GetCopies()[0].GetApplyIdentifier())
	})
	t.Run("a target with no quarantine", func(t *testing.T) {
		client := newRetryTestClient(t, NewServer(&pendingDropsAnsweringClient{err: ErrPendingDropsUnsupported}, logger))
		_, err := client.ListPendingDrops(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		assert.NotErrorIs(t, err, ErrPendingDropsUnimplemented)
		assert.ErrorContains(t, err, "database shop target shop-eu")
	})
	t.Run("a data plane whose client cannot list", func(t *testing.T) {
		client := newRetryTestClient(t, NewServer(&resolveIncapableClient{}, logger))
		_, err := client.ListPendingDrops(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropsUnsupported)
	})
	t.Run("a data plane that predates the RPC", func(t *testing.T) {
		client := newRetryTestClient(t, &ternv1.UnimplementedTernServer{})
		_, err := client.ListPendingDrops(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropsUnimplemented)
		assert.NotErrorIs(t, err, ErrPendingDropsUnsupported)
	})
	t.Run("a list that fails", func(t *testing.T) {
		client := newRetryTestClient(t, NewServer(&pendingDropsAnsweringClient{err: errors.New("read _pending_drops.schemabot_quarantine_log: access denied")}, logger))
		_, err := client.ListPendingDrops(t.Context(), req)
		require.ErrorContains(t, err, "access denied")
		assert.NotErrorIs(t, err, ErrPendingDropsUnsupported)
		assert.NotErrorIs(t, err, ErrPendingDropsUnimplemented)
	})
}

// The quarantine is built for MySQL, so a local client of any other type
// refuses to list one rather than open its target.
func TestLocalClientListPendingDropsRefusesOtherTypes(t *testing.T) {
	for _, databaseType := range []string{storage.DatabaseTypeVitess, storage.DatabaseTypePostgres} {
		t.Run(databaseType, func(t *testing.T) {
			client := newResolveTestClient(databaseType, "unused", nil)
			_, err := client.ListPendingDrops(t.Context(), &ternv1.ListPendingDropsRequest{Database: "shop"})
			require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		})
	}
}

// A local client reports the retention the server's config gives it, and lists
// copies without an expiry when its metadata carries none or an invalid one.
func TestLocalClientPendingDropsRetention(t *testing.T) {
	for name, tc := range map[string]struct {
		metadata map[string]string
		want     time.Duration
	}{
		"configured": {metadata: map[string]string{PendingDropsRetentionMetadataKey: "72h0m0s"}, want: 72 * time.Hour},
		"absent":     {metadata: map[string]string{}, want: 0},
		"invalid":    {metadata: map[string]string{PendingDropsRetentionMetadataKey: "soon"}, want: 0},
		"negative":   {metadata: map[string]string{PendingDropsRetentionMetadataKey: "-1h"}, want: 0},
	} {
		t.Run(name, func(t *testing.T) {
			client := newResolveTestClient(storage.DatabaseTypeMySQL, "unused", nil)
			client.config.Metadata = tc.metadata
			assert.Equal(t, tc.want, client.pendingDropsRetention())
		})
	}
}

// A local client reports what its deployment's cleaner does with expired
// copies, and reports nothing when its metadata carries no known value.
func TestLocalClientPendingDropsCleanup(t *testing.T) {
	for name, tc := range map[string]struct {
		metadata map[string]string
		want     ternv1.PendingDropsCleanup
	}{
		"drops":   {metadata: map[string]string{PendingDropsCleanupMetadataKey: PendingDropsCleanupDrops}, want: ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS},
		"dry run": {metadata: map[string]string{PendingDropsCleanupMetadataKey: PendingDropsCleanupDryRun}, want: ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DRY_RUN},
		"off":     {metadata: map[string]string{PendingDropsCleanupMetadataKey: PendingDropsCleanupOff}, want: ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_OFF},
		"absent":  {metadata: map[string]string{}, want: ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_UNSPECIFIED},
		"unknown": {metadata: map[string]string{PendingDropsCleanupMetadataKey: "sometimes"}, want: ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_UNSPECIFIED},
	} {
		t.Run(name, func(t *testing.T) {
			client := newResolveTestClient(storage.DatabaseTypeMySQL, "unused", nil)
			client.config.Metadata = tc.metadata
			assert.Equal(t, tc.want, client.pendingDropsCleanup())
		})
	}
}

// A copy's time travels as RFC 3339 UTC, and a copy without one travels
// without it, so the control plane never invents an expiry.
func TestPendingDropCopyProto(t *testing.T) {
	at := time.Date(2026, 12, 8, 14, 30, 22, 123_000_000, time.FixedZone("PHT", 8*3600))
	got := pendingDropCopyProto(pendingdrops.Copy{Table: "20261208063022123_users", QuarantinedAt: at, SourceSchema: "shop", SourceTable: "users", ApplyIdentifier: "apply_abc", DropID: "drop-3e9b0c7d21a4f586", Rows: 3, Bytes: 4096})
	assert.Equal(t, "2026-12-08T06:30:22.123Z", got.GetQuarantinedAt())
	assert.Equal(t, "drop-3e9b0c7d21a4f586", got.GetDropId())
	assert.Equal(t, int64(4096), got.GetBytes())
	assert.Empty(t, pendingDropCopyProto(pendingdrops.Copy{Table: "hand_made"}).GetQuarantinedAt())
}

// The reason travels over the RPC so the control plane can tell a dropped
// table from a cancelled change's leftovers. A reason this build does not
// know is never reported as a drop.
func TestPendingDropReasonProto(t *testing.T) {
	assert.Equal(t, ternv1.PendingDropReason_PENDING_DROP_REASON_DROP, pendingDropReasonProto(pendingdrops.ReasonDrop))
	assert.Equal(t, ternv1.PendingDropReason_PENDING_DROP_REASON_CANCEL, pendingDropReasonProto(pendingdrops.ReasonCancel))
	assert.Equal(t, ternv1.PendingDropReason_PENDING_DROP_REASON_UNSPECIFIED, pendingDropReasonProto(""))
	assert.Equal(t, ternv1.PendingDropReason_PENDING_DROP_REASON_UNSPECIFIED, pendingDropReasonProto("expired"))
}
