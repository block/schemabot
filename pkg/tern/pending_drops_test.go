package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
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

// The PlanetScale and PostgreSQL engines have no quarantine, so a local client
// of either type refuses to list one rather than open its target.
func TestLocalClientListPendingDropsRefusesEnginesWithoutAQuarantine(t *testing.T) {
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
	got := pendingDropCopyProto(engine.PendingDrop{Table: "20261208063022123_users", QuarantinedAt: at, SourceSchema: "shop", SourceTable: "users", ApplyIdentifier: "apply_abc", DropID: "drop-3e9b0c7d21a4f586", Rows: 3, Bytes: 4096})
	assert.Equal(t, "2026-12-08T06:30:22.123Z", got.GetQuarantinedAt())
	assert.Equal(t, "drop-3e9b0c7d21a4f586", got.GetDropId())
	assert.Equal(t, int64(4096), got.GetBytes())
	assert.Empty(t, pendingDropCopyProto(engine.PendingDrop{Table: "hand_made"}).GetQuarantinedAt())
}

// The reason travels over the RPC so the control plane can tell a dropped
// table from a cancelled change's leftovers. A reason this build does not
// know is never reported as a drop.
func TestPendingDropReasonProto(t *testing.T) {
	assert.Equal(t, ternv1.PendingDropReason_PENDING_DROP_REASON_DROP, pendingDropReasonProto(engine.PendingDropReasonDrop))
	assert.Equal(t, ternv1.PendingDropReason_PENDING_DROP_REASON_CANCEL, pendingDropReasonProto(engine.PendingDropReasonCancel))
	assert.Equal(t, ternv1.PendingDropReason_PENDING_DROP_REASON_UNSPECIFIED, pendingDropReasonProto(""))
	assert.Equal(t, ternv1.PendingDropReason_PENDING_DROP_REASON_UNSPECIFIED, pendingDropReasonProto("expired"))
}

// quarantineEngine is an engine of a type SchemaBot does not build in that
// implements the quarantine.
type quarantineEngine struct {
	engine.Engine
	creds    *engine.Credentials
	restored *engine.RestorePendingDropRequest
	dropped  *engine.DropPendingDropRequest
	dropErr  error
	// recordKept makes a drop report that the copy's log record was kept.
	recordKept bool
}

func (e *quarantineEngine) DropPendingDrop(_ context.Context, req *engine.DropPendingDropRequest) (*engine.DropPendingDropResult, error) {
	e.dropped = req
	if e.dropErr != nil {
		return nil, e.dropErr
	}
	return &engine.DropPendingDropResult{Dropped: engine.PendingDrop{Table: req.Table, DropID: req.DropID, SourceSchema: "shop", SourceTable: "refunds"}, RecordKept: e.recordKept}, nil
}

func (e *quarantineEngine) ListPendingDrops(_ context.Context, creds *engine.Credentials) ([]engine.PendingDrop, error) {
	e.creds = creds
	return []engine.PendingDrop{{Table: "20261203140509_shop_refunds", DropID: "drop-3e9b0c7d21a4f586", Reason: engine.PendingDropReasonDrop, SourceSchema: "shop", SourceTable: "refunds", ApplyIdentifier: "apply-abc"}}, nil
}

func (e *quarantineEngine) RestorePendingDrop(_ context.Context, req *engine.RestorePendingDropRequest) (*engine.RestorePendingDropResult, error) {
	e.restored = req
	return nil, fmt.Errorf("restore %s: %w", req.Table, engine.ErrPendingDropSourceTableExists)
}

// Whether a target quarantines drops is its engine's to say, not its database
// type's: an engine of any type that implements the quarantine lists and
// restores through it, and its refusals reach the caller as the RPC's.
func TestLocalClientPendingDropsUseTheEnginesQuarantine(t *testing.T) {
	eng := &quarantineEngine{}
	client := newResolveTestClient("examplesql", "examplesql://shop", nil)
	client.customEngine = eng

	resp, err := client.ListPendingDrops(t.Context(), &ternv1.ListPendingDropsRequest{Database: "shop"})
	require.NoError(t, err)
	require.Len(t, resp.GetCopies(), 1)
	assert.Equal(t, "drop-3e9b0c7d21a4f586", resp.GetCopies()[0].GetDropId())
	assert.Equal(t, ternv1.PendingDropReason_PENDING_DROP_REASON_DROP, resp.GetCopies()[0].GetReason())
	require.NotNil(t, eng.creds)
	assert.Equal(t, "examplesql://shop", eng.creds.DSN)

	restore, err := client.RestorePendingDrop(t.Context(), &ternv1.RestorePendingDropRequest{
		Database: "shop", Environment: "staging", Table: "20261203140509_shop_refunds",
		SourceSchema: "shop", SourceTable: "refunds", ApplyIdentifier: "apply-abc", DropId: "drop-3e9b0c7d21a4f586",
	})
	require.NoError(t, err)
	assert.Equal(t, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS, restore.GetRefusal())
	require.NotNil(t, eng.restored)
	assert.Equal(t, "shop", eng.restored.Database)
	assert.Equal(t, "staging", eng.restored.Environment)
	assert.Equal(t, "drop-3e9b0c7d21a4f586", eng.restored.DropID)
	assert.Equal(t, "examplesql://shop", eng.restored.Credentials.DSN)
}
