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
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
)

// pendingDropDroppingClient answers DropPendingDrop with a fixed response or
// error and counts the calls.
type pendingDropDroppingClient struct {
	Client
	resp  *ternv1.DropPendingDropResponse
	err   error
	calls int
}

func (c *pendingDropDroppingClient) DropPendingDrop(context.Context, *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	c.calls++
	return c.resp, c.err
}

// droppingTestClient is a client whose engine implements the quarantine, with
// the pending drops policy metadata names.
func droppingTestClient(metadata map[string]string) (*LocalClient, *quarantineEngine) {
	eng := &quarantineEngine{}
	client := newResolveTestClient("examplesql", "examplesql://shop", nil)
	client.config.Metadata = metadata
	client.customEngine = eng
	return client, eng
}

var dropRequest = &ternv1.DropPendingDropRequest{
	Database: "shop", Environment: "staging", Target: "shop-eu", Table: "20261203140509_shop_refunds", DropId: "drop-3e9b0c7d21a4f586",
}

// A deployment drops a copy only under its own policy: it reaps the target, it
// is not in dry-run mode, and it knows its retention. The retention it passes
// to the engine is its own, never one the caller sent.
func TestLocalClientDropPendingDropAppliesItsOwnPolicy(t *testing.T) {
	t.Run("a deployment that reaps the target drops with its own retention", func(t *testing.T) {
		client, eng := droppingTestClient(map[string]string{
			PendingDropsCleanupMetadataKey:   PendingDropsCleanupDrops,
			PendingDropsRetentionMetadataKey: "168h",
		})
		resp, err := client.DropPendingDrop(t.Context(), dropRequest)
		require.NoError(t, err)
		assert.Equal(t, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_UNSPECIFIED, resp.GetRefusal())
		assert.Equal(t, "20261203140509_shop_refunds", resp.GetDropped().GetTable())
		require.NotNil(t, eng.dropped)
		assert.Equal(t, 168*time.Hour, eng.dropped.Retention)
		assert.Equal(t, "drop-3e9b0c7d21a4f586", eng.dropped.DropID)
		assert.Equal(t, "shop", eng.dropped.Database)
		assert.Equal(t, "staging", eng.dropped.Environment)
		assert.Equal(t, "examplesql://shop", eng.dropped.Credentials.DSN)
	})

	refused := []struct {
		name     string
		metadata map[string]string
		want     ternv1.DropPendingDropRefusal
	}{
		{"a dry run keeps the copy", map[string]string{
			PendingDropsCleanupMetadataKey: PendingDropsCleanupDryRun, PendingDropsRetentionMetadataKey: "168h",
		}, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_DRY_RUN},
		{"a deployment that does not reap the target", map[string]string{
			PendingDropsCleanupMetadataKey: PendingDropsCleanupOff, PendingDropsRetentionMetadataKey: "168h",
		}, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_OFF},
		{"a deployment that does not report its cleanup", map[string]string{
			PendingDropsRetentionMetadataKey: "168h",
		}, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_OFF},
		{"a deployment with no valid retention", map[string]string{
			PendingDropsCleanupMetadataKey: PendingDropsCleanupDrops, PendingDropsRetentionMetadataKey: "a week",
		}, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_OFF},
	}
	for _, tc := range refused {
		t.Run(tc.name, func(t *testing.T) {
			client, eng := droppingTestClient(tc.metadata)
			resp, err := client.DropPendingDrop(t.Context(), dropRequest)
			require.NoError(t, err)
			assert.Equal(t, tc.want, resp.GetRefusal())
			assert.Nil(t, eng.dropped, "the engine is never asked")
		})
	}

	t.Run("the engine's refusal is the RPC's", func(t *testing.T) {
		client, eng := droppingTestClient(map[string]string{
			PendingDropsCleanupMetadataKey: PendingDropsCleanupDrops, PendingDropsRetentionMetadataKey: "168h",
		})
		eng.dropErr = fmt.Errorf("drop %s: %w", dropRequest.Table, engine.ErrPendingDropNotExpired)
		resp, err := client.DropPendingDrop(t.Context(), dropRequest)
		require.NoError(t, err)
		assert.Equal(t, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NOT_EXPIRED, resp.GetRefusal())
	})

	t.Run("an engine without a quarantine", func(t *testing.T) {
		client := newResolveTestClient(storage.DatabaseTypeVitess, "", nil)
		_, err := client.DropPendingDrop(t.Context(), dropRequest)
		require.ErrorIs(t, err, ErrPendingDropsUnsupported)
	})
}

// cleanupCounts swaps in a manual meter provider for the test and returns a
// function that reads the pending drops cleanup counters, keyed by name and,
// for the error counter, by name and reason.
func cleanupCounts(t *testing.T) func() map[string]int64 {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(provider)
	t.Cleanup(func() {
		otel.SetMeterProvider(previous)
		require.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context())))
	})
	return func() map[string]int64 {
		var rm metricdata.ResourceMetrics
		require.NoError(t, reader.Collect(t.Context(), &rm))
		counts := map[string]int64{}
		for _, sm := range rm.ScopeMetrics {
			for _, m := range sm.Metrics {
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					continue
				}
				for _, dp := range sum.DataPoints {
					key := m.Name
					if reason, ok := dp.Attributes.Value(attribute.Key("reason")); ok {
						key += "/" + reason.AsString()
					}
					counts[key] += dp.Value
				}
			}
		}
		return counts
	}
}

// The deployment that runs a drop counts its outcome, so a dashboard shows
// what was dropped, what a held lock put off, and what failed on whichever
// process executes against the target.
func TestLocalClientDropPendingDropCountsItsOutcome(t *testing.T) {
	for name, tc := range map[string]struct {
		dropErr    error
		recordKept bool
		wantErr    bool
		want       map[string]int64
	}{
		"dropped": {want: map[string]int64{
			"schemabot.pending_drops.cleanup_dropped_total": 1,
		}},
		"dropped with its log record kept": {recordKept: true, want: map[string]int64{
			"schemabot.pending_drops.cleanup_dropped_total":          1,
			"schemabot.pending_drops.cleanup_errors_total/log_error": 1,
		}},
		"the cleanup lock is held": {dropErr: fmt.Errorf("drop %s: %w", dropRequest.Table, engine.ErrPendingDropCleanupRunning), want: map[string]int64{
			"schemabot.pending_drops.cleanup_lock_skipped_total": 1,
		}},
		"the drop fails": {dropErr: errors.New("cannot drop a table a foreign key references"), wantErr: true, want: map[string]int64{
			"schemabot.pending_drops.cleanup_errors_total/drop_error": 1,
		}},
	} {
		t.Run(name, func(t *testing.T) {
			counts := cleanupCounts(t)
			client, eng := droppingTestClient(map[string]string{
				PendingDropsCleanupMetadataKey: PendingDropsCleanupDrops, PendingDropsRetentionMetadataKey: "168h",
			})
			eng.dropErr = tc.dropErr
			eng.recordKept = tc.recordKept
			_, err := client.DropPendingDrop(t.Context(), dropRequest)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			assert.Equal(t, tc.want, counts())
		})
	}
}

// A control plane drops a copy on a data plane over gRPC. A refusal arrives as
// part of the answer, and the control plane can tell a data plane that
// predates the RPC from one whose target has no quarantine. A failed drop is
// not retried within the call; the next sweep asks again.
func TestGRPCClientDropPendingDrop(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)

	t.Run("a refusal passes through", func(t *testing.T) {
		answering := &pendingDropDroppingClient{resp: &ternv1.DropPendingDropResponse{Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NOT_EXPIRED}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.DropPendingDrop(t.Context(), dropRequest)
		require.NoError(t, err)
		assert.Equal(t, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NOT_EXPIRED, resp.GetRefusal())
	})
	t.Run("a target with no quarantine", func(t *testing.T) {
		client := newRetryTestClient(t, NewServer(&pendingDropDroppingClient{err: ErrPendingDropsUnsupported}, logger))
		_, err := client.DropPendingDrop(t.Context(), dropRequest)
		require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		assert.NotErrorIs(t, err, ErrPendingDropDropUnimplemented)
	})
	t.Run("a data plane that predates the RPC", func(t *testing.T) {
		client := newRetryTestClient(t, &ternv1.UnimplementedTernServer{})
		_, err := client.DropPendingDrop(t.Context(), dropRequest)
		require.ErrorIs(t, err, ErrPendingDropDropUnimplemented)
		assert.NotErrorIs(t, err, ErrPendingDropsUnsupported)
	})
	t.Run("a failed drop is asked once", func(t *testing.T) {
		answering := &pendingDropDroppingClient{err: errors.New("drop timed out")}
		client := newRetryTestClient(t, NewServer(answering, logger))
		_, err := client.DropPendingDrop(t.Context(), dropRequest)
		require.ErrorContains(t, err, "drop timed out")
		assert.Equal(t, 1, answering.calls)
	})
}

// Every refusal the engine makes is reported as a refusal, and the two the
// engine never makes come from the deployment's own policy.
func TestDropRefusalOfCoversEveryEngineRefusal(t *testing.T) {
	for _, mapped := range dropRefusals {
		refusal, ok := dropRefusalOf(fmt.Errorf("drop: %w", mapped.err))
		assert.True(t, ok, "%v", mapped.err)
		assert.Equal(t, mapped.refusal, refusal)
	}
	policy := 2 // CLEANUP_OFF and CLEANUP_DRY_RUN
	assert.Len(t, dropRefusals, len(ternv1.DropPendingDropRefusal_name)-1-policy, "every refusal value but UNSPECIFIED and the policy refusals has an error")
	_, ok := dropRefusalOf(errors.New("connection reset"))
	assert.False(t, ok)
}
