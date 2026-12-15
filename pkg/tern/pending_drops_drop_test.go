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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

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

// A control plane drops an expired copy on a data plane over gRPC. A refusal
// arrives as part of the answer, and the control plane can tell a data plane
// that predates the RPC from one whose target has no quarantine. A failed drop
// is not retried, because the DROP TABLE may have landed.
func TestGRPCClientDropPendingDrop(t *testing.T) {
	req := &ternv1.DropPendingDropRequest{Database: "shop", Type: storage.DatabaseTypeMySQL, Environment: "staging", Target: "shop-eu",
		SourceNamespace: "shop_eu", Table: "20261208143022123_users", DropId: "drop-3e9b0c7d21a4f586"}
	logger := slog.New(slog.DiscardHandler)

	t.Run("a refusal passes through", func(t *testing.T) {
		answering := &pendingDropDroppingClient{resp: &ternv1.DropPendingDropResponse{
			Refusal:        ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NOT_EXPIRED,
			Copy:           &ternv1.PendingDropCopy{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users"},
			ServerIdentity: "3e9b0c7d-21a4-11ef-a586-0242ac120002",
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.DropPendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NOT_EXPIRED, resp.GetRefusal())
		assert.Equal(t, "shop_eu", resp.GetCopy().GetSourceNamespace())
		assert.Equal(t, "3e9b0c7d-21a4-11ef-a586-0242ac120002", resp.GetServerIdentity())
	})
	t.Run("a retry reports a copy an earlier drop removed", func(t *testing.T) {
		answering := &pendingDropDroppingClient{resp: &ternv1.DropPendingDropResponse{
			Copy:           &ternv1.PendingDropCopy{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users", DropId: "drop-3e9b0c7d21a4f586"},
			AlreadyDropped: true,
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.DropPendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_UNSPECIFIED, resp.GetRefusal())
		assert.True(t, resp.GetAlreadyDropped())
		assert.Equal(t, "20261208143022123_users", resp.GetCopy().GetTable())
	})
	t.Run("a target with no quarantine", func(t *testing.T) {
		client := newRetryTestClient(t, NewServer(&pendingDropDroppingClient{err: ErrPendingDropsUnsupported}, logger))
		_, err := client.DropPendingDrop(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		assert.NotErrorIs(t, err, ErrPendingDropDropUnimplemented)
	})
	t.Run("a request that names no copy is the caller's to fix", func(t *testing.T) {
		answering := &pendingDropDroppingClient{err: fmt.Errorf("%w: drop_id is required for table 20261208143022123_users", ErrInvalidPendingDropDropRequest)}
		client := newRetryTestClient(t, NewServer(answering, logger))
		_, err := client.DropPendingDrop(t.Context(), req)
		require.ErrorIs(t, err, ErrInvalidPendingDropDropRequest)
		assert.Equal(t, codes.InvalidArgument, status.Code(err))
		assert.ErrorContains(t, err, "drop_id is required")
		assert.NotContains(t, err.Error(), "see data plane logs")
	})
	t.Run("a data plane that predates the RPC", func(t *testing.T) {
		client := newRetryTestClient(t, &ternv1.UnimplementedTernServer{})
		_, err := client.DropPendingDrop(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropDropUnimplemented)
		assert.NotErrorIs(t, err, ErrPendingDropsUnsupported)
	})
	t.Run("a failed drop is asked once and names no infrastructure", func(t *testing.T) {
		answering := &pendingDropDroppingClient{err: errors.New("drop on 10.0.4.17:3306 timed out: Error 1045: Access denied for user 'tern'")}
		client := newRetryTestClient(t, NewServer(answering, logger))
		_, err := client.DropPendingDrop(t.Context(), req)
		require.ErrorContains(t, err, "drop pending drop failed; see data plane logs")
		assert.NotContains(t, err.Error(), "10.0.4.17")
		assert.NotContains(t, err.Error(), "Access denied")
		assert.Equal(t, 1, answering.calls)
	})
}

// Every refusal the target makes is reported as a refusal with the copy it is
// about, so a driver can tell a copy to retry later from one to stop on.
func TestDropRefusalOfCoversEveryRefusal(t *testing.T) {
	about := engine.PendingDrop{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users", DropID: "drop-3e9b0c7d21a4f586"}
	for _, mapped := range dropRefusals {
		refusal, copied, ok := dropRefusalOf(fmt.Errorf("drop: %w", &engine.PendingDropRefusedError{Copy: about, Reason: mapped.err}))
		assert.True(t, ok, "%v", mapped.err)
		assert.Equal(t, mapped.refusal, refusal)
		assert.Equal(t, "shop_eu", copied.GetSourceNamespace(), "%v", mapped.err)
	}
	// NO_RETENTION is decided before the engine is asked, so no engine error
	// maps to it.
	assert.Len(t, dropRefusals, len(ternv1.DropPendingDropRefusal_name)-2, "every refusal value but UNSPECIFIED and NO_RETENTION has an error")

	_, copied, ok := dropRefusalOf(&engine.PendingDropRefusedError{Reason: engine.ErrPendingDropCleanupOff})
	assert.True(t, ok)
	assert.Nil(t, copied, "a refusal about the deployment names no copy")
	_, _, ok = dropRefusalOf(errors.New("connection reset"))
	assert.False(t, ok)
	_, _, ok = dropRefusalOf(nil)
	assert.False(t, ok)
}

// A local client whose engine has no quarantine refuses to drop rather than
// open its target.
func TestLocalClientDropPendingDropRefusesEnginesWithoutAQuarantine(t *testing.T) {
	for _, databaseType := range []string{storage.DatabaseTypeVitess, storage.DatabaseTypePostgres} {
		t.Run(databaseType, func(t *testing.T) {
			client := newResolveTestClient(databaseType, "unused", nil)
			_, err := client.DropPendingDrop(t.Context(), &ternv1.DropPendingDropRequest{Database: "shop", SourceNamespace: "shop_eu", Table: "20261203140509123_refunds", DropId: "drop-3e9b0c7d21a4f586"})
			require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		})
	}
}

// A drop runs under the policy of the deployment that executes against the
// target, as its own metadata reports it, so a control plane can never drop
// a copy sooner than that deployment keeps it.
func TestLocalClientDropsUnderItsOwnPolicy(t *testing.T) {
	req := &ternv1.DropPendingDropRequest{Database: "shop", Environment: "staging", SourceNamespace: "shop_eu", QuarantineNamespace: "quarantine",
		Table: "20261203140509123_refunds", DropId: "drop-3e9b0c7d21a4f586"}
	newClient := func(metadata map[string]string) (*LocalClient, *quarantineEngine) {
		eng := &quarantineEngine{}
		client := newResolveTestClient("examplesql", "examplesql://shop", nil)
		client.customEngine = eng
		client.config.Metadata = metadata
		return client, eng
	}

	t.Run("the deployment's retention and cleanup reach the engine", func(t *testing.T) {
		client, eng := newClient(map[string]string{
			PendingDropsRetentionMetadataKey: "72h0m0s",
			PendingDropsExpiryMetadataKey:    PendingDropsCleanupDrops,
		})
		resp, err := client.DropPendingDrop(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, eng.dropped)
		assert.Equal(t, 72*time.Hour, eng.dropped.Retention)
		assert.Equal(t, engine.PendingDropsCleanupDrops, eng.dropped.Cleanup)
		assert.Equal(t, "shop", eng.dropped.Database)
		assert.Equal(t, "shop_eu", eng.dropped.SourceNamespace)
		assert.Equal(t, "quarantine", eng.dropped.QuarantineNamespace)
		assert.Equal(t, "20261203140509123_refunds", eng.dropped.Table)
		assert.Equal(t, "drop-3e9b0c7d21a4f586", eng.dropped.DropID)
		assert.Equal(t, "server-1", resp.GetServerIdentity())
		assert.Equal(t, "refunds", resp.GetCopy().GetSourceTable())
		assert.Equal(t, int64(72*60*60), resp.GetRetentionSeconds(), "the answer says when this deployment drops a copy")
	})
	t.Run("the server the caller expects reaches the engine", func(t *testing.T) {
		client, eng := newClient(map[string]string{
			PendingDropsRetentionMetadataKey: "72h0m0s",
			PendingDropsExpiryMetadataKey:    PendingDropsCleanupDrops,
		})
		pinned := proto.Clone(req).(*ternv1.DropPendingDropRequest)
		pinned.ExpectedServerIdentity = "server-1"
		_, err := client.DropPendingDrop(t.Context(), pinned)
		require.NoError(t, err)
		require.NotNil(t, eng.dropped)
		assert.Equal(t, "server-1", eng.dropped.ExpectedServerIdentity)
	})
	t.Run("a request that names no copy never reaches the engine", func(t *testing.T) {
		for name, mutate := range map[string]func(*ternv1.DropPendingDropRequest){
			"no table":            func(r *ternv1.DropPendingDropRequest) { r.Table = "" },
			"no source namespace": func(r *ternv1.DropPendingDropRequest) { r.SourceNamespace = "" },
			"no drop id":          func(r *ternv1.DropPendingDropRequest) { r.DropId = "" },
		} {
			client, eng := newClient(map[string]string{
				PendingDropsRetentionMetadataKey: "72h0m0s",
				PendingDropsExpiryMetadataKey:    PendingDropsCleanupDrops,
			})
			bad := proto.Clone(req).(*ternv1.DropPendingDropRequest)
			mutate(bad)
			_, err := client.DropPendingDrop(t.Context(), bad)
			require.ErrorIs(t, err, ErrInvalidPendingDropDropRequest, name)
			assert.Nil(t, eng.dropped, "%s: the engine is never asked", name)
		}
	})
	t.Run("a target this deployment's cleaner skips drops under the deployment's expiry", func(t *testing.T) {
		client, eng := newClient(map[string]string{
			PendingDropsRetentionMetadataKey: "72h0m0s",
			PendingDropsCleanupMetadataKey:   PendingDropsCleanupOff,
			PendingDropsExpiryMetadataKey:    PendingDropsCleanupDrops,
		})
		_, err := client.DropPendingDrop(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, eng.dropped)
		assert.Equal(t, engine.PendingDropsCleanupDrops, eng.dropped.Cleanup)
	})
	t.Run("a cleanup the deployment keeps copies under reaches the engine to refuse", func(t *testing.T) {
		client, eng := newClient(map[string]string{PendingDropsExpiryMetadataKey: PendingDropsCleanupDryRun})
		_, err := client.DropPendingDrop(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, eng.dropped)
		assert.Equal(t, engine.PendingDropsCleanupDryRun, eng.dropped.Cleanup)
	})
	t.Run("an unreported cleanup drops nothing", func(t *testing.T) {
		client, eng := newClient(nil)
		_, err := client.DropPendingDrop(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, eng.dropped)
		assert.Equal(t, engine.PendingDropsCleanupUnreported, eng.dropped.Cleanup)
	})
	t.Run("a deployment that drops without a retention drops nothing", func(t *testing.T) {
		client, eng := newClient(map[string]string{PendingDropsExpiryMetadataKey: PendingDropsCleanupDrops})
		resp, err := client.DropPendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NO_RETENTION, resp.GetRefusal())
		assert.Nil(t, eng.dropped, "the engine is never asked")
	})
	t.Run("an engine refusal is the response's", func(t *testing.T) {
		client, eng := newClient(map[string]string{
			PendingDropsRetentionMetadataKey: "72h0m0s",
			PendingDropsExpiryMetadataKey:    PendingDropsCleanupDrops,
		})
		eng.err = &engine.PendingDropRefusedError{Reason: engine.ErrPendingDropRecordChanged, Cause: errors.New("record changed")}
		resp, err := client.DropPendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_RECORD_CHANGED, resp.GetRefusal())
		assert.Equal(t, int64(72*60*60), resp.GetRetentionSeconds(), "a refusal also says when the copy is due")
	})
}
