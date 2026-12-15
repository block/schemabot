package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
)

// pendingDropSettlingClient answers SettlePendingDrop with a fixed response
// or error and counts the calls.
type pendingDropSettlingClient struct {
	Client
	resp  *ternv1.SettlePendingDropResponse
	err   error
	calls int
}

func (c *pendingDropSettlingClient) SettlePendingDrop(context.Context, *ternv1.SettlePendingDropRequest) (*ternv1.SettlePendingDropResponse, error) {
	c.calls++
	return c.resp, c.err
}

func settleTestRequest(mode ternv1.SettlePendingDropMode) *ternv1.SettlePendingDropRequest {
	return &ternv1.SettlePendingDropRequest{Database: "shop", Type: storage.DatabaseTypeMySQL, Environment: "staging", Target: "shop-eu",
		SourceNamespace: "shop_eu", SourceTable: "users", OperationKey: "shop_eu.users", DropId: "drop-3e9b0c7d21a4f586", Mode: mode}
}

// settleRequestsNamingNoMove returns settle requests that each leave out one
// field the move is named by, with the reason the rejection gives.
func settleRequestsNamingNoMove() []struct {
	name, reason string
	req          *ternv1.SettlePendingDropRequest
} {
	without := func(clear func(*ternv1.SettlePendingDropRequest)) *ternv1.SettlePendingDropRequest {
		req := settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_FINAL)
		clear(req)
		return req
	}
	return []struct {
		name, reason string
		req          *ternv1.SettlePendingDropRequest
	}{
		{"a settle with no source schema", "source_namespace is required", without(func(r *ternv1.SettlePendingDropRequest) { r.SourceNamespace = "" })},
		{"a settle with no source table", "source_table is required", without(func(r *ternv1.SettlePendingDropRequest) { r.SourceTable = "" })},
		{"a settle with no drop", "drop_id is required", without(func(r *ternv1.SettlePendingDropRequest) { r.DropId = "" })},
	}
}

// A control plane settles a move on a data plane over gRPC. What the settle
// concluded, and a refusal, arrive as the answer, and the control plane can
// tell a data plane that predates the RPC from one whose target has no
// quarantine. A failed settle is asked once and names no infrastructure.
func TestGRPCClientSettlePendingDrop(t *testing.T) {
	req := settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_FINAL)
	logger := slog.New(slog.DiscardHandler)

	t.Run("a landed move reports its copy", func(t *testing.T) {
		answering := &pendingDropSettlingClient{resp: &ternv1.SettlePendingDropResponse{
			Outcome:        ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_MOVED,
			Copy:           &ternv1.PendingDropCopy{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users", DropId: "drop-3e9b0c7d21a4f586"},
			ServerIdentity: "3e9b0c7d-21a4-11ef-a586-0242ac120002",
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.SettlePendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_MOVED, resp.GetOutcome())
		assert.Equal(t, "20261208143022123_users", resp.GetCopy().GetTable())
		assert.Equal(t, "3e9b0c7d-21a4-11ef-a586-0242ac120002", resp.GetServerIdentity())
	})
	t.Run("a fence passes through", func(t *testing.T) {
		answering := &pendingDropSettlingClient{resp: &ternv1.SettlePendingDropResponse{
			Outcome: ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_NEVER_MOVED,
			Fenced:  true,
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.SettlePendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_NEVER_MOVED, resp.GetOutcome())
		assert.True(t, resp.GetFenced())
		assert.Nil(t, resp.GetCopy())
	})
	t.Run("a refusal passes through", func(t *testing.T) {
		answering := &pendingDropSettlingClient{resp: &ternv1.SettlePendingDropResponse{
			Refusal:     ternv1.SettlePendingDropRefusal_SETTLE_PENDING_DROP_REFUSAL_RECORD_CHANGED,
			RefusedCopy: &ternv1.PendingDropCopy{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users"},
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.SettlePendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.SettlePendingDropRefusal_SETTLE_PENDING_DROP_REFUSAL_RECORD_CHANGED, resp.GetRefusal())
		assert.Equal(t, ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_UNSPECIFIED, resp.GetOutcome())
		assert.Equal(t, "users", resp.GetRefusedCopy().GetSourceTable())
	})
	t.Run("a target with no quarantine", func(t *testing.T) {
		client := newRetryTestClient(t, NewServer(&pendingDropSettlingClient{err: ErrPendingDropsUnsupported}, logger))
		_, err := client.SettlePendingDrop(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		assert.NotErrorIs(t, err, ErrPendingDropSettleUnimplemented)
	})
	t.Run("a data plane that predates the RPC", func(t *testing.T) {
		client := newRetryTestClient(t, &ternv1.UnimplementedTernServer{})
		_, err := client.SettlePendingDrop(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropSettleUnimplemented)
		assert.NotErrorIs(t, err, ErrPendingDropsUnsupported)
	})
	t.Run("a settle with no mode is rejected before it is routed", func(t *testing.T) {
		answering := &pendingDropSettlingClient{err: errors.New("the target cannot be resolved")}
		client := newRetryTestClient(t, NewServer(answering, logger))
		_, err := client.SettlePendingDrop(t.Context(), settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_UNSPECIFIED))
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.ErrorContains(t, err, "mode must be resume or final")
		assert.Zero(t, answering.calls, "nothing is routed for a settle with no mode")
	})
	for _, unnamed := range settleRequestsNamingNoMove() {
		t.Run(unnamed.name+" is rejected before it is routed", func(t *testing.T) {
			answering := &pendingDropSettlingClient{err: errors.New("the target cannot be resolved")}
			client := newRetryTestClient(t, NewServer(answering, logger))
			_, err := client.SettlePendingDrop(t.Context(), unnamed.req)
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			require.ErrorIs(t, err, ErrInvalidPendingDropSettleRequest)
			require.ErrorContains(t, err, unnamed.reason)
			assert.Zero(t, answering.calls, "nothing is routed for a settle that names no move")
		})
	}
	t.Run("a failed settle is asked once and names no infrastructure", func(t *testing.T) {
		answering := &pendingDropSettlingClient{err: errors.New("settle on 10.0.4.17:3306 timed out: Error 1045: Access denied for user 'tern'")}
		client := newRetryTestClient(t, NewServer(answering, logger))
		_, err := client.SettlePendingDrop(t.Context(), req)
		require.ErrorContains(t, err, "settle pending drop failed; see data plane logs")
		assert.NotContains(t, err.Error(), "10.0.4.17")
		assert.NotContains(t, err.Error(), "Access denied")
		assert.Equal(t, 1, answering.calls)
	})
}

// Every refusal a settle makes is reported as a refusal with the copy it is
// about, so a driver can tell a settle to retry later from one to stop on.
func TestSettleRefusalOfCoversEveryRefusal(t *testing.T) {
	about := engine.PendingDrop{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users", DropID: "drop-3e9b0c7d21a4f586"}
	for _, mapped := range settleRefusals {
		refusal, copied, ok := settleRefusalOf(fmt.Errorf("settle: %w", &engine.PendingDropRefusedError{Copy: about, Reason: mapped.err}))
		assert.True(t, ok, "%v", mapped.err)
		assert.Equal(t, mapped.refusal, refusal)
		assert.Equal(t, "shop_eu", copied.GetSourceNamespace(), "%v", mapped.err)
	}
	assert.Len(t, settleRefusals, len(ternv1.SettlePendingDropRefusal_name)-1, "every refusal value but UNSPECIFIED has an error")

	_, copied, ok := settleRefusalOf(&engine.PendingDropRefusedError{Reason: engine.ErrPendingDropCleanupRunning})
	assert.True(t, ok)
	assert.Nil(t, copied, "a refusal about the lock names no copy")
	_, _, ok = settleRefusalOf(&engine.PendingDropRefusedError{Reason: engine.ErrPendingDropNotExpired})
	assert.False(t, ok, "a refusal no settle makes is an error, not a refusal")
	_, _, ok = settleRefusalOf(errors.New("connection reset"))
	assert.False(t, ok)
}

// A local client whose engine has no quarantine refuses to settle rather than
// open its target.
func TestLocalClientSettlePendingDropRefusesEnginesWithoutAQuarantine(t *testing.T) {
	for _, databaseType := range []string{storage.DatabaseTypeVitess, storage.DatabaseTypePostgres} {
		t.Run(databaseType, func(t *testing.T) {
			client := newResolveTestClient(databaseType, "unused", nil)
			_, err := client.SettlePendingDrop(t.Context(), settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_FINAL))
			require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		})
	}
}

// A local client settles through its engine: the request names the move and
// the mode, and the engine's conclusion, or its refusal, is the response.
func TestLocalClientSettlesThroughTheEngine(t *testing.T) {
	newClient := func() (*LocalClient, *quarantineEngine) {
		eng := &quarantineEngine{}
		client := newResolveTestClient("examplesql", "examplesql://shop", nil)
		client.customEngine = eng
		return client, eng
	}

	t.Run("a final settle that fences", func(t *testing.T) {
		client, eng := newClient()
		resp, err := client.SettlePendingDrop(t.Context(), settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_FINAL))
		require.NoError(t, err)
		require.NotNil(t, eng.settled)
		assert.Equal(t, engine.PendingDropSettleFinal, eng.settled.Mode)
		assert.Equal(t, "shop", eng.settled.Database)
		assert.Equal(t, "staging", eng.settled.Environment)
		assert.Equal(t, "shop_eu", eng.settled.SourceNamespace)
		assert.Equal(t, "users", eng.settled.SourceTable)
		assert.Equal(t, "shop_eu.users", eng.settled.OperationKey)
		assert.Equal(t, "drop-3e9b0c7d21a4f586", eng.settled.DropID)
		assert.Equal(t, "examplesql://shop", eng.settled.Credentials.DSN)
		assert.False(t, eng.settled.Record, "a request that does not ask leaves a landed copy unmarked")
		assert.Equal(t, ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_NEVER_MOVED, resp.GetOutcome())
		assert.True(t, resp.GetFenced())
		assert.Nil(t, resp.GetCopy(), "a move that never ran has no copy")
		assert.Equal(t, "server-1", resp.GetServerIdentity())
	})
	t.Run("a resume of a landed move reports its copy", func(t *testing.T) {
		client, eng := newClient()
		eng.settleResult = &engine.SettlePendingDropResult{ServerIdentity: "server-1", Outcome: engine.PendingDropSettleMoved,
			Copy: engine.PendingDrop{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users", DropID: "drop-3e9b0c7d21a4f586"}}
		req := settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_RESUME)
		req.Record = true
		resp, err := client.SettlePendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, engine.PendingDropSettleResume, eng.settled.Mode)
		assert.True(t, eng.settled.Record, "the request's ask to mark the copy reaches the engine")
		assert.Equal(t, ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_MOVED, resp.GetOutcome())
		assert.False(t, resp.GetFenced())
		assert.Equal(t, "20261208143022123_users", resp.GetCopy().GetTable())
	})
	t.Run("a move removed outside SchemaBot", func(t *testing.T) {
		client, eng := newClient()
		eng.settleResult = &engine.SettlePendingDropResult{ServerIdentity: "server-1", Outcome: engine.PendingDropSettleMissing}
		resp, err := client.SettlePendingDrop(t.Context(), settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_FINAL))
		require.NoError(t, err)
		assert.Equal(t, ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_MISSING, resp.GetOutcome())
		assert.Nil(t, resp.GetCopy())
	})
	t.Run("an engine refusal is the response's", func(t *testing.T) {
		client, eng := newClient()
		eng.err = &engine.PendingDropRefusedError{Reason: engine.ErrPendingDropCleanupRunning, Cause: errors.New("lock held")}
		resp, err := client.SettlePendingDrop(t.Context(), settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_FINAL))
		require.NoError(t, err)
		assert.Equal(t, ternv1.SettlePendingDropRefusal_SETTLE_PENDING_DROP_REFUSAL_CLEANUP_RUNNING, resp.GetRefusal())
		assert.Equal(t, ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_UNSPECIFIED, resp.GetOutcome())
	})
	t.Run("a pinned server reaches the engine", func(t *testing.T) {
		client, eng := newClient()
		req := settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_FINAL)
		req.ExpectedServerIdentity = "3e9b0c7d-21a4-11ef-a586-0242ac120002"
		_, err := client.SettlePendingDrop(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, eng.settled)
		assert.Equal(t, "3e9b0c7d-21a4-11ef-a586-0242ac120002", eng.settled.ExpectedServerIdentity)
	})
	t.Run("another server than the pinned one is a refusal", func(t *testing.T) {
		client, eng := newClient()
		eng.err = &engine.PendingDropRefusedError{Reason: engine.ErrPendingDropServerChanged, Cause: errors.New("reached server-2")}
		resp, err := client.SettlePendingDrop(t.Context(), settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_FINAL))
		require.NoError(t, err)
		assert.Equal(t, ternv1.SettlePendingDropRefusal_SETTLE_PENDING_DROP_REFUSAL_SERVER_CHANGED, resp.GetRefusal())
		assert.False(t, resp.GetFenced())
	})
	for _, unnamed := range settleRequestsNamingNoMove() {
		t.Run(unnamed.name+" never reaches the engine", func(t *testing.T) {
			client, eng := newClient()
			_, err := client.SettlePendingDrop(t.Context(), unnamed.req)
			require.ErrorIs(t, err, ErrInvalidPendingDropSettleRequest)
			require.ErrorContains(t, err, unnamed.reason)
			assert.Nil(t, eng.settled, "the engine is never asked")
		})
	}
	t.Run("a settle with no mode never reaches the engine", func(t *testing.T) {
		client, eng := newClient()
		_, err := client.SettlePendingDrop(t.Context(), settleTestRequest(ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_UNSPECIFIED))
		require.ErrorIs(t, err, errSettleModeUnspecified)
		assert.Nil(t, eng.settled, "the engine is never asked")
	})
}
