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
	"github.com/block/schemabot/pkg/inventory"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
)

// pendingDropPruningClient answers PrunePendingDropRecords with a fixed
// response or error and counts the calls.
type pendingDropPruningClient struct {
	Client
	resp  *ternv1.PrunePendingDropRecordsResponse
	err   error
	calls int
}

func (c *pendingDropPruningClient) PrunePendingDropRecords(context.Context, *ternv1.PrunePendingDropRecordsRequest) (*ternv1.PrunePendingDropRecordsResponse, error) {
	c.calls++
	return c.resp, c.err
}

func pruneRequestFor(records ...*ternv1.PendingDropRecord) *ternv1.PrunePendingDropRecordsRequest {
	return &ternv1.PrunePendingDropRecordsRequest{Database: "shop", Type: storage.DatabaseTypeMySQL, Environment: "staging", Target: "shop-eu", Records: records}
}

// A control plane prunes the records of copies it has finished with on a data
// plane over gRPC. Each record's outcome and a refusal arrive as part of the
// answer, and the control plane can tell a data plane that predates the RPC
// from one whose target has no quarantine. A malformed request is rejected
// before it reaches the target.
func TestGRPCClientPrunePendingDropRecords(t *testing.T) {
	req := pruneRequestFor(
		&ternv1.PendingDropRecord{Table: "20261208143022123_users", DropId: "drop-3e9b0c7d21a4f586"},
		&ternv1.PendingDropRecord{Table: "20261208143022456_orders", DropId: "drop-3e9b0c7d21a4f586"},
	)
	logger := slog.New(slog.DiscardHandler)

	t.Run("each record's outcome passes through", func(t *testing.T) {
		answering := &pendingDropPruningClient{resp: &ternv1.PrunePendingDropRecordsResponse{
			Records: []*ternv1.PrunedPendingDropRecord{
				{Record: req.GetRecords()[0], Outcome: ternv1.PendingDropPruneOutcome_PENDING_DROP_PRUNE_OUTCOME_DELETED},
				{Record: req.GetRecords()[1], Outcome: ternv1.PendingDropPruneOutcome_PENDING_DROP_PRUNE_OUTCOME_KEPT,
					KeptReason: ternv1.PendingDropPruneKeptReason_PENDING_DROP_PRUNE_KEPT_REASON_COPY_PRESENT},
			},
			ServerIdentity: "3e9b0c7d-21a4-11ef-a586-0242ac120002",
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.PrunePendingDropRecords(t.Context(), req)
		require.NoError(t, err)
		require.Len(t, resp.GetRecords(), 2)
		assert.Equal(t, ternv1.PendingDropPruneOutcome_PENDING_DROP_PRUNE_OUTCOME_DELETED, resp.GetRecords()[0].GetOutcome())
		assert.Equal(t, "20261208143022456_orders", resp.GetRecords()[1].GetRecord().GetTable())
		assert.Equal(t, ternv1.PendingDropPruneKeptReason_PENDING_DROP_PRUNE_KEPT_REASON_COPY_PRESENT, resp.GetRecords()[1].GetKeptReason())
		assert.Equal(t, "3e9b0c7d-21a4-11ef-a586-0242ac120002", resp.GetServerIdentity())
	})
	t.Run("a refusal passes through", func(t *testing.T) {
		answering := &pendingDropPruningClient{resp: &ternv1.PrunePendingDropRecordsResponse{
			Refusal: ternv1.PrunePendingDropRecordsRefusal_PRUNE_PENDING_DROP_RECORDS_REFUSAL_CLEANUP_RUNNING,
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.PrunePendingDropRecords(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.PrunePendingDropRecordsRefusal_PRUNE_PENDING_DROP_RECORDS_REFUSAL_CLEANUP_RUNNING, resp.GetRefusal())
		assert.Empty(t, resp.GetRecords())
	})
	t.Run("a target with no quarantine", func(t *testing.T) {
		client := newRetryTestClient(t, NewServer(&pendingDropPruningClient{err: ErrPendingDropsUnsupported}, logger))
		_, err := client.PrunePendingDropRecords(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		assert.NotErrorIs(t, err, ErrPendingDropPruneUnimplemented)
	})
	t.Run("a data plane that predates the RPC", func(t *testing.T) {
		client := newRetryTestClient(t, &ternv1.UnimplementedTernServer{})
		_, err := client.PrunePendingDropRecords(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropPruneUnimplemented)
		assert.NotErrorIs(t, err, ErrPendingDropsUnsupported)
	})
	t.Run("a failed prune names no infrastructure", func(t *testing.T) {
		answering := &pendingDropPruningClient{err: errors.New("prune on 10.0.4.17:3306 timed out: Error 1045: Access denied for user 'tern'")}
		client := newRetryTestClient(t, NewServer(answering, logger))
		_, err := client.PrunePendingDropRecords(t.Context(), req)
		require.ErrorContains(t, err, "prune pending drop records failed; see data plane logs")
		assert.NotContains(t, err.Error(), "10.0.4.17")
		assert.NotContains(t, err.Error(), "Access denied")
	})

	tooMany := make([]*ternv1.PendingDropRecord, engine.MaxPrunePendingDropRecords+1)
	for i := range tooMany {
		tooMany[i] = &ternv1.PendingDropRecord{Table: fmt.Sprintf("20261208143022%03d_users", i%1000), DropId: "drop-3e9b0c7d21a4f586"}
	}
	for name, malformed := range map[string]*ternv1.PrunePendingDropRecordsRequest{
		"no record":              pruneRequestFor(),
		"too many records":       pruneRequestFor(tooMany...),
		"a record with no table": pruneRequestFor(&ternv1.PendingDropRecord{DropId: "drop-3e9b0c7d21a4f586"}),
		"a record with no drop":  pruneRequestFor(&ternv1.PendingDropRecord{Table: "20261208143022123_users"}),
	} {
		t.Run(name+" is rejected before it reaches the target", func(t *testing.T) {
			answering := &pendingDropPruningClient{resp: &ternv1.PrunePendingDropRecordsResponse{}}
			client := newRetryTestClient(t, NewServer(answering, logger))
			_, err := client.PrunePendingDropRecords(t.Context(), malformed)
			require.ErrorIs(t, err, ErrInvalidPendingDropPruneRequest)
			assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
			assert.Zero(t, answering.calls)
		})
	}
	t.Run("a request the data plane rejects is one to fix, not to retry", func(t *testing.T) {
		answering := &pendingDropPruningClient{err: fmt.Errorf("%w: at most 100 records are allowed", ErrInvalidPendingDropPruneRequest)}
		client := newRetryTestClient(t, NewServer(answering, logger))
		_, err := client.PrunePendingDropRecords(t.Context(), req)
		require.ErrorIs(t, err, ErrInvalidPendingDropPruneRequest)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%v", err)
		assert.ErrorContains(t, err, "at most 100 records are allowed")
	})
}

// A malformed prune is rejected before the router resolves its target, so the
// caller learns the request is wrong even when the target is unknown too.
func TestTargetRouterRejectsAMalformedPruneBeforeRouting(t *testing.T) {
	var resolved int
	router, err := NewTargetRouter(TargetRouterConfig{
		Resolver: targetRouterResolverFunc(func(context.Context, inventory.Request) (*inventory.Target, error) {
			resolved++
			return nil, errors.New("no target named shop-eu")
		}),
		Storage: &branchReconcileStorage{applies: &branchReconcileApplyStore{}, operations: &branchReconcileOperationStore{}},
		Logger:  slog.New(slog.DiscardHandler),
	})
	require.NoError(t, err)
	_, err = router.PrunePendingDropRecords(t.Context(), pruneRequestFor(&ternv1.PendingDropRecord{Table: "20261208143022123_users"}))
	require.ErrorIs(t, err, ErrInvalidPendingDropPruneRequest)
	assert.NotContains(t, err.Error(), "no target named")
	assert.Zero(t, resolved)
}

// Every refusal and every reason a record is kept has a value the response
// reports it as, so a caller can tell a prune to retry later from a record
// to leave alone.
func TestPruneRefusalsAndKeptReasonsCoverEveryValue(t *testing.T) {
	for _, mapped := range pruneRefusals {
		refusal, ok := pruneRefusalOf(fmt.Errorf("prune: %w", &engine.PendingDropRefusedError{Reason: mapped.err}))
		assert.True(t, ok, "%v", mapped.err)
		assert.Equal(t, mapped.refusal, refusal)
	}
	assert.Len(t, pruneRefusals, len(ternv1.PrunePendingDropRecordsRefusal_name)-1, "every refusal value but UNSPECIFIED has an error")
	_, ok := pruneRefusalOf(&engine.PendingDropRefusedError{Reason: engine.ErrPendingDropNotExpired})
	assert.False(t, ok, "a prune never refuses for a copy's age")
	_, ok = pruneRefusalOf(errors.New("connection reset"))
	assert.False(t, ok)

	for _, mapped := range keptReasons {
		reason, ok := keptReasonOf(&engine.PendingDropRefusedError{Reason: mapped.err})
		assert.True(t, ok, "%v", mapped.err)
		assert.Equal(t, mapped.reason, reason)
	}
	assert.Len(t, keptReasons, len(ternv1.PendingDropPruneKeptReason_name)-1, "every kept reason but UNSPECIFIED has an error")
}

// A local client whose engine has no quarantine refuses to prune rather than
// open its target.
func TestLocalClientPrunePendingDropRecordsRefusesEnginesWithoutAQuarantine(t *testing.T) {
	for _, databaseType := range []string{storage.DatabaseTypeVitess, storage.DatabaseTypePostgres} {
		t.Run(databaseType, func(t *testing.T) {
			client := newResolveTestClient(databaseType, "unused", nil)
			_, err := client.PrunePendingDropRecords(t.Context(), pruneRequestFor(&ternv1.PendingDropRecord{Table: "t", DropId: "d"}))
			require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		})
	}
}

// A prune runs under the expiry of the deployment that executes against the
// target, as its own metadata reports it, so a deployment that keeps its
// copies keeps their records whatever the caller asks. Each record's outcome
// reaches the caller, and a record the engine kept for a reason the response
// cannot say fails the prune rather than read as kept for none.
func TestLocalClientPrunesUnderItsOwnExpiry(t *testing.T) {
	req := pruneRequestFor(
		&ternv1.PendingDropRecord{QuarantineNamespace: "quarantine", Table: "20261203140509123_refunds", DropId: "drop-3e9b0c7d21a4f586"},
		&ternv1.PendingDropRecord{Table: "20261203140509456_orders", DropId: "drop-3e9b0c7d21a4f586"},
	)
	newClient := func(metadata map[string]string) (*LocalClient, *quarantineEngine) {
		eng := &quarantineEngine{}
		client := newResolveTestClient("examplesql", "examplesql://shop", nil)
		client.customEngine = eng
		client.config.Metadata = metadata
		return client, eng
	}
	refunds := engine.PendingDropRecord{QuarantineNamespace: "quarantine", Table: "20261203140509123_refunds", DropID: "drop-3e9b0c7d21a4f586"}
	orders := engine.PendingDropRecord{Table: "20261203140509456_orders", DropID: "drop-3e9b0c7d21a4f586"}

	t.Run("the deployment's expiry reaches the engine", func(t *testing.T) {
		client, eng := newClient(map[string]string{
			PendingDropsCleanupMetadataKey: PendingDropsCleanupOff,
			PendingDropsExpiryMetadataKey:  PendingDropsCleanupDrops,
		})
		resp, err := client.PrunePendingDropRecords(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, eng.pruned)
		assert.Equal(t, engine.PendingDropsCleanupDrops, eng.pruned.Cleanup, "expiry decides, not the cleaner's mode for this target")
		assert.Equal(t, "shop", eng.pruned.Database)
		assert.Equal(t, "staging", eng.pruned.Environment)
		assert.Equal(t, []engine.PendingDropRecord{refunds, orders}, eng.pruned.Records)
		assert.Equal(t, "server-1", resp.GetServerIdentity())
		require.Len(t, resp.GetRecords(), 2)
		assert.Equal(t, ternv1.PendingDropPruneOutcome_PENDING_DROP_PRUNE_OUTCOME_DELETED, resp.GetRecords()[1].GetOutcome())
	})
	t.Run("an unreported expiry prunes nothing", func(t *testing.T) {
		client, eng := newClient(nil)
		_, err := client.PrunePendingDropRecords(t.Context(), req)
		require.NoError(t, err)
		require.NotNil(t, eng.pruned)
		assert.Equal(t, engine.PendingDropsCleanupUnreported, eng.pruned.Cleanup)
	})
	t.Run("an engine refusal is the response's", func(t *testing.T) {
		client, eng := newClient(map[string]string{PendingDropsExpiryMetadataKey: PendingDropsCleanupDryRun})
		eng.err = &engine.PendingDropRefusedError{Reason: engine.ErrPendingDropCleanupDryRun, Cause: errors.New("dry run")}
		resp, err := client.PrunePendingDropRecords(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.PrunePendingDropRecordsRefusal_PRUNE_PENDING_DROP_RECORDS_REFUSAL_CLEANUP_DRY_RUN, resp.GetRefusal())
		assert.Empty(t, resp.GetRecords())
	})
	t.Run("a kept record carries its reason", func(t *testing.T) {
		client, eng := newClient(map[string]string{PendingDropsExpiryMetadataKey: PendingDropsCleanupDrops})
		eng.pruneResult = &engine.PrunePendingDropRecordsResult{ServerIdentity: "server-1", Records: []engine.PrunedPendingDropRecord{
			{Record: refunds, Outcome: engine.PendingDropPruneAlreadyGone},
			{Record: orders, Outcome: engine.PendingDropPruneKept, Reason: &engine.PendingDropRefusedError{Reason: engine.ErrPendingDropRecordChanged}},
		}}
		resp, err := client.PrunePendingDropRecords(t.Context(), req)
		require.NoError(t, err)
		require.Len(t, resp.GetRecords(), 2)
		assert.Equal(t, ternv1.PendingDropPruneOutcome_PENDING_DROP_PRUNE_OUTCOME_ALREADY_GONE, resp.GetRecords()[0].GetOutcome())
		assert.Equal(t, "quarantine", resp.GetRecords()[0].GetRecord().GetQuarantineNamespace(), "each record names the namespace its copy was in")
		assert.Equal(t, ternv1.PendingDropPruneOutcome_PENDING_DROP_PRUNE_OUTCOME_KEPT, resp.GetRecords()[1].GetOutcome())
		assert.Equal(t, ternv1.PendingDropPruneKeptReason_PENDING_DROP_PRUNE_KEPT_REASON_RECORD_CHANGED, resp.GetRecords()[1].GetKeptReason())
	})
	t.Run("a record kept for no reason the response can say fails the prune", func(t *testing.T) {
		client, eng := newClient(map[string]string{PendingDropsExpiryMetadataKey: PendingDropsCleanupDrops})
		eng.pruneResult = &engine.PrunePendingDropRecordsResult{Records: []engine.PrunedPendingDropRecord{
			{Record: refunds, Outcome: engine.PendingDropPruneDeleted},
			{Record: orders, Outcome: engine.PendingDropPruneKept, Reason: errors.New("unexplained")},
		}}
		_, err := client.PrunePendingDropRecords(t.Context(), req)
		require.ErrorContains(t, err, "kept for a reason the response cannot report")
	})
	t.Run("a prune that fails part-way names the record it failed on", func(t *testing.T) {
		client, eng := newClient(map[string]string{PendingDropsExpiryMetadataKey: PendingDropsCleanupDrops})
		eng.pruneResult = &engine.PrunePendingDropRecordsResult{Records: []engine.PrunedPendingDropRecord{
			{Record: refunds, Outcome: engine.PendingDropPruneDeleted},
		}}
		eng.err = errors.New("lost the connection")
		_, err := client.PrunePendingDropRecords(t.Context(), req)
		require.ErrorContains(t, err, "finished 1, failed on record 20261203140509456_orders of drop drop-3e9b0c7d21a4f586")
		assert.ErrorContains(t, err, "lost the connection")
	})
	t.Run("a malformed request never reaches the engine", func(t *testing.T) {
		client, eng := newClient(map[string]string{PendingDropsExpiryMetadataKey: PendingDropsCleanupDrops})
		_, err := client.PrunePendingDropRecords(t.Context(), pruneRequestFor(&ternv1.PendingDropRecord{DropId: "drop-3e9b0c7d21a4f586"}))
		require.ErrorIs(t, err, ErrInvalidPendingDropPruneRequest)
		assert.Nil(t, eng.pruned)
	})
	t.Run("a record the engine left out fails the prune", func(t *testing.T) {
		client, eng := newClient(map[string]string{PendingDropsExpiryMetadataKey: PendingDropsCleanupDrops})
		eng.pruneResult = &engine.PrunePendingDropRecordsResult{Records: []engine.PrunedPendingDropRecord{
			{Record: refunds, Outcome: engine.PendingDropPruneDeleted},
		}}
		_, err := client.PrunePendingDropRecords(t.Context(), req)
		require.ErrorContains(t, err, "the engine reported 1")
	})
}
