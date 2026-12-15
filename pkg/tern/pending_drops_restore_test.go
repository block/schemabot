package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
)

// pendingDropRestoringClient answers RestorePendingDrop with a fixed response
// or error and counts the calls.
type pendingDropRestoringClient struct {
	Client
	resp  *ternv1.RestorePendingDropResponse
	err   error
	calls int
}

func (c *pendingDropRestoringClient) RestorePendingDrop(context.Context, *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	c.calls++
	return c.resp, c.err
}

// A control plane restores a copy on a data plane over gRPC. A refusal arrives
// as part of the answer, and the control plane can tell a data plane that
// predates the RPC from one whose target has no quarantine. A failed restore
// is not retried, because the rename may have landed.
func TestGRPCClientRestorePendingDrop(t *testing.T) {
	req := &ternv1.RestorePendingDropRequest{Database: "shop", Type: storage.DatabaseTypeMySQL, Environment: "staging", Target: "shop-eu", DropId: "drop-3e9b0c7d21a4f586", CheckOnly: true}
	logger := slog.New(slog.DiscardHandler)

	t.Run("a refusal passes through", func(t *testing.T) {
		answering := &pendingDropRestoringClient{resp: &ternv1.RestorePendingDropResponse{
			Refusal:        ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS,
			RefusedCopy:    &ternv1.PendingDropCopy{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users"},
			ServerIdentity: "3e9b0c7d-21a4-11ef-a586-0242ac120002",
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.RestorePendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS, resp.GetRefusal())
		assert.Equal(t, "shop_eu", resp.GetRefusedCopy().GetSourceNamespace())
		assert.Equal(t, "3e9b0c7d-21a4-11ef-a586-0242ac120002", resp.GetServerIdentity())
	})
	t.Run("a check returns the copies it would restore", func(t *testing.T) {
		answering := &pendingDropRestoringClient{resp: &ternv1.RestorePendingDropResponse{
			Copies: []*ternv1.PendingDropCopy{
				{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users", DropId: "drop-3e9b0c7d21a4f586"},
				{Table: "20261208143022123_users_1a2b", SourceNamespace: "shop_eu_archive", SourceTable: "users", DropId: "drop-3e9b0c7d21a4f586"},
			},
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.RestorePendingDrop(t.Context(), req)
		require.NoError(t, err)
		require.Len(t, resp.GetCopies(), 2)
		assert.Equal(t, "shop_eu_archive", resp.GetCopies()[1].GetSourceNamespace())
	})
	t.Run("an incomplete restore says which copy is left", func(t *testing.T) {
		answering := &pendingDropRestoringClient{resp: &ternv1.RestorePendingDropResponse{
			Copies:      []*ternv1.PendingDropCopy{{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users"}},
			Incomplete:  true,
			FailedTable: "20261208143022123_users_1a2b",
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.RestorePendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.True(t, resp.GetIncomplete())
		assert.Equal(t, "20261208143022123_users_1a2b", resp.GetFailedTable())
	})
	t.Run("a target with no quarantine", func(t *testing.T) {
		client := newRetryTestClient(t, NewServer(&pendingDropRestoringClient{err: ErrPendingDropsUnsupported}, logger))
		_, err := client.RestorePendingDrop(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		assert.NotErrorIs(t, err, ErrPendingDropRestoreUnimplemented)
	})
	t.Run("a data plane that predates the RPC", func(t *testing.T) {
		client := newRetryTestClient(t, &ternv1.UnimplementedTernServer{})
		_, err := client.RestorePendingDrop(t.Context(), req)
		require.ErrorIs(t, err, ErrPendingDropRestoreUnimplemented)
		assert.NotErrorIs(t, err, ErrPendingDropsUnsupported)
	})
	t.Run("a retry reports the copies an earlier restore renamed back", func(t *testing.T) {
		answering := &pendingDropRestoringClient{resp: &ternv1.RestorePendingDropResponse{
			AlreadyRestored: []*ternv1.PendingDropCopy{{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users", DropId: "drop-3e9b0c7d21a4f586"}},
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.RestorePendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_UNSPECIFIED, resp.GetRefusal())
		assert.Empty(t, resp.GetCopies())
		require.Len(t, resp.GetAlreadyRestored(), 1)
		assert.Equal(t, "20261208143022123_users", resp.GetAlreadyRestored()[0].GetTable())
	})
	t.Run("a failed restore is asked once and names no infrastructure", func(t *testing.T) {
		answering := &pendingDropRestoringClient{err: errors.New("rename on 10.0.4.17:3306 timed out: Error 1045: Access denied for user 'tern'")}
		client := newRetryTestClient(t, NewServer(answering, logger))
		_, err := client.RestorePendingDrop(t.Context(), req)
		require.ErrorContains(t, err, "restore pending drop failed; see data plane logs")
		assert.NotContains(t, err.Error(), "10.0.4.17")
		assert.NotContains(t, err.Error(), "Access denied")
		assert.Equal(t, 1, answering.calls)
	})
}

// Every refusal the target makes is reported as a refusal with the copy it is
// about, so the operator is told what to fix instead of reading an internal
// error.
func TestRestoreRefusalOfCoversEveryRefusal(t *testing.T) {
	about := engine.PendingDrop{Table: "20261208143022123_users", SourceNamespace: "shop_eu", SourceTable: "users", DropID: "drop-3e9b0c7d21a4f586"}
	for _, mapped := range restoreRefusals {
		refusal, copied, ok := restoreRefusalOf(fmt.Errorf("restore: %w", &engine.PendingDropRefusedError{Copy: about, Reason: mapped.err}))
		assert.True(t, ok, "%v", mapped.err)
		assert.Equal(t, mapped.refusal, refusal)
		assert.Equal(t, "shop_eu", copied.GetSourceNamespace(), "%v", mapped.err)
	}
	assert.Len(t, restoreRefusals, len(ternv1.RestorePendingDropRefusal_name)-1, "every refusal value but UNSPECIFIED has an error")

	_, copied, ok := restoreRefusalOf(&engine.PendingDropRefusedError{Reason: engine.ErrPendingDropNotFound})
	assert.True(t, ok)
	assert.Nil(t, copied, "a refusal about the whole drop names no copy")
	_, _, ok = restoreRefusalOf(errors.New("connection reset"))
	assert.False(t, ok)
	_, _, ok = restoreRefusalOf(nil)
	assert.False(t, ok)
}

// A local client whose engine has no quarantine refuses to restore rather
// than open its target.
func TestLocalClientRestorePendingDropRefusesEnginesWithoutAQuarantine(t *testing.T) {
	for _, databaseType := range []string{storage.DatabaseTypeVitess, storage.DatabaseTypePostgres} {
		t.Run(databaseType, func(t *testing.T) {
			client := newResolveTestClient(databaseType, "unused", nil)
			_, err := client.RestorePendingDrop(t.Context(), &ternv1.RestorePendingDropRequest{Database: "shop"})
			require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		})
	}
}

// A restore covers only the schemas the target serves, since the quarantine
// log proves where a copy came from, not that this target may write there.
// With schema overrides those are the physical schemas the overrides map to.
// Without them the client names none, and the engine works them out from the
// target, so a client never reads its target the way one engine would.
func TestLocalClientRestoreSchemas(t *testing.T) {
	client := newResolveTestClient(storage.DatabaseTypeMySQL, "unused", map[string]string{"shop_archive": "shop_eu_archive", "shop": "shop_eu"})
	assert.Equal(t, []string{"shop_eu", "shop_eu_archive"}, client.overriddenSchemas())

	eng := &quarantineEngine{}
	unmapped := newResolveTestClient("examplesql", "examplesql://shop", nil)
	unmapped.customEngine = eng
	_, err := unmapped.RestorePendingDrop(t.Context(), &ternv1.RestorePendingDropRequest{Database: "shop", DropId: "drop-3e9b0c7d21a4f586", CheckOnly: true})
	require.NoError(t, err)
	require.NotNil(t, eng.restored)
	assert.Empty(t, eng.restored.Namespaces)
}

// A restore names each copy by its table and, where the engine keeps copies
// in more than one namespace, by the namespace that holds it. The namespaces
// reach the engine in the order of the tables they name, and lists of
// different lengths name no set of copies, so the engine is never asked.
func TestLocalClientRestoreQuarantineNamespaces(t *testing.T) {
	newClient := func() (*LocalClient, *quarantineEngine) {
		eng := &quarantineEngine{}
		client := newResolveTestClient("examplesql", "examplesql://shop", nil)
		client.customEngine = eng
		return client, eng
	}
	t.Run("each namespace reaches the engine beside its table", func(t *testing.T) {
		client, eng := newClient()
		_, err := client.RestorePendingDrop(t.Context(), &ternv1.RestorePendingDropRequest{Database: "shop", DropId: "drop-3e9b0c7d21a4f586",
			Tables: []string{"refunds", "orders"}, QuarantineNamespaces: []string{"quarantine_refunds", "quarantine_orders"}})
		require.NoError(t, err)
		require.NotNil(t, eng.restored)
		assert.Equal(t, []string{"refunds", "orders"}, eng.restored.Tables)
		assert.Equal(t, []string{"quarantine_refunds", "quarantine_orders"}, eng.restored.QuarantineNamespaces)
	})
	t.Run("tables alone name copies by table", func(t *testing.T) {
		client, eng := newClient()
		_, err := client.RestorePendingDrop(t.Context(), &ternv1.RestorePendingDropRequest{Database: "shop", DropId: "drop-3e9b0c7d21a4f586",
			Tables: []string{"refunds"}})
		require.NoError(t, err)
		require.NotNil(t, eng.restored)
		assert.Empty(t, eng.restored.QuarantineNamespaces)
	})
	t.Run("a namespace for every table or none", func(t *testing.T) {
		client, eng := newClient()
		_, err := client.RestorePendingDrop(t.Context(), &ternv1.RestorePendingDropRequest{Database: "shop", DropId: "drop-3e9b0c7d21a4f586",
			Tables: []string{"refunds", "orders"}, QuarantineNamespaces: []string{"quarantine_refunds"}})
		require.ErrorContains(t, err, "1 quarantine namespaces cannot name 2 tables")
		assert.Nil(t, eng.restored, "the engine is never asked")
	})
	t.Run("a check ignores both lists", func(t *testing.T) {
		client, eng := newClient()
		_, err := client.RestorePendingDrop(t.Context(), &ternv1.RestorePendingDropRequest{Database: "shop", DropId: "drop-3e9b0c7d21a4f586",
			CheckOnly: true, Tables: []string{"refunds", "orders"}, QuarantineNamespaces: []string{"quarantine_refunds"}})
		require.NoError(t, err)
		require.NotNil(t, eng.restored)
		assert.True(t, eng.restored.CheckOnly)
	})
}
