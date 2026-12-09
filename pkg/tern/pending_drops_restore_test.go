package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/pendingdrops"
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
			RefusedCopy:    &ternv1.PendingDropCopy{Table: "20261208143022123_users", SourceSchema: "shop_eu", SourceTable: "users"},
			ServerIdentity: "3e9b0c7d-21a4-11ef-a586-0242ac120002",
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.RestorePendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS, resp.GetRefusal())
		assert.Equal(t, "shop_eu", resp.GetRefusedCopy().GetSourceSchema())
		assert.Equal(t, "3e9b0c7d-21a4-11ef-a586-0242ac120002", resp.GetServerIdentity())
	})
	t.Run("a check returns the copies it would restore", func(t *testing.T) {
		answering := &pendingDropRestoringClient{resp: &ternv1.RestorePendingDropResponse{
			Copies: []*ternv1.PendingDropCopy{
				{Table: "20261208143022123_users", SourceSchema: "shop_eu", SourceTable: "users", DropId: "drop-3e9b0c7d21a4f586"},
				{Table: "20261208143022123_users_1a2b", SourceSchema: "shop_eu_archive", SourceTable: "users", DropId: "drop-3e9b0c7d21a4f586"},
			},
		}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.RestorePendingDrop(t.Context(), req)
		require.NoError(t, err)
		require.Len(t, resp.GetCopies(), 2)
		assert.Equal(t, "shop_eu_archive", resp.GetCopies()[1].GetSourceSchema())
	})
	t.Run("an incomplete restore says which copy is left", func(t *testing.T) {
		answering := &pendingDropRestoringClient{resp: &ternv1.RestorePendingDropResponse{
			Copies:      []*ternv1.PendingDropCopy{{Table: "20261208143022123_users", SourceSchema: "shop_eu", SourceTable: "users"}},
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
	t.Run("a failed restore is asked once", func(t *testing.T) {
		answering := &pendingDropRestoringClient{err: errors.New("rename timed out")}
		client := newRetryTestClient(t, NewServer(answering, logger))
		_, err := client.RestorePendingDrop(t.Context(), req)
		require.ErrorContains(t, err, "rename timed out")
		assert.Equal(t, 1, answering.calls)
	})
}

// Every refusal the target makes is reported as a refusal with the copy it is
// about, so the operator is told what to fix instead of reading an internal
// error.
func TestRestoreRefusalOfCoversEveryRefusal(t *testing.T) {
	about := pendingdrops.Copy{Table: "20261208143022123_users", SourceSchema: "shop_eu", SourceTable: "users", DropID: "drop-3e9b0c7d21a4f586"}
	for _, mapped := range restoreRefusals {
		refusal, copied, ok := restoreRefusalOf(fmt.Errorf("restore: %w", &pendingdrops.RefusedError{Copy: about, Reason: mapped.err}))
		assert.True(t, ok, "%v", mapped.err)
		assert.Equal(t, mapped.refusal, refusal)
		assert.Equal(t, "shop_eu", copied.GetSourceSchema(), "%v", mapped.err)
	}
	assert.Len(t, restoreRefusals, len(ternv1.RestorePendingDropRefusal_name)-1, "every refusal value but UNSPECIFIED has an error")

	_, copied, ok := restoreRefusalOf(&pendingdrops.RefusedError{Reason: pendingdrops.ErrCopyNotFound})
	assert.True(t, ok)
	assert.Nil(t, copied, "a refusal about the whole drop names no copy")
	_, _, ok = restoreRefusalOf(errors.New("connection reset"))
	assert.False(t, ok)
	_, _, ok = restoreRefusalOf(nil)
	assert.False(t, ok)
}

// The quarantine is built for MySQL, so a local client of any other type
// refuses to restore rather than open its target.
func TestLocalClientRestorePendingDropRefusesOtherTypes(t *testing.T) {
	for _, databaseType := range []string{storage.DatabaseTypeVitess, storage.DatabaseTypePostgres} {
		t.Run(databaseType, func(t *testing.T) {
			client := newResolveTestClient(databaseType, "unused", nil)
			_, err := client.RestorePendingDrop(t.Context(), &ternv1.RestorePendingDropRequest{Database: "shop"})
			require.ErrorIs(t, err, ErrPendingDropsUnsupported)
		})
	}
}

// With schema overrides, a restore covers only the physical schemas the
// overrides map to, since the quarantine log proves where a copy came from,
// not that this target may write there. Without them it covers every schema.
func TestLocalClientRestoreSchemas(t *testing.T) {
	client := newResolveTestClient(storage.DatabaseTypeMySQL, "unused", map[string]string{"shop_archive": "shop_eu_archive", "shop": "shop_eu"})
	assert.Equal(t, []string{"shop_eu", "shop_eu_archive"}, client.restoreSchemas())
	assert.Nil(t, newResolveTestClient(storage.DatabaseTypeMySQL, "unused", nil).restoreSchemas())
}
