package tern

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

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
	req := &ternv1.RestorePendingDropRequest{Database: "shop", Type: storage.DatabaseTypeMySQL, Environment: "staging", Target: "shop-eu", Table: "20261208143022123_users"}
	logger := slog.New(slog.DiscardHandler)

	t.Run("a refusal passes through", func(t *testing.T) {
		answering := &pendingDropRestoringClient{resp: &ternv1.RestorePendingDropResponse{Refusal: ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS}}
		client := newRetryTestClient(t, NewServer(answering, logger))
		resp, err := client.RestorePendingDrop(t.Context(), req)
		require.NoError(t, err)
		assert.Equal(t, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS, resp.GetRefusal())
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
	t.Run("a schema the target does not serve", func(t *testing.T) {
		client := newRetryTestClient(t, NewServer(&pendingDropRestoringClient{err: ErrSourceSchemaNotServed}, logger))
		_, err := client.RestorePendingDrop(t.Context(), req)
		require.ErrorIs(t, err, ErrSourceSchemaNotServed)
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

// Every refusal the target makes is reported as a refusal, so the operator is
// told what to fix instead of reading an internal error.
func TestRestoreRefusalOfCoversEveryRefusal(t *testing.T) {
	for _, mapped := range restoreRefusals {
		refusal, ok := restoreRefusalOf(fmt.Errorf("restore: %w", mapped.err))
		assert.True(t, ok, "%v", mapped.err)
		assert.Equal(t, mapped.refusal, refusal)
	}
	assert.Len(t, restoreRefusals, len(ternv1.RestorePendingDropRefusal_name)-1, "every refusal value but UNSPECIFIED has an error")
	_, ok := restoreRefusalOf(errors.New("connection reset"))
	assert.False(t, ok)
	_, ok = restoreRefusalOf(nil)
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

// With schema overrides configured, a restore writes only into a schema the
// overrides serve. A copy whose log records another schema on the same server
// is refused before the target is reached, however the log reads.
func TestLocalClientRestorePendingDropChecksTheSchemaOverrides(t *testing.T) {
	// Nothing listens on port 1, so a restore that gets past the check fails to
	// connect instead.
	client := newResolveTestClient(storage.DatabaseTypeMySQL, "root@tcp(127.0.0.1:1)/", map[string]string{"shop": "shop_eu"})
	restore := func(sourceSchema string) error {
		_, err := client.RestorePendingDrop(t.Context(), &ternv1.RestorePendingDropRequest{
			Database: "shop", Environment: "staging", Table: "20261208143022123_users", SourceSchema: sourceSchema, SourceTable: "users",
		})
		return err
	}

	err := restore("shop_us")
	require.ErrorIs(t, err, ErrSourceSchemaNotServed)
	assert.ErrorContains(t, err, `schema "shop_us" is not one of the schemas [shop_eu] this target serves`)

	err = restore("shop_eu")
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrSourceSchemaNotServed)
	assert.ErrorContains(t, err, "connect to database shop to restore pending drop")
}
