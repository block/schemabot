package tern

import (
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

// statusMessage returns the message of the gRPC status inside err, without the
// wraps the client added around it.
func statusMessage(t *testing.T, err error) string {
	t.Helper()
	var carrier interface{ GRPCStatus() *status.Status }
	require.ErrorAs(t, err, &carrier)
	return carrier.GRPCStatus().Message()
}

// A data plane that refuses a pull of a namespace its target does not have
// answers FailedPrecondition with the refusal's text and the namespaces the
// target does have. The control plane's client reads them back as the typed
// error, so the caller is told which namespaces to ask for even though the
// refusal crossed the wire.
func TestGRPCClientPullSchemaCarriesAMissingNamespaceAcrossTheWire(t *testing.T) {
	refusal := &engine.PlanRefusedError{Err: engine.OperatorErrorf(
		&engine.MissingNamespaceError{Namespace: "nope", Available: []string{"app", "public"}},
		`schema "nope" does not exist. Pull one of app, public, or pull without a namespace to get every schema`)}
	server := NewServer(pullSchemaErrorClient{err: fmt.Errorf("discover namespaces: %w", refusal)}, slog.Default())
	client := newSizeLimitedGRPCClient(t, server, nil, nil)

	resp, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Database: "orders", Namespace: "nope"})
	assert.Nil(t, resp)
	require.Error(t, err)

	missing, ok := errors.AsType[*engine.MissingNamespaceError](err)
	require.True(t, ok, "the typed refusal survives the wire: %v", err)
	assert.Equal(t, &engine.MissingNamespaceError{Namespace: "nope", Available: []string{"app", "public"}}, missing)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "a peer that ignores the detail still reads a refusal")
	assert.Equal(t, `schema "nope" does not exist. Pull one of app, public, or pull without a namespace to get every schema`, statusMessage(t, err))
}

// A missing namespace that no engine worded a refusal for still reaches the
// caller as FailedPrecondition and the typed error, with the status message
// the typed error itself carries.
func TestGRPCClientPullSchemaCarriesAMissingNamespaceWithoutARefusalText(t *testing.T) {
	server := NewServer(pullSchemaErrorClient{err: fmt.Errorf("resolve namespace: %w", &engine.MissingNamespaceError{Namespace: "nope", Available: []string{"orders"}})}, slog.Default())
	client := newSizeLimitedGRPCClient(t, server, nil, nil)

	_, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Database: "orders", Namespace: "nope"})
	require.Error(t, err)

	missing, ok := errors.AsType[*engine.MissingNamespaceError](err)
	require.True(t, ok, "the typed refusal survives the wire: %v", err)
	assert.Equal(t, "nope", missing.Namespace)
	assert.Equal(t, []string{"orders"}, missing.Available)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Equal(t, `namespace "nope" does not exist on the target`, statusMessage(t, err))
}

// A refusal from a data plane that sends no namespace detail, such as an older
// release, is not read as a missing namespace: the caller gets the refusal's
// text as before.
func TestGRPCClientPullSchemaLeavesARefusalWithoutADetailAlone(t *testing.T) {
	refusal := &engine.PlanRefusedError{Err: engine.OperatorErrorf(errors.New("dial db.internal.example:6543"), "the target refuses this pull")}
	server := NewServer(pullSchemaErrorClient{err: refusal}, slog.Default())
	client := newSizeLimitedGRPCClient(t, server, nil, nil)

	_, err := client.PullSchema(t.Context(), &ternv1.PullSchemaRequest{Database: "orders"})
	require.Error(t, err)
	_, ok := errors.AsType[*engine.MissingNamespaceError](err)
	assert.False(t, ok)
	assert.Equal(t, codes.FailedPrecondition, status.Code(err))
	assert.Equal(t, "the target refuses this pull", statusMessage(t, err))
}

// A MySQL target a request's namespace does not select names the namespaces it
// does serve: the one database its DSN is bound to, or the namespaces its
// schema overrides map.
func TestLocalClientMySQLPullNamesTheNamespacesTheTargetServes(t *testing.T) {
	tests := []struct {
		name          string
		config        LocalConfig
		wantAvailable []string
	}{
		{
			name:          "a DSN bound to one database",
			config:        LocalConfig{Type: storage.DatabaseTypeMySQL, TargetDSN: "root@tcp(localhost:3306)/orders_schema"},
			wantAvailable: []string{"orders_schema"},
		},
		{
			name: "schema overrides",
			config: LocalConfig{
				Type: storage.DatabaseTypeMySQL, TargetDSN: "root@tcp(localhost:3306)/",
				SchemaOverrides: map[string]string{"shop": "shop_eu", "billing": "billing_eu"},
			},
			wantAvailable: []string{"billing", "shop"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &LocalClient{config: tt.config, logger: slog.Default()}

			_, err := c.pullSchemaNamespace(t.Context(), &ternv1.PullSchemaRequest{}, "nope")

			missing, ok := errors.AsType[*engine.MissingNamespaceError](err)
			require.True(t, ok, "the pull names the namespace as one the target does not have: %v", err)
			assert.Equal(t, &engine.MissingNamespaceError{Namespace: "nope", Available: tt.wantAvailable}, missing)
		})
	}
}
