package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/clock"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// The Tern health route needs no authentication, so a configured deployment
// whose client cannot be built, here because its DSN secret lookup is denied,
// answers with a fixed message. The secret's path and ARN, the cloud
// account, and the database host stay in the server log.
func TestTernHealthKeepsClientBuildFailureInTheLog(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))
	cfg := &ServerConfig{Databases: map[string]DatabaseConfig{
		"orders": {
			Type: storage.DatabaseTypeMySQL,
			Environments: map[string]EnvironmentConfig{
				"staging": {DSN: "root@tcp(localhost:3306)/orders"},
			},
		},
	}}
	svc := New(&mockStorage{}, cfg, nil, logger)
	svc.newLocalTernClientFn = func(_, _, _ string, _ EnvironmentConfig) (tern.Client, error) {
		return nil, errors.New(`resolve DSN for orders/staging: read secret file /var/run/secrets/orders-dsn: ` +
			`get secret "arn:aws:secretsmanager:us-west-2:123456789012:secret:orders-dsn": AccessDenied: ` +
			`role arn:aws:iam::123456789012:role/schemabot is not authorized for orders-db.cluster-abc.us-west-2.rds.amazonaws.com`)
	}
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tern-health/orders/staging", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	var resp apitypes.ErrorResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp), "failed to decode response")
	assert.Equal(t, apitypes.ErrorResponse{
		Error:     ternHealthClientUnavailableMessage,
		ErrorCode: apitypes.ErrCodeEngineUnavailable,
	}, resp)
	for _, detail := range []string{"/var/run/secrets", "arn:aws", "123456789012", "rds.amazonaws.com"} {
		assert.NotContains(t, w.Body.String(), detail, "the unauthenticated response must not carry the failure's text")
		assert.Contains(t, logs.String(), detail, "the server log keeps the failure's text for triage")
	}
}

// SchemaBot remembers a failed client build for a few seconds, and a probe in
// that window gets the remembered failure, whose text wraps the first one's.
// That repeat probe answers with the same fixed message as the first, and the
// cause stays in the server log.
func TestTernHealthKeepsARememberedClientFailureInTheLog(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))
	cfg := &ServerConfig{Databases: map[string]DatabaseConfig{
		"orders": {
			Type:         storage.DatabaseTypeMySQL,
			Environments: map[string]EnvironmentConfig{"staging": {DSN: "root@tcp(localhost:3306)/orders"}},
		},
	}}
	svc := New(&mockStorage{}, cfg, nil, logger)
	fake := clock.NewFake(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	require.NoError(t, svc.SetClock(fake))
	resolver := newTernResolver()
	resolver.fail(errors.New("read secret file /var/run/secrets/orders-dsn: AccessDenied for orders-db.internal"))
	svc.newLocalTernClientFn = resolver.build
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	probe := func() *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tern-health/orders/staging", nil))
		return w
	}

	first := probe()
	fake.Advance(ternClientFailureTTL - time.Second)
	repeat := probe()

	require.Equal(t, int32(1), resolver.calls.Load(), "the repeat probe got the remembered failure, not a new build")
	for _, w := range []*httptest.ResponseRecorder{first, repeat} {
		assert.Equal(t, http.StatusServiceUnavailable, w.Code)
		var resp apitypes.ErrorResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp), w.Body.String())
		assert.Equal(t, apitypes.ErrorResponse{
			Error:     ternHealthClientUnavailableMessage,
			ErrorCode: apitypes.ErrCodeEngineUnavailable,
		}, resp)
		assert.NotContains(t, w.Body.String(), "cached failure")
	}
	var repeatLine string
	for line := range strings.Lines(logs.String()) {
		if strings.Contains(line, "cached failure from the last attempt") {
			repeatLine = line
		}
	}
	require.NotEmpty(t, repeatLine, "the repeat probe logs the remembered failure")
	assert.Contains(t, repeatLine, "tern health probe could not build the deployment's client")
	assert.Contains(t, repeatLine, "/var/run/secrets/orders-dsn", "the repeat probe's log line keeps the cause")
	assert.Contains(t, repeatLine, "deployment=orders")
	assert.Contains(t, repeatLine, "environment=staging")
}

// A remote deployment whose gRPC address cannot build a client logs nothing
// on the way to the health handler, so the handler's own log is the only
// record of why the probe answered 503. It names the deployment, the
// environment, and the cause, which the response leaves out.
func TestTernHealthLogsRemoteClientBuildFailure(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelError}))
	cfg := &ServerConfig{TernDeployments: TernConfig{"orders": {"staging": "orders-tern-host-without-port"}}}
	svc := New(&mockStorage{}, cfg, nil, logger)
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tern-health/orders/staging", nil)
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.NotContains(t, w.Body.String(), "orders-tern-host-without-port", "the unauthenticated response must not carry the address")
	require.Contains(t, logs.String(), "orders-tern-host-without-port", "the server log keeps the cause")
	assert.Contains(t, logs.String(), "tern health probe could not build the deployment's client")
	assert.Contains(t, logs.String(), "deployment=orders")
	assert.Contains(t, logs.String(), "environment=staging")
}
