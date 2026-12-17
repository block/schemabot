package serve

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/block/spirit/pkg/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/api"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
	"github.com/block/schemabot/pkg/tern"
)

// stubTernClient satisfies tern.Client for tests that only need a non-nil client
// to register; its methods are never invoked (no RPC is made).
type stubTernClient struct{ tern.Client }

// RegisterGRPC registers the Tern service on an embedder-supplied gRPC server,
// reusing the prebuilt data-plane client. This is the gRPC half of the embedding
// seam: a data plane attaches SchemaBot to its own server rather than letting
// Run own the listener.
func TestServerRegisterGRPCRegistersTernService(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	cfg := &api.ServerConfig{}
	store := mysqlstore.New(nil)
	srv := &Server{
		cfg:             cfg,
		dataPlaneClient: stubTernClient{},
		svc:             api.New(store, cfg, nil, logger),
		storage:         store,
		logger:          logger,
	}

	gs := grpc.NewServer()
	require.NoError(t, srv.RegisterGRPC(t.Context(), gs))

	_, ok := gs.GetServiceInfo()["tern.v1.Tern"]
	assert.True(t, ok, "RegisterGRPC must register the Tern service on the embedder's gRPC server")
}

// Prometheus metrics live on their own handler (served by Run on the dedicated
// metrics listener), not on the API handler an embedder mounts on its own mux.
func TestServerMetricsHandlerSeparateFromAPIHandler(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	cfg := &api.ServerConfig{}
	svc := api.New(mysqlstore.New(nil), cfg, nil, logger)

	webhook, err := buildWebhookRuntime(cfg, svc, logger)
	require.NoError(t, err)
	authz, err := buildServerAuthorizer(t.Context(), cfg, logger)
	require.NoError(t, err)
	telemetry, err := api.SetupTelemetry(logger)
	require.NoError(t, err)
	// SetupTelemetry installs global OTel providers; shut them down so state
	// does not leak into later tests.
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_ = telemetry.Shutdown(shutdownCtx)
	})

	srv := &Server{cfg: cfg, svc: svc, logger: logger, webhook: webhook, telemetry: telemetry, authz: authz}

	handler := srv.Handler()
	require.NotNil(t, handler)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	assert.Equal(t, http.StatusNotFound, rec.Code, "the API handler does not serve /metrics")

	metricsHandler := srv.MetricsHandler()
	require.NotNil(t, metricsHandler)

	rec = httptest.NewRecorder()
	metricsHandler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil))
	assert.Equal(t, http.StatusOK, rec.Code, "the metrics handler serves /metrics")
}

// Enabling auth.type: forward_auth wires the forward-auth authorizer into the
// real HTTP handler so the API enforces the read/write tiers per request: an
// unauthenticated caller is rejected, an authenticated read-tier caller cannot
// write, and an authenticated write-tier caller passes the auth gate. This
// exercises the full config → buildAuthorizer → middleware → tier path, not just
// the authorizer in isolation.
func TestForwardAuthEnforcedThroughServerHandler(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	cfg := &api.ServerConfig{
		Auth: api.AuthConfig{
			Type: "forward_auth",
			ForwardAuth: api.ForwardAuthSettings{
				// httptest's default RemoteAddr (192.0.2.1) falls in this range,
				// so it is the trusted proxy; other sources are untrusted.
				TrustedProxyCIDRs: []string{"192.0.2.0/24"},
				GroupsHeader:      "X-Forwarded-Capabilities",
				WriteGroups:       []string{"owners"},
			},
		},
	}
	svc := api.New(mysqlstore.New(nil), cfg, nil, logger)
	webhook, err := buildWebhookRuntime(cfg, svc, logger)
	require.NoError(t, err)
	authz, err := buildServerAuthorizer(t.Context(), cfg, logger)
	require.NoError(t, err)
	telemetry, err := api.SetupTelemetry(logger)
	require.NoError(t, err)
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_ = telemetry.Shutdown(shutdownCtx)
	})

	srv := &Server{cfg: cfg, svc: svc, logger: logger, webhook: webhook, telemetry: telemetry, authz: authz}
	handler := srv.Handler()

	const trusted = "192.0.2.1:1234"
	const untrusted = "203.0.113.5:1234"

	t.Run("unauthenticated request is rejected with 401", func(t *testing.T) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
		req.RemoteAddr = untrusted
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusUnauthorized, rec.Code)
	})

	t.Run("authenticated read-tier caller is denied a write with 403", func(t *testing.T) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", nil)
		req.RemoteAddr = trusted
		req.Header.Set("X-Forwarded-User", "alice")
		req.Header.Set("X-Forwarded-Capabilities", "readers")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusForbidden, rec.Code)
	})

	t.Run("authenticated write-tier caller is authorized and reaches the write handler", func(t *testing.T) {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", nil)
		req.RemoteAddr = trusted
		req.Header.Set("X-Forwarded-User", "bob")
		req.Header.Set("X-Forwarded-Capabilities", "owners")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		// The write is authorized — not rejected at auth — so it reaches the plan
		// handler, which rejects this empty body with 400. The contrast with the
		// read-tier caller above (403, blocked before the handler) is the proof
		// that a write-group member is permitted to perform the write.
		assert.Equal(t, http.StatusBadRequest, rec.Code)
	})
}

// A server configured with named API tokens resolves each token's secret
// reference at startup and enforces it on the real handler: no token is 401,
// a read token is refused a plan with 403 before the handler runs, and a write
// token reaches the plan handler, which rejects the empty body with 400.
func TestTokenAuthEnforcedThroughServerHandler(t *testing.T) {
	writeToken := strings.Repeat("w", 40)
	readToken := strings.Repeat("r", 40)
	t.Setenv("SCHEMABOT_TEST_WRITE_TOKEN", writeToken)
	t.Setenv("SCHEMABOT_TEST_READ_TOKEN", readToken)

	logger := slog.New(slog.DiscardHandler)
	cfg := &api.ServerConfig{
		Auth: api.AuthConfig{
			Type: "token",
			Tokens: []api.APITokenConfig{
				{Name: "laptop", Token: "env:SCHEMABOT_TEST_WRITE_TOKEN", Access: "write"},
				// No access level: a token is read-only unless granted write.
				{Name: "dashboard", Token: "env:SCHEMABOT_TEST_READ_TOKEN"},
			},
		},
	}
	require.NoError(t, cfg.Auth.Validate())
	svc := api.New(mysqlstore.New(nil), cfg, nil, logger)
	webhook, err := buildWebhookRuntime(cfg, svc, logger)
	require.NoError(t, err)
	authz, err := buildServerAuthorizer(t.Context(), cfg, logger)
	require.NoError(t, err)
	telemetry, err := api.SetupTelemetry(logger)
	require.NoError(t, err)
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
		defer cancel()
		_ = telemetry.Shutdown(shutdownCtx)
	})

	srv := &Server{cfg: cfg, svc: svc, logger: logger, webhook: webhook, telemetry: telemetry, authz: authz}
	handler := srv.Handler()

	serve := func(t *testing.T, method, path, token string) int {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), method, path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}

	assert.Equal(t, http.StatusUnauthorized, serve(t, http.MethodGet, "/api/status", ""), "no token")
	assert.Equal(t, http.StatusUnauthorized, serve(t, http.MethodPost, "/api/plan", strings.Repeat("x", 40)), "unknown token")
	assert.Equal(t, http.StatusForbidden, serve(t, http.MethodPost, "/api/plan", readToken), "read token on a write")
	assert.Equal(t, http.StatusBadRequest, serve(t, http.MethodPost, "/api/plan", writeToken), "write token reaches the plan handler")
}

// An embedder that passes a config straight to the server, skipping its own
// validation, still cannot start with an access level the validator refuses:
// "READ" must not become a write token.
func TestTokenAuthRefusesUnvalidatedAccessLevel(t *testing.T) {
	t.Setenv("SCHEMABOT_TEST_TOKEN", strings.Repeat("t", 40))
	cfg := &api.ServerConfig{Auth: api.AuthConfig{Type: "token", Tokens: []api.APITokenConfig{
		{Name: "laptop", Token: "env:SCHEMABOT_TEST_TOKEN", Access: "READ"},
	}}}
	_, err := buildServerAuthorizer(t.Context(), cfg, slog.New(slog.DiscardHandler))
	require.Error(t, err)
	assert.Contains(t, err.Error(), `access "READ"`)
}

// An embedder that passes the server a token list under any auth type other
// than token, including none at all, gets a startup error instead of a server
// whose tokens are ignored and whose API is left to that type's rules.
func TestTokensUnderAnotherAuthTypeStopStartup(t *testing.T) {
	t.Setenv("SCHEMABOT_TEST_TOKEN", strings.Repeat("t", 40))
	tokens := []api.APITokenConfig{{Name: "laptop", Token: "env:SCHEMABOT_TEST_TOKEN", Access: "write"}}
	for _, authType := range []string{"", "none", "oidc", "forward_auth"} {
		t.Run("type "+strconv.Quote(authType), func(t *testing.T) {
			cfg := &api.ServerConfig{Auth: api.AuthConfig{Type: authType, Tokens: tokens}}
			_, err := buildServerAuthorizer(t.Context(), cfg, slog.New(slog.DiscardHandler))
			require.Error(t, err)
			assert.Contains(t, err.Error(), "auth.tokens is set but auth.type is "+strconv.Quote(authType))
		})
	}
}

// A token whose secret reference does not resolve stops startup, so a missing
// secret never leaves the API open.
func TestTokenAuthRefusesUnresolvedSecret(t *testing.T) {
	cfg := &api.ServerConfig{Auth: api.AuthConfig{Type: "token", Tokens: []api.APITokenConfig{
		{Name: "laptop", Token: "env:SCHEMABOT_TEST_TOKEN_THAT_IS_NOT_SET"},
	}}}
	_, err := buildServerAuthorizer(t.Context(), cfg, slog.New(slog.DiscardHandler))
	require.Error(t, err)
	assert.Contains(t, err.Error(), `resolve API token "laptop"`)
}

// A freeze.groups member passes the forward-auth write gate and reaches the
// freeze handler, which rejects this empty body with 400, while every other
// admin write still refuses them with 403 in its handler.
func TestFreezeGroupAdmittedThroughServerHandler(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	cfg := &api.ServerConfig{
		Auth: api.AuthConfig{
			Type: "forward_auth",
			ForwardAuth: api.ForwardAuthSettings{
				TrustedProxyCIDRs: []string{"192.0.2.0/24"},
				GroupsHeader:      "X-Forwarded-Capabilities",
				WriteGroups:       []string{"owners"},
			},
		},
		Freeze: api.FreezeConfig{Groups: []string{"incident-commanders"}},
	}
	overrides := &approverRecordingOverrides{}
	svc := api.New(overrideStorage{Storage: mysqlstore.New(nil), overrides: overrides}, cfg, nil, logger)
	webhook, err := buildWebhookRuntime(cfg, svc, logger)
	require.NoError(t, err)
	authz, err := buildServerAuthorizer(t.Context(), cfg, logger)
	require.NoError(t, err)
	handler := (&Server{cfg: cfg, svc: svc, logger: logger, webhook: webhook, authz: authz}).Handler()

	post := func(path string) int {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, nil)
		req.RemoteAddr = "192.0.2.1:1234"
		req.Header.Set("X-Forwarded-User", "ida")
		req.Header.Set("X-Forwarded-Capabilities", "incident-commanders")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec.Code
	}
	assert.Equal(t, http.StatusBadRequest, post("/api/freezes"))
	assert.Equal(t, http.StatusForbidden, post("/api/settings"))
	// Approving an override is the third freeze write: the middleware admits
	// ida, the handler verifies her and reaches storage's approval.
	assert.Equal(t, http.StatusNotFound, post("/api/freezes/overrides/ovr-1/approve"))
	assert.Equal(t, "ida", overrides.approver)
}

// overrideStorage swaps in a fake override store so the approve route can
// reach storage without a database.
type overrideStorage struct {
	storage.Storage
	overrides storage.FreezeOverrideStore
}

func (s overrideStorage) FreezeOverrides() storage.FreezeOverrideStore { return s.overrides }

// approverRecordingOverrides holds one request asked for outside a pull
// request, records who approved it and then reports it gone.
type approverRecordingOverrides struct {
	storage.FreezeOverrideStore
	approver string
}

func (o *approverRecordingOverrides) Get(_ context.Context, identifier string) (*storage.FreezeOverrideRequest, error) {
	return &storage.FreezeOverrideRequest{Identifier: identifier, RequestedBy: "rita"}, nil
}

func (o *approverRecordingOverrides) Approve(_ context.Context, _, approver string) (*storage.FreezeOverrideRequest, error) {
	o.approver = approver
	return nil, storage.ErrFreezeOverrideNotFound
}

// Configuring the service-caller lane (trusted_gateway_spiffe +
// read_service_spiffe + caller_spiffe_header) wires all three settings through
// buildAuthorizer into the real HTTP handler: a listed caller arriving through
// a listed gateway under the configured header gets read access, and stays
// read-only. This proves the config-to-middleware plumbing end to end, so a
// dropped or swapped field in the authorizer construction fails behaviorally.
func TestForwardAuthServiceCallerLaneThroughServerHandler(t *testing.T) {
	const (
		gatewaySVID  = "spiffe://example.org/ns/service-ingress/sa/gateway"
		callerSVID   = "spiffe://example.org/ns/reporting/sa/reporting"
		callerHeader = "X-Custom-Caller-Id"
	)
	logger := slog.New(slog.DiscardHandler)
	cfg := &api.ServerConfig{
		Auth: api.AuthConfig{
			Type: "forward_auth",
			ForwardAuth: api.ForwardAuthSettings{
				TrustedProxySPIFFE:   []string{"spiffe://example.org/ns/ingress/sa/proxy"},
				WriteGroups:          []string{"owners"},
				TrustedGatewaySPIFFE: []string{gatewaySVID},
				ReadServiceSPIFFE:    []string{callerSVID},
				CallerSPIFFEHeader:   callerHeader,
			},
		},
	}
	svc := api.New(mysqlstore.New(nil), cfg, nil, logger)
	webhook, err := buildWebhookRuntime(cfg, svc, logger)
	require.NoError(t, err)
	authz, err := buildServerAuthorizer(t.Context(), cfg, logger)
	require.NoError(t, err)
	telemetry, err := api.SetupTelemetry(logger)
	require.NoError(t, err)
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_ = telemetry.Shutdown(shutdownCtx)
	})

	srv := &Server{cfg: cfg, svc: svc, logger: logger, webhook: webhook, telemetry: telemetry, authz: authz}
	handler := srv.Handler()

	gatewayRequest := func(t *testing.T, method, path string) *http.Request {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), method, path, nil)
		req.RemoteAddr = "203.0.113.5:1234"
		req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
		req.Header.Set(callerHeader, callerSVID)
		return req
	}

	t.Run("listed service caller passes the auth gate on a read", func(t *testing.T) {
		// The read is authorized — not rejected at auth — so it reaches the
		// pull handler, which rejects this empty body with 400.
		req := gatewayRequest(t, http.MethodPost, "/api/pull")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusBadRequest, rec.Code)
	})

	t.Run("service caller is denied a write with 403", func(t *testing.T) {
		req := gatewayRequest(t, http.MethodPost, "/api/plan")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "read-only")
	})

	t.Run("caller under the default header name is rejected when a custom header is configured", func(t *testing.T) {
		req := gatewayRequest(t, http.MethodGet, "/api/status")
		req.Header.Del(callerHeader)
		req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		assert.Equal(t, http.StatusUnauthorized, rec.Code)
	})
}

// Per-database operator scoping only works if the server wires the
// operator-group union from database config into the forward-auth middleware.
// This drives the real server handler with a caller who is in an operator
// group but no write group: the middleware must admit them to the write tier
// (the union wiring), the handler must allow their granted database and deny
// another — so a build that drops the union, or a handler that skips the
// scope check, fails behaviorally.
func TestForwardAuthOperatorScopingThroughServerHandler(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	cfg := &api.ServerConfig{
		Auth: api.AuthConfig{
			Type: "forward_auth",
			ForwardAuth: api.ForwardAuthSettings{
				// httptest's default RemoteAddr (192.0.2.1) falls in this range,
				// so it is the trusted proxy; other sources are untrusted.
				TrustedProxyCIDRs:    []string{"192.0.2.0/24"},
				GroupsHeader:         "X-Forwarded-Capabilities",
				WriteGroups:          []string{"owners"},
				OperatorEnvironments: []string{"staging"},
			},
		},
		Databases: map[string]api.DatabaseConfig{
			"payments": {
				Type: "mysql",
				Environments: map[string]api.EnvironmentConfig{
					"staging": {DSN: "root@tcp(localhost)/payments"},
				},
				OperatorGroups: []string{"payments-team"},
			},
			"orders": {
				Type: "mysql",
				Environments: map[string]api.EnvironmentConfig{
					"staging": {DSN: "root@tcp(localhost)/orders"},
				},
			},
		},
	}
	svc := api.New(mysqlstore.New(nil), cfg, nil, logger)
	webhook, err := buildWebhookRuntime(cfg, svc, logger)
	require.NoError(t, err)
	authz, err := buildServerAuthorizer(t.Context(), cfg, logger)
	require.NoError(t, err)
	telemetry, err := api.SetupTelemetry(logger)
	require.NoError(t, err)
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_ = telemetry.Shutdown(shutdownCtx)
	})

	srv := &Server{cfg: cfg, svc: svc, logger: logger, webhook: webhook, telemetry: telemetry, authz: authz}
	handler := srv.Handler()

	operatorRequest := func(t *testing.T, method, path, body string) *http.Request {
		t.Helper()
		req := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(body))
		req.RemoteAddr = "192.0.2.1:1234"
		req.Header.Set("X-Forwarded-User", "bob")
		req.Header.Set("X-Forwarded-Capabilities", "users,payments-team")
		return req
	}

	planBody := func(database string) string {
		return `{"database":"` + database + `","environment":"staging","type":"mysql","schema_files":{"default":{"files":{"t.sql":"CREATE TABLE t (id BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY)"}}}}`
	}

	t.Run("operator is admitted to the write tier and allowed on their granted database", func(t *testing.T) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, operatorRequest(t, http.MethodPost, "/api/plan", planBody("payments")))
		// Both authorization layers pass — middleware admission via the
		// operator-group union, handler scope via the payments grant — so the
		// request reaches plan execution, which fails downstream in this
		// harness (no engine wired). Any 401/403 means an auth layer denied.
		assert.NotEqual(t, http.StatusUnauthorized, rec.Code, "middleware must authenticate the operator: %s", rec.Body.String())
		assert.NotEqual(t, http.StatusForbidden, rec.Code, "both authorization layers must allow the granted database: %s", rec.Body.String())
	})

	t.Run("the same operator is denied another database at the handler", func(t *testing.T) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, operatorRequest(t, http.MethodPost, "/api/plan", planBody("orders")))
		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Contains(t, rec.Body.String(), "owners", "the denial names the write groups that could act instead")
	})

	t.Run("operator gets the read tier deployment-wide", func(t *testing.T) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, operatorRequest(t, http.MethodGet, "/api/databases", ""))
		assert.Equal(t, http.StatusOK, rec.Code)
	})
}

// A GitHub App ID that resolves to something other than a non-negative integer
// fails server startup with an error naming the setting, instead of the server
// coming up with the webhook endpoint quietly disabled. Every other way the
// credentials are unusable — not configured at all, the placeholder 0 the
// deployment templates seed before an App exists, or a secret reference that
// does not resolve yet — still starts the server, with the webhook endpoint
// answering 503 until the credentials arrive.
func TestBuildWebhookRuntimeGitHubAppID(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)

	t.Run("malformed app-id fails startup", func(t *testing.T) {
		cfg := &api.ServerConfig{GitHub: api.GitHubConfig{AppID: "abc", PrivateKey: "some-key", WebhookSecret: "secret"}}
		svc := api.New(mysqlstore.New(nil), cfg, nil, logger)

		_, err := buildWebhookRuntime(cfg, svc, logger)
		require.ErrorIs(t, err, api.ErrInvalidGitHubAppID)
		assert.Contains(t, err.Error(), "github: app-id must be a positive integer")
		assert.NotContains(t, err.Error(), "abc", "the resolved value must not appear in the error")
	})

	startsDisabled := func(t *testing.T, cfg *api.ServerConfig) {
		t.Helper()
		svc := api.New(mysqlstore.New(nil), cfg, nil, logger)

		runtime, err := buildWebhookRuntime(cfg, svc, logger)
		require.NoError(t, err)
		require.NotNil(t, runtime.handler)

		rec := httptest.NewRecorder()
		runtime.handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", nil))
		assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	}

	t.Run("unset app-id starts with the webhook endpoint disabled", func(t *testing.T) {
		t.Setenv("GITHUB_APP_ID", "")
		startsDisabled(t, &api.ServerConfig{})
	})

	t.Run("placeholder zero app-id starts with the webhook endpoint disabled", func(t *testing.T) {
		startsDisabled(t, &api.ServerConfig{GitHub: api.GitHubConfig{AppID: "0", PrivateKey: "some-key", WebhookSecret: "secret"}})
	})

	t.Run("unresolvable app-id reference starts with the webhook endpoint disabled", func(t *testing.T) {
		nonexistent := filepath.Join(t.TempDir(), "nonexistent-app-id")
		startsDisabled(t, &api.ServerConfig{GitHub: api.GitHubConfig{AppID: "file:" + nonexistent, PrivateKey: "some-key", WebhookSecret: "secret"}})
	})
}

// startupFinderCountingApplies counts the terminal outcome finders a startup
// pass asks storage for. Every finder comes back empty.
type startupFinderCountingApplies struct {
	storage.ApplyStore
	missingSummary, inProgress, unpublished int
}

func (s *startupFinderCountingApplies) FindMissingSummaryComment(context.Context, time.Duration, int) ([]*storage.Apply, error) {
	s.missingSummary++
	return nil, nil
}

func (s *startupFinderCountingApplies) FindTerminalWithInProgressCheck(context.Context, int) ([]*storage.Apply, error) {
	s.inProgress++
	return nil, nil
}

func (s *startupFinderCountingApplies) FindTerminalWithUnpublishedCheck(context.Context, time.Duration, int64, int) ([]*storage.Apply, error) {
	s.unpublished++
	return nil, nil
}

type startupFinderCountingStorage struct {
	storage.Storage
	applies *startupFinderCountingApplies
}

func (s *startupFinderCountingStorage) Applies() storage.ApplyStore { return s.applies }

// Every replica of a rolling deploy runs the startup repair within seconds of
// the others, in single-App and in multi-App mode. The repair it is wired with
// posts missing summaries and completes in-progress checks, and leaves the
// republish of unpublished outcomes to the webhook reconcile pass.
func TestBuildWebhookRuntimeStartupRepairLeavesUnpublishedOutcomesToTheReconcilePass(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	for name, cfg := range map[string]*api.ServerConfig{
		"single App": {GitHub: api.GitHubConfig{AppID: "123", PrivateKey: "some-key", WebhookSecret: "secret"}},
		"multi App":  {Apps: map[string]api.GitHubAppConfig{"a": {AppID: "1001", PrivateKey: "k", WebhookSecret: "s"}}},
	} {
		t.Run(name, func(t *testing.T) {
			store := mysqlstore.New(nil)
			applies := &startupFinderCountingApplies{ApplyStore: store.Applies()}
			svc := api.New(&startupFinderCountingStorage{Storage: store, applies: applies}, cfg, nil, logger)
			runtime, err := buildWebhookRuntime(cfg, svc, logger)
			require.NoError(t, err)
			require.NotNil(t, runtime.reconcileTerminalApplyOutcomes, "the runtime runs a startup repair")

			runtime.reconcileTerminalApplyOutcomes(t.Context())

			assert.Equal(t, 1, applies.missingSummary, "the startup repair posts missing summaries")
			assert.Equal(t, 1, applies.inProgress, "the startup repair completes in-progress checks")
			assert.Zero(t, applies.unpublished, "the startup repair leaves unpublished outcomes to the reconcile pass")
		})
	}
}

// A server with GitHub App credentials but an empty webhook secret could never
// prove a delivery came from GitHub, so it refuses to start in single-App and
// in multi-App mode rather than serving the webhook endpoint unverified.
func TestBuildWebhookRuntimeRefusesEmptyWebhookSecret(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)

	t.Run("single App", func(t *testing.T) {
		cfg := &api.ServerConfig{GitHub: api.GitHubConfig{AppID: "123", PrivateKey: "some-key", WebhookSecret: ""}}
		_, err := buildWebhookRuntime(cfg, api.New(mysqlstore.New(nil), cfg, nil, logger), logger)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "webhook secret is empty")
	})

	t.Run("multi App", func(t *testing.T) {
		cfg := &api.ServerConfig{Apps: map[string]api.GitHubAppConfig{"a": {AppID: "1001", PrivateKey: "k", WebhookSecret: ""}}}
		_, err := buildWebhookRuntime(cfg, api.New(mysqlstore.New(nil), cfg, nil, logger), logger)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "webhook secret resolved to empty value")
	})

	t.Run("single App rotating to an empty repo-webhook secret", func(t *testing.T) {
		t.Setenv("SCHEMABOT_TEST_REPO_WEBHOOK_SECRET", "")
		cfg := &api.ServerConfig{GitHub: api.GitHubConfig{
			AppID: "123", PrivateKey: "some-key", WebhookSecret: "secret",
			RepoWebhookSecret: "env:SCHEMABOT_TEST_REPO_WEBHOOK_SECRET", PreviousRepoWebhookSecret: "old-repo-secret",
		}}
		_, err := buildWebhookRuntime(cfg, api.New(mysqlstore.New(nil), cfg, nil, logger), logger)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "github.repo-webhook-secret resolved to an empty value")
	})

	t.Run("single App with a previous webhook secret that resolves to empty", func(t *testing.T) {
		t.Setenv("SCHEMABOT_TEST_OLD_WEBHOOK_SECRET", "")
		cfg := &api.ServerConfig{GitHub: api.GitHubConfig{
			AppID: "123", PrivateKey: "some-key", WebhookSecret: "secret",
			PreviousWebhookSecret: "env:SCHEMABOT_TEST_OLD_WEBHOOK_SECRET",
		}}
		_, err := buildWebhookRuntime(cfg, api.New(mysqlstore.New(nil), cfg, nil, logger), logger)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "previous-webhook-secret is set but resolved to an empty value")
	})

	t.Run("multi App with a previous repo-webhook secret", func(t *testing.T) {
		cfg := &api.ServerConfig{Apps: map[string]api.GitHubAppConfig{"a": {
			AppID: "1001", PrivateKey: "k", WebhookSecret: "s", PreviousRepoWebhookSecret: "old-repo-secret",
		}}}
		_, err := buildWebhookRuntime(cfg, api.New(mysqlstore.New(nil), cfg, nil, logger), logger)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "repository webhooks are not served when apps: is configured")
	})
}

// A server configured mid-rotation accepts a delivery signed with the secret
// being rotated out, in single-App mode for App and repository webhooks and in
// multi-App mode, and still refuses one signed with any other secret or not
// signed at all. The delivery goes through the handler the runtime builds, so
// the test covers the startup wiring from config to handler and not only the
// handler options: the server never builds a handler that skips verification.
func TestBuildWebhookRuntimeAcceptsTheSecretBeingRotatedOut(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	// A ping is authenticated and then ignored, so it needs no storage.
	body := []byte(`{"zen":"Keep it logically awesome."}`)
	sign := func(secret string) string {
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write(body)
		return "sha256=" + hex.EncodeToString(mac.Sum(nil))
	}

	tests := []struct {
		name    string
		cfg     *api.ServerConfig
		headers map[string]string
	}{
		{
			name: "single App",
			cfg: &api.ServerConfig{GitHub: api.GitHubConfig{
				AppID: "123", PrivateKey: "some-key", WebhookSecret: "new-secret", PreviousWebhookSecret: "old-secret",
			}},
		},
		{
			name: "single App repository webhook",
			cfg: &api.ServerConfig{GitHub: api.GitHubConfig{
				AppID: "123", PrivateKey: "some-key", WebhookSecret: "app-secret",
				RepoWebhookSecret: "new-secret", PreviousRepoWebhookSecret: "old-secret",
			}},
			headers: map[string]string{"X-GitHub-Hook-Installation-Target-Type": "repository"},
		},
		{
			name: "multi App",
			cfg: &api.ServerConfig{Apps: map[string]api.GitHubAppConfig{"a": {
				AppID: "1001", PrivateKey: "k", WebhookSecret: "new-secret", PreviousWebhookSecret: "old-secret",
			}}},
			headers: map[string]string{
				"X-GitHub-Hook-Installation-Target-Type": "integration",
				"X-GitHub-Hook-Installation-Target-ID":   "1001",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rt, err := buildWebhookRuntime(tc.cfg, api.New(mysqlstore.New(nil), tc.cfg, nil, logger), logger)
			require.NoError(t, err)
			for signWith, wantCode := range map[string]int{
				"new-secret":   http.StatusOK,
				"old-secret":   http.StatusOK,
				"other-secret": http.StatusUnauthorized,
				"":             http.StatusUnauthorized,
			} {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/webhook", strings.NewReader(string(body)))
				req.Header.Set("X-GitHub-Event", "ping")
				if signWith != "" {
					req.Header.Set("X-Hub-Signature-256", sign(signWith))
				}
				for k, v := range tc.headers {
					req.Header.Set(k, v)
				}
				rec := httptest.NewRecorder()
				rt.handler.ServeHTTP(rec, req)
				assert.Equal(t, wantCode, rec.Code, "delivery signed with %s", signWith)
			}
		})
	}
}

// staticStorageSchemaService stands in for the adapter bound to an instance's
// own storage, answering with a report no other source could have produced.
type staticStorageSchemaService struct{ database string }

func (s staticStorageSchemaService) StorageSchemaPlan(context.Context, *ternv1.StorageSchemaPlanRequest) (*ternv1.StorageSchemaPlanResponse, error) {
	return &ternv1.StorageSchemaPlanResponse{Report: &ternv1.StorageSchemaReport{Database: s.database}}, nil
}

func (s staticStorageSchemaService) StorageSchemaApply(context.Context, *ternv1.StorageSchemaApplyRequest) (*ternv1.StorageSchemaApplyResponse, error) {
	return &ternv1.StorageSchemaApplyResponse{
		Planned:   &ternv1.StorageSchemaReport{Database: s.database},
		Remaining: &ternv1.StorageSchemaReport{Database: s.database},
	}, nil
}

// The gRPC endpoint answers for this instance's own storage only when
// RegisterGRPC hands the adapter to the Tern server. Registering the service
// and then dropping the option leaves a data plane that is reachable, healthy,
// and refuses every storage schema request as Unimplemented — which a caller
// reads as a release too old to serve them, and an operator chases as a version
// skew that does not exist. So the RPC is driven over a real connection, and
// both wirings are checked: with an adapter the instance's own report comes
// back, and without one the refusal is the Unimplemented that means what it
// says.
func TestServerRegisterGRPCThreadsStorageSchemaService(t *testing.T) {
	const database = "schemabot_storage_fixture"
	for _, tc := range []struct {
		name          string
		storageSchema tern.StorageSchemaService
		wantCode      codes.Code
	}{
		{name: "adapter registered", storageSchema: staticStorageSchemaService{database: database}, wantCode: codes.OK},
		{name: "no adapter", wantCode: codes.Unimplemented},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := slog.New(slog.DiscardHandler)
			cfg := &api.ServerConfig{}
			store := mysqlstore.New(nil)
			srv := &Server{
				cfg:             cfg,
				dataPlaneClient: stubTernClient{},
				svc:             api.New(store, cfg, nil, logger),
				storage:         store,
				logger:          logger,
				storageSchema:   tc.storageSchema,
			}

			client := dialRegisteredTernServer(t, srv)
			resp, err := client.StorageSchemaPlan(t.Context(), &ternv1.StorageSchemaPlanRequest{})

			require.Equal(t, tc.wantCode, status.Code(err), "unexpected gRPC code (error: %v)", err)
			if tc.wantCode != codes.OK {
				return
			}
			require.NoError(t, err)
			assert.Equal(t, database, resp.GetReport().GetDatabase(),
				"the plan must come from the adapter bound to this instance's storage")
		})
	}
}

// driverPoolsStorage is storage whose driver pools answer
// ListLive with fixed servers.
type driverPoolsStorage struct {
	storage.Storage
	servers []*storage.DriverPool
}

func (s driverPoolsStorage) DriverPools() storage.DriverPoolStore {
	return liveDriverPools{servers: s.servers}
}

type liveDriverPools struct {
	storage.DriverPoolStore
	servers []*storage.DriverPool
}

func (s liveDriverPools) ListLive(context.Context) ([]*storage.DriverPool, error) {
	return s.servers, nil
}

// A control plane checks a deferred apply against what this instance reports
// over gRPC, so the registration an embedder gets reports the live servers of
// its own storage and the max_drivers_per_apply its own drivers run one apply
// under, the default when the config leaves it unset.
func TestServerRegisterGRPCReportsDriverCapacity(t *testing.T) {
	for _, tc := range []struct {
		name               string
		maxDriversPerApply int
		want               int32
	}{
		{name: "configured", maxDriversPerApply: 6, want: 6},
		{name: "unset", want: storage.DefaultMaxDriversPerApply},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logger := slog.New(slog.DiscardHandler)
			cfg := &api.ServerConfig{MaxDriversPerApply: tc.maxDriversPerApply}
			store := driverPoolsStorage{servers: []*storage.DriverPool{
				{ServerID: "host-a/1/operator", Drivers: 4},
			}}
			srv := &Server{
				cfg:             cfg,
				dataPlaneClient: stubTernClient{},
				svc:             api.New(mysqlstore.New(nil), cfg, nil, logger),
				storage:         store,
				logger:          logger,
			}

			resp, err := dialRegisteredTernServer(t, srv).DriverCapacity(t.Context(), &ternv1.DriverCapacityRequest{})

			require.NoError(t, err)
			assert.Equal(t, int32(1), resp.GetLiveServers())
			assert.Equal(t, int32(4), resp.GetDrivers())
			assert.Equal(t, int32(3), resp.GetDeferredCutoverDrivers())
			assert.Equal(t, tc.want, resp.GetMaxDriversPerApply())
		})
	}
}

// dialRegisteredTernServer serves srv's own RegisterGRPC registration on a
// loopback listener and returns a client for it, so what is exercised is the
// registration an embedder gets rather than a hand-built server.
func dialRegisteredTernServer(t *testing.T, srv *Server) ternv1.TernClient {
	t.Helper()

	gs := grpc.NewServer()
	require.NoError(t, srv.RegisterGRPC(t.Context(), gs))

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "localhost:0")
	require.NoError(t, err)
	go func() {
		_ = gs.Serve(lis)
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() {
		utils.CloseAndLog(conn)
		gs.Stop()
	})
	return ternv1.NewTernClient(conn)
}
