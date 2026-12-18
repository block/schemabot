package auth_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/block/schemabot/pkg/auth"
)

const (
	trustedCIDR   = "192.0.2.0/24"
	trustedIPAddr = "192.0.2.10:443"
	untrustedAddr = "203.0.113.5:443"
	ingressSVID   = "spiffe://example.org/ns/ingress/sa/proxy"
	gatewaySVID   = "spiffe://example.org/ns/service-ingress/sa/gateway"
	callerSVID    = "spiffe://example.org/ns/reporting/sa/reporting"
)

// serviceCallerConfig returns a forward-auth config with both lanes enabled:
// the identity-header proxy for humans and a caller-forwarding gateway for
// read-only service callers.
func serviceCallerConfig() auth.ForwardAuthConfig {
	return auth.ForwardAuthConfig{
		TrustedProxySPIFFE:   []string{ingressSVID},
		WriteGroups:          []string{"ops"},
		TrustedGatewaySPIFFE: []string{gatewaySVID},
		ReadServiceSPIFFE:    []string{callerSVID},
	}
}

// newForwardAuth builds a forward-auth authorizer around a handler that records
// the authenticated user, and returns both so tests can assert the response and
// the resolved identity.
func newForwardAuth(t *testing.T, cfg auth.ForwardAuthConfig) (http.Handler, *capturedUser) {
	t.Helper()
	authz, err := auth.NewForwardAuthAuthorizer(cfg, nil)
	require.NoError(t, err)
	captured := &capturedUser{}
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captured.user = auth.UserFromContext(r.Context())
		_, captured.verified = auth.VerifiedSubject(r.Context())
		w.WriteHeader(http.StatusOK)
	})
	return authz.Middleware(inner), captured
}

type capturedUser struct {
	user     *auth.User
	verified bool
}

func TestForwardAuth_IdentityProvenance(t *testing.T) {
	tests := []struct {
		name       string
		remoteAddr string
		trusted    string
		verified   bool
	}{
		{name: "proxy", remoteAddr: trustedIPAddr, trusted: trustedCIDR, verified: true},
		{name: "loopback", remoteAddr: "127.0.0.1:52000", trusted: "127.0.0.0/8", verified: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler, captured := newForwardAuth(t, auth.ForwardAuthConfig{
				TrustedProxyCIDRs: []string{tc.trusted},
				WriteGroups:       []string{"ops"},
			})
			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/apply", nil)
			req.RemoteAddr = tc.remoteAddr
			req.Header.Set("X-Forwarded-User", "alice")
			req.Header.Set("X-Forwarded-Groups", "ops")
			rec := httptest.NewRecorder()

			handler.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			assert.Equal(t, tc.verified, captured.verified)
		})
	}
}

func TestNewForwardAuthAuthorizer_RequiresTrustAnchor(t *testing.T) {
	_, err := auth.NewForwardAuthAuthorizer(auth.ForwardAuthConfig{
		WriteGroups: []string{"ops"},
	}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "trust anchor")
}

func TestNewForwardAuthAuthorizer_RejectsBadCIDR(t *testing.T) {
	_, err := auth.NewForwardAuthAuthorizer(auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{"not-a-cidr"},
	}, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "trusted_proxy_cidr")
}

func TestForwardAuth_UntrustedSourceDenied(t *testing.T) {
	handler, captured := newForwardAuth(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"ops"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-User", "alice")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	// A request that did not come through the trusted proxy is rejected before
	// any forwarded identity header is honored.
	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Nil(t, captured.user)
}

// newForwardAuthWithLogs is newForwardAuth with a logger that records the
// authorizer's output, so tests can assert on denial-log contents.
func newForwardAuthWithLogs(t *testing.T, cfg auth.ForwardAuthConfig) (http.Handler, *bytes.Buffer) {
	t.Helper()
	var logs bytes.Buffer
	authz, err := auth.NewForwardAuthAuthorizer(cfg, slog.New(slog.NewTextHandler(&logs, nil)))
	require.NoError(t, err)
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return authz.Middleware(inner), &logs
}

func TestForwardAuth_UntrustedProxyDenialLogsArrivingXFCCIdentities(t *testing.T) {
	// An operator triaging an untrusted-proxy denial needs to see which URI
	// identities were present in the XFCC header, so they can tell a missing
	// trust anchor apart from a caller that forwarded no identity. The log
	// carries the parsed URI values — never the raw header, so the logged
	// content stays bounded and structured no matter what the caller sent.
	handler, logs := newForwardAuthWithLogs(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs:  []string{trustedCIDR},
		TrustedProxySPIFFE: []string{ingressSVID},
		WriteGroups:        []string{"ops"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = trustedIPAddr
	req.Header.Set("X-Forwarded-Client-Cert",
		`Hash=abc123;URI=spiffe://example.org/ns/gateway/sa/other-gateway,By=spiffe://example.org/ns/schemabot/sa/schemabot;URI="spiffe://example.org/ns/caller/sa/service"`)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	logged := logs.String()
	assert.Contains(t, logged, "did not arrive through the trusted proxy")
	assert.Contains(t, logged, "spiffe://example.org/ns/gateway/sa/other-gateway")
	assert.Contains(t, logged, "spiffe://example.org/ns/caller/sa/service")
	assert.Contains(t, logged, "xfcc_uri_count=2")
	assert.NotContains(t, logged, "Hash=abc123")
}

func TestForwardAuth_UntrustedProxyDenialLogsZeroXFCCIdentities(t *testing.T) {
	// A denial with no XFCC header logs a zero identity count, telling the
	// operator no URI identity was forwarded at all — a routing or mesh
	// problem, not a trust-anchor mismatch.
	handler, logs := newForwardAuthWithLogs(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"ops"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = untrustedAddr
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Contains(t, logs.String(), "xfcc_uri_count=0")
}

func TestForwardAuth_UntrustedProxyDenialClampsLoggedXFCCIdentities(t *testing.T) {
	// A hostile caller can stuff arbitrarily many URI values into a synthetic
	// XFCC header; the denial log clamps the listed identities while still
	// reporting the true total, so log lines stay bounded without hiding the
	// flood.
	handler, logs := newForwardAuthWithLogs(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"ops"},
	})

	elements := make([]string, 10)
	for i := range elements {
		elements[i] = fmt.Sprintf("URI=spiffe://example.org/ns/flood/sa/svc-%d", i)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert", strings.Join(elements, ","))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	logged := logs.String()
	assert.Contains(t, logged, "xfcc_uri_count=10")
	assert.Contains(t, logged, "spiffe://example.org/ns/flood/sa/svc-7")
	assert.NotContains(t, logged, "spiffe://example.org/ns/flood/sa/svc-8")
	assert.NotContains(t, logged, "spiffe://example.org/ns/flood/sa/svc-9")
}

func TestForwardAuth_UntrustedProxyDenialTruncatesOversizedXFCCIdentity(t *testing.T) {
	// The count clamp alone would still let a single synthetic multi-hundred-KB
	// URI value bloat every denial line; each logged value is also truncated to
	// a fixed byte bound, marked so the operator can tell it was cut.
	handler, logs := newForwardAuthWithLogs(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"ops"},
	})

	huge := "spiffe://example.org/ns/flood/sa/" + strings.Repeat("x", 4096)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert", `URI="`+huge+`"`)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	logged := logs.String()
	assert.Contains(t, logged, "xfcc_uri_count=1")
	assert.Contains(t, logged, "spiffe://example.org/ns/flood/sa/x", "a recognizable prefix survives for triage")
	assert.Contains(t, logged, "…", "the truncation is marked")
	assert.NotContains(t, logged, huge, "the full oversized value is never logged")
	assert.Less(t, len(logged), 2048, "the denial line stays bounded")
}

func TestNewForwardAuthAuthorizer_GatewayRequiresReadServiceCallers(t *testing.T) {
	cfg := serviceCallerConfig()
	cfg.ReadServiceSPIFFE = nil
	_, err := auth.NewForwardAuthAuthorizer(cfg, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "read_service_spiffe")
}

func TestNewForwardAuthAuthorizer_ReadServiceCallersRequireGateway(t *testing.T) {
	cfg := serviceCallerConfig()
	cfg.TrustedGatewaySPIFFE = nil
	_, err := auth.NewForwardAuthAuthorizer(cfg, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "trusted_gateway_spiffe")
}

func TestNewForwardAuthAuthorizer_RejectsGatewayLaneWithCIDROnlyTrust(t *testing.T) {
	// Under CIDR-only proxy trust the gateway lane can never authenticate
	// anyone — an in-CIDR gateway request is treated as the identity-header
	// proxy and an out-of-CIDR one is refused by the CIDR gate — so the
	// combination is a startup error, not a silently dead lane.
	cfg := serviceCallerConfig()
	cfg.TrustedProxySPIFFE = nil
	cfg.TrustedProxyCIDRs = []string{trustedCIDR}
	_, err := auth.NewForwardAuthAuthorizer(cfg, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "SPIFFE-anchored proxy trust")
}

func TestNewForwardAuthAuthorizer_WhitespaceOnlyGatewayEntriesFailClosed(t *testing.T) {
	// Entries that trim to empty do not count as configuration: a gateway list
	// of blanks leaves the callers without a vouching gateway, which is the
	// same fail-closed startup error as omitting the list.
	cfg := serviceCallerConfig()
	cfg.TrustedGatewaySPIFFE = []string{"   "}
	_, err := auth.NewForwardAuthAuthorizer(cfg, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "trusted_gateway_spiffe")
}

func TestNewForwardAuthAuthorizer_RejectsProxyGatewayOverlap(t *testing.T) {
	// A single peer cannot be both the identity-header proxy and a
	// caller-forwarding gateway: the two lanes trust different headers, so an
	// overlapping SPIFFE ID is an ambiguous configuration that must fail at
	// startup rather than silently picking a lane.
	cfg := serviceCallerConfig()
	cfg.TrustedGatewaySPIFFE = []string{ingressSVID}
	_, err := auth.NewForwardAuthAuthorizer(cfg, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "both trusted_proxy_spiffe and trusted_gateway_spiffe")
}

func TestForwardAuth_GatewayServiceCallerReadAllowed(t *testing.T) {
	// A service calling as itself arrives through a caller-forwarding gateway:
	// the XFCC leaf is the gateway and the caller's verified SPIFFE ID rides in
	// the caller header. A listed caller gets read access with the SPIFFE ID as
	// its subject, and any user/groups headers on the request are ignored —
	// this lane never grants group-derived privileges.
	handler, captured := newForwardAuth(t, serviceCallerConfig())

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
	req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
	req.Header.Set("X-Forwarded-User", "mallory")
	req.Header.Set("X-Forwarded-Groups", "ops")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, captured.user)
	assert.Equal(t, callerSVID, captured.user.Subject)
	assert.Empty(t, captured.user.Groups)
}

func TestForwardAuth_GatewayServiceCallerCustomHeader(t *testing.T) {
	// A deployment whose gateway forwards the caller identity under a
	// different header name configures caller_spiffe_header; the default
	// header is then ignored.
	cfg := serviceCallerConfig()
	cfg.CallerSPIFFEHeader = "X-Custom-Caller-Id"
	handler, captured := newForwardAuth(t, cfg)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
	req.Header.Set("X-Custom-Caller-Id", callerSVID)
	req.Header.Set("X-Forwarded-Caller-Spiffe-Id", "spiffe://example.org/ns/other/sa/other")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, captured.user)
	assert.Equal(t, callerSVID, captured.user.Subject)
}

func TestForwardAuth_GatewayServiceCallerReadOnlyPOSTAllowed(t *testing.T) {
	// Read-only POST endpoints (the explicit readPaths set) are part of the
	// read tier, so a listed service caller can use them.
	handler, captured := newForwardAuth(t, serviceCallerConfig())

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/pull", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
	req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, captured.user)
	assert.Equal(t, callerSVID, captured.user.Subject)
}

func TestForwardAuth_GatewayServiceCallerUnlistedDenied(t *testing.T) {
	// A caller forwarded by a trusted gateway but absent from
	// read_service_spiffe is denied: gateway trust vouches for who the caller
	// is, not that the caller is allowed in.
	handler, captured := newForwardAuth(t, serviceCallerConfig())

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
	req.Header.Set("X-Forwarded-Caller-Spiffe-Id", "spiffe://example.org/ns/other/sa/other")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusForbidden, rec.Code)
	assert.Nil(t, captured.user)
}

func TestForwardAuth_GatewayServiceCallerWriteDenied(t *testing.T) {
	// Service callers are read-only by design: even a listed caller is denied
	// write-tier and control-tier endpoints with an explicit read-only
	// message, so an operator triaging the denial sees a policy decision, not
	// a trust failure. Configured control groups do not open the control tier
	// to service callers.
	cfg := serviceCallerConfig()
	cfg.ControlGroups = []string{"payments-control"}
	for _, path := range []string{"/api/plan", "/api/stop"} {
		t.Run(path, func(t *testing.T) {
			handler, captured := newForwardAuth(t, cfg)

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, nil)
			req.RemoteAddr = untrustedAddr
			req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
			req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			assert.Equal(t, http.StatusForbidden, rec.Code)
			assert.Contains(t, rec.Body.String(), "read-only")
			assert.Nil(t, captured.user)
		})
	}
}

func TestForwardAuth_GatewayMissingCallerIdentityDenied(t *testing.T) {
	// A request from a trusted gateway with no forwarded caller identity is
	// denied rather than falling back to any other lane: the gateway vouched
	// for the transport but forwarded no caller, so there is nobody to
	// authorize.
	handler, captured := newForwardAuth(t, serviceCallerConfig())

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Nil(t, captured.user)
}

func TestForwardAuth_GatewayBlankCallerIdentityDenied(t *testing.T) {
	// A present-but-blank caller header is the same as no caller identity:
	// there is nobody to authorize, so the request is denied.
	handler, captured := newForwardAuth(t, serviceCallerConfig())

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
	req.Header.Set("X-Forwarded-Caller-Spiffe-Id", "   ")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Nil(t, captured.user)
}

func TestForwardAuth_GatewayLaneGatedByTrustedCIDR(t *testing.T) {
	// Configured trusted_proxy_cidrs gate the gateway lane like everything
	// else: XFCC is a spoofable header, so a gateway SVID is honored only from
	// inside the trusted networks. From inside, the lane works as usual.
	cfg := serviceCallerConfig()
	cfg.TrustedProxyCIDRs = []string{trustedCIDR}

	t.Run("gateway SVID claimed from outside the CIDR is refused", func(t *testing.T) {
		handler, captured := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
		req.RemoteAddr = untrustedAddr
		req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
		req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		assert.Contains(t, rec.Body.String(), "trusted authenticating proxy",
			"the forged claim falls through to the standard untrusted-proxy denial")
		assert.Nil(t, captured.user)
	})

	t.Run("gateway caller from inside the CIDR is allowed", func(t *testing.T) {
		handler, captured := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
		req.RemoteAddr = trustedIPAddr
		req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
		req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		require.NotNil(t, captured.user)
		assert.Equal(t, callerSVID, captured.user.Subject)
	})
}

func TestForwardAuth_GatewayMatchedFromMultiElementXFCCChain(t *testing.T) {
	// An XFCC header carries one element per certificate in the chain. A
	// gateway whose SVID rides in a later chain element — behind the mesh
	// sidecar's own element — is still recognized: every URI in the chain is
	// checked against the gateway list.
	handler, captured := newForwardAuth(t, serviceCallerConfig())

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert",
		`By=spiffe://example.org/ns/schemabot/sa/schemabot;URI=spiffe://example.org/ns/sidecar/sa/sidecar,Hash=abc123;URI="`+gatewaySVID+`"`)
	req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, captured.user)
	assert.Equal(t, callerSVID, captured.user.Subject)
}

func TestForwardAuth_MultipleConfiguredGatewaysHonored(t *testing.T) {
	// A deployment can trust more than one caller-forwarding gateway (for
	// example one per source mesh); a caller arriving through any listed
	// gateway is honored.
	secondGatewaySVID := "spiffe://example.org/ns/partner-ingress/sa/gateway"
	cfg := serviceCallerConfig()
	cfg.TrustedGatewaySPIFFE = append(cfg.TrustedGatewaySPIFFE, secondGatewaySVID)
	handler, captured := newForwardAuth(t, cfg)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert", "URI="+secondGatewaySVID)
	req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, captured.user)
	assert.Equal(t, callerSVID, captured.user.Subject)
}

func TestForwardAuth_EscapedQuoteInXFCCValueDoesNotDropURIs(t *testing.T) {
	// Envoy escapes embedded quotes inside quoted XFCC values as \" — a
	// certificate Subject containing an escaped quote must not desync the
	// header tokenizer, or a trusted SPIFFE ID later in the header would be
	// dropped and the request wrongly denied.
	handler, captured := newForwardAuth(t, auth.ForwardAuthConfig{
		TrustedProxySPIFFE: []string{ingressSVID},
		WriteGroups:        []string{"ops"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert",
		`Subject="CN=\"quoted, name\";OU=x";URI="`+ingressSVID+`"`)
	req.Header.Set("X-Forwarded-User", "alice")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, captured.user)
	assert.Equal(t, "alice", captured.user.Subject)
}

func TestForwardAuth_ForgedCallerHeaderWithoutGatewayDenied(t *testing.T) {
	// A caller header on a request that did not arrive through a listed
	// gateway is spoofed input: the request falls through to the standard
	// untrusted-proxy denial no matter what identity the header claims.
	handler, captured := newForwardAuth(t, serviceCallerConfig())

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Nil(t, captured.user)
}

func TestForwardAuth_TrustedProxyWinsOverCallerHeader(t *testing.T) {
	// The identity-header proxy always wins: a request that provably arrived
	// through it authenticates as the forwarded user, and a stray caller
	// header is ignored rather than switching the request to the service lane.
	handler, captured := newForwardAuth(t, serviceCallerConfig())

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
	req.RemoteAddr = untrustedAddr
	req.Header.Set("X-Forwarded-Client-Cert", "URI="+ingressSVID)
	req.Header.Set("X-Forwarded-User", "alice")
	req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, captured.user)
	assert.Equal(t, "alice", captured.user.Subject)
}

func TestForwardAuth_TrustedCIDRReadAllowedForAnyUser(t *testing.T) {
	// With no read_groups configured, reads are open to any authenticated caller
	// arriving through the trusted proxy.
	handler, captured := newForwardAuth(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"ops"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = trustedIPAddr
	req.Header.Set("X-Forwarded-User", "alice")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, captured.user)
	assert.Equal(t, "alice", captured.user.Subject)
}

func TestForwardAuth_WriteRequiresWriteGroup(t *testing.T) {
	cfg := auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"ops", "owners"},
	}

	t.Run("denied without write group", func(t *testing.T) {
		handler, captured := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", nil)
		req.RemoteAddr = trustedIPAddr
		req.Header.Set("X-Forwarded-User", "alice")
		req.Header.Set("X-Forwarded-Groups", "readers,viewers")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Nil(t, captured.user)
	})

	t.Run("allowed with write group", func(t *testing.T) {
		handler, captured := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", nil)
		req.RemoteAddr = trustedIPAddr
		req.Header.Set("X-Forwarded-User", "bob")
		req.Header.Set("X-Forwarded-Groups", "viewers,owners")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		require.NotNil(t, captured.user)
		assert.Equal(t, "bob", captured.user.Subject)
		assert.Equal(t, []string{"viewers", "owners"}, captured.user.Groups)
	})
}

func TestForwardAuth_OperatorGroupsAdmittedToWriteTier(t *testing.T) {
	// Per-database operator group members are admitted to write-tier endpoints
	// by the middleware; the handler enforces their per-database scope once the
	// target resolves. Callers in neither write nor operator groups stay denied.
	cfg := auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"ops"},
		OperatorGroups:    []string{"payments-team"},
	}

	t.Run("operator member is admitted", func(t *testing.T) {
		handler, captured := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", nil)
		req.RemoteAddr = trustedIPAddr
		req.Header.Set("X-Forwarded-User", "bob")
		req.Header.Set("X-Forwarded-Groups", "payments-team")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		require.NotNil(t, captured.user)
		assert.Equal(t, "bob", captured.user.Subject)
		assert.Equal(t, []string{"payments-team"}, captured.user.Groups,
			"groups reach the handler so it can enforce the per-database scope")
	})

	t.Run("caller in neither lane is denied", func(t *testing.T) {
		handler, captured := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", nil)
		req.RemoteAddr = trustedIPAddr
		req.Header.Set("X-Forwarded-User", "alice")
		req.Header.Set("X-Forwarded-Groups", "readers")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusForbidden, rec.Code)
		assert.Nil(t, captured.user)
	})
}

func TestForwardAuth_OperatorGroupsGetReadTier(t *testing.T) {
	// A caller who can mutate their database must be able to watch the result,
	// so operator members clear restricted read groups too.
	handler, _ := newForwardAuth(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		ReadGroups:        []string{"users"},
		WriteGroups:       []string{"ops"},
		OperatorGroups:    []string{"payments-team"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = trustedIPAddr
	req.Header.Set("X-Forwarded-User", "bob")
	req.Header.Set("X-Forwarded-Groups", "payments-team")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
}

// A database's control group lets its members run the control commands from
// the CLI, and watch the result, without being able to plan or
// apply. The handler then decides which databases the grant covers.
func TestForwardAuth_ControlGroups(t *testing.T) {
	cfg := auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		ReadGroups:        []string{"users"},
		WriteGroups:       []string{"ops"},
		OperatorGroups:    []string{"payments-team"},
		ControlGroups:     []string{"payments-control"},
	}
	cases := []struct {
		name, method, path, groups string
		want                       int
	}{
		{"control member stops", http.MethodPost, "/api/stop", "payments-control", http.StatusOK},
		{"control member starts", http.MethodPost, "/api/start", "payments-control", http.StatusOK},
		{"control member runs a cutover", http.MethodPost, "/api/cutover", "payments-control", http.StatusOK},
		{"control member cancels", http.MethodPost, "/api/cancel", "payments-control", http.StatusOK},
		{"control member reads", http.MethodGet, "/api/status", "payments-control", http.StatusOK},
		{"control member cannot plan", http.MethodPost, "/api/plan", "payments-control", http.StatusForbidden},
		{"control member cannot apply", http.MethodPost, "/api/apply", "payments-control", http.StatusForbidden},
		{"control member releases", http.MethodPost, "/api/release", "payments-control", http.StatusOK},
		{"control member reverts", http.MethodPost, "/api/revert", "payments-control", http.StatusOK},
		{"control member skips the revert", http.MethodPost, "/api/skip-revert", "payments-control", http.StatusOK},
		{"control member cannot plan a rollback", http.MethodPost, "/api/rollback/plan", "payments-control", http.StatusForbidden},
		{"operator member stops", http.MethodPost, "/api/stop", "payments-team", http.StatusOK},
		{"write member stops", http.MethodPost, "/api/stop", "ops", http.StatusOK},
		{"reader cannot stop", http.MethodPost, "/api/stop", "users", http.StatusForbidden},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			handler, _ := newForwardAuth(t, cfg)
			req := httptest.NewRequestWithContext(t.Context(), c.method, c.path, nil)
			req.RemoteAddr = trustedIPAddr
			req.Header.Set("X-Forwarded-User", "bob")
			req.Header.Set("X-Forwarded-Groups", c.groups)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			assert.Equal(t, c.want, rec.Code, rec.Body.String())
		})
	}
}

func TestForwardAuth_SPIFFEOnlyMode(t *testing.T) {
	// SPIFFE-only (no CIDR) trusts a request purely by the SVID its XFCC carries —
	// the mesh sidecar mode. The source IP is irrelevant; only the SVID matters.
	cfg := auth.ForwardAuthConfig{
		TrustedProxySPIFFE: []string{ingressSVID},
		WriteGroups:        []string{"ops"},
	}

	t.Run("matching SVID is trusted regardless of source", func(t *testing.T) {
		handler, captured := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
		req.RemoteAddr = untrustedAddr
		req.Header.Set("X-Forwarded-Client-Cert", `URI=`+ingressSVID)
		req.Header.Set("X-Forwarded-User", "alice")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		require.NotNil(t, captured.user)
		assert.Equal(t, "alice", captured.user.Subject)
	})

	t.Run("missing or wrong SVID is not trusted", func(t *testing.T) {
		for _, xfcc := range []string{"", `URI=spiffe://example.org/ns/other/sa/attacker`} {
			handler, captured := newForwardAuth(t, cfg)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
			req.RemoteAddr = trustedIPAddr
			if xfcc != "" {
				req.Header.Set("X-Forwarded-Client-Cert", xfcc)
			}
			req.Header.Set("X-Forwarded-User", "alice")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			assert.Equal(t, http.StatusUnauthorized, rec.Code)
			assert.Nil(t, captured.user)
		}
	})
}

func TestForwardAuth_TrustedViaSPIFFE(t *testing.T) {
	// CIDR + SPIFFE together is defense in depth: the request must both come from
	// a trusted source and carry a trusted SVID in XFCC.
	cfg := auth.ForwardAuthConfig{
		TrustedProxyCIDRs:  []string{trustedCIDR},
		TrustedProxySPIFFE: []string{ingressSVID},
		WriteGroups:        []string{"ops"},
	}

	t.Run("trusted source with matching SVID is trusted", func(t *testing.T) {
		handler, captured := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
		req.RemoteAddr = trustedIPAddr
		req.Header.Set("X-Forwarded-Client-Cert", `By=spiffe://example.org/ns/api/sa/schemabot;Hash=abc123;URI=`+ingressSVID)
		req.Header.Set("X-Forwarded-User", "alice")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
		require.NotNil(t, captured.user)
		assert.Equal(t, "alice", captured.user.Subject)
	})

	t.Run("trusted source with wrong SVID is not trusted", func(t *testing.T) {
		handler, captured := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
		req.RemoteAddr = trustedIPAddr
		req.Header.Set("X-Forwarded-Client-Cert", `URI=spiffe://example.org/ns/other/sa/attacker`)
		req.Header.Set("X-Forwarded-User", "alice")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		assert.Nil(t, captured.user)
	})

	t.Run("spoofed SVID from an untrusted source is not trusted", func(t *testing.T) {
		// A direct client outside the trusted CIDR cannot gain trust by forging
		// the XFCC header, because the transport gate fails first.
		handler, captured := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
		req.RemoteAddr = untrustedAddr
		req.Header.Set("X-Forwarded-Client-Cert", `URI=`+ingressSVID)
		req.Header.Set("X-Forwarded-User", "alice")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		assert.Nil(t, captured.user)
	})
}

func TestForwardAuth_TrustedProxyWithoutUserDenied(t *testing.T) {
	handler, captured := newForwardAuth(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"ops"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = trustedIPAddr // trusted, but no user identity forwarded
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Nil(t, captured.user)
}

func TestForwardAuth_UnderscoreHeaderNotHonored(t *testing.T) {
	// A smuggled underscore variant (X_Forwarded_User) must not be read as the
	// identity: net/http does not fold it into the canonical dashed header.
	handler, captured := newForwardAuth(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"ops"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = trustedIPAddr
	req.Header.Set("X_Forwarded_User", "attacker")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Nil(t, captured.user)
}

func TestForwardAuth_ReadGroupsRestrictReads(t *testing.T) {
	cfg := auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		ReadGroups:        []string{"users"},
		WriteGroups:       []string{"owners"},
	}

	t.Run("caller outside read and write groups is denied", func(t *testing.T) {
		handler, _ := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
		req.RemoteAddr = trustedIPAddr
		req.Header.Set("X-Forwarded-User", "alice")
		req.Header.Set("X-Forwarded-Groups", "strangers")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusForbidden, rec.Code)
	})

	t.Run("read-group member is allowed", func(t *testing.T) {
		handler, _ := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
		req.RemoteAddr = trustedIPAddr
		req.Header.Set("X-Forwarded-User", "alice")
		req.Header.Set("X-Forwarded-Groups", "users")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
	})

	t.Run("write-group member can always read", func(t *testing.T) {
		handler, _ := newForwardAuth(t, cfg)
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
		req.RemoteAddr = trustedIPAddr
		req.Header.Set("X-Forwarded-User", "bob")
		req.Header.Set("X-Forwarded-Groups", "owners")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code)
	})
}

func TestForwardAuth_WriteDeniedWhenNoWriteGroupsConfigured(t *testing.T) {
	// An empty write_groups means no caller can write, even a trusted one.
	handler, _ := newForwardAuth(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", nil)
	req.RemoteAddr = trustedIPAddr
	req.Header.Set("X-Forwarded-User", "alice")
	req.Header.Set("X-Forwarded-Groups", "owners")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusForbidden, rec.Code)
}

func TestForwardAuth_GroupsFromRepeatedAndDelimitedHeaders(t *testing.T) {
	handler, captured := newForwardAuth(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"owners"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/plan", nil)
	req.RemoteAddr = trustedIPAddr
	req.Header.Set("X-Forwarded-User", "bob")
	req.Header.Add("X-Forwarded-Groups", "viewers, readers")
	req.Header.Add("X-Forwarded-Groups", "owners")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	assert.Equal(t, http.StatusOK, rec.Code)
	require.NotNil(t, captured.user)
	assert.Equal(t, []string{"viewers", "readers", "owners"}, captured.user.Groups)
}

func TestForwardAuth_SkipsInfraPaths(t *testing.T) {
	// Health/webhook paths bypass the authorizer entirely.
	handler, _ := newForwardAuth(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"owners"},
	})

	for _, path := range []string{"/livez", "/health", "/webhook"} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, path, nil)
		req.RemoteAddr = untrustedAddr // untrusted, but these paths skip auth
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		assert.Equalf(t, http.StatusOK, rec.Code, "path %s should bypass auth", path)
	}

	// /metrics is served on a dedicated listener outside the API handler, so it
	// no longer bypasses the authorizer on the API port.
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/metrics", nil)
	req.RemoteAddr = untrustedAddr
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusUnauthorized, rec.Code, "/metrics should not bypass auth")
}

// A deployment may trust loopback so operators can reach the API through a
// port-forward when the proxy path is unavailable. Identity headers on that
// path are typed by the local caller, not verified by the proxy, so an
// admitted write from loopback must leave an audit line naming the claimed
// subject and the path — break-glass usage an operator can alert on.
func TestForwardAuth_LoopbackTrustedWriteLogsBreakGlass(t *testing.T) {
	handler, logs := newForwardAuthWithLogs(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{"127.0.0.0/8"},
		WriteGroups:       []string{"ops"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/apply", nil)
	req.RemoteAddr = "127.0.0.1:52000"
	req.Header.Set("X-Forwarded-User", "alice")
	req.Header.Set("X-Forwarded-Groups", "ops")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	logged := logs.String()
	assert.Contains(t, logged, "loopback source")
	assert.Contains(t, logged, "subject=alice")
	assert.Contains(t, logged, "path=/api/apply")
}

// A write arriving through the trusted proxy's own network path is the normal
// case and produces no break-glass line.
func TestForwardAuth_ProxiedWriteHasNoBreakGlassLog(t *testing.T) {
	handler, logs := newForwardAuthWithLogs(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{trustedCIDR},
		WriteGroups:       []string{"ops"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/apply", nil)
	req.RemoteAddr = trustedIPAddr
	req.Header.Set("X-Forwarded-User", "alice")
	req.Header.Set("X-Forwarded-Groups", "ops")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.NotContains(t, logs.String(), "loopback")
}

// Loopback reads are counted (the auth-decision metric carries the loopback
// reason) but not logged — status polling over a port-forward must not flood
// the log.
func TestForwardAuth_LoopbackTrustedReadDoesNotLog(t *testing.T) {
	handler, logs := newForwardAuthWithLogs(t, auth.ForwardAuthConfig{
		TrustedProxyCIDRs: []string{"127.0.0.0/8"},
	})

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/status", nil)
	req.RemoteAddr = "127.0.0.1:52000"
	req.Header.Set("X-Forwarded-User", "alice")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	require.Equal(t, http.StatusOK, rec.Code)
	assert.NotContains(t, logs.String(), "loopback")
}

// meshSourceConfig trusts the ingress over the mesh and names Istio's inbound
// sources, the addresses a sidecar that delivers to the pod IP sends from.
func meshSourceConfig() auth.ForwardAuthConfig {
	return auth.ForwardAuthConfig{
		TrustedProxySPIFFE:         []string{ingressSVID},
		WriteGroups:                []string{"ops"},
		TrustedMeshLoopbackSources: []string{"127.0.0.6"},
	}
}

func meshWrite(t *testing.T, remoteAddr string, withXFCC bool) *http.Request {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/api/apply", nil)
	req.RemoteAddr = remoteAddr
	req.Header.Set("X-Forwarded-User", "alice")
	req.Header.Set("X-Forwarded-Groups", "ops")
	if withXFCC {
		req.Header.Set("X-Forwarded-Client-Cert", "URI="+ingressSVID)
	}
	return req
}

// The sidecar delivers proxied requests from a mesh source, while a kubectl
// port-forward arrives from 127.0.0.1. Only the mesh source's identity is
// verified; the port-forward keeps the break-glass treatment, unverified and
// logged, even with the same headers.
func TestForwardAuth_MeshLoopbackSourceIsVerifiedAndPortForwardIsNot(t *testing.T) {
	tests := []struct {
		name       string
		remoteAddr string
		verified   bool
	}{
		{name: "istio inbound source", remoteAddr: "127.0.0.6:48375", verified: true},
		{name: "istio inbound source as IPv4-mapped IPv6", remoteAddr: "[::ffff:127.0.0.6]:48375", verified: true},
		{name: "port-forward", remoteAddr: "127.0.0.1:52000", verified: false},
		{name: "port-forward over IPv6", remoteAddr: "[::1]:52000", verified: false},
		{name: "another loopback source", remoteAddr: "127.0.0.7:52000", verified: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			captured := &capturedUser{}
			var logs bytes.Buffer
			authz, err := auth.NewForwardAuthAuthorizer(meshSourceConfig(), slog.New(slog.NewTextHandler(&logs, nil)))
			require.NoError(t, err)
			handler := authz.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				captured.user = auth.UserFromContext(r.Context())
				_, captured.verified = auth.VerifiedSubject(r.Context())
				w.WriteHeader(http.StatusOK)
			}))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, meshWrite(t, tc.remoteAddr, true))

			require.Equal(t, http.StatusOK, rec.Code)
			require.NotNil(t, captured.user)
			assert.Equal(t, "alice", captured.user.Subject)
			assert.Equal(t, tc.verified, captured.verified)
			if tc.verified {
				assert.NotContains(t, logs.String(), "loopback source", "proxied traffic is not break-glass")
			} else {
				assert.Contains(t, logs.String(), "loopback source", "the break-glass write is logged")
			}
		})
	}
}

// A mesh source address does not identify the sender: any process in the pod
// can connect from it. The XFCC SPIFFE check still decides whether the proxy
// sent the request, so a mesh-source request without the proxy's SPIFFE ID is
// refused.
func TestForwardAuth_MeshLoopbackSourceStillNeedsTheProxySPIFFE(t *testing.T) {
	handler, captured := newForwardAuth(t, meshSourceConfig())
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, meshWrite(t, "127.0.0.6:48375", false))
	assert.Equal(t, http.StatusUnauthorized, rec.Code)
	assert.Nil(t, captured.user)
}

// With both trust anchors, the CIDR check runs first. A mesh source inside the
// trusted networks is verified, a port-forward inside them stays break-glass,
// and a loopback source outside them is refused before either.
func TestForwardAuth_MeshLoopbackSourceWithBothTrustAnchors(t *testing.T) {
	cfg := meshSourceConfig()
	cfg.TrustedProxyCIDRs = []string{"127.0.0.1/32", "127.0.0.6/32"}
	tests := []struct {
		name       string
		remoteAddr string
		wantCode   int
		verified   bool
	}{
		{name: "istio inbound source", remoteAddr: "127.0.0.6:48375", wantCode: http.StatusOK, verified: true},
		{name: "port-forward", remoteAddr: "127.0.0.1:52000", wantCode: http.StatusOK, verified: false},
		{name: "loopback source outside the networks", remoteAddr: "127.0.0.7:52000", wantCode: http.StatusUnauthorized},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			handler, captured := newForwardAuth(t, cfg)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, meshWrite(t, tc.remoteAddr, true))
			require.Equal(t, tc.wantCode, rec.Code)
			if tc.wantCode != http.StatusOK {
				assert.Nil(t, captured.user)
				return
			}
			require.NotNil(t, captured.user)
			assert.Equal(t, tc.verified, captured.verified)
		})
	}
}

// Without the setting, every loopback source stays break-glass, as before.
func TestForwardAuth_MeshLoopbackSourceUnverifiedByDefault(t *testing.T) {
	cfg := meshSourceConfig()
	cfg.TrustedMeshLoopbackSources = nil
	handler, captured := newForwardAuth(t, cfg)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, meshWrite(t, "127.0.0.6:48375", true))
	require.Equal(t, http.StatusOK, rec.Code)
	assert.False(t, captured.verified)
}

// The gateway lane verifies its service caller whatever the source, so a mesh
// source changes only the auth-decision reason there: a gateway read the
// sidecar delivered from a listed mesh source is not counted as break-glass,
// while one from 127.0.0.1 still is.
func TestForwardAuth_GatewayReasonForMeshLoopbackSource(t *testing.T) {
	tests := []struct {
		name       string
		remoteAddr string
		wantReason string
	}{
		{name: "istio inbound source", remoteAddr: "127.0.0.6:48375", wantReason: ""},
		{name: "port-forward", remoteAddr: "127.0.0.1:52000", wantReason: "loopback_source"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			reader := sdkmetric.NewManualReader()
			provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
			previous := otel.GetMeterProvider()
			otel.SetMeterProvider(provider)
			t.Cleanup(func() {
				otel.SetMeterProvider(previous)
				require.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context())))
			})

			cfg := serviceCallerConfig()
			cfg.TrustedMeshLoopbackSources = []string{"127.0.0.6"}
			handler, captured := newForwardAuth(t, cfg)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/databases", nil)
			req.RemoteAddr = tc.remoteAddr
			req.Header.Set("X-Forwarded-Client-Cert", "URI="+gatewaySVID)
			req.Header.Set("X-Forwarded-Caller-Spiffe-Id", callerSVID)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			require.Equal(t, http.StatusOK, rec.Code)
			require.NotNil(t, captured.user)
			assert.Equal(t, callerSVID, captured.user.Subject)
			assert.True(t, captured.verified, "the gateway lane verifies its caller from any source")
			assert.Equal(t, map[string]int64{tc.wantReason: 1}, authDecisionReasons(t, reader))
		})
	}
}

// authDecisionReasons sums the schemabot.auth_decisions.total counter by its
// reason attribute.
func authDecisionReasons(t *testing.T, reader *sdkmetric.ManualReader) map[string]int64 {
	t.Helper()
	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	reasons := map[string]int64{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "schemabot.auth_decisions.total" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			require.True(t, ok, "auth decisions must be an int64 sum")
			for _, point := range sum.DataPoints {
				reason, _ := point.Attributes.Value(attribute.Key("reason"))
				reasons[reason.AsString()] += point.Value
			}
		}
	}
	return reasons
}

func TestNewForwardAuthAuthorizer_RejectsBadMeshLoopbackSources(t *testing.T) {
	tests := []struct {
		name    string
		cfg     auth.ForwardAuthConfig
		wantErr string
	}{
		{name: "port-forward source", cfg: auth.ForwardAuthConfig{TrustedProxySPIFFE: []string{ingressSVID}, TrustedMeshLoopbackSources: []string{"127.0.0.1"}}, wantErr: "port-forward"},
		{name: "IPv6 port-forward source", cfg: auth.ForwardAuthConfig{TrustedProxySPIFFE: []string{ingressSVID}, TrustedMeshLoopbackSources: []string{"::1"}}, wantErr: "port-forward"},
		{name: "IPv4-mapped port-forward source", cfg: auth.ForwardAuthConfig{TrustedProxySPIFFE: []string{ingressSVID}, TrustedMeshLoopbackSources: []string{"::ffff:127.0.0.1"}}, wantErr: "port-forward"},
		{name: "network", cfg: auth.ForwardAuthConfig{TrustedProxySPIFFE: []string{ingressSVID}, TrustedMeshLoopbackSources: []string{"127.0.0.0/8"}}, wantErr: "not an IP address"},
		{name: "not loopback", cfg: auth.ForwardAuthConfig{TrustedProxySPIFFE: []string{ingressSVID}, TrustedMeshLoopbackSources: []string{"10.0.0.6"}}, wantErr: "not a loopback address"},
		{name: "IPv6 mesh source is not loopback", cfg: auth.ForwardAuthConfig{TrustedProxySPIFFE: []string{ingressSVID}, TrustedMeshLoopbackSources: []string{"::6"}}, wantErr: "not a loopback address"},
		{name: "outside the trusted networks", cfg: auth.ForwardAuthConfig{TrustedProxySPIFFE: []string{ingressSVID}, TrustedProxyCIDRs: []string{"127.0.0.1/32"}, TrustedMeshLoopbackSources: []string{"127.0.0.6"}}, wantErr: "outside every trusted_proxy_cidrs network"},
		{name: "no SPIFFE trust", cfg: auth.ForwardAuthConfig{TrustedProxyCIDRs: []string{"127.0.0.0/8"}, TrustedMeshLoopbackSources: []string{"127.0.0.6"}}, wantErr: "requires trusted_proxy_spiffe"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := auth.NewForwardAuthAuthorizer(tc.cfg, nil)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
		})
	}
}
