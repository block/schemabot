package auth_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"

	"github.com/block/schemabot/pkg/auth"
)

var (
	deployToken  = strings.Repeat("d", 40)
	readerToken  = strings.Repeat("r", 40)
	unknownToken = strings.Repeat("x", 40)
)

func newTestTokenAuthorizer(t *testing.T) *auth.TokenAuthorizer {
	t.Helper()
	authorizer, err := auth.NewTokenAuthorizer([]auth.NamedToken{
		{Name: "deploy", Value: deployToken},
		{Name: "dashboard", Value: readerToken, ReadOnly: true},
	}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	return authorizer
}

// A server on a public URL admits an API caller only with one of its named
// tokens. The caller acts as "token:<name>" on the verified lane, a read-only
// token never reaches a write, and webhooks and probes keep answering without
// a token. Every decision is counted with its reason.
func TestTokenAuthorizerMiddleware(t *testing.T) {
	tests := []struct {
		name        string
		method      string
		path        string
		header      string
		wantStatus  int
		wantSubject string
		wantReasons map[string]int64
	}{
		{name: "no token", method: http.MethodGet, path: "/api/status", wantStatus: http.StatusUnauthorized, wantReasons: map[string]int64{"unauthenticated": 1}},
		{name: "not a bearer token", method: http.MethodGet, path: "/api/status", header: deployToken, wantStatus: http.StatusUnauthorized, wantReasons: map[string]int64{"unauthenticated": 1}},
		{name: "unknown token", method: http.MethodPost, path: "/api/plan", header: "Bearer " + unknownToken, wantStatus: http.StatusUnauthorized, wantReasons: map[string]int64{"unauthenticated": 1}},
		{name: "lower-case scheme", method: http.MethodPost, path: "/api/plan", header: "bearer " + deployToken, wantStatus: http.StatusNoContent, wantSubject: "token:deploy", wantReasons: map[string]int64{"": 1}},
		{name: "write token plans", method: http.MethodPost, path: "/api/plan", header: "Bearer " + deployToken, wantStatus: http.StatusNoContent, wantSubject: "token:deploy", wantReasons: map[string]int64{"": 1}},
		{name: "read token reads", method: http.MethodGet, path: "/api/status", header: "Bearer " + readerToken, wantStatus: http.StatusNoContent, wantSubject: "token:dashboard", wantReasons: map[string]int64{"": 1}},
		{name: "read token refused a plan", method: http.MethodPost, path: "/api/plan", header: "Bearer " + readerToken, wantStatus: http.StatusForbidden, wantReasons: map[string]int64{"read_only_token": 1}},
		{name: "webhook needs no token", method: http.MethodPost, path: "/webhook", wantStatus: http.StatusNoContent, wantReasons: map[string]int64{}},
		{name: "health probe needs no token", method: http.MethodGet, path: "/health", wantStatus: http.StatusNoContent, wantReasons: map[string]int64{}},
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

			authorizer := newTestTokenAuthorizer(t)
			request := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, nil)
			if tc.header != "" {
				request.Header.Set("Authorization", tc.header)
			}
			request.Header.Set("X-Forwarded-User", "claimed-human")
			response := httptest.NewRecorder()
			var gotSubject string
			var verified bool
			authorizer.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				gotSubject, verified = auth.VerifiedSubject(r.Context())
				w.WriteHeader(http.StatusNoContent)
			})).ServeHTTP(response, request)

			assert.Equal(t, tc.wantStatus, response.Code)
			if tc.wantSubject != "" {
				assert.True(t, verified, "a token caller is on the verified lane")
				assert.Equal(t, tc.wantSubject, gotSubject)
			}
			assert.Equal(t, tc.wantReasons, authDecisionReasons(t, reader))
			if tc.wantStatus == http.StatusUnauthorized || tc.wantStatus == http.StatusForbidden {
				assert.NotContains(t, response.Body.String(), deployToken)
				assert.NotContains(t, response.Body.String(), readerToken)
			}
		})
	}
}

// The authenticator refuses to start on a token set that would make a caller
// easy to guess or ambiguous to identify.
func TestNewTokenAuthorizerRefusesWeakOrAmbiguousTokens(t *testing.T) {
	long := strings.Repeat("a", 32)
	tests := []struct {
		name    string
		tokens  []auth.NamedToken
		wantErr string
	}{
		{name: "no tokens", wantErr: "at least one token"},
		{name: "no name", tokens: []auth.NamedToken{{Value: long}}, wantErr: "needs a name"},
		{name: "duplicate name", tokens: []auth.NamedToken{{Name: "ci", Value: long}, {Name: "ci", Value: strings.Repeat("b", 32)}}, wantErr: `"ci" is used more than once`},
		{name: "short value", tokens: []auth.NamedToken{{Name: "ci", Value: "short"}}, wantErr: "needs at least 32"},
		{name: "whitespace", tokens: []auth.NamedToken{{Name: "ci", Value: long + "\n"}}, wantErr: "contains whitespace"},
		{name: "vertical tab", tokens: []auth.NamedToken{{Name: "ci", Value: long + "\v"}}, wantErr: "contains whitespace"},
		{name: "form feed", tokens: []auth.NamedToken{{Name: "ci", Value: "\f" + long}}, wantErr: "contains whitespace"},
		{name: "shared value", tokens: []auth.NamedToken{{Name: "ci", Value: long}, {Name: "laptop", Value: long}}, wantErr: `"ci" and "laptop" have the same value`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := auth.NewTokenAuthorizer(tc.tokens, nil)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.wantErr)
			assert.NotContains(t, err.Error(), long, "an error never echoes a token value")
		})
	}
}
