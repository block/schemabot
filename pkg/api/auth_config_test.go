package api_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/auth"
)

func TestAuthConfigValidate(t *testing.T) {
	t.Run("empty type is valid", func(t *testing.T) {
		require.NoError(t, (&api.AuthConfig{}).Validate())
	})

	t.Run("none type is valid", func(t *testing.T) {
		require.NoError(t, (&api.AuthConfig{Type: "none"}).Validate())
	})

	t.Run("unknown type is rejected", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "ldap"}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "unknown auth type")
	})

	t.Run("oidc requires issuer", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "oidc"}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "issuer")
	})

	t.Run("oidc with issuer and audience is valid", func(t *testing.T) {
		require.NoError(t, (&api.AuthConfig{Type: "oidc", Issuer: "https://issuer.example.com", Audience: "schemabot"}).Validate())
	})

	t.Run("oidc requires audience", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "oidc", Issuer: "https://issuer.example.com"}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "audience")
	})

	t.Run("oidc whitespace-only issuer is rejected", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "oidc", Issuer: "   "}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "issuer")
	})

	t.Run("oidc issuer with surrounding whitespace is rejected", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "oidc", Issuer: " https://issuer.example.com "}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "whitespace")
	})

	t.Run("token requires at least one token", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "token"}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "at least one entry in tokens")
	})

	t.Run("token with named entries is valid", func(t *testing.T) {
		require.NoError(t, (&api.AuthConfig{Type: "token", Tokens: []api.APITokenConfig{
			{Name: "laptop", Token: "env:SCHEMABOT_LAPTOP_TOKEN", Access: "write"},
			{Name: "dashboard", Token: "secretsmanager:schemabot/api-tokens#dashboard"},
		}}).Validate())
	})

	t.Run("tokens under another auth type are refused", func(t *testing.T) {
		tokens := []api.APITokenConfig{{Name: "laptop", Token: "env:A", Access: "write"}}
		for _, authType := range []string{"", "none", "oidc", "forward_auth"} {
			err := (&api.AuthConfig{Type: authType, Issuer: "https://issuer.example.com", Audience: "schemabot", Tokens: tokens}).Validate()
			require.Error(t, err, "auth type %q", authType)
			assert.Contains(t, err.Error(), "set auth.type: token")
		}
	})

	t.Run("token access defaults to read", func(t *testing.T) {
		assert.True(t, api.APITokenConfig{Name: "ci", Token: "env:A"}.ReadOnly())
		assert.True(t, api.APITokenConfig{Name: "ci", Token: "env:A", Access: "read"}.ReadOnly())
		assert.False(t, api.APITokenConfig{Name: "ci", Token: "env:A", Access: "write"}.ReadOnly())
	})

	t.Run("token entries are checked", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			tokens  []api.APITokenConfig
			wantErr string
		}{
			{name: "missing name", tokens: []api.APITokenConfig{{Token: "env:A"}}, wantErr: "tokens[0] needs a name"},
			{name: "padded name", tokens: []api.APITokenConfig{{Name: " ci", Token: "env:A"}}, wantErr: "leading or trailing whitespace"},
			{name: "duplicate name", tokens: []api.APITokenConfig{{Name: "ci", Token: "env:A"}, {Name: "ci", Token: "env:B"}}, wantErr: `"ci" is used more than once`},
			{name: "missing value", tokens: []api.APITokenConfig{{Name: "ci"}}, wantErr: `"ci" needs a token value`},
			{name: "unknown access", tokens: []api.APITokenConfig{{Name: "ci", Token: "env:A", Access: "admin"}}, wantErr: `access "admin"`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				err := (&api.AuthConfig{Type: "token", Tokens: tc.tokens}).Validate()
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
			})
		}
	})

	t.Run("unknown type message lists forward_auth", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "ldap"}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "forward_auth")
	})

	t.Run("forward_auth requires a trust anchor", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "forward_auth"}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "trust anchor")
	})

	t.Run("forward_auth spiffe-only is valid", func(t *testing.T) {
		require.NoError(t, (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxySPIFFE: []string{"spiffe://example.org/ns/ingress/sa/proxy"},
			WriteGroups:        []string{"owners"},
		}}).Validate())
	})

	t.Run("forward_auth rejects a malformed cidr", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxyCIDRs: []string{"not-a-cidr"},
		}}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "CIDR")
	})

	t.Run("forward_auth with a cidr is valid", func(t *testing.T) {
		require.NoError(t, (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxyCIDRs: []string{"127.0.0.1/32"},
			WriteGroups:       []string{"owners"},
		}}).Validate())
	})

	t.Run("forward_auth with spiffe and a cidr is valid", func(t *testing.T) {
		require.NoError(t, (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxyCIDRs:  []string{"127.0.0.1/32"},
			TrustedProxySPIFFE: []string{"spiffe://example.org/ns/ingress/sa/proxy"},
			WriteGroups:        []string{"owners"},
		}}).Validate())
	})

	t.Run("forward_auth with gateway and service callers is valid", func(t *testing.T) {
		require.NoError(t, (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxySPIFFE:   []string{"spiffe://example.org/ns/ingress/sa/proxy"},
			WriteGroups:          []string{"owners"},
			TrustedGatewaySPIFFE: []string{"spiffe://example.org/ns/service-ingress/sa/gateway"},
			ReadServiceSPIFFE:    []string{"spiffe://example.org/ns/reporting/sa/reporting"},
		}}).Validate())
	})

	t.Run("forward_auth gateway requires service callers", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxySPIFFE:   []string{"spiffe://example.org/ns/ingress/sa/proxy"},
			TrustedGatewaySPIFFE: []string{"spiffe://example.org/ns/service-ingress/sa/gateway"},
		}}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read_service_spiffe")
	})

	t.Run("forward_auth service callers require a gateway", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxySPIFFE: []string{"spiffe://example.org/ns/ingress/sa/proxy"},
			ReadServiceSPIFFE:  []string{"spiffe://example.org/ns/reporting/sa/reporting"},
		}}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "trusted_gateway_spiffe")
	})

	t.Run("forward_auth caller header with surrounding whitespace is rejected", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxySPIFFE:   []string{"spiffe://example.org/ns/ingress/sa/proxy"},
			TrustedGatewaySPIFFE: []string{"spiffe://example.org/ns/service-ingress/sa/gateway"},
			ReadServiceSPIFFE:    []string{"spiffe://example.org/ns/reporting/sa/reporting"},
			CallerSPIFFEHeader:   " X-Forwarded-Caller-Spiffe-Id ",
		}}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "whitespace")
	})

	t.Run("forward_auth rejects proxy/gateway spiffe overlap", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxySPIFFE:   []string{"spiffe://example.org/ns/ingress/sa/proxy"},
			TrustedGatewaySPIFFE: []string{"spiffe://example.org/ns/ingress/sa/proxy"},
			ReadServiceSPIFFE:    []string{"spiffe://example.org/ns/reporting/sa/reporting"},
		}}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "both trusted_proxy_spiffe and trusted_gateway_spiffe")
	})

	t.Run("forward_auth rejects the gateway lane under CIDR-only proxy trust", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxyCIDRs:    []string{"127.0.0.1/32"},
			TrustedGatewaySPIFFE: []string{"spiffe://example.org/ns/service-ingress/sa/gateway"},
			ReadServiceSPIFFE:    []string{"spiffe://example.org/ns/reporting/sa/reporting"},
		}}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "SPIFFE-anchored proxy trust")
	})

	t.Run("forward_auth accepts mesh loopback sources with SPIFFE trust", func(t *testing.T) {
		require.NoError(t, (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxySPIFFE:         []string{"spiffe://example.org/ns/ingress/sa/proxy"},
			TrustedMeshLoopbackSources: []string{"127.0.0.6"},
		}}).Validate())
	})

	t.Run("forward_auth rejects mesh loopback sources without SPIFFE trust", func(t *testing.T) {
		err := (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
			TrustedProxyCIDRs:          []string{"127.0.0.0/8"},
			TrustedMeshLoopbackSources: []string{"127.0.0.6"},
		}}).Validate()
		require.ErrorIs(t, err, auth.ErrMeshSourcesNeedSPIFFE)
	})

	t.Run("forward_auth requires a mesh loopback source inside the trusted networks", func(t *testing.T) {
		settings := api.ForwardAuthSettings{
			TrustedProxySPIFFE:         []string{"spiffe://example.org/ns/ingress/sa/proxy"},
			TrustedProxyCIDRs:          []string{"127.0.0.1/32"},
			TrustedMeshLoopbackSources: []string{"127.0.0.6"},
		}
		err := (&api.AuthConfig{Type: "forward_auth", ForwardAuth: settings}).Validate()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "outside every trusted_proxy_cidrs network")

		settings.TrustedProxyCIDRs = append(settings.TrustedProxyCIDRs, "127.0.0.6/32")
		require.NoError(t, (&api.AuthConfig{Type: "forward_auth", ForwardAuth: settings}).Validate())
	})

	t.Run("forward_auth rejects the port-forward source as a mesh source", func(t *testing.T) {
		for _, source := range []string{"127.0.0.1", "::1"} {
			err := (&api.AuthConfig{Type: "forward_auth", ForwardAuth: api.ForwardAuthSettings{
				TrustedProxySPIFFE:         []string{"spiffe://example.org/ns/ingress/sa/proxy"},
				TrustedMeshLoopbackSources: []string{source},
			}}).Validate()
			require.Error(t, err, source)
			assert.Contains(t, err.Error(), "port-forward", source)
		}
	})
}
