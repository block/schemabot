package github

import (
	"crypto/tls"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// GitHub requests go out on HTTP/2 with health checks, so a connection that
// stops answering is pinged and closed instead of hanging every request the
// process makes until each one times out.
func TestGitHubTransportHealthChecksHTTP2Connections(t *testing.T) {
	transport := newGitHubTransport()
	require.NotNil(t, transport.HTTP2)
	assert.Equal(t, githubConnIdleBeforePing, transport.HTTP2.SendPingTimeout)
	assert.Equal(t, githubConnPingTimeout, transport.HTTP2.PingTimeout)

	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(r.Proto))
	}))
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)

	transport.TLSClientConfig = &tls.Config{RootCAs: server.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
	require.NoError(t, err)
	resp, err := transport.RoundTrip(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, "HTTP/2.0", resp.Proto, "the health-checked transport still negotiates HTTP/2")
}

// Every server-side GitHub transport is built on the health-checked transport.
func TestGitHubBaseTransportsUseHealthCheckedTransport(t *testing.T) {
	metrics, ok := newGitHubMetricsTransport(nil, 42, nil).(*githubMetricsTransport)
	require.True(t, ok)
	assert.Same(t, githubTransport, metrics.base)
}
