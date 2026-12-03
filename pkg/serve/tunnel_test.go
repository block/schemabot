package serve

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/tunnel"
)

// fakeTunnel stands in for a public tunnel: its URL is the loopback origin
// itself, so a request to the URL reaches exactly what the tunnel would.
type fakeTunnel struct {
	url    string
	done   chan error
	mu     sync.Mutex
	closed bool
}

func (f *fakeTunnel) URL() string           { return f.url }
func (f *fakeTunnel) Done() <-chan error    { return f.done }
func (f *fakeTunnel) Close() error          { f.mu.Lock(); f.closed = true; f.mu.Unlock(); return nil }
func (f *fakeTunnel) isClosed() bool        { f.mu.Lock(); defer f.mu.Unlock(); return f.closed }
func (f *fakeTunnel) opener() tunnel.Opener { return f.open }

func (f *fakeTunnel) open(_ context.Context, origin string, _ *slog.Logger) (tunnel.Tunnel, error) {
	f.url = origin
	return f, nil
}

type pointedApp struct {
	urls []string
	err  error
}

func (p *pointedApp) point(_ context.Context, webhookURL string) (bool, error) {
	p.urls = append(p.urls, webhookURL)
	return true, p.err
}

func tunnelTestServer(handler http.Handler, app *pointedApp, ft *fakeTunnel) *Server {
	s := &Server{
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		webhook: webhookRuntime{
			handler: handler,
		},
		tunnel: ft.opener(),
	}
	if app != nil {
		s.webhook.pointWebhook = app.point
	}
	return s
}

func newFakeTunnel() *fakeTunnel { return &fakeTunnel{done: make(chan error, 1)} }

func tunnelRequest(t *testing.T, method, url string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader("{}"))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	return resp.StatusCode
}

// A laptop server with --tunnel gets a public webhook address: the App is
// pointed at the tunnel's /webhook, deliveries reach the webhook handler, and
// nothing else the server serves is reachable through the tunnel.
func TestWebhookTunnelServesOnlyTheWebhook(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
	app := &pointedApp{}
	ft := newFakeTunnel()
	s := tunnelTestServer(handler, app, ft)

	stop, err := s.startWebhookTunnel(t.Context(), make(chan error, 4))
	require.NoError(t, err)
	defer stop()

	require.Equal(t, []string{ft.url + "/webhook"}, app.urls)
	assert.Equal(t, http.StatusAccepted, tunnelRequest(t, http.MethodPost, ft.url+"/webhook"))
	assert.Equal(t, http.StatusMethodNotAllowed, tunnelRequest(t, http.MethodGet, ft.url+"/webhook"))
	assert.Equal(t, http.StatusNotFound, tunnelRequest(t, http.MethodGet, ft.url+"/health"))
	assert.Equal(t, http.StatusNotFound, tunnelRequest(t, http.MethodGet, ft.url+"/api/databases"))
	assert.Equal(t, http.StatusNotFound, tunnelRequest(t, http.MethodGet, ft.url+"/metrics"))

	stop()
	assert.True(t, ft.isClosed(), "stopping closes the tunnel")
}

// A tunnel that drops ends the server: GitHub would have nowhere to deliver.
func TestWebhookTunnelThatClosesEndsTheServer(t *testing.T) {
	ft := newFakeTunnel()
	s := tunnelTestServer(http.NotFoundHandler(), &pointedApp{}, ft)
	errCh := make(chan error, 4)
	stop, err := s.startWebhookTunnel(t.Context(), errCh)
	require.NoError(t, err)
	defer stop()

	ft.done <- errors.New("connection to the edge lost")
	select {
	case err := <-errCh:
		assert.ErrorContains(t, err, "connection to the edge lost")
		assert.ErrorContains(t, err, ft.url)
	case <-time.After(10 * time.Second):
		t.Fatal("a closed tunnel did not end the server")
	}
}

// --tunnel needs the one App whose webhook it moves.
func TestWebhookTunnelNeedsOneGitHubApp(t *testing.T) {
	ft := newFakeTunnel()
	s := tunnelTestServer(http.NotFoundHandler(), nil, ft)
	_, err := s.startWebhookTunnel(t.Context(), make(chan error, 4))
	require.ErrorContains(t, err, "exactly one GitHub App")
	assert.Empty(t, ft.url, "no tunnel opens without an App to point at it")
}

// When the App cannot be pointed at the tunnel, the tunnel closes and the
// server does not start.
func TestWebhookTunnelClosesWhenTheAppCannotBePointed(t *testing.T) {
	ft := newFakeTunnel()
	app := &pointedApp{err: errors.New("401 Bad credentials")}
	s := tunnelTestServer(http.NotFoundHandler(), app, ft)
	_, err := s.startWebhookTunnel(t.Context(), make(chan error, 4))
	require.ErrorContains(t, err, "401 Bad credentials")
	assert.True(t, ft.isClosed())
}

// With a tunnel, the API and metrics ports listen on loopback only, so the
// tunnel is the one way in from outside the machine.
func TestWebhookTunnelKeepsTheOtherPortsOnLoopback(t *testing.T) {
	s := tunnelTestServer(http.NotFoundHandler(), &pointedApp{}, newFakeTunnel())
	l, err := s.listener()(t.Context(), "http", "0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, l.Close()) })
	addr, ok := l.Addr().(*net.TCPAddr)
	require.True(t, ok)
	assert.True(t, addr.IP.IsLoopback(), "listening on %s", addr)

	s.tunnel = nil
	l2, err := s.listener()(t.Context(), "http", "0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, l2.Close()) })
	addr2, ok := l2.Addr().(*net.TCPAddr)
	require.True(t, ok)
	assert.False(t, addr2.IP.IsLoopback(), "without a tunnel the server listens on every interface, as before")
}
