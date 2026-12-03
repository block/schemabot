package serve

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/tunnel"
)

// fakeTunnel stands in for a public tunnel: its URL is the loopback origin
// itself, so a request to the URL reaches exactly what the tunnel would.
type fakeTunnel struct {
	openErr error
	done    chan error
	mu      sync.Mutex
	url     string
	closed  bool
}

func newFakeTunnel() *fakeTunnel { return &fakeTunnel{done: make(chan error, 1)} }

func (f *fakeTunnel) URL() string        { f.mu.Lock(); defer f.mu.Unlock(); return f.url }
func (f *fakeTunnel) Done() <-chan error { return f.done }
func (f *fakeTunnel) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	return nil
}
func (f *fakeTunnel) isClosed() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.closed }

func (f *fakeTunnel) open(_ context.Context, origin string, _ *slog.Logger) (tunnel.Tunnel, error) {
	if f.openErr != nil {
		return nil, f.openErr
	}
	f.mu.Lock()
	f.url = origin
	f.mu.Unlock()
	return f, nil
}

type pointedApp struct {
	mu   sync.Mutex
	urls []string
	err  error
}

func (p *pointedApp) point(_ context.Context, webhookURL string) (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.urls = append(p.urls, webhookURL)
	return true, p.err
}

func (p *pointedApp) pointed() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.urls...)
}

func tunnelTestServer(handler http.Handler, app *pointedApp, ft *fakeTunnel) *Server {
	s := &Server{
		logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		webhook: webhookRuntime{handler: handler},
		tunnel:  ft.open,
	}
	if app != nil {
		s.webhook.pointWebhook = app.point
	}
	return s
}

func loopbackListener(t *testing.T) net.Listener {
	t.Helper()
	l, err := listenOnLoopback(t.Context(), "webhook tunnel", "0")
	require.NoError(t, err)
	return l
}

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

	tun, err := s.openWebhookTunnel(t.Context(), loopbackListener(t))
	require.NoError(t, err)
	tun.serve(make(chan error, 1))

	require.Equal(t, []string{ft.URL() + "/webhook"}, app.pointed())
	assert.Equal(t, http.StatusAccepted, tunnelRequest(t, http.MethodPost, ft.URL()+"/webhook"))
	assert.Equal(t, http.StatusMethodNotAllowed, tunnelRequest(t, http.MethodGet, ft.URL()+"/webhook"))
	assert.Equal(t, http.StatusNotFound, tunnelRequest(t, http.MethodGet, ft.URL()+"/health"))
	assert.Equal(t, http.StatusNotFound, tunnelRequest(t, http.MethodGet, ft.URL()+"/api/databases"))
	assert.Equal(t, http.StatusNotFound, tunnelRequest(t, http.MethodGet, ft.URL()+"/metrics"))

	require.NoError(t, tun.shutdown(t.Context()))
	assert.True(t, ft.isClosed(), "shutdown closes the tunnel")
}

// --tunnel needs the one App whose webhook it moves.
func TestWebhookTunnelNeedsOneGitHubApp(t *testing.T) {
	ft := newFakeTunnel()
	s := tunnelTestServer(http.NotFoundHandler(), nil, ft)
	l := loopbackListener(t)
	t.Cleanup(func() { assert.NoError(t, l.Close()) })
	_, err := s.openWebhookTunnel(t.Context(), l)
	require.ErrorContains(t, err, "exactly one GitHub App")
	assert.Empty(t, ft.URL(), "no tunnel opens without an App to point at it")
}

// When the App cannot be pointed at the tunnel, the tunnel closes.
func TestWebhookTunnelClosesWhenTheAppCannotBePointed(t *testing.T) {
	ft := newFakeTunnel()
	s := tunnelTestServer(http.NotFoundHandler(), &pointedApp{err: errors.New("401 Bad credentials")}, ft)
	l := loopbackListener(t)
	t.Cleanup(func() { assert.NoError(t, l.Close()) })
	_, err := s.openWebhookTunnel(t.Context(), l)
	require.ErrorContains(t, err, "401 Bad credentials")
	assert.True(t, ft.isClosed())
}

// On shutdown a delivery still being handled finishes before the tunnel
// closes, so GitHub gets its acknowledgment.
func TestWebhookTunnelDrainsBeforeClosing(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusOK)
	})
	ft := newFakeTunnel()
	s := tunnelTestServer(handler, &pointedApp{}, ft)
	tun, err := s.openWebhookTunnel(t.Context(), loopbackListener(t))
	require.NoError(t, err)
	tun.serve(make(chan error, 1))

	delivered := make(chan int, 1)
	go func() { delivered <- tunnelRequest(t, http.MethodPost, ft.URL()+"/webhook") }()
	<-entered

	shutdownDone := make(chan error, 1)
	go func() { shutdownDone <- tun.shutdown(t.Context()) }()
	select {
	case <-shutdownDone:
		t.Fatal("shutdown returned while a delivery was in flight")
	case <-time.After(200 * time.Millisecond):
	}
	assert.False(t, ft.isClosed(), "the tunnel stays open while a delivery is in flight")

	close(release)
	require.Equal(t, http.StatusOK, <-delivered)
	require.NoError(t, <-shutdownDone)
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

// runTunnelServer runs serveUntilShutdown with a tunnel on held ports, the
// way schemabot serve --tunnel does, and reports whether background work
// started.
func runTunnelServer(t *testing.T, ft *fakeTunnel, app *pointedApp) (served chan error, started chan struct{}, closed *bool) {
	t.Helper()
	held, ports := holdPorts(t, 2)
	started = make(chan struct{}, 1)
	srv, serverClosed := newBindTestServer(t, slog.New(slog.DiscardHandler), ports[1], http.NotFoundHandler(), func() { started <- struct{}{} })
	srv.listen = held.listen
	srv.tunnel = ft.open
	srv.webhook.pointWebhook = app.point

	runCtx, signalled, stopWatching := watchForShutdownSignal(t.Context())
	t.Cleanup(stopWatching)
	served = make(chan error, 1)
	go func() { served <- serveUntilShutdown(runCtx, srv, signalled, strconv.Itoa(ports[0]), "") }()
	return served, started, serverClosed
}

func waitServed(t *testing.T, served chan error, closed *bool) error {
	t.Helper()
	select {
	case err := <-served:
		*closed = true
		return err
	case <-time.After(runShutdownDeadline):
		require.FailNowf(t, "run did not return", "the server did not return within %s", runShutdownDeadline)
		return nil
	}
}

// A tunnel that cannot open, or an App that cannot be pointed at it, ends
// startup before the server starts any background work, so it never claims
// work it would have to hand back.
func TestServeTunnelFailsBeforeStartingBackgroundWork(t *testing.T) {
	for name, tc := range map[string]struct {
		ft  *fakeTunnel
		app *pointedApp
		err string
	}{
		"tunnel does not open":  {ft: &fakeTunnel{openErr: errors.New("quick tunnel not ready"), done: make(chan error, 1)}, app: &pointedApp{}, err: "quick tunnel not ready"},
		"App cannot be pointed": {ft: newFakeTunnel(), app: &pointedApp{err: errors.New("401 Bad credentials")}, err: "401 Bad credentials"},
	} {
		t.Run(name, func(t *testing.T) {
			served, started, closed := runTunnelServer(t, tc.ft, tc.app)
			err := waitServed(t, served, closed)
			require.ErrorContains(t, err, tc.err)
			select {
			case <-started:
				t.Fatal("background work started behind a tunnel that failed")
			default:
			}
		})
	}
}

// A tunnel that drops while the server runs shuts it down gracefully, and the
// run returns why, so the operator sees the cause.
func TestServeTunnelDropShutsDownGracefully(t *testing.T) {
	ft := newFakeTunnel()
	served, started, closed := runTunnelServer(t, ft, &pointedApp{})
	select {
	case <-started:
	case <-time.After(runShutdownDeadline):
		require.FailNow(t, "the server did not start")
	}

	ft.done <- errors.New("edge connection lost")
	err := waitServed(t, served, closed)
	require.ErrorContains(t, err, "edge connection lost")
	require.ErrorContains(t, err, "webhook tunnel")
	assert.True(t, ft.isClosed())
}

// A server told to stop closes its tunnel on the way down and returns
// cleanly.
func TestServeTunnelStopsOnSignal(t *testing.T) {
	ft := newFakeTunnel()
	served, started, closed := runTunnelServer(t, ft, &pointedApp{})
	select {
	case <-started:
	case <-time.After(runShutdownDeadline):
		require.FailNow(t, "the server did not start")
	}
	self, err := os.FindProcess(os.Getpid())
	require.NoError(t, err)
	require.NoError(t, self.Signal(syscall.SIGTERM))
	require.NoError(t, waitServed(t, served, closed))
	assert.True(t, ft.isClosed())
}
