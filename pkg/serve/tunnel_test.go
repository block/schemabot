package serve

import (
	"context"
	"errors"
	"fmt"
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
// itself, so a request to the URL reaches exactly what the tunnel would. Like
// a real provider, it opens only once a request reaches the origin.
type fakeTunnel struct {
	openErr error
	done    chan error
	mu      sync.Mutex
	url     string
	closed  bool
	// probeStatus is what the origin answered the readiness request.
	probeStatus int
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

func (f *fakeTunnel) provider() *tunnel.Provider {
	return &tunnel.Provider{
		Open: f.open,
		Issued: func(u string) bool {
			return strings.HasPrefix(u, "https://") && strings.Contains(u, ".tunnel.example/")
		},
	}
}

func (f *fakeTunnel) open(ctx context.Context, origin string, _ *slog.Logger) (tunnel.Tunnel, error) {
	if f.openErr != nil {
		return nil, f.openErr
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, origin+"/webhook", strings.NewReader("{}"))
	if err != nil {
		return nil, fmt.Errorf("build readiness request: %w", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("the origin is not serving: %w", err)
	}
	defer resp.Body.Close()
	f.mu.Lock()
	f.url = origin
	f.probeStatus = resp.StatusCode
	f.mu.Unlock()
	return f, nil
}

// fakeApp is a GitHub App's webhook config.
type fakeApp struct {
	mu      sync.Mutex
	url     string
	history []string
	setErr  error
}

func (a *fakeApp) WebhookURL(context.Context) (string, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.url, nil
}

func (a *fakeApp) SetWebhookURL(_ context.Context, u string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.setErr != nil {
		return a.setErr
	}
	a.url = u
	a.history = append(a.history, u)
	return nil
}

func (a *fakeApp) current() string { a.mu.Lock(); defer a.mu.Unlock(); return a.url }
func (a *fakeApp) sets() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.history...)
}

// placeholderWebhook is the URL a freshly created App's webhook points at.
const placeholderWebhook = "https://webhook-url-not-set.invalid/webhook"

func tunnelTestServer(handler http.Handler, app *fakeApp, ft *fakeTunnel) *Server {
	s := &Server{
		logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		webhook: webhookRuntime{handler: handler},
		tunnel:  ft.provider(),
	}
	if app != nil {
		s.webhook.appWebhook = app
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

// A laptop server with --tunnel gets a public webhook address. The origin
// serves before the tunnel opens, so a provider that checks it can reach the
// origin gets a response, but no delivery is accepted until the server has
// started. Then the App is pointed at the tunnel's /webhook, deliveries reach
// the webhook handler, and nothing else the server serves is reachable.
func TestWebhookTunnelServesOnlyTheWebhook(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) })
	app := &fakeApp{url: placeholderWebhook}
	ft := newFakeTunnel()
	s := tunnelTestServer(handler, app, ft)

	tun, err := s.openWebhookTunnel(t.Context(), loopbackListener(t), make(chan error, 1))
	require.NoError(t, err)
	assert.Equal(t, http.StatusServiceUnavailable, ft.probeStatus, "a delivery before the server starts is refused, not acknowledged")
	assert.Equal(t, placeholderWebhook, app.current(), "the App is not pointed before the server starts")

	require.NoError(t, tun.takeDeliveries(t.Context()))
	assert.Equal(t, ft.URL()+"/webhook", app.current())
	assert.Equal(t, http.StatusAccepted, tunnelRequest(t, http.MethodPost, ft.URL()+"/webhook"))
	assert.Equal(t, http.StatusMethodNotAllowed, tunnelRequest(t, http.MethodGet, ft.URL()+"/webhook"))
	assert.Equal(t, http.StatusNotFound, tunnelRequest(t, http.MethodGet, ft.URL()+"/health"))
	assert.Equal(t, http.StatusNotFound, tunnelRequest(t, http.MethodGet, ft.URL()+"/api/databases"))
	assert.Equal(t, http.StatusNotFound, tunnelRequest(t, http.MethodGet, ft.URL()+"/metrics"))

	require.NoError(t, tun.shutdown(t.Context()))
	assert.True(t, ft.isClosed(), "shutdown closes the tunnel")
	assert.Equal(t, placeholderWebhook, app.current(), "shutdown puts the App's webhook back where it was")
}

// A server takes over an App's webhook only when it is unset, a placeholder
// or an earlier tunnel. An App that serves a deployment is refused before the
// tunnel opens, so the deployment keeps its webhooks.
func TestWebhookTunnelTakeover(t *testing.T) {
	for name, tc := range map[string]struct {
		current string
		allowed bool
	}{
		"unset":                 {current: "", allowed: true},
		"placeholder":           {current: placeholderWebhook, allowed: true},
		"earlier tunnel":        {current: "https://old-river.tunnel.example/webhook", allowed: true},
		"a deployment":          {current: "https://schemabot.example.com/webhook", allowed: false},
		"a deployment over ip":  {current: "https://203.0.113.10/webhook", allowed: false},
		"a lookalike of tunnel": {current: "https://tunnel.example.attacker.example/webhook", allowed: false},
	} {
		t.Run(name, func(t *testing.T) {
			app := &fakeApp{url: tc.current}
			ft := newFakeTunnel()
			s := tunnelTestServer(http.NotFoundHandler(), app, ft)
			tun, err := s.openWebhookTunnel(t.Context(), loopbackListener(t), make(chan error, 1))
			if !tc.allowed {
				require.ErrorContains(t, err, "serves another SchemaBot")
				assert.Empty(t, ft.URL(), "no tunnel opens for an App that serves a deployment")
				assert.Equal(t, tc.current, app.current())
				assert.Empty(t, app.sets())
				return
			}
			require.NoError(t, err)
			require.NoError(t, tun.takeDeliveries(t.Context()))
			require.NoError(t, tun.shutdown(t.Context()))
			assert.Equal(t, tc.current, app.current(), "the App's webhook is put back")
		})
	}
}

// --tunnel needs the one App whose webhook it moves.
func TestWebhookTunnelNeedsOneGitHubApp(t *testing.T) {
	ft := newFakeTunnel()
	s := tunnelTestServer(http.NotFoundHandler(), nil, ft)
	_, err := s.openWebhookTunnel(t.Context(), loopbackListener(t), make(chan error, 1))
	require.ErrorContains(t, err, "exactly one GitHub App")
	assert.Empty(t, ft.URL(), "no tunnel opens without an App to point at it")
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
	s := tunnelTestServer(handler, &fakeApp{}, ft)
	tun, err := s.openWebhookTunnel(t.Context(), loopbackListener(t), make(chan error, 1))
	require.NoError(t, err)
	require.NoError(t, tun.takeDeliveries(t.Context()))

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
	s := tunnelTestServer(http.NotFoundHandler(), &fakeApp{}, newFakeTunnel())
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

// tunnelRun is serveUntilShutdown running with a tunnel on held ports, the
// way schemabot serve --tunnel does.
type tunnelRun struct {
	served  chan error
	started chan struct{}
	closed  *bool
	held    *heldPorts
	ports   []int
	// announced receives the webhook URL the server reports once it takes
	// deliveries.
	announced chan string
}

func runTunnelServer(t *testing.T, ft *fakeTunnel, app *fakeApp) *tunnelRun {
	t.Helper()
	held, ports := holdPorts(t, 2)
	r := &tunnelRun{started: make(chan struct{}, 1), served: make(chan error, 1), announced: make(chan string, 1), held: held, ports: ports}
	srv, serverClosed := newBindTestServer(t, slog.New(slog.DiscardHandler), ports[1], http.NotFoundHandler(), func() { r.started <- struct{}{} })
	r.closed = serverClosed
	srv.listen = held.listen
	srv.tunnel = ft.provider()
	srv.webhook.appWebhook = app
	srv.tunnelReady = func(webhookURL string) {
		select {
		case r.announced <- webhookURL:
		default:
		}
	}

	runCtx, signalled, stopWatching := watchForShutdownSignal(t.Context())
	t.Cleanup(stopWatching)
	go func() { r.served <- serveUntilShutdown(runCtx, srv, signalled, strconv.Itoa(ports[0]), "") }()
	return r
}

func (r *tunnelRun) waitStarted(t *testing.T) {
	t.Helper()
	select {
	case <-r.started:
	case <-time.After(runShutdownDeadline):
		require.FailNow(t, "the server did not start")
	}
}

func (r *tunnelRun) wait(t *testing.T) error {
	t.Helper()
	select {
	case err := <-r.served:
		*r.closed = true
		return err
	case <-time.After(runShutdownDeadline):
		require.FailNowf(t, "run did not return", "the server did not return within %s", runShutdownDeadline)
		return nil
	}
}

// An App that serves a deployment, or a tunnel that cannot open, ends startup
// before the server starts any background work, so it never claims work it
// would have to hand back.
func TestServeTunnelFailsBeforeStartingBackgroundWork(t *testing.T) {
	for name, tc := range map[string]struct {
		ft  *fakeTunnel
		app *fakeApp
		err string
	}{
		"tunnel does not open":    {ft: &fakeTunnel{openErr: errors.New("quick tunnel not ready"), done: make(chan error, 1)}, app: &fakeApp{}, err: "quick tunnel not ready"},
		"App serves a deployment": {ft: newFakeTunnel(), app: &fakeApp{url: "https://schemabot.example.com/webhook"}, err: "serves another SchemaBot"},
	} {
		t.Run(name, func(t *testing.T) {
			r := runTunnelServer(t, tc.ft, tc.app)
			require.ErrorContains(t, r.wait(t), tc.err)
			select {
			case <-r.started:
				t.Fatal("background work started behind a tunnel that failed")
			default:
			}
		})
	}
}

// A tunnel that drops while the server runs shuts it down gracefully, puts
// the App's webhook back, and returns why, so the operator sees the cause.
func TestServeTunnelDropShutsDownGracefully(t *testing.T) {
	ft := newFakeTunnel()
	app := &fakeApp{url: placeholderWebhook}
	r := runTunnelServer(t, ft, app)
	r.waitStarted(t)

	ft.done <- errors.New("edge connection lost")
	err := r.wait(t)
	require.ErrorContains(t, err, "edge connection lost")
	require.ErrorContains(t, err, "webhook tunnel")
	assert.True(t, ft.isClosed())
	assert.Equal(t, placeholderWebhook, app.current(), "a lost tunnel leaves the App where it was before")
}

// A listener that fails while the tunnel is open shuts the server down the
// same way, closing the tunnel, and the run returns the listener's error.
func TestServeTunnelListenerFailureClosesTheTunnel(t *testing.T) {
	ft := newFakeTunnel()
	app := &fakeApp{url: placeholderWebhook}
	r := runTunnelServer(t, ft, app)
	r.waitStarted(t)

	listener := r.held.listeners[strconv.Itoa(r.ports[0])]
	require.NoError(t, listener.Listener.Close(), "the HTTP listener fails under the server")
	err := r.wait(t)
	require.ErrorContains(t, err, "http server")
	assert.True(t, ft.isClosed(), "the tunnel closes with the server")
	assert.Equal(t, placeholderWebhook, app.current())
}

// When the App cannot be pointed at the tunnel once the server has started,
// the server shuts down gracefully and says why.
func TestServeTunnelAppThatCannotBePointed(t *testing.T) {
	ft := newFakeTunnel()
	app := &fakeApp{url: placeholderWebhook, setErr: errors.New("401 Bad credentials")}
	r := runTunnelServer(t, ft, app)
	require.ErrorContains(t, r.wait(t), "401 Bad credentials")
	assert.True(t, ft.isClosed())
}

// A server told to stop closes its tunnel on the way down, puts the App's
// webhook back, and returns cleanly.
func TestServeTunnelStopsOnSignal(t *testing.T) {
	ft := newFakeTunnel()
	app := &fakeApp{url: "https://old-river.tunnel.example/webhook"}
	r := runTunnelServer(t, ft, app)
	r.waitStarted(t)
	select {
	case url := <-r.announced:
		assert.Equal(t, ft.URL()+"/webhook", url, "the caller learns the URL the App points at once deliveries are served")
		assert.Equal(t, url, app.current(), "the App points at the tunnel before the URL is announced")
	case <-time.After(runShutdownDeadline):
		require.FailNow(t, "the server did not announce its webhook URL")
	}

	self, err := os.FindProcess(os.Getpid())
	require.NoError(t, err)
	require.NoError(t, self.Signal(syscall.SIGTERM))
	require.NoError(t, r.wait(t))
	assert.True(t, ft.isClosed())
	assert.Equal(t, "https://old-river.tunnel.example/webhook", app.current())
}
