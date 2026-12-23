package serve

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/auth"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
)

// occupiedPort binds a wildcard TCP port and holds it for the test, standing in
// for another process that already listens there.
func occupiedPort(t *testing.T) int {
	t.Helper()

	var config net.ListenConfig
	listener, err := config.Listen(t.Context(), "tcp", ":0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok, "a TCP listener reports a TCP address")
	return addr.Port
}

// newBindTestServer builds a Server whose storage handle points at a closed
// port, so nothing reaches a database. The handle is opened lazily, and
// Server.Close closes it once the run returns; serverClosed tells the cleanup
// whether the run got that far.
func newBindTestServer(t *testing.T, logger *slog.Logger, metricsPort int, metrics http.Handler, dispatchStarted func()) (*Server, *bool) {
	t.Helper()

	db, err := sql.Open("block-mysql", "schemabot@tcp(127.0.0.1:1)/schemabot")
	require.NoError(t, err)
	serverClosed := false
	t.Cleanup(func() {
		if !serverClosed {
			assert.NoError(t, db.Close())
		}
	})
	authorizer, err := auth.NewLocalAuthorizer(strings.Repeat("a", 64), logger)
	require.NoError(t, err)

	store := mysqlstore.New(db)
	return &Server{
		cfg:             &api.ServerConfig{MetricsPort: metricsPort},
		svc:             api.New(store, &api.ServerConfig{}, nil, logger),
		storage:         store,
		dataPlaneClient: stubTernClient{},
		logger:          logger,
		authz:           authorizer,
		telemetry:       &api.Telemetry{MetricsHandler: metrics},
		webhook: webhookRuntime{
			handler:                     http.NotFoundHandler(),
			startDurableWebhookDispatch: func(context.Context) { dispatchStarted() },
		},
	}, &serverClosed
}

// heldPorts are loopback ports a test configures on a Server. Each one stays
// bound from the moment the test chooses it until the server takes it over, so
// no other process can claim the port in between. A port the test released and
// the server bound again by number could be taken by a test running in another
// package, and the run would then fail on a listener the test never meant to
// occupy.
//
// The listeners map is filled by holdPorts and never changes afterwards, so it
// is read without a lock; each listener guards its own state.
type heldPorts struct {
	listeners map[string]*heldListener
}

// heldListener records whether the server took the listener and whether it was
// closed afterwards. mu guards both taken and closed.
type heldListener struct {
	net.Listener
	mu     sync.Mutex
	taken  bool
	closed bool
}

func (l *heldListener) Close() error {
	l.mu.Lock()
	l.closed = true
	l.mu.Unlock()
	if err := l.Listener.Close(); err != nil {
		return fmt.Errorf("close held listener on %s: %w", l.Addr(), err)
	}
	return nil
}

// take marks the listener as handed to the server and reports whether it was
// still free to hand over.
func (l *heldListener) take() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.taken {
		return false
	}
	l.taken = true
	return true
}

// state reports whether the server took the listener and whether it was
// closed.
func (l *heldListener) state() (taken, closed bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.taken, l.closed
}

// holdPorts binds n loopback ports and holds them for the test. Listeners the
// server never takes are closed when the test ends; the ones it takes are its
// own to close.
func holdPorts(t *testing.T, n int) (*heldPorts, []int) {
	t.Helper()

	held := &heldPorts{listeners: make(map[string]*heldListener, n)}
	ports := make([]int, 0, n)
	var config net.ListenConfig
	for range n {
		listener, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
		require.NoError(t, err)
		addr, ok := listener.Addr().(*net.TCPAddr)
		require.True(t, ok, "a TCP listener reports a TCP address")
		held.listeners[strconv.Itoa(addr.Port)] = &heldListener{Listener: listener}
		ports = append(ports, addr.Port)
	}
	t.Cleanup(func() {
		for _, listener := range held.listeners {
			if taken, _ := listener.state(); !taken {
				assert.NoError(t, listener.Close())
			}
		}
	})
	return held, ports
}

// listen is a Server.listen that hands over the held listener for a held port
// and binds any other port for real, so a port another listener occupies still
// fails the way it does in production.
func (h *heldPorts) listen(ctx context.Context, name, port string) (net.Listener, error) {
	if listener, ok := h.listeners[port]; ok && listener.take() {
		return listener, nil
	}
	return listenForServe(ctx, name, port)
}

// requireReleased checks what a failed run did with the listener for port.
// A port bound before the failing one must have been taken and then closed,
// so the failed run holds no socket; a port after it must never have been
// taken, since binding stops at the first failure.
func (h *heldPorts) requireReleased(t *testing.T, port int, name string, boundBeforeFailure bool) {
	t.Helper()

	listener, ok := h.listeners[strconv.Itoa(port)]
	require.True(t, ok, "the %s port is one the test holds", name)
	taken, closed := listener.state()
	if !boundBeforeFailure {
		assert.False(t, taken, "the run must not bind the %s port after an earlier bind failed", name)
		return
	}
	assert.True(t, taken, "the run binds the %s port before the one that is taken", name)
	assert.True(t, closed, "the run closes the %s listener it bound once it has failed", name)
}

// A second `schemabot serve` starts while another process already holds its
// gRPC, HTTP or metrics port. The run must fail on the bind and name the port
// before anything serves or the background work starts: a process that is about
// to exit must not first accept an RPC or claim an apply, a webhook delivery or
// a lease, because that is work a peer then has to wait for or take back. The
// ports it did bind are released, so the failed run leaves no socket behind.
//
// Starting the durable webhook dispatch and the operator both happen in
// Server.Start, so a dispatch that was never started shows that no claimer ran.
func TestServeFailsOnTakenPortBeforeStartingBackgroundWork(t *testing.T) {
	tests := []struct {
		name string
		// taken says which of the three listeners finds its port occupied.
		taken string
		// boundBefore names the listeners the run binds before the taken one,
		// in the order gRPC, HTTP, metrics.
		boundBefore []string
	}{
		{name: "grpc port in use", taken: "grpc"},
		{name: "http port in use", taken: "http", boundBefore: []string{"grpc"}},
		{name: "metrics port in use", taken: "metrics", boundBefore: []string{"grpc", "http"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			var mu sync.Mutex
			logger := slog.New(slog.NewTextHandler(&lockedWriter{mu: &mu, w: &logs}, nil))

			held, free := holdPorts(t, 3)
			ports := map[string]int{"grpc": free[0], "http": free[1], "metrics": free[2]}
			taken := occupiedPort(t)
			ports[tt.taken] = taken

			var dispatchStarted bool
			srv, serverClosed := newBindTestServer(t, logger, ports["metrics"], http.NotFoundHandler(), func() { dispatchStarted = true })
			srv.listen = held.listen

			runCtx, signalled, stopWatching := watchForShutdownSignal(t.Context())
			defer stopWatching()

			served := make(chan error, 1)
			go func() {
				served <- serveUntilShutdown(runCtx, srv, signalled, strconv.Itoa(ports["http"]), strconv.Itoa(ports["grpc"]))
			}()

			var serveErr error
			select {
			case serveErr = <-served:
				*serverClosed = true
			case <-time.After(runShutdownDeadline):
				require.FailNowf(t, "run did not fail", "the server did not return within %s of a taken port", runShutdownDeadline)
			}

			require.Error(t, serveErr)
			require.ErrorIs(t, serveErr, syscall.EADDRINUSE)
			assert.Contains(t, serveErr.Error(), "listen for "+tt.taken+" server on port "+strconv.Itoa(taken))

			for name, port := range ports {
				if name != tt.taken {
					held.requireReleased(t, port, name, slices.Contains(tt.boundBefore, name))
				}
			}

			assert.False(t, dispatchStarted, "the background work must not start behind a port that is taken")
			mu.Lock()
			output := logs.String()
			mu.Unlock()
			assert.NotContains(t, output, "starting gRPC server", "nothing may serve behind a port that is taken")
			assert.NotContains(t, output, "operator started", "the operator must not start behind a port that is taken")
			assert.NotContains(t, output, "failed to claim", "no driver may attempt a claim behind a port that is taken")
		})
	}
}

// The listeners are bound before Start, so each must still end up serving its
// own handler: the API on the HTTP port and the metrics handler on the metrics
// port, and not the other way round.
func TestServeServesEachHandlerOnItsOwnBoundPort(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	held, ports := holdPorts(t, 2)
	httpPort, metricsPort := ports[0], ports[1]
	started := make(chan struct{}, 1)
	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if _, err := io.WriteString(w, "metrics-body"); err != nil {
			t.Errorf("write metrics body: %v", err)
		}
	})
	srv, serverClosed := newBindTestServer(t, logger, metricsPort, metrics, func() { started <- struct{}{} })
	srv.listen = held.listen

	runCtx, signalled, stopWatching := watchForShutdownSignal(t.Context())
	defer stopWatching()
	served := make(chan error, 1)
	go func() { served <- serveUntilShutdown(runCtx, srv, signalled, strconv.Itoa(httpPort), "") }()

	select {
	case <-started:
	case <-time.After(runShutdownDeadline):
		require.FailNowf(t, "run did not start", "the server did not start within %s", runShutdownDeadline)
	}

	client := &http.Client{Timeout: 5 * time.Second}
	get := func(port int, path string) (int, string) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://127.0.0.1:"+strconv.Itoa(port)+path, nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, string(body)
	}

	code, _ := get(httpPort, "/livez")
	assert.Equal(t, http.StatusUnauthorized, code, "the API, behind its authorizer, answers on the HTTP port")
	code, body := get(metricsPort, "/metrics")
	assert.Equal(t, http.StatusOK, code, "metrics answer on the metrics port")
	assert.Equal(t, "metrics-body", body)
	code, _ = get(metricsPort, "/livez")
	assert.Equal(t, http.StatusNotFound, code, "the API is not served on the metrics port")

	self, err := os.FindProcess(os.Getpid())
	require.NoError(t, err)
	require.NoError(t, self.Signal(syscall.SIGTERM))
	select {
	case err := <-served:
		*serverClosed = true
		require.NoError(t, err)
	case <-time.After(runShutdownDeadline):
		require.FailNowf(t, "run did not stop", "the server did not shut down within %s", runShutdownDeadline)
	}
}

// errAcceptBroken stands in for a listener that stops accepting connections
// for good, such as a socket the kernel has torn down.
var errAcceptBroken = errors.New("accept: listener broken")

// acceptFailsListener hands out no connections and fails its pending Accept
// with errAcceptBroken once fail is closed. Close unblocks Accept the way a
// real listener does.
type acceptFailsListener struct {
	net.Listener
	fail      <-chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

func (l *acceptFailsListener) Accept() (net.Conn, error) {
	select {
	case <-l.fail:
		return nil, errAcceptBroken
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *acceptFailsListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

// One listener of a running server stops accepting connections. The run must
// shut down and name the listener that failed, whichever of the three it is,
// so the process exits non-zero and the platform restarts it. A server left
// running would keep claiming work while one of its surfaces answers nothing.
func TestServeShutsDownWhenAListenerFails(t *testing.T) {
	for _, failing := range []string{"grpc", "http", "metrics"} {
		t.Run(failing, func(t *testing.T) {
			logger := slog.New(slog.DiscardHandler)
			held, ports := holdPorts(t, 3)
			grpcPort, httpPort, metricsPort := ports[0], ports[1], ports[2]
			portOf := map[string]int{"grpc": grpcPort, "http": httpPort, "metrics": metricsPort}
			wantPrefix := map[string]string{
				"grpc":    "grpc server on port " + strconv.Itoa(grpcPort) + ": ",
				"http":    "http server: ",
				"metrics": "metrics server: ",
			}[failing]
			started := make(chan struct{}, 1)
			srv, serverClosed := newBindTestServer(t, logger, metricsPort, http.NotFoundHandler(), func() { started <- struct{}{} })

			failAccept := make(chan struct{})
			srv.listen = func(ctx context.Context, name, port string) (net.Listener, error) {
				listener, err := held.listen(ctx, name, port)
				if err != nil || name != failing {
					return listener, err
				}
				return &acceptFailsListener{Listener: listener, fail: failAccept, closed: make(chan struct{})}, nil
			}

			runCtx, signalled, stopWatching := watchForShutdownSignal(t.Context())
			defer stopWatching()
			served := make(chan error, 1)
			go func() {
				served <- serveUntilShutdown(runCtx, srv, signalled, strconv.Itoa(httpPort), strconv.Itoa(grpcPort))
			}()

			select {
			case <-started:
			case <-time.After(runShutdownDeadline):
				require.FailNowf(t, "run did not start", "the server did not start within %s", runShutdownDeadline)
			}
			close(failAccept)

			var serveErr error
			select {
			case serveErr = <-served:
				*serverClosed = true
			case <-time.After(runShutdownDeadline):
				require.FailNowf(t, "run did not stop", "the server kept running %s after its %s listener failed", runShutdownDeadline, failing)
			}

			require.ErrorIs(t, serveErr, errAcceptBroken)
			assert.Contains(t, serveErr.Error(), wantPrefix+errAcceptBroken.Error())
			for _, name := range []string{"http", "metrics"} {
				if name != failing {
					held.requireReleased(t, portOf[name], name, true)
				}
			}
		})
	}
}

// gatedHandler holds the goroutine that logs the record gate until release is
// closed, standing in for a scheduler that starts that goroutine late. When
// trigger is set, the first record with that message closes release
// releaseDelay later.
type gatedHandler struct {
	slog.Handler
	gate         string
	trigger      string
	releaseDelay time.Duration
	release      chan struct{}
	once         *sync.Once
}

func (h gatedHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h gatedHandler) Handle(ctx context.Context, r slog.Record) error {
	switch r.Message {
	case h.gate:
		<-h.release
	case h.trigger:
		h.once.Do(func() { time.AfterFunc(h.releaseDelay, func() { close(h.release) }) })
	}
	return h.Handler.Handle(ctx, r)
}

// A listener can fail before another server's goroutine has reached its Serve
// call. The run must still have closed every listener it bound when it
// returns, so a restarted process can bind the same ports at once. The HTTP
// and metrics runs are waited for, and the gRPC listener is closed after the
// gRPC server stops, since GracefulStop closes only a listener Serve has
// taken.
func TestServeReleasesEveryPortWhenAServeCallStartsLate(t *testing.T) {
	cases := []struct {
		name    string
		failing string
		handler func(release chan struct{}) gatedHandler
		late    []string
	}{
		{
			name:    "the gRPC server starts after the http listener fails",
			failing: "http",
			handler: func(release chan struct{}) gatedHandler {
				return gatedHandler{Handler: slog.DiscardHandler, gate: "starting gRPC server", release: release, once: &sync.Once{}}
			},
			late: []string{"grpc"},
		},
		{
			name:    "the http server starts after the gRPC listener fails",
			failing: "grpc",
			handler: func(release chan struct{}) gatedHandler {
				return gatedHandler{Handler: slog.DiscardHandler, gate: "starting http server", trigger: "shutting down server", releaseDelay: 200 * time.Millisecond, release: release, once: &sync.Once{}}
			},
			late: []string{"http", "metrics"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			handler := tc.handler(release)
			if handler.trigger == "" {
				t.Cleanup(func() { close(release) })
			}
			held, ports := holdPorts(t, 3)
			grpcPort, httpPort, metricsPort := ports[0], ports[1], ports[2]
			portOf := map[string]int{"grpc": grpcPort, "http": httpPort, "metrics": metricsPort}
			started := make(chan struct{}, 1)
			srv, serverClosed := newBindTestServer(t, slog.New(handler), metricsPort, http.NotFoundHandler(), func() { started <- struct{}{} })

			failAccept := make(chan struct{})
			srv.listen = func(ctx context.Context, name, port string) (net.Listener, error) {
				listener, err := held.listen(ctx, name, port)
				if err != nil || name != tc.failing {
					return listener, err
				}
				return &acceptFailsListener{Listener: listener, fail: failAccept, closed: make(chan struct{})}, nil
			}

			runCtx, signalled, stopWatching := watchForShutdownSignal(t.Context())
			defer stopWatching()
			served := make(chan error, 1)
			go func() {
				served <- serveUntilShutdown(runCtx, srv, signalled, strconv.Itoa(httpPort), strconv.Itoa(grpcPort))
			}()

			select {
			case <-started:
			case <-time.After(runShutdownDeadline):
				require.FailNowf(t, "run did not start", "the server did not start within %s", runShutdownDeadline)
			}
			close(failAccept)

			select {
			case err := <-served:
				*serverClosed = true
				require.ErrorIs(t, err, errAcceptBroken)
			case <-time.After(runShutdownDeadline):
				require.FailNowf(t, "run did not stop", "the server kept running %s after its %s listener failed", runShutdownDeadline, tc.failing)
			}
			for _, name := range tc.late {
				held.requireReleased(t, portOf[name], name, true)
			}
		})
	}
}

// temporaryAcceptError is an accept failure the listener expects to clear,
// such as running out of file descriptors for a moment.
type temporaryAcceptError struct{}

func (temporaryAcceptError) Error() string   { return "accept: too many open files" }
func (temporaryAcceptError) Temporary() bool { return true }
func (temporaryAcceptError) Timeout() bool   { return false }

// temporarilyFailingListener fails its first failures Accept calls with a
// temporary error, then closes retrying once a caller is waiting on the next
// Accept and blocks there until Close.
type temporarilyFailingListener struct {
	net.Listener
	failures  atomic.Int32
	retrying  chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
}

func (l *temporarilyFailingListener) Accept() (net.Conn, error) {
	switch remaining := l.failures.Add(-1); {
	case remaining >= 0:
		return nil, temporaryAcceptError{}
	case remaining == -1:
		close(l.retrying)
	}
	<-l.closed
	return nil, net.ErrClosed
}

func (l *temporarilyFailingListener) Close() error {
	l.closeOnce.Do(func() { close(l.closed) })
	return l.Listener.Close()
}

// The gRPC listener of a running server hits a burst of temporary accept
// errors. The server retries them and keeps running, so a brief shortage such
// as file descriptors does not restart the process. Only a listener that stops
// accepting for good ends the run.
func TestServeKeepsRunningThroughTemporaryGRPCAcceptErrors(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	held, ports := holdPorts(t, 3)
	grpcPort, httpPort, metricsPort := ports[0], ports[1], ports[2]
	started := make(chan struct{}, 1)
	srv, serverClosed := newBindTestServer(t, logger, metricsPort, http.NotFoundHandler(), func() { started <- struct{}{} })

	listener := &temporarilyFailingListener{retrying: make(chan struct{}), closed: make(chan struct{})}
	listener.failures.Store(5)
	srv.listen = func(ctx context.Context, name, port string) (net.Listener, error) {
		bound, err := held.listen(ctx, name, port)
		if err != nil || name != "grpc" {
			return bound, err
		}
		listener.Listener = bound
		return listener, nil
	}

	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	runCtx, signalled, stopWatching := watchForShutdownSignal(parent)
	defer stopWatching()
	served := make(chan error, 1)
	go func() {
		served <- serveUntilShutdown(runCtx, srv, signalled, strconv.Itoa(httpPort), strconv.Itoa(grpcPort))
	}()

	select {
	case <-started:
	case <-time.After(runShutdownDeadline):
		require.FailNowf(t, "run did not start", "the server did not start within %s", runShutdownDeadline)
	}
	select {
	case <-listener.retrying:
	case err := <-served:
		*serverClosed = true
		require.FailNowf(t, "run stopped on a temporary accept error", "%v", err)
	case <-time.After(runShutdownDeadline):
		require.FailNowf(t, "accept was not retried", "the gRPC server did not retry its temporary accept errors within %s", runShutdownDeadline)
	}

	cancel()
	select {
	case err := <-served:
		*serverClosed = true
		require.NoError(t, err)
	case <-time.After(runShutdownDeadline):
		require.FailNowf(t, "run did not stop", "the server did not shut down within %s", runShutdownDeadline)
	}
}

// A server that reads its GitHub events from the App's delivery log runs
// where nothing outside the machine is meant to reach it, so its API and
// metrics listen on loopback only. Without --poll it listens on every
// interface, as a server GitHub sends webhooks to must.
func TestPollingServerListensOnLoopbackOnly(t *testing.T) {
	polling := &Server{pollDeliveries: true}
	l, err := polling.listener()(t.Context(), "http", "0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, l.Close()) })
	addr, ok := l.Addr().(*net.TCPAddr)
	require.True(t, ok)
	assert.True(t, addr.IP.IsLoopback(), "listening on %s", addr)

	webhooks := &Server{}
	l2, err := webhooks.listener()(t.Context(), "http", "0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, l2.Close()) })
	addr2, ok := l2.Addr().(*net.TCPAddr)
	require.True(t, ok)
	assert.False(t, addr2.IP.IsLoopback(), "listening on %s", addr2)
}
