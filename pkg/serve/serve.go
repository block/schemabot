// Package serve runs the SchemaBot server. It exposes Run as an embeddable
// entrypoint so the server can be started from the CLI or from another process
// that supplies its own ServerConfig — the CLI command is a thin wrapper that
// loads configuration and calls Run.
package serve

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/utils"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"google.golang.org/grpc"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/auth"
	"github.com/block/schemabot/pkg/changeevents"
	"github.com/block/schemabot/pkg/changeevents/sqspublisher"
	"github.com/block/schemabot/pkg/drain"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/engine/planetscale"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/inventory"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/namedlock"
	"github.com/block/schemabot/pkg/panicsafe"
	"github.com/block/schemabot/pkg/postgresconn"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/secrets"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/storage/mysqlstore"
	"github.com/block/schemabot/pkg/storage/postgresstore"
	"github.com/block/schemabot/pkg/targetprobe"
	"github.com/block/schemabot/pkg/tern"
	"github.com/block/schemabot/pkg/webhook"
)

// Option configures Run.
type Option func(*options)

type options struct {
	logger     *slog.Logger
	version    string
	commit     string
	date       string
	engines    map[string]tern.EngineFactory
	authorizer auth.Authorizer
	// localHosted marks a server hosted by RunLocal. It is not a config field
	// because it is not the operator's to set: it says which entry point built
	// this server, and the local one carries boundaries the normal one does
	// not (AZ-6).
	localHosted bool
	// pollDeliveries reads GitHub's events from the App's delivery log
	// instead of waiting for webhooks.
	pollDeliveries bool
}

// WithDeliveryPolling makes the server read its GitHub App's events from the
// App's webhook delivery log instead of waiting for GitHub to send them. It is
// for a server GitHub cannot reach, such as one on a laptop: the server only
// makes outbound requests to GitHub, with nothing in between. It refuses an
// App whose webhook points at a server, which already acts on those events.
//
// Documented in docs/embedding.md (Options); update it in the same change.
func WithDeliveryPolling() Option {
	return func(o *options) { o.pollDeliveries = true }
}

// withLocalHosting marks the server as hosted by the local runtime. It is
// unexported because the only caller that may claim it is RunLocal — a
// deployment that could assert local hosting through a config file or an
// embedder option could assert the boundaries AZ-6 grants it without accepting
// them, and a deployment that could deny it could drop them.
func withLocalHosting() Option {
	return func(o *options) { o.localHosted = true }
}

// WithLogger sets the logger Run uses. A nil logger is ignored so Run keeps
// slog.Default(); when unset, Run uses slog.Default().
//
// Documented in docs/embedding.md (Options); update it in the same change.
func WithLogger(logger *slog.Logger) Option {
	return func(o *options) {
		if logger != nil {
			o.logger = logger
		}
	}
}

// WithEngine registers an Engine factory for a database type this build does not
// provide natively, so an embedder (e.g. a data plane that consumes SchemaBot as
// a module) can supply an engine without the core depending on its package. Run
// registers it on the service (so the operator's in-process clients use it) and
// threads it into the data-plane client factory (so the gRPC/router path uses it
// too). Inputs are validated when Run registers them, failing startup on a bad
// type or nil factory. Registering the same type twice keeps the last factory.
//
// Documented in docs/embedding.md (Register a custom engine); update it in the same change.
func WithEngine(databaseType string, factory tern.EngineFactory) Option {
	return func(o *options) {
		if o.engines == nil {
			o.engines = make(map[string]tern.EngineFactory)
		}
		o.engines[databaseType] = factory
	}
}

// WithBuildInfo sets the build identifiers logged on startup.
//
// Documented in docs/embedding.md (Options); update it in the same change.
func WithBuildInfo(version, commit, date string) Option {
	return func(o *options) {
		o.version = version
		o.commit = commit
		o.date = date
	}
}

const (
	schemabotModulePath = "github.com/block/schemabot"
	// unknownModuleVersion keeps the log field present when the module graph
	// cannot name a version, so a query for the field never silently misses a
	// pod that is running an unidentifiable build.
	unknownModuleVersion = "unknown"
)

// moduleVersion reports the SchemaBot version recorded in the running binary's
// module graph. It resolves only when SchemaBot is a dependency of the main
// module, which is exactly the embedded case.
func moduleVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return unknownModuleVersion
	}
	return versionFromBuildInfo(info)
}

// attributableVersion is the version a storage schema report may attribute
// this binary's embedded schema files to.
//
// The two uses of a version want opposite things from a build the module graph
// cannot name. A log field wants the sentinel present, so a query for the field
// finds the pod running an unidentifiable build instead of silently missing it.
// A report's attribution is prose an operator reads, and there "the schema
// embedded in unknown" reads as a release named unknown — a worse answer than
// the words the report already has for a build it cannot name, which say that
// these are the answering binary's own files without claiming whose build it
// is. So the sentinel stops here, at the one boundary where it would be read as
// a version rather than as a log value.
func attributableVersion(version string) string {
	if version == unknownModuleVersion {
		return ""
	}
	return version
}

// versionFromBuildInfo finds SchemaBot's version among the main module's
// dependencies. A replace directive wins, so a host pinning a fork or a local
// path is reported as what it actually runs rather than as the version it
// nominally requires. A module graph that names no version for the module it
// selected falls back rather than reporting an empty string, so the field is
// worth querying however the build info was produced.
func versionFromBuildInfo(info *debug.BuildInfo) string {
	for _, dep := range info.Deps {
		if dep == nil || dep.Path != schemabotModulePath {
			continue
		}
		version := dep.Version
		if dep.Replace != nil {
			version = dep.Replace.Version
		}
		if version == "" {
			return unknownModuleVersion
		}
		return version
	}
	return unknownModuleVersion
}

type webhookRuntime struct {
	handler http.Handler
	// appName and appID name the App when the server runs as exactly one;
	// appName is empty for a server configured with a single unnamed App.
	appName string
	appID   int64
	// newDeliveryPoller builds a reader of an App's delivery log that hands
	// each event to the webhook handler. It is nil when GitHub is off.
	newDeliveryPoller              func(appName string, appID int64) (*webhook.DeliveryPoller, error)
	startDurableWebhookDispatch    func(context.Context)
	stopDurableWebhookDispatch     func()
	drainInProcessWebhookWork      func(context.Context)
	reconcileTerminalApplyOutcomes func(context.Context)
	// quotaProbes keep each App's installation budgets observed while the
	// server has no GitHub traffic of its own, one probe per App.
	quotaProbes []*ghclient.QuotaProbe
	// startMergeGateProcessor and stopMergeGateProcessor run the processor
	// that re-plans sibling PR checks after a target's schema changes.
	startMergeGateProcessor func(context.Context)
	stopMergeGateProcessor  func()
}

// startQuotaProbes starts every App's quota probe. Every App is marked
// unresolved before any probe starts, so no App's first pass can export a
// healthy aggregate while another App has not reported yet.
func (r webhookRuntime) startQuotaProbes(ctx context.Context) {
	for _, probe := range r.quotaProbes {
		probe.MarkUnresolved()
	}
	for _, probe := range r.quotaProbes {
		probe.Start(ctx)
	}
}

// stopQuotaProbes stops every App's quota probe and waits for it to return.
func (r webhookRuntime) stopQuotaProbes() {
	for _, probe := range r.quotaProbes {
		probe.Stop()
	}
}

// reconcilePass is a running one-shot terminal outcome reconciliation. Start
// detaches the pass from its context on purpose — it repairs terminal PR
// comments and Check Runs an interrupted process left half-written, and a request context
// ending must not leave them that way — which makes Close the only place that
// can put a bound on it. This handle is what gives Close something to bound.
type reconcilePass struct {
	wg     sync.WaitGroup
	cancel context.CancelFunc
}

// Reconciliation drain policy. The pass reads stored apply state and writes
// GitHub comments and Check Runs, so Close waits for it before storage closes
// underneath it.
//
// The timeout covers a pass making progress against a responsive GitHub API and
// abandons one that is not, because an abandoned pass costs nothing that lasts:
// the outcomes it did not reach are still missing, which is exactly the
// condition the next reconcile pass repairs. The grace
// that follows is not a second budget — it is the moment it takes a cancelled
// pass to unwind, so it ends on its own context rather than on a storage pool
// that closed under it.
const (
	terminalOutcomeReconcileDrainTimeout = 5 * time.Second
	terminalOutcomeReconcileCancelGrace  = 2 * time.Second
)

// stop waits for the pass, then cancels it if it has not finished. It reports
// nothing to its caller: every outcome is either routine or already logged, and
// none of them is a reason to fail a close.
func (p *reconcilePass) stop(logger *slog.Logger) {
	if p == nil {
		return
	}
	if drain.Wait(&p.wg, terminalOutcomeReconcileDrainTimeout) {
		return
	}

	logger.Warn("terminal outcome reconciliation did not finish within the shutdown drain; it is being canceled and the outcomes it did not reach are reconciled by the next reconcile pass",
		"drain_timeout", terminalOutcomeReconcileDrainTimeout)
	p.cancel()
	if !drain.Wait(&p.wg, terminalOutcomeReconcileCancelGrace) {
		logger.Warn("terminal outcome reconciliation has not returned since it was canceled; its remaining storage calls will fail as the pool closes",
			"cancel_grace", terminalOutcomeReconcileCancelGrace)
	}
}

// StartTerminalOutcomeReconciliation runs the startup repair of terminal
// outcomes once, in the background. The repair is the one wired as
// reconcileTerminalApplyOutcomes, which skips the republish of unpublished
// outcomes: every replica of a rolling deploy runs this pass within seconds of
// the others, and each republish is an aggregate fold against GitHub, so the
// webhook reconcile pass takes those rows within one interval instead.
func (r webhookRuntime) StartTerminalOutcomeReconciliation(ctx context.Context, logger *slog.Logger) *reconcilePass {
	if r.reconcileTerminalApplyOutcomes == nil {
		logger.Debug("terminal outcome reconciliation disabled")
		return nil
	}

	reconcileCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	pass := &reconcilePass{cancel: cancel}
	pass.wg.Go(func() {
		// The reconcile pass renders GitHub output from stored apply state; a
		// panic on one poisoned row must degrade only this startup pass, not
		// kill the process that serves webhooks and drives applies.
		err := panicsafe.Call(func() error {
			r.reconcileTerminalApplyOutcomes(reconcileCtx)
			return nil
		})
		if err == nil {
			return
		}
		var reconcilePanic *panicsafe.Error
		if !errors.As(err, &reconcilePanic) {
			// The reconcile callback returns nothing, so only a contained panic
			// reaches here today; keep the signal if that invariant changes.
			logger.Error("terminal outcome reconciliation failed", "error", err)
			return
		}
		logger.Error("terminal outcome reconciliation panicked at startup; missing summaries and stranded checks wait for the next reconcile pass",
			"panic", fmt.Sprint(reconcilePanic.Value),
			"stack", string(reconcilePanic.Stack))
		metrics.RecordRecoveredPanic(reconcileCtx, "summary_reconciliation")
	})
	return pass
}

// watchForShutdownSignal returns a context cancelled when SIGINT or SIGTERM
// arrives, the signal that did it, and a stop function that uninstalls the
// handler. The signal is recorded before the cancellation it causes, so a
// later reader can tell a signal apart from the caller cancelling; the two are
// indistinguishable at the context alone.
//
// It is installed before the server is built rather than once it is serving.
// Building blocks on storage, and storage boot is patient by design — it
// retries for minutes while a database is unreachable or a credential is
// rotating. A process signalled inside that window has to act on the signal
// there, because nothing later in its lifecycle will run.
func watchForShutdownSignal(ctx context.Context) (context.Context, <-chan os.Signal, func()) {
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	runCtx, cancel := context.WithCancel(ctx)
	signalled := make(chan os.Signal, 1)
	go func() {
		select {
		case sig := <-sigCh:
			signalled <- sig
			cancel()
		case <-runCtx.Done():
			// The caller's cancellation may be this same signal arriving by
			// another route: a CLI that traps it for every command cancels the
			// context this one is derived from, and the runtime has already
			// delivered to sigCh by then. Take the signal if it is there, so
			// the cause is not decided by which of the two woke first.
			select {
			case sig := <-sigCh:
				signalled <- sig
			default:
			}
		}
	}()

	return runCtx, signalled, func() {
		signal.Stop(sigCh)
		cancel()
	}
}

// logShutdownCause states why the run is ending. A signal and a cancelled
// caller context both end the run context, so the recorded signal is what
// separates them, and an operator needs the separation: it says whether this
// process was told to stop or the process embedding it was.
// grpcDrainTimeout bounds the wait for in-flight RPCs to finish before the gRPC
// server is stopped from under them.
const grpcDrainTimeout = 10 * time.Second

// serverReadHeaderTimeout bounds how long the HTTP and metrics servers wait
// for a request's headers, so a client that opens a connection and sends its
// headers slowly cannot hold the connection for the whole read timeout.
const serverReadHeaderTimeout = 10 * time.Second

// serverMaxHeaderBytes caps the size of a request's headers on the HTTP and
// metrics servers. Webhook deliveries, API calls, and metric scrapes all send
// headers far smaller than this. Without it net/http accepts up to 1 MiB of
// headers on every request.
const serverMaxHeaderBytes = 64 << 10

// stopGRPCServer ends the gRPC server, letting in-flight RPCs finish within
// drainTimeout and stopping them once it is spent.
//
// The bound is what keeps this stage from swallowing the shutdown. This runs as
// a deferred call ahead of Server.Close, so an RPC that never returns would
// otherwise park the whole of the rest of shutdown behind it — every bounded
// drain below included — and the process would outlive its termination grace
// period on the one stage that had no bound.
//
// What the bound buys is the rest of shutdown, not the handler returning. A
// goroutine that ignores its context is not something Go can end, so an expired
// drain walks away from the graceful stop and leaves it parked — the same trade
// every wait in pkg/drain makes. Both listeners are already closed by then, so
// nothing new arrives at a server nobody is waiting for any more, and the
// abandoned handler goes when the process does.
//
// Forcing the point with grpc.Server.Stop is not available here. It takes the
// same lock GracefulStop holds while waiting on the handlers, so calling it on
// a graceful stop that is already parked deadlocks on the one case worth
// forcing. Ending the wait is the part that belongs in SchemaBot; a graceful
// stop that gave up on its own belongs upstream.
func stopGRPCServer(grpcServer *grpc.Server, logger *slog.Logger, drainTimeout time.Duration) {
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		grpcServer.GracefulStop()
	}()

	timer := time.NewTimer(drainTimeout)
	defer timer.Stop()

	select {
	case <-stopped:
	case <-timer.C:
		logger.Warn("gRPC server still had in-flight RPCs when its drain expired; leaving them and continuing shutdown",
			"drain_timeout", drainTimeout)
	}
}

// closeStoppedGRPCListener closes the gRPC listener once the server has
// stopped. The server has usually closed it already, so a listener that is
// already closed is not an error.
func closeStoppedGRPCListener(listener net.Listener, logger *slog.Logger) {
	if err := listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
		logger.Warn("could not close the gRPC listener after the gRPC server stopped", "error", err)
	}
}

func logShutdownCause(ctx context.Context, logger *slog.Logger, signalled <-chan os.Signal) {
	select {
	case sig := <-signalled:
		logger.Info("received shutdown signal", "signal", sig)
	default:
		logger.Info("context canceled, shutting down", "error", ctx.Err())
	}
}

// Run starts the SchemaBot server with the given configuration and blocks until
// it receives SIGINT/SIGTERM or any of its listeners fails, then shuts down
// gracefully. The storage DSN is resolved from cfg (falling back to the
// STORAGE_DSN env var, then MYSQL_DSN);
// PORT and GRPC_PORT are read from the environment. Prometheus metrics are
// served on a dedicated listener at cfg.MetricsListenPort, not on the API port.
//
// This is the standalone path, so signals are SchemaBot's to handle: startup and
// the listeners run under a context that ends when one arrives. The background
// work is the exception, and Close ends it (see serveUntilShutdown). The
// embedding seam (Build, RegisterGRPC, Start, Close) installs no handler at
// all — a library that traps signals out from under its host is a worse defect
// than the one that would fix.
func Run(ctx context.Context, cfg *api.ServerConfig, opts ...Option) error {
	port := getEnv("PORT", "8080")
	grpcPort := os.Getenv("GRPC_PORT")

	runCtx, signalled, stopWatching := watchForShutdownSignal(ctx)
	defer stopWatching()

	srv, err := Build(runCtx, cfg, opts...)
	if err != nil {
		// A build ended by a signal is a routine stop during startup rather
		// than a fault, and this is the only place that distinction is still
		// visible: the error below only ever reports the cancellation.
		select {
		case sig := <-signalled:
			return fmt.Errorf("build server: stopped by signal %s during startup: %w", sig, err)
		default:
		}
		return err
	}
	return serveUntilShutdown(runCtx, srv, signalled, port, grpcPort)
}

// listenForServe binds the TCP port a named server will serve on, so the caller
// learns that the port is taken before it starts any background work. The name
// says which listener failed, since the HTTP and metrics ports are configured
// separately.
func listenForServe(ctx context.Context, name, port string) (net.Listener, error) {
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", ":"+port)
	if err != nil {
		return nil, fmt.Errorf("listen for %s server on port %s: %w", name, port, err)
	}
	return listener, nil
}

// listenOnLoopback binds a port on 127.0.0.1 only.
func listenOnLoopback(ctx context.Context, name, port string) (net.Listener, error) {
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", "127.0.0.1:"+port)
	if err != nil {
		return nil, fmt.Errorf("listen for %s server on 127.0.0.1 port %s: %w", name, port, err)
	}
	return listener, nil
}

// listener returns how Run binds its ports. A server that reads its GitHub
// events from the App's delivery log runs where GitHub cannot reach it, such
// as on a laptop, so its API and metrics listen on loopback only: nothing is
// meant to reach it from outside the machine.
func (s *Server) listener() func(ctx context.Context, name, port string) (net.Listener, error) {
	switch {
	case s.listen != nil:
		return s.listen
	case s.pollDeliveries:
		return listenOnLoopback
	default:
		return listenForServe
	}
}

// serveUntilShutdown serves a built server on Run's listeners until runCtx ends
// or a listener fails, then shuts it down.
//
// Every listener is bound before any of them serves and before Start launches
// the background work, so a port that is already in use fails the run while the
// process has accepted no request and holds no claim.
//
// The background work runs under a context of its own rather than runCtx. The
// operator's drives end on that context, and a drive that ends before Close
// opens the claim drain deregisters its claim: Close then has nothing to hand
// back, and a peer waits out the whole staleness window while this process's
// engine may still be copying. So the signal only stops the listeners, and Close
// ends the background work in its own order — engines down, then claims handed
// back. The context is cancelled after Close returns, so nothing outlives Run.
func serveUntilShutdown(runCtx context.Context, srv *Server, signalled <-chan os.Signal, port, grpcPort string) error {
	backgroundCtx, cancelBackground := context.WithCancel(context.WithoutCancel(runCtx))
	defer cancelBackground()
	defer utils.CloseAndLog(srv)

	// Optionally serve the Tern proto over gRPC (used by
	// docker-compose.grpc.yml). Embedders attach to their own server instead.
	var grpcServer *grpc.Server
	if grpcPort != "" {
		grpcServer = newTernGRPCServer(srv.logger)
		if err := srv.RegisterGRPC(runCtx, grpcServer); err != nil {
			return fmt.Errorf("register grpc tern service: %w", err)
		}
	}

	// Bind every port before anything serves or any background work starts. A
	// port that is already taken must end the process before it has accepted an
	// RPC or claimed an apply, a webhook delivery or a lease. Until a server
	// serves a listener, nothing else closes it, so a failed bind closes the
	// ones already bound.
	listen := srv.listener()
	var bound []net.Listener
	releaseBound := func(err error) error {
		for _, earlier := range bound {
			err = errors.Join(err, earlier.Close())
		}
		return err
	}
	bind := func(name, port string) (net.Listener, error) {
		listener, err := listen(runCtx, name, port)
		if err != nil {
			return nil, releaseBound(err)
		}
		bound = append(bound, listener)
		return listener, nil
	}
	var grpcListener net.Listener
	if grpcServer != nil {
		listener, err := bind("grpc", grpcPort)
		if err != nil {
			return err
		}
		grpcListener = listener
	}
	httpListener, err := bind("http", port)
	if err != nil {
		return err
	}
	// Metrics get their own listener so scrapers never traverse the API port
	// (see ServerConfig.MetricsPort).
	metricsPort := strconv.Itoa(srv.cfg.MetricsListenPort())
	metricsListener, err := bind("metrics", metricsPort)
	if err != nil {
		return err
	}
	errCh := make(chan error, 4)
	// The delivery log is checked here, before anything starts: an App that
	// another server already acts on ends startup before any work is claimed.
	var poller *webhook.DeliveryPoller
	if srv.pollDeliveries {
		poller, err = srv.openDeliveryPoller(runCtx)
		if err != nil {
			return releaseBound(err)
		}
	}

	if grpcServer != nil {
		go func() {
			srv.logger.Info("starting gRPC server", "port", grpcPort)
			// Serve returns ErrServerStopped on GracefulStop during normal
			// shutdown, which is expected. Any other return means the gRPC
			// port has stopped accepting RPCs, so the run shuts down as it
			// does when the HTTP or metrics listener fails, rather than
			// staying up with a port that answers nothing.
			if err := grpcServer.Serve(grpcListener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
				errCh <- fmt.Errorf("grpc server on port %s: %w", grpcPort, err)
			}
		}()
		// GracefulStop closes only a listener Serve has already taken. A run
		// that ends before the goroutine above reaches Serve leaves the
		// listener to that call, which closes it only once it starts, so the
		// run closes it itself after the server stops and never returns while
		// it still holds the gRPC port. Deferred calls run in reverse order, so
		// this close runs after stopGRPCServer. The run does not wait for Serve
		// to return instead: Serve returns only once the graceful stop is
		// done, and stopGRPCServer gives up on a stop that outlasts its drain.
		defer closeStoppedGRPCListener(grpcListener, srv.logger)
		defer stopGRPCServer(grpcServer, srv.logger, grpcDrainTimeout)
	}

	// Start background loops (operator, health monitor, terminal outcome
	// reconciliation). Server.Close stops them.
	srv.Start(backgroundCtx)

	server := &http.Server{
		Handler:           srv.Handler(),
		ReadHeaderTimeout: serverReadHeaderTimeout,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    serverMaxHeaderBytes,
	}

	metricsMux := http.NewServeMux()
	metricsMux.Handle("GET /metrics", srv.MetricsHandler())
	metricsServer := &http.Server{
		Handler:           metricsMux,
		ReadHeaderTimeout: serverReadHeaderTimeout,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    serverMaxHeaderBytes,
	}

	// Each Serve closes its listener when it returns, so the run waits for both
	// before it returns and holds no socket afterwards.
	var serving sync.WaitGroup
	serving.Go(func() {
		srv.logger.Info("starting http server", "port", port)
		if err := server.Serve(httpListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
		}
	})
	serving.Go(func() {
		srv.logger.Info("starting metrics server", "port", metricsPort)
		if err := metricsServer.Serve(metricsListener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("metrics server: %w", err)
		}
	})

	if poller != nil {
		poller.Start(backgroundCtx)
	}

	// Wait for the run context to end — a shutdown signal or the caller
	// cancelling — or for a fatal server error. Both shut the server down the
	// same way below, so a listener that fails still drains the work in
	// flight, and the run returns the error that ended it.
	var runErr error
	select {
	case <-runCtx.Done():
		logShutdownCause(runCtx, srv.logger, signalled)
	case err := <-errCh:
		runErr = err
		srv.logger.Error("server listener failed; shutting the server down", "error", err)
	}

	// The drives keep running until Close, but new claims stop here: an idle
	// driver that claimed during the drains below would start an engine only
	// for Close to halt it and hand the apply to a peer.
	srv.svc.StopClaiming()

	// Graceful shutdown of the delivery poller and both HTTP servers, within
	// one budget; Server.Close (deferred) releases the rest.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// No delivery is read from the log once shutdown begins; one in hand
	// finishes first, as a webhook request in flight does.
	if poller != nil {
		deadline, _ := shutdownCtx.Deadline()
		poller.Stop(time.Until(deadline))
	}

	srv.logger.Info("shutting down server")
	shutdownErr := errors.Join(server.Shutdown(shutdownCtx), metricsServer.Shutdown(shutdownCtx))
	// A Serve that had not started when Shutdown ran returns as soon as it
	// starts, closing its listener on the way out.
	serving.Wait()
	return errors.Join(runErr, shutdownErr)
}

// Server is a built but not-yet-listening SchemaBot server. Build constructs it
// from a ServerConfig; an embedder attaches it to its own gRPC server and HTTP
// mux (RegisterGRPC, Handler), starts its background loops (Start), and releases
// its resources (Close). Run wires the same Server to its own listeners. This is
// the embedding seam: a data plane consuming SchemaBot as a module configures it
// entirely through ServerConfig rather than reimplementing this wiring.
type Server struct {
	changeEvents    *changeevents.Sender
	cfg             *api.ServerConfig
	svc             *api.Service
	storage         storage.Storage
	logger          *slog.Logger
	dataPlaneClient tern.Client
	targetResolver  inventory.Resolver
	// grpcClient is the single-database client RegisterGRPC builds when no
	// target resolver is configured. It is owned here (not by the service) so
	// Close releases it; the resolver-backed dataPlaneClient is the service's
	// default client and is closed by svc.Close.
	grpcClient tern.Client
	webhook    webhookRuntime
	telemetry  *api.Telemetry
	authz      auth.Authorizer
	engines    map[string]tern.EngineFactory
	// listen binds the port a named server will serve on. It is nil outside
	// tests, which means listenForServe. A test sets it to hand over listeners
	// it already holds, because a port it chose and released can be taken by
	// another process before the server binds it.
	listen func(ctx context.Context, name, port string) (net.Listener, error)
	// probeCancel and probeDone are set by Start when a startup target probe is
	// launched; Close cancels the probe and waits on probeDone so an in-flight
	// probe never outlives the resolver and clients svc.Close tears down.
	probeCancel context.CancelFunc
	probeDone   chan struct{}
	// dialect is the storage database's family, resolved once at build time so
	// every later storage operation — including the operator-facing storage
	// schema surface — routes to the same family the bootstrap converged.
	dialect schema.Dialect
	// storageDSN is the DSN the storage pool was opened with. It names the
	// database this instance booted against, which is the only database its
	// storage schema surface may read or converge.
	storageDSN string
	// storageSchema is the one adapter that answers for that database, built
	// once by Build and shared by the HTTP routes and the gRPC service, so the
	// two surfaces cannot come to disagree about which storage they describe.
	storageSchema tern.StorageSchemaService
	// localHosted marks a server the local runtime hosts, which carries
	// boundaries a normally hosted one does not (AZ-6).
	localHosted bool
	// pollDeliveries is WithDeliveryPolling.
	pollDeliveries bool
	// version is the build's SchemaBot version as the logs carry it, which
	// means it may be the unidentifiable-build sentinel. Storage schema
	// reports attribute this binary's embedded files to it, and take it
	// through attributableVersion on the way, because a report is prose and
	// the sentinel is a log value.
	version string
	// reconcile is the terminal outcome pass Start kicked off, nil when Start
	// has not run or the pass is not configured. Close bounds it.
	reconcile *reconcilePass
}

// registerPlanetScaleMTLS registers the configured planetscale.mtls
// certificates with the Go MySQL driver, making every MySQL connection the
// Vitess engine opens (branch hosts and vtgates) present the client identity.
// Unreadable or unparseable certificate material is a hard error so the
// caller fails startup rather than running without the identity the
// endpoints require.
func registerPlanetScaleMTLS(cfg *api.ServerConfig, logger *slog.Logger) error {
	mtls := cfg.PlanetScale.MTLS
	if mtls == nil {
		logger.Debug("planetscale.mtls not configured; Vitess engine MySQL connections use no TLS")
		return nil
	}
	if err := planetscale.RegisterMTLS(planetscale.MTLSConfig{
		CABundlePath:   mtls.CABundle,
		ClientCertPath: mtls.ClientCert,
		ClientKeyPath:  mtls.ClientKey,
	}); err != nil {
		return fmt.Errorf("register PlanetScale mTLS from planetscale.mtls config: %w", err)
	}
	logger.Info("registered PlanetScale mTLS for Vitess engine MySQL connections",
		"ca_bundle", mtls.CABundle,
		"client_cert", mtls.ClientCert,
		"client_key", mtls.ClientKey)
	return nil
}

// validateConfigForBuild runs the config checks Build makes before it opens
// anything. A host that builds its config without the YAML loader skips
// Validate, so these hold it to the same rules: the experimental Strata gate,
// the storage retention windows, and the retired keys that fail startup.
func validateConfigForBuild(cfg *api.ServerConfig) error {
	if err := cfg.ValidateExperimentalStrata(); err != nil {
		return err
	}
	if err := validateStorageRetentionWindows(cfg); err != nil {
		return err
	}
	return cfg.ValidateRetiredKeys()
}

// Build constructs a SchemaBot server from cfg without opening any listener. It
// resolves and migrates storage, constructs the service, registers
// embedder-supplied engines, builds the webhook runtime and (when a target
// resolver is configured) the shared data-plane client, sets up authentication
// and telemetry, and returns a Server. The caller wires it to a transport
// (RegisterGRPC / Handler), starts background work (Start), and releases
// resources (Close). Run is Build plus SchemaBot's own gRPC/HTTP listeners.
//
// Documented in docs/embedding.md (The embedding seam); update it in the same change.
func Build(ctx context.Context, cfg *api.ServerConfig, opts ...Option) (*Server, error) {
	if err := validateConfigForBuild(cfg); err != nil {
		return nil, err
	}
	o := options{logger: slog.Default()}
	for _, opt := range opts {
		opt(&o)
	}
	logger := o.logger
	version := o.version
	if version == "" {
		// A host binary that embeds SchemaBot supplies its own logger and has no
		// reason to know SchemaBot's version. Read it from the module graph, which
		// is where an embedded dependency's version lives, so every log line
		// identifies which SchemaBot the pod is running — and so does every
		// storage schema report, which attributes its embedded files to a build.
		version = moduleVersion()
		logger = logger.With("schemabot_version", version)
	}
	logger.Info("building server", "version", version, "commit", o.commit, "built", o.date)
	cfg.WarnRetiredKeys(logger)

	queues, err := sqspublisher.NewDestinations(ctx, cfg.SQSChangeEvents)
	if err != nil {
		return nil, err
	}
	events, err := changeevents.NewWithPublishers(cfg.ChangeEvents, queues, logger)
	if err != nil {
		return nil, err
	}
	keepEvents := false
	defer func() {
		if !keepEvents {
			events.Close()
		}
	}()

	// Register PlanetScale mTLS before anything else so a worker with
	// missing or unreadable certificate material fails startup immediately
	// instead of failing every Vitess connection it later opens.
	if err := registerPlanetScaleMTLS(cfg, logger); err != nil {
		return nil, err
	}

	// The postgres ceiling only surfaces at apply time (a refusal names it;
	// an attempt below it names nothing), so state the effective value once
	// at startup where operators can correlate it across pods and config
	// revisions.
	logger.Info("PostgreSQL engine native-safe table size ceiling in effect",
		"limit_bytes", cfg.Postgres.NativeSafeTableSizeLimit(),
		"configured", cfg.Postgres.NativeSafeTableSizeLimitBytes != nil)

	// Get storage DSN from config (with fallback to the STORAGE_DSN env var,
	// then MYSQL_DSN)
	dsn, err := cfg.StorageDSN()
	if err != nil {
		return nil, fmt.Errorf("resolve storage DSN: %w", err)
	}
	if dsn == "" {
		return nil, fmt.Errorf("storage DSN not configured (set storage.dsn in config or the STORAGE_DSN env var)")
	}

	// The storage dialect routes schema bootstrapping, the connection pool,
	// and the storage implementation together, so every layer of the storage
	// stack agrees on the database family. Unknown dialects fail startup here.
	dialect, err := cfg.Storage.ResolveDialect()
	if err != nil {
		return nil, fmt.Errorf("resolve storage dialect: %w", err)
	}

	// Storage boot is patient: failures here are expected transients — DNS may
	// not resolve yet when the container starts, and during a credential
	// rotation every new connection is rejected until the mounted secret
	// catches up with the database password. Retrying inside the startup-probe
	// budget lets the pod wait the window out instead of crash-looping
	// through it.
	logger.Info("ensuring storage schema", "dialect", dialect)
	db, storageDSN, err := bootStorage(ctx, cfg, dialect, logger)
	if err != nil {
		return nil, err
	}

	// On any error past this point, close the resources Build has opened so a
	// failed Build leaks neither the pool nor the service.
	success := false
	defer func() {
		if !success {
			utils.CloseAndLog(db)
		}
	}()

	// Apply the storage connection-pool settings. Each knob is configurable via
	// storage.pool; the *OrDefault helpers supply the defaults (and their
	// rationale) from the api package. MaxOpenConns is left unset when zero so
	// the pool stays unbounded, matching database/sql's default.
	pool := cfg.Storage.Pool
	db.SetConnMaxLifetime(pool.ConnMaxLifetimeOrDefault())
	db.SetConnMaxIdleTime(pool.ConnMaxIdleTimeOrDefault())
	db.SetMaxIdleConns(pool.MaxIdleConnsOrDefault())
	if pool.MaxOpenConns > 0 {
		db.SetMaxOpenConns(pool.MaxOpenConns)
	}

	// Log config summary for debugging
	logger.Info("config loaded",
		"databases", len(cfg.Databases),
		"tern_deployments", len(cfg.TernDeployments),
		"repos", len(cfg.Repos),
		"allowed_environments", cfg.AllowedEnvironments,
		"respond_to_unscoped", cfg.ShouldRespondToUnscoped(),
	)
	for name, dbCfg := range cfg.Databases {
		envs := make([]string, 0, len(dbCfg.Environments))
		for env := range dbCfg.Environments {
			envs = append(envs, env)
		}
		logger.Info("registered database", "name", name, "type", dbCfg.Type, "environments", envs)
	}

	// Create service with dependencies
	store, err := newStore(dialect, db, storage.WithMaxDriversPerApply(cfg.MaxDriversPerApply), storage.WithChangeEvents(events, cfg.DatabaseApp, logger))
	if err != nil {
		return nil, err
	}
	svc := api.New(store, cfg, nil, logger)
	defer func() {
		if !success {
			utils.CloseAndLog(svc)
		}
	}()

	// Register embedder-supplied engines before any client is built or the
	// operator starts, so both the operator's in-process clients (via the
	// service) and the data-plane gRPC/router clients can resolve custom
	// database types. Validation lives in RegisterEngine, so a bad type or nil
	// factory fails startup here.
	for databaseType, factory := range o.engines {
		// RegisterEngine's error already names the operation and the database
		// type, so return it as-is rather than double-prefixing.
		if err := svc.RegisterEngine(databaseType, factory); err != nil {
			return nil, err
		}
		logger.Info("registered engine", "database_type", databaseType)
	}

	// Build the webhook runtime before the operator starts so recovered applies
	// can attach PR comment observers. If GitHub is not configured, the runtime
	// serves a disabled webhook endpoint and skips comment reconciliation.
	webhookRuntime, err := buildWebhookRuntime(cfg, svc, logger)
	if err != nil {
		return nil, err
	}

	// When a dynamic target resolver is configured, build the data-plane client (a
	// TargetRouter that resolves each request's target to a connection) and set it
	// as the operator's default client, so the operator resumes durable applies by
	// resolving their target — not just statically-configured deployments. The
	// gRPC transport reuses the same instance.
	var dataPlaneClient tern.Client
	if cfg.TargetResolver.Enabled() {
		dataPlaneClient, err = buildGRPCTernClient(ctx, cfg, store, logger, os.Getenv("TERN_ENVIRONMENT"), o.engines, svc.WakeOperator)
		if err != nil {
			return nil, fmt.Errorf("build data-plane target router: %w", err)
		}
		svc.SetDefaultTernClient(dataPlaneClient)
	}

	// Authentication middleware. With the default (none) auth this is an
	// allow-all NoneAuthorizer that lets every request through (attaching an
	// anonymous user); with "oidc" it validates Bearer JWTs and bypasses
	// non-API paths (/webhook, health) itself.
	authz := o.authorizer
	if authz == nil {
		authz, err = buildServerAuthorizer(ctx, cfg, logger)
		if err != nil {
			return nil, fmt.Errorf("setup auth: %w", err)
		}
	}

	// Initialize telemetry (OTel metrics via Prometheus /metrics endpoint).
	telemetry, err := api.SetupTelemetry(logger)
	if err != nil {
		return nil, fmt.Errorf("setup telemetry: %w", err)
	}

	var targetResolver inventory.Resolver
	if router, ok := dataPlaneClient.(*tern.TargetRouter); ok {
		targetResolver = router.Resolver()
	}
	srv := &Server{
		changeEvents:    events,
		cfg:             cfg,
		svc:             svc,
		storage:         store,
		logger:          logger,
		dataPlaneClient: dataPlaneClient,
		targetResolver:  targetResolver,
		webhook:         webhookRuntime,
		telemetry:       telemetry,
		authz:           authz,
		engines:         o.engines,
		dialect:         dialect,
		storageDSN:      storageDSN,
		version:         version,
		localHosted:     o.localHosted,
		pollDeliveries:  o.pollDeliveries,
	}

	if err := srv.registerStorageSchema(svc); err != nil {
		return nil, err
	}

	success = true
	keepEvents = true
	return srv, nil
}

// Storage boot retry policy. The budget is sized so that even a final attempt
// that runs to the schema-ensure timeout still finishes inside the
// deployment's startup-probe budget: the HTTP listener (and with it /livez)
// only starts after boot completes, so the startup probe is what bounds a pod
// whose storage never becomes reachable.
//
// Documented in docs/embedding.md (Lifecycle rules); update it in the same change.
const (
	storageBootRetryBudget   = 8 * time.Minute
	storageBootRetryInterval = 5 * time.Second
)

// inProcessWebhookDrainTimeout bounds how long Close waits for detached
// in-process webhook goroutines to finish before giving up and letting the
// process exit. It sits within the deployment's overall shutdown grace period.
const inProcessWebhookDrainTimeout = 25 * time.Second

// bootStorage brings up the storage database for a booting server: it applies
// the storage schema, opens the pool, and verifies connectivity, retrying
// failed attempts until the boot budget is spent. The DSN is re-resolved on
// every attempt so file-backed references pick up credentials rotated while
// the server waits.
// It returns the DSN the successful attempt used alongside the pool, so the
// rest of the server can name the storage it actually booted against rather
// than re-resolving a value that may have moved since.
func bootStorage(ctx context.Context, cfg *api.ServerConfig, dialect schema.Dialect, logger *slog.Logger) (*sql.DB, string, error) {
	deadline := time.Now().Add(storageBootRetryBudget)
	for attempt := 1; ; attempt++ {
		db, dsn, err := connectStorage(ctx, cfg, dialect, logger)
		if err == nil {
			return db, dsn, nil
		}
		if storageRefusalIsPermanent(err) {
			return nil, "", fmt.Errorf("storage refused on attempt %d, not retrying: %w", attempt, err)
		}
		if time.Until(deadline) < storageBootRetryInterval {
			return nil, "", fmt.Errorf("storage not ready after %d attempts over %s: %w", attempt, storageBootRetryBudget, err)
		}
		logger.Warn("storage not ready, retrying",
			"attempt", attempt,
			"retry_in", storageBootRetryInterval,
			"budget_remaining", time.Until(deadline).Round(time.Second),
			"error", err)
		select {
		case <-ctx.Done():
			return nil, "", fmt.Errorf("storage boot canceled after %d attempts: %w", attempt, ctx.Err())
		case <-time.After(storageBootRetryInterval):
		}
	}
}

// storageRefusalIsPermanent reports whether a storage boot attempt failed for
// a reason the next attempt meets again unchanged. A storage connection that
// does not keep one PostgreSQL session is a property of the endpoint the DSN
// names, and retrying it only hides the refusal's remedy behind a timeout.
func storageRefusalIsPermanent(err error) bool {
	return errors.Is(err, namedlock.ErrNoSessionAffinity)
}

// connectStorage runs a single storage boot attempt: resolve the DSN, apply
// the storage schema, open the pool, and verify it with a ping. It returns the
// DSN it used so the caller holds the one this pool is dialing.
//
// Every step that can block ends when ctx does, so an instance told to stop
// mid-attempt stops inside the attempt rather than at the end of it. The
// convergence is the longest of the three and carries a budget of its own,
// which is what makes that difference a minutes-long one — and it takes the
// stop as a signal rather than as a context, because it is the one step where
// only a deliberate stop may reach the work (AV-13).
func connectStorage(ctx context.Context, cfg *api.ServerConfig, dialect schema.Dialect, logger *slog.Logger) (*sql.DB, string, error) {
	const pingTimeout = 10 * time.Second
	dsn, err := cfg.StorageDSN()
	if err != nil {
		return nil, "", fmt.Errorf("resolve storage DSN: %w", err)
	}
	// The schema DSN is derived from dsn, the DSN the pool below opens, and
	// is refused when it names a different database. The pool therefore only
	// serves storage this attempt converged, even when the configured
	// reference is rewritten while the attempt runs.
	schemaDSN, err := cfg.StorageSchemaDSNFor(dsn)
	if err != nil {
		return nil, "", fmt.Errorf("resolve storage schema DSN: %w", err)
	}
	if err := api.EnsureSchema(schemaDSN, logger,
		api.WithStopSignal(ctx.Done()),
		api.WithDestructiveSchemaChangePolicy(api.ConfiguredDestructivePolicy(cfg.Storage.AllowDestructiveSchemaChanges), false),
		api.WithPostgresStatementTimeout(cfg.Postgres.StatementTimeoutOrDefault()),
		api.WithDialect(dialect)); err != nil {
		return nil, "", fmt.Errorf("ensure storage schema: %w", err)
	}
	db, err := openStoragePool(dialect, dsn, cfg, logger)
	if err != nil {
		return nil, "", fmt.Errorf("open storage database: %w", err)
	}
	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		utils.CloseAndLog(db)
		return nil, "", fmt.Errorf("ping storage database: %w", err)
	}
	if dialect == schema.DialectMySQL {
		if err := warnWhenMySQLStorageDefaultsToNonUTC(pingCtx, db, logger); err != nil {
			utils.CloseAndLog(db)
			return nil, "", fmt.Errorf("read storage server time zone: %w", err)
		}
	}
	return db, dsn, nil
}

// warnWhenMySQLStorageDefaultsToNonUTC reports, once at connect, a MySQL
// storage server whose default session zone is not UTC. Every session this
// pool opens runs in UTC regardless, so the server's zone does not affect this
// process. It affects a rollout: a pod from a build that does not pin the
// session stamps lease heartbeats in the server's zone, while a pod from this
// build judges them against a UTC cutoff. On such a server, during a rolling
// deploy, a live apply's heartbeat reads as stale by the zone offset and the
// new pod reclaims the apply from its driver. The warning names that condition
// so the operator rolling the fleet knows to stop the old pods before starting
// the new ones.
//
// The zone is measured rather than parsed: the server converts the current
// instant from UTC into its default zone, and the difference is the offset,
// whatever spelling (an offset, a named zone, or SYSTEM) the variable carries.
func warnWhenMySQLStorageDefaultsToNonUTC(ctx context.Context, db *sql.DB, logger *slog.Logger) error {
	const query = `SELECT @@GLOBAL.time_zone, @@GLOBAL.system_time_zone,
		TIMESTAMPDIFF(SECOND, UTC_TIMESTAMP(), CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', @@GLOBAL.time_zone))`
	var defaultZone, systemZone string
	var offsetSeconds sql.NullInt64
	if err := db.QueryRowContext(ctx, query).Scan(&defaultZone, &systemZone, &offsetSeconds); err != nil {
		return fmt.Errorf("measure the storage server's default time zone against UTC: %w", err)
	}
	attrs := []any{
		"default_time_zone", defaultZone,
		"system_time_zone", systemZone,
	}
	if !offsetSeconds.Valid {
		logger.Warn("storage server's default time zone cannot be converted to UTC, so treat it as not UTC: "+
			"this build runs every storage session in UTC, and pods from a build that does not will have their "+
			"lease heartbeats read as stale by the zone offset and their live applies reclaimed. "+
			"Stop the old pods before starting the new ones.", attrs...)
		return nil
	}
	if offsetSeconds.Int64 == 0 {
		logger.Debug("storage server's default time zone is UTC; pinned and unpinned sessions read the same clock", attrs...)
		return nil
	}
	logger.Warn("storage server's default time zone is not UTC: this build runs every storage session in UTC, "+
		"so pods from a build that does not must not share this storage while an apply is in flight; their "+
		"lease heartbeats read as stale by the zone offset and a pod from this build will reclaim a live apply. "+
		"Stop the old pods before starting the new ones.",
		append(attrs, "offset_from_utc", (time.Duration(offsetSeconds.Int64)*time.Second).String())...)
	return nil
}

// pinnedStorageDSN is the reload callback the storage pool re-resolves through
// after an authentication failure, narrowed to the one thing a reload is for.
//
// A rotated credential must be picked up without a restart, so the DSN is
// re-read from the live configuration. The database it names must not move,
// because everything downstream of the boot assumes it did not: the schema this
// server bootstrapped is on the database it booted against, and nothing
// bootstraps the new one. Without this guard an authentication failure is all
// it takes — the pool re-resolves, a config that now names another database
// answers the dial, and the server proceeds against storage whose schema it
// never converged.
//
// So the reload refuses a DSN whose address or database name has changed and
// keeps the pool on the database it booted against, failing the connection
// rather than silently relocating. Adopting new storage is a restart.
func pinnedStorageDSN(dialect schema.Dialect, bootDSN string, cfg *api.ServerConfig, logger *slog.Logger) func() (string, error) {
	boot, bootErr := storageTargetFor(dialect, bootDSN)
	return func() (string, error) {
		if bootErr != nil {
			return "", fmt.Errorf("read the storage target this server booted against: %w", bootErr)
		}
		next, err := cfg.StorageDSN()
		if err != nil {
			return "", fmt.Errorf("re-resolve storage DSN: %w", err)
		}
		resolved, err := storageTargetFor(dialect, next)
		if err != nil {
			return "", fmt.Errorf("read the storage target the current configuration names: %w", err)
		}
		if resolved != boot {
			logger.Error("refusing to reconnect storage: the configured storage has moved since this server booted",
				"booted_against", boot.String(),
				"now_configured", resolved.String(),
				"dialect", dialect)
			return "", fmt.Errorf("the configured storage now names %s, but this server booted against %s. "+
				"Its storage schema was converged on the database it booted against, so restart it to adopt the new storage", resolved, boot)
		}
		return next, nil
	}
}

// openStoragePool opens the long-lived reloadable storage pool for the
// configured dialect. Both connectors re-resolve the DSN on authentication
// failure so a rotated storage credential is picked up without a restart. The
// dispatch fails closed: a dialect without a connector returns an error instead
// of dialing with another family's driver.
//
// The reload callback is built here rather than passed in. Every pool this
// opens must re-resolve through pinnedStorageDSN — a pool handed the raw
// resolver follows a rewritten secret to a database nothing bootstrapped — and
// a parameter is a place for the wrong callback to arrive. With none, there is
// no caller left to get it wrong.
func openStoragePool(dialect schema.Dialect, dsn string, cfg *api.ServerConfig, logger *slog.Logger) (*sql.DB, error) {
	connectTimeout := cfg.Storage.Pool.ConnectTimeoutOrZero()
	reload := pinnedStorageDSN(dialect, dsn, cfg, logger)
	switch dialect {
	case schema.DialectMySQL:
		return mysqlconn.OpenReloadable(dsn, reload,
			mysqlconn.WithConnectTimeout(connectTimeout),
			// Stored plans, locks, and applies scan timestamps into time.Time.
			// This is a storage requirement, including after credential reload.
			func(cfg *mysql.Config) { cfg.ParseTime = true },
			// Storage compares Go-written UTC timestamps against NOW() in
			// lease, lock, and webhook retry predicates, so the session's
			// zone must be UTC whatever the server's system zone is.
			mysqlconn.WithUTCSession())
	case schema.DialectPostgres:
		// The storage pool carries a statement budget of its own so steady-state
		// storage queries run under a value SchemaBot states rather than
		// whatever the platform imposed at the role or database level. It is
		// the ordinary-query budget, not the bootstrap's DDL budget: this pool
		// never executes DDL.
		return postgresconn.OpenReloadable(dsn, reload,
			postgresconn.WithConnectTimeout(connectTimeout),
			postgresconn.WithStatementTimeout(cfg.Postgres.StatementTimeoutOrDefault()))
	default:
		return nil, fmt.Errorf("no storage connector for storage dialect %q (supported: %q, %q)", dialect, schema.DialectMySQL, schema.DialectPostgres)
	}
}

// newStore returns the storage implementation for the configured storage
// dialect. The dispatch fails closed: a dialect without a store returns an
// error instead of running the MySQL implementation against another database
// family.
func newStore(dialect schema.Dialect, db *sql.DB, opts ...storage.Option) (storage.Storage, error) {
	switch dialect {
	case schema.DialectMySQL:
		return mysqlstore.New(db, opts...), nil
	case schema.DialectPostgres:
		return postgresstore.New(db, opts...), nil
	default:
		return nil, fmt.Errorf("no storage implementation for storage dialect %q (supported: %q, %q)", dialect, schema.DialectMySQL, schema.DialectPostgres)
	}
}

// Service returns the underlying API service for embedders that need direct
// access (for example to register additional routes or inspect state).
func (s *Server) Service() *api.Service { return s.svc }

// RegisterGRPC registers the Tern gRPC service on the embedder's server. Call it
// before the server starts serving. When a target resolver is configured the
// shared data-plane client is reused; otherwise a single-database client bound
// to TERN_ENVIRONMENT is built.
//
// Registration installs no panic containment: interceptors cannot be attached
// to an already-constructed grpc.Server, so a handler panic (for example in
// Stop or Cutover) kills the embedding process — the one that drives applies —
// unless the embedder installed RecoveryUnaryInterceptor and
// RecoveryStreamInterceptor when constructing gs. Install them first in
// grpc.ChainUnaryInterceptor / grpc.ChainStreamInterceptor, and never combine
// them with the non-chained grpc.UnaryInterceptor / grpc.StreamInterceptor
// options, which grpc-go runs ahead of the entire chain. The server that Run
// serves installs both by construction.
//
// Registration also cannot raise gs's receive limit. Plan and apply requests
// carry every declared CREATE TABLE, so on gRPC's 4 MiB default a database with
// a few thousand tables is refused with ResourceExhausted. Construct gs with
// grpc.MaxRecvMsgSize(tern.DefaultMaxRecvMsgBytes), as the server Run serves
// does.
//
// Documented in docs/embedding.md (The embedding seam, Lifecycle rules); update it in the same change.
func (s *Server) RegisterGRPC(ctx context.Context, gs *grpc.Server) error {
	client := s.dataPlaneClient
	if client == nil {
		built, err := buildGRPCTernClient(ctx, s.cfg, s.storage, s.logger, os.Getenv("TERN_ENVIRONMENT"), s.engines, s.svc.WakeOperator)
		if err != nil {
			return fmt.Errorf("build grpc tern client: %w", err)
		}
		// Owned by the Server (Close releases it; the service does not close its
		// default client).
		s.grpcClient = built
		// A dispatched apply is queued for this data plane's own operator, which
		// routes each claim by the apply's deployment/environment. A dispatch can
		// carry an environment the static database config does not list, so the
		// operator must fall back to the same client the gRPC transport serves —
		// without it, every claim of a queued apply would fail "tern deployment
		// not configured" and the apply would sit re-claimable forever.
		s.svc.SetDefaultTernClient(built)
		client = built
	}
	// The driver capacity is that of the operators sharing this instance's
	// storage, since those are the operators that run what a control plane
	// sends here, and they share this instance's per-apply cap.
	opts := []tern.ServerOption{tern.WithDriverCapacity(s.storage.DriverPools(), s.cfg.OperationsAtOnce())}
	// The storage-schema service answers for this instance's own storage
	// database, which is the only way a control plane can read it: a data
	// plane's storage is reachable from the data plane, and the gRPC endpoint
	// is the connection that already exists between the two.
	if s.storageSchema != nil {
		opts = append(opts, tern.WithStorageSchemaService(s.storageSchema))
	}
	tern.NewServer(client, s.logger, opts...).Register(gs)
	return nil
}

// Handler returns the SchemaBot HTTP handler: API routes, the webhook endpoint,
// the auth middleware, and OTel instrumentation. An embedder mounts it on its
// own server; Run serves it directly. Prometheus metrics are not part of this
// handler — mount MetricsHandler on a dedicated listener instead.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	s.svc.ConfigureRoutes(mux)
	mux.Handle("POST /webhook", s.webhook.handler)

	authedHandler := withMatchedRoute(mux, s.authz.Middleware(mux))

	// Wrap with OTel HTTP instrumentation for automatic request duration
	// metrics. Its body size metrics are off unless the environment names them
	// in OTEL_GO_X_HTTP_METRICS_OPTIN.
	metricHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		labeler, _ := otelhttp.LabelerFromContext(r.Context())
		labeler.Add(metrics.EnvironmentAttribute(""))
		authedHandler.ServeHTTP(w, r)
	})
	return otelhttp.NewHandler(metricHandler, "schemabot")
}

// withMatchedRoute records the mux pattern a request matches before the auth
// middleware sees it, so the OTel HTTP metrics carry the route of every
// endpoint. The middleware hands the mux a copy of the request carrying the
// verified caller, and the mux records the pattern on that copy, which the
// instrumentation never sees. A request the middleware rejects is labeled with
// its route too, so a burst of 401s names the endpoint it hit. A request that
// matches no route carries no route, even when an embedder's outer mux already
// recorded the pattern this handler is mounted under. The request written here
// is the copy the OTel handler made, so an embedder's own request keeps its
// pattern.
func withMatchedRoute(mux *http.ServeMux, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, r.Pattern = mux.Handler(r)
		next.ServeHTTP(w, r)
	})
}

// MetricsHandler returns the Prometheus /metrics handler. Run serves it on the
// dedicated metrics listener (ServerConfig.MetricsPort); an embedder that owns
// its listeners mounts it wherever its scraper expects it.
func (s *Server) MetricsHandler() http.Handler {
	return s.telemetry.MetricsHandler
}

// Start launches the server's background work: the operator driver pool
// (dispatches queued applies and recovers stale ones), the merge gate
// processor (re-plans sibling PR checks after a target's schema changes), the
// remote-deployment health monitor, the webhook inbox monitor (emits
// durable-inbox depth/backlog metrics), the startup target probe, the GitHub
// quota probe (keeps each App installation's budget observed while no
// deliveries arrive) — all of which run until
// ctx is canceled or Close is called. It also kicks off a one-shot terminal
// outcome reconciliation that, once started, runs independently of ctx (it
// repairs interrupted terminal comments and checks and must not be cut short
// by a request context) until Close bounds it; it runs before the operator so
// recovered applies attach observers first.
//
// The operator starts claiming work as soon as Start returns, so an embedder
// binds its own listeners before calling it: a process that then fails to bind
// would exit holding claims a peer has to wait out.
//
// Documented in docs/embedding.md (The embedding seam, Lifecycle rules); update it in the same change.
func (s *Server) Start(ctx context.Context) {
	s.reconcile = s.webhook.StartTerminalOutcomeReconciliation(ctx, s.logger)
	if s.targetResolver != nil {
		s.startTargetProbe(ctx)
	}
	if s.webhook.startDurableWebhookDispatch != nil {
		s.webhook.startDurableWebhookDispatch(ctx)
	}
	// The merge gate processor starts before the operator on purpose: no
	// apply the operator drives may ever run while the processor that drains
	// its merge gate request is not yet up. Keep this order.
	if s.webhook.startMergeGateProcessor != nil {
		s.webhook.startMergeGateProcessor(ctx)
	}
	s.webhook.startQuotaProbes(ctx)
	s.svc.StartOperator(ctx)
	s.svc.StartRemoteDeploymentHealthMonitor(ctx)
	s.svc.StartWebhookInboxMonitor(ctx)
	s.svc.StartFreezeMonitor(ctx)
	s.svc.StartOperatorStuckPendingMonitor(ctx)
	s.svc.StartPendingDropsDriver(ctx)
}

// startTargetProbe launches the startup target probe on its own goroutine
// under a context Close can cancel. Per-target probes contain their own panics
// on the pool workers (AV-5); the boundary here covers enumeration and pool
// setup, which run on the probe goroutine itself. probeDone closes when the
// goroutine exits, whichever way it exits. Enumeration and every per-target
// step run under the prober's per-target timeout, so once the context is
// cancelled Close's wait is bounded by that timeout whichever step is in
// flight.
func (s *Server) startTargetProbe(ctx context.Context) {
	probeCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	s.probeCancel = cancel
	s.probeDone = done
	probe := targetprobe.New(s.targetResolver, s.logger, 0, 0)
	go func() {
		defer close(done)
		probePanic, _ := panicsafe.Catch(func() error {
			probe.Run(probeCtx)
			return nil
		})
		if probePanic == nil {
			return
		}
		s.logger.Error("target probe: enumeration panicked; the remaining startup work continues",
			"panic", fmt.Sprint(probePanic.Value),
			"stack", string(probePanic.Stack))
		metrics.RecordRecoveredPanic(probeCtx, "target_probe")
	}()
}

// stopTargetProbe cancels a running startup probe and waits for its goroutine
// to exit. In-flight dials observe the cancellation through their context, and
// the prober discards results cut short by it rather than recording them.
func (s *Server) stopTargetProbe() {
	if s.probeCancel == nil {
		s.logger.Debug("target probe: no startup probe was started; nothing to stop")
		return
	}
	s.probeCancel()
	<-s.probeDone
	s.logger.Info("target probe stopped")
}

// Close releases the resources the Server owns and returns all cleanup errors
// encountered, joined together. It stops the startup target probe and the
// merge gate processor, stops the
// operator (before closing the gRPC client it built, see below), shuts down
// telemetry (best-effort: flush failures are logged, not returned), closes
// that gRPC fallback client, and closes the service. svc.Close
// stops the health monitor and closes the service's clients and storage (the
// database pool); it repeats StopOperator, which is idempotent, so that is a
// no-op. It does not stop any gRPC server the embedder owns. Safe to call once
// after Start.
//
// Close returns whether or not the background work it waits for does. Every
// stage that waits carries a bound of its own — the reconciliation pass, the
// durable webhook pool, the in-process webhook drain, the driver pool, the
// telemetry flush — so the worst case is their sum rather than the lifetime of
// whichever goroutine is stuck. Each of those bounds is stated where it is
// declared, alongside what its stage gives up by expiring; none of them gives up
// anything another process cannot redo or reclaim, which is what makes stopping
// the right move when the wait is the thing holding the process open.
//
// Documented in docs/embedding.md (Lifecycle rules); update it in the same change.
func (s *Server) Close() error {
	s.stopTargetProbe()
	s.webhook.stopQuotaProbes()
	s.svc.StopPendingDropsDriver()
	if s.webhook.stopMergeGateProcessor != nil {
		s.webhook.stopMergeGateProcessor()
	}
	if s.webhook.stopDurableWebhookDispatch != nil {
		s.webhook.stopDurableWebhookDispatch()
	}
	// The reconciliation pass runs on a context of its own, so nothing above has
	// asked it to stop and nothing below would wait for it. Bound it here, while
	// the storage it reads is still open.
	s.reconcile.stop(s.logger)
	// Drain the detached in-process webhook goroutines (non-durable event types)
	// before closing storage below, since that already-acked work can still read
	// or write the database. Run/embedders stop the HTTP server before Close, so
	// no new deliveries arrive during the drain.
	if s.webhook.drainInProcessWebhookWork != nil {
		drainCtx, cancelDrain := context.WithTimeout(context.Background(), inProcessWebhookDrainTimeout)
		s.webhook.drainInProcessWebhookWork(drainCtx)
		cancelDrain()
	}
	// Stop the operator before closing the gRPC client below: RegisterGRPC set
	// that client as the service's default, so until the drivers drain, a claim
	// of a queued apply can route to it — closing it first would hand a
	// shutdown-window drive a closed client. StopOperator waits for in-flight
	// drivers and is idempotent, so svc.Close repeating it is a no-op.
	s.svc.StopOperator()
	s.changeEvents.Close()

	var errs []error
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Telemetry shutdown is best-effort: a failure here means the final
	// metrics/traces flush was dropped (e.g. the collector is unreachable or
	// rejects the export), which is not worth failing the close over —
	// embedders treat a Close error as a fatal exit, so returning it would
	// turn a routine SIGTERM rotation into a reported crash.
	if err := s.telemetry.Shutdown(shutdownCtx); err != nil {
		s.logger.Warn("telemetry shutdown failed; final metrics and traces were not exported", "error", err)
	}
	if s.grpcClient != nil {
		if err := s.grpcClient.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close grpc client: %w", err))
		}
	}
	if err := s.svc.Close(); err != nil {
		errs = append(errs, fmt.Errorf("close service: %w", err))
	}
	if len(errs) > 0 {
		return fmt.Errorf("close server: %w", errors.Join(errs...))
	}
	return nil
}

// buildGRPCTernClient builds the tern.Client backing the data-plane gRPC server.
// When a target resolver is configured, it returns a TargetRouter that resolves
// each request's opaque target to a connection per request; the server-level
// environment is unused in this mode because each request carries its own.
// Otherwise it falls back to a single LocalClient bound to the one database
// configured for env.
func buildGRPCTernClient(ctx context.Context, config *api.ServerConfig, st storage.Storage, logger *slog.Logger, env string, engineFactories map[string]tern.EngineFactory, wakeOperator ...func(applyIdentifier, database, environment string)) (tern.Client, error) {
	var wake func(applyIdentifier, database, environment string)
	if len(wakeOperator) > 0 {
		wake = wakeOperator[0]
	}
	if config.TargetResolver.Enabled() {
		resolver, err := config.TargetResolver.BuildResolver(ctx, logger)
		if err != nil {
			return nil, err
		}
		router, err := tern.NewTargetRouter(tern.TargetRouterConfig{
			Resolver:           resolver,
			Storage:            st,
			Logger:             logger,
			LocalClientFactory: grpcLocalClientFactory(config, wake, engineFactories),
		})
		if err != nil {
			return nil, fmt.Errorf("build target router: %w", err)
		}
		return router, nil
	}

	// Single-database fallback selects the one database in config with a local
	// DSN for env. It requires an environment to select against.
	if env == "" {
		return nil, fmt.Errorf("TERN_ENVIRONMENT is required for single-database gRPC mode. Set it or configure target_resolver")
	}

	// A single LocalClient serves exactly one database, so selection must be
	// deterministic and unambiguous. More than one match is a configuration
	// error rather than a nondeterministic pick over map iteration order.
	var matches []string
	for dbName, dbConfig := range config.Databases {
		envConfig, ok := dbConfig.Environments[env]
		if !ok || !envConfig.HasLocalDSN() {
			continue
		}
		matches = append(matches, dbName)
	}
	sort.Strings(matches)
	switch len(matches) {
	case 0:
		return nil, fmt.Errorf("no database with a local DSN found for environment %q in config", env)
	case 1:
		// Exactly one database matches — serve it below.
	default:
		return nil, fmt.Errorf("environment %q matches %d databases with local DSNs (%s). Single-database gRPC mode serves one database. Configure target_resolver to route several", env, len(matches), strings.Join(matches, ", "))
	}

	dbName := matches[0]
	dbConfig := config.Databases[dbName]
	envConfig := dbConfig.Environments[env]
	targetDSN, err := envConfig.ResolveDSN(dbConfig.Type)
	if err != nil {
		return nil, fmt.Errorf("resolve DSN for %s/%s: %w", dbName, env, err)
	}
	metadata, err := config.DirectExecutionMetadata(&envConfig, dbConfig.Type)
	if err != nil {
		return nil, fmt.Errorf("resolve direct_execution metadata for %s/%s: %w", dbName, env, err)
	}
	client, err := localClientFactory(config, wake, engineFactories)(tern.LocalConfig{
		Database:   dbName,
		Type:       dbConfig.Type,
		TargetDSN:  targetDSN,
		Metadata:   metadata,
		TableOwner: envConfig.TableOwner,
	}, st, logger)
	if err != nil {
		return nil, fmt.Errorf("create local client for %s: %w", dbName, err)
	}
	logger.Info("gRPC server using database", "database", dbName, "environment", env)
	return client, nil
}

// grpcLocalClientFactory returns a LocalClientFactory that applies server-level
// policy (pending drops, direct execution) and the embedder-supplied engine
// factories to every LocalClient the data plane builds, so the router and
// single-database paths share identical execution semantics and can resolve
// custom database types.
//
// The targets a router builds clients for come from the target resolver.
func grpcLocalClientFactory(config *api.ServerConfig, wakeOperator func(applyIdentifier, database, environment string), engineFactories map[string]tern.EngineFactory) tern.LocalClientFactory {
	return localClientFactory(config, wakeOperator, engineFactories)
}

// localClientFactory builds the LocalClient for one target, for both the
// router and the single-database data plane.
func localClientFactory(config *api.ServerConfig, wakeOperator func(applyIdentifier, database, environment string), engineFactories map[string]tern.EngineFactory) tern.LocalClientFactory {
	return func(cfg tern.LocalConfig, st storage.Storage, logger *slog.Logger) (tern.Client, error) {
		metadata, err := serverEngineMetadata(config, cfg.Metadata, cfg.Type)
		if err != nil {
			return nil, fmt.Errorf("resolve server policy for database %q: %w", cfg.Database, err)
		}
		cfg.Metadata = metadata
		cfg.PostgresNativeSafeTableSizeLimitBytes = config.Postgres.NativeSafeTableSizeLimit()
		cfg.PostgresConcurrentIndexMaxDuration = config.Postgres.ConcurrentIndexMaxDurationOrDefault()
		cfg.PostgresValidateMaxDuration = config.Postgres.ValidateMaxDurationOrDefault()
		if cfg.WakeOperator == nil {
			cfg.WakeOperator = wakeOperator
		}
		// Merge the embedder registry into this config so custom types always
		// resolve, regardless of whether the resolved config already carries
		// factories. Build a fresh map so the caller's is never mutated, and let
		// any per-config entry win over the server-level registration.
		if len(engineFactories) > 0 {
			merged := make(map[string]tern.EngineFactory, len(engineFactories)+len(cfg.EngineFactories))
			maps.Copy(merged, engineFactories)
			maps.Copy(merged, cfg.EngineFactories)
			cfg.EngineFactories = merged
		}
		return tern.NewLocalClient(cfg, st, logger)
	}
}

// serverEngineMetadata composes the engine metadata a data-plane LocalClient
// runs under: the resolved target's own metadata, overlaid with this server's
// pending drops, Spirit, and direct execution policy. It returns a new map so
// the caller's is never mutated.
func serverEngineMetadata(config *api.ServerConfig, resolved map[string]string, databaseType string) (map[string]string, error) {
	spiritMetadata, err := config.SpiritMetadata()
	if err != nil {
		return nil, fmt.Errorf("resolve spirit config: %w", err)
	}
	directMetadata, err := config.DirectExecutionMetadata(nil, databaseType)
	if err != nil {
		return nil, fmt.Errorf("resolve direct_execution config: %w", err)
	}
	metadata := maps.Clone(resolved)
	if metadata == nil {
		metadata = map[string]string{}
	}
	// Stated either way rather than only when disabled: a data plane that
	// predates the opt-in default reads an absent key as "quarantine", so
	// leaving it out during a rolling deploy would quarantine on a deployment
	// that has turned the quarantine off.
	metadata["pending_drops"] = strconv.FormatBool(config.PendingDropsEnabled())
	// The retention lets the data plane report when each copy it lists
	// expires. An invalid retention is left out, and Validate() rejects it
	// before startup.
	if retention, err := config.PendingDropsRetention(); err != nil {
		slog.Warn("pending drops retention is invalid; quarantined tables are listed without an expiry", "error", err)
	} else {
		metadata[tern.PendingDropsRetentionMetadataKey] = retention.String()
	}
	// No background cleaner runs: the control plane's drivers expire every
	// copy it records. The key still says so, for a client that reads it.
	metadata[tern.PendingDropsCleanupMetadataKey] = tern.PendingDropsCleanupOff
	// What this deployment does with an expired copy a control plane
	// recorded, which every target it executes against shares.
	metadata[tern.PendingDropsExpiryMetadataKey] = config.PendingDropsExpiry()
	// Server-level spirit overrides are defaults; a database's own metadata
	// entry for the same key wins.
	for key, value := range spiritMetadata {
		if _, ok := metadata[key]; !ok {
			metadata[key] = value
		}
	}
	// The direct execution keys are one policy, not independent
	// defaults: a resolved target that states any of them states the whole
	// policy, and the server-wide one does not apply. Merging key by key
	// would let a target enable direct execution while taking its size bound
	// from somewhere else, which is the pairing the bound exists to prevent.
	if !hasDirectExecutionPolicy(metadata) {
		maps.Copy(metadata, directMetadata)
	}
	return metadata, nil
}

// hasDirectExecutionPolicy reports whether resolved target metadata already
// states a direct execution policy of its own.
func hasDirectExecutionPolicy(metadata map[string]string) bool {
	for _, key := range engine.DirectExecutionKeys() {
		if _, ok := metadata[key]; ok {
			return true
		}
	}
	return false
}

func buildWebhookRuntime(serverConfig *api.ServerConfig, svc *api.Service, logger *slog.Logger) (webhookRuntime, error) {
	if len(serverConfig.Apps) > 0 {
		return buildMultiAppWebhookRuntime(serverConfig, svc, logger)
	}
	return buildSingleAppWebhookRuntime(serverConfig, svc, logger)
}

// buildSingleAppWebhookRuntime resolves the single App's private key once, at
// startup, and holds it for the life of the process.
// Documented in docs/github-app-setup.md (Rotating the Private Key);
// update it in the same change.
// Its log message is quoted there and checked by TestKeyRotationLogLinesAreDocumented.
func buildSingleAppWebhookRuntime(serverConfig *api.ServerConfig, svc *api.Service, logger *slog.Logger) (webhookRuntime, error) {
	// The credentials are resolved once and the outcome decides the runtime.
	// An App that is not configured, or whose credentials are declared but not
	// available yet, serves a disabled endpoint. A malformed app ID is a
	// configuration error, not credentials still on their way, so it fails
	// startup rather than serving with GitHub disabled.
	creds, err := serverConfig.GitHub.ResolveCredentials()
	switch {
	case err == nil:
	case errors.Is(err, api.ErrGitHubAppNotConfigured):
		logger.Info("GitHub App not configured — webhook endpoint disabled")
		return disabledWebhookRuntime(logger), nil
	case errors.Is(err, api.ErrGitHubAppCredentialsUnavailable):
		logger.Warn("GitHub App config found but credentials not available yet — webhook endpoint disabled", "error", err)
		return disabledWebhookRuntime(logger), nil
	default:
		return webhookRuntime{}, fmt.Errorf("github: %w", err)
	}

	ghWebhookSecret, err := serverConfig.GitHub.ResolveWebhookSecret()
	if err != nil {
		return webhookRuntime{}, fmt.Errorf("resolve GitHub webhook secret: %w", err)
	}
	if ghWebhookSecret == "" {
		return webhookRuntime{}, fmt.Errorf("GitHub App is configured but webhook secret is empty — set github.webhook-secret to secure the /webhook endpoint")
	}

	repoWebhookSecret, err := serverConfig.GitHub.ResolveRepoWebhookSecret()
	if err != nil {
		return webhookRuntime{}, fmt.Errorf("resolve GitHub repo-webhook secret: %w", err)
	}
	previousWebhookSecret, err := serverConfig.GitHub.ResolvePreviousWebhookSecret()
	if err != nil {
		return webhookRuntime{}, fmt.Errorf("resolve GitHub previous webhook secret: %w", err)
	}
	previousRepoWebhookSecret, err := serverConfig.GitHub.ResolvePreviousRepoWebhookSecret()
	if err != nil {
		return webhookRuntime{}, fmt.Errorf("resolve GitHub previous repo-webhook secret: %w", err)
	}
	if previousRepoWebhookSecret != "" && repoWebhookSecret == "" {
		// Rotating to an empty secret would turn repository webhook dispatch
		// off and refuse every delivery still signed with the old secret.
		return webhookRuntime{}, fmt.Errorf("github.previous-repo-webhook-secret is set but github.repo-webhook-secret resolved to an empty value. Set repo-webhook-secret to the new secret")
	}

	ghClient := ghclient.NewClient(creds.AppID, []byte(creds.PrivateKey), logger,
		ghclient.WithTrustedCheckAppSlugs(serverConfig.GitHub.TrustedCheckAppSlugs),
		ghclient.WithConfigDirHints(serverConfig),
		ghclient.WithListenOnlyRepos(serverConfig),
		ghclient.WithQuotaReserve(serverConfig.GitHub.QuotaReserve))
	handlerOpts := append([]webhook.HandlerOption{
		webhook.WithRepoWebhookSecret([]byte(repoWebhookSecret)),
		webhook.WithPreviousWebhookSecret([]byte(previousWebhookSecret)),
		webhook.WithPreviousRepoWebhookSecret([]byte(previousRepoWebhookSecret)),
		webhook.WithDurableWebhookDispatch(),
		webhook.WithWebhookReconciler(),
	}, webhookReconcileSynthesisOptions(logger)...)
	handlerOpts = append(handlerOpts, checkSuiteRecoveryOptions(logger)...)
	handlerOpts = append(handlerOpts, webhookReconcileScanBoundsOptions(logger)...)
	handlerOpts = append(handlerOpts, synchronizeQuietPeriodOptions(logger)...)
	handler := webhook.NewHandler(svc, ghClient, []byte(ghWebhookSecret), logger, handlerOpts...)
	svc.SetCheckRunBackfiller(handler)
	logger.Info("GitHub webhook endpoint registered",
		"app_id", creds.AppID, "trusted_check_app_slugs", serverConfig.GitHub.TrustedCheckAppSlugs,
		"quota_reserve", serverConfig.GitHub.QuotaReserve,
		"repo_webhook_dispatch", repoWebhookSecret != "",
		"previous_webhook_secret_accepted", previousWebhookSecret != "",
		"previous_repo_webhook_secret_accepted", previousRepoWebhookSecret != "")
	return webhookRuntime{
		startDurableWebhookDispatch:    handler.StartDurableWebhookDispatch,
		stopDurableWebhookDispatch:     handler.StopDurableWebhookDispatch,
		drainInProcessWebhookWork:      handler.DrainInProcessWebhookWork,
		handler:                        handler,
		appID:                          creds.AppID,
		newDeliveryPoller:              handler.NewDeliveryPoller,
		reconcileTerminalApplyOutcomes: handler.ReconcileInterruptedTerminalApplyOutcomes,
		quotaProbes:                    []*ghclient.QuotaProbe{newQuotaProbe(serverConfig, ghClient, "default", logger)},
		startMergeGateProcessor:        handler.StartMergeGateProcessor,
		stopMergeGateProcessor:         handler.StopMergeGateProcessor,
	}, nil
}

// newQuotaProbe builds the quota probe for one App. When the config enumerates
// the repositories the App serves, the probe reads only the installations
// serving them; otherwise any installation may serve a repository, so it reads
// them all.
func newQuotaProbe(serverConfig *api.ServerConfig, client *ghclient.Client, appName string, logger *slog.Logger) *ghclient.QuotaProbe {
	repos, restricted := serverConfig.ReposServedByGitHubApp(appName)
	if !restricted {
		logger.Info("GitHub quota probe reads every installation: the config does not list the repositories this App serves",
			"app_name", appName)
		return client.NewQuotaProbe()
	}
	logger.Info("GitHub quota probe reads the installations serving configured repositories",
		"app_name", appName, "repos", len(repos))
	return client.NewServingQuotaProbe(repos)
}

// disabledWebhookRuntime serves the webhook path while GitHub is off: every
// request is answered 503 so a delivery is refused rather than dropped.
func disabledWebhookRuntime(logger *slog.Logger) webhookRuntime {
	return webhookRuntime{handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		if _, err := w.Write([]byte(`{"error":"GitHub App credentials not available — webhook endpoint is disabled"}`)); err != nil {
			logger.Error("failed to write disabled webhook response", "method", r.Method, "path", r.URL.Path, "error", err)
		}
	})}
}

// buildMultiAppWebhookRuntime constructs a webhook handler that dispatches
// inbound deliveries across multiple GitHub Apps. App-ID resolution and
// duplicate detection are delegated to ServerConfig.ResolveGitHubAppsByID
// so app-id validation has a single source of truth; this function then
// resolves the remaining per-App credentials (private key, webhook secret)
// and assembles the dispatch tables and ClientSet. Any resolution error
// fails startup so a misconfigured multi-App deployment never serves the
// webhook endpoint. Each App's private key is read once, at startup.
// Documented in docs/github-app-setup.md (Rotating the Private Key);
// update it in the same change.
func buildMultiAppWebhookRuntime(serverConfig *api.ServerConfig, svc *api.Service, logger *slog.Logger) (webhookRuntime, error) {
	appsByID, err := serverConfig.ResolveGitHubAppsByID()
	if err != nil {
		return webhookRuntime{}, fmt.Errorf("resolve GitHub Apps: %w", err)
	}

	clients := make(map[string]ghclient.GitHubClientFactory, len(appsByID))
	quotaProbes := make([]*ghclient.QuotaProbe, 0, len(appsByID))
	secretsByApp := make(map[string][]byte, len(appsByID))
	previousSecretsByApp := make(map[string][]byte, len(appsByID))
	appByID := make(map[int64]string, len(appsByID))

	// Iterate App names in sorted order so startup log output is
	// deterministic across restarts.
	type appEntry struct {
		id   int64
		name string
		cfg  api.GitHubAppConfig
	}
	entries := make([]appEntry, 0, len(appsByID))
	var soleAppName string
	var soleAppID int64
	for id, app := range appsByID {
		entries = append(entries, appEntry{id: id, name: app.Name, cfg: app.Config})
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })

	// Repository webhooks are served only in single-App mode, so a repository
	// secret being rotated out has nothing to verify here. Refuse it rather
	// than accept a rotation that does nothing.
	if serverConfig.GitHub.PreviousRepoWebhookSecret != "" {
		return webhookRuntime{}, fmt.Errorf("github.previous-repo-webhook-secret is set, but repository webhooks are not served when apps: is configured. Remove it")
	}
	for _, e := range entries {
		if e.cfg.PreviousRepoWebhookSecret != "" {
			return webhookRuntime{}, fmt.Errorf("app %q sets previous-repo-webhook-secret, but repository webhooks are not served when apps: is configured. Remove it", e.name)
		}
		privateKey, err := e.cfg.ResolvePrivateKey()
		if err != nil {
			return webhookRuntime{}, fmt.Errorf("resolve private key for app %q: %w", e.name, err)
		}
		if privateKey == "" {
			return webhookRuntime{}, fmt.Errorf("app %q private key resolved to empty value", e.name)
		}

		secret, err := e.cfg.ResolveWebhookSecret()
		if err != nil {
			return webhookRuntime{}, fmt.Errorf("resolve webhook secret for app %q: %w", e.name, err)
		}
		if secret == "" {
			return webhookRuntime{}, fmt.Errorf("app %q webhook secret resolved to empty value", e.name)
		}

		appClient := ghclient.NewClient(e.id, []byte(privateKey), logger,
			ghclient.WithTrustedCheckAppSlugs(e.cfg.TrustedCheckAppSlugs),
			ghclient.WithConfigDirHints(serverConfig),
			ghclient.WithListenOnlyRepos(serverConfig),
			ghclient.WithQuotaReserve(e.cfg.QuotaReserve))
		clients[e.name] = appClient
		if len(entries) == 1 {
			// serve --poll reads one App's delivery log, which is
			// unambiguous only when the config names one App.
			soleAppName = e.name
			soleAppID = e.id
		}
		quotaProbes = append(quotaProbes, newQuotaProbe(serverConfig, appClient, e.name, logger))
		secretsByApp[e.name] = []byte(secret)
		appByID[e.id] = e.name

		previousSecret, err := e.cfg.ResolvePreviousWebhookSecret()
		if err != nil {
			return webhookRuntime{}, fmt.Errorf("resolve previous webhook secret for app %q: %w", e.name, err)
		}
		previousSecretsByApp[e.name] = []byte(previousSecret)

		logger.Info("registered GitHub App",
			"app_name", e.name, "app_id", e.id, "trusted_check_app_slugs", e.cfg.TrustedCheckAppSlugs,
			"quota_reserve", e.cfg.QuotaReserve,
			"previous_webhook_secret_accepted", previousSecret != "")
	}

	handlerOpts := append([]webhook.HandlerOption{
		webhook.WithPreviousWebhookSecrets(previousSecretsByApp),
		webhook.WithDurableWebhookDispatch(),
		webhook.WithWebhookReconciler(),
	}, webhookReconcileSynthesisOptions(logger)...)
	handlerOpts = append(handlerOpts, checkSuiteRecoveryOptions(logger)...)
	handlerOpts = append(handlerOpts, webhookReconcileScanBoundsOptions(logger)...)
	handlerOpts = append(handlerOpts, synchronizeQuietPeriodOptions(logger)...)
	handler := webhook.NewHandlerWithDispatch(
		svc,
		ghclient.NewClientSet(clients),
		secretsByApp,
		appByID,
		logger,
		handlerOpts...,
	)
	svc.SetCheckRunBackfiller(handler)
	logger.Info("GitHub multi-App webhook endpoint registered", "apps", len(serverConfig.Apps))
	return webhookRuntime{
		startDurableWebhookDispatch:    handler.StartDurableWebhookDispatch,
		stopDurableWebhookDispatch:     handler.StopDurableWebhookDispatch,
		drainInProcessWebhookWork:      handler.DrainInProcessWebhookWork,
		handler:                        handler,
		reconcileTerminalApplyOutcomes: handler.ReconcileInterruptedTerminalApplyOutcomes,
		quotaProbes:                    quotaProbes,
		appName:                        soleAppName,
		appID:                          soleAppID,
		newDeliveryPoller:              handler.NewDeliveryPoller,
		startMergeGateProcessor:        handler.StartMergeGateProcessor,
		stopMergeGateProcessor:         handler.StopMergeGateProcessor,
	}, nil
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}

// webhookReconcileSynthesisOptions returns the handler option enabling the
// reconciler's missing-head synthesis, unless the operator disabled it with
// WEBHOOK_RECONCILE_SYNTHESIS=false. The kill switch drops the reconciler
// back to a report-only missing-delivery scan with a restart instead of a
// code revert; the missing-delivery log and metric keep flowing either
// way, so detection is unaffected. An unparseable value also disables
// synthesis: the only reason to set the variable is to turn synthesis off,
// so a malformed value ("off", "disabled") is treated as intent to disable —
// an operator reaching for a kill switch mid-incident must get the
// switched-off behavior, not a warning in pod logs they are not watching.
//
// Documented in docs/webhook-recovery.md (The reconciler); update it in the same change.
func webhookReconcileSynthesisOptions(logger *slog.Logger) []webhook.HandlerOption {
	if value := os.Getenv("WEBHOOK_RECONCILE_SYNTHESIS"); value != "" {
		enabled, err := strconv.ParseBool(value)
		if err != nil {
			logger.Error("invalid WEBHOOK_RECONCILE_SYNTHESIS value; webhook reconcile synthesis disabled (fail-safe) — missing-delivery scan will run report-only",
				"value", value, "error", err)
			return nil
		}
		if !enabled {
			logger.Info("webhook reconcile synthesis disabled by WEBHOOK_RECONCILE_SYNTHESIS; missing-delivery scan will run report-only")
			return nil
		}
	}
	return []webhook.HandlerOption{webhook.WithWebhookReconcileSynthesis()}
}

// webhookReconcileScanBoundsOptions returns the handler option sizing the
// reconciler's missing-delivery scan from WEBHOOK_RECONCILE_MAX_PAGES (an
// integer page budget per repository per pass, at least
// webhook.MinWebhookReconcileMaxPages) and
// WEBHOOK_RECONCILE_LOOKBACK (a positive Go duration such as 24h). Either may
// be set alone; an unset variable keeps the package default. Unlike the kill
// switches above, a malformed value here has no safe direction to fail in —
// the operator is tuning, not disabling — so it is logged and ignored, and the
// default stays in force.
func webhookReconcileScanBoundsOptions(logger *slog.Logger) []webhook.HandlerOption {
	maxPages, lookback := parseWebhookReconcileScanBounds(logger)
	if maxPages == 0 && lookback == 0 {
		return nil
	}
	logger.Info("webhook reconcile scan bounds configured from environment",
		"max_pages", maxPages, "lookback", lookback)
	return []webhook.HandlerOption{webhook.WithWebhookReconcileScanBounds(maxPages, lookback)}
}

// parseWebhookReconcileScanBounds reads the scan-bound environment variables,
// returning zero for each that is unset or rejected.
//
// Documented in docs/webhook-recovery.md (The reconciler); update it in the same change.
func parseWebhookReconcileScanBounds(logger *slog.Logger) (maxPages int, lookback time.Duration) {
	if value := os.Getenv("WEBHOOK_RECONCILE_MAX_PAGES"); value != "" {
		switch parsed, err := strconv.Atoi(value); {
		case err != nil:
			logger.Error("invalid WEBHOOK_RECONCILE_MAX_PAGES value; the default reconcile page budget stays in force",
				"value", value, "error", err)
		case parsed < webhook.MinWebhookReconcileMaxPages:
			logger.Error("WEBHOOK_RECONCILE_MAX_PAGES is below the smallest page budget a pass can split between its fresh walk and resumed scan; the default reconcile page budget stays in force",
				"value", value, "min_pages", webhook.MinWebhookReconcileMaxPages)
		default:
			maxPages = parsed
		}
	}
	if value := os.Getenv("WEBHOOK_RECONCILE_LOOKBACK"); value != "" {
		switch parsed, err := time.ParseDuration(value); {
		case err != nil:
			logger.Error("invalid WEBHOOK_RECONCILE_LOOKBACK value; the default reconcile lookback stays in force",
				"value", value, "error", err)
		case parsed <= 0:
			logger.Error("WEBHOOK_RECONCILE_LOOKBACK must be a positive duration; the default reconcile lookback stays in force",
				"value", value)
		default:
			lookback = parsed
		}
	}
	return maxPages, lookback
}

// validateStorageRetentionWindows refuses a storage_retention window that would
// delete rows the webhook reconciler still reads. The fixed floor, GitHub's
// redelivery limit, is api.MinStorageRetentionWebhookEvents and is checked by
// the config itself; a raised reconcile lookback can lift the floor above it,
// and that lookback is resolved from WEBHOOK_RECONCILE_LOOKBACK in this
// package, so this is the one place that knows both the configured window and
// the lookback in force. It fails startup rather than clamping, because a
// silently raised window would hide that the operator's value was wrong.
//
// A server that does not run the webhook reconciler is checked too: it shares
// its storage with deployments that do, and a deployment that omits the
// variable runs the default lookback.
//
// Documented in docs/webhook-recovery.md (Page budget and the cursor); update it in the same change.
func validateStorageRetentionWindows(cfg *api.ServerConfig) error {
	if !cfg.StorageRetentionEnabled() {
		return nil
	}
	window, err := cfg.StorageRetentionWebhookEvents()
	if err != nil {
		return err
	}
	// The malformed-value diagnosis belongs to the one place that applies the
	// lookback, so this check reads it quietly.
	_, lookback := parseWebhookReconcileScanBounds(slog.New(slog.DiscardHandler))
	coverage := webhook.ReconcileInboxCoverageWindow(lookback)
	if window >= coverage.Total() {
		return nil
	}
	return fmt.Errorf("storage_retention.webhook_events is %s, shorter than the %s the webhook reconciler still reads: "+
		"its lookback is %s (WEBHOOK_RECONCILE_LOOKBACK, or its default when unset) plus a %s grace plus a %s failed-delivery cool-off. "+
		"Set storage_retention.webhook_events to at least %s, or shorten WEBHOOK_RECONCILE_LOOKBACK",
		window, coverage.Total(), coverage.Lookback, coverage.Grace, coverage.FailedCoverageCoolOff, coverage.Total())
}

// maxSynchronizeQuietPeriod caps WEBHOOK_SYNCHRONIZE_QUIET_PERIOD. Every push
// waits this long for its plan and its Check Run, so a value such as 15m
// typed for 15s would hold every PR's required check back for a quarter of
// an hour.
const maxSynchronizeQuietPeriod = 2 * time.Minute

// synchronizeQuietPeriodOptions returns the handler option that defers durable
// synchronize deliveries by WEBHOOK_SYNCHRONIZE_QUIET_PERIOD (a Go duration
// such as 15s), so a burst of pushes to one PR plans only its newest head.
// Unset keeps webhook.DefaultSynchronizeQuietPeriod; 0 turns the deferral
// off and plans every push as soon as it arrives. Like the scan bounds, this
// is tuning with no safe direction to fail in, so a malformed, negative, or
// above-ceiling value is logged and ignored and the default stays in force.
func synchronizeQuietPeriodOptions(logger *slog.Logger) []webhook.HandlerOption {
	period := parseSynchronizeQuietPeriod(logger)
	if period == 0 {
		logger.Info("synchronize quiet period disabled by WEBHOOK_SYNCHRONIZE_QUIET_PERIOD; every push will be planned as soon as it arrives")
		return nil
	}
	logger.Info("synchronize deliveries will wait out a quiet period before planning, so a later push in the same burst supersedes them",
		"quiet_period", period)
	return []webhook.HandlerOption{webhook.WithSynchronizeQuietPeriod(period)}
}

// parseSynchronizeQuietPeriod reads WEBHOOK_SYNCHRONIZE_QUIET_PERIOD,
// returning the default when it is unset or rejected and zero when the
// operator turned the quiet period off.
func parseSynchronizeQuietPeriod(logger *slog.Logger) time.Duration {
	value := os.Getenv("WEBHOOK_SYNCHRONIZE_QUIET_PERIOD")
	if value == "" {
		return webhook.DefaultSynchronizeQuietPeriod
	}
	switch parsed, err := time.ParseDuration(value); {
	case err != nil:
		logger.Error("invalid WEBHOOK_SYNCHRONIZE_QUIET_PERIOD value; the default synchronize quiet period stays in force",
			"value", value, "default", webhook.DefaultSynchronizeQuietPeriod, "error", err)
		return webhook.DefaultSynchronizeQuietPeriod
	case parsed < 0:
		logger.Error("WEBHOOK_SYNCHRONIZE_QUIET_PERIOD must not be negative; the default synchronize quiet period stays in force",
			"value", value, "default", webhook.DefaultSynchronizeQuietPeriod)
		return webhook.DefaultSynchronizeQuietPeriod
	case parsed > maxSynchronizeQuietPeriod:
		logger.Error("WEBHOOK_SYNCHRONIZE_QUIET_PERIOD is above its ceiling; the default synchronize quiet period stays in force",
			"value", value, "max", maxSynchronizeQuietPeriod, "default", webhook.DefaultSynchronizeQuietPeriod)
		return webhook.DefaultSynchronizeQuietPeriod
	default:
		return parsed
	}
}

// checkSuiteRecoveryOptions returns the handler option enabling durable
// check_suite.requested recovery, unless the operator disabled it with
// WEBHOOK_CHECK_SUITE_RECOVERY=false. The kill switch makes the webhook
// endpoint acknowledge and ignore check_suite deliveries with a restart
// instead of a code revert; the reconciler's missing-head scan remains the
// recovery backstop either way. An unparseable value also disables recovery:
// the only reason to set the variable is to turn recovery off, so a malformed
// value ("off", "disabled") is treated as intent to disable — an operator
// reaching for a kill switch mid-incident must get the switched-off behavior,
// not a warning in pod logs they are not watching.
//
// Documented in docs/webhook-recovery.md (Recovery from a lost `check_suite` or `pull_request` event); update it in the same change.
func checkSuiteRecoveryOptions(logger *slog.Logger) []webhook.HandlerOption {
	if value := os.Getenv("WEBHOOK_CHECK_SUITE_RECOVERY"); value != "" {
		enabled, err := strconv.ParseBool(value)
		if err != nil {
			logger.Error("invalid WEBHOOK_CHECK_SUITE_RECOVERY value; check-suite recovery disabled (fail-safe) — lost auto-plan deliveries recover only via the reconciler",
				"value", value, "error", err)
			return nil
		}
		if !enabled {
			logger.Info("check-suite recovery disabled by WEBHOOK_CHECK_SUITE_RECOVERY; lost auto-plan deliveries recover only via the reconciler")
			return nil
		}
	}
	return []webhook.HandlerOption{webhook.WithCheckSuiteRecovery()}
}

// buildServerAuthorizer constructs the API authorizer exactly as the server
// wires it: admin teams from PR command authorization, and the scoped groups
// (database operator groups and freeze groups) that widen forward-auth write
// admission. Hosted server builds and tests of their configured authorization use this
// function. The local host injects its private-token authorizer separately and
// rejects service authentication configuration before Build.
func buildServerAuthorizer(ctx context.Context, cfg *api.ServerConfig, logger *slog.Logger) (auth.Authorizer, error) {
	return buildAuthorizer(ctx, cfg.Auth, cfg.PRCommandAuthorization.AdminTeams, cfg.ScopedWriteGroupUnion(), cfg.ControlGroupUnion(), logger)
}

// buildAuthorizer selects the API authorizer from config. The default
// allow-all NoneAuthorizer lets every request through (with an anonymous user
// in context); "oidc" validates Bearer JWTs against the issuer's JWKS. Unknown
// types are rejected so a misconfigured auth type fails closed at startup
// rather than silently disabling auth.
// operatorGroups is the union of every database's operator_groups; forward-auth
// admits its members to the write tier, with per-database enforcement in the
// handlers. controlGroups is the union of every database's control_groups;
// forward-auth admits its members to the control tier only.
func buildAuthorizer(ctx context.Context, cfg api.AuthConfig, adminGroups, operatorGroups, controlGroups []string, logger *slog.Logger) (auth.Authorizer, error) {
	// Embedders can pass a config that never went through the config
	// loader's validation. Validate it here, before choosing an
	// authenticator, so a rule the loader enforces, such as tokens listed
	// under another auth type, also holds for them rather than leaving the
	// API to a type that ignores the tokens.
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid auth config: %w", err)
	}
	switch cfg.Type {
	case "", "none":
		logger.Info("API authentication disabled — all requests allowed; write operations will be logged and counted so unauthenticated mutating traffic stays visible")
		return auth.NoneAuthorizer{Logger: logger}, nil
	case "oidc":
		logger.Info("initializing OIDC authentication", "issuer", cfg.Issuer, "admin_groups", len(adminGroups))
		authz, err := auth.NewOIDCAuthorizer(ctx, auth.OIDCConfig{
			Issuer:      cfg.Issuer,
			Audience:    cfg.Audience,
			GroupsClaim: cfg.GroupsClaim,
			AdminGroups: adminGroups,
		}, logger)
		if err != nil {
			return nil, err
		}
		if len(adminGroups) == 0 {
			logger.Warn("OIDC authentication enabled with no admin groups configured: every write-tier operation, plan included, will be denied; read-tier operations still work. Set pr_command_authorization.admin_teams to allow writes.")
		}
		logger.Info("OIDC authentication enabled", "issuer", cfg.Issuer)
		return authz, nil
	case "forward_auth":
		fa := cfg.ForwardAuth
		logger.Info("initializing forward-auth authentication",
			"trusted_proxy_cidrs", len(fa.TrustedProxyCIDRs),
			"trusted_proxy_spiffe", len(fa.TrustedProxySPIFFE),
			"read_groups", len(fa.ReadGroups),
			"write_groups", len(fa.WriteGroups),
			"operator_groups", len(operatorGroups),
			"control_groups", len(controlGroups),
			"trusted_gateway_spiffe", len(fa.TrustedGatewaySPIFFE),
			"read_service_spiffe", len(fa.ReadServiceSPIFFE),
			"trusted_mesh_loopback_sources", len(fa.TrustedMeshLoopbackSources))
		authz, err := auth.NewForwardAuthAuthorizer(auth.ForwardAuthConfig{
			UserHeader:                 fa.UserHeader,
			GroupsHeader:               fa.GroupsHeader,
			GroupsDelimiter:            fa.GroupsDelimiter,
			TrustedProxySPIFFE:         fa.TrustedProxySPIFFE,
			TrustedProxyCIDRs:          fa.TrustedProxyCIDRs,
			ReadGroups:                 fa.ReadGroups,
			WriteGroups:                fa.WriteGroups,
			OperatorGroups:             operatorGroups,
			ControlGroups:              controlGroups,
			TrustedGatewaySPIFFE:       fa.TrustedGatewaySPIFFE,
			CallerSPIFFEHeader:         fa.CallerSPIFFEHeader,
			ReadServiceSPIFFE:          fa.ReadServiceSPIFFE,
			TrustedMeshLoopbackSources: fa.TrustedMeshLoopbackSources,
		}, logger)
		if err != nil {
			return nil, err
		}
		switch {
		case len(fa.WriteGroups) == 0 && len(operatorGroups) == 0:
			logger.Warn("forward-auth enabled with no write groups configured: all write operations will be denied (read still works). Set auth.forward_auth.write_groups to allow writes.")
		case len(fa.WriteGroups) == 0:
			logger.Warn("forward-auth enabled with no write groups configured: only per-database operator writes will be allowed; operations with no target database (settings, checks) will be denied. Set auth.forward_auth.write_groups to allow admin writes.")
		}
		if len(fa.ReadGroups) == 0 {
			logger.Info("forward-auth enabled with no read groups configured: read operations are open to any authenticated caller from the trusted proxy. Set auth.forward_auth.read_groups to restrict reads.")
		}
		logger.Info("forward-auth authentication enabled")
		return authz, nil
	case "token":
		return buildTokenAuthorizer(ctx, cfg.Tokens, logger)
	default:
		return nil, fmt.Errorf("auth type %q is not yet supported", cfg.Type)
	}
}

// buildTokenAuthorizer resolves each named token's secret reference and builds
// the token authenticator. A reference that fails to resolve stops startup, so
// a missing secret never leaves the API open.
func buildTokenAuthorizer(ctx context.Context, configs []api.APITokenConfig, logger *slog.Logger) (auth.Authorizer, error) {
	tokens := make([]auth.NamedToken, 0, len(configs))
	readOnly := 0
	for _, cfg := range configs {
		value, err := secrets.ResolveContext(ctx, cfg.Token, "")
		if err != nil {
			return nil, fmt.Errorf("resolve API token %q: %w", cfg.Name, err)
		}
		if value == "" {
			return nil, fmt.Errorf("resolve API token %q: its secret reference resolved to an empty value", cfg.Name)
		}
		if cfg.ReadOnly() {
			readOnly++
		}
		tokens = append(tokens, auth.NamedToken{Name: cfg.Name, Value: value, ReadOnly: cfg.ReadOnly()})
	}
	authz, err := auth.NewTokenAuthorizer(tokens, logger)
	if err != nil {
		return nil, fmt.Errorf("build API token authentication: %w", err)
	}
	logger.Info("API token authentication enabled", "tokens", len(tokens), "read_only_tokens", readOnly)
	return authz, nil
}
