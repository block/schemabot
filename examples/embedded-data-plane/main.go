package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/serve"
	"github.com/block/schemabot/pkg/tern"
)

func main() {
	if err := run(); err != nil {
		slog.Error("data plane stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	// The host owns signal handling. SchemaBot installs no handler of its own here.
	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg, err := api.LoadServerConfig()
	if err != nil {
		return err
	}
	// Build retries while storage is unreachable, so give it a context that ends
	// when the host is told to stop.
	srv, err := serve.Build(sigCtx, cfg, serve.WithLogger(logger))
	if err != nil {
		return err
	}

	// Raise the receive limit and contain handler panics. RegisterGRPC cannot do
	// either on a server that already exists.
	gs := grpc.NewServer(
		grpc.MaxRecvMsgSize(tern.DefaultMaxRecvMsgBytes),
		grpc.ChainUnaryInterceptor(serve.RecoveryUnaryInterceptor(logger)),
		grpc.ChainStreamInterceptor(serve.RecoveryStreamInterceptor(logger)),
	)
	if err := srv.RegisterGRPC(sigCtx, gs); err != nil {
		return err
	}

	// Bind before Start: the operator claims work as soon as Start returns.
	lis, err := (&net.ListenConfig{}).Listen(sigCtx, "tcp", ":9090")
	if err != nil {
		return err
	}
	serveErr := make(chan error, 1)
	go func() { serveErr <- gs.Serve(lis) }()

	// The background work must outlive the signal, so give it a context the
	// signal does not cancel. Close ends it, in its own order.
	bgCtx, cancelBackground := context.WithCancel(context.WithoutCancel(sigCtx))
	defer cancelBackground()
	srv.Start(bgCtx)

	// Stop on a signal, or when the listener fails: an operator that keeps
	// claiming applies with no reachable endpoint helps nobody.
	var failure error
	select {
	case <-sigCtx.Done():
	case failure = <-serveErr:
	}

	// Claim no new applies while the listeners drain.
	srv.Service().StopClaiming()
	// Stop the host's own listeners first, within a budget.
	drainGRPC(gs, 30*time.Second)
	// Then end the drives and release resources.
	return errors.Join(failure, srv.Close())
}

// drainGRPC lets in-flight RPCs finish, but never waits past the budget: a stuck
// RPC must not keep the process from reaching Close. Run does the same.
func drainGRPC(gs *grpc.Server, budget time.Duration) {
	stopped := make(chan struct{})
	go func() { defer close(stopped); gs.GracefulStop() }()
	select {
	case <-stopped:
	case <-time.After(budget):
		gs.Stop()
	}
}
