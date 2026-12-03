// Package quicktunnel opens a Cloudflare quick tunnel in process: a random
// https://*.trycloudflare.com address that forwards to a local origin, with no
// Cloudflare account. It runs cloudflared's own quick tunnel command and reads
// the address and connection state from cloudflared's local metrics server,
// the interface cloudflared provides for exactly that.
package quicktunnel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/cloudflare/cloudflared/cmd/cloudflared/cliutil"
	cftunnel "github.com/cloudflare/cloudflared/cmd/cloudflared/tunnel"
	"github.com/urfave/cli/v2"

	"github.com/block/schemabot/pkg/tunnel"
)

const (
	// readyTimeout bounds how long Open waits for the tunnel to provision and
	// connect to Cloudflare's edge.
	readyTimeout = 60 * time.Second
	pollInterval = 250 * time.Millisecond
	// closeTimeout bounds how long Close waits for cloudflared to stop.
	closeTimeout = 10 * time.Second
)

// runCloudflared runs cloudflared's CLI with args until ctx is cancelled or
// the tunnel stops. A variable so tests can stand in for Cloudflare.
var runCloudflared = func(ctx context.Context, version string, args []string) error {
	initOnce.Do(func() {
		// cloudflared closes this channel itself on SIGINT or SIGTERM to drain
		// gracefully; schemabot stops the tunnel by cancelling ctx instead, so
		// the channel is never closed here.
		cftunnel.Init(&cliutil.BuildInfo{
			GoOS:               runtime.GOOS,
			GoArch:             runtime.GOARCH,
			GoVersion:          runtime.Version(),
			CloudflaredVersion: "schemabot-" + version,
		}, make(chan struct{}))
	})
	app := &cli.App{Name: "cloudflared", Commands: cftunnel.Commands()}
	return app.RunContext(ctx, args)
}

var (
	initOnce sync.Once
	// opened ensures one tunnel per process: cloudflared keeps its state in
	// package globals.
	opened sync.Mutex
)

// Provider returns the quick tunnel provider the schemabot binary registers.
func Provider(version string) tunnel.Provider {
	return tunnel.Provider{
		Open: func(ctx context.Context, origin string, logger *slog.Logger) (tunnel.Tunnel, error) {
			return open(ctx, version, origin, logger)
		},
		Issued: Issued,
	}
}

// Issued reports whether webhookURL is a quick tunnel address. Quick tunnels
// are https on a random subdomain of trycloudflare.com, and one that has
// stopped serves no one, so a server may point an App away from it.
func Issued(webhookURL string) bool {
	u, err := url.Parse(webhookURL)
	if err != nil {
		return false
	}
	return u.Scheme == "https" && strings.HasSuffix(u.Hostname(), ".trycloudflare.com")
}

func open(ctx context.Context, version, origin string, logger *slog.Logger) (tunnel.Tunnel, error) {
	if !opened.TryLock() {
		return nil, errors.New("a quick tunnel is already open in this process")
	}
	metricsAddr, err := freeLoopbackAddr(ctx)
	if err != nil {
		opened.Unlock()
		return nil, err
	}

	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	t := &quickTunnel{cancel: cancel, stopped: make(chan struct{}), done: make(chan error, 1)}
	args := []string{
		"cloudflared", "tunnel",
		"--no-autoupdate",
		// No config file: a cloudflared config on this machine must not
		// change where the tunnel sends traffic.
		"--config", "",
		"--loglevel", "warn",
		"--transport-loglevel", "warn",
		"--grace-period", "1s",
		"--metrics", metricsAddr,
		"--url", origin,
	}
	go func() {
		// Unlock before stopped closes, so a tunnel opened right after Close
		// returns finds the process free.
		defer close(t.stopped)
		defer opened.Unlock()
		err := runCloudflared(runCtx, version, args)
		if runCtx.Err() != nil {
			return
		}
		if err == nil {
			err = errors.New("cloudflared stopped")
		}
		t.done <- err
	}()

	url, err := waitReady(ctx, t, "http://"+metricsAddr)
	if err != nil {
		return nil, errors.Join(err, t.Close())
	}
	t.url = url
	logger.Info("Cloudflare quick tunnel connected", "url", url, "origin", origin)
	return t, nil
}

type quickTunnel struct {
	url     string
	cancel  context.CancelFunc
	stopped chan struct{}
	done    chan error
}

func (t *quickTunnel) URL() string        { return t.url }
func (t *quickTunnel) Done() <-chan error { return t.done }

func (t *quickTunnel) Close() error {
	t.cancel()
	select {
	case <-t.stopped:
		return nil
	case <-time.After(closeTimeout):
		return fmt.Errorf("cloudflared did not stop within %s", closeTimeout)
	}
}

// waitReady polls cloudflared's metrics server until the quick tunnel has an
// address and at least one connection to the edge, and returns the address.
func waitReady(ctx context.Context, t *quickTunnel, metricsURL string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, readyTimeout)
	defer cancel()
	client := &http.Client{Timeout: 2 * time.Second}
	var hostname string
	var lastErr error
	for {
		if hostname == "" {
			hostname, lastErr = quickTunnelHostname(ctx, client, metricsURL)
		}
		if hostname != "" {
			var ready bool
			ready, lastErr = connected(ctx, client, metricsURL)
			if ready {
				return "https://" + hostname, nil
			}
		}
		select {
		case err := <-t.done:
			return "", fmt.Errorf("cloudflared stopped before the tunnel connected: %w", err)
		case <-ctx.Done():
			if lastErr != nil {
				return "", fmt.Errorf("quick tunnel not ready within %s: %w", readyTimeout, lastErr)
			}
			return "", fmt.Errorf("quick tunnel not ready within %s", readyTimeout)
		case <-time.After(pollInterval):
		}
	}
}

func quickTunnelHostname(ctx context.Context, client *http.Client, metricsURL string) (string, error) {
	body, status, err := get(ctx, client, metricsURL+"/quicktunnel")
	if err != nil {
		return "", err
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("cloudflared /quicktunnel returned %d", status)
	}
	var resp struct {
		Hostname string `json:"hostname"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return "", fmt.Errorf("decode cloudflared /quicktunnel: %w", err)
	}
	return strings.TrimSpace(resp.Hostname), nil
}

func connected(ctx context.Context, client *http.Client, metricsURL string) (bool, error) {
	_, status, err := get(ctx, client, metricsURL+"/ready")
	if err != nil {
		return false, err
	}
	return status == http.StatusOK, nil
}

func get(ctx context.Context, client *http.Client, url string) ([]byte, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("build request for %s: %w", url, err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("get %s: %w", url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		return nil, 0, fmt.Errorf("read %s: %w", url, err)
	}
	return body, resp.StatusCode, nil
}

// freeLoopbackAddr picks a free loopback port for cloudflared's metrics
// server, which reports the tunnel's address and connection state.
func freeLoopbackAddr(ctx context.Context) (string, error) {
	l, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("find a free loopback port for cloudflared metrics: %w", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		return "", fmt.Errorf("release loopback port %s: %w", addr, err)
	}
	return addr, nil
}
