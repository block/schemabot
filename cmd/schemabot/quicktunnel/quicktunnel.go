// Package quicktunnel opens a Cloudflare quick tunnel in process: a random
// https://*.trycloudflare.com address that forwards to a local origin, with no
// Cloudflare account. It runs cloudflared's own quick tunnel command and reads
// the address and connection state from cloudflared's local metrics server,
// the interface cloudflared provides for exactly that.
package quicktunnel

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"reflect"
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
	// reachableTimeout bounds how long Open waits, once the tunnel is
	// connected, for its public address to resolve and reach the origin.
	reachableTimeout = 60 * time.Second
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
	return cloudflaredApp(cftunnel.Commands()).RunContext(ctx, args)
}

// cloudflaredApp is the CLI app that runs cloudflared's commands inside
// schemabot. Two things make it safe to embed. Its errors come back from
// RunContext instead of exiting the process, since urfave/cli exits on an
// error that carries an exit code unless the app handles it, and an exit here
// would skip schemabot's graceful shutdown. And no environment variable sets
// any of its flags: every flag the tunnel needs is passed explicitly, and a
// variable such as TUNNEL_TOKEN, TUNNEL_BASTION or TUNNEL_HELLO_WORLD in
// schemabot's environment must not send the tunnel anywhere but the webhook
// listener.
func cloudflaredApp(commands []*cli.Command) *cli.App {
	ignoreEnvironment(commands)
	return &cli.App{
		Name:           "cloudflared",
		Commands:       commands,
		ExitErrHandler: func(*cli.Context, error) {},
	}
}

// ignoreEnvironment removes the environment variables bound to every flag of
// commands and their subcommands. It changes only these command values, not
// the process environment.
func ignoreEnvironment(commands []*cli.Command) {
	for _, c := range commands {
		for _, f := range c.Flags {
			clearEnvVars(reflect.ValueOf(f))
		}
		ignoreEnvironment(c.Subcommands)
	}
}

// clearEnvVars empties the EnvVars field of a urfave/cli flag, following the
// embedded flag inside the wrappers cloudflared uses to read flags from a
// config file.
func clearEnvVars(v reflect.Value) {
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return
	}
	if env := v.FieldByName("EnvVars"); env.IsValid() && env.CanSet() && env.Type() == reflect.TypeFor[[]string]() {
		env.Set(reflect.Zero(env.Type()))
	}
	for i := range v.NumField() {
		if v.Type().Field(i).Anonymous {
			clearEnvVars(v.Field(i))
		}
	}
}

// publicURL is the address a quick tunnel with this hostname serves. A
// variable so tests can stand in for Cloudflare's edge.
var publicURL = func(hostname string) string { return "https://" + hostname }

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
	args := cloudflaredArgs(metricsAddr, origin)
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

	hostname, err := waitReady(ctx, t, "http://"+metricsAddr)
	if err != nil {
		return nil, errors.Join(err, t.Close())
	}
	url := publicURL(hostname)
	if err := waitReachable(ctx, t, url, origin); err != nil {
		return nil, errors.Join(err, t.Close())
	}
	t.url = url
	logger.Info("Cloudflare quick tunnel connected", "url", url, "origin", origin)
	return t, nil
}

// cloudflaredArgs is the quick tunnel command line: a tunnel to origin, with
// its address and connection state on a metrics server at metricsAddr.
func cloudflaredArgs(metricsAddr, origin string) []string {
	return []string{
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
// address and at least one connection to the edge, and returns its hostname.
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
				return hostname, nil
			}
		}
		select {
		case err := <-t.done:
			if hostname == "" {
				return "", fmt.Errorf("cloudflared stopped before Cloudflare issued a quick tunnel address: %w. "+
					"A network that filters outbound traffic, such as a company network or VPN, can block "+
					"api.trycloudflare.com; try another network", err)
			}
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

// waitReachable waits until a request through the tunnel's public address
// gets the answer the origin gives directly. A connection to Cloudflare's edge
// does not mean the new hostname resolves yet, or that the edge routes it to
// this origin, and the caller points GitHub at the address as soon as Open
// returns.
func waitReachable(ctx context.Context, t *quickTunnel, public, origin string) error {
	ctx, cancel := context.WithTimeout(ctx, reachableTimeout)
	defer cancel()
	client := &http.Client{Timeout: 5 * time.Second}
	var lastErr error
	for {
		lastErr = sameAnswer(ctx, client, public, origin)
		if lastErr == nil {
			return nil
		}
		select {
		case err := <-t.done:
			return fmt.Errorf("cloudflared stopped before %s reached the origin: %w", public, err)
		case <-ctx.Done():
			return fmt.Errorf("%s did not reach the origin: %w", public, errors.Join(context.Cause(ctx), lastErr))
		case <-time.After(pollInterval):
		}
	}
}

// sameAnswer returns nil when GET / through the public address answers with
// the status and body the origin gives directly, and says how it differs
// otherwise. Cloudflare answers an address it cannot route with an error page
// of its own, which differs from the origin's answer.
func sameAnswer(ctx context.Context, client *http.Client, public, origin string) error {
	want, wantStatus, err := get(ctx, client, origin+"/")
	if err != nil {
		return fmt.Errorf("ask the origin directly: %w", err)
	}
	got, gotStatus, err := get(ctx, client, public+"/")
	if err != nil {
		return err
	}
	if gotStatus != wantStatus || !bytes.Equal(got, want) {
		return fmt.Errorf("%s answered %d, the origin answers %d", public, gotStatus, wantStatus)
	}
	return nil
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
