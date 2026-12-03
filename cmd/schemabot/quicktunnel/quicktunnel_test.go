package quicktunnel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"reflect"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	cftunnel "github.com/cloudflare/cloudflared/cmd/cloudflared/tunnel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/urfave/cli/v2"
)

// fakeCloudflared stands in for cloudflared: it serves the metrics endpoints
// on the --metrics address the way cloudflared does, and connects after
// connectAfter polls of /ready.
type fakeCloudflared struct {
	hostname     string
	connectAfter int32
	exitErr      error        // returned at once when set, as a failed start
	stop         chan error   // when sent on, cloudflared stops with that error
	args         atomic.Value // []string of the last run
	readyPolls   atomic.Int32
}

func (f *fakeCloudflared) run(ctx context.Context, _ string, args []string) error {
	f.args.Store(args)
	if f.exitErr != nil {
		return f.exitErr
	}
	addr := args[slices.Index(args, "--metrics")+1]
	l, err := (&net.ListenConfig{}).Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("fake metrics listen: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/quicktunnel", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"hostname":"%s"}`, f.hostname)
	})
	mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) {
		if f.readyPolls.Add(1) <= f.connectAfter {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: time.Second}
	go func() { _ = srv.Serve(l) }()
	defer srv.Close()
	select {
	case <-ctx.Done():
		return nil
	case err := <-f.stop:
		return err
	}
}

func useFake(t *testing.T, f *fakeCloudflared) {
	t.Helper()
	prev := runCloudflared
	runCloudflared = f.run
	t.Cleanup(func() { runCloudflared = prev })
}

// serveOrigin is the local origin a tunnel forwards to.
func serveOrigin(t *testing.T) string {
	t.Helper()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "SchemaBot is starting", http.StatusServiceUnavailable)
	}))
	t.Cleanup(origin.Close)
	return origin.URL
}

// edge stands in for Cloudflare's edge at the tunnel's public address. Until
// its first unroutable requests have been answered, it answers with an error
// page of its own, as Cloudflare does for a hostname it cannot route yet; then
// it forwards to the origin.
type edge struct {
	unroutable atomic.Int32
	requests   atomic.Int32
}

func newEdge(unroutable int32) *edge {
	e := &edge{}
	e.unroutable.Store(unroutable)
	return e
}

func useEdge(t *testing.T, e *edge, origin string) {
	t.Helper()
	target, err := url.Parse(origin)
	require.NoError(t, err)
	proxy := httputil.NewSingleHostReverseProxy(target)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if e.requests.Add(1) <= e.unroutable.Load() {
			http.Error(w, "error 1033: Cloudflare Tunnel error", 530)
			return
		}
		proxy.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	prev := publicURL
	publicURL = func(string) string { return srv.URL }
	t.Cleanup(func() { publicURL = prev })
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// The tunnel is usable once cloudflared reports both an address and a
// connection to the edge, and a request to the address reaches the origin; it
// forwards to the origin it was given and ignores
// any cloudflared config on the machine.
func TestOpenWaitsForTheEdgeConnection(t *testing.T) {
	f := &fakeCloudflared{hostname: "gentle-river-lake.trycloudflare.com", connectAfter: 3, stop: make(chan error)}
	useFake(t, f)
	origin := serveOrigin(t)
	e := newEdge(2)
	useEdge(t, e, origin)

	tun, err := Provider("v1.2.3").Open(t.Context(), origin, discard())
	require.NoError(t, err)
	assert.Equal(t, publicURL("gentle-river-lake.trycloudflare.com"), tun.URL())
	assert.Greater(t, f.readyPolls.Load(), int32(3), "returned only after cloudflared reported a connection")
	assert.Greater(t, e.requests.Load(), int32(2), "returned only after the public address reached the origin")

	args := f.args.Load().([]string)
	assert.Equal(t, origin, args[slices.Index(args, "--url")+1])
	assert.Equal(t, "", args[slices.Index(args, "--config")+1])
	assert.Contains(t, args, "--no-autoupdate")

	require.NoError(t, tun.Close())
}

// A cloudflared that cannot start fails Open with its error.
func TestOpenFailsWhenCloudflaredExits(t *testing.T) {
	useFake(t, &fakeCloudflared{exitErr: errors.New("failed to request quick Tunnel")})
	_, err := Provider("dev").Open(t.Context(), "http://127.0.0.1:4567", discard())
	require.ErrorContains(t, err, "failed to request quick Tunnel")
	assert.ErrorContains(t, err, "cloudflared stopped before Cloudflare issued a quick tunnel address")
	assert.ErrorContains(t, err, "can block api.trycloudflare.com; try another network")
}

// A tunnel that stops after it opened reports why on Done, so the server can
// stop rather than serve a webhook address that no longer works.
func TestDoneReportsATunnelThatStops(t *testing.T) {
	f := &fakeCloudflared{hostname: "a.trycloudflare.com", stop: make(chan error)}
	useFake(t, f)
	origin := serveOrigin(t)
	useEdge(t, newEdge(0), origin)
	tun, err := Provider("dev").Open(t.Context(), origin, discard())
	require.NoError(t, err)

	f.stop <- errors.New("edge connection lost")
	select {
	case err := <-tun.Done():
		require.ErrorContains(t, err, "edge connection lost")
	case <-time.After(10 * time.Second):
		t.Fatal("Done did not report the stopped tunnel")
	}
	require.NoError(t, tun.Close())
}

// cloudflared keeps its state in package globals, so a process opens one
// tunnel at a time.
func TestOneTunnelAtATime(t *testing.T) {
	f := &fakeCloudflared{hostname: "a.trycloudflare.com", stop: make(chan error)}
	useFake(t, f)
	origin := serveOrigin(t)
	useEdge(t, newEdge(0), origin)
	tun, err := Provider("dev").Open(t.Context(), origin, discard())
	require.NoError(t, err)

	_, err = Provider("dev").Open(t.Context(), origin, discard())
	require.ErrorContains(t, err, "already open")

	require.NoError(t, tun.Close())
	again, err := Provider("dev").Open(t.Context(), origin, discard())
	require.NoError(t, err, "a closed tunnel frees the process for another")
	require.NoError(t, again.Close())
}

// A server may take over an App's webhook from an earlier quick tunnel, and
// only from one: an address that merely mentions trycloudflare.com belongs to
// someone else.
func TestIssuedRecognizesQuickTunnelAddresses(t *testing.T) {
	for webhookURL, issued := range map[string]bool{
		"https://gentle-river-lake.trycloudflare.com/webhook": true,
		"https://gentle-river-lake.trycloudflare.com":         true,
		"http://gentle-river-lake.trycloudflare.com/webhook":  false,
		"https://trycloudflare.com/webhook":                   false,
		"https://trycloudflare.com.example.com/webhook":       false,
		"https://example.com/webhook?x=.trycloudflare.com":    false,
		"https://schemabot.example.com/webhook":               false,
		"":                                                    false,
	} {
		assert.Equal(t, issued, Issued(webhookURL), webhookURL)
	}
}

// An address Cloudflare cannot route to the origin fails Open rather than be
// handed to GitHub, and the tunnel is closed.
func TestOpenFailsWhenTheAddressNeverReachesTheOrigin(t *testing.T) {
	f := &fakeCloudflared{hostname: "a.trycloudflare.com", stop: make(chan error)}
	useFake(t, f)
	origin := serveOrigin(t)
	e := newEdge(math.MaxInt32)
	useEdge(t, e, origin)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err := Provider("dev").Open(ctx, origin, discard())
	require.ErrorContains(t, err, "did not reach the origin")
	require.ErrorContains(t, err, "answered 530, the origin answers 503")

	e.unroutable.Store(0)
	again, err := Provider("dev").Open(t.Context(), origin, discard())
	require.NoError(t, err, "the failed tunnel was closed, so the process is free to open another")
	require.NoError(t, again.Close())
}

// No environment variable changes the tunnel cloudflared runs. With variables
// set that would otherwise run a named tunnel, a TCP bastion or the hello
// world server, or forward somewhere else, cloudflared's own flag parsing
// still sees only the quick tunnel to the origin.
func TestCloudflaredIgnoresTheEnvironment(t *testing.T) {
	t.Setenv("TUNNEL_TOKEN", "fictional-tunnel-token")
	t.Setenv("TUNNEL_BASTION", "true")
	t.Setenv("TUNNEL_HELLO_WORLD", "true")
	t.Setenv("TUNNEL_URL", "http://elsewhere.invalid")
	t.Setenv("TUNNEL_METRICS", "0.0.0.0:2000")

	commands := cftunnel.Commands()
	app := cloudflaredApp(commands)
	var parsed map[string]any
	tunnelCmd := commands[slices.IndexFunc(commands, func(c *cli.Command) bool { return c.Name == "tunnel" })]
	tunnelCmd.Action = func(c *cli.Context) error {
		parsed = map[string]any{
			"token":       c.String("token"),
			"bastion":     c.Bool("bastion"),
			"hello-world": c.Bool("hello-world"),
			"url":         c.String("url"),
			"metrics":     c.String("metrics"),
		}
		return nil
	}
	require.NoError(t, app.RunContext(t.Context(), cloudflaredArgs("127.0.0.1:4999", "http://127.0.0.1:4567")))
	assert.Equal(t, map[string]any{
		"token":       "",
		"bastion":     false,
		"hello-world": false,
		"url":         "http://127.0.0.1:4567",
		"metrics":     "127.0.0.1:4999",
	}, parsed)

	var bound []string
	var walk func([]*cli.Command)
	walk = func(cmds []*cli.Command) {
		for _, c := range cmds {
			for _, f := range c.Flags {
				if env := envVarsOf(reflect.ValueOf(f)); len(env) > 0 {
					bound = append(bound, fmt.Sprintf("%s %v: %v", c.Name, f.Names(), env))
				}
			}
			walk(c.Subcommands)
		}
	}
	walk(commands)
	assert.Empty(t, bound, "every flag of every cloudflared command is free of environment variables")
}

// envVarsOf reads a flag's EnvVars the way clearEnvVars finds them.
func envVarsOf(v reflect.Value) []string {
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		if v.IsNil() {
			return nil
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return nil
	}
	var env []string
	if f := v.FieldByName("EnvVars"); f.IsValid() && f.Type() == reflect.TypeFor[[]string]() {
		env = append(env, f.Interface().([]string)...)
	}
	for i := range v.NumField() {
		if v.Type().Field(i).Anonymous {
			env = append(env, envVarsOf(v.Field(i))...)
		}
	}
	return env
}

// A cloudflared command that fails with an exit code returns its error to
// schemabot instead of exiting the process, so the server still shuts down
// gracefully. Without that, this test binary would exit here.
func TestCloudflaredErrorsDoNotExitTheProcess(t *testing.T) {
	app := cloudflaredApp([]*cli.Command{{
		Name:   "tunnel",
		Action: func(*cli.Context) error { return cli.Exit("failed to request quick Tunnel", 1) },
	}})
	err := app.RunContext(t.Context(), []string{"cloudflared", "tunnel"})
	require.ErrorContains(t, err, "failed to request quick Tunnel")
	assert.ErrorContains(t, err, "cloudflared stopped before Cloudflare issued a quick tunnel address")
	assert.ErrorContains(t, err, "can block api.trycloudflare.com; try another network")
}
