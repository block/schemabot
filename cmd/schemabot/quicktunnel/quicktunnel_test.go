package quicktunnel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// The tunnel is usable once cloudflared reports both an address and a
// connection to the edge; it forwards to the origin it was given and ignores
// any cloudflared config on the machine.
func TestOpenWaitsForTheEdgeConnection(t *testing.T) {
	f := &fakeCloudflared{hostname: "gentle-river-lake.trycloudflare.com", connectAfter: 3, stop: make(chan error)}
	useFake(t, f)

	tun, err := Provider("v1.2.3").Open(t.Context(), "http://127.0.0.1:4567", discard())
	require.NoError(t, err)
	assert.Equal(t, "https://gentle-river-lake.trycloudflare.com", tun.URL())
	assert.Greater(t, f.readyPolls.Load(), int32(3), "returned only after cloudflared reported a connection")

	args := f.args.Load().([]string)
	assert.Equal(t, "http://127.0.0.1:4567", args[slices.Index(args, "--url")+1])
	assert.Equal(t, "", args[slices.Index(args, "--config")+1])
	assert.Contains(t, args, "--no-autoupdate")

	require.NoError(t, tun.Close())
}

// A cloudflared that cannot start fails Open with its error.
func TestOpenFailsWhenCloudflaredExits(t *testing.T) {
	useFake(t, &fakeCloudflared{exitErr: errors.New("failed to request quick Tunnel")})
	_, err := Provider("dev").Open(t.Context(), "http://127.0.0.1:4567", discard())
	require.ErrorContains(t, err, "failed to request quick Tunnel")
}

// A tunnel that stops after it opened reports why on Done, so the server can
// stop rather than serve a webhook address that no longer works.
func TestDoneReportsATunnelThatStops(t *testing.T) {
	f := &fakeCloudflared{hostname: "a.trycloudflare.com", stop: make(chan error)}
	useFake(t, f)
	tun, err := Provider("dev").Open(t.Context(), "http://127.0.0.1:4567", discard())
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
	tun, err := Provider("dev").Open(t.Context(), "http://127.0.0.1:4567", discard())
	require.NoError(t, err)

	_, err = Provider("dev").Open(t.Context(), "http://127.0.0.1:4568", discard())
	require.ErrorContains(t, err, "already open")

	require.NoError(t, tun.Close())
	again, err := Provider("dev").Open(t.Context(), "http://127.0.0.1:4568", discard())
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
