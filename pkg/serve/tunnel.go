package serve

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/block/schemabot/pkg/tunnel"
)

// tunnelWebhookPath is where GitHub delivers webhooks through the tunnel.
const tunnelWebhookPath = "/webhook"

// restoreTimeout bounds how long shutdown spends putting the App's webhook
// back where it was.
const restoreTimeout = 10 * time.Second

// appWebhook reads and sets where a GitHub App sends its webhooks.
type appWebhook interface {
	WebhookURL(ctx context.Context) (string, error)
	SetWebhookURL(ctx context.Context, webhookURL string) error
}

// webhookTunnel serves the webhook endpoint through a tunnel, on a loopback
// listener of its own that serves nothing else. Only POST /webhook is
// reachable through the tunnel: the API, the health check and metrics stay on
// their own listeners, so a public tunnel URL exposes nothing a GitHub App
// webhook URL would not.
//
// Its lifecycle follows the server's: it opens in the bind phase, before any
// background work starts; it takes deliveries and points the App at itself
// once the server has started; and on shutdown it drains in-flight
// deliveries, puts the App's webhook back where it was, and only then closes
// the tunnel.
type webhookTunnel struct {
	tunnel     tunnel.Tunnel
	server     *http.Server
	gate       *deliveryGate
	app        appWebhook
	webhookURL string
	// previousURL is where the App sent its webhooks before this server.
	previousURL string
	// pointed records whether the App was pointed at the tunnel, so shutdown
	// restores it only then.
	pointed bool
	logger  *slog.Logger
}

// deliveryGate answers 503 to every delivery until the server has started,
// so nothing is acknowledged before the server can act on it. A tunnel
// checking that it reaches the listener still gets a response.
type deliveryGate struct {
	open atomic.Bool
	next http.Handler
}

func (g *deliveryGate) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !g.open.Load() {
		http.Error(w, "SchemaBot is starting", http.StatusServiceUnavailable)
		return
	}
	g.next.ServeHTTP(w, r)
}

// openWebhookTunnel checks that the App may be taken over, serves listener
// behind a closed delivery gate, and opens the tunnel to it. It runs before
// Start, so a failure ends startup before the server has claimed any work.
// It owns listener: on error it closes it.
func (s *Server) openWebhookTunnel(ctx context.Context, listener net.Listener, errCh chan<- error) (*webhookTunnel, error) {
	app := s.webhook.appWebhook
	if app == nil {
		return nil, errors.Join(errors.New("webhook tunnel needs exactly one GitHub App configured with credentials; the server has none, or several"), listener.Close())
	}
	previous, err := app.WebhookURL(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("read the GitHub App's webhook before taking it over: %w", err), listener.Close())
	}
	if !mayTakeOverWebhook(previous, s.tunnel.Issued) {
		return nil, errors.Join(fmt.Errorf("the GitHub App sends its webhooks to %s, which is not a tunnel address, so it serves another SchemaBot; the tunnel would take its webhooks away. Use an App of your own (schemabot github create-app), or clear the App's webhook URL in its settings", previous), listener.Close())
	}

	mux := http.NewServeMux()
	mux.Handle("POST "+tunnelWebhookPath, s.webhook.handler)
	gate := &deliveryGate{next: mux}
	server := &http.Server{
		Handler:      gate,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("webhook tunnel listener: %w", err)
		}
	}()

	origin := "http://" + listener.Addr().String()
	t, err := s.tunnel.Open(ctx, origin, s.logger)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open webhook tunnel to %s: %w", origin, err), server.Close())
	}
	return &webhookTunnel{
		tunnel:      t,
		server:      server,
		gate:        gate,
		app:         app,
		webhookURL:  strings.TrimSuffix(t.URL(), "/") + tunnelWebhookPath,
		previousURL: previous,
		logger:      s.logger,
	}, nil
}

// mayTakeOverWebhook reports whether a server may point an App whose webhook
// is current at its tunnel: only when the webhook is unset, points at a
// reserved .invalid placeholder, or points at an earlier tunnel. An App whose
// webhook points anywhere else serves a deployment, and taking it over would
// take that deployment's webhooks away.
func mayTakeOverWebhook(current string, issued func(string) bool) bool {
	if strings.TrimSpace(current) == "" {
		return true
	}
	if u, err := url.Parse(current); err == nil && strings.HasSuffix(strings.ToLower(u.Hostname()), ".invalid") {
		return true
	}
	return issued != nil && issued(current)
}

// takeDeliveries opens the delivery gate and points the App at the tunnel.
// It runs once the server has started, so the first delivery finds the
// server ready to act on it.
func (w *webhookTunnel) takeDeliveries(ctx context.Context) error {
	w.gate.open.Store(true)
	if w.previousURL == w.webhookURL {
		w.logger.Info("GitHub App webhook already served through this tunnel", "webhook_url", w.webhookURL)
		return nil
	}
	if err := w.app.SetWebhookURL(ctx, w.webhookURL); err != nil {
		return fmt.Errorf("point the GitHub App webhook at %s: %w", w.webhookURL, err)
	}
	w.pointed = true
	w.logger.Info("GitHub App webhook served through a tunnel",
		"webhook_url", w.webhookURL, "previous_webhook_url", w.previousURL)
	return nil
}

// done delivers why the tunnel stopped if it stops on its own.
func (w *webhookTunnel) done() <-chan error {
	return w.tunnel.Done()
}

// shutdown drains in-flight deliveries within ctx, forcing the listener
// closed if the drain runs out; puts the App's webhook back where it was,
// so a stopped laptop leaves no dead address behind; and only then closes
// the tunnel, so a delivery still being acknowledged keeps its way back to
// GitHub.
func (w *webhookTunnel) shutdown(ctx context.Context) error {
	err := w.server.Shutdown(ctx)
	if err != nil {
		err = errors.Join(fmt.Errorf("drain webhook tunnel deliveries: %w", err), w.server.Close())
	}
	if w.pointed {
		restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), restoreTimeout)
		defer cancel()
		if restoreErr := w.app.SetWebhookURL(restoreCtx, w.previousURL); restoreErr != nil {
			err = errors.Join(err, fmt.Errorf("put the GitHub App webhook back to %s: %w", w.previousURL, restoreErr))
		} else {
			w.logger.Info("GitHub App webhook put back", "webhook_url", w.previousURL)
		}
	}
	return errors.Join(err, closeTunnel(w.tunnel))
}

func closeTunnel(t tunnel.Tunnel) error {
	if err := t.Close(); err != nil {
		return fmt.Errorf("close webhook tunnel %s: %w", t.URL(), err)
	}
	return nil
}

// tunnelStopped is the error a tunnel's Done delivers, with nil read as an
// unexplained stop.
func tunnelStopped(url string, err error) error {
	if err == nil {
		err = errors.New("tunnel closed")
	}
	return fmt.Errorf("webhook tunnel %s stopped: %w", url, err)
}
