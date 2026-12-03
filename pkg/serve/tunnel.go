package serve

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/tunnel"
)

// tunnelWebhookPath is where GitHub delivers webhooks through the tunnel.
const tunnelWebhookPath = "/webhook"

// webhookTunnel serves the webhook endpoint through a tunnel, on a loopback
// listener of its own that serves nothing else. Only POST /webhook is
// reachable through the tunnel: the API, the health check and metrics stay on
// their own listeners, so a public tunnel URL exposes nothing a GitHub App
// webhook URL would not.
//
// Its lifecycle follows the server's other listeners: it opens and points the
// App at itself in the bind phase, before any background work starts, serves
// with the other listeners, and on shutdown drains in-flight deliveries
// before the tunnel closes.
type webhookTunnel struct {
	tunnel     tunnel.Tunnel
	listener   net.Listener
	server     *http.Server
	webhookURL string
}

// openWebhookTunnel opens the tunnel to listener and points the GitHub App at
// it. It runs before Start, so a failure ends startup before the server has
// claimed any work. On error it closes the tunnel it opened; the caller
// releases listener with the server's other bound listeners.
func (s *Server) openWebhookTunnel(ctx context.Context, listener net.Listener) (*webhookTunnel, error) {
	if s.webhook.pointWebhook == nil {
		return nil, errors.New("webhook tunnel needs exactly one GitHub App configured with credentials; the server has none, or several")
	}
	origin := "http://" + listener.Addr().String()
	t, err := s.tunnel(ctx, origin, s.logger)
	if err != nil {
		return nil, fmt.Errorf("open webhook tunnel to %s: %w", origin, err)
	}
	webhookURL := strings.TrimSuffix(t.URL(), "/") + tunnelWebhookPath
	changed, err := s.webhook.pointWebhook(ctx, webhookURL)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("point the GitHub App webhook at %s: %w", webhookURL, err), closeTunnel(t))
	}
	s.logger.Info("GitHub App webhook served through a tunnel",
		"webhook_url", webhookURL, "origin", origin, "app_webhook_changed", changed)

	mux := http.NewServeMux()
	mux.Handle("POST "+tunnelWebhookPath, s.webhook.handler)
	return &webhookTunnel{
		tunnel:   t,
		listener: listener,
		server: &http.Server{
			Handler:      mux,
			ReadTimeout:  30 * time.Second,
			WriteTimeout: 30 * time.Second,
			IdleTimeout:  60 * time.Second,
		},
		webhookURL: webhookURL,
	}, nil
}

// serve serves the webhook endpoint until shutdown, sending a listener
// failure on errCh.
func (w *webhookTunnel) serve(errCh chan<- error) {
	go func() {
		if err := w.server.Serve(w.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("webhook tunnel listener: %w", err)
		}
	}()
}

// done delivers why the tunnel stopped if it stops on its own. The server
// then shuts down: GitHub would have nowhere to deliver.
func (w *webhookTunnel) done() <-chan error {
	return w.tunnel.Done()
}

// shutdown drains in-flight deliveries within ctx, forcing the listener
// closed if the drain runs out, and only then closes the tunnel, so a
// delivery that is still being acknowledged keeps its way back to GitHub.
func (w *webhookTunnel) shutdown(ctx context.Context) error {
	err := w.server.Shutdown(ctx)
	if err != nil {
		err = errors.Join(fmt.Errorf("drain webhook tunnel deliveries: %w", err), w.server.Close())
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
