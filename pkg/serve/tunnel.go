package serve

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"time"
)

// tunnelWebhookPath is where GitHub delivers webhooks through the tunnel.
const tunnelWebhookPath = "/webhook"

// startWebhookTunnel serves the webhook endpoint on a loopback listener of its
// own, opens the tunnel to it and points the GitHub App at the tunnel. Only
// POST /webhook is reachable through the tunnel: the API, the health check and
// metrics stay on their own listeners, so a public tunnel URL exposes nothing
// a GitHub App webhook URL would not. A tunnel that closes sends an error on
// errCh, which ends the server: without it GitHub has nowhere to deliver.
// The returned function closes the tunnel and its listener.
func (s *Server) startWebhookTunnel(ctx context.Context, errCh chan<- error) (func(), error) {
	if s.webhook.pointWebhook == nil {
		return nil, errors.New("webhook tunnel needs exactly one GitHub App configured with credentials; the server has none, or several")
	}

	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("listen for the webhook tunnel on loopback: %w", err)
	}
	mux := http.NewServeMux()
	mux.Handle("POST "+tunnelWebhookPath, s.webhook.handler)
	webhookServer := &http.Server{
		Handler:      mux,
		ReadTimeout:  30 * time.Second,
		WriteTimeout: 30 * time.Second,
		IdleTimeout:  60 * time.Second,
	}
	go func() {
		if err := webhookServer.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("webhook tunnel listener: %w", err)
		}
	}()

	origin := "http://" + listener.Addr().String()
	t, err := s.tunnel(ctx, origin, s.logger)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open webhook tunnel to %s: %w", origin, err), webhookServer.Close())
	}
	stop := func() {
		if err := t.Close(); err != nil {
			s.logger.Warn("close webhook tunnel", "url", t.URL(), "error", err)
		}
		if err := webhookServer.Close(); err != nil {
			s.logger.Warn("close webhook tunnel listener", "origin", origin, "error", err)
		}
	}

	webhookURL := strings.TrimSuffix(t.URL(), "/") + tunnelWebhookPath
	changed, err := s.webhook.pointWebhook(ctx, webhookURL)
	if err != nil {
		stop()
		return nil, fmt.Errorf("point the GitHub App webhook at %s: %w", webhookURL, err)
	}
	s.logger.Info("GitHub App webhook served through a tunnel",
		"webhook_url", webhookURL, "origin", origin, "app_webhook_changed", changed)

	go func() {
		select {
		case err := <-t.Done():
			if err == nil {
				err = errors.New("tunnel closed")
			}
			errCh <- fmt.Errorf("webhook tunnel %s: %w", t.URL(), err)
		case <-ctx.Done():
			s.logger.Debug("webhook tunnel watcher stopped with the server", "url", t.URL())
		}
	}()
	return stop, nil
}
