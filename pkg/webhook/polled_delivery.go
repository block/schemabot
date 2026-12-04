package webhook

import (
	"bytes"
	"context"
	"net/http"
	"strconv"
	"strings"
)

// polledDelivery is a delivery read from a GitHub App's webhook delivery log.
type polledDelivery struct {
	appName    string
	appID      int64
	deliveryID string
	event      string
	payload    []byte
}

// handlePolledDelivery handles a delivery the DeliveryPoller read from the
// App's delivery log and returns the HTTP status the webhook endpoint would
// have answered. It skips only the signature check; its origin is proven by
// how the poller read it (see NewDeliveryPoller). The body size limit, the
// check that the App owns the repository, the repository allowlist, and every
// event handler run as they do for a webhook. It is unexported so that nothing
// but the poller can hand the handler an unsigned delivery.
func (h *Handler) handlePolledDelivery(ctx context.Context, d polledDelivery) int {
	if len(d.payload) > maxWebhookBodyBytes {
		h.logger.Warn("rejected a delivery from the GitHub App's delivery log that is larger than the webhook endpoint accepts",
			"app_name", d.appName, "delivery_id", d.deliveryID, "event", d.event,
			"bytes", len(d.payload), "limit_bytes", maxWebhookBodyBytes)
		return http.StatusRequestEntityTooLarge
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/webhook", bytes.NewReader(d.payload))
	if err != nil {
		h.logger.Error("failed to build the request for a delivery from the GitHub App's delivery log",
			"app_name", d.appName, "delivery_id", d.deliveryID, "event", d.event, "error", err)
		return http.StatusInternalServerError
	}
	req.Header.Set("X-GitHub-Event", d.event)
	req.Header.Set(headerDeliveryID, d.deliveryID)
	req.Header.Set(headerHookTargetType, hookTargetTypeApp)
	req.Header.Set(headerHookTargetID, strconv.FormatInt(d.appID, 10))
	rec := &polledResponse{header: http.Header{}}
	h.serveAuthenticated(rec, req, d.payload, d.appName, d.appID)
	if rec.statusCode() >= http.StatusInternalServerError {
		h.logger.Warn("webhook handler failed a delivery from the GitHub App's delivery log",
			"app_name", d.appName, "delivery_id", d.deliveryID, "event", d.event,
			"status", rec.statusCode(), "response", rec.body.String())
	}
	return rec.statusCode()
}

// polledResponse records what the webhook endpoint answered a polled
// delivery. The body is kept, bounded, so a failure can be logged with the
// endpoint's own message.
type polledResponse struct {
	header http.Header
	code   int
	body   strings.Builder
}

// maxPolledResponseBody bounds how much of an answer is kept for the log.
const maxPolledResponseBody = 1024

func (p *polledResponse) Header() http.Header { return p.header }

func (p *polledResponse) WriteHeader(code int) {
	if p.code == 0 {
		p.code = code
	}
}

func (p *polledResponse) Write(b []byte) (int, error) {
	if p.code == 0 {
		p.code = http.StatusOK
	}
	if room := maxPolledResponseBody - p.body.Len(); room > 0 {
		p.body.Write(b[:min(len(b), room)])
	}
	return len(b), nil
}

func (p *polledResponse) statusCode() int {
	if p.code == 0 {
		return http.StatusOK
	}
	return p.code
}
