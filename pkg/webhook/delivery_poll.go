package webhook

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	gh "github.com/google/go-github/v86/github"

	"github.com/block/schemabot/pkg/drain"
	"github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/panicsafe"
)

const (
	// deliveryPollInterval is how often the poller reads the App's delivery
	// log. A read whose answer has not changed is a 304, which costs no rate
	// limit, so the interval is set by how soon a comment should be answered.
	deliveryPollInterval = 500 * time.Millisecond

	// deliveryLogRefreshInterval is how often a read skips the ETag. A
	// conditional read can be answered "not modified" from GitHub's cache for
	// a while after a delivery lands; an unconditional read bounds how long
	// that can hide a delivery.
	deliveryLogRefreshInterval = 15 * time.Second

	// maxDeliveryLogPages bounds how many pages of the log one read follows.
	// When more deliveries arrived than that, the next read carries on from
	// where this one stopped, and none is handed over until the poller has
	// read back to the last delivery it handled, so none is skipped.
	maxDeliveryLogPages = 10

	// polledDeliveryRetryDelay is the wait before a failed delivery's first
	// retry; each later retry waits twice as long, up to
	// maxPolledDeliveryRetryDelay.
	polledDeliveryRetryDelay = time.Second

	// maxPolledDeliveryRetryDelay caps the wait between retries. A delivery
	// that keeps failing for a reason retrying can fix, such as storage being
	// unreachable, is retried until it succeeds or the server stops.
	maxPolledDeliveryRetryDelay = 30 * time.Second

	// maxConcurrentPolledDeliveries bounds how many deliveries are handled at
	// once. Each is handled as a webhook request would be, concurrently, so a
	// command that takes a while, such as a plan, does not hold up the
	// deliveries after it. At the limit, a delivery waits for a slot.
	maxConcurrentPolledDeliveries = 8
)

// deliveryLog reads a GitHub App's webhook delivery log. *github.Client
// implements it.
type deliveryLog interface {
	WebhookURL(ctx context.Context) (string, error)
	HookDeliveries(ctx context.Context, etag, cursor string) (github.HookDeliveryPage, error)
	HookDelivery(ctx context.Context, deliveryID int64) (*gh.HookDelivery, error)
}

// DeliveryPoller reads a GitHub App's webhook delivery log and handles each new
// delivery the way the webhook endpoint handles a request. It lets a server
// that GitHub cannot reach, such as one on a laptop, act on pull request
// events with nothing between it and GitHub: GitHub records every delivery it
// attempts in the log, including ones to a webhook URL that does not resolve,
// and only the App can read it.
//
// It acts only on deliveries newer than the newest one in the log when it
// opened, the same as a webhook endpoint, which sees nothing sent before it
// was listening.
type DeliveryPoller struct {
	log      deliveryLog
	dispatch func(ctx context.Context, d polledDelivery) int
	appName  string
	appID    int64
	interval time.Duration
	refresh  time.Duration
	// retryDelay and maxRetryDelay are the first and the longest wait between
	// tries of a failed delivery.
	retryDelay    time.Duration
	maxRetryDelay time.Duration
	logger        *slog.Logger

	etag string
	// lastID is the newest delivery handed to the handler, or passed over
	// when the poller opened. Every delivery up to it has been handed over.
	lastID int64
	// backlog holds the deliveries newer than lastID that a read collected
	// before stopping at maxDeliveryLogPages, and backlogCursor is where the
	// next read carries on. Both are empty between complete reads.
	backlog       []*gh.HookDelivery
	backlogCursor string
	// lastRefresh is when the log was last read without the ETag.
	lastRefresh time.Time
	// slots holds one entry per delivery being handled.
	slots chan struct{}
	// handling tracks the deliveries being handled, so Stop can wait for them.
	handling sync.WaitGroup
	// failing records that the last read failed, so a run of failures logs
	// once and the recovery logs once.
	failing bool

	cancel context.CancelFunc
	done   chan struct{}
	// handlerCtx is the context deliveries are handled with. Stopping the
	// poller leaves it alone, so a delivery in hand finishes as a webhook
	// request in flight does; Stop cancels it only once its wait runs out.
	handlerCtx     context.Context
	cancelHandlers context.CancelFunc
}

// NewDeliveryPoller returns a poller that reads the delivery log of the App
// registered under appName (empty for a handler with a single App) and hands
// each delivery to this handler.
//
// The log is read through the handler's own client for that App, so what the
// poller acts on is what GitHub's API returned to a request signed with the
// App's private key. A delivery read this way carries no signature that can
// be checked: the log records the payload in a form whose bytes differ from
// the ones GitHub signed. That request, which only the App can make, is what
// proves the delivery's origin (AZ-13).
func (h *Handler) NewDeliveryPoller(appName string, appID int64) (*DeliveryPoller, error) {
	name := appName
	if name == "" {
		name = defaultAppName
	}
	factory, err := h.ghClients.For(name)
	if err != nil {
		return nil, fmt.Errorf("GitHub client for the App whose delivery log to read: %w", err)
	}
	log, ok := factory.(deliveryLog)
	if !ok {
		return nil, fmt.Errorf("the GitHub client for App %q cannot read the App's delivery log", name)
	}
	return &DeliveryPoller{
		log:           log,
		dispatch:      h.handlePolledDelivery,
		appName:       name,
		appID:         appID,
		interval:      deliveryPollInterval,
		refresh:       deliveryLogRefreshInterval,
		retryDelay:    polledDeliveryRetryDelay,
		maxRetryDelay: maxPolledDeliveryRetryDelay,
		logger:        h.logger,
		slots:         make(chan struct{}, maxConcurrentPolledDeliveries),
	}, nil
}

// Open checks that the App's events are this server's to act on and records
// where the log stands, so only deliveries after this point are handled.
func (p *DeliveryPoller) Open(ctx context.Context) error {
	current, err := p.log.WebhookURL(ctx)
	if err != nil {
		return fmt.Errorf("read the GitHub App's webhook URL: %w", err)
	}
	if !webhookUnclaimed(current) {
		return fmt.Errorf("the GitHub App sends its webhooks to %s, so another SchemaBot already acts on its events; reading them here too would act on each event twice. Use an App of your own (schemabot github create-app)", current)
	}
	page, err := p.log.HookDeliveries(ctx, "", "")
	if err != nil {
		return fmt.Errorf("read the GitHub App's delivery log: %w", err)
	}
	p.etag = page.ETag
	p.lastRefresh = time.Now()
	if len(page.Deliveries) > 0 {
		p.lastID = page.Deliveries[0].GetID()
	}
	return nil
}

// webhookUnclaimed reports whether no server receives the App's webhooks: its
// URL is unset or points at a reserved .invalid host, which is what
// schemabot github create-app sets for an App with no server yet.
func webhookUnclaimed(current string) bool {
	if strings.TrimSpace(current) == "" {
		return true
	}
	u, err := url.Parse(current)
	return err == nil && strings.HasSuffix(strings.ToLower(u.Hostname()), ".invalid")
}

// Start reads the log every interval until ctx ends or Stop is called.
func (p *DeliveryPoller) Start(ctx context.Context) {
	p.handlerCtx, p.cancelHandlers = context.WithCancel(context.WithoutCancel(ctx))
	ctx, p.cancel = context.WithCancel(ctx)
	p.done = make(chan struct{})
	p.logger.Info("reading GitHub events from the App's delivery log",
		"app_name", p.appName, "app_id", p.appID, "interval", p.interval, "after_log_id", p.lastID)
	go func() {
		defer close(p.done)
		ticker := time.NewTicker(p.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.poll(ctx)
			}
		}
	}()
}

// Stop ends polling and waits up to timeout for the deliveries being handled
// to finish. When the wait runs out it cancels them and returns without them,
// so shutdown is bounded however long a handler takes (AV-14); they end when
// the server does.
func (p *DeliveryPoller) Stop(timeout time.Duration) {
	if p.cancel == nil {
		return
	}
	p.cancel()
	<-p.done
	if drain.Wait(&p.handling, timeout) {
		return
	}
	p.cancelHandlers()
	p.logger.Warn("stopped waiting for deliveries from the GitHub App's delivery log still being handled; they are cancelled and end when the server does",
		"app_name", p.appName, "app_id", p.appID, "waited", timeout)
}

// poll reads the log once and hands every delivery newer than the last one
// handed over to the handler, oldest first.
func (p *DeliveryPoller) poll(ctx context.Context) {
	fresh, err := p.newDeliveries(ctx)
	if err != nil {
		if ctx.Err() != nil {
			p.logger.Debug("stopped reading the GitHub App's delivery log mid-read because the server is shutting down",
				"app_name", p.appName, "app_id", p.appID)
			return
		}
		if !p.failing {
			p.logger.Warn("failed to read the GitHub App's delivery log; retrying every interval, and pull request events wait until a read succeeds",
				"app_name", p.appName, "app_id", p.appID, "error", err)
		}
		p.failing = true
		return
	}
	if p.failing {
		p.logger.Info("reading the GitHub App's delivery log again", "app_name", p.appName, "app_id", p.appID)
		p.failing = false
	}
	for _, d := range fresh {
		p.lastID = d.GetID()
		p.handling.Go(func() { p.handle(ctx, d) })
	}
}

// newDeliveries returns the deliveries newer than lastID, oldest first. It
// reads at most maxDeliveryLogPages pages. When the deliveries since lastID
// span more, it keeps what it read in the backlog and returns none: handing
// over the newest would move lastID past the older ones still unread. The next
// read carries on from where this one stopped.
func (p *DeliveryPoller) newDeliveries(ctx context.Context) ([]*gh.HookDelivery, error) {
	cursor := p.backlogCursor
	for pages := 1; ; pages++ {
		page, err := p.readLogPage(ctx, cursor)
		if err != nil {
			// A failed read is retried from the same place, so what the
			// backlog holds is kept.
			return nil, err
		}
		if page.NotModified {
			return nil, nil
		}
		complete := page.NextCursor == ""
		for _, d := range page.Deliveries {
			if d.GetID() <= p.lastID {
				complete = true
				break
			}
			p.backlog = append(p.backlog, d)
		}
		if complete {
			break
		}
		cursor = page.NextCursor
		p.backlogCursor = cursor
		if pages == maxDeliveryLogPages {
			p.logger.Warn("more deliveries arrived than one read of the GitHub App's delivery log follows; reading the rest before acting on any",
				"app_name", p.appName, "app_id", p.appID, "deliveries_read", len(p.backlog), "after_log_id", p.lastID)
			return nil, nil
		}
	}
	fresh := p.backlog
	p.backlog, p.backlogCursor = nil, ""
	slices.SortFunc(fresh, func(a, b *gh.HookDelivery) int { return cmp.Compare(a.GetID(), b.GetID()) })
	return fresh, nil
}

// readLogPage reads the page of the log at cursor, or the newest page when
// cursor is empty. Only a read of the newest page passes the ETag, and every
// refresh interval it skips it.
func (p *DeliveryPoller) readLogPage(ctx context.Context, cursor string) (github.HookDeliveryPage, error) {
	if cursor != "" {
		return p.log.HookDeliveries(ctx, "", cursor)
	}
	etag := p.etag
	if time.Since(p.lastRefresh) >= p.refresh {
		etag = ""
	}
	page, err := p.log.HookDeliveries(ctx, etag, "")
	if err != nil {
		return page, err
	}
	if etag == "" {
		p.lastRefresh = time.Now()
	}
	if !page.NotModified {
		p.etag = page.ETag
	}
	return page, nil
}

// handle fetches one delivery's payload and hands it to the handler. A failure
// retrying can fix is retried, with a growing wait, until it succeeds or the
// server stops; one it cannot fix, such as a panic or a delivery with no
// recorded payload, is logged and not tried again. The handler runs to
// completion even once polling stops, as a webhook request in flight does when
// the server shuts down, unless Stop's wait runs out first.
func (p *DeliveryPoller) handle(ctx context.Context, d *gh.HookDelivery) {
	attrs := []any{"app_name", p.appName, "app_id", p.appID,
		"delivery_id", d.GetGUID(), "log_id", d.GetID(), "event", d.GetEvent(), "action", d.GetAction()}
	select {
	case p.slots <- struct{}{}:
		defer func() { <-p.slots }()
	case <-ctx.Done():
		p.logger.Warn("not acting on a delivery from the GitHub App's delivery log because the server is shutting down",
			attrs...)
		return
	}
	p.logger.Debug("picked up a delivery from the GitHub App's delivery log",
		append(attrs, "since_github_delivered", time.Since(d.GetDeliveredAt().Time))...)
	delay := p.retryDelay
	for attempt := 1; ; attempt++ {
		permanent, err := p.handleOnce(p.handlerCtx, d)
		if err == nil {
			return
		}
		if permanent {
			p.logPermanentFailure(attrs, err)
			return
		}
		p.logger.Warn("failed to handle a delivery from the GitHub App's delivery log; retrying",
			append(attrs, "attempt", attempt, "retry_in", delay, "error", err)...)
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			p.logger.Warn("stopped retrying a delivery from the GitHub App's delivery log because the server is shutting down",
				append(attrs, "attempts", attempt, "error", err)...)
			return
		}
		delay = min(delay*2, p.maxRetryDelay)
	}
}

// logPermanentFailure logs a delivery that is not tried again. A contained
// panic is logged with its stack and counted (AV-5).
func (p *DeliveryPoller) logPermanentFailure(attrs []any, err error) {
	var recovered *panicsafe.Error
	if errors.As(err, &recovered) {
		p.logger.Error("handling a delivery from the GitHub App's delivery log panicked; it is not tried again",
			append(attrs, "panic", fmt.Sprint(recovered.Value), "stack", string(recovered.Stack))...)
		metrics.RecordRecoveredPanic(p.handlerCtx, "polled_delivery")
		return
	}
	p.logger.Error("not acting on a delivery from the GitHub App's delivery log: retrying cannot fix it",
		append(attrs, "error", err)...)
}

// errNoRecordedRequest reports a delivery the log holds no request for.
var errNoRecordedRequest = errors.New("delivery has no recorded event type or payload")

// handleOnce tries a delivery once. permanent reports a failure that retrying
// cannot fix.
func (p *DeliveryPoller) handleOnce(ctx context.Context, d *gh.HookDelivery) (permanent bool, err error) {
	full, err := p.log.HookDelivery(ctx, d.GetID())
	if errors.Is(err, github.ErrDeliveryNotRecorded) {
		return true, err
	}
	if err != nil {
		return false, err
	}
	event := full.GetRequest().GetHeader("X-GitHub-Event")
	if event == "" {
		event = d.GetEvent()
	}
	if event == "" || d.GetGUID() == "" || full.GetRequest().RawPayload == nil {
		return true, errNoRecordedRequest
	}
	var status int
	recovered, _ := panicsafe.Catch(func() error {
		status = p.dispatch(ctx, polledDelivery{
			appName:    p.appName,
			appID:      p.appID,
			deliveryID: d.GetGUID(),
			event:      event,
			payload:    []byte(*full.GetRequest().RawPayload),
		})
		return nil
	})
	if recovered != nil {
		return true, recovered
	}
	if status >= http.StatusInternalServerError {
		return false, fmt.Errorf("webhook handler answered %d", status)
	}
	return false, nil
}
