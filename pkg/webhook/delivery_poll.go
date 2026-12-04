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

	"github.com/block/schemabot/pkg/github"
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

	// maxDeliveryLogPages bounds how far back one read follows the log when
	// more deliveries arrived than one page holds.
	maxDeliveryLogPages = 10

	// maxPolledDeliveryAttempts is how many times a delivery is tried before
	// the poller logs it as dropped.
	maxPolledDeliveryAttempts = 5

	// polledDeliveryRetryDelay is the wait before a failed delivery's first
	// retry; each later retry waits twice as long.
	polledDeliveryRetryDelay = time.Second

	// maxConcurrentPolledDeliveries bounds how many deliveries are handled at
	// once. Each is handled as a webhook request would be, concurrently, so a
	// command that takes a while, such as a plan, does not hold up the
	// deliveries after it. At the limit, the poller waits before reading more.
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
	logger   *slog.Logger

	etag string
	// lastID is the newest delivery handed to the handler, or passed over
	// when the poller opened.
	lastID int64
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
		log:      log,
		dispatch: h.handlePolledDelivery,
		appName:  name,
		appID:    appID,
		interval: deliveryPollInterval,
		refresh:  deliveryLogRefreshInterval,
		logger:   h.logger,
		slots:    make(chan struct{}, maxConcurrentPolledDeliveries),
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

// Stop ends polling and waits for the deliveries being handled to finish.
func (p *DeliveryPoller) Stop() {
	if p.cancel == nil {
		return
	}
	p.cancel()
	<-p.done
	p.handling.Wait()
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
		select {
		case p.slots <- struct{}{}:
		case <-ctx.Done():
			p.logger.Info("stopped reading the GitHub App's delivery log with deliveries not yet handled; they are not acted on",
				"app_name", p.appName, "app_id", p.appID, "next_log_id", d.GetID())
			return
		}
		p.lastID = d.GetID()
		p.handling.Go(func() {
			defer func() { <-p.slots }()
			p.handle(ctx, d)
		})
	}
}

// newDeliveries returns the deliveries newer than lastID, oldest first.
func (p *DeliveryPoller) newDeliveries(ctx context.Context) ([]*gh.HookDelivery, error) {
	etag := p.etag
	if time.Since(p.lastRefresh) >= p.refresh {
		etag = ""
	}
	page, err := p.log.HookDeliveries(ctx, etag, "")
	if err != nil {
		return nil, err
	}
	if etag == "" {
		p.lastRefresh = time.Now()
	}
	if page.NotModified {
		return nil, nil
	}
	p.etag = page.ETag
	var fresh []*gh.HookDelivery
	for pages := 1; ; pages++ {
		reachedHandled := false
		for _, d := range page.Deliveries {
			if d.GetID() <= p.lastID {
				reachedHandled = true
				break
			}
			fresh = append(fresh, d)
		}
		if reachedHandled || page.NextCursor == "" {
			break
		}
		if pages == maxDeliveryLogPages {
			p.logger.Error("more deliveries arrived than the poller reads at once; acting on the newest and skipping the older ones",
				"app_name", p.appName, "app_id", p.appID, "pages", pages, "after_log_id", p.lastID)
			break
		}
		page, err = p.log.HookDeliveries(ctx, "", page.NextCursor)
		if err != nil {
			return nil, err
		}
	}
	slices.SortFunc(fresh, func(a, b *gh.HookDelivery) int { return cmp.Compare(a.GetID(), b.GetID()) })
	return fresh, nil
}

// handle fetches one delivery's payload and hands it to the handler, retrying
// a failure up to maxPolledDeliveryAttempts times. The handler runs to
// completion even once polling stops, as a webhook request in flight does when
// the server shuts down.
func (p *DeliveryPoller) handle(ctx context.Context, d *gh.HookDelivery) {
	attrs := []any{"app_name", p.appName, "app_id", p.appID,
		"delivery_id", d.GetGUID(), "log_id", d.GetID(), "event", d.GetEvent(), "action", d.GetAction()}
	p.logger.Debug("picked up a delivery from the GitHub App's delivery log",
		append(attrs, "since_github_delivered", time.Since(d.GetDeliveredAt().Time))...)
	delay := polledDeliveryRetryDelay
	for attempt := 1; ; attempt++ {
		err := p.handleOnce(context.WithoutCancel(ctx), d)
		if err == nil {
			return
		}
		if attempt >= maxPolledDeliveryAttempts {
			p.logger.Error("dropping a delivery from the GitHub App's delivery log after repeated failures",
				append(attrs, "attempts", attempt, "error", err)...)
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
		delay *= 2
	}
}

// errNoRecordedRequest reports a delivery the log holds no request for.
var errNoRecordedRequest = errors.New("delivery has no recorded event type or payload")

func (p *DeliveryPoller) handleOnce(ctx context.Context, d *gh.HookDelivery) error {
	full, err := p.log.HookDelivery(ctx, d.GetID())
	if err != nil {
		return err
	}
	event := full.GetRequest().GetHeader("X-GitHub-Event")
	if event == "" {
		event = d.GetEvent()
	}
	if event == "" || d.GetGUID() == "" || full.GetRequest().RawPayload == nil {
		return errNoRecordedRequest
	}
	status := p.dispatch(ctx, polledDelivery{
		appName:    p.appName,
		appID:      p.appID,
		deliveryID: d.GetGUID(),
		event:      event,
		payload:    []byte(*full.GetRequest().RawPayload),
	})
	if status >= http.StatusInternalServerError {
		return fmt.Errorf("webhook handler answered %d", status)
	}
	return nil
}
