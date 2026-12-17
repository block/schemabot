package webhook

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/github"
)

// fakeDeliveryLog is an App's delivery log held in memory, newest first.
type fakeDeliveryLog struct {
	mu         sync.Mutex
	webhookURL string
	deliveries []*gh.HookDelivery
	etag       string
	pageSize   int
}

func (f *fakeDeliveryLog) WebhookURL(context.Context) (string, error) { return f.webhookURL, nil }

func (f *fakeDeliveryLog) HookDeliveries(_ context.Context, etag, cursor string) (github.HookDeliveryPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if etag != "" && etag == f.etag {
		return github.HookDeliveryPage{ETag: etag, NotModified: true}, nil
	}
	start := 0
	if cursor != "" {
		n, err := strconv.Atoi(cursor)
		if err != nil {
			return github.HookDeliveryPage{}, err
		}
		start = n
	}
	size := f.pageSize
	if size == 0 {
		size = 100
	}
	end := min(start+size, len(f.deliveries))
	page := github.HookDeliveryPage{Deliveries: f.deliveries[start:end], ETag: f.etag}
	if end < len(f.deliveries) {
		page.NextCursor = strconv.Itoa(end)
	}
	return page, nil
}

func (f *fakeDeliveryLog) HookDelivery(_ context.Context, id int64) (*gh.HookDelivery, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, d := range f.deliveries {
		if d.GetID() == id {
			payload := json.RawMessage(`{"action":"created"}`)
			return &gh.HookDelivery{
				ID:      d.ID,
				GUID:    d.GUID,
				Event:   d.Event,
				Request: &gh.HookRequest{Headers: map[string]string{"X-GitHub-Event": d.GetEvent()}, RawPayload: &payload},
			}, nil
		}
	}
	return nil, assert.AnError
}

// add records a new delivery at the head of the log and changes its ETag.
func (f *fakeDeliveryLog) add(id int64, guid string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deliveries = append([]*gh.HookDelivery{{ID: new(id), GUID: new(guid), Event: new("issue_comment")}}, f.deliveries...)
	f.etag = guid
}

// recordingDispatch records the deliveries handed to the handler and answers
// each with the status answer returns, or 200 when answer is nil.
type recordingDispatch struct {
	mu      sync.Mutex
	handled []string
	tries   int
	answer  func(ctx context.Context, d polledDelivery) int
}

func (r *recordingDispatch) dispatch(ctx context.Context, d polledDelivery) int {
	r.mu.Lock()
	r.tries++
	r.mu.Unlock()
	status := http.StatusOK
	if r.answer != nil {
		status = r.answer(ctx, d)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if status < http.StatusInternalServerError {
		r.handled = append(r.handled, d.deliveryID)
	}
	return status
}

func (r *recordingDispatch) handledIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.handled...)
}

func (r *recordingDispatch) tryCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tries
}

// testRetryDelay keeps retry waits short in tests.
const testRetryDelay = 5 * time.Millisecond

// polledDeliveryTestDeadline bounds a wait for the poller's deliveries to be
// handled.
const polledDeliveryTestDeadline = 5 * time.Second

// deliveryLogTransport answers the GitHub client's requests in a test.
type deliveryLogTransport func(*http.Request) (*http.Response, error)

func (f deliveryLogTransport) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func newTestDeliveryPoller(t *testing.T, log *fakeDeliveryLog, rec *recordingDispatch) *DeliveryPoller {
	t.Helper()
	p := &DeliveryPoller{
		log:           log,
		dispatch:      rec.dispatch,
		appName:       defaultAppName,
		appID:         42,
		interval:      10 * time.Millisecond,
		refresh:       deliveryLogRefreshInterval,
		retryDelay:    testRetryDelay,
		maxRetryDelay: 4 * testRetryDelay,
		logger:        slog.New(slog.DiscardHandler),
		slots:         make(chan struct{}, maxConcurrentPolledDeliveries),
	}
	p.handlerCtx, p.cancelHandlers = context.WithCancel(t.Context())
	t.Cleanup(p.cancelHandlers)
	require.NoError(t, p.Open(t.Context()))
	return p
}

// A server reading its App's delivery log acts only on deliveries that arrive
// after it opened, the same as a webhook endpoint, which never sees what was
// sent before it listened. Each new delivery reaches the handler once.
func TestDeliveryPoller_HandlesOnlyDeliveriesAfterOpen(t *testing.T) {
	log := &fakeDeliveryLog{webhookURL: "https://webhook-url-not-set.invalid/webhook"}
	log.add(1, "before-open")
	rec := &recordingDispatch{}
	p := newTestDeliveryPoller(t, log, rec)

	log.add(2, "first")
	log.add(3, "second")
	p.poll(t.Context())
	p.handling.Wait()

	assert.ElementsMatch(t, []string{"first", "second"}, rec.handledIDs())
	assert.Equal(t, int64(3), p.lastID)

	p.poll(t.Context())
	p.handling.Wait()
	assert.ElementsMatch(t, []string{"first", "second"}, rec.handledIDs(), "a log that has not changed hands nothing on again")
}

// Deliveries that arrive faster than one page of the log holds are all
// handled: the poller follows the log back to the last delivery it handled.
func TestDeliveryPoller_FollowsTheLogAcrossPages(t *testing.T) {
	log := &fakeDeliveryLog{pageSize: 2}
	log.add(1, "before-open")
	rec := &recordingDispatch{}
	p := newTestDeliveryPoller(t, log, rec)

	for i, guid := range []string{"a", "b", "c", "d", "e"} {
		log.add(int64(i+2), guid)
	}
	p.poll(t.Context())
	p.handling.Wait()

	assert.ElementsMatch(t, []string{"a", "b", "c", "d", "e"}, rec.handledIDs())
}

// A delivery the handler fails with a server error, such as one it could not
// write to storage, is retried with a growing delay for as long as it keeps
// failing, and is handled once the failure clears.
func TestDeliveryPoller_RetriesAFailedDeliveryUntilItSucceeds(t *testing.T) {
	log := &fakeDeliveryLog{}
	var mu sync.Mutex
	failures := 8
	rec := &recordingDispatch{answer: func(context.Context, polledDelivery) int {
		mu.Lock()
		defer mu.Unlock()
		if failures > 0 {
			failures--
			return http.StatusInternalServerError
		}
		return http.StatusOK
	}}
	p := newTestDeliveryPoller(t, log, rec)

	log.add(1, "flaky")
	start := time.Now()
	p.poll(t.Context())
	p.handling.Wait()

	assert.Equal(t, []string{"flaky"}, rec.handledIDs())
	assert.Equal(t, 9, rec.tryCount())
	assert.GreaterOrEqual(t, time.Since(start), testRetryDelay*(1+2), "the second retry waits twice as long as the first")
}

// A delivery whose handling panics is contained: the panic is not retried,
// since it would only panic again, and the deliveries after it are handled.
func TestDeliveryPoller_ContainsAPanicAndMovesOn(t *testing.T) {
	log := &fakeDeliveryLog{}
	rec := &recordingDispatch{answer: func(_ context.Context, d polledDelivery) int {
		if d.deliveryID == "poisoned" {
			panic("bad payload")
		}
		return http.StatusOK
	}}
	p := newTestDeliveryPoller(t, log, rec)

	log.add(1, "poisoned")
	log.add(2, "next")
	p.poll(t.Context())
	p.handling.Wait()

	assert.Equal(t, []string{"next"}, rec.handledIDs())
	assert.Equal(t, 2, rec.tryCount(), "the poisoned delivery is tried once")
}

// When more deliveries arrived since the last read than one read follows, the
// poller reads back across several reads before acting on any, so none of the
// older ones is skipped.
func TestDeliveryPoller_DrainsABacklogLongerThanOneRead(t *testing.T) {
	log := &fakeDeliveryLog{pageSize: 2}
	log.add(1, "before-open")
	rec := &recordingDispatch{}
	p := newTestDeliveryPoller(t, log, rec)

	backlog := 2*maxDeliveryLogPages + 3
	var want []string
	for i := range backlog {
		guid := "d" + strconv.Itoa(i)
		log.add(int64(i+2), guid)
		want = append(want, guid)
	}
	p.poll(t.Context())
	p.handling.Wait()
	assert.Empty(t, rec.handledIDs(), "nothing is handed over until the read reaches the last delivery handled")
	assert.Equal(t, int64(1), p.lastID)

	p.poll(t.Context())
	p.poll(t.Context())
	p.handling.Wait()
	assert.ElementsMatch(t, want, rec.handledIDs())
	assert.Equal(t, int64(backlog+1), p.lastID)
}

// Stopping the poller waits for a delivery in hand only as long as it is
// told to. A handler that does not return in time is cancelled and left
// behind, so shutdown is bounded.
func TestDeliveryPoller_StopWaitsOnlyAsLongAsItIsTold(t *testing.T) {
	log := &fakeDeliveryLog{}
	started := make(chan struct{})
	rec := &recordingDispatch{answer: func(ctx context.Context, _ polledDelivery) int {
		close(started)
		<-ctx.Done()
		return http.StatusServiceUnavailable
	}}
	p := newTestDeliveryPoller(t, log, rec)
	p.Start(t.Context())

	log.add(1, "stuck")
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		require.FailNow(t, "the delivery was never handed to the handler")
	}
	start := time.Now()
	p.Stop(50 * time.Millisecond)
	assert.Less(t, time.Since(start), 5*time.Second, "Stop returns once its wait runs out")
	assert.Eventually(t, func() bool {
		return p.handlerCtx.Err() != nil
	}, 5*time.Second, 10*time.Millisecond, "the handler left behind is cancelled")
}

// A delivery whose handler takes a while, such as a plan command, does not
// hold up the deliveries after it, as concurrent webhook requests would not.
func TestDeliveryPoller_SlowDeliveryDoesNotHoldUpTheNext(t *testing.T) {
	log := &fakeDeliveryLog{}
	release := make(chan struct{})
	rec := &recordingDispatch{answer: func(_ context.Context, d polledDelivery) int {
		if d.deliveryID == "slow" {
			<-release
		}
		return http.StatusOK
	}}
	p := newTestDeliveryPoller(t, log, rec)

	log.add(1, "slow")
	log.add(2, "quick")
	p.poll(t.Context())

	require.Eventually(t, func() bool {
		ids := rec.handledIDs()
		return len(ids) == 1 && ids[0] == "quick"
	}, 5*time.Second, 10*time.Millisecond, "the quick delivery is handled while the slow one runs")
	close(release)
	p.handling.Wait()
	assert.ElementsMatch(t, []string{"slow", "quick"}, rec.handledIDs())
}

// An App whose webhook points at a server already has that server acting on
// its events, so reading them here too would act on each one twice; Open
// refuses it. An unset webhook, or the .invalid placeholder that
// schemabot github create-app sets, is free to read.
func TestDeliveryPoller_OpenRefusesAnAppAnotherServerReceives(t *testing.T) {
	for _, tc := range []struct {
		url    string
		allows bool
	}{
		{"", true},
		{"https://webhook-url-not-set.invalid/webhook", true},
		{"https://schemabot.example.com/webhook", false},
	} {
		t.Run(tc.url, func(t *testing.T) {
			p := &DeliveryPoller{log: &fakeDeliveryLog{webhookURL: tc.url}, logger: slog.New(slog.DiscardHandler)}
			err := p.Open(t.Context())
			if tc.allows {
				assert.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), "https://schemabot.example.com/webhook")
			assert.Contains(t, err.Error(), "act on each event twice")
		})
	}
}

// A delivery the log holds no request for is not tried again, so it gives
// its slot back and the deliveries after it still reach the handler. This
// reads the log through the production GitHub client, with one slot, so a
// delivery that kept its slot would hold up the next one for good.
func TestDeliveryPoller_SkipsADeliveryWithNoRecordedRequest(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})

	var logged atomic.Bool
	respond := func(req *http.Request, header http.Header, body string) *http.Response {
		header.Set("Content-Type", "application/json")
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: header, Request: req}
	}
	transport := deliveryLogTransport(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/app/hook/config":
			return respond(req, http.Header{}, `{"url":"https://webhook-url-not-set.invalid/webhook"}`), nil
		case "/app/hook/deliveries":
			if !logged.Load() {
				return respond(req, http.Header{"Etag": {`"v0"`}}, `[]`), nil
			}
			return respond(req, http.Header{"Etag": {`"v1"`}}, `[{"id":2,"guid":"recorded","event":"issue_comment"},{"id":1,"guid":"not-recorded","event":"issue_comment"}]`), nil
		case "/app/hook/deliveries/1":
			return respond(req, http.Header{}, `{"id":1,"guid":"not-recorded","event":"issue_comment"}`), nil
		case "/app/hook/deliveries/2":
			return respond(req, http.Header{}, `{"id":2,"guid":"recorded","event":"issue_comment","request":{"headers":{"X-GitHub-Event":"issue_comment"},"payload":{"action":"created"}}}`), nil
		}
		return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader(`{}`)), Header: http.Header{}, Request: req}, nil
	})
	client := github.NewClient(42, keyPEM, slog.New(slog.DiscardHandler), github.WithAppTransport(transport))

	rec := &recordingDispatch{}
	p := &DeliveryPoller{
		log:           client,
		dispatch:      rec.dispatch,
		appName:       defaultAppName,
		appID:         42,
		interval:      10 * time.Millisecond,
		refresh:       deliveryLogRefreshInterval,
		retryDelay:    testRetryDelay,
		maxRetryDelay: 4 * testRetryDelay,
		logger:        slog.New(slog.DiscardHandler),
		slots:         make(chan struct{}, 1),
	}
	p.handlerCtx, p.cancelHandlers = context.WithCancel(t.Context())
	t.Cleanup(p.cancelHandlers)
	require.NoError(t, p.Open(t.Context()))

	logged.Store(true)
	p.poll(t.Context())
	handled := make(chan struct{})
	go func() { p.handling.Wait(); close(handled) }()
	select {
	case <-handled:
	case <-time.After(polledDeliveryTestDeadline):
		require.FailNow(t, "the delivery with no recorded request kept its slot")
	}
	assert.Equal(t, []string{"recorded"}, rec.handledIDs())
	assert.Equal(t, 1, rec.tryCount(), "the delivery with no recorded request never reaches the handler")
}
