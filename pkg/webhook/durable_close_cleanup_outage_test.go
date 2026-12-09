package webhook

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bradleyfalzon/ghinstallation/v2"
	gh "github.com/google/go-github/v86/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// driveDurableCloseAgainstGitHub drives one claim of an unmerged close
// delivery received receivedAgo ago, with the live PR read answered by the
// given GitHub state or HTTP status. It returns the store and the lock store
// so the test can check what was recorded and released.
func driveDurableCloseAgainstGitHub(t *testing.T, receivedAgo time.Duration, prState string, status int) (*scriptedWebhookEventStore, *prClosedLockStore, *prClosedCheckStore) {
	t.Helper()
	factory, _ := prClosedGitHub(t, prState, status)
	return driveDurableClose(t, receivedAgo, 0, factory, io.Discard)
}

// driveDurableClose drives one claim of an unmerged close delivery received
// receivedAgo ago that has already spent priorAttempts, reading GitHub through
// factory and writing the driver's logs to logs.
func driveDurableClose(t *testing.T, receivedAgo time.Duration, priorAttempts int, factory *fakeClientFactory, logs io.Writer) (*scriptedWebhookEventStore, *prClosedLockStore, *prClosedCheckStore) {
	t.Helper()
	event := durableClosedEventWithMerged(false)
	event.ReceivedAt = time.Now().Add(-receivedAgo)
	event.Attempts = priorAttempts
	scripted := newScriptedWebhookEventStore(event)
	lockStore := &prClosedLockStore{locks: []*storage.Lock{prClosedLock("orders")}}
	checkStore := &prClosedCheckStore{}
	st := &durableClosedTestStorage{
		webhookEvents: scripted,
		locks:         lockStore,
		applies:       &prClosedApplyStore{},
		checks:        checkStore,
	}
	logger := slog.New(slog.NewTextHandler(logs, nil))
	service := api.New(st, &api.ServerConfig{}, nil, logger)
	h := NewHandler(service, factory, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
	h.durableWebhookRetryJitterOverride = func(time.Duration) time.Duration { return 0 }
	require.True(t, h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))
	return scripted, lockStore, checkStore
}

// A close without merge whose live PR read gets a 502 from GitHub cannot
// prove the PR is still closed, so it releases nothing. The delivery waits for
// GitHub without spending an attempt, so an outage cannot dead-letter it with
// the lock held. The wait backs off with the delivery's age.
func TestDurablePRClosedWaitsForGitHubWithoutChargingAttempt(t *testing.T) {
	before := time.Now()
	store, lockStore, checkStore := driveDurableCloseAgainstGitHub(t, 4*time.Minute, "", http.StatusBadGateway)

	assert.Empty(t, lockStore.releasedRows, "no lock is released while GitHub cannot say the PR is closed")
	assert.Equal(t, 0, checkStore.deleteCalls)
	require.Empty(t, store.failed, "a GitHub outage must not spend an attempt")
	require.Empty(t, store.failedPermanent)
	require.Empty(t, store.completed)
	require.Len(t, store.failedUncharged, 1)
	failure := <-store.failedUncharged
	require.NotNil(t, failure.retryAfter)
	assert.WithinDuration(t, before.Add(4*time.Minute), *failure.retryAfter, 5*time.Second,
		"the wait is as long as the delivery has waited")
	assert.Contains(t, failure.errMsg, errCloseCleanupGitHubUnavailable.Error())
}

// A close delivery that has waited for GitHub longer than the uncharged
// window spends an attempt on each further outage, so an outage that never
// ends still ends the delivery. The lock stays held either way.
func TestDurablePRClosedChargesGitHubOutagePastTheUnchargedWindow(t *testing.T) {
	store, lockStore, _ := driveDurableCloseAgainstGitHub(t, unchargedRefusalWindow+time.Minute, "", http.StatusBadGateway)

	assert.Empty(t, lockStore.releasedRows)
	require.Empty(t, store.failedUncharged)
	require.Len(t, store.failed, 1)
	failure := <-store.failed
	require.NotNil(t, failure.retryAfter, "a charged failure under the attempt cap stays retryable")
}

// An outage that outlasts the uncharged window and the attempt budget ends the
// close delivery. The lock stays held, and the driver logs that the PR's locks
// and plan check state wait for an operator, naming the repository and PR.
func TestDurablePRClosedTerminalOutageTellsTheOperatorTheLockIsHeld(t *testing.T) {
	factory, _ := prClosedGitHub(t, "", http.StatusBadGateway)
	var logs strings.Builder
	store, lockStore, checkStore := driveDurableClose(t, unchargedRefusalWindow+time.Hour, maxDurableWebhookAttempts-1, factory, &logs)

	assert.Empty(t, lockStore.releasedRows)
	assert.Equal(t, 0, checkStore.deleteCalls)
	require.Empty(t, store.failedUncharged)
	require.Len(t, store.failed, 1)
	failure := <-store.failed
	assert.Nil(t, failure.retryAfter, "the delivery is terminal")
	assert.Contains(t, logs.String(), "PR close cleanup gave up: the PR's locks and plan check state stay held until an operator releases them with schemabot unlock")
	assert.Contains(t, logs.String(), "repo=octocat/hello-world pr=1")
}

// A close delivery whose live read GitHub rejects for a reason other than an
// outage keeps today's charged retries: the answer will not change by waiting,
// so the delivery must not be rescheduled without bound.
func TestDurablePRClosedChargesARejectedLiveRead(t *testing.T) {
	store, lockStore, _ := driveDurableCloseAgainstGitHub(t, time.Minute, "", http.StatusForbidden)

	assert.Empty(t, lockStore.releasedRows, "no lock is released on a rejected live read")
	require.Empty(t, store.failedUncharged, "a rejected read is not an outage")
	require.Len(t, store.failed, 1)
}

// closeAnswer is how GitHub answers one live read of the closed PR: with an
// HTTP error status, or with the PR in the given state.
type closeAnswer struct {
	status  int
	prState string
}

// prClosedGitHubAnswering serves octocat/hello-world#1 with the given answers
// in order, one per live read, and repeats the last answer after that. The
// counter reports how many live reads cleanup issued.
func prClosedGitHubAnswering(t *testing.T, answers ...closeAnswer) (*fakeClientFactory, *atomic.Int32) {
	t.Helper()
	client, mux := setupGitHubServer(t)
	reads := &atomic.Int32{}
	mux.HandleFunc("GET /repos/octocat/hello-world/pulls/1", func(w http.ResponseWriter, _ *http.Request) {
		answer := answers[min(int(reads.Add(1))-1, len(answers)-1)]
		if answer.status != 0 {
			w.WriteHeader(answer.status)
			return
		}
		assert.NoError(t, json.NewEncoder(w).Encode(map[string]any{
			"number": 1,
			"state":  answer.prState,
			"head":   map[string]any{"sha": "live-head-sha", "ref": "feature"},
		}))
	})
	return &fakeClientFactory{client: ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")}, reads
}

// durableCloseDriver drives successive claims of one unmerged close delivery
// against one lock store and one check store, so a test can see what each
// claim released across the delivery's retries.
type durableCloseDriver struct {
	h      *Handler
	store  *scriptedWebhookEventStore
	locks  *prClosedLockStore
	checks *prClosedCheckStore
}

func newDurableCloseDriver(t *testing.T, factory *fakeClientFactory) *durableCloseDriver {
	t.Helper()
	store := newScriptedWebhookEventStore()
	d := &durableCloseDriver{
		store:  store,
		locks:  &prClosedLockStore{locks: []*storage.Lock{prClosedLock("orders")}},
		checks: &prClosedCheckStore{},
	}
	st := &durableClosedTestStorage{webhookEvents: store, locks: d.locks, applies: &prClosedApplyStore{}, checks: d.checks}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	service := api.New(st, &api.ServerConfig{}, nil, logger)
	d.h = NewHandler(service, factory, nil, logger, WithDurableWebhookDispatch(), WithInsecureSkipSignatureVerification())
	d.h.durableWebhookRetryJitterOverride = func(time.Duration) time.Duration { return 0 }
	return d
}

// claim drives one claim of the delivery, received a minute ago, whose row
// carries lastError from the claim before it. A refunded deferral leaves the
// row with no spent attempts, so the claim starts from none.
func (d *durableCloseDriver) claim(t *testing.T, lastError string) {
	t.Helper()
	event := durableClosedEventWithMerged(false)
	event.ReceivedAt = time.Now().Add(-time.Minute)
	event.LastError = lastError
	d.store.queueMu.Lock()
	d.store.queue = append(d.store.queue, event)
	d.store.queueMu.Unlock()
	require.True(t, d.h.driveNextDurableWebhook(t.Context(), 0, "test-host/1/webhook-driver-0"))
}

// GitHub answers 404 for the closed PR on a first claim: that could be a
// mistaken answer for a PR that still exists, so the delivery goes back to the
// inbox without spending an attempt, with the answer recorded on the row, and
// releases and deletes nothing. A second claim that is told the same finds the
// PR gone for good, so cleanup proceeds as for a closed PR: it releases the
// lock, deletes the PR's plan check state, and completes the delivery.
func TestDurablePRClosedCleansUpWhenGitHubAnswersNotFoundOnTwoClaims(t *testing.T) {
	factory, reads := prClosedGitHubAnswering(t, closeAnswer{status: http.StatusNotFound})
	d := newDurableCloseDriver(t, factory)

	d.claim(t, "")

	assert.Empty(t, d.locks.releasedRows, "the first not found answer releases no lock")
	assert.Equal(t, 0, d.checks.deleteCalls, "the first not found answer deletes no check state")
	require.Empty(t, d.store.completed)
	require.Empty(t, d.store.failed, "the first not found answer must not spend an attempt")
	require.Empty(t, d.store.failedPermanent)
	require.Len(t, d.store.failedUncharged, 1)
	deferral := <-d.store.failedUncharged
	require.NotNil(t, deferral.retryAfter)
	assert.WithinDuration(t, time.Now().Add(durableWebhookRetryBaseDelay), *deferral.retryAfter, 5*time.Second,
		"the second claim comes after the base retry delay")
	assert.Contains(t, deferral.errMsg, errCloseCleanupPRNotFound.Error(),
		"the row records that a not found answer was seen")

	d.claim(t, deferral.errMsg)

	assert.Equal(t, []string{"orders"}, d.locks.released)
	assert.Equal(t, 1, d.checks.deleteCalls)
	require.Len(t, d.store.completed, 1)
	require.Empty(t, d.store.failed)
	require.Empty(t, d.store.failedUncharged)
	assert.Equal(t, int32(2), reads.Load(), "each claim reads the live PR once")
}

// GitHub answers 404 on a first claim, then shows the PR open on the next: the
// not found answer was mistaken and the PR reopened. The second claim acts on
// the PR's real state, so the PR keeps its lock and check state, and the
// delivery completes without cleanup.
func TestDurablePRClosedKeepsStateWhenPRExistsAfterAFirstNotFound(t *testing.T) {
	factory, _ := prClosedGitHubAnswering(t, closeAnswer{status: http.StatusNotFound}, closeAnswer{prState: "open"})
	d := newDurableCloseDriver(t, factory)

	d.claim(t, "")
	require.Len(t, d.store.failedUncharged, 1)
	deferral := <-d.store.failedUncharged

	d.claim(t, deferral.errMsg)

	assert.Empty(t, d.locks.releasedRows, "a reopened PR keeps its lock")
	assert.Equal(t, 0, d.checks.deleteCalls, "a reopened PR keeps its check state")
	require.Len(t, d.store.completed, 1)
	require.Empty(t, d.store.failed)
	require.Empty(t, d.store.failedUncharged)
}

// A first not found answer for a delivery that has outlived the uncharged
// window spends an attempt like any other failure, so the deferral can never be
// rescheduled without bound. The row still records the answer, so the next
// claim that is told the same cleans up.
func TestDurablePRClosedChargesAFirstNotFoundPastTheUnchargedWindow(t *testing.T) {
	factory, _ := prClosedGitHub(t, "", http.StatusNotFound)
	store, lockStore, checkStore := driveDurableClose(t, unchargedRefusalWindow+time.Minute, 0, factory, io.Discard)

	assert.Empty(t, lockStore.releasedRows)
	assert.Equal(t, 0, checkStore.deleteCalls)
	require.Empty(t, store.failedUncharged)
	require.Len(t, store.failed, 1)
	failure := <-store.failed
	require.NotNil(t, failure.retryAfter, "the delivery stays retryable")
	assert.Contains(t, failure.errMsg, errCloseCleanupPRNotFound.Error())
}

// installationTokenError is how a request reaches the caller when GitHub
// answers the installation token request with status: the token transport's
// error inside the HTTP client's url.Error.
func installationTokenError(status int) error {
	tokenErr := &ghinstallation.HTTPError{
		Message:        fmt.Sprintf("received non 2xx response status %d when fetching access token", status),
		InstallationID: 12345,
		Response:       &http.Response{StatusCode: status},
	}
	return &url.Error{Op: "Get", URL: "https://api.github.com/repos/octocat/hello-world/pulls/1",
		Err: fmt.Errorf("could not refresh installation id 12345's token: %w", tokenErr)}
}

// The classifier that decides whether a failed live read of a closed PR means
// the PR is gone, GitHub is unavailable, or neither.
func TestClosedPRLiveReadClassification(t *testing.T) {
	notFound := &gh.ErrorResponse{Response: &http.Response{StatusCode: http.StatusNotFound}, Message: "Not Found"}
	forbidden := &gh.ErrorResponse{Response: &http.Response{StatusCode: http.StatusForbidden}, Message: "Resource not accessible by integration"}
	tests := []struct {
		name        string
		err         error
		gone        bool
		unavailable bool
	}{
		{name: "pull request or repository not found", err: notFound, gone: true},
		{name: "installation not found", err: installationTokenError(http.StatusNotFound), gone: true},
		{name: "installation token 503", err: installationTokenError(http.StatusServiceUnavailable), unavailable: true},
		{name: "installation token 429", err: installationTokenError(http.StatusTooManyRequests), unavailable: true},
		{name: "installation suspended", err: installationTokenError(http.StatusForbidden)},
		{name: "GitHub unavailable", err: fmt.Errorf("fetch pull request: %w", ghclient.ErrGitHubUnavailable), unavailable: true},
		{name: "cleanup deadline", err: fmt.Errorf("wait to retry GitHub read: %w", context.DeadlineExceeded), unavailable: true},
		{name: "rejected request", err: forbidden},
		// A primary rate limit waits for its reset through the driver's rate
		// limit deferral, not as an outage.
		{name: "primary rate limit from the API", err: &gh.RateLimitError{Rate: gh.Rate{Reset: gh.Timestamp{Time: time.Now().Add(time.Hour)}}}},
		{name: "primary rate limit from the rate limit transport", err: primaryRateLimitError(nil)},
		{name: "other error", err: errors.New("decode pull request")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gone, _ := closedPRIsGone(tc.err)
			assert.Equal(t, tc.gone, gone, "gone")
			wrapped := fmt.Errorf("verify PR still closed: %w", &closedPRLiveReadError{repo: "octocat/hello-world", pr: 1, err: tc.err})
			assert.Equal(t, tc.unavailable, closeCleanupGitHubUnavailable(wrapped), "unavailable")
		})
	}
	t.Run("an unavailable error outside the live read", func(t *testing.T) {
		assert.False(t, closeCleanupGitHubUnavailable(fmt.Errorf("read applies: %w", ghclient.ErrGitHubUnavailable)),
			"only the live read of the PR is classified")
	})
}

// The wait for GitHub grows with the delivery's age, from the base delay up
// to the backoff cap, so a long outage is retried at a bounded rate.
func TestGitHubOutageRetryAtBacksOffWithAge(t *testing.T) {
	now := time.Date(2026, 12, 7, 10, 0, 0, 0, time.UTC)
	noJitter := func(time.Duration) time.Duration { return 0 }
	tests := []struct {
		age  time.Duration
		want time.Duration
	}{
		{age: 0, want: durableWebhookRetryBaseDelay},
		{age: 3 * time.Minute, want: 3 * time.Minute},
		{age: 2 * time.Hour, want: durableWebhookRetryMaxDelay},
	}
	for _, tc := range tests {
		t.Run(tc.age.String(), func(t *testing.T) {
			event := &storage.WebhookEvent{ReceivedAt: now.Add(-tc.age)}
			assert.Equal(t, now.Add(tc.want), githubOutageRetryAt(event, now, noJitter))
		})
	}
}
