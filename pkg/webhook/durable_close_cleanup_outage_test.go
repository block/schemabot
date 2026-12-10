package webhook

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"

	"strings"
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

// GitHub answers 404 for the closed PR. A 404 is also GitHub's answer for a
// PR the App can no longer read, which may have reopened, so cleanup releases
// no lock and deletes no plan check state. A 404 can pass, so while the
// delivery is young the retry costs no attempt and backs off with its age.
func TestDurablePRClosedRetainsStateWhenGitHubAnswersNotFound(t *testing.T) {
	before := time.Now()
	store, lockStore, checkStore := driveDurableCloseAgainstGitHub(t, 4*time.Minute, "", http.StatusNotFound)

	assert.Empty(t, lockStore.releasedRows, "no lock is released on a 404")
	assert.Equal(t, 0, checkStore.deleteCalls, "no plan check state is deleted on a 404")
	require.Empty(t, store.completed)
	require.Empty(t, store.failed, "a 404 inside the uncharged window must not spend an attempt")
	require.Len(t, store.failedUncharged, 1)
	failure := <-store.failedUncharged
	require.NotNil(t, failure.retryAfter)
	assert.WithinDuration(t, before.Add(4*time.Minute), *failure.retryAfter, 5*time.Second,
		"the wait is as long as the delivery has waited")
	assert.Contains(t, failure.errMsg, errCloseCleanupPRNotFound.Error())
}

// A close delivery that keeps getting a 404 past the uncharged window spends
// an attempt on each further 404, so a PR that is really gone still ends the
// delivery. The lock stays held either way.
func TestDurablePRClosedChargesNotFoundPastTheUnchargedWindow(t *testing.T) {
	store, lockStore, checkStore := driveDurableCloseAgainstGitHub(t, unchargedRefusalWindow+time.Minute, "", http.StatusNotFound)

	assert.Empty(t, lockStore.releasedRows)
	assert.Equal(t, 0, checkStore.deleteCalls)
	require.Empty(t, store.failedUncharged)
	require.Len(t, store.failed, 1)
	failure := <-store.failed
	require.NotNil(t, failure.retryAfter, "a charged failure under the attempt cap stays retryable")
}

// A 404 inside the uncharged window is refunded even when the delivery has
// already spent all but one of its attempts, so a young delivery is never
// ended by 404s. Once past the window the same delivery's next 404 ends it,
// and the driver tells the operator the lock is held.
func TestDurablePRClosedNotFoundEndsOnlyPastTheUnchargedWindow(t *testing.T) {
	t.Run("inside the window at the attempt cap", func(t *testing.T) {
		factory, _ := prClosedGitHub(t, "", http.StatusNotFound)
		store, lockStore, _ := driveDurableClose(t, time.Hour, maxDurableWebhookAttempts-1, factory, io.Discard)

		assert.Empty(t, lockStore.releasedRows)
		require.Empty(t, store.failed, "a young delivery is not ended by a 404")
		require.Len(t, store.failedUncharged, 1)
	})
	t.Run("past the window at the attempt cap", func(t *testing.T) {
		factory, _ := prClosedGitHub(t, "", http.StatusNotFound)
		var logs strings.Builder
		store, lockStore, checkStore := driveDurableClose(t, unchargedRefusalWindow+time.Hour, maxDurableWebhookAttempts-1, factory, &logs)

		assert.Empty(t, lockStore.releasedRows)
		assert.Equal(t, 0, checkStore.deleteCalls)
		require.Empty(t, store.failedUncharged)
		require.Len(t, store.failed, 1)
		failure := <-store.failed
		assert.Nil(t, failure.retryAfter, "the delivery is terminal")
		assert.Contains(t, logs.String(), "PR close cleanup gave up: the PR's locks and plan check state stay held until an operator releases them with schemabot unlock")
	})
}

// failingTokenTransport fails every request the way the installation token
// transport does when GitHub answers the token request with status.
type failingTokenTransport struct{ status int }

func (f failingTokenTransport) RoundTrip(*http.Request) (*http.Response, error) {
	tokenErr := &ghinstallation.HTTPError{
		Message:        fmt.Sprintf("received non 2xx response status %d when fetching access token", f.status),
		InstallationID: 12345,
		Response:       &http.Response{StatusCode: f.status},
	}
	return nil, fmt.Errorf("could not refresh installation id 12345's token: %w", tokenErr)
}

// GitHub answers 404 when the close delivery's installation token is minted:
// the installation is gone, and no retry of this delivery can read the PR. It
// releases nothing and is charged like any other rejected read, not refunded
// like a 404 for the PR.
func TestDurablePRClosedChargesAMissingInstallation(t *testing.T) {
	client := gh.NewClient(&http.Client{Transport: failingTokenTransport{status: http.StatusNotFound}})
	factory := &fakeClientFactory{client: ghclient.NewInstallationClientWithSlug(client, testLogger(), "schemabot")}
	store, lockStore, checkStore := driveDurableClose(t, time.Minute, 0, factory, io.Discard)

	assert.Empty(t, lockStore.releasedRows)
	assert.Equal(t, 0, checkStore.deleteCalls)
	require.Empty(t, store.failedUncharged, "a missing installation is not refunded")
	require.Len(t, store.failed, 1)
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

// The classifiers that decide whether a failed live read of a closed PR means
// GitHub is unavailable or answered 404. No failed read authorizes cleanup.
func TestClosedPRLiveReadClassification(t *testing.T) {
	notFound := &gh.ErrorResponse{Response: &http.Response{StatusCode: http.StatusNotFound}, Message: "Not Found"}
	forbidden := &gh.ErrorResponse{Response: &http.Response{StatusCode: http.StatusForbidden}, Message: "Resource not accessible by integration"}
	tests := []struct {
		name        string
		err         error
		unavailable bool
		notFound    bool
	}{
		{name: "pull request or repository not found", err: notFound, notFound: true},
		{name: "installation not found", err: installationTokenError(http.StatusNotFound)},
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
			wrapped := fmt.Errorf("verify PR still closed: %w", &closedPRLiveReadError{repo: "octocat/hello-world", pr: 1, err: tc.err})
			assert.Equal(t, tc.unavailable, closeCleanupGitHubUnavailable(wrapped), "unavailable")
			assert.Equal(t, tc.notFound, closeCleanupPRNotFound(wrapped), "not found")
		})
	}
	t.Run("an unavailable error outside the live read", func(t *testing.T) {
		assert.False(t, closeCleanupGitHubUnavailable(fmt.Errorf("read applies: %w", ghclient.ErrGitHubUnavailable)),
			"only the live read of the PR is classified")
	})
	t.Run("a not found error outside the live read", func(t *testing.T) {
		assert.False(t, closeCleanupPRNotFound(fmt.Errorf("read lock: %w", notFound)),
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
