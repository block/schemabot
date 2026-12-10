package webhook

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/storage"
)

// errCloseCleanupGitHubUnavailable marks a close cleanup that could not read
// the live PR because GitHub was unavailable. The durable driver retries such
// a delivery without spending an attempt (see closeCleanupWaitsForGitHub), so
// an outage cannot exhaust the attempts of a delivery whose lock it holds.
var errCloseCleanupGitHubUnavailable = errors.New("close cleanup could not read the live PR because GitHub is unavailable")

// closedPRLiveReadError is a failed live read of a closed PR's state. Close
// cleanup never releases a lock or deletes check state on one, because it
// cannot tell whether the PR reopened. That includes a 404: GitHub answers 404
// both for a PR or repository that no longer exists and for one the App can no
// longer read, so a 404 cannot tell a deleted PR from a reopened one.
type closedPRLiveReadError struct {
	repo string
	pr   int
	err  error
}

func (e *closedPRLiveReadError) Error() string {
	return fmt.Sprintf("fetch live PR %s#%d: %v", e.repo, e.pr, e.err)
}

func (e *closedPRLiveReadError) Unwrap() error {
	return e.err
}

// closeCleanupGitHubUnavailable reports whether close cleanup failed only
// because its live read of the PR could not reach GitHub: a network failure,
// a timeout, a 5xx or 429 answer, a secondary rate limit, or GitHub failing
// to mint the installation token for one of those reasons. A storage failure
// or any answer GitHub gave about the PR is not one.
func closeCleanupGitHubUnavailable(err error) bool {
	var readErr *closedPRLiveReadError
	if !errors.As(err, &readErr) {
		return false
	}
	if ghclient.IsUnavailableError(readErr.err) {
		return true
	}
	if errors.Is(readErr.err, context.DeadlineExceeded) {
		// The cleanup's own deadline ran out while the read was still
		// retrying an unavailable GitHub.
		return true
	}
	if status, ok := ghclient.InstallationTokenStatus(readErr.err); ok {
		return status >= http.StatusInternalServerError || status == http.StatusTooManyRequests
	}
	return false
}

// errCloseCleanupPRNotFound marks a close cleanup whose live read of the PR
// got a 404 for the PR or its repository. Cleanup released nothing (see
// closedPRLiveReadError). The durable driver retries such a delivery without
// spending an attempt while it is young (see closeCleanupWaitsForNotFound),
// so a passing 404 cannot use up the attempts of a delivery whose lock it
// holds.
var errCloseCleanupPRNotFound = errors.New("close cleanup got a 404 for the live PR, so it cannot tell whether the PR reopened")

// closeCleanupPRNotFound reports whether close cleanup failed only because
// GitHub answered its live read of the PR with a 404 for the PR or its
// repository, which can pass, such as during a permission fault on a private
// repository. A 404 when minting the installation token is not one: it means
// the installation the delivery names is gone, which no retry of the
// delivery can change, so it is charged like any other rejected read.
func closeCleanupPRNotFound(err error) bool {
	var readErr *closedPRLiveReadError
	if !errors.As(err, &readErr) {
		return false
	}
	return ghclient.IsNotFoundError(readErr.err)
}

// closeCleanupWaitsForNotFound reports whether a close delivery whose live
// read got a 404 goes back to the inbox without spending an attempt: it does
// while the delivery is within unchargedRefusalWindow of being received, as
// for a GitHub outage. After the window each 404 is charged like any other
// failure, so a PR that is really gone still ends the delivery, and its lock
// stays held for the operator.
func closeCleanupWaitsForNotFound(retry bool, processErr error, event *storage.WebhookEvent, now time.Time) bool {
	return retry && errors.Is(processErr, errCloseCleanupPRNotFound) && refusalIsUncharged(event, now)
}

// closeCleanupWaitsForGitHub reports whether a close delivery that could not
// read the live PR because GitHub is unavailable goes back to the inbox
// without spending an attempt: it does while the delivery is within
// unchargedRefusalWindow of being received, the same bound refusalIsUncharged
// applies to a quota refusal. After the window the failure is charged like
// any other, so an outage that outlasts it still ends the delivery, and the
// lock stays held for the operator.
func closeCleanupWaitsForGitHub(retry bool, processErr error, event *storage.WebhookEvent, now time.Time) bool {
	return retry && errors.Is(processErr, errCloseCleanupGitHubUnavailable) && refusalIsUncharged(event, now)
}

// isPRCloseDelivery reports whether event is a pull request close, whose
// processing releases the PR's locks and plan check state.
func isPRCloseDelivery(event *storage.WebhookEvent) bool {
	return event.Event == "pull_request" && event.Action == "closed"
}

// githubOutageRetryAt returns when to retry a close delivery that waits for
// GitHub. The attempt count does not grow while the wait is uncharged, so the
// backoff grows with the delivery's age instead: the wait is as long as the
// delivery has been waiting, from durableWebhookRetryBaseDelay up to
// durableWebhookRetryMaxDelay, plus up to a quarter more.
func githubOutageRetryAt(event *storage.WebhookEvent, now time.Time, jitter func(limit time.Duration) time.Duration) time.Time {
	wait := min(max(now.Sub(event.ReceivedAt), durableWebhookRetryBaseDelay), durableWebhookRetryMaxDelay)
	return now.Add(wait + jitter(wait/4))
}
