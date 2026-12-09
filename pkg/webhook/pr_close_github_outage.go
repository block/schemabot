package webhook

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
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
// cannot tell whether the PR reopened.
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

// errCloseCleanupPRNotFound marks a close cleanup whose live read of the PR
// got a not found answer that no earlier claim of the delivery had seen.
// GitHub can answer not found by mistake, so one answer is not proof that the
// PR can never reopen. The durable driver retries such a delivery without
// spending an attempt (see closeCleanupAwaitsSecondNotFound), and the
// delivery's recorded last error carries this text so the next claim knows the
// answer was seen once.
var errCloseCleanupPRNotFound = errors.New("close cleanup got a not found answer for the live PR and waits for a second one before treating the PR as gone")

// closedPRLiveReadFailed answers prStillClosed when the live read of the PR
// failed. When GitHub says the pull request or its repository no longer
// exists, or that the App's installation no longer exists, and an earlier
// claim of the delivery had already been told the same, the PR can never
// reopen under this repository and installation, so cleanup proceeds as for
// a closed PR. The first such answer is returned wrapped in
// errCloseCleanupPRNotFound, because GitHub can answer not found by mistake.
// Any other failure leaves the PR's state unknown and is returned, so cleanup
// releases and deletes nothing.
func (h *Handler) closedPRLiveReadFailed(repo string, pr int, installationID int64, earlierClaimSawNotFound bool, err error) (bool, error) {
	readErr := &closedPRLiveReadError{repo: repo, pr: pr, err: err}
	gone, reason := closedPRIsGone(err)
	if !gone {
		return false, readErr
	}
	if !earlierClaimSawNotFound {
		return false, fmt.Errorf("%w: %s: %w", errCloseCleanupPRNotFound, reason, readErr)
	}
	h.logger.Warn("PR close cleanup proceeds without the live PR state because GitHub answered not found on two claims, so the PR can no longer reopen where it was",
		"repo", repo, "pr", pr, "installation_id", installationID, "reason", reason, "error", err)
	return true, nil
}

// earlierClaimSawNotFound reports whether an earlier claim of the delivery was
// deferred because GitHub answered not found for the PR. The deferral records
// errCloseCleanupPRNotFound in the delivery's last error, and the next claim
// reads it back. A later failure of another kind replaces the last error, so
// the next not found answer is treated as the first again.
func earlierClaimSawNotFound(event *storage.WebhookEvent) bool {
	return strings.Contains(event.LastError, errCloseCleanupPRNotFound.Error())
}

// closeCleanupAwaitsSecondNotFound reports whether a close delivery that got a
// first not found answer for the PR goes back to the inbox without spending an
// attempt: it does while the delivery is within unchargedRefusalWindow of
// being received, the same bound refusalIsUncharged applies to a quota
// refusal. After the window the deferral is charged like any other failure,
// so it can never be rescheduled without bound.
func closeCleanupAwaitsSecondNotFound(retry bool, processErr error, event *storage.WebhookEvent, now time.Time) bool {
	return retry && errors.Is(processErr, errCloseCleanupPRNotFound) && refusalIsUncharged(event, now)
}

// closedPRIsGone reports whether a failed live read of a closed PR means the
// PR can no longer reopen, and why.
func closedPRIsGone(err error) (bool, string) {
	if ghclient.IsNotFoundError(err) {
		return true, "the pull request or its repository is not found"
	}
	if status, ok := ghclient.InstallationTokenStatus(err); ok && status == http.StatusNotFound {
		return true, "the GitHub App installation is not found"
	}
	return false, ""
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
