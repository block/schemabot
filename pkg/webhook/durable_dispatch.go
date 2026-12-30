package webhook

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/checkstate"
	"github.com/block/schemabot/pkg/drain"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/action"
	"github.com/block/schemabot/pkg/webhook/templates"
)

const (
	// durableWebhookRetryBaseDelay is the wait before the first retry of a
	// failed delivery. Each later retry doubles the wait, up to
	// durableWebhookRetryMaxDelay (see durableWebhookRetryDelay).
	//
	// Documented in docs/webhook-recovery.md (Retries and the dead letter); update it in the same change.
	durableWebhookRetryBaseDelay = time.Minute

	// durableWebhookRetryMaxDelay caps the doubling, so a larger attempt
	// budget cannot push a retry out indefinitely.
	durableWebhookRetryMaxDelay = 10 * time.Minute

	// durableSupersedeHeadCheckTimeout bounds the live-head fetch that gates
	// claim-time coalescing. The fetch runs before the delivery's heartbeat
	// starts, so it must stay well inside the claim lease — on timeout the
	// delivery simply processes normally instead of coalescing.
	durableSupersedeHeadCheckTimeout = 10 * time.Second

	// maxDurableWebhookAttempts caps how many times a delivery is claimed
	// before a retryable failure is recorded as terminal. Attempts increment on
	// claim, so an unclassified permanent error (e.g. a misconfigured GitHub
	// App) cannot retry forever. It aliases the store's claim ceiling so the
	// driver records a retryable failure as terminal on the same attempt at
	// which FindNext would stop handing the delivery out.
	maxDurableWebhookAttempts = storage.MaxWebhookEventAttempts

	// maxSynthesizedRecoveryReopens bounds how often a recovery delivery the
	// reconciler or a check_suite recovery synthesized for a head is reopened
	// after it ran out of attempts. Each reopen gives the head a fresh attempt
	// budget, so without a bound a head whose plan keeps failing is re-planned
	// on every scan that reaches it. Once a recovery reopened this many times
	// runs out of attempts again, the driver dead-letters it, which covers the
	// head, provided a failing check tells the author what to do instead.
	// Counting the first recovery, a head gets one more recovery than this
	// bound. Each one spends the retry backoff of a full attempt budget and the
	// next starts on a later scan, so at the default reconcile interval the
	// recoveries span several hours: long enough to outlast a GitHub outage,
	// well short of the reconcile lookback. A new push mints a new head and a
	// new recovery delivery, with a fresh budget. The merge gate's catch-up
	// delivery shares the recovery GUID form and is reopened once per retry
	// of its request, so storage.MaxMergeGateAttempts must stay below this
	// bound or the bound would end a catch-up the merge gate still needs.
	//
	// Documented in docs/webhook-recovery.md (Recovery budget); update it in the same change.
	maxSynthesizedRecoveryReopens = 8

	// quotaReserveRetryFloor is the soonest a delivery the GitHub quota
	// reserve refused is retried. It applies when the reported reset has
	// already passed, so the retry waits a moment instead of firing at once.
	quotaReserveRetryFloor = 10 * time.Second

	// unchargedRefusalWindow is how long after a delivery is received
	// the quota reserve's refusals, and GitHub's primary rate limit, cost it
	// no attempt. Within the window a refused delivery waits for the quota to
	// reset and keeps its retry budget. After it, the delivery still waits for
	// the reset but each refusal spends an attempt, so a delivery that is
	// refused at every reset goes terminal once its attempts run out instead
	// of being rescheduled forever. A PR comment command this release does not
	// drive is rescheduled without spending an attempt for the same window,
	// so a rolling deploy has time to bring up a pod that drives it, and a
	// release that never arrives still ends the delivery. A PR close cleanup
	// that cannot read the live PR because GitHub is unavailable, or because
	// GitHub answered 404 for the PR, waits without spending an attempt for
	// the same window.
	//
	// Documented in docs/webhook-recovery.md (Retries and the dead letter); update it in the same change.
	unchargedRefusalWindow = 3 * time.Hour

	// primaryRateLimitRetryJitter is the most a delivery that waited out a
	// primary rate limit adds to the reset time before it retries. Every
	// delivery the limit refused for an installation waits for the same reset,
	// so the extra spreads them out, and it keeps a retry from landing on a
	// reset that GitHub's clock has not reached yet.
	primaryRateLimitRetryJitter = 30 * time.Second

	// quotaReserveRetryJitter is the most a delivery the GitHub quota reserve
	// refused adds to the reset time before it retries. Every delivery the
	// reserve refused for an installation waits for the same reset, so without
	// the extra they would all replay their reads in the same second and drain
	// the fresh quota down to the reserve again.
	quotaReserveRetryJitter = time.Minute
)

// durableWebhookRetryDelay returns how long to wait before retrying a delivery
// that has just failed its attempt-th claim (attempts are 1-based: the first
// failure follows the first claim). The wait doubles with each attempt from
// durableWebhookRetryBaseDelay and is capped at durableWebhookRetryMaxDelay, so
// the retries that remain after a few quick failures reach past a GitHub outage
// instead of all landing inside it. A non-positive attempt is treated as the
// first.
func durableWebhookRetryDelay(attempt int) time.Duration {
	delay := durableWebhookRetryBaseDelay
	for range attempt - 1 {
		delay *= 2
		if delay >= durableWebhookRetryMaxDelay {
			return durableWebhookRetryMaxDelay
		}
	}
	return delay
}

// durableWebhookRetryJitter returns a random duration between zero and limit,
// inclusive.
func durableWebhookRetryJitter(limit time.Duration) time.Duration {
	if limit <= 0 {
		return 0
	}
	return rand.N(limit + 1)
}

// durableWebhookRetryWait returns how long a delivery that has just failed its
// attempt-th claim waits before its retry: durableWebhookRetryDelay plus a
// random extra of up to a quarter of that delay, which jitter picks given
// that quarter as its limit. The extra spreads out deliveries that failed
// together, so they do not all retry at the same moment against a recovering
// GitHub API and the shared installation quota. The wait is never shorter
// than durableWebhookRetryDelay. The cap applies before the extra is added,
// so the longest wait is a quarter more than durableWebhookRetryMaxDelay.
func durableWebhookRetryWait(attempt int, jitter func(limit time.Duration) time.Duration) time.Duration {
	delay := durableWebhookRetryDelay(attempt)
	return delay + jitter(delay/4)
}

// StartDurableWebhookDispatch starts the durable webhook driver pool. The pool
// is opt-in so direct handler tests and embedders keep the legacy request-path
// behavior unless they explicitly enable durable dispatch.
func (h *Handler) StartDurableWebhookDispatch(ctx context.Context) {
	if !h.durableWebhookDispatch {
		h.logger.Debug("durable webhook dispatch disabled")
		return
	}
	store := h.webhookEventStore()
	if store == nil {
		// Only the driver pool is skipped here — durable dispatch stays enabled,
		// so the ingest path still routes deliveries through the durable branch
		// and rejects them with 500 until storage recovers. This is not a
		// fallback to in-process handling.
		h.logger.Warn("durable webhook driver pool not started: webhook event storage is unavailable; incoming deliveries will be rejected with 500 until storage recovers")
		return
	}

	h.durableWebhookMu.Lock()
	if h.durableWebhookStop != nil {
		h.durableWebhookMu.Unlock()
		h.logger.Info("durable webhook dispatch already running")
		return
	}

	driverCount := h.durableWebhookDriverCount
	if driverCount <= 0 {
		driverCount = api.DefaultDrivers
	}
	stop := make(chan struct{})
	wake := make(chan struct{}, driverCount)
	driverCtx, cancel := context.WithCancel(ctx)
	h.durableWebhookStop = stop
	h.durableWebhookCancel = cancel
	h.durableWebhookWake = wake
	// Register every driver (and the reconciler) on the WaitGroup while the mutex
	// is still held. Adding to the WaitGroup concurrently with a
	// StopDurableWebhookDispatch Wait is the documented reuse misuse; holding the
	// lock across the spawn keeps Start and Stop from racing.
	for i := range driverCount {
		driverID := i
		h.durableWebhookWg.Go(func() {
			h.durableWebhookDriver(driverCtx, driverID, stop, wake)
		})
	}
	if h.webhookReconciler {
		h.startWebhookReconciler(driverCtx, stop)
	}
	h.durableWebhookMu.Unlock()

	h.logger.Info("durable webhook dispatch started", "drivers", driverCount, "interval", h.durableWebhookPollInterval)
}

// durableWebhookDrainTimeout bounds how long StopDurableWebhookDispatch waits
// for the cancelled deliveries to finish their current drive. A delivery that
// is between HTTP calls returns as soon as its context ends; the bound is for
// one that does not return at all.
//
// A delivery abandoned here is not lost. Its inbox row stays claimed until the
// claim goes stale, at which point the next process to run the pool picks it up
// and delivers it — so the cost of stopping the wait is a delivery that arrives
// late, against the cost of a process that cannot exit.
const durableWebhookDrainTimeout = 10 * time.Second

// StopDurableWebhookDispatch stops the durable webhook driver pool and waits up
// to durableWebhookDrainTimeout for in-flight claimed deliveries to finish
// their current drive.
func (h *Handler) StopDurableWebhookDispatch() {
	h.durableWebhookMu.Lock()
	if h.durableWebhookStop == nil {
		h.durableWebhookMu.Unlock()
		h.logger.Debug("durable webhook dispatch stop requested but pool is not running")
		return
	}
	stop := h.durableWebhookStop
	cancel := h.durableWebhookCancel
	h.durableWebhookStop = nil
	h.durableWebhookCancel = nil
	h.durableWebhookWake = nil
	h.durableWebhookMu.Unlock()

	close(stop)
	if cancel != nil {
		cancel()
	}
	if !drain.Wait(&h.durableWebhookWg, durableWebhookDrainTimeout) {
		abandoned := h.durableWebhookClaimsSnapshot()
		h.logger.Error("durable webhook deliveries did not return within the shutdown drain; their inbox rows stay claimed until the claim goes stale and the next process to run the pool redelivers them",
			"drain_timeout", durableWebhookDrainTimeout,
			"abandoned_deliveries", len(abandoned))
		for _, attrs := range abandoned {
			h.logger.Error("abandoned a claimed webhook delivery whose driver did not return", attrs...)
		}
		return
	}
	h.logger.Info("durable webhook dispatch stopped")
}

func (h *Handler) wakeDurableWebhookDispatch() {
	h.durableWebhookMu.Lock()
	wake := h.durableWebhookWake
	h.durableWebhookMu.Unlock()
	if wake == nil {
		// The pool isn't running (never started, or stopped): drivers reclaim on
		// the poll ticker, so a missed wake only delays pickup, it doesn't drop
		// the durable row.
		h.logger.Debug("durable webhook wake skipped because the driver pool is not running")
		return
	}
	select {
	case wake <- struct{}{}:
	default:
	}
}

func (h *Handler) durableWebhookDriver(ctx context.Context, driverID int, stop <-chan struct{}, wake <-chan struct{}) {
	// The lease owner is stable for the driver's lifetime; compute it once rather
	// than re-deriving hostname/pid on every claim.
	owner := durableWebhookLeaseOwner(driverID)
	ticker := time.NewTicker(h.durableWebhookPollInterval)
	defer ticker.Stop()

	h.logger.Debug("durable webhook driver started", "driver", driverID, "lease_owner", owner)
	h.drainDurableWebhooks(ctx, driverID, owner)

	for {
		select {
		case <-stop:
			h.logger.Debug("durable webhook driver stopping", "driver", driverID)
			return
		case <-ctx.Done():
			h.logger.Debug("durable webhook driver context cancelled", "driver", driverID)
			return
		case <-wake:
			h.logger.Debug("durable webhook driver woke for queued delivery", "driver", driverID)
			h.drainDurableWebhooks(ctx, driverID, owner)
		case <-ticker.C:
			h.drainDurableWebhooks(ctx, driverID, owner)
		}
	}
}

// drainDurableWebhooks claims and drives deliveries until none remain claimable,
// so a backlog is worked down within a single wake/tick instead of one delivery
// per signal. It stops on the first empty claim or claim error — a storage error
// must not spin a tight loop — and on context cancellation.
func (h *Handler) drainDurableWebhooks(ctx context.Context, driverID int, owner string) {
	for {
		if ctx.Err() != nil {
			return
		}
		if !h.driveNextDurableWebhook(ctx, driverID, owner) {
			return
		}
	}
}

// driveNextDurableWebhook claims and drives at most one delivery. It reports
// whether a delivery was claimed, so the drain loop knows whether to continue.
func (h *Handler) driveNextDurableWebhook(ctx context.Context, driverID int, owner string) (claimed bool) {
	store := h.webhookEventStore()
	if store == nil {
		h.logger.Warn("durable webhook driver cannot claim because webhook event storage is unavailable", "driver", driverID)
		return false
	}
	event, err := store.FindNext(ctx, owner, h.durableWebhookLeaseDuration)
	if err != nil {
		h.logger.Error("durable webhook driver failed to claim delivery", "driver", driverID, "lease_owner", owner, "error", err)
		return false
	}
	if event == nil {
		h.logger.Debug("durable webhook driver found no delivery to claim", "driver", driverID)
		return false
	}

	h.logger.Info("durable webhook driver claimed delivery",
		"driver", driverID,
		"lease_owner", owner,
		"provider", event.Provider,
		"delivery_id", event.DeliveryID,
		"event", event.Event,
		"action", event.Action,
		"repo", event.Repository,
		"pr", event.PullRequest,
		"head_sha", event.HeadSHA,
		"attempts", event.Attempts)

	release := h.registerDurableWebhookClaim(driverID, event)
	defer release()

	h.driveClaimedDurableWebhook(ctx, driverID, store, event)
	return true
}

// registerDurableWebhookClaim records a delivery this process is driving, and
// returns the function that drops it when the drive returns. What is left in
// the map when the shutdown drain expires is exactly the set of inbox rows this
// process walked away from still claimed.
func (h *Handler) registerDurableWebhookClaim(driverID int, event *storage.WebhookEvent) (release func()) {
	key := event.Provider + "/" + event.DeliveryID
	attrs := []any{
		"driver", driverID,
		"provider", event.Provider,
		"delivery_id", event.DeliveryID,
		"event", event.Event,
		"action", event.Action,
		"repo", event.Repository,
		"pr", event.PullRequest,
		"head_sha", event.HeadSHA,
		"attempts", event.Attempts,
	}

	h.durableWebhookClaimMu.Lock()
	if h.durableWebhookClaims == nil {
		h.durableWebhookClaims = make(map[string][]any)
	}
	h.durableWebhookClaims[key] = attrs
	h.durableWebhookClaimMu.Unlock()

	return func() {
		h.durableWebhookClaimMu.Lock()
		delete(h.durableWebhookClaims, key)
		h.durableWebhookClaimMu.Unlock()
	}
}

// durableWebhookClaimsSnapshot returns the log attributes of every delivery
// this process is currently driving.
func (h *Handler) durableWebhookClaimsSnapshot() [][]any {
	h.durableWebhookClaimMu.Lock()
	defer h.durableWebhookClaimMu.Unlock()

	snapshot := make([][]any, 0, len(h.durableWebhookClaims))
	for _, attrs := range h.durableWebhookClaims {
		snapshot = append(snapshot, attrs)
	}
	return snapshot
}

// driveClaimedDurableWebhook runs the process → heartbeat → finish lifecycle for
// a freshly claimed delivery. It records the started status when the claim
// begins and exactly one dispatch outcome when the claim ends, so the two
// sides ledger against each other: a started claim with no recorded outcome
// means the driver died mid-claim.
func (h *Handler) driveClaimedDurableWebhook(ctx context.Context, driverID int, store storage.WebhookEventStore, event *storage.WebhookEvent) {
	claimedAt := time.Now()
	appName := h.metricAppForRepo(event.Repository)
	// A closed pull request is queued before the repository allowlist check,
	// and a repository can leave the config while its rows wait, so the row's
	// repository may be one this deployment no longer manages.
	metricRepo := h.metricRepo(event.Repository)
	metrics.RecordWebhookEvent(ctx, appName, event.Event, event.Action, metricRepo, "durable_dispatch_started")
	if event.Attempts == 1 {
		// Only the first claim measures inbox wait: started_at pins to the
		// first claim, and a retry claim's wait is the retry window, not
		// backlog latency. A shutdown-released claim refunds its attempt —
		// the refund means no genuine attempt happened — so the reclaim is
		// the effective first attempt and records lag again. A first claim
		// the quota reserve refused is refunded too, so its retry records lag
		// again, measured from the reset it waited for. Lag is measured
		// from when the row became eligible for dispatch (ClaimableSince):
		// a row created with a not-before time waits out its grace period by
		// design, and counting that deferral as lag would saturate the
		// histogram's upper percentiles and mask real backlog regressions.
		lagSince := event.ClaimableSince
		if lagSince.IsZero() {
			// A store that does not derive ClaimableSince falls back to
			// receipt — the pre-deferral behavior, never a bogus epoch lag.
			lagSince = event.ReceivedAt
		}
		metrics.RecordWebhookInboxDispatchLag(ctx, appName, event.Event, metricRepo, time.Since(lagSince))
	}

	if event.Event == "pull_request" && isAutoPlannablePullRequestAction(event.Action) {
		if h.supersedeCoveredAutoPlan(ctx, driverID, store, event, appName, claimedAt) {
			return
		}
	}

	runCtx, cancelRun := context.WithCancel(ctx)
	// Whether a quota reserve refusal is retried without spending an attempt
	// is decided once, at the claim. The check's wording and the driver's
	// disposition of a refusal both read this value, so a run that outlasts
	// the uncharged window still does what the check told the author.
	refusalUncharged := refusalIsUncharged(event, claimedAt)
	if quotaReserveRefusalIsRetried(event, refusalUncharged) {
		runCtx = withDurableRetryAtQuotaReset(runCtx)
	}
	stopHeartbeat := h.startDurableWebhookHeartbeat(runCtx, driverID, event, cancelRun)
	process := h.processDurableWebhookEvent
	if h.durableWebhookProcessOverride != nil {
		process = h.durableWebhookProcessOverride
	}
	retry, processErr := h.safeProcessDurableWebhookEvent(runCtx, event, process)
	heartbeatErr := stopHeartbeat()
	cancelRun()

	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	recordOutcome := func(outcome string) {
		metrics.RecordWebhookDispatchDuration(finishCtx, appName, event.Event, event.Repository, outcome, time.Since(claimedAt))
	}
	if processErr != nil {
		if heartbeatErr == nil && ctx.Err() != nil {
			// The driver context is cancelled, so the pool is shutting down and
			// this run was interrupted mid-flight — not lease loss, since the
			// heartbeat still held. Key the refund off the context cancellation
			// rather than unwrapping processErr: a client that stringifies the
			// cancellation drops the context.Canceled sentinel, which would
			// misroute the interrupted claim into a burned attempt via
			// MarkFailed. The claim consumed an attempt when FindNext
			// incremented the counter, but no genuine attempt completed — refund
			// it, or deploy-churn restarts that each claim-and-cancel the same
			// delivery would terminally fail it without a single real attempt.
			if err := store.Release(finishCtx, event.ID, event.LeaseToken); err != nil {
				if errors.Is(err, storage.ErrWebhookEventLeaseLost) || errors.Is(err, storage.ErrWebhookEventNotFound) {
					recordOutcome("lease_lost")
					h.logger.Warn("durable webhook driver lost the delivery lease before releasing the claim on shutdown; another driver owns the delivery or the row is gone",
						"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
						"repo", event.Repository, "pr", event.PullRequest)
					return
				}
				recordOutcome("finish_error")
				h.logger.Warn("durable webhook driver could not release delivery claim on shutdown; lease expiry will hand it to another driver",
					"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
					"repo", event.Repository, "pr", event.PullRequest, "error", err)
				return
			}
			recordOutcome("released")
			h.logger.Info("durable webhook driver released delivery claim on shutdown",
				"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
				"repo", event.Repository, "pr", event.PullRequest)
			return
		}
		if errors.Is(processErr, errAutoPlanHeadMoved) {
			h.supersedeHeadMovedDelivery(finishCtx, driverID, store, event, appName, recordOutcome)
			return
		}
		var markErr error
		var outcome string
		var failureReason metrics.WebhookFailureReason
		var notifyTerminalCommand bool
		now := time.Now()
		var retryAt time.Time
		var refusal *ghclient.QuotaReservedError
		refusedByQuotaReserve := retry && errors.As(processErr, &refusal)
		var rateLimitResetAt time.Time
		rateLimited := false
		if retry && !refusedByQuotaReserve {
			rateLimitResetAt, rateLimited = ghclient.PrimaryRateLimitResetAt(processErr)
		}
		resetWaitedOut := rateLimited && primaryRateLimitResetWaitedOut(event, rateLimitResetAt, now)
		jitter := durableWebhookRetryJitter
		if h.durableWebhookRetryJitterOverride != nil {
			jitter = h.durableWebhookRetryJitterOverride
		}
		switch {
		case !retry:
			failureReason = durableFailureReason(processErr)
			// The processor proved this delivery can never succeed for its head
			// (a deterministic failure such as GitHub's per-PR file-listing cap
			// or an undecodable row), so it dead-letters immediately: the
			// permanently failed row counts as head coverage, which stops the
			// reconciler from synthesizing a recovery delivery that would replay
			// the same failure every pass. The operator lever after fixing the
			// underlying cause depends on the delivery's origin: GitHub
			// Redeliver re-runs an organic delivery, but a reconciler-
			// synthesized delivery has no GitHub delivery to redeliver — its
			// head moves forward only through a fresh delivery, from a new
			// head push or a re-run of the failing SchemaBot check.
			markErr = store.MarkFailedPermanent(finishCtx, event.ID, event.LeaseToken, processErr.Error())
			outcome = "failed_permanent"
		case refusedByQuotaReserve && refusalUncharged:
			// Every retry before the reset would be refused the same way, so
			// the delivery waits for the reset, and the wait costs no attempt.
			retryAt = quotaReserveRetryAt(refusal.ResetAt, now, jitter)
			markErr = store.MarkFailedUncharged(finishCtx, event.ID, event.LeaseToken, processErr.Error(), retryAt)
			outcome = "quota_reserve_deferred"
		case rateLimited && refusalIsUncharged(event, now):
			// GitHub refuses every request of the exhausted resource until its
			// reset, so a retry sooner would be refused the same way. The
			// delivery waits for the reset and the wait costs no attempt.
			retryAt = h.primaryRateLimitRetryAt(rateLimitResetAt, now, resetWaitedOut)
			markErr = store.MarkFailedUncharged(finishCtx, event.ID, event.LeaseToken, processErr.Error(), retryAt)
			outcome = "rate_limit_deferred"
		case commandNotDrivenIsDeferred(retry, processErr, event, now):
			// A newer release queued a command this one does not drive. The
			// delivery goes back to the inbox for a pod that drives it, and
			// the wait costs no attempt, so that pod gets the full budget.
			retryAt = now.Add(durableWebhookRetryWait(1, jitter))
			markErr = store.MarkFailedUncharged(finishCtx, event.ID, event.LeaseToken, processErr.Error(), retryAt)
			outcome = "command_not_driven_deferred"
		case closeCleanupWaitsForGitHub(retry, processErr, event, now):
			// Close cleanup could not read the live PR, so it released
			// nothing. Spending attempts on a GitHub outage would dead-letter
			// the delivery with the PR's lock still held, so the wait costs
			// no attempt and backs off with the delivery's age.
			retryAt = githubOutageRetryAt(event, now, jitter)
			markErr = store.MarkFailedUncharged(finishCtx, event.ID, event.LeaseToken, processErr.Error(), retryAt)
			outcome = "github_unavailable_deferred"
		case closeCleanupWaitsForNotFound(retry, processErr, event, now):
			// GitHub answered 404 for the PR, so close cleanup released
			// nothing. A 404 can pass, such as a permission fault on a
			// private repository, so the wait costs no attempt and backs off
			// with the delivery's age, as for an outage.
			retryAt = githubOutageRetryAt(event, now, jitter)
			markErr = store.MarkFailedUncharged(finishCtx, event.ID, event.LeaseToken, processErr.Error(), retryAt)
			outcome = "pr_not_found_deferred"
		case event.Attempts < maxDurableWebhookAttempts:
			// event.Attempts already counts this claim, so the first failure
			// waits the base delay and each later one waits twice as long,
			// plus a random spread.
			retryAt = now.Add(durableWebhookRetryWait(event.Attempts, jitter))
			if refusedByQuotaReserve {
				// Past the uncharged window the delivery still waits for the
				// reset, but the refusal spends an attempt (see
				// unchargedRefusalWindow).
				retryAt = quotaReserveRetryAt(refusal.ResetAt, now, jitter)
			} else if rateLimited {
				// Past the uncharged window the delivery still waits for the
				// reset, but the rate limit spends an attempt (see
				// unchargedRefusalWindow).
				retryAt = h.primaryRateLimitRetryAt(rateLimitResetAt, now, resetWaitedOut)
			}
			markErr = store.MarkFailed(finishCtx, event.ID, event.LeaseToken, processErr.Error(), &retryAt)
			outcome = "retrying"
		case recoveryBudgetSpent(event) && h.headShowsFailingCheck(finishCtx, event, "driver", driverID):
			// The head failed to plan on every recovery its budget allows.
			// Dead-lettering covers the head, so the reconciler and check_suite
			// recoveries stop re-planning it, and the blocking check already on
			// the head keeps the merge blocked and says what failed. A re-run
			// of the check plans the head again, and a push brings a new head
			// with a fresh budget.
			failureReason = metrics.WebhookFailureRecoveryExhausted
			markErr = store.MarkFailedPermanent(finishCtx, event.ID, event.LeaseToken, processErr.Error())
			outcome = "failed_permanent"
		default:
			h.logger.Error("durable webhook delivery exhausted its retry budget and is now terminal",
				"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
				"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
				"attempts", event.Attempts, "error", processErr)
			if isPRCloseDelivery(event) {
				// Nothing runs the close cleanup again, so the operator has to.
				h.logger.Error("PR close cleanup gave up: the PR's locks and plan check state stay held until an operator releases them with schemabot unlock",
					"delivery_id", event.DeliveryID, "repo", event.Repository, "pr", event.PullRequest,
					"attempts", event.Attempts, "error", processErr)
			}
			markErr = store.MarkFailed(finishCtx, event.ID, event.LeaseToken, processErr.Error(), nil)
			outcome = "failed"
			notifyTerminalCommand = true
		}
		if markErr != nil {
			failureAttrs := []any{
				"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
				"repo", event.Repository, "pr", event.PullRequest,
				"error", markErr, "process_error", processErr,
			}
			if failureReason != "" {
				failureAttrs = append(failureAttrs, "failure_reason", string(failureReason))
			}
			if errors.Is(markErr, storage.ErrWebhookEventLeaseLost) || errors.Is(markErr, storage.ErrWebhookEventNotFound) {
				recordOutcome("lease_lost")
				h.logger.Warn("durable webhook driver lost the delivery lease before recording failure; another driver owns the delivery or the row is gone", failureAttrs...)
				return
			}
			recordOutcome("finish_error")
			h.logger.Error("durable webhook driver failed to record delivery failure", failureAttrs...)
			return
		}
		recordOutcome(outcome)
		if outcome == "failed_permanent" {
			metrics.RecordWebhookPermanentFailure(finishCtx, appName, event.Event, event.Action, metricRepo, failureReason)
			origin := "organic"
			if strings.HasPrefix(event.DeliveryID, storage.SynthesizedWebhookDeliveryIDPrefix) {
				origin = "synthesized"
			}
			deadLetterAttrs := []any{
				"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
				"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
				"attempts", event.Attempts, "failure_reason", string(failureReason), "origin", origin, "error", processErr,
			}
			switch failureReason {
			case metrics.WebhookFailurePRFileCap:
				// The PR itself is the cause. A redelivery replays the same
				// truncated file list, so the fix is a smaller PR, not an
				// operator retry.
				h.logger.Warn("durable webhook delivery is dead-lettered because the pull request changes more files than GitHub lists; reduce the PR so SchemaBot can read its full diff",
					deadLetterAttrs...)
			case metrics.WebhookFailureInvalidConfig:
				// The PR's own schemabot.yaml is the cause. A redelivery reads
				// the same file at the same commit, so the fix is a push that
				// corrects it, not an operator retry.
				h.logger.Warn("durable webhook delivery is dead-lettered because a schemabot.yaml at the pull request's head is not valid; the author fixes the file and pushes a commit",
					append(deadLetterAttrs, "head_sha", event.HeadSHA)...)
			case metrics.WebhookFailureRecoveryExhausted:
				// The cause was never proven permanent, so it is worth an
				// operator's look.
				h.logger.Error("durable webhook recovery delivery is dead-lettered because its head failed to plan on every recovery its budget allows; SchemaBot stops re-planning this head until the SchemaBot check is re-run or a commit is pushed, and the head's blocking check keeps the merge blocked",
					append(deadLetterAttrs, "head_sha", event.HeadSHA, "reopens", event.Reopens)...)
			default:
				h.logger.Error("durable webhook delivery failed permanently and is dead-lettered; re-run it with GitHub Redeliver for an organic delivery, or a new head push / SchemaBot check re-run for a synthesized one",
					deadLetterAttrs...)
			}
		} else {
			metrics.RecordWebhookEvent(finishCtx, appName, event.Event, event.Action, metricRepo, "durable_dispatch_"+outcome)
		}
		if notifyTerminalCommand {
			h.withdrawEndedRollbackPin(finishCtx, store, event)
			h.postDurableCommandTerminalComment(event, processErr)
		}
		if refusedByQuotaReserve {
			h.logQuotaReserveRetry(driverID, event, refusal, retryAt, outcome)
		}
		// A retry time means the refused delivery waits for the reset, charged
		// or not; a refusal that ended the delivery already got its terminal
		// answer above.
		if refusedByQuotaReserve && !retryAt.IsZero() {
			h.postDurableCommandQuotaWaitNote(finishCtx, driverID, store, event, refusal)
		}
		if rateLimited {
			h.logPrimaryRateLimitRetry(driverID, event, rateLimitResetAt, retryAt, outcome)
		}
		if resetWaitedOut {
			h.logPrimaryRateLimitClockSkew(driverID, event, rateLimitResetAt, now, retryAt, outcome)
		}
		// An uncharged deferral gave back the attempt its claim consumed, so
		// log the count the row now holds, as logQuotaReserveRetry does.
		attempts := event.Attempts
		if outcome == "quota_reserve_deferred" || outcome == "rate_limit_deferred" || outcome == "command_not_driven_deferred" || outcome == "github_unavailable_deferred" || outcome == "pr_not_found_deferred" {
			attempts--
		}
		recordedAttrs := []any{
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
			"head_sha", event.HeadSHA, "attempts", attempts,
			"disposition", outcome, "error", processErr,
		}
		if !retryAt.IsZero() {
			recordedAttrs = append(recordedAttrs, "retry_at", retryAt.UTC().Format(time.RFC3339))
		}
		if outcome == "command_not_driven_deferred" {
			// Expected on every claim by an older pod during a rolling
			// deploy, so it is not a warning.
			h.logger.Info("durable webhook driver recorded delivery failure", recordedAttrs...)
			return
		}
		h.logger.Warn("durable webhook driver recorded delivery failure", recordedAttrs...)
		return
	}
	if heartbeatErr != nil {
		// Processing reported success but the lease heartbeat failed, so
		// ownership is uncertain: the row may already be re-claimed, or the
		// heartbeat cancellation may have interrupted the work mid-flight. Do
		// not mark it completed — leave the row processing so lease expiry
		// hands it to another driver. Re-processing an already-planned delivery
		// re-runs auto-plan on the same head SHA, which is safe.
		recordOutcome("lease_lost")
		h.logger.Warn("durable webhook driver skipped completion because the delivery lease heartbeat failed; leaving delivery for reclaim",
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"repo", event.Repository, "pr", event.PullRequest, "error", heartbeatErr)
		return
	}
	if err := store.MarkCompleted(finishCtx, event.ID, event.LeaseToken); err != nil {
		if errors.Is(err, storage.ErrWebhookEventLeaseLost) || errors.Is(err, storage.ErrWebhookEventNotFound) {
			recordOutcome("lease_lost")
			h.logger.Warn("durable webhook driver lost the delivery lease before recording completion; another driver owns the delivery or the row is gone",
				"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
				"repo", event.Repository, "pr", event.PullRequest)
			return
		}
		recordOutcome("finish_error")
		h.logger.Error("durable webhook driver failed to mark delivery completed",
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"repo", event.Repository, "pr", event.PullRequest, "error", err)
		return
	}
	recordOutcome("completed")
	metrics.RecordWebhookEvent(finishCtx, appName, event.Event, event.Action, metricRepo, "durable_dispatch_completed")
	h.logger.Info("durable webhook driver completed delivery",
		"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
		"action", event.Action, "repo", event.Repository, "pr", event.PullRequest)
}

// supersedeHeadMovedDelivery finishes an auto-plan delivery whose processing
// found the PR's head had already moved past the delivery's head. The row ends
// superseded rather than completed: a completed auto-plan row counts as
// coverage for its head, and the retention purge reads a newer completed row
// as proof that an older one is no longer needed. A delivery that arrived out
// of order for an old head must not become that proof for the PR's real head.
func (h *Handler) supersedeHeadMovedDelivery(ctx context.Context, driverID int, store storage.WebhookEventStore, event *storage.WebhookEvent, appName string, recordOutcome func(string)) {
	if err := store.MarkSuperseded(ctx, event.ID, event.LeaseToken); err != nil {
		if errors.Is(err, storage.ErrWebhookEventLeaseLost) || errors.Is(err, storage.ErrWebhookEventNotFound) {
			recordOutcome("lease_lost")
			h.logger.Warn("durable webhook driver lost the delivery lease before marking it superseded; another driver owns the delivery or the row is gone",
				"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
				"repo", event.Repository, "pr", event.PullRequest)
			return
		}
		recordOutcome("finish_error")
		h.logger.Error("durable webhook driver failed to mark delivery superseded; lease expiry will hand it to another driver",
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"repo", event.Repository, "pr", event.PullRequest, "head_sha", event.HeadSHA, "error", err)
		return
	}
	recordOutcome("superseded")
	metrics.RecordWebhookEvent(ctx, appName, event.Event, event.Action, event.Repository, "durable_dispatch_superseded")
	h.logger.Info("durable webhook driver superseded auto-plan delivery because the pull request's head moved past it; the push that moved the head plans the new head",
		"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
		"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
		"head_sha", event.HeadSHA)
}

// supersedeCoveredAutoPlan coalesces a freshly claimed auto-plannable
// pull_request delivery against newer deliveries for the same PR: when a
// covering successor exists (one that will plan the PR again or close it)
// and GitHub confirms the claimed head is no longer the PR's current head,
// the claimed delivery is marked superseded instead of planning a stale head.
// It reports whether the claim was finished here — superseded, or ownership
// lost while superseding — so the caller skips processing. A storage or
// GitHub error keeps the claim alive: coalescing is an optimization, and
// re-planning a possibly-stale head is idempotent, so the delivery processes
// normally rather than failing on a coalescing check error.
func (h *Handler) supersedeCoveredAutoPlan(ctx context.Context, driverID int, store storage.WebhookEventStore, event *storage.WebhookEvent, appName string, claimedAt time.Time) bool {
	covered, err := store.HasCoveringSuccessor(ctx, event)
	if err != nil {
		h.logger.Warn("durable webhook driver could not check the delivery for a covering successor; processing it normally",
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"action", event.Action, "repo", event.Repository, "pr", event.PullRequest, "error", err)
		return false
	}
	if !covered {
		return false
	}
	if !h.claimedAutoPlanHeadConfirmedStale(ctx, driverID, event) {
		return false
	}
	superseded, err := store.SupersedeIfCovered(ctx, event)
	if err != nil {
		if errors.Is(err, storage.ErrWebhookEventLeaseLost) || errors.Is(err, storage.ErrWebhookEventNotFound) {
			metrics.RecordWebhookDispatchDuration(ctx, appName, event.Event, event.Repository, "lease_lost", time.Since(claimedAt))
			h.logger.Warn("durable webhook driver lost the delivery lease while checking for a covering successor; another driver owns the delivery or the row is gone",
				"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
				"repo", event.Repository, "pr", event.PullRequest)
			return true
		}
		h.logger.Warn("durable webhook driver could not check the delivery for a covering successor; processing it normally",
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"action", event.Action, "repo", event.Repository, "pr", event.PullRequest, "error", err)
		return false
	}
	if !superseded {
		return false
	}
	metrics.RecordWebhookDispatchDuration(ctx, appName, event.Event, event.Repository, "superseded", time.Since(claimedAt))
	metrics.RecordWebhookEvent(ctx, appName, event.Event, event.Action, h.metricRepo(event.Repository), "durable_dispatch_superseded")
	h.logger.Info("durable webhook driver superseded stale auto-plan delivery; a newer delivery for the same pull request covers it",
		"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
		"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
		"head_sha", event.HeadSHA)
	return true
}

// claimedAutoPlanHeadConfirmedStale reports whether GitHub confirms the
// claimed delivery's head is no longer worth planning: the PR is closed, or
// its current head has moved past the claimed one. A covering successor's
// newer received_at proves only arrival recency, not push order — GitHub does
// not guarantee delivery order, and an operator Redeliver refreshes
// received_at on an old-head row — so without this confirmation a
// stale-arriving delivery could supersede the delivery that carries the PR's
// real current head, and in configurations without reconciler synthesis
// nothing would ever plan that head again. The live PR is the authority.
// Every uncertain outcome — missing head SHA, unresolvable installation, a
// GitHub failure — answers false so the delivery processes normally:
// re-planning a possibly-stale head is idempotent, discarding the current
// head's plan is not always recoverable.
func (h *Handler) claimedAutoPlanHeadConfirmedStale(ctx context.Context, driverID int, event *storage.WebhookEvent) bool {
	if event.HeadSHA == "" {
		h.logger.Warn("durable webhook driver cannot verify head currency for a claimed delivery without a head SHA; processing it normally",
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"action", event.Action, "repo", event.Repository, "pr", event.PullRequest)
		return false
	}
	installationID, err := durableInstallationID(event)
	if err != nil {
		h.logger.Warn("durable webhook driver could not resolve the installation to verify head currency; processing the delivery normally",
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"action", event.Action, "repo", event.Repository, "pr", event.PullRequest, "error", err)
		return false
	}
	client, err := h.clientForRepo(event.Repository, installationID)
	if err != nil {
		h.logger.Warn("durable webhook driver could not create a GitHub client to verify head currency; processing the delivery normally",
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
			"installation_id", installationID, "error", err)
		return false
	}
	fetchCtx, cancel := context.WithTimeout(ctx, durableSupersedeHeadCheckTimeout)
	defer cancel()
	// FetchPullRequestNoCache: a cached PR snapshot could predate the push
	// that made the claimed head stale — or, worse, postdate the claimed
	// delivery while the claimed head is still current — so only a live
	// fetch can authorize discarding the claim.
	prInfo, err := client.FetchPullRequestNoCache(fetchCtx, event.Repository, event.PullRequest)
	if err != nil {
		h.logger.Warn("durable webhook driver could not fetch the live pull request to verify head currency; processing the delivery normally",
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
			"head_sha", event.HeadSHA, "error", err)
		return false
	}
	if !prInfo.IsClosed() && prInfo.HeadSHA == event.HeadSHA {
		h.logger.Info("durable webhook driver kept a claimed delivery that carries the pull request's current head; a newer-arriving delivery cannot cover it",
			"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
			"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
			"head_sha", event.HeadSHA)
		return false
	}
	h.logger.Info("durable webhook driver confirmed against the live pull request that a claimed delivery's head is no longer current; superseding the delivery",
		"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
		"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
		"head_sha", event.HeadSHA, "live_head_sha", prInfo.HeadSHA, "pr_closed", prInfo.IsClosed())
	return true
}

// postDurableCommandTerminalComment gives an acknowledged command one final
// user-visible answer after its retry budget is exhausted. Notification is
// best-effort: failure is logged by the parsing or comment-posting path and
// never changes the inbox row's terminal disposition.
func (h *Handler) postDurableCommandTerminalComment(event *storage.WebhookEvent, processErr error) {
	if event.Event != "issue_comment" {
		h.logger.Debug("durable webhook driver skipped the terminal command comment because the exhausted delivery is not a command",
			"delivery_id", event.DeliveryID, "event", event.Event, "action", event.Action,
			"repo", event.Repository, "pr", event.PullRequest)
		return
	}
	if errors.Is(processErr, errDurableCommandNotDriven) {
		// This release cannot name a command it does not know, so it posts
		// no answer the commenter could mistake for the command's result.
		h.logger.Error("durable issue_comment delivery ended because no running release drove its command before its attempts ran out; the PR got no answer, so redeliver it from GitHub once a release that drives the command is running",
			"delivery_id", event.DeliveryID, "event", event.Event, "action", event.Action,
			"repo", event.Repository, "pr", event.PullRequest, "received_at", event.ReceivedAt)
		return
	}
	if errors.Is(processErr, errAnswerNotPosted) {
		// The command already reached its answer; GitHub is what refused it on
		// every attempt. A generic failure comment would claim the command
		// failed and would be refused the same way. A redelivery runs the
		// command afresh, so it is only advised when nothing was recorded: a
		// recorded answer, such as an environment-order block, could turn
		// into an apply when the command runs against today's state.
		message := "durable issue_comment delivery ended because GitHub refused the command's answer on every attempt. The PR got no answer, so redeliver it from GitHub once GitHub is reachable"
		if event.CommandAnswer != "" {
			message = "durable issue_comment delivery ended because GitHub refused the command's recorded answer on every attempt. The PR got no answer. A redelivery from GitHub runs the command again against current state instead of posting this answer, and that run can reach a different outcome than this answer, such as starting an apply the answer refused or acting again on a control command it accepted. Post the answer from the delivery's command_answer column instead"
		}
		h.logger.Error(message,
			"delivery_id", event.DeliveryID, "event", event.Event, "action", event.Action,
			"repo", event.Repository, "pr", event.PullRequest, "attempts", event.Attempts, "error", processErr)
		return
	}
	result, repo, pr, installationID, requestedBy, err := durableIssueCommentCommand(event)
	if err != nil {
		h.logger.Warn("durable webhook driver could not prepare terminal command comment",
			"delivery_id", event.DeliveryID, "event", event.Event, "repo", event.Repository,
			"pr", event.PullRequest, "error", err)
		return
	}
	commandName := durableTerminalCommandName(result)
	// A quota reserve refusal's text carries the installation's remaining
	// quota and reserve, which belong in the server log (the retry budget
	// exhaustion is logged with it) and not on the PR. What the author needs
	// is when the reads go out again.
	if refusal, ok := errors.AsType[*ghclient.QuotaReservedError](processErr); ok {
		h.postCommandError(repo, pr, installationID, commandName, result.Environment, requestedBy,
			quotaReservedCommandMessage(refusal.ResetAt))
		return
	}
	// A pull request past GitHub's changed-file cap fails the same way on
	// every attempt, so the answer says to split it instead of advising
	// another run.
	if errors.Is(processErr, ghclient.ErrPRFilesIncomplete) {
		h.postCommandError(repo, pr, installationID, commandName, result.Environment, requestedBy,
			prFileCapCommandMessage)
		return
	}
	// A remote data plane that never answered is named by its deployment and
	// target, which tell an operator which deployment to look at; its
	// transport error is in the server log with the retry budget exhaustion.
	if remoteErr, ok := errors.AsType[*api.RemoteDeploymentUnavailableError](processErr); ok {
		service, healthy := remoteServiceName(remoteErr.Deployment, remoteErr.Target)
		h.postCommandError(repo, pr, installationID, commandName, result.Environment, requestedBy,
			"SchemaBot could not complete this command after retrying, because it could not reach the "+service+". "+
				"Comment the command again once "+healthy+" is healthy. The SchemaBot server logs have the cause.")
		return
	}
	// A rollback-confirm that had nothing to roll back but could not release
	// the lock leaves applies on the database blocked, so the answer names the
	// held lock and how to release it, as the synchronous path does.
	if held, ok := errors.AsType[*rollbackConfirmLockHeldError](processErr); ok {
		h.postComment(repo, pr, installationID,
			templates.RenderRollbackAlreadyRolledBackLockHeld(held.database, held.environment, held.lockOwner, h.deploymentTenant()))
		return
	}
	// A freeze approve whose approver teams could not be read on any attempt
	// gets the answer the synchronous path gives, which names the check that
	// failed, so an operator knows to look at the App's access to the teams.
	if errors.Is(processErr, api.ErrPullRequestApproverUnchecked) {
		h.postComment(repo, pr, installationID, freezeApproverUncheckedComment(requestedBy))
		return
	}
	// The answer is the line SchemaBot shows for the error, never the wrapped
	// chain, whose text can carry transport or storage detail. The retry budget
	// exhaustion is logged with the chain and the delivery's identifiers.
	h.postCommandError(repo, pr, installationID, commandName, result.Environment, requestedBy,
		userFacingError(processErr))
}

// postDurableCommandQuotaWaitNote tells the PR, once per delivery, that a
// command the quota reserve refused waits for the quota reset and runs again
// then. A durable command posts nothing for a retryable failure, so without
// the note the PR shows nothing until the retry, which can be an hour later.
//
// Only a PR comment command gets the note, because only there is someone
// waiting on an answer in the conversation. The other deliveries the driver
// runs (auto-plan, check re-runs, merge queue and push events) answer on Check
// Runs, and the config discovery check already names the reset when the
// reserve refuses its reads.
//
// The note is recorded on the inbox row before it is posted, under the
// claim's lease token, so later deferrals of the same delivery and other pods
// never post it again. A note that does not land is logged and not retried:
// the delivery still waits for the reset either way. The reserve always sends
// comments, so the note itself is not refused by it. The text is built from
// the reset time alone; the refusal's own text, with the installation's
// remaining quota and reserve, stays in the stored error and the server log.
func (h *Handler) postDurableCommandQuotaWaitNote(ctx context.Context, driverID int, store storage.WebhookEventStore, event *storage.WebhookEvent, refusal *ghclient.QuotaReservedError) {
	attrs := []any{
		"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event, "action", event.Action,
		"repo", event.Repository, "pr", event.PullRequest, "installation_id", event.TenantID,
		"reset_time", refusal.ResetAt.UTC().Format(time.RFC3339),
	}
	if event.Event != "issue_comment" {
		h.logger.Debug("durable webhook driver posted no quota wait note because the deferred delivery is not a PR comment command; its Check Run carries the wait", attrs...)
		return
	}
	result, repo, pr, installationID, _, err := durableIssueCommentCommand(event)
	if err != nil {
		h.logger.Warn("durable webhook driver could not prepare the quota wait note, so the PR is not told the command waits for the quota reset; the delivery still retries then",
			append(attrs, "error", err)...)
		return
	}
	recorded, err := store.RecordQuotaWaitNote(ctx, event.ID, event.LeaseToken)
	switch {
	case errors.Is(err, storage.ErrWebhookEventLeaseLost), errors.Is(err, storage.ErrWebhookEventNotFound):
		h.logger.Warn("durable webhook driver posted no quota wait note because it no longer holds the delivery; another driver owns it or the row is gone",
			append(attrs, "error", err)...)
		return
	case err != nil:
		h.logger.Warn("durable webhook driver could not record the quota wait note, so it posts none; the delivery still retries after the quota reset",
			append(attrs, "error", err)...)
		return
	case !recorded:
		h.logger.Debug("durable webhook driver posted no quota wait note because an earlier deferral of this delivery already attempted one; whether that post reached the PR is in that deferral's log", attrs...)
		return
	}
	body := templates.RenderCommandWaitingForQuotaReset(durableTerminalCommandName(result), result.Environment, quotaResetTime(refusal.ResetAt))
	if _, err := h.postCommentReportingID(repo, pr, installationID, body); err != nil {
		if errors.Is(err, ghclient.ErrListenOnlyRepository) {
			h.logger.Info("quota wait note not posted: repository is listen-only", attrs...)
			return
		}
		h.logger.Warn("durable webhook driver could not post the quota wait note and will not post it again for this delivery; the delivery still retries after the quota reset",
			append(attrs, "error", err)...)
		return
	}
	h.logger.Info("durable webhook driver told the PR the command waits for the GitHub quota reset", attrs...)
}

// durableTerminalCommandName names an exhausted command in its terminal
// comment the way the commenter typed it. "freeze" alone is no command: the
// one the driver runs is its approve subcommand, and a heading of "Freeze
// Failed" would read as a freeze that did not take effect.
func durableTerminalCommandName(result CommandResult) string {
	if result.Action == action.Freeze {
		return "freeze approve"
	}
	return result.Action
}

// safeProcessDurableWebhookEvent runs process with panic recovery. The legacy
// request path ran auto-plan under goSafe/recoverPanic; a driver panic here
// would kill the whole process, and — because the row stays processing until
// its lease expires and is then claimable again — every restarted replica
// would reclaim the same poison delivery and crash-loop the fleet. A recovered
// panic is reported as a retryable failure, so the normal attempt cap makes a
// deterministic panic terminal instead.
func (h *Handler) safeProcessDurableWebhookEvent(ctx context.Context, event *storage.WebhookEvent, process func(context.Context, *storage.WebhookEvent) (bool, error)) (retry bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			h.logger.Error("durable webhook driver recovered from panic while processing delivery",
				"delivery_id", event.DeliveryID, "event", event.Event, "action", event.Action,
				"repo", event.Repository, "pr", event.PullRequest,
				"panic", fmt.Sprintf("%v", r), "stack", string(debug.Stack()))
			retry = true
			err = fmt.Errorf("panic processing durable webhook delivery %s: %v", event.DeliveryID, r)
		}
	}()
	return process(ctx, event)
}

// metricAppForRepo resolves the metrics app_name label for repo. Driver work
// runs outside any HTTP request, so the signed-App identity from webhook
// verification is gone; derive the owning App from config the same way
// signature/ownership verification does. Single-App deployments have no
// per-repo App mapping and always report the default App name.
func (h *Handler) metricAppForRepo(repo string) string {
	cfg := h.config()
	if cfg == nil || len(cfg.Apps) == 0 {
		return defaultAppName
	}
	app, err := cfg.ResolveGitHubAppForRepo(repo)
	if err != nil {
		// A multi-App deployment that cannot map the repo to an App still needs a
		// metric label; fall back to the default rather than dropping the metric,
		// but log so a misconfigured mapping does not silently mislabel telemetry.
		h.logger.Warn("could not resolve owning GitHub App for durable webhook metrics; using default app label",
			"repo", repo, "error", err)
		return metricAppName("")
	}
	return app.Name
}

// startDurableWebhookHeartbeat extends the delivery lease on a fixed cadence
// while the event is processed. On a heartbeat failure it cancels the run
// context so in-flight work stops. The returned join function stops the
// heartbeat and reports the heartbeat failure (nil when the lease was held for
// the whole run), so the driver can refuse to complete a delivery it may no
// longer own.
func (h *Handler) startDurableWebhookHeartbeat(ctx context.Context, driverID int, event *storage.WebhookEvent, cancelRun context.CancelFunc) func() error {
	hbCtx, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	var heartbeatErr error // written once before close(done)
	interval := h.durableWebhookLeaseDuration / 3
	if interval <= 0 {
		interval = 10 * time.Second
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				if err := h.webhookEventStore().Heartbeat(hbCtx, event.ID, event.LeaseToken, h.durableWebhookLeaseDuration); err != nil {
					if hbCtx.Err() != nil {
						// The heartbeat was stopped intentionally mid-call; the
						// interrupted call is not a lease failure.
						h.logger.Debug("durable webhook heartbeat interrupted by intentional stop; not a lease failure",
							"driver", driverID, "delivery_id", event.DeliveryID)
						return
					}
					if errors.Is(err, storage.ErrWebhookEventLeaseLost) || errors.Is(err, storage.ErrWebhookEventNotFound) {
						// Lease loss and a deleted row are both terminal for
						// this run: the result has nowhere to land, so stop
						// instead of finishing work that cannot be recorded.
						h.logger.Warn("durable webhook heartbeat lost delivery lease or the delivery row is gone; driver will stop",
							"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
							"repo", event.Repository, "pr", event.PullRequest, "error", err)
						heartbeatErr = err
						cancelRun()
						return
					}
					// A transient store error is not lease loss: the lease is
					// still ours until it expires, so keep working and retry on
					// the next tick. If the blip outlasts the lease and a peer
					// claims the row, the next heartbeat returns
					// ErrWebhookEventLeaseLost and stops the run.
					h.logger.Warn("durable webhook heartbeat failed; will retry",
						"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
						"repo", event.Repository, "pr", event.PullRequest, "error", err)
				}
			}
		}
	}()
	return func() error {
		stop()
		<-done
		return heartbeatErr
	}
}

func (h *Handler) processDurableWebhookEvent(ctx context.Context, event *storage.WebhookEvent) (retry bool, err error) {
	if event.Provider != storage.ProviderGitHub {
		h.logger.Info("durable webhook delivery ignored because provider is unsupported",
			"delivery_id", event.DeliveryID, "provider", event.Provider, "event", event.Event,
			"action", event.Action, "repo", event.Repository, "pr", event.PullRequest)
		return false, nil
	}
	switch event.Event {
	case "pull_request":
		return h.processDurablePullRequest(ctx, event)
	case "check_run":
		return h.processDurableCheckRun(ctx, event)
	case "check_suite":
		return h.processDurableCheckSuite(ctx, event)
	case "merge_group":
		return h.processDurableMergeGroup(ctx, event)
	case "push":
		return h.processDurablePush(ctx, event)
	case "issue_comment":
		return h.processDurableIssueComment(ctx, event)
	default:
		h.logger.Info("durable webhook delivery ignored because event type is unsupported",
			"delivery_id", event.DeliveryID, "event", event.Event, "action", event.Action,
			"repo", event.Repository, "pr", event.PullRequest)
		return false, nil
	}
}

// processDurablePullRequest decodes a claimed pull_request delivery and routes
// it to the processor for its action. It re-validates the action fail-closed —
// rows can arrive via replay or a future producer — so a replayed action can
// never reach the wrong flow.
func (h *Handler) processDurablePullRequest(ctx context.Context, event *storage.WebhookEvent) (retry bool, err error) {
	var payload pullRequestPayload
	if err := decodeDurablePayload(event, &payload); err != nil {
		return false, err
	}

	switch {
	case h.isPRSchemaExceptionEvent(payload):
		return h.processDurablePRSchemaException(ctx, event, payload)
	case isAutoPlannablePullRequest(payload):
		return h.processDurablePullRequestAutoPlan(ctx, event, payload)
	case payload.Action == storage.PullRequestClosedAction:
		return h.processDurablePullRequestClosed(ctx, event, payload)
	default:
		h.logger.Info("durable pull_request delivery ignored because action needs no work",
			"delivery_id", event.DeliveryID, "action", payload.Action,
			"repo", event.Repository, "pr", event.PullRequest)
		return false, nil
	}
}

// processDurablePullRequestClosed runs PR-close cleanup for a claimed closed
// delivery under the delivery lease. runPRCloseCleanup is idempotent, so a
// retry after a partial cleanup reconciles rather than double-acts.
func (h *Handler) processDurablePullRequestClosed(ctx context.Context, event *storage.WebhookEvent, payload pullRequestPayload) (retry bool, err error) {
	repo := storage.CanonicalKey(payload.Repository.FullName)
	pr := payload.PullRequest.Number
	if repo == "" || pr == 0 {
		return false, fmt.Errorf("durable pull_request closed delivery %s missing repo or PR", event.DeliveryID)
	}
	// The installation is needed only for the live-state read an unmerged
	// close makes; a merged close never reads GitHub, so an unresolvable
	// installation is terminal only when that read is needed.
	installationID, err := durableInstallationID(event)
	if err != nil && !payload.PullRequest.Merged {
		return false, err
	}
	ran, err := h.runPRCloseCleanup(ctx, repo, pr, installationID, payload.PullRequest.Merged)
	if err != nil {
		if closeCleanupGitHubUnavailable(err) {
			// Nothing was released or deleted, and the lock stays held until a
			// live read proves the PR is still closed.
			h.logger.Warn("durable pull_request close cleanup is waiting for GitHub: the live PR cannot be read, so its locks and check state stay until GitHub answers",
				"delivery_id", event.DeliveryID, "repo", repo, "pr", pr, "received_at", event.ReceivedAt, "error", err)
			return true, fmt.Errorf("pr close cleanup for durable delivery %s (%s#%d): %w: %w", event.DeliveryID, repo, pr, errCloseCleanupGitHubUnavailable, err)
		}
		if closeCleanupPRNotFound(err) {
			// Nothing was released or deleted: a 404 cannot tell a deleted PR
			// from one the App can no longer read, which may have reopened.
			h.logger.Warn("durable pull_request close cleanup got a 404 for the live PR, so its locks and check state stay until GitHub shows the PR or an operator releases them",
				"delivery_id", event.DeliveryID, "repo", repo, "pr", pr, "received_at", event.ReceivedAt, "error", err)
			return true, fmt.Errorf("pr close cleanup for durable delivery %s (%s#%d): %w: %w", event.DeliveryID, repo, pr, errCloseCleanupPRNotFound, err)
		}
		return true, fmt.Errorf("pr close cleanup for durable delivery %s (%s#%d): %w", event.DeliveryID, repo, pr, err)
	}
	if !ran {
		h.logger.Info("durable pull_request close delivery completed without cleanup because the PR is open again",
			"delivery_id", event.DeliveryID, "repo", repo, "pr", pr)
		return false, nil
	}
	h.logger.Info("durable pull_request close cleanup completed",
		"delivery_id", event.DeliveryID, "repo", repo, "pr", pr, "merged", payload.PullRequest.Merged)
	return false, nil
}

// processDurablePullRequestAutoPlan drives the auto-plan flow for a claimed
// pull_request delivery. The durability contract of this slice covers config
// discovery and plan dispatch: per-database plan execution still runs in
// detached goroutines (handleMultiEnvPlan via goSafe), exactly as on the
// request path, and its durability is owned by the applies/tasks layer once
// plans are created.
func (h *Handler) processDurablePullRequestAutoPlan(ctx context.Context, event *storage.WebhookEvent, payload pullRequestPayload) (retry bool, err error) {
	installationID, err := durableInstallationID(event)
	if err != nil {
		return false, err
	}

	repo := storage.CanonicalKey(payload.Repository.FullName)
	pr := payload.PullRequest.Number
	headSHA := payload.PullRequest.Head.SHA
	if repo == "" || pr == 0 || headSHA == "" {
		return false, fmt.Errorf("durable pull_request delivery %s missing repo, PR, or head SHA", event.DeliveryID)
	}
	if h.service != nil && !h.service.Config().IsRepoAllowed(repo) {
		h.logger.Warn("durable pull_request delivery from unregistered repository",
			"delivery_id", event.DeliveryID, "action", payload.Action, "repo", repo, "pr", pr,
			"installation_id", installationID)
		metrics.RecordUnregisteredRepositoryWebhook(ctx, h.metricAppForRepo(repo), "pull_request", payload.Action)
		return false, nil
	}

	// Keep the driver's run context: autoPlanBootstrap rebinds ctx to a
	// timeout-bounded work context, and the post-run cancellation check below
	// must distinguish "shutdown or lease loss" (runCtx) from "the work outran
	// its own timeout after already succeeding" (ctx).
	runCtx := ctx
	ctx, cancel, client, err := h.autoPlanBootstrap(ctx, repo, installationID)
	if err != nil {
		metrics.RecordWebhookEvent(runCtx, h.metricAppForRepo(repo), "pull_request", payload.Action, repo, "auto_plan_bootstrap_failed")
		return true, fmt.Errorf("bootstrap durable auto-plan delivery %s for %s#%d: %w", event.DeliveryID, repo, pr, err)
	}
	defer cancel()

	dispatch, planErr := h.dispatchAutoPlanForPR(ctx, client, repo, pr, headSHA, installationID, "pull_request", payload.Action, payload.Before, event.DeliveryID, autoPlanOptions{})
	if planErr != nil {
		return !autoPlanFailureIsPermanent(planErr), fmt.Errorf("auto-plan for durable delivery %s (%s#%d): %w", event.DeliveryID, repo, pr, planErr)
	}
	if ctxErr := runCtx.Err(); ctxErr != nil {
		// The run was cancelled (shutdown or lease loss) — the dispatch may be
		// partial, so keep the delivery retryable instead of completing it.
		// Checking the bootstrap-bounded ctx here would misclassify a slow but
		// fully successful run as a failure and re-plan it on retry.
		return true, fmt.Errorf("durable delivery %s run cancelled during auto-plan dispatch: %w", event.DeliveryID, ctxErr)
	}
	if dispatch.headMoved {
		return false, fmt.Errorf("durable delivery %s (%s#%d) head %s: %w", event.DeliveryID, repo, pr, headSHA, errAutoPlanHeadMoved)
	}
	h.logger.Info("durable pull_request auto-plan dispatched",
		"action", payload.Action, "repo", repo, "pr", pr, "head_sha", headSHA,
		"delivery_id", event.DeliveryID, "outcome", dispatch.message)
	return false, nil
}

// errAutoPlanHeadMoved is how processDurablePullRequestAutoPlan reports that
// the PR's head had moved past the delivery's head, so nothing was planned. It
// is an outcome, not a failure: the driver marks the delivery superseded
// rather than completed, because a completed auto-plan row counts as coverage
// for its head and this delivery's head was never evaluated as the PR's head.
var errAutoPlanHeadMoved = errors.New("the pull request's head moved past the delivery's head")

// autoPlanFailureIsPermanent reports whether a failed auto-plan run is
// deterministic for the delivery's head, so retrying the same head cannot
// succeed and the delivery must dead-letter instead of burning its retry
// budget. Discovery failures default to retryable — they are typically
// transient GitHub API errors. The permanent causes below are each fixed by
// the PR's author, and the auto-plan posts its failing config discovery check
// on the head before it returns the error that dead-letters the delivery. When
// that check is not posted, the auto-plan returns an error that matches
// neither cause, so the delivery stays retryable until the check lands.
func autoPlanFailureIsPermanent(err error) bool {
	switch {
	case errors.Is(err, ghclient.ErrPRFilesIncomplete):
		// GitHub's per-PR file-listing cap: every retry repeats the identical
		// truncated listing. The outcome is near-deterministic rather than
		// strictly so: the listing is computed against the merge base, which
		// can move without a new push (for example when a stacked base PR
		// merges) and drop the head back under the cap — but no covered
		// pull_request event fires for that, so recovering such a head still
		// takes a new push, a check re-run, or an explicit redelivery. That is
		// an accepted cost of not burning retry budget on the common case.
		return true
	case errors.Is(err, ghclient.ErrInvalidConfig):
		// A schemabot.yaml at the head that was read and does not parse or
		// validate. A file's content at a commit never changes, so every retry
		// reads the same invalid file; the author fixes it with a new push.
		// A config GitHub could not return is a read failure, not this.
		return true
	default:
		return false
	}
}

// recoveryBudgetSpent reports whether a delivery is a synthesized recovery of
// a head that has already been reopened as often as
// maxSynthesizedRecoveryReopens allows, so running out of attempts now ends
// the recoveries of its head. An organic delivery is reopened only by an
// operator's GitHub Redeliver, which is never bounded.
func recoveryBudgetSpent(event *storage.WebhookEvent) bool {
	return event.Event == "pull_request" &&
		strings.HasPrefix(event.DeliveryID, storage.SynthesizedWebhookDeliveryIDPrefix) &&
		event.Reopens >= maxSynthesizedRecoveryReopens
}

// headShowsFailingCheck reports whether the recoveries of the delivery's head
// can stop: either the head's stored aggregate is completed and blocking, and
// does not promise that SchemaBot retries, or the repository publishes no
// checks, so no later recovery could post one either. A blocking aggregate
// keeps the merge blocked after the recoveries stop, and its Check Run states
// what failed and what moves it. A quota wait is the one block whose Check Run
// can promise a retry, and only a recovery keeps that promise, so a head that
// shows one keeps being recovered. A failure to read stored check state also
// keeps the head recovering. attrs identify the caller in the logs.
func (h *Handler) headShowsFailingCheck(ctx context.Context, event *storage.WebhookEvent, attrs ...any) bool {
	attrs = append(attrs, "delivery_id", event.DeliveryID, "repo", event.Repository,
		"pr", event.PullRequest, "head_sha", event.HeadSHA, "reopens", event.Reopens)
	if h.service == nil {
		h.logger.Warn("recovery delivery spent its recovery budget, but stored check state is unavailable, so SchemaBot keeps re-planning its head", attrs...)
		return false
	}
	if !h.config().AreChecksEnabled(event.Repository) {
		// The dead letter that follows logs the end of the recoveries.
		return true
	}
	checks, err := h.service.Storage().Checks().GetByPR(ctx, event.Repository, event.PullRequest)
	if err != nil {
		h.logger.Warn("recovery delivery spent its recovery budget, but its head's stored check state could not be read, so SchemaBot keeps re-planning the head",
			append(attrs, "error", err)...)
		return false
	}
	for _, check := range checks {
		if !failingAggregateAtHead(check, event.HeadSHA) {
			continue
		}
		if check.BlockingReason == checkstate.BlockGitHubQuotaReserved {
			h.logger.Info("recovery delivery spent its recovery budget, but its head's check waits for the GitHub quota and can promise a retry, so SchemaBot keeps re-planning the head",
				attrs...)
			return false
		}
		return true
	}
	h.logger.Warn("recovery delivery spent its recovery budget, but its head has no completed blocking check, so SchemaBot keeps re-planning the head", attrs...)
	return false
}

// failingAggregateAtHead reports whether a stored check row is the aggregate
// for headSHA and finished with a conclusion that keeps the merge blocked. An
// aggregate still in progress is not one: the plan that would finish it may be
// the one that died.
func failingAggregateAtHead(check *storage.Check, headSHA string) bool {
	return checkstate.IsAggregate(check) && check.HeadSHA == headSHA &&
		check.Status == checkStatusCompleted && !checkstate.ConclusionClearsGate(check.Conclusion)
}

// refusalIsUncharged reports whether a refusal by the quota reserve or by
// GitHub's primary rate limit is retried without spending an attempt: it is,
// while the delivery is within unchargedRefusalWindow of being received. A delivery
// with no receipt time is charged, so a missing timestamp can never make the
// reschedules unbounded.
func refusalIsUncharged(event *storage.WebhookEvent, now time.Time) bool {
	if event.ReceivedAt.IsZero() {
		return false
	}
	return now.Sub(event.ReceivedAt) < unchargedRefusalWindow
}

// commandNotDrivenIsDeferred reports whether a delivery whose PR comment
// command this release does not drive goes back to the inbox without spending
// an attempt: it does while the delivery is within unchargedRefusalWindow of
// being received, the same bound refusalIsUncharged applies to a refusal.
// After the window the failure is charged like any other, so a command no
// running release drives still exhausts its attempts and ends. The window runs
// from receipt, not from the first claim, so a row that waited in the inbox
// past it before an older pod first claims it ends within minutes.
func commandNotDrivenIsDeferred(retry bool, processErr error, event *storage.WebhookEvent, now time.Time) bool {
	return retry && errors.Is(processErr, errDurableCommandNotDriven) && refusalIsUncharged(event, now)
}

// quotaReserveRefusalIsRetried reports whether a quota reserve refusal of this
// claim would be rescheduled for the reset rather than end the delivery: it is
// while the refusal is uncharged, and while the claim has attempts left. It is
// decided at the claim, before the processing whose refusal it covers, from
// the same uncharged value the driver's disposition of the refusal reads.
func quotaReserveRefusalIsRetried(event *storage.WebhookEvent, uncharged bool) bool {
	return uncharged || event.Attempts < maxDurableWebhookAttempts
}

// durableRetryAtQuotaResetKey marks the context of a durable delivery that is
// retried at the quota reset when the quota reserve refuses one of its reads.
type durableRetryAtQuotaResetKey struct{}

func withDurableRetryAtQuotaReset(ctx context.Context) context.Context {
	return context.WithValue(ctx, durableRetryAtQuotaResetKey{}, true)
}

// durableRetryAtQuotaReset reports whether ctx belongs to a durable delivery
// that is retried at the quota reset if the quota reserve refuses a read, so
// a refusal can tell the author SchemaBot retries then. It is false on the
// request path and for work a delivery starts but does not wait for.
func durableRetryAtQuotaReset(ctx context.Context) bool {
	marked, _ := ctx.Value(durableRetryAtQuotaResetKey{}).(bool)
	return marked
}

// quotaResetReplanIdentity names the re-plan queued for one PR head and one
// quota reset, so every refusal until the same reset shares one inbox row.
func quotaResetReplanIdentity(resetAt time.Time) string {
	return "quota-reset\x00" + strconv.FormatInt(resetAt.Unix(), 10)
}

// queueQuotaResetReplan queues a durable auto-plan of the PR head that no
// driver claims until the quota reset that resetAt names has passed, for a
// discovery the quota reserve refused where no durable retry of the work
// that ran it lifts the stored aggregate block. The queued delivery runs the
// ordinary auto-plan flow, which lifts the block only by planning the head
// again. It reports whether a re-plan for this head and reset is queued, so
// the check can say SchemaBot retries rather than ask for a re-run.
func (h *Handler) queueQuotaResetReplan(ctx context.Context, repo string, pr int, headSHA string, installationID int64, resetAt time.Time) bool {
	attrs := []any{"repo", repo, "pr", pr, "head_sha", headSHA, "installation_id", installationID, "reset_time", resetAt.UTC()}
	if !h.durableWebhookDispatch {
		h.logger.Info("no re-plan is queued for the quota reset because durable webhook dispatch is off; the check asks the author to re-run it", attrs...)
		return false
	}
	if !h.config().AreChecksEnabled(repo) {
		h.logger.Info("no re-plan is queued for the quota reset because the repository publishes no checks, so no stored block waits for one", attrs...)
		return false
	}
	if installationID <= 0 {
		h.logger.Warn("no re-plan is queued for the quota reset because the GitHub installation is unknown; the check asks the author to re-run it", attrs...)
		return false
	}
	store := h.webhookEventStore()
	if store == nil {
		h.logger.Warn("no re-plan is queued for the quota reset because webhook event storage is unavailable; the check asks the author to re-run it", attrs...)
		return false
	}
	guid := synthesizedDeliveryGUID(repo, pr, headSHA, quotaResetReplanIdentity(resetAt))
	attrs = append(attrs, "delivery_id", guid)
	existing, err := store.GetByDeliveryID(ctx, storage.ProviderGitHub, guid)
	if err != nil {
		h.logger.Warn("no re-plan is queued for the quota reset because the inbox could not be read; the check asks the author to re-run it", append(attrs, "error", err)...)
		return false
	}
	if existing != nil {
		if slices.Contains(storage.WebhookEventStatesTerminal, existing.State) {
			// The re-plan for this reset already ran. Queueing it again would
			// reopen it for an immediate claim, before the quota resets.
			h.logger.Warn("no re-plan is queued for the quota reset because the one queued for the same reset already ran; the check asks the author to re-run it",
				append(attrs, "state", existing.State)...)
			return false
		}
		if webhookEventParkedAtAttemptCap(existing, time.Now()) {
			// No driver claims this row again until the reconciler or a
			// redelivery recovers it, so the check must not promise a retry.
			// Queueing it here would reopen it for an immediate claim, before
			// the quota resets.
			h.logger.Warn("no re-plan is queued for the quota reset because the one queued for the same reset was left in processing at the attempt cap; the check asks the author to re-run it",
				append(attrs, "state", existing.State, "attempts", existing.Attempts, "lease_expires_at", existing.LeaseExpiresAt.UTC())...)
			return false
		}
		h.logger.Info("a re-plan of the PR head is already queued for the quota reset", append(attrs, "state", existing.State)...)
		return true
	}
	jitter := durableWebhookRetryJitter
	if h.durableWebhookRetryJitterOverride != nil {
		jitter = h.durableWebhookRetryJitterOverride
	}
	notBefore := quotaReserveRetryAt(resetAt, time.Now(), jitter)
	inserted, err := h.enqueueSynthesizedHeadDelivery(ctx, guid, repo, pr, headSHA, installationID, &notBefore)
	if err != nil {
		h.logger.Warn("no re-plan is queued for the quota reset because the inbox write failed; the check asks the author to re-run it", append(attrs, "error", err)...)
		return false
	}
	h.logger.Info("queued a re-plan of the PR head for after the quota reset",
		append(attrs, "not_before", notBefore.UTC(), "newly_queued", inserted)...)
	return true
}

// webhookEventParkedAtAttemptCap reports whether event is a processing row
// whose driver's lease has expired on its final attempt. No driver claims such
// a row again: the claim takes an expired processing row only while it is
// under the attempt cap.
func webhookEventParkedAtAttemptCap(event *storage.WebhookEvent, now time.Time) bool {
	return event.State == storage.WebhookEventProcessing &&
		event.LeaseExpiresAt != nil && !event.LeaseExpiresAt.After(now) &&
		event.Attempts >= storage.MaxWebhookEventAttempts
}

// quotaReserveRetryAt returns when to retry a delivery the quota reserve
// refused until resetAt: the reset as boundedQuotaReset bounds it, plus a
// random extra of up to quotaReserveRetryJitter, which jitter picks given its
// limit. The extra spreads out the deliveries refused until the same reset, so
// they do not all replay their reads in the same second. It never carries the
// retry past ghclient.QuotaResetHorizon.
func quotaReserveRetryAt(resetAt, now time.Time, jitter func(limit time.Duration) time.Duration) time.Time {
	retryAt := boundedQuotaReset(resetAt, now)
	limit := min(quotaReserveRetryJitter, now.Add(ghclient.QuotaResetHorizon).Sub(retryAt))
	return retryAt.Add(jitter(limit))
}

// boundedQuotaReset returns when a delivery refused until resetAt can first be
// retried. A reset that has passed, or is about to, is retried after
// quotaReserveRetryFloor. A reset further out than GitHub's hourly window can
// put it is a garbled reading, so the wait is capped at the same horizon the
// reserve uses to discard such readings.
func boundedQuotaReset(resetAt, now time.Time) time.Time {
	if earliest := now.Add(quotaReserveRetryFloor); resetAt.Before(earliest) {
		return earliest
	}
	if latest := now.Add(ghclient.QuotaResetHorizon); resetAt.After(latest) {
		return latest
	}
	return resetAt
}

// logQuotaReserveRetry records how a delivery the quota reserve refused was
// rescheduled, with the identifiers needed to find its installation's quota.
// A refusal that exhausted the delivery's attempts is already logged as
// terminal, so here it is logged only at debug level.
func (h *Handler) logQuotaReserveRetry(driverID int, event *storage.WebhookEvent, refusal *ghclient.QuotaReservedError, retryAt time.Time, outcome string) {
	attrs := []any{
		"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
		"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
		"head_sha", event.HeadSHA, "installation_id", event.TenantID,
		"github_operation", refusal.Operation,
		"reset_time", refusal.ResetAt.UTC().Format(time.RFC3339),
		"retry_at", retryAt.UTC().Format(time.RFC3339),
	}
	switch outcome {
	case "quota_reserve_deferred":
		h.logger.Info("durable webhook delivery was refused by the GitHub quota reserve; it will be retried after the quota resets without spending an attempt",
			append(attrs, "attempts", event.Attempts-1)...)
	case "retrying":
		h.logger.Warn("durable webhook delivery was refused by the GitHub quota reserve more than the uncharged window after it was received; it will be retried after the quota resets and this refusal spent an attempt",
			append(attrs, "attempts", event.Attempts, "uncharged_window", unchargedRefusalWindow)...)
	default:
		h.logger.Debug("durable webhook delivery refused by the GitHub quota reserve was not rescheduled",
			append(attrs, "disposition", outcome)...)
	}
}

// primaryRateLimitResetWaitedOut reports whether the delivery had already
// waited out resetAt before this claim: the claim only became due at or after
// the reset GitHub now reports, and the reset has passed on the claiming pod's
// clock. A refusal schedules its retry at or after the reset it reported, so a
// retry that GitHub refuses with the same reset, or an earlier one, means
// GitHub's clock is behind the claiming pod's. A genuinely new rate limit
// window reports a later reset, so it is not waited out.
//
// The time the claim became due can come from another pod's clock, the one
// that received the webhook. When that pod runs ahead, a reset can be before
// the due time and still in the future on the claiming pod, which is not
// skew on the claiming pod, so the delivery waits for that reset as usual.
func primaryRateLimitResetWaitedOut(event *storage.WebhookEvent, resetAt, now time.Time) bool {
	return !resetAt.After(event.ClaimableSince) && !resetAt.After(now)
}

// primaryRateLimitRetryAt returns when to retry a delivery GitHub's primary
// rate limit refused until resetAt: the reset as boundedQuotaReset bounds
// it, plus up to primaryRateLimitRetryJitter. The bound on the reset applies
// before the extra is added, so the longest wait is that much more than
// ghclient.QuotaResetHorizon.
//
// When the delivery had already waited out resetAt, retrying at the reset
// would poll GitHub after quotaReserveRetryFloor every time until GitHub's
// clock reaches it. Instead the retry waits as long as the reset has been
// overdue by the pod's clock, at least quotaReserveRetryFloor and at most
// durableWebhookRetryMaxDelay. The overdue time grows with each refusal, so
// the waits double without any stored count, and a pod clock that runs ahead
// of GitHub's costs a few claims per window rather than one every few seconds.
func (h *Handler) primaryRateLimitRetryAt(resetAt, now time.Time, resetWaitedOut bool) time.Time {
	jitter := durableWebhookRetryJitter
	if h.durableWebhookRetryJitterOverride != nil {
		jitter = h.durableWebhookRetryJitterOverride
	}
	retryAt := boundedQuotaReset(resetAt, now)
	if resetWaitedOut {
		retryAt = now.Add(min(max(now.Sub(resetAt), quotaReserveRetryFloor), durableWebhookRetryMaxDelay))
	}
	return retryAt.Add(jitter(primaryRateLimitRetryJitter))
}

// logPrimaryRateLimitClockSkew warns that GitHub's primary rate limit refused
// a delivery again with a reset the delivery had already waited out, which
// means the pod's clock is ahead of GitHub's. It names the reset, the time the
// claim became due (the retry time the previous refusal set, at or after the
// reset it reported), and the pod's clock, so an operator can see the skew.
func (h *Handler) logPrimaryRateLimitClockSkew(driverID int, event *storage.WebhookEvent, resetAt, now, retryAt time.Time, outcome string) {
	attrs := []any{
		"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
		"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
		"head_sha", event.HeadSHA, "installation_id", event.TenantID,
		"reset_time", resetAt.UTC().Format(time.RFC3339),
		"due_since", event.ClaimableSince.UTC().Format(time.RFC3339),
		"pod_now", now.UTC().Format(time.RFC3339),
		"reset_overdue", now.Sub(resetAt).Round(time.Second).String(),
		"disposition", outcome,
	}
	if retryAt.IsZero() {
		// The refusal spent the delivery's last attempt, so nothing will
		// claim it again; do not promise a retry.
		h.logger.Warn("GitHub's primary rate limit refused a durable webhook delivery with a reset it had already waited out, so this pod's clock is ahead of GitHub's; the delivery has no attempts left and will not be retried",
			attrs...)
		return
	}
	attrs = append(attrs, "retry_at", retryAt.UTC().Format(time.RFC3339))
	h.logger.Warn("GitHub's primary rate limit refused a durable webhook delivery with a reset it had already waited out, so this pod's clock is ahead of GitHub's; the retry will wait as long as the reset is overdue instead of at the reset",
		attrs...)
}

// logPrimaryRateLimitRetry records how a delivery that GitHub's primary rate
// limit refused was rescheduled, with the identifiers needed to find its
// installation's quota. A refusal that exhausted the delivery's attempts is
// already logged as terminal, so here it is logged only at debug level.
func (h *Handler) logPrimaryRateLimitRetry(driverID int, event *storage.WebhookEvent, resetAt, retryAt time.Time, outcome string) {
	attrs := []any{
		"driver", driverID, "delivery_id", event.DeliveryID, "event", event.Event,
		"action", event.Action, "repo", event.Repository, "pr", event.PullRequest,
		"head_sha", event.HeadSHA, "installation_id", event.TenantID,
		"reset_time", resetAt.UTC().Format(time.RFC3339),
	}
	if !retryAt.IsZero() {
		attrs = append(attrs, "retry_at", retryAt.UTC().Format(time.RFC3339))
	}
	switch outcome {
	case "rate_limit_deferred":
		h.logger.Info("durable webhook delivery was refused by the GitHub primary rate limit; it will be retried when the limit resets without spending an attempt",
			append(attrs, "attempts", event.Attempts-1)...)
	case "retrying":
		h.logger.Warn("durable webhook delivery was refused by the GitHub primary rate limit more than the uncharged window after it was received; it will be retried when the limit resets and this refusal spent an attempt",
			append(attrs, "attempts", event.Attempts, "uncharged_window", unchargedRefusalWindow)...)
	default:
		h.logger.Debug("durable webhook delivery refused by the GitHub primary rate limit was not rescheduled",
			append(attrs, "attempts", event.Attempts, "disposition", outcome)...)
	}
}

// processDurableCheckRun routes a claimed check_run delivery by action.
// rerequested re-runs auto-plan; completed re-folds the leader's aggregate. A
// row with any other action is ignored rather than retried so a replayed or
// future-producer row cannot wedge the queue.
func (h *Handler) processDurableCheckRun(ctx context.Context, event *storage.WebhookEvent) (retry bool, err error) {
	var payload checkRunPayload
	if err := decodeDurablePayload(event, &payload); err != nil {
		return false, err
	}
	switch payload.Action {
	case "rerequested":
		return h.processDurableCheckRunRerequest(ctx, event, payload)
	case "completed":
		return h.processDurableCheckRunCompleted(ctx, event, payload)
	default:
		h.logger.Info("durable check_run delivery ignored because action is unsupported",
			"delivery_id", event.DeliveryID, "action", payload.Action,
			"repo", event.Repository, "pr", event.PullRequest)
		return false, nil
	}
}

// processDurableCheckRunCompleted re-folds the aggregate leader's check when a
// participant deployment's Check Run completes on a repo this deployment leads.
// It re-validates the same guards the synchronous request path applies, then
// folds once under the delivery lease via updateAggregateCheckOnce: an
// operational failure (head fetch, per-environment upsert) keeps the delivery
// retryable so a transient outage cannot drop the re-fold, while a still-pending
// participant convergence returns no error and is handed to the in-memory
// re-fold budget through the shared follow-up, exactly as the wrapper does.
func (h *Handler) processDurableCheckRunCompleted(ctx context.Context, event *storage.WebhookEvent, payload checkRunPayload) (retry bool, err error) {
	repo := storage.CanonicalKey(payload.Repository.FullName)
	if h.service == nil || !h.service.Config().IsAggregateLeaderForRepo(repo) {
		h.logger.Info("durable check_run completion ignored because deployment is not the aggregate leader",
			"delivery_id", event.DeliveryID, "repo", repo, "pr", event.PullRequest,
			"check_run_id", payload.CheckRun.ID, "check_name", payload.CheckRun.Name)
		return false, nil
	}
	if h.isSchemaBotAggregateCheckName(repo, payload.CheckRun.Name) {
		h.logger.Info("durable check_run completion ignored because it is the leader's own aggregate check",
			"delivery_id", event.DeliveryID, "repo", repo, "pr", event.PullRequest,
			"check_run_id", payload.CheckRun.ID, "check_name", payload.CheckRun.Name)
		return false, nil
	}
	if !h.service.Config().IsRepoAllowed(repo) {
		h.logger.Warn("durable check_run completion from unregistered repository",
			"delivery_id", event.DeliveryID, "repo", repo, "pr", event.PullRequest,
			"check_run_id", payload.CheckRun.ID, "check_name", payload.CheckRun.Name)
		metrics.RecordUnregisteredRepositoryWebhook(ctx, h.metricAppForRepo(repo), "check_run", payload.Action)
		return false, nil
	}

	pr, ok := checkRunPullRequestNumber(payload)
	if !ok {
		h.logger.Info("durable check_run completion ignored without pull request",
			"delivery_id", event.DeliveryID, "repo", repo,
			"check_run_id", payload.CheckRun.ID, "check_name", payload.CheckRun.Name,
			"head_sha", payload.CheckRun.HeadSHA)
		return false, nil
	}
	if repo == "" || payload.CheckRun.HeadSHA == "" {
		return false, fmt.Errorf("durable check_run completion %s missing repo or head SHA", event.DeliveryID)
	}

	installationID, err := durableInstallationID(event)
	if err != nil {
		return false, err
	}

	// Keep the driver's run context: autoPlanBootstrap rebinds ctx to a
	// timeout-bounded work context, and the post-fold cancellation check below
	// must distinguish "shutdown or lease loss" (runCtx) from "the work outran
	// its own timeout after already succeeding" (ctx).
	runCtx := ctx
	ctx, cancel, client, err := h.autoPlanBootstrap(ctx, repo, installationID)
	if err != nil {
		metrics.RecordWebhookEvent(runCtx, h.metricAppForRepo(repo), "check_run", payload.Action, repo, "auto_plan_bootstrap_failed")
		return true, fmt.Errorf("bootstrap durable check_run completion %s for %s#%d: %w", event.DeliveryID, repo, pr, err)
	}
	defer cancel()

	// The fold core itself verifies the head is still current (returning a
	// leader re-fold disposition with no error for a superseded head), so no
	// separate staleness check is needed here.
	followUp, foldErr := h.updateAggregateCheckOnce(ctx, client, repo, pr, payload.CheckRun.HeadSHA)
	if foldErr != nil {
		// Operational failure (head fetch, per-environment upsert). Keep the
		// delivery retryable so a transient outage cannot silently drop the
		// re-fold. Participant read failures are conveyed via the retriable
		// disposition (not this error), so they don't double-retry here.
		return true, fmt.Errorf("re-fold aggregate for durable check_run completion %s (%s#%d): %w", event.DeliveryID, repo, pr, foldErr)
	}
	if ctxErr := runCtx.Err(); ctxErr != nil {
		// The run was cancelled (shutdown or lease loss) — keep the delivery
		// retryable so a later claim re-folds instead of completing a partial run.
		return true, fmt.Errorf("durable check_run completion %s run cancelled during re-fold: %w", event.DeliveryID, ctxErr)
	}

	h.applyAggregateFoldFollowUp(ctx, client, repo, pr, payload.CheckRun.HeadSHA, followUp)
	h.logger.Info("durable check_run completion re-folded aggregate",
		"delivery_id", event.DeliveryID, "repo", repo, "pr", pr,
		"head_sha", payload.CheckRun.HeadSHA, "check_run_id", payload.CheckRun.ID,
		"check_name", payload.CheckRun.Name)
	return false, nil
}

// processDurableCheckRunRerequest re-runs auto-plan for a claimed check_run
// rerequest, which GitHub sends when someone presses Re-run on a single
// SchemaBot check. Config discovery and plan dispatch run under the delivery
// lease, while per-database plan execution still runs in detached goroutines
// whose durability is owned by the applies/tasks layer.
func (h *Handler) processDurableCheckRunRerequest(ctx context.Context, event *storage.WebhookEvent, payload checkRunPayload) (retry bool, err error) {
	repo := storage.CanonicalKey(payload.Repository.FullName)
	pr, ok := checkRunPullRequestNumber(payload)
	if !ok {
		h.logger.Info("durable check_run rerequest ignored without pull request",
			"delivery_id", event.DeliveryID, "repo", repo,
			"check_run_id", payload.CheckRun.ID, "check_name", payload.CheckRun.Name,
			"head_sha", payload.CheckRun.HeadSHA)
		return false, nil
	}
	if repo == "" || payload.CheckRun.HeadSHA == "" {
		return false, fmt.Errorf("durable check_run rerequest %s missing repo or head SHA", event.DeliveryID)
	}
	if h.service != nil && !h.service.Config().IsRepoAllowed(repo) {
		h.logger.Warn("durable check_run rerequest from unregistered repository",
			"delivery_id", event.DeliveryID, "repo", repo, "pr", pr,
			"check_run_id", payload.CheckRun.ID, "check_name", payload.CheckRun.Name,
			"head_sha", payload.CheckRun.HeadSHA)
		metrics.RecordUnregisteredRepositoryWebhook(ctx, h.metricAppForRepo(repo), "check_run", payload.Action)
		return false, nil
	}
	if !h.isSchemaBotAggregateCheckName(repo, payload.CheckRun.Name) {
		h.logger.Info("durable check_run rerequest ignored for non-SchemaBot check",
			"delivery_id", event.DeliveryID, "repo", repo, "pr", pr,
			"check_run_id", payload.CheckRun.ID, "check_name", payload.CheckRun.Name,
			"head_sha", payload.CheckRun.HeadSHA)
		return false, nil
	}

	installationID, err := durableInstallationID(event)
	if err != nil {
		return false, err
	}

	// Keep the driver's run context: autoPlanBootstrap rebinds ctx to a
	// timeout-bounded work context, and the post-run cancellation check in
	// replanRerunRequest must distinguish "shutdown or lease loss" (runCtx)
	// from "the work outran its own timeout after already succeeding" (ctx).
	runCtx := ctx
	ctx, cancel, client, err := h.autoPlanBootstrap(ctx, repo, installationID)
	if err != nil {
		metrics.RecordWebhookEvent(runCtx, h.metricAppForRepo(repo), "check_run", payload.Action, repo, "auto_plan_bootstrap_failed")
		return true, fmt.Errorf("bootstrap durable check_run rerequest %s for %s#%d: %w", event.DeliveryID, repo, pr, err)
	}
	defer cancel()

	return h.replanRerunRequest(ctx, runCtx, client, rerunRequest{
		kind:           checkRunRerun,
		deliveryID:     event.DeliveryID,
		repo:           repo,
		pr:             pr,
		headSHA:        payload.CheckRun.HeadSHA,
		installationID: installationID,
	})
}

// rerunKind names which of GitHub's two Re-run buttons a request came from.
type rerunKind struct {
	// label names the request in logs and errors.
	label string
	// source is the auto-plan source and action the re-plan records.
	source string
	// operation is the status-check operation a stale head is counted under.
	operation string
}

var (
	// checkRunRerun is Re-run on a single SchemaBot check.
	checkRunRerun = rerunKind{label: "check_run rerequest", source: "check_run.rerequested", operation: "check_run_rerequest"}
	// checkSuiteRerun is Re-run all checks on the commit's check suite.
	checkSuiteRerun = rerunKind{label: "check_suite rerequest", source: "check_suite.rerequested", operation: "check_suite_rerequest"}
)

// rerunRequest is one PR an operator's Re-run asks SchemaBot to plan again.
type rerunRequest struct {
	kind           rerunKind
	deliveryID     string
	repo           string
	pr             int
	headSHA        string
	installationID int64
}

// replanRerunRequest plans the PR again at the head the Re-run named, after
// reading the live PR. It stops without planning in two cases:
//
//   - The PR is not open. A closed PR, merged or not, is read-only history:
//     applies are refused on it and close cleanup removes its stored check
//     state, so a re-plan would recreate deleted rows and post a plan nobody
//     can act on. A state that is neither open nor closed is treated the
//     same way, so an unrecognized state fails closed.
//   - The PR's head moved. Planning the old head would list the current
//     PR's files against an old config snapshot, and the newer push already
//     enqueued its own delivery.
//
// A GitHub failure reading the PR is uncertainty, not either case, so it
// stays retryable and a transient outage cannot drop the re-plan.
func (h *Handler) replanRerunRequest(ctx, runCtx context.Context, client *ghclient.InstallationClient, req rerunRequest) (retry bool, err error) {
	prInfo, err := client.FetchPullRequest(ctx, req.repo, req.pr)
	if err != nil {
		metrics.RecordStatusCheckOperation(runCtx, metrics.StatusCheckOperation{
			Operation:  req.kind.operation,
			Repository: req.repo,
			Status:     "error",
		})
		return true, fmt.Errorf("verify current head for %s %s (%s#%d): %w", req.kind.label, req.deliveryID, req.repo, req.pr, err)
	}
	if !prInfo.IsOpen() {
		h.logger.Info("re-run ignored because the PR is not open; only an open PR is planned again",
			"kind", req.kind.label, "delivery_id", req.deliveryID, "repo", req.repo, "pr", req.pr,
			"head_sha", req.headSHA, "pr_state", prInfo.State)
		return false, nil
	}
	if prInfo.HeadSHA != req.headSHA {
		metrics.RecordStatusCheckOperation(runCtx, metrics.StatusCheckOperation{
			Operation:  req.kind.operation,
			Repository: req.repo,
			Status:     "stale",
		})
		h.logger.Info("re-run ignored because head SHA is no longer current for PR",
			"kind", req.kind.label, "delivery_id", req.deliveryID, "repo", req.repo, "pr", req.pr,
			"stale_head_sha", req.headSHA, "current_head_sha", prInfo.HeadSHA)
		return false, nil
	}

	message, planErr := h.runAutoPlanForPR(ctx, client, req.repo, req.pr, req.headSHA, req.installationID, req.kind.source, req.kind.source, "", req.deliveryID)
	if planErr != nil {
		return !autoPlanFailureIsPermanent(planErr), fmt.Errorf("auto-plan for %s %s (%s#%d): %w", req.kind.label, req.deliveryID, req.repo, req.pr, planErr)
	}
	if ctxErr := runCtx.Err(); ctxErr != nil {
		// The run was cancelled (shutdown or lease loss) — the dispatch may be
		// partial, so keep the delivery retryable instead of completing it.
		return true, fmt.Errorf("%s %s run cancelled during auto-plan dispatch: %w", req.kind.label, req.deliveryID, ctxErr)
	}
	h.logger.Info("re-run auto-plan dispatched",
		"kind", req.kind.label, "repo", req.repo, "pr", req.pr, "head_sha", req.headSHA,
		"delivery_id", req.deliveryID, "outcome", message)
	return false, nil
}

// enqueueDurablePullRequest stores a pull_request delivery in the inbox. It
// reports whether the delivery was new and, for a synchronize delivery held
// back for the quiet period, the time before which no driver can claim it.
func (h *Handler) enqueueDurablePullRequest(ctx context.Context, payload pullRequestPayload, body []byte, deliveryID string, installationID int64) (inserted bool, notBefore *time.Time, err error) {
	event := &storage.WebhookEvent{
		Provider:    storage.ProviderGitHub,
		DeliveryID:  deliveryID,
		Event:       "pull_request",
		Action:      payload.Action,
		Repository:  storage.CanonicalKey(payload.Repository.FullName),
		PullRequest: payload.PullRequest.Number,
		HeadSHA:     payload.PullRequest.Head.SHA,
		TenantID:    strconv.FormatInt(installationID, 10),
		Payload:     body,
	}
	if payload.Action == storage.PullRequestSynchronizeAction && h.synchronizeQuietPeriod > 0 {
		// Hold the push back for the quiet period, so a following push in the
		// same burst is already in the inbox when a driver claims this one.
		// The claim then finds a covering successor, confirms against the live
		// PR that this head is no longer current, and is superseded
		// (supersedeCoveredAutoPlan) instead of planning. Only synchronize
		// waits: an opened or reopened PR has no earlier head to coalesce with.
		now := time.Now()
		claimableAt := now.Add(h.synchronizeQuietPeriod)
		event.ReceivedAt = now
		event.RetryAfter = &claimableAt
	}
	inserted, err = h.enqueueDurableWebhookEvent(ctx, event)
	return inserted, event.RetryAfter, err
}

func (h *Handler) enqueueDurableCheckRun(ctx context.Context, payload checkRunPayload, body []byte, deliveryID string, pr int, installationID int64) (bool, error) {
	return h.enqueueDurableWebhookEvent(ctx, &storage.WebhookEvent{
		Provider:    storage.ProviderGitHub,
		DeliveryID:  deliveryID,
		Event:       "check_run",
		Action:      payload.Action,
		Repository:  storage.CanonicalKey(payload.Repository.FullName),
		PullRequest: pr,
		HeadSHA:     payload.CheckRun.HeadSHA,
		TenantID:    strconv.FormatInt(installationID, 10),
		Payload:     body,
	})
}

// enqueueDurableWebhookEvent persists a delivery into the durable inbox and
// wakes the driver pool. It is the shared fast-ACK path behind every durable
// event type: the caller builds a fully-populated WebhookEvent (Provider,
// DeliveryID, Event, and the raw Payload the driver re-decodes), and this
// helper enforces the invariants every producer shares — storage must be
// available and the GitHub delivery GUID (the dedup key) must be present —
// before Create. It returns inserted=false when the delivery GUID already
// exists so callers can treat a redelivery as an idempotent no-op, and only
// wakes the pool on a genuine insert so a duplicate does not spin a driver
// for a row that is already queued or terminal.
//
// The enqueue is the durability boundary: once the row is inserted, the
// durable driver owns the delivery. On graceful shutdown the request ctx is
// cancelled, which would abort the INSERT and 500 the delivery — and GitHub
// does not auto-retry failed webhook deliveries, so the work would be lost
// until an operator manually redelivers it. Detach from request cancellation
// (but keep a bounded deadline so a wedged DB can't stall shutdown) so the
// row still persists.
func (h *Handler) enqueueDurableWebhookEvent(ctx context.Context, event *storage.WebhookEvent) (bool, error) {
	store := h.webhookEventStore()
	if store == nil {
		return false, fmt.Errorf("webhook event storage is unavailable")
	}
	if event.DeliveryID == "" {
		return false, fmt.Errorf("missing GitHub delivery ID")
	}
	enqueueCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	inserted, err := store.Create(enqueueCtx, event)
	if err != nil {
		return false, fmt.Errorf("store durable %s delivery %s: %w", event.Event, event.DeliveryID, err)
	}
	if inserted {
		h.wakeDurableWebhookDispatch()
	}
	return inserted, nil
}

// durableInstallationID resolves the installation ID for a claimed delivery
// from the tenant persisted at enqueue. Every producer stores a resolved
// positive installation ID in TenantID, so a missing, unparseable, or
// non-positive tenant is a corrupted or hand-crafted row: retrying cannot
// repair it, and driver work runs outside an HTTP request, so there is no
// out-of-band resolution to recover with. Callers treat the returned error as
// terminal. A missing tenant is reported distinctly from an unparseable one so
// triage can tell an enqueue that stored nothing apart from one that stored
// garbage.
func durableInstallationID(event *storage.WebhookEvent) (int64, error) {
	if event.TenantID == "" {
		return 0, &durableRouteError{fmt.Errorf("durable %s delivery %s for %s is missing its stored tenant",
			event.Event, event.DeliveryID, durableDeliveryLocation(event))}
	}
	installationID, err := strconv.ParseInt(event.TenantID, 10, 64)
	if err != nil {
		return 0, &durableRouteError{fmt.Errorf("durable %s delivery %s for %s has an unparseable tenant ID %q: %w",
			event.Event, event.DeliveryID, durableDeliveryLocation(event), event.TenantID, err)}
	}
	if installationID <= 0 {
		return 0, &durableRouteError{fmt.Errorf("durable %s delivery %s for %s has a non-positive installation ID %d in its tenant",
			event.Event, event.DeliveryID, durableDeliveryLocation(event), installationID)}
	}
	return installationID, nil
}

// durableDeliveryLocation renders the repository location of a durable
// delivery for error messages: repo#pr when the delivery targets a pull
// request, or just the repository for PR-less events such as push and
// merge_group.
func durableDeliveryLocation(event *storage.WebhookEvent) string {
	if event.PullRequest > 0 {
		return fmt.Sprintf("%s#%d", event.Repository, event.PullRequest)
	}
	return event.Repository
}

func (h *Handler) webhookEventStore() storage.WebhookEventStore {
	if h.service == nil || h.service.Storage() == nil {
		return nil
	}
	return h.service.Storage().WebhookEvents()
}

func durableWebhookLeaseOwner(driverID int) string {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "unknown-host"
	}
	return fmt.Sprintf("%s/%d/webhook-driver-%d", hostname, os.Getpid(), driverID)
}
