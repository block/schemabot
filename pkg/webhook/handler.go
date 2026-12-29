// Package webhook handles GitHub webhook events for SchemaBot.
// It processes PR comments, check run actions, and pull request lifecycle events,
// routing them to the appropriate command handlers.
package webhook

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/ui"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// defaultAppName is the synthetic App name used when SchemaBot runs against
// the legacy single-App ServerConfig.GitHub field. It matches the name
// ServerConfig.ResolveGitHubAppForRepo returns for legacy configs, so the
// per-repo client resolution path works uniformly across single-App and
// multi-App deployments.
const defaultAppName = "default"

// Webhook headers GitHub sends on every App-originated delivery. Used by
// multi-App dispatch to identify which configured App signed the request
// before HMAC verification.
//
// For GitHub App webhook deliveries — including repository-scoped events
// like pull_request, issue_comment, and check_run — GitHub sets:
//
//	X-GitHub-Hook-Installation-Target-Type: integration   (legacy "GitHub
//	                                                       Integrations"
//	                                                       naming for Apps)
//	X-GitHub-Hook-Installation-Target-ID:   <app_id>
//
// The Target-Type value "repository" is sent for repository-level webhooks
// (registered directly on a repo, distinct from App-installed webhooks).
// SchemaBot handles those only in the opt-in repo-webhook dispatch mode
// (when repoWebhookSecret is set); otherwise they are rejected. The single
// example in https://docs.github.com/en/webhooks/webhook-events-and-payloads
// happens to be a repository webhook, which is a known source of confusion.
// Verified against a live SchemaBot App delivery: for App-installed
// deliveries the header values were Target-Type "integration" and Target-ID
// equal to the SchemaBot App ID — i.e., never the repository ID, regardless
// of the underlying event type.
const (
	headerHookTargetID   = "X-GitHub-Hook-Installation-Target-ID"
	headerHookTargetType = "X-GitHub-Hook-Installation-Target-Type"
	headerDeliveryID     = "X-GitHub-Delivery"
	headerSignature256   = "X-Hub-Signature-256"
	hookTargetTypeApp    = "integration"
	hookTargetTypeRepo   = "repository"
	maxWebhookBodyBytes  = 10 << 20

	// defaultDurableWebhookPollInterval is how often a driver polls for a
	// claimable row.
	//
	// Documented in docs/webhook-recovery.md (How a delivery moves through the inbox); update it in the same change.
	defaultDurableWebhookPollInterval = 1 * time.Second

	// defaultDurableWebhookLeaseDuration is how long a driver's claim on a
	// row lasts before another driver may take it. A driver renews it every
	// third of that time.
	//
	// Documented in docs/webhook-recovery.md (How a delivery moves through the inbox); update it in the same change.
	defaultDurableWebhookLeaseDuration = 1 * time.Minute
)

// Handler processes GitHub webhook events.
type Handler struct {
	service         *api.Service
	ghClients       github.ClientSet
	prPlanDiscovery prPlanDiscoveryCache

	// terminalReplans holds the re-plans after a terminal apply that this
	// server is running, so the apply's terminal refresh and its merge gate
	// request do not both start one for the same head.
	terminalReplansMu sync.Mutex
	terminalReplans   map[terminalReplanKey]struct{}

	// shardedPlans is the sharded plan cache every comment render this
	// handler starts shares; see shardedPlanCache. Nil (a Handler built
	// without its constructor) reads storage on every render.
	shardedPlans *shardedPlanCache

	// transientPlanRetryDelay overrides the pause before retrying a plan
	// request that failed with transient remote unavailability. Zero means
	// the package default.
	transientPlanRetryDelay time.Duration

	// terminalCheckRefreshTimeoutOverride overrides how long one terminal-apply
	// check refresh may take. Zero means terminalCheckRefreshTimeout.
	terminalCheckRefreshTimeoutOverride time.Duration

	// unpublishedOutcomeCursor is the apply row the next unpublished terminal
	// check reconciliation pass reads after, so applies whose outcome keeps
	// failing to publish cannot hold every pass while older ones leave the
	// lookback window. Zero starts from the first.
	unpublishedOutcomeCursor atomic.Int64

	// participantNudgeRefoldDelay overrides the pause before the second
	// aggregate re-fold after a participant-comment nudge. Zero means the
	// package default.
	participantNudgeRefoldDelay time.Duration

	// participantRefoldDelayOverride overrides the backoff before each
	// self-scheduled aggregate re-fold armed while expected participants
	// remain unresolved. Test-only: when set it applies to every attempt.
	// Zero means the package backoff schedule.
	participantRefoldDelayOverride time.Duration

	// participantRefoldAttempts tracks, per repo#pr, how many self-scheduled
	// aggregate re-folds have been armed while expected participants remain
	// unresolved. Bounded by maxParticipantRefoldAttempts and cleared when a
	// fold resolves every participant. Guarded by participantRefoldMu.
	participantRefoldMu       sync.Mutex
	participantRefoldAttempts map[string]int

	// webhookSecretsByApp maps each configured App's logical name to its
	// HMAC webhook secret. In legacy single-App mode there is exactly one
	// entry under defaultAppName. In multi-App mode there is one entry per
	// configured App.
	webhookSecretsByApp map[string][]byte

	// webhookAppByID maps the App ID GitHub sends in the
	// X-GitHub-Hook-Installation-Target-ID header to the configured App's
	// logical name. Non-nil enables multi-App dispatch: the handler
	// requires the header, looks up the App by ID, and verifies HMAC
	// against that App's secret only. Nil/empty preserves legacy
	// single-secret behavior.
	webhookAppByID map[int64]string

	// repoWebhookSecret, when non-empty, enables repository-level webhook
	// dispatch: deliveries with target type "repository" are HMAC-verified
	// against this secret and their App installation is resolved per repo
	// (such deliveries carry no installation id in the payload). Empty
	// disables repo-webhook dispatch and leaves the App-webhook paths
	// (single- and multi-App) unchanged.
	repoWebhookSecret []byte

	// previousWebhookSecretsByApp and previousRepoWebhookSecret hold the
	// secrets being rotated out, keyed like webhookSecretsByApp. A delivery
	// that fails verification against the current secret is accepted when it
	// verifies against the previous one, so a rotation does not refuse the
	// deliveries GitHub still signs with the old secret. Empty when no
	// rotation is in progress.
	previousWebhookSecretsByApp map[string][]byte
	previousRepoWebhookSecret   []byte

	// insecureSkipSignatureVerification is the explicit opt-in to accept
	// unsigned deliveries in single-App mode when no webhook secret is
	// configured. Set by WithInsecureSkipSignatureVerification.
	insecureSkipSignatureVerification bool

	durableWebhookDispatch      bool
	durableWebhookDriverCount   int
	durableWebhookPollInterval  time.Duration
	durableWebhookLeaseDuration time.Duration
	durableWebhookMu            sync.Mutex
	durableWebhookStop          chan struct{}
	durableWebhookCancel        context.CancelFunc
	durableWebhookWake          chan struct{}
	durableWebhookWg            sync.WaitGroup
	// durableWebhookClaims holds the log identity of every delivery this
	// process's drivers currently have claimed, so a shutdown drain that
	// expires can name the inbox rows it walked away from rather than only
	// counting them. It has a lock of its own because the drivers write it on
	// every claim, while durableWebhookMu guards the dispatch lifecycle.
	durableWebhookClaimMu sync.Mutex
	durableWebhookClaims  map[string][]any
	// durableWebhookProcessOverride is a test seam that replaces
	// processDurableWebhookEvent so driver finish-path behavior (for example
	// refusing to complete a delivery after lease loss) can be exercised
	// deterministically. Production code never sets it.
	durableWebhookProcessOverride func(ctx context.Context, event *storage.WebhookEvent) (retry bool, err error)
	// durableWebhookRetryJitterOverride is a test seam that replaces
	// durableWebhookRetryJitter so the random spread on a retry wait is
	// deterministic. Production code never sets it.
	durableWebhookRetryJitterOverride func(limit time.Duration) time.Duration

	// inProcessWebhookCount tracks the detached goSafe goroutines that
	// non-durable event paths (issue_comment, participant_nudge, check_run,
	// push, and the legacy pull_request branches) launch after acking 200. The
	// request handler returns immediately, so the HTTP server's own graceful
	// shutdown does not wait for this work; DrainInProcessWebhookWork does, so a
	// deploy drains already-acked work instead of dropping it.
	//
	// The drain is transitive over work chains: tracked work often spawns more
	// goSafe work while it runs (for example handleMultiEnvPlan ->
	// acknowledgeCommand -> goSafe(add eyes reaction)). Registration is allowed
	// to continue during the drain as long as the count is provably nonzero — a
	// child of tracked work always registers while its parent is still counted,
	// so the drain waits for the whole chain. Only truly-fresh work that arrives
	// when the count is zero (the delayed time.AfterFunc timer case, which can
	// fire after the drain has already reached empty) runs untracked, which
	// bounds the drain so late timers cannot keep it alive forever.
	//
	// inProcessWebhookMu guards the count, the draining flag, and the
	// inProcessWebhookDrained signal so registration and the drain's
	// zero-count check are mutually consistent.
	inProcessWebhookMu       sync.Mutex
	inProcessWebhookDraining bool
	inProcessWebhookCount    int
	// inProcessWebhookDrained is created by DrainInProcessWebhookWork when it
	// begins waiting on in-flight work and closed by the goroutine that drops
	// the count to zero. Nil when no drain is waiting.
	inProcessWebhookDrained chan struct{}

	webhookReconciler         bool
	webhookReconcileSynthesis bool
	webhookReconcileInterval  time.Duration
	webhookReconcileLookback  time.Duration
	webhookReconcileGrace     time.Duration
	webhookReconcileMaxPages  int
	webhookReconcileScanClaim time.Duration

	checkSuiteRecovery      bool
	checkSuiteRecoveryGrace time.Duration

	// synchronizeQuietPeriod defers each durable synchronize delivery by this
	// long after receipt, so a later push in the same burst supersedes it
	// before it plans. Zero dispatches synchronize deliveries immediately.
	synchronizeQuietPeriod time.Duration

	// Merge gate processor lifecycle (see merge_gate.go). The intervals
	// have package defaults set at construction; tests override them directly.
	mergeGatePollInterval  time.Duration
	mergeGateLeaseDuration time.Duration
	mergeGateSweepLookback time.Duration
	// mergeGateSweepFloorCandidate is the sweep floor this server stores when
	// it finds none: the time the handler was built. The server builds the
	// handler before its operator starts, so every apply this server completes
	// completes at or after it, however many passes it takes to store it.
	mergeGateSweepFloorCandidate time.Time
	mergeGateMu                  sync.Mutex
	mergeGateStop                chan struct{}
	mergeGateCancel              context.CancelFunc
	mergeGateWg                  sync.WaitGroup
	// mergeGateKick wakes the driver to run a pass now instead of waiting
	// for the next poll tick; buffered so one pending kick coalesces any
	// number of concurrent recordings.
	mergeGateKick chan struct{}
	// mergeGatePRChanges remembers which databases each PR head changes, so
	// merge gate fan-outs discover a sibling's files once per head.
	mergeGatePRChanges *prChangesCache

	logger                     *slog.Logger
	priorEnvCheckMaxAttempts   int
	priorEnvCheckRetryInterval time.Duration
}

// HandlerOption configures optional Handler behavior at construction. Options
// are variadic and backward-compatible: existing callers that pass none are
// unaffected.
type HandlerOption func(*Handler)

// WithRepoWebhookSecret enables repository-level webhook dispatch by setting the
// HMAC secret used to verify repository-targeted deliveries. Empty is a no-op.
func WithRepoWebhookSecret(secret []byte) HandlerOption {
	return func(h *Handler) {
		if len(secret) > 0 {
			h.repoWebhookSecret = secret
		}
	}
}

// WithPreviousWebhookSecrets sets the App webhook secrets being rotated out,
// keyed by App logical name like the current secrets (defaultAppName in
// single-App mode). A delivery signed with one of them is accepted alongside
// one signed with the current secret. Empty entries are ignored.
func WithPreviousWebhookSecrets(secretsByApp map[string][]byte) HandlerOption {
	return func(h *Handler) {
		for name, secret := range secretsByApp {
			if len(secret) == 0 {
				continue
			}
			if h.previousWebhookSecretsByApp == nil {
				h.previousWebhookSecretsByApp = make(map[string][]byte, len(secretsByApp))
			}
			h.previousWebhookSecretsByApp[name] = secret
		}
	}
}

// WithPreviousWebhookSecret sets the App webhook secret being rotated out in
// single-App mode. Empty is a no-op.
func WithPreviousWebhookSecret(secret []byte) HandlerOption {
	return WithPreviousWebhookSecrets(map[string][]byte{defaultAppName: secret})
}

// WithPreviousRepoWebhookSecret sets the repo-webhook secret being rotated
// out. A repository-targeted delivery signed with it is accepted alongside one
// signed with the current repo-webhook secret. Empty is a no-op.
func WithPreviousRepoWebhookSecret(secret []byte) HandlerOption {
	return func(h *Handler) {
		if len(secret) > 0 {
			h.previousRepoWebhookSecret = secret
		}
	}
}

// WithInsecureSkipSignatureVerification states that this handler is meant to
// accept unsigned deliveries when no webhook secret is configured. It is for
// tests and local harnesses only; a deployment that receives deliveries from
// GitHub must configure a webhook secret instead. Without a secret and without
// this option, the handler refuses every delivery.
func WithInsecureSkipSignatureVerification() HandlerOption {
	return func(h *Handler) {
		h.insecureSkipSignatureVerification = true
	}
}

// WithDurableWebhookDispatch enables the durable webhook inbox path for events
// that have been moved out of the request path. Unsupported events keep using
// their existing synchronous or fire-and-forget handlers.
func WithDurableWebhookDispatch() HandlerOption {
	return func(h *Handler) {
		h.durableWebhookDispatch = true
	}
}

// WithWebhookReconciler enables the webhook reconciliation loop. It does two
// things per pass: (1) an active stuck-processing sweep that terminalizes inbox
// rows wedged past the attempt cap so they emit failures and become
// redeliverable, and (2) a scan of recently updated open PRs in registered
// repositories that detects PR heads with no corresponding inbox delivery. The
// missing-delivery scan is report-only unless WithWebhookReconcileSynthesis is
// also set. It takes effect alongside WithDurableWebhookDispatch, whose
// lifecycle it shares.
func WithWebhookReconciler() HandlerOption {
	return func(h *Handler) {
		h.webhookReconciler = true
	}
}

// WithWebhookReconcileSynthesis makes the reconciler's missing-delivery scan
// enforcing: for each open PR head that no inbox delivery covers it
// synthesizes a pull_request-equivalent inbox row (deterministic delivery GUID derived from
// repo, PR, and head SHA; naturally deduped per head) that the durable
// dispatcher plans through the ordinary auto-plan flow. Without this option
// the scan only reports misses. It takes effect only alongside
// WithWebhookReconciler.
func WithWebhookReconcileSynthesis() HandlerOption {
	return func(h *Handler) {
		h.webhookReconcileSynthesis = true
	}
}

// WithWebhookReconcileScanBounds sizes the reconciler's missing-delivery scan:
// maxPages is the per-repository page budget of one reconcile pass and
// lookback is how far back in update time the scan covers. Raising the budget
// or shortening the lookback is the remedy when the scan is chronically
// truncated (see the reconcile_scan_truncated_total metric). A budget below
// MinWebhookReconcileMaxPages or a non-positive lookback leaves the
// corresponding default in place.
func WithWebhookReconcileScanBounds(maxPages int, lookback time.Duration) HandlerOption {
	return func(h *Handler) {
		if maxPages >= MinWebhookReconcileMaxPages {
			h.webhookReconcileMaxPages = maxPages
		}
		if lookback > 0 {
			h.webhookReconcileLookback = lookback
		}
	}
}

// WithCheckSuiteRecovery feeds check_suite.requested deliveries into the
// durable inbox as a redundant convergence signal: each is enqueued with a
// not-before time (the recovery grace) and, once claimable, synthesizes a
// recovery delivery for any open PR still at the suite head whose auto-plan
// coverage is missing. It takes effect only alongside
// WithDurableWebhookDispatch; without that, check_suite deliveries are
// acknowledged and ignored.
func WithCheckSuiteRecovery() HandlerOption {
	return func(h *Handler) {
		h.checkSuiteRecovery = true
	}
}

// DefaultSynchronizeQuietPeriod is the quiet period the server gives a
// durable synchronize delivery when the operator does not set one. It is long
// enough to cover the pushes of one stacked-branch rebase or a quick series of
// fix-up commits, and short enough that a lone push is planned promptly.
const DefaultSynchronizeQuietPeriod = 15 * time.Second

// WithSynchronizeQuietPeriod defers every durable pull_request synchronize
// delivery until the quiet period after its receipt has passed. A push that
// follows within the window is in the inbox by the time the earlier delivery
// is claimed, so the earlier delivery is superseded at claim time, once the
// live PR confirms its head is no longer current, and only the newest head of
// a burst is planned. Opened and reopened deliveries are never deferred. A
// non-positive period is a no-op, leaving synchronize deliveries immediately
// claimable. It takes effect only alongside WithDurableWebhookDispatch.
func WithSynchronizeQuietPeriod(period time.Duration) HandlerOption {
	return func(h *Handler) {
		if period > 0 {
			h.synchronizeQuietPeriod = period
		}
	}
}

// NewHandler creates a new webhook handler for the legacy single-App
// configuration. The provided factory is registered in the internal
// ClientSet under the "default" App name so per-repo client resolution
// works uniformly with the multi-App path used by NewHandlerWithDispatch.
func NewHandler(service *api.Service, ghClient github.GitHubClientFactory, webhookSecret []byte, logger *slog.Logger, opts ...HandlerOption) *Handler {
	return NewHandlerWithClientSet(service, github.NewSingleClientSet(defaultAppName, ghClient), webhookSecret, logger, opts...)
}

// NewHandlerWithClientSet creates a new webhook handler from an
// already-built single-App ClientSet. The provided webhook secret is
// associated with the defaultAppName entry and verified directly on every
// request (legacy single-secret mode).
func NewHandlerWithClientSet(service *api.Service, ghClients github.ClientSet, webhookSecret []byte, logger *slog.Logger, opts ...HandlerOption) *Handler {
	secrets := map[string][]byte{}
	if len(webhookSecret) > 0 {
		secrets[defaultAppName] = webhookSecret
	}
	return NewHandlerWithDispatch(service, ghClients, secrets, nil, logger, opts...)
}

// NewHandlerWithDispatch creates a new webhook handler with header-keyed
// multi-App dispatch. webhookSecretsByApp must contain an entry per
// configured App keyed by logical name; webhookAppByID maps the App ID
// carried in the X-GitHub-Hook-Installation-Target-ID header to that name.
//
// Pass a non-empty webhookAppByID to enable multi-App dispatch: the
// handler will require the header, reject unknown App IDs, and HMAC-verify
// against the resolved App's secret only. Pass an empty/nil webhookAppByID
// for legacy single-secret behavior (used internally by NewHandler).
func NewHandlerWithDispatch(service *api.Service, ghClients github.ClientSet, webhookSecretsByApp map[string][]byte, webhookAppByID map[int64]string, logger *slog.Logger, opts ...HandlerOption) *Handler {
	h := &Handler{
		service:                      service,
		ghClients:                    ghClients,
		webhookSecretsByApp:          maps.Clone(webhookSecretsByApp),
		webhookAppByID:               maps.Clone(webhookAppByID),
		logger:                       logger,
		durableWebhookPollInterval:   defaultDurableWebhookPollInterval,
		durableWebhookLeaseDuration:  defaultDurableWebhookLeaseDuration,
		webhookReconcileInterval:     defaultWebhookReconcileInterval,
		webhookReconcileLookback:     defaultWebhookReconcileLookback,
		webhookReconcileGrace:        defaultWebhookReconcileGrace,
		webhookReconcileMaxPages:     defaultWebhookReconcileMaxPages,
		mergeGatePollInterval:        defaultMergeGatePollInterval,
		mergeGateLeaseDuration:       defaultMergeGateLeaseDuration,
		mergeGateSweepLookback:       defaultMergeGateSweepLookback,
		mergeGateSweepFloorCandidate: time.Now().UTC().Truncate(time.Second),
		mergeGateKick:                make(chan struct{}, 1),
		mergeGatePRChanges:           newPRChangesCache(),
		webhookReconcileScanClaim:    defaultWebhookReconcileScanClaim,
		checkSuiteRecoveryGrace:      defaultCheckSuiteRecoveryGrace,
		priorEnvCheckMaxAttempts:     defaultPriorEnvCheckMaxAttempts,
		priorEnvCheckRetryInterval:   defaultPriorEnvCheckRetryInterval,
		shardedPlans:                 newShardedPlanCache(),
	}
	for _, opt := range opts {
		opt(h)
	}
	h.warnIgnoredPreviousSecrets()

	// Register recovery callback so the operator can attach comment observers
	// before resuming recovered applies.
	if service != nil {
		service.OnApplyRecovered = func(apply *storage.Apply) {
			if apply.Repository == "" || apply.PullRequest == 0 || apply.InstallationID == 0 {
				return
			}
			factory, err := h.factoryForRepo(apply.Repository)
			if err != nil {
				logger.Error("recovered apply skipped: cannot resolve GitHub App client",
					"apply_id", apply.ApplyIdentifier,
					"repo", apply.Repository,
					"pr", apply.PullRequest,
					"error", err)
				return
			}
			logger.Info("setting comment observer for recovered apply",
				"apply_id", apply.ApplyIdentifier,
				"repo", apply.Repository,
				"pr", apply.PullRequest)
			cfg := h.commentObserverConfig(factory, apply.Repository, apply.PullRequest, apply.InstallationID)
			cfg.ApplyID = apply.ID
			cfg.ApplyLease = apply.Lease()
			cfg.OnTerminalHook = func(a *storage.Apply) {
				h.refreshChecksForTerminalApply(context.Background(), a, "recovered apply")
			}
			service.SetApplyObserver(apply.Database, apply.Deployment, apply.Environment, apply.ID, NewCommentObserver(cfg))
		}

		// A stopped apply's Check Run says it is stopped. When a driver claims
		// it again, republish the aggregate so the run follows the apply back
		// to in progress. The publish runs off the drive's goroutine on a copy
		// of the apply: the drive mutates its own copy as it runs, and it must
		// not wait on GitHub before the copy starts again.
		service.OnStoppedApplyClaimed = func(apply *storage.Apply) {
			if apply.Repository == "" || apply.PullRequest == 0 || apply.InstallationID == 0 {
				logger.Debug("stopped apply claimed; no Check Run to refresh: apply has no GitHub destination",
					"apply_id", apply.ApplyIdentifier,
					"database", apply.Database,
					"environment", apply.Environment)
				return
			}
			claimed := *apply
			h.goSafe(claimed.Repository, claimed.PullRequest, claimed.InstallationID, "", func() {
				h.republishAggregateForHeldCheck(context.Background(), &claimed, "stopped apply claimed")
			})
		}

		// A stop that withdraws a queued start leaves the apply stopped, so no
		// drive runs to update the PR; tell it the start was withdrawn.
		service.OnPRSchemaAdmission = h.admitPRSchemaDispatch
		service.OnQueuedStartWithdrawn = h.reportQueuedStartWithdrawn

		// Register the aggregate terminal-summary callback, invoked by the
		// operator that won the aggregate projection CAS and by the
		// retryable-expiry pass for each apply it settles. A multi-operation apply
		// suppresses the per-driver observer, so this is its only summary
		// publisher; a single-operation apply reaches it from paths with no live
		// observer (stop reconciliation), where the summary-marker claim keeps
		// the publish exactly-once against any observer still alive.
		service.OnApplyTerminalSummary = func(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) error {
			if apply.Repository == "" || apply.PullRequest == 0 || apply.InstallationID == 0 {
				logger.Debug("aggregate terminal summary skipped: apply has no GitHub destination",
					"apply_id", apply.ApplyIdentifier,
					"database", apply.Database,
					"environment", apply.Environment)
				return nil
			}
			factory, err := h.factoryForRepo(apply.Repository)
			if err != nil {
				return fmt.Errorf("resolve GitHub App client for aggregate terminal summary of apply %s repo %s pr %d: %w",
					apply.ApplyIdentifier, apply.Repository, apply.PullRequest, err)
			}
			logger.Info("publishing aggregate terminal summary",
				"apply_id", apply.ApplyIdentifier,
				"repo", apply.Repository,
				"pr", apply.PullRequest,
				"state", apply.State)
			cfg := h.commentObserverConfig(factory, apply.Repository, apply.PullRequest, apply.InstallationID)
			cfg.ApplyID = apply.ID
			cfg.OnTerminalHook = func(a *storage.Apply) {
				h.refreshChecksForTerminalApply(context.Background(), a, "aggregate terminal apply")
			}
			obs := NewAggregateTerminalCommentObserver(cfg)
			obs.OnTerminal(apply, tasks)
			return nil
		}

		service.OnRestoreOnlyRollbackStored = h.refreshRestoreOnlyRollbackCheck

		// Wake the merge gate processor as soon as a drive tail records a
		// request, so sibling PR checks re-plan without waiting for the next
		// poll tick. The durable request row stays the source of truth: a
		// kick lost to a pod boundary only costs poll latency.
		service.OnMergeGateRecorded = h.KickMergeGate
	}

	return h
}

// terminalCheckRefreshTimeout bounds one terminal-apply check refresh: the
// stored check write, the PR head read, and the aggregate Check Run publish.
// The observer hooks that call it run on an apply's drive path with no deadline
// of their own. Each GitHub request has its own limit, but a refresh makes
// several in a row and its storage calls have none, so without this bound a
// slow GitHub or an unresponsive storage call would hold that path for as long
// as they take.
//
// A refresh cut short fails closed, and what retries it depends on where the
// cut falls. Before the stored check write is confirmed, the stored check stays
// in progress: merge stays blocked and terminal check reconciliation retries
// the refresh. After it, the stored check is complete, so reconciliation no
// longer finds the apply, and the Check Run keeps showing the apply as running.
// That also blocks merge, and it lasts until the aggregate is folded again: a
// fold that fails arms a bounded re-fold on an aggregate leader or an
// environment-scoped deployment, and anywhere else the Check Run waits for the
// next event on the PR.
//
// The bound applies to each apply, so a terminal check reconciliation pass
// waits at most this long on one stuck apply before moving to the next. A pass
// in which every apply is stuck still takes this long for each of them.
//
// The bound is deliberately shorter than the longest the GitHub client could
// spend on the refresh's requests if each one used its own limit and every
// retry the client allows. The client's retries give way to the caller's
// deadline by design, and the aggregate re-fold, which makes the same head read
// and fold, runs under a shorter deadline than this one. A longer bound would
// hold the drive path, and each apply of a reconciliation pass, for that much
// longer while GitHub is slow.
const terminalCheckRefreshTimeout = time.Minute

// errTerminalCheckRefreshTimedOut is the cause of a refresh context that ended
// at the refresh's own deadline, as opposed to one its caller ended.
var errTerminalCheckRefreshTimedOut = errors.New("terminal check refresh reached its deadline")

// terminalRefreshFailure is why a terminal check refresh failed, as far as it
// says how GitHub is treating the requests of the apply's installation. The
// reconciliation stages use it to decide when to stop sending that
// installation's remaining rows for the rest of a pass.
type terminalRefreshFailure uint8

const (
	// terminalRefreshNoGitHubFailure is a refresh that finished, or failed for
	// a reason that says nothing about the installation's requests: GitHub
	// rejected this one request, storage failed, or the caller ended it.
	terminalRefreshNoGitHubFailure terminalRefreshFailure = iota
	// terminalRefreshReachedDeadline is a refresh its own deadline ended.
	terminalRefreshReachedDeadline
	// terminalRefreshRateLimited is a refresh GitHub refused under a primary
	// or secondary rate limit.
	terminalRefreshRateLimited
	// terminalRefreshGitHubUnavailable is a refresh whose GitHub request
	// failed as unavailable, such as a 5xx answer, after the client's retries.
	terminalRefreshGitHubUnavailable
)

// String names the failure in logs.
func (f terminalRefreshFailure) String() string {
	switch f {
	case terminalRefreshNoGitHubFailure:
		return "none"
	case terminalRefreshReachedDeadline:
		return "refresh_deadline"
	case terminalRefreshRateLimited:
		return "rate_limited"
	case terminalRefreshGitHubUnavailable:
		return "github_unavailable"
	default:
		return "unknown"
	}
}

// githubRequestFailure classifies err, the error of a GitHub request a
// terminal refresh made under ctx. A request that failed because ctx ended
// says nothing about GitHub: terminalRefreshEnd names a refresh whose own
// deadline ended it.
func githubRequestFailure(ctx context.Context, err error) terminalRefreshFailure {
	switch {
	case err == nil, ctx.Err() != nil:
		return terminalRefreshNoGitHubFailure
	case github.IsRateLimitError(err):
		return terminalRefreshRateLimited
	case github.IsUnavailableError(err):
		return terminalRefreshGitHubUnavailable
	default:
		return terminalRefreshNoGitHubFailure
	}
}

// terminalRefreshEnd returns the failure a refresh that ran under ctx reports,
// given the failure its GitHub requests reported. A refresh its own deadline
// ended reached the deadline, whatever its last request reported.
func terminalRefreshEnd(ctx context.Context, failure terminalRefreshFailure) terminalRefreshFailure {
	if errors.Is(context.Cause(ctx), errTerminalCheckRefreshTimedOut) {
		return terminalRefreshReachedDeadline
	}
	return failure
}

// What a terminal check refresh that reached its deadline leaves on the PR,
// by how far it got.
const (
	terminalCheckRefreshCutBeforeStoredCheck = "terminal check refresh reached its deadline before the stored check write was confirmed. Stored check state still in progress blocks merge and is retried by terminal check reconciliation"
	terminalCheckRefreshCutAfterStoredCheck  = "terminal check refresh reached its deadline after stored check state was completed. A Check Run still showing the apply as running blocks merge until terminal check reconciliation publishes the stored outcome or the aggregate is folded again"
	terminalCheckRefreshCutOnStoppedApply    = "terminal check refresh reached its deadline while republishing a stopped apply's Check Run. The stored check stays in progress and blocks merge, and a Check Run still showing the apply as running is corrected when the aggregate is folded again"
)

func (h *Handler) terminalCheckRefreshDeadline() time.Duration {
	if h.terminalCheckRefreshTimeoutOverride > 0 {
		return h.terminalCheckRefreshTimeoutOverride
	}
	return terminalCheckRefreshTimeout
}

// warnIfTerminalCheckRefreshTimedOut logs outcome when the refresh's own
// deadline ended ctx. Each step a cut-short refresh fails logs its own error,
// but none of them says the deadline was the cause or what the PR is left
// showing. storedCheckCompleted reports whether the stored check write landed.
func (h *Handler) warnIfTerminalCheckRefreshTimedOut(ctx context.Context, a *storage.Apply, logCtx, outcome string, storedCheckCompleted bool) {
	if errors.Is(context.Cause(ctx), errTerminalCheckRefreshTimedOut) {
		h.logger.Warn(outcome, append(a.LogAttrs(),
			"context", logCtx,
			"deadline", h.terminalCheckRefreshDeadline(),
			"stored_check_completed", storedCheckCompleted)...)
	}
}

// refreshChecksForTerminalApply updates the stored check record for a terminal
// apply result and refreshes the GitHub aggregate Check Run. It drives every
// identifier and side effect from the apply it is handed so logs and check
// updates never mix fields from two apply instances. logCtx names the caller
// (e.g. "recovered apply") so operators can tell which path refreshed the check.
// It reports why the refresh failed, when GitHub or the refresh's own deadline
// is the reason.
func (h *Handler) refreshChecksForTerminalApply(ctx context.Context, a *storage.Apply, logCtx string) (failure terminalRefreshFailure) {
	ctx, cancel := context.WithTimeoutCause(ctx, h.terminalCheckRefreshDeadline(), errTerminalCheckRefreshTimedOut)
	defer cancel()
	defer func() { failure = terminalRefreshEnd(ctx, failure) }()
	fields := applyCheckLogFields(a, logCtx)
	updated, err := h.updateCheckRecordForApplyResult(ctx, a.Repository, a.PullRequest, a)
	if err != nil {
		h.logger.Error("observer: failed to update check record for terminal apply",
			append(fields(), "error", err)...)
		h.warnIfTerminalCheckRefreshTimedOut(ctx, a, logCtx, terminalCheckRefreshCutBeforeStoredCheck, false)
		return
	}
	if state.IsState(a.State, state.Apply.Stopped) {
		// A stopped apply leaves its stored check in_progress, so the write
		// above changes nothing, but the Check Run still says the apply is
		// running. Republish it so the PR shows the apply as stopped while merge
		// stays blocked. No re-plan follows: the stopped apply still holds its
		// check, so a plan for a newer head would be refused until the apply is
		// started or cancelled.
		failure = h.republishAggregateForHeldCheck(ctx, a, logCtx)
		h.warnIfTerminalCheckRefreshTimedOut(ctx, a, logCtx, terminalCheckRefreshCutOnStoppedApply, false)
		return failure
	}
	if !updated {
		h.logger.Debug("observer: skipping aggregate check update for terminal apply, apply no longer owns check state",
			fields()...)
		return
	}
	return h.publishTerminalApplyOutcome(ctx, a, logCtx, fields)
}

// refreshRestoreOnlyRollbackCheck refreshes the PR check of a rollback whose
// only work was restoring tables. Its apply is stored already completed, so no
// drive runs the terminal refresh that leaves a completed rollback's check
// action_required (MG-7); this runs it, off the request's goroutine on a copy
// of the apply.
func (h *Handler) refreshRestoreOnlyRollbackCheck(apply *storage.Apply) {
	if !applyHasGitHubDestination(apply) {
		h.logger.Debug("restore-only rollback stored; no Check Run to refresh: apply has no GitHub destination",
			apply.LogAttrs()...)
		return
	}
	stored := *apply
	h.goSafe(stored.Repository, stored.PullRequest, stored.InstallationID, "", func() {
		h.refreshChecksForTerminalApply(context.Background(), &stored, "restore-only rollback")
	})
}

// applyHasGitHubDestination reports whether apply names the pull request, and
// the installation that reaches it, whose Check Run a refresh publishes to.
func applyHasGitHubDestination(apply *storage.Apply) bool {
	return apply.Repository != "" && apply.PullRequest != 0 && apply.InstallationID != 0
}

// republishTerminalApplyOutcome publishes the outcome a terminal apply already
// stored, for a check whose GitHub Check Run was never shown it. The stored
// check state is not written: the publish is the same aggregate fold every
// terminal refresh runs, so it shows only what stored check state says. It runs
// under the terminal refresh's deadline, and a publish that fails again leaves
// the row's outcome publish token set for the next reconciliation pass. It
// reports why the publish failed, when GitHub or the refresh's own deadline is
// the reason.
func (h *Handler) republishTerminalApplyOutcome(ctx context.Context, a *storage.Apply, logCtx string) terminalRefreshFailure {
	ctx, cancel := context.WithTimeoutCause(ctx, h.terminalCheckRefreshDeadline(), errTerminalCheckRefreshTimedOut)
	defer cancel()
	failure := h.publishTerminalApplyOutcome(ctx, a, logCtx, applyCheckLogFields(a, logCtx))
	return terminalRefreshEnd(ctx, failure)
}

// publishTerminalApplyOutcome publishes a terminal apply's stored outcome on
// the PR's aggregate Check Run, then re-plans the PR when its head moved while
// the apply held the check. A PR that closed while the apply ran is cleaned up
// instead: its close kept the lock and check state for this apply, and nothing
// else runs the cleanup again once the apply settles. It returns why the
// aggregate publish failed, as publishApplyAggregate reports it.
func (h *Handler) publishTerminalApplyOutcome(ctx context.Context, a *storage.Apply, logCtx string, fields func() []any) terminalRefreshFailure {
	checkRecord, prInfo, published, shown, failure := h.publishApplyAggregate(ctx, a, fields, false)
	h.warnIfTerminalCheckRefreshTimedOut(ctx, a, logCtx, terminalCheckRefreshCutAfterStoredCheck, true)
	if !published || prInfo == nil {
		return failure
	}
	if prInfo.IsClosed() {
		h.settleClosedPRAfterTerminalApply(ctx, a, prInfo, checkRecord, shown, fields)
		return failure
	}
	h.replanAfterTerminalApply(a, checkRecord, prInfo)
	return failure
}

// settleClosedPRAfterTerminalApply runs the close cleanup for a closed PR once
// nothing it deletes is still needed, and then records the apply's outcome as
// published. An outcome still owed a publish waits: a merged close deletes the
// apply's row, and with it the record that reconciliation must publish the
// outcome again. The outcome stays owed until the cleanup succeeds, so terminal
// check reconciliation runs a failed cleanup again with its next publish.
func (h *Handler) settleClosedPRAfterTerminalApply(ctx context.Context, a *storage.Apply, prInfo *github.PullRequestInfo, checkRecord *storage.Check, shown bool, fields func() []any) {
	owed := checkRecord.OutcomePublishToken != ""
	if owed && !shown {
		h.logger.Info("close cleanup after the PR's apply settled waits until the Check Run shows the apply's outcome; terminal check reconciliation publishes it again and then runs the cleanup",
			fields()...)
		return
	}
	if h.cleanupClosedPRAfterTerminalApply(ctx, a, prInfo) && owed {
		h.clearOutcomePublishToken(ctx, checkRecord, fields)
	}
}

// cleanupClosedPRAfterTerminalApply runs the close cleanup for a PR that closed
// while a's apply was in flight, and reports whether it finished. Cleanup keeps
// a closed PR's stored check rows while any of its applies is non-terminal, and
// releases each database's lock once no apply of the PR holds that database.
// The close delivery does not run again, so each apply settling is when the
// retention that apply caused can end. It is the same pass the close delivery
// runs: it acts on a live read of the PR, and is safe to run on several pods
// or beside a redelivered close. A cleanup that fails can leave part of the
// PR's locks and check state behind.
func (h *Handler) cleanupClosedPRAfterTerminalApply(ctx context.Context, a *storage.Apply, prInfo *github.PullRequestInfo) bool {
	logFields := append(a.LogAttrs(), "pr_merged", prInfo.Merged)
	ran, err := h.runPRCloseCleanup(ctx, a.Repository, a.PullRequest, a.InstallationID, prInfo.Merged)
	switch {
	case err != nil:
		h.logger.Warn("close cleanup after the PR's apply settled did not finish, so some of the PR's locks and stored check state may remain; terminal check reconciliation runs it again while the apply's outcome is owed a publish",
			append(logFields, "error", err)...)
		return false
	case !ran:
		h.logger.Info("close cleanup after the PR's apply settled skipped because the PR is open again",
			logFields...)
	default:
		h.logger.Info("ran close cleanup for a PR whose apply settled after it closed; the cleanup logs any lock or check state it kept for another apply",
			logFields...)
	}
	return true
}

// republishAggregateForHeldCheck republishes the aggregate Check Run for an
// apply that holds its stored check in_progress across a stop and a resume, so
// the Check Run follows the apply between stopped and running. The stored check
// state is not written. An apply whose check another apply has since claimed
// has nothing to show and is skipped. It returns why the publish failed, as
// publishApplyAggregate reports it.
func (h *Handler) republishAggregateForHeldCheck(ctx context.Context, a *storage.Apply, logCtx string) terminalRefreshFailure {
	_, _, _, _, failure := h.publishApplyAggregate(ctx, a, applyCheckLogFields(a, logCtx), true)
	return failure
}

// applyCheckLogFields returns the identifiers every apply check refresh logs.
func applyCheckLogFields(a *storage.Apply, logCtx string) func() []any {
	return func() []any {
		return []any{
			"apply_id", a.ApplyIdentifier,
			"repo", a.Repository,
			"pr", a.PullRequest,
			"database", a.Database,
			"environment", a.Environment,
			"context", logCtx,
		}
	}
}

// publishApplyAggregate republishes the aggregate Check Run for the PR apply a
// belongs to, on the commit the PR is gated on. It returns the stored check
// state and the PR head it read, so a terminal refresh can decide whether a
// re-plan is owed; prInfo is nil when the head could not be read and the
// publish fell back to the apply's own commit. ownedOnly skips the publish when
// the stored check state belongs to another apply. published is false when
// nothing was published, and shown reports whether the Check Run now shows the
// stored outcome. The outcome publishes even when the PR closes while it is
// being published, since it reports what the apply did (MG-11). On a closed PR
// the outcome publish token stays set even when the outcome is shown: the
// terminal refresh clears it once the close cleanup succeeds. failure is why
// the publish failed when a GitHub request it made says why, so a
// reconciliation pass can stop sending an installation's requests that GitHub
// is refusing or not answering.
func (h *Handler) publishApplyAggregate(ctx context.Context, a *storage.Apply, fields func() []any, ownedOnly bool) (checkRecord *storage.Check, prInfo *github.PullRequestInfo, published, shown bool, failure terminalRefreshFailure) {
	ctx = withApplyOutcomePublication(ctx)
	ghInstClient, err := h.clientForRepo(a.Repository, a.InstallationID)
	if err != nil {
		h.logger.Warn("observer: aggregate check not refreshed for apply; cannot resolve GitHub App client",
			append(fields(), "error", err)...)
		return nil, nil, false, false, githubRequestFailure(ctx, err)
	}
	checkRecord, err = h.service.Storage().Checks().Get(ctx, a.Repository, a.PullRequest, a.Environment, a.DatabaseType, a.Database)
	if err != nil {
		h.logger.Warn("observer: aggregate check not refreshed for apply; failed to load stored check state",
			append(fields(), "error", err)...)
		return nil, nil, false, false, terminalRefreshNoGitHubFailure
	}
	if checkRecord == nil {
		h.logger.Debug("observer: no stored check state for apply; nothing to refresh",
			fields()...)
		return nil, nil, false, false, terminalRefreshNoGitHubFailure
	}
	if ownedOnly && checkRecord.ApplyID != a.ID {
		// Naming the owner costs a lookup, so it is paid only when the line is kept.
		if h.logger.Enabled(ctx, slog.LevelDebug) {
			h.logger.Debug("observer: skipping aggregate check update, another apply owns the stored check state",
				append(fields(), "check_apply_id", h.checkOwnerApplyID(ctx, checkRecord, nil))...)
		}
		return nil, nil, false, false, terminalRefreshNoGitHubFailure
	}
	// The stored row names the commit the apply started on. Which commit
	// carries the update, and whether a re-plan is owed, turn on where the PR
	// is now, so read the head uncached rather than trusting the row.
	prInfo, err = ghInstClient.FetchPullRequestNoCache(ctx, a.Repository, a.PullRequest)
	if err != nil {
		// The update still has to land somewhere, and the apply's own commit is
		// the only one left in hand. The fold makes its own read and publishes
		// there only while that commit is still the head; if it has moved, the
		// fold skips and this update is not recorded on any commit the PR is
		// gated on. Name the target so an operator can tell the two apart.
		// The row's outcome publish token stays set either way: without the
		// head, neither the commit the outcome landed on nor the re-plan is
		// settled, so terminal check reconciliation publishes it again.
		h.logger.Warn("apply's aggregate refresh targets the apply's commit and no re-plan is considered: could not read the PR head",
			append(fields(), "check_head_sha", checkRecord.HeadSHA, "error", err)...)
		h.updateAggregateCheck(ctx, ghInstClient, a.Repository, a.PullRequest, checkRecord.HeadSHA)
		return checkRecord, nil, true, false, githubRequestFailure(ctx, err)
	}
	shown, err = h.foldAggregateForApplyOutcome(publishHeadCtx(ctx, a, prInfo), ghInstClient, a.Repository, a.PullRequest, aggregatePublishSHA(checkRecord, prInfo), checkRecord.Environment)
	failure = githubRequestFailure(ctx, err)
	switch {
	case checkRecord.OutcomePublishToken == "":
		h.logger.Debug("observer: stored check state owes no outcome publish; nothing to clear", fields()...)
	case !shown:
		h.logger.Info("observer: aggregate fold left the Check Run without the stored outcome; terminal check reconciliation will publish it again",
			append(fields(), "check_id", checkRecord.ID)...)
	case prInfo.IsClosed():
		h.logger.Debug("observer: the closed PR's stored outcome stays owed a publish until its close cleanup succeeds, so reconciliation retries a cleanup that fails",
			append(fields(), "check_id", checkRecord.ID)...)
	default:
		h.clearOutcomePublishToken(ctx, checkRecord, fields)
	}
	return checkRecord, prInfo, true, shown, failure
}

// foldAggregateForApplyOutcome folds the PR's aggregate as updateAggregateCheck
// does, and reports whether the aggregate Check Run that gates environment now
// shows the stored check state the fold read: the fold wrote that Check Run,
// or SchemaBot deliberately gates nothing on the PR, so no fold ever will. A
// fold that failed, that stopped because it could not confirm the head is
// current, or that left the aggregate alone because a stored guard block holds
// it, reports false. err is the fold's error, when it failed.
func (h *Handler) foldAggregateForApplyOutcome(ctx context.Context, client *github.InstallationClient, repo string, pr int, headSHA, environment string) (bool, error) {
	foldCtx, publication := withAggregatePublication(ctx)
	followUp, err := h.updateAggregateCheckOnce(foldCtx, client, repo, pr, headSHA)
	// The follow-up can arm a re-fold that outlives this call, so it runs on
	// the context without the report.
	h.applyAggregateFoldFollowUp(ctx, client, repo, pr, headSHA, followUp)
	if err != nil {
		return false, fmt.Errorf("fold the aggregate to show an apply's outcome on %s#%d: %w", repo, pr, err)
	}
	return publication.shows(environment), nil
}

// clearOutcomePublishToken records that the aggregate Check Run now shows the
// outcome the stored check carried when it was read, so terminal check
// reconciliation does not publish it again. The token read with the row is the
// one cleared, so an outcome written since stays owed.
func (h *Handler) clearOutcomePublishToken(ctx context.Context, checkRecord *storage.Check, fields func() []any) {
	cleared, err := h.service.Storage().Checks().ClearOutcomePublishToken(ctx, checkRecord, checkRecord.OutcomePublishToken)
	if err != nil {
		h.logger.Warn("observer: aggregate Check Run published but the stored outcome is still marked unpublished; terminal check reconciliation will publish it again",
			append(fields(), "check_id", checkRecord.ID, "error", err)...)
		return
	}
	if !cleared {
		h.logger.Debug("observer: stored check outcome was rewritten after it was read; the newer outcome stays owed a publish",
			append(fields(), "check_id", checkRecord.ID)...)
	}
}

// publishHeadCtx seeds the fold's initial currency check from the head the
// terminal observer already read. The fold still re-verifies the head uncached
// immediately before publication, and configured publishers retry a moving head.
// An empty head seeds nothing, so the fold performs its own initial read.
func publishHeadCtx(ctx context.Context, a *storage.Apply, prInfo *github.PullRequestInfo) context.Context {
	if prInfo.HeadSHA == "" {
		return ctx
	}
	return withExpectedPRTarget(github.WithPRInfo(ctx, a.Repository, a.PullRequest, prInfo), a.Repository, a.PullRequest, prInfo)
}

// aggregatePublishSHA picks the commit a terminal apply's aggregate is
// published on.
//
// The stored row names the commit the apply started on. Publishing there once
// the PR head has moved puts the outcome on a Check Run GitHub no longer
// displays or gates, leaving the run an operator is actually looking at showing
// whatever it last said. It matters most for an apply that ends owing a
// reconciliation: no re-plan follows that one by design, so the publish is the
// only chance to state the block on the commit the PR is gated on.
//
// The stored commit stays the fallback for a head GitHub did not report,
// because an empty SHA is one the fold rejects outright rather than compares.
// It buys a publish only while the stored commit is still the head; past that
// the fold skips, so the fallback avoids an error rather than guaranteeing an
// outcome.
func aggregatePublishSHA(check *storage.Check, prInfo *github.PullRequestInfo) string {
	if prInfo.HeadSHA == "" {
		return check.HeadSHA
	}
	return prInfo.HeadSHA
}

// replanAfterTerminalApply re-plans a PR whose head moved while an apply held
// its check.
//
// A plan that ran during the apply was refused by the guard preserving
// in-progress apply-owned state, so the stored row is still recorded against
// the apply's commit. The aggregate holds a row recorded for another commit as
// blocking until results land for the current head, and nothing else produces
// them: a terminal apply writes the row it owned, not a plan for the newer
// commit. The apply settling is the first moment a plan for the current head
// can be stored, which is why the re-plan belongs here — without it the PR
// stays gated on a check no path will refresh.
//
// A terminal outcome that leaves the target owing an operator a reconciliation
// is deliberately left alone: a clean plan must not replace that block.
//
// prInfo is the caller's uncached read of the PR, shared with the commit the
// aggregate was just published on so both decisions see one head.
func (h *Handler) replanAfterTerminalApply(a *storage.Apply, check *storage.Check, prInfo *github.PullRequestInfo) {
	logFields := []any{
		"apply_id", a.ApplyIdentifier,
		"repo", a.Repository,
		"pr", a.PullRequest,
		"database", a.Database,
		"database_type", a.DatabaseType,
		"environment", a.Environment,
		"check_head_sha", check.HeadSHA,
		"head_sha", prInfo.HeadSHA,
		"check_apply_id", h.checkOwnerApplyID(context.Background(), check, []*storage.Apply{a}),
		"check_conclusion", check.Conclusion,
		"pr_state", prInfo.State,
	}
	if !replanOwedAfterTerminalApply(check, prInfo) {
		h.logger.Debug("no re-plan after terminal apply: the stored check owes a reconciliation, already covers the PR head, or the PR is closed",
			logFields...)
		return
	}
	if !pullRequestFacts(prInfo).FromTrustedSource() {
		// The new head is a commit no one the repository trusts has asked to
		// plan. The row recorded for the apply's commit keeps the aggregate
		// blocking until a maintainer comments `schemabot plan` (AZ-16).
		h.logger.Warn("no re-plan after terminal apply: the PR comes from a fork whose author is not an owner, member, or collaborator of the repository",
			append(logFields, "author", prInfo.User, "author_association", prInfo.AuthorAssociation, "head_repo", prInfo.HeadRepo)...)
		return
	}
	release, claimed := h.claimTerminalReplan(terminalReplanKey{
		repo: a.Repository, pr: a.PullRequest, database: a.Database, headSHA: prInfo.HeadSHA,
	})
	if !claimed {
		h.logger.Info("no re-plan after terminal apply: this server is already re-planning the database on the PR head",
			logFields...)
		return
	}
	started := false
	defer func() {
		if !started {
			release()
		}
	}()

	var expected prPlanDiscoveryKey
	if h.config().PRSchemaCapForRepo(a.Repository).Limit > 0 {
		expected = h.prPlanDiscoveryKey(a.Repository, a.PullRequest, prInfo)
	}
	admission, err := h.admitPRSchemaBeforeQueue(context.Background(), a.Repository, a.PullRequest, a.InstallationID, expected)
	if err != nil {
		if !isPRSchemaRefusal(err) {
			h.logger.Warn("could not verify PR database limit after apply", "repo", a.Repository, "pr", a.PullRequest, "error", err)
		}
		return
	}

	tenant := ""
	if config := h.service.Config(); config != nil {
		tenant = config.Tenant
	}
	h.logger.Info("re-planning after a terminal apply: the PR head moved while the apply held its check, so no plan result covers the current commit",
		logFields...)
	started = true
	h.goSafe(a.Repository, a.PullRequest, a.InstallationID, "", func() {
		defer release()
		// System-triggered: no actor to authorize. The stored check state it
		// writes is the whole point, and the plan comment posts only when the
		// push changed what the PR plans. It re-plans the one database the
		// settled apply held the check for.
		postPlanComment := h.replanPostsPlanComment(context.Background(), a, prInfo.HeadSHA)
		h.handleMultiEnvPlan(a.Repository, a.PullRequest, a.Database, tenant, a.InstallationID, "", "", true, 1, postPlanComment, 0, nil, admission)
	})
}

// terminalReplanKey names one re-plan after a terminal apply: the database it
// re-plans and the PR head it plans.
type terminalReplanKey struct {
	repo     string
	pr       int
	database string
	headSHA  string
}

// claimTerminalReplan claims the re-plan key for this server. It returns false
// when a re-plan with the same key is already running here; otherwise it
// returns the func that releases the claim once the re-plan finishes.
//
// The claim is per server. A re-plan on another server can still run for the
// same head. That costs one more plan for the apply, still a fixed cost per
// apply, and at worst a second plan comment for the same head.
func (h *Handler) claimTerminalReplan(key terminalReplanKey) (func(), bool) {
	h.terminalReplansMu.Lock()
	defer h.terminalReplansMu.Unlock()
	if _, running := h.terminalReplans[key]; running {
		return nil, false
	}
	if h.terminalReplans == nil {
		h.terminalReplans = map[terminalReplanKey]struct{}{}
	}
	h.terminalReplans[key] = struct{}{}
	return func() {
		h.terminalReplansMu.Lock()
		defer h.terminalReplansMu.Unlock()
		delete(h.terminalReplans, key)
	}, true
}

// replanPostsPlanComment reports whether the re-plan after a terminal apply
// posts its plan comment.
//
// It compares the new head with the commit the PR's visible plan comment
// rendered. That is usually the commit the apply started on, but a push during
// the apply that changed schema inputs has already posted a comment for its own
// head, even though the ownership guard kept its result out of the stored
// check state. A visible comment that already rendered the head, or one whose
// commit differs from the head only in files that are not schema inputs, stays:
// the operator asked for an apply, not for a plan. A push that changed schema
// inputs since that comment leaves the head planning something no comment has
// shown, such as dropping an index the apply just built, so the re-plan posts.
// When the visible comment or the range cannot be resolved it posts, so the PR
// never keeps a comment that may no longer describe what it plans.
func (h *Handler) replanPostsPlanComment(ctx context.Context, a *storage.Apply, headSHA string) bool {
	logFields := append(a.LogAttrs(), "head_sha", headSHA)
	visible, err := h.visiblePlanComment(ctx, a.Repository, a.PullRequest, a.Database, a.DatabaseType)
	if err != nil {
		h.logger.Warn("re-plan after terminal apply will post its plan comment because the visible plan comment could not be resolved",
			append(logFields, "error", err)...)
		return true
	}
	if visible == nil {
		h.logger.Info("re-plan after terminal apply will post its plan comment because no visible plan comment is tracked",
			logFields...)
		return true
	}
	if visible.HeadSHA == "" {
		h.logger.Info("re-plan after terminal apply will post its plan comment because the visible plan comment has no recorded head SHA",
			logFields...)
		return true
	}
	logFields = append(logFields, "plan_head_sha", visible.HeadSHA)
	if visible.HeadSHA == headSHA {
		h.logger.Info("re-plan after terminal apply keeps the visible plan comment while its outcome matches, because that comment already rendered the head",
			logFields...)
		return false
	}
	client, err := h.clientForRepo(a.Repository, a.InstallationID)
	if err != nil {
		h.logger.Warn("re-plan after terminal apply will post its plan comment because no GitHub client could compare the push",
			append(logFields, "error", err)...)
		return true
	}
	files, err := client.FetchChangedFilesBetween(ctx, a.Repository, visible.HeadSHA, headSHA)
	if err != nil {
		h.logger.Warn("re-plan after terminal apply will post its plan comment because the files changed since the visible plan comment could not be compared",
			append(logFields, "error", err)...)
		return true
	}
	if github.HasSchemaInputFiles(files) {
		h.logger.Info("re-plan after terminal apply will post its plan comment because schema inputs changed since the visible plan comment",
			logFields...)
		return true
	}
	h.logger.Info("re-plan after terminal apply keeps the visible plan comment while its outcome matches, because no schema input changed since that comment",
		logFields...)
	return false
}

// replanOwedAfterTerminalApply reports whether a settled apply leaves the PR
// with no plan result for the commit it is gated on.
//
// A row already on the PR head needs nothing. A closed PR has no gate left to
// converge.
func replanOwedAfterTerminalApply(check *storage.Check, prInfo *github.PullRequestInfo) bool {
	return checkOpenToPlanForNewerCommit(check) &&
		!prInfo.IsClosed() &&
		prInfo.HeadSHA != "" &&
		prInfo.HeadSHA != check.HeadSHA
}

// checkOpenToPlanForNewerCommit reports whether a plan computed for a newer
// commit may replace this stored row.
//
// A row the terminal write left unowned is open to one: no apply is holding it
// and no block was retained on it. A row still carrying its apply is open only
// where that apply succeeded, because success is the one terminal outcome that
// leaves the target holding exactly what the apply set out to put there — a
// plan against it measures the newer commit and nothing else.
//
// Every other retained row is a block an operator owes a target: a cancelled
// apply whose completed task history keeps the row claimed, a failed apply, an
// apply whose commit removed the schema it had already applied. A plan run
// against those targets could come back clean while the divergence it is
// blocking on is still there, so SchemaBot never plans them on its own. The
// block outlives the head it was recorded for until a person makes the pull
// request and the target agree and then plans that environment (MG-10).
func checkOpenToPlanForNewerCommit(check *storage.Check) bool {
	if check.ApplyID == 0 {
		return true
	}
	return check.Status == checkStatusCompleted && check.Conclusion == checkConclusionSuccess
}

// errGitHubAppResolution marks factoryForRepo failures. GitHub App resolution
// is deterministic per deployment config — no configured clients, an unknown
// repo in multi-App mode — so the same request reproduces the failure until
// an operator fixes the config. Command cores classifying durability treat it
// as terminal rather than re-driving. The determinism rests on two facts:
// the handler's client set is fixed at construction, and the ServerConfig it
// resolves against has no reload path. If either ever becomes hot-reloadable,
// a delivery arriving mid-reload could fail transiently, and this terminal
// classification must be revisited.
var errGitHubAppResolution = errors.New("GitHub App resolution failed")

// factoryForRepo returns the GitHub App client factory that owns the given
// repository. In multi-App mode (ServerConfig.Apps is non-empty) the
// resolution goes through ServerConfig.ResolveGitHubAppForRepo so unknown
// repositories fail closed. In legacy single-App mode the ClientSet has
// exactly one entry under defaultAppName and is used uniformly for every
// repo.
func (h *Handler) factoryForRepo(repo string) (github.GitHubClientFactory, error) {
	if h.ghClients.Len() == 0 {
		return nil, fmt.Errorf("%w: no GitHub App clients configured", errGitHubAppResolution)
	}
	appName := defaultAppName
	if cfg := h.config(); cfg != nil && len(cfg.Apps) > 0 {
		resolved, err := cfg.ResolveGitHubAppForRepo(repo)
		if err != nil {
			return nil, fmt.Errorf("%w for repo %q: %w", errGitHubAppResolution, repo, err)
		}
		appName = resolved.Name
	}
	factory, err := h.ghClients.For(appName)
	if err != nil {
		return nil, fmt.Errorf("%w: lookup GitHub App client %q for repo %q: %w", errGitHubAppResolution, appName, repo, err)
	}
	return factory, nil
}

// config returns the active ServerConfig if reachable, or nil. Centralized
// so callers can short-circuit safely when the service is not wired (e.g.
// some tests).
func (h *Handler) config() *api.ServerConfig {
	if h.service == nil {
		return nil
	}
	return h.service.Config()
}

// deploymentTenant returns this deployment's own tenant, or "" when the
// deployment is untenanted or the service is not wired. Command hints posted
// back to the PR carry it so pasted commands address this deployment: in
// tenant mode, commands without an explicit tenant target are ignored.
func (h *Handler) deploymentTenant() string {
	cfg := h.config()
	if cfg == nil {
		return ""
	}
	return cfg.Tenant
}

// commentObserverConfig returns the configuration every comment observer the
// handler builds starts from: the PR it comments on, and the deployment-wide
// settings its comments render with (cli_name, tenant, support channel, the
// engine-log reader, the shared sharded plan cache). Building every observer
// from here keeps a setting added to one observer from going missing on
// another. Callers set the per-apply fields: the apply ID, its lease, cutover
// deferral, and the terminal hook.
func (h *Handler) commentObserverConfig(factory github.GitHubClientFactory, repo string, pr int, installationID int64) CommentObserverConfig {
	return CommentObserverConfig{
		GHClient:         factory,
		Storage:          h.service.Storage(),
		Repo:             repo,
		PR:               pr,
		InstallationID:   installationID,
		SupportChannel:   h.supportChannel(),
		CLIName:          h.cliName(),
		Tenant:           h.deploymentTenant(),
		EngineLogs:       h.engineLogReader(),
		OperationsAtOnce: h.operationsAtOnceForApply,
		CutoverFreeze:    h.cutoverFreezeForApply,
		shardedPlans:     h.shardedPlans,
		Logger:           h.logger,

		OnTargetsFinishedHook: h.rolloutTargetsFinishedHook(),
	}
}

// clientForRepo returns an installation-scoped GitHub client for the App
// that owns the given repository. Callers that already have a factory in
// scope should use it directly; this is the convenience for the common
// "I have a repo + installation_id" path.
func (h *Handler) clientForRepo(repo string, installationID int64) (*github.InstallationClient, error) {
	factory, err := h.factoryForRepo(repo)
	if err != nil {
		return nil, err
	}
	return factory.ForInstallation(installationID)
}

// terminalCheckReconcileBatch bounds how many stranded checks one
// reconciliation pass refreshes; the rest wait for the next pass.
const terminalCheckReconcileBatch = 100

// terminalCheckFailureStreakLimit is how many consecutive rows of one
// installation a terminal check reconciliation stage refreshes that each end
// at the refresh deadline, or find GitHub unavailable, before it skips that
// installation's remaining rows. A run of them means requests for that
// installation are not being answered, and every further row would wait out
// its own deadline or the client's retries while the inbox sweeps behind the
// pass wait too. Rows left out stay owed and a later pass retries them.
const terminalCheckFailureStreakLimit = 3

// installationFailureStreaks is one reconciliation stage's count, per
// installation, of consecutive rows whose refresh GitHub did not answer, the
// failure that made the stage stop sending the installation's rows, and the
// rows the stage then left out.
type installationFailureStreaks struct {
	streaks   map[int64]int
	stoppedBy map[int64]terminalRefreshFailure
	skipped   map[int64]*skippedInstallationRows
	// order lists installations in the order their first row was skipped.
	order []int64
}

// skippedInstallationRows is the first row a stage left out for an
// installation and how many it left out.
type skippedInstallationRows struct {
	first *storage.Apply
	count int
}

func newInstallationFailureStreaks() *installationFailureStreaks {
	return &installationFailureStreaks{
		streaks:   map[int64]int{},
		stoppedBy: map[int64]terminalRefreshFailure{},
		skipped:   map[int64]*skippedInstallationRows{},
	}
}

// skip reports whether the stage stopped sending the rows of apply's
// installation, and if it has, counts apply as left out.
func (s *installationFailureStreaks) skip(apply *storage.Apply) bool {
	if _, stopped := s.stoppedBy[apply.InstallationID]; !stopped {
		return false
	}
	rows := s.skipped[apply.InstallationID]
	if rows == nil {
		rows = &skippedInstallationRows{first: apply}
		s.skipped[apply.InstallationID] = rows
		s.order = append(s.order, apply.InstallationID)
	}
	rows.count++
	return true
}

// record counts a row the stage refreshed. A rate limit stops the
// installation's rows at once: its quota is spent, so every further request
// for it this pass is refused the same way. A row that reached the deadline
// or found GitHub unavailable extends the installation's streak, which stops
// its rows at the limit. Any other row ends the streak.
func (s *installationFailureStreaks) record(apply *storage.Apply, failure terminalRefreshFailure) {
	if failure == terminalRefreshNoGitHubFailure {
		s.streaks[apply.InstallationID] = 0
		return
	}
	s.streaks[apply.InstallationID]++
	if failure == terminalRefreshRateLimited || s.streaks[apply.InstallationID] >= terminalCheckFailureStreakLimit {
		s.stoppedBy[apply.InstallationID] = failure
	}
}

// warnSkipped logs msg once for each installation the stage left rows out of,
// naming the failure that stopped it, the first row left out and how many
// there were.
func (s *installationFailureStreaks) warnSkipped(logger *slog.Logger, msg string, deadline time.Duration) {
	for _, installationID := range s.order {
		rows := s.skipped[installationID]
		logger.Warn(msg, append(rows.first.LogAttrs(),
			"installation_id", installationID,
			"reason", s.stoppedBy[installationID].String(),
			"consecutive_failures", s.streaks[installationID],
			"deadline", deadline,
			"skipped", rows.count)...)
	}
}

// summaryReconcileBatch bounds how many missing summaries one reconciliation
// pass posts. Each repair is a GitHub post that can wait out a request timeout,
// and the pass runs ahead of the inbox sweeps, so a backlog drains over several
// passes instead of holding the rest of the pass behind it.
const summaryReconcileBatch = 25

// ReconcileInterruptedTerminalApplyOutcomes is the terminal outcome repair a
// replica runs once as it starts. It posts the summaries and completes the
// stored check state that a process interrupted mid-publish left behind, which
// is the half-written state a restart exists to repair. It does not publish
// stored outcomes whose Check Run write was lost: that stage is an aggregate
// fold against GitHub per row, and a rolling deploy would send every starting
// replica's folds at the same rows within seconds. The webhook reconcile pass,
// ReconcileTerminalApplyOutcomes, runs it and reaches those rows within one
// interval. The outcome stays owed until then, because the row keeps its
// publish token.
func (h *Handler) ReconcileInterruptedTerminalApplyOutcomes(ctx context.Context) {
	if h.service == nil {
		h.logger.Debug("skipping startup terminal outcome reconciliation without service")
		return
	}
	h.ReconcileMissingSummaryComments(ctx)
	h.reconcileTerminalApplyChecksInProgress(ctx)
	if !h.webhookReconciler {
		h.logger.Warn("startup terminal outcome reconciliation does not publish stored outcomes whose Check Run write was lost. This replica runs no webhook reconcile pass, so another replica's pass or the merge gate request publishes them")
		return
	}
	h.logger.Info("startup terminal outcome reconciliation does not publish stored outcomes whose Check Run write was lost. This replica's webhook reconcile pass publishes them within one interval",
		"interval", h.webhookReconcileInterval)
}

// ReconcileTerminalApplyOutcomes repairs what a terminal apply owes its PR when
// the publisher that should have delivered it failed or never ran: the summary
// comment, then the check. It runs on every webhook reconcile pass; a replica
// starting up runs ReconcileInterruptedTerminalApplyOutcomes instead, which
// leaves out the republish of unpublished outcomes. The two repairs are
// independent, because either half of a terminal publish can fail without the
// other.
//
// Each repair is driven by stored state, so it retries exactly what storage
// still records as undelivered: a summary with no recorded comment, stored
// check state still in progress, and a completed stored check whose outcome
// no aggregate fold is known to have published on the GitHub Check Run.
func (h *Handler) ReconcileTerminalApplyOutcomes(ctx context.Context) {
	h.ReconcileMissingSummaryComments(ctx)
	h.ReconcileTerminalApplyChecks(ctx)
}

// ReconcileTerminalApplyChecks completes stored check state, and the GitHub
// Check Run built from it, for terminal applies whose terminal check refresh
// never landed. Such an apply's check stays "in progress" on the PR, and
// blocks it, until this runs. The refresh is the same one every terminal
// publisher runs, so a check another writer completed first is a no-op. It
// then publishes the outcomes whose stored check write landed but whose Check
// Run publish did not. That second stage runs only here, on the webhook
// reconcile pass, and not at startup: see
// ReconcileInterruptedTerminalApplyOutcomes.
func (h *Handler) ReconcileTerminalApplyChecks(ctx context.Context) {
	if h.service == nil {
		h.logger.Debug("skipping terminal check reconciliation without service")
		return
	}
	h.reconcileTerminalApplyChecksInProgress(ctx)
	h.reconcileUnpublishedTerminalApplyChecks(ctx)
}

// reconcileUnpublishedTerminalApplyChecks publishes the stored outcome of
// terminal applies whose stored check write landed and whose aggregate Check
// Run publish then failed or was cut short, so the PR stops showing a finished
// apply as running. A row qualifies only once the refresh that wrote it has
// passed its deadline, so a publisher still delivering the outcome is not
// raced, and each publish is the same aggregate fold the refresh runs. Each
// pass takes the page after the one the previous pass took, and starts from
// the first again after a page that comes back short. The failure streak is
// kept per installation: once GitHub rate limits an installation's publish, or
// its consecutive publishes each end at the refresh deadline or find GitHub
// unavailable, the pass skips that installation's remaining rows and goes on
// with the others, so one installation whose requests GitHub refuses or does
// not answer does not hold up the rest. A pass that skips rows leaves the page
// just before the first one, so the next pass starts at the first row it did
// not publish.
func (h *Handler) reconcileUnpublishedTerminalApplyChecks(ctx context.Context) {
	// The extra second covers a stored timestamp kept in whole seconds, which
	// can read up to a second earlier than the write it stamped.
	settledFor := h.terminalCheckRefreshDeadline() + time.Second
	applies, err := h.service.Storage().Applies().FindTerminalWithUnpublishedCheck(ctx, settledFor, h.unpublishedOutcomeCursor.Load(), terminalCheckReconcileBatch)
	if err != nil {
		h.logger.Error("unpublished terminal check reconciliation skipped this pass; a Check Run that never showed its apply's stored outcome keeps showing the apply as running, and blocking merge, until the next pass",
			"error", err)
		return
	}
	if len(applies) < terminalCheckReconcileBatch {
		h.unpublishedOutcomeCursor.Store(0)
	} else {
		h.unpublishedOutcomeCursor.Store(applies[len(applies)-1].ID)
	}
	if len(applies) == 0 {
		h.logger.Debug("no terminal applies with an unpublished stored check outcome found")
		return
	}
	h.logger.Info("found terminal applies whose stored check outcome no Check Run shows", "count", len(applies))
	streaks := newInstallationFailureStreaks()
	firstSkipped := -1
	for i, apply := range applies {
		if streaks.skip(apply) {
			h.logger.Debug("skipping stored check outcome this pass: GitHub rate limited its installation's last publish or did not answer several in a row. It stays owed a publish",
				append(apply.LogAttrs(), "installation_id", apply.InstallationID)...)
			if firstSkipped < 0 {
				firstSkipped = i
			}
			continue
		}
		h.logger.Info("publishing stored check outcome for terminal apply", apply.LogAttrs()...)
		streaks.record(apply, h.republishTerminalApplyOutcome(ctx, apply, "unpublished terminal check reconciliation"))
	}
	streaks.warnSkipped(h.logger, "unpublished terminal check reconciliation left out an installation's remaining stored check outcomes this pass because GitHub rate limited its publishes or stopped answering them. They stay owed a publish, and the next pass starts at the first one left out",
		h.terminalCheckRefreshDeadline())
	if firstSkipped > 0 {
		// The next pass reads the rows after the cursor, so it starts at the
		// first row this pass left out. Rows after it that were published are
		// no longer owed, and the rest are retried with it.
		h.unpublishedOutcomeCursor.Store(applies[firstSkipped-1].ID)
	}
}

// reconcileTerminalApplyChecksInProgress refreshes the checks of terminal
// applies whose stored check state is still in progress. It keeps the same
// per-installation failure streak as the unpublished-outcome stage: once
// GitHub rate limits an installation's refresh, or its consecutive refreshes
// each end at the refresh deadline or find GitHub unavailable, the stage
// leaves out the publish of that installation's remaining rows and goes
// on with the others. It still completes their stored check state, which needs
// no GitHub request, so they leave this stage's batch for the
// unpublished-outcome stage to publish under its own streak. That keeps the
// batch moving with no cursor: rows behind it are read on the next pass, and a
// row whose stored write fails on every pass does not hold back the rows after
// it (MG-10).
func (h *Handler) reconcileTerminalApplyChecksInProgress(ctx context.Context) {
	applies, err := h.service.Storage().Applies().FindTerminalWithInProgressCheck(ctx, terminalCheckReconcileBatch)
	if err != nil {
		h.logger.Error("terminal check reconciliation skipped this pass; terminal applies whose stored check state is still in progress stay unrepaired until the next pass",
			"error", err)
		return
	}
	if len(applies) == 0 {
		h.logger.Debug("no terminal applies with in-progress stored check state found")
		return
	}
	h.logger.Info("found terminal applies with in-progress stored check state", "count", len(applies))
	streaks := newInstallationFailureStreaks()
	for _, apply := range applies {
		if streaks.skip(apply) {
			h.completeStoredCheckWithoutPublish(ctx, apply)
			continue
		}
		h.logger.Info("completing stored check state for terminal apply", apply.LogAttrs()...)
		streaks.record(apply, h.refreshChecksForTerminalApply(ctx, apply, "terminal check reconciliation"))
	}
	streaks.warnSkipped(h.logger, "terminal check reconciliation left out an installation's remaining Check Run publishes this pass because GitHub rate limited its refreshes or stopped answering them. It still completed their stored check state, and the unpublished-outcome stage publishes them",
		h.terminalCheckRefreshDeadline())
}

// completeStoredCheckWithoutPublish is the in-progress stage's work on a row
// whose installation stopped answering: it writes the stored check state, under
// the refresh deadline, and leaves out the GitHub publish. A row whose write
// lands leaves the in-progress batch, so the rows behind it are reached.
func (h *Handler) completeStoredCheckWithoutPublish(ctx context.Context, apply *storage.Apply) {
	h.logger.Debug("completing stored check state without its Check Run publish this pass: GitHub rate limited its installation's last refresh or did not answer several in a row. The unpublished-outcome stage publishes it",
		append(apply.LogAttrs(), "installation_id", apply.InstallationID)...)
	writeCtx, cancel := context.WithTimeout(ctx, h.terminalCheckRefreshDeadline())
	defer cancel()
	if _, err := h.updateCheckRecordForApplyResult(writeCtx, apply.Repository, apply.PullRequest, apply); err != nil {
		h.logger.Error("terminal check reconciliation failed to complete stored check state for a terminal apply whose publish it left out. The row stays in progress, blocks merge, and the next pass reads it again",
			append(apply.LogAttrs(), "error", err)...)
	}
}

// ReconcileMissingSummaryComments repairs the apply_comments outbox. It finds
// recently terminal applies (including stopped) with a progress comment but no
// summary comment, then posts the missing summary so the PR shows the final
// result after a restart or a failed publish. An apply qualifies only once it
// has been terminal for the stale-claim window, so the repair never races the
// live publisher still delivering it, including the cutover path, which edits
// the cutover comment into the summary rather than posting under the claim. Each repair goes through the atomic
// summary-marker claim, so a publisher racing this reconciler — or another
// pod's reconciler — still yields exactly one summary; a claim sentinel left
// by a publisher that crashed before posting is taken over once stale.
func (h *Handler) ReconcileMissingSummaryComments(ctx context.Context) {
	if h.service == nil {
		h.logger.Debug("skipping missing summary reconciliation without service")
		return
	}

	applies, err := h.service.Storage().Applies().FindMissingSummaryComment(ctx, storage.SummaryClaimStaleAfter, summaryReconcileBatch)
	if err != nil {
		h.logger.Error("summary comment reconciliation skipped this pass; terminal applies (including stopped) missing a summary comment stay unrepaired until the next pass",
			"error", err)
		return
	}

	if len(applies) == 0 {
		h.logger.Debug("no missing summary comments found")
		return
	}

	h.logger.Info("found applies missing summary comments", "count", len(applies))

	for _, apply := range applies {
		if !h.claimSummaryForReconciliation(ctx, apply) {
			continue
		}

		tasks, err := h.service.Storage().Tasks().GetByApplyID(ctx, apply.ID)
		if err != nil {
			h.logger.Error("failed to load tasks for missing summary reconciliation; releasing summary claim", append(apply.LogAttrs(), "error", err)...)
			h.releaseSummaryClaim(ctx, apply)
			continue
		}

		h.logger.Info("posting missing summary comment",
			"apply_id", apply.ApplyIdentifier,
			"repo", apply.Repository,
			"pr", apply.PullRequest,
			"state", apply.State)

		// Choose the single- or multi-deployment summary layout by the apply's
		// operation-row count. A load failure leaves ops nil, which renders the
		// single-deployment summary so a transient storage error never blocks
		// the reconciled comment.
		ops, err := h.service.Storage().ApplyOperations().ListByApply(ctx, apply.ID)
		if err != nil {
			h.logger.Error("failed to load apply operations for summary reconciliation; rendering single-deployment layout",
				"apply_id", apply.ApplyIdentifier, "error", err)
			ops = nil
		}
		// Everything read from storage is resolved once, before the body is
		// rendered: summaryWithFailureLogs can render it twice, and a
		// best-effort read that failed on the second pass would silently drop
		// a section from the body actually posted.
		released := releasedForApply(ctx, h.service.Storage(), apply, ops, h.logger)
		display := resolveDisplayByOperation(ctx, h.service.Storage(), apply, ops, nil)
		view := h.shardedPlans.resolve(ctx, h.service.Storage(), apply, ops)
		stoppedByFreeze := h.service.StoppedByFreeze(ctx, apply)
		rejections := loadControlRejections(ctx, h.service.Storage(), h.logger, apply)
		leftConstraints := templates.RenderLeftConstraints(api.LeftConstraints(ctx, h.service.Storage(), h.logger, apply), namesDeployments(ops, err))
		renderBody := func(apply *storage.Apply) string {
			body := formatApplySummaryComment(apply, ops, released, tasks, display, nil, view, h.deploymentTenant(), h.cliName(), stoppedByFreeze)
			body += leftConstraintsSection(leftConstraints, h.logger, apply, body)
			return body + renderControlRejections(rejections, h.logger, apply, body)
		}
		summaryBody := summaryWithFailureLogs(ctx, h.service.Storage(), h.engineLogReader(), h.logger, apply, renderBody)
		h.postClaimedSummaryComment(ctx, apply, summaryBody)
	}
}

// claimSummaryForReconciliation acquires the atomic summary-marker claim for a
// reconciliation repair. A fresh claim wins when no marker exists; when the
// marker is a claim sentinel left behind by a crashed publisher, the stale
// takeover path transfers it instead. Losing both means another writer posted
// or is actively posting the summary, so the repair is skipped.
func (h *Handler) claimSummaryForReconciliation(ctx context.Context, apply *storage.Apply) bool {
	won, err := h.service.Storage().ApplyComments().ClaimSummaryComment(ctx, apply.ID, apply.State)
	if err != nil {
		h.logger.Error("failed to claim summary comment for reconciliation; apply skipped until the next pass",
			append(apply.LogAttrs(), "error", err)...)
		return false
	}
	if won {
		return true
	}
	reclaimed, err := h.service.Storage().ApplyComments().ReclaimStaleSummaryClaim(ctx, apply.ID)
	if err != nil {
		h.logger.Error("failed to reclaim stale summary claim for reconciliation; apply skipped until the next pass",
			append(apply.LogAttrs(), "error", err)...)
		return false
	}
	if !reclaimed {
		h.logger.Info("summary comment already claimed or posted by another writer; skipping reconciliation for apply",
			apply.LogAttrs()...)
		return false
	}
	return true
}

// postClaimedSummaryComment posts a reconciled summary comment under a claim
// this reconciler holds and records the posted comment ID. A failed post
// releases the claim so the next pass can retry it; a post that
// lands but fails to record leaves the sentinel to be reclaimed once stale
// (bounding the duplicate to one).
func (h *Handler) postClaimedSummaryComment(ctx context.Context, apply *storage.Apply, body string) {
	client, err := h.clientForRepo(apply.Repository, apply.InstallationID)
	if err != nil {
		h.logger.Error("failed to create GitHub client for reconciled summary comment; releasing summary claim",
			append(apply.LogAttrs(), "error", err)...)
		h.releaseSummaryClaim(ctx, apply)
		return
	}

	commentID, _, err := client.CreateIssueComment(ctx, apply.Repository, apply.PullRequest, h.renderPRComment(apply.Repository, apply.PullRequest, apply.Environment, body))
	if err != nil {
		h.logger.Error("failed to post reconciled summary comment; releasing summary claim",
			append(apply.LogAttrs(), "error", err)...)
		h.releaseSummaryClaim(ctx, apply)
		return
	}

	metrics.RecordSummaryCommentRepaired(ctx, apply.Repository, apply.State)

	summarized := apply.State
	marker := &storage.ApplyComment{
		ApplyID:         apply.ID,
		CommentState:    state.Comment.Summary,
		GitHubCommentID: commentID,
		SummarizedState: &summarized,
	}
	if err := h.service.Storage().ApplyComments().Upsert(ctx, marker); err != nil {
		h.logger.Error("posted reconciled summary comment but failed to record its comment ID",
			append(apply.LogAttrs(), "error", err, "comment_id", commentID)...)
	}
}

// releaseSummaryClaim returns a won-but-unused summary claim so a later
// publisher or the next reconciliation pass can retry immediately instead
// of waiting out the stale-claim window.
func (h *Handler) releaseSummaryClaim(ctx context.Context, apply *storage.Apply) {
	if err := h.service.Storage().ApplyComments().ReleaseSummaryClaim(ctx, apply.ID); err != nil {
		h.logger.Error("failed to release summary claim; reconciliation will reclaim it once stale",
			append(apply.LogAttrs(), "error", err)...)
	}
}

// maxUnverifiedHeaderLogRunes is how much of a header value is logged. GitHub
// signs only the body, so a header is unverified even on a delivery whose
// signature verified. GitHub's event names and
// delivery IDs are far shorter, so the cut only trims values GitHub did not
// send.
const maxUnverifiedHeaderLogRunes = 64

// unverifiedHeaderForLog cuts a header value to maxUnverifiedHeaderLogRunes,
// so no request, rejected or accepted, can make one log line as large as its
// headers. The cut falls between runes and drops
// control characters, so the logged value stays valid UTF-8 on one line.
func unverifiedHeaderForLog(value string) string {
	return ui.ClampLine(value, maxUnverifiedHeaderLogRunes)
}

// ServeHTTP handles incoming webhook requests.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Read body for signature validation
	r.Body = http.MaxBytesReader(w, r.Body, maxWebhookBodyBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			h.logger.Warn("webhook rejected: request body too large",
				"delivery_id", unverifiedHeaderForLog(r.Header.Get(headerDeliveryID)),
				"event", unverifiedHeaderForLog(r.Header.Get("X-GitHub-Event")),
				"limit_bytes", maxBytesErr.Limit)
			h.writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			return
		}
		h.logger.Warn("webhook rejected: failed to read request body",
			"delivery_id", unverifiedHeaderForLog(r.Header.Get(headerDeliveryID)),
			"event", unverifiedHeaderForLog(r.Header.Get("X-GitHub-Event")),
			"error", err)
		h.writeError(w, http.StatusBadRequest, "failed to read request body")
		return
	}

	// Resolve the signing App and verify HMAC. Failures here are recorded
	// against an unattributed event so the rejection still shows up in the
	// metrics counter with a clear status. Nothing proves where a rejected
	// request came from, so its event header is folded to a known event type
	// before it reaches the metrics and cut short before it reaches the log.
	appName, appID, authStatus, ok := h.authenticateWebhook(r, body)
	if !ok {
		eventType := r.Header.Get("X-GitHub-Event")
		h.logger.Warn("webhook rejected",
			"auth_status", authStatus,
			"app_name", appName,
			"app_id", appID,
			"delivery_id", unverifiedHeaderForLog(r.Header.Get(headerDeliveryID)),
			"event", unverifiedHeaderForLog(eventType))
		metrics.RecordUnverifiedWebhookEvent(r.Context(), metricAppName(appName), eventType, authStatus)
		h.writeError(w, http.StatusUnauthorized, "invalid webhook dispatch")
		return
	}
	h.serveAuthenticated(w, r, body, appName, appID)
}

// serveAuthenticated handles a delivery whose origin is established: a
// webhook whose signature verified, or a delivery the server read itself from
// its App's delivery log.
func (h *Handler) serveAuthenticated(w http.ResponseWriter, r *http.Request, body []byte, appName string, appID int64) {
	eventType := r.Header.Get("X-GitHub-Event")
	action, repo := webhookMetadata(body)
	// The signature covers the body, not the headers, so a replayed body can
	// arrive with any event or delivery header. Logs, traces, and the reply
	// keep only the start of each.
	logEvent := unverifiedHeaderForLog(eventType)
	logDeliveryID := unverifiedHeaderForLog(r.Header.Get(headerDeliveryID))

	// Cross-check that the App that signed the webhook is the App that
	// owns this repository in config. A signed delivery for a repo owned
	// by a different App is a config drift or hostile install — fail
	// closed before any handler runs. Repo-level webhook deliveries are
	// attributed to the single shared App rather than a per-repo App, so this
	// per-repo-App ownership check does not apply to them; the repo allowlist
	// (enforced per handler) is the authorization boundary in that mode.
	if !h.repoWebhookTargeted(r) {
		if err := h.verifySignedAppOwnsRepo(repo, appName); err != nil {
			// A repo with no config entry at all is routine traffic from an
			// unmanaged repository (a shared App forwards deliveries for every
			// repo it is installed on): it logs at debug and counts under its
			// own repo_not_configured status without the repository attribute,
			// since unmanaged repo names are unbounded and would blow up the
			// metric's cardinality — the debug log carries the repo. A declared
			// repo that fails ownership resolution is config drift or a hostile
			// install: it stays a warning and counts under app_repo_mismatch
			// with the repository attribute, so a nonzero app_repo_mismatch is
			// always an actionable drift signal.
			rejectionLog := h.logger.Warn
			rejectionStatus := "app_repo_mismatch"
			metricRepo := repo
			if errors.Is(err, api.ErrRepoNotConfigured) {
				rejectionLog = h.logger.Debug
				rejectionStatus = "repo_not_configured"
				metricRepo = ""
			}
			rejectionLog("webhook rejected: signing App does not own repo",
				"app_name", appName,
				"app_id", appID,
				"delivery_id", logDeliveryID,
				"event", logEvent,
				"action", action,
				"repo", repo,
				"error", err)
			metrics.RecordWebhookEvent(r.Context(), metricAppName(appName), eventType, action, metricRepo, rejectionStatus)
			h.writeError(w, http.StatusUnauthorized, "invalid webhook dispatch")
			return
		}
	}

	ctx, span := otel.Tracer("schemabot").Start(r.Context(), "webhook",
		trace.WithAttributes(
			attribute.String("app_name", appName),
			attribute.String("event_type", logEvent),
			attribute.String("action", action),
			attribute.String("repository", repo),
		),
	)
	defer span.End()

	h.logger.Debug("webhook received",
		"app_name", appName,
		"delivery_id", logDeliveryID,
		"event", logEvent,
		"action", action,
		"repo", repo)

	metricApp := metricAppName(appName)
	// The ownership check above does not run for repository-level webhooks and
	// passes every repository when no apps are configured, so a delivery from
	// an unmanaged repository can still reach the statuses recorded below.
	metricRepo := h.metricRepo(repo)

	// Repo-level webhook deliveries carry no installation id in the payload, so
	// resolve the shared App's installation for the repo and stash it on the
	// context for downstream handlers. Only for repos this deployment manages;
	// others are rejected by the per-handler allowlist anyway. Fail closed (500)
	// so GitHub redelivers if resolution fails transiently.
	if h.repoWebhookTargeted(r) && repo != "" && h.isRepoAllowed(repo) {
		installationID, err := h.resolveRepoWebhookInstallation(ctx, repo)
		if err != nil {
			h.logger.Error("failed to resolve installation for repo-level webhook",
				"repo", repo, "event", logEvent, "action", action,
				"delivery_id", logDeliveryID, "error", err)
			metrics.RecordWebhookEvent(ctx, metricApp, eventType, action, repo, "installation_resolution_failed")
			h.writeError(w, http.StatusInternalServerError, "failed to resolve installation for repository webhook")
			return
		}
		ctx = withResolvedInstallationID(ctx, installationID)
	}

	// Capture the handler's HTTP status so "processed" is only recorded when the
	// delivery actually succeeded. A handler that fails closed with a 5xx has
	// already emitted a specific failure status; recording "processed" too would
	// double-count the same delivery under contradictory labels.
	sw := &statusCapturingResponseWriter{ResponseWriter: w}
	recordProcessed := func() {
		if sw.statusCode() >= http.StatusInternalServerError {
			return
		}
		metrics.RecordWebhookEvent(ctx, metricApp, eventType, action, metricRepo, "processed")
	}
	switch eventType {
	case "issue_comment":
		h.handleIssueComment(ctx, metricApp, sw, body, r.Header.Get(headerDeliveryID))
		recordProcessed()
	case "check_run":
		h.handleCheckRun(ctx, metricApp, sw, body, r.Header.Get(headerDeliveryID))
		recordProcessed()
	case "check_suite":
		h.handleCheckSuite(ctx, metricApp, sw, body, r.Header.Get(headerDeliveryID))
		recordProcessed()
	case "pull_request":
		h.handlePullRequest(ctx, metricApp, sw, body, r.Header.Get(headerDeliveryID))
		recordProcessed()
	case "merge_group":
		h.handleMergeGroup(ctx, metricApp, sw, body, r.Header.Get(headerDeliveryID))
		recordProcessed()
	case "push":
		h.handlePush(ctx, metricApp, sw, body, r.Header.Get(headerDeliveryID))
		recordProcessed()
	default:
		h.logger.Info("webhook ignored",
			"reason", "unsupported_event_type",
			"app_name", appName,
			"delivery_id", logDeliveryID,
			"event", logEvent,
			"action", action,
			"repo", repo)
		h.writeJSON(w, http.StatusOK, map[string]string{
			"message": fmt.Sprintf("event type '%s' ignored", logEvent),
		})
		metrics.RecordWebhookEvent(ctx, metricApp, eventType, action, metricRepo, "ignored")
	}
}

// authenticateWebhook identifies which configured App a request was signed
// by and verifies the HMAC against that App's secret. Returns the resolved
// App name plus the parsed App ID (when present), a structured status for
// metrics, and ok=true when the request is authentic.
//
// Multi-App mode (webhookAppByID non-empty) requires the GitHub-supplied
// X-GitHub-Hook-Installation-Target-{ID,Type} headers and rejects unknown
// or non-integration target IDs before HMAC verification.
//
// Legacy single-secret mode verifies the request against the single
// configured secret (when set) and reports the App name as defaultAppName.
func (h *Handler) authenticateWebhook(r *http.Request, body []byte) (appName string, appID int64, status string, ok bool) {
	signature := r.Header.Get(headerSignature256)

	// Repository-level webhook dispatch: when configured, a delivery whose
	// target type is "repository" is verified against the repo-webhook secret.
	// The shared App provides API identity (its installation is resolved per
	// repo downstream); events are delivered by repo webhooks, not the App
	// webhook. Falls through to App-webhook handling for "integration"
	// deliveries so a deployment can run both during the cutover.
	if h.repoWebhookTargeted(r) {
		if !h.verifyRotatingSecret(r, defaultAppName, "previous-repo-webhook-secret", signature, body, h.repoWebhookSecret, h.previousRepoWebhookSecret) {
			return defaultAppName, 0, "invalid_signature", false
		}
		return defaultAppName, 0, "", true
	}

	if len(h.webhookAppByID) > 0 {
		targetType := r.Header.Get(headerHookTargetType)
		if !strings.EqualFold(targetType, hookTargetTypeApp) {
			return "", 0, "invalid_target_type", false
		}
		rawID := r.Header.Get(headerHookTargetID)
		if rawID == "" {
			return "", 0, "missing_app_id", false
		}
		parsedID, err := strconv.ParseInt(rawID, 10, 64)
		if err != nil || parsedID == 0 {
			return "", 0, "invalid_app_id", false
		}
		name, found := h.webhookAppByID[parsedID]
		if !found {
			// Do NOT include the raw header value in the returned name —
			// callers feed it into a bounded metric label.
			return "", parsedID, "unknown_app_id", false
		}
		secret := h.webhookSecretsByApp[name]
		if len(secret) == 0 {
			return name, parsedID, "missing_webhook_secret", false
		}
		if !h.verifyRotatingSecret(r, name, "previous-webhook-secret", signature, body, secret, h.previousWebhookSecretsByApp[name]) {
			return name, parsedID, "invalid_signature", false
		}
		return name, parsedID, "", true
	}

	// Legacy single-App mode.
	secret := h.webhookSecretsByApp[defaultAppName]
	if len(secret) == 0 {
		// Without a secret nothing can prove a delivery came from GitHub, so
		// the delivery is refused (AZ-13), the same answer multi-App mode gives
		// an App with no secret. Only an explicit opt-in, for tests and local
		// harnesses, accepts deliveries unsigned.
		if !h.insecureSkipSignatureVerification {
			return defaultAppName, 0, "missing_webhook_secret", false
		}
		return defaultAppName, 0, "", true
	}
	if !h.verifyRotatingSecret(r, defaultAppName, "previous-webhook-secret", signature, body, secret, h.previousWebhookSecretsByApp[defaultAppName]) {
		return defaultAppName, 0, "invalid_signature", false
	}
	return defaultAppName, 0, "", true
}

// warnIgnoredPreviousSecrets logs each secret being rotated out that the
// handler will never check, because the current secret it pairs with is not
// set: verification is then skipped or refused without consulting it, so the
// rotation setting does nothing. The server refuses to start in that state;
// this covers a host that builds the handler directly.
func (h *Handler) warnIgnoredPreviousSecrets() {
	for name := range h.previousWebhookSecretsByApp {
		if len(h.webhookSecretsByApp[name]) == 0 {
			h.logger.Warn("previous webhook secret is ignored because its App has no current webhook secret; set the current webhook secret or remove the previous one",
				"app_name", name,
				"config_key", "previous-webhook-secret")
		}
	}
	if len(h.previousRepoWebhookSecret) > 0 && len(h.repoWebhookSecret) == 0 {
		h.logger.Warn("previous webhook secret is ignored because no current repo-webhook secret is set; set the current repo-webhook secret or remove the previous one",
			"config_key", "previous-repo-webhook-secret")
	}
}

// verifyRotatingSecret verifies a delivery against the current secret and,
// when a rotation is in progress, against the secret being rotated out. A
// match on the previous secret is logged, so the operator can see GitHub still
// signs with it and knows the previous secret cannot be removed yet.
func (h *Handler) verifyRotatingSecret(r *http.Request, appName, previousKey, signature string, body, current, previous []byte) bool {
	if verifyHMAC(signature, body, current) {
		return true
	}
	if len(previous) == 0 || !verifyHMAC(signature, body, previous) {
		return false
	}
	h.logger.Info("webhook delivery verified with the secret being rotated out; GitHub still signs with it, so keep it configured until deliveries verify with the new secret",
		"app_name", appName,
		"config_key", previousKey,
		"delivery_id", r.Header.Get(headerDeliveryID),
		"event", r.Header.Get("X-GitHub-Event"))
	return true
}

// verifySignedAppOwnsRepo returns an error when the App that signed the
// webhook is not the App configured to own the given repository. Returns
// nil in legacy single-App mode (no per-repo App mapping exists) and when
// no repo could be extracted from the payload.
func (h *Handler) verifySignedAppOwnsRepo(repo, signedAppName string) error {
	if repo == "" {
		return nil
	}
	cfg := h.config()
	if cfg == nil || len(cfg.Apps) == 0 {
		return nil
	}
	expected, err := cfg.ResolveGitHubAppForRepo(repo)
	if err != nil {
		return err
	}
	if expected.Name != signedAppName {
		return fmt.Errorf("repo %q is configured to be owned by app %q but webhook was signed by app %q", repo, expected.Name, signedAppName)
	}
	return nil
}

// repoWebhookTargeted reports whether this delivery is a repository-level
// webhook that repo-webhook dispatch should handle: repo-webhook mode is
// configured and the delivery carries the "repository" hook target type.
func (h *Handler) repoWebhookTargeted(r *http.Request) bool {
	return len(h.repoWebhookSecret) > 0 &&
		strings.EqualFold(r.Header.Get(headerHookTargetType), hookTargetTypeRepo)
}

// installationIDContextKey carries an installation id resolved out of band
// (repo-webhook dispatch, whose deliveries omit the payload installation id).
type installationIDContextKey struct{}

// withResolvedInstallationID returns a context carrying an out-of-band-resolved
// installation id for downstream handlers.
func withResolvedInstallationID(ctx context.Context, id int64) context.Context {
	return context.WithValue(ctx, installationIDContextKey{}, id)
}

// effectiveInstallationID returns the payload-supplied installation id when
// present, otherwise the id resolved out of band and stashed on the context by
// repo-webhook dispatch. Returns 0 when neither is available, which callers
// already treat as a missing-installation error.
func (h *Handler) effectiveInstallationID(ctx context.Context, payloadID int64) int64 {
	if payloadID != 0 {
		return payloadID
	}
	if id, ok := ctx.Value(installationIDContextKey{}).(int64); ok {
		return id
	}
	return 0
}

// isRepoListenOnly reports whether SchemaBot reads this repository without
// ever writing to it. The GitHub client refuses every write to such a
// repository on its own; handlers check this only to skip work whose whole
// purpose is a write, so the refusal does not show up as an error.
func (h *Handler) isRepoListenOnly(repo string) bool {
	return h.service != nil && h.service.Config().IsRepoListenOnly(repo)
}

// shouldRunPassingAggregateChecks reports whether a push or merge_group
// delivery runs its passing aggregate path. A listen-only repository runs it,
// so its coverage and Check Run lookups are measured like any other
// repository's, and postPassingAggregateChecks skips the writes. Every other
// repository runs it only when it publishes checks.
func (h *Handler) shouldRunPassingAggregateChecks(ctx context.Context, repo, operation string) bool {
	if h.isRepoListenOnly(repo) {
		h.logger.Info("running passing aggregate reads for listen-only repository; no Check Runs will be posted",
			"repo", repo, "operation", operation)
		return true
	}
	return h.shouldPublishChecks(ctx, repo, operation)
}

// isRepoAllowed reports whether the repository is permitted by config. Mirrors
// the per-handler allowlist check so repo-webhook dispatch can skip installation
// resolution for repos this deployment does not manage.
func (h *Handler) isRepoAllowed(repo string) bool {
	return h.service == nil || h.service.Config().IsRepoAllowed(repo)
}

// metricRepo returns the repository to record on
// schemabot.webhook.events_total: the repository itself when this deployment
// manages it, and "" when it does not. Any repository that installs the App
// can deliver, so recording an unmanaged repository's name would add a series
// for every repository that sends one; the delivery's log line names it
// instead.
func (h *Handler) metricRepo(repo string) string {
	if repo == "" || !h.isRepoAllowed(repo) {
		return ""
	}
	return repo
}

// resolveRepoWebhookInstallation resolves the shared App's installation id for
// repo so a repo-level webhook delivery (which carries no installation id) can
// mint an installation client downstream.
func (h *Handler) resolveRepoWebhookInstallation(ctx context.Context, repo string) (int64, error) {
	factory, err := h.factoryForRepo(repo)
	if err != nil {
		return 0, fmt.Errorf("resolve client factory for repo %s: %w", repo, err)
	}
	id, err := factory.InstallationIDForRepo(ctx, repo)
	if err != nil {
		return 0, fmt.Errorf("resolve installation for repo %s: %w", repo, err)
	}
	if id == 0 {
		return 0, fmt.Errorf("resolved installation id 0 for repo %s", repo)
	}
	return id, nil
}

// metricAppName normalizes the App name for the webhook events counter so
// rejected/unattributed deliveries surface under a bounded label rather
// than the empty string.
func metricAppName(appName string) string {
	if appName == "" {
		return "unknown"
	}
	return appName
}

// webhookMetadata extracts the "action" and repository name from a GitHub webhook payload.
func webhookMetadata(body []byte) (action, repo string) {
	var payload struct {
		Action     string `json:"action"`
		Repository struct {
			FullName string `json:"full_name"`
		} `json:"repository"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", ""
	}
	return payload.Action, storage.CanonicalKey(payload.Repository.FullName)
}

// verifyHMAC validates a GitHub-style "sha256=<hex>" signature against the
// given body and shared secret. Constant-time comparison; returns false for
// any malformed input.
func verifyHMAC(signature string, body, secret []byte) bool {
	if signature == "" {
		return false
	}
	const prefix = "sha256="
	if !strings.HasPrefix(signature, prefix) {
		return false
	}
	sigBytes, err := hex.DecodeString(signature[len(prefix):])
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, secret)
	mac.Write(body)
	return hmac.Equal(sigBytes, mac.Sum(nil))
}

// recoverPanic recovers from panics in async goroutines, logs the stack trace,
// and posts an error comment on the PR so the user gets feedback instead of
// silence. The comment is a fixed line: a panic value can carry anything that
// was in scope at the panic site (DSN fragments, hostnames, driver internals),
// and a PR comment is a public surface — the raw value and stack stay
// server-side in the log.
// Usage: defer h.recoverPanic(repo, pr, installationID, deliveryID)
func (h *Handler) recoverPanic(repo string, pr int, installationID int64, deliveryID string) {
	if r := recover(); r != nil {
		stack := debug.Stack()
		attrs := []any{"repo", repo, "pr", pr, "installation_id", installationID}
		if deliveryID != "" {
			attrs = append(attrs, "delivery_id", deliveryID)
		}
		h.logger.Error("goroutine panic", append(attrs, "error", r, "stack", string(stack))...)
		h.postComment(repo, pr, installationID,
			"**Internal error while processing this request. This is a bug — please report it.** Details are in the server logs.")
	}
}

// goSafe launches fn in a goroutine with panic recovery that posts an error
// comment on the PR so the user gets feedback instead of silence. The goroutine
// is counted on inProcessWebhookCount so DrainInProcessWebhookWork can wait for
// already-acked work to finish on shutdown.
//
// Registration continues during the drain as long as the count is nonzero, so
// work spawned by an in-flight tracked goroutine (a child of tracked work
// always registers while its parent is still counted) is drained too. Only
// truly-fresh work that arrives when the count is zero after the drain began
// (the delayed time.AfterFunc timer case) runs untracked: the drain has
// committed to a bounded wait and reached empty, so it will not wait for late
// timers.
func (h *Handler) goSafe(repo string, pr int, installationID int64, deliveryID string, fn func()) {
	run := func() {
		defer h.recoverPanic(repo, pr, installationID, deliveryID)
		fn()
	}

	h.inProcessWebhookMu.Lock()
	if h.inProcessWebhookDraining && h.inProcessWebhookCount == 0 {
		h.inProcessWebhookMu.Unlock()
		h.logger.Warn("webhook work started after shutdown drain reached empty; running untracked and will be dropped if shutdown completes before it finishes",
			"repo", repo, "pr", pr, "installation_id", installationID)
		go run()
		return
	}
	h.inProcessWebhookCount++
	h.inProcessWebhookMu.Unlock()

	go func() {
		defer h.finishInProcessWebhookWork()
		run()
	}()
}

// finishInProcessWebhookWork decrements the in-flight count and, when it reaches
// zero while a drain is waiting, closes the drain's signal channel.
func (h *Handler) finishInProcessWebhookWork() {
	h.inProcessWebhookMu.Lock()
	h.inProcessWebhookCount--
	if h.inProcessWebhookCount == 0 && h.inProcessWebhookDrained != nil {
		close(h.inProcessWebhookDrained)
		h.inProcessWebhookDrained = nil
	}
	h.inProcessWebhookMu.Unlock()
}

// DrainInProcessWebhookWork waits for the detached goSafe goroutines to finish,
// bounded by ctx. It flips the draining flag so fresh work arriving once the
// count reaches zero runs untracked, then waits for the work in flight (and its
// transitively-spawned children) to drop the count to zero. On timeout it
// returns without waiting further; the already-acked work still running may be
// dropped when the process exits.
func (h *Handler) DrainInProcessWebhookWork(ctx context.Context) {
	h.inProcessWebhookMu.Lock()
	h.inProcessWebhookDraining = true
	if h.inProcessWebhookCount == 0 {
		h.inProcessWebhookMu.Unlock()
		h.logger.Info("in-process webhook goroutines drained")
		return
	}
	done := make(chan struct{})
	h.inProcessWebhookDrained = done
	h.inProcessWebhookMu.Unlock()

	select {
	case <-done:
		h.logger.Info("in-process webhook goroutines drained")
	case <-ctx.Done():
		h.logger.Warn("timed out draining in-process webhook goroutines; already-acked webhook work still running will be dropped on exit",
			"error", ctx.Err())
	}
}

// statusCapturingResponseWriter records the HTTP status a handler wrote so the
// dispatcher can tell a successful delivery from one that failed closed with a
// 5xx. Without it the dispatcher records "processed" unconditionally, which
// double-counts a failed delivery alongside the specific failure status the
// handler already emitted (e.g. durable_enqueue_failed).
type statusCapturingResponseWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusCapturingResponseWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

// statusCode returns the status the handler wrote, defaulting to 200 for
// handlers that write a body without an explicit WriteHeader.
func (w *statusCapturingResponseWriter) statusCode() int {
	if w.status == 0 {
		return http.StatusOK
	}
	return w.status
}

func (h *Handler) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (h *Handler) writeError(w http.ResponseWriter, status int, message string) {
	h.writeJSON(w, status, map[string]string{"error": message})
}
