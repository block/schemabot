// Package api provides the SchemaBot HTTP API service.
package api

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"reflect"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/block/spirit/pkg/utils"
	"golang.org/x/sync/singleflight"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/clock"
	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/ratelimit"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/secrets"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// Config holds configuration for the SchemaBot service.
type Config struct {
	// Tern endpoints per environment.
	// Each environment (staging, production) has its own Tern instance.
	Tern TernConfig

	// GitHubAppID is the GitHub App ID for authentication.
	GitHubAppID int64

	// GitHubPrivateKey is the PEM-encoded private key for the GitHub App.
	GitHubPrivateKey []byte

	// GitHubWebhookSecret is the secret for validating GitHub webhooks.
	GitHubWebhookSecret string
}

// TernConfig maps deployment name to environment endpoints.
// Use "default" as the deployment key for single-deployment deployments.
//
// Single-deployment:
//
//	TernConfig{
//	    "default": {
//	        "staging":    "tern-staging:9090",
//	        "production": "tern-production:9090",
//	    },
//	}
//
// Multi-deployment:
//
//	TernConfig{
//	    "a": {
//	        "staging":    "tern-a-staging:9090",
//	        "production": "tern-a-prod:9090",
//	    },
//	    "b": {
//	        "staging":    "tern-b-staging:9090",
//	        "production": "tern-b-prod:9090",
//	    },
//	}
type TernConfig map[string]TernEndpoints

// TernEndpoints maps environment name to gRPC address (host:port).
type TernEndpoints map[string]string

// DefaultDeployment is the deployment key used for single-deployment deployments.
const DefaultDeployment = "default"

// errTernDeploymentNotConfigured marks an Endpoint lookup that found no entry
// for the requested deployment/environment, as opposed to an entry that exists
// but is misconfigured (e.g. an empty endpoint). Callers use it to decide
// whether a dynamic fallback (a default client) may serve the target.
var errTernDeploymentNotConfigured = errors.New("tern deployment not configured")

// errTernClientConfig marks a Tern client the server configuration can never
// produce: an empty or malformed endpoint, a token in the wrong shape, an
// invalid revert window, a DSN or token file that does not exist, or a
// database type with no registered engine. Every
// attempt fails the same way until an operator fixes the configuration. A
// failed call to a secrets backend or custom resolver is not marked, since a
// later attempt can succeed.
var errTernClientConfig = errors.New("tern client configuration is invalid")

// errTernClientPanicked marks a client resolution that panicked. The panic is a
// SchemaBot bug that a retry would hit again with the same input (AV-5), so a
// caller must not answer it as a failure a later attempt can clear.
var errTernClientPanicked = errors.New("tern client resolution panicked")

// Endpoint returns the Tern endpoint for the given deployment and environment.
// For single-deployment deployments, use DefaultDeployment ("default") as the deployment.
func (c TernConfig) Endpoint(deployment, environment string) (string, error) {
	if deployment == "" {
		deployment = DefaultDeployment
	}

	endpoints, ok := c[deployment]
	if !ok {
		return "", fmt.Errorf("unknown deployment %q: %w", deployment, errTernDeploymentNotConfigured)
	}

	endpoint, ok := endpoints[environment]
	if !ok {
		return "", fmt.Errorf("unknown environment %q for deployment %q: %w", environment, deployment, errTernDeploymentNotConfigured)
	}

	if endpoint == "" {
		return "", fmt.Errorf("endpoint not configured for %s/%s: %w", deployment, environment, errTernClientConfig)
	}

	return endpoint, nil
}

// Service is the SchemaBot API service.
// RecoveryCallback is called after the operator claims an apply for recovery.
// The webhook handler uses this to start watching progress and posting PR comments.
type RecoveryCallback func(apply *storage.Apply)

// ApplyTerminalSummaryCallback is called after the operator wins the aggregate
// non-terminal→terminal projection compare-and-swap for an apply, whatever its
// operation count. A multi-operation drive owns only its operation and
// suppresses the per-driver terminal observer, so its apply-level terminal
// summary is published only here, by the CAS winner. A single-operation apply
// usually publishes through its live per-driver observer, but paths with no
// live observer — stop reconciliation terminalizing an orphaned apply — also
// publish here; the summary-marker claim inside the publisher keeps the two
// exactly-once. The apply and tasks are reloaded from storage (the apply at
// its terminal state, the tasks across every operation) before invocation.
type ApplyTerminalSummaryCallback func(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) error

type pendingObserverKey struct {
	database    string
	deployment  string
	environment string
}

// pendingObserverEntry is one registration in the pending-observer slot. Its
// address is the registration's identity, so the slot never compares observer
// values: a ProgressObserver implementation need not be comparable.
type pendingObserverEntry struct {
	observer tern.ProgressObserver
}

// PendingObserverHandle names one SetPendingObserver registration so the
// command that made it can withdraw exactly that registration. The zero
// handle names nothing and is what SetPendingObserver returns when the
// target cannot be resolved; clearing it is a no-op.
type PendingObserverHandle struct {
	key   pendingObserverKey
	entry *pendingObserverEntry
}

type Service struct {
	storage           storage.Storage
	config            *ServerConfig
	ternClients       map[string]tern.Client // keyed by "deployment/environment", lazily created
	defaultTernClient tern.Client            // fallback for any deployment/environment without a static or gRPC client (e.g. a TargetRouter)
	routingTernClient *tern.RoutingClient
	// ternMu protects the tern client caches, the recorded resolution failures,
	// the closed flag, and engineFactories. It is held only to read or update
	// them, never across a DSN or secret lookup or any other network call.
	ternMu sync.Mutex
	// ternFailures remembers, per cache key, the last failed local client
	// resolution until its expiry, guarded by ternMu.
	ternFailures map[string]ternResolveFailure
	// engineGeneration counts RegisterEngine calls, guarded by ternMu. A
	// resolution records its failure only while the generation it started
	// under is current, so a failure from an attempt that ran before a new
	// factory was registered is not remembered past that registration.
	engineGeneration uint64
	// ternFlight shares one client resolution among concurrent first callers of
	// the same cache key.
	ternFlight singleflight.Group
	// ternBuilt holds the cache keys whose client the service built itself, as
	// opposed to one an embedder supplied through New or RegisterTernClient.
	// Only a built client is retired when an embedder registers a replacement,
	// because the service owns it and nothing else will close it. Guarded by
	// ternMu.
	ternBuilt map[string]struct{}
	// ternRetired holds built clients that a registered client replaced. A
	// drive or handler may still be using one, and closing it would fail the
	// work in flight, so it stays open, shutdown halts its engines, and Close
	// closes it with the cached clients. Guarded by ternMu.
	ternRetired []retiredTernClient
	// ternClosed is set by Close so a resolution that finishes afterwards closes
	// its client instead of installing one nothing will ever close, and so a
	// client registered afterwards is closed rather than installed. Guarded by
	// ternMu.
	ternClosed bool
	// newLocalTernClientFn builds a local client. Nil means newLocalTernClient;
	// tests replace it to control when a resolution finishes and how.
	newLocalTernClientFn func(key, database, dbType string, envConfig EnvironmentConfig) (tern.Client, error)
	// maxApplyRequestBytes is the largest apply request a plan's remote data
	// plane is taken to accept. Zero means tern.DefaultMaxRecvMsgBytes; tests
	// lower it so a plan can cross it without megabytes of schema.
	maxApplyRequestBytes int
	logger               *slog.Logger
	// checkRunBackfiller replays the auto-plan flow for a PR to recreate
	// missing Check Runs; wired from the webhook handler at serve startup,
	// nil when no GitHub webhook runtime exists.
	checkRunBackfiller CheckRunBackfiller
	clock              clock.Clock

	// pullPerCallerLimiter and pullPerTargetLimiter bound POST /api/pull. Both
	// are nil when the endpoint's rate limiting is disabled, which a nil
	// limiter reads as "admit everything". They are built from the config in
	// New and rebuilt by SetClock, so a test's fake clock drives them too.
	pullPerCallerLimiter *ratelimit.Limiter
	pullPerTargetLimiter *ratelimit.Limiter

	// pullBudget bounds one POST /api/pull's reads. New sets it to
	// apitypes.PullBudget; a test shortens it to watch the budget end a pull.
	pullBudget time.Duration

	// planBudget bounds one plan, apply, or rollback plan request. New sets it
	// to apitypes.PlanRequestBudget; a test shortens it to watch the budget end
	// a plan.
	planBudget time.Duration

	// checksInspectLimiter bounds GET /api/checks/inspect per caller. Nil when
	// the endpoint's rate limiting is disabled; built and rebuilt alongside
	// the pull limiters.
	checksInspectLimiter *ratelimit.Limiter

	// checksInspectClientFor resolves the GitHub client an inspection reads
	// through. Nil means the repository's App installation; tests replace it
	// to count the GitHub calls an inspection makes.
	checksInspectClientFor checksInspectClientResolver

	// engineFactories holds engine implementations for database types this build
	// does not provide natively, registered by an embedding service via
	// RegisterEngine. Local clients the service builds receive them.
	engineFactories map[string]tern.EngineFactory

	// Operator loop management.
	operatorMu sync.Mutex
	// freezeHeldOps are the operations this pod held back unstarted under a
	// stop freeze, each with when its start claims may take it again
	// (skipHeldOperation).
	freezeHeldOpsMu sync.Mutex
	freezeHeldOps   map[int64]time.Time
	stopRecovery    chan struct{}
	cancelRecovery  context.CancelFunc
	operatorWake    chan struct{}
	// reservedDriverWake is the reserved driver's own wake channel, set when
	// the pool reserves one (see reservedDriverID). The reserved driver skips
	// deferred-cutover work, so a wake for that work must never be spent on it:
	// it listens here instead of on operatorWake, and every wake goes to both.
	reservedDriverWake chan struct{}
	// claimingStopped records that stopRecovery has been closed, so the claim
	// gate can be closed ahead of StopOperator and closed at most once.
	claimingStopped bool
	// driverPoolServerID is this run's row in driver_pools,
	// set by StartOperator and removed by StopOperator.
	driverPoolServerID string
	recoveryWg         sync.WaitGroup
	// maintenanceWg holds the reaper passes, which share the driver lifecycle
	// but claim nothing and drive nothing. They are waited on apart from the
	// drivers so that a reaper which does not return cannot decide whether the
	// stages that bring this process's own drives down get to run.
	maintenanceWg sync.WaitGroup
	// applyLogPurgeCursor is how far the storage retention pass has walked
	// through the settled applies whose log entries it purges. Only that pass
	// reads and writes it, under applyLogPurgeMu; see purgeApplyLogBatch for
	// when it moves and when it starts over.
	applyLogPurgeMu      sync.Mutex
	applyLogPurgeCursor  storage.ApplyLogPurgeCursor
	operatorPollInterval time.Duration
	strandedReaperEvery  time.Duration
	// operatorHeartbeatEvery overrides OperatorHeartbeatInterval in tests.
	operatorHeartbeatEvery time.Duration
	// dataPlaneDriverCapTimeout overrides dataPlaneDriverCapRefreshTimeout in
	// tests.
	dataPlaneDriverCapTimeout time.Duration
	// operatorHeartbeatDeadline overrides operatorHeartbeatTimeout in tests.
	operatorHeartbeatDeadline time.Duration
	retryableExpiryEvery      time.Duration
	// driversBusy counts this process's operator drivers that currently hold
	// claimed work; it backs the drivers-busy gauge.
	driversBusy atomic.Int64
	// operatorDrivers is the driver pool size StartOperator resolved, read by
	// each driver to decide whether it is the reserved one.
	operatorDrivers atomic.Int64
	// dataPlaneDriverCaps is the max_drivers_per_apply each remote deployment
	// last reported, keyed by deployment and environment. The operator's
	// claims hold each deployment to the lower of it and this server's cap;
	// see refreshDataPlaneDriverCaps.
	dataPlaneDriverCapsMu sync.Mutex
	dataPlaneDriverCaps   map[deploymentCapKey]int
	// webhookEventPurgeCursor is how far the storage retention pass has walked
	// through the webhook inbox. Only that pass reads and writes it, under
	// webhookEventPurgeMu; see purgeWebhookEventBatch for when it moves and
	// when it starts over.
	webhookEventPurgeMu     sync.Mutex
	webhookEventPurgeCursor storage.WebhookEventPurgeCursor
	// heldClaims tracks the apply leases this process's drivers are currently
	// driving under, keyed by apply id. Shutdown hands them back explicitly so a
	// peer driver picks the work up on its next poll, instead of waiting out the
	// staleness window on a claim this process will never use again.
	// While heldClaimsDraining is set, a drive that returns leaves its claim
	// registered: shutdown is collecting the claims to hand back, and a drive
	// returning into it still leaves its apply active for a peer to pick up.
	heldClaimsMu       sync.Mutex
	heldClaims         map[int64]heldClaim
	heldClaimsDraining bool
	// heldOperationClaims tracks the operation leases this process's drivers are
	// currently driving under, keyed by apply_operation id. Every claimed drive
	// holds one; a single-operation drive holds a parent apply lease as well.
	// Both have to be handed back for the work to be claimable again, because
	// the operation claim is what the next poll looks at first.
	// heldOperationClaimsDraining mirrors heldClaimsDraining for operations.
	heldOperationClaimsMu       sync.Mutex
	heldOperationClaims         map[int64]heldOperationClaim
	heldOperationClaimsDraining bool
	// resumeObservers records, per apply id, the progress comment observer
	// this process attached to an in-flight rollout, so later claims here do
	// not attach another: observers in one process share one progress-comment
	// authority owner, so two live ones could both edit. An entry names the
	// stop summary comment it was attached against (zero when the rollout had
	// not stopped), and each stop posts its own summary comment, so a later
	// stop of the same rollout never matches the entry an earlier attach left
	// behind. Its generation lets a drive forget only the entry it saw, never
	// one another drive in this process attached since.
	resumeObserversMu   sync.Mutex
	resumeObservers     map[int64]resumeObserverEntry
	resumeObserverCount uint64

	remoteHealthMu       sync.Mutex
	remoteHealthCancel   context.CancelFunc
	remoteHealthWg       sync.WaitGroup
	remoteHealthInterval time.Duration

	// Webhook inbox metrics monitor loop management.
	webhookInboxMu       sync.Mutex
	webhookInboxCancel   context.CancelFunc
	webhookInboxWg       sync.WaitGroup
	webhookInboxInterval time.Duration

	freezeMonitorMu     sync.Mutex
	freezeMonitorCancel context.CancelFunc
	freezeMonitorWg     sync.WaitGroup
	// freezeMonitorSeen holds every environment the monitor has reported
	// frozen, so each keeps a series that returns to 0.
	freezeMonitorSeen map[string]bool
	// freezeMetricsInterval overrides FreezeMetricsInterval when positive,
	// so a test can watch the monitor loop itself.
	freezeMetricsInterval time.Duration

	// Operator stuck-pending apply monitor loop management.
	stuckPendingMu     sync.Mutex
	stuckPendingCancel context.CancelFunc
	stuckPendingWg     sync.WaitGroup

	// Pending drops driver loop management.
	pendingDropDriverMu     sync.Mutex
	pendingDropDriverCancel context.CancelFunc
	pendingDropDriverWg     sync.WaitGroup

	// OnApplyRecovered is called after the operator claims an apply and before
	// ResumeApply starts the engine/poller. Set by the webhook handler to attach
	// an observer for PR comments.
	OnApplyRecovered RecoveryCallback

	// OnStoppedApplyClaimed is called after a driver claims a stopped apply,
	// before the drive starts, on both single- and multi-operation drives. A
	// start claim has already committed the apply out of stopped; a claim that
	// delivers a pending cancel leaves it stopped until the drive settles it.
	// Set by the webhook handler to move the PR Check Run off "stopped", which
	// it republishes from the apply's state in storage, so both claims show
	// what storage records. It must not block: the drive waits on it.
	OnStoppedApplyClaimed func(apply *storage.Apply)

	// OnPRSchemaAdmission rechecks a PR before planning or accepting a new apply.
	OnPRSchemaAdmission func(context.Context, string, int, string) error

	// OnQueuedStartWithdrawn is called after a stop withdrew a start no driver
	// had acted on, whatever surface sent the stop. The apply never left
	// stopped, so no drive runs to update its PR, which would otherwise end on
	// the start's acknowledgement. Set by the webhook handler to tell the PR
	// the start was withdrawn. caller is the stop's caller. It must not block:
	// the stop's response waits on it.
	OnQueuedStartWithdrawn func(apply *storage.Apply, caller string)

	// OnApplyTerminalSummary is called after an apply is terminalized by the
	// aggregate projection CAS or by retryable expiry. Set by the webhook handler to publish the
	// apply-level terminal PR summary and refresh GitHub check state; the
	// summary-marker claim inside the publish path keeps it exactly-once
	// against any still-live per-driver observer.
	OnApplyTerminalSummary ApplyTerminalSummaryCallback

	// OnRestoreOnlyRollbackStored is called after a rollback whose only work
	// was restoring tables from quarantine is stored as a completed rollback
	// apply. No drive runs for that apply, so this is how its PR check reaches
	// the outcome a completed rollback's terminal refresh gives it. Set by the
	// webhook handler to run that refresh. It must not block: the apply's
	// response waits on it.
	OnRestoreOnlyRollbackStored func(apply *storage.Apply)

	// OnMergeGateRecorded is called after a drive tail durably records a
	// merge gate request. A merge gate consumer registers it to start draining
	// at once instead of on its next poll; the durable request row stays the
	// source of truth, so a lost wake-up only costs poll latency, never the
	// fan-out.
	//
	// Registration doubles as the drive tails' consumer signal: when nil,
	// nothing on this server drains requests or refreshes PR check state, so
	// drive tails skip recording entirely. Implementations must be non-blocking and safe
	// for concurrent drivers.
	OnMergeGateRecorded func()

	pendingObserverMu sync.Mutex
	pendingObservers  map[pendingObserverKey]*pendingObserverEntry

	// storageSchemaService answers the storage schema routes for this server's
	// own storage database. An embedder registers it with
	// SetStorageSchemaService once it has resolved the storage DSN and dialect
	// it booted with; it is nil in builds that never resolve one, and the
	// routes refuse rather than guess at a database.
	storageSchemaMu      sync.RWMutex
	storageSchemaService tern.StorageSchemaService
}

// SetApplyObserver sets a progress observer on the tern client for an apply.
// The observer receives progress and terminal notifications from the poller.
func (s *Service) SetApplyObserver(database, deployment, environment string, applyID int64, observer tern.ProgressObserver) {
	deployment, err := s.deploymentForDatabaseEnvironment(database, deployment, environment)
	if err != nil {
		s.logger.Error("failed to resolve tern deployment for observer",
			"database", database, "deployment", deployment, "environment", environment, "apply_id", applyID, "error", err)
		return
	}
	client, err := s.RoutingTernClient()
	if err != nil {
		s.logger.Error("failed to get routing tern client for observer",
			"database", database, "deployment", deployment, "environment", environment, "apply_id", applyID, "error", err)
	} else {
		client.SetObserver(applyID, observer)
	}

	// A known apply can already be running by the time its observer is created,
	// so also attach directly to the concrete deployment client.
	deploymentClient, err := s.TernClient(deployment, environment)
	if err != nil {
		s.logger.Error("failed to get tern client for observer",
			"database", database, "deployment", deployment, "environment", environment, "apply_id", applyID, "error", err)
		return
	}
	deploymentClient.SetObserver(applyID, observer)
}

// SetPendingObserver stores an observer for the next apply request for this
// target. ExecuteApply registers it on the durable apply before operator
// dispatch can start. The returned handle names this registration; a command
// whose apply request fails withdraws it with ClearPendingObserver. When the
// target cannot be resolved nothing is stored and the zero handle is returned.
func (s *Service) SetPendingObserver(database, deployment, environment string, observer tern.ProgressObserver) PendingObserverHandle {
	deployment, err := s.deploymentForDatabaseEnvironment(database, deployment, environment)
	if err != nil {
		s.logger.Error("failed to resolve tern deployment for pending observer",
			"database", database, "deployment", deployment, "environment", environment, "error", err)
		return PendingObserverHandle{}
	}

	key := pendingObserverKey{database: database, deployment: deployment, environment: environment}
	entry := &pendingObserverEntry{observer: observer}
	s.pendingObserverMu.Lock()
	defer s.pendingObserverMu.Unlock()
	if s.pendingObservers == nil {
		s.pendingObservers = make(map[pendingObserverKey]*pendingObserverEntry)
	}
	s.pendingObservers[key] = entry
	return PendingObserverHandle{key: key, entry: entry}
}

// ClearPendingObserver withdraws the registration named by handle when its
// apply request will not produce an apply. The slot is keyed by target, so a
// competing command on the same target may have registered its own observer
// since; only the caller's registration is removed, never a later one whose
// apply has yet to consume it, and a registration ExecuteApply already
// consumed is left alone. The zero handle clears nothing.
func (s *Service) ClearPendingObserver(handle PendingObserverHandle) {
	if handle.entry == nil {
		return
	}
	s.pendingObserverMu.Lock()
	defer s.pendingObserverMu.Unlock()
	if s.pendingObservers[handle.key] == handle.entry {
		delete(s.pendingObservers, handle.key)
	}
}

// HasPendingObserver reports whether an observer is registered for the next
// apply on this target, without consuming it. A command that withdrew its
// observer after a failed apply request leaves the slot empty; callers use
// this to check that nothing stale is waiting to attach to an apply the failed
// command did not create.
func (s *Service) HasPendingObserver(database, deployment, environment string) bool {
	key := pendingObserverKey{database: database, deployment: deployment, environment: environment}

	s.pendingObserverMu.Lock()
	defer s.pendingObserverMu.Unlock()
	_, ok := s.pendingObservers[key]
	return ok
}

func (s *Service) consumePendingObserver(database, deployment, environment string) tern.ProgressObserver {
	key := pendingObserverKey{database: database, deployment: deployment, environment: environment}

	s.pendingObserverMu.Lock()
	defer s.pendingObserverMu.Unlock()
	entry := s.pendingObservers[key]
	delete(s.pendingObservers, key)
	if entry == nil {
		return nil
	}
	return entry.observer
}

// New creates a new SchemaBot service.
//
// The storage parameter is the database storage implementation. For production,
// use mysql.New(db) with a connected *sql.DB. For testing, use a mock.
//
// Pre-created ternClients can be passed to inject mock clients for testing.
// Pass nil to use lazy client creation from config.TernDeployments.
func New(st storage.Storage, config *ServerConfig, ternClients map[string]tern.Client, logger *slog.Logger) *Service {
	if ternClients == nil {
		ternClients = make(map[string]tern.Client)
	}
	s := &Service{
		storage:              st,
		config:               config,
		ternClients:          ternClients,
		engineFactories:      make(map[string]tern.EngineFactory),
		logger:               logger,
		clock:                clock.Real{},
		operatorPollInterval: OperatorPollInterval,
		pullBudget:           apitypes.PullBudget,
		planBudget:           apitypes.PlanRequestBudget,
		strandedReaperEvery:  StrandedReaperInterval,
		retryableExpiryEvery: RetryableExpiryInterval,
		remoteHealthInterval: RemoteDeploymentHealthCheckInterval,
		webhookInboxInterval: WebhookInboxMetricsInterval,
		pendingObservers:     make(map[pendingObserverKey]*pendingObserverEntry),
		heldClaims:           make(map[int64]heldClaim),
		heldOperationClaims:  make(map[int64]heldOperationClaim),
	}
	s.buildRateLimiters()
	return s
}

// buildRateLimiters (re)builds the endpoint limiters from the current config
// and clock. An endpoint's limiters are left nil when its rate limiting is
// disabled, which the request path reads as "not enforced" and returns on
// before it spends or records anything.
//
// Enforcement being off is worth one line at startup: an unbounded endpoint is
// a deliberate choice, and an operator watching a target or a GitHub quota
// absorb traffic should be able to tell from the server's own logs whether a
// budget was ever in play.
func (s *Service) buildRateLimiters() {
	s.buildPullRateLimiters()
	s.buildChecksInspectRateLimiter()
}

func (s *Service) buildPullRateLimiters() {
	if s.config == nil || !s.config.PullRateLimitEnabled() {
		s.pullPerCallerLimiter = nil
		s.pullPerTargetLimiter = nil
		s.logger.Info("pull endpoint rate limiting is disabled; pull requests will not be bounded by a request budget")
		return
	}
	perCaller := s.config.PullPerCallerRateLimit()
	perTarget := s.config.PullPerTargetRateLimit()
	s.pullPerCallerLimiter = ratelimit.New(perCaller, s.clock)
	s.pullPerTargetLimiter = ratelimit.New(perTarget, s.clock)
	s.logger.Info("pull endpoint rate limiting is enabled",
		"per_caller_requests_per_minute", perCaller.RequestsPerMinute,
		"per_caller_burst", perCaller.Burst,
		"per_target_requests_per_minute", perTarget.RequestsPerMinute,
		"per_target_burst", perTarget.Burst,
	)
}

func (s *Service) buildChecksInspectRateLimiter() {
	if s.config == nil || !s.config.ChecksInspectRateLimitEnabled() {
		s.checksInspectLimiter = nil
		s.logger.Info("check inspection rate limiting is disabled; inspections will not be bounded by a request budget")
		return
	}
	perCaller := s.config.ChecksInspectPerCallerRateLimit()
	s.checksInspectLimiter = ratelimit.New(perCaller, s.clock)
	s.logger.Info("check inspection rate limiting is enabled",
		"per_caller_requests_per_minute", perCaller.RequestsPerMinute,
		"per_caller_burst", perCaller.Burst,
	)
}

// RegisterEngine registers an Engine implementation for a database type this
// build does not provide natively (the built-in types are unaffected). Call it
// during setup, before serving: local clients the service builds for that type
// use the registered factory. It is the extension point for an embedding
// service to supply an engine without the core depending on its package.
//
// It validates its inputs so a misconfiguration fails fast at setup rather than
// as a confusing downstream error (or a panic on a nil factory).
//
// A registered type must also map to a registered SQL dialect
// (schema.DialectForDatabaseType): drift comparison classifies and
// canonicalizes DDL with the dialect's parser and fails closed on a type
// whose dialect has no parser, so an engine registered without a dialect
// mapping could plan but never pass the drift gate. Registration rejects
// such a type here, at setup, rather than surfacing it as a blocked drift
// gate on every schema change against that database.
func (s *Service) RegisterEngine(databaseType string, factory tern.EngineFactory) error {
	if databaseType == "" {
		return fmt.Errorf("register engine: database type must not be empty")
	}
	if factory == nil {
		return fmt.Errorf("register engine for database type %q: factory must not be nil", databaseType)
	}
	if _, err := ddl.ParserForDialect(schema.DialectForDatabaseType(databaseType)); err != nil {
		return fmt.Errorf("register engine for database type %q: %w", databaseType, err)
	}
	s.ternMu.Lock()
	defer s.ternMu.Unlock()
	if s.engineFactories == nil {
		s.engineFactories = make(map[string]tern.EngineFactory)
	}
	s.engineFactories[databaseType] = factory
	// A remembered failure may be a missing engine for this type; the next
	// caller resolves again with the factory in place. Bumping the generation
	// keeps a resolution still running from the old registry from recording
	// its failure after this.
	clear(s.ternFailures)
	s.engineGeneration++
	return nil
}

// SetClock overrides the time source used by orchestration loops (currently
// the operator claim-duration measurement). Must be called before
// StartOperator — once operator drivers are running they read s.clock
// concurrently, so swapping the field is rejected to avoid a data race.
// Production callers should leave the default clock.Real{} in place; tests
// use clock.NewFake to make timing observable. A nil or typed-nil c is
// coalesced to clock.Real{} via clock.Default.
//
// The endpoint rate limiters are rebuilt on the new clock, which also discards
// whatever budget they had already spent. That is intentional: swapping the
// time source out from under a running token bucket would leave it refilling
// against a clock that no longer moves the way it did when the tokens were
// taken.
func (s *Service) SetClock(c clock.Clock) error {
	s.operatorMu.Lock()
	defer s.operatorMu.Unlock()
	if s.stopRecovery != nil {
		return fmt.Errorf("cannot change clock while operator is running")
	}
	s.clock = clock.Default(c)
	s.buildRateLimiters()
	return nil
}

// SetOperatorPollInterval sets the operator driver poll interval.
// Most deployments should use the default interval; this is a low-level
// embedding hook for callers that need to tune the operator loop directly.
// Call before StartOperator so drivers create their tickers with the intended
// interval.
func (s *Service) SetOperatorPollInterval(interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("operator poll interval must be positive")
	}
	s.operatorMu.Lock()
	defer s.operatorMu.Unlock()
	if s.stopRecovery != nil {
		return fmt.Errorf("operator already running")
	}
	s.operatorPollInterval = interval
	return nil
}

// TernClient returns the Tern client for the given deployment and environment.
// Clients are created lazily on first use, so Tern connection failures only
// affect requests to that specific deployment/environment rather than blocking
// SchemaBot startup.
// For single-deployment setups, use DefaultDeployment ("default") as the deployment.
//
// The method first checks for config-based database registration (local mode),
// then uses TernDeployments for gRPC mode.
//
// Building a local client resolves its DSN and token, which can call a secrets
// backend that is slow or down. That work never runs under ternMu, so a slow
// deployment cannot stall plan and apply traffic for any other. Concurrent
// first callers of one deployment share a single resolution, and a failed
// resolution is remembered for ternClientFailureTTL so a broken secret does not
// make every request repeat the slow lookup.
func (s *Service) TernClient(deployment, environment string) (tern.Client, error) {
	return s.ternClientContext(context.Background(), deployment, environment)
}

// ternClientContext is TernClient for a caller with a deadline. It stops
// waiting for a first resolution when ctx ends, so a slow secrets lookup cannot
// hold a bounded request past its budget. The resolution itself is shared and
// keeps running, so the next caller still finds its client or its failure.
func (s *Service) ternClientContext(ctx context.Context, deployment, environment string) (tern.Client, error) {
	if deployment == "" {
		deployment = DefaultDeployment
	}
	key := deployment + "/" + environment

	if client, failure := s.lookupTernClient(key); client != nil {
		return client, nil
	} else if failure != nil {
		return nil, failure
	}

	resolved := s.ternFlight.DoChan(key, func() (client any, err error) {
		// DoChan runs the resolution in its own goroutine and re-raises a panic
		// there, where nothing recovers it. Turning a panic into an error keeps
		// a bug in one deployment's config or secrets path to a failed request
		// instead of a crashed server.
		defer func() {
			if r := recover(); r != nil {
				s.logger.Error("tern client resolution panicked; the request fails and the server keeps serving",
					"deployment", deployment, "environment", environment, "panic", r, "stack", string(debug.Stack()))
				client, err = nil, fmt.Errorf("resolve tern client for %s: panicked: %v: %w", key, r, errTernClientPanicked)
			}
		}()
		return s.resolveTernClient(key, deployment, environment)
	})
	var result singleflight.Result
	select {
	case result = <-resolved:
	case <-ctx.Done():
		return nil, fmt.Errorf("wait for tern client %s: %w", key, ctx.Err())
	}
	if result.Err != nil {
		return nil, result.Err
	}
	client, ok := result.Val.(tern.Client)
	if !ok {
		return nil, fmt.Errorf("resolve tern client for %s: unexpected result type %T", key, result.Val)
	}
	return client, nil
}

// ternClientFailureTTL is how long a failed local client resolution is
// remembered before the next caller tries again. It is shorter than the 10
// second bound on one secrets lookup, so a secret fixed at the source takes
// effect within a few seconds even when nothing invalidates the entry, while a
// deployment with a broken secret costs at most one slow lookup per interval
// instead of one per request.
const ternClientFailureTTL = 5 * time.Second

// ternResolveFailure is a remembered failed local client resolution.
type ternResolveFailure struct {
	err       error
	failedAt  time.Time
	expiresAt time.Time
}

// lookupTernClient reads the client cache and the remembered failures under
// ternMu and does nothing else under it. It returns the cached client, or the
// cached failure wrapped so the caller can tell it is not a fresh attempt, or
// neither when the key has to be resolved.
func (s *Service) lookupTernClient(key string) (tern.Client, error) {
	s.ternMu.Lock()
	defer s.ternMu.Unlock()

	if client, ok := s.ternClients[key]; ok {
		return client, nil
	}
	failure, ok := s.ternFailures[key]
	if !ok {
		return nil, nil
	}
	now := s.clock.Now()
	if !now.Before(failure.expiresAt) {
		delete(s.ternFailures, key)
		return nil, nil
	}
	s.logger.Debug("returning the cached tern client failure from the last attempt",
		"key", key, "failed_ago", now.Sub(failure.failedAt).String(), "retry_in", failure.expiresAt.Sub(now).String())
	return nil, fmt.Errorf("tern client for %s is unavailable: cached failure from the last attempt %s ago, retrying in %s: %w",
		key, now.Sub(failure.failedAt).Round(time.Millisecond), failure.expiresAt.Sub(now).Round(time.Millisecond), failure.err)
}

// resolveTernClient builds and installs the client for key. It runs as the one
// shared resolution for the key and takes ternMu only briefly, never across a
// DSN or secret lookup.
func (s *Service) resolveTernClient(key, deployment, environment string) (tern.Client, error) {
	// A resolution that finished between the caller's lookup and this flight
	// has already installed the client or recorded its failure.
	client, failure := s.lookupTernClient(key)
	if client != nil {
		return client, nil
	}
	if failure != nil {
		return nil, failure
	}

	// Try local mode first (config-based database registration)
	if dbConfig := s.config.Database(deployment); dbConfig != nil {
		envConfig, ok := dbConfig.Environments[environment]
		switch {
		case !ok:
			s.logger.Debug("database config does not contain this environment, using remote tern deployment",
				"database", deployment, "environment", environment)
		case !envConfig.HasLocalDSN():
			s.logger.Debug("database config does not contain a local DSN, using remote tern deployment",
				"database", deployment, "environment", environment)
		default:
			return s.createLocalTernClient(key, deployment, environment, dbConfig.Type, envConfig)
		}
	}
	return s.createRemoteTernClient(key, deployment, environment)
}

// createLocalTernClient builds a local client outside ternMu and installs it. A
// failure is logged once for this attempt and remembered for
// ternClientFailureTTL.
func (s *Service) createLocalTernClient(key, deployment, environment, dbType string, envConfig EnvironmentConfig) (tern.Client, error) {
	build := s.newLocalTernClientFn
	if build == nil {
		build = s.newLocalTernClient
	}
	s.ternMu.Lock()
	generation := s.engineGeneration
	s.ternMu.Unlock()
	client, err := build(key, deployment, dbType, envConfig)
	if err != nil {
		if registered := s.recordTernFailure(key, deployment, environment, dbType, generation, err); registered != nil {
			return registered, nil
		}
		return nil, err
	}
	installed, created, err := s.installTernClient(key, client)
	if err != nil {
		return nil, err
	}
	if created {
		s.logger.Info("created local tern client", "key", key, "type", dbType, "deployment", deployment, "environment", environment)
	}
	return installed, nil
}

// recordTernFailure logs a failed local client resolution and remembers it so
// callers within ternClientFailureTTL get the error without another lookup.
// generation is the engine registry generation the resolution started under.
//
// A client registered for the key while the resolution ran is returned, and
// the caller serves it instead of the failure, as a successful build would
// defer to it. A cancelled resolution says nothing about the deployment, and a
// failure from a registry that RegisterEngine has since replaced may be one
// the new factory fixes, so both are logged but not remembered.
func (s *Service) recordTernFailure(key, deployment, environment, dbType string, generation uint64, err error) tern.Client {
	attrs := []any{"key", key, "deployment", deployment, "environment", environment, "database_type", dbType, "error", err}

	s.ternMu.Lock()
	if registered, ok := s.ternClients[key]; ok {
		s.ternMu.Unlock()
		s.logger.Warn("tern client resolution failed, but a client was registered for this deployment while it ran; serving the registered client", attrs...)
		return registered
	}
	if errors.Is(err, context.Canceled) {
		s.ternMu.Unlock()
		s.logger.Warn("tern client resolution was cancelled; the next request resolves it again", attrs...)
		return nil
	}
	if generation != s.engineGeneration {
		s.ternMu.Unlock()
		s.logger.Warn("tern client resolution failed while an engine was registered; the failure is not remembered and the next request resolves again", attrs...)
		return nil
	}
	if s.ternFailures == nil {
		s.ternFailures = make(map[string]ternResolveFailure)
	}
	now := s.clock.Now()
	s.ternFailures[key] = ternResolveFailure{err: err, failedAt: now, expiresAt: now.Add(ternClientFailureTTL)}
	s.ternMu.Unlock()

	s.logger.Error("tern client resolution failed; requests for this deployment get this failure until the retry time",
		append(attrs, "cached_for", ternClientFailureTTL.String())...)
	return nil
}

// installTernClient stores a newly built client under ternMu. A client already
// installed for the key (a registered client, or one from an earlier
// resolution) wins and the new one is closed, and so is a client built after
// Close. created reports whether the new client is the one now installed.
func (s *Service) installTernClient(key string, client tern.Client) (installed tern.Client, created bool, err error) {
	s.ternMu.Lock()
	if s.ternClosed {
		s.ternMu.Unlock()
		utils.CloseAndLog(client)
		return nil, false, fmt.Errorf("install tern client for %s: service is closed", key)
	}
	if existing, ok := s.ternClients[key]; ok {
		s.ternMu.Unlock()
		utils.CloseAndLog(client)
		s.logger.Debug("closed a tern client that lost the install race", "key", key)
		return existing, false, nil
	}
	s.ternClients[key] = client
	if s.ternBuilt == nil {
		s.ternBuilt = make(map[string]struct{})
	}
	s.ternBuilt[key] = struct{}{}
	delete(s.ternFailures, key)
	s.ternMu.Unlock()
	return client, true, nil
}

// createRemoteTernClient serves a deployment that has no local DSN: an
// explicitly configured gRPC endpoint, else the default client. Building a gRPC
// client dials lazily and makes no network call.
func (s *Service) createRemoteTernClient(key, deployment, environment string) (tern.Client, error) {
	// Prefer an explicitly configured gRPC endpoint (TernDeployments) for this
	// deployment/environment over the dynamic default client.
	address, err := s.config.TernDeployments.Endpoint(deployment, environment)
	if err != nil {
		// Only fall back when the target is simply absent from TernDeployments.
		// An entry that exists but is misconfigured (e.g. an empty endpoint)
		// must fail closed rather than silently route to the default client.
		if errors.Is(err, errTernDeploymentNotConfigured) {
			// A configured default client serves any deployment/environment with
			// no static local DSN and no configured endpoint — typically a
			// TargetRouter that resolves the connection from the request's target.
			// This lets the durable-apply operator resolve dynamically-routed
			// targets without a per-request RegisterTernClient. It is shared across
			// keys (the router resolves per request), so it is not cached here.
			s.ternMu.Lock()
			defaultClient := s.defaultTernClient
			s.ternMu.Unlock()
			if defaultClient != nil {
				s.logger.Debug("using default tern client for dynamic target resolution", "deployment", deployment, "environment", environment)
				return defaultClient, nil
			}
			if deployment == DefaultDeployment {
				return nil, fmt.Errorf("not found in server configuration: %w", errTernDeploymentNotConfigured)
			}
		}
		return nil, err
	}

	// Create gRPC client lazily
	// Pass storage so GRPCClient can manage applies (heartbeats, progress tracking)
	client, err := tern.NewGRPCClient(tern.Config{
		Address:        address,
		Storage:        s.storage,
		Logger:         s.logger,
		ChangeEventApp: s.config.DatabaseApp,
	})
	if err != nil {
		// The client dials lazily, so a failure here is the address itself,
		// such as one without a port, never an unreachable engine.
		return nil, fmt.Errorf("create tern client for %s: %w: %w", key, errTernClientConfig, err)
	}

	installed, _, err := s.installTernClient(key, client)
	return installed, err
}

// RoutingTernClient returns a client that routes requests from server
// configuration and stored execution metadata. It is safe for Plan, Apply, and
// PullSchema routing; handlers that branch on transport mode must continue to
// use deployment-scoped clients until transport metadata is request-scoped.
func (s *Service) RoutingTernClient() (*tern.RoutingClient, error) {
	if s.config == nil {
		return nil, fmt.Errorf("server config is required for routing tern client")
	}
	if s.storage == nil {
		return nil, fmt.Errorf("storage is required for routing tern client")
	}

	s.ternMu.Lock()
	defer s.ternMu.Unlock()
	if s.routingTernClient != nil {
		return s.routingTernClient, nil
	}

	client, err := tern.NewRoutingClient(tern.RoutingClientConfig{
		Resolver:             s.config,
		PlanLookup:           s.storage.Plans(),
		ApplyLookup:          s.storage.Applies(),
		ApplyOperationLookup: s.storage.ApplyOperations(),
		ClientForDeployment: func(_ context.Context, deployment, environment string) (tern.Client, error) {
			return s.TernClient(deployment, environment)
		},
	})
	if err != nil {
		return nil, fmt.Errorf("create routing tern client: %w", err)
	}
	s.routingTernClient = client
	s.logger.Info("created routing tern client")
	return client, nil
}

// RegisterTernClient registers a tern client for the given deployment and
// environment. This allows embedders to add clients dynamically as they
// are created (e.g., lazily per-cluster).
//
// Registering also forgets any remembered resolution failure for the key, so a
// client supplied after a failed lookup takes effect at once.
//
// A client the service built for the key stays open when it is replaced, because
// a drive or handler may still be using the client it got from TernClient.
// Close closes it along with the cached clients. A client an embedder supplied
// earlier is neither closed nor retained, because the embedder owns it. Once the
// service is closed, the client is closed instead of installed, because Close
// has already run and nothing could have received it.
func (s *Service) RegisterTernClient(deployment, environment string, client tern.Client) {
	if deployment == "" {
		deployment = DefaultDeployment
	}
	key := deployment + "/" + environment

	s.ternMu.Lock()
	if s.ternClosed {
		s.ternMu.Unlock()
		s.logger.Warn("service is closed; the tern client being registered is closed instead of installed",
			"key", key, "deployment", deployment, "environment", environment)
		if err := client.Close(); err != nil {
			s.logger.Warn("closing the tern client registered after the service closed failed",
				"key", key, "deployment", deployment, "environment", environment, "error", err)
		}
		return
	}
	// Registering the built client again changes nothing about who owns it, so
	// it keeps its mark and is retired if a later registration replaces it.
	var retired tern.Client
	if _, built := s.ternBuilt[key]; built && !sameTernClient(s.ternClients[key], client) {
		retired = s.ternClients[key]
		delete(s.ternBuilt, key)
		s.ternRetired = append(s.ternRetired, retiredTernClient{key: key, client: retired})
	}
	s.ternClients[key] = client
	delete(s.ternFailures, key)
	s.ternMu.Unlock()

	if retired != nil {
		s.logger.Info("the registered tern client replaced one the service built; the replaced client stays open until the service closes",
			"key", key, "deployment", deployment, "environment", environment)
	}
}

// retiredTernClient is a built client a registered client replaced, with the
// cache key it was built for.
type retiredTernClient struct {
	key    string
	client tern.Client
}

// retiredTernClientsLocked returns the retired clients that are not cached
// again under any key. A retired client that was registered again is shut down
// as a cached client, so leaving it out here halts and closes it once. The
// caller holds ternMu.
func (s *Service) retiredTernClientsLocked() []retiredTernClient {
	retired := make([]retiredTernClient, 0, len(s.ternRetired))
	for _, entry := range s.ternRetired {
		cachedAgain := false
		for _, cached := range s.ternClients {
			if sameTernClient(entry.client, cached) {
				cachedAgain = true
				break
			}
		}
		if cachedAgain {
			s.logger.Debug("retired tern client is cached again; it is shut down with the cached clients",
				"key", entry.key)
			continue
		}
		retired = append(retired, entry)
	}
	return retired
}

// sameTernClient reports whether a and b are the same client. Clients whose
// type cannot be compared are treated as different, so comparing them never
// panics.
func sameTernClient(a, b tern.Client) bool {
	if a == nil || b == nil {
		return false
	}
	ta, tb := reflect.TypeOf(a), reflect.TypeOf(b)
	if ta != tb || !ta.Comparable() {
		return false
	}
	return a == b
}

// SetDefaultTernClient sets a fallback tern client used by TernClient for any
// deployment/environment that has no static local DSN configured. Pass a
// TargetRouter so the durable-apply operator and routing client resolve the
// connection from each request's target — the dynamic-resolution counterpart to
// RegisterTernClient, without needing one registration per deployment.
// SetCheckRunBackfiller wires the webhook handler's Check Run backfill entry
// point into the API service, so the checks operator endpoints can replay the
// auto-plan flow for a PR. Set once during serve startup, before traffic.
func (s *Service) SetCheckRunBackfiller(b CheckRunBackfiller) {
	s.checkRunBackfiller = b
}

func (s *Service) SetDefaultTernClient(client tern.Client) {
	s.ternMu.Lock()
	defer s.ternMu.Unlock()
	s.defaultTernClient = client
}

// malformedTokenError builds an error for a token that did not parse into a
// name:value pair. The secrets resolver returns literal (unprefixed) values
// as-is, so when the resolved token equals the configured ref the ref *is* the
// raw credential and must not be echoed. Only a true reference indirection
// (ref resolved to a different value, e.g. via env:/file:/secretsmanager:) is
// safe to print; for a literal we redact it, since the config key alone is
// enough for triage.
// markMissingSecretFile marks a DSN or token source naming a file that does not
// exist as a configuration error. Any other resolution failure, such as a
// secrets backend call, is left unmarked so a later attempt can succeed.
func markMissingSecretFile(err error) error {
	if errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("%w: %w", errTernClientConfig, err)
	}
	return err
}

func malformedTokenError(key, ref, resolved, requirement string) error {
	if resolved != ref {
		return fmt.Errorf("token for %s resolved from %q %s: %w", key, ref, requirement, errTernClientConfig)
	}
	return fmt.Errorf("token for %s (literal value redacted) %s: %w", key, requirement, errTernClientConfig)
}

func (s *Service) newLocalTernClient(key, database, dbType string, envConfig EnvironmentConfig) (tern.Client, error) {
	// Resolve target DSN (handles env:, file: prefixes and structured DSN sources)
	targetDSN, err := envConfig.ResolveDSN(dbType)
	if err != nil {
		return nil, fmt.Errorf("resolve DSN for %s: %w", key, markMissingSecretFile(err))
	}

	// Resolve PlanetScale token if configured. Token validation is intentionally
	// first-use here (at client creation) rather than fail-fast at config load,
	// unlike revert_window_duration: resolving a token may require a call to a
	// secrets backend, so it is deferred until the client is actually built.
	var tokenName, tokenValue string
	if envConfig.TokenSecretRef != "" {
		token, err := secrets.Resolve(envConfig.TokenSecretRef, "")
		if err != nil {
			return nil, fmt.Errorf("resolve token for %s: %w", key, markMissingSecretFile(err))
		}
		parts := strings.SplitN(token, ":", 2)
		if len(parts) != 2 {
			return nil, malformedTokenError(key, envConfig.TokenSecretRef, token, "must be in name:value format")
		}
		tokenName = strings.TrimSpace(parts[0])
		tokenValue = strings.TrimSpace(parts[1])
		if tokenName == "" || tokenValue == "" {
			return nil, malformedTokenError(key, envConfig.TokenSecretRef, token, "must be in name:value format with a non-empty name and value")
		}
	}

	// LocalClient uses SchemaBot's storage directly. ServerConfig.Validate
	// rejects an unparseable or non-positive revert_window_duration at config
	// load; parsing here fails closed rather than silently falling back to the
	// default window.
	var revertWindow time.Duration
	if envConfig.RevertWindowDuration != "" {
		d, err := time.ParseDuration(envConfig.RevertWindowDuration)
		if err != nil {
			return nil, fmt.Errorf("parse revert_window_duration %q for %s: %w: %w", envConfig.RevertWindowDuration, key, errTernClientConfig, err)
		}
		if d <= 0 {
			return nil, fmt.Errorf("revert_window_duration %q for %s must be positive (omit it to use the engine default): %w", envConfig.RevertWindowDuration, key, errTernClientConfig)
		}
		revertWindow = d
		// Revert is engine-dependent: only Vitess/PlanetScale honors a revert
		// window. A window configured on a plain MySQL database is accepted but
		// ignored, so warn to surface the likely misconfiguration.
		if dbType == storage.DatabaseTypeMySQL {
			s.logger.Warn("revert_window_duration is configured but ignored for a MySQL database; revert is engine-dependent",
				"key", key, "database", database, "revert_window_duration", revertWindow.String())
		}
	}
	metadata := map[string]string{
		"organization": envConfig.Organization,
		"token_name":   tokenName,
		"token_value":  tokenValue,
	}
	if envConfig.Database != "" {
		metadata["database"] = envConfig.Database
	}
	if revertWindow > 0 {
		metadata["revert_window_duration"] = revertWindow.String()
	}
	if envConfig.APIURL != "" {
		metadata["api_url"] = envConfig.APIURL
	}
	// Stated either way rather than only when disabled: a data plane that
	// predates the opt-in default reads an absent key as "quarantine", so
	// leaving it out during a rolling deploy would quarantine on a deployment
	// that has turned the quarantine off.
	metadata["pending_drops"] = strconv.FormatBool(s.config.PendingDropsEnabled())
	// The retention lets the data plane report when each copy it lists
	// expires. An invalid retention is left out, and Validate() rejects it
	// before startup.
	if retention, err := s.config.PendingDropsRetention(); err != nil {
		s.logger.Warn("pending drops retention is invalid; quarantined tables are listed without an expiry", "error", err)
	} else {
		metadata[tern.PendingDropsRetentionMetadataKey] = retention.String()
	}
	// No background cleaner runs: the control plane's drivers expire every
	// copy it records. The key still says so, for a client that reads it.
	metadata[tern.PendingDropsCleanupMetadataKey] = tern.PendingDropsCleanupOff
	metadata[tern.PendingDropsExpiryMetadataKey] = s.config.PendingDropsExpiry()
	spiritMetadata, err := s.config.SpiritMetadata()
	if err != nil {
		return nil, fmt.Errorf("resolve spirit config for %s: %w", key, err)
	}
	maps.Copy(metadata, spiritMetadata)
	directMetadata, err := s.config.DirectExecutionMetadata(&envConfig, dbType)
	if err != nil {
		return nil, fmt.Errorf("resolve direct_execution metadata for %s: %w", key, err)
	}
	maps.Copy(metadata, directMetadata)
	// RegisterEngine writes the factory registry under ternMu, and the client is
	// built without that lock, so the client gets a copy taken under it rather
	// than the shared map.
	s.ternMu.Lock()
	engineFactories := maps.Clone(s.engineFactories)
	s.ternMu.Unlock()
	client, err := tern.NewLocalClient(tern.LocalConfig{
		Database:                              database,
		Type:                                  dbType,
		TargetDSN:                             targetDSN,
		TableOwner:                            envConfig.TableOwner,
		Metadata:                              metadata,
		PostgresNativeSafeTableSizeLimitBytes: s.config.Postgres.NativeSafeTableSizeLimit(),
		PostgresConcurrentIndexMaxDuration:    s.config.Postgres.ConcurrentIndexMaxDurationOrDefault(),
		PostgresValidateMaxDuration:           s.config.Postgres.ValidateMaxDurationOrDefault(),
		WakeOperator:                          s.wakeOperator,
		EngineFactories:                       engineFactories,
	}, s.storage, s.logger)
	if errors.Is(err, tern.ErrEngineNotRegistered) {
		return nil, fmt.Errorf("create local tern client for %s: %w: %w", key, errTernClientConfig, err)
	}
	if err != nil {
		return nil, fmt.Errorf("create local tern client for %s: %w", key, err)
	}
	return client, nil
}

// =============================================================================
// Exported Handlers
// =============================================================================
//
// Public HTTP handler methods that delegate to the internal handlers. These
// allow embedders to register individual SchemaBot routes on their own mux
// while using the OSS handler logic, preventing behavior drift.

// HandleProgressByApplyID is the HTTP handler for GET /api/progress/apply/{apply_id}.
func (s *Service) HandleProgressByApplyID(w http.ResponseWriter, r *http.Request) {
	s.handleProgressByApplyID(w, r)
}

// HandleStatus is the HTTP handler for GET /api/status.
// Returns recent applies across all databases.
func (s *Service) HandleStatus(w http.ResponseWriter, r *http.Request) {
	s.handleStatus(w, r)
}

// HandleDatabaseHistory is the HTTP handler for GET /api/history/{database}.
// Returns apply history for a specific database.
func (s *Service) HandleDatabaseHistory(w http.ResponseWriter, r *http.Request) {
	s.handleDatabaseHistory(w, r)
}

// HandleLogs is the HTTP handler for GET /api/logs/{database}.
func (s *Service) HandleLogs(w http.ResponseWriter, r *http.Request) {
	s.handleLogs(w, r)
}

// HandleLogsWithoutDatabase is the HTTP handler for GET /api/logs.
func (s *Service) HandleLogsWithoutDatabase(w http.ResponseWriter, r *http.Request) {
	s.handleLogsWithoutDatabase(w, r)
}

// HandlePlan is the HTTP handler for POST /api/plan.
func (s *Service) HandlePlan(w http.ResponseWriter, r *http.Request) {
	s.handlePlan(w, r)
}

// HandlePlansList is the HTTP handler for GET /api/plans.
// Returns recent stored plans as summaries, newest first.
func (s *Service) HandlePlansList(w http.ResponseWriter, r *http.Request) {
	s.handlePlansList(w, r)
}

// HandlePlanGet is the HTTP handler for GET /api/plans/{plan_identifier}.
// Returns one stored plan with its full content.
func (s *Service) HandlePlanGet(w http.ResponseWriter, r *http.Request) {
	s.handlePlanGet(w, r)
}

// HandleApply is the HTTP handler for POST /api/apply.
func (s *Service) HandleApply(w http.ResponseWriter, r *http.Request) {
	s.handleApply(w, r)
}

// HandleCutover is the HTTP handler for POST /api/cutover.
func (s *Service) HandleCutover(w http.ResponseWriter, r *http.Request) {
	s.handleCutover(w, r)
}

// HandleStop is the HTTP handler for POST /api/stop.
func (s *Service) HandleStop(w http.ResponseWriter, r *http.Request) {
	s.handleStop(w, r)
}

// HandleStart is the HTTP handler for POST /api/start.
func (s *Service) HandleStart(w http.ResponseWriter, r *http.Request) {
	s.handleStart(w, r)
}

// HandleRevert is the HTTP handler for POST /api/revert.
func (s *Service) HandleRevert(w http.ResponseWriter, r *http.Request) {
	s.handleRevert(w, r)
}

// HandleSkipRevert is the HTTP handler for POST /api/skip-revert.
func (s *Service) HandleSkipRevert(w http.ResponseWriter, r *http.Request) {
	s.handleSkipRevert(w, r)
}

// HandleRollbackPlan is the HTTP handler for POST /api/rollback/plan.
func (s *Service) HandleRollbackPlan(w http.ResponseWriter, r *http.Request) {
	s.handleRollbackPlan(w, r)
}

// =============================================================================
// Route Registration
// =============================================================================

// maxAPIRequestBodyBytes caps the request body size for every route
// registered by ConfigureRoutes, including the health endpoints.
// The largest legitimate payloads are plan and pull requests carrying full
// schema files — a database with hundreds of tables can reach a few megabytes
// of DDL — so the cap leaves generous headroom for real schemas while
// preventing a single oversized request from exhausting server memory.
const maxAPIRequestBodyBytes = 32 << 20

// limitRequestBody wraps a handler so its request body cannot exceed
// maxAPIRequestBodyBytes. Reads past the limit fail with *http.MaxBytesError,
// which writeBodyDecodeError maps to an actionable 413 response.
func (s *Service) limitRequestBody(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, maxAPIRequestBodyBytes)
		next(w, r)
	}
}

// apiRoute pairs a mux pattern with its handler.
type apiRoute struct {
	pattern string
	handler http.HandlerFunc
}

// apiRoutes is the service's complete route table. ConfigureRoutes registers
// it; the write-tier authorization sweep test enumerates it, so every
// mutating route added here must carry a handler-level authorizeDirect*
// check and a matching sweep fixture proving a scoped operator is denied
// outside their grant.
func (s *Service) apiRoutes() []apiRoute {
	return []apiRoute{
		// Health endpoints. /livez is process liveness (no dependency checks);
		// /health is readiness (storage-dependent). See the handler comments
		// for why the two must not be conflated.
		{"GET /livez", s.handleLivez},
		{"GET /health", s.handleHealth},
		{"GET /tern-health/{deployment}/{environment}", s.handleTernHealth},

		// Config API (for CLI to discover environments)
		{"GET /api/databases", s.handleDatabaseList},
		{"GET /api/databases/{database}/environments", s.handleDatabaseEnvironments},

		// Orchestration API
		{"POST /api/pull", s.handlePullSchema},
		{"POST /api/plan", s.handlePlan},
		{"POST /api/apply", s.handleApply},
		{"GET /api/progress/apply/{apply_id}", s.handleProgressByApplyID},
		{"GET /api/history/{database}", s.handleDatabaseHistory},
		{"POST /api/cutover", s.handleCutover},
		{"POST /api/stop", s.handleStop},
		{"POST /api/cancel", s.handleCancel},
		{"POST /api/start", s.handleStart},
		{"POST /api/release", s.handleRelease},
		{"POST /api/revert", s.handleRevert},
		{"POST /api/skip-revert", s.handleSkipRevert},
		{"POST /api/rollback/plan", s.handleRollbackPlan},
		{"GET /api/status", s.handleStatus},
		{"GET /api/plans", s.handlePlansList},
		{"GET /api/plans/{plan_identifier}", s.handlePlanGet},
		{"GET /api/logs/{database}", s.handleLogs},
		{"GET /api/logs", s.handleLogsWithoutDatabase},
		{"GET /api/pending-drops/{database}", s.handlePendingDropsList},
		{"POST /api/pending-drops/restore", s.handlePendingDropRestore},
		{"POST /api/checks/scan", s.handleChecksScan},
		{"GET /api/checks/inspect", s.handleChecksInspect},
		{"POST /api/checks/synthesize", s.handleChecksSynthesize},
		{"POST /api/checks/repos", s.handleChecksRepos},

		// Lock API (database-level locking)
		{"POST /api/locks/acquire", s.handleLockAcquire},
		{"DELETE /api/locks", s.handleLockRelease},
		{"GET /api/locks/{database}/{dbtype}", s.handleLockGet},
		{"GET /api/locks", s.handleLockList},

		// Storage schema API (SchemaBot's own bookkeeping database). Both
		// routes are admin-only, and both are POSTs so both are admitted at the
		// write tier by auth.TierForRequest's default rule. The diff reads and
		// nothing else; it carries a body because the schema to diff against
		// can come from the caller.
		{"POST /api/storage/schema/plan", s.handleStorageSchemaPlan},
		{"POST /api/storage/schema/apply", s.handleStorageSchemaApply},

		// Settings API
		{"GET /api/settings", s.handleSettingsList},
		{"GET /api/settings/{key}", s.handleSettingsGet},
		{"POST /api/settings", s.handleSettingsSet},
		{"POST /api/freezes", s.handleFreezeCreate},
		{"GET /api/freezes", s.handleFreezeList},
		{"GET /api/freezes/{id}", s.handleFreezeGet},
		{"POST /api/freezes/{id}/lift", s.handleFreezeLift},
		{"GET /api/freezes/overrides/{id}", s.handleFreezeOverrideGet},
		{"POST /api/freezes/overrides/{id}/approve", s.handleFreezeOverrideApprove},

		// GitHub webhook endpoint — registered externally via RegisterWebhook
	}
}

// ConfigureRoutes registers all HTTP routes — API and health endpoints —
// on the given mux.
// Every route is wrapped with a request body size limit so oversized
// requests are rejected instead of being buffered into memory.
func (s *Service) ConfigureRoutes(mux *http.ServeMux) {
	for _, route := range s.apiRoutes() {
		mux.HandleFunc(route.pattern, s.limitRequestBody(route.handler))
	}
}

// Config returns the service's server configuration.
func (s *Service) Config() *ServerConfig {
	return s.config
}

// Storage returns the service's storage instance.
// This is used by the webhook handler to store check records.
func (s *Service) Storage() storage.Storage {
	return s.storage
}

// Close closes the service and releases resources.
func (s *Service) Close() error {
	// Stop background drivers first.
	s.StopOperator()
	s.StopRemoteDeploymentHealthMonitor()
	s.StopWebhookInboxMonitor()
	s.StopFreezeMonitor()
	s.StopOperatorStuckPendingMonitor()

	errs := s.closeTernClients()
	if err := s.storage.Close(); err != nil {
		errs = append(errs, err)
	}
	if len(errs) > 0 {
		return fmt.Errorf("close errors: %v", errs)
	}
	return nil
}

// closeTernClients marks the service closed and closes the routing client, every
// cached client, and every retired client, returning the close errors.
func (s *Service) closeTernClients() []error {
	s.ternMu.Lock()
	defer s.ternMu.Unlock()
	s.ternClosed = true

	var errs []error
	if s.routingTernClient != nil {
		if err := s.routingTernClient.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close routing tern client: %w", err))
		}
	}
	for key, client := range s.ternClients {
		if err := client.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close tern client %s: %w", key, err))
		}
	}
	for _, entry := range s.retiredTernClientsLocked() {
		if err := entry.client.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close retired tern client for %s: %w", entry.key, err))
		}
	}
	s.ternRetired = nil
	return errs
}
