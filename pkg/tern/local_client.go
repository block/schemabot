package tern

// Client Architecture - Two Integration Patterns
//
// The tern package provides two Client implementations (LocalClient, GRPCClient)
// for two deployment patterns. SchemaBot always maintains its own storage layer
// (locks, plans, applies, tasks, etc.) regardless of which client is used.
//
// ┌─────────────────────────────────────────────────────────────────────────────┐
// │                        INTEGRATION PATTERNS                                 │
// ├─────────────────────────────────────────────────────────────────────────────┤
// │  1. Local Mode   │ LocalClient  │ SchemaBot Storage + Spirit Engine direct │
// │  2. gRPC Mode    │ GRPCClient   │ External Tern service (or e2e tests)      │
// └─────────────────────────────────────────────────────────────────────────────┘
//
//
// 1. LOCAL MODE (LocalClient) - Single process, SchemaBot-owned storage:
//
//    Used for: local development, self-hosted deployments, single-binary setups
//
//	  ┌──────────────────────────────────────────────────────────────────────────┐
//	  │                         schemabot process                                │
//	  │                                                                          │
//	  │  ┌───────────┐     ┌─────────────────────────────────────────────────┐  │
//	  │  │ commands/ │────▶│              SchemaBot API                      │  │
//	  │  └───────────┘     │  ┌─────────────────────────────────────────┐   │  │
//	  │                    │  │ SchemaBot Storage                       │   │  │
//	  │                    │  │ (locks, plans, applies, tasks, etc.)    │   │  │
//	  │                    │  └─────────────────────────────────────────┘   │  │
//	  │                    │                      │                         │  │
//	  │                    │                      ▼                         │  │
//	  │                    │  ┌─────────────────────────────────────────┐   │  │
//	  │                    │  │ LocalClient (uses SchemaBot storage)    │   │  │
//	  │                    │  │  ┌───────────────────────────────────┐  │   │  │
//	  │                    │  │  │ Spirit Engine                     │──┼───┼──┼──▶ Target DB
//	  │                    │  │  └───────────────────────────────────┘  │   │  │
//	  │                    │  └─────────────────────────────────────────┘   │  │
//	  │                    └────────────────────────────────────────────────┘  │
//	  └──────────────────────────────────────────────────────────────────────────┘
//	                                       │
//	                                       ▼
//	                              ┌─────────────────┐
//	                              │      MySQL      │
//	                              └─────────────────┘
//
//
// 2. gRPC MODE (GRPCClient) - External Tern service:
//
//    Used for: distributed deployments (e2e tests simulate this)
//
//	                                              ┌─────────────────────────────┐
//	  CLI ──────────┐                             │      External Tern          │
//	                │                             │  (remote Tern, or e2e test) │
//	                ▼                             │  ┌───────────────────────┐  │
//	  ┌─────────────────────────────────┐  gRPC  │  │  Internal state:      │  │
//	  │       SchemaBot Server          │        │  │  - schema changes     │  │
//	  │  ┌───────────────────────────┐  │        │  │  - engine state       │──┼──▶ Target DB
//	  │  │      GRPCClient          ─┼──┼────────┼──▶  - tasks              │  │
//	  │  ├───────────────────────────┤  │        │  │  (opaque to us)       │  │
//	  │  │    SchemaBot Storage      │  │        │  └───────────────────────┘  │
//	  │  │  (locks, plans, applies)  │  │        └─────────────────────────────┘
//	  │  └───────────────────────────┘  │
//	  └─────────────────────────────────┘
//	                ▲           │
//	                │           ▼
//	  GitHub ───────┘  ┌─────────────────┐
//	  Webhooks         │ SchemaBot MySQL │
//	                   └─────────────────┘
//
// Storage layers (SchemaBot always has these):
//   - LockStore: Deployment locks to prevent concurrent schema changes
//   - PlanStore: Schema change plans from `schemabot plan`
//   - ApplyStore: Tracks each `schemabot apply` invocation
//   - TaskStore: Tracks individual DDL operations (1 Apply → N Tasks)
//   - CheckStore: GitHub status checks
//   - SettingsStore: Admin settings
//
// The Tern proto interface is the abstraction boundary:
//
//   A remote Tern service has its own internal state tracking.
//   But it implements the same proto interface (Plan, Apply, Progress, Cutover...).
//   SchemaBot uses proto responses to update its own ApplyStore/TaskStore,
//   without caring about the remote Tern's internal implementation details.
//
// LocalClient uses SchemaBot's storage directly - use this when you control everything.
// GRPCClient talks to external Tern - use for distributed deployments or e2e testing.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/statement"
	spirittable "github.com/block/spirit/pkg/table"
	"github.com/block/spirit/pkg/utils"
	"github.com/jackc/pgx/v5/pgconn"
	ps "github.com/planetscale/planetscale-go/planetscale"
	"google.golang.org/protobuf/proto"

	"github.com/block/schemabot/pkg/ddl"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/engine/planetscale"
	"github.com/block/schemabot/pkg/engine/postgres"
	"github.com/block/schemabot/pkg/engine/spirit"
	"github.com/block/schemabot/pkg/inventory"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/proto/ternconv"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/psclient"
	"github.com/block/schemabot/pkg/schema"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/targetauth"
)

// LocalConfig holds configuration for the local Tern client.
type LocalConfig struct {
	// Database is the identifier this database is registered under — a routing
	// and display key. For PlanetScale targets the API addresses the "database"
	// metadata key when set; without it this identifier doubles as the
	// PlanetScale database name.
	Database string

	// Type is the database type. "mysql", "vitess", and "postgres" have built-in
	// engines; any other value requires a matching EngineFactories entry.
	Type string

	// TargetDSN is the connection string to the target database for schema changes.
	TargetDSN string

	// PostgresNativeSafeTableSizeLimitBytes is the maximum table size in bytes
	// for PostgreSQL native-safe execution. Zero uses the engine default.
	PostgresNativeSafeTableSizeLimitBytes int64

	// PostgresConcurrentIndexMaxDuration bounds one PostgreSQL concurrent index
	// build, including abandoned-index recovery when an invalid leftover index
	// must be rebuilt. Zero uses the engine default.
	PostgresConcurrentIndexMaxDuration time.Duration

	// PostgresValidateMaxDuration bounds one PostgreSQL VALIDATE CONSTRAINT
	// scan. Zero uses the engine default.
	PostgresValidateMaxDuration time.Duration

	// Metadata holds engine-specific configuration as key-value pairs.
	// The tern layer does not interpret these — it passes them through to the
	// engine via Credentials.Metadata and reads specific keys as needed.
	// Keys used by PlanetScale: organization, database (the PlanetScale
	// database name when it differs from the registered identifier),
	// token_name, token_value, revert_window_duration, main_branch.
	// Keys used by Spirit: pending_drops ("false" disables the pending drops
	// quarantine so DROP TABLE executes directly); direct_execution ("true"
	// lets engine-refused ALTER statements run verbatim as native MySQL DDL)
	// with its size bounds direct_execution_max_table_rows (positive row
	// count) and direct_execution_max_table_bytes (positive data-plus-index
	// bytes), exactly one of which is required, and optional
	// direct_execution_lock_acquisition_timeout_seconds (positive bound on
	// each direct statement's lock acquisition; engine default when absent);
	// plus the run-settings overrides parsed by spirit.SettingsFromMetadata
	// (checkpoint_max_age).
	Metadata map[string]string

	// SchemaOverrides maps a requested canonical namespace to the
	// physical schema name on this target, for targets whose physical schema
	// names embed environment or region. When non-empty it is a strict
	// allowlist consulted wherever a namespace is turned into a connection
	// schema: a requested namespace without a mapping fails rather than
	// falling back to the canonical name. Empty preserves the default
	// behavior where the requested namespace is the physical schema. MySQL
	// mappings require a namespace-free TargetDSN.
	SchemaOverrides map[string]string

	// TableOwner is the PostgreSQL role used for greenfield table creation.
	// Empty preserves creation as the connected role.
	TableOwner string

	// WakeOperator notifies the owner loop after durable work is recorded — a
	// queued apply from a dispatch, or an external control request. The callback
	// must not execute the work itself; it only nudges the storage-claiming
	// operator to pick it up promptly instead of waiting out the poll interval.
	WakeOperator func(applyIdentifier, database, environment string)

	// EngineFactories supplies engine implementations for database types this
	// build does not implement natively. An embedding service populates it (via
	// api.Service.RegisterEngine); NewLocalClient uses the matching factory for a
	// Type that has no built-in engine.
	EngineFactories map[string]EngineFactory
}

// EngineFactory builds an Engine for a database type this build does not
// implement natively. It is the extension point that lets an embedding service
// supply an engine without the core depending on its package.
type EngineFactory func(cfg LocalConfig, logger *slog.Logger) (engine.Engine, error)

// defaultHeartbeatInterval is how often a drive renews its claim.
const defaultHeartbeatInterval = 10 * time.Second

// LocalClient implements Client by calling an embedded engine directly — the
// built-in Spirit (mysql) or PlanetScale (vitess) engine, or an engine supplied
// by an embedder for another database type. It uses SchemaBot's storage for
// plans and tasks.
type LocalClient struct {
	config            LocalConfig
	storage           storage.Storage
	spiritEngine      engine.Engine
	planetscaleEngine engine.Engine
	postgresEngine    engine.Engine
	customEngine      engine.Engine
	psClientFunc      func(tokenName, tokenValue string) (psclient.PSClient, error)
	logger            *slog.Logger

	// unrecognizedStatuses reports engine statuses with no task-state mapping
	// at the drive's ingest points. Zero value is ready.
	unrecognizedStatuses unrecognizedStatusReporter

	// targetHeld measures how long each apply's drives have been refused the
	// target by another run, so a hold that persists is escalated. Zero value
	// is ready.
	targetHeld targetHeldWaits

	// heartbeatInterval controls how often the apply heartbeat updates updated_at.
	// Defaults to defaultHeartbeatInterval. Tests may lower this to verify
	// heartbeat behavior.
	heartbeatInterval time.Duration

	// taskPollIntervalOverride, when positive, replaces defaultTaskPollInterval
	// as the sequential drive's progress poll cadence, and targetHeldRetryInterval
	// as its wait on a held target. Tests may lower it to drive many polls quickly.
	taskPollIntervalOverride time.Duration

	// controlReadOutageWindowOverride, when positive, replaces
	// storage.ApplyLeaseStaleAfter as how long a drive keeps polling while it
	// cannot read its apply's pending control requests. Tests may lower it to
	// observe the hand-back.
	controlReadOutageWindowOverride time.Duration

	// finalizerOutageAllowanceOverride, when positive, replaces
	// finalizerProgressOutageAllowance as how long after a group_finalizer
	// first starts its drives keep polling through a progress outage without
	// pausing. Tests may lower it to reach the pause quickly.
	finalizerOutageAllowanceOverride time.Duration

	// progressPollJitter, when set, replaces rand.Int64N as the source of the
	// random amount progressPollWait takes off a backed-off wait. It returns a
	// value in [0, n). Tests set it to pin the schedule.
	progressPollJitter func(n int64) int64

	// taskStallWarnIntervalOverride, when positive, replaces
	// defaultTaskStallWarnInterval as the interval after which a polled task
	// with no state or progress movement is warned about. Tests may lower it
	// to observe the warning.
	taskStallWarnIntervalOverride time.Duration

	// lostEngineWorkPendingBudgetOverride, when positive, replaces
	// defaultLostEngineWorkPendingBudget as how long the sequential drive keeps
	// trusting an engine reporting no active schema change for an in-flight
	// task. Tests may lower it to reach the verification path quickly.
	lostEngineWorkPendingBudgetOverride time.Duration

	// cancelApply cancels the background goroutine running executeApplySequential
	// or executeGroupedApply. Set when an apply starts, called by Stop().
	// Protected by cancelMu since Apply and Stop run on different goroutines.
	cancelMu              sync.Mutex
	cancelApply           context.CancelCauseFunc
	cancelApplyGeneration uint64

	// observers holds per-apply progress observers. The progress poller notifies
	// the observer on state changes and terminal state. Cleared on terminal state.
	// Protected by observerMu.
	observerMu sync.RWMutex
	observers  map[int64]ProgressObserver // keyed by apply ID

	// pendingObserver is consumed by the next direct Apply() call and registered
	// under the created apply's ID before the operator picks the apply up; the
	// operator drives through this same client instance, so the drive finds the
	// observer in the registry.
	// Protected by observerMu.
	pendingObserver ProgressObserver

	// observerPollCtx bounds every multi-operation observer poller this client
	// starts; Close cancels it. Created with the first poller.
	// Protected by observerMu.
	observerPollCtx    context.Context
	observerPollCancel context.CancelFunc

	// observerPollIntervalOverride, when positive, replaces
	// defaultObserverPollInterval. Tests lower it to observe notifications
	// without waiting out the production cadence.
	observerPollIntervalOverride time.Duration

	// cutoverSharesTaken records the cutover request sets this client's drives
	// have already cut over their own operation on, so a drive whose engine
	// has not yet reported the swap does not trigger it again on every tick.
	// The durable request in storage stays the source of truth: losing this
	// record on a restart costs at most one repeated trigger per operation.
	cutoverSharesTaken sync.Map // cutoverShareKey -> struct{}

	// cancelDeferralsAnnounced records the cancel commands whose wait for the
	// running step this client has already put on the apply's timeline, so a
	// drive that sends the same cancel at every poll records the wait once.
	// The durable request stays the source of truth: losing this record on a
	// restart costs at most one repeated timeline entry per command.
	cancelDeferralsAnnounced sync.Map // cancelDeferralKey -> struct{}
}

type applyCancelHandle struct {
	generation uint64
	cancel     context.CancelCauseFunc
}

// Compile-time check that LocalClient implements Client.
var _ Client = (*LocalClient)(nil)

// NewLocalClient creates a new local Tern client that calls the Spirit engine directly.
// The storage parameter should be SchemaBot's storage instance for plan/task management.
func NewLocalClient(cfg LocalConfig, stor storage.Storage, logger *slog.Logger) (*LocalClient, error) {
	// Enforce the full mapping contract here as well as at inventory-config load so a
	// custom resolver cannot hand an invalid combination straight to the
	// client, and clone the map so the client's view cannot be mutated later.
	if len(cfg.SchemaOverrides) > 0 {
		if err := inventory.ValidateSchemaOverrides(cfg.Type, cfg.SchemaOverrides); err != nil {
			return nil, fmt.Errorf("local client for database %q: %w", cfg.Database, err)
		}
		if cfg.Type == storage.DatabaseTypeMySQL {
			hasDatabase, err := mysqlDSNHasDatabase(cfg.TargetDSN)
			if err != nil {
				return nil, fmt.Errorf("inspect MySQL target DSN for schema overrides: %w", err)
			}
			if hasDatabase {
				return nil, fmt.Errorf("schema overrides require a namespace-free target DSN, but the DSN already names a database")
			}
		}
		cfg.SchemaOverrides = maps.Clone(cfg.SchemaOverrides)
	}
	if err := inventory.ValidateTableOwner(cfg.Type, cfg.TableOwner); err != nil {
		return nil, fmt.Errorf("local client for database %q: %w", cfg.Database, err)
	}

	// For Vitess databases, create a PlanetScale engine with a client factory
	// that points at the API base URL from metadata (e.g., "http://localscale:8080").
	// TargetDSN is the vtgate MySQL DSN for SHOW VITESS_MIGRATIONS.
	var psEngine engine.Engine
	var psClientFunc func(tokenName, tokenValue string) (psclient.PSClient, error)
	if cfg.Type == storage.DatabaseTypeVitess {
		// api_url is optional in a database's configuration and names a private or
		// emulated endpoint when it is set. Absent, the database is a real
		// PlanetScale one, and the client addresses the public endpoint.
		apiURL := cfg.Metadata["api_url"]
		psClientFunc = func(tokenName, tokenValue string) (psclient.PSClient, error) {
			return psclient.NewPSClientWithBaseURL(tokenName, tokenValue, apiURL)
		}
		psEngine = planetscale.NewWithClient(logger, psClientFunc)
	}

	// For a database type without a built-in engine, build it from a registered
	// factory. This is the embedder extension point for engines this build does
	// not include.
	var customEngine engine.Engine
	if cfg.Type != storage.DatabaseTypeMySQL && cfg.Type != storage.DatabaseTypeVitess && cfg.Type != storage.DatabaseTypePostgres {
		factory, ok := cfg.EngineFactories[cfg.Type]
		if !ok {
			return nil, fmt.Errorf("%w %q", ErrEngineNotRegistered, cfg.Type)
		}
		if factory == nil {
			return nil, fmt.Errorf("engine factory registered for database type %q is nil: %w", cfg.Type, ErrEngineNotRegistered)
		}
		eng, err := factory(cfg, logger)
		if err != nil {
			return nil, fmt.Errorf("build engine for database type %q: %w", cfg.Type, err)
		}
		if eng == nil {
			return nil, fmt.Errorf("engine factory for database type %q returned a nil engine: %w", cfg.Type, ErrEngineNotRegistered)
		}
		customEngine = eng
	}

	spiritSettings, err := spirit.SettingsFromMetadata(cfg.Metadata)
	if err != nil {
		return nil, fmt.Errorf("parse Spirit settings for database %q: %w", cfg.Database, err)
	}

	return &LocalClient{
		config:  cfg,
		storage: stor,
		spiritEngine: spirit.New(spirit.Config{
			Logger:              logger,
			DisablePendingDrops: pendingDropsDisabled(cfg.Metadata),
			Settings:            spiritSettings,
		}),
		planetscaleEngine: psEngine,
		postgresEngine: postgres.NewForTarget(cfg.PostgresNativeSafeTableSizeLimitBytes, cfg.PostgresConcurrentIndexMaxDuration, cfg.Database, &engine.Credentials{
			DSN:      cfg.TargetDSN,
			Metadata: maps.Clone(cfg.Metadata),
		}).WithTableOwner(cfg.TableOwner).WithValidateMaxDuration(cfg.PostgresValidateMaxDuration).
			WithPendingDrops(!pendingDropsDisabled(cfg.Metadata)),
		customEngine:      customEngine,
		psClientFunc:      psClientFunc,
		logger:            logger,
		heartbeatInterval: defaultHeartbeatInterval,
	}, nil
}

// IsRemote returns false — LocalClient runs in the same process and creates
// apply/task records in the same database as the API layer.
func (c *LocalClient) IsRemote() bool { return false }

// Endpoint returns the database name for this local client.
func (c *LocalClient) Endpoint() string { return c.config.Database }

// wakeOperator nudges the storage-claiming operator to pick up a durable
// control request recorded for the apply promptly instead of waiting out the
// poll interval. A skipped control-request wake only delays processing — the
// request is serviced when the operator next claims the (already claimable)
// apply — so the skip is expected in library and test use and logged at Debug.
// Queued applies use wakeOperatorForQueuedApply, whose skip can strand work.
func (c *LocalClient) wakeOperator(apply *storage.Apply) {
	if c.config.WakeOperator == nil {
		c.logger.Debug("operator wake skipped because no wake callback is configured; the control request will be processed when an operator next claims this apply",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment)
		return
	}
	c.config.WakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
}

// wakeOperatorForQueuedApply nudges the operator to claim a newly queued apply.
// Unlike a control-request wake, a skipped wake here is not benign: every drive
// runs under an operator claim, so a queued apply makes no progress until an
// operator polling this storage claims it — and in an embedding that runs no
// operator at all, it will never be driven.
func (c *LocalClient) wakeOperatorForQueuedApply(apply *storage.Apply) {
	if c.config.WakeOperator == nil {
		c.logger.Warn("operator wake skipped because no wake callback is configured; the queued apply will not be driven until an operator polling this storage claims it",
			"apply_id", apply.ApplyIdentifier,
			"database", apply.Database,
			"environment", apply.Environment)
		return
	}
	c.config.WakeOperator(apply.ApplyIdentifier, apply.Database, apply.Environment)
}

// protoEngine returns the proto engine type based on database configuration.
func (c *LocalClient) protoEngine() ternv1.Engine {
	// Derive from the engine actually backing this client, so a registered
	// engine reports its own type rather than the Spirit default.
	if eng := c.getEngine(); eng != nil {
		if e, err := engineNameToProto(eng.Name()); err == nil {
			return e
		}
	}
	// Fall back to the type default when there is no engine or its name has no
	// proto representation.
	switch c.config.Type {
	case storage.DatabaseTypeVitess:
		return ternv1.Engine_ENGINE_PLANETSCALE
	case storage.DatabaseTypePostgres:
		return ternv1.Engine_ENGINE_POSTGRES
	default:
		return ternv1.Engine_ENGINE_SPIRIT
	}
}

func localPlanTarget(req *ternv1.PlanRequest, database string) string {
	if req.Target != "" {
		return req.Target
	}
	return database
}

// engineNameToProto converts a storage engine name to the proto enum.
func engineNameToProto(name string) (ternv1.Engine, error) {
	switch name {
	case storage.EnginePlanetScale:
		return ternv1.Engine_ENGINE_PLANETSCALE, nil
	case storage.EngineSpirit:
		return ternv1.Engine_ENGINE_SPIRIT, nil
	case storage.EngineStrata:
		return ternv1.Engine_ENGINE_STRATA, nil
	case storage.EnginePostgres:
		return ternv1.Engine_ENGINE_POSTGRES, nil
	default:
		return 0, fmt.Errorf("unknown engine: %s", name)
	}
}

// Close closes the client and releases resources.
func (c *LocalClient) Close() error {
	// LocalClient doesn't own storage; it only stops its observer pollers.
	c.observerMu.Lock()
	defer c.observerMu.Unlock()
	if c.observerPollCancel != nil {
		c.observerPollCancel()
	}
	return nil
}

// HaltForShutdown brings this client's engine down when the engine runs its
// schema change work in this process, so the process can exit without leaving
// the target held by work no lease is being renewed for.
func (c *LocalClient) HaltForShutdown(ctx context.Context) error {
	eng := c.getEngine()
	if eng == nil {
		c.logger.Debug("no engine to halt for shutdown",
			"database", c.config.Database, "database_type", c.config.Type)
		return nil
	}
	supported, err := engine.HaltEngineForShutdown(ctx, eng)
	if !supported {
		c.logger.Debug("engine drives its schema changes outside this process; nothing to halt for shutdown",
			"database", c.config.Database, "database_type", c.config.Type, "engine", eng.Name())
		return nil
	}
	if err != nil {
		return fmt.Errorf("halt engine %s for database %s (%s) on shutdown: %w", eng.Name(), c.config.Database, c.config.Type, err)
	}
	return nil
}

// credentials returns engine credentials from the client config.
func (c *LocalClient) credentials() *engine.Credentials {
	return &engine.Credentials{
		DSN:      c.config.TargetDSN,
		Metadata: c.config.Metadata,
	}
}

func (c *LocalClient) credentialsForMySQLNamespace(namespace string) (*engine.Credentials, error) {
	if !usesPerNamespaceCredentials(c.config.Type) {
		return c.credentials(), nil
	}
	hasDatabase, err := mysqlDSNHasDatabase(c.config.TargetDSN)
	if err != nil {
		return nil, fmt.Errorf("inspect MySQL target DSN for namespace injection: %w", err)
	}
	// Transitional: a target DSN that already names a database is used as-is.
	// The data-plane model is a namespace-free DSN with the schema injected per
	// operation (below); existing static/local configs still carry the database
	// in the DSN, and those keep working until they migrate to namespace-free.
	// (A DSN-with-database target cannot carry schema overrides; NewLocalClient
	// rejects that combination.)
	if hasDatabase {
		return c.credentials(), nil
	}
	// A namespace-free target DSN is the inventory/data-plane shape: the concrete
	// namespace is the connection schema and must be injected per operation.
	if namespace == "" {
		return nil, fmt.Errorf("MySQL namespace is required for a namespace-free target DSN")
	}
	physical, err := c.physicalNamespace(namespace)
	if err != nil {
		return nil, err
	}
	dsn, err := mysqlDSNWithDatabase(c.config.TargetDSN, physical)
	if err != nil {
		return nil, err
	}
	return &engine.Credentials{
		DSN:      dsn,
		Metadata: c.config.Metadata,
	}, nil
}

// physicalNamespace resolves the physical schema name for a requested
// (canonical) namespace. Without configured overrides the requested namespace
// is the physical schema. With overrides the map is a strict allowlist: an
// unmapped namespace fails rather than falling back to the canonical name, so
// a request misrouted to this target cannot land in the wrong physical schema.
func (c *LocalClient) physicalNamespace(namespace string) (string, error) {
	if len(c.config.SchemaOverrides) == 0 {
		return namespace, nil
	}
	physical, ok := c.config.SchemaOverrides[namespace]
	if !ok {
		// The overrides are the namespaces the target serves, named as callers
		// know them, so they are what a pull of an unserved name is told to use.
		served := slices.Sorted(maps.Keys(c.config.SchemaOverrides))
		missing := &engine.MissingNamespaceError{Namespace: namespace, Available: served}
		if c.config.Type == storage.DatabaseTypeMySQL {
			return "", fmt.Errorf("target does not authorize MySQL namespace %q, because configured schema overrides map only %v: %w", namespace, served, missing)
		}
		return "", fmt.Errorf("target does not authorize namespace %q, because configured schema overrides map only %v: %w", namespace, served, missing)
	}
	c.logger.Debug("resolved schema override for namespace",
		"database", c.config.Database,
		"namespace", namespace,
		"physical_schema", physical,
	)
	return physical, nil
}

func (c *LocalClient) canonicalNamespace(namespace string) (string, error) {
	if len(c.config.SchemaOverrides) == 0 {
		return namespace, nil
	}
	for canonical, physical := range c.config.SchemaOverrides {
		if physical == namespace {
			return canonical, nil
		}
	}
	return "", fmt.Errorf("engine returned unauthorized physical namespace %q, but configured schema overrides map only %v", namespace, slices.Sorted(maps.Values(c.config.SchemaOverrides)))
}

func (c *LocalClient) physicalSchemaFiles(schemaFiles schema.SchemaFiles) (schema.SchemaFiles, error) {
	physicalFiles := make(schema.SchemaFiles, len(schemaFiles))
	for namespace, files := range schemaFiles {
		physical, err := c.physicalNamespace(namespace)
		if err != nil {
			return nil, fmt.Errorf("resolve schema files namespace %q: %w", namespace, err)
		}
		if _, exists := physicalFiles[physical]; exists {
			return nil, fmt.Errorf("schema files map multiple namespaces to physical namespace %q", physical)
		}
		physicalFiles[physical] = files
	}
	return physicalFiles, nil
}

// canonicalizePlanRefusal locates a refusal's statements under the namespaces
// the schema files declare, not the physical ones the engine planned against,
// so the files' author finds each statement where it lives in the repository.
// The refusal's text is rebuilt from the relocated statements and still wraps
// the engine's errors. Any other error, and a refusal that names no
// statements, is returned unchanged. A statement it cannot relocate fails the
// plan with an error that quotes the refusal's text but is not a refusal, so
// it never reads as a file the author can fix.
func (c *LocalClient) canonicalizePlanRefusal(err error) error {
	refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
	if !ok || len(refusal.Problems) == 0 {
		return err
	}
	problems := make([]engine.PlanProblem, len(refusal.Problems))
	for i, problem := range refusal.Problems {
		physical, file, found := strings.Cut(problem.File, "/")
		if !found {
			return fmt.Errorf("canonicalize refused statement location %q: the engine named no namespace (the refusal was: %s)", problem.File, err.Error())
		}
		canonical, cerr := c.canonicalNamespace(physical)
		if cerr != nil {
			return fmt.Errorf("canonicalize refused statement location %q: %w (the refusal was: %s)", problem.File, cerr, err.Error())
		}
		problems[i] = problem
		problems[i].File = canonical + "/" + file
	}
	causes := []error{refusal.Err}
	if text, ok := errors.AsType[*engine.PlanProblemsError](refusal.Err); ok {
		causes = text.Causes
	}
	return &engine.PlanRefusedError{
		Err:      &engine.PlanProblemsError{Problems: problems, Causes: causes},
		Problems: problems,
	}
}

// canonicalizePlanResult rewrites every namespace the engine reported back to
// the canonical name the caller requested: the planned changes and the two
// disclosures (existing copies, exempt tables) that name a namespace an
// operator will go and look at. A plan that only carries a disclosure must
// canonicalize it too, or the physical name leaks onto the review surface.
func (c *LocalClient) canonicalizePlanResult(result *engine.PlanResult) error {
	for i := range result.Changes {
		canonical, err := c.canonicalNamespace(result.Changes[i].Namespace)
		if err != nil {
			return fmt.Errorf("canonicalize planned namespace: %w", err)
		}
		result.Changes[i].Namespace = canonical
	}
	for _, existing := range result.ExistingCopies {
		canonical, err := c.canonicalNamespace(existing.Namespace)
		if err != nil {
			return fmt.Errorf("canonicalize existing copy namespace: %w", err)
		}
		existing.Namespace = canonical
	}
	for _, exempt := range result.ExemptTables {
		canonical, err := c.canonicalNamespace(exempt.Namespace)
		if err != nil {
			return fmt.Errorf("canonicalize exempt tables namespace: %w", err)
		}
		exempt.Namespace = canonical
	}
	for i, namespace := range result.IgnoredManagedNamespaces {
		canonical, err := c.canonicalNamespace(namespace)
		if err != nil {
			return fmt.Errorf("canonicalize ignored managed namespace: %w", err)
		}
		result.IgnoredManagedNamespaces[i] = canonical
	}
	slices.Sort(result.IgnoredManagedNamespaces)
	return nil
}

// canonicalNamespaceIfMapped is canonicalNamespace for a caller that treats a
// physical namespace no override maps as not SchemaBot's, rather than as an
// error.
func (c *LocalClient) canonicalNamespaceIfMapped(namespace string) (string, bool) {
	for canonical, physical := range c.config.SchemaOverrides {
		if physical == namespace {
			return canonical, true
		}
	}
	return "", false
}

// remapsPostgresNamespaces reports whether this target translates canonical
// namespaces to physical PostgreSQL schemas at the engine boundary. MySQL
// resolves its overrides through per-namespace credentials instead.
func (c *LocalClient) remapsPostgresNamespaces() bool {
	return c.config.Type == storage.DatabaseTypePostgres && len(c.config.SchemaOverrides) > 0
}

// applyRequestWithCanonicalSchemas returns req naming, for each physical
// schema this target names differently from the schema repository, the
// repository's name for it (engine.ApplyRequest.CanonicalSchemas), so
// identifiers the engine derives agree with every other target of the apply.
// A target names a schema differently through its schema overrides, or
// through a MySQL target DSN that names its database, which then runs the
// request's namespace. A target that names its schemas as the repository
// does gets req back unchanged. The request is copied rather than written
// through, as the caller keeps it.
func (c *LocalClient) applyRequestWithCanonicalSchemas(req *engine.ApplyRequest) (*engine.ApplyRequest, error) {
	canonical := make(map[string]string, len(c.config.SchemaOverrides)+1)
	for name, physical := range c.config.SchemaOverrides {
		canonical[physical] = name
	}
	bound, namespace, err := c.dsnBoundNamespace(req)
	if err != nil {
		return nil, err
	}
	if bound != "" && bound != namespace {
		canonical[bound] = namespace
	}
	if len(canonical) == 0 {
		return req, nil
	}
	named := *req
	named.CanonicalSchemas = canonical
	return &named, nil
}

// dsnBoundNamespace returns, for a MySQL target whose DSN names its database,
// that database and the namespace the request runs in it, as the request's
// changes name it. It returns empty names for any other target, and for a
// request whose changes name no namespace. Such a target runs every change in
// the DSN's database, so changes that name more than one namespace are an
// error.
func (c *LocalClient) dsnBoundNamespace(req *engine.ApplyRequest) (string, string, error) {
	if !usesPerNamespaceCredentials(c.config.Type) {
		return "", "", nil
	}
	database, err := mysqlDSNDatabase(c.config.TargetDSN)
	if err != nil {
		return "", "", fmt.Errorf("inspect MySQL target DSN for the repository's schema names: %w", err)
	}
	if database == "" {
		return "", "", nil
	}
	namespace := ""
	for _, change := range req.Changes {
		if change.Namespace == "" || change.Namespace == namespace {
			continue
		}
		if namespace != "" {
			return "", "", fmt.Errorf("target DSN names database %q, but the changes span namespaces %q and %q", database, namespace, change.Namespace)
		}
		namespace = change.Namespace
	}
	if namespace == "" {
		c.logger.Debug("LocalClient: changes name no namespace, so the target DSN's database is the repository's name for it",
			"database", c.config.Database, "dsn_database", database)
		return "", "", nil
	}
	return database, namespace, nil
}

func (c *LocalClient) applyWithEngine(ctx context.Context, eng engine.Engine, req *engine.ApplyRequest) (*engine.ApplyResult, error) {
	ctx = withDriveWorkOwner(ctx)
	req = applyRequestWithStatedDirectExecution(req)
	named, err := c.applyRequestWithCanonicalSchemas(req)
	if err != nil {
		return nil, fmt.Errorf("name the repository's schemas for apply %s: %w", req.ApplyIdentifier, err)
	}
	req = named
	if !c.remapsPostgresNamespaces() {
		c.observeOperationDispatch(ctx)
		return eng.Apply(ctx, req)
	}
	// Remapping rewrites the caller's request, so it is done on a copy: the
	// caller keeps its logical namespaces, which is what it reports and stores.
	// A shallow copy is enough because both rewritten fields are replaced
	// outright rather than mutated in place — Changes through a cloned slice
	// whose elements are values, SchemaFiles through a freshly built map — so
	// nothing the copy shares with the original is written to.
	requestCopy := *req
	requestCopy.Changes = slices.Clone(req.Changes)
	for i := range requestCopy.Changes {
		physical, err := c.physicalNamespace(requestCopy.Changes[i].Namespace)
		if err != nil {
			return nil, fmt.Errorf("prepare PostgreSQL apply namespace: %w", err)
		}
		requestCopy.Changes[i].Namespace = physical
	}
	physicalFiles, err := c.physicalSchemaFiles(req.SchemaFiles)
	if err != nil {
		return nil, fmt.Errorf("prepare PostgreSQL apply schema files: %w", err)
	}
	requestCopy.SchemaFiles = physicalFiles
	c.observeOperationDispatch(ctx)
	return eng.Apply(ctx, &requestCopy)
}

func (c *LocalClient) progressWithEngine(ctx context.Context, eng engine.Engine, req *engine.ProgressRequest) (*engine.ProgressResult, error) {
	result, err := eng.Progress(ctx, req)
	if err != nil {
		return result, err
	}
	if result == nil {
		return nil, nil
	}
	if !c.remapsPostgresNamespaces() {
		return result, nil
	}
	// A table's namespace on a progress report is a display label the engine
	// fills in when it can, not a routing key, and the apply it describes is
	// already running. So the label is canonicalized when it maps, left empty
	// when the engine did not set it, and left as reported (with a warning)
	// when it names a schema this target does not map: failing the poll would
	// turn a healthy apply into a dead one over a label.
	for i := range result.Tables {
		table := &result.Tables[i]
		if table.Namespace == "" {
			continue
		}
		canonical, resolveErr := c.canonicalNamespace(table.Namespace)
		if resolveErr != nil {
			c.logger.Warn("PostgreSQL progress names a schema this target does not map; reporting the label as the engine returned it",
				"database", c.config.Database,
				"table", table.Table,
				"reported_namespace", table.Namespace,
				"error", resolveErr,
			)
			continue
		}
		table.Namespace = canonical
	}
	return result, nil
}

func (c *LocalClient) credentialsForTask(task *storage.Task) (*engine.Credentials, error) {
	if !usesPerNamespaceCredentials(c.config.Type) {
		return c.credentials(), nil
	}
	if task == nil {
		return nil, fmt.Errorf("task is required for MySQL credentials")
	}
	return c.credentialsForMySQLNamespace(task.Namespace)
}

// usesPerNamespaceCredentials reports whether the database type's engine needs
// credentials resolved per namespace instead of sharing the target-level
// credentials. MySQL resolves a namespace-specific DSN so each task connects
// to its own schema (per-target overrides can remap a namespace to a different
// physical schema).
func usesPerNamespaceCredentials(databaseType string) bool {
	switch databaseType {
	case storage.DatabaseTypeMySQL:
		return true
	case storage.DatabaseTypeVitess, storage.DatabaseTypeStrata, storage.DatabaseTypePostgres:
		return false
	default:
		// LocalConfig.Type is open-world: embedder-registered engine types
		// (EngineFactories) and the zero-value type used by tests land here
		// and get the conservative disposition — shared target credentials.
		return false
	}
}

// credentialsForGroupedApply resolves the single-namespace credentials for a
// grouped/atomic MySQL apply. A grouped apply runs one Spirit execution against
// one schema, so the plan must carry exactly one namespace. Fail closed rather
// than pick a namespace by map iteration order (or silently use a namespace-free
// DSN) if that invariant is ever violated.
func (c *LocalClient) credentialsForGroupedApply(plan *storage.Plan) (*engine.Credentials, error) {
	if !usesPerNamespaceCredentials(c.config.Type) {
		return c.credentials(), nil
	}
	if len(plan.Namespaces) != 1 {
		return nil, fmt.Errorf("grouped MySQL apply requires exactly one namespace, plan has %d", len(plan.Namespaces))
	}
	var namespace string
	for ns := range plan.Namespaces {
		namespace = ns
	}
	return c.credentialsForMySQLNamespace(namespace)
}

func mysqlDSNWithDatabase(dsn, database string) (string, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", fmt.Errorf("parse MySQL DSN: %w", err)
	}
	cfg.DBName = database
	return cfg.FormatDSN(), nil
}

func mysqlDSNHasDatabase(dsn string) (bool, error) {
	database, err := mysqlDSNDatabase(dsn)
	if err != nil {
		return false, err
	}
	return database != "", nil
}

// singleTaskNamespace returns the single non-empty namespace shared by the
// tasks, or "" when no task carries one (a DSN-with-database target). Tasks
// that drive one Spirit execution must agree on the namespace — it selects the
// connection schema, so with mixed namespaces the schema addressed would
// silently depend on task order. Fail loudly instead.
func singleTaskNamespace(tasks []*storage.Task) (string, error) {
	namespace := ""
	for _, task := range tasks {
		if task == nil || task.Namespace == "" {
			continue
		}
		if namespace == "" {
			namespace = task.Namespace
			continue
		}
		if task.Namespace != namespace {
			return "", fmt.Errorf("tasks span multiple namespaces (%q, %q)", namespace, task.Namespace)
		}
	}
	return namespace, nil
}

func mysqlDSNDatabase(dsn string) (string, error) {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return "", fmt.Errorf("parse MySQL DSN: %w", err)
	}
	return cfg.DBName, nil
}

func (c *LocalClient) deferredCutoverSignalExists(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) (bool, bool, error) {
	if apply == nil {
		return false, false, fmt.Errorf("apply is required for deferred cutover signal lookup")
	}
	eng := c.getEngine()
	checker, ok := eng.(engine.DeferredCutoverSignalChecker)
	if !ok {
		return false, false, nil
	}
	// Resolve credentials through the task namespace so the lookup addresses
	// the schema the apply actually runs against. The engine's sentinel query
	// is schema-qualified (DSN database first, request database as fallback),
	// so without injecting the mapped task namespace it would address the
	// canonical database name and miss a sentinel that lives in a different
	// physical schema.
	//
	// A deferred-cutover apply's tasks share exactly one namespace (grouped
	// applies enforce this at credential resolution). Guard that invariant
	// here: with mixed namespaces the lookup would silently depend on task
	// order, so fail loudly instead.
	namespace, err := singleTaskNamespace(tasks)
	if err != nil {
		return false, true, fmt.Errorf("deferred cutover signal lookup for apply %s database %s: %w", apply.ApplyIdentifier, apply.Database, err)
	}
	creds, err := c.credentialsForMySQLNamespace(namespace)
	if err != nil {
		return false, true, fmt.Errorf("resolve credentials for deferred cutover signal lookup for apply %s database %s: %w", apply.ApplyIdentifier, apply.Database, err)
	}
	exists, err := checker.DeferredCutoverSignalExists(ctx, &engine.DeferredCutoverSignalRequest{
		Database:    apply.Database,
		Credentials: creds,
	})
	if err != nil {
		return false, true, fmt.Errorf("check deferred cutover signal for apply %s database %s: %w", apply.ApplyIdentifier, apply.Database, err)
	}
	return exists, true, nil
}

func (c *LocalClient) normalizeSchemaFiles(schemaFiles schema.SchemaFiles) (schema.SchemaFiles, error) {
	if c.config.Type != storage.DatabaseTypeMySQL {
		return schemaFiles, nil
	}
	normalized := make(schema.SchemaFiles, len(schemaFiles))
	for ns, files := range schemaFiles {
		targetNamespace := c.planNamespace(ns)
		if normalized[targetNamespace] != nil {
			return nil, fmt.Errorf("schema files contain duplicate namespace %q", targetNamespace)
		}
		normalized[targetNamespace] = files
	}
	return normalized, nil
}

func (c *LocalClient) planNamespace(ns string) string {
	if ns == "" || (c.config.Type == storage.DatabaseTypeMySQL && ns == "default") {
		return c.config.Database
	}
	return ns
}

// Health checks the service health.
func (c *LocalClient) Health(ctx context.Context) error {
	return c.storage.Ping(ctx)
}

// PullSchema fetches the live schema and returns declarative schema files.
// MySQL and Vitess use the built-in pull paths; any other database type is
// delegated to the configured engine's SchemaPuller capability.
func (c *LocalClient) PullSchema(ctx context.Context, req *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	if req.Type != "" && req.Type != c.config.Type {
		return nil, fmt.Errorf("pull schema for database %s: request type %q does not match client type %q: %w", c.config.Database, req.Type, c.config.Type, ErrPullSchemaInvalidRequest)
	}
	if c.config.Type != storage.DatabaseTypeMySQL && c.config.Type != storage.DatabaseTypeVitess {
		return c.pullSchemaFromEngine(ctx, req)
	}
	if req.GetNamespace() == "" {
		return c.pullAllNamespaces(ctx, req)
	}
	return c.pullSchemaNamespace(ctx, req, req.GetNamespace())
}

// pullSchemaFromEngine delegates a pull for a database type without a
// built-in pull path to the configured engine's SchemaPuller capability. An
// engine that does not implement the capability fails closed with
// ErrPullSchemaUnsupportedType, which the gRPC server surfaces as
// codes.Unimplemented. A nil response from an engine that does implement the
// capability is a broken engine contract, not a missing capability: it is
// deliberately surfaced as an internal error rather than the unsupported
// sentinel, so an engine defect stays loud instead of reading as an expected
// unsupported-type condition.
func (c *LocalClient) pullSchemaFromEngine(ctx context.Context, req *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	puller, ok := c.getEngine().(SchemaPuller)
	if !ok {
		return nil, fmt.Errorf("pull schema for database %s type %s: engine does not support schema pull: %w", c.config.Database, c.config.Type, ErrPullSchemaUnsupportedType)
	}
	c.logger.Info("LocalClient.PullSchema: delegating to engine schema pull",
		"database", c.config.Database,
		"type", c.config.Type,
		"namespace", req.GetNamespace(),
	)
	engineReq := req
	canonical := req.GetNamespace()
	if c.remapsPostgresNamespaces() {
		if canonical == "" {
			canonical = slices.Sorted(maps.Keys(c.config.SchemaOverrides))[0]
		}
		physical, resolveErr := c.physicalNamespace(canonical)
		if resolveErr != nil {
			return nil, c.unmappedNamespaceRefusal(canonical, resolveErr)
		}
		engineReq = proto.Clone(req).(*ternv1.PullSchemaRequest)
		engineReq.Namespace = physical
		for i, namespace := range engineReq.ImportNamespaces {
			if namespace == "" {
				continue
			}
			physical, resolveErr := c.physicalNamespace(namespace)
			if resolveErr != nil {
				return nil, c.unmappedNamespaceRefusal(namespace, resolveErr)
			}
			engineReq.ImportNamespaces[i] = physical
		}
	}
	resp, err := puller.PullSchema(ctx, engineReq)
	if err != nil {
		if missing, ok := errors.AsType[*engine.MissingNamespaceError](err); ok && engineReq != req {
			return nil, c.missingMappedNamespaceRefusal(canonical, missing, err)
		}
		if unrepresentable, ok := errors.AsType[*engine.UnrepresentableTablesError](err); ok && engineReq != req {
			return nil, unrepresentable.Refusal(c.canonicalNameOf)
		}
		return nil, fmt.Errorf("engine pull schema for database %s type %s: %w", c.config.Database, c.config.Type, err)
	}
	if resp == nil {
		return nil, fmt.Errorf("engine pull schema for database %s type %s returned a nil response", c.config.Database, c.config.Type)
	}
	if engineReq != req {
		physical := engineReq.GetNamespace()
		pulled, ok := resp.Namespaces[physical]
		if !ok {
			return nil, fmt.Errorf("engine pull response omitted requested physical namespace %q", physical)
		}
		resp.Namespaces = map[string]*ternv1.PulledNamespace{canonical: pulled}
	}
	return resp, nil
}

// missingMappedNamespaceRefusal rewords the engine's refusal of a schema that
// does not exist for a target that maps namespaces through schema overrides.
// The engine names the physical schemas it can read, but this target accepts
// only the namespaces its overrides map, and pulling without a namespace picks
// the same mapping again, so neither of the engine's suggestions resolves the
// request. The fix is to create the mapped schema or correct the override. The
// answer names the namespace the caller asked for; the physical schema is
// server configuration, so it stays in the operator log.
func (c *LocalClient) missingMappedNamespaceRefusal(namespace string, missing *engine.MissingNamespaceError, cause error) error {
	c.logger.Warn("PostgreSQL pull refused: the schema a schema override maps to does not exist on the target",
		"database", c.config.Database, "namespace", namespace, "physical_schema", missing.Namespace, "error", cause)
	return &engine.PlanRefusedError{Err: engine.OperatorErrorf(&engine.ConfigurationRefusalError{Err: cause},
		"namespace %q maps through the target's schema overrides to a schema that does not exist on the target. "+
			"Create the mapped schema on the target, or correct the schema override for %q in the server config. The server log names the schema",
		namespace, namespace)}
}

// unmappedNamespaceRefusal answers a pull of a namespace this target's schema
// overrides do not map. The overrides are the namespaces the target serves, so
// every retry is refused the same way: the answer names the ones it does.
func (c *LocalClient) unmappedNamespaceRefusal(namespace string, cause error) error {
	c.logger.Warn("PostgreSQL pull refused: the target's schema overrides do not map the requested namespace",
		"database", c.config.Database, "namespace", namespace, "error", cause)
	served := slices.Sorted(maps.Keys(c.config.SchemaOverrides))
	if len(served) == 1 {
		return &engine.PlanRefusedError{Err: engine.OperatorErrorf(cause,
			"namespace %q is not one this target serves. Pull %q instead", namespace, served[0])}
	}
	return &engine.PlanRefusedError{Err: engine.OperatorErrorf(cause,
		"namespace %q is not one this target serves. Pull one of %s", namespace, strings.Join(served, ", "))}
}

// namespaceIsRequestedDatabase reports whether a MySQL pull connects to the
// database its caller named, so a database the server confirms is absent is the
// caller's to correct. A target whose DSN names its database, or whose schema
// overrides map the namespace to a database of their own, chose the database
// itself: its absence is a fault of the target, which keeps its authentication
// classification so the operator is sent to the configuration.
func (c *LocalClient) namespaceIsRequestedDatabase() bool {
	if len(c.config.SchemaOverrides) > 0 {
		return false
	}
	bound, err := mysqlDSNHasDatabase(c.config.TargetDSN)
	if err != nil {
		// The DSN already parsed to open this connection, so this is not
		// reachable; treating the database as the target's keeps the refusal
		// from blaming the caller for a fault in the configuration.
		c.logger.Warn("inspect MySQL target DSN for the database a pull connects to", "database", c.config.Database, "error", err)
		return false
	}
	return !bound
}

// missingMySQLNamespaceRefusal answers a pull of a namespace the MySQL server
// confirmed does not exist. The answer names the schemas the target's own
// session can see, so the caller picks one instead of retrying a name that is
// refused every time. A target that refuses to list them still gets the
// refusal, without the list.
func (c *LocalClient) missingMySQLNamespaceRefusal(ctx context.Context, namespace string, cause error) error {
	missing := &engine.MissingNamespaceError{Namespace: namespace}
	listDSN, err := mysqlDSNWithDatabase(c.config.TargetDSN, "")
	if err == nil {
		var available []string
		if available, err = c.listMySQLPullNamespaces(ctx, listDSN); err == nil {
			missing.Available = available
		}
	}
	if err != nil {
		c.logger.Warn("MySQL pull could not list the schemas the target has; the refusal of the requested namespace will not name them",
			"database", c.config.Database, "namespace", namespace, "error", err)
	}
	c.logger.Warn("MySQL pull refused: the requested namespace does not exist on the target",
		"database", c.config.Database, "namespace", namespace, "available_count", len(missing.Available), "error", cause)
	return &engine.PlanRefusedError{Err: engine.OperatorErrorf(fmt.Errorf("%w: %w", missing, cause),
		"namespace %q does not exist. Pull again without a namespace to get every namespace", namespace)}
}

// canonicalNameOf returns the namespace a caller knows a physical schema by,
// or the physical name when no override maps it.
func (c *LocalClient) canonicalNameOf(physical string) string {
	canonical, err := c.canonicalNamespace(physical)
	if err != nil {
		c.logger.Warn("no schema override maps a physical schema the pull named; the refusal names it as the engine read it",
			"database", c.config.Database, "physical_schema", physical, "error", err)
		return physical
	}
	return canonical
}

func (c *LocalClient) pullAllNamespaces(ctx context.Context, req *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	namespaces, err := c.discoverPullNamespaces(ctx)
	if err != nil {
		return nil, err
	}
	merged := &ternv1.PullSchemaResponse{
		Database:    c.pullResponseDatabase(req),
		Type:        c.config.Type,
		Environment: req.Environment,
		Namespaces:  make(map[string]*ternv1.PulledNamespace, len(namespaces)),
	}
	for _, namespace := range namespaces {
		resp, err := c.pullSchemaNamespace(ctx, req, namespace)
		if err != nil {
			return nil, err
		}
		merged.TableCount += resp.TableCount
		maps.Copy(merged.Namespaces, resp.Namespaces)
	}
	return merged, nil
}

func (c *LocalClient) discoverPullNamespaces(ctx context.Context) ([]string, error) {
	if c.config.Type == storage.DatabaseTypeVitess {
		return c.discoverVitessPullKeyspaces(ctx)
	}

	if database, err := mysqlDSNDatabase(c.config.TargetDSN); err != nil {
		return nil, fmt.Errorf("inspect MySQL target DSN for namespace discovery: %w", err)
	} else if database != "" {
		c.logger.Info("LocalClient.PullSchema: using target DSN database as live namespace", "database", c.config.Database, "namespace", database)
		return []string{database}, nil
	}

	// A target with schema overrides serves exactly the mapped canonical
	// namespaces. Return those keys rather than scanning the cluster, which
	// would surface physical names (and unrelated databases) the requested
	// canonical namespace model must not leak.
	if len(c.config.SchemaOverrides) > 0 {
		namespaces := slices.Sorted(maps.Keys(c.config.SchemaOverrides))
		c.logger.Info("LocalClient.PullSchema: using schema-override namespaces", "database", c.config.Database, "namespace_count", len(namespaces))
		return namespaces, nil
	}

	return c.listMySQLPullNamespaces(ctx, c.config.TargetDSN)
}

// listMySQLPullNamespaces lists the schemas the session of dsn can see, without
// the reserved ones, in name order.
func (c *LocalClient) listMySQLPullNamespaces(ctx context.Context, dsn string) ([]string, error) {
	attrs := []any{"database", c.config.Database}
	attrs = append(attrs, dsnLogAttrs(dsn)...)
	c.logger.Info("LocalClient.PullSchema: discovering live namespaces", attrs...)

	db, err := mysqlconn.Open(dsn)
	if err != nil {
		return nil, fmt.Errorf("open database target for namespace discovery: %w", err)
	}
	defer utils.CloseAndLog(db)
	// Open only parsed the DSN; this ping is the first dial, so it is where the
	// target can refuse the session and the only error worth classifying.
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("ping database target for namespace discovery: %w", targetauth.Wrap(err))
	}
	rows, err := db.QueryContext(ctx, `SELECT schema_name FROM information_schema.schemata ORDER BY schema_name`)
	if err != nil {
		return nil, fmt.Errorf("list namespaces for schema pull: %w", err)
	}
	defer utils.CloseAndLog(rows)

	dialect := schema.DialectForDatabaseType(c.config.Type)
	var namespaces []string
	for rows.Next() {
		var namespace string
		if err := rows.Scan(&namespace); err != nil {
			return nil, fmt.Errorf("scan namespace for schema pull: %w", err)
		}
		if schema.IsReservedPullNamespaceForDialect(dialect, namespace) {
			c.logger.Debug("LocalClient.PullSchema: skipping reserved namespace", "database", c.config.Database, "namespace", namespace)
			continue
		}
		namespaces = append(namespaces, namespace)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate namespaces for schema pull: %w", err)
	}
	c.logger.Info("LocalClient.PullSchema: discovered live namespaces", "database", c.config.Database, "namespace_count", len(namespaces))
	return namespaces, nil
}

// pullConnectionLimit is how many connections one namespace read may hold open
// to the target. A caller pulling several namespaces of a target at once sends
// its share of the target's budget; with no limit set, the read gets as many
// connections as the table reads it overlaps.
func pullConnectionLimit(req *ternv1.PullSchemaRequest) int {
	if limit := req.GetMaxConnections(); limit > 0 {
		return int(limit)
	}
	return spirittable.SchemaLoadConcurrency
}

// limitPullConnections caps a pull's pool at limit and keeps that many
// connections idle between reads. The table reads overlap up to the cap, and
// a connection a finished read returns is reused by the next one instead of
// being closed and dialled again, which against a distant target costs more
// than the read itself.
func limitPullConnections(db *sql.DB, limit int) {
	db.SetMaxOpenConns(limit)
	db.SetMaxIdleConns(limit)
}

func (c *LocalClient) pullSchemaNamespace(ctx context.Context, req *ternv1.PullSchemaRequest, namespace string) (*ternv1.PullSchemaResponse, error) {
	if c.config.Type == storage.DatabaseTypeVitess {
		return c.pullVitessSchemaNamespace(ctx, req, namespace)
	}

	// The physical schema is what MySQL is addressed by (connection schema and
	// information_schema predicates); the requested canonical namespace stays
	// the response key so callers never see physical names.
	physical := namespace
	targetDSN := c.config.TargetDSN
	if c.config.Type == storage.DatabaseTypeMySQL {
		creds, resolvedPhysical, err := c.credentialsForMySQLPullNamespace(namespace)
		if err != nil {
			return nil, fmt.Errorf("resolve database %s namespace %s target for schema pull: %w", c.config.Database, namespace, err)
		}
		physical = resolvedPhysical
		targetDSN = creds.DSN
	}

	attrs := []any{"database", c.config.Database, "namespace", namespace, "physical_schema", physical}
	attrs = append(attrs, dsnLogAttrs(targetDSN)...)
	c.logger.Info("LocalClient.PullSchema: loading live schema", attrs...)

	db, err := mysqlconn.Open(targetDSN)
	if err != nil {
		return nil, fmt.Errorf("open database %s namespace %s for schema pull: %w", c.config.Database, namespace, err)
	}
	defer utils.CloseAndLog(db)
	connectionLimit := pullConnectionLimit(req)
	limitPullConnections(db, connectionLimit)

	// Open only parsed the DSN; this ping is the first dial, so it is where the
	// target can refuse the session and the only error worth classifying.
	connectStart := time.Now()
	if err := db.PingContext(ctx); err != nil {
		if targetauth.Classify(err) == targetauth.AuthNoDatabase && c.namespaceIsRequestedDatabase() {
			return nil, c.missingMySQLNamespaceRefusal(ctx, namespace, err)
		}
		return nil, fmt.Errorf("ping database %s namespace %s for schema pull: %w", c.config.Database, namespace, targetauth.Wrap(err))
	}

	connectDuration := time.Since(connectStart)

	loadStart := time.Now()
	tables, err := spirittable.LoadSchemaFromDB(ctx, db, spirittable.WithoutUnderscoreTables, spirittable.WithoutArchiveTables, spirittable.WithStrippedAutoIncrement)
	if err != nil {
		return nil, fmt.Errorf("load live schema for database %s namespace %s: %w", c.config.Database, namespace, err)
	}
	loadDuration := time.Since(loadStart)
	sort.Slice(tables, func(i, j int) bool { return tables[i].Name < tables[j].Name })

	pulledTables := make(map[string]string, len(tables))
	for _, tbl := range tables {
		content, err := pulledSchemaFileContent(namespace, tbl.Name, tbl.Schema)
		if err != nil {
			return nil, err
		}
		pulledTables[tbl.Name] = content
	}
	catalogStart := time.Now()
	catalog, err := c.pullNamespaceCatalog(ctx, db, namespace, physical, pulledTables, req.GetCatalogDetail())
	if err != nil {
		return nil, err
	}
	catalogDuration := time.Since(catalogStart)

	// Where a slow pull spent its time: opening the first connection, reading
	// the table definitions, or reading the catalog. The pool keeps every
	// connection it opened until the pull ends, so its open count is how many
	// the table reads used.
	pool := db.Stats()
	c.logger.Info("LocalClient.PullSchema: loaded live schema",
		"database", c.config.Database,
		"namespace", namespace,
		"table_count", len(tables),
		"connect_ms", connectDuration.Milliseconds(),
		"load_ms", loadDuration.Milliseconds(),
		"catalog_ms", catalogDuration.Milliseconds(),
		"max_connections", connectionLimit,
		"connections_opened", pool.OpenConnections,
		"connection_wait_ms", pool.WaitDuration.Milliseconds(),
	)

	return &ternv1.PullSchemaResponse{
		Database:    c.pullResponseDatabase(req),
		Type:        c.config.Type,
		Environment: req.Environment,
		Namespaces: map[string]*ternv1.PulledNamespace{
			namespace: {
				Tables:           pulledTables,
				NamespaceCatalog: catalog.namespace,
				TableCatalog:     catalog.tables,
			},
		},
		TableCount: int32(len(tables)),
	}, nil
}

func (c *LocalClient) discoverVitessPullKeyspaces(ctx context.Context) ([]string, error) {
	pt, err := c.planetScalePullClient()
	if err != nil {
		return nil, err
	}

	c.logger.Info("LocalClient.PullSchema: discovering Vitess keyspaces", "database", c.config.Database, "planetscale_database", pt.database, "branch", pt.branch)
	keyspaces, err := pt.client.ListKeyspaces(ctx, &ps.ListKeyspacesRequest{
		Organization: pt.org,
		Database:     pt.database,
		Branch:       pt.branch,
	})
	if err != nil {
		return nil, fmt.Errorf("list Vitess keyspaces for database %s branch %s: %w", pt.database, pt.branch, err)
	}
	dialect := schema.DialectForDatabaseType(c.config.Type)
	namespaces := make([]string, 0, len(keyspaces))
	for _, keyspace := range keyspaces {
		if keyspace == nil {
			c.logger.Warn("LocalClient.PullSchema: skipping nil Vitess keyspace", "database", c.config.Database, "planetscale_database", pt.database, "branch", pt.branch)
			continue
		}
		if keyspace.Name == "" {
			return nil, fmt.Errorf("list Vitess keyspaces for database %s branch %s returned a keyspace with no name", pt.database, pt.branch)
		}
		if schema.IsReservedPullNamespaceForDialect(dialect, keyspace.Name) {
			c.logger.Debug("LocalClient.PullSchema: skipping reserved Vitess keyspace", "database", c.config.Database, "planetscale_database", pt.database, "branch", pt.branch, "namespace", keyspace.Name)
			continue
		}
		namespaces = append(namespaces, keyspace.Name)
	}
	sort.Strings(namespaces)
	c.logger.Info("LocalClient.PullSchema: discovered Vitess keyspaces", "database", c.config.Database, "planetscale_database", pt.database, "branch", pt.branch, "namespace_count", len(namespaces))
	return namespaces, nil
}

func (c *LocalClient) pullVitessSchemaNamespace(ctx context.Context, req *ternv1.PullSchemaRequest, namespace string) (*ternv1.PullSchemaResponse, error) {
	pt, err := c.planetScalePullClient()
	if err != nil {
		return nil, err
	}

	c.logger.Info("LocalClient.PullSchema: loading live Vitess schema", "database", c.config.Database, "planetscale_database", pt.database, "branch", pt.branch, "namespace", namespace)
	schemaResult, err := pt.client.GetBranchSchema(ctx, &ps.BranchSchemaRequest{
		Organization: pt.org,
		Database:     pt.database,
		Branch:       pt.branch,
		Keyspace:     namespace,
	})
	if err != nil {
		return nil, fmt.Errorf("fetch Vitess schema for database %s branch %s keyspace %s: %w", pt.database, pt.branch, namespace, err)
	}

	pulledTables := make(map[string]string, len(schemaResult))
	for _, tbl := range schemaResult {
		if tbl == nil {
			c.logger.Warn("LocalClient.PullSchema: skipping nil Vitess table schema", "database", c.config.Database, "planetscale_database", pt.database, "branch", pt.branch, "namespace", namespace)
			continue
		}
		if tbl.Name == "" {
			return nil, fmt.Errorf("fetch Vitess schema for database %s branch %s keyspace %s returned a table with no name", pt.database, pt.branch, namespace)
		}
		content, err := pulledSchemaFileContent(c.config.Database, tbl.Name, tbl.Raw)
		if err != nil {
			return nil, fmt.Errorf("fetch Vitess schema for database %s branch %s keyspace %s: %w", pt.database, pt.branch, namespace, err)
		}
		pulledTables[tbl.Name] = content
	}

	artifacts := map[string]string{}
	vschema, err := pt.client.GetKeyspaceVSchema(ctx, &ps.GetKeyspaceVSchemaRequest{
		Organization: pt.org,
		Database:     pt.database,
		Branch:       pt.branch,
		Keyspace:     namespace,
	})
	if err != nil {
		return nil, fmt.Errorf("fetch Vitess VSchema for database %s branch %s keyspace %s: %w", pt.database, pt.branch, namespace, err)
	}
	if vschema != nil && strings.TrimSpace(vschema.Raw) != "" {
		artifacts[storage.VSchemaArtifactName] = strings.TrimRight(vschema.Raw, "\n") + "\n"
	}

	c.logger.Info("LocalClient.PullSchema: loaded live Vitess schema",
		"database", c.config.Database,
		"planetscale_database", pt.database,
		"branch", pt.branch,
		"namespace", namespace,
		"table_count", len(pulledTables),
		"artifact_count", len(artifacts),
	)

	pulledNamespace := &ternv1.PulledNamespace{
		Tables:    pulledTables,
		Artifacts: artifacts,
	}
	// BASIC pulls only DDL and artifacts; the namespace catalog is DETAILED-only,
	// consistent with the MySQL path. Per-table catalog (table_catalog with
	// columns, indexes, and foreign keys) is not yet populated for Vitess — that
	// metadata comes from information_schema on the MySQL path and has no
	// PlanetScale equivalent wired up here; DETAILED currently returns only the
	// namespace-level catalog for Vitess.
	if req.GetCatalogDetail() == ternv1.PullCatalogDetail_PULL_CATALOG_DETAIL_DETAILED {
		pulledNamespace.NamespaceCatalog = &ternv1.NamespaceCatalog{
			Name:       namespace,
			Engine:     c.config.Type,
			TableCount: int32(len(pulledTables)),
		}
	}

	return &ternv1.PullSchemaResponse{
		Database:    c.pullResponseDatabase(req),
		Type:        c.config.Type,
		Environment: req.Environment,
		Namespaces: map[string]*ternv1.PulledNamespace{
			namespace: pulledNamespace,
		},
		TableCount: int32(len(pulledTables)),
	}, nil
}

// planetScalePullTarget carries the PlanetScale client and the identifiers a
// pull resolves once per call: the organization, the PlanetScale database
// name, and the branch to read from.
type planetScalePullTarget struct {
	client   psclient.PSClient
	org      string
	database string
	branch   string
}

// errPlanetScaleClientNotConfigured is wrapped when a client has no
// PlanetScale API client to reach its database with.
var errPlanetScaleClientNotConfigured = errors.New("PlanetScale client is not configured")

func (c *LocalClient) planetScalePullClient() (*planetScalePullTarget, error) {
	if c.psClientFunc == nil {
		// A vitess database supports pull; a missing PlanetScale client is a
		// configuration defect, surfaced as an internal error rather than the
		// unsupported-type sentinel so it cannot read as "pull not supported".
		return nil, fmt.Errorf("%w for database %s", errPlanetScaleClientNotConfigured, c.config.Database)
	}
	org := c.config.Metadata["organization"]
	if org == "" {
		return nil, fmt.Errorf("PlanetScale organization metadata is required for database %s", c.config.Database)
	}
	// The SchemaBot database identifier is a routing and display key; the
	// PlanetScale database name in target metadata is what the API addresses.
	// Without the metadata the identifier doubles as the PlanetScale name.
	database := c.config.Metadata["database"]
	if database == "" {
		database = c.config.Database
	}
	branch := c.config.Metadata["main_branch"]
	if branch == "" {
		branch = "main"
	}
	client, err := c.psClientFunc(c.config.Metadata["token_name"], c.config.Metadata["token_value"])
	if err != nil {
		return nil, fmt.Errorf("create PlanetScale client for database %s: %w", c.config.Database, err)
	}
	return &planetScalePullTarget{client: client, org: org, database: database, branch: branch}, nil
}

type pulledCatalog struct {
	namespace *ternv1.NamespaceCatalog
	tables    map[string]*ternv1.TableCatalog
}

func (c *LocalClient) pullNamespaceCatalog(ctx context.Context, db *sql.DB, namespace, physical string, pulledTables map[string]string, catalogDetail ternv1.PullCatalogDetail) (*pulledCatalog, error) {
	// BASIC pulls only canonical DDL and artifacts (the pre-catalog pull shape):
	// no namespace or table catalog. The full structured catalog is built only
	// at DETAILED detail.
	if catalogDetail != ternv1.PullCatalogDetail_PULL_CATALOG_DETAIL_DETAILED {
		return &pulledCatalog{}, nil
	}
	// The catalog is named by the requested canonical namespace; the live rows
	// are read from the physical schema (they differ under schema overrides).
	catalog := &pulledCatalog{
		namespace: &ternv1.NamespaceCatalog{
			Name:       namespace,
			Engine:     c.config.Type,
			TableCount: int32(len(pulledTables)),
		},
		tables: make(map[string]*ternv1.TableCatalog, len(pulledTables)),
	}
	if len(pulledTables) == 0 {
		return catalog, nil
	}
	if err := c.loadTableCatalog(ctx, db, physical, pulledTables, catalog.tables); err != nil {
		return nil, err
	}
	if err := c.loadColumnCatalog(ctx, db, physical, pulledTables, catalog.tables); err != nil {
		return nil, err
	}
	if err := c.loadIndexCatalog(ctx, db, physical, pulledTables, catalog.tables); err != nil {
		return nil, err
	}
	if err := c.loadForeignKeyCatalog(ctx, db, physical, pulledTables, catalog.tables); err != nil {
		return nil, err
	}
	return catalog, nil
}

// loadTableCatalog reads each pulled table's kind and comment together with its
// engine-maintained row-count and on-disk-size estimates. The estimates are
// approximations: NULL for views, and served from the data dictionary's cached
// table statistics, so they lag the live table until those statistics are
// refreshed.
//
// The estimate columns are what make this read more than the kind and comment
// alone would. information_schema_stats_expiry governs how long the cached
// statistics are reused; the first read after they expire makes the server
// refresh them per table. Kind and comment come from the data dictionary and
// are cheap either way, so they ride along on this query rather than paying for
// a second traversal of the view.
func (c *LocalClient) loadTableCatalog(ctx context.Context, db *sql.DB, physicalSchema string, pulledTables map[string]string, catalog map[string]*ternv1.TableCatalog) error {
	rows, err := db.QueryContext(ctx, `
		SELECT table_name, table_type, table_comment, table_rows, data_length, index_length
		FROM information_schema.tables
		WHERE table_schema = ?
		ORDER BY table_name`, physicalSchema)
	if err != nil {
		return fmt.Errorf("load table catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
	}
	defer utils.CloseAndLog(rows)

	for rows.Next() {
		var tableName, tableType, tableComment string
		var tableRows, dataLength, indexLength sql.NullInt64
		if err := rows.Scan(&tableName, &tableType, &tableComment, &tableRows, &dataLength, &indexLength); err != nil {
			return fmt.Errorf("scan table catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
		}
		if _, ok := pulledTables[tableName]; ok {
			catalog[tableName] = &ternv1.TableCatalog{
				Name:              tableName,
				Kind:              normalizedTableKind(tableType),
				Comment:           tableComment,
				EstimatedRowCount: tableRows.Int64,
				DataSizeBytes:     dataLength.Int64 + indexLength.Int64,
			}
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate table catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
	}
	return nil
}

func (c *LocalClient) loadColumnCatalog(ctx context.Context, db *sql.DB, physicalSchema string, pulledTables map[string]string, catalog map[string]*ternv1.TableCatalog) error {
	rows, err := db.QueryContext(ctx, `
		SELECT table_name, column_name, column_type, is_nullable, column_default, column_comment, extra
		FROM information_schema.columns
		WHERE table_schema = ?
		ORDER BY table_name, ordinal_position`, physicalSchema)
	if err != nil {
		return fmt.Errorf("load column catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
	}
	defer utils.CloseAndLog(rows)

	for rows.Next() {
		var tableName, columnName, columnType, nullable, comment, extra string
		var defaultValue sql.NullString
		if err := rows.Scan(&tableName, &columnName, &columnType, &nullable, &defaultValue, &comment, &extra); err != nil {
			return fmt.Errorf("scan column catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
		}
		if _, ok := pulledTables[tableName]; ok {
			tableCatalog := ensurePulledTableCatalog(catalog, tableName)
			// EXTRA marks generated columns as "STORED GENERATED" or "VIRTUAL
			// GENERATED". Match those specifically: a bare "GENERATED" substring
			// would also match "DEFAULT_GENERATED" (an expression default such as
			// DEFAULT CURRENT_TIMESTAMP), which is not a generated column.
			upperExtra := strings.ToUpper(extra)
			column := &ternv1.ColumnCatalog{
				Name:          columnName,
				Type:          columnType,
				Nullable:      nullable == "YES",
				Comment:       comment,
				AutoIncrement: strings.Contains(upperExtra, "AUTO_INCREMENT"),
				Generated:     strings.Contains(upperExtra, "STORED GENERATED") || strings.Contains(upperExtra, "VIRTUAL GENERATED"),
			}
			if defaultValue.Valid {
				column.DefaultValue = defaultValue.String
			}
			tableCatalog.Columns = append(tableCatalog.Columns, column)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate column catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
	}
	return nil
}

func (c *LocalClient) loadIndexCatalog(ctx context.Context, db *sql.DB, physicalSchema string, pulledTables map[string]string, catalog map[string]*ternv1.TableCatalog) error {
	rows, err := db.QueryContext(ctx, `
		SELECT table_name, index_name, non_unique, column_name, expression
		FROM information_schema.statistics
		WHERE table_schema = ?
		ORDER BY table_name, index_name, seq_in_index`, physicalSchema)
	if err != nil {
		return fmt.Errorf("load index catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
	}
	defer utils.CloseAndLog(rows)

	indexesByTable := make(map[string]map[string]*ternv1.IndexCatalog)
	for rows.Next() {
		var tableName, indexName string
		var columnName, expression sql.NullString
		var nonUnique int32
		if err := rows.Scan(&tableName, &indexName, &nonUnique, &columnName, &expression); err != nil {
			return fmt.Errorf("scan index catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
		}
		if _, ok := pulledTables[tableName]; ok {
			indexedValue := ""
			switch {
			case columnName.Valid:
				indexedValue = columnName.String
			case expression.Valid:
				indexedValue = expression.String
			default:
				c.logger.Warn("LocalClient.PullSchema: skipping index part without column or expression", "database", c.config.Database, "physical_schema", physicalSchema, "table", tableName, "index", indexName)
				continue
			}
			tableCatalog := ensurePulledTableCatalog(catalog, tableName)
			if indexesByTable[tableName] == nil {
				indexesByTable[tableName] = make(map[string]*ternv1.IndexCatalog)
			}
			idx := indexesByTable[tableName][indexName]
			if idx == nil {
				idx = &ternv1.IndexCatalog{
					Name:    indexName,
					Primary: indexName == "PRIMARY",
					Unique:  nonUnique == 0,
				}
				indexesByTable[tableName][indexName] = idx
				tableCatalog.Indexes = append(tableCatalog.Indexes, idx)
			}
			idx.Parts = append(idx.Parts, indexedValue)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate index catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
	}
	return nil
}

// loadForeignKeyCatalog reads foreign keys by joining key_column_usage (the
// per-column local→referenced mapping) with referential_constraints (the
// per-constraint ON UPDATE / ON DELETE rules). referential_constraints
// contains only foreign-key constraints, so the join naturally restricts to
// them; primary-key and unique constraints are already represented as indexes.
func (c *LocalClient) loadForeignKeyCatalog(ctx context.Context, db *sql.DB, physicalSchema string, pulledTables map[string]string, catalog map[string]*ternv1.TableCatalog) error {
	rows, err := db.QueryContext(ctx, `
		SELECT kcu.table_name, kcu.constraint_name, kcu.column_name,
		       kcu.referenced_table_name, kcu.referenced_column_name,
		       rc.update_rule, rc.delete_rule
		FROM information_schema.key_column_usage kcu
		JOIN information_schema.referential_constraints rc
		  ON rc.constraint_schema = kcu.constraint_schema
		 AND rc.constraint_name = kcu.constraint_name
		WHERE kcu.table_schema = ?
		ORDER BY kcu.table_name, kcu.constraint_name, kcu.ordinal_position`, physicalSchema)
	if err != nil {
		return fmt.Errorf("load foreign key catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
	}
	defer utils.CloseAndLog(rows)

	foreignKeysByTable := make(map[string]map[string]*ternv1.ForeignKeyCatalog)
	for rows.Next() {
		var tableName, constraintName string
		var columnName, referencedTable, referencedColumn, updateRule, deleteRule sql.NullString
		if err := rows.Scan(&tableName, &constraintName, &columnName, &referencedTable, &referencedColumn, &updateRule, &deleteRule); err != nil {
			return fmt.Errorf("scan foreign key catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
		}
		if _, ok := pulledTables[tableName]; !ok {
			continue
		}
		tableCatalog := ensurePulledTableCatalog(catalog, tableName)
		if foreignKeysByTable[tableName] == nil {
			foreignKeysByTable[tableName] = make(map[string]*ternv1.ForeignKeyCatalog)
		}
		fk := foreignKeysByTable[tableName][constraintName]
		if fk == nil {
			fk = &ternv1.ForeignKeyCatalog{
				Name:            constraintName,
				ReferencedTable: referencedTable.String,
				OnUpdate:        updateRule.String,
				OnDelete:        deleteRule.String,
			}
			foreignKeysByTable[tableName][constraintName] = fk
			tableCatalog.ForeignKeys = append(tableCatalog.ForeignKeys, fk)
		}
		fk.Columns = append(fk.Columns, columnName.String)
		fk.ReferencedColumns = append(fk.ReferencedColumns, referencedColumn.String)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate foreign key catalog for database %s physical schema %s: %w", c.config.Database, physicalSchema, err)
	}
	return nil
}

func ensurePulledTableCatalog(catalog map[string]*ternv1.TableCatalog, tableName string) *ternv1.TableCatalog {
	tableCatalog := catalog[tableName]
	if tableCatalog == nil {
		tableCatalog = &ternv1.TableCatalog{Name: tableName}
		catalog[tableName] = tableCatalog
	}
	return tableCatalog
}

func normalizedTableKind(tableType string) string {
	switch tableType {
	case "BASE TABLE":
		return "table"
	case "VIEW":
		return "view"
	default:
		return strings.ToLower(strings.ReplaceAll(tableType, " ", "_"))
	}
}

func (c *LocalClient) pullResponseDatabase(req *ternv1.PullSchemaRequest) string {
	if req.GetDatabase() != "" {
		return req.GetDatabase()
	}
	return c.config.Database
}

// credentialsForMySQLPullNamespace resolves the connection credentials and the
// physical schema a pull for the requested canonical namespace reads, so the
// pull path resolves the schema-override mapping exactly once.
func (c *LocalClient) credentialsForMySQLPullNamespace(namespace string) (*engine.Credentials, string, error) {
	if c.config.Type != storage.DatabaseTypeMySQL {
		return c.credentials(), namespace, nil
	}
	database, err := mysqlDSNDatabase(c.config.TargetDSN)
	if err != nil {
		return nil, "", fmt.Errorf("inspect MySQL target DSN for namespace injection: %w", err)
	}
	if database != "" {
		if database != namespace {
			missing := &engine.MissingNamespaceError{Namespace: namespace, Available: []string{database}}
			return nil, "", fmt.Errorf("target DSN database %q does not match requested namespace %q: %w", database, namespace, missing)
		}
		return c.credentials(), namespace, nil
	}
	if namespace == "" {
		return nil, "", fmt.Errorf("MySQL namespace is required for a namespace-free target DSN")
	}
	physical, err := c.physicalNamespace(namespace)
	if err != nil {
		return nil, "", err
	}
	dsn, err := mysqlDSNWithDatabase(c.config.TargetDSN, physical)
	if err != nil {
		return nil, "", err
	}
	return &engine.Credentials{
		DSN:      dsn,
		Metadata: c.config.Metadata,
	}, physical, nil
}

func pulledSchemaFileContent(database string, tableName string, tableDDL string) (string, error) {
	if tableName == "" {
		return "", fmt.Errorf("load live schema for database %s: table with empty name", database)
	}
	content := strings.TrimRight(tableDDL, "\n") + "\n"
	if _, err := statement.ParseCreateTable(content); err != nil {
		return "", fmt.Errorf("parse pulled schema for database %s table %s: %w", database, tableName, err)
	}
	return content, nil
}

// logPlanFailure logs a plan that failed at error level. A plan its caller
// cancelled was stopped, not failed: the caller reports the stop once, so the
// interrupted plan logs only at debug. A plan that ran out of time, or that
// failed for its own reason after its context ended, is still logged as a
// failure, so a target that hung the plan is named in the data plane's logs.
func (c *LocalClient) logPlanFailure(ctx context.Context, msg string, err error, attrs ...any) {
	if planCancelled(ctx, err) {
		c.logger.Debug(msg+": the plan was cancelled before the engine finished", append([]any{"error", err, "context_error", ctx.Err(), "database", c.config.Database}, attrs...)...)
		return
	}
	c.logger.Error(msg, append([]any{"error", err, "database", c.config.Database}, attrs...)...)
}

// planCancelled reports whether a plan failed because its caller cancelled
// it, as opposed to running out of time or failing on its own.
func planCancelled(ctx context.Context, err error) bool {
	return errors.Is(err, context.Canceled) && errors.Is(ctx.Err(), context.Canceled)
}

// Plan generates a schema change plan from declarative schema files.
func (c *LocalClient) Plan(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	if c.getEngine() == nil {
		return nil, fmt.Errorf("no engine available for database type %q", c.config.Type)
	}
	if err := c.refuseUnsupportedShardNarrowing(req); err != nil {
		return nil, err
	}

	// Convert schema files from proto to engine type.
	schemaFiles, err := c.normalizeSchemaFiles(protoToSchemaFiles(req.SchemaFiles))
	if err != nil {
		return nil, err
	}

	planLogAttrs := []any{"database", c.config.Database}
	planLogAttrs = append(planLogAttrs, dsnLogAttrs(c.config.TargetDSN)...)
	planLogAttrs = append(planLogAttrs, "schema_file_count", len(schemaFiles))
	c.logger.Info("LocalClient.Plan: calling engine", planLogAttrs...)

	result, err := c.planWithEngine(ctx, req, c.config.Database, schemaFiles)
	if err != nil {
		c.logPlanFailure(ctx, "plan failed", err)
		return nil, err // Error already has clear prefix (SQL syntax/usage error)
	}

	c.logger.Info("LocalClient.Plan: engine result",
		"plan_id", result.PlanID,
		"change_count", len(result.Changes),
		"flat_table_change_count", len(result.FlatTableChanges()),
	)
	for _, sc := range result.Changes {
		for _, tc := range sc.TableChanges {
			c.logger.Info("LocalClient.Plan: table change from engine",
				"table", tc.Table,
				"operation", tc.Operation,
				"ddl_len", len(tc.DDL),
			)
		}
	}

	// Store the plan in SchemaBot's storage
	ddlChanges := make([]storage.TableChange, len(result.FlatTableChanges()))
	for i, t := range result.FlatTableChanges() {
		ddlChanges[i] = storageTableChangeFromEngine(t, "")
	}

	namespaces, allShardPlans := c.namespacesFromEngineChanges(result.Changes, schemaFiles)
	if len(namespaces) == 0 {
		namespaces[c.config.Database] = &storage.NamespacePlanData{
			Tables: ddlChanges,
		}
	}

	// Don't store empty plans — no DDL changes and no namespace to finalize. A
	// namespace the engine asked to finalize is work even without DDL: skipping
	// it would report a clean plan the apply never finalizes.
	needsFinalizer := false
	for _, ns := range namespaces {
		if ns.NeedsFinalizer() {
			needsFinalizer = true
			break
		}
	}
	if len(ddlChanges) == 0 && !needsFinalizer {
		c.logger.Info("Plan: no changes, skipping storage", "plan_id", result.PlanID, "database", c.config.Database)
		// A clean plan is the case where the disclosure matters most: it is
		// the only evidence a reviewer has that an exempt table was seen and
		// deliberately skipped rather than missed.
		return &ternv1.PlanResponse{
			PlanId:       result.PlanID,
			Engine:       c.protoEngine(),
			ExemptTables: protoExemptTables(result.ExemptTables),
			// An entry that names no table drops nothing, so a clean plan
			// is also where it has to be reported.
			UnmatchedDropTables: result.UnmatchedDropTables,
			// An ignore_namespaces entry that keeps a retired namespace out
			// of the plan excludes something even when nothing else changes.
			IgnoredManagedNamespaces: result.IgnoredManagedNamespaces,
			// A plan with nothing to run can still carry a finding, such as
			// an enum label the file dropped that stays on the type.
			LintViolations: protoLintViolations(result.LintViolations),
			// Stated on every plan, so the control plane reads the engine's
			// answer rather than a data plane's silence.
			AppliesShardSubsets: engine.AppliesShardSubsets(c.getEngine()),
		}, nil
	}

	if err := c.refuseShardNarrowingOutsideChanges(req, allShardPlans); err != nil {
		return nil, err
	}
	plan := &storage.Plan{
		PlanIdentifier: result.PlanID,
		Database:       c.config.Database,
		DatabaseType:   c.config.Type,
		Deployment:     c.config.Database,
		Target:         localPlanTarget(req, c.config.Database),
		Repository:     req.Repository,
		PullRequest:    int(req.PullRequest),
		SchemaPath:     req.SchemaPath,
		Environment:    req.Environment,
		SchemaFiles:    schemaFiles,
		Namespaces:     namespaces,
		Shards:         allShardPlans,
		HeadSHA:        req.HeadSha,
		// Recorded on the row the data plane stores, so a control plane that
		// finds this row under the plan's identifier reads the same narrowing
		// it asked for.
		NarrowedToShards: storage.NormalizeShardNarrowing(req.GetNarrowToShards()),
		CreatedAt:        time.Now(),
	}
	plan.RecordIgnoreTables(req.GetIgnoreTables())
	plan.RecordDropTables(req.GetDropTables())
	c.logger.Info("Plan: storing plan",
		"plan_id", result.PlanID,
		"ddl_change_count", len(ddlChanges),
		"database", c.config.Database,
	)
	for i, tc := range ddlChanges {
		c.logger.Debug("Plan: DDLChange to store",
			"index", i,
			"table", tc.Table,
			"ddl", tc.DDL,
		)
	}
	planID, err := c.storage.Plans().Create(ctx, plan)
	if err != nil {
		c.logger.Error("save plan failed", "error", err, "plan_id", result.PlanID)
		return nil, fmt.Errorf("save plan failed: %w", err)
	}
	plan.ID = planID

	changes, violations, protoShards := c.planResultToProtoChanges(result)
	return &ternv1.PlanResponse{
		PlanId:                   result.PlanID,
		Engine:                   c.protoEngine(),
		Changes:                  changes,
		LintViolations:           violations,
		Shards:                   protoShards,
		ExistingCopies:           c.protoExistingCopies(result, c.runningCopiesForPlan(ctx, result, req.Environment, localPlanTarget(req, c.config.Database))),
		ExemptTables:             protoExemptTables(result.ExemptTables),
		UnmatchedDropTables:      result.UnmatchedDropTables,
		IgnoredManagedNamespaces: result.IgnoredManagedNamespaces,
		AppliesShardSubsets:      engine.AppliesShardSubsets(c.getEngine()),
	}, nil
}

// refuseDispatchOutsideShardNarrowing refuses a dispatch of a plan narrowed
// to some shards unless it runs one of those shards. A whole-target dispatch
// would run every shard, a namespace finalizer is held back until every shard
// has the change, and any other shard is one the narrowing leaves for later.
func refuseDispatchOutsideShardNarrowing(plan *storage.Plan, scope dispatchScope) error {
	narrowed := plan.NarrowedToShards
	if len(narrowed) == 0 {
		return nil
	}
	switch {
	case scope.finalizer:
		return fmt.Errorf("plan %s is narrowed to shards %s, so its namespace finalizer waits until every shard has the change, and SchemaBot will not dispatch the finalizer", plan.PlanIdentifier, strings.Join(narrowed, ", "))
	case scope.shard == "":
		return fmt.Errorf("plan %s is narrowed to shards %s, so it runs one shard at a time, and SchemaBot will not dispatch work that would run the whole target", plan.PlanIdentifier, strings.Join(narrowed, ", "))
	case !slices.Contains(narrowed, scope.shard):
		return fmt.Errorf("plan %s is narrowed to shards %s, not shard %s, so SchemaBot will not run a shard the plan leaves for later", plan.PlanIdentifier, strings.Join(narrowed, ", "), scope.shard)
	}
	return nil
}

// refuseShardNarrowingOutsideChanges refuses, before the plan row is stored,
// a narrowing that names a shard the plan does not change or every shard it
// does. The control plane holds the plan to the same rule, but a data plane
// sharing its storage would already have stored the row by then.
func (c *LocalClient) refuseShardNarrowingOutsideChanges(req *ternv1.PlanRequest, shards []storage.ShardPlan) error {
	narrowing := storage.NormalizeShardNarrowing(req.GetNarrowToShards())
	if len(narrowing) == 0 {
		return nil
	}
	unchanged, namesEvery := storage.ShardsOutsideChanges(shards, narrowing)
	var cause error
	switch {
	case len(unchanged) > 0:
		cause = fmt.Errorf("this plan does not change shards %s. Name only shards the plan changes", strings.Join(unchanged, ", "))
	case namesEvery:
		cause = fmt.Errorf("this plan changes only shards %s, so narrowing it to them leaves no shard for later. Plan it without naming shards", strings.Join(narrowing, ", "))
	default:
		return nil
	}
	c.logger.Warn("plan refused: its shard narrowing falls outside the shards it changes; no plan row is stored",
		"database", c.config.Database, "database_type", c.config.Type, "environment", req.GetEnvironment(),
		"repository", req.GetRepository(), "pull_request", req.GetPullRequest(),
		"narrow_to_shards", narrowing, "unchanged_shards", unchanged, "error", cause)
	return &engine.PlanRefusedError{Err: cause}
}

// refuseUnsupportedShardNarrowing refuses a plan narrowed to some of its
// shards when this data plane's engine cannot apply a plan that way. The
// control plane checks the engine's answer on the response as well, since a
// data plane that predates the narrowing plans every shard without refusing.
func (c *LocalClient) refuseUnsupportedShardNarrowing(req *ternv1.PlanRequest) error {
	shards := req.GetNarrowToShards()
	if len(shards) == 0 || engine.AppliesShardSubsets(c.getEngine()) {
		return nil
	}
	c.logger.Warn("plan refused: it is narrowed to some shards, and this engine applies a plan to every shard it changes together",
		"database", c.config.Database, "database_type", c.config.Type, "environment", req.GetEnvironment(),
		"repository", req.GetRepository(), "pull_request", req.GetPullRequest(), "narrow_to_shards", shards)
	return &engine.PlanRefusedError{Err: fmt.Errorf("the %s engine cannot apply a schema change to shards %s before the rest of the shards", c.config.Type, strings.Join(shards, ", "))}
}

// ResolveNamespaces reports the schema each requested namespace addresses on
// this target, the same schema a plan or apply of that namespace connects to.
// A MySQL target whose DSN names a database addresses that database whatever
// namespace it is sent. Otherwise a target with schema overrides addresses
// each namespace's override and refuses a namespace it does not map, and a
// target without them addresses the namespace itself. An engine type this
// client does not know is refused with ErrResolveNamespacesUnsupported, since
// nothing says what its namespaces address.
//
// The response's scope names what the schemas belong to below the target, so
// the same schema name in two PostgreSQL databases, or in two PlanetScale
// databases, is not mistaken for one schema.
func (c *LocalClient) ResolveNamespaces(_ context.Context, req *ternv1.ResolveNamespacesRequest) (*ternv1.ResolveNamespacesResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("resolve namespaces request is required")
	}
	pinned, err := c.pinnedDatabase()
	if err != nil {
		return nil, fmt.Errorf("resolve namespaces for database %s: %w", c.config.Database, err)
	}
	scope, err := c.schemaScope()
	if err != nil {
		return nil, fmt.Errorf("resolve namespaces for database %s: %w", c.config.Database, err)
	}
	schemas := make(map[string]string, len(req.GetNamespaces()))
	for _, namespace := range req.GetNamespaces() {
		if pinned != "" {
			schemas[namespace] = pinned
			continue
		}
		if namespace == "" && usesPerNamespaceCredentials(c.config.Type) {
			return nil, fmt.Errorf("resolve namespaces for database %s: MySQL namespace is required for a namespace-free target DSN", c.config.Database)
		}
		physical, err := c.resolvedNamespace(namespace)
		if err != nil {
			return nil, fmt.Errorf("resolve namespace %q for database %s: %w", namespace, c.config.Database, err)
		}
		schemas[namespace] = physical
	}
	c.logger.Debug("LocalClient.ResolveNamespaces: resolved namespaces",
		"database", c.config.Database, "database_type", c.config.Type, "target", req.GetTarget(), "scope", scope, "schemas", schemas)
	return &ternv1.ResolveNamespacesResponse{Schemas: schemas, Scope: scope}, nil
}

// resolvedNamespace returns the one schema a namespace addresses on a target
// whose DSN names no database. A plan connects to the namespace's own schema,
// while its tasks are recorded under planNamespace, which maps the MySQL
// "default" namespace to the database, and an apply connects to that. When the
// two land in different schemas the namespace has no single answer, so it is
// refused rather than reported as either.
func (c *LocalClient) resolvedNamespace(namespace string) (string, error) {
	planned, err := c.physicalNamespace(namespace)
	if err != nil {
		return "", err
	}
	recorded := c.planNamespace(namespace)
	if recorded == namespace {
		return planned, nil
	}
	applied, err := c.physicalNamespace(recorded)
	if err != nil {
		return "", fmt.Errorf("namespace %q is applied as %q: %w", namespace, recorded, err)
	}
	if applied != planned {
		return "", fmt.Errorf("namespace %q is planned in schema %q but applied in schema %q. Rename the namespace to the schema it should address", namespace, planned, applied)
	}
	return planned, nil
}

// schemaScope returns what this target's schemas belong to below the target:
// the database a PostgreSQL DSN opens, or the PlanetScale organization and
// database a Vitess target addresses. MySQL databases and Strata keyspaces are
// named across the whole target, so their scope is empty.
func (c *LocalClient) schemaScope() (string, error) {
	switch c.config.Type {
	case storage.DatabaseTypeMySQL, storage.DatabaseTypeStrata:
		return "", nil
	case storage.DatabaseTypeVitess:
		database := c.config.Metadata["database"]
		if database == "" {
			database = c.config.Database
		}
		return c.config.Metadata["organization"] + "/" + database, nil
	case storage.DatabaseTypePostgres:
		cfg, err := pgconn.ParseConfig(c.config.TargetDSN)
		if err != nil {
			return "", fmt.Errorf("parse PostgreSQL target DSN: %w", err)
		}
		return cfg.Database, nil
	default:
		return "", fmt.Errorf("database type %q: %w", c.config.Type, ErrResolveNamespacesUnsupported)
	}
}

// pinnedDatabase returns the database a MySQL target's DSN names, which every
// namespace sent to the target addresses, or "" when the DSN names none or
// the engine does not connect per namespace.
func (c *LocalClient) pinnedDatabase() (string, error) {
	switch c.config.Type {
	case storage.DatabaseTypeMySQL:
		database, err := mysqlDSNDatabase(c.config.TargetDSN)
		if err != nil {
			return "", fmt.Errorf("inspect MySQL target DSN: %w", err)
		}
		return database, nil
	case storage.DatabaseTypeVitess, storage.DatabaseTypeStrata, storage.DatabaseTypePostgres:
		return "", nil
	default:
		return "", fmt.Errorf("database type %q: %w", c.config.Type, ErrResolveNamespacesUnsupported)
	}
}

// CompareSchemaFileChange delegates a schema file comparison to the engine's
// SchemaFileChangeComparer capability, and fails closed with
// ErrCompareSchemaFileChangeUnsupported when the engine has none.
func (c *LocalClient) CompareSchemaFileChange(ctx context.Context, req *ternv1.CompareSchemaFileChangeRequest) (*ternv1.CompareSchemaFileChangeResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("schema file comparison request is required")
	}
	if req.Type != "" && req.Type != c.config.Type {
		return nil, fmt.Errorf("compare schema file for database %s: request type %q does not match client type %q", c.config.Database, req.Type, c.config.Type)
	}
	comparer, ok := c.getEngine().(SchemaFileChangeComparer)
	if !ok {
		return nil, fmt.Errorf("compare schema file for database %s type %s: %w", c.config.Database, c.config.Type, ErrCompareSchemaFileChangeUnsupported)
	}
	resp, err := comparer.CompareSchemaFileChange(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("compare schema file for database %s: %w", c.config.Database, err)
	}
	c.logger.Info("LocalClient.CompareSchemaFileChange: compared schema file",
		"database", c.config.Database,
		"type", c.config.Type,
		"same", resp.GetSame(),
		"reason", resp.GetReason())
	return resp, nil
}

// PlanDiff computes this deployment's desired-vs-live diff without persisting a
// plan. It shares the engine planning and proto conversion with Plan but stops
// before storage, so its result is not applyable (no plan_id). It is the
// read-only producer the control plane runs per deployment to detect review-time
// drift.
func (c *LocalClient) PlanDiff(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("plan diff request is required")
	}
	if c.getEngine() == nil {
		return nil, fmt.Errorf("no engine available for database type %q", c.config.Type)
	}

	schemaFiles, err := c.normalizeSchemaFiles(protoToSchemaFiles(req.SchemaFiles))
	if err != nil {
		return nil, err
	}

	planLogAttrs := []any{"database", c.config.Database}
	planLogAttrs = append(planLogAttrs, dsnLogAttrs(c.config.TargetDSN)...)
	planLogAttrs = append(planLogAttrs, "schema_file_count", len(schemaFiles))
	c.logger.Info("LocalClient.PlanDiff: calling engine", planLogAttrs...)

	planStart := time.Now()
	result, err := c.planWithEngine(ctx, req, c.config.Database, schemaFiles)
	planDuration := time.Since(planStart)
	if err != nil {
		c.logPlanFailure(ctx, "plan diff failed", err, "plan_ms", planDuration.Milliseconds())
		return nil, err // Error already has clear prefix (SQL syntax/usage error)
	}

	changes, violations, protoShards := c.planResultToProtoChanges(result)
	// Log the resulting change set so a diverged deployment is triageable from
	// this side's logs alone: change count plus one line per table change, with
	// DDL length instead of the DDL body.
	changeCount := 0
	for _, ch := range changes {
		changeCount += len(ch.TableChanges)
	}
	c.logger.Info("LocalClient.PlanDiff: plan diff response",
		"database", c.config.Database,
		"change_count", changeCount,
		"plan_ms", planDuration.Milliseconds(),
	)
	for _, ch := range changes {
		for _, tc := range ch.TableChanges {
			c.logger.Info("LocalClient.PlanDiff: table change",
				"database", c.config.Database,
				"namespace", tc.Namespace,
				"table", tc.TableName,
				"change_type", tc.ChangeType.String(),
				"ddl_len", len(tc.Ddl),
			)
		}
	}
	return &ternv1.PlanDiffResponse{
		Engine:         c.protoEngine(),
		Changes:        changes,
		LintViolations: violations,
		Shards:         protoShards,
		// A plan built from this diff states the engine's capability as Plan
		// does, so it never reads as one that can only apply every shard.
		AppliesShardSubsets: engine.AppliesShardSubsets(c.getEngine()),
		// A member's diff can become the plan an apply runs on that member, so
		// it discloses the copies that apply would continue or destroy exactly
		// as Plan does. It claims to have reported them only when the engine
		// read the target for every one: an engine that does not look, or a
		// lookup that failed, leaves the member's copies unknown, and the
		// caller refuses to discard what it cannot see.
		ExistingCopies:         c.protoExistingCopies(result, c.runningCopiesForPlan(ctx, result, req.Environment, localPlanTarget(req, c.config.Database))),
		ExistingCopiesReported: result.ExistingCopiesChecked,
		// The caller reports a rollout's entry as naming no table only when
		// every member's diff says so, so each member reports its own.
		UnmatchedDropTables: result.UnmatchedDropTables,
		ExemptTables:        protoExemptTables(result.ExemptTables),
		// The caller treats an ignore_namespaces entry as excluding something
		// when any member's diff kept a namespace it managed out, so each
		// member reports its own.
		IgnoredManagedNamespaces: result.IgnoredManagedNamespaces,
	}, nil
}

func protoExemptTables(groups []*engine.ExemptTables) []*ternv1.ExemptTables {
	result := make([]*ternv1.ExemptTables, 0, len(groups))
	for _, group := range groups {
		if group == nil {
			continue
		}
		result = append(result, &ternv1.ExemptTables{
			Namespace: group.Namespace,
			Tables:    group.Tables,
			Reason:    group.Reason,
		})
	}
	return result
}

// planResultToProtoChanges converts an engine plan result into the proto pieces
// Plan and PlanDiff both return: namespace-collapsed schema changes, lint
// violations, and per-shard membership. It has no storage side effects, so both
// the persisting Plan path and the non-persisting PlanDiff path produce
// identical change sets for the same engine result. A sharded change's tables
// repeat across a keyspace's shards; the namespace view lists each table once
// while per-shard membership travels separately on the response's Shards. A
// non-sharded change is an ordered statement sequence and passes through
// intact, every statement in plan order (see engine.SchemaChange.Sharded).
func (c *LocalClient) planResultToProtoChanges(result *engine.PlanResult) (changes []*ternv1.SchemaChange, violations []*ternv1.LintViolation, shards []*ternv1.ShardPlan) {
	protoByNS := make(map[string]*ternv1.SchemaChange)
	protoTableSeen := make(map[string]map[string]bool)
	sizeAgg := c.aggregateShardTableSizes(result.Changes)
	vschemaWorkUnexplained := make(map[string]bool)
	for _, sc := range result.Changes {
		ns := c.planNamespace(sc.Namespace)
		if reportsVSchemaWorkWithoutGeneratedOnly(sc) {
			vschemaWorkUnexplained[ns] = true
		}
		protoSC := protoByNS[ns]
		if protoSC == nil {
			protoSC = &ternv1.SchemaChange{
				Namespace:             ns,
				Metadata:              maps.Clone(sc.Metadata),
				OriginalFiles:         sc.OriginalFiles,
				OriginalFilesCaptured: sc.OriginalFilesCaptured,
				RollbackBlockers:      protoRollbackBlockers(sc.RollbackBlockers),
			}
			protoByNS[ns] = protoSC
			protoTableSeen[ns] = make(map[string]bool)
			changes = append(changes, protoSC)
		} else {
			// A sharded namespace's changes collapse into one wire change, so
			// merge metadata key by key (first write wins): the namespace's
			// VSchema annotation must survive no matter which shard's change
			// carries it.
			for key, value := range sc.Metadata {
				if protoSC.Metadata == nil {
					protoSC.Metadata = map[string]string{}
				}
				if _, ok := protoSC.Metadata[key]; !ok {
					protoSC.Metadata[key] = value
				}
			}
		}
		for _, t := range sc.TableChanges {
			if sc.Sharded() {
				if protoTableSeen[ns][t.Table] {
					continue
				}
				protoTableSeen[ns][t.Table] = true
			}
			ptc := protoTableChangeFromEngine(t, ns)
			// The kept entry is the first shard's change; give it the
			// cross-shard size aggregates so the namespace view reports the
			// whole table, not one shard.
			if a := sizeAgg[ns][t.Table]; a != nil {
				shardCount, estimatedRows, largestShardRows, estimatedBytes := a.sizes()
				ptc.ShardCount = int32(shardCount)
				ptc.EstimatedRows = estimatedRows
				ptc.LargestShardRows = largestShardRows
				ptc.EstimatedBytes = estimatedBytes
			}
			protoSC.TableChanges = append(protoSC.TableChanges, ptc)
		}
		// A SchemaChange with an empty shard targets the whole namespace
		// (non-sharded engines) and contributes no shard rows.
		if sc.Sharded() {
			protoSP := &ternv1.ShardPlan{Shard: sc.ShardName(), Namespace: ns, Placement: strings.TrimSpace(sc.Shard.Placement)}
			for _, t := range sc.TableChanges {
				protoSP.Changes = append(protoSP.Changes, protoTableChangeFromEngine(t, ns))
			}
			shards = append(shards, protoSP)
		}
	}
	// The generated-only marker says a namespace has no hand-written VSchema
	// change, which one shard cannot vouch for on another's behalf: when any
	// change reports VSchema work without the marker, the merged namespace
	// drops it and renders as it would without it.
	for ns := range vschemaWorkUnexplained {
		delete(protoByNS[ns].Metadata, engine.MetadataVSchemaGeneratedOnly)
	}

	return changes, protoLintViolations(result.LintViolations), shards
}

// protoLintViolations converts the engine's lint findings to the response's.
func protoLintViolations(findings []engine.LintViolation) []*ternv1.LintViolation {
	violations := make([]*ternv1.LintViolation, len(findings))
	for i, w := range findings {
		violations[i] = &ternv1.LintViolation{
			Table:      w.Table,
			Column:     w.Column,
			Linter:     w.Linter,
			Message:    w.Message,
			Severity:   w.Severity,
			Suggestion: w.Suggestion,
			Context:    w.Context,
			Namespace:  w.Namespace,
		}
	}
	return violations
}

// reportsVSchemaWorkWithoutGeneratedOnly reports whether an engine change
// annotates VSchema work, as a rendered diff or the changed flag, without also
// saying that work is entirely generated from the plan's DDL.
func reportsVSchemaWorkWithoutGeneratedOnly(sc engine.SchemaChange) bool {
	reportsWork := sc.Metadata[storage.PlanMetadataVSchemaDiff] != "" || sc.Metadata[storage.PlanMetadataVSchemaChanged] == "true"
	return reportsWork && sc.Metadata[engine.MetadataVSchemaGeneratedOnly] != "true"
}

// planWithEngine plans the schema files against this deployment's target.
// Naming shards restricts the plan to them on a sharded engine that can plan
// part of a target (see engine.PlanRequest.Shards); the result may still hold
// every shard, so a caller selects the ones it asked for.
func (c *LocalClient) planWithEngine(ctx context.Context, req *ternv1.PlanRequest, database string, schemaFiles schema.SchemaFiles, shards ...string) (*engine.PlanResult, error) {
	eng := c.getEngine()
	if eng == nil {
		return nil, fmt.Errorf("no engine configured for type: %s", c.config.Type)
	}
	if c.config.Type != storage.DatabaseTypeMySQL {
		var err error
		engineSchemaFiles := schemaFiles
		if c.remapsPostgresNamespaces() {
			engineSchemaFiles, err = c.physicalSchemaFiles(schemaFiles)
			if err != nil {
				return nil, fmt.Errorf("prepare PostgreSQL plan namespaces: %w", err)
			}
		}
		planReq := c.enginePlanRequest(req, database, engineSchemaFiles, c.credentials())
		planReq.Shards = shards
		// A PostgreSQL file that leaves out structure the target has can mean
		// "leave it alone" rather than "remove it", so the engine can look up
		// what SchemaBot last applied to tell a removed declaration from one
		// never made. The MySQL family plans everything a file leaves out as a
		// removal, so no other engine reads the history.
		if c.config.Type == storage.DatabaseTypePostgres {
			if history := c.newAppliedHistory(req.Environment); history != nil {
				planReq.AppliedSchemaFiles = history.LastApplied
				if req.GetReportUnmanagedNamespaces() {
					planReq.NamespacesManaged = history.managedNamespacesFunc(
						slices.Concat(req.GetIgnoredNamespaces(), req.GetIgnoreNamespaces()), req.GetUnselectedNamespaces(), req.GetSelectedNamespaces())
				}
			}
		}
		result, err := eng.Plan(ctx, planReq)
		if err != nil {
			if c.remapsPostgresNamespaces() {
				return nil, c.canonicalizePlanRefusal(err)
			}
			return nil, err
		}
		if c.remapsPostgresNamespaces() {
			if err := c.canonicalizePlanResult(result); err != nil {
				return nil, err
			}
		}
		return result, nil
	}
	hasDatabase, err := mysqlDSNHasDatabase(c.config.TargetDSN)
	if err != nil {
		return nil, err
	}
	if hasDatabase {
		// A database-scoped target DSN diffs the whole database as one unit:
		// the engine loads every live table while the desired state is only
		// the files the caller sent. A namespace withheld via
		// ignore_namespaces leaves its live tables with no declaring file, so
		// the declarative diff would plan them as drops — the inverse of
		// "ignore". No reliable live-table→namespace mapping exists on this
		// shape, so refuse rather than emit a plan that proposes dropping the
		// namespace the config says to leave alone.
		if len(req.GetIgnoredNamespaces()) > 0 {
			return nil, &engine.PlanRefusedError{Err: fmt.Errorf(
				"ignore_namespaces is not supported for MySQL targets whose DSN names a database: the whole database is diffed as one unit, so ignored namespaces %v would have their live tables planned as DROP TABLE. Use a namespace-free target DSN or remove ignore_namespaces",
				req.GetIgnoredNamespaces())}
		}
		// A namespace the target's entry does not select is withheld the same
		// way, so its live tables, still on this database until moved, would be
		// planned as drops too.
		if len(req.GetUnselectedNamespaces()) > 0 {
			return nil, &engine.PlanRefusedError{Err: fmt.Errorf(
				"a targets entry that selects namespaces is not supported for MySQL targets whose DSN names a database: the whole database is diffed as one unit, so unselected namespaces %v would have their live tables planned as DROP TABLE. Use a namespace-free target DSN or remove the entry's namespaces list",
				req.GetUnselectedNamespaces())}
		}
		return c.planNamespaceWithEngine(ctx, eng, req, database, schemaFiles, c.credentials())
	}
	if len(schemaFiles) == 0 {
		return nil, fmt.Errorf("schema files are required for namespace-free MySQL target DSN")
	}
	if len(schemaFiles) == 1 {
		for namespace := range schemaFiles {
			creds, err := c.credentialsForMySQLNamespace(namespace)
			if err != nil {
				return nil, err
			}
			return c.planNamespaceWithEngine(ctx, eng, req, namespace, schemaFiles, creds)
		}
	}
	return c.planMySQLNamespacesWithEngine(ctx, eng, req, schemaFiles)
}

func (c *LocalClient) planNamespaceWithEngine(ctx context.Context, eng engine.Engine, req *ternv1.PlanRequest, database string, schemaFiles schema.SchemaFiles, creds *engine.Credentials) (*engine.PlanResult, error) {
	return eng.Plan(ctx, c.enginePlanRequest(req, database, schemaFiles, creds))
}

// enginePlanRequest is the engine's request for a plan of schemaFiles on
// database.
func (c *LocalClient) enginePlanRequest(req *ternv1.PlanRequest, database string, schemaFiles schema.SchemaFiles, creds *engine.Credentials) *engine.PlanRequest {
	// The grouping the apply will run under decides which stored progress it
	// can continue, so a prediction made here has to use the caller's, not
	// this engine's default. A caller that leaves the field absent predates
	// the choice and cannot state one; predicting the joined batch for it errs
	// toward disclosing a discard rather than promising a resume the apply
	// will not perform.
	groupedExecution := true
	if req.GroupedExecution != nil {
		groupedExecution = req.GetGroupedExecution()
	}
	// The plan's execution-mode verdict has to be the one the apply will be
	// judged by, so a refused statement is resolved against the caller's
	// policy here exactly as the apply resolves it later.
	creds = credentialsWithStatedDirectExecution(creds, req.GetDirectExecution())
	return &engine.PlanRequest{
		Database:         database,
		DatabaseType:     c.config.Type,
		SchemaFiles:      schemaFiles,
		Repository:       req.Repository,
		PullRequest:      int(req.PullRequest),
		Credentials:      creds,
		GroupedExecution: groupedExecution,
		IgnoreTables:     req.GetIgnoreTables(),
		DropTables:       req.GetDropTables(),
		Target:           req.GetTarget(),
	}
}

// appliedHistory answers a plan's lookups of the schema files SchemaBot last
// applied, from the database's apply history in one environment. An apply
// can leave a namespace out (an ignored or unselected namespace), and a
// rollout member can apply a plan of its own, so each namespace is taken from
// the newest completed apply whose plan for this deployment addressed it: an
// apply that never touched a namespace cannot erase what an earlier one
// applied there.
//
// The history is read only when the engine asks, and only as far back as the
// namespace it asks about: completed applies are walked newest first, and
// every namespace an apply's plans addressed is remembered on the way, so a
// later lookup resumes where the walk stopped. A namespace no completed apply
// addressed costs the whole walk, which only a plan that may be removing a
// declaration pays for, and an unread namespace is never reported as never
// applied. One plan uses one appliedHistory.
type appliedHistory struct {
	client      *LocalClient
	environment string

	mu        sync.Mutex
	loaded    bool             // whether completed holds the applies, possibly none
	completed []*storage.Apply // the completed applies, newest first
	next      int              // the next apply in completed to read
	found     map[string]*schema.Namespace
}

// newAppliedHistory returns the history a PostgreSQL plan in environment
// reads, or nil when it has none to read. An empty environment matches
// nothing rather than every environment, so a plan that names none never
// reads another environment's history.
func (c *LocalClient) newAppliedHistory(environment string) *appliedHistory {
	if environment == "" {
		c.logger.Debug("plan names no environment; the engine plans without the schema files last applied",
			"database", c.config.Database, "database_type", c.config.Type)
		return nil
	}
	if c.storage == nil {
		c.logger.Debug("client has no storage; the engine plans without the schema files last applied",
			"database", c.config.Database, "database_type", c.config.Type, "environment", environment)
		return nil
	}
	return &appliedHistory{client: c, environment: environment, found: make(map[string]*schema.Namespace)}
}

// LastApplied is the plan's engine.AppliedSchemaFiles. namespace is the
// engine's, so a remapped target's physical name is read back to the name
// the stored plans carry.
func (h *appliedHistory) LastApplied(ctx context.Context, namespace string) (*schema.Namespace, error) {
	c := h.client
	stored := namespace
	if c.remapsPostgresNamespaces() {
		var err error
		if stored, err = c.canonicalNamespace(namespace); err != nil {
			return nil, fmt.Errorf("resolve the namespace %q the schema files last applied are stored under: %w", namespace, err)
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	files, _, err := h.lookup(ctx, stored)
	return files, err
}

// lookup returns the files of the newest completed apply that addressed the
// canonical namespace stored, and whether any did. The caller holds h.mu.
func (h *appliedHistory) lookup(ctx context.Context, stored string) (*schema.Namespace, bool, error) {
	c := h.client
	if files, ok := h.found[stored]; ok {
		return files, true, nil
	}
	if !h.loaded {
		applies, err := c.storage.Applies().GetByDatabase(ctx, c.config.Database, c.config.Type, h.environment)
		if err != nil {
			return nil, false, fmt.Errorf("load the applies of database %q in %s: %w", c.config.Database, h.environment, err)
		}
		h.completed = completedNewestFirst(applies)
		h.loaded = true
	}
	for h.next < len(h.completed) {
		apply := h.completed[h.next]
		if err := h.read(ctx, apply); err != nil {
			return nil, false, err
		}
		h.next++
		if files, ok := h.found[stored]; ok {
			return files, true, nil
		}
	}
	c.logger.Debug("no completed apply addressed the namespace; its files are read as written",
		"database", c.config.Database, "database_type", c.config.Type, "environment", h.environment,
		"namespace", stored, "applies_read", len(h.completed))
	return nil, false, nil
}

// managedNamespacesFunc is the plan's engine.NamespacesManaged. The ignored
// list is the plan's ignore_namespaces, resolved for the environment, and
// unselected and selected are the target entry's selection, all in the
// canonical names the schema files use. They are the whole policy the config
// states, not the namespaces the current files still hold, so a namespace
// whose directory is gone is withheld the same way it was while the directory
// existed.
func (h *appliedHistory) managedNamespacesFunc(ignored, unselected, selected []string) engine.NamespacesManaged {
	return func(ctx context.Context, namespaces []string) (engine.ManagedNamespaces, error) {
		managed, ignoredManaged, err := h.Managed(ctx, namespaces, ignored, unselected, selected)
		if err != nil {
			return engine.ManagedNamespaces{}, err
		}
		return engine.ManagedNamespaces{Managed: managed, Ignored: ignoredManaged}, nil
	}
}

// withheldFromTarget reports whether the target's entry leaves the canonical
// namespace to another target: it names the namespace as unselected, or selects
// namespaces and this is not among them.
func withheldFromTarget(namespace string, unselected, selected []string) bool {
	return slices.Contains(unselected, namespace) || (len(selected) > 0 && !slices.Contains(selected, namespace))
}

// Managed returns the namespaces, among those the engine names (physical names
// on its side), that SchemaBot managed on this route: a completed apply
// addressed one. A namespace the target does not select is never returned. A
// namespace ignore_namespaces withholds is never among managed; when a
// completed apply addressed it, it is returned in ignoredManaged instead, so
// the engine can report it when it still holds a table the notice would have
// named. Both lists use the engine's names. The applies are read by one walk that stops when
// every name is found.
func (h *appliedHistory) Managed(ctx context.Context, namespaces, ignored, unselected, selected []string) (managed, ignoredManaged []string, err error) {
	c := h.client
	stored := make(map[string]string, len(namespaces)) // canonical -> the engine's name
	for _, namespace := range namespaces {
		canonical := namespace
		if c.remapsPostgresNamespaces() {
			var ok bool
			if canonical, ok = c.canonicalNamespaceIfMapped(namespace); !ok {
				c.logger.Debug("namespace is not one this target maps; SchemaBot never managed it",
					"database", c.config.Database, "database_type", c.config.Type, "environment", h.environment, "namespace", namespace)
				continue
			}
		}
		if withheldFromTarget(canonical, unselected, selected) {
			c.logger.Debug("namespace is left to another target by the targets entry; no notice for it",
				"database", c.config.Database, "database_type", c.config.Type, "environment", h.environment, "namespace", canonical)
			continue
		}
		stored[canonical] = namespace
	}
	if len(stored) == 0 {
		return nil, nil, nil
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	for _, canonical := range slices.Sorted(maps.Keys(stored)) {
		_, applied, lookupErr := h.lookup(ctx, canonical)
		if lookupErr != nil {
			return nil, nil, lookupErr
		}
		if !applied {
			continue
		}
		if slices.Contains(ignored, canonical) {
			c.logger.Debug("namespace is ignored by ignore_namespaces; no notice for it",
				"database", c.config.Database, "database_type", c.config.Type, "environment", h.environment, "namespace", canonical)
			ignoredManaged = append(ignoredManaged, stored[canonical])
			continue
		}
		managed = append(managed, stored[canonical])
	}
	return managed, ignoredManaged, nil
}

// read remembers each namespace apply's plans on this deployment addressed
// that no newer apply did.
func (h *appliedHistory) read(ctx context.Context, apply *storage.Apply) error {
	c := h.client
	planIDs, err := c.appliedPlanIDs(ctx, apply)
	if err != nil {
		return err
	}
	for _, planID := range planIDs {
		plan, err := c.storage.Plans().GetByID(ctx, planID)
		if err != nil {
			return fmt.Errorf("load plan %d of completed apply %s on database %q: %w", planID, apply.ApplyIdentifier, c.config.Database, err)
		}
		if plan == nil {
			return fmt.Errorf("plan %d of completed apply %s on database %q is not in storage", planID, apply.ApplyIdentifier, c.config.Database)
		}
		for namespace, files := range plan.SchemaFiles {
			if _, seen := h.found[namespace]; !seen {
				h.found[namespace] = files
			}
		}
	}
	return nil
}

// appliedPlanIDs returns the plans a completed apply ran on this deployment:
// each of its operations on this deployment runs its own plan or the
// apply's (storage.PlanIDForOperation). An apply with operations, none of
// them on this deployment, was narrowed to other targets and ran nothing
// here. An apply with no operations ran its own plan.
func (c *LocalClient) appliedPlanIDs(ctx context.Context, apply *storage.Apply) ([]int64, error) {
	ops, err := c.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("load the operations of completed apply %s on database %q: %w", apply.ApplyIdentifier, c.config.Database, err)
	}
	if len(ops) == 0 {
		if apply.Deployment != "" && apply.Deployment != c.config.Database {
			c.logger.Debug("completed apply ran on another deployment; it adds no schema files last applied",
				append(apply.LogAttrs(), "operation_deployment", c.config.Database)...)
			return nil, nil
		}
		return []int64{apply.PlanID}, nil
	}
	var planIDs []int64
	for _, op := range ops {
		if op.Deployment != c.config.Database {
			continue
		}
		planID, err := storage.PlanIDForOperation(apply, op)
		if err != nil {
			return nil, fmt.Errorf("resolve the plan completed apply %s ran on deployment %q: %w", apply.ApplyIdentifier, c.config.Database, err)
		}
		if !slices.Contains(planIDs, planID) {
			planIDs = append(planIDs, planID)
		}
	}
	if len(planIDs) == 0 {
		c.logger.Debug("completed apply ran nothing on this deployment; it adds no schema files last applied",
			append(apply.LogAttrs(), "operation_deployment", c.config.Database)...)
	}
	return planIDs, nil
}

// completedNewestFirst returns the completed applies of applies, the most
// recently completed first.
func completedNewestFirst(applies []*storage.Apply) []*storage.Apply {
	var completed []*storage.Apply
	for _, apply := range applies {
		if state.IsState(apply.State, state.Apply.Completed) {
			completed = append(completed, apply)
		}
	}
	sort.SliceStable(completed, func(i, j int) bool {
		a, b := completed[i].CompletedAt, completed[j].CompletedAt
		switch {
		case a == nil || b == nil:
			return a != nil
		case !a.Equal(*b):
			return a.After(*b)
		default:
			return completed[i].ID > completed[j].ID
		}
	})
	return completed
}

func (c *LocalClient) planMySQLNamespacesWithEngine(ctx context.Context, eng engine.Engine, req *ternv1.PlanRequest, schemaFiles schema.SchemaFiles) (*engine.PlanResult, error) {
	namespaces := make([]string, 0, len(schemaFiles))
	for namespace := range schemaFiles {
		namespaces = append(namespaces, namespace)
	}
	sort.Strings(namespaces)

	// Copies are checked only when every namespace's plan checked its own.
	result := &engine.PlanResult{PlanID: engine.NewPlanID(), NoChanges: true, ExistingCopiesChecked: true}
	for i, namespace := range namespaces {
		creds, err := c.credentialsForMySQLNamespace(namespace)
		if err != nil {
			return nil, err
		}
		nsResult, err := c.planNamespaceWithEngine(ctx, eng, req, namespace, schema.SchemaFiles{namespace: schemaFiles[namespace]}, creds)
		if err != nil {
			return nil, fmt.Errorf("plan MySQL namespace %q: %w", namespace, err)
		}
		result.Changes = append(result.Changes, nsResult.Changes...)
		for _, v := range nsResult.LintViolations {
			v.Namespace = namespace
			result.LintViolations = append(result.LintViolations, v)
		}
		result.ExistingCopies = append(result.ExistingCopies, nsResult.ExistingCopies...)
		result.ExistingCopiesChecked = result.ExistingCopiesChecked && nsResult.ExistingCopiesChecked
		result.ExemptTables = append(result.ExemptTables, nsResult.ExemptTables...)
		// Every namespace is planned with the whole drop_tables list, so an
		// entry is unmatched only when no namespace's database has the table:
		// one that names a table in any of them plans a drop there.
		if i == 0 {
			result.UnmatchedDropTables = slices.Clone(nsResult.UnmatchedDropTables)
		} else {
			result.UnmatchedDropTables = slices.DeleteFunc(result.UnmatchedDropTables, func(entry string) bool {
				return !slices.Contains(nsResult.UnmatchedDropTables, entry)
			})
		}
		if !nsResult.NoChanges || len(nsResult.Changes) > 0 {
			result.NoChanges = false
		}
	}
	return result, nil
}

// dispatchTargetShard validates a shard-scoped dispatch's target shard set and
// returns the single, trimmed shard name. The per-shard fan-out emits exactly
// one shard per operation, so more than one shard — or an empty/whitespace
// shard (which would build tasks with an invalid scope the engine rejects or,
// worse, mis-scopes) — is a malformed dispatch and fails closed.
func dispatchTargetShard(targetShards []string) (string, error) {
	if len(targetShards) != 1 {
		return "", fmt.Errorf("a sharded dispatch must target exactly one shard, got %d (%v)", len(targetShards), targetShards)
	}
	shard := strings.TrimSpace(targetShards[0])
	if shard == "" {
		return "", fmt.Errorf("sharded dispatch has an empty target shard")
	}
	return shard, nil
}

// scopedDispatchDDLChanges converts a shard-scoped dispatch's DDL changes to
// storage table changes, failing closed on a missing or malformed set. A
// shard-scoped dispatch is already scoped by the control-plane operator (one
// table's change for one shard, the per-shard fan-out the control plane owns),
// so it must carry valid, non-empty changes; falling back to the whole stored
// plan would apply unrelated tables on the targeted shard. The proto change type
// round-trips to the DDL action the stored plan would carry (create/alter/drop).
func scopedDispatchDDLChanges(changes []*ternv1.TableChange) ([]storage.TableChange, error) {
	if len(changes) == 0 {
		return nil, fmt.Errorf("shard-scoped dispatch carried no ddl_changes")
	}
	out := make([]storage.TableChange, 0, len(changes))
	for i, ch := range changes {
		if ch == nil {
			return nil, fmt.Errorf("shard-scoped dispatch ddl_change %d is nil", i)
		}
		// Trim before validating and storing: these values build operation keys and
		// task rows, so preserved surrounding whitespace would yield surprising keys
		// and reconciliation/progress mismatches. A shard-scoped dispatch is the
		// per-(namespace, shard) fan-out the control plane owns, so the namespace is
		// authoritative scope and must be present.
		namespace := strings.TrimSpace(ch.Namespace)
		table := strings.TrimSpace(ch.TableName)
		ddl := strings.TrimSpace(ch.Ddl)
		if namespace == "" {
			return nil, fmt.Errorf("shard-scoped dispatch ddl_change %d has empty namespace", i)
		}
		if table == "" || ddl == "" {
			return nil, fmt.Errorf("shard-scoped dispatch ddl_change %d has empty table or DDL", i)
		}
		// A shard-scoped dispatch carries only the table DDL the plan-store shard
		// gate admits — create/alter/drop for one shard — so allow exactly those and
		// reject everything else. A VSchema update is keyspace-wide, never
		// shard-scoped — it is applied by the task-less group_finalizer path — and
		// any other change type would build a shard-tagged task the sharded path has
		// no semantics for. An explicit allow-list keeps this gate's meaning fixed
		// as the change-type vocabulary grows.
		switch ch.ChangeType {
		case ternv1.ChangeType_CHANGE_TYPE_CREATE, ternv1.ChangeType_CHANGE_TYPE_ALTER, ternv1.ChangeType_CHANGE_TYPE_DROP:
		default:
			return nil, fmt.Errorf("shard-scoped dispatch ddl_change %d (table %q) has unsupported change type %v", i, table, ch.ChangeType)
		}
		out = append(out, StorageTableChangeFromProto(ch, namespace, table, ddl, protoChangeTypeToDDLAction(ch.ChangeType)))
	}
	return out, nil
}

// vschemaOnlyDispatchNamespaces returns, deduplicated in dispatch order, the
// namespaces of a VSchema-only dispatch — one where every ddl_change carries
// CHANGE_TYPE_VSCHEMA — or nil when the dispatch carries any table DDL or no
// changes at all. This is the shape the control plane's task-less VSchema
// dispatch sends; a mixed set is a work dispatch and returns nil so the caller
// treats it as one.
func vschemaOnlyDispatchNamespaces(changes []*ternv1.TableChange) []string {
	if len(changes) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(changes))
	namespaces := make([]string, 0, len(changes))
	for _, ch := range changes {
		if ch == nil || ch.ChangeType != ternv1.ChangeType_CHANGE_TYPE_VSCHEMA {
			return nil
		}
		namespace := strings.TrimSpace(ch.Namespace)
		if namespace == "" {
			return nil
		}
		if _, ok := seen[namespace]; ok {
			continue
		}
		seen[namespace] = struct{}{}
		namespaces = append(namespaces, namespace)
	}
	return namespaces
}

// finalizerDispatchScope validates a group_finalizer dispatch's namespace set
// against the stored plan and resolves the operation scope the finalizer is
// created with. A single-namespace dispatch (a sharded plan's per-namespace
// finalizer) is namespace-scoped; a multi-namespace dispatch (a VSchema-only
// plan) is deployment-scoped (empty namespace) and applies every dispatched
// namespace's VSchema in one engine apply — the engine treats the deployment
// as the unit of change, so splitting the namespaces across operations would
// have each drive validating keyspaces whose VSchema it never applied. Every
// dispatched namespace must hold a VSchema artifact in the stored plan —
// otherwise the drive would have nothing to apply and the operation would fail
// only after it was created.
//
// A single-namespace dispatch is shape-ambiguous on its own: a sharded plan's
// per-namespace finalizer and a deployment-scoped finalizer over a plan whose
// only VSchema change is one namespace arrive identically. The dispatch's
// generation manifest names the dispatcher's actual operation keys, so when
// one is present it resolves the shape; without one the dispatch keeps the
// namespace-scoped reading. A dispatch for a rollout member target reads the
// manifest's keys behind that target, since every key of its deployment leads
// with the target it belongs to.
func finalizerDispatchScope(plan *storage.Plan, namespaces []string, generationManifest []string, memberTarget string) (string, error) {
	if len(namespaces) == 0 {
		return "", fmt.Errorf("group_finalizer dispatch names no namespaces")
	}
	for _, namespace := range namespaces {
		if _, err := finalizerVSchemaChanges(plan, namespace); err != nil {
			return "", fmt.Errorf("group_finalizer dispatch for namespace %q: %w", namespace, err)
		}
	}
	if len(namespaces) == 1 && !manifestNamesDeploymentScopedFinalizer(generationManifest, namespaces[0], memberTarget) {
		return namespaces[0], nil
	}
	// A deployment-scoped finalizer's drive finalizes every namespace in the
	// stored plan that needs it, so a deployment-scoped dispatch must cover
	// exactly that set — a partial dispatch would silently finalize namespaces
	// the dispatcher never named.
	planNamespaces := plan.FinalizerNamespaces()
	dispatched := append([]string(nil), namespaces...)
	sort.Strings(dispatched)
	if !slices.Equal(dispatched, planNamespaces) {
		return "", fmt.Errorf("group_finalizer dispatch names namespaces %v but plan %s finalizes %v. A deployment-scoped dispatch must cover the plan's full finalizer set",
			namespaces, plan.PlanIdentifier, planNamespaces)
	}
	return "", nil
}

// manifestNamesDeploymentScopedFinalizer reports whether a single-namespace
// finalizer dispatch resolves to the deployment-scoped shape: its generation
// manifest names the deployment-scoped finalizer key and not the namespace's
// own finalizer key. The manifest is the dispatcher's declared operation-key
// set, so the operation created here must carry a key from that set — the
// manifest is the completion authority for the apply, and a key outside it is
// refused at creation. An empty manifest (a dispatch without generation
// tracking) resolves nothing and keeps the namespace-scoped reading. A member
// target's finalizer keys lead with the target (storage.TargetOperationKey), so
// both keys are looked up behind it.
func manifestNamesDeploymentScopedFinalizer(generationManifest []string, namespace, memberTarget string) bool {
	if len(generationManifest) == 0 {
		return false
	}
	namespaceKey := namespace + finalizerOperationKeySuffix
	deploymentKey := finalizerDeploymentScopedKey
	if memberTarget != "" {
		namespaceKey = storage.TargetOperationKey(memberTarget, namespaceKey)
		deploymentKey = storage.TargetOperationKey(memberTarget, deploymentKey)
	}
	if slices.Contains(generationManifest, namespaceKey) {
		return false
	}
	return slices.Contains(generationManifest, deploymentKey)
}

// shardScopedDispatchOperationKey builds the operation key for a shard-scoped
// dispatch's single operation. The control plane's per-shard fan-out dispatches
// one (namespace, shard, table)'s changes per operation, so every change in the
// dispatch must agree on namespace and table; a mixed set is a malformed
// dispatch and fails closed rather than stamping a key that matches only some
// of the dispatch's tasks. Components must not contain the key's "/" delimiter:
// readers split the key back into exactly three parts, so a delimiter inside a
// component would produce a key they no longer recognize as shard-scoped work.
func shardScopedDispatchOperationKey(changes []storage.TableChange, shard string) (string, error) {
	if len(changes) == 0 {
		return "", fmt.Errorf("shard-scoped dispatch has no ddl changes to key its operation from")
	}
	namespace, table := changes[0].Namespace, changes[0].Table
	for _, ch := range changes[1:] {
		if ch.Namespace != namespace || ch.Table != table {
			return "", fmt.Errorf("shard-scoped dispatch mixes tables %s.%s and %s.%s. A dispatch must carry one table's changes for one shard",
				namespace, table, ch.Namespace, ch.Table)
		}
	}
	for _, component := range []struct{ name, value string }{
		{"namespace", namespace},
		{"shard", shard},
		{"table", table},
	} {
		if strings.Contains(component.value, "/") {
			return "", fmt.Errorf("shard-scoped dispatch %s %q contains the shard operation key delimiter, so SchemaBot will not stamp a key readers would misparse",
				component.name, component.value)
		}
	}
	return storage.ShardOperationKey(namespace, shard, table), nil
}

// planForApplyRequest resolves the plan for an apply. It prefers a plan row in
// this deployment's own storage (the single-deployment path, and the primary
// deployment of a multi-deployment apply). When no local plan exists, a
// non-primary deployment's Tern never planned locally — the plan was created on
// the primary deployment's Tern — but the dispatch request carries the
// authoritative DDL changes and schema files, so the plan is materialized from
// them. A request with neither (a stale apply, or a local-mode apply for a plan
// that does not exist here) has nothing to materialize and resolves to no plan.
//
// replanned reports whether this call verified the dispatch against this
// deployment's live schema, which it does exactly when it materializes the
// plan. A stored row is returned as it is, unchecked against the dispatch.
func (c *LocalClient) planForApplyRequest(ctx context.Context, req *ternv1.ApplyRequest) (plan *storage.Plan, replanned bool, err error) {
	plan, err = c.storage.Plans().Get(ctx, req.PlanId)
	if err != nil {
		return nil, false, fmt.Errorf("get plan %s: %w", req.PlanId, err)
	}
	if plan != nil {
		return plan, false, nil
	}
	if !applyRequestCarriesPlanPayload(req) {
		return nil, false, nil
	}
	// A table step's ddl_changes name one table of its target's plan, so a plan
	// built from them would hold that table alone and the target's later steps
	// would have nothing to run against. A member other than the primary is
	// planned without this deployment storing its plan, so its first step to
	// arrive builds the plan from the whole plan the dispatch carries beside
	// the step: verified against this target's live schema like any other
	// materialized plan, and stored under the member's plan ID, where every
	// later step finds it. The step's table is then run from that stored plan.
	if step, ok := req.GetOptions()[dispatchRolloutStepOption]; ok {
		if len(req.GetPlanDdlChanges()) == 0 {
			// Every control plane that dispatches table steps stamps the whole
			// plan on each attempt, so only one older than that sends a step
			// without it. The refusal stays retryable: once the control plane
			// is upgraded, its next attempt carries the plan and the step runs,
			// whichever plane was upgraded first.
			return nil, false, fmt.Errorf("dispatch for rollout step %s has no plan %s stored on this deployment and carries no plan to build it from, so SchemaBot will not build the plan from one step's table", step, req.PlanId)
		}
		c.logger.Info("Apply: building a rollout member's plan from its table step's dispatch",
			"plan_id", req.PlanId,
			"database", c.config.Database,
			"target", req.Target,
			"rollout_step", step,
			"plan_change_count", len(req.GetPlanDdlChanges()),
		)
		whole := proto.Clone(req).(*ternv1.ApplyRequest)
		whole.DdlChanges = req.GetPlanDdlChanges()
		plan, err = c.materializeApplyRequestPlan(ctx, whole)
		return plan, err == nil, err
	}
	plan, err = c.materializeApplyRequestPlan(ctx, req)
	return plan, err == nil, err
}

// materializeApplyRequestPlan persists a local plan row from a dispatch
// request's authoritative DDL changes and schema files so a non-primary
// deployment applies exactly what the primary deployment planned.
func (c *LocalClient) materializeApplyRequestPlan(ctx context.Context, req *ternv1.ApplyRequest) (*storage.Plan, error) {
	schemaFiles, err := c.normalizeSchemaFiles(protoToSchemaFiles(req.SchemaFiles))
	if err != nil {
		return nil, fmt.Errorf("materialize plan %s: normalize schema files: %w", req.PlanId, err)
	}
	namespaces, err := c.namespacesFromApplyRequest(req.DdlChanges, schemaFiles)
	if err != nil {
		return nil, fmt.Errorf("materialize plan %s: %w", req.PlanId, err)
	}
	if len(namespaces) == 0 {
		return nil, fmt.Errorf("materialize plan %s: apply request carried no DDL changes or schema files", req.PlanId)
	}

	// A non-primary deployment never planned locally, so materializing the
	// primary's reviewed DDL could silently replay it against a deployment whose
	// schema has drifted. Recompute this deployment's own diff against its live
	// schema and refuse unless it exactly matches the dispatched (reviewed) DDL,
	// keeping unreviewed DDL from being applied. The comparison is shard-aware: a
	// shard-scoped dispatch is checked against the re-plan restricted to its shard.
	//
	// The same re-plan supplies the changes as this target will run them: the
	// statement its own engine emitted (qualified with this target's physical
	// schema where the engine qualifies at all) and its execution-mode
	// verdict. The dispatch is built from task rows, which carry the primary's
	// text and no verdict, and both are properties of this target (its schema
	// names, its table sizes, its grants) rather than of the reviewed text —
	// so without stamping them here the materialized plan would name the
	// primary's schema and pass the blocked-step admission gate no matter what
	// this engine decided. The stamping is not conditioned on the engine: every
	// deployment stores the text its own engine emitted, so the stored bytes
	// differ from the reviewed text wherever the two engines spell the same
	// change differently (quoting, whitespace, qualification), and every
	// operator surface that reads a deployment's plan or task rows shows that
	// deployment's rendering.
	replanned, err := c.verifyMaterializedPlanMatchesLiveSchema(ctx, req, schemaFiles)
	if err != nil {
		return nil, fmt.Errorf("materialize plan %s: %w", req.PlanId, err)
	}
	if err := c.stampReplannedChanges(namespaces, replanned); err != nil {
		return nil, fmt.Errorf("materialize plan %s: re-planned changes: %w", req.PlanId, err)
	}

	target := req.Target
	if target == "" {
		target = c.config.Database
	}
	plan := &storage.Plan{
		PlanIdentifier: req.PlanId,
		Database:       c.config.Database,
		DatabaseType:   c.config.Type,
		Deployment:     c.config.Database,
		Target:         target,
		Environment:    req.Environment,
		SchemaFiles:    schemaFiles,
		Namespaces:     namespaces,
		CreatedAt:      time.Now(),
	}
	// The dispatch's record of the ignore_tables the plan was reviewed under has
	// to survive on this deployment's own row. The drift check above was handed
	// it directly, but a later rollback or resume here reads it back off the
	// stored plan, and a plan that forgot its exclusions re-plans the withheld
	// tables as drops.
	plan.RecordIgnoreTables(req.GetIgnoreTables())
	// The drop_tables record survives the same way, so a later re-plan here
	// proposes the drops the plan was reviewed with.
	plan.RecordDropTables(req.GetDropTables())
	c.logger.Info("Apply: materializing plan from dispatch request",
		"plan_id", req.PlanId,
		"database", c.config.Database,
		"namespace_count", len(namespaces),
	)

	planID, err := c.storage.Plans().Create(ctx, plan)
	if err != nil {
		// A concurrent drive of the same operation may have materialized the
		// plan first; reload and use the existing row rather than failing.
		existing, getErr := c.storage.Plans().Get(ctx, req.PlanId)
		if getErr == nil && existing != nil {
			return existing, nil
		}
		return nil, fmt.Errorf("create materialized plan %s: %w", req.PlanId, err)
	}
	plan.ID = planID
	return plan, nil
}

// namespacesFromEngineChanges builds per-namespace plan data from the engine's
// plan changes. For Vitess, each namespace is a keyspace; for Spirit, there is
// one namespace.
func (c *LocalClient) namespacesFromEngineChanges(changes []engine.SchemaChange, schemaFiles schema.SchemaFiles) (map[string]*storage.NamespacePlanData, []storage.ShardPlan) {
	namespaces := make(map[string]*storage.NamespacePlanData)
	seenTable := make(map[string]map[string]bool)
	vschemaWorkUnexplained := make(map[string]bool)
	var allShardPlans []storage.ShardPlan
	sizeAgg := c.aggregateShardTableSizes(changes)
	for _, sc := range changes {
		ns := c.planNamespace(sc.Namespace)
		if reportsVSchemaWorkWithoutGeneratedOnly(sc) {
			vschemaWorkUnexplained[ns] = true
		}
		nsData := namespaces[ns]
		if nsData == nil {
			nsData = &storage.NamespacePlanData{}
			namespaces[ns] = nsData
			seenTable[ns] = make(map[string]bool)
		}
		// The stored plan keeps namespace-level tables: a sharded change's
		// tables repeat across the keyspace's shards and are listed once, while
		// a non-sharded change is an ordered statement sequence stored intact,
		// every statement in plan order (see engine.SchemaChange.Sharded).
		for _, tc := range sc.TableChanges {
			if sc.Sharded() {
				if seenTable[ns][tc.Table] {
					continue
				}
				seenTable[ns][tc.Table] = true
			}
			stc := storageTableChangeFromEngine(tc, "")
			if a := sizeAgg[ns][tc.Table]; a != nil {
				stc.ShardCount, stc.EstimatedRows, stc.LargestShardRows, stc.EstimatedBytes = a.sizes()
			}
			nsData.Tables = append(nsData.Tables, stc)
		}
		// Record each changing shard's own changes so apply-create can rebuild
		// per-shard operation groups with per-shard DDL (a keyspace whose shards
		// diverge is persisted per shard, not collapsed; a shard is changing iff
		// it has changes). A SchemaChange with an empty shard targets the whole
		// namespace (non-sharded engines) and contributes no shard rows.
		if sc.Sharded() {
			sp := storage.ShardPlan{Shard: sc.ShardName(), Namespace: ns, Placement: strings.TrimSpace(sc.Shard.Placement)}
			for _, tc := range sc.TableChanges {
				sp.Changes = append(sp.Changes, storageTableChangeFromEngine(tc, ns))
			}
			nsData.Shards = append(nsData.Shards, sp)
			allShardPlans = append(allShardPlans, sp)
		}
		if len(sc.OriginalFiles) > 0 {
			nsData.OriginalFiles = sc.OriginalFiles
		}
		if sc.OriginalFilesCaptured {
			nsData.OriginalFilesCaptured = true
			if nsData.OriginalFiles == nil {
				nsData.OriginalFiles = map[string]string{}
			}
		}
		if len(sc.RollbackBlockers) > 0 && nsData.RollbackBlockers == nil {
			nsData.RollbackBlockers = storageRollbackBlockers(sc.RollbackBlockers)
		}
		// A sharded keyspace's SchemaChanges share one nsData, so merge the
		// gate-facing VSchema metadata key by key: a sibling shard's change
		// carrying less of it (or none) must not clear a deletion or mutation
		// record another shard already persisted.
		for key, value := range storage.VSchemaPlanMetadata(sc.Metadata) {
			if nsData.Metadata == nil {
				nsData.Metadata = map[string]string{}
			}
			if _, ok := nsData.Metadata[key]; !ok {
				nsData.Metadata[key] = value
			}
		}
		if sc.NeedsFinalizer() {
			nsData.Finalize = true
		}
		if sc.Metadata[storage.PlanMetadataVSchemaChanged] == "true" {
			if nsFiles, ok := schemaFiles[ns]; ok && nsFiles != nil {
				if vs, ok := nsFiles.Files[storage.VSchemaArtifactName]; ok && vs != "" {
					if nsData.Artifacts == nil {
						nsData.Artifacts = map[string]string{}
					}
					nsData.Artifacts[storage.VSchemaArtifactName] = vs
				}
			}
		}
	}
	// As in the plan response (see planResultToProtoChanges), one shard's
	// generated-only marker does not speak for a sibling that reports VSchema
	// work without it.
	for ns := range vschemaWorkUnexplained {
		delete(namespaces[ns].Metadata, storage.PlanMetadataVSchemaGeneratedOnly)
	}
	return namespaces, allShardPlans
}

// namespacesFromApplyRequest rebuilds per-namespace plan data from a dispatch
// request so a deployment that did not plan locally applies exactly what the
// primary deployment planned. Table changes are grouped by namespace (resolved
// through planNamespace so the empty and MySQL "default" namespaces map to the
// database, consistent with plan-time), and each operation is recovered from the
// authoritative DDL. A vschema change is not a table change — it is applied from
// the namespace's vschema.json artifact — so the artifact is attached only to
// namespaces whose request carries an explicit vschema change, mirroring
// plan-time behavior (the artifact is stored only when the plan detected a
// change). Attaching it unconditionally would create spurious vschema_update
// tasks on DDL-only plans, since Vitess always ships a vschema.json schema file.
//
// A finalizer the engine asked for travels on the same change type, marked
// needs_finalizer; see dispatchChangeFinalizesOnly for how the two are told
// apart.
func (c *LocalClient) namespacesFromApplyRequest(changes []*ternv1.TableChange, schemaFiles schema.SchemaFiles) (map[string]*storage.NamespacePlanData, error) {
	parser, err := c.statementParser()
	if err != nil {
		return nil, err
	}
	namespaces := map[string]*storage.NamespacePlanData{}
	vschemaChangedNamespaces := map[string]bool{}
	ensure := func(ns string) *storage.NamespacePlanData {
		ns = c.planNamespace(ns)
		if namespaces[ns] == nil {
			namespaces[ns] = &storage.NamespacePlanData{}
		}
		return namespaces[ns]
	}

	for _, ch := range changes {
		if ch == nil {
			continue
		}
		if ch.ChangeType == ternv1.ChangeType_CHANGE_TYPE_VSCHEMA {
			nsData := ensure(ch.Namespace)
			if ch.Metadata[engine.MetadataNeedsFinalizer] == "true" {
				nsData.Finalize = true
			}
			if dispatchChangeFinalizesOnly(ch) {
				continue
			}
			vschemaChangedNamespaces[c.planNamespace(ch.Namespace)] = true
			// The dispatch carries the namespace's persisted VSchema
			// change-metadata on its VSchema change; merge it key by key
			// (first write wins) so the materialized plan runs the same
			// apply-time safety gates as a locally stored one.
			for key, value := range storage.VSchemaPlanMetadata(ch.Metadata) {
				if nsData.Metadata == nil {
					nsData.Metadata = map[string]string{}
				}
				if _, ok := nsData.Metadata[key]; !ok {
					nsData.Metadata[key] = value
				}
			}
			continue
		}
		op, err := materializedTableChangeOperation(parser, ch)
		if err != nil {
			return nil, err
		}
		nsData := ensure(ch.Namespace)
		nsData.Tables = append(nsData.Tables, StorageTableChangeFromProto(ch, ch.Namespace, ch.TableName, ch.Ddl, op))
	}

	for ns := range vschemaChangedNamespaces {
		nsFiles := schemaFiles[ns]
		vs := ""
		if nsFiles != nil {
			vs = nsFiles.Files[storage.VSchemaArtifactName]
		}
		if vs == "" {
			return nil, fmt.Errorf("apply request indicates a vschema change for namespace %q but carries no %s artifact", ns, storage.VSchemaArtifactName)
		}
		nsData := namespaces[ns]
		if nsData.Artifacts == nil {
			nsData.Artifacts = map[string]string{}
		}
		nsData.Artifacts[storage.VSchemaArtifactName] = vs
	}

	return namespaces, nil
}

// dispatchChangeFinalizesOnly reports whether a dispatched VSchema-typed change
// asks only for the namespace's finalizer, with no VSchema document to apply:
// it is marked needs_finalizer and carries no sign of a VSchema change. Every
// other VSchema-typed change is a VSchema change, including one carrying no
// metadata at all, which is how a dispatch built before the finalizer marker
// existed says it — so that dispatch still fails closed when its vschema.json
// is missing.
func dispatchChangeFinalizesOnly(ch *ternv1.TableChange) bool {
	return ch.Metadata[engine.MetadataNeedsFinalizer] == "true" && !dispatchChangeSignalsVSchema(ch)
}

// dispatchChangeSignalsVSchema reports whether a dispatched change's metadata
// says anything about a VSchema change: the vschema_changed flag, or a recorded
// diff, deletion, or mutation. Any one of them makes the change VSchema work,
// so a change that pairs one with needs_finalizer still needs its artifact.
func dispatchChangeSignalsVSchema(ch *ternv1.TableChange) bool {
	if ch.Metadata[storage.PlanMetadataVSchemaChanged] == "true" {
		return true
	}
	for _, key := range []string{storage.PlanMetadataVSchemaDiff, storage.PlanMetadataVSchemaDeletions, storage.PlanMetadataVSchemaMutations} {
		if ch.Metadata[key] != "" {
			return true
		}
	}
	return false
}

// materializedTableChangeOperation recovers the storage operation for a
// materialized table change. The proto change type is authoritative when it maps
// to a known DDL action; otherwise the operation is classified from the request's
// authoritative DDL with the target dialect's parser. A single statement is
// classified directly; otherwise only a valid greenfield create set is
// admitted, and its operation comes from the first statement. DDL that classifies
// outside the shared DDL vocabulary, or as DML, is rejected — never mapped to
// an "unknown" action that would resume as a no-op. Classification, create-set
// shape, and non-DDL rejection remain distinct because they call for different
// remedies.
func materializedTableChangeOperation(parser ddl.StatementParser, ch *ternv1.TableChange) (string, error) {
	if op := protoChangeTypeToDDLAction(ch.ChangeType); op != "unknown" {
		return op, nil
	}
	if strings.TrimSpace(ch.Ddl) == "" {
		return "", fmt.Errorf("table change for %q has an unrecognized change type and no DDL to classify", ch.TableName)
	}
	statementType, _, classifyErr := parser.Classify(ch.Ddl)
	if classifyErr != nil {
		createSet, err := ddl.ParseCreateSet(parser, ch.Ddl)
		if err != nil {
			// A set of new objects is stored under its first table, so its
			// operation is that table's create.
			if _, setErr := ddl.ParseNewObjectSet(parser, ch.Ddl); setErr != nil {
				return "", fmt.Errorf("parse DDL for table %q as a create set: %w, and as a set of new objects: %w", ch.TableName, err, setErr)
			}
			return ddl.StatementTypeToOp(ddl.StatementCreateTable), nil
		}
		statementType = createSet.Type
	}
	if statementType == ddl.StatementUnknown {
		return "", fmt.Errorf("DDL for table %q classified outside the shared DDL vocabulary, so no operation can be recovered from it", ch.TableName)
	}
	if !statementType.IsDDL() {
		return "", fmt.Errorf("DDL for table %q is not a DDL statement, got %s", ch.TableName, statementType)
	}
	return ddl.StatementTypeToOp(statementType), nil
}

func rejectUnsafeDDLChangesWithoutOptIn(planIdentifier string, changes []storage.TableChange, applyOpts storage.ApplyOptions) error {
	if applyOpts.AllowUnsafe {
		return nil
	}
	for _, change := range changes {
		if change.RequiresUnsafeOptIn() {
			return fmt.Errorf("stored plan %s contains unsafe change for table %q: %s. Retry with allow_unsafe=true", planIdentifier, change.Table, change.UnsafeOptInReason())
		}
	}
	return nil
}

// rejectUnsafeVSchemaChangesWithoutOptIn is the VSchema counterpart of
// rejectUnsafeDDLChangesWithoutOptIn: it re-checks the stored plan's recorded
// VSchema deletions and mutations at apply admission, so a dispatched
// VSchema-only operation — whose scope carries no table DDL for the DDL gate
// to inspect — still requires the same explicit opt-in the queueing gate
// enforced. The gate reads the whole plan rather than the dispatch scope: the
// VSchema change is namespace-level, and admission must never accept work the
// plan discloses as unsafe.
func rejectUnsafeVSchemaChangesWithoutOptIn(plan *storage.Plan, applyOpts storage.ApplyOptions) error {
	if applyOpts.AllowUnsafe {
		return nil
	}
	changes := plan.UnsafeVSchemaChanges()
	if len(changes) == 0 {
		return nil
	}
	change := changes[0]
	return fmt.Errorf("stored plan %s contains an unsafe VSchema change in namespace %q: %s. Retry with allow_unsafe=true", plan.PlanIdentifier, change.Namespace, change.Reason)
}

// existingIdempotentApply returns the apply previously created for
// req.IdempotencyKey, or nil when the key is empty or unseen. The match is
// returned regardless of the existing apply's state: the key encodes the
// dispatch generation, so "same key" means "same generation". A whole-apply
// retry rotates the key via apply.Attempt; an operation-scoped dispatch keeps
// its deployment's key across retries, since a deployment has one apply.
// A stored apply whose environment, database, or type disagrees with the request
// signals an accidental key reuse or a control-plane bug, which is surfaced as
// an error rather than silently aliased.
func (c *LocalClient) existingIdempotentApply(ctx context.Context, req *ternv1.ApplyRequest) (*storage.Apply, error) {
	if req.IdempotencyKey == "" {
		return nil, nil
	}
	existing, err := c.storage.Applies().GetByIdempotencyKey(ctx, req.IdempotencyKey)
	if err != nil {
		return nil, fmt.Errorf("look up apply by idempotency key %q: %w", req.IdempotencyKey, err)
	}
	if existing == nil {
		return nil, nil
	}
	if existing.Environment != req.Environment || existing.Database != req.Database || existing.DatabaseType != req.Type {
		metrics.RecordRemoteApplyDedup(ctx, req.Database, req.Environment, "key_collision_refused")
		return nil, fmt.Errorf(
			"idempotency key %q already maps to apply %s (env=%s database=%s type=%s), so SchemaBot will not alias the request (env=%s database=%s type=%s)",
			req.IdempotencyKey, existing.ApplyIdentifier,
			existing.Environment, existing.Database, existing.DatabaseType,
			req.Environment, req.Database, req.Type,
		)
	}
	return existing, nil
}

// dispatchMemberTargetOption is the dispatch option naming the rollout member
// target of a deployment that addresses several targets. The control plane
// sets it only for such a deployment, whose stored operation keys the planner
// qualified with the target, so the data plane qualifies the key it derives
// the same way. The targets share the deployment's idempotency key and so its
// one remote apply, as shards do, and the target-qualified key is what lets
// each target attach its own operation rather than replay a sibling's. It is
// absent for every other dispatch.
const dispatchMemberTargetOption = "member_target"

// dispatchRolloutStepOption is the dispatch option naming the table step a
// member dispatch runs, in a rollout run table by table. Each of a target's
// steps is its own operation, so the data plane runs only the step's tables and
// keys the operation by its step behind the target, the key the planner stored.
// It is set only alongside dispatchMemberTargetOption.
//
// A data plane that does not read it derives the whole-target key instead,
// which the dispatch's generation manifest does not name, so the dispatch is
// refused before anything runs rather than run every table of the target.
const dispatchRolloutStepOption = "rollout_step"

// dispatchScope is the execution shape derived from a dispatch request: the
// DDL changes this dispatch drives, the single target shard of a shard-scoped
// dispatch, whether the dispatch is a task-less VSchema finalizer, the rollout
// member target its operation key is qualified with, and the table step it runs.
type dispatchScope struct {
	ddlChanges         []storage.TableChange
	shard              string
	finalizer          bool
	finalizerNamespace string
	memberTarget       string
	rolloutStep        int
}

// deriveDispatchScope determines a dispatch request's scope. A sharded
// engine's work is dispatched one apply_operation per shard, so a request that
// carries target shards is scoped to that single shard: it drives the
// operation's own DDL changes (req.DdlChanges) and tags its tasks with the
// shard, so the engine receives exactly one target shard. More than one target
// shard is a malformed dispatch (the per-shard fan-out emits one shard per
// operation) and fails closed.
//
// A dispatch with no target shards whose changes are all VSchema-typed is a
// VSchema apply: it targets VSchema documents and deliberately carries no
// shard (the VSchema is namespace-level). Whether the stored plan also
// carries table DDL (a group_finalizer alongside sibling shard work) or is
// VSchema-only (the plan's entire change), falling back to the plan's flat
// DDL here would be wrong: sibling table DDL would resurrect as shard-less
// work tasks a sharded engine rejects, and a VSchema-only plan would yield
// a work operation with no tasks — a shape with nothing to drive. The scope
// is the task-less group_finalizer instead — the dispatch's one namespace, or
// the whole deployment when the dispatch names every VSchema-changed
// namespace of a VSchema-only plan — so the drive applies the VSchema
// change(s) from the plan.
//
// Every other no-target-shard dispatch (a whole-deployment or non-sharded
// apply) uses the stored plan unchanged.
func deriveDispatchScope(plan *storage.Plan, req *ternv1.ApplyRequest) (dispatchScope, error) {
	memberTarget, err := dispatchMemberTarget(req)
	if err != nil {
		return dispatchScope{}, err
	}
	// A member dispatch runs only a plan produced for its own target. Both
	// planes resolve the dispatch's plan by the operation it drives, and the
	// data-plane router routes the dispatch to the database of the plan's
	// target, so a plan naming another target means the named target and the
	// database the DDL would run on disagree. The operation would then be
	// stored and echoed under one target's key while its DDL ran on another's,
	// so the dispatch is refused.
	if memberTarget != "" && plan.Target != memberTarget {
		return dispatchScope{}, fmt.Errorf("dispatch for rollout member target %q runs plan %s, which was produced for target %q, so SchemaBot will not run one target's plan on another target's database", memberTarget, plan.PlanIdentifier, plan.Target)
	}
	scope := dispatchScope{ddlChanges: plan.FlatDDLChanges(), memberTarget: memberTarget}
	rolloutStep, err := dispatchRolloutStep(req, memberTarget)
	if err != nil {
		return dispatchScope{}, err
	}
	if rolloutStep > 0 {
		changes, err := rolloutStepDDLChanges(plan, req.DdlChanges)
		if err != nil {
			return dispatchScope{}, fmt.Errorf("dispatch for step %d of rollout member target %q: %w", rolloutStep, memberTarget, err)
		}
		scope.rolloutStep = rolloutStep
		scope.ddlChanges = changes
		return scope, nil
	}
	if len(req.TargetShards) > 0 {
		shard, err := dispatchTargetShard(req.TargetShards)
		if err != nil {
			return dispatchScope{}, err
		}
		scoped, err := scopedDispatchDDLChanges(req.DdlChanges)
		if err != nil {
			return dispatchScope{}, err
		}
		scope.shard = shard
		scope.ddlChanges = scoped
		return scope, nil
	}
	if namespaces := vschemaOnlyDispatchNamespaces(req.DdlChanges); len(namespaces) > 0 {
		namespace, err := finalizerDispatchScope(plan, namespaces, req.GenerationOperationKeys, memberTarget)
		if err != nil {
			return dispatchScope{}, err
		}
		scope.finalizer = true
		scope.finalizerNamespace = namespace
		scope.ddlChanges = nil
	}
	return scope, nil
}

// dispatchMemberTarget reads the rollout member target a dispatch names. The
// target leads the operation key, so a target containing the key delimiter is
// refused rather than stamped into a key no reader could split back.
func dispatchMemberTarget(req *ternv1.ApplyRequest) (string, error) {
	target := req.GetOptions()[dispatchMemberTargetOption]
	if strings.Contains(target, storage.OperationKeyDelimiter) {
		return "", fmt.Errorf("dispatch member target %q contains the operation key delimiter %q, so SchemaBot will not stamp a key readers would misparse", target, storage.OperationKeyDelimiter)
	}
	return target, nil
}

// dispatchRolloutStep reads the table step a dispatch names, or 0 when it names
// none. A step belongs to one target's rows, so a dispatch naming a step without
// a member target, or a step that is not a positive number, is refused rather
// than run as some other shape. A step runs on a whole target, while a sharded
// target's work is dispatched one shard at a time, so a dispatch naming both a
// step and target shards is malformed and refused.
func dispatchRolloutStep(req *ternv1.ApplyRequest, memberTarget string) (int, error) {
	raw, ok := req.GetOptions()[dispatchRolloutStepOption]
	if !ok {
		return 0, nil
	}
	step, err := strconv.Atoi(raw)
	if err != nil || step < 1 {
		return 0, fmt.Errorf("dispatch rollout step %q is not a positive number, so SchemaBot will not run a dispatch whose table step cannot be read", raw)
	}
	if memberTarget == "" {
		return 0, fmt.Errorf("dispatch names rollout step %d but no member target. A table step is one target's work, so SchemaBot will not run it as the whole deployment's", step)
	}
	if len(req.TargetShards) > 0 {
		return 0, fmt.Errorf("dispatch names rollout step %d and target shards %v. A table step runs on a whole target, so SchemaBot will not run a dispatch that names both", step, req.TargetShards)
	}
	return step, nil
}

// rolloutStepDDLChanges narrows the plan's changes to the tables a table step's
// dispatch names. The plan is this target's own, so its statements are the ones
// this target runs; the dispatch says only which of its tables the step covers.
// A dispatched table the plan does not change is refused: the step would
// otherwise run less than the control plane recorded, and report the missing
// table as done. A step that names no table is refused too, since it would
// leave an operation with nothing to drive. A step is one table, so a dispatch
// naming two tables is refused: it would run both under one step's key, and the
// other table's own step would run it again. The step's table may sit in more
// than one of the target's namespaces, and each runs as a task of the step.
//
// The dispatch is checked against the target's plan, not against the step: the
// data plane holds no map from step to table, so which table runs under which
// step is the control plane's to get right and is not verified here.
func rolloutStepDDLChanges(plan *storage.Plan, dispatched []*ternv1.TableChange) ([]storage.TableChange, error) {
	type tableKey struct{ namespace, table string }
	step := make(map[tableKey]bool, len(dispatched))
	stepTable := ""
	for i, ch := range dispatched {
		if ch == nil {
			return nil, fmt.Errorf("ddl_change %d is nil", i)
		}
		table := strings.TrimSpace(ch.TableName)
		if table == "" {
			return nil, fmt.Errorf("ddl_change %d has no table", i)
		}
		if stepTable != "" && table != stepTable {
			return nil, fmt.Errorf("the dispatch names tables %q and %q. A table step runs one table, so SchemaBot will not run two under one step", stepTable, table)
		}
		stepTable = table
		step[tableKey{strings.TrimSpace(ch.Namespace), table}] = true
	}
	if len(step) == 0 {
		return nil, fmt.Errorf("the dispatch names no table")
	}
	var changes []storage.TableChange
	covered := make(map[tableKey]bool, len(step))
	for _, change := range plan.FlatDDLChanges() {
		key := tableKey{change.Namespace, change.Table}
		if !step[key] {
			continue
		}
		covered[key] = true
		changes = append(changes, change)
	}
	var uncovered []string
	for key := range step {
		if !covered[key] {
			uncovered = append(uncovered, key.namespace)
		}
	}
	if len(uncovered) > 0 {
		slices.Sort(uncovered)
		return nil, fmt.Errorf("plan %s has no change to table %q in namespace %q, which the step names", plan.PlanIdentifier, stepTable, uncovered[0])
	}
	return changes, nil
}

// operationIdentityForDispatch returns the operation key and kind the dispatch
// scope stores on its apply_operations row.
//
// A dispatch naming a rollout member target carries the key the planner stored
// for that member, so the operation attaches under a key its generation
// manifest declares. Whole-target work is keyed by the target itself, and a
// group_finalizer by its finalizer key behind the target
// ("orders-001/ns_0/group_finalizer", or "orders-001/group_finalizer" when
// deployment-scoped). The finalizer drive parses that shape because the apply
// records that its keys lead with a target
// (storage.ApplyOptions.OperationKeysLeadWithTarget). A shard-scoped dispatch
// that names one is refused, because the task loaders match a shard-tagged task
// to its operation by a key that carries no target.
//
// A shard-scoped dispatch tags its tasks with the target shard, so its
// operation row must carry the matching shard operation key: the task loaders
// treat a shard-tagged row as a drive task only when its operation's key
// matches (the convention the control plane's sharded fan-out stamps).
// Without the key, the operator's claim would load no drive tasks for the
// apply and the dispatched work would never run.
//
// A group_finalizer dispatch creates a task-less finalizer operation: the
// finalizer key names the scope the drive reconstructs the VSchema change(s)
// from — one namespace, or the whole deployment for a VSchema-only plan — and
// the kind routes the claim to the finalizer drive instead of failing closed
// on the empty task set.
func operationIdentityForDispatch(scope dispatchScope) (operationKey, operationKind string, err error) {
	if scope.memberTarget != "" {
		if scope.shard != "" {
			return "", "", fmt.Errorf("dispatch for member target %q is shard-scoped. The task loaders match shard work by keys that carry no target, so only whole-target work and group_finalizers are keyed by target", scope.memberTarget)
		}
		if scope.finalizer {
			return storage.TargetOperationKey(scope.memberTarget, finalizerKeyForScope(scope)), storage.ApplyOperationKindGroupFinalizer, nil
		}
		if scope.rolloutStep > 0 {
			return storage.TargetOperationKey(scope.memberTarget, storage.RolloutStepOperationKey(scope.rolloutStep)), "", nil
		}
		return storage.TargetOperationKey(scope.memberTarget, ""), "", nil
	}
	if scope.shard != "" {
		operationKey, err = shardScopedDispatchOperationKey(scope.ddlChanges, scope.shard)
		if err != nil {
			return "", "", err
		}
		return operationKey, "", nil
	}
	if scope.finalizer {
		return finalizerKeyForScope(scope), storage.ApplyOperationKindGroupFinalizer, nil
	}
	return "", "", nil
}

// finalizerKeyForScope is a finalizer dispatch's key within its target: its
// namespace's finalizer key, or the deployment-scoped key when it names none.
func finalizerKeyForScope(scope dispatchScope) string {
	if scope.finalizerNamespace == "" {
		return finalizerDeploymentScopedKey
	}
	return scope.finalizerNamespace + finalizerOperationKeySuffix
}

// buildDispatchTasks constructs the task rows for a dispatch scope's DDL
// changes, each tagged with the dispatch's shard.
func buildDispatchTasks(plan *storage.Plan, scope dispatchScope, environment, engineName string, optionsJSON []byte, now time.Time) []*storage.Task {
	tasks := make([]*storage.Task, len(scope.ddlChanges))
	for i, ddlChange := range scope.ddlChanges {
		tasks[i] = storage.NewPlanTask(plan, ddlChange, scope.shard, now)
		tasks[i].Environment, tasks[i].Engine, tasks[i].Options = environment, engineName, optionsJSON
	}
	storage.AssignPlanChangeOrdinals(plan, tasks)
	return tasks
}

// dispatchApplyResponse is the accepted-dispatch response shape: the apply's
// identifier, the operation row the dispatch resolved to, and the derived
// operation key echoed so the caller can verify the response addresses its
// own operation.
func dispatchApplyResponse(apply *storage.Apply, operationID int64, operationKey string) *ternv1.ApplyResponse {
	return &ternv1.ApplyResponse{
		Accepted:         true,
		ApplyId:          apply.ApplyIdentifier,
		ApplyOperationId: strconv.FormatInt(operationID, 10),
		OperationKey:     operationKey,
	}
}

// findApplyOperationByKey returns the apply's operation row for this
// deployment and operation key, or nil when the apply has no such operation.
func (c *LocalClient) findApplyOperationByKey(ctx context.Context, apply *storage.Apply, operationKey string) (*storage.ApplyOperation, error) {
	store := c.storage.ApplyOperations()
	if store == nil {
		return nil, fmt.Errorf("apply operation store is not configured")
	}
	op, err := store.GetByApplyDeploymentAndOperationKey(ctx, apply.ID, c.config.Database, operationKey)
	if err != nil {
		return nil, fmt.Errorf("get apply_operation (deployment=%s, operation_key=%s) for apply %s: %w", c.config.Database, operationKey, apply.ApplyIdentifier, err)
	}
	return op, nil
}

// dispatchIntoExistingApply resolves a dispatch whose idempotency key already
// maps to an apply. The dispatch is identified within the apply by the
// operation key derived from its shape: a matching operation row means this
// exact dispatch was seen before and is replayed, and a missing row means the
// dispatch is a sibling operation of the same keyed generation, which is
// attached to the apply. dedupOutcome labels the replay metric with the path
// that resolved the key (first lookup, conflict race, or create race).
func (c *LocalClient) dispatchIntoExistingApply(ctx context.Context, req *ternv1.ApplyRequest, apply *storage.Apply, plan *storage.Plan, scope dispatchScope, dedupOutcome string) (*ternv1.ApplyResponse, error) {
	operationKey, operationKind, err := operationIdentityForDispatch(scope)
	if err != nil {
		return nil, fmt.Errorf("derive operation identity for dispatch into apply %s: %w", apply.ApplyIdentifier, err)
	}
	existing, err := c.findApplyOperationByKey(ctx, apply, operationKey)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		c.logger.Info("Apply: returning existing apply for idempotency key",
			append(apply.LogAttrs(),
				"idempotency_key", req.IdempotencyKey,
				"operation_key", operationKey,
				"dedup_outcome", dedupOutcome)...)
		metrics.RecordRemoteApplyDedup(ctx, req.Database, req.Environment, dedupOutcome)
		return dispatchApplyResponse(apply, existing.ID, operationKey), nil
	}
	return c.attachDispatchOperation(ctx, req, apply, plan, scope, operationKey, operationKind)
}

// validateDispatchAgainstManifest is the fail-closed gate for a dispatch's
// operation key against a generation manifest. A key outside the manifest
// means the two planes disagree about the generation — the dispatcher declared
// one operation set and is now sending another — and accepting it would attach
// an operation the completion gate never waits for. Empty manifests (an apply
// created without one, or a dispatch that carries none) validate everything: a
// dispatcher that never declared a generation keeps the attached-rows-only
// completion semantics. A dispatch whose carried manifest disagrees with the
// stored one is logged for triage but judged against the stored manifest,
// which is immutable for the generation.
func (c *LocalClient) validateDispatchAgainstManifest(ctx context.Context, req *ternv1.ApplyRequest, apply *storage.Apply, operationKey string) *ternv1.ApplyResponse {
	if len(req.GenerationOperationKeys) > 0 && len(apply.ExpectedOperationKeys) > 0 &&
		!slices.Equal(normalizedManifest(req.GenerationOperationKeys), apply.ExpectedOperationKeys) {
		c.logger.Warn("Apply: dispatch carries a generation manifest that disagrees with the stored one; validating against the stored manifest",
			append(apply.LogAttrs(),
				"operation_key", operationKey,
				"idempotency_key", req.IdempotencyKey,
				"stored_manifest", apply.ExpectedOperationKeys,
				"dispatch_manifest", req.GenerationOperationKeys)...)
	}
	if apply.AllowsOperationKey(operationKey) {
		return nil
	}
	c.logger.Warn("Apply: refusing operation outside the apply's generation manifest; dispatch is rejected",
		append(apply.LogAttrs(),
			"operation_key", operationKey,
			"idempotency_key", req.IdempotencyKey,
			"stored_manifest", apply.ExpectedOperationKeys)...)
	metrics.RecordRemoteApplyAttach(ctx, req.Database, req.Environment, "manifest_refused")
	return &ternv1.ApplyResponse{
		Accepted:     false,
		ErrorMessage: fmt.Sprintf("operation %s is not in apply %s's generation manifest %v, so SchemaBot will not attach an operation its completion gate never waits for", operationKey, apply.ApplyIdentifier, apply.ExpectedOperationKeys),
	}
}

// normalizedManifest returns the canonical stored form of a dispatched
// generation manifest: sorted with duplicates removed, so equality checks and
// the stored column are independent of dispatch ordering.
func normalizedManifest(keys []string) []string {
	if len(keys) == 0 {
		return nil
	}
	normalized := slices.Clone(keys)
	slices.Sort(normalized)
	return slices.Compact(normalized)
}

// refuseAttachToTerminalApply is the fail-closed rejection for an attach
// against an apply that is (or just became) terminal: its target reservation
// is released and no drive will pick new work up, so accepting the operation
// would strand it.
//
// storedState is the apply's state as the store last read it. The attach
// re-reads it under the apply's row lock, so a refusal from there names the
// state the apply actually ended in, which the copy loaded before the attach
// can lag. The response carries it as a field so the caller settles the
// refused work to match the apply rather than parsing this message.
func (c *LocalClient) refuseAttachToTerminalApply(ctx context.Context, req *ternv1.ApplyRequest, apply *storage.Apply, storedState, operationKey string) *ternv1.ApplyResponse {
	c.logger.Warn("Apply: refusing to attach operation to terminal keyed apply; dispatch is rejected",
		append(apply.LogAttrs(),
			"stored_state", storedState,
			"operation_key", operationKey,
			"idempotency_key", req.IdempotencyKey)...)
	metrics.RecordRemoteApplyAttach(ctx, req.Database, req.Environment, "terminal_refused")
	if storedState == "" {
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: fmt.Sprintf("apply %s for this idempotency key is no longer active. Operation %s cannot attach", apply.ApplyIdentifier, operationKey),
		}
	}
	return &ternv1.ApplyResponse{
		Accepted:         false,
		ErrorMessage:     fmt.Sprintf("apply %s for this idempotency key is terminal (%s). Operation %s cannot attach", apply.ApplyIdentifier, storedState, operationKey),
		ClosedApplyState: storedState,
	}
}

// storedStateOfInactiveApply returns the state the store read for an apply it
// refused to attach to, or "" when the refusal does not carry one. Without a
// state the refusal still holds, but names none: the copy loaded before the
// attach may read active, and a caller must not settle the work against it.
func storedStateOfInactiveApply(err error) string {
	var notActive *storage.ApplyNotActiveError
	if !errors.As(err, &notActive) {
		return ""
	}
	return notActive.State
}

// refuseAttachToTakenOverApply refuses an operation arriving for an apply whose
// work a newer apply took over. The newer generation was admitted because this
// one had settled everything that attached and was waiting only for operations
// like this one, so running it now would run work the newer apply owns on the
// same deployment.
func (c *LocalClient) refuseAttachToTakenOverApply(req *ternv1.ApplyRequest, apply *storage.Apply, operationKey string, err error) *ternv1.ApplyResponse {
	c.logger.Warn("Apply: refusing to attach operation to an apply whose work a newer apply took over; dispatch is rejected",
		append(apply.LogAttrs(),
			"operation_key", operationKey,
			"idempotency_key", req.IdempotencyKey,
			"error", err)...)
	return &ternv1.ApplyResponse{
		Accepted:     false,
		ErrorMessage: fmt.Sprintf("a newer apply took over the work of apply %s. Operation %s cannot attach", apply.ApplyIdentifier, operationKey),
	}
}

// attachDispatchOperation adds a sibling dispatch's operation and its tasks to
// the deployment's existing keyed apply. The attach runs the same conflict and
// unsafe-DDL gates a fresh apply runs, so attaching never admits work a create
// would have refused, and it fails closed on a terminal apply.
func (c *LocalClient) attachDispatchOperation(ctx context.Context, req *ternv1.ApplyRequest, apply *storage.Apply, plan *storage.Plan, scope dispatchScope, operationKey, operationKind string) (*ternv1.ApplyResponse, error) {
	if state.IsTerminalApplyState(apply.State) {
		return c.refuseAttachToTerminalApply(ctx, req, apply, apply.State, operationKey), nil
	}
	if refusal := c.validateDispatchAgainstManifest(ctx, req, apply, operationKey); refusal != nil {
		return refusal, nil
	}
	if keysLeadWithTarget := apply.GetOptions().OperationKeysLeadWithTarget; keysLeadWithTarget != (scope.memberTarget != "") {
		return c.refuseAttachKeyingMismatch(req, apply, plan, scope, operationKey,
			fmt.Errorf("apply %s records operation keys leading with their target = %t, but this dispatch names member target %q", apply.ApplyIdentifier, keysLeadWithTarget, scope.memberTarget)), nil
	}

	// A newer generation admitted past this apply took over its work, so this
	// operation is refused as late before the table conflict with that newer
	// apply's tasks can refuse it without saying so. The attach re-checks the
	// marker under the target lock, which is what makes the refusal hold.
	if apply.SupersededBy != "" {
		return c.refuseAttachToTakenOverApply(req, apply, operationKey,
			fmt.Errorf("apply %s took over the work of apply %s: %w", apply.SupersededBy, apply.ApplyIdentifier, storage.ErrApplyTakenOver)), nil
	}

	// An attach already belongs to a keyed apply, so a conflict here is another
	// apply holding the database and there is nothing for this dispatch to
	// resolve into. Adoption is a create-path outcome only.
	blocking, releasedHolders, err := c.checkActiveTaskConflict(ctx, plan, req.Environment, scope.shard, apply.ID)
	if err != nil && !blocking.blocks() {
		return nil, conflictReadError(req, err)
	}
	if err != nil {
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: err.Error(),
		}, nil
	}

	eng := c.getEngine()
	if eng == nil {
		return nil, fmt.Errorf("no engine configured for type: %s", c.config.Type)
	}

	// The plan row was drift-checked against the creating dispatch's shard at
	// most, so a sibling shard is checked against its own live schema before
	// its work is admitted, and runs this shard's rendering of the change.
	// This runs before the blocked and unsafe-change gates so they judge the
	// verdicts this shard's re-plan set.
	if scope.shard != "" {
		if err := c.verifyShardDispatchAgainstLiveSchema(ctx, req, &scope); err != nil {
			return c.replayConcurrentAttachOrFail(ctx, req, apply, operationKey,
				fmt.Errorf("attach operation %s to apply %s: %w", operationKey, apply.ApplyIdentifier, err))
		}
	}

	// The plan row's blocked verdict was judged before this attach, but a
	// shard's re-plan can block a change the plan row did not. No opt-in makes
	// a statement the engine refuses executable, so the scope is refused
	// before any operation or task row exists.
	if err := storage.BlockedChangeError(plan.PlanIdentifier, scope.ddlChanges); err != nil {
		c.logger.Warn("Apply: refusing operation whose re-planned scope holds a blocked change; dispatch is rejected",
			append(apply.LogAttrs(),
				"operation_key", operationKey,
				"idempotency_key", req.IdempotencyKey,
				"shard", scope.shard,
				"error", err)...)
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: err.Error(),
		}, nil
	}

	applyOpts := storage.ApplyOptionsFromMap(req.Options)
	applyOpts.Target = plan.Target
	applyOpts.DirectExecution = DirectExecutionPolicyFromProto(req.GetDirectExecution())
	applyOpts.OperationKeysLeadWithTarget = scope.memberTarget != ""
	applyOpts.NarrowedToShards = storage.NormalizeShardNarrowing(plan.NarrowedToShards)
	if err := rejectUnsafeDDLChangesWithoutOptIn(plan.PlanIdentifier, scope.ddlChanges, applyOpts); err != nil {
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: err.Error(),
		}, nil
	}
	if err := rejectUnsafeVSchemaChangesWithoutOptIn(plan, applyOpts); err != nil {
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: err.Error(),
		}, nil
	}
	optionsJSON := storage.MarshalApplyOptions(applyOpts)

	now := time.Now()
	tasks := buildDispatchTasks(plan, scope, req.Environment, eng.Name(), optionsJSON, now)
	// The attached operation names the plan it was dispatched with. The apply
	// names only the plan of the dispatch that created it, and a rollout member
	// target attaching here was planned against its own live schema, so a drive
	// that fell back to the apply's plan would run another target's DDL.
	operation := &storage.ApplyOperation{
		PlanID:        plan.ID,
		Deployment:    c.config.Database,
		OperationKey:  operationKey,
		OperationKind: operationKind,
		Target:        plan.Target,
		State:         state.ApplyOperation.Pending,
		RolloutStep:   scope.rolloutStep,
		CreatedAt:     now,
		UpdatedAt:     now,
	}

	// The stopped applies whose resting copies this dispatch meets are stamped
	// as taken over in the transaction that attaches the operation, so the
	// handoff is durable exactly when the attach is: a stamp that cannot be
	// written fails the attach, and the dispatch is retried whole rather than
	// leaving a stopped apply that a later start would replay.
	takeovers := c.supersededTakeovers(apply, releasedHolders, scope.ddlChanges)
	apply.TakesOverApplyIDs = takeoverApplyIDs(takeovers)

	err = c.storage.Applies().AttachOperationWithTasks(ctx, apply, operation, tasks)
	switch {
	case errors.Is(err, storage.ErrApplyOperationExists):
		// A concurrent same-operation attach won the insert; the winner's row
		// is this dispatch's replay target.
		winner, lookupErr := c.findApplyOperationByKey(ctx, apply, operationKey)
		if lookupErr != nil {
			return nil, fmt.Errorf("resolve attach race for operation %s of apply %s: %w", operationKey, apply.ApplyIdentifier, lookupErr)
		}
		if winner == nil {
			return nil, fmt.Errorf("operation %s of apply %s exists per the unique index but was not found on re-read", operationKey, apply.ApplyIdentifier)
		}
		return c.replayConcurrentAttachWinner(ctx, req, apply, winner, operationKey, "operation insert"), nil
	case errors.Is(err, storage.ErrApplyNotActive):
		return c.resolveAttachToClosedApply(ctx, req, apply, operationKey, err)
	case errors.Is(err, storage.ErrApplyOperationKeyingMismatch):
		return c.refuseAttachKeyingMismatch(req, apply, plan, scope, operationKey, err), nil
	case errors.Is(err, storage.ErrApplyTakenOver):
		return c.refuseAttachToTakenOverApply(req, apply, operationKey, err), nil
	case err != nil:
		return nil, fmt.Errorf("attach operation %s to apply %s: %w", operationKey, apply.ApplyIdentifier, err)
	}

	c.announceSupersededTakeovers(ctx, apply, takeovers)

	// The dispatch request holds no operation lease, so the entry names the
	// attached operation itself; left unattributed it would read as about the
	// whole apply and show in every target's log.
	c.logOperationEvent(ctx, apply.ID, operation.ID, storage.LogLevelInfo, storage.LogEventInfo, storage.LogSourceSchemaBot,
		fmt.Sprintf("Operation attached: %s", operationKey), "", apply.State)
	metrics.RecordRemoteApplyAttach(ctx, req.Database, req.Environment, "attached")
	c.logger.Info("Apply: attached operation to keyed apply",
		append(apply.LogAttrs(),
			"operation_key", operationKey,
			"task_count", len(tasks),
			"plan_id", plan.PlanIdentifier)...)
	c.wakeOperatorForQueuedApply(apply)

	return dispatchApplyResponse(apply, operation.ID, operationKey), nil
}

// resolveAttachToClosedApply answers a dispatch whose attach the store
// refused because the apply had already closed. A concurrent attach of the
// same operation can land, and the apply close behind it, between this
// dispatch's operation lookup and its insert. The refusal tells the control
// plane the work never started, so it is sent only once a re-read shows no
// winner. A winner's row is this dispatch's replay target, as for a lost
// insert, so the control plane adopts the outcome of work that did run. A
// re-read that fails returns an error, which keeps the dispatch recoverable
// rather than settling it on a guess.
func (c *LocalClient) resolveAttachToClosedApply(ctx context.Context, req *ternv1.ApplyRequest, apply *storage.Apply, operationKey string, attachErr error) (*ternv1.ApplyResponse, error) {
	winner, err := c.findApplyOperationByKey(ctx, apply, operationKey)
	if err != nil {
		return nil, fmt.Errorf("check for a concurrent attach of operation %s before refusing it on closed apply %s: %w", operationKey, apply.ApplyIdentifier, err)
	}
	if winner != nil {
		return c.replayConcurrentAttachWinner(ctx, req, apply, winner, operationKey, "closed apply"), nil
	}
	return c.refuseAttachToTerminalApply(ctx, req, apply, storedStateOfInactiveApply(attachErr), operationKey), nil
}

// replayConcurrentAttachWinner resolves a dispatch that lost a race to a
// concurrent attach of the same operation to the winner's row, as the replay
// of an already-seen dispatch does. lostAt names the step where this dispatch
// found the winner.
func (c *LocalClient) replayConcurrentAttachWinner(ctx context.Context, req *ternv1.ApplyRequest, apply *storage.Apply, winner *storage.ApplyOperation, operationKey, lostAt string) *ternv1.ApplyResponse {
	c.logger.Info("Apply: a concurrent attach of this operation won; replaying the winner's row",
		append(apply.LogAttrs(),
			"operation_key", operationKey,
			"idempotency_key", req.IdempotencyKey,
			"lost_at", lostAt)...)
	metrics.RecordRemoteApplyAttach(ctx, req.Database, req.Environment, "attach_race")
	return dispatchApplyResponse(apply, winner.ID, operationKey)
}

// replayConcurrentAttachOrFail settles a shard dispatch whose drift check
// failed. A concurrent attach of the same operation can land between this
// dispatch's operation lookup and its re-plan, and once its DDL has run the
// re-plan no longer lists the change and reads as drift. The operation is
// re-read, and when it exists the dispatch replays it; otherwise the
// verification error stands.
func (c *LocalClient) replayConcurrentAttachOrFail(ctx context.Context, req *ternv1.ApplyRequest, apply *storage.Apply, operationKey string, verifyErr error) (*ternv1.ApplyResponse, error) {
	winner, err := c.findApplyOperationByKey(ctx, apply, operationKey)
	if err != nil {
		return nil, errors.Join(verifyErr, fmt.Errorf("re-read operation %s after its drift check failed: %w", operationKey, err))
	}
	if winner == nil {
		c.logger.Warn("Apply: refusing shard dispatch that failed its check against the live schema; dispatch is rejected",
			append(apply.LogAttrs(),
				"operation_key", operationKey,
				"idempotency_key", req.IdempotencyKey,
				"shard", req.GetTargetShards(),
				"error", verifyErr)...)
		return nil, verifyErr
	}
	return c.replayConcurrentAttachWinner(ctx, req, apply, winner, operationKey, "drift check"), nil
}

// conflictReadError reports a conflict check that failed to read the
// database's active tasks before it found any conflict. Nothing was decided, so
// it travels as an error the dispatcher retries rather than as a rejection: a
// rejection tells the dispatcher this request can never succeed as sent, and
// the dispatcher fails the work on it.
func conflictReadError(req *ternv1.ApplyRequest, err error) error {
	return fmt.Errorf("conflict check for plan %s on database %s: %w", req.PlanId, req.Database, err)
}

// refuseAttachKeyingMismatch rejects an attach whose key shape disagrees with
// the apply's: a dispatch that names its rollout member target and one that
// does not derive different keys for the same target's work, so without the
// refusal a replay under the other shape would attach a second copy of that
// target's DDL or VSchema change instead of resolving to its operation.
func (c *LocalClient) refuseAttachKeyingMismatch(req *ternv1.ApplyRequest, apply *storage.Apply, plan *storage.Plan, scope dispatchScope, operationKey string, cause error) *ternv1.ApplyResponse {
	c.logger.Warn("Apply: refusing operation whose target keying disagrees with the deployment's existing operations; dispatch is rejected",
		append(apply.LogAttrs(),
			"operation_key", operationKey,
			"member_target", scope.memberTarget,
			"plan_target", plan.Target,
			"idempotency_key", req.IdempotencyKey,
			"error", cause)...)
	return &ternv1.ApplyResponse{
		Accepted:     false,
		ErrorMessage: fmt.Sprintf("operation %s cannot attach to apply %s: a dispatch naming its rollout member target and one that does not cannot share one deployment's apply", operationKey, apply.ApplyIdentifier),
	}
}

// Apply executes a previously generated plan.
// In local mode, Apply has additional conflict checking and polls for completion.
//
// Two modes based on --defer-cutover:
//   - Independent (default): Each DDL runs as a separate Spirit call, cuts over independently
//   - Atomic (--defer-cutover): All DDLs run in one Spirit call, atomic cutover
func (c *LocalClient) Apply(ctx context.Context, req *ternv1.ApplyRequest) (*ternv1.ApplyResponse, error) {
	if req.PlanId == "" {
		return nil, fmt.Errorf("plan_id is required")
	}
	if req.Environment == "" {
		return nil, fmt.Errorf("environment is required")
	}

	// Idempotent re-dispatch: if this request's idempotency key already maps to
	// an apply, resolve the dispatch against that apply instead of starting a
	// duplicate — replaying the dispatch's own operation, or attaching it as a
	// sibling operation of the same keyed generation. This runs before the
	// active-task conflict check so a re-dispatch of our own in-flight apply is
	// recovered rather than rejected as "already in progress".
	if existing, err := c.existingIdempotentApply(ctx, req); err != nil {
		return nil, err
	} else if existing != nil {
		// A dispatch that attaches is checked against its own shard by the
		// attach itself, so whether this call re-planned does not matter here.
		plan, _, err := c.planForApplyRequest(ctx, req)
		if err != nil {
			return nil, fmt.Errorf("resolve plan %s for idempotent re-dispatch: %w", req.PlanId, err)
		}
		if plan == nil {
			return &ternv1.ApplyResponse{
				Accepted:     false,
				ErrorMessage: "plan not found",
			}, nil
		}
		scope, err := c.dispatchScopeForApply(plan, req)
		if err != nil {
			return nil, fmt.Errorf("apply for plan %s: %w", req.PlanId, err)
		}
		if err := plan.BlockedApplyError(); err != nil {
			return &ternv1.ApplyResponse{
				Accepted:     false,
				ErrorMessage: err.Error(),
			}, nil
		}
		return c.dispatchIntoExistingApply(ctx, req, existing, plan, scope, "hit")
	}

	// Look up the plan, materializing it from the dispatch request when this
	// deployment did not plan locally (a non-primary deployment of a
	// multi-deployment apply).
	plan, replanned, err := c.planForApplyRequest(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("resolve plan %s for apply: %w", req.PlanId, err)
	}
	if plan == nil {
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: "plan not found",
		}, nil
	}
	scope, err := c.dispatchScopeForApply(plan, req)
	if err != nil {
		return nil, fmt.Errorf("apply for plan %s: %w", req.PlanId, err)
	}
	// A blocked step is refused before the conflict check and before any apply
	// or task row exists: no opt-in makes a statement the engine refuses
	// executable, and admission is the only place the whole plan is judged at
	// once. Each task row then carries the admitting deployment's verdict for
	// its own statement, so a drive that later claims the apply refuses a
	// blocked row without trusting whichever plan it loaded.
	if err := plan.BlockedApplyError(); err != nil {
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: err.Error(),
		}, nil
	}
	c.logger.Info("Apply: retrieved plan",
		"plan_id", req.PlanId,
		"plan_identifier", plan.PlanIdentifier,
		"ddl_change_count", len(scope.ddlChanges),
		"target_shards", req.TargetShards,
		"database", plan.Database,
	)

	// Local mode: check for active tasks with engine verification
	blocking, releasedHolders, conflictErr := c.checkActiveTaskConflict(ctx, plan, req.Environment, scope.shard, 0)
	if conflictErr != nil && !blocking.blocks() {
		return nil, conflictReadError(req, conflictErr)
	}
	if conflictErr != nil {
		// A same-key request that committed while we were in the conflict check
		// races as "already in progress". Re-resolve by idempotency key so the
		// winning apply is returned instead of a spurious rejection.
		if existing, lookupErr := c.existingIdempotentApply(ctx, req); lookupErr != nil {
			return nil, errors.Join(conflictErr, lookupErr)
		} else if existing != nil {
			c.logger.Info("Apply: idempotency key resolved an active-conflict race",
				append(existing.LogAttrs(), "idempotency_key", req.IdempotencyKey)...)
			return c.dispatchIntoExistingApply(ctx, req, existing, plan, scope, "conflict_race")
		}
		// A dispatch whose key resolves to nothing may still be a re-apply of the
		// change the blocking apply is running — the recovery for work that
		// outlived the apply identity that started it. Resolve into that apply
		// rather than being refused by it; anything short of an exact match keeps
		// the refusal. Adoption only answers a conflict the check actually found:
		// an error without a named blocking task is a storage read failure, and
		// there is no apply to resolve into.
		if blocking.blocks() {
			if adopted, ok := c.adoptLiveApplyForDispatch(ctx, req, plan, scope, blocking); ok {
				return adopted, nil
			}
		}
		// The conflict travels as structured facts beside the error text. The
		// text is the engine's own and stays for the logs; a caller that must
		// tell an operator why the database is busy renders the conflict.
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: conflictErr.Error(),
			Conflict:     blocking.conflict(),
		}, nil
	}

	// Get the appropriate engine
	eng := c.getEngine()
	if eng == nil {
		return nil, fmt.Errorf("no engine configured for type: %s", c.config.Type)
	}

	// A shard dispatch creating the apply from a plan row already stored here
	// is held to the same check as a sibling that attaches later: its shard is
	// re-planned against live schema and its scope takes that shard's
	// statement and verdicts. Otherwise the first shard would run the reviewed
	// DDL unchecked while a drifted sibling is refused, leaving the shards
	// divergent. A plan this call materialized was already checked against
	// this dispatch, and a whole-deployment dispatch runs the plan row as it
	// was planned here.
	if scope.shard != "" && !replanned {
		dispatchAttrs := []any{
			"database", c.config.Database,
			"environment", req.Environment,
			"idempotency_key", req.IdempotencyKey,
		}
		if verifyErr := c.verifyShardDispatchAgainstLiveSchema(ctx, req, &scope); verifyErr != nil {
			// A same-key dispatch that created the apply while this one was
			// between its key lookup and its re-plan may already have run the
			// change, and then the re-plan no longer lists it and reads as
			// drift. Resolve by key so the winner's apply is replayed, as the
			// create below does when it loses that race; when nothing holds
			// the key, the drift stands. When the key cannot be read, the
			// dispatch was never judged: a winner may hold the key, so the
			// drift is not yet known to stand, and the lookup error is
			// carried alone so a re-sent dispatch is retried rather than
			// failed for good on the drift's permanent error.
			if existing, lookupErr := c.existingIdempotentApply(ctx, req); lookupErr != nil {
				c.logger.Warn("Apply: drift check failed and the idempotency key could not be re-read; dispatch is retryable",
					append(dispatchAttrs, "plan_id", req.PlanId, "shard", scope.shard, "drift_error", verifyErr, "error", lookupErr)...)
				return nil, fmt.Errorf("apply for plan %s: re-resolve idempotency key after the drift check failed (%s): %w", req.PlanId, verifyErr.Error(), lookupErr)
			} else if existing != nil {
				c.logger.Info("Apply: idempotency key resolved a create race after this dispatch's drift check failed",
					append(existing.LogAttrs(), "idempotency_key", req.IdempotencyKey, "shard", scope.shard)...)
				return c.dispatchIntoExistingApply(ctx, req, existing, plan, scope, "create_race")
			}
			c.logger.Warn("Apply: refusing shard dispatch that failed its check against the live schema; dispatch is rejected",
				append(dispatchAttrs, "plan_id", req.PlanId, "shard", scope.shard, "error", verifyErr)...)
			return nil, fmt.Errorf("apply for plan %s: %w", req.PlanId, verifyErr)
		}
		// The plan row's blocked verdict was judged above, but this shard's
		// re-plan can block a change the plan row did not, and no opt-in makes
		// a statement the engine refuses executable.
		if err := storage.BlockedChangeError(plan.PlanIdentifier, scope.ddlChanges); err != nil {
			c.logger.Warn("Apply: refusing shard dispatch whose re-planned scope holds a blocked change; dispatch is rejected",
				append(dispatchAttrs, "plan_id", req.PlanId, "shard", scope.shard, "error", err)...)
			return &ternv1.ApplyResponse{
				Accepted:     false,
				ErrorMessage: err.Error(),
			}, nil
		}
	}

	now := time.Now()

	options := req.Options

	caller := req.Caller
	if caller == "" {
		caller = options["caller"]
	}

	// Build typed ApplyOptions for storage from the full wire option map, so
	// every engine-relevant option the dispatch carried (branch, rollback,
	// ...) survives the round trip into the stored apply — the queued
	// operator drive re-derives its options from the stored apply, not from this
	// request. Revert window is ON by default — only disabled when skip_revert
	// is explicitly set. The plan's validated target is authoritative over any
	// target string the request carried.
	applyOpts := storage.ApplyOptionsFromMap(options)
	applyOpts.Target = plan.Target
	// The policy is taken from the request's own field and never from its
	// option map, which is operator-supplied: a caller that could name its own
	// direct execution policy in an option would be granting itself the thing
	// the server's configuration exists to bound. A request that states none
	// clears the field, so the executing server's configuration decides.
	applyOpts.DirectExecution = DirectExecutionPolicyFromProto(req.GetDirectExecution())
	// The apply records whether its operations are keyed behind their target,
	// so its finalizer drive reads "orders-001/group_finalizer" as target
	// orders-001's deployment-scoped finalizer even before a sibling target
	// attaches, and every later attach is held to the same key shape.
	applyOpts.OperationKeysLeadWithTarget = scope.memberTarget != ""
	// The apply records the plan's shard narrowing, so its success is never
	// read as every shard having the change.
	applyOpts.NarrowedToShards = storage.NormalizeShardNarrowing(plan.NarrowedToShards)
	if err := rejectUnsafeDDLChangesWithoutOptIn(plan.PlanIdentifier, scope.ddlChanges, applyOpts); err != nil {
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: err.Error(),
		}, nil
	}
	if err := rejectUnsafeVSchemaChangesWithoutOptIn(plan, applyOpts); err != nil {
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: err.Error(),
		}, nil
	}
	optionsJSON := storage.MarshalApplyOptions(applyOpts)

	// VSchema application is not modeled as a synthetic task. PlanetScale
	// surfaces its VSchema status/diff from engine resume metadata, and a sharded
	// apply runs VSchema as a task-less group_finalizer derived from the plan.

	// Build the Apply record (1 Apply -> N Tasks). The dispatch's generation
	// manifest is stored on the apply at creation: sibling dispatches of the
	// same keyed generation attach one at a time, and the manifest is what the
	// state projection holds the apply's success verdict on until every
	// declared operation has attached and finished.
	applyIdentifier := engine.NewApplyID()
	apply := &storage.Apply{
		ApplyIdentifier:       applyIdentifier,
		PlanID:                plan.ID,
		Database:              plan.Database,
		DatabaseType:          plan.DatabaseType,
		Deployment:            c.config.Database,
		Repository:            plan.Repository,
		PullRequest:           plan.PullRequest,
		Environment:           req.Environment,
		Caller:                caller,
		Engine:                eng.Name(),
		State:                 state.Apply.Pending,
		Options:               optionsJSON,
		IdempotencyKey:        req.IdempotencyKey,
		ExpectedOperationKeys: normalizedManifest(req.GenerationOperationKeys),
		CreatedAt:             now,
		UpdatedAt:             now,
	}
	if app := req.GetOptions()[changeEventAppOption]; app != "" {
		applyOpts.ChangeEventApp = app
		apply.SetOptions(applyOpts)
	}
	if origin := req.GetOptions()[originApplyIdentifierOption]; origin != "" {
		applyOpts.OriginApplyIdentifier = origin
		apply.SetOptions(applyOpts)
	}

	// The stopped applies whose resting copies this dispatch meets are stamped
	// with the new apply in the same transaction that creates it, so the handoff
	// is durable exactly when the apply is: a stamp that cannot be written fails
	// the create, and the dispatch is retried whole rather than leaving a
	// stopped apply that a later start would replay.
	takeovers := c.supersededTakeovers(apply, releasedHolders, scope.ddlChanges)
	apply.TakesOverApplyIDs = takeoverApplyIDs(takeovers)

	c.logger.Info("Apply: creating tasks",
		"plan_id", plan.PlanIdentifier,
		"ddl_change_count", len(scope.ddlChanges),
	)
	for i, ddlChange := range scope.ddlChanges {
		c.logger.Debug("Apply: DDLChange",
			"index", i,
			"table", ddlChange.Table,
			"ddl", ddlChange.DDL,
		)
	}

	tasks := buildDispatchTasks(plan, scope, req.Environment, eng.Name(), optionsJSON, now)

	operationKey, operationKind, err := operationIdentityForDispatch(scope)
	if err != nil {
		return nil, fmt.Errorf("apply for plan %s: %w", req.PlanId, err)
	}

	// A dispatch that declares a generation manifest must name its own
	// operation in it: the manifest is the completion authority for the apply
	// this dispatch creates, and an apply whose first operation is outside its
	// own manifest could never complete. Refuse the malformed dispatch instead
	// of creating an apply that is wedged from birth.
	if !apply.AllowsOperationKey(operationKey) {
		c.logger.Error("Apply: dispatch's generation manifest does not name its own operation; refusing the malformed dispatch",
			append(apply.LogAttrs(),
				"plan_id", plan.PlanIdentifier,
				"operation_key", operationKey,
				"idempotency_key", req.IdempotencyKey,
				"manifest", apply.ExpectedOperationKeys)...)
		return &ternv1.ApplyResponse{
			Accepted:     false,
			ErrorMessage: fmt.Sprintf("dispatch generation manifest %v does not include its own operation key %q, so SchemaBot will not run the malformed dispatch", apply.ExpectedOperationKeys, operationKey),
		}, nil
	}

	// Dual-write one apply_operations row alongside the applies row in the
	// same transaction so every apply created via the Tern client carries a
	// claimable, resumable operation. CreateWithTasksAndOperations links each
	// task to the single operation via ApplyOperationID, which the engine
	// resume-state path requires and the operator claim loop selects on.
	//
	// CutoverPolicy and HaltOnFailure are intentionally left unset: the Tern
	// client has no environment config to resolve them from (unlike the API
	// apply path), so the store applies its safe defaults (rolling cutover,
	// halt on failure).
	operations := []*storage.ApplyOperation{{
		Deployment:    apply.Deployment,
		OperationKey:  operationKey,
		OperationKind: operationKind,
		Target:        plan.Target,
		State:         state.ApplyOperation.Pending,
		RolloutStep:   scope.rolloutStep,
		CreatedAt:     now,
		UpdatedAt:     now,
	}}

	applyID, err := c.storage.Applies().CreateWithTasksAndOperations(ctx, apply, tasks, operations)
	if err != nil {
		// Two same-key dispatches racing to create: the loser sees a duplicate
		// idempotency key (or the active-apply guard the create runs). Resolve by
		// key so the winner's apply is returned instead of a create error.
		if existing, lookupErr := c.existingIdempotentApply(ctx, req); lookupErr != nil {
			return nil, fmt.Errorf("create apply %s with tasks and operations (idempotency re-lookup also failed): %w", applyIdentifier, errors.Join(err, lookupErr))
		} else if existing != nil {
			c.logger.Info("Apply: idempotency key resolved a create race",
				append(existing.LogAttrs(), "idempotency_key", req.IdempotencyKey)...)
			return c.dispatchIntoExistingApply(ctx, req, existing, plan, scope, "create_race")
		}
		return nil, fmt.Errorf("create apply %s with tasks and operations: %w", applyIdentifier, err)
	}
	apply.ID = applyID

	c.announceSupersededTakeovers(ctx, apply, takeovers)

	// Record the queue event in the apply's durable log; the drive itself starts
	// when an operator claims the apply, which the timeline records separately.
	c.logApplyEvent(ctx, applyID, nil, storage.LogLevelInfo, storage.LogEventInfo, storage.LogSourceSchemaBot,
		fmt.Sprintf("Apply queued: %s", applyIdentifier), "", state.Apply.Pending)

	// Register any pending observer under the created apply's ID before queueing.
	// The observer registry is per-client-instance: in-process dispatchers — the
	// only callers that set a pending observer — resolve this client from the
	// same client cache (service client map or target router) the operator's
	// drive resolves it from, so the drive finds the observer regardless of when
	// the claim happens. Wire dispatches never set a pending observer, so a
	// data-plane operator driving through its own client has no observer to lose.
	if obs := c.consumePendingObserver(); obs != nil {
		// Set the apply ID on the observer if it supports it (e.g., CommentObserver
		// needs the ID to look up tracked comments for editing).
		type applyIDSetter interface{ SetApplyID(int64) }
		if setter, ok := obs.(applyIDSetter); ok {
			setter.SetApplyID(apply.ID)
		}
		c.SetObserver(apply.ID, obs)
		// The apply became claimable when the create transaction committed, so a
		// poll-tick claim can start — and even finish — the drive before the
		// registration above. A still-running drive finds the observer on its next
		// progress event; one that already settled will not, so deliver the missed
		// terminal notification here in that case.
		c.deliverTerminalIfSettled(ctx, apply.ID)
	}

	// The apply is queued, not driven here: every drive — the initial dispatch
	// included — runs under an operator claim, so lease-guarded writes (per-shard
	// progress write-through, operation state) always hold the capability they
	// require. The operator's pending-claim picks the apply up; the wake makes
	// that prompt instead of waiting out the poll interval.
	c.logger.Info("Apply: queued for operator drive",
		append(apply.LogAttrs(), "plan_id", plan.PlanIdentifier)...)
	c.wakeOperatorForQueuedApply(apply)

	return dispatchApplyResponse(apply, operations[0].ID, operationKey), nil
}

// getEngine returns the appropriate engine based on database type.
func (c *LocalClient) getEngine() engine.Engine {
	switch c.config.Type {
	case storage.DatabaseTypeMySQL:
		return c.spiritEngine
	case storage.DatabaseTypeVitess:
		return c.planetscaleEngine
	case storage.DatabaseTypePostgres:
		return c.postgresEngine
	default:
		// A registered engine for a non-built-in type (nil if none registered).
		return c.customEngine
	}
}

// Engine returns the engine that drives this client's database type, exposed
// so callers that assemble a LocalClient can verify the engine settings they
// configured actually reached it.
func (c *LocalClient) Engine() engine.Engine {
	return c.getEngine()
}

// Metadata returns the engine metadata this client runs under, exposed for
// the same reason as Engine: a caller that assembles a LocalClient can verify
// that the server policy it composed actually reached the client, rather than
// only that the composition helper returns the right map.
func (c *LocalClient) Metadata() map[string]string {
	return maps.Clone(c.config.Metadata)
}

// TableOwner returns the role this client creates new PostgreSQL tables as,
// exposed for the same reason as Metadata: a caller that assembles a
// LocalClient can verify the environment's table_owner reached it.
func (c *LocalClient) TableOwner() string {
	return c.config.TableOwner
}

// recordedStateOverride returns the recorded state a progress answer reports
// in place of the state its tasks derive: a setup phase, which task states
// cannot express, and a retryable pause or terminal verdict, which the drive
// records before every task row reflects it. A drive also settles every task
// before it records the apply's outcome, and does work in between, such as
// removing the constraints a failed apply added, so tasks that read as
// finished under a record still running answer running: a reader that took
// them as the outcome would stop following the apply before that work lands.
// Any other recorded state leaves the task-derived state standing.
func recordedStateOverride(taskDerived, recorded string) string {
	switch {
	case state.IsSetupPhase(recorded):
		return recorded
	case state.IsState(recorded, state.Apply.FailedRetryable):
		return recorded
	case state.IsTerminalApplyState(recorded):
		return recorded
	case outcomeNotYetRecorded(taskDerived, recorded):
		return recorded
	}
	return taskDerived
}

// outcomeNotYetRecorded reports whether the tasks read as finished while the
// drive has not recorded the apply's outcome yet.
func outcomeNotYetRecorded(taskDerived, recorded string) bool {
	return state.IsTerminalApplyState(taskDerived) && state.IsState(recorded, state.Apply.Running)
}

// notAnOperationOfApplyError is applyOperationOfApply's answer that the id a
// request names is not one of the apply's operations: it does not parse,
// names no operation, or names another apply's. It is the caller's to refuse,
// unlike a failure to read storage, which decides nothing about the id.
type notAnOperationOfApplyError struct{ reason string }

func (e *notAnOperationOfApplyError) Error() string { return e.reason }

// isNotAnOperationOfApply reports whether err says the id a request names is
// not one of the apply's operations.
func isNotAnOperationOfApply(err error) bool {
	var target *notAnOperationOfApplyError
	return errors.As(err, &target)
}

// applyOperationOfApply loads the operation a control or progress request
// names by the apply_operation_id a dispatch returned, and refuses an id that
// does not belong to the apply the request addresses with a
// notAnOperationOfApplyError. Any other error is a failure to find out.
func (c *LocalClient) applyOperationOfApply(ctx context.Context, apply *storage.Apply, applyOperationID string) (*storage.ApplyOperation, error) {
	id, err := strconv.ParseInt(applyOperationID, 10, 64)
	if err != nil || id <= 0 {
		return nil, &notAnOperationOfApplyError{reason: fmt.Sprintf("apply_operation_id %q is not an operation id", applyOperationID)}
	}
	store := c.storage.ApplyOperations()
	if store == nil {
		return nil, fmt.Errorf("apply operation store is not configured")
	}
	op, err := store.Get(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("load apply_operation %d: %w", id, err)
	}
	if op == nil {
		return nil, &notAnOperationOfApplyError{reason: fmt.Sprintf("apply_operation %d does not exist", id)}
	}
	if op.ApplyID != apply.ID {
		return nil, &notAnOperationOfApplyError{reason: fmt.Sprintf("apply_operation %d belongs to another apply, not %s", id, apply.ApplyIdentifier)}
	}
	return op, nil
}

// Progress returns detailed progress for an active schema change.
// Returns ALL tasks for the current apply: completed, running, and pending.
// req.ApplyId is required so progress is always scoped to a single apply.
// A request that names an apply_operation_id is answered for that one
// operation: its tasks, and its own row in place of the apply record.
func (c *LocalClient) Progress(ctx context.Context, req *ternv1.ProgressRequest) (*ternv1.ProgressResponse, error) {
	if req.ApplyId == "" {
		return nil, fmt.Errorf("apply_id is required")
	}
	reads, err := c.readProgress(ctx, req.ApplyId)
	if err != nil {
		return nil, err
	}
	return c.progressFromReads(ctx, reads, req.GetApplyOperationId())
}

// progressFromReads builds the Progress answer for one apply from the rows
// reads holds, scoped to applyOperationID when it is set. Every answer built
// from the same reads shares the apply's rows, so a BatchProgress call reads
// them once for all the operations it answers.
func (c *LocalClient) progressFromReads(ctx context.Context, reads *progressReads, applyOperationID string) (*ternv1.ProgressResponse, error) {
	apply := reads.apply
	scopedOp, err := reads.scopeOperation(ctx, c, applyOperationID)
	if err != nil {
		return nil, err
	}
	if err := reads.tasksNoOlderThanVerdict(ctx, c, scopedOp); err != nil {
		return nil, err
	}
	tasks := reads.tasks
	if scopedOp != nil {
		tasks = tasksForOperation(tasks, scopedOp.ID)
		if len(tasks) == 0 {
			c.logger.Info("Progress: serving a task-less operation from its own row",
				append(scopedOp.LogAttrs(), "operation_state", scopedOp.State)...)
			neverStarts, err := c.operationNeverStarts(ctx, scopedOp, apply)
			if err != nil {
				return nil, err
			}
			settled, err := c.progressSettledRequests(ctx, reads, "progress: serving a task-less operation without its apply's settled control requests. A rejected command stays invisible to the accepting plane until the next poll", scopedOp.LogAttrs())
			if err != nil {
				return nil, err
			}
			return &ternv1.ProgressResponse{
				State:                  storageStateToProto(scopedOp.State),
				Engine:                 c.protoEngine(),
				SettledControlRequests: settled,
				ApplyOperationId:       applyOperationID,
				ApplyState:             storageStateToProto(apply.State),
				OperationNeverStarts:   neverStarts,
			}, nil
		}
	}
	if len(tasks) == 0 {
		// A task-less apply — e.g. a VSchema-only apply driven by a
		// group_finalizer, which carries no task rows. Serve its state from the
		// apply row, which the operator maintains by deriving it from the
		// operation rows; the API progress handler overlays the engine display
		// fields (VSchema status/diff, branch) from the operations' resume
		// metadata. An apply with neither tasks nor operations is genuinely
		// taskless work and stays the fail-closed not-found case.
		ops, opErr := reads.listOperations(ctx, c)
		if opErr != nil {
			return nil, opErr
		}
		if len(ops) == 0 {
			return nil, fmt.Errorf("get tasks for apply %s: %w", apply.ApplyIdentifier, storage.ErrTaskNotFound)
		}
		c.logger.Info("Progress: serving task-less apply from operations",
			"apply_id", apply.ApplyIdentifier, "operation_count", len(ops), "state", apply.State)
		settled, err := c.progressSettledRequests(ctx, reads, "progress: serving a task-less apply without its settled control requests. A rejected command stays invisible to the accepting plane until the next poll", apply.LogAttrs())
		if err != nil {
			return nil, err
		}
		return &ternv1.ProgressResponse{
			State:                  storageStateToProto(apply.State),
			Engine:                 c.protoEngine(),
			SettledControlRequests: settled,
		}, nil
	}

	c.logger.Debug("Progress: found tasks", "count", len(tasks), "database", c.config.Database, "apply_id", apply.ApplyIdentifier)
	for _, t := range tasks {
		c.logger.Debug("Progress: task", "task_id", t.TaskIdentifier, "state", t.State, "is_terminal", state.IsTerminalTaskState(t.State))
	}

	activeTask := c.selectProgressTask(tasks)

	if activeTask == nil {
		return &ternv1.ProgressResponse{
			State:  ternv1.State_STATE_NO_ACTIVE_CHANGE,
			Engine: c.protoEngine(),
		}, nil
	}
	c.logger.Debug("Progress: selected task", "task_id", activeTask.TaskIdentifier, "state", activeTask.State, "apply_id", activeTask.ApplyID)

	// Get ALL tasks for this apply (completed + running + pending)
	currentApplyTasks := filterTasksByApply(tasks, activeTask.ApplyID)

	// Progress renders entirely from stored state. The operator's lease-held
	// drive (pollForCompletionAtomic) is the sole engine poller: it advances task
	// and apply state, terminalizes the apply, and persists per-shard rows and
	// engine resume state every tick. Readers never poll the engine — an
	// instance-local engine has no live result to read, and for an externally-
	// authoritative engine the drive keeps stored current.
	engineMetadata, err := c.loadStoredProgressMetadata(ctx, reads, activeTask)
	if err != nil {
		return nil, err
	}
	var vitessApplyIsInstant bool
	if c.config.Type == storage.DatabaseTypeVitess {
		vitessApplyIsInstant = engineMetadata["is_instant"] == "true"
	}

	// Build tables array with ALL tasks for this apply
	tables := make([]*ternv1.TableProgress, 0, len(currentApplyTasks))

	// summary has no stored source on the read path; errorMessage falls back to
	// the failed task rows below.
	var summary string
	var errorMessage string

	// The per-shard rows the operator's drive persists, grouped by table — the
	// single read surface for sharded progress.
	storedShards := c.loadStoredShardsByTable(ctx, apply, currentApplyTasks)

	for _, t := range currentApplyTasks {
		tp := &ternv1.TableProgress{
			TableName:    t.TableName,
			Ddl:          t.DDL,
			Namespace:    t.Namespace,
			Status:       t.State,
			TaskId:       t.TaskIdentifier,
			IsInstant:    t.IsInstant || vitessApplyIsInstant,
			ChangeType:   ternconv.OpToChangeType(t.DDLAction),
			ErrorMessage: t.ErrorMessage,
		}

		// Table figures come from the stored task row the drive maintains.
		tp.PercentComplete = int32(t.ProgressPercent)
		tp.RowsCopied = t.RowsCopied
		tp.RowsTotal = t.RowsTotal
		tp.EstimatedBytes = t.EstimatedBytes
		tp.EstimatedRows = t.EstimatedRows
		tp.ChecksumRowsChecked = t.ChecksumRowsChecked
		tp.ChecksumRowsTotal = t.ChecksumRowsTotal
		tp.Throttled = t.Throttled
		tp.ThrottleReason = t.ThrottleReason
		tp.ConstraintsRemoved = t.ConstraintsRemoved
		tp.MovedCopies = ternconv.MovedCopiesToProto(t.MovedCopies)
		// For Spirit the stored figure is the runner-wide remaining-copy
		// estimate stamped on every still-copying table (see
		// buildSpiritTableProgress), so in a multi-table apply each table
		// reports the whole run's ETA rather than its own.
		tp.EtaSeconds = int64(t.ETASeconds)
		// Clamp to 100% only for successfully completed tasks — Vitess row
		// counts can lag slightly due to concurrent inserts during copy.
		if state.IsState(t.State, state.Task.Completed) && t.RowsTotal > 0 {
			tp.PercentComplete = 100
			if tp.RowsCopied < tp.RowsTotal {
				tp.RowsCopied = tp.RowsTotal
			}
		}
		if vitessApplyIsInstant && state.IsState(t.State, state.Task.Completed) {
			tp.PercentComplete = 100
		}

		// When per-shard rows are persisted, the table headline (rows, percent,
		// ETA) is the aggregate of those rows — computed at read time so a reader
		// that does not poll the engine is correct.
		storedForTable := storedShards[progressTableKey(t.Namespace, t.TableName)]
		if len(storedForTable) > 0 {
			rowsCopied, rowsTotal, etaSeconds, percent := aggregateStoredShards(storedForTable)
			tp.RowsCopied = rowsCopied
			tp.RowsTotal = rowsTotal
			tp.EtaSeconds = etaSeconds
			tp.PercentComplete = percent
		}

		// The per-shard breakdown renders from those persisted rows — stored is
		// the single read surface, never the live engine result.
		tp.Shards = shardProgressProto(storedForTable)

		tables = append(tables, tp)
	}

	// Derive overall state from ALL tasks in this apply.
	// If tasks are all pending, check the apply record for a more specific state
	// (e.g., preparing_branch, creating_deploy_request during PlanetScale setup).
	overallState := deriveOverallState(currentApplyTasks)
	// For Vitess setup phases, the apply record has a more specific state
	// (preparing_branch, applying_branch_changes, creating_deploy_request)
	// than what task states alone can derive. Check the apply record when
	// tasks are still pending or when the overall state doesn't yet reflect
	// real progress (e.g., engine returns "running" during setup).
	//
	// An answer scoped to one operation reads that operation's row instead:
	// the apply record is the whole apply's verdict, and a sibling member's
	// failure there must not read as this member's.
	if scopedOp != nil {
		overallState = recordedStateOverride(overallState, scopedOp.State)
	} else if applyRec, err := reads.recordedApply(ctx, c); err == nil && applyRec != nil {
		if overridden := recordedStateOverride(overallState, applyRec.State); overridden != overallState {
			c.logger.Debug("Progress: overriding task-derived state with the apply record",
				"task_derived", overallState, "apply_record", applyRec.State)
			overallState = overridden
		}
	}

	// If no error from engine, check stored task errors (for restart recovery)
	if errorMessage == "" {
		for _, t := range currentApplyTasks {
			if (t.State == state.Task.Failed || t.State == state.Task.FailedRetryable) && t.ErrorMessage != "" {
				errorMessage = t.ErrorMessage
				break
			}
		}
	}

	// Clamp per-table status to match overall state. Engine per-table progress
	// can report individual table work as completed while the grouped apply is
	// still in revert window.
	if state.IsState(overallState, state.Apply.RevertWindow) {
		for _, tp := range tables {
			if state.IsState(tp.Status, state.Apply.Completed) {
				tp.Status = state.Apply.RevertWindow
			}
		}
	}

	resp := &ternv1.ProgressResponse{
		State:        storageStateToProto(overallState),
		Engine:       c.protoEngine(), // default from client config
		Tables:       tables,
		Summary:      summary,
		ErrorMessage: errorMessage,
		// Every task row carries its copies, so an empty list on a table
		// means its statement moved nothing.
		ReportsMovedCopies: true,
	}
	resp.MovesHonorPendingDropFence = c.movesHonorPendingDropFence(ctx, reads, tasks)
	if scopedOp != nil {
		resp.ApplyOperationId = applyOperationID
		resp.ApplyState = storageStateToProto(apply.State)
		neverStarts, err := c.operationNeverStarts(ctx, scopedOp, apply)
		if err != nil {
			return nil, err
		}
		resp.OperationNeverStarts = neverStarts
	}

	// Surface the engine's display metadata (e.g. PlanetScale branch_name,
	// deploy_request_url, is_instant) on the response so the renderer reads it
	// from the progress projection rather than an engine-specific side table.
	for k, v := range engineMetadata {
		if resp.Metadata == nil {
			resp.Metadata = make(map[string]string, len(engineMetadata))
		}
		resp.Metadata[k] = v
	}

	// Populate apply_id and engine from the apply record.
	// The apply record's engine is the source of truth (set at apply creation time).
	if apply, err := reads.recordedApply(ctx, c); err == nil && apply != nil {
		resp.ApplyId = apply.ApplyIdentifier
		settled, err := c.progressSettledRequests(ctx, reads, "progress: serving an apply without its settled control requests. A rejected command stays invisible to the accepting plane until the next poll", apply.LogAttrs())
		if err != nil {
			return nil, err
		}
		resp.SettledControlRequests = settled
		if eng, err := engineNameToProto(apply.Engine); err != nil {
			return nil, fmt.Errorf("invalid engine on apply %s: %w", apply.ApplyIdentifier, err)
		} else {
			resp.Engine = eng
		}
		opts := storage.ParseApplyOptions(apply.Options)
		if opts.Branch != "" {
			resp.Metadata = ensureMetadata(resp.Metadata)
			resp.Metadata["existing_branch"] = opts.Branch
		}

		// During branch setup phases, include the latest event message so the
		// CLI can show what's happening instead of a static spinner. The detail is
		// a display hint, so a failed read answers without it instead of failing
		// the whole progress read.
		if state.IsState(overallState, state.Apply.PreparingBranch, state.Apply.ApplyingBranchChanges, state.Apply.CreatingDeployRequest) {
			latestLogs, err := c.storage.ApplyLogs().GetRecentByApply(ctx, apply.ID, 1)
			switch {
			case err != nil:
				c.logger.Warn("progress: serving a branch setup phase without its latest event message; the CLI shows the phase's default label until a later poll reads it",
					append(apply.LogAttrs(), "error", err)...)
			case len(latestLogs) > 0:
				resp.Metadata = ensureMetadata(resp.Metadata)
				resp.Metadata["status_detail"] = latestLogs[0].Message
			}
		}
	}

	return resp, nil
}

// MaxLogsLimit is the most entries one Logs read returns; a larger request is
// served the cap's worth of newest entries instead of failing. Readers that
// over-fetch to detect older history must keep the extra entry within this
// cap: a request past it comes back exactly at the cap, and the probe entry
// is the one clamped away.
const MaxLogsLimit = 1000

func (c *LocalClient) Logs(ctx context.Context, req *ternv1.LogsRequest) (*ternv1.LogsResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("logs request is required")
	}
	if req.ApplyId == "" {
		return nil, fmt.Errorf("apply_id is required")
	}
	limit := int(req.Limit)
	if limit <= 0 {
		limit = 50
	}
	if limit > MaxLogsLimit {
		limit = MaxLogsLimit
	}
	apply, err := c.storage.Applies().GetByApplyIdentifier(ctx, req.ApplyId)
	if err != nil {
		return nil, fmt.Errorf("get apply %s for logs: %w", req.ApplyId, err)
	}
	if apply == nil {
		return nil, fmt.Errorf("get apply %s for logs: %w", req.ApplyId, storage.ErrApplyNotFound)
	}
	operationIDs, err := c.logOperationsFor(ctx, apply, req.Target, req.Shard)
	if err != nil {
		return nil, err
	}
	logs, err := c.storage.ApplyLogs().List(ctx, storage.ApplyLogFilter{ApplyID: apply.ID, OperationIDs: operationIDs, Limit: limit})
	if err != nil {
		return nil, fmt.Errorf("get recent logs for apply %s: %w", req.ApplyId, err)
	}
	resp := &ternv1.LogsResponse{ApplyId: req.ApplyId, Target: req.Target, Shard: req.Shard, Logs: make([]*ternv1.ApplyLog, 0, len(logs))}
	for _, log := range logs {
		entry := &ternv1.ApplyLog{Id: log.ID, Level: log.Level, EventType: log.EventType, Source: log.Source, Message: log.Message, OldState: log.OldState, NewState: log.NewState, MetadataJson: log.Metadata, CreatedAt: log.CreatedAt.UTC().Format(time.RFC3339Nano)}
		if log.TaskID != nil {
			entry.TaskId = log.TaskID
		}
		resp.Logs = append(resp.Logs, entry)
	}
	return resp, nil
}

// logOperationsFor returns the operations whose logs a Logs read for target
// and shard covers. One data-plane apply can drive several targets of a
// rollout, and every shard of a sharded target, and a read for one of them must
// return its entries, not the whole apply's: the caller renders one section per
// target, so an unscoped read would repeat every target's lines under each. It
// returns nil, an unscoped read, when neither is named. A named target or shard
// the apply has no operation on is an error, never an empty read that looks
// like a quiet target or shard; the one exception is a single-target apply that
// records its target under another name.
func (c *LocalClient) logOperationsFor(ctx context.Context, apply *storage.Apply, target, shard string) ([]int64, error) {
	if target == "" && shard == "" {
		return nil, nil
	}
	ops, err := c.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("list operations of apply %s for logs of target %q shard %q: %w", apply.ApplyIdentifier, target, shard, err)
	}
	var operationIDs []int64
	if target != "" {
		operationIDs, ops, err = c.logOperationsOnTarget(apply, ops, target)
		if err != nil {
			return nil, err
		}
	}
	if shard == "" {
		return operationIDs, nil
	}
	if operationIDs = storage.LogOperationsOnShard(ops, shard); len(operationIDs) > 0 {
		return operationIDs, nil
	}
	where := "apply " + apply.ApplyIdentifier
	if target != "" {
		where = fmt.Sprintf("target %s of apply %s", target, apply.ApplyIdentifier)
	}
	shards := storage.DistinctOperationShards(ops)
	if len(shards) == 0 {
		return nil, fmt.Errorf("%s runs no per-shard operations, so it has no log for shard %s: %w", where, shard, ErrLogsShardNotInApply)
	}
	return nil, fmt.Errorf("%s has no operation on shard %s, only on %s: %w", where, shard, strings.Join(shards, ", "), ErrLogsShardNotInApply)
}

// logOperationsOnTarget narrows ops to target's, returning their IDs and the
// operations themselves so a shard read can narrow further.
func (c *LocalClient) logOperationsOnTarget(apply *storage.Apply, ops []*storage.ApplyOperation, target string) ([]int64, []*storage.ApplyOperation, error) {
	if onTarget := storage.OperationsOnTarget(ops, target); len(onTarget) > 0 {
		return storage.LogOperationsOnTarget(onTarget, target), onTarget, nil
	}
	targets := storage.DistinctOperationTargets(ops)
	if len(targets) > 1 {
		return nil, nil, fmt.Errorf("apply %s has no operation on target %s, only on %s: %w", apply.ApplyIdentifier, target, strings.Join(targets, ", "), ErrLogsTargetNotInApply)
	}
	// A remote apply that drives one target holds only that target's log, and
	// a single-target dispatch may record its target under another name than
	// the caller's (the database name when the request named none), so every
	// operation listed here is the target's. The IDs stay explicit for the
	// reason LogOperationsOnTarget gives: an operation that joins the apply
	// after this listing belongs to another target.
	if len(ops) > 0 {
		c.logger.Debug("logs read for a target the single-target apply records under another name; serving its listed operations",
			append(apply.LogAttrs(), "target", target, "recorded_targets", targets)...)
		listed := make([]int64, 0, len(ops))
		for _, op := range ops {
			listed = append(listed, op.ID)
		}
		return listed, ops, nil
	}
	// An apply with no recorded operation has no operation to scope by, and its
	// entries name none, so its whole log is the answer.
	c.logger.Debug("logs read for a target on an apply with no recorded operation; serving its whole log",
		append(apply.LogAttrs(), "target", target)...)
	return nil, ops, nil
}

// loadStoredShardsByTable loads the persisted per-shard rows for an apply's
// operations, grouped by (namespace, table), so the progress response renders
// the per-shard breakdown from storage. It is Vitess-only (other engines have no
// shard rows). A load error for one operation is logged and skipped, keeping the
// rows already loaded for other operations; tables whose rows could not be
// loaded render an empty breakdown until the next successful load rather than
// failing the whole response.
func (c *LocalClient) loadStoredShardsByTable(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) map[string][]*storage.Task {
	if c.config.Type != storage.DatabaseTypeVitess {
		return nil
	}
	byTable := map[string][]*storage.Task{}
	seenOps := map[int64]bool{}
	for _, t := range tasks {
		if t.ApplyOperationID == nil || seenOps[*t.ApplyOperationID] {
			continue
		}
		seenOps[*t.ApplyOperationID] = true
		shardTasks, err := c.storage.Tasks().GetShardProgressByApplyOperationID(ctx, *t.ApplyOperationID)
		if err != nil {
			c.logger.Warn("operation's per-shard breakdown will be empty this poll: failed to load its persisted shard rows",
				"apply_id", apply.ApplyIdentifier, "apply_operation_id", *t.ApplyOperationID, "error", err)
			continue
		}
		for _, st := range shardTasks {
			key := progressTableKey(st.Namespace, st.TableName)
			byTable[key] = append(byTable[key], st)
		}
	}
	return byTable
}

// progressSettledRequests reads the apply's settled control requests for a
// progress response. A failed read is logged as an error and the response is
// served without them, since they are advisory and the next poll reads them
// again. When the caller hung up, gRPC cancelled the read and nobody will
// receive a response, so the read error is returned instead of building one.
func (c *LocalClient) progressSettledRequests(ctx context.Context, reads *progressReads, msg string, attrs []any) ([]*ternv1.SettledControlRequest, error) {
	settled, err := reads.settledControlRequests(ctx, c)
	if err == nil {
		return settled, nil
	}
	attrs = append(attrs, "error", err)
	if errors.Is(ctx.Err(), context.Canceled) {
		c.logger.Debug("progress: the caller hung up while its settled control requests were being read, so no response is built", attrs...)
		return nil, fmt.Errorf("read settled control requests after the caller hung up: %w", err)
	}
	c.logger.Error(msg, attrs...)
	return nil, nil
}

// settledControlRequests projects the apply's terminal control requests onto the
// progress response. A control RPC is accepted when the request is queued, not
// when it takes effect, so this is how the plane that accepted one learns
// whether the operation actually landed — without it, a rejection recorded here
// never leaves this plane.
//
// Callers on the progress path degrade rather than propagate: the field is
// advisory, and the same settled rows are reported on every poll until the
// operator retries the operation, so a failed load costs one tick of notice and
// self-heals. Failing the RPC instead would throw away the state and task
// progress the caller drives the apply from, over a field it only displays.
func (c *LocalClient) settledControlRequests(ctx context.Context, apply *storage.Apply) ([]*ternv1.SettledControlRequest, error) {
	controlStore := c.storage.ControlRequests()
	if controlStore == nil {
		return nil, fmt.Errorf("control request store is not available for apply %s", apply.ApplyIdentifier)
	}
	requests, err := controlStore.ListSettled(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("load settled control requests for apply %s: %w", apply.ApplyIdentifier, err)
	}
	settled := make([]*ternv1.SettledControlRequest, 0, len(requests))
	for _, req := range requests {
		entry := &ternv1.SettledControlRequest{
			Operation:    string(req.Operation),
			Status:       string(req.Status),
			ErrorMessage: req.ErrorMessage,
			RequestedBy:  req.RequestedBy,
		}
		if req.CompletedAt != nil {
			entry.SettledAt = req.CompletedAt.UTC().Format(time.RFC3339)
		}
		settled = append(settled, entry)
	}
	return settled, nil
}

// selectProgressTask picks the task whose state stands for the apply's, so
// progress shows the task that is actually executing. An active task wins
// (running, waiting for cutover, cutting over and the like), then a stopped
// one, then a pending one, then the latest terminal one. It returns nil for
// no tasks.
func (c *LocalClient) selectProgressTask(tasks []*storage.Task) *storage.Task {
	var best *storage.Task
	bestRank := progressTaskUnranked
	for _, t := range tasks {
		rank := c.progressTaskRank(t)
		if rank == progressTaskActive {
			return t
		}
		if rank < bestRank {
			best, bestRank = t, rank
		}
	}
	return best
}

// progressTaskRank orders a task's state for selectProgressTask, best first.
type progressTaskRank int

const (
	progressTaskActive progressTaskRank = iota
	progressTaskStopped
	progressTaskPending
	progressTaskLatest
	progressTaskUnranked
)

// activeProgressTaskStates are the states of a task that is running or waiting
// on its own work, which progress prefers over every other task.
var activeProgressTaskStates = map[string]bool{
	state.Task.Running:           true,
	state.Task.CatchingUp:        true,
	state.Task.Checksumming:      true,
	state.Task.PostChecksum:      true,
	state.Task.WaitingForCutover: true,
	state.Task.Recovering:        true,
	state.Task.CuttingOver:       true,
	state.Task.RevertWindow:      true,
}

// progressTaskRank ranks one task. A stopped task can be resumed, so it ranks
// above a pending one. A task in a state this release does not know still
// ranks with the terminal ones, so its engine context is not lost.
func (c *LocalClient) progressTaskRank(t *storage.Task) progressTaskRank {
	switch {
	case activeProgressTaskStates[t.State]:
		return progressTaskActive
	case t.State == state.Task.Stopped:
		return progressTaskStopped
	case t.State == state.Task.Pending:
		return progressTaskPending
	case state.IsTerminalTaskState(t.State):
		return progressTaskLatest
	default:
		c.logger.Warn("unexpected task state in progress", "task_id", t.TaskIdentifier, "state", t.State)
		return progressTaskLatest
	}
}

// loadStoredProgressMetadata reads the operation's durable progress display
// metadata. Vitess resume metadata is overlaid last because its established
// display keys remain authoritative when both sources contain the same key.
//
// The metadata carries the window a stopped change can be resumed in, which
// the control plane copies before it completes a stop (CO-12). A read that
// fails to load the operation returns its error, so the response is not served
// as stopped with no window: the control plane would read that as "no window"
// and clear the one it stored. A task with no operation, or an operation row
// that does not exist, is served without metadata, as an older plane serves it.
func (c *LocalClient) loadStoredProgressMetadata(ctx context.Context, reads *progressReads, task *storage.Task) (map[string]string, error) {
	operationID, err := applyOperationIDForTask(task)
	if err != nil {
		c.logger.Debug("progress: no apply operation for display metadata", "task_id", task.TaskIdentifier, "error", err)
		return nil, nil
	}
	op, err := reads.operation(ctx, c, operationID)
	if err != nil {
		return nil, fmt.Errorf("load apply_operation %d for task %s progress metadata: %w", operationID, task.TaskIdentifier, err)
	}
	if op == nil {
		c.logger.Debug("progress: no apply operation for stored metadata", "task_id", task.TaskIdentifier, "apply_operation_id", operationID)
		return nil, nil
	}
	metadata, err := op.ParseProgressMetadata()
	if err != nil {
		c.logger.Warn("progress response will omit persisted progress fields: failed to decode progress metadata",
			"task_id", task.TaskIdentifier, "apply_operation_id", operationID, "error", err)
		metadata = make(map[string]string)
	}
	if c.config.Type == storage.DatabaseTypeVitess && op.EngineResumeMetadata != "" {
		display, err := PSDisplayMetadata(op.EngineResumeMetadata)
		if err != nil {
			c.logger.Warn("progress response will omit Vitess resume display fields: failed to decode engine resume state",
				"task_id", task.TaskIdentifier, "apply_operation_id", operationID, "error", err)
			return metadata, nil
		}
		maps.Copy(metadata, display)
	}
	return metadata, nil
}

// aggregateStoredShards computes a table's headline figures from its persisted
// per-shard rows — the per-table number is computed at read time, never stored.
// Rows are summed (a completed shard's copied count is clamped up to its total,
// since row counts can lag concurrent inserts), ETA is when the slowest shard
// finishes (presentation.ShardedTableETA), as the PR comment reads it, and
// percent is derived from the summed rows.
func aggregateStoredShards(shards []*storage.Task) (rowsCopied, rowsTotal, etaSeconds int64, percent int32) {
	copies := make([]presentation.ShardCopy, 0, len(shards))
	for _, sh := range shards {
		rowsTotal += sh.RowsTotal
		copied := sh.RowsCopied
		if state.IsState(sh.State, state.Task.Completed) && sh.RowsTotal > 0 && copied < sh.RowsTotal {
			copied = sh.RowsTotal
		}
		rowsCopied += copied
		copies = append(copies, presentation.ShardCopy{RowsCopied: sh.RowsCopied, RowsTotal: sh.RowsTotal, ETASeconds: int64(sh.ETASeconds), Throttled: sh.Throttled})
	}
	if rowsTotal > 0 {
		percent = int32(min(rowsCopied*100/rowsTotal, 100))
	}
	return rowsCopied, rowsTotal, presentation.ShardedTableETA(copies), percent
}

// shardProgressProto renders a table's per-shard breakdown from the persisted
// shard rows — the durable read-model the operator's lease-held drive maintains.
// Stored state is the single read surface: the breakdown is never read from the
// live engine result. Before the drive's first write-through (or while a load
// failed) there are no rows yet and the breakdown is empty until the drive
// catches up.
func shardProgressProto(stored []*storage.Task) []*ternv1.ShardProgress {
	if len(stored) == 0 {
		return nil
	}
	out := make([]*ternv1.ShardProgress, len(stored))
	for i, s := range stored {
		out[i] = &ternv1.ShardProgress{
			Shard:           s.Shard,
			Status:          state.NormalizeShardStatus(s.State),
			RowsCopied:      s.RowsCopied,
			RowsTotal:       s.RowsTotal,
			EtaSeconds:      int64(s.ETASeconds),
			CutoverAttempts: int32(s.CutoverAttempts),
		}
	}
	return out
}

// taskStateWithNoBackwardProgress applies the engine -> task -> apply ordering:
// raw engine progress is first translated into a canonical task state, but a
// stale engine poll cannot move a stored task back to an earlier phase. This
// happens after restarts and terminal races where durable task storage is ahead
// of a lagging per-table progress snapshot.
func taskStateWithNoBackwardProgress(storedTaskState, engineTaskState string) string {
	storedTaskState = state.NormalizeTaskStatus(storedTaskState)
	engineTaskState = state.NormalizeTaskStatus(engineTaskState)

	// A terminal stored task is already the durable final answer.
	if state.IsTerminalTaskState(storedTaskState) {
		return storedTaskState
	}

	// Terminal engine results, stopped tasks, and retryable failures are real
	// outcomes from the current engine poll and can advance active storage.
	if state.IsTerminalTaskState(engineTaskState) ||
		state.IsState(engineTaskState, state.Task.Stopped, state.Task.FailedRetryable) {
		return engineTaskState
	}

	// Recovering is a temporary operator-owned wrapper while an engine reattaches
	// after restart. Recovery starts only after storage had already reached
	// waiting_for_cutover, so row-copy progress during reattach must not move
	// storage backward to running. Row counters can still be displayed from live
	// engine progress while the durable state stays cutover-blocking.
	if isRecoveryState(storedTaskState) && recoveryCompleteWithEngineState(engineTaskState) {
		return engineTaskState
	}

	// Vitess deferred deploy reports running during deploy-request setup, then
	// waiting_for_deploy once the request is ready for an operator start. That is
	// forward progress even though the generic rank order treats running as later.
	if state.IsState(storedTaskState, state.Task.Running) && state.IsState(engineTaskState, state.Task.WaitingForDeploy) {
		return engineTaskState
	}

	// Operator/control-owned states block stale active engine progress.
	if blocksActiveEngineProgress(storedTaskState) {
		return storedTaskState
	}

	engineProgressRank, engineProgressRanked := activeTaskProgressRank(engineTaskState)
	storedProgressRank, storedProgressRanked := activeTaskProgressRank(storedTaskState)

	// Unknown future canonical task states should not be ordered implicitly.
	if !engineProgressRanked || !storedProgressRanked {
		return storedTaskState
	}

	// For ordinary active phases, never let storage/display move backward.
	if engineProgressRank < storedProgressRank {
		return storedTaskState
	}
	return engineTaskState
}

// blocksActiveEngineProgress identifies durable operator/control states that
// should not be overwritten by a stale active engine poll. For example, a user
// can stop a task while the engine still reports running for a short window, or
// the operator can mark a task failed_retryable before a retry claims it.
func blocksActiveEngineProgress(taskState string) bool {
	return state.IsState(taskState, state.Task.Stopped, state.Task.FailedRetryable)
}

func isRecoveryState(taskState string) bool {
	return state.IsState(taskState, state.Task.Recovering)
}

func recoveryCompleteWithEngineState(taskState string) bool {
	return state.IsState(taskState,
		state.Task.WaitingForCutover,
	)
}

// activeTaskProgressRank orders ordinary active task phases. Terminal states
// and operator/control-owned states are handled before this helper, so new
// task states must be consciously assigned to one of those policies.
func activeTaskProgressRank(taskState string) (int, bool) {
	switch state.NormalizeTaskStatus(taskState) {
	case state.Task.Pending:
		return 0, true
	case state.Task.WaitingForDeploy:
		return 1, true
	case state.Task.Running:
		return 2, true
	case state.Task.CatchingUp:
		// Row copy is done; the engine is applying the changeset accumulated
		// from the binlog during the copy. Ranks after Running and before
		// Checksumming — the verification that follows this first drain — so a
		// later poll never regresses the table to a plain copy.
		return 3, true
	case state.Task.Checksumming:
		// Row copy is done; the engine is verifying the copied data. Ranks after
		// CatchingUp and before PostChecksum — the second drain that follows
		// the verification — so a later poll never regresses a checksumming table
		// to an earlier phase.
		return 4, true
	case state.Task.PostChecksum:
		// The verification passed and the engine is applying the changes that
		// accumulated while it ran. Ranks after Checksumming so a stale
		// checksum poll never rewinds the table into a verification that already
		// finished, and before WaitingForCutover — the phase the table moves
		// through next.
		return 5, true
	case state.Task.WaitingForCutover:
		return 6, true
	case state.Task.CuttingOver:
		return 7, true
	case state.Task.RevertWindow:
		return 8, true
	case state.Task.Reverting:
		// Undoing the change after the revert window; ranks after RevertWindow so
		// a reverting table never regresses to the resumable-window phase.
		return 9, true
	default:
		return 0, false
	}
}

func ensureMetadata(m map[string]string) map[string]string {
	if m == nil {
		return make(map[string]string)
	}
	return m
}

// dsnLogAttrs returns slog key/value attributes describing a target DSN using
// only non-sensitive fields (network address and database name). The DSN
// password and raw DSN string are never included, so these attributes are safe
// to emit in logs. If the DSN cannot be parsed, the attributes record that
// parsing failed without echoing any part of the DSN, since a parse error
// message can contain fragments of the credential-bearing string.
func dsnLogAttrs(dsn string) []any {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		return []any{"target_dsn_parsed", false}
	}
	return []any{
		"target_addr", cfg.Addr,
		"target_db", cfg.DBName,
	}
}

// pendingDropsDisabled reports whether this client drops tables outright rather
// than quarantining them in the pending drops database.
//
// The quarantine is opt-in: a deployment turns it on with the pending_drops
// metadata key, and anything else, including an absent key, drops the table
// outright. Quarantining is only safe for a deployment whose control plane
// expires the copies, because a quarantine nothing empties grows on the target
// server forever, so an embedder that never states the intent must not inherit
// it.
func pendingDropsDisabled(metadata map[string]string) bool {
	return metadata["pending_drops"] != "true"
}

// movesHonorPendingDropFence reports whether every driver that can move the
// apply's dropped tables now honors a settle's fence. It needs positive
// evidence: the tasks include a drop on an engine with a quarantine, a driver
// holds the apply or a drop task's operation, every lease holder runs in an
// operator process whose live row says its drivers honor the fence, and no
// live operator says they do not. An operator from a release that writes no
// row, a lease holder whose process has no live row, an apply no driver
// holds, and a failed read all answer false. False only makes the caller wait
// for the task to end instead of fencing it.
//
// True is a snapshot of this poll. An operator that deregistered while a
// drive it abandoned still runs, or whose first heartbeat failed, has no
// row, so its drivers answer false only while they hold a lease this poll
// reads. A rollback to a release that ignores the fence after this poll is
// not seen until the next one, so a caller fences only on the poll it acts
// on.
func (c *LocalClient) movesHonorPendingDropFence(ctx context.Context, reads *progressReads, tasks []*storage.Task) bool {
	apply := reads.apply
	if _, ok := c.getEngine().(engine.PendingDropQuarantine); !ok {
		c.logger.Debug("the target's engine has no pending drops quarantine, so progress reports that moves do not honor the fence", apply.LogAttrs()...)
		return false
	}
	drops := dropTasks(tasks)
	if len(drops) == 0 {
		c.logger.Debug("the apply has no drop task, so progress reports that moves do not honor the pending drops fence", apply.LogAttrs()...)
		return false
	}
	owners, err := c.dropLeaseOwners(ctx, reads, drops)
	if err != nil {
		c.logger.Warn("could not read the operations of the apply's drop tasks, so progress reports that moves do not honor the pending drops fence; a settle waits for the task to end instead of fencing it",
			append(apply.LogAttrs(), "error", err)...)
		return false
	}
	if len(owners) == 0 {
		c.logger.Debug("no driver holds the apply or its drop tasks, so progress reports that moves do not honor the pending drops fence", apply.LogAttrs()...)
		return false
	}
	live, err := c.storage.DriverPools().ListLive(ctx)
	if err != nil {
		c.logger.Warn("could not read the live operators, so progress reports that moves do not honor the pending drops fence; a settle waits for the task to end instead of fencing it",
			append(apply.LogAttrs(), "error", err)...)
		return false
	}
	honoring := make(map[string]bool, len(live))
	for _, server := range live {
		if !server.MovesHonorPendingDropFence {
			c.logger.Debug("a live operator predates the pending drops fence, so progress reports that moves do not honor it",
				append(apply.LogAttrs(), "server_id", server.ServerID)...)
			return false
		}
		if process := storage.LeaseOwnerProcessOf(server.ServerID); process != "" {
			honoring[process] = true
		}
	}
	for _, owner := range owners {
		if !honoring[storage.LeaseOwnerProcessOf(owner)] {
			c.logger.Debug("a driver holding the apply runs in a process with no live operator row that honors the pending drops fence, so progress reports that moves do not honor it",
				append(apply.LogAttrs(), "lease_owner", owner)...)
			return false
		}
	}
	return true
}

// dropTasks returns the tasks that drop a table.
func dropTasks(tasks []*storage.Task) []*storage.Task {
	var drops []*storage.Task
	for _, task := range tasks {
		if ddl.OpToStatementType(task.DDLAction) == ddl.StatementDropTable {
			drops = append(drops, task)
		}
	}
	return drops
}

// dropLeaseOwners returns the lease owners of the apply and of each drop
// task's operation: every driver that can be running one of those drops now.
func (c *LocalClient) dropLeaseOwners(ctx context.Context, reads *progressReads, drops []*storage.Task) ([]string, error) {
	var owners []string
	if reads.apply.LeaseOwner != "" {
		owners = append(owners, reads.apply.LeaseOwner)
	}
	seen := make(map[int64]bool)
	for _, task := range drops {
		if task.ApplyOperationID == nil || seen[*task.ApplyOperationID] {
			continue
		}
		seen[*task.ApplyOperationID] = true
		op, err := reads.operation(ctx, c, *task.ApplyOperationID)
		if err != nil {
			return nil, fmt.Errorf("read apply operation %d of drop task %s: %w", *task.ApplyOperationID, task.TaskIdentifier, err)
		}
		if op != nil && op.LeaseOwner != "" {
			owners = append(owners, op.LeaseOwner)
		}
	}
	return owners, nil
}

// operationNeverStarts reports whether op will never run: no driver has ever
// claimed it, and its apply has settled, so no driver will claim it now. A
// halted rollout settles with the members it never reached left pending. The
// answer reads the operation row rather than its tasks, since a claimed
// operation whose drive has not yet advanced a task still has pending tasks.
// A stopped apply has not settled: starting it again starts its pending
// members.
//
// A claim that selected op before the apply settled can still start it after
// the read that found it pending, so a pending answer is confirmed by reading
// the row again under its lock, which waits for any such claim to commit. Once
// that read finds the row unstarted, no later claim can start it, since every
// claim refuses an operation of a settled apply.
func (c *LocalClient) operationNeverStarts(ctx context.Context, op *storage.ApplyOperation, apply *storage.Apply) (bool, error) {
	if !operationUnstartedInSettledApply(op, apply) {
		return false, nil
	}
	confirmed, err := c.storage.ApplyOperations().GetLocked(ctx, op.ID)
	if err != nil {
		return false, fmt.Errorf("confirm apply_operation %d of settled apply %s has not started: %w", op.ID, apply.ApplyIdentifier, err)
	}
	if confirmed == nil {
		return false, fmt.Errorf("confirm apply_operation %d of settled apply %s has not started: %w", op.ID, apply.ApplyIdentifier, storage.ErrApplyOperationNotFound)
	}
	if !operationUnstartedInSettledApply(confirmed, apply) {
		c.logger.Info("progress: an operation of a settled apply was started by a claim in flight when it was first read; it is not reported as never starting",
			append(confirmed.LogAttrs(), "apply_state", apply.State)...)
		return false, nil
	}
	return true, nil
}

// operationUnstartedInSettledApply reports whether op has never been claimed
// while its apply has settled.
func operationUnstartedInSettledApply(op *storage.ApplyOperation, apply *storage.Apply) bool {
	if !state.IsState(op.State, state.ApplyOperation.Pending) || op.StartedAt != nil || op.LeaseOwner != "" {
		return false
	}
	return state.IsState(apply.State, state.SettledApplyStates...)
}
