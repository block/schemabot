package tern

// gRPC Mode
//
// In gRPC mode, SchemaBot delegates schema change execution to a remote Tern
// service. This is useful for deployments where:
//
//   - The database is in a different network/VPC than SchemaBot
//   - You want to run Tern with different credentials or permissions
//   - You need to scale Tern services independently of SchemaBot
//
// # Architecture
//
// In gRPC mode:
//
//	┌──────────────┐         gRPC          ┌──────────────┐
//	│  SchemaBot   │ ───────────────────▶  │  Tern Server │
//	│              │                       │              │
//	│ • Routes     │                       │ • Has DB     │
//	│   requests   │                       │   configs    │
//	│ • Tracks     │                       │ • Runs       │
//	│   progress   │                       │   Spirit     │
//	└──────────────┘                       └──────────────┘
//
// SchemaBot only needs gRPC endpoint addresses in its config—database
// connection details (DSN, credentials) are configured on the Tern server.
//
// # Configuration
//
// SchemaBot config (only endpoints, no database details):
//
//	tern_deployments:
//	  default:
//	    staging: "tern-staging:9090"
//	    production: "tern-production:9090"
//
// The Tern server has the actual database configs (DSN, credentials, etc.)
// in its own configuration file.
//
// # Comparison with Local Mode
//
// Local mode (databases config):
//   - SchemaBot has full database configs (DSN, type, credentials)
//   - Uses LocalClient which connects directly to databases
//   - Single binary deployment—no separate Tern service
//
// gRPC mode (tern_deployments config):
//   - SchemaBot only knows gRPC endpoint addresses
//   - Uses GRPCClient which delegates to remote Tern servers
//   - Separate Tern services with their own database configs
//
// # Responsibilities
//
// Even in gRPC mode, SchemaBot still manages:
//   - Apply lifecycle tracking in its storage (for history, UI)
//   - Heartbeats to maintain lease on applies
//   - Progress polling from remote Tern
//
// The remote Tern server handles:
//   - Database connections and credentials
//   - Running Spirit or other schema change engines
//   - Actual schema change execution
//
// # external_id and apply_identifier
//
// These are intentionally different in gRPC mode:
//
//   - apply_identifier: SchemaBot's own UUID (e.g. "apply-abc123"), returned
//     to HTTP callers and used in all SchemaBot API endpoints.
//   - external_id: Tern's apply_id (the remote engine's apply identifier), used in all
//     gRPC calls to the remote Tern (Progress, Stop, Start, Cutover, etc.).
//
// gRPC mode progress flow after operator dispatch:
//
//	CLI/caller
//	    │ apply_identifier="apply-abc123"
//	    ▼
//	SchemaBot HTTP API
//	    │ storage lookup → external_id="tern-42"
//	    ▼
//	GRPCClient.Progress(ApplyId: "tern-42")
//	    │
//	    ▼
//	Remote Tern
//	    │ looks up apply by id=42
//	    ▼
//	ProgressResponse
//
// The API layer generates apply_identifier as a SchemaBot UUID when it queues
// the apply. The operator later dispatches the queued apply to remote Tern and
// stores Tern's ApplyId as external_id. Apply-scoped HTTP handlers load the
// stored apply row and send external_id to Tern when it is present.
//
// In local mode, LocalClient runs in the same process and writes to the same
// database as the API layer. There is no remote Tern ID, so apply-scoped HTTP
// handlers send the SchemaBot apply_identifier to LocalClient.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/panicsafe"
	"github.com/block/schemabot/pkg/proto/ternconv"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

const (
	grpcProgressPollInterval       = 500 * time.Millisecond
	maxGRPCProgressPollErrorStreak = 10
	// grpcDriveHeartbeatInterval is how often a gRPC drive renews its lease.
	grpcDriveHeartbeatInterval = 10 * time.Second
)

var grpcStoppedAfterStartGracePeriod = 30 * time.Second

// GRPCClient implements Client using gRPC.
// It delegates execution to a remote Tern service but SchemaBot still manages
// the apply lifecycle (storage, heartbeats, progress tracking).
//
// See package-level documentation for details on gRPC mode architecture.
type GRPCClient struct {
	conn              *grpc.ClientConn
	client            ternv1.TernClient
	guardedPlanConn   *grpc.ClientConn
	guardedPlanClient ternv1.TernClient
	changeEventApp    func(database string) string
	address           string          // dial address for logging/debugging
	storage           storage.Storage // SchemaBot's storage for apply/task management
	logger            *slog.Logger    // base logger; drives bind apply identity via applyLogger

	// closeOnce makes Close run once; closeErr is what it returned.
	closeOnce sync.Once
	closeErr  error

	// Observer support — same pattern as LocalClient.
	// For GRPCClient, the observer is notified by the local progress poller,
	// not by the remote engine.
	observerMu      sync.RWMutex
	observers       map[int64]*observerRegistration
	pendingObserver ProgressObserver
	// observerPollInterval overrides the observer notification cadence; zero
	// selects the production default. Tests set a short interval so poll-loop
	// behavior is observable without real-time waits.
	observerPollInterval time.Duration
	// observerHandoffGrace overrides how long the poller holds a stop back
	// from an observer registered during the stop's terminal update; zero
	// selects defaultObserverHandoffGrace.
	observerHandoffGrace time.Duration

	// controlSendGate throttles retransmission of pending stop/cancel control
	// requests to the data plane (see remoteControlResendInterval).
	controlSendGate remoteControlSendGate

	// unrecognizedStatuses reports remote-reported statuses with no task-state
	// mapping at the drive's ingest points. Zero value is ready.
	unrecognizedStatuses unrecognizedStatusReporter

	// cutoverSharesTaken records the cutover request sets this client's drives
	// have sent to their remote apply and how each is sent from then on
	// (remoteCutoverShareSend). The durable request in storage stays the
	// source of truth: after a restart the drive sends its share again, which
	// a data plane that echoes the command id answers with the request it
	// holds or the outcome it settled.
	cutoverSharesTaken sync.Map // cutoverShareKey -> remoteCutoverShareSend

	// progressBatches answers the poll loop's scoped progress polls for
	// operations that share a remote apply with one BatchProgress call per
	// round (see pollRemoteProgress).
	progressBatches remoteProgressBatcher
}

// Compile-time check that GRPCClient implements Client.
var _ Client = (*GRPCClient)(nil)

// Config holds configuration for the gRPC client.
type Config struct {
	// ChangeEventApp resolves the registered app to forward to a remote worker.
	ChangeEventApp func(database string) string

	// Address is the gRPC server address (e.g., "localhost:9090").
	Address string

	// Storage is SchemaBot's storage for apply/task management.
	// Required for ResumeApply to work.
	Storage storage.Storage

	// Logger is the base logger for drive-path logs. Defaults to
	// slog.Default() when nil.
	Logger *slog.Logger

	// MaxRecvMsgBytes bounds a single response message. Zero or negative
	// selects DefaultMaxRecvMsgBytes.
	MaxRecvMsgBytes int
}

// DefaultMaxRecvMsgBytes bounds a single response from a Tern deployment. The
// Tern gRPC server that serve.Run starts applies the same bound to requests,
// since plan and apply requests carry the declared schema and grow the same
// way. Changing it changes both ceilings, and those of embedders that import it.
//
// A pull response carries the canonical CREATE TABLE text for every table in
// every namespace, so its size tracks the schema rather than the request: a
// database with thousands of tables answers with megabytes. gRPC's own default
// is 4 MiB, which is below what the larger schemas in a fleet produce, and the
// resulting ResourceExhausted arrives only after the deployment has already
// read the whole schema — the cost is paid on the target and then discarded,
// and no retry can make the response smaller.
//
// It stays a ceiling rather than an invitation: the response is buffered in
// memory, and a control plane serves every database it routes for, so an
// unbounded limit would let one oversized schema exhaust it. The value clears
// the widest schemas seen in practice with room to spare while keeping that
// bound meaningful. The Tern gRPC server serve.Run starts receives at most this
// much, and the plan-time apply size check measures against it, so a database
// whose apply request outgrows it is refused at plan time (ApplySizeRemedy).
// Raising it is a SchemaBot change, weighed against the API server's write
// timeout, which becomes the real limit well before memory does.
//
// Documented in docs/configuration.md (Connecting through a service mesh or gateway)
// and docs/embedding.md (Lifecycle rules); update both in the same change.
const DefaultMaxRecvMsgBytes = 16 << 20 // 16 MiB

// retryServiceConfig enables client-side retries for idempotent RPCs.
//
// The network path to a remote Tern deployment often crosses proxies and
// service meshes, where connection resets or TLS handshake flaps surface as
// UNAVAILABLE before the request reaches the server. Retrying rides out the
// blip instead of failing the caller's operation.
//
// Only RPCs that are safe to re-send are retried, in two budgets:
//
// Caller-facing reads (PullSchema, Plan, PlanDiff, CompareSchemaFileChange,
// ResolveNamespaces, ListPendingDrops) get a long budget: a
// human or review workflow is waiting on the response, and a data-plane pod
// restart or mesh drain lasts seconds — well past a sub-second budget — so
// these ride out up to roughly fifteen seconds before surfacing UNAVAILABLE.
// (Plan is retry-safe because each attempt produces an independent plan
// record and only the returned plan ID is used.) The budget must stay under
// the API server's 30s response timeout, which bounds these calls end to end.
// gRPC clamps maxAttempts to 5, so raising it further has no effect. During a
// sustained outage a multi-environment auto-plan pays this budget per
// environment (serial Plan + concurrent PlanDiff waves), so the whole flow
// stays within its command timeout only for a handful of environments — the
// exhausted calls fail closed either way.
//
// Fast polls (Progress, BatchProgress, Health, DriverCapacity) keep a
// sub-second budget: Progress and BatchProgress are called on tight drive loops that own their own failure
// handling, Health feeds the remote-deployment outage monitor, which must
// observe an outage promptly rather than ride it out, and DriverCapacity is
// read while apply creation waits on it.
//
// State-changing RPCs (Apply, Cutover, Stop, Cancel, Start, Revert,
// SkipRevert) are intentionally not retried here: re-sending them could
// duplicate work or advance an apply twice, and the operator's durable
// queue already owns redelivery for dispatch failures.
//
// Documented in docs/configuration.md (Connecting through a service mesh or gateway);
// update it in the same change.
const retryServiceConfig = `{
	"methodConfig": [{
		"name": [
			{"service": "tern.v1.Tern", "method": "PullSchema"},
			{"service": "tern.v1.Tern", "method": "Plan"},
			{"service": "tern.v1.Tern", "method": "PlanDiff"},
			{"service": "tern.v1.Tern", "method": "CompareSchemaFileChange"},
			{"service": "tern.v1.Tern", "method": "ResolveNamespaces"},
			{"service": "tern.v1.Tern", "method": "ListPendingDrops"}
		],
		"retryPolicy": {
			"maxAttempts": 5,
			"initialBackoff": "0.5s",
			"maxBackoff": "8s",
			"backoffMultiplier": 3.0,
			"retryableStatusCodes": ["UNAVAILABLE"]
		}
	}, {
		"name": [
			{"service": "tern.v1.Tern", "method": "Progress"},
			{"service": "tern.v1.Tern", "method": "BatchProgress"},
			{"service": "tern.v1.Tern", "method": "Health"},
			{"service": "tern.v1.Tern", "method": "DriverCapacity"}
		],
		"retryPolicy": {
			"maxAttempts": 3,
			"initialBackoff": "0.2s",
			"maxBackoff": "2s",
			"backoffMultiplier": 2.0,
			"retryableStatusCodes": ["UNAVAILABLE"]
		}
	}]
}`

// Default per-RPC deadlines, applied only when the caller's context carries
// none. A driver runs on a context with no deadline while a separate heartbeat
// keeps renewing its lease, so an RPC hung on a black-holed connection would
// hold the apply forever without a peer ever seeing a stale lease. These bounds
// make every call return; they are generous because they are a backstop, not a
// latency target.
const (
	// grpcControlRPCDeadline bounds the polling and control RPCs, which are
	// storage reads or durable control-request writes on the data plane.
	//
	// Documented in docs/configuration.md (Connecting through a service mesh or gateway);
	// update it in the same change.
	grpcControlRPCDeadline = 60 * time.Second

	// grpcHeavyRPCDeadline bounds the RPCs that do engine or live-schema work
	// before they return. A deadline on Apply is an ambiguous dispatch outcome
	// that the driver recovers through the idempotency key.
	//
	// Documented in docs/configuration.md (Connecting through a service mesh or gateway);
	// update it in the same change.
	grpcHeavyRPCDeadline = 5 * time.Minute

	// grpcStorageSchemaApplyDeadline bounds a storage convergence, which the
	// data plane runs for up to the longest budget a request may name. The
	// margin covers the response after the convergence stops at that budget.
	//
	// Documented in docs/configuration.md (Connecting through a service mesh or gateway);
	// update it in the same change.
	grpcStorageSchemaApplyDeadline = apitypes.MaxStorageApplyTimeout + grpcControlRPCDeadline
)

// grpcMethodDeadline returns the default deadline for a Tern unary RPC.
func grpcMethodDeadline(fullMethod string) time.Duration {
	switch fullMethod {
	case ternv1.Tern_Apply_FullMethodName,
		ternv1.Tern_Plan_FullMethodName,
		ternv1.Tern_PlanDiff_FullMethodName,
		ternv1.Tern_CompareSchemaFileChange_FullMethodName,
		ternv1.Tern_PullSchema_FullMethodName,
		ternv1.Tern_Revert_FullMethodName,
		ternv1.Tern_SkipRevert_FullMethodName,
		ternv1.Tern_StorageSchemaPlan_FullMethodName:
		return grpcHeavyRPCDeadline
	case ternv1.Tern_StorageSchemaApply_FullMethodName:
		return grpcStorageSchemaApplyDeadline
	default:
		return grpcControlRPCDeadline
	}
}

// defaultRPCDeadlineInterceptor applies deadlineFor(method) to any unary RPC
// whose context has no deadline. A caller that set its own deadline keeps it.
func defaultRPCDeadlineInterceptor(deadlineFor func(fullMethod string) time.Duration) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, deadlineFor(method))
			defer cancel()
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

// NewGRPCClient creates a new gRPC client connected to the given address.
//
// The address may include a port (e.g. "tern.example.com:80"). The full
// address is used to dial, but the :authority pseudo-header is set to the
// hostname only (without the port) so that intermediaries route based on
// hostname rather than host:port.
//
// Documented in docs/configuration.md (Connecting through a service mesh or gateway);
// update it in the same change.
func NewGRPCClient(config Config) (*GRPCClient, error) {
	host, _, err := net.SplitHostPort(config.Address)
	if err != nil {
		return nil, fmt.Errorf("split host:port from address %s: %w", config.Address, err)
	}

	maxRecvMsgBytes := config.MaxRecvMsgBytes
	if maxRecvMsgBytes <= 0 {
		maxRecvMsgBytes = DefaultMaxRecvMsgBytes
	}

	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithAuthority(host),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxRecvMsgBytes)),
		grpc.WithUnaryInterceptor(defaultRPCDeadlineInterceptor(grpcMethodDeadline)),
	}
	conn, err := grpc.NewClient(config.Address, append(opts, grpc.WithDefaultServiceConfig(retryServiceConfig))...)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", config.Address, err)
	}
	// Connections dial lazily. A separate transport avoids hidden retries
	// for plans whose PR authorization can be revoked between attempts.
	guardedPlanConn, err := grpc.NewClient(config.Address, append(opts, grpc.WithDisableRetry())...)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("dial guarded planner %s: %w", config.Address, err), conn.Close())
	}

	return &GRPCClient{
		conn:              conn,
		client:            ternv1.NewTernClient(conn),
		guardedPlanConn:   guardedPlanConn,
		guardedPlanClient: ternv1.NewTernClient(guardedPlanConn),
		changeEventApp:    config.ChangeEventApp,
		address:           config.Address,
		storage:           config.Storage,
		logger:            config.Logger,
	}, nil
}

// applyLogger returns a drive-scoped logger with the apply's identity
// attributes bound, so every line of the drive inherits apply_id, database,
// database_type, environment, and — when set — repo/pr/caller without
// hand-listing them per call. Mutable attributes (state, deployment,
// external_id) stay per-call via Apply.MutableLogAttrs. Falls back to
// slog.Default() when no base logger was configured.
func (c *GRPCClient) applyLogger(apply *storage.Apply) *slog.Logger {
	return c.baseLogger().With(apply.IdentityLogAttrs()...)
}

// baseLogger returns the configured service logger, falling back to
// slog.Default() when none was configured. It is for sites that must log
// before an apply row is loaded, where no identity can be bound yet.
func (c *GRPCClient) baseLogger() *slog.Logger {
	if c.logger == nil {
		return slog.Default()
	}
	return c.logger
}

// IsRemote returns true — GRPCClient delegates to a separate Tern service
// with its own storage. SchemaBot must create its own apply/task records
// and store Tern's apply_id as external_id.
func (c *GRPCClient) IsRemote() bool { return true }

// Endpoint returns the gRPC dial address for this client.
func (c *GRPCClient) Endpoint() string { return c.address }

// SetPendingObserver sets an observer consumed by the next Apply() call.
func (c *GRPCClient) SetPendingObserver(observer ProgressObserver) {
	c.observerMu.Lock()
	defer c.observerMu.Unlock()
	c.pendingObserver = observer
}

// SetObserver registers a progress observer for an active apply.
func (c *GRPCClient) SetObserver(applyID int64, observer ProgressObserver) {
	c.observerMu.Lock()
	if observer == nil {
		delete(c.observers, applyID)
		c.observerMu.Unlock()
		return
	}
	if c.observers == nil {
		c.observers = make(map[int64]*observerRegistration)
	}
	existing, alreadyWatching := c.observers[applyID]
	if alreadyWatching && samePointerObserver(existing.observer, observer) {
		// Re-attaching the observer already registered, as routed calls do,
		// is not a replacement: keep its registration so the poller does not
		// hand it a terminal update it already received.
		c.observerMu.Unlock()
		return
	}
	c.observers[applyID] = &observerRegistration{observer: observer}
	shouldStartPoller := c.storage != nil && !alreadyWatching
	c.observerMu.Unlock()

	if shouldStartPoller {
		go c.pollAndNotifyObserver(applyID)
	}
}

// Close stops batching progress polls and closes the gRPC connection. It is
// safe to call more than once, such as by a wrapper that closes the client it
// wraps and by the owner that closes the client itself. Every call returns the
// first call's result.
func (c *GRPCClient) Close() error {
	c.closeOnce.Do(func() {
		c.progressBatches.close()
		err := c.conn.Close()
		if c.guardedPlanConn != nil {
			err = errors.Join(err, c.guardedPlanConn.Close())
		}
		c.closeErr = err
	})
	return c.closeErr
}

func (c *GRPCClient) Plan(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	if admit, ok := ctx.Value(planAdmissionKey{}).(func(context.Context) error); ok {
		return guardedPlanRPC(ctx, admit, c.guardedPlanClient.Plan, req)
	}
	return c.client.Plan(ctx, req)
}

func (c *GRPCClient) PlanDiff(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	if admit, ok := ctx.Value(planAdmissionKey{}).(func(context.Context) error); ok {
		return guardedPlanRPC(ctx, admit, c.guardedPlanClient.PlanDiff, req)
	}
	return c.client.PlanDiff(ctx, req)
}

// CompareSchemaFileChange asks the remote data plane to compare one schema
// file. A data plane that cannot compare files, including one that predates
// the RPC, answers UNIMPLEMENTED, which is returned as
// ErrCompareSchemaFileChangeUnsupported.
func (c *GRPCClient) CompareSchemaFileChange(ctx context.Context, req *ternv1.CompareSchemaFileChangeRequest) (*ternv1.CompareSchemaFileChangeResponse, error) {
	resp, err := c.client.CompareSchemaFileChange(ctx, req)
	if status.Code(err) == codes.Unimplemented {
		return nil, fmt.Errorf("remote data plane cannot compare schema files for database %s: %w: %w", req.GetDatabase(), ErrCompareSchemaFileChangeUnsupported, err)
	}
	return resp, err
}

// ResolveNamespaces asks the remote data plane which schema each namespace
// addresses on a target. A data plane that predates the RPC answers
// UNIMPLEMENTED, returned as ErrResolveNamespacesUnimplemented, and one whose
// engine cannot resolve namespaces answers FAILED_PRECONDITION, returned as
// ErrResolveNamespacesUnsupported.
func (c *GRPCClient) ResolveNamespaces(ctx context.Context, req *ternv1.ResolveNamespacesRequest) (*ternv1.ResolveNamespacesResponse, error) {
	resp, err := c.client.ResolveNamespaces(ctx, req)
	switch status.Code(err) {
	case codes.Unimplemented:
		return nil, fmt.Errorf("remote data plane predates namespace resolution for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrResolveNamespacesUnimplemented, err)
	case codes.FailedPrecondition:
		return nil, fmt.Errorf("remote data plane cannot resolve namespaces for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrResolveNamespacesUnsupported, err)
	}
	if err != nil {
		return nil, fmt.Errorf("resolve namespaces for database %s target %s: %w", req.GetDatabase(), req.GetTarget(), err)
	}
	return resp, nil
}

func (c *GRPCClient) PullSchema(ctx context.Context, req *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	resp, err := c.client.PullSchema(ctx, req)
	if err != nil && remotePullSchemaUnsupported(err) {
		return nil, fmt.Errorf("remote data plane does not support pull schema for database %s: %w: %w", req.GetDatabase(), ErrPullSchemaUnsupportedType, err)
	}
	if err != nil {
		if missing, ok := missingNamespaceFromStatus(err); ok {
			return nil, fmt.Errorf("remote data plane has no namespace %q for database %s: %w: %w", req.GetNamespace(), req.GetDatabase(), missing, err)
		}
	}
	return resp, err
}

// remotePullSchemaUnsupported reports whether a remote PullSchema failure is
// the data plane's own unsupported-type verdict, so the caller can re-derive
// ErrPullSchemaUnsupportedType and classify local and remote pulls the same
// way. The tern server maps that sentinel to codes.Unimplemented with the
// sentinel text in the status message, so both must match here: the code alone
// also arrives from infrastructure — a proxy mapping an HTTP 404, or a data
// plane too old to serve the RPC — and says nothing about the database type.
func remotePullSchemaUnsupported(err error) bool {
	st, ok := status.FromError(err)
	if !ok {
		return false
	}
	return st.Code() == codes.Unimplemented && strings.Contains(st.Message(), ErrPullSchemaUnsupportedType.Error())
}

func (c *GRPCClient) Apply(ctx context.Context, req *ternv1.ApplyRequest) (*ternv1.ApplyResponse, error) {
	resp, err := c.client.Apply(ctx, req)
	if err != nil {
		return nil, err
	}

	// Consume pending observer and start a storage-polling goroutine.
	// GRPCClient delegates execution to a remote tern server via gRPC, so
	// there's no local engine poller to call the observer. Instead, a
	// dedicated goroutine polls apply/task records from storage (which
	// are kept in sync by periodic Progress() gRPC calls) and notifies
	// the observer on each tick.
	if obs := c.consumePendingObserver(); obs != nil && c.storage != nil && resp.Accepted {
		// Look up the apply record to get the apply ID for the observer
		apply, lookupErr := c.storage.Applies().GetByApplyIdentifier(context.Background(), resp.ApplyId)
		if lookupErr == nil && apply != nil {
			if setter, ok := obs.(interface{ SetApplyID(int64) }); ok {
				setter.SetApplyID(apply.ID)
			}
			c.SetObserver(apply.ID, obs)
		}
	}

	return resp, nil
}

// consumePendingObserver returns and clears the pending observer.
func (c *GRPCClient) consumePendingObserver() ProgressObserver {
	c.observerMu.Lock()
	defer c.observerMu.Unlock()
	obs := c.pendingObserver
	c.pendingObserver = nil
	return obs
}

// observerRegistration is one SetObserver call's entry in the observer map.
// Each call allocates a new one, so a poller tells whether its observer was
// replaced by comparing pointers. Comparing the observers themselves would
// panic for an observer whose dynamic type is not comparable.
type observerRegistration struct {
	observer ProgressObserver
}

// samePointerObserver reports whether a and b are the same pointer observer.
// Only pointers are compared: comparing other dynamic types as interface
// values can panic.
func samePointerObserver(a, b ProgressObserver) bool {
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	return va.Kind() == reflect.Pointer && vb.Kind() == reflect.Pointer &&
		va.Type() == vb.Type() && va.Pointer() == vb.Pointer()
}

// defaultObserverHandoffGrace bounds how long the poller holds a stop back
// from an observer registered while the stop's terminal update ran. A start
// on a single-operation apply registers its observer before the drive moves
// the row out of stopped, which takes a remote progress check and a remote
// start. A row still stopped after the grace was not resumed, so the new
// observer then receives the stop.
const defaultObserverHandoffGrace = 2 * time.Minute

// terminalHandoff records a stop the poller delivered to one observer before
// moving on to the observer that replaced it during that update.
type terminalHandoff struct {
	reg      *observerRegistration
	deadline time.Time
}

// observerPoll is one poller's state, kept outside the poll loop so a failed
// poll can see which registration it was driving.
type observerPoll struct {
	// driving is the registration the poller last read.
	driving *observerRegistration
	// deliveringStop is set while the poller delivers a stop.
	deliveringStop bool
	handoff        *terminalHandoff
}

// currentRegistration returns the apply's observer registration, or nil.
func (c *GRPCClient) currentRegistration(applyID int64) *observerRegistration {
	c.observerMu.RLock()
	defer c.observerMu.RUnlock()
	return c.observers[applyID]
}

// clearObserver removes the observer for an apply.
func (c *GRPCClient) clearObserver(applyID int64) {
	c.observerMu.Lock()
	defer c.observerMu.Unlock()
	delete(c.observers, applyID)
}

// clearObserverIfCurrent removes the observer for applyID only if reg is still
// the registered one, and reports whether it removed it. SetObserver treats an
// existing registration as proof that a poller is already running, so a poller
// that is about to exit must not blindly delete the map entry — a newer
// observer may have replaced its own between reads, and deleting that
// replacement would leave it registered-looking but never polled.
func (c *GRPCClient) clearObserverIfCurrent(applyID int64, reg *observerRegistration) bool {
	c.observerMu.Lock()
	defer c.observerMu.Unlock()
	if c.observers[applyID] != reg {
		return false
	}
	delete(c.observers, applyID)
	return true
}

// logApplyEvent appends a control-plane apply log entry for gRPC applies. The
// remote Tern service writes its own local logs, but operators read SchemaBot's
// control-plane apply history from SchemaBot storage.
func (c *GRPCClient) logApplyEvent(ctx context.Context, applyID int64, taskID *int64, level, eventType, message string, oldState, newState string) {
	logStore := c.storage.ApplyLogs()
	if logStore == nil {
		c.baseLogger().ErrorContext(ctx, "missing apply log store for gRPC apply event",
			"apply_row_id", applyID,
			"event", eventType,
			"event_message", message)
		return
	}
	log := &storage.ApplyLog{
		ApplyID:   applyID,
		TaskID:    taskID,
		Level:     level,
		EventType: eventType,
		Source:    storage.LogSourceSchemaBot,
		Message:   message,
		OldState:  oldState,
		NewState:  newState,
		CreatedAt: time.Now(),
	}
	if err := logStore.Append(ctx, log); err != nil {
		c.baseLogger().ErrorContext(ctx, "failed to log gRPC apply event",
			"apply_row_id", applyID,
			"event", eventType,
			"event_message", message,
			"error", err)
	}
}

func (c *GRPCClient) logApplyStateTransition(ctx context.Context, apply *storage.Apply, level, message, oldState string) {
	c.logApplyEvent(ctx, apply.ID, nil, level, storage.LogEventStateTransition,
		message, oldState, apply.State)
}

func (c *GRPCClient) logTaskStateTransition(ctx context.Context, applyID int64, task *storage.Task, message, oldState string) {
	taskID := task.ID
	level := storage.LogLevelInfo
	if taskFailedOrRetrying(task) {
		level = storage.LogLevelWarn
	}
	c.logApplyEvent(ctx, applyID, &taskID, level, storage.LogEventStateTransition,
		message, oldState, task.State)
}

// taskFailedOrRetrying reports whether a task's state is a failure, whether it
// stopped there or SchemaBot retries it.
func taskFailedOrRetrying(task *storage.Task) bool {
	return state.IsState(task.State, state.Task.Failed, state.Task.FailedRetryable)
}

// remoteTaskStateChangeMessage names the table and, on a sharded target, the
// shard whose task changed state, so a slow or failed shard can be found from
// the apply's log. The old and new states are carried on the log entry itself
// and rendered beside the message, so the message does not repeat them.
func remoteTaskStateChangeMessage(task *storage.Task) string {
	message := fmt.Sprintf("Remote task %s changed state", task.TableName)
	if task.Shard != "" {
		message = fmt.Sprintf("Remote task %s on shard %s changed state", task.TableName, task.Shard)
	}
	// A task that fails or waits to retry says why, so an operator reading
	// the apply's log learns the cause without the data plane's server logs.
	if taskFailedOrRetrying(task) && task.ErrorMessage != "" {
		message += ": " + task.ErrorMessage
	}
	return message
}

// logApplyWarning records a warning that changes no state, so the entry
// carries no state pair: the log readers render one beside the message
// whenever both states are set.
func (c *GRPCClient) logApplyWarning(ctx context.Context, apply *storage.Apply, message string) {
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventError,
		message, "", "")
}

func remoteApplyStateDescription(remoteState ternv1.State) string {
	return fmt.Sprintf("%s(%d)", remoteState.String(), int32(remoteState))
}

// pollAndNotifyObserver polls storage for apply state changes and notifies the
// observer. This is the GRPCClient equivalent of LocalClient's progress poller
// calling the observer — but driven by storage reads instead of engine polling.
//
// The poll runs behind a panic boundary: observer callbacks render
// GitHub-facing progress and terminal updates from stored state, so a panic on
// one poisoned apply must stop only this apply's notifications, not the
// process that drives every apply. On a contained panic the observer is
// cleared and the poller exits; the apply's drive is unaffected.
func (c *GRPCClient) pollAndNotifyObserver(applyID int64) {
	c.pollObserver(applyID, nil)
}

// pollObserver runs pollAndNotifyObserver's poll, starting from handoff when a
// failed poll passes one on.
func (c *GRPCClient) pollObserver(applyID int64, handoff *terminalHandoff) {
	poll := &observerPoll{handoff: handoff}
	err := panicsafe.Call(func() error {
		c.notifyObserverUntilTerminal(applyID, poll)
		return nil
	})
	if err == nil {
		return
	}
	var pollPanic *panicsafe.Error
	if !errors.As(err, &pollPanic) {
		// The poll loop returns nothing, so only a contained panic reaches here
		// today; keep the signal if that invariant changes.
		c.baseLogger().Error("observer poll failed; progress and terminal notifications for this apply are stopped", "error", err)
		c.releaseFailedPoll(applyID, poll)
		return
	}
	attrs := []any{
		"panic", fmt.Sprint(pollPanic.Value),
		"stack", string(pollPanic.Stack),
	}
	// Best-effort identifier lookup for triage: the poller may have panicked
	// before its first successful apply load, so the identifiers may be
	// unavailable rather than the log being skipped.
	if apply, lookupErr := c.storage.Applies().Get(context.Background(), applyID); lookupErr == nil && apply != nil {
		attrs = append(apply.LogAttrs(), attrs...)
	}
	c.baseLogger().Error("observer poll panicked; progress and terminal notifications for this apply are stopped", attrs...)
	metrics.RecordRecoveredPanic(context.Background(), "observer_poll")
	c.releaseFailedPoll(applyID, poll)
}

// releaseFailedPoll clears the registration a failed poller was driving. A
// start that registered a replacement during the failed callback found the
// poller running and started none of its own, so the replacement gets a new
// poller rather than being deleted. If the poll failed while delivering a
// stop, the new poller holds that stop back from the replacement as the
// failed one would have.
func (c *GRPCClient) releaseFailedPoll(applyID int64, poll *observerPoll) {
	if poll.driving == nil {
		c.clearObserver(applyID)
		return
	}
	if c.clearObserverIfCurrent(applyID, poll.driving) {
		return
	}
	next := c.currentRegistration(applyID)
	if next == nil {
		return
	}
	var handoff *terminalHandoff
	if poll.deliveringStop {
		handoff = &terminalHandoff{reg: next, deadline: time.Now().Add(c.handoffGrace())}
	}
	c.baseLogger().Info("observer poll: observer replaced before its poll failed; starting a poll for the replacement",
		"apply_row_id", applyID)
	go c.pollObserver(applyID, handoff)
}

func (c *GRPCClient) handoffGrace() time.Duration {
	if c.observerHandoffGrace == 0 {
		return defaultObserverHandoffGrace
	}
	return c.observerHandoffGrace
}

// notifyObserverUntilTerminal is pollAndNotifyObserver's poll loop: it ticks
// until the apply reaches a terminal state, the observer is cleared, or the
// apply row disappears. It records in poll the registration it is notifying,
// so a failed poll clears only that one.
func (c *GRPCClient) notifyObserverUntilTerminal(applyID int64, poll *observerPoll) {
	interval := c.observerPollInterval
	if interval == 0 {
		interval = 5 * time.Second
	}
	grace := c.handoffGrace()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	// Captured from the first successful load so a later transient load failure
	// stays searchable by the user-facing apply_id operators triage with. Before
	// the first load succeeds the identifier is unknown, so it is simply omitted.
	var applyIdentifier string
	identArgs := func() []any {
		if applyIdentifier == "" {
			return nil
		}
		return []any{"apply_id", applyIdentifier}
	}

	for range ticker.C {
		reg := c.currentRegistration(applyID)
		if reg == nil {
			// Observer was cleared — apply reached terminal state and
			// OnTerminal already ran. Stop polling.
			return
		}
		poll.driving = reg
		obs := reg.observer

		// An observer that permanently lost its apply lease to a newer owner
		// will never publish again — the new owner's observer carries the
		// apply from here — so ticking it further is pure storage load and log
		// noise. Clear it and stop, but only while it is still the registered
		// observer: if a newer registration already replaced it, leave the
		// replacement in place and drive it on the next tick.
		if sup, ok := obs.(supersededObserver); ok && sup.Superseded() {
			if c.clearObserverIfCurrent(applyID, reg) {
				c.baseLogger().Info("observer poll: observer superseded by a newer apply owner; stopping poll",
					identArgs()...)
				return
			}
			c.baseLogger().Info("observer poll: superseded observer already replaced by a newer registration; continuing with the replacement",
				identArgs()...)
			continue
		}

		// Load failures here are transient — the ticker retries on the next
		// tick, so log at Warn rather than Error.
		apply, err := c.storage.Applies().Get(context.Background(), applyID)
		if err != nil {
			c.baseLogger().Warn("observer poll: failed to load apply; will retry on next tick",
				append(identArgs(), "error", err)...)
			continue
		}
		if apply == nil {
			// The row is gone rather than transiently unreadable, so it will
			// never reappear — stop polling instead of spinning and warning
			// every tick for an apply that no longer exists.
			c.baseLogger().Warn("observer poll: apply not found; stopping poll", identArgs()...)
			c.clearObserver(applyID)
			return
		}
		applyIdentifier = apply.ApplyIdentifier

		tasks, err := c.storage.Tasks().GetByApplyID(context.Background(), applyID)
		if err != nil {
			c.applyLogger(apply).Warn("observer poll: failed to load tasks; will retry on next tick",
				append(apply.MutableLogAttrs(), "error", err)...)
			continue
		}

		if state.IsTerminalApplyState(apply.State) {
			stopped := state.IsState(apply.State, state.Apply.Stopped)
			if handoff := poll.handoff; handoff != nil && handoff.reg == reg && stopped {
				// The stop was already delivered to the observer this one
				// replaced. A start can register before its drive moves the
				// row out of stopped, so wait for the row to move rather
				// than hand the new observer the stop and clear it.
				if time.Now().Before(handoff.deadline) {
					continue
				}
				c.applyLogger(apply).Warn("observer poll: apply still stopped after its replacement observer's grace; delivering the stop",
					append(apply.MutableLogAttrs(), "grace", grace)...)
			}
			poll.deliveringStop = stopped
			obs.OnTerminal(apply, tasks)
			poll.deliveringStop = false
			// Starting a stopped apply registers a new observer, which can land
			// while OnTerminal is still publishing the stop. That registration
			// found this poller running and started none of its own, so clear
			// only the observer just notified and keep driving a replacement.
			if c.clearObserverIfCurrent(applyID, reg) {
				return
			}
			if stopped {
				if next := c.currentRegistration(applyID); next != nil {
					poll.handoff = &terminalHandoff{reg: next, deadline: time.Now().Add(grace)}
				}
			}
			c.applyLogger(apply).Info("observer poll: observer replaced during its terminal update; continuing with the replacement",
				apply.MutableLogAttrs()...)
			continue
		}

		// The apply has left stopped, so the stop the handoff holds back is
		// over. A later stop is a new one, and its observer gets it at once.
		poll.handoff = nil
		obs.OnProgress(apply, tasks)
	}
}

func (c *GRPCClient) Progress(ctx context.Context, req *ternv1.ProgressRequest) (*ternv1.ProgressResponse, error) {
	return c.client.Progress(ctx, req)
}

func (c *GRPCClient) Logs(ctx context.Context, req *ternv1.LogsRequest) (*ternv1.LogsResponse, error) {
	resp, err := c.client.Logs(ctx, req)
	if status.Code(err) == codes.Unimplemented {
		return nil, fmt.Errorf("selected data plane does not support log reads (upgrade that data plane): %w", err)
	}
	return resp, err
}

func (c *GRPCClient) Cutover(ctx context.Context, req *ternv1.CutoverRequest) (*ternv1.CutoverResponse, error) {
	return c.client.Cutover(ctx, req)
}

// StorageSchemaPlan forwards the storage-schema diff to the data plane this
// client dials, so the answer is computed by that deployment's own binary
// against that deployment's own storage database.
//
// A data plane running a release from before the RPC existed answers
// Unimplemented. Naming the upgrade is the whole response an operator needs:
// there is no second way to read that storage from here, and silently
// answering from the control plane's storage instead would report the wrong
// database as if it were the right one.
func (c *GRPCClient) StorageSchemaPlan(ctx context.Context, req *ternv1.StorageSchemaPlanRequest) (*ternv1.StorageSchemaPlanResponse, error) {
	resp, err := c.client.StorageSchemaPlan(ctx, req)
	if status.Code(err) == codes.Unimplemented {
		return nil, fmt.Errorf("selected data plane does not support storage schema reads (upgrade that data plane): %w", err)
	}
	return resp, err
}

// StorageSchemaApply forwards the convergence to the data plane this client
// dials, which runs its own startup bootstrap against its own storage under
// its own advisory lock. See StorageSchemaPlan for the Unimplemented case.
func (c *GRPCClient) StorageSchemaApply(ctx context.Context, req *ternv1.StorageSchemaApplyRequest) (*ternv1.StorageSchemaApplyResponse, error) {
	resp, err := c.client.StorageSchemaApply(ctx, req)
	if status.Code(err) == codes.Unimplemented {
		return nil, fmt.Errorf("selected data plane does not support storage schema convergence (upgrade that data plane): %w", err)
	}
	return resp, err
}

func (c *GRPCClient) processPendingCutoverControlRequest(ctx context.Context, apply *storage.Apply, scope applyTaskScope) error {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationCutover)
	if err != nil {
		return err
	}
	if controlReq == nil {
		return nil
	}
	logger := c.applyLogger(apply)
	boundIDs, err := controlReq.CutoverOperationIDs()
	if err != nil {
		return fmt.Errorf("process pending gRPC cutover for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if len(boundIDs) > 1 {
		return c.processPendingRemoteCutoverSet(ctx, apply, scope, controlReq, boundIDs, logger)
	}
	if cutoverRequestResolvedByApplyState(apply.State) {
		logger.InfoContext(ctx, "completing pending gRPC cutover request for resolved apply",
			append(apply.MutableLogAttrs(), "requested_by", controlRequestCaller(controlReq))...)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventCutoverTriggered,
			fmt.Sprintf("Pending remote cutover request completed for resolved apply%s", callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		return completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover)
	}
	if cutoverRequestFailedByApplyState(apply.State) {
		message := cutoverNotAppliedMessage(apply.State)
		if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover, message); err != nil {
			return err
		}
		return fmt.Errorf("process pending gRPC cutover for apply %s: %s", apply.ApplyIdentifier, message)
	}
	if state.IsState(apply.State, state.Apply.Recovering) {
		logger.InfoContext(ctx, "pending gRPC cutover request is waiting for recovery to complete",
			append(apply.MutableLogAttrs(), "requested_by", controlRequestCaller(controlReq))...)
		return nil
	}
	readyForCutover, err := applyReadyForCutoverRequest(ctx, c.storage, apply)
	if err != nil {
		return fmt.Errorf("check cutover readiness for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if !readyForCutover {
		logger.InfoContext(ctx, "pending gRPC cutover request is waiting for cutover-ready state",
			append(apply.MutableLogAttrs(), "requested_by", controlRequestCaller(controlReq))...)
		return nil
	}
	if scope.takesCutoverRequestInOrder() {
		// The apply being ready says only that some member is parked. The
		// Cutover call below goes to this drive's own remote apply, so the
		// request is this drive's to take only when its own member is parked
		// and no earlier member holds it; every other drive leaves it pending
		// for the member that may take it.
		turn, err := operationCutoverRequestTurn(ctx, c.storage, apply, scope, controlReq)
		if err != nil {
			return fmt.Errorf("check cutover turn for apply %s: %w", apply.ApplyIdentifier, err)
		}
		if !turn.ready {
			attrs := append(apply.MutableLogAttrs(),
				"requested_by", controlRequestCaller(controlReq),
				"operation_deployment", scope.operation.Deployment,
				"operation_target", scope.operation.Target,
				"reason", turn.reason)
			if turn.blocker != nil {
				attrs = append(attrs,
					"blocking_deployment", turn.blocker.Deployment,
					"blocking_target", turn.blocker.Target,
					"blocking_state", turn.blocker.State)
			}
			switch turn.settle {
			case cutoverRequestLanded:
				logger.InfoContext(ctx, "completing pending gRPC cutover request whose bound member has cut over", attrs...)
				return completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover)
			case cutoverRequestEnded:
				logger.WarnContext(ctx, "failing pending gRPC cutover request whose bound member ended without cutting over", attrs...)
				return failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover,
					fmt.Sprintf("cutover request was not applied because the member it was accepted for is %s", turn.blocker.State))
			case cutoverRequestUnsettled:
				logger.InfoContext(ctx, "pending gRPC cutover request left for the member that may take it", attrs...)
			}
			return nil
		}
	}
	remoteID := scope.remoteApplyID(apply)
	if remoteID == "" {
		message := "remote apply id is not available"
		if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover, message, remoteID); err != nil {
			return err
		}
		return fmt.Errorf("process pending gRPC cutover for apply %s: %s", apply.ApplyIdentifier, message)
	}
	remoteOperationID, err := scope.remoteOperationScope()
	if err != nil {
		if failErr := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover, err.Error(), remoteID); failErr != nil {
			return failErr
		}
		return fmt.Errorf("process pending gRPC cutover for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if remoteOperationID != "" && !scope.takesCutoverRequestInOrder() {
		// The Cutover call below is scoped to this drive's own remote
		// operation, and the apply being ready says only that some member is
		// parked. The request is this drive's to take only once its own member
		// is parked; otherwise it stays pending for the parked sibling's drive.
		parked, err := operationParkedAtCutover(ctx, c.storage, apply, scope)
		if err != nil {
			return fmt.Errorf("check cutover readiness of apply_operation %d of apply %s: %w", scope.applyOperationID, apply.ApplyIdentifier, err)
		}
		if !parked {
			logger.InfoContext(ctx, "pending gRPC cutover request left for a parked sibling member; this member has not reached cutover",
				append(apply.MutableLogAttrs(),
					"requested_by", controlRequestCaller(controlReq),
					"operation_deployment", scope.operation.Deployment,
					"operation_key", scope.operation.OperationKey,
					"remote_operation_id", remoteOperationID)...)
			return nil
		}
	}
	if stopReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop); err != nil {
		return fmt.Errorf("check pending stop request before pending gRPC cutover for apply %s: %w", apply.ApplyIdentifier, err)
	} else if stopReq != nil {
		message := "schema change has a pending stop request. Cutover is blocked until stop is processed"
		return fmt.Errorf("process pending gRPC cutover for apply %s: %s", apply.ApplyIdentifier, message)
	}
	preCutoverState, err := preCutoverStateForRestore(ctx, c.storage, apply)
	if err != nil {
		return fmt.Errorf("process pending gRPC cutover for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if err := markApplyCuttingOverForControlRequest(ctx, c.storage, apply, logger); err != nil {
		return err
	}
	resp, err := c.client.Cutover(ctx, &ternv1.CutoverRequest{
		ApplyId:          remoteID,
		Environment:      apply.Environment,
		Caller:           controlReq.RequestedBy,
		ApplyOperationId: remoteOperationID,
		// The command id makes a re-send after a lost answer the same command
		// on the data plane, which answers it with the outcome it settled
		// rather than recording it again (CO-2).
		CommandId: remoteCutoverCommandID(controlReq),
	})
	// Each branch where the data plane did not take the cutover restores the
	// pre-cutover state before failing the request; if the restore write fails,
	// the request stays pending so the next drive re-sends the cutover rather
	// than leaving the apply wedged. A call with no answer restores nothing,
	// since the swap may already be under way.
	if err != nil {
		if isCutoverOutcomeUnknownError(err) {
			// The data plane records a cutover durably on receipt and answers a
			// re-sent one as already pending, so a call that ended without a
			// verdict leaves the request pending for the next drive to re-send.
			// Failing it would tell the operator the cutover did not take
			// effect while the swap may already be under way.
			return c.holdUnansweredRemoteCutover(ctx, unansweredRemoteCutover{
				apply: apply, request: controlReq, operationID: scope.applyOperationID, remoteID: remoteID,
				fail: func(reason string) (bool, error) {
					if err := restoreApplyStateAfterUnacceptedCutover(ctx, c.storage, apply, preCutoverState, logger); err != nil {
						return false, err
					}
					return settleControlRequestRevisionIfCurrent(ctx, c.storage, logger, apply, controlReq, storage.ControlRequestFailed, reason, remoteID)
				},
			}, err)
		}
		errorMessage := fmt.Sprintf("remote cutover failed: %v", err)
		if failErr := failUnacceptedCutoverRequest(ctx, c.storage, apply, preCutoverState, errorMessage, logger, remoteID); failErr != nil {
			return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: %w (and %w)", apply.ApplyIdentifier, remoteID, err, failErr)
		}
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelError, storage.LogEventError,
			fmt.Sprintf("Remote cutover failed for apply %s (remote %s)%s: %v", apply.ApplyIdentifier, remoteID, callerApplyLogSuffix(controlRequestCaller(controlReq)), err), "", "")
		return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: %w", apply.ApplyIdentifier, remoteID, err)
	}
	if resp == nil {
		errorMessage := "the data plane returned neither a response nor an error"
		if err := failUnacceptedCutoverRequest(ctx, c.storage, apply, preCutoverState, errorMessage, logger, remoteID); err != nil {
			return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: %s: %w", apply.ApplyIdentifier, remoteID, errorMessage, err)
		}
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelError, storage.LogEventError,
			fmt.Sprintf("Remote cutover returned no response for apply %s (remote %s)%s", apply.ApplyIdentifier, remoteID, callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: %s", apply.ApplyIdentifier, remoteID, errorMessage)
	}
	if !resp.Accepted {
		errorMessage := controlRefusalMessage(storage.ControlOperationCutover, resp.ErrorMessage)
		if err := failUnacceptedCutoverRequest(ctx, c.storage, apply, preCutoverState, errorMessage, logger, remoteID); err != nil {
			return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: %s: %w", apply.ApplyIdentifier, remoteID, errorMessage, err)
		}
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelError, storage.LogEventError,
			fmt.Sprintf("Remote cutover was not accepted for apply %s (remote %s)%s: %s", apply.ApplyIdentifier, remoteID, callerApplyLogSuffix(controlRequestCaller(controlReq)), errorMessage), "", "")
		return fmt.Errorf("request remote gRPC cutover for apply %s remote %s: %s", apply.ApplyIdentifier, remoteID, errorMessage)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventCutoverTriggered,
		fmt.Sprintf("Remote cutover accepted for apply %s (remote %s)%s", apply.ApplyIdentifier, remoteID, callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
	if err := completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationCutover); err != nil {
		return err
	}
	logger.InfoContext(ctx, "pending gRPC cutover request accepted and completed",
		append(apply.MutableLogAttrs(), "requested_by", controlRequestCaller(controlReq))...)
	return nil
}

func (c *GRPCClient) Stop(ctx context.Context, req *ternv1.StopRequest) (*ternv1.StopResponse, error) {
	return c.client.Stop(ctx, req)
}

func (c *GRPCClient) Cancel(ctx context.Context, req *ternv1.CancelRequest) (*ternv1.CancelResponse, error) {
	return c.client.Cancel(ctx, req)
}

// processPendingSkipRevertControlRequest drives a durable skip-revert control
// request for a remote apply: it proxies SkipRevert to the data plane and
// completes the request. This is the apply owner's retry path when the API's
// immediate skip attempt failed or its process died, leaving the request pending.
// A transient failure returns an error so the drive exits and the operator
// retries (the request stays pending); a rejected skip fails the request.
func (c *GRPCClient) processPendingSkipRevertControlRequest(ctx context.Context, apply *storage.Apply, remoteID string) error {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationSkipRevert)
	if err != nil {
		return err
	}
	if controlReq == nil {
		return nil
	}
	// Skip-revert is only meaningful in the revert window. Once the apply has
	// left it, the outcome it reaches answers the request.
	if !state.IsState(apply.State, state.Apply.RevertWindow) {
		return settlePendingRevertPhaseRequestOutsideWindow(ctx, c.storage, c.baseLogger(), apply, storage.ControlOperationSkipRevert)
	}
	resp, err := c.client.SkipRevert(ctx, &ternv1.SkipRevertRequest{
		ApplyId:     remoteID,
		Environment: apply.Environment,
	})
	if err != nil {
		return fmt.Errorf("process pending skip-revert for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if !resp.Accepted {
		c.applyLogger(apply).WarnContext(ctx, "skip-revert was not accepted by the data plane",
			append(apply.MutableLogAttrs(), "remote_apply_id", remoteID, "error_message", resp.ErrorMessage)...)
		message := "skip-revert was not accepted by the data plane"
		if resp.ErrorMessage != "" {
			message = fmt.Sprintf("skip-revert was not accepted: %s", resp.ErrorMessage)
		}
		return failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationSkipRevert, message, remoteID)
	}
	if apply.Engine == storage.EnginePlanetScale {
		// The data plane accepted the skip, so the request completes even when
		// this write fails: the skip is never sent again, and the drive's poll
		// records the value from the completed request (reconcileAcceptedRevertSkip).
		if err := c.storage.Applies().SetRevertSkipped(ctx, apply.ID, time.Now()); err != nil {
			c.applyLogger(apply).ErrorContext(ctx, "the data plane accepted skip-revert but recording it on the apply failed; the drive records it from the completed request on a later poll",
				append(apply.MutableLogAttrs(), "error", err)...)
		}
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventSkipRevertTriggered,
		fmt.Sprintf("Skip-revert triggered by user%s", callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
	return completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationSkipRevert)
}

// processPendingRevertControlRequest drives a durable revert control request for
// a remote apply: it proxies Revert to the data plane and completes the request.
// This is the apply owner's retry path when the API's immediate revert attempt
// failed or its process died, leaving the request pending. A transient failure
// returns an error so the drive exits and the operator retries (the request
// stays pending); a rejected revert fails the request.
func (c *GRPCClient) processPendingRevertControlRequest(ctx context.Context, apply *storage.Apply, remoteID string) error {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationRevert)
	if err != nil {
		return err
	}
	if controlReq == nil {
		return nil
	}
	// Revert is only meaningful in the revert window. Once the apply has left
	// it, the outcome it reaches answers the request.
	if !state.IsState(apply.State, state.Apply.RevertWindow) {
		return settlePendingRevertPhaseRequestOutsideWindow(ctx, c.storage, c.baseLogger(), apply, storage.ControlOperationRevert)
	}
	resp, err := c.client.Revert(ctx, &ternv1.RevertRequest{
		ApplyId:     remoteID,
		Environment: apply.Environment,
	})
	if err != nil {
		return fmt.Errorf("process pending revert for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if !resp.Accepted {
		c.applyLogger(apply).WarnContext(ctx, "revert was not accepted by the data plane",
			append(apply.MutableLogAttrs(), "remote_apply_id", remoteID, "error_message", resp.ErrorMessage)...)
		message := "revert was not accepted by the data plane"
		if resp.ErrorMessage != "" {
			message = fmt.Sprintf("revert was not accepted: %s", resp.ErrorMessage)
		}
		return failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationRevert, message, remoteID)
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventRevertTriggered,
		fmt.Sprintf("Revert triggered by user%s", callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
	return completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationRevert)
}

// logOperationDriveLeavesParentStop records that a multi-operation
// operation-only drive observed an apply-level pending stop request and is
// leaving it pending. Such a drive owns only its operation; the parent stop
// request is completed by the operator once the projection CAS derives the
// parent terminal, so completing it from the drive would resolve the
// apply-level stop early while sibling operations are still live.
// The logger is expected to carry the apply's identity attributes already
// bound, so each line appends only the mutable snapshot.
func logOperationDriveLeavesParentStop(logger *slog.Logger, apply *storage.Apply, scope applyTaskScope) {
	logger.Info("operation-only drive leaving apply-level stop request for operator projection",
		append(apply.MutableLogAttrs(), "apply_operation_id", scope.applyOperationID, "remote_apply_id", scope.remoteApplyID(apply))...)
}

func logOperationDriveLeavesParentCancel(logger *slog.Logger, apply *storage.Apply, scope applyTaskScope) {
	logger.Info("operation-only drive leaving apply-level cancel request for operator projection",
		append(apply.MutableLogAttrs(), "apply_operation_id", scope.applyOperationID, "remote_apply_id", scope.remoteApplyID(apply))...)
}

// failRefusedControlRequest resolves a pending stop or cancel that the data
// plane answered with an explicit refusal. The data plane stores stop and cancel
// durably on first receipt, so a refusal is its decision rather than a delivery
// failure: re-sending can only collect the same refusal on every later claim,
// while the schema change keeps running and the operator's command never
// resolves. Failing it with the stated reason ends that loop.
//
// The refusal means the operation did not take effect, so this keeps the
// caller's drive going, and it drops the resolved request's send-gate entry
// so a re-issued command transmits at once. There is one control request row
// per apply and operation, and re-requesting reuses that row rather than
// inserting a new one, so the send gate would otherwise still hold the failed
// request's timestamp under the same id and throttle the operator's next stop
// or cancel for the rest of the interval.
//
// An operation-only drive owns only its operation and never the shared
// apply-level request, so it leaves the request pending for the operator
// projection to resolve, and says so in its own line rather than reusing the
// caller's — a drive that reported the same sentence twice per tick would read
// as two drives. It records the transmission on its way out: the request stays
// pending by design there, so without the record every later tick would re-send
// a command already refused. It keeps the caller's drive going for the same
// reason the resolving branch does, which matters more here: standing down
// would stand the whole drive step down over a refusal that changed nothing.
func (c *GRPCClient) failRefusedControlRequest(ctx context.Context, logger *slog.Logger, apply *storage.Apply, operation storage.ControlOperation, eventType string, controlReq *storage.ApplyControlRequest, scope applyTaskScope, remoteID, errorMessage string) (bool, error) {
	message := controlRefusalMessage(operation, errorMessage)
	if scope.suppressesDirectParentApplyWrites() {
		logger.WarnContext(ctx, "the data plane refused the pending control request; this operation-only drive leaves the shared apply-level request for the operator projection and keeps driving",
			append(apply.MutableLogAttrs(),
				"operation", string(operation),
				"requested_by", controlRequestCaller(controlReq),
				"apply_operation_id", scope.applyOperationID,
				"remote_apply_id", remoteID,
				"error_message", message)...)
		c.controlSendGate.recordSend(controlReq, time.Now())
		return false, nil
	}
	logger.WarnContext(ctx, "the data plane refused the pending control request; the schema change continues and settles on its own",
		append(apply.MutableLogAttrs(),
			"operation", string(operation),
			"requested_by", controlRequestCaller(controlReq),
			"remote_apply_id", remoteID,
			"error_message", message)...)
	// The durable record is rewritten for the operator by failPendingControlRequests;
	// the apply log lands on the same PR timeline, so it is rewritten here too rather
	// than naming a remote identifier that resolves to nothing on the control plane.
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, eventType,
		fmt.Sprintf("Pending %s request rejected by the data plane: %s%s", operation, apply.OperatorFacingMessage(message, remoteID), callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
	if err := failPendingControlRequests(ctx, c.storage, apply, operation, message, remoteID); err != nil {
		// Whether or not the request resolved, the refusal already decided that
		// nothing took effect, so the drive is owed the same answer.
		return false, fmt.Errorf("request remote gRPC %s for apply %s remote %s: refused with %q, and failing the pending %s request failed: %w", operation, apply.ApplyIdentifier, remoteID, message, operation, err)
	}
	c.controlSendGate.clear(controlReq.ID)
	return false, nil
}

// processPendingStopControlRequest consumes a durable stop request against this
// apply. Its return answers one question, and it is a question about the drive
// rather than about the request: whether this drive step must stand down and
// let the apply settle. Whether the request was resolved is a separate fact the
// return does not carry, and on this client the two are especially loose,
// because only a drive that owns the shared apply-level request resolves it: an
// operation-only drive leaves it pending for the operator projection whether it
// stands down or keeps going, and several branches stand down over a request
// they deliberately left pending. Nor does the return mean the stop took
// effect: an accepted stop the data plane is still working through keeps the
// drive going, and a completed stop with a start already queued keeps it going
// so the same claim resumes from there. So a new branch owes the drive an
// answer about its own disposition, not about its bookkeeping.
func (c *GRPCClient) processPendingStopControlRequest(ctx context.Context, apply *storage.Apply, scope applyTaskScope) (standDown bool, err error) {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop)
	if err != nil {
		return false, err
	}
	if controlReq == nil {
		return false, nil
	}
	logger := c.applyLogger(apply)
	if scope.suppressesDirectParentApplyWrites() {
		// An operation-only drive must not complete the apply-level stop
		// request: the operator projection owns it and completes it once the
		// parent apply derives terminal. If the parent is already terminal in
		// storage there is no more remote work for this drive to do, so leave
		// the stop pending for the operator projection to resolve; otherwise
		// fall through so this drive can still stop its own operation's remote
		// work and leave the parent stop pending for the operator.
		storedApply, err := c.storage.Applies().Get(ctx, apply.ID)
		if err != nil {
			return true, fmt.Errorf("load apply %s before leaving pending stop for operator projection: %w", apply.ApplyIdentifier, err)
		}
		if storedApply == nil {
			return true, fmt.Errorf("load apply %s before leaving pending stop for operator projection: %w", apply.ApplyIdentifier, storage.ErrApplyNotFound)
		}
		if state.IsTerminalApplyState(storedApply.State) {
			*apply = *storedApply
			logOperationDriveLeavesParentStop(logger, apply, scope)
			return true, nil
		}
	} else if completed, err := completePendingStopIfStoredApplyResolved(ctx, c.storage, logger, apply); err != nil {
		return true, err
	} else if completed {
		logger.InfoContext(ctx, "completing pending gRPC stop request for resolved apply",
			append(apply.MutableLogAttrs(), "requested_by", controlRequestCaller(controlReq))...)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStopRequested,
			fmt.Sprintf("Pending remote stop request completed for resolved apply%s", callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		if pendingStart, startErr := pendingStartControlRequest(ctx, c.storage, apply); startErr != nil {
			return true, startErr
		} else if pendingStart != nil {
			return false, nil
		}
		return true, nil
	}
	if state.IsTerminalApplyState(apply.State) {
		if scope.suppressesDirectParentApplyWrites() {
			logOperationDriveLeavesParentStop(logger, apply, scope)
			return true, nil
		}
		logger.InfoContext(ctx, "completing pending gRPC stop request for terminal apply",
			append(apply.MutableLogAttrs(), "requested_by", controlRequestCaller(controlReq))...)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStopRequested,
			fmt.Sprintf("Pending remote stop request completed for terminal apply%s", callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		if err := completePendingStopControlRequest(ctx, c.storage, logger, apply); err != nil {
			return true, err
		}
		c.controlSendGate.clear(controlReq.ID)
		return true, nil
	}
	remoteID := scope.remoteApplyID(apply)
	if remoteID == "" {
		return c.settleUndispatchedControlRequest(ctx, apply, controlReq, scope, stopUndispatchedTerminalization(apply.DatabaseType), logOperationDriveLeavesParentStop)
	}

	// The data plane stores the stop durably on first receipt and its own
	// driver consumes it, so retransmission is redelivery insurance on a bounded
	// cadence — not a per-tick send (see the cancel counterpart).
	if now := time.Now(); c.controlSendGate.shouldSend(controlReq, now) {
		resp, err := c.client.Stop(ctx, &ternv1.StopRequest{
			ApplyId:     remoteID,
			Environment: apply.Environment,
			Caller:      controlReq.RequestedBy,
		})
		if err != nil {
			if completed, completeErr := c.completeRemoteStopFromTerminalProgress(ctx, apply, controlReq, scope); completeErr == nil && completed {
				return true, nil
			} else if completeErr != nil {
				return true, fmt.Errorf("request remote gRPC stop for apply %s remote %s: %w (terminal progress reconciliation also failed: %w)", apply.ApplyIdentifier, remoteID, err, completeErr)
			}
			return true, fmt.Errorf("request remote gRPC stop for apply %s remote %s: %w", apply.ApplyIdentifier, remoteID, err)
		}
		if resp == nil {
			return true, fmt.Errorf("request remote gRPC stop for apply %s remote %s: the data plane returned neither a response nor an error", apply.ApplyIdentifier, remoteID)
		}
		if !resp.Accepted {
			return c.failRefusedControlRequest(ctx, logger, apply, storage.ControlOperationStop, storage.LogEventStopRequested, controlReq, scope, remoteID, resp.ErrorMessage)
		}
		if c.controlSendGate.recordSend(controlReq, now) {
			c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStopRequested,
				fmt.Sprintf("Remote stop accepted for apply %s%s", remoteID, callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		} else {
			logRemoteControlResend(ctx, logger, apply, controlReq, now)
		}
	}

	progress, err := c.controlPathProgress(ctx, apply, remoteID, scope)
	if err != nil {
		return true, fmt.Errorf("sync remote gRPC stop for apply %s remote %s: %w", apply.ApplyIdentifier, remoteID, err)
	}
	remoteState := remoteProgressApplyState(progress.State, progress.Tables)
	if remoteState == "" {
		return true, fmt.Errorf("sync remote gRPC stop for apply %s remote %s: unmapped remote state %s", apply.ApplyIdentifier, remoteID, remoteApplyStateDescription(progress.State))
	}
	now := time.Now()
	priorState, priorStartedAt, priorUpdatedAt := apply.State, apply.StartedAt, apply.UpdatedAt
	if apply.StartedAt == nil && !state.IsState(remoteState, state.Apply.Pending) {
		apply.StartedAt = &now
	}
	apply.State = applyStateFromRemoteProgress(apply.State, remoteState, progress.Tables, false)
	apply.UpdatedAt = now
	if remoteProgressIsTerminal(progress.State, progress.Tables) {
		if err := c.reconcileTerminalRemoteProgress(ctx, apply, progress.Tables, now, scope); err != nil {
			return true, err
		}
		// An operation-only drive owns only its operation: the apply-level stop
		// request is shared across siblings and completed by the operator
		// projection once the parent derives terminal. Leave it pending here and
		// restore the in-memory parent apply fields the driver does not own, so
		// this operation's terminal remote state does not leak onto the shared
		// apply and let a later stop pass treat the parent as terminal.
		if scope.suppressesDirectParentApplyWrites() {
			apply.State, apply.StartedAt, apply.UpdatedAt = priorState, priorStartedAt, priorUpdatedAt
			logOperationDriveLeavesParentStop(logger, apply, scope)
			return true, nil
		}
		if err := completePendingStopControlRequest(ctx, c.storage, logger, apply); err != nil {
			return true, err
		}
		c.controlSendGate.clear(controlReq.ID)
		if pendingStart, startErr := pendingStartControlRequest(ctx, c.storage, apply); startErr != nil {
			return true, startErr
		} else if pendingStart != nil {
			return false, nil
		}
		return true, nil
	}

	storedTasks, err := c.loadApplyTasks(ctx, apply, scope)
	if err != nil {
		return true, fmt.Errorf("load tasks to sync remote gRPC stop for %s: %w", apply.ApplyIdentifier, err)
	}
	if err := c.syncStoredTasksFromRemoteTasks(ctx, apply, storedTasks, progress.Tables, now); err != nil {
		return true, err
	}
	if _, err := c.persistParentApply(ctx, apply, scope, "sync nonterminal gRPC stop"); err != nil {
		return true, fmt.Errorf("sync nonterminal remote gRPC stop state for %s: %w", apply.ApplyIdentifier, err)
	}
	logger.InfoContext(ctx, "remote gRPC stop request accepted and remains pending for remote apply owner",
		append(apply.MutableLogAttrs(),
			"requested_by", controlRequestCaller(controlReq),
			"remote_state", remoteState)...)
	return false, nil
}

// processPendingCancelControlRequest consumes a durable cancel request against
// this apply. Its return follows the same contract as the stop counterpart:
// standDown reports what this drive step must do, which is independent of both
// whether the request was resolved and whether a cancel took effect.
func (c *GRPCClient) processPendingCancelControlRequest(ctx context.Context, apply *storage.Apply, scope applyTaskScope) (standDown bool, err error) {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationCancel)
	if err != nil {
		return false, err
	}
	if controlReq == nil {
		return false, nil
	}
	logger := c.applyLogger(apply)
	if state.IsTerminalApplyState(apply.State) && !state.IsState(apply.State, state.Apply.Stopped) {
		if scope.suppressesDirectParentApplyWrites() {
			logOperationDriveLeavesParentCancel(logger, apply, scope)
			return true, nil
		}
		if err := settlePendingCancelForTerminalApply(ctx, c.storage, c.baseLogger(), apply); err != nil {
			return true, err
		}
		c.controlSendGate.clear(controlReq.ID)
		return true, nil
	}
	remoteID := scope.remoteApplyID(apply)
	if remoteID == "" {
		return c.settleUndispatchedControlRequest(ctx, apply, controlReq, scope, cancelUndispatchedTerminalization(), logOperationDriveLeavesParentCancel)
	}
	// The data plane stores the cancel durably on first receipt and its own
	// driver consumes it, so retransmission is redelivery insurance on a bounded
	// cadence — not a per-tick send, which floods the data plane with duplicate
	// cancels and the apply log with duplicate accept events while the remote
	// works (or fails) to consume the first one.
	if now := time.Now(); c.controlSendGate.shouldSend(controlReq, now) {
		resp, err := c.client.Cancel(ctx, &ternv1.CancelRequest{ApplyId: remoteID, Environment: apply.Environment, Caller: controlReq.RequestedBy})
		if err != nil {
			if completed, completeErr := c.completeRemoteCancelFromTerminalProgress(ctx, apply, controlReq, scope); completeErr == nil && completed {
				return true, nil
			} else if completeErr != nil {
				return true, fmt.Errorf("request remote gRPC cancel for apply %s remote %s: %w (terminal progress reconciliation also failed: %w)", apply.ApplyIdentifier, remoteID, err, completeErr)
			}
			return true, fmt.Errorf("request remote gRPC cancel for apply %s remote %s: %w", apply.ApplyIdentifier, remoteID, err)
		}
		if resp == nil {
			return true, fmt.Errorf("request remote gRPC cancel for apply %s remote %s: the data plane returned neither a response nor an error", apply.ApplyIdentifier, remoteID)
		}
		if !resp.Accepted {
			return c.failRefusedControlRequest(ctx, logger, apply, storage.ControlOperationCancel, storage.LogEventCancelRequested, controlReq, scope, remoteID, resp.ErrorMessage)
		}
		if c.controlSendGate.recordSend(controlReq, now) {
			c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventCancelRequested,
				fmt.Sprintf("Remote cancel accepted for apply %s%s", remoteID, callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
		} else {
			logRemoteControlResend(ctx, logger, apply, controlReq, now)
		}
	}
	progress, err := c.controlPathProgress(ctx, apply, remoteID, scope)
	if err != nil {
		return true, fmt.Errorf("sync remote gRPC cancel for apply %s remote %s: %w", apply.ApplyIdentifier, remoteID, err)
	}
	remoteState := remoteProgressApplyState(progress.State, progress.Tables)
	if remoteState == "" {
		return true, fmt.Errorf("sync remote gRPC cancel for apply %s remote %s: unmapped remote state %s", apply.ApplyIdentifier, remoteID, remoteApplyStateDescription(progress.State))
	}
	now := time.Now()
	priorState, priorStartedAt, priorUpdatedAt := apply.State, apply.StartedAt, apply.UpdatedAt
	apply.State = applyStateFromRemoteProgress(apply.State, remoteState, progress.Tables, false)
	apply.UpdatedAt = now
	// A stopped remote is not a cancel outcome: the data plane accepts Cancel
	// for stopped applies and its own driver consumes the durable request, so
	// completing here would consume a deliverable cancel while the remote is
	// merely stopped — the stored apply would freeze at stopped after the
	// remote cancels. Keep the request pending and sync the stopped snapshot
	// below; a later drive reconciles once the remote settles. (Mirrors
	// completeRemoteCancelFromTerminalProgress.)
	if remoteProgressIsTerminal(progress.State, progress.Tables) && progress.State != ternv1.State_STATE_STOPPED {
		if err := c.reconcileTerminalRemoteProgress(ctx, apply, progress.Tables, now, scope); err != nil {
			return true, err
		}
		if scope.suppressesDirectParentApplyWrites() {
			apply.State, apply.StartedAt, apply.UpdatedAt = priorState, priorStartedAt, priorUpdatedAt
			logOperationDriveLeavesParentCancel(logger, apply, scope)
			return true, nil
		}
		if err := settlePendingCancelForTerminalApply(ctx, c.storage, c.baseLogger(), apply); err != nil {
			return true, err
		}
		c.controlSendGate.clear(controlReq.ID)
		return true, nil
	}
	storedTasks, err := c.loadApplyTasks(ctx, apply, scope)
	if err != nil {
		return true, fmt.Errorf("load tasks to sync remote gRPC cancel for %s: %w", apply.ApplyIdentifier, err)
	}
	if err := c.syncStoredTasksFromRemoteTasks(ctx, apply, storedTasks, progress.Tables, now); err != nil {
		return true, err
	}
	if _, err := c.persistParentApply(ctx, apply, scope, "sync nonterminal gRPC cancel"); err != nil {
		return true, fmt.Errorf("sync nonterminal remote gRPC cancel state for %s: %w", apply.ApplyIdentifier, err)
	}
	logger.InfoContext(ctx, "remote gRPC cancel request accepted and remains pending for remote apply owner",
		append(apply.MutableLogAttrs(),
			"requested_by", controlRequestCaller(controlReq),
			"remote_state", remoteState)...)
	return false, nil
}

// settleUndispatchedControlRequest settles a pending stop or cancel for an apply
// that carries no remote apply id.
//
// Nothing remote exists to address exactly when
// undispatchedControlRequestSettlesLocally holds: either the dispatch path
// would treat this drive as a first dispatch — the same predicate dispatch
// itself trusts to mean no remote apply was ever created — or the dispatch
// state is stopped, which with no recorded remote apply id proves the work was
// stopped before it was ever dispatched. In both shapes the request is
// satisfied in control-plane storage alone and the operator's command
// completes: there is nothing to orphan.
//
// Every other shape is the ambiguous one — a dispatch may have created a remote
// apply whose response was lost. Settling locally would report the change
// stopped or cancelled while it kept running on the target, and because that
// leaves the apply terminal, nothing would ever revisit it to find out. So this
// declines to stand the drive down and lets it continue to the dispatch
// replay, which re-sends the dispatch under its original idempotency key. Once
// the replay recovers the remote apply id, the poll delivers the request to the
// remote apply that actually exists. If the replay is refused, the work fails
// closed and the pending stop and cancel fail with it, so the operator sees the
// rejection rather than a command no later claim would ever answer.
//
// The request must never be answered with an error here: it stays pending across
// the error, so every later claim would abort at this same point and the apply
// would occupy a driver on every poll without ever resolving.
func (c *GRPCClient) settleUndispatchedControlRequest(ctx context.Context, apply *storage.Apply, controlReq *storage.ApplyControlRequest, scope applyTaskScope, terminalization undispatchedTerminalization, leaveParentRequestPending func(*slog.Logger, *storage.Apply, applyTaskScope)) (bool, error) {
	logger := c.applyLogger(apply)
	caller := controlRequestCaller(controlReq)
	if !undispatchedControlRequestSettlesLocally(apply, scope) {
		logger.WarnContext(ctx, "leaving pending gRPC control request for the dispatch replay; an earlier dispatch may have created a remote apply, so the request cannot be satisfied locally",
			append(apply.MutableLogAttrs(),
				"control_operation", terminalization.controlOperation,
				"requested_by", caller,
				"dispatch_state", scope.dispatchState(apply))...)
		return false, nil
	}
	if scope.usesOperationRemoteResume() {
		// A multi-operation apply has one request shared by every deployment.
		// Settling this undispatched operation must not terminalize the parent or
		// complete the apply-level request: sibling deployments with their own
		// remote apply id still need to observe the durable command.
		if err := c.terminalizeUndispatchedApplyOperation(ctx, apply, caller, scope, terminalization); err != nil {
			return true, err
		}
		leaveParentRequestPending(logger, apply, scope)
		return true, nil
	}
	if err := c.terminalizeUndispatchedApply(ctx, apply, caller, scope, terminalization); err != nil {
		return true, err
	}
	var completeErr error
	if terminalization.controlOperation == storage.ControlOperationStop {
		completeErr = completePendingStopControlRequest(ctx, c.storage, logger, apply)
	} else {
		completeErr = completePendingControlRequests(ctx, c.storage, apply, terminalization.controlOperation)
	}
	if completeErr != nil {
		return true, completeErr
	}
	c.controlSendGate.clear(controlReq.ID)
	return true, nil
}

// controlPathProgress polls remote progress on behalf of a control-request path
// and mirrors any control rejections and the resume window the response
// carries. A cancel or stop that reconciles a terminal remote ends the drive,
// so the regular poll loop never runs again: a rejection the data plane
// settled after the last regular poll, or the window a stopped remote reports,
// reaches the operator only if it is mirrored from here.
//
// A progress read that proves the data plane no longer has the remote apply
// fails the apply, as the poll loop does for the same answers: NotFound, or no
// active schema change for the exact apply id. The control processors run
// before the poll loop's own check, so without this a pending stop or cancel
// exits the drive on every claim and the request never resolves (CO-2). The
// failed apply is terminal, which is what lets the terminal sweep settle the
// request. The error wraps errControlPathRemoteApplyMissing so a caller that
// would otherwise retry the request can tell the apply is already settled. A
// cancel can be pending on an apply that is already stopped, so a stopped apply
// is failed with the variant that may supersede the stopped row, as the
// stopped-state check does for the same answers.
//
// Only this read decides, never the control RPC's own error: Cancel answers a
// plain Internal for failures that leave the remote apply alive. Any other
// progress error, such as Unavailable or DeadlineExceeded, means the remote is
// unreachable rather than gone and stays retryable.
func (c *GRPCClient) controlPathProgress(ctx context.Context, apply *storage.Apply, remoteID string, scope applyTaskScope) (*ternv1.ProgressResponse, error) {
	progress, err := c.remoteProgress(ctx, apply, scope, remoteID)
	if message, missing := missingRemoteApplyMessage(remoteID, progress, err); missing {
		failMissing := c.failMissingRemoteApply
		if state.IsState(apply.State, state.Apply.Stopped) {
			failMissing = c.failMissingStoppedRemoteApply
		}
		failErr := failMissing(ctx, apply, message, err, scope)
		return nil, fmt.Errorf("%w: %w", errControlPathRemoteApplyMissing, failErr)
	}
	if err != nil {
		return nil, err
	}
	c.mirrorRemoteControlRejections(ctx, apply, remoteID, progress.SettledControlRequests)
	// A stop that reconciles a stopped remote completes its request and ends the
	// drive before the poll loop reads that response, so the window to resume
	// has to be stored here, ahead of the completion that tells the operator the
	// stop landed. No later poll runs once the drive stands down, so a failed
	// write fails the read: the control request stays pending and the next drive
	// stores the window before completing it (CO-12). A write that keeps
	// failing, such as metadata the column refuses, keeps the request pending
	// on every claim, and each claim logs the save error. That is deliberate: a
	// stop reported complete without its window would let a start through after
	// the window closed.
	var resumeWindow remoteResumeWindowMirror
	if err := c.mirrorRemoteResumeWindow(ctx, apply, scope, progress, &resumeWindow); err != nil {
		return nil, fmt.Errorf("store the resume window remote apply %s reports: %w", remoteID, err)
	}
	return progress, nil
}

// errControlPathRemoteApplyMissing marks an error from controlPathProgress as
// the data plane no longer having the remote apply.
var errControlPathRemoteApplyMissing = errors.New("the data plane no longer has the remote apply")

// missingRemoteApplyMessage reports whether a progress read proves the data
// plane no longer has the remote apply, with the reason to record on the
// failed apply.
func missingRemoteApplyMessage(remoteID string, progress *ternv1.ProgressResponse, err error) (message string, missing bool) {
	if status.Code(err) == codes.NotFound {
		return fmt.Sprintf("remote apply %s was not found by data plane while processing a pending control request", remoteID), true
	}
	if err == nil && progress.GetState() == ternv1.State_STATE_NO_ACTIVE_CHANGE {
		return fmt.Sprintf("remote apply %s returned no active schema change while processing a pending control request", remoteID), true
	}
	return "", false
}

// processPendingCancelOrStopControlRequest consumes whichever of the two the
// operator issued, cancel first because it is the stronger intent. standDown
// carries whichever processor answered, so the drive stands down only when the
// apply is really settling stopped or cancelled.
func (c *GRPCClient) processPendingCancelOrStopControlRequest(ctx context.Context, apply *storage.Apply, scope applyTaskScope) (standDown bool, err error) {
	if standDown, err := c.processPendingCancelControlRequest(ctx, apply, scope); standDown || err != nil {
		return standDown, err
	}
	return c.processPendingStopControlRequest(ctx, apply, scope)
}

func (c *GRPCClient) completeRemoteStopFromTerminalProgress(ctx context.Context, apply *storage.Apply, controlReq *storage.ApplyControlRequest, scope applyTaskScope) (bool, error) {
	logger := c.applyLogger(apply)
	// Route the remote apply id through the scope: an operation-scoped drive
	// tracks its remote apply on the operation, not on the parent apply's
	// ExternalID.
	remoteID := scope.remoteApplyID(apply)
	progress, err := c.controlPathProgress(ctx, apply, remoteID, scope)
	if errors.Is(err, errControlPathRemoteApplyMissing) {
		return false, err
	}
	if err != nil {
		logger.WarnContext(ctx, "remote gRPC stop error could not be reconciled from progress",
			append(apply.MutableLogAttrs(),
				"remote_apply_id", remoteID,
				"requested_by", controlRequestCaller(controlReq),
				"error", err)...)
		return false, nil
	}
	if !remoteProgressIsTerminal(progress.State, progress.Tables) {
		logger.WarnContext(ctx, "remote gRPC stop error found nonterminal progress; durable stop request remains pending for operator retry",
			append(apply.MutableLogAttrs(),
				"remote_apply_id", remoteID,
				"requested_by", controlRequestCaller(controlReq),
				"remote_state", progress.State.String(),
				"remote_state_number", int32(progress.State))...)
		return false, nil
	}
	remoteState := ProtoStateToStorage(progress.State)
	if remoteState == "" {
		return false, fmt.Errorf("sync remote gRPC stop for apply %s remote %s after stop error: unmapped remote state %s", apply.ApplyIdentifier, remoteID, remoteApplyStateDescription(progress.State))
	}
	now := time.Now()
	priorState, priorStartedAt, priorUpdatedAt, priorErrorMessage := apply.State, apply.StartedAt, apply.UpdatedAt, apply.ErrorMessage
	if apply.StartedAt == nil && !state.IsState(remoteState, state.Apply.Pending) {
		apply.StartedAt = &now
	}
	apply.State = applyStateFromRemoteProgress(apply.State, remoteState, progress.Tables, false)
	apply.ErrorMessage = remoteProgressErrorMessage(apply.State, progress.ErrorMessage, apply.ErrorMessage)
	apply.UpdatedAt = now
	if err := c.reconcileTerminalRemoteProgress(ctx, apply, progress.Tables, now, scope); err != nil {
		return false, err
	}
	// An operation-only drive owns only its operation: the apply-level stop
	// request is shared across siblings and completed by the operator projection
	// once the parent derives terminal. Leave it pending here and restore the
	// in-memory parent apply fields the driver does not own, so this operation's
	// terminal remote state does not leak onto the shared apply and let a later
	// stop pass treat the parent as terminal.
	if scope.suppressesDirectParentApplyWrites() {
		apply.State, apply.StartedAt, apply.UpdatedAt, apply.ErrorMessage = priorState, priorStartedAt, priorUpdatedAt, priorErrorMessage
		logOperationDriveLeavesParentStop(logger, apply, scope)
		return true, nil
	}
	if err := completePendingStopControlRequest(ctx, c.storage, logger, apply); err != nil {
		return false, err
	}
	c.controlSendGate.clear(controlReq.ID)
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStopRequested,
		fmt.Sprintf("Remote stop request completed from terminal progress (remote state: %s) after stop error%s", remoteState, callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
	return true, nil
}

// completeRemoteCancelFromTerminalProgress reconciles a failed remote cancel
// against the remote's actual progress. A remote apply that is already
// terminal (for example a cancel consumed on a previous drive before the
// driver could persist it) rejects a re-sent Cancel; that rejection means the
// requested outcome already happened, so the drive must reconcile the stored
// apply to the remote's terminal state and complete the durable cancel request
// instead of failing the resume and leaving the apply claimable forever. A
// remote that is still active — or stopped, since stopped remotes remain
// cancellable — keeps the durable request pending for the next drive to retry.
func (c *GRPCClient) completeRemoteCancelFromTerminalProgress(ctx context.Context, apply *storage.Apply, controlReq *storage.ApplyControlRequest, scope applyTaskScope) (bool, error) {
	logger := c.applyLogger(apply)
	// Route the remote apply id through the scope: an operation-scoped drive
	// tracks its remote apply on the operation, not on the parent apply's
	// ExternalID.
	remoteID := scope.remoteApplyID(apply)
	progress, err := c.controlPathProgress(ctx, apply, remoteID, scope)
	if errors.Is(err, errControlPathRemoteApplyMissing) {
		return false, err
	}
	if err != nil {
		logger.WarnContext(ctx, "remote gRPC cancel error could not be reconciled from progress",
			append(apply.MutableLogAttrs(),
				"remote_apply_id", remoteID,
				"requested_by", controlRequestCaller(controlReq),
				"error", err)...)
		return false, nil
	}
	if !remoteProgressIsTerminal(progress.State, progress.Tables) {
		logger.WarnContext(ctx, "remote gRPC cancel error found nonterminal progress; durable cancel request remains pending for operator retry",
			append(apply.MutableLogAttrs(),
				"remote_apply_id", remoteID,
				"requested_by", controlRequestCaller(controlReq),
				"remote_state", progress.State.String(),
				"remote_state_number", int32(progress.State))...)
		return false, nil
	}
	// A stopped remote is not a cancel outcome: the data plane accepts Cancel
	// for stopped applies, so the failed Cancel cannot have been an
	// already-terminal rejection. Completing the request here would consume a
	// deliverable cancel and let a pending start resume a change the user
	// cancelled. Keep the durable request pending for retry.
	if progress.State == ternv1.State_STATE_STOPPED {
		logger.WarnContext(ctx, "remote gRPC cancel error found stopped progress; stopped remotes remain cancellable so the durable cancel request remains pending for retry",
			append(apply.MutableLogAttrs(),
				"remote_apply_id", remoteID,
				"requested_by", controlRequestCaller(controlReq))...)
		return false, nil
	}
	remoteState := ProtoStateToStorage(progress.State)
	if remoteState == "" {
		return false, fmt.Errorf("sync remote gRPC cancel for apply %s remote %s after cancel error: unmapped remote state %s", apply.ApplyIdentifier, remoteID, remoteApplyStateDescription(progress.State))
	}
	now := time.Now()
	priorState, priorStartedAt, priorUpdatedAt, priorErrorMessage := apply.State, apply.StartedAt, apply.UpdatedAt, apply.ErrorMessage
	if apply.StartedAt == nil && !state.IsState(remoteState, state.Apply.Pending) {
		apply.StartedAt = &now
	}
	apply.State = applyStateFromRemoteProgress(apply.State, remoteState, progress.Tables, false)
	apply.ErrorMessage = remoteProgressErrorMessage(apply.State, progress.ErrorMessage, apply.ErrorMessage)
	apply.UpdatedAt = now
	if err := c.reconcileTerminalRemoteProgress(ctx, apply, progress.Tables, now, scope); err != nil {
		return false, err
	}
	// An operation-only drive owns only its operation: the apply-level cancel
	// request is shared across siblings and completed by the operator projection
	// once the parent derives terminal. Leave it pending here and restore the
	// in-memory parent apply fields the driver does not own, so this operation's
	// terminal remote state does not leak onto the shared apply and let a later
	// cancel pass treat the parent as terminal.
	if scope.suppressesDirectParentApplyWrites() {
		apply.State, apply.StartedAt, apply.UpdatedAt, apply.ErrorMessage = priorState, priorStartedAt, priorUpdatedAt, priorErrorMessage
		logOperationDriveLeavesParentCancel(logger, apply, scope)
		return true, nil
	}
	// The settle writes the apply event that tells the operator whether their
	// cancel took effect. What it cannot say is that this outcome was recovered
	// from the remote's progress after the Cancel call itself errored, which is
	// the context someone triaging the failed call needs.
	logger.InfoContext(ctx, "remote gRPC cancel error reconciled from terminal progress; settling the durable cancel request",
		append(apply.MutableLogAttrs(),
			"remote_apply_id", remoteID,
			"requested_by", controlRequestCaller(controlReq),
			"remote_state", remoteState)...)
	if err := settlePendingCancelForTerminalApply(ctx, c.storage, c.baseLogger(), apply); err != nil {
		return false, err
	}
	c.controlSendGate.clear(controlReq.ID)
	return true, nil
}

// undispatchedTerminalization describes how a drive settles work that was never
// dispatched to the data plane. A control operation that arrives before dispatch
// is satisfied entirely in control-plane storage — there is no remote apply to
// address — so each operation supplies the states it terminalizes to and the
// vocabulary its operator-facing log lines use.
type undispatchedTerminalization struct {
	taskState      string
	applyState     string
	operationState string
	logEvent       string
	// verb reads in "Remote apply <verb> before dispatch".
	verb string
	// controlOperation names the durable request being settled. It is the
	// noun, so operator text reads "pending apply <controlOperation> request"
	// where the verb would read as a state.
	controlOperation storage.ControlOperation
}

// stopUndispatchedTerminalization is how a stop settles undispatched work. A
// stop is resumable on database types that can pause a change and terminal on
// those that cannot, so the states follow StopTerminatesChange.
func stopUndispatchedTerminalization(databaseType string) undispatchedTerminalization {
	terminalization := undispatchedTerminalization{
		taskState:        state.Task.Stopped,
		applyState:       state.Apply.Stopped,
		operationState:   state.ApplyOperation.Stopped,
		logEvent:         storage.LogEventStopRequested,
		verb:             "stopped",
		controlOperation: storage.ControlOperationStop,
	}
	if StopTerminatesChange(databaseType) {
		terminalization.taskState = state.Task.Cancelled
		terminalization.applyState = state.Apply.Cancelled
		terminalization.operationState = state.ApplyOperation.Cancelled
	}
	return terminalization
}

// cancelUndispatchedTerminalization is how a cancel settles undispatched work.
// A cancel is terminal on every database type, so it does not vary.
func cancelUndispatchedTerminalization() undispatchedTerminalization {
	return undispatchedTerminalization{
		taskState:        state.Task.Cancelled,
		applyState:       state.Apply.Cancelled,
		operationState:   state.ApplyOperation.Cancelled,
		logEvent:         storage.LogEventCancelRequested,
		verb:             "cancelled",
		controlOperation: storage.ControlOperationCancel,
	}
}

// terminalizeUndispatchedApply settles a whole apply that never reached the data
// plane: its tasks and the apply row move to the control operation's terminal
// states in control-plane storage alone. Already-terminal tasks are left as they
// are, so a partially settled apply is not rewritten.
func (c *GRPCClient) terminalizeUndispatchedApply(ctx context.Context, apply *storage.Apply, caller string, scope applyTaskScope, terminalization undispatchedTerminalization) error {
	now := time.Now()
	tasks, err := c.loadApplyTasks(ctx, apply, scope)
	if err != nil {
		return fmt.Errorf("load tasks for undispatched %s %s: %w", terminalization.controlOperation, apply.ApplyIdentifier, err)
	}
	logger := c.applyLogger(apply)
	for _, task := range tasks {
		if state.IsTerminalTaskState(task.State) {
			logger.InfoContext(ctx, "leaving terminal gRPC task unchanged while settling an undispatched control request",
				"task_id", task.TaskIdentifier,
				"table", task.TableName,
				"task_state", task.State,
				"control_operation", terminalization.controlOperation)
			continue
		}
		task.State = terminalization.taskState
		if state.IsState(terminalization.taskState, state.Task.Cancelled) {
			task.CompletedAt = &now
		}
		task.UpdatedAt = now
		if err := c.storage.Tasks().Update(ctx, task); err != nil {
			return fmt.Errorf("update task %s for undispatched %s %s: %w", task.TaskIdentifier, terminalization.controlOperation, apply.ApplyIdentifier, err)
		}
	}
	oldState := apply.State
	apply.State = terminalization.applyState
	apply.CompletedAt = nil
	if state.IsState(terminalization.applyState, state.Apply.Cancelled) {
		apply.CompletedAt = &now
	}
	apply.UpdatedAt = now
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		return fmt.Errorf("update undispatched %s gRPC apply %s: %w", terminalization.controlOperation, apply.ApplyIdentifier, err)
	}
	releaseActiveApplyForDriveOutcome(ctx, apply, oldState)
	c.logApplyStateTransition(ctx, apply, storage.LogLevelInfo, fmt.Sprintf("Remote apply %s before dispatch: %s%s", terminalization.verb, apply.State, callerApplyLogSuffix(caller)), oldState)
	return nil
}

// terminalizeUndispatchedApplyOperation settles a single undispatched operation
// of a multi-operation apply. It terminalizes only this operation's tasks and
// the operation row, never the parent apply, and never completes the
// apply-level control request: that request is shared across deployments and
// must remain pending so sibling operations with their own remote apply id
// still observe it.
func (c *GRPCClient) terminalizeUndispatchedApplyOperation(ctx context.Context, apply *storage.Apply, caller string, scope applyTaskScope, terminalization undispatchedTerminalization) error {
	if !scope.usesOperationRemoteResume() {
		return fmt.Errorf("undispatched operation %s for apply %s requires multi-operation scope", terminalization.controlOperation, apply.ApplyIdentifier)
	}
	op := scope.operation
	logger := c.applyLogger(apply)
	oldState, err := c.settleUndispatchedOperationRows(ctx, apply, scope, terminalization.taskState, terminalization.operationState,
		"requested_by", caller, "control_operation", terminalization.controlOperation)
	if err != nil {
		return fmt.Errorf("settle undispatched operation %s %s: %w", terminalization.controlOperation, apply.ApplyIdentifier, err)
	}
	logger.InfoContext(ctx, "settled undispatched multi-operation gRPC apply operation; apply-level control request remains pending for siblings",
		append(apply.MutableLogAttrs(),
			"apply_operation_id", op.ID,
			"operation_deployment", op.Deployment,
			"requested_by", caller,
			"control_operation", terminalization.controlOperation,
			"old_operation_state", oldState,
			"new_operation_state", terminalization.operationState)...)
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, terminalization.logEvent,
		fmt.Sprintf("Remote apply operation %d (deployment %s) %s before dispatch: %s%s. Pending apply %s request remains for sibling operations", op.ID, op.Deployment, terminalization.verb, terminalization.operationState, callerApplyLogSuffix(caller), terminalization.controlOperation), "", "")
	return nil
}

// settleUndispatchedOperationRows moves an undispatched operation's tasks and
// its operation row to the given states, in control-plane storage alone, and
// returns the operation's state before the write. Tasks already terminal are
// left as they are, and the line logged for each carries reasonAttrs, which
// say why the operation is being settled. The parent apply is never written:
// in a multi-operation apply the rollout projection derives it from its
// operations.
func (c *GRPCClient) settleUndispatchedOperationRows(ctx context.Context, apply *storage.Apply, scope applyTaskScope, taskState, operationState string, reasonAttrs ...any) (string, error) {
	op := scope.operation
	now := time.Now()
	tasks, err := c.loadApplyTasks(ctx, apply, scope)
	if err != nil {
		return "", fmt.Errorf("load tasks for apply_operation %d: %w", op.ID, err)
	}
	logger := c.applyLogger(apply)
	for _, task := range tasks {
		if state.IsTerminalTaskState(task.State) {
			logger.InfoContext(ctx, "leaving terminal gRPC task unchanged while settling an undispatched operation",
				append(append(apply.MutableLogAttrs(),
					"apply_operation_id", op.ID,
					"operation_deployment", op.Deployment,
					"task_id", task.TaskIdentifier,
					"table", task.TableName,
					"task_state", task.State,
					"settled_task_state", taskState),
					reasonAttrs...)...)
			continue
		}
		task.State = taskState
		if state.IsState(taskState, state.Task.Cancelled) {
			task.CompletedAt = &now
		}
		task.UpdatedAt = now
		if err := c.storage.Tasks().Update(ctx, task); err != nil {
			// Tasks settled before this one stay settled, so the operation's
			// task set is only partly settled. ErrTaskVerdictRefused leaves the
			// operation row as found and claimable rather than derived from it.
			return "", fmt.Errorf("%w: update task %s of apply_operation %d to %s: %w", ErrTaskVerdictRefused, task.TaskIdentifier, op.ID, taskState, err)
		}
	}
	oldState := op.State
	if state.IsState(operationState, state.ApplyOperation.Cancelled) {
		if err := c.storage.ApplyOperations().MarkTerminal(ctx, op.ID, operationState); err != nil {
			return "", fmt.Errorf("mark apply_operation %d %s: %w", op.ID, operationState, err)
		}
		op.CompletedAt = &now
	} else {
		if err := c.storage.ApplyOperations().UpdateState(ctx, op.ID, operationState); err != nil {
			return "", fmt.Errorf("mark apply_operation %d %s: %w", op.ID, operationState, err)
		}
		op.CompletedAt = nil
	}
	op.State = operationState
	op.UpdatedAt = now
	return oldState, nil
}

func (c *GRPCClient) Start(ctx context.Context, req *ternv1.StartRequest) (*ternv1.StartResponse, error) {
	return c.client.Start(ctx, req)
}

// remoteStartCommandID names the operator command a pending start request
// carries, the same on every send of it, as remoteCutoverCommandID does for a
// cutover. A caller may hold a request it read before the operator issued the
// start again. Its send then carries the older revision's id, which the data
// plane reads as a delayed send of that command and joins to the newer pending
// request, so the stale id never revives or refuses the newer start.
func remoteStartCommandID(controlReq *storage.ApplyControlRequest) string {
	return storage.NewControlCommandID(controlReq.ID, controlReq.Revision)
}

// remoteStartAnswer is the outcome of a Start call: the call's error, or a
// refusal when the data plane answered without accepting the start. A data
// plane answers a re-send of a start it already failed that way, with the
// failure's reason.
func remoteStartAnswer(resp *ternv1.StartResponse, err error) error {
	if err != nil {
		return err
	}
	if !resp.GetAccepted() {
		reason := resp.GetErrorMessage()
		if reason == "" {
			reason = "it gave no reason. The cause is in the data plane's server log"
		}
		return fmt.Errorf("the data plane did not accept the start: %s", reason)
	}
	return nil
}

func (c *GRPCClient) Revert(ctx context.Context, req *ternv1.RevertRequest) (*ternv1.RevertResponse, error) {
	return c.client.Revert(ctx, req)
}

func (c *GRPCClient) SkipRevert(ctx context.Context, req *ternv1.SkipRevertRequest) (*ternv1.SkipRevertResponse, error) {
	return c.client.SkipRevert(ctx, req)
}

func (c *GRPCClient) Health(ctx context.Context) error {
	_, err := c.client.Health(ctx, &ternv1.HealthRequest{})
	return err
}

// DriverCapacity reads the drivers the deployment's live servers run.
// It returns nil without an error when the deployment answers Unimplemented,
// which a deployment running an older SchemaBot does.
func (c *GRPCClient) DriverCapacity(ctx context.Context) (*DriverCapacity, error) {
	resp, err := c.client.DriverCapacity(ctx, &ternv1.DriverCapacityRequest{})
	if status.Code(err) == codes.Unimplemented {
		c.baseLogger().DebugContext(ctx, "deployment does not report its driver capacity", "address", c.address)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read driver capacity: %w", err)
	}
	return &DriverCapacity{
		LiveServers:            int(resp.GetLiveServers()),
		Drivers:                int(resp.GetDrivers()),
		DeferredCutoverDrivers: int(resp.GetDeferredCutoverDrivers()),
		MaxDriversPerApply:     int(resp.GetMaxDriversPerApply()),
	}, nil
}

// applyTaskScope selects which task rows the remote drive re-queries and where
// the remote Tern apply id for the drive is read and written. The zero value
// scopes to the whole apply (all its operations) and uses the parent
// applies.external_id, matching the single-operation behaviour. An
// operation-scoped value restricts the drive to a single apply_operation (one
// deployment) so a driver can advance one deployment independently of its
// siblings; when the parent owns more than one operation it also routes the
// remote apply id through that operation's external_id instead of the shared
// parent external_id, so one deployment never reuses or overwrites another
// deployment's remote apply id.
type applyTaskScope struct {
	applyOperationID int64

	// operation is the claimed apply_operation row, loaded and validated for
	// operation-scoped drives. nil for whole-apply drives.
	operation *storage.ApplyOperation

	// multiOperation is true only when the parent apply owns more than one
	// operation. Deployment equality is not enough to detect this: the primary
	// operation of a multi-op apply shares apply.Deployment, so the operation
	// count is the authoritative signal for routing the remote apply id per op.
	multiOperation bool

	// operationLeaseOnly is true when the drive was claimed under an operation
	// lease with no parent apply lease, which is how the operator claims any
	// operation — including the sole operation of a single-operation apply.
	// Such a drive owns its operation row and nothing else: storage refuses a
	// direct parent write from that context, and the rollout projection moves
	// the parent state instead. Operation count cannot stand in for this, and a
	// drive that assumes it can write the parent because it counted one
	// operation loses every parent write to the storage guard.
	operationLeaseOnly bool

	// tasklessOperation is true when the claimed operation carries no task rows,
	// so nothing derives its terminal state but this drive.
	tasklessOperation bool

	// deploymentOperationKeys is the operation-key set the claimed operation's
	// deployment dispatches, excluding members already converged at creation.
	// Captured from the parent's operation rows at claim load, it includes
	// dispatched siblings that have since completed. Deployment-keyed dispatches
	// send it as the generation manifest so the data plane knows the whole
	// generation from the first dispatch. Empty for whole-apply scopes.
	deploymentOperationKeys []string

	// memberTarget is the claimed operation's target when its deployment
	// addresses more than one target, and empty otherwise. The targets of such
	// a deployment share its one remote apply exactly as shards do, so the
	// target travels on the dispatch and the data plane qualifies the operation
	// key it derives exactly as the planner qualified the stored one: each
	// target attaches its own operation instead of replaying a sibling's.
	memberTarget string
}

func wholeApplyTaskScope() applyTaskScope {
	return applyTaskScope{}
}

func (s applyTaskScope) isOperationScoped() bool {
	return s.applyOperationID > 0
}

// usesOperationRemoteResume reports whether this drive owns only its claimed
// operation, so the remote apply id lives on that operation row rather than on
// the parent applies.external_id. Every operation-lease-only drive does,
// whatever the operation count: a drive that cannot write the parent cannot
// persist a remote apply id there either, and one that tries loses the id and
// dispatches the work a second time on the next claim. Whole-apply drives keep
// using the parent external_id.
func (s applyTaskScope) usesOperationRemoteResume() bool {
	return (s.multiOperation || s.operationLeaseOnly) && s.operation != nil
}

// suppressesDirectParentApplyWrites reports whether this drive must not write
// the parent applies row (state, heartbeat) or run parent-level side effects
// (parent stop-request completion, active-apply metrics). An operation-scoped
// drive owns only its operation: the parent applies.state is moved solely by the
// operation-authorized projection CAS in the operator. Whole-apply drives keep
// writing the parent directly.
func (s applyTaskScope) suppressesDirectParentApplyWrites() bool {
	return s.usesOperationRemoteResume()
}

// tasklessOperationScope reports whether this drive owns an operation with no
// task rows: a group_finalizer, or a work operation whose plan changes only
// VSchemas. The operator's task-derived operation→parent projection can never
// move such an operation row off pending, so the terminal remote state
// (completion or failure) would be lost and the parent would stay non-terminal
// with its target blocked. A drive that owns one must therefore persist its own
// operation row's terminal state, mirroring the local drive.
func (s applyTaskScope) tasklessOperationScope() bool {
	return s.isOperationScoped() && s.tasklessOperation
}

// planID resolves the plan this drive runs. A rollout member planned against
// its own live schema names its plan on its operation row, and dispatching the
// apply's plan there would send another target's DDL and record another
// target's plan identifier against this member's work. A whole-apply drive has
// no operation to name one, so it runs the apply's plan.
func (s applyTaskScope) planID(apply *storage.Apply) (int64, error) {
	if s.operation == nil {
		if apply == nil || apply.PlanID == 0 {
			return 0, fmt.Errorf("resolve plan for whole-apply drive: apply names no plan")
		}
		return apply.PlanID, nil
	}
	return storage.PlanIDForOperation(apply, s.operation)
}

// remoteApplyID resolves the remote Tern apply id sent on this drive's
// Progress/Stop/Start/Cutover calls. Operation-owning drives read the claimed
// operation's recorded remote apply id (which may be empty before dispatch);
// whole-apply drives read the parent external_id.
func (s applyTaskScope) remoteApplyID(apply *storage.Apply) string {
	if s.usesOperationRemoteResume() {
		if id := s.operation.RemoteApplyID(); id != "" {
			return id
		}
		// A sole operation's remote apply id is unambiguously its own, so a drive
		// that finds one recorded on the parent resumes it rather than dispatching
		// the work again. A multi-operation apply gets nothing here: the parent id
		// there belongs to whichever deployment dispatched last, and polling a
		// sibling's remote apply would report another deployment's outcome as this
		// one's.
		if !s.multiOperation {
			return apply.ExternalID
		}
		return ""
	}
	return apply.ExternalID
}

// generationOperationKeys returns the generation manifest a deployment-keyed
// dispatch carries: every operation key this deployment will send to the
// shared remote apply under the dispatch's idempotency key, the dispatch's own
// key included. It is non-empty exactly when the dispatch is deployment-keyed
// (usesOperationRemoteResume, mirroring remoteApplyIdempotencyKey): those are
// the dispatches that arrive one operation at a time, so the data plane needs
// the whole expected set to know when the shared apply's generation is
// complete. Whole-apply dispatches carry none — the dispatch is the whole
// generation.
//
// A redispatched operation declares the same set: it lands on the same remote
// apply as its first dispatch (see remoteApplyIdempotencyKey), whose
// generation is still the whole deployment.
func (s applyTaskScope) generationOperationKeys() []string {
	if !s.usesOperationRemoteResume() {
		return nil
	}
	return s.deploymentOperationKeys
}

// stampMemberTarget names the dispatch's rollout member target on the request,
// so the data plane derives the same target-qualified operation key the
// planner stored, and the table step the operation runs when the rollout runs
// table by table, so the data plane runs only that step's tables. A scope with
// no member target leaves the request untouched, keeping every single-target
// dispatch byte-for-byte what it was.
//
// A table step also carries every change of plan, the plan its target was
// planned with. A member's plan is stored where it was planned, and a member
// other than the primary is planned without the data plane storing anything,
// so the step's own table is not enough for the data plane to rebuild the
// plan the rest of the target's steps run from.
func (s applyTaskScope) stampMemberTarget(req *ternv1.ApplyRequest, plan *storage.Plan) {
	if s.memberTarget == "" {
		return
	}
	if req.Options == nil {
		req.Options = make(map[string]string)
	}
	req.Options[dispatchMemberTargetOption] = s.memberTarget
	if s.operation != nil && s.operation.RolloutStep > 0 {
		req.Options[dispatchRolloutStepOption] = strconv.Itoa(s.operation.RolloutStep)
		req.PlanDdlChanges = planToProtoTableChanges(plan)
	}
}

// sharesRemoteApplyWithSiblings reports whether this drive's operation is one
// of several its deployment dispatches into the deployment's one remote apply:
// a shard of a sharded deployment, or a target of a deployment that addresses
// several. The remote apply then holds every sibling's tasks, and only the
// operation's own remote operation says which of them are this drive's.
func (s applyTaskScope) sharesRemoteApplyWithSiblings() bool {
	return s.usesOperationRemoteResume() && len(s.deploymentOperationKeys) > 1
}

// remoteOperationScope returns the remote operation id this drive's Progress
// and Cutover calls are scoped to, or "" when they address the whole remote
// apply. An operation that shares its deployment's remote apply with sibling
// operations (a rollout member target, or a shard) has its own remote
// operation there, so its progress is that operation's and its cutover is for
// that operation alone; every other drive keeps the apply-level calls it
// always made. A member target whose remote operation id was never recorded
// cannot be told apart from its siblings, so it is refused. A shard dispatched
// by a build that did not record the id keeps the apply-level calls that build
// made (see dispatchedWithoutRemoteOperationID): its remote work runs on
// either way, and refusing would fail the operation while it does.
func (s applyTaskScope) remoteOperationScope() (string, error) {
	if s.operation == nil {
		return "", nil
	}
	if s.memberTarget != "" {
		if s.operation.ExternalOperationID == "" {
			return "", fmt.Errorf("rollout member target %s (apply_operation %d) records remote apply %s but no remote operation id, so its progress, cutover and control calls cannot be scoped apart from its sibling targets' and are refused. SchemaBot records both ids in one write, so this row was changed outside it: look up target %s's operation in remote apply %s on the data plane and record its id as this apply_operation's external_operation_id, then the next drive resumes it", s.memberTarget, s.operation.ID, s.operation.RemoteApplyID(), s.memberTarget, s.operation.RemoteApplyID())
		}
		return s.operation.ExternalOperationID, nil
	}
	if !s.sharesRemoteApplyWithSiblings() {
		return "", nil
	}
	return s.operation.ExternalOperationID, nil
}

// dispatchedWithoutRemoteOperationID reports whether this drive's operation
// shares its remote apply with sibling operations but records no remote
// operation id to scope its calls with, so they address the whole remote apply
// and its progress reads its siblings' tasks alongside its own.
func (s applyTaskScope) dispatchedWithoutRemoteOperationID() bool {
	return s.sharesRemoteApplyWithSiblings() && s.memberTarget == "" && s.operation.ExternalOperationID == ""
}

// acceptsUnscopedProgressAnswer reports whether a scoped progress answer that
// echoes no operation id is still this drive's to read. A data plane that does
// not scope progress leaves the echo empty and answers for the whole remote
// apply, the read a shard made before its progress was scoped, so a shard keeps
// that read rather than failing while its remote work runs on. A member
// target's progress is always scoped, so its unscoped answer is refused.
func (s applyTaskScope) acceptsUnscopedProgressAnswer(echoedOperationID string) bool {
	return s.memberTarget == "" && echoedOperationID == ""
}

// progressReadFromWholeApply reports whether a progress answer this drive
// accepted covers the whole remote apply its operation shares with sibling
// operations rather than the operation alone: the operation records no remote
// operation id, or the data plane did not scope its answer to it.
func (s applyTaskScope) progressReadFromWholeApply(resp *ternv1.ProgressResponse) bool {
	if s.dispatchedWithoutRemoteOperationID() {
		return true
	}
	return s.sharesRemoteApplyWithSiblings() && s.acceptsUnscopedProgressAnswer(resp.GetApplyOperationId())
}

// remoteOperationNeverStarts reports whether a progress answer scoped to one
// operation says that operation will never start. The data plane decides it
// from its own operation row: no driver has claimed the operation and its
// apply has settled, which is how a halted rollout leaves the members it never
// reached. A data plane that does not report it leaves the field false, so the
// drive keeps polling as before.
func remoteOperationNeverStarts(resp *ternv1.ProgressResponse) bool {
	return resp.GetApplyOperationId() != "" && resp.GetOperationNeverStarts()
}

// remoteOperationNeverStartsMessage is the failure recorded on the tasks of an
// operation its remote apply settled before reaching. It names only the remote
// apply and the state the data plane reported, both SchemaBot's own values.
func remoteOperationNeverStartsMessage(remoteID string, applyState ternv1.State) string {
	settled := ProtoStateToStorage(applyState)
	if settled == "" {
		return fmt.Sprintf("remote apply %s settled before this operation started, so the data plane will not run it", remoteID)
	}
	return fmt.Sprintf("remote apply %s settled as %s before this operation started, so the data plane will not run it", remoteID, settled)
}

// neverStartedTaskState is the terminal state an operation's tasks take when
// its remote apply settled in remoteState before reaching it. A cancelled or
// reverted remote apply was ended by an operator, so its unreached members
// settle the same way and the rollout derives the verdict the data plane did.
// Any other settled state, a failure included, fails them.
func neverStartedTaskState(remoteState ternv1.State) string {
	switch ProtoStateToStorage(remoteState) {
	case state.Apply.Cancelled:
		return state.Task.Cancelled
	case state.Apply.Reverted:
		return state.Task.Reverted
	default:
		return state.Task.Failed
	}
}

// settleNeverStartedOperation records the outcome of an operation its remote
// apply settled in remoteState before reaching it: its tasks take
// neverStartedTaskState with message as the reason. Only the operation's own
// rows are written; the operator derives the operation and the parent from
// them. A failure goes through markRemoteApplyFailed like every other remote
// failure. A drive that is not operation-scoped writes its parent directly,
// which only markRemoteApplyFailed knows how to do, so it fails closed there.
func (c *GRPCClient) settleNeverStartedOperation(ctx context.Context, apply *storage.Apply, scope applyTaskScope, remoteState ternv1.State, message string) error {
	taskState := neverStartedTaskState(remoteState)
	if taskState == state.Task.Failed {
		return c.markRemoteApplyFailed(ctx, apply, nil, message, false, scope)
	}
	logger := c.applyLogger(apply)
	if !scope.suppressesDirectParentApplyWrites() {
		logger.WarnContext(ctx, "never-started remote operation is settled as failed because this drive is not operation-scoped and writes its parent directly",
			append(apply.MutableLogAttrs(), "remote_apply_state", remoteState.String())...)
		return c.markRemoteApplyFailed(ctx, apply, nil, message, false, scope)
	}
	storedApply, transitionStatus, err := c.reloadStoredApplyForRemoteTransition(ctx, apply, false)
	if transitionStatus != storedApplyTransitionReady {
		logSkippedRemoteApplyTransition(ctx, logger, "settle never-started remote operation", apply, storedApply, transitionStatus, err)
		return err
	}
	tasks, err := c.loadApplyTasks(ctx, storedApply, scope)
	if err != nil {
		return fmt.Errorf("load tasks of operation %d to settle as %s: %w", scope.applyOperationID, taskState, err)
	}
	now := time.Now()
	for _, task := range tasks {
		if state.IsTerminalTaskState(task.State) {
			logger.InfoContext(ctx, "leaving terminal gRPC task unchanged while settling a never-started remote operation",
				"task_id", task.TaskIdentifier,
				"table", task.TableName,
				"task_state", task.State,
				"settled_task_state", taskState)
			continue
		}
		task.State = taskState
		task.ErrorMessage = message
		task.CompletedAt = &now
		task.UpdatedAt = now
		if err := c.storage.Tasks().Update(ctx, task); err != nil {
			return fmt.Errorf("settle task %s of operation %d as %s: %w", task.TaskIdentifier, scope.applyOperationID, taskState, err)
		}
	}
	// A task-less operation has no task rows to carry the outcome, so the
	// operator could never derive it; the drive settles the row itself.
	if scope.tasklessOperationScope() {
		if err := c.storage.ApplyOperations().MarkTerminal(ctx, scope.applyOperationID, taskState); err != nil {
			return fmt.Errorf("mark task-less apply_operation %d %s after its remote apply settled: %w", scope.applyOperationID, taskState, err)
		}
	}
	return nil
}

// logProgressReadFromWholeApply warns that this drive's progress covers its
// sibling operations' tasks alongside its own. The drive calls it once, not
// on every poll, since the cause holds for as long as the drive runs.
func (c *GRPCClient) logProgressReadFromWholeApply(ctx context.Context, apply *storage.Apply, scope applyTaskScope, remoteID string) {
	reason := "the data plane does not scope progress to an operation. Upgrade the data plane to read this operation's progress alone"
	if scope.dispatchedWithoutRemoteOperationID() {
		reason = "the operation records no remote operation id"
	}
	c.applyLogger(apply).WarnContext(ctx, "operation's progress is read from the whole remote apply it shares with its sibling operations",
		append(apply.MutableLogAttrs(),
			"reason", reason,
			"remote_apply_id", remoteID,
			"apply_operation_id", scope.operation.ID,
			"remote_operation_id", scope.operation.ExternalOperationID,
			"operation_key", scope.operation.OperationKey,
			"operation_deployment", scope.operation.Deployment)...)
	// The apply log names each task's shard on its state changes. When the
	// answer covers the whole remote apply, a task's state can come from a
	// sibling operation's matching task, so the apply log says so beside them.
	c.logApplyWarning(ctx, apply, wholeApplyProgressMessage(scope.operation.OperationKey, reason))
}

// wholeApplyProgressMessage tells the apply log's reader that an operation's
// task state changes are read from the whole remote apply, not from the
// operation alone, and why.
func wholeApplyProgressMessage(operationKey, reason string) string {
	return fmt.Sprintf("Progress for %s is read from the whole remote apply, so its task state changes can show a sibling's progress: %s",
		operationKey, reason)
}

// remoteProgress polls the remote apply for this drive, scoped to its remote
// operation when the drive's operation shares the remote apply with sibling
// operations (see remoteOperationScope). A scoped answer that names another
// operation is refused rather than read as this operation's state, and so is
// an unscoped one unless acceptsUnscopedProgressAnswer allows it.
func (c *GRPCClient) remoteProgress(ctx context.Context, apply *storage.Apply, scope applyTaskScope, remoteID string) (*ternv1.ProgressResponse, error) {
	return c.remoteProgressFrom(ctx, apply, scope, remoteID, c.directProgress)
}

// pollRemoteProgress is remoteProgress for the drive's poll loop. A poll
// scoped to an operation joins this client's next batched round for its
// remote apply, so the drives of every target that shares the remote apply
// ask the data plane once per round between them rather than once each. The
// answer is checked against the drive's scope exactly as a direct one is.
func (c *GRPCClient) pollRemoteProgress(ctx context.Context, apply *storage.Apply, scope applyTaskScope, remoteID string) (*ternv1.ProgressResponse, error) {
	return c.remoteProgressFrom(ctx, apply, scope, remoteID, c.batchedProgress)
}

// progressFetch asks the data plane for one Progress answer.
type progressFetch func(ctx context.Context, req *ternv1.ProgressRequest) (*ternv1.ProgressResponse, error)

func (c *GRPCClient) directProgress(ctx context.Context, req *ternv1.ProgressRequest) (*ternv1.ProgressResponse, error) {
	return c.client.Progress(ctx, req)
}

// batchedProgress answers a scoped Progress request from the remote apply's
// next batched round, and asks directly when the request is unscoped or the
// round could not answer it.
func (c *GRPCClient) batchedProgress(ctx context.Context, req *ternv1.ProgressRequest) (*ternv1.ProgressResponse, error) {
	if req.GetApplyOperationId() == "" {
		return c.directProgress(ctx, req)
	}
	key := progressBatchKey{remoteApplyID: req.GetApplyId(), environment: req.GetEnvironment()}
	resp, err := c.progressBatches.progress(ctx, c.client, c.baseLogger(), key, req.GetApplyOperationId())
	if errors.Is(err, errProgressBatchFallback) {
		return c.directProgress(ctx, req)
	}
	return resp, err
}

func (c *GRPCClient) remoteProgressFrom(ctx context.Context, apply *storage.Apply, scope applyTaskScope, remoteID string, fetch progressFetch) (*ternv1.ProgressResponse, error) {
	remoteOperationID, err := scope.remoteOperationScope()
	if err != nil {
		return nil, fmt.Errorf("poll remote apply %s for %s: %w", remoteID, apply.ApplyIdentifier, err)
	}
	resp, err := fetch(ctx, &ternv1.ProgressRequest{
		ApplyId:          remoteID,
		Environment:      apply.Environment,
		ApplyOperationId: remoteOperationID,
	})
	if err != nil {
		return resp, err
	}
	if remoteOperationID != "" && resp != nil && resp.GetApplyOperationId() != remoteOperationID {
		if scope.acceptsUnscopedProgressAnswer(resp.GetApplyOperationId()) {
			c.applyLogger(apply).DebugContext(ctx, "remote progress for a shard came back unscoped; reading the whole remote apply",
				append(apply.MutableLogAttrs(), "remote_apply_id", remoteID, "remote_operation_id", remoteOperationID)...)
			return resp, nil
		}
		c.applyLogger(apply).ErrorContext(ctx, "remote progress for an operation that shares its remote apply did not come back scoped to that operation; refusing to read the whole remote apply as this operation's",
			append(apply.MutableLogAttrs(),
				"remote_apply_id", remoteID,
				"remote_operation_id", remoteOperationID,
				"echoed_operation_id", resp.GetApplyOperationId(),
				"operation_key", scope.operation.OperationKey,
				"member_target", scope.memberTarget)...)
		return nil, fmt.Errorf("remote progress for apply %s operation %s came back scoped to %q. The data plane answered for the whole apply, which its sibling operations share", remoteID, remoteOperationID, resp.GetApplyOperationId())
	}
	return resp, nil
}

// dispatchState returns the state that governs the dispatch / ambiguity
// decision. A multi-operation drive keys on the claimed operation's state: the
// parent apply may already be running because a sibling deployment is active
// while this operation still needs its first remote dispatch.
func (s applyTaskScope) dispatchState(apply *storage.Apply) string {
	if s.usesOperationRemoteResume() {
		return s.operation.State
	}
	return apply.State
}

// loadOperationApplyTaskScope loads and validates the claimed apply_operation
// row and determines whether the parent apply is multi-operation. It fails
// closed on any mismatch so an operation-scoped drive can never act on another
// apply's row, a sibling deployment, or a row outside the parent's operation
// set.
func (c *GRPCClient) loadOperationApplyTaskScope(ctx context.Context, apply *storage.Apply, applyOperationID int64) (applyTaskScope, error) {
	operation, err := c.storage.ApplyOperations().Get(ctx, applyOperationID)
	if err != nil {
		return applyTaskScope{}, fmt.Errorf("load apply_operation %d for apply %s: %w", applyOperationID, apply.ApplyIdentifier, err)
	}
	if operation == nil {
		return applyTaskScope{}, fmt.Errorf("apply_operation %d not found for apply %s", applyOperationID, apply.ApplyIdentifier)
	}
	if operation.ApplyID != apply.ID {
		return applyTaskScope{}, fmt.Errorf("apply_operation %d belongs to apply %d, not %s (%d)", applyOperationID, operation.ApplyID, apply.ApplyIdentifier, apply.ID)
	}
	if operation.Deployment == "" {
		return applyTaskScope{}, fmt.Errorf("apply_operation %d for apply %s has no deployment", applyOperationID, apply.ApplyIdentifier)
	}
	if apply.Deployment != "" && apply.Deployment != operation.Deployment {
		return applyTaskScope{}, fmt.Errorf("apply %s deployment %q does not match apply_operation %d deployment %q", apply.ApplyIdentifier, apply.Deployment, applyOperationID, operation.Deployment)
	}
	ops, err := c.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return applyTaskScope{}, fmt.Errorf("list operations for apply %s: %w", apply.ApplyIdentifier, err)
	}
	found := false
	deploymentOperationKeys := make([]string, 0, len(ops))
	for _, op := range ops {
		if op.ID == applyOperationID {
			found = true
		}
		if op.Deployment != operation.Deployment {
			continue
		}
		// The manifest promises the data plane which keys will arrive. A
		// converged placeholder never dispatches, so its key is left out;
		// dispatched siblings keep StartedAt or a remote id and stay in. The
		// claimed operation is the one key this dispatch is about to send, so
		// it is always declared, whatever shape its row is in.
		if op.ID == applyOperationID || !op.IsConvergedPlaceholder() {
			deploymentOperationKeys = append(deploymentOperationKeys, op.OperationKey)
		}
	}
	if !found {
		return applyTaskScope{}, fmt.Errorf("apply_operation %d is not part of apply %s operation set", applyOperationID, apply.ApplyIdentifier)
	}
	memberTarget := ""
	if deploymentAddressesSeveralTargets(ops, operation.Deployment) {
		if operation.Target == "" {
			return applyTaskScope{}, fmt.Errorf("apply_operation %d of apply %s names no target, but its deployment %q addresses several, so SchemaBot will not dispatch work whose rollout member is unknown", applyOperationID, apply.ApplyIdentifier, operation.Deployment)
		}
		memberTarget = operation.Target
	}
	slices.Sort(deploymentOperationKeys)
	return applyTaskScope{
		applyOperationID:        applyOperationID,
		operation:               operation,
		multiOperation:          len(ops) > 1,
		operationLeaseOnly:      operationLeaseOnly(ctx),
		deploymentOperationKeys: deploymentOperationKeys,
		memberTarget:            memberTarget,
	}, nil
}

// deploymentAddressesSeveralTargets reports whether the operations of one
// deployment name more than one distinct target. It asks the same question the
// planner asks before qualifying the stored operation keys with the target
// (routing.MultiTargetDeployments), so a dispatch names its target exactly
// when the key it must derive carries one.
func deploymentAddressesSeveralTargets(ops []*storage.ApplyOperation, deployment string) bool {
	targets := make([]routing.ExecutionTarget, 0, len(ops))
	for _, op := range ops {
		if op == nil {
			continue
		}
		targets = append(targets, routing.ExecutionTarget{Deployment: op.Deployment, Target: op.Target})
	}
	return routing.MultiTargetDeployments(targets)[deployment]
}

// operationLeaseOnly reports whether the calling drive holds an operation lease
// and no parent apply lease, which is the storage rule for whether it may write
// the parent applies row. Reading it from the lease context keeps the drive's
// idea of what it owns identical to the one storage enforces, so a drive never
// attempts a write that is guaranteed to come back as a lost lease.
func operationLeaseOnly(ctx context.Context) bool {
	if _, hasOperationLease := storage.OperationLeaseFromContext(ctx); !hasOperationLease {
		return false
	}
	_, hasApplyLease := storage.ApplyLeaseFromContext(ctx)
	return !hasApplyLease
}

// remoteApplyIdempotencyKey derives the deduplication key the control plane
// stamps on every remote Apply dispatch. The key is stable across a re-dispatch
// of the same work, so a dispatch whose response was lost is replayed rather
// than duplicated.
//
// Operation-scoped drives key on the deployment, not the individual operation:
// every sibling operation a deployment dispatches carries the same key, so the
// data plane lands them on one remote apply — the first dispatch creates it,
// each sibling attaches its own operation, and the data plane tells the
// dispatches apart by the operation key it derives from each request's shape.
//
// The key never rotates for an operation-scoped drive, not even when the
// operation's own attempt advances on a retry. A deployment has exactly one
// data-plane apply, and an operation is redispatched only while it has no
// remote id, so the retry's work belongs on that one apply: either its first
// dispatch reached the data plane and the retry replays it, or it never did
// and the retry attaches it as the generation's missing operation. A rotated
// key would reach the data plane as a new generation, which takes the
// deployment over from the apply its siblings are still running on.
//
// The targets of a deployment that addresses several are siblings in exactly
// this sense: they share the deployment's key and so its one remote apply, and
// each attaches its own operation under the target-qualified key the dispatch
// names (see applyTaskScope.memberTarget).
//
// Whole-apply drives key on the parent apply alone and rotate on its attempt.
// The tuple is hashed so the stored key stays within the column width and is
// free of delimiter collisions between variable-length identifiers.
func remoteApplyIdempotencyKey(apply *storage.Apply, scope applyTaskScope) string {
	parts := []string{
		"schemabot-remote-apply-v1",
		apply.ApplyIdentifier,
	}
	if scope.usesOperationRemoteResume() {
		// The generation stays "0" so every dispatch of the deployment, retries
		// included, hashes to the key its first dispatch carried, including a
		// first dispatch an earlier build sent that is still in flight. An
		// earlier build's retries hashed the operation's attempt and key, which
		// this key never reproduces, so a retry such a build sent but never
		// recorded is not recovered here: upgrade from those builds while no
		// rollout operation is failed_retryable.
		parts = append(parts, "deployment", scope.operation.Deployment, "0")
	} else {
		parts = append(parts, "whole", strconv.Itoa(apply.Attempt))
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return "schemabot:v1:" + hex.EncodeToString(sum[:])
}

// verifyDispatchOperationKeyEcho checks an accepted ApplyResponse against the
// operation key the dispatched request's shape derives to. Deployment-keyed
// dispatches share one remote apply across sibling operations, so the apply id
// alone no longer proves the response addresses this dispatch's operation — the
// data plane echoes the operation key it resolved, and the control plane
// re-derives the same key from the request it sent (both planes share the
// derivation helpers). A mismatch means the response's ids belong to some other
// operation of the shared apply — most often a data plane too old to attach
// sibling operations, which aliases every sibling dispatch to the apply's
// first operation and echoes no key at all — so the dispatch must fail closed
// instead of persisting another operation's remote ids.
func verifyDispatchOperationKeyEcho(plan *storage.Plan, req *ternv1.ApplyRequest, resp *ternv1.ApplyResponse) error {
	scope, err := deriveDispatchScope(plan, req)
	if err != nil {
		return fmt.Errorf("derive dispatch scope for operation key echo check: %w", err)
	}
	expectedKey, _, err := operationIdentityForDispatch(scope)
	if err != nil {
		return fmt.Errorf("derive expected operation key for echo check: %w", err)
	}
	if resp.OperationKey != expectedKey {
		return fmt.Errorf("remote apply %q echoed operation key %q, expected %q: the response does not address this dispatch's operation (data plane may predate sibling-operation attach)", resp.ApplyId, resp.OperationKey, expectedKey)
	}
	// A rollout member target shares its deployment's remote apply with its
	// sibling targets, and its progress and cutover calls address its own
	// remote operation. A response that names none leaves nothing to address.
	if scope.memberTarget != "" && resp.ApplyOperationId == "" {
		return fmt.Errorf("remote apply %q accepted rollout member target %q without naming its remote operation. Its progress and cutover could not be told apart from its sibling targets'", resp.ApplyId, scope.memberTarget)
	}
	return nil
}

// persistRemoteApplyID stores the remote Tern apply id returned by dispatch.
// Single-operation drives keep it on the parent applies.external_id (mutated in
// place so the caller's Applies().Update persists it). Multi-operation drives
// write it to the claimed operation's external_id and never touch the parent
// external_id, refusing to overwrite a different existing id so one deployment
// can't clobber another deployment's remote apply id. Because deployment-keyed
// dispatch attaches every sibling operation into the deployment's one
// data-plane apply, all operations of a deployment must record the same remote
// apply id — an id that disagrees with the deployment's recorded id is refused
// fail-closed rather than giving one deployment two remote applies. That holds
// across the targets of a deployment that addresses several, which attach to
// its one remote apply as shards do; each operation records its own remote
// operation id.
func (c *GRPCClient) persistRemoteApplyID(ctx context.Context, apply *storage.Apply, scope applyTaskScope, remoteID, remoteOperationID string) error {
	if remoteID == "" {
		return fmt.Errorf("refusing to persist empty remote apply id for apply %s", apply.ApplyIdentifier)
	}
	if !scope.usesOperationRemoteResume() {
		apply.ExternalID = remoteID
		return nil
	}
	op := scope.operation
	current, err := c.storage.ApplyOperations().Get(ctx, op.ID)
	if err != nil {
		return fmt.Errorf("reload apply_operation %d before storing remote apply id: %w", op.ID, err)
	}
	if current.ApplyID != apply.ID {
		return fmt.Errorf("apply_operation %d belongs to apply %d, not %s (%d)", op.ID, current.ApplyID, apply.ApplyIdentifier, apply.ID)
	}
	currentRemoteID := current.RemoteApplyID()
	if currentRemoteID != "" && currentRemoteID != remoteID {
		// The same fail-closed class the deployment guard below counts: storing
		// this id would correlate the operation — and so its deployment — to a
		// second remote apply.
		c.applyLogger(apply).ErrorContext(ctx, "dispatch returned a remote apply id that disagrees with the one this operation already recorded; refusing to overwrite it",
			append(apply.MutableLogAttrs(),
				"apply_operation_id", op.ID,
				"operation_deployment", current.Deployment,
				"operation_key", current.OperationKey,
				"recorded_remote_apply_id", currentRemoteID,
				"refused_remote_apply_id", remoteID)...)
		metrics.RecordRemoteApplyDeploymentIDConflict(ctx, apply.Database, apply.Environment, current.Deployment)
		return fmt.Errorf("apply_operation %d already has remote apply id %q, so overwriting it with %q is refused", op.ID, currentRemoteID, remoteID)
	}
	if err := c.guardDeploymentRemoteApplyID(ctx, apply, current, remoteID); err != nil {
		return err
	}
	if remoteOperationID != "" && current.ExternalOperationID != "" && current.ExternalOperationID != remoteOperationID {
		return fmt.Errorf("apply_operation %d already has remote apply_operation id %q, so overwriting it with %q is refused", op.ID, current.ExternalOperationID, remoteOperationID)
	}
	// Both ids land in one write. A member target that recorded its remote
	// apply without its remote operation would be stuck: it is never
	// dispatched again, because it already has a remote apply, and its
	// progress, cutover and control calls are refused, because nothing tells
	// its operation apart from its sibling targets'.
	if err := c.storage.ApplyOperations().SaveExternalID(ctx, apply.ID, op.ID, remoteID, remoteOperationID); err != nil {
		// The store re-verifies the deployment invariant under row locks inside
		// the writing transaction, so a sibling dispatch that persisted between
		// the guard's read above and this write still cannot give the deployment
		// a second remote apply — it is refused here instead.
		if errors.Is(err, storage.ErrRemoteApplyDeploymentIDConflict) {
			c.applyLogger(apply).ErrorContext(ctx, "a concurrent sibling dispatch recorded a different remote apply id for the deployment; refusing to give one deployment two remote applies",
				append(apply.MutableLogAttrs(),
					"apply_operation_id", op.ID,
					"operation_deployment", current.Deployment,
					"operation_key", current.OperationKey,
					"refused_remote_apply_id", remoteID,
					"error", err)...)
			metrics.RecordRemoteApplyDeploymentIDConflict(ctx, apply.Database, apply.Environment, current.Deployment)
		}
		return fmt.Errorf("store remote apply id for apply_operation %d: %w", op.ID, err)
	}
	op.ExternalID = remoteID
	if remoteOperationID != "" {
		op.ExternalOperationID = remoteOperationID
	}
	c.applyLogger(apply).InfoContext(ctx, "stored remote gRPC apply identifiers for operation",
		"apply_operation_id", op.ID,
		"operation_deployment", op.Deployment,
		"operation_key", op.OperationKey,
		"operation_kind", op.OperationKind,
		"external_id", remoteID,
		"external_operation_id", remoteOperationID)
	return nil
}

// guardDeploymentRemoteApplyID refuses to record a remote apply id that would
// give the operation's deployment a second data-plane apply. It resolves the
// remote apply id the deployment's sibling operations already recorded and
// fails closed on any disagreement — either among the siblings themselves
// (the planes diverged before this dispatch) or between the siblings and the
// id this dispatch returned. Sibling deployments of the same apply are
// exempt: they own their own remote applies.
//
// This read is unlocked, so it exists for precise triage logging on the
// common divergence shapes; the authoritative check is the store's, which
// re-verifies the same invariant under row locks inside the writing
// transaction so concurrent sibling persists serialize.
func (c *GRPCClient) guardDeploymentRemoteApplyID(ctx context.Context, apply *storage.Apply, current *storage.ApplyOperation, remoteID string) error {
	siblings, err := c.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("list operations of apply %s before storing remote apply id for deployment %q: %w", apply.ApplyIdentifier, current.Deployment, err)
	}
	peers := make([]*storage.ApplyOperation, 0, len(siblings))
	for _, sib := range siblings {
		if sib.ID == current.ID {
			continue
		}
		peers = append(peers, sib)
	}
	sharedID, err := storage.DeploymentRemoteApplyID(peers, current.Deployment)
	if err != nil {
		c.applyLogger(apply).ErrorContext(ctx, "deployment's operations already record more than one remote apply id; refusing to store another until the planes agree",
			append(apply.MutableLogAttrs(),
				"apply_operation_id", current.ID,
				"operation_deployment", current.Deployment,
				"operation_key", current.OperationKey,
				"refused_remote_apply_id", remoteID,
				"error", err)...)
		metrics.RecordRemoteApplyDeploymentIDConflict(ctx, apply.Database, apply.Environment, current.Deployment)
		return fmt.Errorf("deployment %q of apply %s already correlates to more than one remote apply, so storing %q for apply_operation %d is refused until the planes agree: %w", current.Deployment, apply.ApplyIdentifier, remoteID, current.ID, err)
	}
	if sharedID != "" && sharedID != remoteID {
		c.applyLogger(apply).ErrorContext(ctx, "dispatch returned a remote apply id that disagrees with the deployment's recorded remote apply; refusing to give one deployment two remote applies",
			append(apply.MutableLogAttrs(),
				"apply_operation_id", current.ID,
				"operation_deployment", current.Deployment,
				"operation_key", current.OperationKey,
				"deployment_remote_apply_id", sharedID,
				"refused_remote_apply_id", remoteID)...)
		metrics.RecordRemoteApplyDeploymentIDConflict(ctx, apply.Database, apply.Environment, current.Deployment)
		return fmt.Errorf("deployment %q of apply %s already correlates to remote apply %q, so recording a second remote apply %q for apply_operation %d is refused", current.Deployment, apply.ApplyIdentifier, sharedID, remoteID, current.ID)
	}
	return nil
}

// mirrorRemoteDisplayMetadata persists the data-plane progress response's display
// fields (deploy-request URL, VSchema status) onto the control-plane operation's
// engine_resume_metadata, so the PR comment's stored-state display projection
// (resolveDisplayByOperation) can render them. For a remote (gRPC) apply the
// engine runs in the data plane, so the control plane never sees this metadata
// otherwise. It returns the blob it persisted (or lastBlob unchanged) so the
// caller skips redundant writes across polls. Best-effort: a failure is logged,
// not fatal — the next poll re-mirrors it.
func (c *GRPCClient) mirrorRemoteDisplayMetadata(ctx context.Context, apply *storage.Apply, scope applyTaskScope, md map[string]string, lastBlob string) string {
	if c.storage == nil || apply == nil || apply.Engine != storage.EnginePlanetScale {
		return lastBlob
	}
	logger := c.applyLogger(apply)
	blob, err := PSDisplayMetadataStorageBlob(md)
	if err != nil {
		logger.WarnContext(ctx, "comment may omit engine display metadata: failed to encode remote display metadata",
			"error", err)
		return lastBlob
	}
	if blob == "" || blob == lastBlob {
		return lastBlob
	}
	// Load the operation so the write can preserve its engine_resume_context (the
	// remote apply id for a multi-operation drive). SaveEngineResumeState writes
	// both columns, so if we cannot read the current context we must not write:
	// clobbering the remote apply id to empty would break resuming the remote
	// apply after a restart. The mirror is best-effort — skip and retry next poll.
	op, err := c.operationForDisplayMirror(ctx, apply, scope)
	if err != nil || op == nil {
		logger.WarnContext(ctx, "comment may omit engine display metadata: could not load apply_operation to preserve resume context",
			"error", err)
		return lastBlob
	}
	if err := c.storage.ApplyOperations().SaveEngineResumeState(ctx, op.ID, &storage.EngineResumeState{
		ApplyOperationID: op.ID,
		MigrationContext: op.EngineResumeContext,
		Metadata:         blob,
	}); err != nil {
		logger.WarnContext(ctx, "comment may omit engine display metadata: failed to persist to control-plane operation",
			"apply_operation_id", op.ID, "error", err)
		return lastBlob
	}
	return blob
}

// remoteResumeWindowMirror is the resume window one remote drive last wrote to
// the control-plane operation, so polls that report the same window skip the
// write.
type remoteResumeWindowMirror struct {
	written bool
	window  map[string]string
}

// mirrorRemoteResumeWindow copies the resume window a stopped remote change
// reports onto the control-plane operation's progress metadata, which is where
// the PR comment and the CLI read it. The data plane records the window when
// its engine stops the change, so the control plane never sees it otherwise.
// A remote change that is not stopped has no window, so any the control plane
// stored for an earlier stop is removed. A storage failure loading the
// operation or saving the window is returned, so the caller decides whether to
// retry on the next poll or to hold back the answer that depends on the window.
// A drive with no operation row to store it on is logged and skipped, since no
// retry would ever find one.
func (c *GRPCClient) mirrorRemoteResumeWindow(ctx context.Context, apply *storage.Apply, scope applyTaskScope, resp *ternv1.ProgressResponse, last *remoteResumeWindowMirror) error {
	if c.storage == nil || apply == nil || resp == nil {
		return nil
	}
	window := map[string]string{}
	if state.IsState(ProtoStateToStorage(resp.State), state.Apply.Stopped) {
		window = resumeWindowMetadata(resp.Metadata)
	}
	if last.written && maps.Equal(last.window, window) {
		return nil
	}
	logger := c.applyLogger(apply)
	op, err := c.operationForDisplayMirror(ctx, apply, scope)
	if errors.Is(err, errNoOperationToMirror) {
		logNoOperationForResumeWindow(ctx, logger, apply, window, err)
		return nil
	}
	if err != nil {
		return fmt.Errorf("load the control-plane operation for apply %s to store its resume window: %w", apply.ApplyIdentifier, err)
	}
	stored, err := op.ParseProgressMetadata()
	if err != nil {
		logger.WarnContext(ctx, "the control-plane operation's stored progress metadata is malformed; replacing it with the remote resume window alone",
			append(op.LogAttrs(), "error", err)...)
		stored = nil
	}
	updated := withStopMetadata(stored, window)
	if !maps.Equal(stored, updated) {
		if err := c.storage.ApplyOperations().SaveProgressMetadata(ctx, op.ID, updated); err != nil {
			return fmt.Errorf("save the resume window on operation %d (deployment %s) of apply %s: %w", op.ID, op.Deployment, apply.ApplyIdentifier, err)
		}
		logger.InfoContext(ctx, "mirrored the remote schema change's resume window onto the control-plane operation",
			append(op.LogAttrs(), "resume_window", window[apitypes.ResumeWindowMetadataKey], "resume_by", window[apitypes.ResumeByMetadataKey])...)
	}
	last.written = true
	last.window = window
	return nil
}

// logNoOperationForResumeWindow logs a drive with no operation row to store a
// remote window on. Nothing is marked written, so a later poll that finds the
// row stores the window. Only a window that is actually dropped is a warning:
// a stop that reaches a stopped remote completes on that read, so it is logged
// once, while the reads before the remote stops have no window to lose.
func logNoOperationForResumeWindow(ctx context.Context, logger *slog.Logger, apply *storage.Apply, window map[string]string, err error) {
	attrs := append(apply.MutableLogAttrs(), "resume_window", window[apitypes.ResumeWindowMetadataKey], "error", err)
	if len(window) == 0 {
		logger.DebugContext(ctx, "no control-plane operation row to store a remote schema change's resume window on. The remote reports no window", attrs...)
		return
	}
	logger.WarnContext(ctx, "cannot store the remote schema change's resume window: there is no control-plane operation row to store it on, so a start on it is decided without the window", attrs...)
}

// mirrorPolledResumeWindow stores the resume window a regular poll read. The
// poll loop keeps running, so a failure is logged and the next poll writes
// the window again.
func (c *GRPCClient) mirrorPolledResumeWindow(ctx context.Context, apply *storage.Apply, scope applyTaskScope, resp *ternv1.ProgressResponse, last *remoteResumeWindowMirror) {
	if err := c.mirrorRemoteResumeWindow(ctx, apply, scope, resp, last); err != nil {
		c.applyLogger(apply).WarnContext(ctx, "cannot store the remote schema change's resume window on the control plane; the next poll retries",
			append(apply.MutableLogAttrs(), "error", err)...)
	}
}

// mirrorRemoteControlRejections records, on the control plane, the control
// requests the data plane accepted and then failed. Accepting a control RPC
// only means the request was queued: the engine call happens later on the data
// plane's own driver tick, and until it is mirrored here a rejection lives
// solely in the data plane's storage and logs — the operator who issued the
// command is told it succeeded and never learns the effect did not land.
//
// The data plane reports the same settled request on every poll until the
// operator retries the operation, so a mirror that fails is retried on the next
// tick rather than aborting the drive, and a mirror that succeeds is surfaced
// exactly once (RecordRemoteFailure reports whether the stored row changed).
//
// remoteID is the remote identifier this drive addressed. The data plane's
// message names its own apply, which is meaningless to the operator reading the
// PR — and on an operation-scoped drive the parent apply's ExternalID is empty,
// so the remote identifier is only redactable when it is passed in here.
func (c *GRPCClient) mirrorRemoteControlRejections(ctx context.Context, apply *storage.Apply, remoteID string, settled []*ternv1.SettledControlRequest) {
	if c.storage == nil || apply == nil || len(settled) == 0 {
		return
	}
	logger := c.applyLogger(apply)
	controlStore := c.storage.ControlRequests()
	if controlStore == nil {
		logger.WarnContext(ctx, "control request store is not available; remote control rejections will not reach the operator",
			apply.MutableLogAttrs()...)
		return
	}
	for _, entry := range settled {
		if entry == nil {
			continue
		}
		operation := storage.ControlOperation(entry.Operation)
		if operation.Retired() {
			// A data plane on a previous release reports its settled retired
			// requests on every poll until the apply finishes; there is nothing
			// left to mirror for an operation this release removed, and the
			// entry recurs for the life of the drive, so it logs at debug.
			logger.DebugContext(ctx, "data plane reported a settled control request for a retired operation; nothing to mirror",
				append(apply.MutableLogAttrs(), "operation", entry.Operation, "status", entry.Status)...)
			continue
		}
		if !operation.Valid() {
			logger.WarnContext(ctx, "data plane reported a settled control request for an unrecognized operation; it will not reach the operator",
				append(apply.MutableLogAttrs(), "operation", entry.Operation, "status", entry.Status)...)
			continue
		}
		if entry.Status == string(storage.ControlRequestCompleted) {
			c.retireMirroredControlRejection(ctx, apply, controlStore, operation)
			continue
		}
		if entry.Status != string(storage.ControlRequestFailed) {
			// Only a failure needs mirroring, and completion is handled above. A
			// newer data plane reporting some other terminal status would drop the
			// request here, so name it rather than skipping silently.
			logger.WarnContext(ctx, "data plane reported a settled control request in an unrecognized status; it will not reach the operator",
				append(apply.MutableLogAttrs(),
					"operation", entry.Operation,
					"status", entry.Status,
					"settled_at", entry.SettledAt)...)
			continue
		}
		message := remoteControlRejectionMessage(entry)
		changed, err := controlStore.RecordRemoteFailure(ctx, &storage.ApplyControlRequest{
			ApplyID:      apply.ID,
			Operation:    operation,
			ErrorMessage: apply.OperatorFacingMessage(message, remoteID),
			RequestedBy:  entry.RequestedBy,
		})
		if err != nil {
			logger.WarnContext(ctx, "failed to record remote control rejection; the operator will not see it until a later poll mirrors it",
				append(apply.MutableLogAttrs(),
					"operation", entry.Operation,
					"settled_at", entry.SettledAt,
					"error", err)...)
			continue
		}
		if !changed {
			continue
		}
		logger.WarnContext(ctx, "data plane rejected an accepted control command",
			append(apply.MutableLogAttrs(),
				"operation", entry.Operation,
				"requested_by", entry.RequestedBy,
				"settled_at", entry.SettledAt,
				"error_message", message)...)
		metrics.RecordRemoteControlRequestRejected(ctx, entry.Operation, apply.Engine, apply.Database, apply.Deployment, apply.Environment)
		c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelWarn, storage.LogEventError,
			fmt.Sprintf("%s was accepted but not applied: %s%s", remoteControlOperationLabel(operation), message,
				callerApplyLogSuffix(entry.RequestedBy)), "", "")
	}
}

// retireMirroredControlRejection clears a rejection this plane mirrored once the
// data plane reports the same operation succeeded. The mirrored row is this
// plane's only record of that failure, so nothing else resets it: without this
// the operator re-issues the command, it works, and the PR keeps warning that
// it did not.
func (c *GRPCClient) retireMirroredControlRejection(
	ctx context.Context,
	apply *storage.Apply,
	controlStore storage.ControlRequestStore,
	operation storage.ControlOperation,
) {
	changed, err := controlStore.ClearRemoteFailure(ctx, apply.ID, operation)
	if err != nil {
		c.applyLogger(apply).WarnContext(ctx, "failed to clear a mirrored control rejection the data plane has since completed; the notice stays until a later poll clears it",
			append(apply.MutableLogAttrs(), "operation", string(operation), "error", err)...)
		return
	}
	if !changed {
		return
	}
	c.applyLogger(apply).InfoContext(ctx, "data plane completed a control command it had previously rejected; clearing the mirrored rejection",
		append(apply.MutableLogAttrs(), "operation", string(operation))...)
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStateTransition,
		fmt.Sprintf("%s succeeded on a later attempt. The earlier rejection no longer applies", remoteControlOperationLabel(operation)), "", "")
}

// remoteControlRejectionMessage renders the reason the data plane gave, falling
// back to a fixed line so a rejection is never recorded without one.
func remoteControlRejectionMessage(entry *ternv1.SettledControlRequest) string {
	if entry.ErrorMessage != "" {
		return entry.ErrorMessage
	}
	return "the data plane reported no reason. See the data plane logs"
}

// remoteControlOperationLabel renders a control operation for an operator-facing
// apply log line.
func remoteControlOperationLabel(operation storage.ControlOperation) string {
	if operation == "" {
		return "Control command"
	}
	command := operation.Command()
	return strings.ToUpper(command[:1]) + command[1:]
}

// operationForDisplayMirror loads the apply_operation whose
// engine_resume_metadata should carry the display projection. An
// operation-scoped drive already knows its operation id; a whole-apply
// (single-operation) drive resolves the apply's sole operation. The loaded row
// carries the current engine_resume_context the mirror must preserve.
func (c *GRPCClient) operationForDisplayMirror(ctx context.Context, apply *storage.Apply, scope applyTaskScope) (*storage.ApplyOperation, error) {
	if scope.applyOperationID > 0 {
		op, err := c.storage.ApplyOperations().Get(ctx, scope.applyOperationID)
		if errors.Is(err, storage.ErrApplyOperationNotFound) {
			return nil, fmt.Errorf("apply_operation %d of apply %s: %w: %w", scope.applyOperationID, apply.ApplyIdentifier, errNoOperationToMirror, err)
		}
		if err != nil {
			return nil, fmt.Errorf("load apply_operation %d of apply %s: %w", scope.applyOperationID, apply.ApplyIdentifier, err)
		}
		if op == nil {
			return nil, fmt.Errorf("apply_operation %d of apply %s is missing: %w", scope.applyOperationID, apply.ApplyIdentifier, errNoOperationToMirror)
		}
		return op, nil
	}
	ops, err := c.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("list apply operations for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if len(ops) != 1 {
		return nil, fmt.Errorf("apply %s has %d operations, so mirroring display metadata needs an operation scope: %w", apply.ApplyIdentifier, len(ops), errNoOperationToMirror)
	}
	return ops[0], nil
}

// errNoOperationToMirror marks a drive with no apply_operation row to copy
// remote metadata onto: its scoped operation is missing, or a whole-apply
// drive's apply does not have exactly one operation. Retrying never changes
// that, unlike a storage read failure.
var errNoOperationToMirror = errors.New("no apply_operation row to mirror onto")

// loadApplyTasks loads the task rows the remote drive operates on, scoped either
// to the whole apply or to a single apply_operation. It never widens an
// operation-scoped query back to the whole apply.
func (c *GRPCClient) loadApplyTasks(ctx context.Context, apply *storage.Apply, scope applyTaskScope) ([]*storage.Task, error) {
	if scope.isOperationScoped() {
		tasks, err := c.storage.Tasks().GetByApplyOperationID(ctx, scope.applyOperationID)
		if err != nil {
			return nil, fmt.Errorf("load tasks for apply %s apply_operation %d: %w", apply.ApplyIdentifier, scope.applyOperationID, err)
		}
		// Guard the (apply, apply_operation) trust boundary: the caller passes
		// both an apply and an operation ID, but the query keys only on the
		// operation. A mismatched pair (programming error, stale claim) would
		// otherwise let the drive dispatch and reconcile another apply's tasks
		// under this apply's state. Refuse rather than corrupt cross-apply state.
		for _, task := range tasks {
			if task.ApplyID != apply.ID {
				return nil, fmt.Errorf("apply_operation %d task %s belongs to apply %d, not %s (%d)",
					scope.applyOperationID, task.TaskIdentifier, task.ApplyID, apply.ApplyIdentifier, apply.ID)
			}
		}
		return tasks, nil
	}
	tasks, err := c.storage.Tasks().GetByApplyID(ctx, apply.ID)
	if err != nil {
		return nil, fmt.Errorf("load tasks for apply %s: %w", apply.ApplyIdentifier, err)
	}
	return tasks, nil
}

// ResumeApply starts or resumes a remote (gRPC) apply by driving the whole
// apply — all of its operations.
func (c *GRPCClient) ResumeApply(ctx context.Context, apply *storage.Apply) error {
	return c.resumeApply(ctx, apply, wholeApplyTaskScope())
}

// ResumeApplyOperation starts or resumes a single apply_operation (one
// deployment of a multi-deployment apply) over the remote (gRPC) path. The drive
// logic is identical to ResumeApply; the operation scope only narrows the task
// re-query sites (dispatch, progress poll, terminal reconcile, failure, stop) so
// a driver advances one deployment independently of its siblings.
func (c *GRPCClient) ResumeApplyOperation(ctx context.Context, apply *storage.Apply, applyOperationID int64) error {
	if applyOperationID <= 0 {
		return fmt.Errorf("apply operation id is required")
	}
	if c.storage == nil {
		return fmt.Errorf("storage not configured for GRPCClient")
	}
	if apply == nil {
		return fmt.Errorf("apply is required")
	}
	scope, err := c.loadOperationApplyTaskScope(ctx, apply, applyOperationID)
	if err != nil {
		return err
	}
	// A group_finalizer is task-less by design: it applies the namespace VSchema
	// once its sibling shard work completes. Drive it over gRPC as a VSchema-only
	// apply rather than failing closed on the empty task set, mirroring
	// LocalClient.ResumeApplyOperation's finalizer branch.
	if scope.operation != nil && scope.operation.OperationKind == storage.ApplyOperationKindGroupFinalizer {
		scope.tasklessOperation = true
		return c.dispatchRemoteGroupFinalizer(ctx, apply, scope)
	}
	tasks, err := c.loadApplyTasks(ctx, apply, scope)
	if err != nil {
		return err
	}
	if len(tasks) == 0 {
		// A whole-deployment work operation for a VSchema-only plan carries no
		// tasks by design — the change is the namespace VSchema, which is never
		// modelled as a task row. Dispatch it as a VSchema-only apply, which the
		// data plane applies via its own task-less VSchema-only path, mirroring
		// LocalClient.ResumeApplyOperation.
		// A plan is what makes a task-less work operation valid, so an operation
		// that resolves to none fails closed on the same signal as one whose plan
		// carries no VSchema work, with the resolution failure as context.
		planID, err := scope.planID(apply)
		if err != nil {
			return fmt.Errorf("apply_operation %d (apply %s) resolves to no plan (%w): %w", applyOperationID, apply.ApplyIdentifier, err, ErrNoTasksForApplyOperation)
		}
		plan, err := c.storage.Plans().GetByID(ctx, planID)
		if err != nil {
			return fmt.Errorf("load plan %d for task-less apply_operation %d (apply %s): %w", planID, applyOperationID, apply.ApplyIdentifier, err)
		}
		// A missing plan row is its own cause, separate from a claim that resolved
		// to the wrong operation, so name it rather than reporting a stale claim.
		if plan == nil {
			return fmt.Errorf("plan %d for task-less apply_operation %d (apply %s): %w", planID, applyOperationID, apply.ApplyIdentifier, ErrPlanMissingForApplyOperation)
		}
		// Fail closed before any dispatch or state mutation on every other
		// task-less work shape: it is an invalid or stale claim. The shared resume
		// path would otherwise mark the whole parent apply failed
		// (dispatchRemoteApply and the remote-failure sites set applies.state
		// regardless of scope), which is wrong when only this operation's lookup
		// came back empty.
		if !scope.operation.IsTasklessVSchemaOnlyWork(plan) {
			return fmt.Errorf("apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, ErrNoTasksForApplyOperation)
		}
		scope.tasklessOperation = true
		return c.dispatchRemoteVSchemaOnly(ctx, apply, scope, plan, plan.VSchemaNamespaces(), tasklessWorkDispatchKind)
	}
	c.seedOperationDriveStateFromOperation(ctx, apply, scope)
	return c.resumeApply(ctx, apply, scope)
}

// seedOperationDriveStateFromOperation replaces a failed_retryable parent
// snapshot with the claimed operation's own active state before an
// operation-scoped drive reasons with it. The parent of a multi-operation apply
// is the rollout projection, so it reads failed_retryable while any sibling, or
// this operation before its redispatch claim, is paused for a retry. The drive
// never writes that parent, but it does compare remote progress against the
// in-memory state, so it starts from the state of the operation it drives, not
// from a projection that describes its siblings.
func (c *GRPCClient) seedOperationDriveStateFromOperation(ctx context.Context, apply *storage.Apply, scope applyTaskScope) {
	if !scope.usesOperationRemoteResume() {
		return
	}
	if !state.IsState(apply.State, state.Apply.FailedRetryable) {
		return
	}
	if !operationIsUnderActiveDrive(scope.operation.State) {
		c.applyLogger(apply).DebugContext(ctx, "operation drive keeps the failed_retryable parent snapshot because its operation is not in an active state",
			append(apply.MutableLogAttrs(), "apply_operation_id", scope.operation.ID, "operation_state", scope.operation.State)...)
		return
	}
	c.applyLogger(apply).InfoContext(ctx, "operation drive reasons from its operation's state, not the failed_retryable rollout parent",
		append(apply.MutableLogAttrs(), "apply_operation_id", scope.operation.ID, "operation_state", scope.operation.State)...)
	apply.State = scope.operation.State
}

// operationIsUnderActiveDrive reports whether an operation's state is one a
// live drive moves forward: started, not resting for a retry or a stop, and
// not settled.
func operationIsUnderActiveDrive(operationState string) bool {
	if state.IsTerminalApplyState(operationState) {
		return false
	}
	return !state.IsState(operationState, state.Apply.Pending, state.Apply.FailedRetryable, state.Apply.Stopped)
}

// The two task-less operation shapes a remote drive dispatches as a VSchema-only
// apply, named for the operator-facing error text each produces.
const (
	groupFinalizerDispatchKind = "group_finalizer"
	tasklessWorkDispatchKind   = "VSchema-only"
)

// dispatchRemoteGroupFinalizer drives a task-less group_finalizer apply_operation
// over gRPC. It is the remote counterpart to LocalClient.driveGroupFinalizer:
// the control plane cannot run the engine, so it dispatches the operation's
// VSchema scope to the data plane, which applies it via its task-less
// VSchema-only path. A namespace-scoped finalizer (from a sharded fan-out)
// dispatches its one namespace; a deployment-scoped finalizer (a VSchema-only
// apply) dispatches every VSchema-changed namespace in the plan as one apply.
func (c *GRPCClient) dispatchRemoteGroupFinalizer(ctx context.Context, apply *storage.Apply, scope applyTaskScope) error {
	op := scope.operation
	namespace, err := resolveFinalizerNamespace(ctx, c.storage, apply, op)
	if err != nil {
		return err
	}
	planID, err := scope.planID(apply)
	if err != nil {
		return fmt.Errorf("resolve plan for group_finalizer apply_operation %d (apply %s): %w", op.ID, apply.ApplyIdentifier, err)
	}
	plan, err := c.storage.Plans().GetByID(ctx, planID)
	if err != nil {
		return fmt.Errorf("load plan %d for group_finalizer apply_operation %d (apply %s): %w", planID, op.ID, apply.ApplyIdentifier, err)
	}
	if plan == nil {
		return fmt.Errorf("plan %d for group_finalizer apply_operation %d (apply %s): %w", planID, op.ID, apply.ApplyIdentifier, ErrPlanMissingForApplyOperation)
	}
	// Fail closed if the operation's scope carries neither a VSchema artifact
	// nor a finalize request, mirroring the local finalizer drive.
	if _, err := finalizerVSchemaChanges(plan, namespace); err != nil {
		return fmt.Errorf("group_finalizer apply_operation %d (apply %s): %w", op.ID, apply.ApplyIdentifier, err)
	}
	namespaces := []string{namespace}
	if namespace == "" {
		namespaces = plan.FinalizerNamespaces()
	}
	return c.dispatchRemoteVSchemaOnly(ctx, apply, scope, plan, namespaces, groupFinalizerDispatchKind)
}

// finalizerDispatchMetadata is the metadata a namespace's VSchema-typed
// dispatch change carries: its persisted VSchema change-metadata, plus
// needs_finalizer when the engine asked to finalize it. A finalize-only
// namespace carries needs_finalizer alone, which is how the data plane tells
// it from a VSchema change (see LocalClient.namespacesFromApplyRequest). A
// namespace with a VSchema artifact always says its VSchema changed, even when
// its persisted metadata does not, so adding the finalizer marker can never
// turn a VSchema change into a finalize-only dispatch that skips the artifact.
func finalizerDispatchMetadata(nsData *storage.NamespacePlanData) map[string]string {
	if nsData == nil {
		return nil
	}
	meta := storage.VSchemaPlanMetadata(nsData.Metadata)
	if !nsData.Finalize {
		return meta
	}
	if meta == nil {
		meta = map[string]string{}
	}
	if nsData.ChangesVSchema() {
		meta[storage.PlanMetadataVSchemaChanged] = "true"
	}
	meta[engine.MetadataNeedsFinalizer] = "true"
	return meta
}

// dispatchRemoteVSchemaOnly dispatches the given namespaces' VSchema to the data
// plane as a VSchema-only apply (no DDL, no target shards), records the remote
// apply id on the operation, and polls to completion. Carrying both a VSchema
// change and the plan's schema files lets the remote drive it whether it has the
// plan locally or materializes it from the dispatch.
//
// It serves both task-less operation shapes: a group_finalizer, which applies
// one namespace's VSchema once its sibling shard work completes, and a
// whole-deployment work operation for a VSchema-only plan, which applies every
// VSchema-changing namespace in one dispatch because an
// externally-authoritative engine deploys the whole branch as one operation.
// The caller has already established that the operation is one of those shapes
// and that the plan carries the VSchema; kind names the shape in error text.
func (c *GRPCClient) dispatchRemoteVSchemaOnly(ctx context.Context, apply *storage.Apply, scope applyTaskScope, plan *storage.Plan, namespaces []string, kind string) error {
	op := scope.operation
	if len(namespaces) == 0 {
		return fmt.Errorf("%s apply_operation %d (apply %s): plan %d carries no VSchema namespace to dispatch", kind, op.ID, apply.ApplyIdentifier, apply.PlanID)
	}
	// Dispatch only if this operation has not already been dispatched. On resume
	// the recorded remote apply id lets us poll the existing remote apply instead
	// of starting a duplicate.
	if scope.remoteApplyID(apply) == "" {
		driveOptions := effectiveCopyDriveOptions(apply, scope.multiOperation, scope.operation)
		options := driveOptions.Map()
		c.setChangeEventApp(options, apply.Database)
		options[originApplyIdentifierOption] = apply.ApplyIdentifier
		target := options["target"]
		if target == "" {
			target = apply.Database
		}
		if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope); standDown || err != nil {
			return err
		}
		changes := make([]*ternv1.TableChange, 0, len(namespaces))
		for _, namespace := range namespaces {
			// Carry the namespace's persisted VSchema change-metadata so a
			// deployment materializing the plan from this dispatch runs the
			// same apply-time safety gates as one reading its own stored plan,
			// and the finalize request so it finalizes what this plan does.
			meta := finalizerDispatchMetadata(plan.Namespaces[namespace])
			changes = append(changes, &ternv1.TableChange{
				Namespace:  namespace,
				TableName:  "VSchema: " + namespace,
				ChangeType: ternv1.ChangeType_CHANGE_TYPE_VSCHEMA,
				Metadata:   meta,
			})
		}
		req := &ternv1.ApplyRequest{
			PlanId:      plan.PlanIdentifier,
			Options:     options,
			Database:    apply.Database,
			Type:        apply.DatabaseType,
			DdlChanges:  changes,
			SchemaFiles: schemaFilesToProto(plan.SchemaFiles),
			Environment: apply.Environment,
			Target:      target,
			Caller:      apply.Caller,
			// No TargetShards: the VSchema is namespace-level, not per shard.
			IdempotencyKey:          remoteApplyIdempotencyKey(apply, scope),
			GenerationOperationKeys: scope.generationOperationKeys(),
			IgnoreTables:            plan.IgnoreTables(),
			DropTables:              plan.DropTables(),
			DirectExecution:         DirectExecutionPolicyProto(driveOptions.DirectExecution),
		}
		scope.stampMemberTarget(req, plan)
		resp, err := c.client.Apply(ctx, req)
		if err != nil {
			if isAmbiguousRemoteCallError(err) || isUnprovenRequestSizeRefusal(err, req) {
				return fmt.Errorf("%s apply_operation %d (apply %s) has ambiguous remote dispatch outcome: %w", kind, op.ID, apply.ApplyIdentifier, err)
			}
			retryable := isRetryableRemoteApplyError(err)
			err = explainApplySizeRefusal(err)
			if markErr := c.markRemoteApplyFailed(ctx, apply, nil, err.Error(), retryable, scope); markErr != nil {
				return fmt.Errorf("mark %s apply_operation %d failed after remote apply error: %w", kind, op.ID, markErr)
			}
			return fmt.Errorf("dispatch %s apply_operation %d (apply %s): %w", kind, op.ID, apply.ApplyIdentifier, err)
		}
		if resp == nil || !resp.Accepted || resp.ApplyId == "" {
			holderApplyID := c.resolveConflictHolderApplyID(ctx, apply, resp.GetConflict())
			errMsg := remoteApplyRejectionMessage(resp, holderApplyID, fmt.Sprintf("remote %s apply was not accepted", kind))
			if resp != nil && !resp.Accepted {
				settled, settleErr := c.settleDispatchRefusedByClosedApply(ctx, apply, scope, resp, errMsg)
				if settleErr != nil {
					return settleErr
				}
				if settled {
					return nil
				}
			}
			if markErr := c.markRemoteApplyFailed(ctx, apply, nil, errMsg, false, scope); markErr != nil {
				return fmt.Errorf("mark %s apply_operation %d failed: %w", kind, op.ID, markErr)
			}
			return fmt.Errorf("dispatch %s apply_operation %d (apply %s): %s", kind, op.ID, apply.ApplyIdentifier, errMsg)
		}
		if echoErr := verifyDispatchOperationKeyEcho(plan, req, resp); echoErr != nil {
			c.applyLogger(apply).ErrorContext(ctx, "remote dispatch response does not address this operation; refusing its remote ids and failing the operation closed",
				append(apply.MutableLogAttrs(),
					"apply_operation_id", op.ID,
					"operation_deployment", op.Deployment,
					"operation_key", op.OperationKey,
					"kind", kind,
					"remote_apply_id", resp.ApplyId,
					"error", echoErr)...)
			metrics.RecordRemoteApplyKeyEchoMismatch(ctx, apply.Database, apply.Environment)
			if markErr := c.markRemoteApplyFailed(ctx, apply, nil, echoErr.Error(), false, scope); markErr != nil {
				return fmt.Errorf("mark %s apply_operation %d failed after operation key echo mismatch: %w", kind, op.ID, markErr)
			}
			return fmt.Errorf("dispatch %s apply_operation %d (apply %s): %w", kind, op.ID, apply.ApplyIdentifier, echoErr)
		}
		if err := c.persistRemoteApplyID(ctx, apply, scope, resp.ApplyId, resp.ApplyOperationId); err != nil {
			return fmt.Errorf("store remote apply id for %s apply_operation %d: %w", kind, op.ID, err)
		}
	}

	started, err := c.startStoppedTasklessRemoteApply(ctx, apply, scope, kind)
	if err != nil {
		return err
	}
	return c.pollForCompletion(ctx, apply, started, scope, false)
}

// startStoppedTasklessRemoteApply resumes a task-less operation the operator
// stopped and has since asked to start again, reporting whether the remote was
// started. A task-less operation has no task rows, so the drive owns its state
// in both directions: nothing else asks the data plane to resume it. Without
// this the poll below reads the same stopped state on every claim, the start
// request stays pending, the operation is re-claimed forever, and only a cancel
// frees the target.
func (c *GRPCClient) startStoppedTasklessRemoteApply(ctx context.Context, apply *storage.Apply, scope applyTaskScope, kind string) (bool, error) {
	op := scope.operation
	if op == nil || !state.IsState(op.State, state.Apply.Stopped) {
		return false, nil
	}
	startReq, err := pendingStartControlRequest(ctx, c.storage, apply)
	if err != nil {
		return false, fmt.Errorf("check pending start for stopped %s apply_operation %d (apply %s): %w", kind, op.ID, apply.ApplyIdentifier, err)
	}
	if startReq == nil {
		// The operator has not asked for it back. Polling reports the stored
		// stopped state without touching the target.
		c.applyLogger(apply).DebugContext(ctx, "stopped task-less operation has no pending start request; leaving it stopped",
			append(apply.MutableLogAttrs(), "apply_operation_id", op.ID, "kind", kind)...)
		return false, nil
	}
	if deferred, err := c.completePendingStopBeforeRemoteStart(ctx, apply, scope); err != nil || deferred {
		return false, err
	}

	remoteID := scope.remoteApplyID(apply)
	logger := c.applyLogger(apply)
	// Only start what the data plane still holds stopped. A start racing the
	// drive that recorded the stop would otherwise restart an apply the data
	// plane has already resumed, or one it has since failed.
	send := startSend(apply, scope, startReq, remoteID)
	resp, err := c.remoteProgress(ctx, apply, scope, remoteID)
	if err != nil {
		if held, holdErr := c.holdStartWhileProgressUnreadable(ctx, send, err); held {
			return false, holdErr
		}
		return false, fmt.Errorf("check stopped %s apply_operation %d (remote apply %s) before start: %w", kind, op.ID, remoteID, err)
	}
	remoteState := ProtoStateToStorage(resp.State)
	if !state.IsState(remoteState, state.Apply.Stopped) {
		logger.InfoContext(ctx, "data plane no longer holds the task-less operation stopped; polling its current state instead of starting it",
			append(apply.MutableLogAttrs(),
				"apply_operation_id", op.ID, "kind", kind,
				"remote_apply_id", remoteID, "remote_state", resp.State.String())...)
		return false, nil
	}
	if err := remoteStartAnswer(c.client.Start(ctx, &ternv1.StartRequest{ApplyId: remoteID, Environment: apply.Environment, Caller: startReq.RequestedBy, CommandId: remoteStartCommandID(startReq)})); err != nil {
		if isStartOutcomeUnknownError(err) {
			// The data plane records a start durably before it answers, so a
			// call that ended without a verdict may be resuming the operation.
			// The request stays pending, and the next claim reads the remote
			// progress, which no longer holds it stopped if the start took.
			return false, c.holdUnansweredRemoteStart(ctx, send, err)
		}
		message := fmt.Sprintf("Remote start failed for the %s operation. It stays stopped and the command can be re-issued", kind)
		logger.WarnContext(ctx, "remote start failed for a stopped task-less operation; leaving it stopped for operator retry",
			append(apply.MutableLogAttrs(),
				"apply_operation_id", op.ID, "kind", kind,
				"remote_apply_id", remoteID, "error", err)...)
		c.logApplyWarning(ctx, apply, message)
		if failErr := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, message, remoteID); failErr != nil {
			return false, failErr
		}
		return false, fmt.Errorf("start stopped %s apply_operation %d (remote apply %s): %w", kind, op.ID, remoteID, err)
	}
	// The operation row still reads stopped, and it is the only thing the
	// operator's projection can derive the parent from. Move it back to running
	// so a resumed operation does not keep presenting as stopped.
	if err := c.storage.ApplyOperations().UpdateState(ctx, op.ID, state.Apply.Running); err != nil {
		return false, fmt.Errorf("update resumed %s apply_operation %d to running: %w", kind, op.ID, err)
	}
	op.State = state.Apply.Running
	if err := c.startAnswered(ctx, send); err != nil {
		return false, err
	}
	logger.InfoContext(ctx, "started a stopped task-less operation on the operator's request",
		append(apply.MutableLogAttrs(),
			"apply_operation_id", op.ID, "kind", kind, "remote_apply_id", remoteID)...)
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStartRequested,
		fmt.Sprintf("Remote %s operation started by operator", kind), "", "")
	return true, nil
}

// ResumeApplyOperationCutover drives a single barrier-parked apply_operation
// through its cutover phase over the remote (gRPC) path. It is the
// deployment-ordered counterpart to ResumeApplyOperation's copy drive: the
// operator claims a parked operation no earlier member holds and calls this to force
// the remote swap, while siblings stay parked. The operation's per-operation
// remote apply id is authoritative — the drive never falls back to the parent
// apply's external id and never writes the parent applies row directly, since
// the operator projection CAS owns parent state for multi-operation applies.
func (c *GRPCClient) ResumeApplyOperationCutover(ctx context.Context, apply *storage.Apply, applyOperationID int64) error {
	if applyOperationID <= 0 {
		return fmt.Errorf("apply operation id is required")
	}
	if c.storage == nil {
		return fmt.Errorf("storage not configured for GRPCClient")
	}
	if apply == nil {
		return fmt.Errorf("apply is required")
	}
	scope, err := c.loadOperationApplyTaskScope(ctx, apply, applyOperationID)
	if err != nil {
		return err
	}
	// Ordered cutover is a per-operation remote drive: the swap must target the
	// operation's own remote apply id, never the parent apply external id. Fail
	// closed if this resolved to a whole-apply scope.
	if !scope.usesOperationRemoteResume() {
		return fmt.Errorf("apply_operation %d (apply %s): remote cutover drive requires a per-operation remote resume scope", applyOperationID, apply.ApplyIdentifier)
	}
	// Fail closed before any dispatch or state mutation: an operation that
	// resolves to no tasks is an invalid or stale claim. Mirrors
	// ResumeApplyOperation so an empty lookup never fails the whole parent apply.
	tasks, err := c.loadApplyTasks(ctx, apply, scope)
	if err != nil {
		return err
	}
	if len(tasks) == 0 {
		return fmt.Errorf("apply_operation %d (apply %s): %w", applyOperationID, apply.ApplyIdentifier, ErrNoTasksForApplyOperation)
	}
	// Fail closed unless the operation is actually parked or recovering for
	// cutover. A copy-phase or terminal operation must never be forced into a
	// cutover drive.
	if !isCutoverDriveState(scope.operation.State) {
		return fmt.Errorf("apply_operation %d (apply %s) is in state %q, not parked or recovering for cutover", applyOperationID, apply.ApplyIdentifier, scope.operation.State)
	}
	remoteID := scope.remoteApplyID(apply)
	if remoteID == "" {
		return fmt.Errorf("apply_operation %d (apply %s): no remote apply id for cutover drive", applyOperationID, apply.ApplyIdentifier)
	}
	// Honor a stop that raced in after the cutover claim before forcing the swap.
	if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope); standDown || err != nil {
		return err
	}
	poll, err := c.triggerRemoteOperationCutover(ctx, apply, scope, remoteID)
	if err != nil {
		return err
	}
	if !poll {
		return nil
	}
	// The cutover drive must carry the swap past the barrier to terminal, so it
	// never releases at waiting_for_cutover.
	return c.pollForCompletion(ctx, apply, false, scope, false)
}

// operationCutoverCaller names the operator whose cutover this ordered drive is
// carrying out. The deployment-ordered claim, not the durable request, is what
// routes the swap here, so the requester has to be read back from the
// apply-level cutover request the operator queued. Attribution must never cost
// the swap: an unreadable or already-settled request yields an empty caller,
// which the data plane records as the forwarding path.
func (c *GRPCClient) operationCutoverCaller(ctx context.Context, apply *storage.Apply) string {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationCutover)
	if err != nil {
		c.applyLogger(apply).WarnContext(ctx, "could not read the cutover request's operator; the data plane will record the forwarding path instead",
			append(apply.MutableLogAttrs(), "error", err)...)
		return ""
	}
	if controlReq == nil {
		// Expected whenever the request settled before this operation's claim
		// reached the swap — a sibling operation's drive resolving it, or a
		// recovery claim re-driving a cutover already sent.
		c.applyLogger(apply).DebugContext(ctx, "no pending cutover request names an operator; the data plane will record the forwarding path",
			apply.MutableLogAttrs()...)
		return ""
	}
	return controlReq.RequestedBy
}

// triggerRemoteOperationCutover preflights the exact remote state for an ordered
// cutover drive and, only when the operation is still parked at the barrier,
// issues the remote Cutover RPC. The claim moves the operation row to
// cutting_over, so the stored row alone cannot distinguish a fresh claim (cutover
// not sent yet) from a stale recovery (a prior driver already sent it); the
// preflight resolves that from the data plane. It returns poll=true when the
// caller should drive the swap to terminal via pollForCompletion, and poll=false
// when the remote was already terminal (reconciled here) or a raced stop took
// ownership. It never writes the parent applies row directly.
func (c *GRPCClient) triggerRemoteOperationCutover(ctx context.Context, apply *storage.Apply, scope applyTaskScope, remoteID string) (poll bool, err error) {
	resp, err := c.remoteProgress(ctx, apply, scope, remoteID)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			message := fmt.Sprintf("remote apply %s was not found by data plane during cutover preflight", remoteID)
			return false, c.failMissingRemoteApply(ctx, apply, message, err, scope)
		}
		return false, fmt.Errorf("preflight remote cutover for apply_operation %d (apply %s) remote %s: %w", scope.applyOperationID, apply.ApplyIdentifier, remoteID, err)
	}
	if resp.State == ternv1.State_STATE_NO_ACTIVE_CHANGE {
		message := fmt.Sprintf("remote apply %s returned no active schema change during cutover preflight", remoteID)
		return false, c.failMissingRemoteApply(ctx, apply, message, nil, scope)
	}
	remoteState := remoteProgressApplyState(resp.State, resp.Tables)
	if remoteState == "" {
		return false, fmt.Errorf("preflight remote cutover for apply_operation %d (apply %s): unmapped remote state %s", scope.applyOperationID, apply.ApplyIdentifier, remoteApplyStateDescription(resp.State))
	}
	// Remote already terminal: reconcile from this poll and stop. Do not re-send
	// Cutover. A retryable pause is not terminal: it falls through to the
	// not-parked branch below and the operator retries once the data plane's
	// own recovery brings the copy back to the barrier.
	if remoteProgressIsTerminal(resp.State, resp.Tables) {
		now := time.Now()
		apply.State = remoteState
		apply.ErrorMessage = remoteProgressErrorMessage(apply.State, resp.ErrorMessage, apply.ErrorMessage)
		if apply.StartedAt == nil {
			apply.StartedAt = &now
		}
		return false, c.reconcileTerminalRemoteProgress(ctx, apply, resp.Tables, now, scope)
	}
	switch {
	case state.IsState(remoteState, state.Apply.CuttingOver, state.Apply.RevertWindow, state.Apply.Reverting, state.Apply.SkippingRevert):
		// A prior driver already started the swap, or the remote is past cutover —
		// holding the revert window open, unwinding a revert, or finalizing
		// skip-revert. Cutover must never be sent to any of these: the swap
		// already happened and the post-cutover phase owns the outcome. Do not
		// re-send Cutover; poll to terminal.
		apply.State = remoteState
		return true, nil
	case state.IsState(remoteState, state.Apply.WaitingForCutover):
		// Parked at the barrier: this drive forces the swap below.
	default:
		// running / recovering / pending / stopped: not yet ready for cutover.
		// Return a retryable error so the operator retries once the remote copy
		// reaches the barrier.
		return false, fmt.Errorf("preflight remote cutover for apply_operation %d (apply %s): remote is %s, not parked at the cutover barrier", scope.applyOperationID, apply.ApplyIdentifier, remoteState)
	}
	// Re-check a raced stop immediately before forcing the swap.
	if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope); standDown || err != nil {
		return false, err
	}
	remoteOperationID, err := scope.remoteOperationScope()
	if err != nil {
		return false, fmt.Errorf("request remote cutover for apply_operation %d (apply %s) remote %s: %w", scope.applyOperationID, apply.ApplyIdentifier, remoteID, err)
	}
	cutoverResp, err := c.client.Cutover(ctx, &ternv1.CutoverRequest{
		ApplyId:          remoteID,
		Environment:      apply.Environment,
		Caller:           c.operationCutoverCaller(ctx, apply),
		ApplyOperationId: remoteOperationID,
	})
	if err != nil {
		return false, fmt.Errorf("request remote cutover for apply_operation %d (apply %s) remote %s: %w", scope.applyOperationID, apply.ApplyIdentifier, remoteID, err)
	}
	if cutoverResp == nil {
		return false, fmt.Errorf("request remote cutover for apply_operation %d (apply %s) remote %s: the data plane returned neither a response nor an error", scope.applyOperationID, apply.ApplyIdentifier, remoteID)
	}
	if !cutoverResp.Accepted {
		return false, fmt.Errorf("request remote cutover for apply_operation %d (apply %s) remote %s: %s", scope.applyOperationID, apply.ApplyIdentifier, remoteID, controlRefusalMessage(storage.ControlOperationCutover, cutoverResp.ErrorMessage))
	}
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventCutoverTriggered,
		fmt.Sprintf("Remote ordered cutover accepted for apply %s operation %d (remote %s)", apply.ApplyIdentifier, scope.applyOperationID, remoteID), "", "")
	apply.State = state.Apply.CuttingOver
	return true, nil
}

// resumeApply runs work claimed by the operator. Fresh queued applies have no
// external_id yet, so this first dispatches them to remote Tern and stores the
// returned ID. The call then polls until the apply reaches a stored terminal
// state or the operator context is canceled. The scope selects whether the
// drive re-queries tasks for the whole apply or a single operation.
func (c *GRPCClient) resumeApply(ctx context.Context, apply *storage.Apply, scope applyTaskScope) error {
	if c.storage == nil {
		return fmt.Errorf("storage not configured for GRPCClient")
	}
	if apply == nil {
		return fmt.Errorf("apply is required")
	}
	logger := c.applyLogger(apply)
	if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope); standDown || err != nil {
		return err
	}
	if handBackAfterControlDelivery(ctx, apply, logger) {
		return ErrDeferredCutoverDriveHandedBack
	}
	if err := c.processPendingCutoverControlRequest(ctx, apply, scope); err != nil {
		return err
	}

	if shouldDispatchQueuedRemoteApply(apply, scope) {
		return c.dispatchRemoteApply(ctx, apply, scope, firstRemoteDispatch)
	}
	if hasAmbiguousRemoteDispatchState(apply, scope) {
		// The work is active with no remote apply id, so an earlier dispatch
		// may have created a remote apply whose id never reached storage. Ask
		// the data plane instead of guessing: the re-sent dispatch carries the
		// idempotency key the earlier one used, so the data plane either
		// returns the remote apply it already created or starts the work for
		// the first time. Either way exactly one remote apply exists, and the
		// drive resumes against it.
		c.applyLogger(apply).WarnContext(ctx, "re-sending gRPC dispatch for active work with no remote apply id; the original idempotency key lets the data plane return a remote apply it already created",
			append(apply.MutableLogAttrs(), "dispatch_state", scope.dispatchState(apply))...)
		return c.dispatchRemoteApply(ctx, apply, scope, replayedRemoteDispatch)
	}

	startControlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStart)
	if err != nil {
		return err
	}
	startRequested := startControlReq != nil
	if startRequested {
		if deferred, err := c.waitForPendingStopBeforeStart(ctx, apply, scope, startControlReq); err != nil || deferred {
			return err
		}
	}
	if startRequested && state.IsState(apply.State, state.Apply.WaitingForDeploy) {
		if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope); standDown || err != nil {
			return err
		}
		if err := c.processPendingStartControlRequest(ctx, apply, scope); err != nil {
			return err
		}
	}

	remoteID := scope.remoteApplyID(apply)
	if remoteID != "" && state.IsState(apply.State, state.Apply.Pending) && !startRequested {
		if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope); standDown || err != nil {
			return err
		}
		_, err := c.client.Start(ctx, &ternv1.StartRequest{
			ApplyId:     remoteID,
			Environment: apply.Environment,
		})
		if err != nil {
			return fmt.Errorf("start queued gRPC apply %s: %w", apply.ApplyIdentifier, err)
		}
		now := time.Now()
		apply.State = state.InitialActiveApplyState(apply.Engine)
		if apply.StartedAt == nil {
			apply.StartedAt = &now
		}
		persisted, err := c.persistParentApply(ctx, apply, scope, "start queued gRPC apply")
		if err != nil {
			return fmt.Errorf("update started gRPC apply %s: %w", apply.ApplyIdentifier, err)
		}
		if persisted {
			c.logApplyStateTransition(ctx, apply, storage.LogLevelInfo, "Remote apply start requested by operator", state.Apply.Pending)
		}
	}

	// Check the real state from Tern before deciding what to do. Stored state
	// may be stale (e.g. storage says "stopped" but Tern already resumed).
	if state.IsState(apply.State, state.Apply.Stopped) || startRequested {
		oldState := apply.State
		remoteStartRequested := false
		resp, err := c.remoteProgress(ctx, apply, scope, remoteID)
		if err == nil {
			if resp.State == ternv1.State_STATE_NO_ACTIVE_CHANGE {
				message := fmt.Sprintf("remote apply %s returned no active schema change for exact apply_id during stopped-state check", apply.ExternalID)
				logger.WarnContext(ctx, "remote gRPC stopped-state check returned no active schema change; operator will not request remote start",
					apply.MutableLogAttrs()...)
				return c.failMissingStoppedRemoteApply(ctx, apply, message, nil, scope)
			}
			remoteState := ProtoStateToStorage(resp.State)
			if remoteState == "" {
				message := fmt.Sprintf("Remote stopped-state check returned unmapped state %s. Operator will not request remote start", remoteApplyStateDescription(resp.State))
				logger.WarnContext(ctx, "remote gRPC stopped-state check returned unmapped state; operator will not request remote start",
					append(apply.MutableLogAttrs(),
						"remote_state", resp.State.String(),
						"remote_state_number", int32(resp.State))...)
				c.logApplyWarning(ctx, apply, message)
				return fmt.Errorf("check stopped gRPC apply %s before start: unmapped remote state %s", apply.ApplyIdentifier, remoteApplyStateDescription(resp.State))
			}
			if remoteApplyPausedForDataPlaneRetry(resp.State, resp.Tables) {
				// The data plane is retrying the apply on its own; it is
				// neither stopped (startable) nor settled (reconcilable).
				if startRequested {
					// Settle the start request durably instead of leaving it
					// pending: repeating this check every claim would write a
					// warning per cycle, and the answer will not change — the
					// data plane resumes without a start.
					message := "The schema change is already retrying automatically, so there is nothing to start"
					logger.InfoContext(ctx, "remote gRPC stopped-state check found a data-plane retryable pause; rejecting the start request as unneeded",
						apply.MutableLogAttrs()...)
					if failErr := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, message, remoteID); failErr != nil {
						return failErr
					}
				}
				if state.IsState(apply.State, state.Apply.Stopped) {
					// A stored stop with a remote that is self-retrying is
					// contradictory; exit without adopting any state and let a
					// later claim re-check once the data plane settles.
					message := "Remote apply is paused for a data-plane retry while the stored apply reads stopped. Operator will re-check on a later claim"
					logger.WarnContext(ctx, "remote gRPC stopped-state check found a data-plane retryable pause on a stopped stored apply; operator will re-check on a later claim",
						apply.MutableLogAttrs()...)
					c.logApplyWarning(ctx, apply, message)
					return fmt.Errorf("check stopped gRPC apply %s before start: remote apply is paused for a data-plane retry", apply.ApplyIdentifier)
				}
				// The stored apply is active: hold the drive and poll through
				// the pause like any other in-flight snapshot.
				return c.pollForCompletion(ctx, apply, false, scope,
					shouldReleaseAtCutoverBarrier(apply, scope.multiOperation, scope.operation))
			}
			apply.State = remoteState
			apply.ErrorMessage = remoteProgressErrorMessage(apply.State, resp.ErrorMessage, apply.ErrorMessage)
			// The pause guard above already returned for a retryable pause, so
			// a terminal proto state here is a settled verdict — no table
			// refinement left to apply.
			if isTerminalProtoState(resp.State) && !state.IsState(remoteState, state.Apply.Stopped) {
				now := time.Now()
				if apply.StartedAt == nil && !state.IsState(remoteState, state.Apply.Pending) {
					apply.StartedAt = &now
				}
				return c.reconcileTerminalRemoteProgress(ctx, apply, resp.Tables, now, scope)
			}
		} else {
			if status.Code(err) == codes.NotFound {
				message := fmt.Sprintf("remote apply %s was not found by data plane during stopped-state check", apply.ExternalID)
				return c.failMissingStoppedRemoteApply(ctx, apply, message, err, scope)
			}
			if isTerminalRemoteProgressError(err) {
				message := fmt.Sprintf("remote stopped-state check failed for remote apply %s: %v", apply.ExternalID, err)
				if markErr := c.markStoppedRemoteApplyFailed(ctx, apply, message, false, scope); markErr != nil {
					return fmt.Errorf("mark remote apply %s failed after stopped-state check error: %w", apply.ApplyIdentifier, markErr)
				}
				return fmt.Errorf("check stopped gRPC apply %s before start: %w", apply.ApplyIdentifier, err)
			}
			if startRequested {
				if held, holdErr := c.holdStartWhileProgressUnreadable(ctx, startSend(apply, scope, startControlReq, remoteID), err); held {
					return holdErr
				}
			}
			message := fmt.Sprintf("Remote stopped-state check failed before operator start: %v", err)
			logger.WarnContext(ctx, "remote gRPC stopped-state check failed; operator will not request remote start",
				append(apply.MutableLogAttrs(), "error", err)...)
			c.logApplyWarning(ctx, apply, message)
			return fmt.Errorf("check stopped gRPC apply %s before start: %w", apply.ApplyIdentifier, err)
		}

		// Only call Start if Tern confirms the apply is actually stopped.
		if state.IsState(apply.State, state.Apply.Stopped) {
			// A stopped apply with no pending start was claimed only to
			// deliver a pending control request (see ClaimApplyByID), and the
			// remote confirming stopped means that request has not taken
			// effect there yet. Exit without starting — a remote start here
			// would resume a copy the operator asked to discard. A later
			// claim re-checks once the lease goes stale or the request is
			// re-issued.
			if !startRequested {
				logger.InfoContext(ctx, "stopped gRPC apply has no pending start request; drive exits without requesting a remote start",
					apply.MutableLogAttrs()...)
				return nil
			}
			if deferred, err := c.completePendingStopBeforeRemoteStart(ctx, apply, scope); err != nil || deferred {
				return err
			}
			err := remoteStartAnswer(c.client.Start(ctx, &ternv1.StartRequest{
				ApplyId:     remoteID,
				Environment: apply.Environment,
				CommandId:   remoteStartCommandID(startControlReq),
			}))
			if err != nil {
				if isStartOutcomeUnknownError(err) {
					// The data plane records a start durably before it answers, so a
					// call that ended without a verdict may be resuming the copy.
					// The stored apply and the request stay as they are, and the
					// next claim reads the remote progress before it sends again.
					return c.holdUnansweredRemoteStart(ctx, startSend(apply, scope, startControlReq, remoteID), err)
				}
				message := fmt.Sprintf("remote start failed for remote apply %s: %v", remoteID, err)
				logger.WarnContext(ctx, "remote gRPC start failed; storing stopped state for operator retry",
					append(apply.MutableLogAttrs(), "remote_apply_id", remoteID, "error", err)...)
				c.logApplyWarning(ctx, apply, message)
				apply.State = state.Apply.Stopped
				apply.ErrorMessage = message
				if reconcileErr := c.reconcileTerminalRemoteProgress(ctx, apply, resp.Tables, time.Now(), scope); reconcileErr != nil {
					return fmt.Errorf("persist stopped gRPC apply %s after start failure: %w", apply.ApplyIdentifier, reconcileErr)
				}
				if startRequested {
					if failErr := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, message, remoteID); failErr != nil {
						return failErr
					}
				}
				return fmt.Errorf("start gRPC apply %s: %w", apply.ApplyIdentifier, err)
			}
			if err := c.startAnswered(ctx, startSend(apply, scope, startControlReq, remoteID)); err != nil {
				return err
			}
			now := time.Now()
			// The data plane accepted the start but may still report stopped for
			// a short window. Publish resuming, not running, so /api/status and
			// /api/progress/apply/{id} stay consistent until pollForCompletion
			// observes the data plane actually leave stopped.
			apply.State = state.Apply.Resuming
			if apply.StartedAt == nil {
				apply.StartedAt = &now
			}
			remoteStartRequested = true
		}

		// The requeue runs on every claim that is about to complete a start
		// request, not only on the one whose Start the data plane accepted. A
		// refused requeue exits before the start request is completed, so the
		// next claim finds the data plane already left stopped and still has
		// stopped task rows to requeue.
		if startRequested {
			if err := c.requeueStoppedTasksForRemoteStart(ctx, apply, scope); err != nil {
				return err
			}
		}

		persisted, err := c.persistParentApply(ctx, apply, scope, "refresh stopped gRPC apply before start")
		if err != nil {
			return fmt.Errorf("update apply state: %w", err)
		}
		if startRequested {
			if err := c.completeApplyStartRequestForScope(ctx, apply, scope); err != nil {
				return err
			}
		}
		if persisted {
			if remoteStartRequested {
				c.logApplyStateTransition(ctx, apply, storage.LogLevelInfo, "Remote apply start requested by operator", oldState)
			} else if oldState != apply.State {
				c.logApplyStateTransition(ctx, apply, storage.LogLevelInfo, "Remote apply state refreshed before operator start", oldState)
			}
		}
	}

	return c.pollForCompletion(ctx, apply, startRequested, scope,
		shouldReleaseAtCutoverBarrier(apply, scope.multiOperation, scope.operation))
}

// completePendingStopBeforeRemoteStart completes an apply-level stop request
// that raced in just before a remote start. It returns deferred=true when an
// operation-only drive observes a pending stop: that drive never completes the
// parent stop (the operator projection owns it), so it must not start remote
// work and leaves both the stop and start pending for the operator.
func (c *GRPCClient) completePendingStopBeforeRemoteStart(ctx context.Context, apply *storage.Apply, scope applyTaskScope) (bool, error) {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop)
	if err != nil {
		return false, fmt.Errorf("check pending stop before starting stopped gRPC apply %s: %w", apply.ApplyIdentifier, err)
	}
	if controlReq == nil {
		return false, nil
	}
	logger := c.applyLogger(apply)
	if scope.suppressesDirectParentApplyWrites() {
		logOperationDriveLeavesParentStop(logger, apply, scope)
		logger.InfoContext(ctx, "operation-only drive deferring remote start until apply-level stop resolves",
			append(apply.MutableLogAttrs(),
				"apply_operation_id", scope.applyOperationID,
				"remote_apply_id", scope.remoteApplyID(apply),
				"requested_by", controlRequestCaller(controlReq))...)
		return true, nil
	}
	if err := completePendingStopControlRequest(ctx, c.storage, logger, apply); err != nil {
		return false, fmt.Errorf("complete pending stop before starting stopped gRPC apply %s: %w", apply.ApplyIdentifier, err)
	}
	logger.InfoContext(ctx, "completed pending gRPC stop request before starting stopped remote apply",
		append(apply.MutableLogAttrs(), "requested_by", controlRequestCaller(controlReq))...)
	c.logApplyEvent(ctx, apply.ID, nil, storage.LogLevelInfo, storage.LogEventStopRequested,
		fmt.Sprintf("Pending remote stop request completed before start%s", callerApplyLogSuffix(controlRequestCaller(controlReq))), "", "")
	return false, nil
}

func pendingStartControlRequest(ctx context.Context, store storage.Storage, apply *storage.Apply) (*storage.ApplyControlRequest, error) {
	return pendingControlRequest(ctx, store, apply, storage.ControlOperationStart)
}

// waitForPendingStopBeforeStart blocks a pending start until the apply-level
// stop request resolves. It returns deferred=true when the caller must abandon
// the start for this drive: an operation-only drive never completes the parent
// stop (the operator projection owns it), so it stops its own operation's
// remote work and leaves both the stop and start pending for the operator.
func (c *GRPCClient) waitForPendingStopBeforeStart(ctx context.Context, apply *storage.Apply, scope applyTaskScope, startControlReq *storage.ApplyControlRequest) (bool, error) {
	logger := c.applyLogger(apply)
	loggedWait := false
	for {
		stopReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop)
		if err != nil {
			return false, fmt.Errorf("check pending stop before pending gRPC start for apply %s: %w", apply.ApplyIdentifier, err)
		}
		if stopReq == nil {
			return false, nil
		}
		if scope.suppressesDirectParentApplyWrites() {
			// Stop this operation's own remote work once, then defer: the
			// operation-only drive must not spin waiting for a parent stop it
			// will never complete.
			standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope)
			if err != nil {
				return false, err
			}
			stillPending, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop)
			if err != nil {
				return false, fmt.Errorf("recheck pending stop before deferring pending gRPC start for apply %s: %w", apply.ApplyIdentifier, err)
			}
			if stillPending == nil {
				return false, nil
			}
			if !standDown {
				logOperationDriveLeavesParentStop(logger, apply, scope)
			}
			logger.InfoContext(ctx, "operation-only drive deferring pending gRPC start until apply-level stop resolves",
				append(apply.MutableLogAttrs(),
					"apply_operation_id", scope.applyOperationID,
					"remote_apply_id", scope.remoteApplyID(apply),
					"requested_by", controlRequestCaller(startControlReq),
					"stop_requested_by", controlRequestCaller(stillPending))...)
			return true, nil
		}
		if !loggedWait {
			logger.InfoContext(ctx, "pending gRPC start request is waiting for pending stop request to finish",
				append(apply.MutableLogAttrs(),
					"requested_by", controlRequestCaller(startControlReq),
					"stop_requested_by", controlRequestCaller(stopReq))...)
			loggedWait = true
		}
		if _, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope); err != nil {
			return false, err
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(grpcProgressPollInterval):
		}
	}
}

func (c *GRPCClient) processPendingStartControlRequest(ctx context.Context, apply *storage.Apply, scope applyTaskScope) error {
	controlReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStart)
	if err != nil {
		return err
	}
	if controlReq == nil {
		return nil
	}
	if stopReq, err := pendingControlRequest(ctx, c.storage, apply, storage.ControlOperationStop); err != nil {
		return fmt.Errorf("check pending stop before pending gRPC start for apply %s: %w", apply.ApplyIdentifier, err)
	} else if stopReq != nil {
		c.applyLogger(apply).InfoContext(ctx, "pending gRPC start request is waiting for pending stop request to finish",
			append(apply.MutableLogAttrs(),
				"requested_by", controlRequestCaller(controlReq),
				"stop_requested_by", controlRequestCaller(stopReq))...)
		return nil
	}
	if !state.IsState(apply.State, state.Apply.WaitingForDeploy) {
		return nil
	}
	remoteID := scope.remoteApplyID(apply)
	if remoteID == "" {
		message := fmt.Sprintf("gRPC apply %s is waiting for deploy without a remote apply id, so its start dispatch state is ambiguous", apply.ApplyIdentifier)
		if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, message, remoteID); err != nil {
			return err
		}
		return errors.New(message)
	}
	if err := c.startRemoteDeferredDeploy(ctx, scope, startSend(apply, scope, controlReq, remoteID)); err != nil {
		return err
	}
	now := time.Now()
	oldState := apply.State
	apply.State = state.InitialActiveApplyState(apply.Engine)
	if apply.StartedAt == nil {
		apply.StartedAt = &now
	}
	persisted, err := c.persistParentApply(ctx, apply, scope, "start gRPC deferred deploy")
	if err != nil {
		return fmt.Errorf("update started gRPC deferred deploy %s: %w", apply.ApplyIdentifier, err)
	}
	if err := c.completeApplyStartRequestForScope(ctx, apply, scope); err != nil {
		return err
	}
	if persisted {
		c.logApplyStateTransition(ctx, apply, storage.LogLevelInfo, fmt.Sprintf("Remote deferred deploy start requested%s", callerApplyLogSuffix(controlRequestCaller(controlReq))), oldState)
	}
	return nil
}

func shouldDispatchQueuedRemoteApply(apply *storage.Apply, scope applyTaskScope) bool {
	if apply == nil {
		return false
	}
	if scope.remoteApplyID(apply) != "" {
		return false
	}
	dispatchState := scope.dispatchState(apply)
	if state.IsState(dispatchState, state.Apply.Pending, state.Apply.FailedRetryable) {
		return true
	}
	// An operation-scoped multi-op drive claims its operation pending→running in
	// a separate transaction before this drive runs, so a freshly claimed
	// operation reaches dispatch in running with no operation-scoped remote id
	// yet. An empty per-operation remote id means nothing was durably dispatched
	// to remote Tern, so this is the operation's first dispatch — not the
	// ambiguous "running with no remote id" case the whole-apply path
	// replays, where a shared external_id could have been lost after a real
	// dispatch.
	if !scope.usesOperationRemoteResume() {
		return false
	}
	if state.IsState(dispatchState, state.Apply.Running) {
		return true
	}
	// A stop moves an operation with no remote id to stopped in storage alone,
	// whether it was still pending or had been claimed but not yet dispatched,
	// and the start claim then moves the row to resuming. Resuming it is a
	// dispatch under the same reasoning as a running row: the deployment's
	// key never rotates, so if an earlier dispatch did reach the data plane
	// the data plane replays that operation rather than starting a second
	// copy, and otherwise this attaches it for the first time.
	return state.IsState(dispatchState, state.Apply.Resuming)
}

// undispatchedControlRequestSettlesLocally reports whether a pending stop or
// cancel that addresses no remote apply id can be satisfied in control-plane
// storage alone. Two shapes qualify. When the dispatch path would treat this
// drive as a first dispatch, nothing remote was ever created. When the
// dispatch state is stopped, the same fact is proven from the other side: a
// remote apply id is persisted before an apply or operation can be recorded
// stopped and is never cleared, so a stopped one without an id was stopped
// before dispatch and has no remote work to address.
func undispatchedControlRequestSettlesLocally(apply *storage.Apply, scope applyTaskScope) bool {
	if shouldDispatchQueuedRemoteApply(apply, scope) {
		return true
	}
	return scope.remoteApplyID(apply) == "" && state.IsState(scope.dispatchState(apply), state.Apply.Stopped)
}

// hasAmbiguousRemoteDispatchState reports whether nonterminal work with no
// remote apply id falls outside a first dispatch, so an earlier dispatch may
// have created a remote apply whose id never reached storage.
func hasAmbiguousRemoteDispatchState(apply *storage.Apply, scope applyTaskScope) bool {
	if apply == nil {
		return false
	}
	return scope.remoteApplyID(apply) == "" &&
		!state.IsTerminalApplyState(scope.dispatchState(apply)) &&
		!shouldDispatchQueuedRemoteApply(apply, scope)
}

// remoteDispatchKind says whether an earlier dispatch of the same work may
// already have reached the data plane.
type remoteDispatchKind int

const (
	// firstRemoteDispatch sends work that nothing has dispatched before.
	firstRemoteDispatch remoteDispatchKind = iota
	// replayedRemoteDispatch re-sends work that is active with no remote apply
	// id. An earlier dispatch may have created a remote apply whose id never
	// reached storage.
	replayedRemoteDispatch
)

// ErrRemoteDispatchUnresolved reports a re-sent dispatch that ended without
// a verdict: no remote apply id was stored and the work was not failed. The
// work stays active, and the next claim re-sends the same idempotency key.
var ErrRemoteDispatchUnresolved = errors.New("re-sent gRPC dispatch got no verdict")

// dispatchError returns the error a failed dispatch reports. A replay that
// left the work untouched wraps ErrRemoteDispatchUnresolved, so the drive loop
// counts a data plane that keeps giving no verdict apart from other resume
// failures.
func dispatchError(kind remoteDispatchKind, failure dispatchFailure, err error) error {
	if kind == replayedRemoteDispatch && failure != dispatchRefused {
		return fmt.Errorf("%w: %w", ErrRemoteDispatchUnresolved, err)
	}
	return err
}

// dispatchFailure classifies why a dispatch did not attach a remote apply.
type dispatchFailure int

const (
	// dispatchRefused can never succeed as sent.
	dispatchRefused dispatchFailure = iota
	// dispatchRetryable is a definite rejection that a later send may get past.
	dispatchRetryable
	// dispatchReadFailed is a control-plane read that failed before the send.
	// It says nothing about the data plane.
	dispatchReadFailed
	// dispatchUnanswered is a response that names no remote apply and gives
	// no reason for it, such as an acceptance without a remote apply id. A
	// first dispatch records it as failed, as it does a refusal. A replay
	// cannot, because the response does not rule out a remote apply an earlier
	// send created.
	dispatchUnanswered
)

// classifyRemoteApplyError classifies a definite remote Apply error. Callers
// handle ambiguous errors first, since those prove nothing either way.
func classifyRemoteApplyError(err error) dispatchFailure {
	if isRetryableRemoteApplyError(err) {
		return dispatchRetryable
	}
	return dispatchRefused
}

// settleFailedDispatch records a dispatch that did not attach a remote apply.
//
// A first dispatch created nothing remote, so the failure is recorded as it
// is: retryable when a later send may succeed, failed otherwise.
//
// A replayed dispatch cannot settle that way, because an earlier send may have
// created a remote apply and nothing the replay saw proves otherwise. A
// retryable rejection, an unanswered response, or a failed control-plane read
// leaves the apply untouched, so the next claim re-sends the same idempotency
// key. Recording failed_retryable instead would break that for a whole apply:
// the retryable claim charges an attempt, the attempt feeds the key, and a
// re-send under a new key would start a second remote apply. Only a refusal that can never
// succeed fails the work closed. That refusal settles the request but not the
// target, so it is logged as an error naming the reconcile risk, and it fails
// any pending stop or cancel too, since failed work is never claimed again.
func (c *GRPCClient) settleFailedDispatch(ctx context.Context, apply *storage.Apply, tasks []*storage.Task, scope applyTaskScope, kind remoteDispatchKind, failure dispatchFailure, message string) error {
	if kind == firstRemoteDispatch {
		return c.markRemoteApplyFailed(ctx, apply, tasks, message, failure == dispatchRetryable, scope)
	}
	logger := c.applyLogger(apply)
	attrs := append(apply.MutableLogAttrs(), "dispatch_state", scope.dispatchState(apply), "error", message)
	if failure != dispatchRefused {
		logger.WarnContext(ctx, "re-sent gRPC dispatch got no verdict; leaving the work untouched so the next claim re-sends the same idempotency key", attrs...)
		return nil
	}
	logger.ErrorContext(ctx, "re-sent gRPC dispatch was refused; failing the work closed. An earlier dispatch of this change may still be running on the target, so reconcile the target before applying again", attrs...)
	if err := c.markRemoteApplyFailed(ctx, apply, tasks, message, false, scope); err != nil {
		return err
	}
	// An operation-only drive leaves the shared apply-level requests pending:
	// sibling deployments still need to observe them, and the operator
	// projection settles them once the parent apply derives terminal.
	if scope.suppressesDirectParentApplyWrites() {
		return nil
	}
	for _, operation := range []storage.ControlOperation{storage.ControlOperationStop, storage.ControlOperationCancel} {
		if err := failPendingControlRequests(ctx, c.storage, apply, operation, message); err != nil {
			return fmt.Errorf("fail pending %s control request after refused dispatch replay: %w", operation, err)
		}
	}
	return nil
}

// dispatchRemoteApply sends the work to the data plane, stores the remote
// apply id it returns, and drives the remote apply to completion. The kind
// decides how a failed send settles; see settleFailedDispatch.
func (c *GRPCClient) dispatchRemoteApply(ctx context.Context, apply *storage.Apply, scope applyTaskScope, kind remoteDispatchKind) error {
	planID, err := scope.planID(apply)
	if err != nil {
		if markErr := c.settleFailedDispatch(ctx, apply, nil, scope, kind, dispatchRefused, fmt.Sprintf("queued gRPC apply failed: %v", err)); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after plan resolution error: %w", apply.ApplyIdentifier, markErr)
		}
		return fmt.Errorf("queued gRPC apply %s: %w", apply.ApplyIdentifier, err)
	}
	plan, err := c.storage.Plans().GetByID(ctx, planID)
	if err != nil {
		if markErr := c.settleFailedDispatch(ctx, apply, nil, scope, kind, dispatchReadFailed, fmt.Sprintf("queued gRPC apply failed: load plan %d: %v", planID, err)); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after plan load error: %w", apply.ApplyIdentifier, markErr)
		}
		return dispatchError(kind, dispatchReadFailed, fmt.Errorf("load plan %d for queued gRPC apply %s: %w", planID, apply.ApplyIdentifier, err))
	}
	if plan == nil {
		errMsg := fmt.Sprintf("queued gRPC apply failed: plan %d not found", planID)
		if markErr := c.settleFailedDispatch(ctx, apply, nil, scope, kind, dispatchRefused, errMsg); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after missing plan: %w", apply.ApplyIdentifier, markErr)
		}
		return fmt.Errorf("queued gRPC apply %s: %s", apply.ApplyIdentifier, errMsg)
	}

	tasks, err := c.loadApplyTasks(ctx, apply, scope)
	if err != nil {
		if markErr := c.settleFailedDispatch(ctx, apply, nil, scope, kind, dispatchReadFailed, fmt.Sprintf("queued gRPC apply failed: load tasks: %v", err)); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after task load error: %w", apply.ApplyIdentifier, markErr)
		}
		return dispatchError(kind, dispatchReadFailed, fmt.Errorf("load tasks for queued gRPC apply %s: %w", apply.ApplyIdentifier, err))
	}
	if len(tasks) == 0 {
		errMsg := "queued gRPC apply failed: no tasks found"
		if markErr := c.settleFailedDispatch(ctx, apply, nil, scope, kind, dispatchRefused, errMsg); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after missing tasks: %w", apply.ApplyIdentifier, markErr)
		}
		return fmt.Errorf("queued gRPC apply %s: %s", apply.ApplyIdentifier, errMsg)
	}
	if err := c.prepareDispatchTasks(ctx, apply, tasks); err != nil {
		return err
	}

	// Fail closed before dispatch when a shard-scoped operation resolves no target
	// shard. A shard work operation (key "namespace/shard/table") must dispatch
	// exactly one shard; if its tasks carry no shard the dispatch would send an
	// empty TargetShards and the data plane would reject it opaquely with
	// "expected exactly one target shard, got 0". Surfacing it here — as a clear
	// control-plane error — turns a version/data skew into an actionable message
	// instead of a confusing data-plane failure.
	targetShards := taskTargetShards(tasks)
	if scope.operation != nil && isShardWorkOperation(scope.operation) && len(targetShards) != 1 {
		errMsg := fmt.Sprintf("queued gRPC apply failed: shard operation %q resolved %d target shards, expected exactly 1 — its tasks carry no shard, so SchemaBot will not dispatch it (the data plane would reject with \"expected exactly one target shard, got 0\"). This indicates a version or data skew", scope.operation.OperationKey, len(targetShards))
		if markErr := c.settleFailedDispatch(ctx, apply, nil, scope, kind, dispatchRefused, errMsg); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after shard-scope guard: %w", apply.ApplyIdentifier, markErr)
		}
		return fmt.Errorf("queued gRPC apply %s: %s", apply.ApplyIdentifier, errMsg)
	}

	// Use the per-operation copy-drive options so a multi-operation barrier
	// deployment parks the remote engine at the cutover barrier instead of
	// running straight through the swap. effectiveCopyDriveOptions OR's
	// DeferCutover on only for an operation that must auto-defer; whole-apply
	// and single-operation drives get the apply's stored options unchanged, so
	// the deployment-ordered cutover claim (OC-3) can later drive each parked
	// operation through its swap in turn.
	driveOptions := effectiveCopyDriveOptions(apply, scope.multiOperation, scope.operation)
	options := driveOptions.Map()
	c.setChangeEventApp(options, apply.Database)
	options[originApplyIdentifierOption] = apply.ApplyIdentifier
	target := options["target"]
	if target == "" {
		target = apply.Database
	}
	if standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope); standDown || err != nil {
		return err
	}
	if standDown, err := c.startStoppedDeploymentApplyBeforeAttach(ctx, apply, scope); standDown || err != nil {
		return err
	}
	ddlChanges, err := tasksToProtoTableChanges(tasks, plan, planChangeCanonicalizer(apply, c.applyLogger(apply)))
	if err != nil {
		errMsg := fmt.Sprintf("queued gRPC apply failed: %v", err)
		if markErr := c.settleFailedDispatch(ctx, apply, nil, scope, kind, dispatchRefused, errMsg); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after reading the plan's engine metadata: %w", apply.ApplyIdentifier, markErr)
		}
		return fmt.Errorf("queued gRPC apply %s: %s", apply.ApplyIdentifier, errMsg)
	}

	req := &ternv1.ApplyRequest{
		PlanId:                  plan.PlanIdentifier,
		Options:                 options,
		Database:                apply.Database,
		Type:                    apply.DatabaseType,
		DdlChanges:              ddlChanges,
		SchemaFiles:             schemaFilesToProto(plan.SchemaFiles),
		Environment:             apply.Environment,
		Target:                  target,
		Caller:                  apply.Caller,
		TargetShards:            targetShards,
		IdempotencyKey:          remoteApplyIdempotencyKey(apply, scope),
		GenerationOperationKeys: scope.generationOperationKeys(),
		IgnoreTables:            plan.IgnoreTables(),
		DropTables:              plan.DropTables(),
		// Restated as a field rather than left to ride in Options: the data
		// plane admits the policy only from the field, so an option map that
		// reached the control plane from anywhere else cannot grant one.
		DirectExecution: DirectExecutionPolicyProto(driveOptions.DirectExecution),
	}
	scope.stampMemberTarget(req, plan)
	resp, err := c.client.Apply(ctx, req)
	if err != nil {
		if isAmbiguousRemoteCallError(err) || isUnprovenRequestSizeRefusal(err, req) {
			return dispatchError(kind, dispatchUnanswered, fmt.Errorf("apply queued gRPC apply %s has ambiguous remote dispatch outcome: %w", apply.ApplyIdentifier, err))
		}
		failure := classifyRemoteApplyError(err)
		err = explainApplySizeRefusal(err)
		if markErr := c.settleFailedDispatch(ctx, apply, tasks, scope, kind, failure, err.Error()); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after remote apply error: %w", apply.ApplyIdentifier, markErr)
		}
		return dispatchError(kind, failure, fmt.Errorf("apply queued gRPC apply %s: %w", apply.ApplyIdentifier, err))
	}
	if resp == nil {
		errMsg := "remote apply returned nil response"
		if markErr := c.settleFailedDispatch(ctx, apply, tasks, scope, kind, dispatchRefused, errMsg); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after nil response: %w", apply.ApplyIdentifier, markErr)
		}
		return fmt.Errorf("apply queued gRPC apply %s: %s", apply.ApplyIdentifier, errMsg)
	}
	if !resp.Accepted {
		holderApplyID := c.resolveConflictHolderApplyID(ctx, apply, resp.GetConflict())
		errMsg := remoteApplyRejectionMessage(resp, holderApplyID, "remote apply was not accepted")
		settled, settleErr := c.settleDispatchRefusedByClosedApply(ctx, apply, scope, resp, errMsg)
		if settleErr != nil {
			return settleErr
		}
		if settled {
			return nil
		}
		// A rejection is a refusal. The data plane resolves the idempotency key
		// before any check that can reject, and a key that resolves to this
		// dispatch's operation is answered with its remote apply, so a rejection
		// proves no remote apply runs this dispatch's work. A storage read that
		// fails during those checks comes back as a retryable error instead.
		if markErr := c.settleFailedDispatch(ctx, apply, tasks, scope, kind, dispatchRefused, errMsg); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after rejection: %w", apply.ApplyIdentifier, markErr)
		}
		return fmt.Errorf("apply queued gRPC apply %s: %s", apply.ApplyIdentifier, errMsg)
	}
	if resp.ApplyId == "" {
		errMsg := "remote apply accepted without apply_id"
		if markErr := c.settleFailedDispatch(ctx, apply, tasks, scope, kind, dispatchUnanswered, errMsg); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after missing remote apply id: %w", apply.ApplyIdentifier, markErr)
		}
		return dispatchError(kind, dispatchUnanswered, fmt.Errorf("apply queued gRPC apply %s: %s", apply.ApplyIdentifier, errMsg))
	}
	if echoErr := verifyDispatchOperationKeyEcho(plan, req, resp); echoErr != nil {
		c.applyLogger(apply).ErrorContext(ctx, "remote dispatch response does not address this operation; refusing its remote ids and failing the apply closed",
			append(apply.MutableLogAttrs(),
				"remote_apply_id", resp.ApplyId,
				"error", echoErr)...)
		metrics.RecordRemoteApplyKeyEchoMismatch(ctx, apply.Database, apply.Environment)
		if markErr := c.settleFailedDispatch(ctx, apply, tasks, scope, kind, dispatchRefused, echoErr.Error()); markErr != nil {
			return fmt.Errorf("mark queued gRPC apply %s failed after operation key echo mismatch: %w", apply.ApplyIdentifier, markErr)
		}
		return fmt.Errorf("apply queued gRPC apply %s: %w", apply.ApplyIdentifier, echoErr)
	}

	oldApplyState := apply.State
	now := time.Now()
	// Persist the remote apply id before the parent state update so a failure
	// after this point can resume the exact remote operation instead of
	// dispatching a duplicate. Multi-operation drives store it on the claimed
	// operation row; single-operation drives mutate apply.ExternalID in place.
	if err := c.persistRemoteApplyID(ctx, apply, scope, resp.ApplyId, resp.ApplyOperationId); err != nil {
		return fmt.Errorf("store remote apply id for %s: %w", apply.ApplyIdentifier, err)
	}
	apply.State = state.InitialActiveApplyState(apply.Engine)
	apply.ErrorMessage = ""
	apply.CompletedAt = nil
	if apply.StartedAt == nil {
		apply.StartedAt = &now
	}
	apply.UpdatedAt = now
	persisted, err := c.persistParentApply(ctx, apply, scope, "dispatch gRPC apply")
	if err != nil {
		return fmt.Errorf("update dispatched gRPC apply %s after storing remote apply id %s: %w", apply.ApplyIdentifier, resp.ApplyId, err)
	}
	if persisted {
		c.logApplyStateTransition(ctx, apply, storage.LogLevelInfo,
			fmt.Sprintf("Apply dispatched to remote Tern: target=%s deployment=%s remote_apply_id=%s", target, apply.Deployment, resp.ApplyId),
			oldApplyState)
	}

	if kind == replayedRemoteDispatch {
		// The replay recovered the handle on the work, so the drive resumes it
		// the way it resumes any work with a remote apply id. That delivers a
		// pending stop or cancel to the recovered remote apply, and it
		// reconciles a pending start, which polling alone never completes.
		if scope.remoteApplyID(apply) == "" {
			return fmt.Errorf("replayed gRPC dispatch for %s stored remote apply id %s but the drive does not see it", apply.ApplyIdentifier, resp.ApplyId)
		}
		return c.resumeApply(ctx, apply, scope)
	}
	return c.pollForCompletion(ctx, apply, false, scope,
		shouldReleaseAtCutoverBarrier(apply, scope.multiOperation, scope.operation))
}

// isAmbiguousRemoteCallError reports whether a remote call ended without an
// answer, so the data plane may or may not have acted on it.
func isAmbiguousRemoteCallError(err error) bool {
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		status.Code(err) == codes.Canceled ||
		status.Code(err) == codes.DeadlineExceeded
}

// isRetryableRemoteApplyError classifies a definite remote Apply rejection.
// Ambiguous cancellation/deadline errors are handled before this path because
// the control plane cannot know whether the data plane accepted the request.
func isRetryableRemoteApplyError(err error) bool {
	if err == nil {
		return false
	}
	if isAmbiguousRemoteCallError(err) {
		return false
	}

	st, ok := status.FromError(err)
	if !ok {
		if engine.IsTransientTransportError(err) {
			return true
		}
		return engine.IsRetryable(err)
	}

	switch st.Code() {
	case codes.ResourceExhausted:
		// Throttling clears with time, but a message over the size limit is
		// refused the same way on every resend.
		return !isMessageSizeRefusal(err)
	case codes.Internal, codes.Unknown, codes.Unavailable, codes.Aborted:
		return true
	case codes.Canceled, codes.DeadlineExceeded:
		return false
	case codes.OK, codes.InvalidArgument, codes.NotFound, codes.AlreadyExists, codes.PermissionDenied,
		codes.Unauthenticated, codes.FailedPrecondition, codes.OutOfRange, codes.Unimplemented, codes.DataLoss:
		return false
	default:
		return false
	}
}

// messageSizeRefusalPhrases are the texts gRPC uses when it refuses a message
// over its size limit: the receiving side reports the message it would not
// read, and the sending side the message it would not send.
var messageSizeRefusalPhrases = []string{
	"received message larger than max",
	"trying to send message larger than max",
}

// messageSizeRefusalSizes captures the "(size vs. limit)" pair gRPC appends
// to a size refusal.
var messageSizeRefusalSizes = regexp.MustCompile(`larger than max \((\d+) vs\. (\d+)\)`)

// isMessageSizeRefusal reports whether err is gRPC refusing a message over its
// size limit, which ResourceExhausted shares with throttling.
func isMessageSizeRefusal(err error) bool {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.ResourceExhausted {
		return false
	}
	for _, phrase := range messageSizeRefusalPhrases {
		if strings.Contains(st.Message(), phrase) {
			return true
		}
	}
	return false
}

// isUnprovenRequestSizeRefusal reports a size refusal that is not provably of
// req itself. gRPC uses the same text when the response is over a limit, and
// a response is only sent after the data plane handled the request, so such a
// refusal says nothing about whether a remote apply was created. Only a
// refusal reporting req's own encoded size proves the request never reached a
// handler. The client sends uncompressed, so that size is proto.Size(req).
// The server's own send refusal carries a "grpc: " prefix the client's lacks,
// and is always about the response, so it never proves anything about req.
func isUnprovenRequestSizeRefusal(err error, req *ternv1.ApplyRequest) bool {
	if !isMessageSizeRefusal(err) {
		return false
	}
	message := status.Convert(err).Message()
	if strings.Contains(message, "grpc: trying to send message larger than max") {
		return true
	}
	match := messageSizeRefusalSizes.FindStringSubmatch(message)
	return match == nil || match[1] != strconv.Itoa(proto.Size(req))
}

// explainApplySizeRefusal returns err with the request size, the limit it
// crossed, and what to do about it spelled out when err is a size refusal, and
// err unchanged otherwise. Callers pass only refusals of the request itself
// (see isUnprovenRequestSizeRefusal). The apply request carries the plan's
// schema files and changes, so a resend is the same size and is refused again.
func explainApplySizeRefusal(err error) error {
	if !isMessageSizeRefusal(err) {
		return err
	}
	match := messageSizeRefusalSizes.FindStringSubmatch(status.Convert(err).Message())
	if match == nil {
		return err
	}
	return fmt.Errorf("apply request is %s bytes, over the %s-byte gRPC message size limit, and resending it fails the same way. %s gRPC reported: %w",
		match[1], match[2], ApplySizeRemedy, err)
}

// ApplyDispatchReserveBytes is the room a plan-time size check leaves for the
// fields an apply request gains only when it is sent: its options, caller,
// idempotency key, target shards, the operation keys of its generation and its
// direct execution policy. They are identifiers and short values, small beside
// the schema files and changes ApplyRequestSize measures. A dispatch they push
// over the limit anyway is still refused when it is sent (explainApplySizeRefusal).
const ApplyDispatchReserveBytes = 64 << 10 // 64 KiB

// ApplyRequestSize is the encoded size of the largest request that dispatches
// plan, built the way the dispatch builds it: the plan's schema files, the
// changes the dispatch carries, and the fields the plan itself decides. It
// leaves out what a dispatch adds when it is sent (see
// ApplyDispatchReserveBytes).
//
// A dispatch of the whole plan carries every change the plan's namespaces
// record. A sharded plan is dispatched one shard and table at a time instead,
// and each of those carries that shard's own change, which can be longer than
// the change the namespace records when the shards' schemas differ. So the
// size is the larger of the whole-plan request and the largest one-shard
// request. A rollout's table step also restates the plan's changes, which
// this does not count.
func ApplyRequestSize(plan *storage.Plan) int {
	target := plan.Target
	if target == "" {
		target = plan.Database
	}
	// Every field of an apply request encodes on its own, so a request's size
	// is the size of everything but its changes plus the size of its changes.
	withoutChanges := proto.Size(&ternv1.ApplyRequest{
		PlanId:       plan.PlanIdentifier,
		Database:     plan.Database,
		Type:         plan.DatabaseType,
		SchemaFiles:  schemaFilesToProto(plan.SchemaFiles),
		Environment:  plan.Environment,
		Target:       target,
		IgnoreTables: plan.IgnoreTables(),
		DropTables:   plan.DropTables(),
	})
	largestChanges := proto.Size(&ternv1.ApplyRequest{DdlChanges: planToProtoTableChanges(plan)})
	for _, shard := range plan.Shards {
		for _, change := range shard.Changes {
			namespace := change.Namespace
			if namespace == "" {
				namespace = shard.Namespace
			}
			size := proto.Size(&ternv1.ApplyRequest{DdlChanges: []*ternv1.TableChange{{
				TableName:  change.Table,
				Ddl:        change.DDL,
				ChangeType: ternconv.OpToChangeType(change.Operation),
				Namespace:  namespace,
				Metadata:   change.Metadata,
			}}})
			largestChanges = max(largestChanges, size)
		}
	}
	return withoutChanges + largestChanges
}

func isTerminalRemoteProgressError(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		return false
	}

	switch st.Code() {
	case codes.InvalidArgument, codes.AlreadyExists, codes.FailedPrecondition, codes.OutOfRange, codes.DataLoss:
		return true
	// The data plane never answers Progress with PermissionDenied, Unauthenticated, or
	// Unimplemented. They come from the path to it, such as an expired certificate or a
	// mesh policy change, and say nothing about the apply itself.
	case codes.OK, codes.NotFound, codes.Internal, codes.Unknown, codes.Unavailable, codes.ResourceExhausted,
		codes.Aborted, codes.Canceled, codes.DeadlineExceeded,
		codes.PermissionDenied, codes.Unauthenticated, codes.Unimplemented:
		return false
	default:
		return false
	}
}

// requeueStoppedTasksForRemoteStart requeues an apply's stopped task rows while
// a start request is being completed, whether the data plane accepted the start
// on this claim or on an earlier one whose requeue was refused. The gRPC drive
// delegates the engine to remote Tern, so it must mirror
// LocalClient.prepareStoppedTasksForResume: a task left at "stopped" is pinned
// there by taskStateWithNoBackwardProgress on every later progress poll (a
// stopped task blocks active engine progress), so the resumed row copy would
// never surface in stored task state and the PR progress comment would keep
// rendering "Stopped" while the data plane is actively copying. Requeuing to
// pending lets the next progress sync advance the task to running.
func (c *GRPCClient) requeueStoppedTasksForRemoteStart(ctx context.Context, apply *storage.Apply, scope applyTaskScope) error {
	tasks, err := c.loadApplyTasks(ctx, apply, scope)
	if err != nil {
		return fmt.Errorf("load tasks to requeue stopped gRPC apply %s for start: %w", apply.ApplyIdentifier, err)
	}
	for _, task := range tasks {
		if !state.IsState(task.State, state.Task.Stopped) {
			continue
		}
		previous := *task
		oldState := task.State
		task.State = state.Task.Pending
		task.CompletedAt = nil
		if err := c.storage.Tasks().Update(ctx, task); err != nil {
			*task = previous
			return fmt.Errorf("%w: stopped task %s for gRPC apply %s after the data plane accepted the start: %w", ErrTaskRequeueRefused, task.TaskIdentifier, apply.ApplyIdentifier, err)
		}
		c.logTaskStateTransition(ctx, apply.ID, task,
			fmt.Sprintf("Task %s requeued for start", task.TableName), oldState)
	}
	return nil
}

func (c *GRPCClient) prepareDispatchTasks(ctx context.Context, apply *storage.Apply, tasks []*storage.Task) error {
	for _, task := range tasks {
		if !state.IsState(task.State, state.Task.FailedRetryable) {
			continue
		}
		previous := *task
		task.State = state.Task.Pending
		task.ErrorMessage = ""
		task.CompletedAt = nil
		task.Attempt++
		if err := c.storage.Tasks().Update(ctx, task); err != nil {
			*task = previous
			return fmt.Errorf("%w: retryable task %s for queued gRPC apply %s before dispatch: %w", ErrTaskRequeueRefused, task.TaskIdentifier, apply.ApplyIdentifier, err)
		}
	}
	return nil
}

// planToProtoTableChanges converts every change of a plan to the form a
// dispatch carries it in, the same shape tasksToProtoTableChanges gives the
// tasks built from it, engine metadata included, so a member that builds its
// plan from a table step's dispatch holds the same plan-time record as one
// reading its own stored plan.
func planToProtoTableChanges(plan *storage.Plan) []*ternv1.TableChange {
	flat := plan.FlatDDLChanges()
	changes := make([]*ternv1.TableChange, 0, len(flat))
	for _, change := range flat {
		changes = append(changes, &ternv1.TableChange{
			TableName:  change.Table,
			Ddl:        change.DDL,
			ChangeType: ternconv.OpToChangeType(change.Operation),
			Namespace:  change.Namespace,
			Metadata:   maps.Clone(change.Metadata),
		})
	}
	return changes
}

// tasksToProtoTableChanges builds the dispatch's DDL changes from the tasks,
// each carrying the engine metadata the plan stored with its change, so a
// data plane that materializes the plan from the dispatch hands the engine
// the same plan-time record as one reading its own stored plan.
func tasksToProtoTableChanges(tasks []*storage.Task, plan *storage.Plan, canon StatementCanonicalizer) ([]*ternv1.TableChange, error) {
	planMetadata := newPlanChangeMetadata(plan, canon)
	changes := make([]*ternv1.TableChange, 0, len(tasks))
	for _, task := range tasks {
		metadata, err := planMetadata.forTask(task)
		if err != nil {
			return nil, fmt.Errorf("read engine metadata for task %s: %w", task.TaskIdentifier, err)
		}
		changes = append(changes, &ternv1.TableChange{
			TableName:  task.TableName,
			Ddl:        task.DDL,
			ChangeType: ternconv.OpToChangeType(task.DDLAction),
			Namespace:  task.Namespace,
			Metadata:   metadata,
		})
	}
	return changes, nil
}

// isShardWorkOperation reports whether an operation is sharded work keyed
// "namespace/shard/table" — the per-shard fan-out's unit — either on its own or
// behind the operation's target ("orders-001/namespace/shard/table"), the shape
// a deployment addressing several targets gives it. A whole-target key (empty,
// or the target alone) and a group finalizer, with or without its target in
// front, are not, so the shard-scope guard applies only to per-shard work.
func isShardWorkOperation(op *storage.ApplyOperation) bool {
	_, ok := storage.OperationShard(op.OperationKind, op.OperationKey, op.Target)
	return ok
}

func taskTargetShards(tasks []*storage.Task) []string {
	seen := make(map[string]struct{})
	var shards []string
	for _, task := range tasks {
		if task.Shard == "" {
			continue
		}
		if _, ok := seen[task.Shard]; ok {
			continue
		}
		seen[task.Shard] = struct{}{}
		shards = append(shards, task.Shard)
	}
	sort.Strings(shards)
	return shards
}

// storedApplyTransitionStatus describes whether a driver may copy a remote
// failure or terminal result into the stored apply row after reloading storage.
// Only the ready status may mutate storage; every other status explains why the
// write must be skipped or retried.
type storedApplyTransitionStatus string

const (
	storedApplyTransitionReady           storedApplyTransitionStatus = "ready"
	storedApplyTransitionReloadFailed    storedApplyTransitionStatus = "reload_failed"
	storedApplyTransitionMissing         storedApplyTransitionStatus = "apply_missing"
	storedApplyTransitionAlreadyTerminal storedApplyTransitionStatus = "already_terminal"
)

func (c *GRPCClient) reloadStoredApplyForRemoteTransition(ctx context.Context, remoteApply *storage.Apply, allowStoppedStoredApply bool) (*storage.Apply, storedApplyTransitionStatus, error) {
	storedApply, err := c.storage.Applies().Get(ctx, remoteApply.ID)
	if err != nil {
		return nil, storedApplyTransitionReloadFailed, fmt.Errorf("reload remote gRPC apply %s: %w", remoteApply.ApplyIdentifier, err)
	}
	if storedApply == nil {
		return nil, storedApplyTransitionMissing, nil
	}
	if storedTerminalApplyBlocksRemoteTransition(storedApply, allowStoppedStoredApply) {
		*remoteApply = *storedApply
		return storedApply, storedApplyTransitionAlreadyTerminal, nil
	}
	return storedApply, storedApplyTransitionReady, nil
}

// A terminal stored apply is usually authoritative: a stale driver must not
// overwrite a newer completed/failed/reverted result. Stopped is the one
// terminal state that may still be superseded when the caller is reconciling an
// exact remote apply ID that is missing or no longer active.
func storedTerminalApplyBlocksRemoteTransition(storedApply *storage.Apply, allowStoppedStoredApply bool) bool {
	if storedApply == nil || !state.IsTerminalApplyState(storedApply.State) {
		return false
	}
	if allowStoppedStoredApply && state.IsState(storedApply.State, state.Apply.Stopped) {
		return false
	}
	return true
}

// logSkippedRemoteApplyTransition expects a logger already bound to the remote
// apply's identity attributes, so it appends only the transition-specific
// fields.
func logSkippedRemoteApplyTransition(ctx context.Context, logger *slog.Logger, operation string, remoteApply, storedApply *storage.Apply, status storedApplyTransitionStatus, err error) {
	fields := []any{
		"operation", operation,
		"external_id", remoteApply.ExternalID,
		"reason", status,
	}
	if storedApply != nil {
		fields = append(fields, "stored_state", storedApply.State)
	}

	switch status {
	case storedApplyTransitionReloadFailed:
		fields = append(fields, "error", err)
		logger.ErrorContext(ctx, "skipping remote gRPC apply state transition", fields...)
	case storedApplyTransitionMissing:
		logger.WarnContext(ctx, "skipping remote gRPC apply state transition", fields...)
	case storedApplyTransitionAlreadyTerminal:
		logger.DebugContext(ctx, "skipping remote gRPC apply state transition", fields...)
	default:
		logger.WarnContext(ctx, "skipping remote gRPC apply state transition", fields...)
	}
}

// completeApplyStartRequestForScope completes the apply-level start control
// request unless the drive owns only its operation. The start request lives on
// the parent and is shared across sibling operations; one operation starting
// must not complete it, or stopped siblings would become unclaimable before they
// resume. The rollout projection completes it once the aggregate settles.
func (c *GRPCClient) completeApplyStartRequestForScope(ctx context.Context, apply *storage.Apply, scope applyTaskScope) error {
	if scope.usesOperationRemoteResume() {
		c.applyLogger(apply).DebugContext(ctx, "skipping apply-level start request completion during operation-scoped drive; parent start request is owned by the rollout projection",
			"apply_operation_id", scope.applyOperationID,
			"operation_deployment", scope.operation.Deployment)
		return nil
	}
	return completePendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart)
}

// persistParentApply writes the parent applies row unless the drive owns only
// its operation, in which case the parent state is owned by the operator's
// projection CAS and the direct write is skipped. It reports whether the write
// happened so callers can gate parent-level side effects (state-transition logs,
// active-apply metrics) on an actual persist.
func (c *GRPCClient) persistParentApply(ctx context.Context, apply *storage.Apply, scope applyTaskScope, action string) (bool, error) {
	if scope.suppressesDirectParentApplyWrites() {
		c.applyLogger(apply).DebugContext(ctx, "skipping direct parent apply write during operation-scoped drive; parent state is owned by the rollout projection",
			"apply_operation_id", scope.applyOperationID,
			"operation_deployment", scope.operation.Deployment,
			"action", action)
		return false, nil
	}
	if err := c.storage.Applies().Update(ctx, apply); err != nil {
		return false, err
	}
	return true, nil
}

// heartbeatScopedDrive refreshes the lease keeping a long drive claimed. An
// operation-scoped drive heartbeats its own operation row (it holds no parent
// apply lease); every other drive heartbeats the parent applies row.
func (c *GRPCClient) heartbeatScopedDrive(ctx context.Context, apply *storage.Apply, scope applyTaskScope) error {
	if scope.suppressesDirectParentApplyWrites() {
		return c.storage.ApplyOperations().Heartbeat(ctx, scope.applyOperationID)
	}
	return c.storage.Applies().Heartbeat(ctx, apply.ID)
}

// driveEndingHeartbeatFailure classifies a failed drive-lease heartbeat write.
// It returns a non-nil error when the drive must end: either storage reported
// the lease definitively lost, or heartbeat failures have persisted since
// lastSuccess for the full lease staleness window, so a peer driver can
// already have reclaimed the stale row — that case wraps
// ErrApplyLeasePresumedLost so the operator records the displacement exactly
// once. A transient failure inside the window, including a write that timed
// out, returns nil so the drive keeps polling and the heartbeat is retried on
// the next tick. The remote Tern keeps executing either way; the next claimant
// reattaches to it.
//
// The logger is expected to carry the apply's identity attributes already
// bound. The heartbeat runs apart from the poll loop and sees the apply only
// as it was when polling started, so each line adds the attributes that stay
// fixed while polling and leaves out the apply state, which the poll moves on.
func driveEndingHeartbeatFailure(logger *slog.Logger, apply *storage.Apply, hbErr error, lastSuccess time.Time) error {
	if errors.Is(hbErr, storage.ErrApplyLeaseLost) {
		logger.Warn("gRPC drive heartbeat lost the lease; current owner will stop driving and writing apply state",
			append(driveHeartbeatLogAttrs(apply), "error", hbErr)...)
		return fmt.Errorf("heartbeat gRPC apply %s: %w", apply.ApplyIdentifier, hbErr)
	}
	if time.Since(lastSuccess) >= storage.ApplyLeaseStaleAfter {
		logger.Warn("gRPC drive heartbeat has failed for the full lease staleness window; a peer driver can reclaim the work, so this owner will stop driving and writing apply state",
			append(driveHeartbeatLogAttrs(apply), "last_successful_heartbeat", lastSuccess, "error", hbErr)...)
		return fmt.Errorf("heartbeat gRPC apply %s: %w (heartbeats failing since %s): %w",
			apply.ApplyIdentifier, ErrApplyLeasePresumedLost, lastSuccess.UTC().Format(time.RFC3339), hbErr)
	}
	if errors.Is(hbErr, storage.ErrLeaseHeartbeatTimedOut) {
		logger.Warn("gRPC drive heartbeat attempt timed out; it counts as a failed heartbeat toward the lease staleness window and will be retried",
			append(driveHeartbeatLogAttrs(apply), "last_successful_heartbeat", lastSuccess, "error", hbErr)...)
		return nil
	}
	logger.Warn("gRPC drive heartbeat failed; will retry",
		append(driveHeartbeatLogAttrs(apply), "error", hbErr)...)
	return nil
}

// driveHeartbeatLogAttrs returns the apply attributes that stay fixed while a
// drive polls the remote Tern, the deployment and the remote apply's
// identifier, for log lines from the heartbeat that runs beside the poll.
func driveHeartbeatLogAttrs(apply *storage.Apply) []any {
	attrs := []any{"deployment", apply.Deployment}
	if apply.ExternalID != "" {
		attrs = append(attrs, "external_id", apply.ExternalID)
	}
	return attrs
}

func (c *GRPCClient) markRemoteApplyFailed(ctx context.Context, remoteApply *storage.Apply, storedTasks []*storage.Task, message string, retryable bool, scope applyTaskScope) error {
	return c.markRemoteApplyFailedWithOptions(ctx, remoteApply, storedTasks, message, retryable, false, scope)
}

func (c *GRPCClient) markStoppedRemoteApplyFailed(ctx context.Context, remoteApply *storage.Apply, message string, retryable bool, scope applyTaskScope) error {
	return c.markRemoteApplyFailedWithOptions(ctx, remoteApply, nil, message, retryable, true, scope)
}

func (c *GRPCClient) markRemoteApplyFailedWithOptions(ctx context.Context, remoteApply *storage.Apply, storedTasks []*storage.Task, message string, retryable, allowStoppedStoredApply bool, scope applyTaskScope) error {
	logger := c.applyLogger(remoteApply)
	storedApply, transitionStatus, err := c.reloadStoredApplyForRemoteTransition(ctx, remoteApply, allowStoppedStoredApply)
	if transitionStatus != storedApplyTransitionReady {
		logSkippedRemoteApplyTransition(ctx, logger, "mark remote gRPC apply failed", remoteApply, storedApply, transitionStatus, err)
		if err != nil {
			return err
		}
		return nil
	}

	now := time.Now()
	if storedTasks == nil {
		var taskErr error
		storedTasks, taskErr = c.loadApplyTasks(ctx, storedApply, scope)
		if taskErr != nil {
			return fmt.Errorf("load tasks after remote gRPC apply failed %s: %w", storedApply.ApplyIdentifier, taskErr)
		}
	}

	taskState := state.Task.Failed
	applyState := state.Apply.Failed
	if retryable {
		taskState = state.Task.FailedRetryable
		applyState = state.Apply.FailedRetryable
	}
	for _, storedTask := range storedTasks {
		if state.IsTerminalTaskState(storedTask.State) {
			logger.InfoContext(ctx, "leaving terminal gRPC task unchanged after remote apply failure",
				"task_id", storedTask.TaskIdentifier,
				"table", storedTask.TableName,
				"task_state", storedTask.State,
				"failure_task_state", taskState)
			continue
		}
		storedTask.State = taskState
		storedTask.ErrorMessage = message
		if retryable {
			storedTask.CompletedAt = nil
		} else {
			storedTask.CompletedAt = &now
		}
		storedTask.UpdatedAt = now
		if err := c.storage.Tasks().Update(ctx, storedTask); err != nil {
			return fmt.Errorf("update task %s after remote gRPC apply failure %s: %w", storedTask.TaskIdentifier, storedApply.ApplyIdentifier, err)
		}
	}

	// An operation-scoped drive records only its operation's task failures here.
	// The operator derives the failed operation row from those tasks and moves
	// the parent applies.state via the projection CAS; the driver must not write
	// the parent failure or run its parent-level side effects.
	if scope.suppressesDirectParentApplyWrites() {
		// A task-less operation has no task rows to carry the failure, so the
		// operator could never derive its failed operation row. Mark it failed
		// directly on a non-retryable failure; a retryable failure is left
		// non-terminal so the operator re-drives the operation (and re-polls the
		// existing remote apply).
		if scope.tasklessOperationScope() && !retryable {
			if err := c.storage.ApplyOperations().MarkFailed(ctx, scope.applyOperationID, message); err != nil {
				return fmt.Errorf("mark task-less apply_operation %d failed after remote apply failure: %w", scope.applyOperationID, err)
			}
		}
		logger.DebugContext(ctx, "recorded operation task failures during operation-scoped drive; parent failure is owned by the rollout projection",
			"apply_operation_id", scope.applyOperationID,
			"operation_deployment", scope.operation.Deployment,
			"failure_task_state", taskState)
		return nil
	}

	oldState := storedApply.State
	storedApply.State = applyState
	storedApply.ErrorMessage = message
	if retryable {
		storedApply.CompletedAt = nil
	} else {
		storedApply.CompletedAt = &now
	}
	storedApply.UpdatedAt = now
	// Append the terminal log line before committing the failed state: watchers
	// (the comment observer's poller) act the moment the applies row turns
	// failed, and anything they render from apply_logs — the failure summary's
	// log fold — must already contain the failure line. A failed update after
	// the append leaves the row non-terminal and re-drivable; the retry appends
	// a duplicate line to the event log, which is harmless.
	c.logApplyStateTransition(ctx, storedApply, storage.LogLevelError, fmt.Sprintf("Remote apply failed: %s", message), oldState)
	if err := c.storage.Applies().Update(ctx, storedApply); err != nil {
		return fmt.Errorf("update remote gRPC apply failure %s: %w", storedApply.ApplyIdentifier, err)
	}
	*remoteApply = *storedApply
	metrics.AdjustActiveApplies(ctx, -1, storedApply.Database, storedApply.Deployment, storedApply.Environment)
	return nil
}

func (c *GRPCClient) failMissingRemoteApply(ctx context.Context, remoteApply *storage.Apply, message string, cause error, scope applyTaskScope) error {
	if err := c.markRemoteApplyFailed(ctx, remoteApply, nil, message, false, scope); err != nil {
		return fmt.Errorf("mark missing remote apply %s failed: %w", remoteApply.ApplyIdentifier, err)
	}
	if cause != nil {
		return fmt.Errorf("poll remote apply %s for %s: %w", remoteApply.ExternalID, remoteApply.ApplyIdentifier, cause)
	}
	return fmt.Errorf("poll remote apply %s for %s: %s", remoteApply.ExternalID, remoteApply.ApplyIdentifier, message)
}

func (c *GRPCClient) failMissingStoppedRemoteApply(ctx context.Context, remoteApply *storage.Apply, message string, cause error, scope applyTaskScope) error {
	if err := c.markStoppedRemoteApplyFailed(ctx, remoteApply, message, false, scope); err != nil {
		return fmt.Errorf("mark missing stopped remote apply %s failed: %w", remoteApply.ApplyIdentifier, err)
	}
	if cause != nil {
		return fmt.Errorf("check stopped remote apply %s for %s: %w", remoteApply.ExternalID, remoteApply.ApplyIdentifier, cause)
	}
	return fmt.Errorf("check stopped remote apply %s for %s: %s", remoteApply.ExternalID, remoteApply.ApplyIdentifier, message)
}

func (c *GRPCClient) reconcileTerminalRemoteProgress(ctx context.Context, remoteApply *storage.Apply, remoteTasks []*ternv1.TableProgress, now time.Time, scope applyTaskScope) error {
	logger := c.applyLogger(remoteApply)
	// reloadStoredApplyForRemoteTransition may overwrite remoteApply with the
	// stored row when it finds an already-terminal stored apply. Keep the remote
	// Progress result available for the stopped-row exception below.
	remoteApplyFromProgress := *remoteApply
	storedApply, transitionStatus, err := c.reloadStoredApplyForRemoteTransition(ctx, remoteApply, false)

	// An operator claim can start from a stale stored "stopped" row. If the
	// exact remote apply has already advanced to another terminal state, the
	// remote result is the newer truth and should replace the stored stopped row.
	if transitionStatus == storedApplyTransitionAlreadyTerminal && storedStoppedApplyCanAdoptRemoteTerminalState(storedApply, &remoteApplyFromProgress) {
		*remoteApply = remoteApplyFromProgress
		transitionStatus = storedApplyTransitionReady
	}

	if transitionStatus != storedApplyTransitionReady {
		logSkippedRemoteApplyTransition(ctx, logger, "persist remote terminal apply", remoteApply, storedApply, transitionStatus, err)
		if err != nil {
			return err
		}
		if storedApply != nil && state.IsTerminalApplyState(storedApply.State) {
			if scope.suppressesDirectParentApplyWrites() {
				controlReq, err := pendingControlRequest(ctx, c.storage, storedApply, storage.ControlOperationStop)
				if err != nil {
					return fmt.Errorf("check pending stop after terminal remote progress for apply %s: %w", storedApply.ApplyIdentifier, err)
				}
				if controlReq != nil {
					logOperationDriveLeavesParentStop(logger, storedApply, scope)
				}
				return nil
			}
			if err := completePendingStopControlRequest(ctx, c.storage, logger, storedApply); err != nil {
				return err
			}
		}
		return nil
	}

	// Keep the stored apply active until stored task rows are written. If task
	// storage is unavailable, the operator can retry this driver instead of
	// treating a terminal apply as fully reconciled.
	storedTasks, err := c.loadApplyTasks(ctx, storedApply, scope)
	if err != nil {
		return fmt.Errorf("load tasks to sync terminal gRPC progress for %s: %w", storedApply.ApplyIdentifier, err)
	}
	if err := c.syncStoredTasksFromRemoteTasks(ctx, storedApply, storedTasks, remoteTasks, now); err != nil {
		return err
	}
	if err := c.reconcileStoredTasksForTerminalRemoteApply(ctx, storedApply, remoteApply, storedTasks, now); err != nil {
		return err
	}
	if err := c.stampRemoteApplyErrorOnFailedTasks(ctx, storedApply, remoteApply, storedTasks, now); err != nil {
		return err
	}
	return c.persistTerminalStateFromRemote(ctx, storedApply, remoteApply, now, scope)
}

// stampRemoteApplyErrorOnFailedTasks copies a failed remote apply's error
// message onto its failed stored task rows that carry no error of their own.
// The per-table reason normally arrives on the remote TableProgress snapshot
// and is adopted by syncStoredTasksFromRemoteTasks, but it can be absent — a
// data plane on an older proto omits the field, and a failure that never
// reached a specific table (for example an engine preflight rejection) has no
// per-table text to report. Such a task persists as failed with an empty
// ErrorMessage even though the remote apply carries the actionable reason. The
// stored task row is what the operator derives the operation row from, so an
// empty task error would otherwise become an empty operation — and PR-comment
// — failure reason. A task that already carries its own, more specific error
// keeps it.
func (c *GRPCClient) stampRemoteApplyErrorOnFailedTasks(ctx context.Context, storedApply, remoteApply *storage.Apply, storedTasks []*storage.Task, now time.Time) error {
	if !state.IsState(remoteApply.State, state.Apply.Failed) || remoteApply.ErrorMessage == "" {
		return nil
	}
	logger := c.applyLogger(storedApply)
	for _, storedTask := range storedTasks {
		if !state.IsState(storedTask.State, state.Task.Failed) || storedTask.ErrorMessage != "" {
			continue
		}
		storedTask.ErrorMessage = remoteApply.ErrorMessage
		storedTask.UpdatedAt = now
		if err := c.storage.Tasks().Update(ctx, storedTask); err != nil {
			return fmt.Errorf("stamp remote apply error on failed task %s for %s: %w", storedTask.TaskIdentifier, storedApply.ApplyIdentifier, err)
		}
		logger.InfoContext(ctx, "stamped remote apply failure reason on failed task that carried no error",
			append(storedApply.MutableLogAttrs(),
				"task_id", storedTask.TaskIdentifier,
				"table", storedTask.TableName,
				"error_message", remoteApply.ErrorMessage)...)
	}
	return nil
}

func storedStoppedApplyCanAdoptRemoteTerminalState(storedApply, remoteApply *storage.Apply) bool {
	return storedApply != nil &&
		state.IsState(storedApply.State, state.Apply.Stopped) &&
		!state.IsState(remoteApply.State, state.Apply.Stopped)
}

func (c *GRPCClient) persistTerminalStateFromRemote(ctx context.Context, storedApply, remoteApply *storage.Apply, now time.Time, scope applyTaskScope) error {
	// An operation-scoped drive owns only its operation. The terminal task states
	// were already synced by the caller; the operation row is derived from those
	// tasks by the operator, which then moves the parent applies.state via the
	// projection CAS and completes any parent control requests. The driver must
	// not write the parent row or run its parent-level side effects here.
	if scope.suppressesDirectParentApplyWrites() {
		// A task-less operation has no task rows for the operator to derive the
		// operation row from, so persist its terminal state directly here.
		if scope.tasklessOperationScope() {
			if err := c.persistTasklessOperationTerminalState(ctx, scope.applyOperationID, remoteApply.State, remoteApply.ErrorMessage); err != nil {
				return err
			}
		}
		c.applyLogger(storedApply).DebugContext(ctx, "skipping parent terminal write during operation-scoped drive; operation tasks are resolved and parent state is owned by the rollout projection",
			"apply_operation_id", scope.applyOperationID,
			"operation_deployment", scope.operation.Deployment,
			"remote_state", remoteApply.State)
		return nil
	}
	oldState := storedApply.State
	storedApply.State = remoteApply.State
	storedApply.ErrorMessage = remoteApply.ErrorMessage
	storedApply.StartedAt = remoteApply.StartedAt
	storedApply.CompletedAt = &now
	storedApply.UpdatedAt = now
	if err := c.storage.Applies().Update(ctx, storedApply); err != nil {
		return fmt.Errorf("update terminal remote gRPC apply %s: %w", storedApply.ApplyIdentifier, err)
	}
	if err := completePendingStopControlRequest(ctx, c.storage, c.applyLogger(storedApply), storedApply); err != nil {
		return err
	}
	// Stopped is a terminal apply state, but it is not completion of a pending
	// Start request. A start can be queued while the previous driver is still
	// recording the stop; leave that request pending so the operator can claim
	// the stopped row and perform the resume.
	if !state.IsState(storedApply.State, state.Apply.Stopped) {
		if err := completePendingControlRequests(ctx, c.storage, storedApply, storage.ControlOperationStart); err != nil {
			return err
		}
	}
	c.logApplyStateTransition(ctx, storedApply, remoteTerminalApplyLogLevel(storedApply), remoteTerminalApplyLogMessage(storedApply), oldState)
	*remoteApply = *storedApply
	// A stopped apply stays counted until it settles (state.CountsAsActiveApply), so
	// the start that resumes it owes no re-count and its outcome releases it
	// once.
	if !state.IsState(storedApply.State, state.Apply.Stopped) {
		metrics.AdjustActiveApplies(ctx, -1, storedApply.Database, storedApply.Deployment, storedApply.Environment)
	}
	return nil
}

// persistTasklessOperationTerminalState reflects a remote terminal state onto a
// task-less operation row. Because such an operation carries no task rows, the
// operator's task-derived projection can never move it: the drive owns its
// terminal transition, mirroring the local drive. Every terminal state is
// written, not just completion and failure — a stop or cancel that lands on a
// task-less operation has no task rows for the operator's stop handling to move
// either, so leaving one of those unwritten would hold the operation row and its
// parent apply running forever with the target blocked.
func (c *GRPCClient) persistTasklessOperationTerminalState(ctx context.Context, applyOperationID int64, terminalState, errMsg string) error {
	opStore := c.storage.ApplyOperations()
	switch {
	case state.IsState(terminalState, state.Apply.Completed):
		if err := opStore.MarkCompleted(ctx, applyOperationID); err != nil {
			return fmt.Errorf("mark task-less apply_operation %d completed from remote terminal state: %w", applyOperationID, err)
		}
	case state.IsState(terminalState, state.Apply.Failed):
		if err := opStore.MarkFailed(ctx, applyOperationID, errMsg); err != nil {
			return fmt.Errorf("mark task-less apply_operation %d failed from remote terminal state: %w", applyOperationID, err)
		}
	case state.IsState(terminalState, state.Apply.Stopped):
		// Stopped is terminal but resumable, so mirror the state and leave
		// completed_at nil — the same convention the operator's own operation
		// writer uses, so a later start finds a row it can resume.
		if err := opStore.UpdateState(ctx, applyOperationID, terminalState); err != nil {
			return fmt.Errorf("update task-less apply_operation %d to stopped from remote terminal state: %w", applyOperationID, err)
		}
	case state.IsTerminalApplyState(terminalState):
		// cancelled / reverted — non-resumable, so stamp completed_at.
		if err := opStore.MarkTerminal(ctx, applyOperationID, terminalState); err != nil {
			return fmt.Errorf("mark task-less apply_operation %d terminal state %q from remote: %w", applyOperationID, terminalState, err)
		}
	default:
		c.baseLogger().WarnContext(ctx, "task-less apply_operation reached the terminal writer with a non-terminal remote state; operation left claimable",
			"apply_operation_id", applyOperationID, "remote_state", terminalState)
	}
	return nil
}

func remoteTerminalApplyLogLevel(apply *storage.Apply) string {
	if apply != nil && state.IsState(apply.State, state.Apply.Failed) {
		return storage.LogLevelError
	}
	return storage.LogLevelInfo
}

func remoteTerminalApplyLogMessage(apply *storage.Apply) string {
	message := fmt.Sprintf("Remote apply reached terminal state: %s", apply.State)
	if state.IsState(apply.State, state.Apply.Failed) && apply.ErrorMessage != "" {
		return fmt.Sprintf("%s: %s", message, apply.ErrorMessage)
	}
	return message
}

func remoteProgressErrorMessage(applyState, remoteErrorMessage, existingErrorMessage string) string {
	if state.IsState(applyState, state.Apply.Failed, state.Apply.FailedRetryable) {
		if remoteErrorMessage == "" {
			return existingErrorMessage
		}
		return remoteErrorMessage
	}
	return ""
}

// remoteApplyPausedForDataPlaneRetry reports whether a remote progress
// snapshot is a retryable pause rather than a final verdict: the data plane's
// own recovery will claim another attempt, so the control plane must keep
// polling instead of terminalizing — a terminal verdict here would orphan a
// live remote apply that can still cut over. A current data plane says so
// directly with STATE_FAILED_RETRYABLE. A data plane from before that wire
// state reports the pause as STATE_FAILED and reveals the retryable truth only
// on the per-table status strings, so a STATE_FAILED snapshot with a table
// still in failed_retryable is also a pause.
func remoteApplyPausedForDataPlaneRetry(protoState ternv1.State, remoteTasks []*ternv1.TableProgress) bool {
	if protoState == ternv1.State_STATE_FAILED_RETRYABLE {
		return true
	}
	if protoState != ternv1.State_STATE_FAILED {
		return false
	}
	for _, remoteTask := range remoteTasks {
		if remoteTask == nil {
			continue
		}
		if state.IsState(state.NormalizeTaskStatus(remoteTask.Status), state.Task.FailedRetryable) {
			return true
		}
	}
	return false
}

// remoteProgressIsTerminal reports whether a remote progress snapshot settles
// the apply. It refines isTerminalProtoState with the pause check: a snapshot
// that is really a retryable pause is not terminal. A STATE_FAILED snapshot
// with no retryable table (for example a dispatch-level failure that never
// created tasks, or exhausted retries) stays terminal — the guard only holds
// the drive open when the snapshot proves the data plane will retry.
func remoteProgressIsTerminal(protoState ternv1.State, remoteTasks []*ternv1.TableProgress) bool {
	return isTerminalProtoState(protoState) && !remoteApplyPausedForDataPlaneRetry(protoState, remoteTasks)
}

// remoteProgressApplyState maps a remote progress snapshot to the stored apply
// state it represents: a snapshot that is a retryable pause maps to
// failed_retryable, not failed, even when an older data plane reported the
// pause as STATE_FAILED. Like ProtoStateToStorage it returns "" for an
// unmapped state.
func remoteProgressApplyState(protoState ternv1.State, remoteTasks []*ternv1.TableProgress) string {
	mapped := ProtoStateToStorage(protoState)
	if mapped == "" {
		return ""
	}
	if remoteApplyPausedForDataPlaneRetry(protoState, remoteTasks) {
		return state.Apply.FailedRetryable
	}
	return mapped
}

// remoteTaskResumedFromRetryablePause reports whether a remote task status
// shows the data plane actively driving the task again after a retryable
// pause. A stored failed_retryable task normally pins its state so a stale
// engine poll cannot hide an operator-written pause, but the remote Progress
// response reads the data plane's durable rows: an actively driving status
// after a pause means a recovery attempt really re-claimed the task, and the
// mirror must follow it. Pending does not count — the data plane parks
// requeued tasks there before a recovery claims them — and terminal statuses
// flow through taskStateWithNoBackwardProgress, which already admits them.
func remoteTaskResumedFromRetryablePause(remoteTaskState string) bool {
	return !state.IsTerminalTaskState(remoteTaskState) &&
		!state.IsState(remoteTaskState,
			state.Task.FailedRetryable,
			state.Task.Stopped,
			state.Task.Pending)
}

// syncStoredTasksFromRemoteTasks mirrors the per-task table progress fields
// returned by remote Tern. It only copies the remote task snapshot; terminal
// remote applies are persisted only after those copied task states are resolved.
//
// Every stored task row is written on every call, even when no field moved:
// the operator reads tasks.updated_at as the drive's liveness signal
// (ApplyDriveStallAfter) and cancels a drive whose rows stop advancing, so
// the write must stay unconditional — including through parked states such as
// deferred cutovers and revert windows, where nothing changes tick to tick.
func (c *GRPCClient) syncStoredTasksFromRemoteTasks(
	ctx context.Context,
	storedApply *storage.Apply,
	storedTasks []*storage.Task,
	remoteTasks []*ternv1.TableProgress,
	now time.Time,
) error {
	logger := c.applyLogger(storedApply)
	canon, err := StatementCanonicalizerForDatabaseType(storedApply.DatabaseType, logger)
	if err != nil {
		// Without a dialect the two planes' spellings can only meet on equal
		// text; a deployment that renders a statement differently from the
		// reviewed text will then read as omitted below.
		logger.WarnContext(ctx, "remote gRPC progress is matched to stored tasks by statement text only",
			append(storedApply.MutableLogAttrs(), "error", err)...)
	}
	remoteTaskIndex := IndexProtoTableProgress(remoteTasks, canon)
	missingProgressTasks := 0
	for _, storedTask := range storedTasks {
		remoteTask, ok := remoteTaskIndex.ForTask(storedTask)
		if !ok {
			missingProgressTasks++
			continue
		}
		if rendering, ok := remoteStatementRendering(storedTask, remoteTask, canon); ok {
			logger.InfoContext(ctx, "stored gRPC task takes the deployment's rendering of its statement",
				append(storedTask.LogAttrs(), "reviewed_ddl", storedTask.DDL, "deployment_ddl", rendering)...)
			storedTask.DDL = rendering
		}
		oldTaskState := storedTask.State
		c.unrecognizedStatuses.observeTaskStatus(ctx, logger, storedTask, remoteTask.Status)
		remoteTaskState := state.NormalizeTaskStatus(remoteTask.Status)
		switch {
		case state.IsState(remoteTaskState, state.Task.Stopped):
			storedTask.State = remoteTaskState
		case state.IsState(storedTask.State, state.Task.FailedRetryable) &&
			state.RecognizedTaskStatus(remoteTask.Status) &&
			remoteTaskResumedFromRetryablePause(remoteTaskState):
			// The data plane owns recovery of its retryable failures: the
			// stored pause must follow the remote's new attempt instead of
			// pinning "Retrying" on the operator surfaces while the data
			// plane is actively copying. Un-pinning needs positive evidence:
			// an unrecognized remote status normalizes to running as a
			// fail-open default, which is no proof the row left its pause.
			storedTask.State = remoteTaskState
		default:
			storedTask.State = taskStateWithNoBackwardProgress(storedTask.State, remoteTaskState)
		}
		if !state.IsState(storedTask.State, remoteTaskState) {
			logger.DebugContext(ctx, "keeping stored gRPC task state because remote progress reported earlier state",
				"external_id", storedApply.ExternalID,
				"task_id", storedTask.TaskIdentifier,
				"table", storedTask.TableName,
				"stored_task_state", oldTaskState,
				"remote_task_state", remoteTaskState)
		}
		if remoteTaskOmittedRowTotals(storedTask, remoteTask) {
			logger.DebugContext(ctx, "keeping stored gRPC task row-copy progress because remote progress omitted row totals",
				"external_id", storedApply.ExternalID,
				"task_id", storedTask.TaskIdentifier,
				"namespace", storedTask.Namespace,
				"table", storedTask.TableName,
				"stored_rows_copied", storedTask.RowsCopied,
				"stored_rows_total", storedTask.RowsTotal,
				"stored_progress_percent", storedTask.ProgressPercent,
				"remote_rows_copied", remoteTask.RowsCopied,
				"remote_progress_percent", remoteTask.PercentComplete)
		} else {
			storedTask.RowsCopied = remoteTask.RowsCopied
			storedTask.RowsTotal = remoteTask.RowsTotal
			storedTask.ProgressPercent = int(remoteTask.PercentComplete)
			storedTask.ETASeconds = int(remoteTask.EtaSeconds)
			storedTask.ChecksumRowsChecked = remoteTask.ChecksumRowsChecked
			storedTask.ChecksumRowsTotal = remoteTask.ChecksumRowsTotal
		}
		// Throttle state is a point-in-time signal, not cumulative progress:
		// it is mirrored on every tick — including ticks whose row totals are
		// kept — so a lifted throttle clears promptly instead of lingering on
		// the PR comment. The reason travels only with an active throttle and
		// is bounded here because the remote data plane's reason is untrusted
		// input for the operator surfaces that render it.
		storedTask.Throttled = remoteTask.Throttled
		storedTask.ThrottleReason = ""
		if remoteTask.Throttled {
			storedTask.ThrottleReason = engine.SanitizeThrottleReason(remoteTask.ThrottleReason)
		}
		// Adopt the remote task's own failure reason (for example an engine
		// preflight rejection) so the operation row derived from the stored task
		// carries a per-table error. An empty remote error never clears a stored
		// one: a data plane running an older proto omits the field entirely, and
		// the stored message may have been stamped from the apply-level error.
		if remoteTask.ErrorMessage != "" {
			storedTask.ErrorMessage = remoteTask.ErrorMessage
		}
		// A release removes a constraint once, before the remote apply settles,
		// so the mark only ever turns on. A data plane running an older proto
		// omits the field, which must not clear a mark already mirrored.
		if remoteTask.ConstraintsRemoved {
			storedTask.ConstraintsRemoved = true
		}
		// The data plane records a task's copies once they land and never
		// removes one, so its list is the whole record. An empty list keeps
		// the mirrored copies: a data plane running an older proto omits the
		// field, and a copy already mirrored must never be forgotten.
		if remoteCopies := ternconv.MovedCopiesFromProto(remoteTask.MovedCopies); len(remoteCopies) > 0 {
			storedTask.MovedCopies = remoteCopies
		}
		if state.IsState(storedTask.State, state.Task.Completed) && storedTask.ProgressPercent != 100 {
			storedTask.ProgressPercent = 100
		}
		if state.IsTerminalTaskState(storedTask.State) && storedTask.CompletedAt == nil {
			storedTask.CompletedAt = &now
		}
		storedTask.UpdatedAt = now
		if err := c.storage.Tasks().Update(ctx, storedTask); err != nil {
			return fmt.Errorf("sync task %s from gRPC progress for %s: %w", storedTask.TaskIdentifier, storedApply.ApplyIdentifier, err)
		}
		if oldTaskState != storedTask.State {
			c.logTaskStateTransition(ctx, storedApply.ID, storedTask, remoteTaskStateChangeMessage(storedTask), oldTaskState)
		}

		// Mirror the per-shard progress the data plane reported into control-plane
		// storage so the PR comment / CLI can render the per-shard breakdown and the
		// control plane can see shard drift. The control plane is a reader: it never
		// polls the engine, so the only per-shard source is the remote Progress
		// response, which the in-process drive's write-through never reaches.
		c.syncShardProgressFromRemote(ctx, storedApply, storedTask, remoteTask.Shards, now)
	}
	if missingProgressTasks > 0 {
		logger.WarnContext(ctx, "remote gRPC progress omitted stored tasks",
			append(storedApply.MutableLogAttrs(), "missing_count", missingProgressTasks)...)
	}
	return nil
}

// remoteStatementRendering returns the deployment's own spelling of a stored
// task's statement when it differs from the stored text, so the stored row —
// and every operator surface rendered from it — shows the statement as that
// deployment runs it rather than as the primary deployment rendered it. The
// spelling is adopted only once the canonical comparison proves it the same
// change (RV-1): a remote entry that omits its DDL, or that reports a table's
// statements as one combined text, leaves the stored statement as reviewed.
//
// The stored statement is not display-only. tasksToProtoTableChanges builds
// the ApplyRequest from the same column, so a task that pauses in a retryable
// failure after adopting is re-dispatched carrying the adopted spelling. That
// stays within RV-1 because the spelling goes back to the deployment it came
// from — dispatchRemoteApply targets the apply's own database and
// environment — it is proven the same change as the reviewed text, and the
// data plane derives its drift keys from the statement it receives. Adopting
// from any other source, or re-dispatching to any other target, would need
// this gate to be re-argued.
func remoteStatementRendering(storedTask *storage.Task, remoteTask *ternv1.TableProgress, canon StatementCanonicalizer) (string, bool) {
	rendering := strings.TrimSpace(remoteTask.Ddl)
	if canon == nil || rendering == "" || rendering == strings.TrimSpace(storedTask.DDL) {
		return "", false
	}
	if canon(rendering) != canon(storedTask.DDL) {
		return "", false
	}
	return rendering, true
}

func remoteTaskOmittedRowTotals(storedTask *storage.Task, remoteTask *ternv1.TableProgress) bool {
	if storedTask == nil || remoteTask == nil {
		return false
	}
	return storedTask.RowsTotal > 0 && remoteTask.RowsTotal <= 0
}

// syncShardProgressFromRemote mirrors the per-shard progress carried in a remote
// Tern Progress response into control-plane storage as per-(table, shard) task
// rows (`shard != ""`), so the PR comment / CLI render the per-shard breakdown and
// the control plane can see shard drift. It runs only inside the operator's
// lease-held reconcile (the gRPC read path renders from storage and never reaches
// here), so a missing lease or apply_operation is unexpected and warned rather
// than silently dropping per-shard progress. A failed shard write is logged rather
// than failing the table-level sync — the next reconcile re-applies it.
func (c *GRPCClient) syncShardProgressFromRemote(ctx context.Context, storedApply *storage.Apply, storedTask *storage.Task, shards []*ternv1.ShardProgress, now time.Time) {
	if len(shards) == 0 {
		return
	}
	logger := c.applyLogger(storedApply)
	_, hasOpLease := storage.OperationLeaseFromContext(ctx)
	_, hasApplyLease := storage.ApplyLeaseFromContext(ctx)
	if !hasOpLease && !hasApplyLease {
		// This path is reached only from the lease-held drive, so no lease means
		// per-shard progress will silently not persist — surface it for triage.
		logger.WarnContext(ctx, "skipping remote per-shard progress encode: no lease on reconcile context",
			append(storedApply.MutableLogAttrs(), "table", storedTask.TableName)...)
		return
	}
	// Per-shard rows hang off the table's apply_operation; a sharded task without
	// one is unexpected and leaves the per-shard view empty.
	if storedTask.ApplyOperationID == nil {
		logger.WarnContext(ctx, "skipping remote per-shard progress encode: stored task has no apply_operation_id",
			append(storedApply.MutableLogAttrs(), "table", storedTask.TableName)...)
		return
	}
	// A shard-scoped drive task (per-shard work operation) is itself the
	// per-shard row for its shard. Fanning a table-level shard breakdown out
	// under its operation would overwrite the drive task's own row and attach
	// rows for shards the operation does not own. Only table-level tasks
	// (shard == "") mirror a per-shard breakdown.
	if storedTask.Shard != "" {
		logger.WarnContext(ctx, "skipping remote per-shard progress encode: stored task is scoped to a single shard and owns no breakdown",
			append(storedApply.MutableLogAttrs(), "table", storedTask.TableName, "task_shard", storedTask.Shard)...)
		return
	}
	for _, sh := range shards {
		// An empty shard would collide with the unsharded single-shard sentinel,
		// so the entry cannot be stored as a per-shard row.
		if sh.Shard == "" {
			logger.WarnContext(ctx, "skipping remote per-shard progress entry with an empty shard name",
				append(storedApply.MutableLogAttrs(), "table", storedTask.TableName)...)
			continue
		}
		c.unrecognizedStatuses.observeShardStatus(ctx, logger, storedTask, sh.Shard, sh.Status)
		shardState := state.NormalizeShardStatus(sh.Status)
		// The proto carries row totals, not a percent; derive it the way the read
		// model does and clamp (row counts can momentarily exceed the total).
		pct := 0
		if sh.RowsTotal > 0 {
			pct = min(int(sh.RowsCopied*100/sh.RowsTotal), 100)
		}
		if state.IsState(shardState, state.Task.Completed) {
			pct = 100
		}
		shardTask := storedTask.ShardTask(sh.Shard, now)
		shardTask.State, shardTask.ProgressPercent = shardState, pct
		shardTask.RowsCopied, shardTask.RowsTotal = sh.RowsCopied, sh.RowsTotal
		shardTask.ETASeconds, shardTask.CutoverAttempts = int(sh.EtaSeconds), int(sh.CutoverAttempts)
		if err := c.storage.Tasks().UpsertShardProgress(ctx, shardTask); err != nil {
			if errors.Is(err, storage.ErrApplyLeaseLost) {
				// A peer claimed the work; this driver is displaced. Stop — every
				// further shard would fail the same way. The lost lease may be the
				// operation lease (fan-out drive) or the apply lease (single-operation
				// drive), since UpsertShardProgress accepts either.
				logger.DebugContext(ctx, "stopping remote per-shard progress encode: drive lease lost",
					append(storedApply.MutableLogAttrs(), "table", storedTask.TableName, "shard", sh.Shard)...)
				return
			}
			if ctx.Err() != nil {
				// The reconcile context ended (shutdown, lease release, or its
				// deadline), so every further shard would fail the same way.
				// Stop; the next reconcile re-applies the breakdown.
				logShardProgressEncodeStopped(ctx, logger, storedApply, storedTask, sh.Shard, err)
				return
			}
			logger.ErrorContext(ctx, "failed to encode remote per-shard progress into control-plane storage",
				append(storedApply.MutableLogAttrs(),
					"apply_operation_id", *storedTask.ApplyOperationID,
					"namespace", storedTask.Namespace, "table", storedTask.TableName, "shard", sh.Shard,
					"error", err)...)
		}
	}
}

// logShardProgressEncodeStopped logs why a per-shard progress encode stopped
// because its reconcile context ended. Cancellation is how a drive stops on
// shutdown or lease release, so it is routine; a deadline means the reconcile
// ran out of time and is worth a warning.
func logShardProgressEncodeStopped(ctx context.Context, logger *slog.Logger, storedApply *storage.Apply, storedTask *storage.Task, shard string, err error) {
	attrs := append(storedApply.MutableLogAttrs(),
		"apply_operation_id", *storedTask.ApplyOperationID,
		"namespace", storedTask.Namespace, "table", storedTask.TableName, "shard", shard,
		"cause", context.Cause(ctx), "error", err)
	if errors.Is(ctx.Err(), context.Canceled) {
		logger.InfoContext(ctx, "stopping remote per-shard progress encode: reconcile context was cancelled", attrs...)
		return
	}
	logger.WarnContext(ctx, "stopping remote per-shard progress encode: reconcile context deadline passed", attrs...)
}

// reconcileStoredTasksForTerminalRemoteApply force-resolves any stored task the
// remote progress left unresolved once the remote apply itself is terminal. A
// terminal remote apply is authoritative: the remote will send no further task
// progress, so a lagging task is driven to the apply's terminal state and
// persisted rather than blocking finalization (which would otherwise re-poll the
// already-terminal remote forever). A storage failure is still returned so the
// operator retries that genuinely-transient case.
func (c *GRPCClient) reconcileStoredTasksForTerminalRemoteApply(ctx context.Context, storedApply, remoteApply *storage.Apply, storedTasks []*storage.Task, now time.Time) error {
	logger := c.applyLogger(storedApply)
	terminalTaskState, ok := terminalTaskStateForApply(remoteApply.State)
	if !ok {
		return fmt.Errorf("reconcile stored tasks for %s: remote apply state %q is not terminal", storedApply.ApplyIdentifier, remoteApply.State)
	}
	for _, storedTask := range storedTasks {
		if storedTaskResolvedForTerminalRemoteApply(remoteApply.State, storedTask.State) {
			continue
		}
		oldTaskState := storedTask.State
		resolvedState := terminalTaskState
		if taskCancelledByRemoteApplyFailure(terminalTaskState, oldTaskState) {
			resolvedState = state.Task.Cancelled
		}
		storedTask.State = resolvedState
		if state.IsState(resolvedState, state.Task.Completed) {
			storedTask.ProgressPercent = 100
		}
		if state.IsTerminalTaskState(resolvedState) && storedTask.CompletedAt == nil {
			storedTask.CompletedAt = &now
		}
		storedTask.UpdatedAt = now
		if err := c.storage.Tasks().Update(ctx, storedTask); err != nil {
			return fmt.Errorf("reconcile lagging task %s to %s for terminal remote gRPC apply %s: %w", storedTask.TaskIdentifier, resolvedState, storedApply.ApplyIdentifier, err)
		}
		logger.WarnContext(ctx, "reconciled lagging stored task to terminal remote gRPC apply state",
			"external_id", storedApply.ExternalID,
			"remote_apply_state", remoteApply.State,
			"task_id", storedTask.TaskIdentifier,
			"table", storedTask.TableName,
			"old_task_state", oldTaskState,
			"new_task_state", resolvedState)
		c.logTaskStateTransition(ctx, storedApply.ID, storedTask, fmt.Sprintf("Task %s reconciled to %s for terminal remote apply state %s", storedTask.TableName, resolvedState, remoteApply.State), oldTaskState)
	}
	return nil
}

// taskCancelledByRemoteApplyFailure reports whether a stored task lagging
// behind a failed remote apply resolves to cancelled instead of failed. A
// pending task never started: the remote failure happened before this table's
// work began, so it is cancelled — mirroring how a sequential drive resolves
// the tables queued behind a failed one — rather than failed, which would
// misattribute the failure to a table that did no work. A task that had
// started keeps the failed resolution: it was in flight when the apply died.
func taskCancelledByRemoteApplyFailure(terminalTaskState, storedTaskState string) bool {
	return state.IsState(terminalTaskState, state.Task.Failed) &&
		state.IsState(storedTaskState, state.Task.Pending)
}

// terminalTaskStateForApply maps a terminal apply state to the task state a
// lagging stored task must adopt when its terminal apply is authoritative.
func terminalTaskStateForApply(applyState string) (string, bool) {
	switch {
	case state.IsState(applyState, state.Apply.Completed):
		return state.Task.Completed, true
	case state.IsState(applyState, state.Apply.Stopped):
		return state.Task.Stopped, true
	case state.IsState(applyState, state.Apply.Failed):
		return state.Task.Failed, true
	case state.IsState(applyState, state.Apply.Cancelled):
		return state.Task.Cancelled, true
	case state.IsState(applyState, state.Apply.Reverted):
		return state.Task.Reverted, true
	default:
		return "", false
	}
}

func storedTaskResolvedForTerminalRemoteApply(remoteApplyState, storedTaskState string) bool {
	if state.IsTerminalTaskState(storedTaskState) {
		return true
	}
	return state.IsState(remoteApplyState, state.Apply.Stopped) &&
		state.IsState(storedTaskState, state.Task.Stopped)
}

// applyStateFromRemoteProgress is the apply-level counterpart to
// taskStateWithNoBackwardProgress in LocalClient. Local mode translates engine
// progress into task state first, then derives apply state from stored tasks.
// gRPC mode receives an apply state directly from the remote data plane, so the
// control plane needs the same no-backward policy at the apply row boundary.
//
// remoteTasks is the same report's per-table progress. It backs the one case
// where the no-backward rank yields to the remote: a stored cutting_over that
// the report contradicts with a table still in an earlier active phase (see
// storedCutoverContradictedByEarlierActiveWork).
func applyStateFromRemoteProgress(storedApplyState, remoteApplyState string, remoteTasks []*ternv1.TableProgress, allowStoppedStoredApply bool) string {
	if remoteApplyState == "" {
		return storedApplyState
	}
	if state.IsTerminalApplyState(remoteApplyState) {
		return remoteApplyState
	}
	// Only a drive polls, and a drive holds the lease its claim took by moving
	// the row from failed_retryable to running. The claim hands the driver the
	// apply as it was before, so a failed_retryable here is that pre-claim
	// copy, not the row. Read it as the running state the claim wrote: writing
	// it back would show the apply as retrying while the data plane runs it,
	// and would put an immediately claimable state on a leased row.
	if state.IsState(storedApplyState, state.Apply.FailedRetryable) {
		storedApplyState = state.Apply.Running
	}
	// A remote retryable pause parks the apply between data-plane recovery
	// attempts. The stored apply must not adopt it while a live drive holds
	// the row: failed_retryable is immediately claimable (no stale-lease
	// requirement), so persisting it mid-drive would invite a second driver
	// onto the same apply. The task rows carry the pause for operator
	// surfaces; the drive keeps polling until the data plane settles. A
	// pre-claim pending copy reads as the running state the claim wrote.
	if state.IsState(remoteApplyState, state.Apply.FailedRetryable) {
		if state.IsState(storedApplyState, state.Apply.Pending) {
			return state.Apply.Running
		}
		return storedApplyState
	}
	if allowStoppedStoredApply && state.IsState(storedApplyState, state.Apply.Stopped) {
		return remoteApplyState
	}
	if state.IsTerminalApplyState(storedApplyState) {
		return storedApplyState
	}
	if storedCutoverContradictedByEarlierActiveWork(storedApplyState, remoteTasks) {
		return remoteApplyState
	}
	if applyProgressRank(remoteApplyState) < applyProgressRank(storedApplyState) {
		return storedApplyState
	}
	return remoteApplyState
}

// storedCutoverContradictedByEarlierActiveWork reports whether the stored
// apply state says cutting_over while the remote report still shows a table
// in an earlier active phase — queued, copying, or verifying. A cutover
// surfaces at the apply level only when it is the least advanced work left,
// so this pairing never describes a live drive: the stored value is a sample
// of one table's cutover that the drive has since moved past, and the report
// carrying the earlier-phase table is the corrected state — it wins over the
// no-backward rank instead of being discarded as a regression. A parked
// WAITING_FOR_CUTOVER table is not a contradiction: a cutover legitimately
// proceeds while a sibling waits at the barrier for its own command.
func storedCutoverContradictedByEarlierActiveWork(storedApplyState string, remoteTasks []*ternv1.TableProgress) bool {
	if !state.IsState(storedApplyState, state.Apply.CuttingOver) {
		return false
	}
	for _, remoteTask := range remoteTasks {
		if remoteTask == nil {
			continue
		}
		if state.IsState(state.NormalizeTaskStatus(remoteTask.Status),
			state.Task.Pending, state.Task.Running,
			state.Task.CatchingUp, state.Task.Checksumming, state.Task.PostChecksum) {
			return true
		}
	}
	return false
}

func applyProgressRank(applyState string) int {
	switch applyState {
	case state.Apply.Pending:
		return 0
	case state.Apply.PreparingBranch:
		return 1
	case state.Apply.ApplyingBranchChanges:
		return 2
	case state.Apply.ValidatingBranch:
		return 3
	case state.Apply.CreatingDeployRequest:
		return 4
	case state.Apply.ValidatingDeployRequest:
		return 5
	case state.Apply.WaitingForDeploy:
		return 6
	case state.Apply.Running:
		return 7
	case state.Apply.CatchingUp:
		return 8
	case state.Apply.Checksumming:
		return 9
	case state.Apply.PostChecksum:
		return 10
	case state.Apply.WaitingForCutover:
		return 11
	case state.Apply.CuttingOver:
		return 12
	case state.Apply.RevertWindow:
		return 13
	case state.Apply.SkippingRevert:
		return 14
	case state.Apply.Reverting:
		return 15
	default:
		return 0
	}
}

// pollForCompletion polls the remote Tern for progress and updates SchemaBot's storage.
// Also maintains heartbeat to keep the lease on the apply.
//
// The heartbeat runs in its own goroutine, apart from the poll. A poll step
// blocked on a storage read that never returns must not hold up the heartbeat,
// or the presumed-lost check behind it, so a heartbeat that decides the drive
// must end cancels the poll and its error is returned in place of whatever the
// cancelled poll step reports.
//
// releaseAtCutoverBarrier mirrors the LocalClient copy drive: when set, an
// operation-scoped barrier copy drive exits the moment the remote reaches
// waiting_for_cutover so the operator persists the parked operation row and
// frees it for the deployment-ordered cutover claim, instead of holding the
// lease and polling the parked remote indefinitely. It is false for the cutover
// drive (which must drive the swap past the barrier to terminal) and for
// single-operation / whole-apply drives (which keep waiting for a manual
// cutover unchanged).
func (c *GRPCClient) pollForCompletion(ctx context.Context, apply *storage.Apply, allowStoppedAfterStart bool, scope applyTaskScope, releaseAtCutoverBarrier bool) error {
	pollCtx, stopPoll := context.WithCancel(ctx)
	defer stopPoll()
	waitHeartbeat := c.startDriveHeartbeat(pollCtx, apply, scope, stopPoll)
	pollErr := c.pollRemoteUntilDone(pollCtx, apply, allowStoppedAfterStart, scope, releaseAtCutoverBarrier)
	stopPoll()
	if stopErr := waitHeartbeat(); stopErr != nil {
		return stopErr
	}
	return pollErr
}

// startDriveHeartbeat refreshes the drive's lease every
// grpcDriveHeartbeatInterval until ctx ends. A multi-operation drive
// heartbeats its own operation row; every other drive heartbeats the parent
// applies row. Each write runs under its own deadline, so one that hangs
// counts toward the staleness window instead of stalling the loop. When
// driveEndingHeartbeatFailure decides the drive must end, the heartbeat calls
// stopPoll and exits. The returned wait blocks until the heartbeat has exited
// and returns the error that ended the drive, or nil when it stopped because
// ctx ended.
func (c *GRPCClient) startDriveHeartbeat(ctx context.Context, apply *storage.Apply, scope applyTaskScope, stopPoll context.CancelFunc) (wait func() error) {
	logger := c.applyLogger(apply)
	// The poll goes on mutating its apply while the heartbeat runs, so the
	// heartbeat reads its own copy.
	applySnapshot := *apply
	var stopErr error
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		ticker := time.NewTicker(grpcDriveHeartbeatInterval)
		defer ticker.Stop()
		lastSuccess := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				attemptStart := time.Now()
				err := storage.HeartbeatLeaseAttempt(ctx, attemptStart, lastSuccess, func(attemptCtx context.Context) error {
					return c.heartbeatScopedDrive(attemptCtx, &applySnapshot, scope)
				})
				if err == nil {
					lastSuccess = attemptStart
					continue
				}
				if ctx.Err() != nil {
					// The drive is shutting down; the failed write is
					// cancellation fallout, not lease trouble.
					return
				}
				if driveErr := driveEndingHeartbeatFailure(logger, &applySnapshot, err, lastSuccess); driveErr != nil {
					stopErr = driveErr
					stopPoll()
					return
				}
			}
		}
	}()
	return func() error {
		<-exited
		return stopErr
	}
}

// pollRemoteUntilDone is pollForCompletion's poll loop; its heartbeat runs
// beside it in startDriveHeartbeat.
func (c *GRPCClient) pollRemoteUntilDone(ctx context.Context, apply *storage.Apply, allowStoppedAfterStart bool, scope applyTaskScope, releaseAtCutoverBarrier bool) error {
	logger := c.applyLogger(apply)
	ticker := time.NewTicker(grpcProgressPollInterval)
	defer ticker.Stop()

	consecutiveProgressErrors := 0
	loggedStoppedAfterStart := false
	loggedRetryablePause := false
	loggedWholeApplyProgress := false
	var stoppedAfterStartDeadline time.Time
	var lastDisplayBlob string
	var resumeWindow remoteResumeWindowMirror
	var siblingHaltSentAt time.Time
	parked := newParkedPoll()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if !parked.runFullPoll(ctx, c.storage, apply, time.Now(), logger) {
				continue
			}
			if standDown, err := c.processPendingControlRequestsAtPoll(ctx, apply, scope, &parked); err != nil {
				return err
			} else if standDown {
				return nil
			}
			if err := c.cancelRemoteForFailedSibling(ctx, apply, scope, &siblingHaltSentAt); err != nil {
				logger.WarnContext(ctx, "halting this operation behind a failed sibling failed; current apply owner will exit for operator retry",
					append(apply.MutableLogAttrs(), "apply_operation_id", scope.applyOperationID, "error", err)...)
				return err
			}

			// Poll progress from remote Tern
			remoteID := scope.remoteApplyID(apply)
			resp, err := c.pollRemoteProgress(ctx, apply, scope, remoteID)
			if err != nil {
				if status.Code(err) == codes.NotFound {
					message := fmt.Sprintf("remote apply %s was not found by data plane", remoteID)
					return c.failMissingRemoteApply(ctx, apply, message, err, scope)
				}
				if isTerminalRemoteProgressError(err) {
					message := fmt.Sprintf("remote progress failed for remote apply %s: %v", remoteID, err)
					if markErr := c.markRemoteApplyFailed(ctx, apply, nil, message, false, scope); markErr != nil {
						return fmt.Errorf("mark remote apply %s failed after terminal progress error: %w", apply.ApplyIdentifier, markErr)
					}
					return fmt.Errorf("poll remote apply %s for %s: %w", apply.ExternalID, apply.ApplyIdentifier, err)
				}
				consecutiveProgressErrors++
				logger.WarnContext(ctx, "remote gRPC progress poll failed",
					append(apply.MutableLogAttrs(),
						"consecutive_errors", consecutiveProgressErrors,
						"max_consecutive_errors", maxGRPCProgressPollErrorStreak,
						"error", err)...)
				if consecutiveProgressErrors >= maxGRPCProgressPollErrorStreak {
					message := fmt.Sprintf("remote progress polling failed after %d consecutive errors for remote apply %s: %v",
						consecutiveProgressErrors, apply.ExternalID, err)
					if markErr := c.markRemoteApplyFailed(ctx, apply, nil, message, true, scope); markErr != nil {
						return fmt.Errorf("mark remote apply %s retryable after progress polling errors: %w", apply.ApplyIdentifier, markErr)
					}
					return fmt.Errorf("poll remote apply %s for %s: %w", apply.ExternalID, apply.ApplyIdentifier, err)
				}
				continue
			}
			consecutiveProgressErrors = 0
			if !loggedWholeApplyProgress && scope.progressReadFromWholeApply(resp) {
				c.logProgressReadFromWholeApply(ctx, apply, scope, remoteID)
				loggedWholeApplyProgress = true
			}
			if resp.State == ternv1.State_STATE_NO_ACTIVE_CHANGE {
				message := fmt.Sprintf("remote apply %s returned no active schema change for exact apply_id", apply.ExternalID)
				return c.failMissingRemoteApply(ctx, apply, message, nil, scope)
			}
			if remoteOperationNeverStarts(resp) {
				// The answer can carry control requests the data plane settled on
				// this poll, and this drive may be the last to read them.
				c.mirrorRemoteControlRejections(ctx, apply, remoteID, resp.SettledControlRequests)
				message := remoteOperationNeverStartsMessage(remoteID, resp.GetApplyState())
				logger.WarnContext(ctx, "remote operation will never start because its remote apply settled before reaching it; settling the operation's tasks the way the remote apply settled and ending the drive",
					append(apply.MutableLogAttrs(),
						"apply_operation_id", scope.applyOperationID,
						"remote_apply_id", remoteID,
						"remote_apply_operation_id", resp.GetApplyOperationId(),
						"remote_apply_state", resp.GetApplyState().String())...)
				if err := c.settleNeverStartedOperation(ctx, apply, scope, resp.GetApplyState(), message); err != nil {
					return fmt.Errorf("settle tasks of operation %d its remote apply %s settled before: %w", scope.applyOperationID, remoteID, err)
				}
				return fmt.Errorf("poll remote apply %s for operation %d: %w", remoteID, scope.applyOperationID, ErrRemoteOperationNeverStarts)
			}

			// Mirror the data-plane display metadata (deploy-request URL, VSchema
			// status) onto the control-plane operation so the PR comment's
			// stored-state projection can render it. The engine that produces this
			// metadata runs in the data plane, so the control plane never sees it
			// otherwise.
			lastDisplayBlob = c.mirrorRemoteDisplayMetadata(ctx, apply, scope, resp.Metadata, lastDisplayBlob)
			c.mirrorPolledResumeWindow(ctx, apply, scope, resp, &resumeWindow)

			// Update apply state from the remote response. An exact apply-id poll
			// must return a concrete state; unknown states are unsafe to reconcile.
			now := time.Now()
			oldApplyState := apply.State
			newState := remoteProgressApplyState(resp.State, resp.Tables)
			if newState == "" {
				message := fmt.Sprintf("Remote progress returned unmapped apply state %s. Operator will retry without changing stored state", remoteApplyStateDescription(resp.State))
				logger.WarnContext(ctx, "remote gRPC progress returned unmapped apply state; operator will retry without changing stored state",
					append(apply.MutableLogAttrs(),
						"remote_state", resp.State.String(),
						"remote_state_number", int32(resp.State))...)
				c.logApplyWarning(ctx, apply, message)
				return fmt.Errorf("poll remote gRPC apply %s: unmapped remote state %s", apply.ApplyIdentifier, remoteApplyStateDescription(resp.State))
			}
			if apply.StartedAt == nil && newState != state.Apply.Pending {
				apply.StartedAt = &now
			}
			remoteApplyState := newState
			if state.IsState(remoteApplyState, state.Apply.FailedRetryable) {
				if !loggedRetryablePause {
					logger.InfoContext(ctx, "remote gRPC apply paused for data-plane retry; drive keeps polling and will not terminalize",
						append(apply.MutableLogAttrs(), "remote_error", resp.ErrorMessage)...)
					loggedRetryablePause = true
				}
			} else {
				loggedRetryablePause = false
			}
			if allowStoppedAfterStart && state.IsState(remoteApplyState, state.Apply.Stopped) {
				if terminalTaskState, ok := terminalApplyStateFromRemoteTaskProgress(resp.Tables); ok {
					remoteApplyState = terminalTaskState
				}
			}
			if allowStoppedAfterStart && state.IsState(remoteApplyState, state.Apply.Stopped) {
				if stoppedAfterStartDeadline.IsZero() {
					stoppedAfterStartDeadline = now.Add(grpcStoppedAfterStartGracePeriod)
				}
				if !loggedStoppedAfterStart {
					logger.InfoContext(ctx, "remote gRPC apply still stopped after start accepted; operator will keep polling",
						append(apply.MutableLogAttrs(), "deadline", stoppedAfterStartDeadline)...)
					loggedStoppedAfterStart = true
				}
				if !now.Before(stoppedAfterStartDeadline) {
					message := fmt.Sprintf("remote apply %s remained stopped after start grace period %s", apply.ExternalID, grpcStoppedAfterStartGracePeriod)
					logger.WarnContext(ctx, "remote gRPC apply remained stopped after start grace period; storing stopped state",
						append(apply.MutableLogAttrs(), "grace_period", grpcStoppedAfterStartGracePeriod)...)
					c.logApplyWarning(ctx, apply, message)
					apply.State = state.Apply.Stopped
					apply.ErrorMessage = message
					if err := c.reconcileTerminalRemoteProgress(ctx, apply, resp.Tables, now, scope); err != nil {
						return fmt.Errorf("persist stopped gRPC apply %s after start grace period: %w", apply.ApplyIdentifier, err)
					}
					if err := failPendingControlRequests(ctx, c.storage, apply, storage.ControlOperationStart, message, remoteID); err != nil {
						return err
					}
					return fmt.Errorf("start accepted for gRPC apply %s but %s", apply.ApplyIdentifier, message)
				}
				continue
			}
			newState = applyStateFromRemoteProgress(apply.State, remoteApplyState, resp.Tables, allowStoppedAfterStart)
			if !state.IsState(newState, remoteApplyState) {
				logger.DebugContext(ctx, "keeping stored gRPC apply state because remote progress reported earlier state",
					append(apply.MutableLogAttrs(), "remote_state", remoteApplyState)...)
			}
			apply.State = newState
			apply.ErrorMessage = remoteProgressErrorMessage(apply.State, resp.ErrorMessage, apply.ErrorMessage)
			apply.UpdatedAt = now
			c.mirrorRemoteControlRejections(ctx, apply, remoteID, resp.SettledControlRequests)

			if remoteProgressIsTerminal(resp.State, resp.Tables) {
				c.recordRevertSkipBeforeSettling(ctx, logger, apply, oldApplyState)
				return c.reconcileTerminalRemoteProgress(ctx, apply, resp.Tables, now, scope)
			}
			storedTasks, err := c.loadApplyTasks(ctx, apply, scope)
			if err != nil {
				return fmt.Errorf("load tasks to sync gRPC progress for %s: %w", apply.ApplyIdentifier, err)
			}
			if err := c.syncStoredTasksFromRemoteTasks(ctx, apply, storedTasks, resp.Tables, now); err != nil {
				return err
			}
			persisted, err := c.persistParentApply(ctx, apply, scope, "sync nonterminal gRPC progress")
			if err != nil {
				return fmt.Errorf("sync apply %s from gRPC progress: %w", apply.ApplyIdentifier, err)
			}
			if persisted && oldApplyState != apply.State {
				c.logApplyStateTransition(ctx, apply, storage.LogLevelInfo, "Remote apply changed state", oldApplyState)
			}

			// Park-and-release at the cutover barrier, mirroring the LocalClient
			// copy drive. The tasks were just synced to waiting_for_cutover above,
			// so exit the drive here and release the lease: the operator persists
			// the operation row at waiting_for_cutover and frees it for the
			// deployment-ordered cutover claim to pick up.
			if releaseAtCutoverBarrier && state.IsState(apply.State, state.Apply.WaitingForCutover) {
				logger.InfoContext(ctx, "operation parked at cutover barrier; exiting remote copy drive",
					apply.MutableLogAttrs()...)
				return nil
			}
			// A manual deferred cutover keeps polling the held remote, but nothing
			// changes there until an operator acts, so the drive slows its poll.
			if apply.GetOptions().DeferCutover && state.IsState(apply.State, state.Apply.WaitingForCutover) {
				parked.hold()
			}
		}
	}
}

// logUnrecordedRemoteRevertSkip logs a poll that could not record an accepted
// skip-revert. A failure stays at Warn while the acceptance is recent and
// becomes an Error once it has outlived autoSkipRevertEscalationAfter, as the
// local drive's retry does. acceptedAt is nil when the poll could not tell
// whether the skip was accepted.
func logUnrecordedRemoteRevertSkip(ctx context.Context, logger *slog.Logger, apply *storage.Apply, acceptedAt *time.Time, err error) {
	if acceptedAt == nil {
		logger.WarnContext(ctx, "checking for an accepted skip-revert failed; the drive checks again at the next poll",
			append(apply.MutableLogAttrs(), "error", err)...)
		return
	}
	unrecordedFor := time.Since(*acceptedAt)
	if unrecordedFor < autoSkipRevertEscalationAfter {
		logger.WarnContext(ctx, "recording the accepted skip-revert on the apply failed; the drive retries at the next poll",
			append(apply.MutableLogAttrs(), "unrecorded_for", unrecordedFor, "error", err)...)
		return
	}
	logger.ErrorContext(ctx, "recording the accepted skip-revert on the apply has been failing beyond the escalation window; the apply does not show the revert as skipped, and the drive keeps retrying",
		append(apply.MutableLogAttrs(), "unrecorded_for", unrecordedFor, "error", err)...)
}

// recordRevertSkipBeforeSettling makes the drive's last attempt to record an
// accepted skip-revert before it stores the terminal state progress reported.
// The skip can be accepted on the same poll that reports the apply terminal,
// and no poll runs after it, so the per-poll repair would never see it. The
// attempt reads the apply as it was before this poll, in its revert phase. A
// write that still fails is logged as an error: the apply settles without a
// record that its revert was skipped, which changes what its progress shows
// and nothing else.
func (c *GRPCClient) recordRevertSkipBeforeSettling(ctx context.Context, logger *slog.Logger, apply *storage.Apply, revertPhaseState string) {
	inRevertPhase := *apply
	inRevertPhase.State = revertPhaseState
	acceptedAt, err := reconcileAcceptedRevertSkip(ctx, c.storage, logger, &inRevertPhase)
	apply.RevertSkippedAt = inRevertPhase.RevertSkippedAt
	if err != nil {
		logger.ErrorContext(ctx, "the apply is settling without a record of a skip-revert the engine may have accepted; if it did, the apply's progress will not show the revert as skipped",
			append(apply.MutableLogAttrs(), "skip_accepted", acceptedAt != nil, "error", err)...)
	}
}

// processPendingControlRequestsAtPoll answers the control requests a remote
// drive consumes on each progress poll: cancel or stop, then cutover,
// skip-revert, and revert. The apply's pending requests are read once, and
// only the processors for operations found pending run, each loading its own
// request again before acting on it. standDown reports that a cancel or stop
// is settling the apply and the drive should exit. An error means the drive
// exits for the operator to retry, leaving the request pending. parked, when
// set, is told what the read found, so a drive held at a deferred cutover
// stays at full cadence behind a request it consumes here. Before it reads the
// pending requests, a revert-window apply whose skip-revert the engine accepted
// gets its revert_skipped_at recorded from the completed request, which is the
// one read a quiet poll makes beyond the pending read.
func (c *GRPCClient) processPendingControlRequestsAtPoll(ctx context.Context, apply *storage.Apply, scope applyTaskScope, parked *parkedPoll) (standDown bool, err error) {
	logger := c.applyLogger(apply)
	if acceptedAt, err := reconcileAcceptedRevertSkip(ctx, c.storage, logger, apply); err != nil {
		logUnrecordedRemoteRevertSkip(ctx, logger, apply, acceptedAt, err)
	}
	pending, err := loadPendingControlOperations(ctx, c.storage, apply)
	if err != nil {
		logger.WarnContext(ctx, "pending gRPC control request read failed; current apply owner will exit for operator retry",
			append(apply.MutableLogAttrs(), "error", err)...)
		return false, err
	}
	parked.observe(pending)
	if pending.has(storage.ControlOperationCancel, storage.ControlOperationStop) {
		standDown, err := c.processPendingCancelOrStopControlRequest(ctx, apply, scope)
		if err != nil {
			logger.WarnContext(ctx, "pending gRPC stop request processing failed; current apply owner will exit for operator retry",
				append(apply.MutableLogAttrs(), "error", err)...)
			return false, err
		}
		if standDown {
			return true, nil
		}
	}
	if pending.has(storage.ControlOperationCutover) {
		if err := c.processPendingCutoverControlRequest(ctx, apply, scope); err != nil {
			logger.WarnContext(ctx, "pending gRPC cutover request processing failed; current apply owner will exit for operator retry",
				append(apply.MutableLogAttrs(), "error", err)...)
			return false, err
		}
	}
	if pending.has(storage.ControlOperationSkipRevert) {
		if err := c.processPendingSkipRevertControlRequest(ctx, apply, scope.remoteApplyID(apply)); err != nil {
			logger.WarnContext(ctx, "pending gRPC skip-revert request processing failed; current apply owner will exit for operator retry",
				append(apply.MutableLogAttrs(), "error", err)...)
			return false, err
		}
	}
	if pending.has(storage.ControlOperationRevert) {
		if err := c.processPendingRevertControlRequest(ctx, apply, scope.remoteApplyID(apply)); err != nil {
			logger.WarnContext(ctx, "pending gRPC revert request processing failed; current apply owner will exit for operator retry",
				append(apply.MutableLogAttrs(), "error", err)...)
			return false, err
		}
	}
	return false, nil
}

func terminalApplyStateFromRemoteTaskProgress(remoteTasks []*ternv1.TableProgress) (string, bool) {
	if len(remoteTasks) == 0 {
		return "", false
	}
	taskStates := make([]string, 0, len(remoteTasks))
	for _, remoteTask := range remoteTasks {
		if remoteTask == nil {
			return "", false
		}
		remoteTaskState := state.NormalizeTaskStatus(remoteTask.Status)
		if !state.IsTerminalTaskState(remoteTaskState) {
			return "", false
		}
		taskStates = append(taskStates, remoteTaskState)
	}
	derivedState := state.DeriveApplyState(taskStates)
	return derivedState, state.IsTerminalApplyState(derivedState)
}
