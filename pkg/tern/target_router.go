package tern

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/block/schemabot/pkg/inventory"
	"github.com/block/schemabot/pkg/metrics"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/targetauth"
)

// LocalClientFactory builds a deployment-local client from a resolved target.
type LocalClientFactory func(LocalConfig, storage.Storage, *slog.Logger) (Client, error)

// TargetRouterConfig wires a target router to a resolver and storage.
type TargetRouterConfig struct {
	Resolver           inventory.Resolver
	Storage            storage.Storage
	Logger             *slog.Logger
	LocalClientFactory LocalClientFactory
}

// TargetRouter routes data-plane requests to LocalClients resolved and cached
// per resolved target route and namespace — keyed by target, database type,
// environment, and database, because LocalClient is still namespace-bound via
// LocalConfig.Database. It is the data-plane complement to RoutingClient: the
// control plane decides which target to use, while this router decides how the
// data plane connects to that target.
//
// Each route publishes one current client generation, identified by a hash of
// the connection identity it was built from. A resolver that assembles the DSN
// per request (dsn_from) returns a different DSN after a credential rotation;
// the next request misses on the hash and publishes a fresh generation instead
// of waiting for the stale client to fail authentication. The replaced
// generation is not closed: a LocalClient owns in-process state for the
// applies it drives, so it keeps every apply it started until that apply
// settles (AV-2), stays visible to Close and HaltForShutdown (OW-3), and is
// closed once it owns nothing and no request is in flight on it.
//
// PullSchema, Plan, and PlanDiff also evict the exact generation that reports
// a classified target authentication failure, re-resolve the target, and retry
// once. Apply, resume, and control operations deliberately remain on their
// existing non-retrying paths.
type TargetRouter struct {
	resolver inventory.Resolver
	storage  storage.Storage
	logger   *slog.Logger
	factory  LocalClientFactory
	now      func() time.Time

	mu sync.Mutex
	// authRetryBlockedUntil holds, per route, the end of the cooldown armed
	// when a self-heal retry proved that re-resolution does not fix the
	// failure: the target could not be re-resolved, or the rebuilt client was
	// refused with a classified failure of its own. A classified failure on
	// the route before then is returned as it is, without evicting or
	// re-resolving, so a misconfiguration costs one resolution per window
	// rather than one per read. A retry that fails for any other reason
	// (a deadline, a dial error, a plan-phase error) proves nothing about the
	// credential and leaves the route eligible. The cooldown check drops a
	// lapsed entry, so in a serial sequence the lapse is what makes the route
	// eligible again; a successful retry also deletes the entry, which matters
	// only when a concurrent request armed it after this one passed the
	// check, and then the two resolve last-writer-wins in either direction.
	authRetryBlockedUntil map[targetClientKey]time.Time
	// current is the generation new work on a route goes to.
	current map[targetClientKey]*targetClientGeneration
	// creating marks routes with a client build in progress; it is closed when
	// the build publishes or fails. One build per route at a time means two
	// requests that miss together cannot each publish, with the slower one
	// replacing the faster one's generation on the strength of an older
	// resolution.
	creating map[targetClientKey]chan struct{}
	// retiring holds replaced generations that still own an apply or serve
	// an in-flight request.
	retiring map[*targetClientGeneration]struct{}
	// applyOwners maps an apply identifier, then the route target a drive of
	// it runs on, to the generation that owns that target's share of the apply.
	// The targets of a deployment that addresses several share one apply, as
	// shards do, but each target is its own route with its own connection, so
	// each target's operations are owned, and driven, by that target's
	// generation and never by a sibling's.
	applyOwners map[string]map[string]*targetClientGeneration
	// sweepAt is the applyOwners size at which the next ownership sweep runs.
	// Ownership is otherwise released only by a rotation or by a request for
	// the apply, and a finished apply usually gets neither, so the sweep also
	// runs whenever the map has doubled since it last ran; that keeps it
	// within a small factor of the applies actually in progress on a route
	// whose connection identity never changes.
	sweepAt          int
	activeObservers  map[int64]ProgressObserver
	pendingObservers map[targetClientKey]ProgressObserver
}

// ownership is how a generation holds an apply.
type ownership int

const (
	// ownershipQueued marks the generation that dispatched an apply the
	// operator has not claimed yet. Nothing on it — no engine runner, no
	// progress poller — binds the apply to its credential, so the drive may
	// start on another generation and take the apply with it.
	ownershipQueued ownership = iota
	// ownershipDriving marks the generation a drive started on. It holds the
	// apply's in-process state, so the apply stays with it until terminal.
	ownershipDriving
)

// minimumSweepThreshold is the smallest applyOwners size at which a
// size-triggered ownership sweep runs.
const minimumSweepThreshold = 64

// authRetryCooldown is how long a route whose self-heal retry was refused
// again returns classified authentication failures without another eviction
// and re-resolution. It matches the storage pools' reload cooldown by intent,
// since both re-read the same secrets machinery on a refused credential, but
// it is a routed read's window, not the pools': changing how often storage
// retries a reload must not change how long a PR check keeps returning a
// credential error.
const authRetryCooldown = 30 * time.Second

type targetClientKey struct {
	target       string
	databaseType string
	environment  string
	database     string
}

// targetClientGeneration is one published client for a route and namespace,
// pinned to the connection identity it was opened with. A generation is
// acquired for the duration of each request dispatched on it and owns the
// applies it dispatched or drives; it may be closed only when neither holds.
type targetClientGeneration struct {
	key      targetClientKey
	dsnHash  string
	client   Client
	inflight int
	owned    map[string]ownership
}

func (g *targetClientGeneration) idle() bool {
	return g.inflight == 0 && len(g.owned) == 0
}

// connectionIdentityHash is a short one-way digest of what a resolved target
// connects with and where on it a namespace lands, safe to compare and to
// log. It covers the DSN, the engine's connection metadata — for Vitess the
// API fields that stand in for a DSN, for PostgreSQL the CA the connection
// verifies against — the schema overrides, and the table owner, so a rotated
// password, service token, or certificate changes the hash, and so does
// re-pointing a canonical namespace at a different physical schema or
// changing the role new tables are created under: a client built with the
// old mapping or owner must retire rather than keep routing to the schema,
// or creating under the role, it captured at construction. Nothing else
// about the route changes it.
func connectionIdentityHash(resolved *inventory.Target) string {
	parts := []string{resolved.DSN}
	for _, key := range inventory.ConnectionMetadataKeys(resolved.DatabaseType) {
		parts = append(parts, resolved.Metadata[key])
	}
	for _, canonical := range slices.Sorted(maps.Keys(resolved.SchemaOverrides)) {
		parts = append(parts, canonical+"\x01"+resolved.SchemaOverrides[canonical])
	}
	parts = append(parts, resolved.TableOwner)
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:6])
}

var _ Client = (*TargetRouter)(nil)

// NewTargetRouter creates a data-plane target router.
//
// Documented in docs/embedding.md (Resolve targets); update it in the same change.
func NewTargetRouter(config TargetRouterConfig) (*TargetRouter, error) {
	if config.Resolver == nil {
		return nil, fmt.Errorf("target resolver is required")
	}
	if config.Storage == nil {
		return nil, fmt.Errorf("storage is required")
	}
	logger := config.Logger
	if logger == nil {
		logger = slog.Default()
	}
	factory := config.LocalClientFactory
	if factory == nil {
		factory = func(cfg LocalConfig, st storage.Storage, logger *slog.Logger) (Client, error) {
			return NewLocalClient(cfg, st, logger)
		}
	}
	return &TargetRouter{
		resolver:              config.Resolver,
		storage:               config.Storage,
		logger:                logger,
		factory:               factory,
		now:                   time.Now,
		authRetryBlockedUntil: make(map[targetClientKey]time.Time),
		current:               make(map[targetClientKey]*targetClientGeneration),
		creating:              make(map[targetClientKey]chan struct{}),
		retiring:              make(map[*targetClientGeneration]struct{}),
		applyOwners:           make(map[string]map[string]*targetClientGeneration),
		sweepAt:               minimumSweepThreshold,
		activeObservers:       make(map[int64]ProgressObserver),
		pendingObservers:      make(map[targetClientKey]ProgressObserver),
	}, nil
}

// PullSchema fetches live schema from the resolved target.
func (r *TargetRouter) PullSchema(ctx context.Context, req *ternv1.PullSchemaRequest) (*ternv1.PullSchemaResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("pull schema request is required: %w", ErrPullSchemaInvalidRequest)
	}
	localDatabase := req.Database
	if req.GetNamespace() != "" {
		localDatabase = req.GetNamespace()
	}
	return routeRead(ctx, r, "pull_schema", req, localDatabase, Client.PullSchema)
}

// Plan generates a plan on the resolved target.
func (r *TargetRouter) Plan(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("plan request is required")
	}
	return routeRead(ctx, r, "plan", req, req.Database, Client.Plan)
}

// PlanDiff routes a non-persisting desired-vs-live diff to the resolved target,
// mirroring Plan's routing.
func (r *TargetRouter) PlanDiff(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("plan diff request is required")
	}
	return routeRead(ctx, r, "plan_diff", req, req.Database, Client.PlanDiff)
}

// CompareSchemaFileChange routes a schema file comparison to the resolved
// target, mirroring PlanDiff's routing.
func (r *TargetRouter) CompareSchemaFileChange(ctx context.Context, req *ternv1.CompareSchemaFileChangeRequest) (*ternv1.CompareSchemaFileChangeResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("schema file comparison request is required")
	}
	return routeRead(ctx, r, "compare_schema_file_change", req, req.Database, Client.CompareSchemaFileChange)
}

// ResolveNamespaces routes a namespace resolution to the resolved target,
// mirroring CompareSchemaFileChange's routing.
func (r *TargetRouter) ResolveNamespaces(ctx context.Context, req *ternv1.ResolveNamespacesRequest) (*ternv1.ResolveNamespacesResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("resolve namespaces request is required")
	}
	return routeRead(ctx, r, "resolve_namespaces", req, req.Database, func(client Client, ctx context.Context, req *ternv1.ResolveNamespacesRequest) (*ternv1.ResolveNamespacesResponse, error) {
		return ResolveNamespacesWith(ctx, client, req)
	})
}

// targetedRead is a read request the routers address to one target: it names
// a database, an environment, and optionally a database type and target, and
// the router rewrites the last two to the target it resolved. A type added
// here needs its case in addressedTo.
type targetedRead interface {
	*ternv1.PullSchemaRequest | *ternv1.PlanRequest | *ternv1.CompareSchemaFileChangeRequest | *ternv1.ResolveNamespacesRequest
	proto.Message
	GetDatabase() string
	GetEnvironment() string
	GetType() string
	GetTarget() string
}

// addressedTo returns a copy of req addressed to the resolved target's
// database type and target name.
func addressedTo[PT targetedRead](req PT, databaseType, target string) PT {
	routed := proto.Clone(req).(PT)
	switch r := any(routed).(type) {
	case *ternv1.PullSchemaRequest:
		r.Type, r.Target = databaseType, target
	case *ternv1.PlanRequest:
		r.Type, r.Target = databaseType, target
	case *ternv1.CompareSchemaFileChangeRequest:
		r.Type, r.Target = databaseType, target
	case *ternv1.ResolveNamespacesRequest:
		r.Type, r.Target = databaseType, target
	}
	return routed
}

// readCall sends a read to the client the router chose: a Client method
// expression such as Client.Plan.
type readCall[PT targetedRead, Resp any] func(client Client, ctx context.Context, req PT) (Resp, error)

// routeRead dispatches a read to the target the request names, addressed to
// the target it resolves to, with the authentication retry every routed read
// gets. localDatabase is the database a local target opens.
func routeRead[PT targetedRead, Resp any](
	ctx context.Context,
	r *TargetRouter,
	operation string,
	req PT,
	localDatabase string,
	dispatch readCall[PT, Resp],
) (Resp, error) {
	var response Resp
	err := r.routeReadWithAuthRetry(ctx, operation, targetOrDatabase(req.GetTarget(), req.GetDatabase()), req.GetType(), req.GetEnvironment(), localDatabase,
		func(gen *targetClientGeneration, resolved *inventory.Target) error {
			var dispatchErr error
			response, dispatchErr = dispatch(gen.client, ctx, addressedTo(req, resolved.DatabaseType, resolved.Target))
			return dispatchErr
		})
	return response, err
}

// routeReadWithAuthRetry dispatches a routed read on the route's current
// generation and, when the dispatch fails with a classified target
// authentication error, evicts that exact generation, re-resolves the target,
// and dispatches once more. Only reads are routed through here: Apply, resume,
// and control operations must not retry, because an authentication-looking
// failure from them is not proof that no target mutation began. Plan is a read
// for this purpose because only its engine phase opens the target and can carry
// targetauth.Error; a failure after the plan is persisted comes from storage and
// never carries it, so a retry here always precedes any persisted plan.
//
// Every classification is eligible once, because a rotation can change the
// database, role, or grant together with the password. What bounds the cost of
// a failure no re-resolution fixes is the cooldown: a retry that cannot
// re-resolve the target, or whose rebuilt client is refused with a classified
// failure again, arms authRetryCooldown on the route, and until it lapses a
// classified failure on that route is returned without eviction or
// re-resolution, so a stale secret or a dropped grant costs one resolution per
// window rather than one per read. A retry that fails for an unclassified
// reason does not arm it: a deadline or a dial error on the rebuilt client
// says nothing about whether the re-resolved credential is right, and a
// rotation is a burst of failures, so the next classified one stays eligible.
//
// Eviction is compare-and-delete on the generation pointer: a request that
// failed on an old generation never evicts a newer one a concurrent request
// already published. Each acquired generation is released exactly once, and the
// failed one is released only after it has left the current map, so the release
// closes it when it owns nothing (a generation still driving an apply retires
// instead and keeps its apply, per AV-2 and OW-3).
func (r *TargetRouter) routeReadWithAuthRetry(ctx context.Context, operation, target, databaseType, environment, namespace string, dispatch func(*targetClientGeneration, *inventory.Target) error) error {
	gen, resolved, err := r.clientForTarget(ctx, target, databaseType, environment, namespace)
	if err != nil {
		return err
	}
	dispatchErr := dispatch(gen, resolved)
	classification, retry := targetauth.ClassificationOf(dispatchErr)
	if !retry {
		r.release(gen)
		return dispatchErr
	}
	logAttrs := func(attempt int, evicted bool, oldHash, newHash, outcome string) []any {
		return []any{"target", target, "database_type", resolved.DatabaseType, "environment", environment, "namespace", namespace,
			"operation", operation, "classification", classification.Label(), "attempt", attempt, "evicted", evicted,
			"old_dsn_hash", oldHash, "new_dsn_hash", newHash, "outcome", outcome}
	}

	if remaining, cooling := r.authRetryCoolingDown(gen.key); cooling {
		r.release(gen)
		metrics.RecordTargetAuthRetry(ctx, operation, resolved.DatabaseType, environment, classification.Label(), "suppressed")
		r.logger.Warn("target router: authentication failure within the self-heal cooldown; returning it without evicting or re-resolving",
			append(logAttrs(1, false, gen.dsnHash, "", "suppressed"), "cooldown_remaining_ms", remaining.Milliseconds())...)
		return dispatchErr
	}

	r.mu.Lock()
	evicted := r.current[gen.key] == gen
	if evicted {
		delete(r.current, gen.key)
		r.retiring[gen] = struct{}{}
	}
	r.mu.Unlock()
	if evicted {
		metrics.RecordTargetClientEviction(ctx, resolved.DatabaseType, environment, classification.Label())
	}
	// A peer may already have replaced the failed generation (a rotation
	// observed by a concurrent request); the retry then reuses the current
	// generation. The single self-heal log below says which via evicted, so
	// every self-heal emits exactly one log carrying the full field contract.
	oldHash := gen.dsnHash
	r.release(gen)
	if evicted {
		// The evicted generation joined the retiring set, as a replaced one
		// does on rotation; the same sweep closes it once its applies have
		// settled rather than leaving it to the next size-triggered sweep.
		r.sweepOwnership(ctx)
	}

	retryGen, retryResolved, rerouteErr := r.clientForTarget(ctx, target, databaseType, environment, namespace)
	if rerouteErr != nil {
		r.armAuthRetryCooldown(gen.key)
		metrics.RecordTargetAuthRetry(ctx, operation, resolved.DatabaseType, environment, classification.Label(), "resolve_error")
		r.logger.Warn("target router: authentication self-heal retry could not re-resolve the target or rebuild its client",
			append(logAttrs(2, evicted, oldHash, "", "resolve_error"), "error", rerouteErr)...)
		return fmt.Errorf("%s on target %q failed authentication and the retry could not re-resolve the target or rebuild its client: %w (original failure: %w)", operation, target, rerouteErr, dispatchErr)
	}
	retryErr := dispatch(retryGen, retryResolved)
	r.release(retryGen)
	if retryErr == nil {
		r.clearAuthRetryCooldown(gen.key)
		metrics.RecordTargetAuthRetry(ctx, operation, resolved.DatabaseType, environment, classification.Label(), "success")
		r.logger.Info("target router: authentication self-heal retry succeeded", logAttrs(2, evicted, oldHash, retryGen.dsnHash, "success")...)
		return nil
	}
	_, refusedAgain := targetauth.ClassificationOf(retryErr)
	if refusedAgain {
		r.armAuthRetryCooldown(gen.key)
	}
	metrics.RecordTargetAuthRetry(ctx, operation, resolved.DatabaseType, environment, classification.Label(), "failed")
	r.logger.Warn("target router: authentication self-heal retry failed",
		append(logAttrs(2, evicted, oldHash, retryGen.dsnHash, "failed"), "cooldown_armed", refusedAgain)...)
	return fmt.Errorf("%s on target %q failed authentication and the retry on the re-resolved target failed: %w (original failure: %w)", operation, target, retryErr, dispatchErr)
}

// authRetryCoolingDown reports whether a route's self-heal cooldown is still
// running and how much of it remains. A lapsed entry is dropped so the map
// holds only routes under an active cooldown.
func (r *TargetRouter) authRetryCoolingDown(key targetClientKey) (time.Duration, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	until, armed := r.authRetryBlockedUntil[key]
	if !armed {
		return 0, false
	}
	remaining := until.Sub(r.now())
	if remaining <= 0 {
		delete(r.authRetryBlockedUntil, key)
		return 0, false
	}
	return remaining, true
}

// armAuthRetryCooldown starts a route's self-heal cooldown after a retry that
// showed re-resolution does not repair the failure.
func (r *TargetRouter) armAuthRetryCooldown(key targetClientKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.authRetryBlockedUntil[key] = r.now().Add(authRetryCooldown)
}

// clearAuthRetryCooldown drops a route's self-heal cooldown after a retry that
// repaired the failure. A request only reaches its retry after
// authRetryCoolingDown found no live entry, so in a serial sequence there is
// nothing here to drop; the entry it removes is one a concurrent request on the
// same route armed in the meantime, whose failed retry the success has just
// contradicted.
func (r *TargetRouter) clearAuthRetryCooldown(key targetClientKey) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.authRetryBlockedUntil, key)
}

// Apply starts a stored plan on the resolved target.
func (r *TargetRouter) Apply(ctx context.Context, req *ternv1.ApplyRequest) (*ternv1.ApplyResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("apply request is required")
	}
	// An apply executes a previously created plan, so a locally stored plan is
	// authoritative for routing: it carries the execution target, namespace,
	// type, and environment chosen at plan time. Derive the route from the plan
	// and reject a request that contradicts it. Never treat req.Database as the
	// target — the opaque execution target and the schema namespace are
	// distinct, and that is the whole point of this router.
	//
	// A non-primary deployment of a multi-deployment environment never planned
	// locally — the plan row lives on the primary deployment's Tern — so no
	// local plan exists here. The dispatch request carries the plan's
	// authoritative DDL changes and schema files, so routing proceeds on the
	// request's own route fields and the deployment-local client materializes
	// (and re-verifies against the live schema) the plan before applying.
	target := req.Target
	if target == "" && req.Options != nil {
		target = req.Options["target"]
	}
	namespace := req.Database
	databaseType := req.Type
	environment := req.Environment

	if req.PlanId != "" && r.storage.Plans() != nil {
		plan, err := r.storage.Plans().Get(ctx, req.PlanId)
		if err != nil {
			return nil, fmt.Errorf("load plan %q for apply target routing: %w", req.PlanId, err)
		}
		switch {
		case plan != nil:
			if target, err = planAuthoritativeField("target", req.PlanId, target, plan.Target); err != nil {
				return nil, err
			}
			if namespace, err = planAuthoritativeField("database", req.PlanId, namespace, plan.Database); err != nil {
				return nil, err
			}
			if databaseType, err = planAuthoritativeField("type", req.PlanId, databaseType, plan.DatabaseType); err != nil {
				return nil, err
			}
			if environment, err = planAuthoritativeField("environment", req.PlanId, environment, plan.Environment); err != nil {
				return nil, err
			}
		case applyRequestCarriesPlanPayload(req):
			r.logger.Info("apply target routing: no local plan; routing dispatch by request fields so the deployment-local client can materialize the plan",
				"plan_id", req.PlanId,
				"database", namespace,
				"database_type", databaseType,
				"environment", environment,
				"target", target,
			)
		default:
			return nil, fmt.Errorf("plan %q not found for apply target routing and the request carries no DDL changes or schema files to materialize it", req.PlanId)
		}
	}
	if target == "" {
		return nil, fmt.Errorf("apply for plan %q has no execution target. The request supplied none and the plan has no stored target", req.PlanId)
	}

	gen, resolved, err := r.clientForTarget(ctx, target, databaseType, environment, namespace)
	if err != nil {
		return nil, err
	}
	defer r.release(gen)
	observer := r.takePendingObserver(cacheKeyForResolvedTarget(resolved, environment, namespace))
	if observer != nil {
		gen.client.SetPendingObserver(observer)
	}
	routedReq := proto.Clone(req).(*ternv1.ApplyRequest)
	routedReq.Database = namespace
	routedReq.Type = resolved.DatabaseType
	routedReq.Target = resolved.Target
	routedReq.Environment = environment
	if routedReq.Options == nil {
		routedReq.Options = make(map[string]string)
	}
	routedReq.Options["target"] = resolved.Target
	resp, err := gen.client.Apply(ctx, routedReq)
	if err != nil {
		return nil, err
	}
	// The generation that queued an apply owns it until the operator's claim
	// starts the drive, which re-resolves the route and moves a still-queued
	// apply to the current generation; from then on the driving generation
	// owns the apply until it is terminal (AV-2), and a later credential
	// rotation publishes a new generation for new work without pulling this
	// one out from under a running schema change. An accepted response also
	// comes back for a re-dispatch that adopted an apply already queued or
	// driving, so acceptance never moves ownership off a generation that
	// already has it. The router keeps the pending observer it handed the
	// client so that a drive starting on another generation attaches it too.
	if resp.GetAccepted() && resp.GetApplyId() != "" {
		r.recordDispatch(ctx, gen, resp.GetApplyId())
		if observer != nil {
			r.retainDispatchedObserver(ctx, resp.GetApplyId(), observer)
		}
	}
	return resp, nil
}

// retainDispatchedObserver records, under the apply's stored ID, an observer
// the router handed to the dispatching client as a pending observer, so
// attachObserver finds it when the drive starts on a different generation.
// The dispatching client already registered the observer for the drive it
// runs itself, so a failed lookup here only loses the attachment on a
// generation other than the dispatching one.
func (r *TargetRouter) retainDispatchedObserver(ctx context.Context, applyIdentifier string, observer ProgressObserver) {
	apply, err := r.storage.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	if err != nil {
		r.logger.Warn("target router: failed to load dispatched apply to retain its observer; a drive on another client generation will run without it",
			"apply_id", applyIdentifier, "error", err)
		return
	}
	if apply == nil {
		r.logger.Warn("target router: dispatched apply not found to retain its observer; a drive on another client generation will run without it",
			"apply_id", applyIdentifier)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, registered := r.activeObservers[apply.ID]; registered {
		r.logger.Debug("target router: observer already registered for dispatched apply; keeping it", "apply_id", applyIdentifier)
		return
	}
	r.activeObservers[apply.ID] = observer
}

// applyRequestCarriesPlanPayload reports whether a dispatched apply request
// carries the plan's authoritative content — DDL changes or schema files —
// which lets a deployment that never planned locally materialize the plan
// before applying.
func applyRequestCarriesPlanPayload(req *ternv1.ApplyRequest) bool {
	return len(req.DdlChanges) > 0 || len(req.SchemaFiles) > 0
}

// planAuthoritativeField resolves one routing field where the stored plan is
// authoritative: the plan value wins, and a non-empty request value that
// disagrees with the plan fails closed rather than silently overriding the
// plan-time route. An empty plan value leaves the request value unchanged.
func planAuthoritativeField(name, planID, requested, planValue string) (string, error) {
	if planValue == "" {
		return requested, nil
	}
	if requested != "" && requested != planValue {
		return "", fmt.Errorf("apply request %s %q does not match plan %q %s %q", name, requested, planID, name, planValue)
	}
	return planValue, nil
}

// applyScopedRequest is implemented by the apply-scoped tern request protos,
// which all carry an apply id and environment used to route to a deployment.
type applyScopedRequest[T any] interface {
	*T
	proto.Message
	GetApplyId() string
	GetEnvironment() string
}

// routeStoredApply resolves the target client for an apply-scoped request and
// dispatches the request to it, attaching any registered progress observer. The
// operation name is used for routing context and the missing-request error.
func routeStoredApply[T any, PT applyScopedRequest[T], Resp any](
	ctx context.Context,
	r *TargetRouter,
	req PT,
	operation string,
	dispatch func(client Client, ctx context.Context, req PT) (*Resp, error),
) (*Resp, error) {
	if req == nil {
		return nil, fmt.Errorf("%s request is required", operation)
	}
	gen, apply, err := r.clientForApplyIdentifier(ctx, req.GetApplyId(), req.GetEnvironment(), operation)
	if err != nil {
		return nil, err
	}
	defer r.release(gen)
	r.attachObserver(gen.client, apply.ID)
	return dispatch(gen.client, ctx, req)
}

// Progress returns progress for a stored apply by routing through its target.
func (r *TargetRouter) Progress(ctx context.Context, req *ternv1.ProgressRequest) (*ternv1.ProgressResponse, error) {
	return routeStoredApply(ctx, r, req, "progress", Client.Progress)
}

// BatchProgress returns progress for several operations of a stored apply by
// routing through its target. A target client that cannot batch answers
// ErrBatchProgressUnsupported.
func (r *TargetRouter) BatchProgress(ctx context.Context, req *ternv1.BatchProgressRequest) (*ternv1.BatchProgressResponse, error) {
	return routeStoredApply(ctx, r, req, "batch progress", func(client Client, ctx context.Context, req *ternv1.BatchProgressRequest) (*ternv1.BatchProgressResponse, error) {
		batcher, ok := client.(BatchProgressClient)
		if !ok {
			return nil, ErrBatchProgressUnsupported
		}
		return batcher.BatchProgress(ctx, req)
	})
}

func (r *TargetRouter) Logs(ctx context.Context, req *ternv1.LogsRequest) (*ternv1.LogsResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("logs request is required")
	}
	gen, _, err := r.clientForTarget(ctx, req.Target, req.Type, req.Environment, req.Database)
	if err != nil {
		return nil, fmt.Errorf("route logs for target %q: %w", req.Target, err)
	}
	defer r.release(gen)
	return gen.client.Logs(ctx, req)
}

// Cutover triggers cutover for a stored apply by routing through its target.
func (r *TargetRouter) Cutover(ctx context.Context, req *ternv1.CutoverRequest) (*ternv1.CutoverResponse, error) {
	return routeStoredApply(ctx, r, req, "cutover", Client.Cutover)
}

// Stop pauses a stored apply by routing through its target.
func (r *TargetRouter) Stop(ctx context.Context, req *ternv1.StopRequest) (*ternv1.StopResponse, error) {
	return routeStoredApply(ctx, r, req, "stop", Client.Stop)
}

// Cancel terminates a stored apply by routing through its target.
func (r *TargetRouter) Cancel(ctx context.Context, req *ternv1.CancelRequest) (*ternv1.CancelResponse, error) {
	return routeStoredApply(ctx, r, req, "cancel", Client.Cancel)
}

// Start resumes a stored apply by routing through its target.
func (r *TargetRouter) Start(ctx context.Context, req *ternv1.StartRequest) (*ternv1.StartResponse, error) {
	return routeStoredApply(ctx, r, req, "start", Client.Start)
}

// Revert reverts a stored apply by routing through its target.
func (r *TargetRouter) Revert(ctx context.Context, req *ternv1.RevertRequest) (*ternv1.RevertResponse, error) {
	return routeStoredApply(ctx, r, req, "revert", Client.Revert)
}

// SkipRevert skips the revert window for a stored apply by routing through its target.
func (r *TargetRouter) SkipRevert(ctx context.Context, req *ternv1.SkipRevertRequest) (*ternv1.SkipRevertResponse, error) {
	return routeStoredApply(ctx, r, req, "skip revert", Client.SkipRevert)
}

// Health checks storage connectivity for the data-plane router.
func (r *TargetRouter) Health(ctx context.Context) error {
	return r.storage.Ping(ctx)
}

// ResumeApply resumes a claimed apply by routing through its stored target.
func (r *TargetRouter) ResumeApply(ctx context.Context, apply *storage.Apply) error {
	return r.resumeOnOwner(ctx, apply, Client.ResumeApply)
}

// ResumeApplyOperation resumes one claimed apply operation by routing through its stored target.
func (r *TargetRouter) ResumeApplyOperation(ctx context.Context, apply *storage.Apply, applyOperationID int64) error {
	return r.resumeOnOwner(ctx, apply, func(client Client, ctx context.Context, apply *storage.Apply) error {
		return client.ResumeApplyOperation(ctx, apply, applyOperationID)
	})
}

// ResumeApplyOperationCutover drives one parked apply operation through its
// cutover phase by routing through its stored target.
func (r *TargetRouter) ResumeApplyOperationCutover(ctx context.Context, apply *storage.Apply, applyOperationID int64) error {
	return r.resumeOnOwner(ctx, apply, func(client Client, ctx context.Context, apply *storage.Apply) error {
		return client.ResumeApplyOperationCutover(ctx, apply, applyOperationID)
	})
}

// RetryArtifactRelease retries a claimed artifact release on the client that
// executes against its apply's stored target. The route is acquired for the
// retry and released when it returns, as for any other request, so a
// rotation cannot close the client under it.
func (r *TargetRouter) RetryArtifactRelease(ctx context.Context, release *storage.ArtifactRelease) error {
	if release == nil {
		return fmt.Errorf("retry artifact release: release is required")
	}
	apply, err := r.storage.Applies().Get(ctx, release.ApplyID)
	if err != nil {
		return fmt.Errorf("load apply %d to route its artifact release retry: %w", release.ApplyID, err)
	}
	if apply == nil {
		return fmt.Errorf("route artifact release retry for apply %d: %w", release.ApplyID, storage.ErrApplyNotFound)
	}
	gen, err := r.clientForStoredApply(ctx, apply)
	if err != nil {
		return fmt.Errorf("route %s's artifact release retry: %w", apply.ApplyIdentifier, err)
	}
	defer r.release(gen)
	retrier, ok := gen.client.(ArtifactReleaseRetrier)
	if !ok {
		return fmt.Errorf("route %s's artifact release retry: the target's client cannot retry artifact releases", apply.ApplyIdentifier)
	}
	return retrier.RetryArtifactRelease(ctx, release)
}

// ReleaseExpiredOperationArtifacts releases what one operation of an expired
// apply left, on the client that executes against the apply's stored target,
// as RetryArtifactRelease does. A target whose client runs the schema change
// elsewhere has nothing here to release, which is logged and not an error.
func (r *TargetRouter) ReleaseExpiredOperationArtifacts(ctx context.Context, apply *storage.Apply, operationID int64) error {
	if apply == nil {
		return fmt.Errorf("release expired apply artifacts: apply is required")
	}
	gen, err := r.clientForStoredApply(ctx, apply)
	if err != nil {
		return fmt.Errorf("route %s's expired artifact release: %w", apply.ApplyIdentifier, err)
	}
	defer r.release(gen)
	releaser, ok := gen.client.(ExpiredApplyReleaser)
	if !ok {
		r.logger.Debug("the target's client does not execute against the target, so its plane releases an expired apply's artifacts",
			apply.LogAttrs()...)
		return nil
	}
	return releaser.ReleaseExpiredOperationArtifacts(ctx, apply, operationID)
}

// resumeOnOwner routes a resume to the generation that already drives the
// apply, or to the current generation when none does, and records that
// generation as the apply's driving owner before handing it the drive. A
// local drive runs inside the resume call for as long as the schema change
// takes, and the requests that arrive meanwhile — progress, stop, observer
// attachment — must find the owner already recorded so they reach the client
// whose in-process state they act on. The owner stays recorded when the
// resume returns an error: a drive the engine detached may still be running
// on it, and the apply's terminal state is what releases it.
func (r *TargetRouter) resumeOnOwner(ctx context.Context, apply *storage.Apply, resume func(client Client, ctx context.Context, apply *storage.Apply) error) error {
	gen, err := r.clientForDrive(ctx, apply)
	if err != nil {
		return err
	}
	defer r.release(gen)
	r.attachObserver(gen.client, apply.ID)
	return resume(gen.client, ctx, apply)
}

// clientForDrive returns the generation a claimed apply drives on, acquired
// and recorded as the apply's driving owner; the caller must release it.
//
// A drive that already started on a generation binds the apply to it: the
// engine runner, its cancel handle, and its progress poller live there, so
// every later drive of the apply — a sibling operation, a cutover, an
// operation resume — goes to that generation even when a rotation has
// published a newer one. The stored apply state cannot make that call on
// its own: a multi-operation apply derives pending again between its
// operations, after one of them has already driven. Only an apply that no
// generation drives yet is free to move, and it moves to the route's current
// generation because the drive opens its connections now, with the
// connection identity resolved now.
func (r *TargetRouter) clientForDrive(ctx context.Context, apply *storage.Apply) (*targetClientGeneration, error) {
	if apply == nil {
		return nil, fmt.Errorf("stored apply is required for target routing")
	}
	if owner := r.ownerOf(apply); owner != nil {
		if !r.awaitingFirstDrive(apply, owner) {
			return r.adoptDrive(ctx, apply, owner), nil
		}
		r.release(owner)
	}
	gen, err := r.currentClientForStoredApply(ctx, apply)
	if err != nil {
		return nil, err
	}
	return r.adoptDrive(ctx, apply, gen), nil
}

// awaitingFirstDrive reports whether a stored apply is still queued on the
// generation that dispatched it: its state is pending and no drive has
// started on any generation.
func (r *TargetRouter) awaitingFirstDrive(apply *storage.Apply, owner *targetClientGeneration) bool {
	if !state.IsState(apply.State, state.Apply.Pending) {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return owner.owned[apply.ApplyIdentifier] == ownershipQueued
}

// adoptDrive records gen, acquired by the caller, as the generation driving
// an apply and returns the generation the drive runs on, still acquired. The
// generation that dispatched the apply gives it up when the drive starts
// elsewhere, so it can retire once it owns nothing else. A drive that began
// on another generation between the caller's routing decision and this
// record keeps the apply: the returned generation is that one, and gen is
// released.
func (r *TargetRouter) adoptDrive(ctx context.Context, apply *storage.Apply, gen *targetClientGeneration) *targetClientGeneration {
	applyIdentifier := apply.ApplyIdentifier
	r.mu.Lock()
	prior := r.applyOwners[applyIdentifier][gen.key.target]
	switch {
	case prior == nil || prior == gen:
		gen.owned[applyIdentifier] = ownershipDriving
		r.setOwnerLocked(applyIdentifier, gen)
		sweep := r.sweepDueLocked()
		r.mu.Unlock()
		if sweep {
			r.sweepOwnership(ctx)
		}
		return gen
	case prior.owned[applyIdentifier] == ownershipDriving:
		prior.inflight++
		gen.inflight--
		closeGen := r.retireIfIdleLocked(gen)
		r.mu.Unlock()
		r.logger.Info("target router: a drive of this apply started on another client generation while this claim was routed; driving it there",
			append(apply.LogAttrs(), "routed_dsn_hash", gen.dsnHash, "drive_dsn_hash", prior.dsnHash)...)
		if closeGen {
			r.closeGeneration(gen)
		}
		return prior
	default:
		closePrior := r.releaseOwnershipLocked(prior, applyIdentifier)
		gen.owned[applyIdentifier] = ownershipDriving
		r.setOwnerLocked(applyIdentifier, gen)
		r.mu.Unlock()
		r.logger.Info("target router: queued apply was dispatched on a replaced client generation; driving it on the current generation",
			append(apply.LogAttrs(), "dispatched_dsn_hash", prior.dsnHash, "drive_dsn_hash", gen.dsnHash)...)
		if closePrior {
			r.closeGeneration(prior)
		}
		return gen
	}
}

// Endpoint returns a descriptive endpoint for the router.
func (r *TargetRouter) Endpoint() string { return "target-router" }

// IsRemote reports false because the router delegates to in-process LocalClients.
func (r *TargetRouter) IsRemote() bool { return false }

// Resolver returns the inventory resolver this router routes through, so the
// startup probe can enumerate the same targets requests resolve against.
func (r *TargetRouter) Resolver() inventory.Resolver { return r.resolver }

// SetPendingObserver stores an observer for the next apply only when callers use
// the target-aware SetPendingObserverForTarget helper. The Client interface lacks
// a target parameter, so this method cannot safely attach observers in a
// multi-target data plane.
func (r *TargetRouter) SetPendingObserver(ProgressObserver) {
	r.logger.Warn("target router: targetless pending observer ignored; use SetPendingObserverForTarget")
}

// SetPendingObserverForTarget stores an observer for the next Apply on a target
// when the target key is globally unique. Use SetPendingObserverForRequest when
// environment or database type can affect target resolution.
func (r *TargetRouter) SetPendingObserverForTarget(target string, observer ProgressObserver) error {
	if target == "" {
		return fmt.Errorf("target is required for target-scoped pending observer")
	}
	return r.SetPendingObserverForRequest(inventory.Request{Target: target}, observer)
}

// SetPendingObserverForRequest stores an observer for the next Apply matching
// the same target resolution inputs.
func (r *TargetRouter) SetPendingObserverForRequest(req inventory.Request, observer ProgressObserver) error {
	if req.Target == "" {
		return fmt.Errorf("target is required for target-scoped pending observer")
	}
	key := cacheKeyForTargetRequest(req)
	r.mu.Lock()
	defer r.mu.Unlock()
	if observer == nil {
		delete(r.pendingObservers, key)
		return nil
	}
	r.pendingObservers[key] = observer
	return nil
}

// SetObserver registers an observer for an active apply and attaches it to the
// concrete target client when the apply is already stored.
func (r *TargetRouter) SetObserver(applyID int64, observer ProgressObserver) {
	r.mu.Lock()
	if observer == nil {
		delete(r.activeObservers, applyID)
	} else {
		r.activeObservers[applyID] = observer
	}
	r.mu.Unlock()

	apply, err := r.storage.Applies().Get(context.Background(), applyID)
	if err != nil {
		r.logger.Warn("target router: failed to load apply for observer attachment", "apply_id", applyID, "error", err)
		return
	}
	if apply == nil {
		r.logger.Debug("target router: apply not found for observer attachment", "apply_id", applyID)
		return
	}
	gen, err := r.clientForStoredApply(context.Background(), apply)
	if err != nil {
		r.logger.Warn("target router: failed to resolve apply target for observer attachment", append(apply.LogAttrs(), "error", err)...)
		return
	}
	defer r.release(gen)
	gen.client.SetObserver(applyID, observer)
}

// Close closes every generation the router holds, current and retiring, and
// drops the ownership and observer bookkeeping that referred to them.
func (r *TargetRouter) Close() error {
	r.mu.Lock()
	gens := r.allGenerationsLocked()
	for _, gen := range gens {
		gen.owned = make(map[string]ownership)
	}
	r.current = make(map[targetClientKey]*targetClientGeneration)
	r.retiring = make(map[*targetClientGeneration]struct{})
	r.applyOwners = make(map[string]map[string]*targetClientGeneration)
	r.activeObservers = make(map[int64]ProgressObserver)
	r.sweepAt = minimumSweepThreshold
	r.mu.Unlock()

	var closeErr error
	for _, gen := range gens {
		if err := gen.client.Close(); err != nil {
			closeErr = err
		}
	}
	if closeErr != nil {
		return fmt.Errorf("close target router clients: %w", closeErr)
	}
	return nil
}

// HaltForShutdown halts every resolved client that drives its schema changes in
// this process. A router serves targets resolved per request, so its held
// clients are the only handle a shutting-down process has on the engines it
// started; halting them here is what keeps a dynamically-routed target from
// staying held after this process stops renewing its applies' leases. Retiring
// generations are walked too: a generation replaced by a credential rotation
// still drives the applies it owns (OW-3).
//
// Every client is attempted even after one fails, so one target that will not
// come down does not leave the rest held, and the failures are reported
// together.
func (r *TargetRouter) HaltForShutdown(ctx context.Context) error {
	r.mu.Lock()
	gens := r.allGenerationsLocked()
	r.mu.Unlock()

	var errs []error
	for _, gen := range gens {
		halter, ok := gen.client.(ShutdownHalter)
		if !ok {
			r.logger.Debug("routed client drives its schema changes outside this process; nothing to halt for shutdown",
				"endpoint", gen.client.Endpoint())
			continue
		}
		if err := halter.HaltForShutdown(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("halt routed clients for shutdown: %w", errors.Join(errs...))
	}
	return nil
}

// allGenerationsLocked lists every generation the router holds, current and
// retiring. The caller holds r.mu.
func (r *TargetRouter) allGenerationsLocked() []*targetClientGeneration {
	gens := make([]*targetClientGeneration, 0, len(r.current)+len(r.retiring))
	for _, gen := range r.current {
		gens = append(gens, gen)
	}
	for gen := range r.retiring {
		gens = append(gens, gen)
	}
	return gens
}

func (r *TargetRouter) clientForApplyIdentifier(ctx context.Context, applyIdentifier, requestEnvironment, operation string) (*targetClientGeneration, *storage.Apply, error) {
	if applyIdentifier == "" {
		return nil, nil, fmt.Errorf("apply id is required for %s", operation)
	}
	apply, err := r.storage.Applies().GetByApplyIdentifier(ctx, applyIdentifier)
	if err != nil {
		return nil, nil, fmt.Errorf("load apply %q for %s routing: %w", applyIdentifier, operation, err)
	}
	if apply == nil {
		return nil, nil, fmt.Errorf("apply %q for %s routing: %w", applyIdentifier, operation, storage.ErrApplyNotFound)
	}
	if requestEnvironment != "" && requestEnvironment != apply.Environment {
		return nil, nil, fmt.Errorf("apply %q is stored for environment %q, not %q, so %s cannot be routed", applyIdentifier, apply.Environment, requestEnvironment, operation)
	}
	gen, err := r.clientForStoredApply(ctx, apply)
	if err != nil {
		return nil, nil, err
	}
	return gen, apply, nil
}

// clientForStoredApply returns the generation that drives a stored apply —
// the one that started or resumed it while the apply is not yet terminal —
// or the route's current generation otherwise. The returned generation is
// acquired; the caller must release it.
func (r *TargetRouter) clientForStoredApply(ctx context.Context, apply *storage.Apply) (*targetClientGeneration, error) {
	if apply == nil {
		return nil, fmt.Errorf("stored apply is required for target routing")
	}
	if owner := r.ownerOf(apply); owner != nil {
		return owner, nil
	}
	return r.currentClientForStoredApply(ctx, apply)
}

// currentClientForStoredApply resolves a stored apply's route and returns the
// route's current generation, acquired, regardless of which generation owns
// the apply.
func (r *TargetRouter) currentClientForStoredApply(ctx context.Context, apply *storage.Apply) (*targetClientGeneration, error) {
	target := apply.GetOptions().Target
	if target == "" {
		planTarget, err := r.planTargetForStoredApply(ctx, apply)
		if err != nil {
			return nil, err
		}
		target = planTarget
	}
	return r.clientOnlyForTarget(ctx, target, apply.DatabaseType, apply.Environment, apply.Database)
}

func (r *TargetRouter) clientOnlyForTarget(ctx context.Context, target, databaseType, environment, namespace string) (*targetClientGeneration, error) {
	gen, _, err := r.clientForTarget(ctx, target, databaseType, environment, namespace)
	return gen, err
}

// clientForTarget resolves a route and returns its current generation,
// acquired for one request; the caller must release it once the dispatch
// returns. A resolved connection identity that differs from the current
// generation's publishes a fresh generation and retires the prior one.
//
// The route is resolved twice on a miss. The first resolution decides
// whether the current generation serves the request; a miss then waits for
// the route's creation slot, and a build another request published while
// this one waited may have used a newer credential than this one resolved.
// Publishing from the first resolution would replace that generation with
// an older identity, so the build resolves again under the slot, when no
// other build can publish on the route, and it is the second resolution's
// identity that decides whether to reuse the published generation or build.
func (r *TargetRouter) clientForTarget(ctx context.Context, target, databaseType, environment, namespace string) (*targetClientGeneration, *inventory.Target, error) {
	if target == "" {
		return nil, nil, fmt.Errorf("target is required")
	}
	if namespace == "" {
		return nil, nil, fmt.Errorf("database is required for target %q", target)
	}

	resolved, err := r.resolveConnectableTarget(ctx, target, databaseType, environment)
	if err != nil {
		return nil, nil, err
	}
	key := cacheKeyForResolvedTarget(resolved, environment, namespace)
	gen, publish, err := r.acquireCurrentOrCreationSlot(ctx, key, connectionIdentityHash(resolved))
	if err != nil {
		return nil, nil, fmt.Errorf("route target %q database %q: %w", target, namespace, err)
	}
	if gen != nil {
		return gen, resolved, nil
	}

	resolved, err = r.resolveConnectableTarget(ctx, target, databaseType, environment)
	if err != nil {
		publish.done()
		return nil, nil, err
	}
	if rekeyed := cacheKeyForResolvedTarget(resolved, environment, namespace); rekeyed != key {
		publish.done()
		return nil, nil, fmt.Errorf("route target %q database %q: resolver changed the route between resolutions (type %q → %q, target %q → %q)",
			target, namespace, key.databaseType, rekeyed.databaseType, key.target, rekeyed.target)
	}
	dsnHash := connectionIdentityHash(resolved)
	if gen = r.acquireCurrent(key, dsnHash); gen != nil {
		publish.done()
		r.logger.Debug("target router: a concurrent build published the connection identity this request resolved; reusing it",
			"target", resolved.Target, "database_type", resolved.DatabaseType, "environment", environment, "database", namespace, "dsn_hash", dsnHash)
		return gen, resolved, nil
	}

	client, err := r.factory(LocalConfig{
		Database:        namespace,
		Type:            resolved.DatabaseType,
		TargetDSN:       resolved.DSN,
		Metadata:        maps.Clone(resolved.Metadata),
		SchemaOverrides: maps.Clone(resolved.SchemaOverrides),
		TableOwner:      resolved.TableOwner,
	}, r.storage, r.logger)
	if err != nil {
		publish.done()
		return nil, nil, fmt.Errorf("create local client for target %q database %q: %w", target, namespace, err)
	}

	gen = &targetClientGeneration{key: key, dsnHash: dsnHash, client: client, owned: make(map[string]ownership)}

	r.mu.Lock()
	replaced := r.current[key]
	r.current[key] = gen
	gen.inflight++
	var replacedOwned int
	if replaced != nil {
		replacedOwned = len(replaced.owned)
		r.retiring[replaced] = struct{}{}
	}
	r.mu.Unlock()
	publish.done()

	if replaced == nil {
		return gen, resolved, nil
	}
	r.logger.Info("target router: connection identity changed; new work goes to a fresh client and the prior one retires once its applies settle",
		"target", resolved.Target,
		"database_type", resolved.DatabaseType,
		"environment", environment,
		"database", namespace,
		"old_dsn_hash", replaced.dsnHash,
		"new_dsn_hash", dsnHash,
		"retiring_owned_applies", replacedOwned,
	)
	metrics.RecordTargetClientEviction(ctx, resolved.DatabaseType, environment, "dsn_changed")
	// The replaced generation joined the retiring set above; the sweep closes
	// it now if it is idle, and with it any older generation whose applies
	// have finished since the rotation that retired it.
	r.sweepOwnership(ctx)
	return gen, resolved, nil
}

// creationSlot is the exclusive right to build and publish a client for one
// route. Requests that miss on the same route wait for it to finish, then
// re-check the published generation rather than building one of their own.
type creationSlot struct {
	router *TargetRouter
	key    targetClientKey
	built  chan struct{}
}

func (s creationSlot) done() {
	s.router.mu.Lock()
	delete(s.router.creating, s.key)
	s.router.mu.Unlock()
	close(s.built)
}

// resolveConnectableTarget resolves a route and fails closed on a nil or
// incomplete resolver result rather than building a client that surfaces a
// confusing connection error later. The causes stay separate so the error
// names the missing field, and neither the DSN nor secret values are logged —
// only field names.
func (r *TargetRouter) resolveConnectableTarget(ctx context.Context, target, databaseType, environment string) (*inventory.Target, error) {
	resolved, err := r.resolver.ResolveTarget(ctx, inventory.Request{Target: target, DatabaseType: databaseType, Environment: environment})
	if err != nil {
		return nil, err
	}
	if resolved == nil {
		return nil, fmt.Errorf("resolver returned no target for %q", target)
	}
	if resolved.Target == "" {
		return nil, fmt.Errorf("resolver returned a target with no identifier for %q", target)
	}
	if resolved.DatabaseType == "" {
		return nil, fmt.Errorf("resolver returned a target with no database type for %q", target)
	}
	if err := resolvedTargetConnectable(resolved); err != nil {
		return nil, fmt.Errorf("resolver returned an incomplete target for %q (type=%q): %w", target, resolved.DatabaseType, err)
	}
	return resolved, nil
}

// acquireCurrent returns the route's current generation, acquired, when it
// was opened with the given connection identity, and nil otherwise.
func (r *TargetRouter) acquireCurrent(key targetClientKey, dsnHash string) *targetClientGeneration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.acquireCurrentLocked(key, dsnHash)
}

// acquireCurrentLocked is acquireCurrent with r.mu held by the caller.
func (r *TargetRouter) acquireCurrentLocked(key targetClientKey, dsnHash string) *targetClientGeneration {
	gen := r.current[key]
	if gen == nil || gen.dsnHash != dsnHash {
		return nil
	}
	gen.inflight++
	return gen
}

// acquireCurrentOrCreationSlot returns the route's current generation,
// acquired, when it was opened with the resolved connection identity.
// Otherwise it returns the slot the caller must build and publish under,
// after waiting out any build already in progress on the route. Only one
// build runs per route at a time, so a slow build cannot publish over a
// newer generation another request published while it ran.
func (r *TargetRouter) acquireCurrentOrCreationSlot(ctx context.Context, key targetClientKey, dsnHash string) (*targetClientGeneration, creationSlot, error) {
	for {
		r.mu.Lock()
		if gen := r.acquireCurrentLocked(key, dsnHash); gen != nil {
			r.mu.Unlock()
			return gen, creationSlot{}, nil
		}
		inProgress := r.creating[key]
		if inProgress == nil {
			slot := creationSlot{router: r, key: key, built: make(chan struct{})}
			r.creating[key] = slot.built
			r.mu.Unlock()
			return nil, slot, nil
		}
		r.mu.Unlock()
		select {
		case <-inProgress:
		case <-ctx.Done():
			return nil, creationSlot{}, fmt.Errorf("wait for a concurrent client build: %w", ctx.Err())
		}
	}
}

// release ends one request's hold on a generation. A retiring generation
// that no longer serves a request and owns no apply is closed here.
func (r *TargetRouter) release(gen *targetClientGeneration) {
	r.mu.Lock()
	gen.inflight--
	closeNow := r.retireIfIdleLocked(gen)
	r.mu.Unlock()
	if closeNow {
		r.closeGeneration(gen)
	}
}

// retireIfIdleLocked removes a retiring, idle generation from the retiring
// set and reports whether the caller must close it. Membership in the set is
// what makes a generation closable, so a generation is handed out for closing
// at most once. The caller holds r.mu.
func (r *TargetRouter) retireIfIdleLocked(gen *targetClientGeneration) bool {
	if _, retiring := r.retiring[gen]; !retiring || !gen.idle() {
		return false
	}
	delete(r.retiring, gen)
	return true
}

func (r *TargetRouter) closeGeneration(gen *targetClientGeneration) {
	if err := gen.client.Close(); err != nil {
		r.logger.Warn("target router: failed to close retired client generation",
			"target", gen.key.target,
			"database_type", gen.key.databaseType,
			"environment", gen.key.environment,
			"database", gen.key.database,
			"dsn_hash", gen.dsnHash,
			"error", err)
	}
}

// recordDispatch marks gen as the generation that queued an apply, unless a
// generation already owns it. An apply has one owner for as long as it is not
// terminal, and a re-dispatch that adopted an apply already queued or driving
// elsewhere lands on whichever generation is current, so acceptance never
// moves ownership off the generation that has it.
func (r *TargetRouter) recordDispatch(ctx context.Context, gen *targetClientGeneration, applyIdentifier string) {
	r.mu.Lock()
	if prior := r.applyOwners[applyIdentifier][gen.key.target]; prior != nil && prior != gen {
		r.mu.Unlock()
		r.logger.Debug("target router: apply already owned by another client generation; leaving ownership with it",
			"apply_id", applyIdentifier, "owner_dsn_hash", prior.dsnHash, "requested_dsn_hash", gen.dsnHash)
		return
	}
	if _, owned := gen.owned[applyIdentifier]; !owned {
		gen.owned[applyIdentifier] = ownershipQueued
		r.setOwnerLocked(applyIdentifier, gen)
	}
	sweep := r.sweepDueLocked()
	r.mu.Unlock()
	if sweep {
		r.sweepOwnership(ctx)
	}
}

// sweepDueLocked reports whether the ownership map has grown to the size at
// which the next sweep runs. The caller holds r.mu.
func (r *TargetRouter) sweepDueLocked() bool {
	return len(r.applyOwners) >= r.sweepAt
}

// ownerOf returns the generation driving a stored apply, acquired, or nil
// when no generation owns it. A terminal apply releases its owner: nothing is
// driving it any more, so a later resume of a stopped apply goes to the
// current generation and its connection identity.
func (r *TargetRouter) ownerOf(apply *storage.Apply) *targetClientGeneration {
	r.mu.Lock()
	owner := r.routeOwnerLocked(apply)
	if owner == nil {
		r.mu.Unlock()
		return nil
	}
	if !state.IsTerminalApplyState(apply.State) {
		owner.inflight++
		r.mu.Unlock()
		return owner
	}
	closeOwner := r.releaseOwnershipLocked(owner, apply.ApplyIdentifier)
	r.mu.Unlock()
	r.logger.Debug("target router: apply is terminal; its client generation no longer owns it",
		append(apply.LogAttrs(), "dsn_hash", owner.dsnHash)...)
	if closeOwner {
		r.closeGeneration(owner)
	}
	return nil
}

// routeOwnerLocked returns the generation that owns the share of a stored
// apply its route target drives, or nil when none does. A drive scoped to one
// target of a deployment that addresses several (see operationScopedApply)
// names that target, and is only ever handed that target's generation: a
// sibling target's generation connects to a different database. An apply that
// names no target predates target routing and has at most one owner, which is
// returned. The caller holds r.mu.
func (r *TargetRouter) routeOwnerLocked(apply *storage.Apply) *targetClientGeneration {
	owners := r.applyOwners[apply.ApplyIdentifier]
	if target := apply.GetOptions().Target; target != "" {
		return owners[target]
	}
	if len(owners) > 1 {
		r.logger.Warn("target router: apply names no target but more than one target's client generation owns it; routing it by its stored plan instead of picking one",
			append(apply.LogAttrs(), "owner_count", len(owners))...)
		return nil
	}
	for _, owner := range owners {
		return owner
	}
	return nil
}

// setOwnerLocked records gen as the owner of its route target's share of an
// apply. The caller holds r.mu.
func (r *TargetRouter) setOwnerLocked(applyIdentifier string, gen *targetClientGeneration) {
	owners := r.applyOwners[applyIdentifier]
	if owners == nil {
		owners = make(map[string]*targetClientGeneration, 1)
		r.applyOwners[applyIdentifier] = owners
	}
	owners[gen.key.target] = gen
}

// releaseOwnershipLocked drops an apply from its owner and reports whether
// the owner must now be closed. Only the owner's own target share is dropped:
// a sibling target of the same apply keeps its owner. The caller holds r.mu.
func (r *TargetRouter) releaseOwnershipLocked(owner *targetClientGeneration, applyIdentifier string) bool {
	delete(owner.owned, applyIdentifier)
	if owners := r.applyOwners[applyIdentifier]; owners[owner.key.target] == owner {
		delete(owners, owner.key.target)
		if len(owners) == 0 {
			delete(r.applyOwners, applyIdentifier)
		}
	}
	return r.retireIfIdleLocked(owner)
}

// sweepOwnership closes retiring generations that are idle and releases, from
// every generation, the applies that have since reached a terminal state.
// Ownership is otherwise released only when a request for the apply arrives,
// so without the sweep a rotation would leave an old generation open for
// long-finished applies until one did, and a current generation would keep
// an entry for every apply it ever drove. It runs on every rotation and
// whenever the ownership map reaches its next size threshold. One storage
// read lists every apply still in progress, so the cost does not grow with
// the number owned. A storage error keeps the ownership: closing a generation
// that may still be driving an apply is the failure this bookkeeping exists
// to prevent.
func (r *TargetRouter) sweepOwnership(ctx context.Context) {
	r.mu.Lock()
	var toClose []*targetClientGeneration
	for gen := range r.retiring {
		if r.retireIfIdleLocked(gen) {
			toClose = append(toClose, gen)
		}
	}
	owned := len(r.applyOwners)
	r.mu.Unlock()
	for _, gen := range toClose {
		r.closeGeneration(gen)
	}
	if owned == 0 {
		return
	}

	applies := r.storage.Applies()
	if applies == nil {
		r.logger.Warn("target router: apply store unavailable; client generations keep their applies until a request for one arrives")
		r.deferNextSweep(owned)
		return
	}
	inProgress, err := applies.GetInProgress(ctx)
	if err != nil {
		r.logger.Warn("target router: failed to list in-progress applies while sweeping client generations; keeping every owner open", "error", err)
		r.deferNextSweep(owned)
		return
	}
	active := make(map[string]struct{}, len(inProgress))
	for _, apply := range inProgress {
		active[apply.ApplyIdentifier] = struct{}{}
	}

	r.mu.Lock()
	var settled []*targetClientGeneration
	released := 0
	for applyIdentifier, owners := range r.applyOwners {
		if _, driving := active[applyIdentifier]; driving {
			continue
		}
		released++
		for _, owner := range owners {
			if r.releaseOwnershipLocked(owner, applyIdentifier) {
				settled = append(settled, owner)
			}
		}
	}
	r.setNextSweepLocked(len(r.applyOwners))
	r.mu.Unlock()
	if released > 0 {
		r.logger.Debug("target router: released client generation ownership of applies no longer in progress", "released", released)
	}
	for _, gen := range settled {
		r.closeGeneration(gen)
	}
}

// deferNextSweep schedules the next size-triggered sweep from the ownership
// map's size when a sweep could not read storage, so a storage outage does
// not turn every dispatch into another failed read.
func (r *TargetRouter) deferNextSweep(owned int) {
	r.mu.Lock()
	r.setNextSweepLocked(owned)
	r.mu.Unlock()
}

// setNextSweepLocked arms the next size-triggered sweep for when the
// ownership map has doubled from owned, so a route with many applies in
// progress is not swept on every dispatch. The caller holds r.mu.
func (r *TargetRouter) setNextSweepLocked(owned int) {
	r.sweepAt = max(minimumSweepThreshold, 2*owned)
}

func (r *TargetRouter) planTargetForStoredApply(ctx context.Context, apply *storage.Apply) (string, error) {
	if apply.PlanID > 0 && r.storage.Plans() != nil {
		plan, err := r.storage.Plans().GetByID(ctx, apply.PlanID)
		if err != nil {
			return "", fmt.Errorf("load plan %d for apply %q target routing: %w", apply.PlanID, apply.ApplyIdentifier, err)
		}
		if plan != nil && plan.Target != "" {
			return plan.Target, nil
		}
	}
	r.logger.Debug("target router: stored apply missing plan-time target; falling back to apply database",
		"apply_id", apply.ApplyIdentifier,
		"database", apply.Database,
		"environment", apply.Environment)
	return apply.Database, nil
}

func (r *TargetRouter) attachObserver(client Client, applyID int64) {
	r.mu.Lock()
	observer := r.activeObservers[applyID]
	r.mu.Unlock()
	if observer != nil {
		client.SetObserver(applyID, observer)
	}
}

func (r *TargetRouter) takePendingObserver(key targetClientKey) ProgressObserver {
	r.mu.Lock()
	defer r.mu.Unlock()
	observer := r.pendingObservers[key]
	delete(r.pendingObservers, key)
	if observer != nil {
		return observer
	}
	targetAndRouteKey := targetClientKey{target: key.target, databaseType: key.databaseType, environment: key.environment}
	observer = r.pendingObservers[targetAndRouteKey]
	delete(r.pendingObservers, targetAndRouteKey)
	if observer != nil {
		return observer
	}
	targetOnlyKey := targetClientKey{target: key.target}
	observer = r.pendingObservers[targetOnlyKey]
	delete(r.pendingObservers, targetOnlyKey)
	return observer
}

func cacheKeyForTargetRequest(req inventory.Request) targetClientKey {
	return targetClientKey{target: req.Target, databaseType: req.DatabaseType, environment: req.Environment}
}

// resolvedTargetConnectable verifies a resolved target carries enough to open a
// connection for its engine. Vitess reaches the database through the PlanetScale
// API using metadata (organization, service token, API URL) and carries no DSN;
// every other engine connects via a DSN.
func resolvedTargetConnectable(resolved *inventory.Target) error {
	if resolved.DatabaseType == storage.DatabaseTypeVitess {
		for _, key := range []string{
			inventory.MetadataOrganization,
			inventory.MetadataTokenName,
			inventory.MetadataTokenValue,
			inventory.MetadataAPIURL,
		} {
			if resolved.Metadata[key] == "" {
				return fmt.Errorf("missing %q metadata", key)
			}
		}
		return nil
	}
	if resolved.DSN == "" {
		return fmt.Errorf("missing DSN")
	}
	return nil
}

func cacheKeyForResolvedTarget(target *inventory.Target, environment, namespace string) targetClientKey {
	return targetClientKey{target: target.Target, databaseType: target.DatabaseType, environment: environment, database: namespace}
}

func targetOrDatabase(target, database string) string {
	if target != "" {
		return target
	}
	return database
}
