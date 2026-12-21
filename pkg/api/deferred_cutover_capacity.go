package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// DeferredCutoverCapacityError is apply creation refusing an apply started
// with --defer-cutover that would keep more drivers waiting at its cutover at
// once than it can have. Each operation waiting at a deferred cutover keeps its
// driver until an operator cuts it over, and the cutover is accepted only once
// every one of them waits, so an apply that cannot have them all waiting holds
// its drivers with nothing cut over until the waiting-for-cutover timeout. The
// message names only the database, environment and counts, so a caller may
// show it as is.
type DeferredCutoverCapacityError struct {
	Database    string
	Environment string
	// Deployment is set when the refusal is about a deployment whose
	// operators run its operations on another plane: the counts are then that
	// deployment's operations and that plane's drivers and cap.
	Deployment string
	// Unreported is set when Deployment does not report its drivers, which a
	// deployment running an older SchemaBot does not.
	Unreported bool
	// Operations is how many operations the refused apply would hold at its
	// cutover at once.
	Operations int
	// Drivers is how many drivers across every live server can run the apply's
	// operations: each server's drivers but the one it keeps for other work
	// (reservedDriverID).
	Drivers int
	// LiveServers is how many servers' operators reported their drivers
	// within the live window.
	LiveServers int
	// PerApplyCap is the server's max_drivers_per_apply, set only when the
	// apply would hold more operations at once than it. A waiting operation
	// keeps counting against the cap, so the operations past it could never
	// start while the first ones wait.
	PerApplyCap int
}

// ExceedsPerApplyCap reports whether the apply would hold more operations at
// once than max_drivers_per_apply lets one apply run.
func (e *DeferredCutoverCapacityError) ExceedsPerApplyCap() bool {
	return e.PerApplyCap > 0 && e.Operations > e.PerApplyCap
}

// NoLiveServers reports whether no server has reported its drivers within the
// live window, so the fleet's drivers are not known yet.
func (e *DeferredCutoverCapacityError) NoLiveServers() bool {
	return !e.Unreported && !e.ExceedsPerApplyCap() && e.LiveServers == 0
}

// Transient reports whether the refusal can clear without changing the
// request: only a server reporting its drivers can. An apply wider than
// max_drivers_per_apply, or than the fleet's drivers, is refused again on
// every retry.
func (e *DeferredCutoverCapacityError) Transient() bool {
	return e.NoLiveServers()
}

func (e *DeferredCutoverCapacityError) Error() string {
	if e.Deployment != "" {
		return e.deploymentError()
	}
	switch {
	case e.ExceedsPerApplyCap():
		return fmt.Sprintf("%s/%s can't defer its cutover because it would keep %d drivers waiting for the cutover, and one apply can use at most %d (max_drivers_per_apply). To defer it, raise max_drivers_per_apply to %d. Otherwise apply without --defer-cutover",
			e.Database, e.Environment, e.Operations, e.PerApplyCap, e.Operations)
	case e.NoLiveServers():
		return fmt.Sprintf("%s/%s can't defer its cutover because no SchemaBot server running drivers has checked in during the last %s. Apply again once SchemaBot's drivers are running, or apply without --defer-cutover",
			e.Database, e.Environment, LiveWindowText())
	default:
		return fmt.Sprintf("%s/%s can't defer its cutover because it would keep %d drivers waiting for the cutover, and SchemaBot's servers have %d drivers that can wait. To defer it, give the servers %d more by raising drivers or running more servers. Otherwise apply without --defer-cutover",
			e.Database, e.Environment, e.Operations, e.Drivers, e.Operations-e.Drivers)
	}
}

func (e *DeferredCutoverCapacityError) deploymentError() string {
	switch {
	case e.Unreported:
		return fmt.Sprintf("%s/%s can't defer its cutover because the %s deployment doesn't report its drivers. To defer it, upgrade SchemaBot there. Otherwise apply without --defer-cutover",
			e.Database, e.Environment, e.Deployment)
	case e.ExceedsPerApplyCap():
		return fmt.Sprintf("%s/%s can't defer its cutover because it would keep %d drivers waiting for the cutover on the %s deployment, and one apply can use at most %d there (max_drivers_per_apply). To defer it, raise max_drivers_per_apply on that deployment to %d. Otherwise apply without --defer-cutover",
			e.Database, e.Environment, e.Operations, e.Deployment, e.PerApplyCap, e.Operations)
	case e.NoLiveServers():
		return fmt.Sprintf("%s/%s can't defer its cutover because no SchemaBot server running drivers on the %s deployment has checked in during the last %s. Apply again once its drivers are running, or apply without --defer-cutover",
			e.Database, e.Environment, e.Deployment, LiveWindowText())
	default:
		return fmt.Sprintf("%s/%s can't defer its cutover because it would keep %d drivers waiting for the cutover on the %s deployment, and its servers have %d drivers that can wait. To defer it, give that deployment's servers %d more by raising drivers or running more servers. Otherwise apply without --defer-cutover",
			e.Database, e.Environment, e.Operations, e.Deployment, e.Drivers, e.Operations-e.Drivers)
	}
}

// deferredCutoverRefusalStatus is the HTTP status of a deferred cutover
// refusal: a conflict with the plane's current state when it can clear on its
// own, and an unprocessable request otherwise.
func deferredCutoverRefusalStatus(refused *DeferredCutoverCapacityError) int {
	if refused.Transient() {
		return http.StatusConflict
	}
	return http.StatusUnprocessableEntity
}

// LiveWindowText names storage.DriverPoolLiveWindow for a sentence ending
// "during the last ...".
func LiveWindowText() string {
	if storage.DriverPoolLiveWindow == time.Minute {
		return "minute"
	}
	return storage.DriverPoolLiveWindow.String()
}

// resolvedDrivers is this server's driver count: the configured Drivers, or
// DefaultDrivers when unset.
func (c *ServerConfig) resolvedDrivers() int {
	if c.Drivers > 0 {
		return c.Drivers
	}
	return DefaultDrivers
}

// deferredCutoverWidth counts the most operations an apply's groups would
// hold at a deferred cutover at once (storage.DeferredCutoverHeldAtOnce).
func deferredCutoverWidth(groups []*storage.ApplyOperationWithTasks) int {
	ops := make([]*storage.ApplyOperation, 0, len(groups))
	for _, group := range groups {
		ops = append(ops, group.Operation)
	}
	return storage.DeferredCutoverHeldAtOnce(ops)
}

// deferredCutoverCapacityRefusal refuses a deferred apply that would hold two
// or more operations at once when it would hold more of them than
// max_drivers_per_apply, or than the drivers of every live server can run. It
// returns nil when the apply fits. A deferred apply of one operation is never
// refused: its one cutover command reaches all of it as soon as it waits.
//
// A deployment whose operators run its operations on another plane holds one
// of that plane's drivers for each of them too, so each such deployment is
// checked the same way against its own plane (deferredCutoverDataPlaneRefusal).
//
// Only the apply's own width is checked. Other applies, deferred or not, use
// drivers the way any busy fleet does, and an operation waits for a free one.
// The one driver each server keeps for other work (reservedDriverID) is why
// deferred applies together can never leave every driver waiting on a person.
func (s *Service) deferredCutoverCapacityRefusal(ctx context.Context, plan *storage.Plan, environment, applyIdentifier, caller string, groups []*storage.ApplyOperationWithTasks) (*DeferredCutoverCapacityError, error) {
	operations := deferredCutoverWidth(groups)
	if operations <= 1 {
		return nil, nil
	}
	refusal := func(refused *DeferredCutoverCapacityError, reason string) *DeferredCutoverCapacityError {
		s.logger.Warn("apply rejected: "+reason,
			"plan_id", plan.PlanIdentifier, "apply_id", applyIdentifier, "database", plan.Database,
			"database_type", plan.DatabaseType, "environment", environment, "caller", caller,
			"operations", operations, "max_drivers_per_apply", refused.PerApplyCap,
			"drivers", refused.Drivers, "live_servers", refused.LiveServers)
		refused.Database = plan.Database
		refused.Environment = environment
		refused.Operations = operations
		return refused
	}
	perApplyCap := s.config.OperationsAtOnce()
	if operations > perApplyCap {
		return refusal(&DeferredCutoverCapacityError{PerApplyCap: perApplyCap},
			"deferred cutover would keep more drivers waiting at once than max_drivers_per_apply gives one apply"), nil
	}
	servers, err := s.storage.DriverPools().ListLive(ctx)
	if err != nil {
		return nil, fmt.Errorf("read live driver pools to admit deferred cutover of %s/%s: %w", plan.Database, environment, err)
	}
	drivers := 0
	for _, server := range servers {
		drivers += storage.DeferredCutoverDrivers(server.Drivers)
	}
	if len(servers) == 0 {
		return refusal(&DeferredCutoverCapacityError{},
			"deferred cutover cannot be admitted until a server reports its drivers"), nil
	}
	if operations > drivers {
		return refusal(&DeferredCutoverCapacityError{Drivers: drivers, LiveServers: len(servers)},
			"deferred cutover would keep more drivers waiting at once than the live servers' drivers can hold"), nil
	}
	return s.deferredCutoverDataPlaneRefusal(ctx, plan, environment, applyIdentifier, caller, groups)
}

// deferredCutoverDataPlaneRefusal checks each deployment of a deferred apply
// whose operators run its operations on another plane against that plane: the
// operations the apply would hold there at once must fit its
// max_drivers_per_apply and the drivers its live servers can keep waiting. A
// deployment that does not report its drivers is refused, since answering is
// also what says it runs the cutover of every operation a cutover command
// names. A
// report that cannot be read is returned as an error, so the apply is refused
// rather than admitted unchecked.
func (s *Service) deferredCutoverDataPlaneRefusal(ctx context.Context, plan *storage.Plan, environment, applyIdentifier, caller string, groups []*storage.ApplyOperationWithTasks) (*DeferredCutoverCapacityError, error) {
	byDeployment := make(map[string][]*storage.ApplyOperation)
	for _, group := range groups {
		byDeployment[group.Operation.Deployment] = append(byDeployment[group.Operation.Deployment], group.Operation)
	}
	for _, deployment := range slices.Sorted(maps.Keys(byDeployment)) {
		operations := storage.DeferredCutoverHeldAtOnce(byDeployment[deployment])
		if operations == 0 {
			continue
		}
		client, err := s.TernClient(deployment, environment)
		if err != nil {
			return nil, fmt.Errorf("resolve deployment %s/%s to check the deferred cutover of %s: %w", deployment, environment, plan.Database, err)
		}
		if !client.IsRemote() {
			s.logger.Debug("deferred cutover capacity: deployment runs on this plane's drivers, which are already checked",
				"plan_id", plan.PlanIdentifier, "apply_id", applyIdentifier, "database", plan.Database,
				"environment", environment, "deployment", deployment)
			continue
		}
		capacity, err := s.readDriverCapacity(ctx, client, slog.LevelWarn)
		if err != nil {
			return nil, fmt.Errorf("read driver capacity of deployment %s/%s to check the deferred cutover of %s: %w", deployment, environment, plan.Database, err)
		}
		refusal := func(refused *DeferredCutoverCapacityError, reason string) *DeferredCutoverCapacityError {
			s.logger.Warn("apply rejected: "+reason,
				"plan_id", plan.PlanIdentifier, "apply_id", applyIdentifier, "database", plan.Database,
				"database_type", plan.DatabaseType, "environment", environment, "caller", caller,
				"deployment", deployment, "operations", operations, "max_drivers_per_apply", refused.PerApplyCap,
				"drivers", refused.Drivers, "live_servers", refused.LiveServers)
			refused.Database = plan.Database
			refused.Environment = environment
			refused.Deployment = deployment
			refused.Operations = operations
			return refused
		}
		switch {
		case capacity == nil:
			return refusal(&DeferredCutoverCapacityError{Unreported: true},
				"deferred cutover needs a deployment that reports its drivers, and this one does not"), nil
		case capacity.MaxDriversPerApply <= 0:
			// A SchemaBot data plane always reports its resolved cap, so a
			// missing one is a deployment this check cannot reason about.
			return refusal(&DeferredCutoverCapacityError{Unreported: true},
				"deployment reported its drivers without its max_drivers_per_apply, so it is treated as not reporting them"), nil
		case operations > capacity.MaxDriversPerApply:
			return refusal(&DeferredCutoverCapacityError{PerApplyCap: capacity.MaxDriversPerApply},
				"deferred cutover would keep more drivers waiting on a deployment at once than its max_drivers_per_apply gives one apply"), nil
		case capacity.LiveServers == 0:
			return refusal(&DeferredCutoverCapacityError{},
				"deferred cutover cannot be checked until a server of the deployment reports its drivers"), nil
		case operations > capacity.DeferredCutoverDrivers:
			return refusal(&DeferredCutoverCapacityError{Drivers: capacity.DeferredCutoverDrivers, LiveServers: capacity.LiveServers},
				"deferred cutover would keep more drivers waiting on a deployment at once than its live servers run"), nil
		}
	}
	return nil, nil
}

// readDriverCapacity asks a remote deployment for the drivers its operators
// run, bounded like a health check. A client that cannot ask reports nothing,
// as an older deployment does, and is logged at unreadableLevel: a request
// that a missing answer refuses warns, and the periodic cap refresh, which
// would repeat the same line every tick, logs it at debug.
func (s *Service) readDriverCapacity(ctx context.Context, client tern.Client, unreadableLevel slog.Level) (*tern.DriverCapacity, error) {
	reader, ok := client.(tern.DriverCapacityReader)
	if !ok {
		s.logger.Log(ctx, unreadableLevel, "driver capacity: the remote deployment's client cannot read its drivers, so it is treated as not reporting them",
			"client_type", fmt.Sprintf("%T", client))
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, RemoteDeploymentHealthCheckTimeout)
	defer cancel()
	return reader.DriverCapacity(ctx)
}

// OperatorHeartbeatInterval is how often a running operator records its
// drivers in driver_pools. It is a quarter of
// storage.DriverPoolLiveWindow, so three heartbeats in a row can fail
// before the server's drivers stop counting toward deferred cutover admission.
const OperatorHeartbeatInterval = storage.DriverPoolLiveWindow / 4

// operatorHeartbeatTimeout bounds one driver pool heartbeat. The first one runs
// on the startup path, so a storage call that stops answering must not hold
// startup short of its shutdown handling; a heartbeat that times out is
// logged and retried on the next tick like any other failure.
const operatorHeartbeatTimeout = 5 * time.Second

// operatorDeregisterTimeout bounds the driver pool removal at operator shutdown.
// A removal that does not finish leaves the row to drop out of the live
// window on its own.
const operatorDeregisterTimeout = 5 * time.Second

// newDriverPoolServerID identifies one run of this process's operator. The
// process identity makes the row readable; the suffix keeps two operators in
// one process, and a restarted one, from sharing a row.
func newDriverPoolServerID() string {
	return storage.LeaseOwnerProcess() + "/operator-" + uuid.NewString()[:8]
}

// heartbeatDriverPool records this server's drivers in driver_pools. A
// failure is logged and left to the next heartbeat: until one lands, the
// server's drivers may drop out of the live count, which refuses wide
// deferred applies sooner rather than admitting more than can run.
func (s *Service) heartbeatDriverPool(ctx context.Context, server *storage.DriverPool) {
	timeout := s.operatorHeartbeatDeadline
	if timeout <= 0 {
		timeout = operatorHeartbeatTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := s.storage.DriverPools().Heartbeat(ctx, server); err != nil {
		s.logger.Warn("operator heartbeat failed; deferred cutover admission will not count this server's drivers once its last heartbeat leaves the live window",
			"server_id", server.ServerID, "drivers", server.Drivers,
			"live_window", storage.DriverPoolLiveWindow, "timeout", timeout, "error", err)
		return
	}
	if err := s.storage.DriverPools().PruneStale(ctx); err != nil {
		s.logger.Warn("driver pool prune failed; rows of stopped servers stay in the table until a later heartbeat prunes them, and are not counted toward deferred cutover admission",
			"server_id", server.ServerID, "retention", storage.DriverPoolRetention, "timeout", timeout, "error", err)
	}
}

// operatorHeartbeatLoop heartbeats server every interval until ctx ends. Once
// the claim gate closes the server takes no new work, so from then on it
// heartbeats the row with no drivers: its drivers stop counting at once, while
// the row stays live through the drain to say the draining drives honor the
// pending drops fence. A loop whose context ends before it sees the gate close
// still records the server with no drivers once before it returns, since
// StopOperator removes the row only after the drain.
func (s *Service) operatorHeartbeatLoop(ctx context.Context, stop <-chan struct{}, interval time.Duration, server *storage.DriverPool) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	counting := true
	for {
		select {
		case <-stop:
			server = s.stopCountingDrivers(ctx, server)
			counting = false
			// A nil channel never fires, so the loop keeps heartbeating the
			// row with no drivers until ctx ends.
			stop = nil
		case <-ctx.Done():
			s.logger.Debug("operator: heartbeat stopping", "server_id", server.ServerID, "error", ctx.Err())
			if counting {
				s.stopCountingDrivers(ctx, server)
			}
			return
		case <-ticker.C:
			s.heartbeatDriverPool(ctx, server)
		}
	}
}

// stopCountingDrivers records server with no drivers and returns that row for
// the heartbeat to keep writing. A server that stops claiming takes no new
// work, so its drivers stop counting at once, while its replacement's already
// count during a rollout. The row itself stays: its drives still hold their
// leases, and a live row is what says this process honors the pending drops
// fence. The heartbeat loop is the only writer of the row until StopOperator,
// so no heartbeat lands after this write and restores the count.
func (s *Service) stopCountingDrivers(ctx context.Context, server *storage.DriverPool) *storage.DriverPool {
	draining := *server
	draining.Drivers = 0
	timeout := s.operatorHeartbeatDeadline
	if timeout <= 0 {
		timeout = operatorHeartbeatTimeout
	}
	// StopOperator removes the row once the maintenance loops return or their
	// drain bound passes, so this write ends well inside that bound and cannot
	// land after the removal and bring the row back.
	timeout = min(timeout, monitorDrainTimeout/2)
	// The loop also ends when the drives' context is cancelled, so the write
	// must not end with it.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	if err := s.storage.DriverPools().Heartbeat(ctx, &draining); err != nil {
		s.logger.Warn("operator stopped claiming but could not stop counting its drivers; they keep counting toward deferred cutover admission until a later heartbeat records the server with no drivers or the operator stops",
			"server_id", server.ServerID, "drivers", server.Drivers, "timeout", timeout, "error", err)
		return &draining
	}
	s.logger.Info("operator stopped claiming, so its drivers no longer count toward deferred cutover admission",
		"server_id", server.ServerID, "drivers", server.Drivers)
	return &draining
}

// deregisterDriverPool removes this server's driver pool row at shutdown, so
// its drivers stop counting at once rather than when the live window lapses.
func (s *Service) deregisterDriverPool(serverID string) {
	ctx, cancel := context.WithTimeout(context.Background(), operatorDeregisterTimeout)
	defer cancel()
	if err := s.storage.DriverPools().Deregister(ctx, serverID); err != nil {
		s.logger.Warn("operator deregistration failed; this server's drivers keep counting toward deferred cutover admission until its last heartbeat leaves the live window",
			"server_id", serverID, "live_window", storage.DriverPoolLiveWindow, "error", err)
	}
}

// ErrNothingToDefer refuses --defer-cutover on an apply whose every target
// runs only direct-execution changes, which have no cutover to defer.
var ErrNothingToDefer = errors.New("every target runs only direct changes, so there is no cutover to defer")

// ErrDeferredCutoverCapacityUnverified marks a RefuseDeferredCutover error
// from the capacity check rather than from reading the targets' plans.
var ErrDeferredCutoverCapacityUnverified = errors.New("could not check deferred cutover capacity")

// RefuseDeferredCutover decides, before a person confirms it, whether an apply
// of plan that defers its cutover is refused: nil goes ahead, ErrNothingToDefer
// or a *DeferredCutoverCapacityError refuses, and any other error means it
// cannot tell. Apply creation checks capacity again.
func (s *Service) RefuseDeferredCutover(ctx context.Context, req ApplyRequest, plan *apitypes.PlanResponse, runsMemberWork bool) error {
	nothingToDefer, err := s.DeferCutoverHasNothingToDefer(ctx, plan, req.Environment, runsMemberWork)
	if err != nil {
		return fmt.Errorf("check whether --defer-cutover has a cutover to defer: %w", err)
	}
	if nothingToDefer {
		return ErrNothingToDefer
	}
	refused, err := s.capacityRefusalBeforeConfirm(ctx, req)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrDeferredCutoverCapacityUnverified, err)
	}
	if refused != nil {
		return refused
	}
	return nil
}

// DeferCutoverHasNothingToDefer reports whether --defer-cutover has nothing to
// act on in an apply: every target it runs carries only direct-execution
// changes, which have no cutover, and at least one carries a change. When the
// apply runs other targets' own plans, their plans are read too, since the
// primary plan speaks only for the primary target. When it does not, the
// primary plan alone decides: runsMemberWork is the same answer that decides
// whether the apply runs the other targets' plans, so a plan this check skips
// is one the apply does not run.
func (s *Service) DeferCutoverHasNothingToDefer(ctx context.Context, plan *apitypes.PlanResponse, environment string, runsMemberWork bool) (bool, error) {
	if !runsMemberWork {
		return plan.AllChangesDirect(), nil
	}
	stored, err := s.storage.Plans().Get(ctx, plan.PlanID)
	if err != nil {
		return false, fmt.Errorf("load primary target's plan %s: %w", plan.PlanID, err)
	}
	if stored == nil {
		return false, fmt.Errorf("primary target's plan %s was not stored", plan.PlanID)
	}
	members, err := s.MemberPlansForReviewRound(ctx, stored, environment)
	if err != nil {
		return false, fmt.Errorf("load member plans of round %s: %w", plan.PlanID, err)
	}
	return rolloutAllChangesDirect(plan, members), nil
}

// rolloutAllChangesDirect reports whether every target with work, the
// primary's included, runs only direct-execution changes, and at least one
// target has work. A target already at the desired schema runs nothing, so it
// neither carries a cutover nor counts as direct.
func rolloutAllChangesDirect(primary *apitypes.PlanResponse, members map[string]*storage.Plan) bool {
	direct := false
	if primary.HasChanges() {
		if !primary.AllChangesDirect() {
			return false
		}
		direct = true
	}
	for _, member := range members {
		if !member.HasWork() {
			continue
		}
		if !member.AllChangesDirect() {
			return false
		}
		direct = true
	}
	return direct
}

// capacityRefusalBeforeConfirm is RefuseDeferredCutover's capacity check. It
// returns nil when req does not defer the cutover or the apply fits.
func (s *Service) capacityRefusalBeforeConfirm(ctx context.Context, req ApplyRequest) (*DeferredCutoverCapacityError, error) {
	plan, err := s.storage.Plans().Get(ctx, req.PlanID)
	if errors.Is(err, storage.ErrPlanNotFound) {
		s.logger.Info("deferred cutover capacity not checked ahead of apply creation; the plan is not stored, which apply creation reports",
			"plan_id", req.PlanID, "environment", req.Environment, "error", err)
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("load plan %s to check deferred cutover capacity: %w", req.PlanID, err)
	}
	if plan == nil {
		s.logger.Info("deferred cutover capacity not checked ahead of apply creation; the plan is not stored, which apply creation reports",
			"plan_id", req.PlanID, "environment", req.Environment)
		return nil, nil
	}
	options := maps.Clone(req.Options)
	if options == nil {
		options = make(map[string]string)
	}
	options["target"] = plan.Target
	applyOpts := storage.ApplyOptionsFromMap(options)
	if !applyOpts.DeferCutover {
		return nil, nil
	}
	// The apply takes its shard narrowing from the plan, as createStoredApply
	// does, so the check counts only the named shards' operations.
	applyOpts.NarrowedToShards = storage.NormalizeShardNarrowing(plan.NarrowedToShards)
	groups, err := s.preflightApplyOperationGroups(ctx, plan, req, applyOpts)
	if err != nil {
		if _, ok := errors.AsType[*applyStorageError](err); ok {
			return nil, fmt.Errorf("build the operations of plan %s to check deferred cutover capacity: %w", req.PlanID, err)
		}
		// Apply creation refuses the same request with the refusal's own
		// message, which says more than a capacity check could.
		s.logger.Info("deferred cutover capacity not checked ahead of apply creation; apply creation refuses the request",
			"plan_id", plan.PlanIdentifier, "database", plan.Database, "database_type", plan.DatabaseType,
			"environment", req.Environment, "error", err)
		return nil, nil
	}
	return s.deferredCutoverCapacityRefusal(ctx, plan, req.Environment, "", resolveCaller(ctx, req.Caller), groups)
}

// preflightApplyOperationGroups builds the operations an apply of plan would
// create, the way createStoredApply builds them, without creating anything.
func (s *Service) preflightApplyOperationGroups(ctx context.Context, plan *storage.Plan, req ApplyRequest, applyOpts storage.ApplyOptions) ([]*storage.ApplyOperationWithTasks, error) {
	directExecution, err := s.applyDirectExecution(plan, req.Environment)
	if err != nil {
		return nil, err
	}
	applyOpts.DirectExecution = directExecution
	targets, _, err := s.applyTargets(plan, req)
	if err != nil {
		return nil, err
	}
	members, err := s.resolveApplyMembers(ctx, plan, req.Environment, targets)
	if err != nil {
		return nil, err
	}
	groups, _, err := buildApplyOperationGroups(plan, applyTaskChanges(plan), members, req.Environment, applyOpts,
		s.config.CutoverPolicyFor(plan.Database, req.Environment), s.config.OnFailure(plan.Database, req.Environment), time.Now())
	return groups, err
}
