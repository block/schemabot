package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/block/schemabot/pkg/drain"
	"github.com/block/schemabot/pkg/metrics"
	"github.com/block/schemabot/pkg/panicsafe"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// Operator constants.
const (
	// OperatorPollInterval is the default interval for polling applies that need attention.
	OperatorPollInterval = 10 * time.Second

	// ApplyOperationHeartbeatInterval bounds how often the operation-row
	// heartbeat fires while ResumeApply runs. It is kept safely below
	// storage.ApplyLeaseStaleAfter so that a large (or misconfigured) operator
	// poll interval cannot let apply_operations.updated_at go stale and allow a
	// peer driver to re-claim the operation mid-resume. The effective cadence
	// is min(operatorPollInterval, ApplyOperationHeartbeatInterval).
	ApplyOperationHeartbeatInterval = 10 * time.Second

	// DefaultDrivers is the number of concurrent operator drivers
	// when not configured via drivers in the server config.
	DefaultDrivers = 4

	// ApplyClaimLogTimeout bounds the best-effort apply-log append recording an
	// operator claim, so a slow or hung storage layer cannot delay the resume
	// the claim is about to drive.
	ApplyClaimLogTimeout = 5 * time.Second

	// finishedClaimReleaseTimeout bounds the lease clear a drive performs on its
	// way out. It runs detached from the driver context, so the bound is what
	// keeps a hung storage layer from holding the drive open.
	finishedClaimReleaseTimeout = 5 * time.Second
)

// StartOperator starts the background operator driver pool.
//
// Operator drivers claim apply work from storage so one server can make
// progress across independent databases and environments concurrently. This
// includes queued applies, crash recovery for applies with stale heartbeats,
// and retry recovery for transient engine failures.
//
// Launches N concurrent drivers (configured via drivers in config).
// Each driver independently claims applies using FOR UPDATE SKIP LOCKED.
// Call StopOperator to gracefully stop.
func (s *Service) StartOperator(ctx context.Context) {
	s.operatorMu.Lock()
	if s.stopRecovery != nil {
		s.operatorMu.Unlock()
		s.logger.Info("operator already running")
		return
	}

	driverCount := s.config.resolvedDrivers()

	stop := make(chan struct{})
	wake := make(chan struct{}, driverCount)
	var reservedWake chan struct{}
	if storage.DeferredCutoverDrivers(driverCount) < driverCount {
		reservedWake = make(chan struct{}, 1)
	}
	driverCtx, cancel := tern.NewOperatorContext(ctx)
	reaperEvery := s.strandedReaperEvery
	if reaperEvery <= 0 {
		reaperEvery = StrandedReaperInterval
	}
	expiryEvery := s.retryableExpiryEvery
	if expiryEvery <= 0 {
		expiryEvery = RetryableExpiryInterval
	}
	s.stopRecovery = stop
	s.cancelRecovery = cancel
	s.operatorWake = wake
	s.reservedDriverWake = reservedWake
	s.claimingStopped = false
	s.operatorDrivers.Store(int64(driverCount))
	server := &storage.DriverPool{
		ServerID: newDriverPoolServerID(),
		Drivers:  driverCount,
		// This release's drivers move a dropped table only under the server
		// lock and rename nothing once a settle fenced its drop, so a data
		// plane reports its moves honor the fence while every live operator
		// says so.
		MovesHonorPendingDropFence: true,
	}
	s.driverPoolServerID = server.ServerID
	heartbeatEvery := s.operatorHeartbeatEvery
	if heartbeatEvery <= 0 {
		heartbeatEvery = OperatorHeartbeatInterval
	}
	s.operatorMu.Unlock()

	// Register before any driver claims, so a deferred apply created as this
	// server starts is admitted against drivers that are about to run.
	s.heartbeatDriverPool(driverCtx, server)

	// Read every remote deployment's cap before any driver claims, so the
	// first claims after a restart already hold each deployment to it. The
	// refresh has one overall timeout, so a deployment that does not answer
	// delays startup by that bound at most, not by one per deployment.
	s.refreshDataPlaneDriverCaps(driverCtx)

	// Seed both occupancy gauges before any driver claims so the pool's
	// capacity is visible from startup: pool size minus busy, summed across
	// processes, is the claim capacity that remains.
	metrics.RecordOperatorDriverPoolSize(ctx, int64(driverCount))
	metrics.RecordOperatorDriversBusy(ctx, s.driversBusy.Load())

	for i := range driverCount {
		driverID := i
		driverWake := driverWakeChannel(driverID, wake, reservedWake)
		s.recoveryWg.Go(func() {
			s.operatorDriver(driverCtx, driverID, stop, driverWake)
		})
	}

	// The reaper is maintenance, not claim work, so it runs outside the driver
	// pool on cadences of its own. It shares the driver lifecycle: one goroutine
	// per pass per process, stopped by StopOperator.
	s.maintenanceWg.Go(func() {
		s.reaperLoop(driverCtx, stop, reaperEvery, "stranded rows", s.runStrandedReaperPass)
	})
	s.maintenanceWg.Go(func() {
		s.reaperLoop(driverCtx, stop, expiryEvery, "retryable expiry", s.runRetryableExpiryPass)
	})
	s.maintenanceWg.Go(func() {
		s.reaperLoop(driverCtx, stop, expiryEvery, "ended operation", s.runEndedOperationPass)
	})
	s.maintenanceWg.Go(func() {
		s.reaperLoop(driverCtx, stop, ArtifactReleaseRetryInterval, "artifact release retry", s.runArtifactReleasePass)
	})
	s.maintenanceWg.Go(func() {
		s.operatorHeartbeatLoop(driverCtx, stop, heartbeatEvery, server)
	})
	s.maintenanceWg.Go(func() {
		s.reaperLoop(driverCtx, stop, DataPlaneDriverCapInterval, "data plane driver caps", s.refreshDataPlaneDriverCaps)
	})
	if pass, ok := s.branchReconcilePass(); ok {
		s.maintenanceWg.Go(func() {
			s.reaperLoop(driverCtx, stop, BranchReconcileInterval, "branch reconcile", pass)
		})
	}
	if pass, interval, ok := s.storageRetentionPass(); ok {
		s.maintenanceWg.Go(func() {
			s.reaperLoop(driverCtx, stop, interval, "storage retention", pass)
		})
	}

	// The fan-out cap only means something relative to the pool it bounds, and
	// an operator asking "why is my sharded apply only running two shards?" has
	// no other way to read the effective value — an omitted config key resolves
	// to the default in storage. Log the resolved cap beside the pool size.
	s.logger.Info("operator started",
		"drivers", driverCount,
		"deferred_cutover_drivers", storage.DeferredCutoverDrivers(driverCount),
		"server_id", server.ServerID,
		"heartbeat_interval", heartbeatEvery,
		"max_drivers_per_apply", s.config.OperationsAtOnce(),
		"interval", s.operatorPollInterval,
		"stranded_reaper_interval", reaperEvery,
		"retryable_expiry_interval", expiryEvery)
}

// driverDrainTimeout bounds how long StopOperator waits for the cancelled
// drives to return. A drive inside a cooperative wait returns as soon as its
// context ends, so the drain is normally over in well under this; the bound is
// for the drive that does not return at all, blocked in a call that takes no
// context or in an engine that does not stop when asked.
//
// Waiting longer than this does not make such an apply safer. Its lease stops
// being renewed the moment this process stops driving it, and a peer's stranded
// reaper reclaims it once the lease expires — so the only thing an unbounded
// wait buys is a process that cannot exit, which is what delays the reclaim it
// is waiting for. The value is well inside a typical termination grace period,
// leaving room for the rest of the shutdown path.
const driverDrainTimeout = 10 * time.Second

// logAbandonedDrives records the claims left registered by drives that did not
// return within driverDrainTimeout, naming each apply and operation so an
// operator can tell which work this process walked away from and which peer
// picked it up.
func (s *Service) logAbandonedDrives() {
	applies := s.heldClaimsSnapshot()
	operations := s.heldOperationClaimsSnapshot()

	s.logger.Error("drivers did not return within the shutdown drain; their claims are left to expire rather than released, and a peer's stranded reaper reclaims the work once the lease does",
		"drain_timeout", driverDrainTimeout,
		"abandoned_applies", len(applies),
		"abandoned_operations", len(operations))

	for _, claim := range applies {
		s.logger.Error("abandoned an apply whose driver did not return", append(claim.logAttrs, "deployment", claim.deployment)...)
	}
	for _, claim := range operations {
		s.logger.Error("abandoned an apply operation whose driver did not return", append(claim.logAttrs, "operation_deployment", claim.deployment)...)
	}
}

// StopClaiming closes the operator's claim gate without ending its drives. Idle
// drivers return and the reaper passes stop, so this process claims no new
// apply from here on, while every drive already in flight keeps running, and
// its lease renewed, until StopOperator brings it down and hands its claim back.
//
// A process that has been told to shut down calls this at the signal, ahead of
// the listener drains that run before StopOperator. Without it an idle driver
// on the terminating process can claim a pending apply during those drains and
// start its engine, only for StopOperator to halt it seconds later and hand it
// to a peer, which restarts the schema change from its checkpoint. Safe to call
// multiple times, and StopOperator calls it first.
func (s *Service) StopClaiming() {
	s.operatorMu.Lock()
	defer s.operatorMu.Unlock()
	s.stopClaimingLocked()
}

// stopClaimingLocked closes the claim gate at most once per StartOperator. The
// caller holds operatorMu.
func (s *Service) stopClaimingLocked() {
	if s.stopRecovery == nil || s.claimingStopped {
		return
	}
	s.claimingStopped = true
	close(s.stopRecovery)
	s.logger.Info("operator stopped claiming new applies; in-flight drives continue until the operator stops")
}

// StopOperator stops the background operator and waits for all drivers to
// finish, up to driverDrainTimeout. Safe to call multiple times.
//
// The stages after the drain — halting engines, collecting claims, handing them
// back — all assume no drive is still running, so a drain that times out stops
// there rather than running them against a live drive. What it gives up is
// releasing the claims promptly; the claims then go stale on their own and are
// reclaimed the way any lease whose holder disappeared is.
//
// Only the drives decide that. The reaper passes stop on the same signal but
// hold nothing those stages touch, so they are waited on separately and a
// reaper that overruns its own bound does not hold the drives' cleanup hostage.
func (s *Service) StopOperator() {
	s.operatorMu.Lock()
	if s.stopRecovery == nil {
		s.operatorMu.Unlock()
		return
	}
	// Stop claiming first, so no driver picks up new work while the in-flight
	// drives are being brought down. The gate may already be closed by
	// StopClaiming at the shutdown signal.
	s.stopClaimingLocked()
	cancel := s.cancelRecovery
	serverID := s.driverPoolServerID
	s.stopRecovery = nil
	s.cancelRecovery = nil
	s.operatorWake = nil
	s.reservedDriverWake = nil
	s.driverPoolServerID = ""
	s.operatorMu.Unlock()

	// From here on a drive that returns leaves its claim registered. A drive
	// already past its stop-channel check can still take a claim after this
	// point, and a claim that registered and deregistered inside the shutdown
	// would otherwise be in neither the map nor any snapshot — handed back by
	// nobody, and idle for the whole staleness window.
	s.beginClaimDrain()

	// End the in-flight drives. A drive inside a claim only observes its
	// context, so cancelling it is what returns it; it exits leaving its apply
	// active for another driver rather than recording an operator stop.
	if cancel != nil {
		cancel()
	}
	drivesReturned := drain.Wait(&s.recoveryWg, driverDrainTimeout)
	if !drivesReturned {
		s.logAbandonedDrives()
	}

	// The reaper passes hold no claim and drive nothing, so the stages below have
	// nothing to run against one that is still going. Wait for them apart from
	// the drives, and let a reaper that does not return cost only its own bound:
	// deciding the drives' fate on a stuck maintenance pass would leave this
	// process's engines copying and its healthy claims to expire for nothing.
	s.drainMonitor(&s.maintenanceWg, "operator_reapers")

	// The drives are gone or abandoned to peers either way, so this server's
	// drivers no longer run deferred work. The heartbeat has stopped with the
	// other maintenance loops; removing the row stops them counting now
	// rather than once the live window lapses.
	s.deregisterDriverPool(serverID)

	if !drivesReturned {
		return
	}

	// A drive returning does not stop the engine it started. An engine that runs
	// its schema change in this process keeps copying and keeps the target's
	// lock, while nothing renews the apply's lease any more. Bring those engines
	// down before the process exits, so the lock is released rather than left
	// held for peer drivers that would reclaim the apply and be refused.
	halted := s.haltEnginesForShutdown()

	// Every drive has returned, so this collects the claims taken before the
	// stop signal and the late ones alike.
	held, heldOperations := s.drainHeldClaims()

	// Only now, with the targets released, hand the claims back. Releasing them
	// any earlier would invite a peer driver onto a target this process still
	// held; leaving them to go stale instead would idle the work for the whole
	// staleness window.
	// Hand the parent applies back before their operations. A driver reaches
	// work through its apply_operation, so releasing the operation first invites
	// a peer to claim it while this process still holds the parent apply — the
	// peer then finds an unclaimable parent and has to reconcile its way out
	// instead of simply resuming.
	s.releaseHeldClaims(held, halted)
	s.releaseHeldOperationClaims(heldOperations, halted)
}

// beginClaimDrain puts claim tracking into shutdown mode: a drive returning
// from here on leaves its claim registered for drainHeldClaims to collect.
func (s *Service) beginClaimDrain() {
	s.heldClaimsMu.Lock()
	s.heldClaimsDraining = true
	s.heldClaimsMu.Unlock()

	s.heldOperationClaimsMu.Lock()
	s.heldOperationClaimsDraining = true
	s.heldOperationClaimsMu.Unlock()
}

// drainHeldClaims takes every registered claim and leaves tracking ready for a
// later StartOperator, which is what lets a service be stopped and started
// again without the drain outliving the shutdown that opened it.
func (s *Service) drainHeldClaims() ([]heldClaim, []heldOperationClaim) {
	s.heldClaimsMu.Lock()
	applies := slices.Collect(maps.Values(s.heldClaims))
	clear(s.heldClaims)
	s.heldClaimsDraining = false
	s.heldClaimsMu.Unlock()

	s.heldOperationClaimsMu.Lock()
	operations := slices.Collect(maps.Values(s.heldOperationClaims))
	clear(s.heldOperationClaims)
	s.heldOperationClaimsDraining = false
	s.heldOperationClaimsMu.Unlock()

	return applies, operations
}

// heldClaim is an apply lease a driver is driving under, carried alongside the
// apply's triage identity. Shutdown reloads each apply before handing its claim
// back, and the reload is exactly the step that can fail — so the identity is
// captured at claim time, when the apply is in hand, rather than looked up when
// it may be unavailable.
type heldClaim struct {
	lease storage.ApplyLease
	// deployment routes the claim to the engine that holds its target's lock, so
	// shutdown can tell whether that engine came down before handing it back.
	deployment string
	logAttrs   []any
}

// trackHeldClaim registers the claim a drive is running under and returns the
// function that deregisters it when the drive returns. Shutdown snapshots the
// registered claims so it can hand back the ones still being driven when the
// process goes away.
func (s *Service) trackHeldClaim(apply *storage.Apply) func() {
	lease := apply.Lease()
	if !lease.Valid() {
		// An invalid lease authorizes no write, so there is no claim to hand
		// back. The drive's own lease validation reports the cause.
		return func() {}
	}
	if !storage.LeaseOwnedByThisProcess(lease.Owner) {
		// An operation-lease drive reads its parent apply without claiming it,
		// so the row can carry a peer's lease. Handing that back would backdate
		// a lease this process never held, out from under the peer still
		// driving its own sibling operations.
		s.logger.Debug("operator: parent apply is leased to another process; its claim is that process's to hand back",
			append(apply.IdentityLogAttrs(), "lease_owner", lease.Owner)...)
		return func() {}
	}
	s.heldClaimsMu.Lock()
	if s.heldClaims == nil {
		s.heldClaims = make(map[int64]heldClaim)
	}
	s.heldClaims[lease.ApplyID] = heldClaim{lease: lease, deployment: apply.Deployment, logAttrs: apply.IdentityLogAttrs()}
	s.heldClaimsMu.Unlock()

	return func() {
		s.heldClaimsMu.Lock()
		defer s.heldClaimsMu.Unlock()
		if s.heldClaimsDraining {
			// Shutdown is collecting the claims to hand back, and a drive
			// returning now still leaves its apply active for a peer to pick up.
			return
		}
		// Delete only this claim: a peer that rotated the lease onto itself is
		// recorded under a different token, and this drive must not deregister
		// a claim it no longer owns.
		if current, ok := s.heldClaims[lease.ApplyID]; ok && current.lease.Token == lease.Token {
			delete(s.heldClaims, lease.ApplyID)
		}
	}
}

// heldClaimsSnapshot returns the claims this process is currently driving under.
func (s *Service) heldClaimsSnapshot() []heldClaim {
	s.heldClaimsMu.Lock()
	defer s.heldClaimsMu.Unlock()
	return slices.Collect(maps.Values(s.heldClaims))
}

// releaseHeldClaims hands back the claims this process was driving under, so a
// peer driver picks the work up on its next poll rather than waiting out the
// staleness window. An apply that settled while shutdown was in progress is
// left alone: it has nothing to hand over, and backdating its heartbeat would
// misreport when it finished.
func (s *Service) releaseHeldClaims(claims []heldClaim, halted engineHaltOutcome) {
	if len(claims) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdownHaltTimeout)
	defer cancel()

	for _, claim := range claims {
		attrs := append(slices.Clone(claim.logAttrs), "lease_owner", claim.lease.Owner)
		if !halted.haltedCleanly(claim.deployment) {
			s.logger.Warn("operator: this apply's engine did not come down, so its claim is left to go stale; handing it back now would put a driver onto a target this process still holds the lock on",
				attrs...)
			continue
		}
		apply, err := s.storage.Applies().Get(ctx, claim.lease.ApplyID)
		if err != nil {
			s.logger.Error("operator: could not read a claimed apply while handing back claims on shutdown; the apply stays claimed until its lease goes stale, delaying the driver that would resume it",
				append(attrs, "error", err)...)
			continue
		}
		if apply == nil {
			s.logger.Debug("operator: a claimed apply no longer exists; nothing to hand back", attrs...)
			continue
		}
		if state.IsTerminalApplyState(apply.State) {
			s.logger.Debug("operator: claimed apply settled before shutdown handed its claim back",
				append(apply.LogAttrs(), "lease_owner", claim.lease.Owner)...)
			continue
		}
		released, err := s.storage.Applies().ReleaseClaim(ctx, claim.lease)
		if err != nil {
			s.logger.Error("operator: could not hand back a claimed apply on shutdown; the apply stays claimed until its lease goes stale, delaying the driver that would resume it",
				append(apply.LogAttrs(), "lease_owner", claim.lease.Owner, "error", err)...)
			continue
		}
		if !released {
			s.logger.Debug("operator: a claimed apply's lease had already moved on; nothing to hand back",
				append(apply.LogAttrs(), "lease_owner", claim.lease.Owner)...)
			continue
		}
		s.logger.Info("operator: handed a claimed apply back on shutdown; it is claimable again on the next poll",
			append(apply.LogAttrs(), "lease_owner", claim.lease.Owner)...)
	}
}

// heldOperationClaim is an operation lease a driver is driving under, carried
// alongside the operation's triage identity for the same reason heldClaim
// carries the apply's: shutdown hands the claim back without reloading the row.
type heldOperationClaim struct {
	lease storage.OperationLease
	// deployment routes the claim to the engine that holds its target's lock,
	// the same gate the parent apply's claim passes through.
	deployment string
	logAttrs   []any
}

// trackHeldOperationClaim registers the operation claim a drive is running
// under and returns the function that deregisters it when the drive returns.
// Every claimed drive passes through here, so this is the one registration that
// covers single-operation, multi-operation, and task-less operation drives.
func (s *Service) trackHeldOperationClaim(op *storage.ApplyOperation, lease storage.OperationLease) func() {
	if !lease.Valid() {
		// An invalid lease authorizes no write, so there is no claim to hand
		// back. The caller's own lease validation reports the cause.
		return func() {}
	}
	s.heldOperationClaimsMu.Lock()
	if s.heldOperationClaims == nil {
		s.heldOperationClaims = make(map[int64]heldOperationClaim)
	}
	s.heldOperationClaims[lease.OperationID] = heldOperationClaim{lease: lease, deployment: op.Deployment, logAttrs: op.LogAttrs()}
	s.heldOperationClaimsMu.Unlock()

	return func() {
		s.heldOperationClaimsMu.Lock()
		defer s.heldOperationClaimsMu.Unlock()
		if s.heldOperationClaimsDraining {
			// Shutdown is collecting the claims to hand back, and a drive
			// returning now still leaves its operation active for a peer.
			return
		}
		// Delete only this claim: a peer that rotated the lease onto itself is
		// recorded under a different token, and this drive must not deregister
		// a claim it no longer owns.
		if current, ok := s.heldOperationClaims[lease.OperationID]; ok && current.lease.Token == lease.Token {
			delete(s.heldOperationClaims, lease.OperationID)
		}
	}
}

// heldOperationClaimsSnapshot returns the operation claims this process is
// currently driving under.
func (s *Service) heldOperationClaimsSnapshot() []heldOperationClaim {
	s.heldOperationClaimsMu.Lock()
	defer s.heldOperationClaimsMu.Unlock()
	return slices.Collect(maps.Values(s.heldOperationClaims))
}

// releaseHeldOperationClaims hands back the operation claims this process was
// driving under. A driver's next poll reaches an apply through
// FindNextApplyOperation, so an operation left claimed idles the work for the
// whole staleness window even when the parent apply is already claimable.
func (s *Service) releaseHeldOperationClaims(claims []heldOperationClaim, halted engineHaltOutcome) {
	if len(claims) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), shutdownHaltTimeout)
	defer cancel()

	for _, claim := range claims {
		attrs := append(slices.Clone(claim.logAttrs), "lease_owner", claim.lease.Owner)
		if !halted.haltedCleanly(claim.deployment) {
			s.logger.Warn("operator: this operation's engine did not come down, so its claim is left to go stale; handing it back now would put a driver onto a target this process still holds the lock on",
				attrs...)
			continue
		}
		released, err := s.storage.ApplyOperations().ReleaseClaim(ctx, claim.lease)
		if err != nil {
			s.logger.Error("operator: could not hand back a claimed apply_operation on shutdown; the operation stays claimed until its lease goes stale, delaying the driver that would resume it",
				append(attrs, "error", err)...)
			continue
		}
		if !released {
			s.logger.Debug("operator: a claimed apply_operation's lease had already moved on; nothing to hand back", attrs...)
			continue
		}
		s.logger.Info("operator: handed a claimed apply_operation back on shutdown; it is claimable again on the next poll", attrs...)
	}
}

// shutdownHaltTimeout bounds how long shutdown waits for this process's engines
// to come down. It must stay well inside storage.ApplyLeaseStaleAfter: once the
// lease goes stale, peer drivers reclaim the apply, and a target still held by
// an engine that has not come down refuses every one of them.
const shutdownHaltTimeout = 20 * time.Second

// haltEnginesForShutdown brings down every engine this process drives schema
// changes with. Clients that delegate to a separate Tern service are skipped:
// that service owns its engines and halts them on its own shutdown.
//
// Every client is attempted even after one fails, so one target that will not
// come down does not leave the rest held.
// engineHaltOutcome records which of this process's engines came down. Handing a
// claim back is only safe once the engine holding its target's lock is down, so
// shutdown consults this before releasing each claim.
type engineHaltOutcome struct {
	// failedDeployments names the deployments whose engine did not come down.
	failedDeployments map[string]bool
	// unattributedFailure records a halt failure on a client this process cannot
	// attribute to a deployment, which leaves no claim provably safe.
	unattributedFailure bool
}

// haltedCleanly reports whether the engine serving this deployment is down, and
// so whether a peer driver can safely be handed its work.
func (o engineHaltOutcome) haltedCleanly(deployment string) bool {
	if o.unattributedFailure {
		return false
	}
	if deployment == "" {
		deployment = DefaultDeployment
	}
	return !o.failedDeployments[deployment]
}

func (s *Service) haltEnginesForShutdown() engineHaltOutcome {
	// The drive contexts are already cancelled by this point, so the halt runs
	// on a fresh bounded context rather than one that is guaranteed expired.
	ctx, cancel := context.WithTimeout(context.Background(), shutdownHaltTimeout)
	defer cancel()

	s.ternMu.Lock()
	clients := maps.Clone(s.ternClients)
	// A replaced client may still run an engine for work that holds it.
	retired := s.retiredTernClientsLocked()
	defaultClient := s.defaultTernClient
	s.ternMu.Unlock()

	outcome := engineHaltOutcome{failedDeployments: make(map[string]bool)}
	for key, client := range clients {
		if err := s.haltEngine(ctx, client); err != nil {
			outcome.failedDeployments[deploymentFromTernClientKey(key)] = true
		}
	}
	for _, entry := range retired {
		if err := s.haltEngine(ctx, entry.client); err != nil {
			outcome.failedDeployments[deploymentFromTernClientKey(entry.key)] = true
		}
	}
	if defaultClient != nil {
		if err := s.haltEngine(ctx, defaultClient); err != nil {
			outcome.unattributedFailure = true
		}
	}
	return outcome
}

// haltEngine brings one client's in-process engines down. A client that drives
// its schema changes elsewhere owns no engines here, so it reports no failure.
func (s *Service) haltEngine(ctx context.Context, client tern.Client) error {
	halter, ok := client.(tern.ShutdownHalter)
	if !ok {
		s.logger.Debug("tern client drives its schema changes outside this process; nothing to halt for shutdown",
			"endpoint", client.Endpoint())
		return nil
	}
	if err := halter.HaltForShutdown(ctx); err != nil {
		metrics.RecordOperatorShutdownHaltFailure(ctx)
		s.logger.Error("engine did not come down on shutdown; its target stays locked while this process no longer renews the apply's lease, so its claims are left in place to go stale rather than handed to a driver that would be refused the lock",
			"endpoint", client.Endpoint(),
			"halt_timeout", shutdownHaltTimeout,
			"error", err)
		return err
	}
	return nil
}

// deploymentFromTernClientKey recovers the deployment from a tern client's
// registry key, which is the deployment and environment joined by a slash.
func deploymentFromTernClientKey(key string) string {
	deployment, _, found := strings.Cut(key, "/")
	if !found {
		return key
	}
	return deployment
}

func (s *Service) wakeOperator(applyIdentifier, database, environment string) {
	s.operatorMu.Lock()
	wake := s.operatorWake
	reservedWake := s.reservedDriverWake
	running := s.stopRecovery != nil
	s.operatorMu.Unlock()

	if !running || wake == nil {
		// A wake reaches here for every kind of queued durable work — a queued
		// apply dispatch as well as control requests — and every drive runs under
		// an operator claim, so with no operator running none of it will be
		// picked up. Warn so an operator-less deployment shape is visible before
		// someone has to debug a queued apply that never starts.
		s.logger.Warn("operator wake skipped because the operator is not running; queued applies and control requests will not be driven until the operator starts",
			"apply_id", applyIdentifier,
			"database", database,
			"environment", environment)
		return
	}

	// The reserved driver gets the wake as well as the pool, so queued work it
	// may claim starts as soon as the work it skips does.
	offerWake(reservedWake)
	select {
	case wake <- struct{}{}:
		s.logger.Debug("operator wake queued",
			"apply_id", applyIdentifier,
			"database", database,
			"environment", environment)
	default:
		s.logger.Debug("operator wake already pending",
			"apply_id", applyIdentifier,
			"database", database,
			"environment", environment)
	}
}

// driverWakeChannel returns the wake channel driverID listens on: the reserved
// driver's own channel when the pool reserves one, otherwise the pool's. A wake
// token on the pool channel therefore always reaches a driver that claims every
// kind of work, so the reserved driver can never take the one wake a deferred
// apply's start was waiting on and leave it for the next poll tick.
func driverWakeChannel(driverID int, pool, reserved chan struct{}) chan struct{} {
	if driverID == reservedDriverID && reserved != nil {
		return reserved
	}
	return pool
}

// offerWake queues a wake token on ch without blocking. A nil channel, a pool
// that reserves no driver, and a token already pending all leave nothing more
// to do.
func offerWake(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

// WakeOperator nudges the operator driver pool to claim queued durable work.
// Storage locking still decides ownership; this does not execute apply control
// actions directly.
func (s *Service) WakeOperator(applyIdentifier, database, environment string) {
	s.wakeOperator(applyIdentifier, database, environment)
}

// operatorDriver is a single driver that runs the claim ladder on startup, on
// each wake, and on each operator poll tick, and keeps running it for as long
// as each pass settles the work it claimed (see drivePasses). Wake signals
// share the same claim path as polling; storage locking decides whether a
// driver actually owns work.
func (s *Service) operatorDriver(ctx context.Context, driverID int, stop <-chan struct{}, wake <-chan struct{}) {
	ticker := time.NewTicker(s.operatorPollInterval)
	defer ticker.Stop()

	s.logger.Debug("operator driver started", "driver", driverID)

	// A driver that finds the gate closed returns rather than skipping a pass:
	// skipping would only wait for the next select to pick stop. The check is a
	// non-blocking read, so a pass that starts just before closure still runs;
	// the ladder re-reads the gate before each of its claim queries, and a
	// claim that lands in the instant after the last read is captured by
	// StopOperator's claim drain.
	if claimGateClosed(stop) {
		s.logger.Debug("operator driver stopping before its first claim; claiming has stopped", "driver", driverID)
		return
	}
	s.drivePasses(ctx, driverID, stop, passPolled)

	for {
		select {
		case <-stop:
			s.logger.Debug("operator driver stopping", "driver", driverID)
			return
		case <-ctx.Done():
			s.logger.Debug("operator driver context cancelled", "driver", driverID)
			return
		case <-wake:
			// select picks at random among ready cases, so a wake or tick
			// queued before claiming stopped can still be chosen over stop.
			if claimGateClosed(stop) {
				s.logger.Debug("operator driver stopping instead of a woken claim; claiming has stopped", "driver", driverID)
				return
			}
			s.logger.Debug("operator driver woke for queued apply", "driver", driverID)
			s.drivePasses(ctx, driverID, stop, passExpectsWork)
		case <-ticker.C:
			if claimGateClosed(stop) {
				s.logger.Debug("operator driver stopping instead of a polled claim; claiming has stopped", "driver", driverID)
				return
			}
			s.drivePasses(ctx, driverID, stop, passPolled)
		}
	}
}

// claimGateClosed reports, without blocking, whether StopClaiming has closed
// the driver pool's claim gate. The read is ordered against the close on its
// own, so it needs no lock; what no read can do is order a claim that follows
// it against a closure that lands in between, which is why the ladder re-reads
// the gate as late as it can before each claim query and StopOperator's claim
// drain covers the instant that remains.
func claimGateClosed(stop <-chan struct{}) bool {
	select {
	case <-stop:
		return true
	default:
		return false
	}
}

// drivePasses runs claim passes back to back for as long as each one settles
// the work it claimed, then returns so the driver waits for its next wake or
// tick.
//
// Settling a unit of work is often what makes the next one claimable: a later
// member of a rolling rollout, the next swap of a rollout whose cutovers run
// one at a time, the next apply queued behind the same target. Nothing wakes
// a driver for that, so without the re-run the next unit waits out a poll
// interval, once per member. A pass that claims nothing, fails, leaves its
// work in flight, or ends in a retry ends the run, so a storage error or a
// retryable failure never spins the driver; those keep the poll cadence.
//
// Every repeated pass goes back through driveTick, so it re-reads the context
// and the claim gate before its first claim query exactly as a polled pass
// does, and the ladder keeps its rung order on every pass.
//
// A pass whose claim lost a claimable operation to a transaction holding its
// row (claimContended) runs again after a short backoff, a bounded number of
// times, since the row is free again as soon as that transaction ends. Without
// the retry, a driver woken for exactly that operation would go back to sleep
// and leave it unstarted for a poll interval.
//
// Telling contention apart from an empty claim costs a second claim query
// whenever the claim takes nothing, so only passes with reason to expect work
// ask for it (see claimPass). A run that starts on a poll tick asks from its
// second pass on, once a settled pass has given it that reason.
func (s *Service) drivePasses(ctx context.Context, driverID int, stop <-chan struct{}, pass claimPass) {
	contendedRetries := 0
	for {
		switch s.driveTick(ctx, driverID, stop, pass) {
		case claimSettled:
			contendedRetries = 0
			pass = passExpectsWork
			s.logger.Debug("operator: claimed work settled and may have made other work claimable; running the claim ladder again before waiting for a wake or tick",
				"driver", driverID)
		case claimContended:
			if contendedRetries >= contendedClaimRetries {
				s.reportContendedClaimExhausted(ctx, driverID, contendedRetries)
				return
			}
			backoff := contendedClaimBackoff << contendedRetries
			contendedRetries++
			if !s.waitForContendedClaimRetry(ctx, driverID, stop, backoff) {
				return
			}
		default:
			return
		}
	}
}

// claimPass says whether a pass of the claim ladder has reason to expect
// claimable work, which decides whether its operation claim asks storage to
// report contention (storage.ReportClaimContention). Asking costs a second
// claim query whenever the claim takes nothing, and on an idle plane every
// polled claim takes nothing, so a polled pass does not ask.
type claimPass int

const (
	// passPolled is a pass that runs because the poll interval came round, or
	// because the driver started. Nothing names work for it to claim.
	passPolled claimPass = iota
	// passExpectsWork is a pass that has a reason to expect claimable work: a
	// wake queued work for it, or the pass before it settled work, which can
	// make the next unit claimable, or the pass before it was contended.
	passExpectsWork
)

// reportContendedClaimExhausted records that every retry was contended: each
// claim took nothing while its lock-free reread found a claimable operation.
// Each reread is a fresh snapshot, so successive retries can find different
// operations, and a reread can find one that became claimable after its claim
// ran. Repeated contention is therefore the finding, not one row held by one
// long transaction. The work waits for the driver's next wake or tick.
func (s *Service) reportContendedClaimExhausted(ctx context.Context, driverID, retries int) {
	s.logger.Warn("operator: every claim retry took no apply_operation while its lock-free reread found one claimable; the driver leaves the work to its next wake or tick. The rereads are separate snapshots, so this is repeated contention, not proof that one transaction held one row",
		"driver", driverID, "lease_owner", driverLeaseOwner(driverID), "retries", retries)
	metrics.RecordOperatorClaimFailure(ctx, "operation_claim_contention_exhausted")
}

// contendedClaimRetries bounds how many times in a row a driver claims again
// after a contended claim before it leaves the work to its next wake or tick.
// The transactions that hold a claimable row are short, so the first retry
// almost always takes it; the bound keeps a row held by a long transaction
// from turning the driver into a polling loop.
const contendedClaimRetries = 5

// contendedClaimBackoff is the wait before the first retry of a contended
// claim. Each further retry doubles it.
const contendedClaimBackoff = 25 * time.Millisecond

// waitForContendedClaimRetry waits out the backoff before a contended claim
// runs again. It reports false when the operator is shutting down or has
// stopped claiming, so the driver returns instead of claiming.
func (s *Service) waitForContendedClaimRetry(ctx context.Context, driverID int, stop <-chan struct{}, backoff time.Duration) bool {
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-stop:
		s.logger.Debug("operator: not retrying a contended claim; claiming has stopped", "driver", driverID)
		return false
	case <-ctx.Done():
		s.logger.Debug("operator: not retrying a contended claim; the operator is shutting down", "driver", driverID)
		return false
	}
}

// driveTick runs one claim-and-drive pass behind a panic boundary so a
// poisoned claim degrades only this tick: the panic is logged with its stack
// and counted, and the driver keeps polling. Panics raised inside the engine
// drive are already converted to errors (and fail the claimed apply) at the
// resumeClaimedApply seam, so a panic reaching this boundary comes from the
// claim or projection machinery itself and leaves no apply marked failed —
// that work is retried on a later tick.
//
// The pass honours the claim gate as well as the context: a tick admitted
// while claiming was still open re-reads the gate here, and the ladder reads
// it again before each claim query, so a pass overlapping StopClaiming claims
// nothing after the closure it can observe (AV-14).
//
// It reports what the pass did with its claim. A pass that settled the work
// it claimed runs again at once, and a contended one runs again after a short
// backoff; every other outcome waits for the next wake or tick.
func (s *Service) driveTick(ctx context.Context, driverID int, stop <-chan struct{}, pass claimPass) (outcome claimOutcome) {
	// The driver's select can pick a ready ticker over an equally ready
	// ctx.Done(), so a tick can start after the operator has already been told
	// to stop. Every claim it made would fail against the cancelled context and
	// report a failure the successor driver is about to retry.
	if ctx.Err() != nil {
		s.logger.Debug("operator: skipping the claim ladder; the operator is shutting down", "driver", driverID)
		return claimFellThrough
	}
	if claimGateClosed(stop) {
		s.logger.Debug("operator: skipping the claim ladder; claiming has stopped", "driver", driverID)
		return claimFellThrough
	}
	err := panicsafe.Call(func() error {
		outcome = s.recoverApplies(ctx, driverID, stop, pass)
		return nil
	})
	if err == nil {
		return outcome
	}
	var tickPanic *panicsafe.Error
	if !errors.As(err, &tickPanic) {
		// recoverApplies handles its own failures and never returns an error, so
		// only a contained panic reaches here today; keep the signal if that
		// invariant ever changes.
		s.logger.Error("operator: drive tick failed", "driver", driverID, "error", err)
		return claimSpent
	}
	s.logger.Error("operator: drive tick panicked; the driver continues and retries on the next tick",
		"driver", driverID,
		"panic", fmt.Sprint(tickPanic.Value),
		"stack", string(tickPanic.Stack))
	metrics.RecordRecoveredPanic(ctx, "operator_tick")
	return claimSpent
}

// claimOutcome is what one rung of the claim ladder did with its pass. It keeps
// two questions apart that a single bool would conflate: whether the rung spent
// the pass (so later rungs do not run), and whether the work it claimed settled
// (so the driver may run the ladder again without waiting).
type claimOutcome int

const (
	// claimFellThrough means the rung did not spend the pass: nothing was
	// claimable, or the rung's claim failed in a way that lets the rungs after
	// it run. The ladder moves on to its next rung.
	claimFellThrough claimOutcome = iota
	// claimSpent means the rung spent the pass without settling claimed work:
	// its claim failed, the drive failed or was refused, the work is still in
	// flight, or it ended in a retry. The driver waits for its next wake or
	// tick.
	claimSpent
	// claimContended means the rung took nothing although a lock-free reread
	// found an operation claimable, usually because another transaction held
	// its row for an instant (storage.ErrOperationClaimContended). The pass ends, and the driver
	// claims again after a short backoff rather than waiting for its next wake
	// or tick.
	claimContended
	// claimSettled means the rung drove the work it claimed to a settled
	// outcome, which can make other work claimable. The driver runs the ladder
	// again at once.
	claimSettled
)

// endsPass reports whether the rung spent the pass, so the rungs after it do
// not run.
func (o claimOutcome) endsPass() bool {
	return o != claimFellThrough
}

// logClaimFailure reports a failed claim, separating the two ways a rung of the
// ladder fails. A pass cut short by shutdown is a
// routine deploy: the driver context is cancelled between polls, so whichever
// rung was mid-query reports it and the rungs behind it report the same
// cancellation moments later, while a successor driver reclaims all of it. Like
// the reaper's sweeps, that ending may not tick the claim-failure counter
// operators alert on, and there is no operator action it could name. Every
// other failure keeps its own reason and stays an error.
//
// The shutdown test is the driver context rather than the error, so a
// cancellation that did not come from shutdown still reports as a real failure.
//
// The shutdown branch logs at Debug, not Warn, because every deploy cancels
// every rung of every driver mid-ladder — any louder level rebuilds the noise
// floor this split exists to remove. The cost is that a failure which
// manifests only under shutdown leaves no default-level trace; a genuine,
// persisting failure is not that case, because the successor's claim replays
// it on a live context and reports it at Error with the counter. Chasing the
// shutdown-only class means enabling Debug, not promoting this branch.
func (s *Service) logClaimFailure(ctx context.Context, msg, reason string, attrs ...any) {
	if ctx.Err() != nil {
		s.logger.Debug(msg+"; the operator is shutting down and a successor driver will retry the claim", attrs...)
		return
	}
	s.logger.Error(msg, attrs...)
	metrics.RecordOperatorClaimFailure(ctx, reason)
}

// appendApplyLog writes one entry to the apply's own log stream, bounded so a
// slow store cannot stall the driver. It is best-effort by contract: every
// caller has already done the work the entry describes, and an entry that
// cannot be written must not undo it. record names what an operator loses when
// the entry does not land, so the warning says which part of the apply's
// account is missing rather than only that a write failed.
func (s *Service) appendApplyLog(ctx context.Context, logger *slog.Logger, entry *storage.ApplyLog, record string, logAttrs ...any) {
	logStore := s.storage.ApplyLogs()
	if logStore == nil {
		logger.Warn("operator: no apply log store configured; the apply's own log will not state "+record, logAttrs...)
		return
	}
	logCtx, cancel := context.WithTimeout(ctx, ApplyClaimLogTimeout)
	defer cancel()
	if err := logStore.Append(logCtx, entry); err != nil {
		logger.Warn("operator: failed to append to the apply log; the apply's own log will not state "+record,
			append(slices.Clone(logAttrs), "error", err)...)
	}
}

// DrivesInFlight reports how many of this process's operator drivers hold
// claimed work right now.
func (s *Service) DrivesInFlight() int64 {
	return s.driversBusy.Load()
}

// markDriverBusy records that a driver's claim succeeded and it now holds
// work, and returns the function that marks the driver idle again when the
// drive returns. Callers defer the returned function immediately after a
// successful claim so every exit path — a completed drive, an invalid lease,
// or a mid-drive error — releases the slot in the busy gauge.
func (s *Service) markDriverBusy(ctx context.Context) func() {
	metrics.RecordOperatorDriversBusy(ctx, s.driversBusy.Add(1))
	return func() {
		metrics.RecordOperatorDriversBusy(ctx, s.driversBusy.Add(-1))
	}
}

// claimStartsOperation reports whether a copy claim started its operation,
// from pending or from a stopped operation an operator asked to start or
// cancel, rather than redispatching a retry or recovering a crashed drive.
// FindNextApplyOperation returns the row with the state it was claimed from in
// exactly these two cases. Starting is how a rollout fans out: the claim that
// starts one member or shard can leave the next one just as startable.
//
// A redispatch is excluded on purpose. A peer woken for it could claim the
// same operation again the moment a fast failure settles it, and each such
// claim would wake the next peer, spending the apply's retry budget at claim
// speed instead of across poll intervals.
func claimStartsOperation(op *storage.ApplyOperation) bool {
	switch {
	case state.IsState(op.State, state.ApplyOperation.Pending):
		return true
	case state.IsState(op.State, state.ApplyOperation.Stopped):
		return true
	default:
		return false
	}
}

// claimReturnsUnstarted reports whether a claim the driver hands back before
// its drive is returned to the state it was claimed from rather than released
// in place. A pending claim's first start goes back to pending. A stopped
// claim goes back to stopped whether or not the operation ran before its stop:
// released in place, it would stay resuming, and the next claim would recover
// it as started work, past the claim checkpoints that a start passes (CO-12).
func claimReturnsUnstarted(op *storage.ApplyOperation) bool {
	switch {
	case state.IsState(op.State, state.ApplyOperation.Pending):
		return op.StartsAttempt
	case state.IsState(op.State, state.ApplyOperation.Stopped):
		return true
	default:
		return false
	}
}

// wakeIdleDriver hands the driver pool one wake token, so an idle peer runs
// its claim ladder now rather than on its next poll tick. A driver calls it
// after a claim that started an operation: the wake that queued the work
// reached one driver, and whatever that start left claimable beside it, a
// sibling target or the next shard, would otherwise wait out a poll interval.
// Each peer that starts work wakes the next, so a fan-out spreads one claim at
// a time up to the apply's driver cap, and the chain ends at the first peer
// that finds nothing to start. Storage locking still decides ownership; the
// token only runs a ladder sooner.
func (s *Service) wakeIdleDriver(driverID int, op *storage.ApplyOperation) {
	s.operatorMu.Lock()
	wake := s.operatorWake
	reservedWake := s.reservedDriverWake
	s.operatorMu.Unlock()

	if wake == nil {
		s.logger.Debug("operator: no running driver pool to wake beside a started operation; peers claim the work beside it on their next pass",
			append(op.LogAttrs(), "driver", driverID)...)
		return
	}
	if driverID != reservedDriverID {
		offerWake(reservedWake)
	}
	select {
	case wake <- struct{}{}:
		s.logger.Debug("operator: woke a peer driver to claim the work beside a started operation",
			append(op.LogAttrs(), "driver", driverID)...)
	default:
		s.logger.Debug("operator: every driver already has a wake pending; no further wake is needed beside a started operation",
			append(op.LogAttrs(), "driver", driverID)...)
	}
}

// recoverApplies claims and resumes work that needs attention. Each call
// claims at most one unit — a pending-stop reconciliation, a barrier-parked
// cutover, or an apply operation — to keep the drive loop responsive, and
// reports what the rung that ended the pass did with it.
//
// The gate is re-read before each rung's claim query rather than once at the
// top: a rung's query can find nothing to claim, and the next rung then runs
// after time in which StopClaiming may have closed the gate. Each rung
// therefore reads the gate as late as it can before its own query (AV-14).
func (s *Service) recoverApplies(ctx context.Context, driverID int, stop <-chan struct{}, pass claimPass) claimOutcome {
	owner := driverLeaseOwner(driverID)

	// Service a pending stop with no claimable operation to carry it before
	// claiming new operation work, so a queued stop wins over starting more
	// deployments. When nothing needs stop reconciliation this is a cheap
	// no-op and the driver falls through to the normal operation claim.
	if outcome := s.recoverApplyPendingStop(ctx, driverID, owner); outcome.endsPass() {
		return outcome
	}
	// Drive a barrier-parked cutover whose deployment-ordered turn it is
	// before claiming new copy work, so the high-risk ordered swaps make
	// progress ahead of starting more copy phases. Dormant until the
	// multi-deployment fan-out lands (nothing parks at the barrier today).
	if s.claimGateClosedBeforeRung(stop, driverID, "cutover") {
		return claimFellThrough
	}
	if outcome := s.recoverApplyOperationCutover(ctx, driverID, owner); outcome.endsPass() {
		return outcome
	}
	// Settle a parent left behind its own children before claiming new
	// operation work: until it settles, the one-active-apply guard blocks
	// every new apply for that target, so the repair unblocks a database
	// rather than merely tidying a row. It matches nothing while any
	// operation is still non-terminal or any driver is still heartbeating,
	// so on a healthy plane this is a cheap no-op.
	if s.claimGateClosedBeforeRung(stop, driverID, "projection") {
		return claimFellThrough
	}
	if outcome := s.recoverApplyOperationProjection(ctx, driverID, owner); outcome.endsPass() {
		return outcome
	}
	if s.claimGateClosedBeforeRung(stop, driverID, "operation") {
		return claimFellThrough
	}
	return s.recoverApplyOperation(ctx, driverID, owner, pass)
}

// reservedDriverID is the driver on each pod that never starts, resumes, or
// recovers an operation of an apply deferring its cutover.
//
// A deferred drive holds its driver until an operator cuts over, which can
// take days. Each apply holds at most the per-apply cap, but enough deferred
// applies together can leave every driver waiting on a person. The reserved
// driver keeps one driver per pod for
// everything else: other databases' applies, recoveries, finalizers, and stops
// on applies that have not started. It still delivers stop and cancel requests
// to a deferred apply, since those end its work.
//
// It listens on a wake channel of its own (see driverWakeChannel), so the
// wake that queued a deferred apply's work is never spent on the one driver
// that skips it.
//
// A pod with a single driver reserves nothing, so its only driver can still
// run a deferred apply.
const reservedDriverID = 0

// operationClaimOptions returns the filter driverID's operation claims run
// under: the reserved driver skips deferred-cutover work (see
// reservedDriverID), and every driver skips the operations this pod recently
// held back unstarted under a stop freeze (skipHeldOperation).
func (s *Service) operationClaimOptions(driverID int) []storage.OperationClaimOption {
	var opts []storage.OperationClaimOption
	if driverID == reservedDriverID && s.operatorDrivers.Load() >= 2 {
		opts = append(opts, storage.SkipDeferredCutoverWork())
	}
	if held := s.heldOperationIDs(); len(held) > 0 {
		opts = append(opts, storage.SkipOperations(held...))
	}
	opts = append(opts, s.dataPlaneDriverCapClaimOptions()...)
	return opts
}

// claimGateClosedBeforeRung reports whether StopClaiming closed the claim gate
// while an earlier rung of the ladder was running, logging the rung the pass
// stops short of so a shutdown trace shows where claiming ceased.
func (s *Service) claimGateClosedBeforeRung(stop <-chan struct{}, driverID int, rung string) bool {
	if !claimGateClosed(stop) {
		return false
	}
	s.logger.Debug("operator: leaving the claim ladder before a rung; claiming has stopped", "driver", driverID, "rung", rung)
	return true
}

// recoverApplyOperation claims work at the apply_operations (per-deployment)
// level: it leases one operation row, acquires the parent apply lease that
// lease-guarded writes require, drives only that operation's tasks through the
// shared resume path while heartbeating the operation row, then marks the
// operation row terminal from the parent apply's final state. Scoping the drive
// to the claimed operation is what lets sibling deployments run concurrently
// once the multi-deployment fan-out lands; while the apply-create dual-write
// emits exactly one operation per apply, the operation-scoped drive resolves to
// the same tasks as the whole apply. It reports claimSettled only when the
// drive succeeded and settled the operation it claimed.
func (s *Service) recoverApplyOperation(ctx context.Context, driverID int, owner string, pass claimPass) claimOutcome {
	// A freed driver that starts an operation goes to the apply holding the
	// fewest drivers, so applies that run at once share the drivers rather
	// than the oldest holding its whole cap while the rest wait.
	claimOptions := append(s.operationClaimOptions(driverID), storage.ClaimFewestHeldFirst())
	if pass == passExpectsWork {
		claimOptions = append(claimOptions, storage.ReportClaimContention())
	}
	op, err := s.storage.ApplyOperations().FindNextApplyOperation(ctx, owner, claimOptions...)
	if errors.Is(err, storage.ErrOperationClaimContended) {
		s.logger.Debug("operator: the claim took no apply_operation but a lock-free reread found one claimable; claiming again shortly",
			"driver", driverID, "lease_owner", owner, "error", err)
		return claimContended
	}
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to claim apply_operation", "operation_storage_error",
			"driver", driverID, "lease_owner", owner, "error", err)
		return claimSpent
	}
	if op == nil {
		s.logger.Debug("operator: no apply_operation to claim", "driver", driverID)
		return claimFellThrough
	}
	defer s.markDriverBusy(ctx)()
	if storage.BuildOperationClaimFilter(claimOptions...).SkipDeferredCutoverWork {
		// A driver skipping deferred-cutover work claims a deferred apply's
		// operation only to deliver its pending stop or cancel, so its drive
		// hands the apply back once that is done (handBackDeferredCutoverDrive).
		ctx = tern.WithControlDeliveryOnlyForDeferredCutover(ctx)
	}

	// The claim rotated a fresh operation lease onto the row. It is the
	// capability that guards this operation's own writes — its state
	// transitions, heartbeat, and task updates — so fail closed if it is
	// missing rather than silently degrading to the parent apply lease.
	opLease := op.Lease()
	if !opLease.Valid() {
		s.logger.Error("operator: claimed apply_operation without a valid operation lease token; operation will not be driven",
			append(op.LogAttrs(),
				"driver", driverID,
				"lease_owner", owner)...)
		metrics.RecordOperatorClaimFailure(ctx, "missing_operation_lease_token")
		return claimSpent
	}
	// Registered once here, before the branch: every drive below runs under this
	// operation lease, and shutdown has to hand it back whichever path it took.
	defer s.trackHeldOperationClaim(op, opLease)()
	// Registered after the tracker so it runs first: the lease is handed back
	// while this drive still owns it, and the tracker then deregisters a claim
	// that is already clear.
	defer s.releaseFinishedOperationClaim(ctx, driverID, op, opLease)

	// Choose the drive mode. A single-operation apply keeps the legacy
	// parent-lease drive byte-for-byte. A multi-operation apply — by attached
	// rows or by a generation manifest still expecting siblings — drives under
	// the operation lease only: siblings must not serialize on a shared parent
	// lease, and the parent applies.state is moved solely by the projection CAS.
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, op.ApplyID)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to list operations for claimed apply. Operation will not be driven and its claim is handed back for the next poll", "operation_set_list_error",
			append(op.LogAttrs(),
				"driver", driverID, "lease_owner", owner, "error", err)...)
		s.handBackClaimBeforeDrive(ctx, driverID, op, opLease)
		return claimSpent
	}
	if !operationSetContainsID(ops, op.ID) {
		s.logger.Error("operator: claimed operation is not part of its apply's operation set; operation will not be driven",
			append(op.LogAttrs(),
				"driver", driverID, "lease_owner", owner, "operation_count", len(ops))...)
		metrics.RecordOperatorClaimFailure(ctx, "operation_set_missing")
		return claimSpent
	}
	apply, err := s.storage.Applies().Get(ctx, op.ApplyID)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to load parent apply for the drive-mode decision. Operation will not be driven and its claim is handed back for the next poll", "operation_parent_load_error",
			append(op.LogAttrs(),
				"driver", driverID, "lease_owner", owner, "error", err)...)
		s.handBackClaimBeforeDrive(ctx, driverID, op, opLease)
		return claimSpent
	}
	if apply == nil {
		s.logger.Error("operator: parent apply not found for the drive-mode decision; operation will not be driven",
			append(op.LogAttrs(),
				"driver", driverID, "lease_owner", owner)...)
		metrics.RecordOperatorClaimFailure(ctx, "operation_parent_missing")
		return claimSpent
	}
	if s.holdClaimAtCheckpoints(ctx, driverID, apply, op, ops, opLease) {
		return claimSpent
	}
	mode, err := tern.DecideApplyDriveMode(ctx, s.storage, apply, ops)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to inspect claimed operation tasks. Operation will not be driven and its claim is handed back for the next poll", "operation_task_inspect_error",
			append(op.LogAttrs(),
				"driver", driverID, "lease_owner", owner, "error", err)...)
		s.handBackClaimBeforeDrive(ctx, driverID, op, opLease)
		return claimSpent
	}
	// Peers are woken only for a start this drive will carry out: the
	// checkpoint admitted it and its mode is decided. A claim handed back
	// before that goes back claimable, and waking a peer for it would only
	// hand the peer the same claim to return.
	if claimStartsOperation(op) {
		s.wakeIdleDriver(driverID, op)
	}
	switch mode {
	case tern.ApplyDriveOperationSet:
		return s.recoverMultiApplyOperation(ctx, driverID, op, opLease)
	case tern.ApplyDriveAwaitingSiblings:
		// One attached operation does not prove a single-operation apply: a
		// deployment-keyed apply's operations attach one dispatch at a time, and
		// its generation manifest is the authority for whether siblings are still
		// on their way. A parent-lease drive of the first-attached operation would
		// terminalize the parent apply while the manifest still expects siblings,
		// and every later dispatch would then be refused against the terminal
		// apply.
		s.logger.Info("operator: generation manifest expects operations that have not attached; driving under the operation lease so the projection owns the parent",
			append(apply.LogAttrs(),
				"driver", driverID,
				"lease_owner", owner,
				"operation_key", op.OperationKey,
				"operation_deployment", op.Deployment,
				"missing_operation_count", len(apply.MissingExpectedOperationKeys(ops)))...)
		return s.recoverMultiApplyOperation(ctx, driverID, op, opLease)
	case tern.ApplyDriveTasklessOperation:
		// Apply-level claiming is task-gated, so a valid task-less operation (for
		// example plan-level VSchema work) cannot be driven through the legacy
		// parent-lease path. Drive it under the operation lease and project the
		// parent from the operation row, the same fail-closed path multi-operation
		// applies use.
		return s.driveClaimedMultiOperation(ctx, driverID, op, opLease, false)
	case tern.ApplyDriveParentLease:
		return s.recoverSingleApplyOperation(ctx, driverID, owner, op, opLease)
	default:
		s.logger.Error("operator: no drive mode for the claimed operation; operation will not be driven",
			append(apply.LogAttrs(),
				"driver", driverID, "lease_owner", owner, "operation_key", op.OperationKey,
				"operation_deployment", op.Deployment, "drive_mode", int(mode))...)
		metrics.RecordOperatorClaimFailure(ctx, "operation_set_missing")
		return claimSpent
	}
}

// operationSetContainsID reports whether id is one of the apply's operation
// rows, used to confirm the claimed operation still belongs to the apply set
// before driving it.
func operationSetContainsID(ops []*storage.ApplyOperation, id int64) bool {
	for _, op := range ops {
		if op.ID == id {
			return true
		}
	}
	return false
}

// recoverSingleApplyOperation drives a single-operation apply on the legacy
// parent-lease path: it claims the parent apply lease, runs the engine under the
// dual (apply + operation) lease so the engine writes the parent applies row
// directly, fires the per-driver terminal observer, and re-derives the parent
// from the operation rows afterward. This path is byte-for-byte the pre-fan-out
// behavior.
func (s *Service) recoverSingleApplyOperation(ctx context.Context, driverID int, owner string, op *storage.ApplyOperation, opLease storage.OperationLease) claimOutcome {
	// The engine drive still writes the parent applies row (state RUNNING /
	// COMPLETED / FAILED), and the derived-state reconcile updates
	// applies.state, so the driver must also hold the parent apply lease — the
	// operation lease alone does not authorize parent-apply writes.
	apply, err := s.storage.Applies().ClaimApplyByID(ctx, op.ApplyID, owner)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to claim parent apply for operation", "operation_parent_claim_error",
			append(op.LogAttrs(),
				"driver", driverID,
				"lease_owner", owner,
				"error", err)...)
		return claimSpent
	}
	if apply == nil {
		// The parent apply is not currently claimable. Distinguish the two
		// reasons, because they need opposite handling:
		//   - terminal parent: the operation row was just leased by
		//     FindNextApplyOperation, so leaving it non-terminal would re-claim
		//     it forever. Reconcile it to the parent's terminal state now.
		//   - transiently unclaimable (a peer holds a fresh lease, or the row is
		//     locked): release the operation lease so the next poll retries,
		//     instead of squatting on it until it goes stale.
		s.reconcileUnclaimableParent(ctx, driverID, op, opLease)
		return claimSpent
	}
	// A single operation is driven under the parent lease and keeps the
	// observer its command attached, so the record that keeps a rollout's
	// claims from attaching a second one has no use here.
	s.forgetResumeObserver(apply.ID)

	applyLease := apply.Lease()
	if !applyLease.Valid() {
		s.logger.Error("operator: claimed parent apply without a valid lease token; operation will not be driven",
			append(apply.LogAttrs(),
				"driver", driverID,
				"lease_owner", owner,
				"apply_operation_id", op.ID,
				"operation_deployment", op.Deployment)...)
		metrics.RecordOperatorClaimFailure(ctx, "missing_lease_token")
		return claimSpent
	}

	// The parent claim above is a second transaction, so a peer can rotate this
	// operation's lease onto itself between the two. Driving on would run engine
	// work under a capability this driver no longer holds, and surface as
	// whichever operation-scoped write happened to be attempted first — a
	// re-plan, a task transition — rather than as the claim race it is. Confirm
	// the operation lease survived the gap and hand the parent back when it did
	// not, so the peer holding it drives instead.
	if verdict := s.holdOperationForDrive(ctx, driverID, op, opLease); verdict != operationLeaseHeld {
		s.releaseParentApplyClaim(ctx, driverID, apply, op)
		// An unproven lease is still this driver's: storage could not answer,
		// but nothing showed the lease gone. Hand it back rather than sit on a
		// row this drive is abandoning, or the claim query's heartbeat gate
		// holds the operation for a full staleness window over one failed read.
		//
		// It goes back second because releasing it backdates the row past the
		// staleness window, which makes the operation claimable again. Released
		// first, a peer would take it while this driver still held a fresh
		// parent lease, get nothing from ClaimApplyByID, and hand the row
		// straight back — a wasted round trip recorded as parent contention.
		// The reverse order leaves nothing claimable in between: the operation's
		// heartbeat is fresh until this driver gives it up.
		if verdict == operationLeaseUnproven {
			s.releaseOperationClaimBeforeDrive(ctx, driverID, op, opLease)
		}
		return claimSpent
	}

	// Two capabilities, two scopes:
	//   - applyLeaseCtx guards parent applies writes — the engine's state
	//     transitions and the derived-state reconcile.
	//   - operationLeaseCtx guards this operation's own row and its tasks
	//     (operation state, heartbeat, task updates); the storage lease
	//     precedence prefers the operation token, so sibling operations no
	//     longer serialize on the shared parent token.
	//   - dualLeaseCtx carries both for the engine run, which writes both the
	//     operation's tasks and the parent applies row.
	applyLeaseCtx := storage.WithApplyLease(ctx, applyLease)
	operationLeaseCtx := storage.WithOperationChangeAttempt(storage.WithOperationLease(ctx, opLease), op)
	dualLeaseCtx := storage.WithApplyLease(operationLeaseCtx, applyLease)

	// The claimed operation row's deployment is the authoritative routing key
	// for the drive: RoutingClient.ResumeApplyOperation reloads the operation
	// row, routes by its deployment, and fails closed when no client is
	// configured for that deployment/environment. The parent apply's stored
	// deployment is only the primary deployment and is not the routing source,
	// so an operation deployment that differs from the parent is expected for
	// multi-deployment applies. An empty operation deployment is a corrupt row
	// with no routing key, so fail closed rather than fall back to a default.
	if op.Deployment == "" {
		s.logger.Error("operator: claimed operation is missing deployment metadata; operation will not be driven",
			append(apply.LogAttrs(),
				"driver", driverID,
				"lease_owner", owner,
				"apply_operation_id", op.ID,
				"operation_deployment", op.Deployment)...)
		metrics.RecordOperatorClaimFailure(ctx, "missing_operation_deployment")
		return claimSpent
	}

	// Heartbeat the operation row on the apply heartbeat cadence so a peer
	// driver does not re-claim it during a long drive. The heartbeat writes
	// under the operation lease, so a lost operation lease cancels the run and
	// the displaced driver stops writing.
	runCtx, cancelRun := context.WithCancel(dualLeaseCtx)
	defer cancelRun()
	stopHeartbeat := s.startApplyOperationHeartbeat(runCtx, driverID, op, apply, cancelRun)
	defer stopHeartbeat()

	resumed, resumeErr := s.resumeClaimedApplyWithOptions(runCtx, driverID, apply, op.ID, op.Deployment,
		resumeClaimedApplyOptions{operationKey: op.OperationKey})
	stopHeartbeat()
	if errors.Is(resumeErr, tern.ErrDeferredCutoverDriveHandedBack) {
		s.handBackDeferredCutoverDrive(ctx, driverID, apply, op, opLease, true)
		return claimSpent
	}
	if !resumed {
		if errors.Is(resumeErr, tern.ErrNoTasksForApplyOperation) {
			// The drive failed closed: the operation has no tasks, so it can
			// never make progress. Terminalize it now rather than leaving it to
			// be re-leased on every poll once its heartbeat goes stale.
			s.failOperationWithoutTasks(operationLeaseCtx, applyLeaseCtx, driverID, op, apply)
			return claimSpent
		}
		var drivePanic *panicsafe.Error
		if !errors.As(resumeErr, &drivePanic) && !settledDriveErrorAllowsOperationUpdate(runCtx, resumeErr) {
			// Transient drive failures, and a drive this driver may no longer
			// write for, leave the operation claimable so a later poll retries
			// it; resumeClaimedApply already logged the cause.
			return claimSpent
		}
		// The drive already recorded the outcome. Persist the operation from
		// its settled tasks under this claim before answering any requests the
		// outcome resolves.
	}

	// Persist the operation row from its OWN drive outcome — the aggregate of
	// this operation's tasks — rather than mirroring the parent apply down.
	// Under on_failure "continue" the parent applies.state can be held running
	// (the policy-aware projection waits for siblings to settle) while this
	// operation has terminally failed; mirroring the parent down would leave the
	// failed operation claimable and re-leased on every poll, so its failure
	// would never be durably recorded. The operation row is authoritative for
	// its own deployment; the parent state is derived from the operation rows
	// afterward via updateApplyStateFromOperations.
	if !s.recordOperationResult(operationLeaseCtx, driverID, apply, op) {
		return claimSpent
	}

	// If a stop is pending, terminalize any still-pending sibling operations to
	// stopped before deriving the parent. The claim gate keeps those siblings
	// from ever starting, so under on_failure "continue" a failed sibling would
	// otherwise hold the projection running with pending siblings that never
	// settle — stranding the apply. Stopping them lets the derivation below reach
	// a terminal verdict so the rollout (and the stop request) can resolve.
	if err := s.stopPendingOperationsForPendingStop(applyLeaseCtx, driverID, apply); err != nil {
		s.logger.Error("operator: failed to stop pending sibling operations for pending stop request; derived apply state not updated",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID, "operation_deployment", op.Deployment, "error", err)...)
		return claimSpent
	}
	// A pending cancel settles the never-started siblings the same way, as
	// cancelled: they changed nothing on their targets, and the claim gate
	// refuses them once the rollout settles, so left pending they would sit
	// under a cancelled apply forever.
	if err := s.cancelPendingOperationsForPendingCancel(applyLeaseCtx, driverID, apply); err != nil {
		s.logger.Error("operator: failed to cancel pending sibling operations for pending cancel request; derived apply state not updated",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID, "operation_deployment", op.Deployment, "error", err)...)
		return claimSpent
	}

	// Reload the parent apply so updateApplyStateFromOperations below re-derives
	// the parent from its children against the durable apply.State (its
	// terminal-to-non-terminal guard), not the in-memory object the resume path
	// started from. The reloaded row is only the target of the re-derivation;
	// the operation row was already persisted from its own tasks above.
	finalApply, err := s.storage.Applies().Get(applyLeaseCtx, apply.ID)
	if err != nil {
		s.logger.Error("operator: failed to reload parent apply after resume; derived apply state not updated",
			append(apply.LogAttrs(),
				"driver", driverID,
				"apply_operation_id", op.ID,
				"operation_deployment", op.Deployment,
				"error", err)...)
		return claimSpent
	}
	if finalApply == nil {
		s.logger.Error("operator: parent apply not found after resume; derived apply state not updated",
			append(apply.LogAttrs(),
				"driver", driverID,
				"apply_operation_id", op.ID,
				"operation_deployment", op.Deployment)...)
		return claimSpent
	}

	projection, err := s.updateApplyStateFromOperations(applyLeaseCtx, driverID, finalApply, allowLeaseScopedFailedReopen)
	if err != nil {
		s.logger.Error("operator: failed to update derived apply state from apply_operations",
			append(finalApply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID, "operation_deployment", op.Deployment, "error", err)...)
		return claimSpent
	}

	// The merge gate request depends only on the apply settling to terminal
	// success; record it before control-request cleanup so a cleanup error
	// cannot suppress it.
	s.recordMergeGateIfApplyResolved(applyLeaseCtx, driverID, finalApply, projection.DerivedState)

	// If the derived state above settled the apply terminally and a command is
	// still pending, settle it now so the request does not linger after the
	// rollout has resolved. A settlement this drive cannot land is picked up by
	// the reaper's stranded control-request sweep once the apply is quiescent.
	if err := s.completePendingControlRequestsIfApplyResolved(applyLeaseCtx, s.driverLogger(driverID), finalApply.ID); err != nil {
		s.logger.Error("operator: failed to complete pending control requests for resolved apply",
			append(finalApply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID, "operation_deployment", op.Deployment, "error", err)...)
		return claimSpent
	}
	if !resumed {
		s.logger.Debug("operator: a drive that ended in error, then settled from its terminal tasks, does not run the claim ladder again; the driver waits for its next wake or tick",
			append(finalApply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID, "operation_deployment", op.Deployment)...)
		return claimSpent
	}
	return s.settledOperationOutcome(ctx, driverID, op)
}

// recoverMultiApplyOperation drives one operation of a multi-operation apply
// under the operation lease only. It never claims the parent apply lease, so
// sibling operations no longer serialize on a shared parent token. The engine
// drive is suppressed from writing the parent applies row (the gRPC/local
// drivers skip parent writes for operation-scoped multi-op drives), and the
// per-driver terminal observer is disabled; the parent applies.state is moved
// solely by the operation-authorized projection CAS. The operation row is
// driven from its own tasks, then the parent is re-derived from the operation
// rows.
func (s *Service) recoverMultiApplyOperation(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease) claimOutcome {
	return s.driveClaimedMultiOperation(ctx, driverID, op, opLease, false)
}

// rolloutLeftStop reports whether this projection is the one that took a
// stopped rollout back into flight. Exactly one drive wins that swap, so it is
// the single owner of what the resume needs beyond the drive itself. A cancel
// holds the rollout stopped and a settled rollout derives a terminal state, so
// neither counts.
func rolloutLeftStop(projection applyProjectionResult) bool {
	return projection.Swapped &&
		state.IsState(projection.PreviousState, state.Apply.Stopped) &&
		!state.IsTerminalApplyState(projection.DerivedState)
}

// rolloutInFlight reports whether the projection left the rollout running,
// neither stopped nor settled.
func rolloutInFlight(projection applyProjectionResult) bool {
	return !state.IsTerminalApplyState(projection.DerivedState)
}

// attachRolloutObserver gives an in-flight rollout a progress comment
// observer in the process that claimed it. Operation drives never attach one of
// their own, and an observer lives only as long as its process, so without this
// the PR keeps reading whatever the last observer wrote: stopped, for a resumed
// rollout, or a frozen copy percentage, for a rollout whose pod restarted
// mid-copy. Its GitHub writes go through the durable progress-comment
// authority, so observers on other pods never edit the comment at the same
// time. The terminal summary stays with the projection CAS winner, whose
// summary-marker claim keeps it exactly-once against any observer still alive.
//
// The drive that takes the rollout out of its stop attaches one. Its first tick
// sees the stop's summary comment and posts a fresh progress comment at the
// bottom of the PR. Every other claim attaches one unless this process already
// attached one since the rollout's last stop, counting the one the command
// that started the rollout attached. That covers a resume whose
// observer was lost with its pod before the first tick, which still reaches the
// bottom of the PR from whichever pod claims next, and a rollout that never
// stopped and was claimed again on a pod that never watched it. Each process
// remembers the summary comment it attached against, and every stop posts a new
// one, so the next stop and start of the same rollout attaches again.
func (s *Service) attachRolloutObserver(ctx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply, projection applyProjectionResult) {
	attrs := append(apply.LogAttrs(),
		"driver", driverID, "apply_operation_id", op.ID,
		"operation_deployment", op.Deployment)
	if !rolloutInFlight(projection) {
		// A stopped or settled rollout's observer has stopped watching, so the
		// next resume attaches a fresh one here.
		s.forgetResumeObserver(apply.ID)
		s.logger.Debug("operator: rollout is not in flight; no progress comment observer to attach",
			append(attrs, "derived_state", projection.DerivedState)...)
		return
	}
	if s.OnApplyRecovered == nil {
		s.logger.Debug("operator: resumed rollout has no observer hook; PR progress comment will not follow the resume", attrs...)
		return
	}
	if rolloutLeftStop(projection) {
		// This drive took the rollout out of its stop, so it attaches whether or
		// not the stop's summary can be read; the observer finds the summary on
		// its own first tick.
		stopSummaryCommentID, _, err := s.stopSummaryAwaitingRotation(ctx, apply)
		if err != nil {
			s.logger.Warn("operator: could not load the rollout's stop summary; attaching the progress comment observer anyway, and a later claim in this process may attach one more",
				append(attrs, "error", err)...)
		}
		s.attachResumeObserver(apply, stopSummaryCommentID, "rollout left its stop", attrs)
		return
	}
	stopSummaryCommentID, awaiting, err := s.stopSummaryAwaitingRotation(ctx, apply)
	reason := "this process has no progress comment observer for the rollout"
	switch {
	case err != nil:
		// The observer reads the summary comment on its own first tick, so
		// attaching without it is safe. Skipping would leave the comment
		// frozen for the rest of this drive, since nothing retries until the
		// next claim.
		s.logger.Warn("operator: could not check whether the PR still shows the rollout's stop; attaching the progress comment observer anyway, and a later claim in this process may attach one more",
			append(attrs, "error", err)...)
		reason = "the rollout's stop summary could not be read"
	case awaiting:
		reason = "PR still shows the rollout's stop"
	}
	if !s.claimResumeObserver(apply.ID, stopSummaryCommentID) {
		s.logger.Debug("operator: this process already attached a progress comment observer since the rollout's last stop",
			append(attrs, "stop_summary_comment_id", stopSummaryCommentID)...)
		return
	}
	s.attachRecordedResumeObserver(apply, stopSummaryCommentID, reason, attrs)
}

// attachResumeObserver records and attaches an observer whatever this process
// recorded before.
func (s *Service) attachResumeObserver(apply *storage.Apply, stopSummaryCommentID int64, reason string, attrs []any) {
	s.rememberResumeObserver(apply.ID, stopSummaryCommentID)
	s.attachRecordedResumeObserver(apply, stopSummaryCommentID, reason, attrs)
}

func (s *Service) attachRecordedResumeObserver(apply *storage.Apply, stopSummaryCommentID int64, reason string, attrs []any) {
	s.logger.Info("operator: attaching progress comment observer to in-flight rollout",
		append(attrs, "reason", reason, "stop_summary_comment_id", stopSummaryCommentID)...)
	s.OnApplyRecovered(apply)
}

// stopSummaryAwaitingRotation loads the apply's summary comment and reports its
// GitHub comment ID and whether it is still active. On a rollout in flight that
// comment can only be a stop's, and it stays active until an observer posts the
// resumed rollout's fresh progress comment and consumes it.
func (s *Service) stopSummaryAwaitingRotation(ctx context.Context, apply *storage.Apply) (commentID int64, awaiting bool, err error) {
	summary, err := s.storage.ApplyComments().Get(ctx, apply.ID, state.Comment.Summary)
	if err != nil {
		return 0, false, fmt.Errorf("load summary comment for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if summary == nil {
		return 0, false, nil
	}
	return summary.GitHubCommentID, summary.SupersededAt == nil, nil
}

// resumeObserverEntry is one apply's record in Service.resumeObservers.
type resumeObserverEntry struct {
	stopSummaryCommentID int64
	generation           uint64
}

// claimResumeObserver records that this process is attaching an observer to
// the rollout against the given stop summary comment, unless it already
// attached one against that same comment. The check and the record happen
// under one lock, so two claims racing in this process attach once.
func (s *Service) claimResumeObserver(applyID, stopSummaryCommentID int64) bool {
	s.resumeObserversMu.Lock()
	defer s.resumeObserversMu.Unlock()
	if remembered, ok := s.resumeObservers[applyID]; ok && remembered.stopSummaryCommentID == stopSummaryCommentID {
		return false
	}
	s.recordResumeObserverLocked(applyID, stopSummaryCommentID)
	return true
}

// rememberResumeObserver records an observer this process attached whatever
// it had recorded before.
func (s *Service) rememberResumeObserver(applyID, stopSummaryCommentID int64) {
	s.resumeObserversMu.Lock()
	defer s.resumeObserversMu.Unlock()
	s.recordResumeObserverLocked(applyID, stopSummaryCommentID)
}

func (s *Service) recordResumeObserverLocked(applyID, stopSummaryCommentID int64) {
	if s.resumeObservers == nil {
		s.resumeObservers = make(map[int64]resumeObserverEntry)
	}
	s.resumeObserverCount++
	s.resumeObservers[applyID] = resumeObserverEntry{stopSummaryCommentID: stopSummaryCommentID, generation: s.resumeObserverCount}
}

// resumeObserverGeneration returns the generation of the apply's current
// record, or zero when this process has none.
func (s *Service) resumeObserverGeneration(applyID int64) uint64 {
	s.resumeObserversMu.Lock()
	defer s.resumeObserversMu.Unlock()
	return s.resumeObservers[applyID].generation
}

func (s *Service) forgetResumeObserver(applyID int64) {
	s.resumeObserversMu.Lock()
	defer s.resumeObserversMu.Unlock()
	delete(s.resumeObservers, applyID)
}

// forgetResumeObserverGeneration drops the apply's record only when it is
// still the one with the given generation. A drive that saw the rollout stop
// or settle must not erase the record of an observer another drive in this
// process attached to the rollout's next resume in the meantime.
func (s *Service) forgetResumeObserverGeneration(applyID int64, generation uint64) {
	s.resumeObserversMu.Lock()
	defer s.resumeObserversMu.Unlock()
	if remembered, ok := s.resumeObservers[applyID]; ok && remembered.generation == generation {
		delete(s.resumeObservers, applyID)
	}
}

// driveClaimedMultiOperation drives one claimed operation of a multi-operation
// apply under the operation lease only and settles the parent via the projection
// CAS. cutover selects the drive phase: false runs the operation's copy phase
// (ResumeApplyOperation), true forces a barrier-parked operation through its swap
// (ResumeApplyOperationCutover). The parent applies row is never written by the
// drive — the driver owns only its operation row and tasks; the parent state and
// the once-only terminal summary are this method's projection responsibility.
func (s *Service) driveClaimedMultiOperation(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease, cutover bool) claimOutcome {
	operationLeaseCtx := storage.WithOperationChangeAttempt(storage.WithOperationLease(ctx, opLease), op)

	apply, err := s.storage.Applies().Get(operationLeaseCtx, op.ApplyID)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to load parent apply for operation drive. Operation will not be driven", "operation_parent_load_error",
			append(op.LogAttrs(),
				"driver", driverID, "error", err)...)
		return claimSpent
	}
	if apply == nil {
		s.logger.Error("operator: parent apply not found for claimed operation; operation will not be driven",
			append(op.LogAttrs(),
				"driver", driverID)...)
		metrics.RecordOperatorClaimFailure(ctx, "operation_parent_missing")
		return claimSpent
	}
	if state.IsTerminalApplyState(apply.State) {
		stoppedParentRequest, err := s.stoppedRolloutDeliverableRequest(operationLeaseCtx, apply)
		if err != nil {
			s.logClaimFailure(ctx, "operator: failed to load pending control requests for stopped parent apply. Operation will not be driven", "operation_parent_load_error",
				append(apply.LogAttrs(),
					"driver", driverID, "apply_operation_id", op.ID,
					"operation_deployment", op.Deployment, "error", err)...)
			return claimSpent
		}
		if stoppedParentRequest == "" {
			s.reconcileClaimedOperationFromTerminalParent(operationLeaseCtx, driverID, op, apply)
			if err := s.completeStopForStoodDownRollout(operationLeaseCtx, driverID, apply); err != nil {
				s.logger.Error("operator: failed to settle pending stop for stopped rollout whose claimed operation stood down; stop stays pending",
					append(apply.LogAttrs(),
						"driver", driverID, "apply_operation_id", op.ID,
						"operation_deployment", op.Deployment, "error", err)...)
			}
			return claimSpent
		}
		s.logger.Info("operator: driving operation of stopped rollout to deliver pending control request",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "operation", stoppedParentRequest)...)
	}

	// The claimed operation row's deployment is the authoritative routing key; an
	// empty deployment is a corrupt row with no routing key, so fail closed.
	if op.Deployment == "" {
		s.logger.Error("operator: claimed operation is missing deployment metadata; operation will not be driven",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID)...)
		metrics.RecordOperatorClaimFailure(ctx, "missing_operation_deployment")
		return claimSpent
	}

	// A pending start queues again the operations a stop caught before they
	// started. Requeuing them before the projection keeps the rollout reading
	// as queued work, not stopped, at each member handoff while the start
	// works through the members ahead of them, and renders them queued rather
	// than stopped. Authorized by this operation's own lease.
	if err := s.requeueNeverStartedOperationsForPendingStart(operationLeaseCtx, driverID, apply); err != nil {
		s.logger.Error("operator: failed to requeue never-started stopped operations for pending start request; operation will not be driven",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
		return claimSpent
	}

	preDrive, err := s.projectParentBeforeOperationDrive(operationLeaseCtx, driverID, op, apply)
	if err != nil {
		s.logger.Error("operator: failed to prepare the parent apply for the operation drive. Operation will not be driven",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
		return claimSpent
	}
	// Heartbeat the operation row on the apply heartbeat cadence so a peer driver
	// does not re-claim it during a long drive. The heartbeat writes under the
	// operation lease, so a lost operation lease cancels the run.
	runCtx, cancelRun := context.WithCancel(operationLeaseCtx)
	defer cancelRun()
	stopHeartbeat := s.startApplyOperationHeartbeat(runCtx, driverID, op, apply, cancelRun)
	defer stopHeartbeat()

	// Attach under the heartbeat: observer setup reads storage and resolves
	// target clients, and the operation lease must not go stale meanwhile. A
	// lease lost during setup cancels runCtx, so the drive below stops at once.
	s.attachRolloutObserver(runCtx, driverID, op, apply, preDrive)
	observerGeneration := s.resumeObserverGeneration(apply.ID)

	// Suppress the per-driver terminal observer: the aggregate terminal summary
	// is published once by the projection CAS winner, not per deployment.
	resumed, resumeErr := s.resumeClaimedApplyWithOptions(runCtx, driverID, apply, op.ID, op.Deployment,
		resumeClaimedApplyOptions{suppressRecoveredObserver: true, cutover: cutover, projectionOwnsGauge: preDrive.OwnsActiveAppliesGauge, operationKey: op.OperationKey})
	stopHeartbeat()
	if errors.Is(resumeErr, tern.ErrDeferredCutoverDriveHandedBack) {
		s.handBackDeferredCutoverDrive(ctx, driverID, apply, op, opLease, false)
		return claimSpent
	}
	if !resumed && errors.Is(resumeErr, tern.ErrNoTasksForApplyOperation) {
		// The drive failed closed: the operation has no tasks, so it can never
		// make progress. Terminalize it now rather than leaving it to be
		// re-leased on every poll once its heartbeat goes stale.
		//
		// Reload the parent apply first: the pre-drive projection may already
		// have moved the durable parent from pending to running, and the
		// failure projection CAS expects the current durable state. Failing
		// against the stale pre-drive apply would miss the CAS and strand the
		// parent apply running.
		failApply := apply
		if reloaded, reloadErr := s.storage.Applies().Get(operationLeaseCtx, apply.ID); reloadErr != nil {
			s.logger.Error("operator: failed to reload parent apply before failing task-less operation; using pre-drive apply state",
				append(apply.LogAttrs(),
					"driver", driverID, "apply_operation_id", op.ID,
					"operation_deployment", op.Deployment, "error", reloadErr)...)
		} else if reloaded != nil {
			failApply = reloaded
		}
		s.failOperationWithoutTasks(operationLeaseCtx, operationLeaseCtx, driverID, op, failApply)
		return claimSpent
	}
	if !resumed && errors.Is(resumeErr, tern.ErrApplyTaskRowMissing) {
		// The drive failed closed: a task it loaded has no row, so the rows that
		// remain would derive a verdict the vanished task never earned. Leave
		// the operation row as found and claimable; resumeClaimedApply already
		// logged and counted the cause.
		return claimSpent
	}
	if !resumed && errors.Is(resumeErr, tern.ErrTaskVerdictRefused) {
		// The drive stored some of its tasks' verdicts and storage refused
		// another, so the task set is only partly settled. Deriving the
		// operation from it would let a stored failure terminalize the row over
		// the task whose verdict never landed, and a terminal operation gets no
		// next claim to finish the job. Leave the operation row as found and
		// claimable; the next claim reads every task as stored and settles it.
		return claimSpent
	}

	// Persist the operation row from its OWN tasks — even when the drive returned
	// an error. Unlike the single-op path, a multi-op drive has no
	// reconcileUnclaimableParent fallback (it never claims the parent), so a
	// remote rejection that durably failed this operation's tasks must be
	// promoted to the operation row here or the operation would stay running and
	// be re-leased forever. markOperationFromOwnResult derives the operation from
	// its tasks: a still-running task set leaves it claimable (a benign no-op),
	// while a terminal task set terminalizes it.
	//
	// An operation its remote apply settled before reaching arrives the same
	// way: the drive failed its tasks with that reason.
	if !s.recordOperationResult(operationLeaseCtx, driverID, apply, op) {
		return claimSpent
	}

	// If a stop is pending, terminalize any still-pending sibling operations to
	// stopped before deriving the parent, so the rollout can settle. Authorized
	// by this operation's own lease (the 6a op-lease branch).
	if err := s.stopPendingOperationsForPendingStop(operationLeaseCtx, driverID, apply); err != nil {
		s.logger.Error("operator: failed to stop pending sibling operations for pending stop request; derived apply state not updated",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
		return claimSpent
	}
	if err := s.cancelPendingOperationsForPendingCancel(operationLeaseCtx, driverID, apply); err != nil {
		s.logger.Error("operator: failed to cancel pending sibling operations for pending cancel request; derived apply state not updated",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
		return claimSpent
	}

	// Reload the parent so the projection re-derives against the durable
	// apply.State (its terminal-to-non-terminal guard), then move it via the CAS.
	finalApply, err := s.storage.Applies().Get(operationLeaseCtx, apply.ID)
	if err != nil {
		s.logger.Error("operator: failed to reload parent apply after operation drive; derived apply state not updated",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
		return claimSpent
	}
	if finalApply == nil {
		s.logger.Error("operator: parent apply not found after operation drive; derived apply state not updated",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment)...)
		return claimSpent
	}

	result, err := s.updateApplyStateFromOperations(operationLeaseCtx, driverID, finalApply, allowLeaseScopedFailedReopen)
	if err != nil {
		s.logger.Error("operator: failed to update derived apply state from apply_operations",
			append(finalApply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
		return claimSpent
	}
	if !rolloutInFlight(result) {
		// The rollout stopped or settled, so this process's observer has
		// stopped watching and the next claim of a resumed rollout needs a
		// fresh one.
		s.forgetResumeObserverGeneration(apply.ID, observerGeneration)
	}

	// Settle what the apply resolved before the summary is published: a command
	// the apply outran is disclosed by the summary, which is published once and
	// never re-rendered, so a request still pending here yields a summary that
	// says nothing about it. A settle failure is logged and the summary published
	// anyway — an unsettled request is recoverable by a later drive or, once the
	// apply is quiescent and undriven, by the reaper's stranded control-request
	// sweep; a summary this projection alone owed is not.
	// Like the terminal summary, the merge gate request depends only on the
	// apply settling to terminal success; record it before control-request
	// settlement so a settle error cannot suppress it.
	s.recordMergeGateIfApplyResolved(operationLeaseCtx, driverID, finalApply, result.DerivedState)

	settleErr := s.completePendingControlRequestsIfApplyResolved(operationLeaseCtx, s.driverLogger(driverID), finalApply.ID)
	if settleErr != nil {
		s.logger.Error("operator: failed to complete pending control requests for resolved apply; terminal summary will omit the command",
			append(finalApply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", settleErr)...)
	}

	// Publish the apply-level terminal summary if this drive's projection won the
	// swap that terminalized the parent.
	s.publishTerminalSummaryIfWon(operationLeaseCtx, driverID, finalApply, result)

	if settleErr != nil {
		return claimSpent
	}
	if !resumed {
		// The operation row was persisted from tasks a failed drive left behind;
		// a failed drive keeps the poll cadence rather than re-running the ladder.
		s.logger.Debug("operator: a drive that returned an error does not run the claim ladder again; the driver waits for its next wake or tick",
			append(finalApply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", resumeErr)...)
		return claimSpent
	}
	return s.settledOperationOutcome(ctx, driverID, op)
}

// settledOperationOutcome reports whether the operation a successful drive just
// settled lets the driver run the claim ladder again at once. Every settled
// state does except failed_retryable: that is the one settled state the copy
// claim offers again immediately, so re-running the ladder on it would spend
// that operation's retry budget back to back rather than one attempt per poll
// (ST-9).
func (s *Service) settledOperationOutcome(ctx context.Context, driverID int, op *storage.ApplyOperation) claimOutcome {
	current, err := s.storage.ApplyOperations().Get(ctx, op.ID)
	if err != nil {
		s.logger.Warn("operator: could not re-read the operation this driver settled; the driver waits for its next wake or tick before claiming again",
			append(op.LogAttrs(), "driver", driverID, "error", err)...)
		return claimSpent
	}
	if current == nil {
		s.logger.Warn("operator: the operation this driver settled is no longer stored; the driver waits for its next wake or tick before claiming again",
			append(op.LogAttrs(), "driver", driverID)...)
		return claimSpent
	}
	if state.IsState(current.State, state.ApplyOperation.FailedRetryable) {
		s.logger.Debug("operator: the operation this driver settled is failed_retryable; its retry waits for the next wake or tick",
			append(op.LogAttrs(), "driver", driverID)...)
		return claimSpent
	}
	return claimSettled
}

// recoverApplyOperationCutover claims the next barrier-parked operation whose
// deployment-ordered turn it is to cut over and drives it through its swap. It is
// the cutover counterpart to recoverApplyOperation's copy claim: the storage
// predicate (FindNextApplyOperationCutover) only returns operations of a
// multi-operation barrier apply, so the drive always runs under the operation
// lease only and the parent applies row is settled by the projection CAS. With
// one operation per apply today nothing parks at the barrier, so this is dormant
// until the multi-deployment fan-out lands.
//
// Every outcome but claimFellThrough spends the pass, so the caller does not
// also run the normal copy-operation claim: an operation was claimed (whether
// or not the drive that followed succeeded) or the claim itself errored. The
// pass is claimSettled only when the claimed swap settled its operation, which
// is what makes the next operation's cutover claimable. It falls through only
// when nothing is ready to cut over.
func (s *Service) recoverApplyOperationCutover(ctx context.Context, driverID int, owner string) claimOutcome {
	op, err := s.storage.ApplyOperations().FindNextApplyOperationCutover(ctx, owner, s.dataPlaneDriverCapClaimOptions()...)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to claim apply_operation cutover", "operation_cutover_storage_error",
			"driver", driverID, "lease_owner", owner, "error", err)
		return claimSpent
	}
	if op == nil {
		s.logger.Debug("operator: no apply_operation to cut over", "driver", driverID)
		return claimFellThrough
	}
	defer s.markDriverBusy(ctx)()

	// The claim rotated a fresh operation lease onto the row; it is the
	// capability that guards this operation's writes, so fail closed if missing.
	opLease := op.Lease()
	if !opLease.Valid() {
		s.logger.Error("operator: claimed apply_operation cutover without a valid operation lease token; operation will not be driven",
			append(op.LogAttrs(),
				"driver", driverID, "lease_owner", owner)...)
		metrics.RecordOperatorClaimFailure(ctx, "missing_operation_cutover_lease_token")
		return claimSpent
	}
	// The cutover drive holds an operation lease exactly as the copy drive does,
	// so it hands it back the same way: registered for shutdown to drain, and
	// cleared when the drive ends so the row does not read as driven to the
	// lease-only expiry gate. Registered after the tracker so LIFO runs the
	// release first, while this drive still owns the lease.
	defer s.trackHeldOperationClaim(op, opLease)()
	defer s.releaseFinishedOperationClaim(ctx, driverID, op, opLease)

	// The cutover predicate already gates to multi-operation barrier applies, but
	// the operation-lease-only drive (and its parent-write suppression) is only
	// correct for a genuine multi-operation apply, so verify the set before
	// driving rather than trusting the claim alone.
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, op.ApplyID)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to list operations for claimed cutover. Operation will not be driven", "operation_cutover_set_list_error",
			append(op.LogAttrs(),
				"driver", driverID, "lease_owner", owner, "error", err)...)
		return claimSpent
	}
	if len(ops) <= 1 || !operationSetContainsID(ops, op.ID) {
		s.logger.Error("operator: claimed cutover operation is not part of a multi-operation apply set; operation will not be driven",
			append(op.LogAttrs(),
				"driver", driverID, "lease_owner", owner, "operation_count", len(ops))...)
		metrics.RecordOperatorClaimFailure(ctx, "operation_cutover_set_invalid")
		return claimSpent
	}

	return s.driveClaimedMultiOperation(ctx, driverID, op, opLease, true)
}

// recoverApplyPendingStop drives stop reconciliation for an apply that has a
// pending stop or cancel request but no claimable operation to carry it. A
// cancel takes the same path as a stop, except that the pending operations it
// reaches settle as cancelled rather than stopped. These cases reach here:
//   - an apply whose operation row is still pending while its task is already
//     running (a direct data-plane apply marks the task running before the
//     operator claims the operation);
//   - an on_failure "continue" rollout where a failed earlier sibling left only
//     terminal and pending operations;
//   - a rollout between members, where one member finished and the next has
//     not started;
//   - an apply whose operations are all still pending.
//
// In each, the claim gate keeps the pending operations from starting while the
// request pends, so the normal operation-claim path never drives the apply and
// its request would strand forever. This path claims the apply directly. A
// request whose rollout members never started settles them in storage;
// otherwise the request is driven through the data plane so the engine halts
// and the tasks settle, and the pending operation rows are then terminalized
// from what the drive landed. Finally the parent is re-derived and the request
// is completed once it has reached every operation.
//
// The pass is spent when an apply was claimed, whether the reconciliation that
// followed succeeded, hit an error, or the claim returned an invalid lease, so
// the caller does not also run the normal operation claim; it is claimSettled
// only when the stop landed and every write after it did too. It falls through
// when no apply needed reconciliation, and when the claim itself errored: a
// failed claim did no work and holds no lease, so the pass moves on to the
// operation claim instead of letting a persistent storage error on this path
// starve every other claim the driver ladder runs after it.
func (s *Service) recoverApplyPendingStop(ctx context.Context, driverID int, owner string) claimOutcome {
	apply, err := s.storage.Applies().FindNextApplyForStopReconciliation(ctx, owner)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to claim apply for stop reconciliation", "stop_reconciliation_claim_error",
			"driver", driverID, "lease_owner", owner, "error", err)
		return claimFellThrough
	}
	if apply == nil {
		s.logger.Debug("operator: no apply needs stop reconciliation", "driver", driverID)
		return claimFellThrough
	}
	defer s.markDriverBusy(ctx)()

	lease := apply.Lease()
	if !lease.Valid() {
		s.logger.Error("operator: claimed apply for stop reconciliation without a valid lease token; skipping",
			append(apply.LogAttrs(),
				"driver", driverID, "lease_owner", owner)...)
		metrics.RecordOperatorClaimFailure(ctx, "stop_reconciliation_missing_lease_token")
		return claimSpent
	}
	applyLeaseCtx := storage.WithApplyLease(ctx, lease)

	cancelPending, err := s.storage.ControlRequests().GetPending(applyLeaseCtx, apply.ID, storage.ControlOperationCancel)
	if err != nil {
		s.logger.Error("operator: failed to load pending cancel request during stop reconciliation; apply left for the next tick",
			append(apply.LogAttrs(),
				"driver", driverID, "error", err)...)
		return claimSpent
	}
	stopPending, err := s.storage.ControlRequests().GetPending(applyLeaseCtx, apply.ID, storage.ControlOperationStop)
	if err != nil {
		s.logger.Error("operator: failed to load pending stop request during stop reconciliation; apply left for the next tick",
			append(apply.LogAttrs(),
				"driver", driverID, "error", err)...)
		return claimSpent
	}
	// A rollout's pending members that no engine ever took up have nothing on
	// any target to halt, so the request settles them in storage alone, as
	// cancelled under a cancel and stopped under a stop. A stop stored for an
	// engine that cannot pause settles them cancelled too, so the members are
	// never reported resumable on an engine where a stop is permanent (CO-8). The whole-apply drive
	// is not used for them: a rollout's remote applies belong to its
	// operations, not to the parent, so that drive would read the parent's
	// missing remote apply as an ambiguous dispatch and fail the rollout
	// instead of stopping or cancelling it.
	neverStarted, err := s.rolloutPendingMembersNeverStarted(applyLeaseCtx, apply)
	if err != nil {
		s.logger.Error("operator: failed to inspect pending operations during stop reconciliation; apply left for the next tick",
			append(apply.LogAttrs(),
				"driver", driverID, "error", err)...)
		return claimSpent
	}
	if neverStarted {
		settlesCancelled := cancelPending != nil || tern.StopTerminatesChange(apply.DatabaseType)
		s.logger.Info("operator: settling never-started rollout members in storage; no engine work exists to halt",
			append(apply.LogAttrs(), "driver", driverID, "cancel", cancelPending != nil, "settles_cancelled", settlesCancelled)...)
		if settlesCancelled {
			if err := s.markPendingOperationsCancelled(applyLeaseCtx, driverID, apply); err != nil {
				s.logger.Error("operator: failed to cancel never-started rollout members during stop reconciliation",
					append(apply.LogAttrs(),
						"driver", driverID, "error", err)...)
				return claimSpent
			}
		} else if err := s.markPendingOperationsStopped(applyLeaseCtx, driverID, apply); err != nil {
			s.logger.Error("operator: failed to stop never-started rollout members during stop reconciliation",
				append(apply.LogAttrs(),
					"driver", driverID, "error", err)...)
			return claimSpent
		}
		return s.settleStopReconciliation(applyLeaseCtx, driverID, apply)
	}
	s.logger.Info("operator: a pending operation may hold engine work; driving the request through the data plane",
		append(apply.LogAttrs(), "driver", driverID, "cancel", cancelPending != nil)...)

	// Drive the pending stop through the data plane before terminalizing any
	// rows. The data-plane drive (ResumeApply -> processPendingStopControlRequest
	// -> stopOwnedApply) halts live engine work and sets the apply's tasks to
	// stopped. Without it, an apply whose operation row is still pending while its
	// task is already running would have its operation and apply rows marked
	// stopped while the task keeps running, leaving no stopped task for a later
	// start to resume. applyOperationID 0 selects the whole-apply drive: this path
	// holds the apply lease, not an operation lease, because no single operation
	// is carrying the stop.
	// resumeClaimedApply returns (true, nil) on success and (false, err) on every
	// failure, so the error is the only signal we need here.
	if _, err := s.resumeClaimedApply(applyLeaseCtx, driverID, apply, 0, ""); err != nil {
		// Fail closed: leave the pending stop and pending operation rows untouched
		// so the next tick reclaims this apply and retries the data-plane stop.
		s.logger.Error("operator: failed to drive data-plane stop during stop reconciliation",
			append(apply.LogAttrs(),
				"driver", driverID, "error", err)...)
		return claimSpent
	}

	// The data-plane drive halted the tasks and completed the control request,
	// but it does not touch apply_operations rows. Terminalize the still-pending
	// operations, as cancelled under a cancel and stopped otherwise, so the
	// derived parent state below matches the request and the operation rows match
	// the halted tasks. The request is already completed, so this goes through
	// the unguarded helpers rather than the post-drive sweeps, which would no-op
	// without a pending request.
	outcome, err := s.stopReconciliationOutcome(applyLeaseCtx, apply, stopPending != nil)
	if err != nil {
		s.logger.Error("operator: failed to read what the stop reconciliation drive landed; pending operations left for the next tick",
			append(apply.LogAttrs(),
				"driver", driverID, "error", err)...)
		return claimSpent
	}
	switch outcome {
	case stopReconciliationCancels:
		if err := s.markPendingOperationsCancelled(applyLeaseCtx, driverID, apply); err != nil {
			s.logger.Error("operator: failed to cancel pending sibling operations during stop reconciliation",
				append(apply.LogAttrs(),
					"driver", driverID, "error", err)...)
			return claimSpent
		}
	case stopReconciliationStops:
		if err := s.markPendingOperationsStopped(applyLeaseCtx, driverID, apply); err != nil {
			s.logger.Error("operator: failed to stop pending sibling operations during stop reconciliation",
				append(apply.LogAttrs(),
					"driver", driverID, "error", err)...)
			return claimSpent
		}
	default:
		// The drive settled the cancel without cancelling the apply, as it
		// does when the data plane refuses one, and no stop was pending, so
		// the operator's latest intent leaves the pending operations to run.
		s.logger.Info("operator: stop reconciliation drive landed neither a stop nor a cancel; pending operations left for the operation claim",
			append(apply.LogAttrs(), "driver", driverID)...)
	}

	return s.settleStopReconciliation(applyLeaseCtx, driverID, apply)
}

// rolloutPendingMembersNeverStarted reports whether a pending stop or cancel
// can settle a rollout's pending members in storage alone: the apply is a
// rollout of more than one operation, at least one operation is pending, and
// every pending operation is one no engine ever took up, never claimed,
// holding no remote apply, and with every task still pending. A
// single-operation apply is always driven, because its pending operation can
// carry a task the data plane already started.
func (s *Service) rolloutPendingMembersNeverStarted(ctx context.Context, apply *storage.Apply) (bool, error) {
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return false, fmt.Errorf("list apply_operations for apply %s: %w", apply.ApplyIdentifier, err)
	}
	if len(ops) < 2 {
		return false, nil
	}
	sawPending := false
	for _, op := range ops {
		if !state.IsState(op.State, state.ApplyOperation.Pending) {
			continue
		}
		sawPending = true
		if op.StartedAt != nil || op.ExternalID != "" {
			return false, nil
		}
		tasks, err := s.storage.Tasks().GetByApplyOperationID(ctx, op.ID)
		if err != nil {
			return false, fmt.Errorf("load tasks of apply_operation %d for apply %s: %w", op.ID, apply.ApplyIdentifier, err)
		}
		for _, task := range tasks {
			if !state.IsState(task.State, state.Task.Pending) {
				return false, nil
			}
		}
	}
	return sawPending, nil
}

// stopReconciliationOutcome is how the pending operations a stop
// reconciliation drive leaves behind settle.
type stopReconciliationOutcome int

const (
	// stopReconciliationLeaves leaves them pending for the operation claim.
	stopReconciliationLeaves stopReconciliationOutcome = iota
	// stopReconciliationStops settles them stopped.
	stopReconciliationStops
	// stopReconciliationCancels settles them cancelled.
	stopReconciliationCancels
)

// stopReconciliationOutcome decides, from what the drive left in storage, how
// the pending operations settle. They settle cancelled only when the drive
// cancelled the apply: a cancel still pending after the drive has not reached
// the data plane, whether it arrived while the drive ran or the data plane
// refused it, so recording it applied would leave stopped engine work behind
// that nothing cancels. That cancel stays pending for the next drive to
// deliver. Otherwise they settle stopped when a stop was pending before the
// drive, or cancelled when the engine cannot pause (CO-8), and are left to run
// when it was not.
func (s *Service) stopReconciliationOutcome(ctx context.Context, apply *storage.Apply, stopPendingBeforeDrive bool) (stopReconciliationOutcome, error) {
	stored, err := s.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		return stopReconciliationLeaves, fmt.Errorf("reload apply %s: %w", apply.ApplyIdentifier, err)
	}
	if stored == nil {
		return stopReconciliationLeaves, fmt.Errorf("reload apply %s: %w", apply.ApplyIdentifier, storage.ErrApplyNotFound)
	}
	if state.IsState(stored.State, state.Apply.Cancelled) {
		return stopReconciliationCancels, nil
	}
	if !stopPendingBeforeDrive {
		return stopReconciliationLeaves, nil
	}
	if tern.StopTerminatesChange(apply.DatabaseType) {
		return stopReconciliationCancels, nil
	}
	return stopReconciliationStops, nil
}

// settleStopReconciliation re-derives the apply from its operation rows once
// stop reconciliation has terminalized the pending ones, settles the control
// requests a resolved apply no longer needs, and publishes the terminal
// summary when the derivation settled the rollout.
func (s *Service) settleStopReconciliation(applyLeaseCtx context.Context, driverID int, apply *storage.Apply) claimOutcome {
	finalApply, err := s.storage.Applies().Get(applyLeaseCtx, apply.ID)
	if err != nil {
		s.logger.Error("operator: failed to reload apply during stop reconciliation; derived apply state not updated",
			append(apply.LogAttrs(),
				"driver", driverID, "error", err)...)
		return claimSpent
	}
	if finalApply == nil {
		s.logger.Error("operator: apply not found during stop reconciliation; derived apply state not updated",
			append(apply.LogAttrs(),
				"driver", driverID)...)
		return claimSpent
	}

	result, err := s.updateApplyStateFromOperations(applyLeaseCtx, driverID, finalApply, allowLeaseScopedFailedReopen)
	if err != nil {
		s.logger.Error("operator: failed to update derived apply state during stop reconciliation",
			append(finalApply.LogAttrs(),
				"driver", driverID, "error", err)...)
		return claimSpent
	}

	// Like the terminal summary, the merge gate request depends only on the
	// apply settling to terminal success (the data-plane apply can complete
	// while a stop was requested); record it before control-request
	// settlement so a settle error cannot suppress it.
	s.recordMergeGateIfApplyResolved(applyLeaseCtx, driverID, finalApply, result.DerivedState)

	// Settle first so the summary below can disclose a command this apply outran;
	// see recoverApplyOperation for why a settle failure does not hold it back.
	settleErr := s.completePendingControlRequestsIfApplyResolved(applyLeaseCtx, s.driverLogger(driverID), finalApply.ID)
	if settleErr != nil {
		s.logger.Error("operator: failed to complete pending control requests after stop reconciliation; terminal summary will omit the command",
			append(finalApply.LogAttrs(),
				"driver", driverID, "error", settleErr)...)
	}

	// A multi-operation apply that settles terminal here (stop reconciliation has
	// no operation drive to publish on its behalf) still owes its single terminal
	// summary; publish it if this projection won the terminal swap.
	s.publishTerminalSummaryIfWon(applyLeaseCtx, driverID, finalApply, result)
	if settleErr != nil {
		return claimSpent
	}
	return claimSettled
}

// recoverApplyOperationProjection settles an apply whose operation rows have all
// reached a terminal state while the apply itself is still non-terminal: a
// parent left behind its own children because a drive stopped between writing
// its terminal operation row and projecting that outcome onto the parent.
//
//	apply_operations              applies
//	┌──────────────────┐          ┌──────────────────────────┐
//	│ id=8  completed  │          │ id=7  running  ← stranded│
//	│ id=9  completed  │  ──✗──▶  └──────────────────────────┘
//	└──────────────────┘            the projection never ran
//	  every child settled           the target stays blocked
//
// Nothing else recovers it. No operation-level claim arm matches a fully
// terminal operation set, the parent's own state never moves again, and the
// one-active-apply guard keeps refusing new applies for that target until it
// does. Re-deriving the parent from its operations is the entire repair — no
// engine work is driven, because the operations already carry their outcomes.
//
// The pass is spent when this driver claimed an apply here, including on
// failure, so a repair that could not complete is retried rather than falling
// through to claim new work behind a target that is still blocked; it is
// claimSettled only when the repair moved the parent. It falls through when
// nothing needs repair, and when the claimed apply turned out to be held open
// on purpose — by a generation manifest awaiting dispatches or by an operation
// an operator can start again — so the pass moves on to claim operation work.
func (s *Service) recoverApplyOperationProjection(ctx context.Context, driverID int, owner string) claimOutcome {
	apply, err := s.storage.Applies().FindNextApplyForOperationProjection(ctx, owner)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to claim apply for operation projection", "operation_projection_claim_error",
			"driver", driverID, "lease_owner", owner, "error", err)
		return claimSpent
	}
	if apply == nil {
		s.logger.Debug("operator: no apply needs operation projection", "driver", driverID)
		return claimFellThrough
	}
	defer s.markDriverBusy(ctx)()

	lease := apply.Lease()
	if !lease.Valid() {
		s.logger.Error("operator: claimed apply for operation projection without a valid lease token; the apply stays non-terminal and its target stays blocked until a later tick reclaims it",
			append(apply.LogAttrs(),
				"driver", driverID, "lease_owner", owner)...)
		metrics.RecordOperatorClaimFailure(ctx, "operation_projection_missing_lease_token")
		return claimSpent
	}
	applyLeaseCtx := storage.WithApplyLease(ctx, lease)

	s.logger.Info("operator: claimed an apply whose operations have all settled while it stayed non-terminal; deriving its state from them",
		append(apply.LogAttrs(),
			"driver", driverID, "lease_owner", owner)...)

	result, err := s.updateApplyStateFromOperations(applyLeaseCtx, driverID, apply, allowLeaseScopedFailedReopen)
	if err != nil {
		s.logger.Error("operator: failed to derive apply state from its settled operations; the apply stays non-terminal and its target stays blocked until a later tick reclaims it",
			append(apply.LogAttrs(),
				"driver", driverID, "error", err)...)
		return claimSpent
	}
	if !result.Swapped && result.ManifestHeld {
		// A deployment-keyed apply whose attached operations have all settled
		// matches the claim predicate while its generation manifest still
		// expects siblings. That is a healthy rollout awaiting dispatches, not
		// a stranded parent: the derive held it open, the claim refreshed the
		// heartbeat so it is not reconsidered until the staleness window
		// elapses again, and this driver's tick moves on to claim real
		// operation work — including the very dispatches the manifest waits for.
		s.logger.Info("operator: claimed apply is a deployment-keyed rollout whose generation manifest still expects operations that have not attached; it stays open for the declared dispatches and needs no repair",
			append(apply.LogAttrs(),
				"driver", driverID, "operation_count", result.OperationCount)...)
		return claimFellThrough
	}
	if !result.Swapped && result.HeldByResumableChild {
		// Every operation is terminal, which is what the claim predicate matches
		// on, but one of them is stopped and an operator can start it again. The
		// parent is already showing the state that says so, and holding it open
		// is what keeps that start claimable, so there is nothing to repair here
		// and no warning to raise. The claim refreshed the heartbeat; this
		// driver's tick moves on to claim real work.
		s.logger.Info("operator: claimed apply is held open by an operation an operator can start again; it stays open for that start and needs no repair",
			append(apply.LogAttrs(),
				"driver", driverID, "derived_state", result.DerivedState,
				"operation_count", result.OperationCount)...)
		return claimFellThrough
	}
	if !result.Swapped {
		// The claim refreshed the heartbeat, so this apply is not reconsidered
		// until the staleness window elapses again. Warn rather than debug: a
		// terminal operation set that does not derive a terminal parent means the
		// projection and the claim predicate disagree, and the target stays
		// blocked in the meantime.
		s.logger.Warn("operator: settled operations did not move the apply out of its non-terminal state; its target stays blocked until the state changes or an operator reconciles it",
			append(apply.LogAttrs(),
				"driver", driverID, "derived_state", result.DerivedState,
				"operation_count", result.OperationCount)...)
		return claimSpent
	}
	metrics.RecordOperatorOperationProjectionRepair(ctx, apply.Database, apply.Deployment, apply.Environment, result.DerivedState)

	// The drive that settled these operations never stored the parent's
	// outcome, so it never released the apply either: a drive releases only
	// after its own parent write lands. A projection that owns the gauge already
	// moved it; for a single-operation apply this repair is the one stored
	// transition of the parent, so it moves the gauge here.
	if !result.OwnsActiveAppliesGauge {
		adjustActiveAppliesForProjectedTransition(ctx, apply, result.PreviousState, result.DerivedState)
	}

	// The repair can settle the apply to terminal success, which owes the same
	// merge gate request a drive tail records.
	s.recordMergeGateIfApplyResolved(applyLeaseCtx, driverID, apply, result.DerivedState)

	// Settle first so the summary below can disclose a command this apply outran;
	// see recoverApplyOperation for why a settle failure does not hold it back.
	settleErr := s.completePendingControlRequestsIfApplyResolved(applyLeaseCtx, s.driverLogger(driverID), apply.ID)
	if settleErr != nil {
		s.logger.Error("operator: failed to complete pending control requests after deriving apply state from its settled operations; terminal summary will omit the command",
			append(apply.LogAttrs(),
				"driver", driverID, "error", settleErr)...)
	}

	// No operation drive is left to publish on this apply's behalf, so this
	// projection owes the single terminal summary if it won the terminal swap.
	s.publishTerminalSummaryIfWon(applyLeaseCtx, driverID, apply, result)
	if settleErr != nil {
		return claimSpent
	}
	return claimSettled
}

// stoppedRolloutDeliverableRequest reports which pending control request a
// drive of a stopped rollout exists to deliver: start, which resumes the
// rollout, or cancel, which ends it. A stopped apply is terminal but not
// settled, and these are the two requests that still act on it; the claim arms
// lease a stopped operation only for one of them. It returns "" when the apply
// is not stopped or neither request is pending, in which case a claimed
// operation mirrors its parent. Start is reported when both are pending, since
// the drive delivers a pending cancel before it resumes anything.
func (s *Service) stoppedRolloutDeliverableRequest(ctx context.Context, apply *storage.Apply) (storage.ControlOperation, error) {
	if !state.IsState(apply.State, state.Apply.Stopped) {
		return "", nil
	}
	for _, operation := range []storage.ControlOperation{storage.ControlOperationStart, storage.ControlOperationCancel} {
		controlReq, err := s.storage.ControlRequests().GetPending(ctx, apply.ID, operation)
		if err != nil {
			return "", fmt.Errorf("load pending %s request for stopped apply %s (%d): %w", operation, apply.ApplyIdentifier, apply.ID, err)
		}
		if controlReq != nil {
			return operation, nil
		}
	}
	return "", nil
}

// completeStopForStoodDownRollout settles a stop left pending on a stopped
// rollout for an operation drive that has since stood down. A stop that
// withdraws a queued start after a claim has moved an operation on stays
// pending for that drive, but a drive that reads the parent only after the
// withdrawal finds nothing to deliver and mirrors the parent instead of
// resuming. Once every operation rests again the stop has reached them all, so
// it is answered here; while a sibling drive is still working, the stop stays
// pending for that drive to deliver (CO-4). No-op unless the apply is stopped
// with a stop pending.
func (s *Service) completeStopForStoodDownRollout(ctx context.Context, driverID int, apply *storage.Apply) error {
	if !state.IsState(apply.State, state.Apply.Stopped) {
		return nil
	}
	if err := s.stopPendingOperationsForPendingStop(ctx, driverID, apply); err != nil {
		return err
	}
	return s.completeLandedStopForHeldOpenApply(ctx, s.driverLogger(driverID), apply)
}

// stoppedRolloutCancelPending reports whether a stopped apply has a pending
// cancel. The caller must have established that the apply is stopped.
func (s *Service) stoppedRolloutCancelPending(ctx context.Context, apply *storage.Apply) (bool, error) {
	controlReq, err := s.storage.ControlRequests().GetPending(ctx, apply.ID, storage.ControlOperationCancel)
	if err != nil {
		return false, fmt.Errorf("load pending cancel request for stopped apply %s (%d): %w", apply.ApplyIdentifier, apply.ID, err)
	}
	return controlReq != nil, nil
}

// stopPendingOperationsForPendingStop terminalizes still-pending sibling
// operations to stopped when the apply has a pending stop request, so the
// rollout can settle instead of stranding running with siblings the claim gate
// keeps from ever starting. No-op when no stop is pending.
func (s *Service) stopPendingOperationsForPendingStop(ctx context.Context, driverID int, apply *storage.Apply) error {
	controlReq, err := s.storage.ControlRequests().GetPending(ctx, apply.ID, storage.ControlOperationStop)
	if err != nil {
		return fmt.Errorf("load pending stop request for apply %s (%d): %w", apply.ApplyIdentifier, apply.ID, err)
	}
	if controlReq == nil {
		return nil
	}
	return s.markPendingOperationsStopped(ctx, driverID, apply)
}

// markPendingOperationsStopped terminalizes every still-pending operation of the
// apply to stopped. Callers must have already established the stop intent — a
// pending stop request, or a completed data-plane stop drive — because this does
// not re-check the control request. That lets it run after the data-plane drive
// has already completed the stop request, where the pending-stop guard in
// stopPendingOperationsForPendingStop would otherwise short-circuit to a no-op.
func (s *Service) markPendingOperationsStopped(ctx context.Context, driverID int, apply *storage.Apply) error {
	stopped, err := s.storage.ApplyOperations().MarkPendingStoppedByApply(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("stop pending apply_operations for apply %s (%d): %w", apply.ApplyIdentifier, apply.ID, err)
	}
	if stopped > 0 {
		s.logger.Info("operator: stopped pending sibling operations for pending stop request",
			append(apply.LogAttrs(),
				"driver", driverID, "stopped_operation_count", stopped)...)
	}
	return nil
}

// requeueNeverStartedOperationsForPendingStart moves the operations a stop
// caught before they started back to pending while the apply has a pending
// start and neither a pending stop nor a pending cancel. Storage checks the
// requests in the same transaction as the write, so a stop or cancel accepted
// after the start keeps every operation it reached. No-op when no start is
// pending.
func (s *Service) requeueNeverStartedOperationsForPendingStart(ctx context.Context, driverID int, apply *storage.Apply) error {
	requeued, err := s.storage.ApplyOperations().RequeueNeverStartedForStartByApply(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("requeue never-started stopped apply_operations for apply %s (%d): %w", apply.ApplyIdentifier, apply.ID, err)
	}
	if requeued > 0 {
		s.logger.Info("operator: requeued never-started stopped operations for pending start request",
			append(apply.LogAttrs(),
				"driver", driverID, "requeued_operation_count", requeued)...)
	}
	return nil
}

// cancelPendingOperationsForPendingCancel terminalizes still-pending sibling
// operations to cancelled when the apply has a pending cancel request. A
// pending operation never started, so cancelling it is settling it on the
// spot; its started siblings settle through their own drives, and the rollout
// reads cancelled only once they have (deriveCancelledRollout). No-op when no
// cancel is pending.
func (s *Service) cancelPendingOperationsForPendingCancel(ctx context.Context, driverID int, apply *storage.Apply) error {
	controlReq, err := s.storage.ControlRequests().GetPending(ctx, apply.ID, storage.ControlOperationCancel)
	if err != nil {
		return fmt.Errorf("load pending cancel request for apply %s (%d): %w", apply.ApplyIdentifier, apply.ID, err)
	}
	if controlReq == nil {
		return nil
	}
	return s.markPendingOperationsCancelled(ctx, driverID, apply)
}

// markPendingOperationsCancelled terminalizes every operation of the apply
// that never started as cancelled, whether or not a cancel is still pending.
// Stop reconciliation calls it after its drive has completed the cancel.
func (s *Service) markPendingOperationsCancelled(ctx context.Context, driverID int, apply *storage.Apply) error {
	cancelled, err := s.storage.ApplyOperations().MarkPendingCancelledByApply(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("cancel pending apply_operations for apply %s (%d): %w", apply.ApplyIdentifier, apply.ID, err)
	}
	if cancelled > 0 {
		s.logger.Info("operator: cancelled pending sibling operations for pending cancel request",
			append(apply.LogAttrs(),
				"driver", driverID, "cancelled_operation_count", cancelled)...)
	}
	return nil
}

// driverLogger scopes the service logger to one driver, so settlement lines
// shared with the reaper name which driver answered.
func (s *Service) driverLogger(driverID int) *slog.Logger {
	return s.logger.With("driver", driverID)
}

// completePendingControlRequestsIfApplyResolved settles the pending control
// requests of an apply that has settled to a terminal state, so the requests do
// not stay pending forever after the rollout resolves. The apply is reloaded
// because the derived-state write operates on a copy and does not mutate the
// caller's row. The logger carries the caller's identity — a driver's id, or
// the reaper — so the settlement lines name who answered. A terminal apply is
// handed to the drive tail's own terminal sweep, which decides from the stored
// outcome whether each command took effect, so this path settles every
// operation that sweep does and discloses the same outcome; the start, which
// the drive answers itself, is settled here on top of it. A still-non-terminal
// apply resolves only its stop, and only once that stop has reached every
// operation, along with the cutover that stop superseded. No-op when nothing
// is pending.
func (s *Service) completePendingControlRequestsIfApplyResolved(ctx context.Context, logger *slog.Logger, applyID int64) error {
	apply, err := s.storage.Applies().Get(ctx, applyID)
	if err != nil {
		return fmt.Errorf("reload apply %d before completing pending control requests: %w", applyID, err)
	}
	if apply == nil {
		return fmt.Errorf("reload apply %d before completing pending control requests: %w", applyID, storage.ErrApplyNotFound)
	}
	if !state.IsTerminalApplyState(apply.State) {
		return s.completeLandedStopForHeldOpenApply(ctx, logger, apply)
	}

	// The terminal sweep settles the cutover before the stop completes, so a
	// failed settlement on a stopped apply leaves the stop pending to gate the
	// cutover off until the next pass settles it (CO-4).
	if err := tern.SettlePendingRequestsForTerminalApply(ctx, s.storage, logger, apply); err != nil {
		return err
	}
	return tern.SettlePendingStartForResolvedApply(ctx, s.storage, logger, apply)
}

// completeLandedStopForHeldOpenApply completes a pending stop request on an
// apply the rollout projection is still holding open, or on a stopped rollout
// whose claimed operation stood down (completeStopForStoodDownRollout).
//
// A stopped operation still holds its target, so a rollout an operator stopped
// can carry a running-family verdict with every one of its operations already
// terminal. The stop has landed all the same, and its request is what start
// consults: leaving it pending refuses the very start that resumes the stopped
// operation, which is the only way that rollout ever settles. Cancel is not
// completed here — the apply is not resolved, and the cancel is still
// deliverable to the next drive.
//
// Fails closed on an incomplete generation. While the manifest still declares
// operations that have not attached, a later dispatch can bring work this stop
// must halt, so the request stays pending for it.
func (s *Service) completeLandedStopForHeldOpenApply(ctx context.Context, logger *slog.Logger, apply *storage.Apply) error {
	controlReq, err := s.storage.ControlRequests().GetPending(ctx, apply.ID, storage.ControlOperationStop)
	if err != nil {
		return fmt.Errorf("load pending stop request for held-open apply %s (%d): %w", apply.ApplyIdentifier, apply.ID, err)
	}
	if controlReq == nil {
		return nil
	}
	// The stop SchemaBot records for an ended operation marks the apply as the
	// ended-operation settle's, which fails the apply and then answers the
	// stop. Completing it here would leave the apply open with nothing to
	// settle it.
	if controlReq.RequestedBy == storage.EndedOperationStopCaller {
		logger.Debug("operator: leaving SchemaBot's stop for an ended operation to the settle that fails the apply",
			apply.LogAttrs()...)
		return nil
	}

	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return fmt.Errorf("list apply_operations for held-open apply %s (%d): %w", apply.ApplyIdentifier, apply.ID, err)
	}
	if len(ops) == 0 {
		logger.Debug("operator: leaving pending stop request for held-open apply with no operation rows",
			apply.LogAttrs()...)
		return nil
	}
	if missing := apply.MissingExpectedOperationKeys(ops); len(missing) > 0 {
		logger.Debug("operator: leaving pending stop request deliverable for operations the generation manifest still expects",
			append(apply.LogAttrs(), "missing_operation_keys", missing)...)
		return nil
	}
	for _, op := range ops {
		if !state.IsApplyOperationTerminal(op.State) {
			logger.Debug("operator: leaving pending stop request for held-open apply with an operation the stop has not reached",
				append(apply.LogAttrs(),
					"operation_deployment", op.Deployment,
					"operation_state", op.State)...)
			return nil
		}
	}
	// The cutover the stop superseded is settled while the stop is still
	// pending, so a failed settlement leaves the stop gate up for the next
	// pass (CO-4).
	if err := tern.SettlePendingCutoverAfterStop(ctx, s.storage, logger, apply); err != nil {
		return fmt.Errorf("settle pending cutover superseded by stop for held-open apply %s: %w", apply.ApplyIdentifier, err)
	}
	return s.completePendingRequestForResolvedApply(ctx, logger, apply, storage.ControlOperationStop)
}

// completePendingRequestForResolvedApply completes one pending control request
// for an apply the caller has already established as resolved for that
// operation. No-op when no request of that operation is pending.
func (s *Service) completePendingRequestForResolvedApply(ctx context.Context, logger *slog.Logger, apply *storage.Apply, op storage.ControlOperation) error {
	requests := s.storage.ControlRequests()
	if requests == nil {
		return fmt.Errorf("complete pending %s request for resolved apply %s (%d): control request store is not available", op, apply.ApplyIdentifier, apply.ID)
	}
	controlReq, err := requests.GetPending(ctx, apply.ID, op)
	if err != nil {
		return fmt.Errorf("load pending %s request for resolved apply %s (%d): %w", op, apply.ApplyIdentifier, apply.ID, err)
	}
	if controlReq == nil {
		return nil
	}

	if err := requests.CompletePending(ctx, apply.ID, op); err != nil {
		return fmt.Errorf("complete pending %s request for resolved apply %s (%d): %w", op, apply.ApplyIdentifier, apply.ID, err)
	}
	logger.Info("operator: completed pending control request for resolved apply",
		append(apply.LogAttrs(), "operation", op)...)
	return nil
}

// hasMergeGateConsumer reports whether a merge gate consumer has registered
// OnMergeGateRecorded on this server. A consumer is what drains recorded
// requests and re-plans PR check state, so a nil callback means nothing would
// ever read a recorded row.
func (s *Service) hasMergeGateConsumer() bool {
	return s.OnMergeGateRecorded != nil
}

// recordMergeGateIfApplyResolved records a durable merge gate request
// once the apply has settled to terminal success. A completed apply —
// including a completed rollback — changes the live schema of its
// (environment, database type, database) target, which stales the stored plan
// check state of every other open PR planning against that target. A merge
// gate consumer reads the durable request to re-plan those PRs. Recording is
// idempotent (one request per apply) and never fails the drive tail: errors
// are logged and counted. No-op on a server with no merge gate consumer.
//
// derivedState is what this pass's projection derived for the apply. A pass
// that did not derive completed returns without reading storage, so the
// common non-terminal pass costs nothing. A completed derivation reloads the
// apply, because the derived-state write operates on a copy and a lost swap
// means the stored row, not the derivation, is the truth. The drive's own copy,
// loaded, names the apply when that reload fails.
//
// Only completed records. A failed, stopped, or cancelled apply can still have
// changed the target, since one task failing settles the apply to failed
// while earlier tasks have already cut over. A failed apply can reopen while
// sibling operations keep running, and a stopped one resumes, so recording
// there would fan out before the later cutovers. Requests are unique per
// apply, so the fan-out at completion would then never run. A cancelled apply
// settles through control paths outside this drive tail as well. So when an
// apply ends failed or cancelled, sibling PRs against the target are not
// re-planned: their stored check state keeps the plan it had. This pass logs
// that outcome so an operator can re-run those checks.
func (s *Service) recordMergeGateIfApplyResolved(ctx context.Context, driverID int, loaded *storage.Apply, derivedState string) {
	applyID := loaded.ID
	if !s.hasMergeGateConsumer() {
		s.logger.Debug("operator: no merge gate consumer registered on this server; skipping merge gate recording",
			"driver", driverID)
		return
	}
	if state.IsState(derivedState, state.Apply.Failed, state.Apply.Cancelled) {
		s.logUnrecordedMergeGate(ctx, driverID, applyID, derivedState)
		return
	}
	if !state.IsState(derivedState, state.Apply.Completed) {
		s.logger.Debug("operator: apply did not derive terminal success this pass; no merge gate recorded",
			"driver", driverID, "derived_state", derivedState)
		return
	}
	apply, err := s.storage.Applies().Get(ctx, applyID)
	if err != nil {
		s.logger.Error("operator: failed to reload apply before recording merge gate request; no merge gate request recorded, so sibling PR checks against the target are not re-planned",
			append(loaded.LogAttrs(), "driver", driverID, "error", fmt.Errorf("reload apply %s: %w", loaded.ApplyIdentifier, err))...)
		metrics.RecordMergeGateRecordFailure(ctx, loaded.Database, loaded.Environment)
		return
	}
	if apply == nil {
		s.logger.Error("operator: apply not found while recording merge gate request; sibling PR checks against the target are not re-planned",
			append(loaded.LogAttrs(), "driver", driverID, "error", fmt.Errorf("reload apply %s: %w", loaded.ApplyIdentifier, storage.ErrApplyNotFound))...)
		metrics.RecordMergeGateRecordFailure(ctx, loaded.Database, loaded.Environment)
		return
	}
	if !state.IsState(apply.State, state.Apply.Completed) {
		s.logger.Debug("operator: stored apply is not in terminal success although this pass derived it; no merge gate recorded",
			append(apply.LogAttrs(), "driver", driverID)...)
		return
	}

	s.recordMergeGateRequest(ctx, apply, metrics.MergeGateSourceDriveTail, "driver", driverID)
}

// recordMergeGateRequest records the merge gate request of apply, which has
// completed, and wakes the processor to drain it. source is the recording
// source the metric counts, and attrs name the caller in its logs. Recording is idempotent (one request per apply) and never fails the
// caller: errors are logged and counted, and the merge gate sweep backfills a
// completed apply left without a request. The caller has checked that this
// server has a merge gate consumer.
func (s *Service) recordMergeGateRequest(ctx context.Context, apply *storage.Apply, source string, attrs ...any) {
	recorded, err := s.storage.MergeGateRequests().Record(ctx, &storage.MergeGateRequest{
		ApplyID:         apply.ID,
		ApplyIdentifier: apply.ApplyIdentifier,
		Environment:     apply.Environment,
		DatabaseType:    apply.DatabaseType,
		DatabaseName:    apply.Database,
		Repository:      apply.Repository,
		ChangeKey:       storage.ChangeKeyForPullRequest(apply.PullRequest),
		RequestedBy:     apply.Caller,
	})
	if err != nil {
		s.logger.Error("operator: failed to record merge gate request for completed apply; sibling PR checks against the target are not re-planned",
			append(append(apply.LogAttrs(), attrs...), "error", err)...)
		metrics.RecordMergeGateRecordFailure(ctx, apply.Database, apply.Environment)
		return
	}
	if !recorded {
		s.logger.Debug("operator: merge gate request already recorded for completed apply",
			append(apply.LogAttrs(), attrs...)...)
		return
	}
	s.logger.Info("operator: recorded merge gate request for completed apply; sibling PR checks against the target will be re-planned",
		append(apply.LogAttrs(), attrs...)...)
	metrics.RecordMergeGateRecorded(ctx, apply.Database, apply.Environment, source)
	// Non-nil by the caller's consumer check; wake the processor to drain now.
	s.OnMergeGateRecorded()
}

// logUnrecordedMergeGate reports an apply that ended failed or cancelled, for
// which no merge gate request is recorded. Its tasks may already have changed
// the target, so the log names the apply for an operator who re-runs the
// sibling PR checks. The reload only serves the log: this outcome is rare, and
// a reload failure still logs what is known.
func (s *Service) logUnrecordedMergeGate(ctx context.Context, driverID int, applyID int64, derivedState string) {
	const msg = "operator: apply ended without completing. No merge gate request recorded, so sibling PR checks against the target are not re-planned and must be re-run if the apply changed the schema"
	apply, err := s.storage.Applies().Get(ctx, applyID)
	if err != nil {
		s.logger.Warn(msg, "driver", driverID, "derived_state", derivedState,
			"error", fmt.Errorf("reload apply %d for log identifiers: %w", applyID, err))
		return
	}
	if apply == nil {
		s.logger.Warn(msg, "driver", driverID, "derived_state", derivedState,
			"error", fmt.Errorf("reload apply %d for log identifiers: %w", applyID, storage.ErrApplyNotFound))
		return
	}
	s.logger.Warn(msg, append(apply.LogAttrs(), "driver", driverID, "derived_state", derivedState)...)
}

// operationLeaseVerdict is what a pre-drive lease re-check concluded. The three
// answers differ in what this driver still holds, which is what decides whether
// it has an operation lease to hand back.
type operationLeaseVerdict int

const (
	// operationLeaseHeld: the row still carries this drive's token.
	operationLeaseHeld operationLeaseVerdict = iota
	// operationLeaseUnproven: this driver still holds the lease, or nothing
	// showed it gone, but will not drive under it: storage could not answer, or
	// the row still carries this driver's token in a state it cannot drive. It
	// owes a release.
	operationLeaseUnproven
	// operationLeaseLost: a successful read showed the lease is no longer this
	// driver's — the row is gone, a peer rotated the token onto itself, or a
	// peer released it. There is nothing left to release.
	operationLeaseLost
)

// recheckOperationLease re-reads the operation row to see whether it still
// carries this drive's lease token. It spans the gap between the operation claim
// and the parent apply claim, so a peer that rotated the token in that gap is
// detected before any engine work runs rather than through the first refused
// write.
//
// It narrows that race rather than closing it: the read takes no row lock, so a
// peer can still rotate between this read and the drive's first write, where the
// lease-guarded write catches it (OW-2). What the claim query's own heartbeat
// gate closes is the window that produced the rotation in the first place; this
// re-check is what turns the remainder into an early, correctly named claim race
// instead of a late failure attributed to whichever write ran first.
//
// Uncertainty is not displacement (OW-4): a storage failure answers unproven,
// not lost, so the caller hands the lease back for an immediate retry instead of
// treating a blip as a peer.
func (s *Service) recheckOperationLease(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease) operationLeaseVerdict {
	current, err := s.storage.ApplyOperations().Get(ctx, op.ID)
	if err != nil {
		s.logClaimFailure(ctx, "operator: could not re-read the claimed operation to confirm its lease survived the parent claim. Operation will not be driven", "operation_lease_recheck_error",
			append(op.LogAttrs(),
				"driver", driverID,
				"error", err)...)
		return operationLeaseUnproven
	}
	if current == nil {
		s.logger.Error("operator: claimed operation disappeared before its drive started; operation will not be driven",
			append(op.LogAttrs(), "driver", driverID)...)
		metrics.RecordOperatorClaimFailure(ctx, "operation_lease_recheck_missing")
		return operationLeaseLost
	}
	// An empty token is a peer that released the row rather than one that took
	// it, and the two need different log lines: nobody is driving the operation
	// now, so the truthful outcome is that the next poll offers it again.
	if current.LeaseToken == "" {
		s.logger.Warn("operator: a peer released the operation lease between this driver's operation claim and its parent apply claim; the operation is offered again on the next poll",
			append(op.LogAttrs(), "driver", driverID)...)
		metrics.RecordOperatorClaimFailure(ctx, "operation_lease_released_by_peer")
		return operationLeaseLost
	}
	if current.LeaseToken != opLease.Token {
		s.logger.Warn("operator: a peer rotated the operation lease between this driver's operation claim and its parent apply claim; the peer drives the operation",
			append(op.LogAttrs(),
				"driver", driverID,
				"current_lease_owner", current.LeaseOwner)...)
		metrics.RecordOperatorClaimFailure(ctx, "operation_lease_rotated")
		return operationLeaseLost
	}
	return operationLeaseHeld
}

// holdOperationForDrive confirms a parent-lease drive still holds the
// operation lease after its parent claim, and then moves a re-claimed retry
// out of its pause (resumeRetryClaim).
func (s *Service) holdOperationForDrive(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease) operationLeaseVerdict {
	if verdict := s.recheckOperationLease(ctx, driverID, op, opLease); verdict != operationLeaseHeld {
		return verdict
	}
	return s.resumeRetryClaim(ctx, driverID, op, opLease)
}

// projectParentBeforeOperationDrive readies a rollout's parent for an
// operation drive. A retry the claim re-leased for crash recovery leaves its
// pause first (resumeRetryClaim), so the projection derives the parent from
// work that is being driven. The projection then moves the parent
// pending→running: the claim already set this operation running, and the
// driver no longer writes the parent running for multi-op, so without it the
// parent would linger pending during a long drive. The op lease authorizes the
// derived-state CAS.
func (s *Service) projectParentBeforeOperationDrive(ctx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply) (applyProjectionResult, error) {
	opLease := op.Lease()
	switch s.resumeRetryClaim(ctx, driverID, op, opLease) {
	case operationLeaseHeld:
		return s.updateApplyStateFromOperations(ctx, driverID, apply, allowLeaseScopedFailedReopen)
	case operationLeaseUnproven:
		s.releaseOperationClaimBeforeDrive(ctx, driverID, op, opLease)
		return applyProjectionResult{}, fmt.Errorf("move re-claimed retry apply_operation %d to running", op.ID)
	default:
		return applyProjectionResult{}, fmt.Errorf("re-claimed retry apply_operation %d moved on before its drive: %w", op.ID, storage.ErrApplyLeaseLost)
	}
}

// resumeRetryClaim moves a claimed operation out of failed_retryable as its
// drive begins (ST-12). A redispatch claim already moved it. A retry driven
// under its parent's lease, or one re-leased after its driver crashed, comes
// to the drive still failed_retryable, and would show as retrying for as long
// as the drive runs. The verdict says whether the driver may drive it, and
// whether it owes a release when it may not (retryClaimMissVerdict).
func (s *Service) resumeRetryClaim(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease) operationLeaseVerdict {
	if !state.IsState(op.State, state.ApplyOperation.FailedRetryable) {
		return operationLeaseHeld
	}
	moved, err := s.storage.ApplyOperations().ResumeRetryClaim(ctx, opLease)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to move the re-claimed retryable operation to running. Operation will not be driven", "retry_claim_resume_error",
			append(op.LogAttrs(), "driver", driverID, "error", err)...)
		return operationLeaseUnproven
	}
	if !moved {
		return s.retryClaimMissVerdict(ctx, driverID, op, opLease)
	}
	s.logger.Info("operator: re-claimed retryable operation is running again",
		append(op.LogAttrs(), "driver", driverID)...)
	op.State = state.ApplyOperation.Running
	op.ErrorMessage = ""
	op.CompletedAt = nil
	return operationLeaseHeld
}

// retryClaimMissVerdict names why the move out of failed_retryable missed. The
// compare-and-set is fenced on both the lease token and the state, so the row
// is re-read to tell the two apart. When the lease moved, a peer has the row
// and there is nothing to hand back. When the row left failed_retryable while
// this driver still holds the lease, no peer can claim it until the lease goes
// stale, so the driver owes a release.
func (s *Service) retryClaimMissVerdict(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease) operationLeaseVerdict {
	current, err := s.storage.ApplyOperations().Get(ctx, op.ID)
	if err != nil {
		s.logClaimFailure(ctx, "operator: the re-claimed retryable operation did not move to running, and re-reading it failed. Operation will not be driven", "retry_claim_reread_error",
			append(op.LogAttrs(), "driver", driverID, "error", err)...)
		return operationLeaseUnproven
	}
	if current == nil {
		s.logger.Error("operator: the re-claimed retryable operation disappeared before its drive began. Operation will not be driven",
			append(op.LogAttrs(), "driver", driverID)...)
		metrics.RecordOperatorClaimFailure(ctx, "retry_claim_missing")
		return operationLeaseLost
	}
	if current.LeaseToken != opLease.Token {
		s.logger.Warn("operator: a peer took or released the re-claimed retryable operation's lease before its drive began. Operation will not be driven",
			append(op.LogAttrs(), "driver", driverID, "current_lease_owner", current.LeaseOwner)...)
		metrics.RecordOperatorClaimFailure(ctx, "retry_claim_lease_moved")
		return operationLeaseLost
	}
	s.logger.Warn("operator: the re-claimed retryable operation left failed_retryable before its drive began. This driver hands back its lease and does not drive it",
		append(op.LogAttrs(), "driver", driverID, "operation_state", current.State)...)
	metrics.RecordOperatorClaimFailure(ctx, "retry_claim_state_moved")
	return operationLeaseUnproven
}

// releaseOperationClaimBeforeDrive hands back an operation lease this driver
// holds but will not drive under, so the next poll can offer the row
// immediately. Without it the claim query's heartbeat gate — refreshed by this
// driver's own claim — keeps the row unclaimable for a full staleness window,
// which is the stall the release exists to avoid.
func (s *Service) releaseOperationClaimBeforeDrive(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease) {
	if claimReturnsUnstarted(op) {
		// A claim that never dispatched should remain eligible for its first
		// start on the next drive. The compare-and-set restores the claim's
		// prior state only while this driver still owns the unchanged row.
		returned, err := s.storage.ApplyOperations().ReturnUnstartedClaim(ctx, opLease, op.State)
		if err != nil {
			s.logClaimFailure(ctx, "operator: failed to return the claim of an operation that did not start", "unstarted_claim_return_error",
				append(op.LogAttrs(), "driver", driverID, "error", err)...)
			return
		}
		if returned {
			return
		}
	}
	s.releaseOperationClaim(ctx, driverID, op, opLease)
}

// handBackClaimBeforeDrive hands back the claim of an operation whose drive
// ended before any work was dispatched because a storage read failed. The
// release is detached from the driver context: the read can fail because the
// driver is shutting down, and the claim still has to go back so the operation
// is not held running under a fresh lease for a full staleness window.
func (s *Service) handBackClaimBeforeDrive(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease) {
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishedClaimReleaseTimeout)
	defer cancel()
	s.releaseOperationClaimBeforeDrive(releaseCtx, driverID, op, opLease)
}

func (s *Service) releaseOperationClaim(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease) {
	released, err := s.storage.ApplyOperations().ReleaseClaim(ctx, opLease)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to release the operation lease this driver will not drive under. The operation is retried once its lease goes stale", "operation_lease_release_error",
			append(op.LogAttrs(),
				"driver", driverID,
				"error", err)...)
		return
	}
	if !released {
		s.logger.Warn("operator: operation lease already rotated before this driver could release it; the new lease owner drives the operation",
			append(op.LogAttrs(), "driver", driverID)...)
		return
	}
	s.logger.Info("operator: released the operation lease this driver will not drive under; the operation is offered on the next poll",
		append(op.LogAttrs(), "driver", driverID)...)
}

// handBackDeferredCutoverDrive releases the claims of a drive that delivered
// a deferred apply's pending stop or cancel and stopped there
// (tern.ErrDeferredCutoverDriveHandedBack), so a driver that runs deferred work
// claims the operation on its next poll instead of after a staleness window.
// The parent goes back first when this drive holds it, for the reason
// recoverApplyOperation's lease recheck gives: released second, the operation
// is never claimable while this driver still holds a fresh parent lease.
func (s *Service) handBackDeferredCutoverDrive(ctx context.Context, driverID int, apply *storage.Apply, op *storage.ApplyOperation, opLease storage.OperationLease, holdsParent bool) {
	if s.claimDrainInProgress() {
		s.logger.Debug("operator: leaving a handed-back deferred apply's claim registered for shutdown to hand back",
			append(op.LogAttrs(), "driver", driverID)...)
		return
	}
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishedClaimReleaseTimeout)
	defer cancel()
	if holdsParent {
		s.releaseParentApplyClaim(releaseCtx, driverID, apply, op)
	}
	s.releaseOperationClaim(releaseCtx, driverID, op, opLease)
}

// logFailedFinishedClaimRelease names what a lease left on a finished
// operation holds up. Only a failed_retryable operation reads its lease: a
// fresh one holds back the claim that takes its retry and the apply's
// retryable expiry. A settled operation is out of progress by its state, so
// its leftover lease holds up nothing. The in-memory operation carries the
// state it was claimed in, not the one the drive ended it in, so the row is
// read for it.
func (s *Service) logFailedFinishedClaimRelease(ctx context.Context, driverID int, op *storage.ApplyOperation, releaseErr error) {
	attrs := append(op.LogAttrs(), "driver", driverID, "error", releaseErr)
	current, err := s.storage.ApplyOperations().Get(ctx, op.ID)
	if err != nil {
		s.logger.Warn("operator: failed to clear the lease on the operation this driver finished, and failed to read its state; if it ended failed_retryable, no driver claims its retry and this apply's retryable expiry is deferred until the leftover lease goes stale",
			append(attrs, "read_error", err)...)
		return
	}
	if current == nil {
		s.logger.Warn("operator: failed to clear the lease on the operation this driver finished, and its row is gone; the lease holds up nothing",
			attrs...)
		return
	}
	if state.IsState(current.State, state.ApplyOperation.FailedRetryable) {
		s.logger.Warn("operator: failed to clear the lease on the operation this driver finished; until the leftover lease goes stale, no driver claims this operation's retry and this apply's retryable expiry is deferred",
			append(attrs, "operation_state", current.State)...)
		return
	}
	s.logger.Warn("operator: failed to clear the lease on the operation this driver finished; it is settled, so the leftover lease holds up nothing and goes stale on its own",
		append(attrs, "operation_state", current.State)...)
}

// releaseFinishedOperationClaim clears the operation lease a drive leaves
// behind when it ends.
//
// A drive that has ended is finished with the row, but its lease stays fresh
// for a full staleness window, and for that window nothing can tell the
// leftover apart from the lease a driver just took: same state, same shape of
// owner, same recent heartbeat. Any reader that consults the lease to ask
// whether a drive is in progress has to assume the pessimistic answer: the
// retryable expiry waits for the lease to go stale, and so does the claim that
// takes a failed_retryable operation's retry. Clearing the lease at the point
// the drive actually ends makes a fresh lease mean what it says.
//
// This runs as the drive returns rather than inside the state write, because
// the multi-operation drive projects the parent apply's state under this same
// operation lease after the operation reaches its own state.
//
// A no-op on every other way out: the store write is guarded on the ended
// states and on this driver's lease token, so an operation a driver may still
// resume, or one a peer has re-leased, is left alone.
func (s *Service) releaseFinishedOperationClaim(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease) {
	// Shutdown owns the handback from the moment the drain opens. A drive
	// returning now is one StopOperator cancelled, and its engine is still up:
	// the halt runs after every drive has returned. Clearing the lease here
	// would advertise the operation as undriven while this process still holds
	// the target's lock, and with the expiry gate reading the lease alone that
	// is enough for a peer to settle the tree mid-change. The claim stays
	// registered instead, and releaseHeldOperationClaims hands it back after
	// the halt, refusing any deployment that did not come down cleanly.
	if s.claimDrainInProgress() {
		s.logger.Debug("operator: leaving this operation's lease registered for shutdown to hand back after its engine is halted",
			append(op.LogAttrs(), "driver", driverID)...)
		return
	}

	// Detached from the driver context: an ordinary drive can return with its
	// context already cancelled, and the clear is what keeps the row from
	// deferring expiry for a staleness window.
	releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishedClaimReleaseTimeout)
	defer cancel()

	released, err := s.storage.ApplyOperations().ReleaseFinishedClaim(releaseCtx, opLease)
	if err != nil {
		s.logFailedFinishedClaimRelease(releaseCtx, driverID, op, err)
		return
	}
	if !released {
		s.logger.Debug("operator: no finished lease to clear for this operation; it is not in an ended state under this driver's lease",
			append(op.LogAttrs(), "driver", driverID)...)
		return
	}
	s.logger.Info("operator: cleared the lease on an operation this driver is no longer driving",
		append(op.LogAttrs(), "driver", driverID)...)
}

// claimDrainInProgress reports whether shutdown has taken ownership of handing
// this process's operation claims back.
func (s *Service) claimDrainInProgress() bool {
	s.heldOperationClaimsMu.Lock()
	defer s.heldOperationClaimsMu.Unlock()
	return s.heldOperationClaimsDraining
}

// releaseParentApplyClaim hands back a parent apply lease this driver acquired
// but will not drive under, so the peer that owns the operation can claim it on
// its next poll instead of waiting out the staleness window. A parent left
// leased here is exactly the stall the release avoids: the operation claim only
// re-offers the row while the parent's heartbeat is stale.
func (s *Service) releaseParentApplyClaim(ctx context.Context, driverID int, apply *storage.Apply, op *storage.ApplyOperation) {
	released, err := s.storage.Applies().ReleaseClaim(ctx, apply.Lease())
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to release the parent apply claim this driver will not drive. The parent is retried once its lease goes stale", "operation_parent_release_error",
			append(apply.LogAttrs(),
				"driver", driverID,
				"apply_operation_id", op.ID,
				"operation_deployment", op.Deployment,
				"error", err)...)
		return
	}
	if !released {
		s.logger.Warn("operator: parent apply lease already rotated before this driver could release it; the new lease owner drives the apply",
			append(apply.LogAttrs(),
				"driver", driverID,
				"apply_operation_id", op.ID,
				"operation_deployment", op.Deployment)...)
		return
	}
	s.logger.Info("operator: released the parent apply claim for an operation this driver no longer leases",
		append(apply.LogAttrs(),
			"driver", driverID,
			"apply_operation_id", op.ID,
			"operation_deployment", op.Deployment)...)
}

// reconcileUnclaimableParent handles a claimed operation whose parent apply
// ClaimApplyByID refused. If the parent is terminal, the operation row is
// reconciled to that terminal state so it stops being re-claimed on every poll
// (the write is unguarded — the operation holds no apply lease — but a terminal
// apply has no competing driver, so the mirror is safe and idempotent). If the
// parent is non-terminal (a peer holds a fresh lease, or the row was locked),
// the just-acquired operation lease is released so the next poll retries the
// operation immediately — retaining it would stall the operation for the full
// lease staleness window over a refusal that typically clears in milliseconds.
func (s *Service) reconcileUnclaimableParent(ctx context.Context, driverID int, op *storage.ApplyOperation, opLease storage.OperationLease) {
	parent, err := s.storage.Applies().Get(ctx, op.ApplyID)
	if err != nil {
		s.logClaimFailure(ctx, "operator: failed to load unclaimable parent apply. Operation will be retried once its lease goes stale", "operation_parent_load_error",
			append(op.LogAttrs(),
				"driver", driverID,
				"error", err)...)
		return
	}
	if parent == nil {
		s.logger.Error("operator: parent apply not found for claimed operation; operation will be retried once its lease goes stale",
			append(op.LogAttrs(),
				"driver", driverID)...)
		metrics.RecordOperatorClaimFailure(ctx, "operation_parent_missing")
		return
	}
	if state.IsTerminalApplyState(parent.State) {
		s.reconcileClaimedOperationFromTerminalParent(ctx, driverID, op, parent)
		return
	}
	metrics.RecordOperatorClaimFailure(ctx, "operation_parent_not_claimable")
	s.releaseOperationClaimBeforeDrive(ctx, driverID, op, opLease)
}

func (s *Service) reconcileClaimedOperationFromTerminalParent(ctx context.Context, driverID int, op *storage.ApplyOperation, parent *storage.Apply) {
	s.logger.Info("operator: parent apply already terminal; reconciling operation to terminal state",
		append(parent.LogAttrs(),
			"driver", driverID,
			"apply_operation_id", op.ID,
			"operation_deployment", op.Deployment)...)
	marked, err := s.markOperationFromApplyState(ctx, driverID, op, parent)
	if err != nil {
		s.logger.Error("operator: failed to reconcile apply_operation from terminal parent; derived apply state not updated",
			append(parent.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
		return
	}
	if !marked {
		return
	}
	if _, err := s.updateApplyStateFromOperations(ctx, driverID, parent, rejectFailedApplyReopen); err != nil {
		s.logger.Error("operator: failed to update derived apply state for terminal parent",
			append(parent.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
		return
	}
}

// failOperationWithoutTasks terminalizes an operation whose drive failed closed
// because no tasks scope to it. Such a claim is invalid or stale: the operation
// can never make progress, so leaving the row non-terminal would re-lease it on
// every poll once its heartbeat goes stale. It marks the operation row failed
// under its own operation lease (opCtx), then re-derives the parent applies.state
// under the parent apply lease (applyCtx). The two writes target different rows
// with different guards, so they take separate lease-scoped contexts and fail
// closed if ownership has since changed.
func (s *Service) failOperationWithoutTasks(opCtx, applyCtx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply) {
	const reason = "operation has no tasks, so its claim is invalid or stale"
	if err := s.storage.ApplyOperations().MarkFailed(opCtx, op.ID, reason); err != nil {
		s.logger.Error("operator: failed to mark task-less apply_operation failed; operation will be retried",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
		return
	}
	result, err := s.updateApplyStateFromOperations(applyCtx, driverID, apply, allowLeaseScopedFailedReopen)
	if err != nil {
		s.logger.Error("operator: failed to update derived apply state after failing task-less operation",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
		return
	}

	// A failure the operator did not ask for still answers the command they did:
	// this path resolves the apply, so it owes any pending stop or cancel the
	// same settlement every other resolving path gives, before the summary that
	// discloses it is published.
	if err := s.completePendingControlRequestsIfApplyResolved(applyCtx, s.driverLogger(driverID), apply.ID); err != nil {
		s.logger.Error("operator: failed to complete pending control requests after failing task-less operation; terminal summary will omit the command",
			append(apply.LogAttrs(),
				"driver", driverID, "apply_operation_id", op.ID,
				"operation_deployment", op.Deployment, "error", err)...)
	}

	// A task-less operation failure that terminalizes a multi-operation apply
	// publishes the summary here; the gate on OperationCount keeps the single-op
	// caller (which still publishes via its per-driver observer) unchanged.
	s.publishTerminalSummaryIfWon(applyCtx, driverID, apply, result)
}

// recordOperationResult writes a finished drive's outcome to its
// apply_operation row from the operation's own tasks, and reports whether the
// row reached a terminal state the parent apply can be derived from. A row its
// tasks leave running stays claimable for a later poll. Shutdown cancels the
// driver context, which fails this write too; the claim is then handed back and
// the next driver records the outcome, so the interrupted write logs at warn
// rather than as a failure.
func (s *Service) recordOperationResult(ctx context.Context, driverID int, apply *storage.Apply, op *storage.ApplyOperation) bool {
	marked, err := s.markOperationFromOwnResult(ctx, driverID, op)
	if err == nil {
		return marked
	}
	attrs := append(apply.LogAttrs(), "driver", driverID, "apply_operation_id", op.ID, "operation_deployment", op.Deployment, "error", err)
	if errors.Is(ctx.Err(), context.Canceled) {
		s.logger.Warn("operator: shutdown interrupted recording this apply_operation's result from its tasks; its claim is handed back and the next driver records it", attrs...)
		return false
	}
	s.logger.Error("operator: failed to update apply_operation from its tasks; derived apply state not updated", attrs...)
	return false
}

// settledDriveErrorAllowsOperationUpdate reports whether the drive proved the
// apply outcome was stored and can still settle its own operation under the
// current claim. A displaced or cancelled drive leaves settlement to recovery.
func settledDriveErrorAllowsOperationUpdate(ctx context.Context, err error) bool {
	if !errors.Is(err, tern.ErrPostTerminalReconcile) && !errors.Is(err, tern.ErrGroupedResumeFailureCommitted) {
		return false
	}
	if errors.Is(err, tern.ErrApplyLeasePresumedLost) || errors.Is(err, storage.ErrApplyLeaseLost) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
		return false
	}
	return true
}

// resumeClaimedApply drives claimed work through the engine. When
// applyOperationID is set (the operation-claim path) it drives only that
// deployment's tasks via ResumeApplyOperation with both the operation lease (for
// the operation's tasks) and the parent apply lease (for the applies.state the
// engine still writes) attached to ctx, so sibling deployments are unaffected;
// when it is 0 (the whole-apply drive the stop-reconciliation claim uses) it
// drives every task of the apply via ResumeApply with only the apply lease
// attached. Returns true when the work
// resumed without error. Failures are logged and recorded as metrics internally;
// the bool lets the operation-level claim loop decide whether to mark its
// operation terminal, and the returned error lets it distinguish the fail-closed
// no-tasks case (tern.ErrNoTasksForApplyOperation) from transient failures.
func (s *Service) resumeClaimedApply(ctx context.Context, driverID int, apply *storage.Apply, applyOperationID int64, operationDeployment string) (bool, error) {
	return s.resumeClaimedApplyWithOptions(ctx, driverID, apply, applyOperationID, operationDeployment, resumeClaimedApplyOptions{})
}

// resumeClaimedApplyOptions tunes a drive for the multi-operation path.
type resumeClaimedApplyOptions struct {
	// suppressRecoveredObserver skips the per-driver progress/terminal observer
	// hook. A multi-operation drive owns only its operation; the aggregate
	// terminal summary is published once by the projection CAS winner, not per
	// deployment, so the per-driver observer must not fire.
	suppressRecoveredObserver bool
	// cutover routes the operation through ResumeApplyOperationCutover instead of
	// ResumeApplyOperation: it drives a single operation parked at the cutover
	// barrier through its high-risk swap (the deployment-ordered cutover claim)
	// rather than running its copy phase.
	cutover bool
	// projectionOwnsGauge leaves the active-apply gauge to the rollout
	// projection: the claim of a paused rollout's operation does not count it
	// again, since the projection does when the parent leaves its pause.
	projectionOwnsGauge bool
	// operationKey names the claimed operation in the apply's log, so the
	// claims of operations that share one deployment, such as the shards of a
	// sharded target, can be told apart.
	operationKey string
}

func (s *Service) resumeClaimedApplyWithOptions(ctx context.Context, driverID int, apply *storage.Apply, applyOperationID int64, operationDeployment string, opts resumeClaimedApplyOptions) (bool, error) {
	lease := apply.Lease()
	defer s.trackHeldClaim(apply)()
	start := s.clock.Now()

	// Bind the apply's identity once so every line of this drive is
	// filterable by apply_id/repo/pr without hand-listing the attrs per call.
	// Mutable attrs (state, the driven deployment) are bound or appended
	// where they are known to be current.
	logger := s.logger.With(append(apply.IdentityLogAttrs(), "driver", driverID)...)

	// operationDeployment is observability attribution only — RoutingClient
	// reloads the operation row and routes by its own deployment. The
	// operation-claim path passes the claimed op's deployment so logs/metrics
	// name the deployment actually being driven; the whole-apply
	// stop-reconciliation drive passes "" and falls back to the apply's stored
	// deployment. For single-op
	// applies the two are equal, so the attribution is unchanged.
	deployment := operationDeployment
	if deployment == "" {
		stored, err := storedDeploymentForApply(apply)
		if err != nil {
			logger.Error("operator: claimed apply is missing stored deployment metadata",
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, "", apply.Environment, "missing_deployment")
			return false, err
		}
		deployment = stored
	}
	logger = logger.With("deployment", deployment)

	logger.Info("operator: claimed apply",
		"lease_owner", lease.Owner,
		"state", apply.State,
		"last_heartbeat", apply.UpdatedAt)

	// Record the claim in the apply's durable log so the timeline explains
	// why new state transitions appear after a failure or a driver crash —
	// without this entry, an operator reading apply_logs sees a gap between
	// the last failure and the resumed work.
	s.logApplyClaim(ctx, logger, driverID, apply, applyOperationID, deployment, opts.operationKey)

	previousState := apply.State

	client, err := s.RoutingTernClient()
	if err != nil {
		logger.Error("operator: failed to get routing client",
			"error", err)
		metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "no_client")
		return false, err
	}

	if s.OnApplyRecovered != nil && !opts.suppressRecoveredObserver {
		s.OnApplyRecovered(apply)
	}
	// The claim leaves the caller's copy in the state it was claimed from, so
	// stopped here means this drive is the one taking the apply out of its
	// stop. It fires whether or not the per-driver observer is suppressed: a
	// multi-operation rollout leaves stopped the same way a single apply does.
	if state.IsState(previousState, state.Apply.Stopped) && s.OnStoppedApplyClaimed != nil {
		s.OnStoppedApplyClaimed(apply)
	}

	retryableClaim := previousState == state.Apply.FailedRetryable && !opts.projectionOwnsGauge
	if retryableClaim {
		metrics.AdjustActiveApplies(ctx, 1, apply.Database, deployment, apply.Environment)
	}
	// The operation-claim path scopes the drive to the single deployment it
	// leased so sibling deployments are unaffected; ResumeApplyOperation fails
	// closed when no tasks scope to the operation. The cutover variant drives a
	// barrier-parked operation through its swap instead of its copy phase. The
	// whole-apply stop-reconciliation drive (applyOperationID == 0) drives
	// every task.
	// The drive runs behind a panic boundary: engine and resume code process
	// stored metadata, so one poisoned row must degrade only this apply, not
	// the process. A contained panic surfaces as a *panicsafe.Error and is
	// handled as a permanent failure below.
	err = panicsafe.Call(func() error {
		switch {
		case applyOperationID > 0 && opts.cutover:
			return client.ResumeApplyOperationCutover(ctx, apply, applyOperationID)
		case applyOperationID > 0:
			return client.ResumeApplyOperation(ctx, apply, applyOperationID)
		default:
			return client.ResumeApply(ctx, apply)
		}
	})
	if err != nil {
		var drivePanic *panicsafe.Error
		if errors.As(err, &drivePanic) {
			logger.Error("operator: engine drive panicked; the apply will be marked failed so it is not re-claimed and panicked again",
				"state", apply.State,
				"apply_operation_id", applyOperationID,
				"panic", fmt.Sprint(drivePanic.Value),
				"stack", string(drivePanic.Stack))
			metrics.RecordRecoveredPanic(ctx, "apply_drive")
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "drive_panic")
			// The failed transition below owns the active-apply gauge release, so
			// the retryable-claim decrement the other failure branches perform is
			// intentionally omitted here.
			s.failClaimedApplyAfterDrivePanic(ctx, driverID, apply, applyOperationID, deployment, drivePanic)
			return false, err
		}
		if errors.Is(err, tern.ErrDeferredCutoverDriveHandedBack) {
			// Not a failure: this driver skips deferred-cutover work and was
			// admitted only to deliver the pending stop or cancel, which did
			// not end the drive. The caller hands the claim back at once.
			logger.Info("operator: drive delivered its pending control request and is handing the apply back; a driver that runs deferred work resumes it",
				"apply_operation_id", applyOperationID)
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, tern.ErrApplyLeasePresumedLost) {
			logger.Warn("operator: apply lease presumed lost after heartbeat failures spanning the staleness window; driver will stop writing this apply and a peer will reclaim it",
				"lease_owner", lease.Owner,
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "lease_presumed_lost")
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, storage.ErrApplyLeaseLost) {
			logger.Warn("operator: apply lease was lost; driver will stop writing this apply",
				"lease_owner", lease.Owner,
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "lease_lost")
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, tern.ErrNoTasksForApplyOperation) {
			// Fail-closed: no tasks scope to the operation, so it is an invalid
			// or stale claim that can never make progress. The drive mutated
			// nothing; the caller terminalizes the operation row so it is not
			// re-leased on every poll once its heartbeat goes stale.
			logger.Error("operator: claimed operation has no tasks; failing it closed",
				"apply_operation_id", applyOperationID,
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "operation_no_tasks")
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, tern.ErrApplyTasksNotLoaded) {
			// Fail-closed: the apply owns task rows the whole-apply drive did not
			// load, so completing it would report success for schema changes that
			// never ran. The drive mutated nothing; the apply stays claimable and
			// this driver will re-attempt it on later polls, so the work stays
			// visibly stuck (and this metric fires) until the rows load or an
			// operator intervenes.
			logger.Error("operator: apply owns task rows the drive did not load; refusing task-less completion and leaving the apply claimable",
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "apply_tasks_not_loaded")
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, tern.ErrApplyTaskRowMissing) {
			// Fail-closed: a task the drive loaded has no row when re-read before
			// it starts, so the rows that remain cannot stand in for the apply's
			// verdict. The drive wrote no verdict; the apply stays claimable and
			// each re-claim fails here, so the stuck work stays visible on this
			// counter until the row is restored or an operator intervenes.
			logger.Error("operator: apply task row vanished before its drive; refusing to derive a verdict from the remaining tasks and leaving the apply claimable",
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "apply_task_row_missing")
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, tern.ErrTaskRequeueRefused) && ctx.Err() == nil {
			// The drive could not put a task back to pending, so the task row
			// stays at rest and the next claim repeats the requeue. Whether the
			// engine had already accepted the work depends on the path, and the
			// error says which. This reason makes a requeue that storage keeps
			// refusing visible as a rate rather than one warning per claim.
			logger.Error("operator: could not requeue the apply's tasks for the resume; the task rows stay at rest and the next claim retries the requeue",
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "task_requeue_refused")
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, tern.ErrTaskVerdictRefused) && ctx.Err() == nil {
			// The drive could not record a task's terminal outcome, so it wrote
			// nothing on top of it: the apply stays active and the next claim
			// reads every task as stored and settles it. This reason makes a
			// verdict write that storage keeps refusing visible as a rate rather
			// than one error line per claim.
			logger.Error("operator: could not record a task verdict for the apply; the apply stays active and the next claim settles it from the stored task rows",
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "task_verdict_refused")
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || ctx.Err() != nil {
			logger.Debug("operator: stopped while running claimed apply",
				"error", err)
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, tern.ErrRemoteOperationNeverStarts) {
			// The data plane settled the apply this operation belongs to before
			// the operation began, so it will never run there. The drive settled
			// the operation's tasks the way the remote apply settled, with that
			// reason, and the caller derives the operation and the rollout from
			// them.
			logger.Warn("operator: remote operation will never start because its remote apply settled first; deriving the operation from its settled tasks",
				"apply_operation_id", applyOperationID,
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "remote_operation_never_starts")
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, tern.ErrRemoteDispatchUnresolved) && ctx.Err() == nil {
			// The drive re-sent a dispatch whose remote apply id never reached
			// storage and got no verdict. It wrote nothing, so the apply stays
			// active with its attempt unchanged, and the next claim re-sends the
			// same idempotency key; repeats can never create a second remote
			// apply. This reason makes a data plane that keeps giving no answer
			// visible as a rate. Until it answers, the apply holds its database
			// and a pending stop or cancel waits for the remote apply id it needs.
			logger.Error("operator: re-sent gRPC dispatch got no verdict; the apply stays active and the next claim re-sends the same idempotency key",
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "remote_dispatch_unresolved")
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		if errors.Is(err, tern.ErrPostTerminalReconcile) {
			// The drive stored the apply's terminal outcome; only an answer owed
			// after it did not land. The stored outcome stands, and the request
			// it resolves is answered by whichever runs first: the caller's
			// post-drive settlement, where the caller performs one, or the
			// reaper's sweep of control requests stranded on settled applies.
			logger.Warn("operator: drive stored the apply's terminal outcome but could not reconcile after it; the outcome stands and the unanswered requests are settled by the post-drive settlement or the stranded control request sweep",
				"error", err)
			metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "post_terminal_reconcile")
			if retryableClaim {
				metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
			}
			return false, err
		}
		logger.Error("operator: failed to resume apply",
			"error", err)
		metrics.RecordOperatorResumeFailure(ctx, apply.Database, deployment, apply.Environment, "resume_error")
		// A committed grouped failure already released the active apply gauge
		// when the drive stored the failure.
		if retryableClaim && !errors.Is(err, tern.ErrGroupedResumeFailureCommitted) {
			metrics.AdjustActiveApplies(ctx, -1, apply.Database, deployment, apply.Environment)
		}
		return false, err
	}

	duration := s.clock.Now().Sub(start)
	logger.Info("operator: resumed apply",
		"previous_state", previousState,
		"duration", duration)
	metrics.RecordOperatorResume(ctx, apply.Database, deployment, apply.Environment, previousState)
	metrics.RecordOperatorClaimDuration(ctx, duration, apply.Database, deployment, apply.Environment, previousState)
	return true, nil
}

// logApplyClaim appends a durable apply log entry recording that an operator
// driver claimed the apply, or one deployment's operation of it, and is now
// driving it. A claim happens on every drive, not only after a failure, so the
// message says what was claimed rather than calling it a resume, and names the
// deployment so the claims of a multi-deployment apply can be told apart. A
// claim changes no state, so the entry carries none. Best-effort: a failed
// append must not block the drive, so the error is logged on the caller's
// drive-scoped logger and the claim proceeds.
func (s *Service) logApplyClaim(ctx context.Context, logger *slog.Logger, driverID int, apply *storage.Apply, applyOperationID int64, deployment, operationKey string) {
	s.appendApplyLog(ctx, logger, &storage.ApplyLog{
		ApplyID:   apply.ID,
		Level:     storage.LogLevelInfo,
		EventType: storage.LogEventInfo,
		Source:    storage.LogSourceSchemaBot,
		Message:   applyClaimMessage(driverID, apply.State, applyOperationID, deployment, operationKey),
		CreatedAt: s.clock.Now(),
	}, "that a driver claimed it")
}

// applyClaimMessage is the apply log line for a driver's claim. It names the
// operation as well as its deployment when the operation has a key, because
// the operations of a sharded target share one deployment and differ only by
// key.
func applyClaimMessage(driverID int, applyState string, applyOperationID int64, deployment, operationKey string) string {
	if applyOperationID == 0 {
		return fmt.Sprintf("Driver %d claimed the apply (apply state %s)", driverID, applyState)
	}
	if operationKey == "" {
		return fmt.Sprintf("Driver %d claimed deployment %s (apply state %s)", driverID, deployment, applyState)
	}
	return fmt.Sprintf("Driver %d claimed operation %s on deployment %s (apply state %s)", driverID, operationKey, deployment, applyState)
}

// failClaimedApplyAfterDrivePanic contains an engine-drive panic to the
// claimed work. The tasks in the drive's scope are marked failed so the
// operation row can settle to a terminal state from its own tasks, and — when
// this driver holds the parent apply lease — the apply row is marked failed so
// neither the stale-heartbeat nor the retry recovery path re-claims the same
// row and panics again. failed (permanent) is deliberate: failed_retryable
// would queue the apply straight back into the panicking code path. Returns
// true when this call transitioned the apply row to failed.
//
// A task whose failed verdict cannot be stored does not hold the apply open.
// An apply left active would be claimed again and resumed through the engine,
// feeding the poisoned input straight back. The apply's failed verdict is
// attempted anyway, and once it is stored the stranded active-task reaper
// (storage.TaskStore.ReapStrandedActive) settles the task that is still
// active under it to failed, carrying the apply's explanation. Until then the
// task reads as its last stored state. If the apply write is refused too, the
// apply stays active and an error log says so. Known limit: a correlated
// storage outage that refuses both the task write and the apply write leaves
// the apply active for a later claim to resume.
//
// The apply requires operator intervention afterwards: fix the underlying code
// or data fault the panic log identifies, then start a new apply for the
// schema change.
func (s *Service) failClaimedApplyAfterDrivePanic(ctx context.Context, driverID int, apply *storage.Apply, applyOperationID int64, deployment string, drivePanic *panicsafe.Error) bool {
	errMsg := fmt.Sprintf("apply drive panicked: %v", drivePanic.Value)
	now := s.clock.Now()

	// Fail the tasks the panicked drive was scoped to. The operation-claim
	// paths derive the operation row from its tasks (markOperationFromOwnResult),
	// so failing the tasks is what lets the operation row — and through the
	// rollout projection, the parent apply — settle terminally.
	var tasks []*storage.Task
	var tasksErr error
	if applyOperationID > 0 {
		tasks, tasksErr = s.storage.Tasks().GetByApplyOperationID(ctx, applyOperationID)
	} else {
		tasks, tasksErr = s.storage.Tasks().GetByApplyID(ctx, apply.ID)
	}
	if tasksErr != nil {
		s.logger.Error("operator: failed to load tasks while containing drive panic; the apply's failed verdict is attempted next, and once it is stored the stranded active-task reaper settles its unfinished tasks to failed; if that write is also refused the apply stays active and a later error log says so",
			append(apply.LogAttrs(),
				"driver", driverID,
				"apply_operation_id", applyOperationID,
				"operation_deployment", deployment,
				"error", tasksErr)...)
	}
	for _, task := range tasks {
		if state.IsTerminalTaskState(task.State) {
			s.logger.Debug("operator: task already terminal while containing drive panic; leaving its state",
				append(task.LogAttrs(), "driver", driverID)...)
			continue
		}
		storedState := task.State
		if task.ErrorMessage == "" {
			task.ErrorMessage = errMsg
		}
		task.State = state.Task.Failed
		task.CompletedAt = &now
		task.UpdatedAt = now
		if err := s.storage.Tasks().Update(ctx, task); err != nil {
			s.logRefusedPanicTaskVerdict(ctx, driverID, apply, applyOperationID, deployment, task, storedState, err)
		}
	}

	// A multi-operation drive holds only its operation lease; the parent
	// applies row is owned by the rollout projection, which settles it from the
	// now-failed operation row. Only a driver holding the parent apply lease
	// writes the apply row directly.
	if _, hasApplyLease := storage.ApplyLeaseFromContext(ctx); !hasApplyLease {
		s.logger.Info("operator: contained drive panic under the operation lease; the parent apply will settle via the rollout projection",
			append(apply.LogAttrs(),
				"driver", driverID,
				"apply_operation_id", applyOperationID,
				"operation_deployment", deployment)...)
		return false
	}

	// Reload before writing: a stop or a competing driver may have already
	// terminalized the apply between the claim and the panic, and a terminal
	// state must not be overwritten.
	fresh, err := s.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		s.logger.Error("operator: failed to reload apply while containing drive panic; the apply is not marked failed and will be re-claimed on a later poll",
			append(apply.LogAttrs(), "driver", driverID, "error", err)...)
		return false
	}
	if fresh == nil {
		s.logger.Error("operator: apply not found while containing drive panic; the apply is not marked failed",
			append(apply.LogAttrs(), "driver", driverID)...)
		return false
	}
	if state.IsTerminalApplyState(fresh.State) {
		s.logger.Info("operator: apply already terminal while containing drive panic; leaving its state",
			append(apply.LogAttrs(), "driver", driverID, "current_state", fresh.State)...)
		return false
	}

	// Write the reloaded row, not the claim-time pointer: fields a stop or a
	// peer updated between the claim and the panic must survive this write.
	previousState := fresh.State
	fresh.State = state.Apply.Failed
	fresh.ErrorMessage = errMsg
	fresh.CompletedAt = &now
	fresh.UpdatedAt = now
	if err := s.storage.Applies().Update(ctx, fresh); err != nil {
		s.logger.Error("operator: failed to mark apply failed while containing drive panic; the apply will be re-claimed on a later poll",
			append(apply.LogAttrs(), "driver", driverID, "error", err)...)
		return false
	}
	// The failed transition releases the active-apply gauge the same way an
	// engine-driven failure would have.
	metrics.AdjustActiveApplies(ctx, -1, fresh.Database, deployment, fresh.Environment)
	s.logApplyDrivePanicFailure(ctx, driverID, fresh, previousState, errMsg)
	return true
}

// logRefusedPanicTaskVerdict logs why a task's failed verdict did not land
// while a drive panic was being contained. The causes need different triage:
// a lost lease means a peer owns the apply now, a cancelled drive hands it
// back, a rejected value is refused on every write that carries it, and
// anything else is a storage error. Containment goes on to attempt the apply's
// failed verdict either way, and once that verdict is stored the stranded
// active-task reaper settles the task.
//
// The attributes are built from the apply, not from the task: the caller has
// already set the task's state to the verdict that was refused, so the task's
// own attributes would report a state the row does not hold. stored_state is
// the task's state in storage and attempted_state the refused verdict.
func (s *Service) logRefusedPanicTaskVerdict(ctx context.Context, driverID int, apply *storage.Apply, applyOperationID int64, deployment string, task *storage.Task, storedState string, err error) {
	attrs := append(apply.LogAttrs(),
		"driver", driverID,
		"apply_operation_id", applyOperationID,
		"operation_deployment", deployment,
		"task_id", task.TaskIdentifier,
		"table", task.TableName,
		"stored_state", storedState,
		"attempted_state", task.State,
		"error", err)
	switch {
	case errors.Is(err, storage.ErrApplyLeaseLost):
		s.logger.Warn("operator: task failed verdict was refused while containing drive panic because the drive's lease was lost; the lease holder settles the task", attrs...)
	case ctx.Err() != nil:
		s.logger.Warn("operator: task failed verdict was not recorded while containing drive panic because the drive was cancelled; the task keeps its stored state for the next writer", attrs...)
	case errors.Is(err, storage.ErrValueRejected):
		s.logger.Error("operator: task failed verdict was refused while containing drive panic because storage cannot hold a value it carries; the apply's failed verdict is attempted next, and once it is stored the stranded active-task reaper settles this task to failed; if that write is also refused the apply stays active and a later error log says so", attrs...)
	default:
		s.logger.Error("operator: storage error recording task failed verdict while containing drive panic; the apply's failed verdict is attempted next, and once it is stored the stranded active-task reaper settles this task to failed; if that write is also refused the apply stays active and a later error log says so", attrs...)
	}
}

// logApplyDrivePanicFailure appends a durable apply log entry recording that a
// contained drive panic failed the apply, so the timeline explains the terminal
// state without server logs. Best-effort: a failed append must not block
// containment.
func (s *Service) logApplyDrivePanicFailure(ctx context.Context, driverID int, apply *storage.Apply, previousState, errMsg string) {
	s.appendApplyLog(ctx, s.logger, &storage.ApplyLog{
		ApplyID:   apply.ID,
		Level:     storage.LogLevelError,
		EventType: storage.LogEventError,
		Source:    storage.LogSourceSchemaBot,
		Message:   fmt.Sprintf("Apply failed after a drive panic was contained by operator driver %d: %s. Fix the underlying fault, then start a new apply.", driverID, errMsg),
		OldState:  previousState,
		NewState:  apply.State,
		CreatedAt: s.clock.Now(),
	}, "that a contained drive panic failed it", append(apply.LogAttrs(), "driver", driverID)...)
}

// startApplyOperationHeartbeat refreshes the claimed operation row's lease while
// ResumeApply runs, at min(operatorPollInterval, ApplyOperationHeartbeatInterval)
// so the row cannot go stale and be re-claimed by a peer even when the poll
// interval is large. The heartbeat writes under the operation lease, so a lost
// operation lease cancels the run and the displaced driver stops. Other
// heartbeat errors are logged and retried on the next tick — until they have
// persisted for the full storage.ApplyLeaseStaleAfter window, at which point
// the lease is presumed lost (a peer can already have reclaimed the stale row)
// and the run is cancelled the same way. Each write runs under its own
// deadline (storage.HeartbeatLeaseAttempt), so a write that hangs counts as a
// failure toward that window instead of stalling the check behind it.
//
// Each successful heartbeat also checks the inverse hazard: a drive goroutine
// that has wedged while its heartbeat stays fresh. The heartbeat alone would
// keep the lease renewed forever, so no peer could ever reclaim the stuck
// work; operationDriveStalled watches the drive's task mirror writes and
// cancels the run when they stop for the full stall window.
//
// A resumed operation is also marked running from here once its engine works
// again, and the parent re-derived from it (advanceResumePromotion). Both run
// under a deadline of their own (afterOperationHeartbeatStopsDrive), so a
// storage call in them that hangs cannot stop the loop from heartbeating.
//
// Returns a stop func that is safe to call more than once. It returns only
// once the heartbeat has exited, so no parent projection from a tick can land
// after the drive reloads the parent for its own.
func (s *Service) startApplyOperationHeartbeat(ctx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply, cancelRun context.CancelFunc) func() {
	hbCtx, stop := context.WithCancel(ctx)
	interval := min(s.operatorPollInterval, ApplyOperationHeartbeatInterval)
	// The drive goes on mutating its apply while the heartbeat runs, so the
	// heartbeat reads its own copy.
	applySnapshot := *apply
	exited := make(chan struct{})
	s.recoveryWg.Go(func() {
		defer close(exited)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		driveStart := s.clock.Now()
		lastSuccess := driveStart
		// The claim returns the row's pre-claim state: a stopped or resuming row
		// was claimed to resume, and it reads resuming until its engine works.
		resume := newResumePromotion(op)
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				attemptStart := s.clock.Now()
				err := storage.HeartbeatLeaseAttempt(hbCtx, attemptStart, lastSuccess, func(ctx context.Context) error {
					return s.storage.ApplyOperations().Heartbeat(ctx, op.ID)
				})
				if err == nil {
					lastSuccess = attemptStart
					if s.afterOperationHeartbeatStopsDrive(hbCtx, driverID, op, &applySnapshot, driveStart, &resume) {
						cancelRun()
						return
					}
					continue
				}
				if hbCtx.Err() != nil {
					// The run is shutting down; the failed write is
					// cancellation fallout, not lease trouble.
					return
				}
				if s.operationHeartbeatFailureStopsDrive(hbCtx, driverID, op, &applySnapshot, err, lastSuccess) {
					cancelRun()
					return
				}
			}
		}
	})
	return func() {
		stop()
		<-exited
	}
}

// afterOperationHeartbeatStopsDrive runs the checks that follow a successful
// operation heartbeat, the drive stall check and the resumed operation's
// promotion, and reports whether the run must be cancelled. Their storage reads
// and writes share one deadline of storage.LeaseHeartbeatAttemptTimeout, so a
// call that hangs on a half-open connection is cut off and retried on the next
// tick instead of holding the heartbeat loop away from its next write and from
// the presumed-lost check that follows a failed one.
func (s *Service) afterOperationHeartbeatStopsDrive(ctx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply, driveStart time.Time, resume *resumePromotion) bool {
	ctx, cancel := context.WithTimeout(ctx, storage.LeaseHeartbeatAttemptTimeout)
	defer cancel()
	if s.operationDriveStalled(ctx, driverID, op, apply, driveStart) {
		return true
	}
	return s.advanceResumePromotion(ctx, driverID, op, apply, resume) == resumeLeaseLost
}

// resumePromotion is what the heartbeat still owes a resumed operation: marking
// its row running once the engine works again, and then re-deriving the parent
// from it. The two are tracked apart so a projection that fails is retried on
// later ticks without promoting the row again.
type resumePromotion struct {
	awaitingRunning bool
	parentStale     bool
}

// newResumePromotion starts tracking a claimed operation. Only a row claimed out
// of stopped or resuming is awaiting the move to running.
func newResumePromotion(op *storage.ApplyOperation) resumePromotion {
	return resumePromotion{
		awaitingRunning: state.IsState(op.State, state.ApplyOperation.Stopped, state.ApplyOperation.Resuming),
	}
}

// resumeStep is the outcome of one heartbeat's turn at a resumed operation.
type resumeStep int

const (
	// resumeContinue: keep heartbeating; anything still owed is retried on the
	// next tick.
	resumeContinue resumeStep = iota
	// resumeLeaseLost: this drive no longer holds the operation's lease, so it
	// must stop like any other displaced driver.
	resumeLeaseLost
)

// advanceResumePromotion takes the next step for a resumed operation: mark it
// running once its tasks show the engine working again, then re-derive the
// parent so the rollout reads running for the rest of the drive rather than
// resuming until the drive returns. A failed read or write is logged and
// retried on the next tick.
func (s *Service) advanceResumePromotion(ctx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply, resume *resumePromotion) resumeStep {
	if resume.awaitingRunning {
		promoted, step, done := s.promoteResumedOperation(ctx, driverID, op, apply)
		if step == resumeLeaseLost {
			return resumeLeaseLost
		}
		resume.awaitingRunning = !done
		resume.parentStale = promoted
	}
	if resume.parentStale {
		resume.parentStale = !s.projectResumedParent(ctx, driverID, op, apply)
	}
	return resumeContinue
}

// promoteResumedOperation moves an operation a start resumed from resuming to
// running once its tasks show the engine working again. It reports whether the
// row was promoted by this call, and whether there is nothing left to promote:
// the row was promoted, has moved on from resuming, or has no tasks to judge
// by.
func (s *Service) promoteResumedOperation(ctx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply) (promoted bool, step resumeStep, done bool) {
	logAttrs := append(append(op.LogAttrs(), apply.IdentityLogAttrs()...), "driver", driverID)
	tasks, err := s.storage.Tasks().GetByApplyOperationID(ctx, op.ID)
	if err != nil {
		s.logger.Warn("operator: could not load tasks to tell whether a resumed operation is running again; will retry on the next heartbeat",
			append(logAttrs, "error", err)...)
		return false, resumeContinue, false
	}
	if len(tasks) == 0 {
		s.logger.Debug("operator: resumed operation has no tasks to judge by; its drive moves the row itself", logAttrs...)
		return false, resumeContinue, true
	}
	if !tasksShowResumedWork(tasks) {
		return false, resumeContinue, false
	}
	promoted, err = s.storage.ApplyOperations().MarkResumedRunning(ctx, op.ID)
	if errors.Is(err, storage.ErrApplyLeaseLost) {
		s.logger.Warn("operator: resumed operation lease lost before it could be marked running; stopping this drive",
			append(logAttrs, "error", err)...)
		return false, resumeLeaseLost, true
	}
	if err != nil {
		s.logger.Warn("operator: failed to mark resumed operation running; will retry on the next heartbeat",
			append(logAttrs, "error", err)...)
		return false, resumeContinue, false
	}
	if !promoted {
		s.logger.Debug("operator: resumed operation has already moved on from resuming", logAttrs...)
		return false, resumeContinue, true
	}
	s.logger.Info("operator: resumed operation is running again", logAttrs...)
	return true, resumeContinue, true
}

// projectResumedParent re-derives the parent of an operation the heartbeat just
// marked running. It reports whether nothing is left to project: the
// projection ran, or this drive does not own the parent's derived state. A
// drive holding the parent apply lease runs an engine that writes the parent
// itself, so the operation row is the heartbeat's to move and the parent is
// not.
func (s *Service) projectResumedParent(ctx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply) bool {
	logAttrs := append(append(op.LogAttrs(), apply.IdentityLogAttrs()...), "driver", driverID)
	if _, hasApplyLease := storage.ApplyLeaseFromContext(ctx); hasApplyLease {
		s.logger.Debug("operator: resumed operation's engine writes the parent apply under the apply lease; skipping the rollout projection", logAttrs...)
		return true
	}
	parent, err := s.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		s.logger.Warn("operator: failed to reload parent apply after marking resumed operation running; will retry on the next heartbeat",
			append(logAttrs, "error", err)...)
		return false
	}
	if parent == nil {
		s.logger.Warn("operator: parent apply not found after marking resumed operation running; no projection to run", logAttrs...)
		return true
	}
	result, err := s.updateApplyStateFromOperations(ctx, driverID, parent, allowLeaseScopedFailedReopen)
	if err != nil {
		s.logger.Warn("operator: failed to update derived apply state after marking resumed operation running; will retry on the next heartbeat",
			append(logAttrs, "error", err)...)
		return false
	}
	// A running operation keeps the rollout active, so this projection does not
	// settle the apply; publishing here keeps any terminal swap it did win from
	// going without its summary.
	s.publishTerminalSummaryIfWon(ctx, driverID, parent, result)
	return true
}

// tasksShowResumedWork reports whether the engine is working on any task of a
// resumed operation again.
func tasksShowResumedWork(tasks []*storage.Task) bool {
	for _, task := range tasks {
		if state.IsInFlightTaskState(task.State) {
			return true
		}
	}
	return false
}

// operationHeartbeatFailureStopsDrive classifies a failed operation heartbeat
// write and reports whether the driver must stop driving: either storage
// reported the operation lease definitively lost, or heartbeat failures have
// persisted since lastSuccess for the full lease staleness window, so a peer
// driver can already have reclaimed the stale row. A transient failure inside
// the window, including a write that timed out, keeps the run going and is
// retried on the next tick.
func (s *Service) operationHeartbeatFailureStopsDrive(ctx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply, hbErr error, lastSuccess time.Time) bool {
	logAttrs := append(append(op.LogAttrs(), apply.IdentityLogAttrs()...),
		"driver", driverID)
	if errors.Is(hbErr, storage.ErrApplyLeaseLost) {
		s.logger.Warn("operator: apply_operation heartbeat lost operation lease; driver will stop",
			append(logAttrs, "error", hbErr)...)
		return true
	}
	if s.clock.Now().Sub(lastSuccess) >= storage.ApplyLeaseStaleAfter {
		s.logger.Warn("operator: apply_operation heartbeat has failed for the full lease staleness window; a peer driver can reclaim the operation, so this driver will stop",
			append(logAttrs, "last_successful_heartbeat", lastSuccess, "error", hbErr)...)
		metrics.RecordOperatorResumeFailure(ctx, apply.Database, op.Deployment, apply.Environment, "lease_presumed_lost")
		return true
	}
	if errors.Is(hbErr, storage.ErrLeaseHeartbeatTimedOut) {
		s.logger.Warn("operator: apply_operation heartbeat attempt timed out; it counts as a failed heartbeat toward the lease staleness window and will be retried",
			append(logAttrs, "last_successful_heartbeat", lastSuccess, "error", hbErr)...)
		return false
	}
	s.logger.Warn("operator: apply_operation heartbeat failed; will retry",
		append(logAttrs, "error", hbErr)...)
	return false
}

// operationDriveStalled reports whether the drive holding this operation has
// stopped making observable progress while its heartbeat stays fresh. The
// drive's poll loop mirrors every task row to storage on every full poll, which
// runs every tick except while the drive holds at a deferred cutover, when it
// runs on a slower refresh interval well inside the window. Task updated_at
// therefore keeps advancing while the drive goroutine is alive. A
// drive that has mirrored nothing for the full storage.ApplyDriveStallAfter window is
// wedged — for example blocked in a target-database read that outlives its
// cancelled context — and will never finish on its own, yet its heartbeat
// keeps the operation lease fresh so no peer driver can reclaim the work.
// Cancelling the run reuses the lost-lease semantics: a cancellation-aware
// drive unwinds and records a retryable failure, and a drive blocked beyond
// cancellation stops being heartbeated so the lease goes stale and a peer
// driver reclaims the operation.
//
// The window is measured from the later of drive start and the newest task
// mirror write, so a fresh drive is never judged by a predecessor's writes and
// slow pre-poll phases get the full window before their first mirror. An
// operation that carries no task rows by design gives the check no mirror
// signal to judge, so it is exempt: group finalizers never carry tasks, and a
// VSchema-only plan's work operation is the one task-less work shape (every
// other task-less claim fails closed at dispatch, before a drive exists to
// watch). A liveness read failure keeps the drive going — the heartbeat
// failure path already stops the drive when storage itself is unhealthy.
func (s *Service) operationDriveStalled(ctx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply, driveStart time.Time) bool {
	if op.OperationKind == storage.ApplyOperationKindGroupFinalizer {
		return false
	}
	now := s.clock.Now()
	if now.Sub(driveStart) < storage.ApplyDriveStallAfter {
		return false
	}
	logAttrs := append(append(op.LogAttrs(), apply.IdentityLogAttrs()...),
		"driver", driverID)
	tasks, err := s.storage.Tasks().GetByApplyOperationID(ctx, op.ID)
	if err != nil {
		s.logger.Warn("operator: failed to read task rows for the drive liveness check; the check will retry on the next heartbeat tick",
			append(logAttrs, "error", err)...)
		return false
	}
	// Task rows are inserted with the apply, so a work operation with none is
	// the task-less VSchema-only shape: it mirrors nothing by design, and the
	// check has no signal to judge it by.
	if len(tasks) == 0 {
		return false
	}
	lastMirror := driveStart
	for _, task := range tasks {
		if task.UpdatedAt.After(lastMirror) {
			lastMirror = task.UpdatedAt
		}
	}
	if now.Sub(lastMirror) < storage.ApplyDriveStallAfter {
		return false
	}
	s.logger.Warn("operator: drive has mirrored no task progress for the full stall window while its heartbeat stayed fresh; the run will be cancelled so the operation can be re-claimed",
		append(logAttrs,
			"drive_started", driveStart,
			"last_task_mirror", lastMirror,
			"stall_window", storage.ApplyDriveStallAfter)...)
	metrics.RecordOperatorResumeFailure(ctx, apply.Database, op.Deployment, apply.Environment, "drive_stalled")
	return true
}

// markOperationFromApplyState transitions the claimed operation row to mirror
// the parent apply's final state. It is used by the unclaimable-parent
// reconciliation path, where an already-terminal parent is authoritative for its
// single operation. The drive path instead uses markOperationFromOwnResult so a
// failed operation is recorded even while the parent projection holds the apply
// running under on_failure "continue". Both delegate to persistOperationState,
// which documents the updated/error contract.
func (s *Service) markOperationFromApplyState(ctx context.Context, driverID int, op *storage.ApplyOperation, apply *storage.Apply) (updated bool, err error) {
	return s.persistOperationState(ctx, driverID, op, apply.State, apply.ErrorMessage)
}

// markOperationFromOwnResult transitions the claimed operation row to reflect
// the operation's OWN drive result, derived from its tasks via
// state.DeriveApplyState rather than mirrored from the parent apply.
//
// This is the drive-path counterpart to markOperationFromApplyState. Under the
// on_failure "continue" projection updateApplyStateFromOperations holds the
// parent apply running while sibling deployments are still in flight, so
// mirroring this operation from the parent would hit the non-terminal
// "leave claimable" branch and never persist the operation's own terminal
// outcome: a failed deployment would be silently re-claimed and the
// deployment-order gate (which keys off an earlier sibling's failed state under
// continue) would read a stale value. Deriving from the operation's own tasks
// records its real result independently of the parent projection, which
// updateApplyStateFromOperations then aggregates back into the parent apply.
//
// The returned updated flag and error carry the same contract as
// markOperationFromApplyState: updated=true when the row was durably written
// (including the resumable stopped / failed_retryable states), updated=false
// with a nil error when the operation's tasks derive a non-terminal state and
// the row is left claimable for a later poll, and a non-nil error when a read or
// write fails so the caller skips parent derivation.
func (s *Service) markOperationFromOwnResult(ctx context.Context, driverID int, op *storage.ApplyOperation) (updated bool, err error) {
	// A group_finalizer carries no tasks: its terminal state was written by the
	// drive (driveGroupFinalizer marks it completed only on an accepted apply,
	// failed_retryable on an error retrying can cure, failed otherwise).
	// Deriving from its empty task set would overwrite that
	// outcome, so leave the row as the drive set it and let the parent derivation
	// read it.
	if op.OperationKind == storage.ApplyOperationKindGroupFinalizer {
		return true, nil
	}
	tasks, err := s.storage.Tasks().GetByApplyOperationID(ctx, op.ID)
	if err != nil {
		return false, fmt.Errorf("load tasks for apply_operation %d (deployment %q): %w", op.ID, op.Deployment, err)
	}
	if len(tasks) == 0 {
		apply, err := s.storage.Applies().Get(ctx, op.ApplyID)
		if err != nil {
			return false, fmt.Errorf("load parent apply for task-less apply_operation %d (deployment %q): %w", op.ID, op.Deployment, err)
		}
		if apply == nil {
			return false, fmt.Errorf("parent apply %d not found for task-less apply_operation %d (deployment %q)", op.ApplyID, op.ID, op.Deployment)
		}
		plan, err := s.storage.Plans().GetByID(ctx, apply.PlanID)
		if err != nil {
			return false, fmt.Errorf("load plan %d for task-less apply_operation %d (deployment %q): %w", apply.PlanID, op.ID, op.Deployment, err)
		}
		if op.IsTasklessVSchemaOnlyWork(plan) {
			currentOp, getOpErr := s.storage.ApplyOperations().Get(ctx, op.ID)
			if getOpErr != nil {
				return false, fmt.Errorf("reload task-less apply_operation %d (deployment %q): %w", op.ID, op.Deployment, getOpErr)
			}
			// The drive owns a task-less operation's outcome, the same way it owns
			// a group_finalizer's: there are no task rows to derive it from, so
			// whatever terminal state the drive wrote is the result. Report it as
			// written so the caller goes on to project the parent. Re-deriving from
			// the parent instead would read the still-running parent of an
			// operation-lease-only drive, take the "leave claimable" branch, and
			// return updated=false — stranding a failed or stopped operation with
			// its parent never projected and its target blocked. A pause for
			// retry is the drive's outcome too, though not a terminal one.
			if currentOp != nil && driveRecordedOperationOutcome(currentOp.State) {
				return true, nil
			}
			return s.persistOperationState(ctx, driverID, op, apply.State, apply.ErrorMessage)
		}
	}
	taskStates := make([]string, len(tasks))
	for i, t := range tasks {
		taskStates[i] = t.State
	}
	derived := state.DeriveApplyState(taskStates)
	return s.persistOperationState(ctx, driverID, op, derived, firstFailedTaskError(tasks))
}

// driveRecordedOperationOutcome reports whether an operation row holds an
// outcome its drive wrote: a terminal state, or a pause for retry, which is
// resumable and so not terminal, but is as much the drive's result.
func driveRecordedOperationOutcome(opState string) bool {
	return state.IsTerminalApplyState(opState) || state.IsState(opState, state.ApplyOperation.FailedRetryable)
}

// firstFailedTaskError returns the ErrorMessage of the first failed task, used
// to populate the operation row's failure reason when its own tasks derive a
// failed state. Empty when no failed task carries a message.
func firstFailedTaskError(tasks []*storage.Task) string {
	for _, t := range tasks {
		if state.IsState(t.State, state.Task.Failed) && t.ErrorMessage != "" {
			return t.ErrorMessage
		}
	}
	return ""
}

// firstOperationMessageInState returns a deployment-qualified reason from the
// first operation row in opState that carries one, naming the operation's
// target as well when it has one, since a deployment addressing several
// targets says nothing about which of them the reason belongs to. outcome is
// the verb phrase that joins the row to its reason ("failed", "paused for
// retry"). It surfaces the parent apply's ErrorMessage from the aggregate when
// the rollout settles or pauses, rather than leaving whatever message the
// last-driven (possibly successful) operation wrote. The rollout's verdict is
// the first row to reach the state, so the first such row in deployment order
// wins. Empty when no row in opState carries a message, so the caller keeps the
// existing apply message as fallback.
func firstOperationMessageInState(ops []*storage.ApplyOperation, opState, outcome string) string {
	for _, op := range ops {
		if !state.IsState(op.State, opState) || op.ErrorMessage == "" {
			continue
		}
		if op.Target != "" {
			return fmt.Sprintf("target %s on deployment %s %s: %s", op.Target, op.Deployment, outcome, op.ErrorMessage)
		}
		return fmt.Sprintf("deployment %s %s: %s", op.Deployment, outcome, op.ErrorMessage)
	}
	return ""
}

// derivedStateLogMessage is the apply log line for a projected state
// transition. A failed apply, or one paused for a retry, names its cause, so
// an operator reading the apply's log learns why without server logs.
func derivedStateLogMessage(operationCount int, derived, errorMessage string) string {
	message := fmt.Sprintf("Apply state derived from its %d operation row(s): %s", operationCount, derived)
	if errorMessage != "" && applyFailedOrRetrying(derived) {
		message += ". Cause: " + errorMessage
	}
	return message
}

// applyFailedOrRetrying reports that an apply in s failed or paused for a
// retry.
func applyFailedOrRetrying(s string) bool {
	return state.IsState(s, state.Apply.Failed, state.Apply.FailedRetryable)
}

// derivedStateLogLevel is the apply log level for a projected transition into
// derived: warn for a failure or a pause for a retry, as the task's own entry
// for that failure is, and info otherwise.
func derivedStateLogLevel(derived string) string {
	if applyFailedOrRetrying(derived) {
		return storage.LogLevelWarn
	}
	return storage.LogLevelInfo
}

// Outcome words firstOperationMessageInState puts between the operation's
// location and its own message when the projection names the parent's reason.
const (
	failedOperationOutcome = "failed"
	pausedOperationOutcome = "paused for retry"
)

// isProjectedPauseReason reports whether the parent's message is one the
// projection stamped from a paused operation. Only such a message is cleared
// when the rollout leaves its pause; a message another path wrote to a paused
// parent, such as the task failure that paused a parent-lease apply, is kept
// as the fallback when no operation carries a replacement.
func isProjectedPauseReason(message string) bool {
	return strings.Contains(message, " "+pausedOperationOutcome+": ")
}

// persistOperationState writes the claimed operation row to reflect a derived
// state, mapping each state to the appropriate row-write. The derived state and
// errorMessage come from either the parent apply (markOperationFromApplyState,
// the reconcile path) or the operation's own tasks (markOperationFromOwnResult,
// the drive path); the row-write mapping is identical regardless of source.
//
// It returns updated=true whenever the operation row was durably written —
// including resumable states (stopped, failed_retryable), not only terminal
// ones. updated=true is the signal the caller needs before deriving the parent
// apply's state from its children: the child row now reflects its outcome, so
// the derived state is current. A non-terminal derived state leaves the
// operation claimable (updated=false, nil error) so a later poll re-leases and
// resumes it; a write failure returns the error so the caller skips derivation
// rather than aggregating a stale child state.
func (s *Service) persistOperationState(ctx context.Context, driverID int, op *storage.ApplyOperation, derived, errorMessage string) (updated bool, err error) {
	opStore := s.storage.ApplyOperations()
	switch {
	case state.IsState(derived, state.Apply.Completed):
		if err := opStore.MarkCompleted(ctx, op.ID); err != nil {
			return false, fmt.Errorf("mark apply_operation %d completed (deployment %q): %w", op.ID, op.Deployment, err)
		}
		return true, nil
	case state.IsState(derived, state.Apply.Failed):
		if err := opStore.MarkFailed(ctx, op.ID, errorMessage); err != nil {
			return false, fmt.Errorf("mark apply_operation %d failed (deployment %q): %w", op.ID, op.Deployment, err)
		}
		return true, nil
	case state.IsState(derived, state.Apply.Stopped):
		// stopped is resumable, so mirror the state but leave completed_at nil
		// (matching the apply-level convention) — stopped work may resume.
		if err := opStore.UpdateState(ctx, op.ID, derived); err != nil {
			return false, fmt.Errorf("update stopped apply_operation %d state (deployment %q): %w", op.ID, op.Deployment, err)
		}
		return true, nil
	case state.IsState(derived, state.Apply.FailedRetryable):
		// failed_retryable is resumable like stopped: mirror the state (leaving
		// completed_at nil) so FindNextApplyOperation reclaims it under the
		// parent apply's recovery budget. Leaving the row in its active state
		// would instead make recovery depend on the stale-heartbeat path, which
		// has no budget and would re-claim it forever once retries are exhausted.
		if err := opStore.UpdateState(ctx, op.ID, derived); err != nil {
			return false, fmt.Errorf("update failed_retryable apply_operation %d state (deployment %q): %w", op.ID, op.Deployment, err)
		}
		return true, nil
	case state.IsState(derived, state.Apply.WaitingForCutover):
		// Under an ordered-cutover policy the copy drive parks a deployment at the
		// barrier and releases it: persist waiting_for_cutover (completed_at nil,
		// the work is not done) so the row is durable and the deployment-ordered
		// cutover claim picks it up later. Without this the row would fall through
		// to the "leave claimable" default and the copy claim would re-drive it.
		if err := opStore.UpdateState(ctx, op.ID, derived); err != nil {
			return false, fmt.Errorf("update waiting_for_cutover apply_operation %d state (deployment %q): %w", op.ID, op.Deployment, err)
		}
		return true, nil
	case state.IsTerminalApplyState(derived):
		// cancelled / reverted — non-resumable terminal states; stamp completed_at.
		if err := opStore.MarkTerminal(ctx, op.ID, derived); err != nil {
			return false, fmt.Errorf("mark terminal apply_operation %d state %q (deployment %q): %w", op.ID, derived, op.Deployment, err)
		}
		return true, nil
	default:
		s.logger.Debug("operator: derived operation state not terminal; leaving operation claimable",
			"driver", driverID, "apply_operation_id", op.ID,
			"deployment", op.Deployment, "state", derived)
		return false, nil
	}
}

// failedApplyReopenPolicy controls whether updateApplyStateFromOperations may
// reopen a terminal-failed parent apply back to running when the rollout
// projection legitimately holds it active: under on_failure "continue" because
// later siblings still get their turn, and under a fail-closed policy because a
// sibling that a driver already started is still working.
//
// The reopen write is only safe when the caller holds the parent apply lease:
// reviving a failed parent through an unscoped, last-write-wins Applies().Update
// could clobber a concurrent driver. So the lease-scoped drive paths opt in and
// the unscoped terminal-parent reconciliation path opts out (it stays fail
// closed, preserving its original invariant that a terminal parent is never
// revived without a competing-driver guard).
type failedApplyReopenPolicy bool

const (
	// rejectFailedApplyReopen keeps the terminal-to-non-terminal guard fully
	// closed: a terminal parent (including failed) is never revived. Used by the
	// unscoped reconcileUnclaimableParent path, which holds no parent lease.
	rejectFailedApplyReopen failedApplyReopenPolicy = false
	// allowLeaseScopedFailedReopen permits a failed parent to reopen to running
	// when the rollout projection holds it active. Used only by callers that
	// pass a lease-scoped context, so the write fails closed after ownership
	// changes.
	allowLeaseScopedFailedReopen failedApplyReopenPolicy = true
)

// applyProjectionResult reports what updateApplyStateFromOperations did to the
// parent apply. It lets callers key apply-level terminal side-effects (the
// single-publisher terminal summary in the multi-deployment fan-out work) off
// the projection outcome — "did this drive win the swap that terminalized the
// parent?" — rather than off the per-operation engine result. It carries no
// behavior today: every current caller discards it and inspects only the error.
type applyProjectionResult struct {
	// Swapped is true when the derived-state compare-and-swap actually advanced
	// the parent apply row. It is false for a no-op match (derived already
	// equals the current state with nothing to stamp) and for a lost race (the
	// CAS found the row already moved).
	Swapped bool
	// PreviousState is the parent apply state observed before the projection.
	PreviousState string
	// DerivedState is the state derived from the child apply_operations rows.
	DerivedState string
	// BecameTerminal is true when this projection won the swap and moved the
	// parent from a non-terminal previous state to a terminal derived state.
	BecameTerminal bool
	// OperationCount is the number of child apply_operations rows this projection
	// derived from. Callers use it to distinguish a legacy single-operation apply
	// (count 1, which still publishes its terminal summary via the per-driver
	// observer) from an aggregate multi-operation apply (count > 1, whose summary
	// is published once by the CAS winner) without re-listing operations.
	OperationCount int
	// ManifestHeld is true when the attached operations derived a
	// whole-generation verdict that the generation manifest gated back to
	// running because declared operations have not attached yet. The apply is
	// a healthy deployment-keyed rollout awaiting its remaining dispatches,
	// not a stranded parent.
	ManifestHeld bool
	// HeldByResumableChild is true when every child reached a terminal state but
	// the derived parent stayed non-terminal because one of them can still be
	// started again. The apply is waiting on the operator who stopped it, not
	// stranded behind a projection that never ran.
	HeldByResumableChild bool
	// OwnsActiveAppliesGauge is true when the projection, not the operation
	// drives, moves this apply's active-apply gauge
	// (projectionOwnsActiveAppliesGauge).
	OwnsActiveAppliesGauge bool
}

// anyPauseOnFailure reports whether any operation uses the on_failure=pause
// policy. It gates the release-latch read: only a pause rollout's projection
// depends on whether an operator has released it.
func anyPauseOnFailure(ops []*storage.ApplyOperation) bool {
	return slices.ContainsFunc(ops, func(op *storage.ApplyOperation) bool {
		return op.OnFailure == storage.OnFailurePause
	})
}

// projectionOwnsActiveAppliesGauge reports whether the winning projection owns
// adjusting the active-applies gauge for this apply. Drives that run under the
// operation lease only — a multi-operation rollout, or a deployment-keyed
// apply whose generation manifest still expects unattached operations —
// suppress the parent-level gauge in their own drive, so the projection that
// wins the parent transition is the single point that must adjust it. A legacy
// single-operation apply drives under the parent lease and releases the gauge
// in its direct drive, so its projection leaves the gauge alone; only the
// repair of a parent its drive left behind moves it for such an apply (see
// recoverApplyOperationProjection).
func projectionOwnsActiveAppliesGauge(apply *storage.Apply, ops []*storage.ApplyOperation) bool {
	return len(ops) > 1 || len(apply.MissingExpectedOperationKeys(ops)) > 0
}

// manifestHoldSuccessor returns the apply that took over the work of an apply
// held open for its generation manifest, or "" when none has. It reads the
// marker from storage rather than from the caller's copy, which can predate the
// admission that recorded it.
func (s *Service) manifestHoldSuccessor(ctx context.Context, apply *storage.Apply) (string, error) {
	successor, err := s.storage.Applies().GetSupersededBy(ctx, apply.ID)
	if err != nil {
		return "", fmt.Errorf("read the successor of apply %s held open for its manifest: %w", apply.ApplyIdentifier, err)
	}
	return successor, nil
}

// updateApplyStateFromOperations re-derives applies.state from the apply's child
// apply_operations rows and persists it when it differs from the current value.
//
// This is the inverse of markOperationFromApplyState: the operator drives each
// operation row to its state, then the parent apply's state follows from the
// aggregate via state.DeriveRolloutApplyState, the policy-aware projection over
// all operation rows. Under on_failure "continue" a terminal-failed sibling no
// longer terminalizes the apply while other siblings are still in flight; the
// apply is held running until the rollout settles, then takes the failed verdict.
// Every other policy (halt, pause, unrecognized) fails closed to the failed
// verdict, and holds the apply degraded until any sibling that a driver already
// started settles, because refusing new claims does not stop work already under
// way. While an apply has exactly one operation the derived value equals the
// value ResumeApply already persisted, so this is a no-op until the
// multi-deployment fan-out makes an apply own more than one operation.
//
// The caller is responsible for lease scoping: the active operator path passes a
// lease-scoped context so the write fails closed after ownership changes; the
// terminal-parent reconciliation path passes an unscoped context. The reopen
// parameter encodes the matching authority — a terminal parent may only be
// reopened (failed → running, for the hold-active rollout projection) by a
// caller that holds the parent lease (allowLeaseScopedFailedReopen). The
// unscoped reconciliation path passes rejectFailedApplyReopen so it never
// revives a terminal parent through a last-write-wins update; every other
// terminal-to-non-terminal transition stays an error regardless.
func (s *Service) updateApplyStateFromOperations(ctx context.Context, driverID int, apply *storage.Apply, reopen failedApplyReopenPolicy) (applyProjectionResult, error) {
	ops, err := s.storage.ApplyOperations().ListByApply(ctx, apply.ID)
	if err != nil {
		return applyProjectionResult{}, fmt.Errorf("list apply_operations for apply %s (%d): %w", apply.ApplyIdentifier, apply.ID, err)
	}
	if len(ops) == 0 {
		return applyProjectionResult{}, fmt.Errorf("derive apply state for apply %s (%d): no apply_operations rows", apply.ApplyIdentifier, apply.ID)
	}
	ownsGauge := projectionOwnsActiveAppliesGauge(apply, ops)

	// Load the release latch only when some operation uses on_failure=pause: it
	// is the only policy whose projection depends on whether an operator has
	// released the rollout, so an apply without a pause operation never pays the
	// read or risks a latch read error blocking its derived-state update. A
	// released pause behaves like continue, so a paused apply that an operator
	// has released no longer holds at paused; a failed release does not latch
	// (fail-closed), per ApplyControlRequest.ReleasesPausedRollout. With no
	// control-request store a release latch cannot exist, so an unreleased pause
	// stays held.
	released := false
	if anyPauseOnFailure(ops) {
		if requests := s.storage.ControlRequests(); requests != nil {
			releaseReq, err := requests.GetByOperation(ctx, apply.ID, storage.ControlOperationRelease)
			if err != nil {
				return applyProjectionResult{}, fmt.Errorf("load release latch for apply %s (%d): %w", apply.ApplyIdentifier, apply.ID, err)
			}
			released = releaseReq.ReleasesPausedRollout()
		}
	}

	childStates := make([]string, len(ops))
	rolloutOps := make([]state.RolloutOperation, len(ops))
	for i, op := range ops {
		childStates[i] = op.State
		rolloutOps[i] = op.RolloutOperation(released)
	}
	children := state.RolloutChildren(rolloutOps)
	base := state.DeriveApplyState(childStates)
	derived := state.DeriveRolloutApplyState(children)
	heldByResumableChild := state.RolloutHeldByResumableChild(derived, children)

	// A deployment-keyed apply's operations attach one dispatch at a time, so
	// the attached rows alone cannot prove the generation is done. The stored
	// generation manifest is the completion authority: the apply may derive a
	// whole-generation verdict only when every declared operation has attached
	// (and, via the child derivation above, reached a terminal state). Until
	// then the honest projection over an incomplete generation is running —
	// the work the dispatcher declared is still on its way, and terminalizing
	// early would make later dispatches refuse to attach, silently diverging
	// the declared shards from the recorded outcome.
	//
	// A newer generation taking over this apply's work ends the wait.
	// Admission lets one in beside this apply only once everything attached
	// here has settled, records the handoff on this apply (SupersededBy), and
	// from then on refuses the missing operations, so they can no longer arrive
	// and the verdict is the one over what did.
	manifestHeld := false
	if state.IsManifestGatedVerdict(derived) {
		if missing := apply.MissingExpectedOperationKeys(ops); len(missing) > 0 {
			successor, err := s.manifestHoldSuccessor(ctx, apply)
			if err != nil {
				return applyProjectionResult{}, err
			}
			if successor != "" {
				s.logger.Warn("operator: settling apply held open for manifest operations that never attached; a newer apply took over its work, so they can no longer arrive",
					append(apply.LogAttrs(),
						"driver", driverID,
						"missing_operation_keys", missing,
						"successor_apply_id", successor,
						"derived_state", derived)...)
			} else {
				derived = state.Apply.Running
				manifestHeld = true
				s.logger.Debug("operator: holding apply open; manifest operations have not attached yet",
					append(apply.LogAttrs(),
						"driver", driverID,
						"missing_operation_keys", missing,
						"operation_count", len(ops))...)
				metrics.RecordApplyManifestHold(ctx, apply.Database, apply.Deployment, apply.Environment)
			}
		}
	}

	// A failed parent is the one terminal state the rollout projection can
	// legitimately reopen: a sibling failure may have terminalized the parent
	// before the rollout settled, and re-deriving over the operation rows holds
	// it degraded until every sibling settles. This covers both policies
	// that hold — continue, which lets later siblings still run, and a
	// fail-closed policy whose verdict landed while an already-started sibling
	// was working. Gate the exception narrowly: the parent must be failed, the
	// child base must still be failed (a real failure, not a stale parent over
	// non-failed children), the derived projection must be the held degraded
	// state, and the caller must hold the lease.
	reopensHeldFailedRollout := bool(reopen) &&
		state.IsState(apply.State, state.Apply.Failed) &&
		state.IsState(base, state.Apply.Failed) &&
		state.IsState(derived, state.Apply.RunningDegraded)

	if state.IsTerminalApplyState(apply.State) && !state.IsTerminalApplyState(derived) && !reopensHeldFailedRollout {
		// A stopped parent is the other one. A start or a cancel is delivered
		// by driving the stopped operations again, and while that drive works
		// the operation rows derive the rollout active. Only a pending start or
		// cancel reopens it, so a stopped rollout cannot drift back to an
		// active state on its own.
		request, err := s.stoppedRolloutDeliverableRequest(ctx, apply)
		if err != nil {
			return applyProjectionResult{}, err
		}
		if request == "" {
			return applyProjectionResult{}, fmt.Errorf("derive apply state for terminal apply %s (%d): child operations derive non-terminal state %q from parent state %q",
				apply.ApplyIdentifier, apply.ID, derived, apply.State)
		}
		// A cancel resumes nothing: its drive claims each stopped operation
		// only to settle it, so the rollout stays stopped until the cancel
		// settles it cancelled. Reopening it for that drive would move the
		// parent stopped → resuming → stopped once per operation, and each
		// return to stopped reads as a fresh terminal transition.
		cancelPending, err := s.stoppedRolloutCancelPending(ctx, apply)
		if err != nil {
			return applyProjectionResult{}, err
		}
		if cancelPending {
			s.logger.Debug("operator: holding stopped rollout stopped while its pending cancel is delivered",
				append(apply.LogAttrs(),
					"driver", driverID, "derived_state", derived, "operation_count", len(ops))...)
			derived = state.Apply.Stopped
		}
	}

	// Stamp started_at when the projection first moves the parent out of a
	// pending state and no start time was recorded yet; UpdateDerivedState only
	// applies it while started_at is still NULL, so a recorded start is never
	// rewound. nil means "leave started_at as-is".
	var startedAt *time.Time
	if apply.StartedAt == nil && !state.IsState(derived, state.Apply.Pending) {
		now := s.clock.Now()
		startedAt = &now
	}

	// The parent's message follows the aggregate the same way its state does.
	// When the rollout settles to failed, surface the failure reason from the
	// first failed operation rather than leaving whatever message the last-driven
	// operation wrote — under continue the last driver may be a successful
	// sibling, which would leave the failed verdict with no matching reason.
	// When it pauses for a retry, surface the first paused operation's reason,
	// so the pause can be triaged from the apply without opening its operation
	// rows. Either way the existing message is the fallback when no operation
	// carries one, except a pause reason the projection itself stamped: it
	// describes work the rollout was about to retry, so it is cleared when the
	// projection takes the parent out of its pause, as a claim of a paused
	// parent-lease apply clears it, and the operation that settles the retry
	// supplies the next reason. A message another path wrote to the paused
	// parent is not a pause reason and stays as the fallback.
	errorMessage := apply.ErrorMessage
	leavingPause := state.IsState(apply.State, state.Apply.FailedRetryable) && !state.IsState(derived, state.Apply.FailedRetryable)
	if leavingPause && isProjectedPauseReason(apply.ErrorMessage) {
		errorMessage = ""
	}
	switch {
	case state.IsState(derived, state.Apply.Failed):
		if msg := firstOperationMessageInState(ops, state.ApplyOperation.Failed, failedOperationOutcome); msg != "" {
			errorMessage = msg
		}
	case state.IsState(derived, state.Apply.FailedRetryable):
		if msg := firstOperationMessageInState(ops, state.ApplyOperation.FailedRetryable, pausedOperationOutcome); msg != "" {
			errorMessage = msg
		}
	}

	// A projection that changes nothing the parent records is skipped. A held
	// pause is the one state whose message can change without the state
	// changing: a rollout can stay paused while the operation that supplied its
	// reason is retried and completes beside a sibling still paused, and the
	// parent then has to name the sibling. A terminal verdict's message is
	// written once, at the transition, and is left alone afterwards; a remote
	// apply's row already carries the data plane's own failure message, and
	// re-projecting it would replace that message with the aggregate's
	// deployment-qualified one.
	pauseReasonChanged := state.IsState(derived, state.Apply.FailedRetryable) && errorMessage != apply.ErrorMessage
	if state.IsState(apply.State, derived) && startedAt == nil && !pauseReasonChanged {
		s.logger.Debug("operator: derived apply state matches current; no update",
			append(apply.LogAttrs(),
				"driver", driverID, "operation_count", len(ops))...)
		return applyProjectionResult{PreviousState: apply.State, DerivedState: derived, OperationCount: len(ops), ManifestHeld: manifestHeld, HeldByResumableChild: heldByResumableChild, OwnsActiveAppliesGauge: ownsGauge}, nil
	}

	var completedAt *time.Time
	switch {
	case state.IsState(derived, state.Apply.Stopped):
		// stopped is resumable; keep completed_at nil to match the convention.
		completedAt = nil
	case state.IsTerminalApplyState(derived):
		if apply.CompletedAt != nil {
			completedAt = apply.CompletedAt
		} else {
			now := s.clock.Now()
			completedAt = &now
		}
	default:
		completedAt = nil
	}

	swapped, err := s.storage.Applies().UpdateDerivedState(ctx, apply.ID, apply.State, derived, errorMessage, startedAt, completedAt)
	if err != nil {
		return applyProjectionResult{}, fmt.Errorf("update derived apply state for apply %s (%d) to %q: %w", apply.ApplyIdentifier, apply.ID, derived, err)
	}
	if !swapped {
		// Another drive advanced the apply between our read and write; our
		// projection is stale. Skip and let the next poll reconcile.
		s.logger.Info("operator: derived apply state write lost a race; skipping",
			append(apply.LogAttrs(),
				"driver", driverID, "derived_state", derived, "operation_count", len(ops))...)
		return applyProjectionResult{PreviousState: apply.State, DerivedState: derived, OperationCount: len(ops), ManifestHeld: manifestHeld, HeldByResumableChild: heldByResumableChild, OwnsActiveAppliesGauge: ownsGauge}, nil
	}
	s.logger.Info("operator: updated derived apply state from apply_operations",
		append(apply.LogAttrs(),
			"driver", driverID, "derived_state", derived, "operation_count", len(ops))...)

	// The projection is often the last writer standing on an apply — the drives
	// that produced the operation states may be gone (a crashed driver, a
	// lease-lost settle, stop reconciliation). Record the transition in the
	// apply's own durable log so its timeline states how it reached the derived
	// state instead of ending at the last claim entry. A swap that only stamps
	// started_at or refreshes the message while the state holds is not a
	// transition, so it writes no timeline entry.
	if state.IsState(apply.State, derived) {
		s.logger.Debug("operator: derived apply state swap kept the state; no state transition to record",
			append(apply.LogAttrs(),
				"driver", driverID, "derived_state", derived)...)
	} else {
		s.appendApplyLog(ctx, s.logger, &storage.ApplyLog{
			ApplyID:   apply.ID,
			Level:     derivedStateLogLevel(derived),
			EventType: storage.LogEventStateTransition,
			Source:    storage.LogSourceSchemaBot,
			Message:   derivedStateLogMessage(len(ops), derived, errorMessage),
			OldState:  apply.State,
			NewState:  derived,
			CreatedAt: s.clock.Now(),
			// The projecting drive holds one operation's lease, but the
			// parent's state is every target's.
			ApplyWide: true,
		}, "how the derived apply state was reached", append(apply.LogAttrs(), "driver", driverID)...)
	}

	// Own the active-apply gauge when the apply's drives suppressed it. The
	// enqueue-time increment is keyed to the parent's primary deployment, and
	// operation-lease-only drives suppress the parent-level metric, so the
	// projection that wins the parent transition is the single point that moves
	// it, on every transition into or out of the counted states
	// (state.CountsAsActiveApply): -1 when the rollout settles or pauses for a
	// retry, and +1 when a held rollout reopens a settled parent or a retry
	// takes a paused one out of its pause. The operation drives' claims of a
	// paused rollout leave the gauge to this projection (see
	// resumeClaimedApplyOptions.projectionOwnsGauge). A stopped rollout stays
	// counted until it is resumed to an outcome or cancelled. A legacy
	// single-operation apply keeps decrementing in its direct parent-lease
	// drive and is left untouched here, unless no drive is left to do it (see
	// recoverApplyOperationProjection).
	if ownsGauge {
		adjustActiveAppliesForProjectedTransition(ctx, apply, apply.State, derived)
	}

	return applyProjectionResult{
		Swapped:                true,
		PreviousState:          apply.State,
		DerivedState:           derived,
		BecameTerminal:         !state.IsTerminalApplyState(apply.State) && state.IsTerminalApplyState(derived),
		OperationCount:         len(ops),
		ManifestHeld:           manifestHeld,
		HeldByResumableChild:   heldByResumableChild,
		OwnsActiveAppliesGauge: ownsGauge,
	}, nil
}

// adjustActiveAppliesForProjectedTransition moves the active-apply gauge for a
// parent transition a projection stored from previousState to derived: it
// releases the apply when the transition leaves the counted states
// (state.CountsAsActiveApply) and counts it again when the transition
// re-enters them.
func adjustActiveAppliesForProjectedTransition(ctx context.Context, apply *storage.Apply, previousState, derived string) {
	switch was, is := state.CountsAsActiveApply(previousState), state.CountsAsActiveApply(derived); {
	case was && !is:
		metrics.AdjustActiveApplies(ctx, -1, apply.Database, apply.Deployment, apply.Environment)
	case !was && is:
		metrics.AdjustActiveApplies(ctx, 1, apply.Database, apply.Deployment, apply.Environment)
	}
}

// publishTerminalSummaryIfWon publishes the apply-level terminal summary when
// this drive won the aggregate non-terminal→terminal projection CAS, whatever
// the apply's operation count. A live single-operation drive usually has its
// per-driver observer publish first, but when no live observer is left — for
// example stop reconciliation terminalizing an apply whose driver is gone —
// this is the only publisher; the atomic summary-marker claim inside the
// publish path keeps the two exactly-once. Because the parent apply is already
// durably terminal once result.BecameTerminal is true, publishing is best
// effort: every failure is logged with triage identifiers and counted, never
// reverted, and left for summary reconciliation to repair.
func (s *Service) publishTerminalSummaryIfWon(ctx context.Context, driverID int, apply *storage.Apply, result applyProjectionResult) {
	if !result.BecameTerminal {
		return
	}
	s.publishTerminalSummary(ctx, apply,
		"driver", driverID,
		"derived_state", result.DerivedState, "operation_count", result.OperationCount)
}

// publishTerminalSummary publishes the apply-level terminal PR summary for an
// apply this caller just moved to a terminal state, and refreshes the GitHub
// Check Run with it. It reloads the apply and every operation's tasks so the
// summary renders the terminal state, error message, and completion time just
// stored, across the whole apply. The apply is already durably terminal, so
// every failure is logged with the caller's attrs, counted, and left for
// summary reconciliation to repair.
func (s *Service) publishTerminalSummary(ctx context.Context, apply *storage.Apply, attrs ...any) {
	if s.OnApplyTerminalSummary == nil {
		s.logger.Debug("operator: aggregate terminal summary publisher not configured; skipping",
			append(apply.LogAttrs(), attrs...)...)
		return
	}

	terminalApply, err := s.storage.Applies().Get(ctx, apply.ID)
	if err != nil {
		s.logger.Error("operator: failed to reload terminal apply for aggregate summary; summary not published",
			append(append(apply.LogAttrs(), attrs...), "error", err)...)
		metrics.RecordOperatorTerminalSummaryFailure(ctx, "reload_apply_error")
		return
	}
	if terminalApply == nil {
		s.logger.Error("operator: terminal apply not found while publishing aggregate summary; summary not published",
			append(apply.LogAttrs(), attrs...)...)
		metrics.RecordOperatorTerminalSummaryFailure(ctx, "apply_missing")
		return
	}
	if !state.IsTerminalApplyState(terminalApply.State) {
		s.logger.Error("operator: reloaded apply is no longer terminal while publishing aggregate summary; summary not published",
			append(append(terminalApply.LogAttrs(), attrs...), "reloaded_state", terminalApply.State)...)
		metrics.RecordOperatorTerminalSummaryFailure(ctx, "apply_not_terminal_after_cas")
		return
	}

	// Reload every operation's tasks so the summary reflects the whole apply, not
	// just the operation this caller touched.
	tasks, err := s.storage.Tasks().GetByApplyID(ctx, terminalApply.ID)
	if err != nil {
		s.logger.Error("operator: failed to reload tasks for aggregate terminal summary; summary not published",
			append(append(terminalApply.LogAttrs(), attrs...), "error", err)...)
		metrics.RecordOperatorTerminalSummaryFailure(ctx, "reload_tasks_error")
		return
	}

	if err := s.OnApplyTerminalSummary(ctx, terminalApply, tasks); err != nil {
		s.logger.Error("operator: aggregate terminal summary publish failed; parent state stays terminal, summary left for reconciliation",
			append(append(terminalApply.LogAttrs(), attrs...), "error", err)...)
		metrics.RecordOperatorTerminalSummaryFailure(ctx, "callback_error")
		return
	}
	s.logger.Info("operator: published aggregate terminal summary",
		append(terminalApply.LogAttrs(), attrs...)...)
}

func driverLeaseOwner(driverID int) string {
	return fmt.Sprintf("%s/driver-%d", storage.LeaseOwnerProcess(), driverID)
}
