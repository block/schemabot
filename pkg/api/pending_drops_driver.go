// pending_drops_driver.go runs the drivers that work the pending drops this
// plane recorded: each claims one drop at a time from storage, under the
// drop's lease, and asks the drop's targets to act on its copies.
package api

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

const (
	// PendingDropsClaimInterval is how often a driver polls storage for
	// pending drops due for expiry. It may not exceed MinPendingDropsRetention,
	// since a retention shorter than the poll expires no copy sooner. A poll
	// reads storage only: one indexed claim query per server process when
	// nothing is due, and no target is called until a copy is due.
	PendingDropsClaimInterval = 1 * time.Minute

	// pendingDropTargetCallTimeout bounds each call a driver makes to one
	// target, so a target that does not answer delays only its own copy.
	pendingDropTargetCallTimeout = 30 * time.Second
)

// warnPendingDropsConfig logs, at startup, the pending drops settings that do
// not do what an operator reading the config would expect: the retired
// cleanup_enabled key, which validation has already refused where ignoring it
// would drop copies, and a quarantine on PostgreSQL databases, whose copies
// nothing expires yet.
func warnPendingDropsConfig(logger *slog.Logger, cfg *ServerConfig) {
	if cfg.PendingDrops.CleanupEnabled != nil {
		logger.Warn("pending_drops.cleanup_enabled is retired and ignored. Delete the key from the config.",
			"cleanup_enabled", *cfg.PendingDrops.CleanupEnabled)
	}
	if !cfg.PendingDropsEnabled() {
		return
	}
	var postgres []string
	for name, database := range cfg.Databases {
		if database.Type == storage.DatabaseTypePostgres {
			postgres = append(postgres, name)
		}
	}
	if len(postgres) == 0 {
		return
	}
	slices.Sort(postgres)
	logger.Warn("pending drops: nothing expires a PostgreSQL quarantine copy yet. Each dropped table stays in its quarantine schema until an operator drops it.",
		"databases", strings.Join(postgres, ","))
}

// StartPendingDropsDriver starts the loop that expires the copies of the
// pending drops this plane recorded. It runs only where the quarantine is
// enabled: the drop rows a control plane holds are its promise to expire their
// copies, so only a plane that runs this loop may promise it.
func (s *Service) StartPendingDropsDriver(ctx context.Context) {
	warnPendingDropsConfig(s.logger, s.config)
	if !s.config.PendingDropsEnabled() {
		s.logger.Info("pending drops driver not started because the quarantine is disabled; no copy this plane records is expired")
		return
	}
	s.pendingDropDriverMu.Lock()
	if s.pendingDropDriverCancel != nil {
		s.pendingDropDriverMu.Unlock()
		s.logger.Info("pending drops driver already running")
		return
	}
	driverCtx, cancel := context.WithCancel(ctx)
	s.pendingDropDriverCancel = cancel
	s.pendingDropDriverMu.Unlock()

	s.pendingDropDriverWg.Go(func() {
		s.pendingDropsDriverLoop(driverCtx)
	})
	s.logger.Info("pending drops driver started", "interval", PendingDropsClaimInterval)
}

// StopPendingDropsDriver stops the pending drops driver. Safe to call more
// than once.
func (s *Service) StopPendingDropsDriver() {
	s.pendingDropDriverMu.Lock()
	cancel := s.pendingDropDriverCancel
	if cancel == nil {
		s.pendingDropDriverMu.Unlock()
		return
	}
	s.pendingDropDriverCancel = nil
	s.pendingDropDriverMu.Unlock()

	cancel()
	if s.drainMonitor(&s.pendingDropDriverWg, "pending_drops_driver") {
		s.logger.Info("pending drops driver stopped")
	}
}

func (s *Service) pendingDropsDriverLoop(ctx context.Context) {
	ticker := time.NewTicker(PendingDropsClaimInterval)
	defer ticker.Stop()
	for {
		if err := s.runPendingDropExpiryPass(ctx); err != nil {
			s.logger.Error("pending drops expiry pass stopped early; the next poll claims what it left", "error", err)
		}
		select {
		case <-ctx.Done():
			s.logger.Debug("pending drops driver stopping", "error", ctx.Err())
			return
		case <-ticker.C:
		}
	}
}

// runPendingDropExpiryPass claims and works every drop due for expiry, one
// at a time and in ID order, until none is left above the last drop it
// claimed. Each drop is claimed at most once a pass, so a drop that stays due
// after its work, or whose lease another driver takes, never keeps the pass
// from the drops behind it.
func (s *Service) runPendingDropExpiryPass(ctx context.Context) error {
	drops := s.storage.PendingDrops()
	owner := storage.LeaseOwnerProcess() + "/pending-drops"
	var after int64
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("pending drops expiry pass: %w", err)
		}
		drop, err := drops.ClaimNext(ctx, owner, storage.PendingDropArmExpiry, after)
		if err != nil {
			return fmt.Errorf("claim a pending drop due for expiry: %w", err)
		}
		if drop == nil {
			s.logger.Debug("no pending drop is due for expiry above the last one this pass claimed", "after", after)
			return nil
		}
		after = drop.ID
		err = s.expirePendingDrop(ctx, drop)
		s.releasePendingDrop(ctx, drop)
		if errors.Is(err, storage.ErrPendingDropLeaseLost) {
			s.logger.Warn("pending drop lease was taken over mid-expiry; the driver that holds it now finishes the drop",
				append(drop.LogAttrs(), "error", err)...)
			continue
		}
		if err != nil {
			return fmt.Errorf("expire pending drop %s: %w", drop.DropIdentifier, err)
		}
	}
}

// releasePendingDrop gives up drop's lease. A release that fails leaves the
// lease to go stale, after which another driver claims the drop.
func (s *Service) releasePendingDrop(ctx context.Context, drop *storage.PendingDrop) {
	if err := s.storage.PendingDrops().Release(ctx, drop); err != nil {
		s.logger.Warn("failed to release a pending drop's lease; another driver claims it once the lease goes stale",
			append(drop.LogAttrs(), "error", err)...)
	}
}

// expirePendingDrop asks the target of each copy of drop that is due to drop
// it, one copy at a time. It stops at a restore request, which beats expiry.
func (s *Service) expirePendingDrop(ctx context.Context, drop *storage.PendingDrop) error {
	drops := s.storage.PendingDrops()
	targets, err := drops.ListTargets(ctx, drop.ID)
	if err != nil {
		return fmt.Errorf("list the copies of pending drop %s: %w", drop.DropIdentifier, err)
	}
	for _, target := range targets {
		if !target.ExpiryDue(time.Now()) {
			s.logger.Debug("pending drop copy is not due for expiry; skipping it",
				append(drop.LogAttrs(), "operation_deployment", target.Deployment, "target", target.Target,
					"operation_key", target.OperationKey, "state", target.State, "outcome", target.Outcome)...)
			continue
		}
		current, err := drops.Get(ctx, drop.DropIdentifier)
		if err != nil {
			return fmt.Errorf("reread the request of pending drop %s: %w", drop.DropIdentifier, err)
		}
		if current == nil {
			return fmt.Errorf("reread pending drop %s: it no longer exists", drop.DropIdentifier)
		}
		if current.Request != storage.PendingDropRequestNone {
			s.logger.Info("pending drop has an open request, which beats expiry; no further copy is dropped",
				append(drop.LogAttrs(), "request", current.Request)...)
			return nil
		}
		if err := drops.Heartbeat(ctx, drop); err != nil {
			return fmt.Errorf("renew the lease of pending drop %s: %w", drop.DropIdentifier, err)
		}
		s.dropPendingDropCopy(ctx, drop, target)
		if err := drops.UpdateTarget(ctx, drop, target); err != nil {
			return fmt.Errorf("record the drop of copy %s of pending drop %s on %s/%s: %w",
				target.QuarantineTable, drop.DropIdentifier, target.Deployment, target.Target, err)
		}
	}
	return nil
}

// dropPendingDropCopy calls DropPendingDrop for one copy and records its
// answer on target. A call that fails is recorded too, so the copy waits
// before the next claim instead of holding the driver.
func (s *Service) dropPendingDropCopy(ctx context.Context, drop *storage.PendingDrop, target *storage.PendingDropTarget) {
	attrs := append(drop.LogAttrs(),
		"operation_deployment", target.Deployment,
		"target", target.Target,
		"operation_key", target.OperationKey,
		"source_namespace", target.SourceNamespace,
		"quarantine_namespace", target.QuarantineNamespace,
		"quarantine_table", target.QuarantineTable,
	)
	now := time.Now().UTC()
	target.OutcomeAt = &now

	callCtx, cancel := context.WithTimeout(ctx, pendingDropTargetCallTimeout)
	defer cancel()
	var resp *ternv1.DropPendingDropResponse
	var held, noClient bool
	// A restore renames copies back under the same hold, so a copy is never
	// dropped while a restore is checking or renaming it.
	err := s.storage.Applies().WithTargetHeld(callCtx, drop.Database, drop.DatabaseType, drop.Environment, func(heldCtx context.Context) error {
		held = true
		client, err := s.ternClientContext(heldCtx, target.Deployment, drop.Environment)
		if err != nil {
			noClient = true
			return err
		}
		resp, err = tern.DropPendingDropWith(heldCtx, client, &ternv1.DropPendingDropRequest{
			Database:            drop.Database,
			Type:                drop.DatabaseType,
			Environment:         drop.Environment,
			Target:              target.Target,
			SourceNamespace:     target.SourceNamespace,
			QuarantineNamespace: target.QuarantineNamespace,
			Table:               target.QuarantineTable,
			DropId:              drop.DropIdentifier,
		})
		return err
	})
	if !held {
		target.Outcome = storage.PendingDropOutcomeError
		s.logger.Warn("pending drop copy not dropped: could not hold its database's apply target, which a restore also holds; it is retried on a later poll",
			append(attrs, "error", err)...)
		return
	}
	if noClient {
		target.Outcome = storage.PendingDropOutcomeError
		s.logger.Warn("pending drop copy not dropped: no Tern client for its deployment; it is retried on a later poll",
			append(attrs, "error", err)...)
		return
	}
	switch {
	case errors.Is(err, tern.ErrPendingDropDropUnimplemented):
		target.Outcome = storage.PendingDropOutcomeUnimplemented
		s.logger.Warn("pending drop copy not dropped: its data plane predates dropping pending drops; the copy stays until the data plane is upgraded",
			append(attrs, "error", err)...)
		return
	case errors.Is(err, tern.ErrPendingDropsUnsupported):
		target.Outcome = storage.PendingDropOutcomeNoQuarantine
		s.logger.Warn("pending drop copy not dropped: its target has no pending drops quarantine; the copy is retried after the backoff",
			append(attrs, "error", err)...)
		return
	case err != nil:
		target.Outcome = storage.PendingDropOutcomeError
		s.logger.Warn("pending drop copy not dropped: its target did not answer; it is retried on a later poll",
			append(attrs, "error", err)...)
		return
	}
	if retention := resp.GetRetentionSeconds(); retention > 0 {
		target.RetentionSeconds = retention
	}
	attrs = append(attrs, "server_identity", resp.GetServerIdentity(), "retention_seconds", target.RetentionSeconds)
	recordPendingDropAnswer(target, resp)
	switch target.State {
	case storage.PendingDropTargetDropped:
		s.logger.Info("dropped an expired pending drop copy", append(attrs, "already_dropped", resp.GetAlreadyDropped(), "log_record_kept", resp.GetLogRecordKept())...)
	case storage.PendingDropTargetRestored:
		s.logger.Info("pending drop copy was restored to its source; it is recorded restored and never expired", attrs...)
	case storage.PendingDropTargetMissing:
		s.logger.Warn("pending drop copy is gone from its target, outside SchemaBot; it is recorded missing", attrs...)
	default:
		s.logger.Info("target kept the pending drop copy", append(attrs, "refusal", target.Outcome)...)
	}
}

// recordPendingDropAnswer records a target's answer to DropPendingDrop on
// target: a drop makes the copy dropped, a copy a restore renamed back makes
// it restored, a copy the quarantine no longer holds makes it missing, and
// any other refusal keeps it quarantined under the refusal's name.
func recordPendingDropAnswer(target *storage.PendingDropTarget, resp *ternv1.DropPendingDropResponse) {
	switch refusal := resp.GetRefusal(); refusal {
	case ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_UNSPECIFIED:
		target.State = storage.PendingDropTargetDropped
		target.Outcome = ""
	case ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_RESTORED:
		target.State = storage.PendingDropTargetRestored
		target.Outcome = pendingDropRefusalName(refusal)
	case ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_COPY_NOT_FOUND:
		target.State = storage.PendingDropTargetMissing
		target.Outcome = pendingDropRefusalName(refusal)
	default:
		target.Outcome = pendingDropRefusalName(refusal)
	}
}

// pendingDropRefusalName is the outcome a refusal is recorded under: its enum
// name without the type's prefix, such as NOT_EXPIRED.
func pendingDropRefusalName(refusal ternv1.DropPendingDropRefusal) string {
	return strings.TrimPrefix(refusal.String(), "DROP_PENDING_DROP_REFUSAL_")
}
