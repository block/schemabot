package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/block/schemabot/pkg/metrics"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// PendingDropsSweepInterval is how often the control plane reads every
// server's quarantine, records what it finds in the pending drops index, and
// asks each server's deployment to drop the copies past their retention. It
// bounds how far the index lags a move and how late an expired copy is
// dropped.
const PendingDropsSweepInterval = 15 * time.Minute

// pendingDropsServer is one execution target the sweep reads. The quarantine
// belongs to the server, so every database routed to the same target is read
// once, through the first of them.
type pendingDropsServer struct {
	Environment  string
	Deployment   string
	Target       string
	DatabaseType string
	// Database is the database the requests name. The server answers for
	// every database that shares it.
	Database  string
	Databases []string
}

func (srv pendingDropsServer) logAttrs() []any {
	return []any{
		"environment", srv.Environment, "deployment", srv.Deployment, "target", srv.Target,
		"database_type", srv.DatabaseType, "database", srv.Database, "databases", srv.Databases,
	}
}

// runPendingDropsSweepPass runs one sweep on the instance that wins the
// election. Losing the election is the expected outcome on every instance but
// one, so it is not an error.
func (s *Service) runPendingDropsSweepPass(ctx context.Context) {
	err := s.storage.PendingDrops().Sweep(ctx, s.sweepPendingDrops)
	switch {
	case errors.Is(err, storage.ErrPendingDropsSweepBusy):
		s.logger.Debug("operator: another instance is sweeping pending drops")
	case err != nil:
		s.logger.Error("operator: pending drops sweep was incomplete; the servers it could not sweep keep their copies and index rows until a later pass", "error", err)
	}
}

// sweepPendingDrops reads each server once. A server that cannot be swept is
// logged and skipped, so one unreachable data plane never stops the others.
func (s *Service) sweepPendingDrops(ctx context.Context) error {
	servers, err := s.pendingDropsServers()
	if err != nil {
		return err
	}
	var failed int
	for i, srv := range servers {
		if ctx.Err() != nil {
			return fmt.Errorf("sweep pending drops: stopped after %d of %d servers: %w", i, len(servers), ctx.Err())
		}
		if err := s.sweepPendingDropsServer(ctx, srv); err != nil {
			failed++
			metrics.RecordPendingDropsCleanupError(ctx, srv.Database, srv.Environment, "target_error")
			s.logger.Error("operator: cannot sweep pending drops on a server; its copies and index rows stay as they are until a later pass",
				append(srv.logAttrs(), "error", err)...)
		}
	}
	if failed > 0 {
		return fmt.Errorf("sweep pending drops: %d of %d servers failed", failed, len(servers))
	}
	s.logger.Debug("operator: pending drops sweep finished", "servers", len(servers))
	return nil
}

// pendingDropsServers returns every execution target the config routes a
// database to, once per (environment, deployment, target), in a stable order.
func (s *Service) pendingDropsServers() ([]pendingDropsServer, error) {
	type key struct{ environment, deployment, target string }
	byKey := map[key]*pendingDropsServer{}
	for database, dbConfig := range s.config.DatabaseConfigs() {
		for environment := range dbConfig.Environments {
			targets, err := s.config.ResolveDatabaseTargets(database, environment)
			if err != nil {
				return nil, fmt.Errorf("resolve targets for %s/%s: %w", database, environment, err)
			}
			for _, target := range targets {
				k := key{environment, target.Deployment, target.Target}
				srv, ok := byKey[k]
				if !ok {
					srv = &pendingDropsServer{Environment: environment, Deployment: target.Deployment, Target: target.Target, DatabaseType: target.DatabaseType}
					byKey[k] = srv
				}
				srv.Databases = append(srv.Databases, database)
			}
		}
	}
	servers := make([]pendingDropsServer, 0, len(byKey))
	for _, srv := range byKey {
		slices.Sort(srv.Databases)
		srv.Database = srv.Databases[0]
		servers = append(servers, *srv)
	}
	slices.SortFunc(servers, func(a, b pendingDropsServer) int {
		return cmp.Or(cmp.Compare(a.Environment, b.Environment), cmp.Compare(a.Deployment, b.Deployment), cmp.Compare(a.Target, b.Target))
	})
	return servers, nil
}

// sweepPendingDropsServer records the server's copies in the index, marks the
// rows whose copy the server no longer holds, and asks the deployment to drop
// each copy past its retention.
func (s *Service) sweepPendingDropsServer(ctx context.Context, srv pendingDropsServer) error {
	client, err := s.ternClientContext(ctx, srv.Deployment, srv.Environment)
	if err != nil {
		return fmt.Errorf("resolve client: %w", err)
	}
	// The rows that can be marked missing are read before the server, so a
	// row a listing records while the server is read is never judged against
	// a read that came before it.
	candidates, err := s.storage.PendingDrops().ListQuarantinedOnTarget(ctx, srv.Environment, srv.Deployment, srv.Target)
	if err != nil {
		return fmt.Errorf("list the index rows of the server: %w", err)
	}
	listed, err := tern.ListPendingDropsWith(ctx, client, &ternv1.ListPendingDropsRequest{
		Database:    srv.Database,
		Type:        srv.DatabaseType,
		Environment: srv.Environment,
		Target:      srv.Target,
	})
	switch {
	case errors.Is(err, tern.ErrPendingDropsUnsupported):
		s.logger.Debug("operator: pending drops sweep skipping a server whose engine has no quarantine", srv.logAttrs()...)
		return nil
	case errors.Is(err, tern.ErrPendingDropsUnimplemented):
		s.logger.Warn("operator: pending drops sweep skipping a server whose data plane predates listing pending drops; its expired copies stay until the data plane is upgraded", srv.logAttrs()...)
		return nil
	case err != nil:
		return fmt.Errorf("list pending drops: %w", err)
	}

	held := s.indexPendingDropCopies(ctx, srv, listed.GetCopies())
	if err := s.markPendingDropsMissing(ctx, srv, candidates, held); err != nil {
		return err
	}
	s.dropExpiredPendingDrops(ctx, srv, client, listed)
	return nil
}

// indexPendingDropCopies records each copy with a drop ID that the index does
// not hold yet, and returns the drop IDs the server holds. A copy that cannot
// be recorded is logged and left out of the index: it still lists, restores
// by name, and drops.
func (s *Service) indexPendingDropCopies(ctx context.Context, srv pendingDropsServer, copies []*ternv1.PendingDropCopy) map[string]bool {
	held := make(map[string]bool, len(copies))
	for _, copied := range copies {
		dropID := copied.GetDropId()
		if dropID == "" {
			s.logger.Debug("operator: pending drops sweep is not indexing a copy without a drop ID; it restores by name",
				append(srv.logAttrs(), "table", copied.GetTable())...)
			continue
		}
		held[dropID] = true
		attrs := append(srv.logAttrs(), "drop_id", dropID, "table", copied.GetTable(), "quarantine_apply_id", copied.GetApplyIdentifier())
		err := s.indexPendingDropCopy(ctx, srv, copied)
		if errors.Is(err, errCopyRoutedElsewhere) {
			s.logger.Debug("operator: not indexing a copy listed through a route its database does not use; a listing through its own route indexes it",
				append(attrs, "reason", err)...)
			continue
		}
		if err != nil {
			s.logger.Warn("operator: pending drops sweep cannot index a copy; it is not restorable by ID until a later pass indexes it",
				append(attrs, "error", err)...)
		}
	}
	return held
}

// errCopyRoutedElsewhere marks a copy listed through a route that its own
// database does not use. Two routes can reach one server, and the row records
// the route a restore by ID asks, so only the owner's route indexes the copy.
var errCopyRoutedElsewhere = errors.New("the copy's database does not route here")

// databaseRoutesTo reports whether database executes against deployment and
// target in environment.
func (s *Service) databaseRoutesTo(database, environment, deployment, target string) (bool, error) {
	targets, err := s.config.ResolveDatabaseTargets(database, environment)
	if err != nil {
		return false, fmt.Errorf("resolve targets of %s/%s: %w", database, environment, err)
	}
	for _, t := range targets {
		if t.Deployment == deployment && t.Target == target {
			return true, nil
		}
	}
	return false, nil
}

// indexPendingDropCopy records one copy unless its drop ID already has a row.
// The copy is recorded only under a route its own database uses.
func (s *Service) indexPendingDropCopy(ctx context.Context, srv pendingDropsServer, copied *ternv1.PendingDropCopy) error {
	dropID := copied.GetDropId()
	existing, err := s.storage.PendingDrops().Get(ctx, dropID)
	if err != nil {
		return fmt.Errorf("read index row: %w", err)
	}
	if existing != nil {
		return nil
	}
	apply, err := s.applyOfQuarantineRecord(ctx, copied.GetApplyIdentifier())
	if err != nil {
		return err
	}
	if apply == nil {
		return fmt.Errorf("apply %q that quarantined the copy is unknown to this server", copied.GetApplyIdentifier())
	}
	if storage.CanonicalKey(apply.Environment) != storage.CanonicalKey(srv.Environment) {
		return fmt.Errorf("apply %s ran in environment %s, not %s", apply.ApplyIdentifier, apply.Environment, srv.Environment)
	}
	routed, err := s.databaseRoutesTo(apply.Database, srv.Environment, srv.Deployment, srv.Target)
	if err != nil {
		return err
	}
	if !routed {
		return fmt.Errorf("apply %s ran on %s, which does not route to deployment %s target %s in %s: %w",
			apply.ApplyIdentifier, apply.Database, srv.Deployment, srv.Target, srv.Environment, errCopyRoutedElsewhere)
	}
	quarantinedAt, err := time.Parse(time.RFC3339Nano, copied.GetQuarantinedAt())
	if err != nil {
		return fmt.Errorf("parse quarantine time %q: %w", copied.GetQuarantinedAt(), err)
	}
	recorded, err := s.storage.PendingDrops().Record(ctx, &storage.PendingDrop{
		DropIdentifier:  dropID,
		ApplyID:         apply.ID,
		Database:        apply.Database,
		DatabaseType:    apply.DatabaseType,
		Environment:     srv.Environment,
		Deployment:      srv.Deployment,
		Target:          srv.Target,
		QuarantineTable: copied.GetTable(),
		SourceSchema:    copied.GetSourceSchema(),
		SourceTable:     copied.GetSourceTable(),
		Reason:          pendingDropReasonName(copied.GetReason()),
		QuarantinedAt:   quarantinedAt,
	})
	if err != nil {
		return err
	}
	if recorded {
		s.logger.Info("operator: indexed a quarantined table",
			append(apply.LogAttrs(), "drop_id", dropID, "table", copied.GetTable(),
				"source", copied.GetSourceSchema()+"."+copied.GetSourceTable(), "target", srv.Target, "operation_deployment", srv.Deployment)...)
	}
	return nil
}

// markPendingDropsMissing moves each candidate row, read from the index before
// the server, to missing when the server no longer holds its copy. It runs
// only after the server answered, so an unreachable server never reads as an
// empty quarantine.
func (s *Service) markPendingDropsMissing(ctx context.Context, srv pendingDropsServer, candidates []*storage.PendingDrop, held map[string]bool) error {
	for _, row := range candidates {
		if held[row.DropIdentifier] {
			continue
		}
		attrs := append(srv.logAttrs(), "drop_id", row.DropIdentifier, "table", row.QuarantineTable,
			"source", row.SourceSchema+"."+row.SourceTable)
		marked, err := s.storage.PendingDrops().MarkMissing(ctx, row.DropIdentifier)
		if err != nil {
			return fmt.Errorf("mark %s missing: %w", row.DropIdentifier, err)
		}
		if !marked {
			s.logger.Debug("operator: an index row left the quarantine before the sweep marked it missing", attrs...)
			continue
		}
		s.logger.Warn("operator: a quarantined table is gone from its server, though SchemaBot neither restored nor dropped it; another cleaner or someone on the server removed it", attrs...)
	}
	return nil
}

// dropExpiredPendingDrops asks the deployment to drop each copy past the
// retention it reported. The deployment rechecks the copy and its own policy
// before it drops anything, so a copy picked from a stale list or a skewed
// clock is refused and kept. Each copy is its own outcome. A deployment in
// dry-run mode is asked too, so it logs each copy it would drop.
func (s *Service) dropExpiredPendingDrops(ctx context.Context, srv pendingDropsServer, client tern.Client, listed *ternv1.ListPendingDropsResponse) {
	if !asksForDrops(listed.GetCleanup()) {
		s.logger.Debug("operator: pending drops sweep is not asking for drops, because the deployment does not drop expired copies",
			append(srv.logAttrs(), "cleanup", pendingDropsCleanupName(listed.GetCleanup()))...)
		return
	}
	retention := time.Duration(listed.GetRetentionSeconds()) * time.Second
	if retention <= 0 {
		s.logger.Warn("operator: pending drops sweep is not asking for drops, because the deployment reported no retention", srv.logAttrs()...)
		return
	}
	now := time.Now()
	for _, copied := range listed.GetCopies() {
		attrs := append(srv.logAttrs(), "table", copied.GetTable(), "drop_id", copied.GetDropId())
		quarantinedAt, err := time.Parse(time.RFC3339Nano, copied.GetQuarantinedAt())
		if err != nil {
			// Cleanup never drops a copy whose age it cannot tell, so this one
			// stays until someone inspects it and removes it by hand.
			metrics.RecordPendingDropsCleanupSkipped(ctx, srv.Database, srv.Environment)
			s.logger.Warn("operator: pending drops sweep never drops a copy whose name carries no quarantine time; inspect it and remove it by hand", append(attrs, "error", err)...)
			continue
		}
		if now.Before(quarantinedAt.Add(retention)) {
			continue
		}
		s.dropExpiredPendingDrop(ctx, srv, client, copied, attrs)
	}
}

// asksForDrops reports whether the sweep asks a deployment with this cleanup
// mode to drop its expired copies: one that drops them, and one in dry-run mode
// that logs each copy it is asked about and keeps it.
func asksForDrops(cleanup ternv1.PendingDropsCleanup) bool {
	switch cleanup {
	case ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS,
		ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DRY_RUN:
		return true
	default:
		return false
	}
}

func (s *Service) dropExpiredPendingDrop(ctx context.Context, srv pendingDropsServer, client tern.Client, copied *ternv1.PendingDropCopy, attrs []any) {
	resp, err := tern.DropPendingDropWith(ctx, client, &ternv1.DropPendingDropRequest{
		Database:    srv.Database,
		Type:        srv.DatabaseType,
		Environment: srv.Environment,
		Target:      srv.Target,
		Table:       copied.GetTable(),
		DropId:      copied.GetDropId(),
	})
	switch {
	case errors.Is(err, tern.ErrPendingDropDropUnimplemented):
		s.logger.Warn("operator: pending drops sweep cannot drop an expired copy, because the data plane predates dropping pending drops; it stays until the data plane is upgraded", attrs...)
		return
	case errors.Is(err, tern.ErrPendingDropsUnsupported):
		s.logger.Warn("operator: pending drops sweep cannot drop an expired copy, because the deployment's client cannot drop pending drops; it stays until the deployment can", attrs...)
		return
	case err != nil:
		s.logger.Error("operator: pending drops sweep could not drop an expired copy; it is kept and asked for again on the next pass", append(attrs, "error", err)...)
		return
	}
	if refusal := resp.GetRefusal(); refusal != ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_UNSPECIFIED {
		s.logDropRefusal(refusal, attrs)
		return
	}
	s.logger.Info("operator: dropped an expired quarantined table",
		append(attrs, "source", copied.GetSourceSchema()+"."+copied.GetSourceTable(), "log_record_kept", resp.GetLogRecordKept())...)
	if resp.GetLogRecordKept() {
		s.logger.Warn("operator: the quarantine log record of a dropped table could not be deleted; the deployment prunes it on a later drop", attrs...)
	}
	if copied.GetDropId() == "" {
		return
	}
	marked, err := s.storage.PendingDrops().MarkDropped(ctx, copied.GetDropId())
	switch {
	case err != nil:
		s.logger.Error("operator: cannot mark a dropped table's index row dropped; the next pass marks it missing", append(attrs, "error", err)...)
	case !marked:
		s.logger.Debug("operator: a dropped table had no quarantined index row to mark", attrs...)
	}
}

// logDropRefusal logs why the deployment kept an expired copy. A refusal
// changes nothing, so the copy is asked for again on the next pass.
func (s *Service) logDropRefusal(refusal ternv1.DropPendingDropRefusal, attrs []any) {
	attrs = append(attrs, "refusal", refusal.String())
	switch refusal {
	case ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_COPY_NOT_FOUND:
		s.logger.Info("operator: an expired copy left the quarantine before the sweep asked for it; a restore or another cleaner removed it", attrs...)
	case ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NOT_EXPIRED:
		s.logger.Info("operator: the deployment kept a copy that is not yet past its own retention; the sweep asks again on the next pass", attrs...)
	case ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_RUNNING:
		s.logger.Info("operator: the deployment kept an expired copy while a restore or another drop held its cleanup lock; the sweep asks again on the next pass", attrs...)
	case ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_DRY_RUN:
		s.logger.Info("operator: the deployment runs pending drops cleanup in dry-run mode, so it kept an expired copy it would otherwise drop", attrs...)
	case ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_OFF:
		s.logger.Info("operator: the deployment's cleanup settings kept an expired copy", attrs...)
	default:
		s.logger.Warn("operator: the deployment refused to drop an expired copy; it is kept", attrs...)
	}
}
