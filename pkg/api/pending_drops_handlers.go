package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/routing"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// handlePendingDropsList handles GET /api/pending-drops/{database}?environment=.
// It lists the tables in the pending drops quarantine of every server the
// environment executes against, so an operator can find a dropped table's copy
// and restore it.
func (s *Service) handlePendingDropsList(w http.ResponseWriter, r *http.Request) {
	database := storage.CanonicalKey(r.PathValue("database"))
	environment := storage.CanonicalKey(r.URL.Query().Get("environment"))
	if database == "" {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "database is required")
		return
	}
	if environment == "" {
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeInvalidRequest, "environment is required")
		return
	}

	resp, err := s.ListPendingDrops(r.Context(), database, environment)
	if err == nil {
		s.writeJSON(w, http.StatusOK, resp)
		return
	}
	attrs := []any{"database", database, "environment", environment, "error", err}
	switch {
	case requestedRouteNotConfigured(err):
		s.logger.Warn("list pending drops rejected for unconfigured database route", attrs...)
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodeRouteNotConfigured, s.unconfiguredRouteMessage(err))
	case isRemoteDeploymentUnavailable(err):
		s.logger.Error("list pending drops failed because the remote deployment is unavailable", attrs...)
		s.writeErrorCode(w, http.StatusServiceUnavailable, apitypes.ErrCodeEngineUnavailable,
			fmt.Sprintf("The deployment for %s/%s is unavailable. Try again shortly.", database, environment))
	case errors.Is(err, tern.ErrPendingDropsUnsupported):
		s.logger.Warn("list pending drops rejected for a database without the quarantine", attrs...)
		s.writeErrorCode(w, http.StatusBadRequest, apitypes.ErrCodePendingDropsUnsupported,
			fmt.Sprintf("Database %s does not quarantine dropped tables, because its engine has no pending drops quarantine.", database))
	case errors.Is(err, tern.ErrPendingDropsUnimplemented):
		s.logger.Warn("list pending drops failed because the data plane predates it", attrs...)
		s.writeErrorCode(w, http.StatusNotImplemented, apitypes.ErrCodeDataPlaneOutdated,
			fmt.Sprintf("The data plane for %s/%s runs a SchemaBot version that cannot list pending drops. Upgrade it and try again.", database, environment))
	default:
		s.logger.Error("list pending drops failed", attrs...)
		s.writeError(w, http.StatusInternalServerError,
			fmt.Sprintf("Listing pending drops for %s/%s failed. See the server logs.", database, environment))
	}
}

// pendingDropsListConcurrency bounds how many targets one list reads at once.
// Each read opens a connection to the target's server, and a sharded
// environment has to be listed inside the caller's budget. It matches the cap
// a pull reads members under (pullMemberConcurrency).
const pendingDropsListConcurrency = 16

// ListPendingDrops lists the pending drops quarantine of every execution target
// of database's environment, in the order the targets resolve. It fails when
// any target cannot answer, because a partial list could hide the copy an
// operator is looking for.
func (s *Service) ListPendingDrops(ctx context.Context, database, environment string) (*apitypes.PendingDropsResponse, error) {
	targets, err := s.config.ResolveDatabaseTargets(database, environment)
	if err != nil {
		return nil, fmt.Errorf("resolve targets for %s/%s: %w", database, environment, err)
	}
	listed := make([]apitypes.PendingDropsTarget, len(targets))
	recorded := &recordedDrops{}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(pendingDropsListConcurrency)
	for i, target := range targets {
		g.Go(func() error {
			out, err := s.listTargetPendingDrops(gctx, database, environment, target, recorded)
			if err != nil {
				return err
			}
			listed[i] = out
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return &apitypes.PendingDropsResponse{Database: database, Environment: environment, Targets: listed}, nil
}

// listTargetPendingDrops lists target's quarantine. recorded holds the pending
// drops this server recorded, read once for every target of one list.
func (s *Service) listTargetPendingDrops(ctx context.Context, database, environment string, target routing.ExecutionTarget, recorded *recordedDrops) (apitypes.PendingDropsTarget, error) {
	client, err := s.ternClientContext(ctx, target.Deployment, environment)
	if err != nil {
		return apitypes.PendingDropsTarget{}, fmt.Errorf("database %q (%s) deployment %q: %w", database, environment, target.Deployment, err)
	}
	listed, err := tern.ListPendingDropsWith(ctx, client, &ternv1.ListPendingDropsRequest{
		Database:    database,
		Type:        target.DatabaseType,
		Environment: environment,
		Target:      target.Target,
	})
	if err != nil {
		if client.IsRemote() && grpcstatus.Code(err) == grpccodes.Unavailable {
			return apitypes.PendingDropsTarget{}, &RemoteDeploymentUnavailableError{Deployment: target.Deployment, Target: target.Target, Err: err}
		}
		return apitypes.PendingDropsTarget{}, fmt.Errorf("list pending drops for %s/%s deployment %q target %q: %w", database, environment, target.Deployment, target.Target, err)
	}
	retention := time.Duration(listed.GetRetentionSeconds()) * time.Second
	out := apitypes.PendingDropsTarget{
		Deployment:        target.Deployment,
		Target:            target.Target,
		QuarantineEnabled: listed.GetQuarantineEnabled(),
		RetentionSeconds:  listed.GetRetentionSeconds(),
		Cleanup:           pendingDropsCleanupName(listed.GetCleanup()),
		Expiry:            pendingDropsCleanupName(listed.GetExpiry()),
		Copies:            make([]apitypes.PendingDropCopy, 0, len(listed.GetCopies())),
	}
	for _, copied := range listed.GetCopies() {
		expiresAt, err := pendingDropExpiry(copied.GetQuarantinedAt(), retention)
		if err != nil {
			s.logger.Warn("pending drops copy has an unreadable quarantine time; it is listed without an expiry",
				"database", database, "environment", environment, "deployment", target.Deployment, "target", target.Target,
				"table", copied.GetTable(), "error", err)
		}
		record, err := s.listedCopyRecord(ctx, database, environment, target, copied, recorded)
		if err != nil {
			return apitypes.PendingDropsTarget{}, err
		}
		applyID := copied.GetApplyIdentifier()
		if record.applyIdentifier != "" {
			applyID = record.applyIdentifier
		}
		out.Copies = append(out.Copies, apitypes.PendingDropCopy{
			QuarantineNamespace: copied.GetQuarantineNamespace(),
			Table:               copied.GetTable(),
			DropID:              copied.GetDropId(),
			QuarantinedAt:       copied.GetQuarantinedAt(),
			ExpiresAt:           expiresAt,
			SourceNamespace:     copied.GetSourceNamespace(),
			SourceTable:         copied.GetSourceTable(),
			ApplyID:             applyID,
			Rows:                copied.GetRows(),
			Bytes:               copied.GetBytes(),
			Recorded:            copied.GetRecorded(),
			DropRefusal:         record.refusal,
			NextDropAttemptAt:   record.nextAttemptAt,
			NamespaceObjects:    copied.GetNamespaceObjects(),
			Dependents:          copied.GetDependents(),
			BlockersReported:    copied.GetBlockersReported(),
		})
	}
	return out, nil
}

// listedRecord is what this server's record of a listed copy adds to it.
type listedRecord struct {
	// applyIdentifier is the apply this server recorded the drop under, the
	// one its status and logs commands find. A data plane's list names the
	// apply it ran the drop under, which only the data plane knows.
	applyIdentifier string
	// refusal is why this server's last attempt to drop the copy was
	// refused, when only an operator can clear the cause, so the list does
	// not tell the operator to wait for a drop that keeps being refused.
	refusal string
	// nextAttemptAt is when this server tries the drop again after that
	// refusal, in RFC 3339 UTC.
	nextAttemptAt string
}

// listedCopyRecord returns what this server recorded for a listed copy. It is
// empty for a copy this server does not expire.
func (s *Service) listedCopyRecord(ctx context.Context, database, environment string, target routing.ExecutionTarget, copied *ternv1.PendingDropCopy, recorded *recordedDrops) (listedRecord, error) {
	if !copied.GetRecorded() || copied.GetDropId() == "" {
		return listedRecord{}, nil
	}
	attrs := []any{"database", database, "environment", environment, "deployment", target.Deployment, "target", target.Target,
		"drop_id", copied.GetDropId(), "quarantine_namespace", copied.GetQuarantineNamespace(), "table", copied.GetTable()}
	drop, err := recorded.drop(ctx, s.storage, copied.GetDropId())
	if err != nil {
		return listedRecord{}, fmt.Errorf("read pending drop %s for %s/%s deployment %q target %q: %w",
			copied.GetDropId(), database, environment, target.Deployment, target.Target, err)
	}
	if !drop.found {
		s.logger.Debug("recorded copy has no pending drop on this server; the control plane that recorded it expires it", attrs...)
		return listedRecord{}, nil
	}
	if drop.applyIdentifier == "" {
		s.logger.Warn("pending drop names an apply this server has no record of; listing the copy under the data plane's apply ID", attrs...)
	}
	record := listedRecord{applyIdentifier: drop.applyIdentifier}
	for _, row := range drop.rows {
		if !recordsListedCopy(row, target, copied) {
			continue
		}
		record.refusal = listedDropRefusal(row.Outcome)
		if next, ok := row.NextExpiryAttemptAt(); ok && record.refusal != "" {
			record.nextAttemptAt = next.UTC().Format(time.RFC3339Nano)
		}
		return record, nil
	}
	s.logger.Debug("pending drop records no copy on this target; listing the copy without a refusal", attrs...)
	return record, nil
}

// recordedDrops reads each pending drop one list asks about once, however
// many targets list a copy of it: every shard's copy of one drop shares its
// drop ID, so the targets of a sharded list ask about the same drop.
type recordedDrops struct {
	mu   sync.Mutex
	byID map[string]*recordedDrop
}

// recordedDrop is one pending drop's copies and the apply that recorded it,
// read on first use.
type recordedDrop struct {
	once            sync.Once
	rows            []*storage.PendingDropTarget
	applyIdentifier string
	found           bool
	err             error
}

// drop returns the pending drop dropID names, read once.
func (r *recordedDrops) drop(ctx context.Context, store storage.Storage, dropID string) (*recordedDrop, error) {
	r.mu.Lock()
	if r.byID == nil {
		r.byID = map[string]*recordedDrop{}
	}
	entry, ok := r.byID[dropID]
	if !ok {
		entry = &recordedDrop{}
		r.byID[dropID] = entry
	}
	r.mu.Unlock()
	entry.once.Do(func() {
		drop, err := store.PendingDrops().Get(ctx, dropID)
		if err != nil {
			entry.err = fmt.Errorf("get the drop: %w", err)
			return
		}
		if drop == nil {
			return
		}
		rows, err := store.PendingDrops().ListTargets(ctx, drop.ID)
		if err != nil {
			entry.err = fmt.Errorf("list its copies: %w", err)
			return
		}
		apply, err := store.Applies().Get(ctx, drop.ApplyID)
		if err != nil {
			entry.err = fmt.Errorf("get the apply that recorded it: %w", err)
			return
		}
		if apply != nil {
			entry.applyIdentifier = apply.ApplyIdentifier
		}
		entry.rows, entry.found = rows, true
	})
	return entry, entry.err
}

// recordsListedCopy reports whether a pending drop's copy row is the listed
// copy: the same target, and the same quarantine namespace and table. A row
// recorded before its namespace was kept has only its table to compare.
func recordsListedCopy(row *storage.PendingDropTarget, target routing.ExecutionTarget, copied *ternv1.PendingDropCopy) bool {
	if row.Deployment != target.Deployment || row.Target != target.Target || row.QuarantineTable != copied.GetTable() {
		return false
	}
	return row.QuarantineNamespace == "" || row.QuarantineNamespace == copied.GetQuarantineNamespace()
}

// listedDropRefusal names a stored drop outcome for the API when it is a
// refusal only an operator can clear, or returns "" for any other outcome.
func listedDropRefusal(outcome string) string {
	switch outcome {
	case storage.PendingDropOutcomeNamespaceHoldsOtherObjects:
		return apitypes.PendingDropRefusalNamespaceHoldsOtherObjects
	case storage.PendingDropOutcomeCopyHasDependents:
		return apitypes.PendingDropRefusalCopyHasDependents
	default:
		return ""
	}
}

// pendingDropsCleanupName names a deployment's reported cleanup for the API,
// or returns "" when the deployment does not report it.
func pendingDropsCleanupName(cleanup ternv1.PendingDropsCleanup) string {
	switch cleanup {
	case ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS:
		return apitypes.PendingDropsCleanupDrops
	case ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DRY_RUN:
		return apitypes.PendingDropsCleanupDryRun
	case ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_OFF:
		return apitypes.PendingDropsCleanupOff
	default:
		return ""
	}
}

// pendingDropExpiry returns when a copy made at quarantinedAt expires under
// retention, or "" when either is unknown.
func pendingDropExpiry(quarantinedAt string, retention time.Duration) (string, error) {
	if quarantinedAt == "" || retention <= 0 {
		return "", nil
	}
	at, err := time.Parse(time.RFC3339Nano, quarantinedAt)
	if err != nil {
		return "", fmt.Errorf("parse quarantine time %q: %w", quarantinedAt, err)
	}
	return presentation.PendingDropExpiresAt(at, retention).UTC().Format(time.RFC3339), nil
}

func isRemoteDeploymentUnavailable(err error) bool {
	_, ok := errors.AsType[*RemoteDeploymentUnavailableError](err)
	return ok
}
