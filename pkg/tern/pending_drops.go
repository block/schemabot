package tern

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/inventory"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/targetauth"
)

// PendingDropsRetentionMetadataKey carries the deployment's pending drops
// retention, as a Go duration, in a local client's metadata beside the
// pending_drops key that turns the quarantine on.
const PendingDropsRetentionMetadataKey = "pending_drops_retention"

// PendingDropsCleanupMetadataKey carries what the deployment's cleaner does
// with this target's expired copies, as one of the PendingDropsCleanup values.
const PendingDropsCleanupMetadataKey = "pending_drops_cleanup"

// The values of PendingDropsCleanupMetadataKey.
const (
	PendingDropsCleanupDrops  = "drops"
	PendingDropsCleanupDryRun = "dry_run"
	PendingDropsCleanupOff    = "off"
)

var (
	// ErrPendingDropsUnsupported marks a target whose engine has no pending
	// drops quarantine. Upgrading the data plane does not change the answer.
	ErrPendingDropsUnsupported = errors.New("pending drops quarantine unsupported")
	// ErrPendingDropsUnimplemented marks a data plane that predates the
	// ListPendingDrops RPC. Upgrading that data plane lets it answer.
	ErrPendingDropsUnimplemented = errors.New("data plane predates listing pending drops")
)

// PendingDropsLister lists the pending drops quarantine of the server a
// database's target runs on.
type PendingDropsLister interface {
	ListPendingDrops(ctx context.Context, req *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error)
}

// ListPendingDropsWith lists the pending drops quarantine through client, and
// fails with ErrPendingDropsUnsupported when client cannot list one.
func ListPendingDropsWith(ctx context.Context, client Client, req *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	lister, ok := client.(PendingDropsLister)
	if !ok {
		return nil, fmt.Errorf("tern client %T for database %s cannot list pending drops: %w", client, req.GetDatabase(), ErrPendingDropsUnsupported)
	}
	return lister.ListPendingDrops(ctx, req)
}

// ListPendingDrops lists the quarantine of the server this client executes
// against, through its engine. An engine with no quarantine fails with
// ErrPendingDropsUnsupported.
func (c *LocalClient) ListPendingDrops(ctx context.Context, req *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	quarantine, err := c.pendingDropQuarantine("list pending drops")
	if err != nil {
		return nil, err
	}
	copies, err := quarantine.ListPendingDrops(ctx, c.credentials())
	if err != nil {
		return nil, fmt.Errorf("list pending drops for database %s: %w", c.config.Database, targetauth.Wrap(err))
	}
	resp := &ternv1.ListPendingDropsResponse{
		QuarantineEnabled: !pendingDropsDisabled(c.config.Metadata),
		RetentionSeconds:  int64(c.pendingDropsRetention().Seconds()),
		Cleanup:           c.pendingDropsCleanup(),
		Copies:            make([]*ternv1.PendingDropCopy, 0, len(copies)),
	}
	for _, copied := range copies {
		resp.Copies = append(resp.Copies, pendingDropCopyProto(copied))
	}
	c.logger.Info("listed pending drops",
		"database", c.config.Database,
		"environment", req.GetEnvironment(),
		"copies", len(copies),
		"quarantine_enabled", resp.QuarantineEnabled,
		"cleanup", resp.Cleanup.String(),
	)
	return resp, nil
}

// pendingDropQuarantine returns this client's engine as a quarantine, or
// fails with ErrPendingDropsUnsupported when the engine has none. Whether a
// target quarantines drops is the engine's to say, never the database type's.
func (c *LocalClient) pendingDropQuarantine(action string) (engine.PendingDropQuarantine, error) {
	quarantine, ok := c.getEngine().(engine.PendingDropQuarantine)
	if !ok {
		c.logger.Info("refused pending drops request: the target's engine has no quarantine",
			"database", c.config.Database, "type", c.config.Type, "action", action)
		return nil, fmt.Errorf("%s for database %s type %s: %w", action, c.config.Database, c.config.Type, ErrPendingDropsUnsupported)
	}
	return quarantine, nil
}

// pendingDropsRetention returns the retention the deployment's cleaner applies,
// or zero when the client's metadata does not carry a valid one.
func (c *LocalClient) pendingDropsRetention() time.Duration {
	raw, ok := c.config.Metadata[PendingDropsRetentionMetadataKey]
	if !ok {
		c.logger.Debug("local client metadata carries no pending drops retention; copies are listed without an expiry", "database", c.config.Database)
		return 0
	}
	retention, err := time.ParseDuration(raw)
	if err != nil || retention <= 0 {
		c.logger.Warn("local client metadata carries an invalid pending drops retention; copies are listed without an expiry",
			"database", c.config.Database, "retention", raw, "error", err)
		return 0
	}
	return retention
}

// pendingDropsCleanup returns what the deployment's cleaner does with this
// target's expired copies, or UNSPECIFIED when the metadata does not say.
func (c *LocalClient) pendingDropsCleanup() ternv1.PendingDropsCleanup {
	raw, ok := c.config.Metadata[PendingDropsCleanupMetadataKey]
	switch {
	case !ok:
		c.logger.Debug("local client metadata carries no pending drops cleanup; copies are listed without it", "database", c.config.Database)
		return ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_UNSPECIFIED
	case raw == PendingDropsCleanupDrops:
		return ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS
	case raw == PendingDropsCleanupDryRun:
		return ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DRY_RUN
	case raw == PendingDropsCleanupOff:
		return ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_OFF
	default:
		c.logger.Warn("local client metadata carries an unknown pending drops cleanup; copies are listed without it",
			"database", c.config.Database, "cleanup", raw)
		return ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_UNSPECIFIED
	}
}

// pendingDropReasonProto reports a quarantine log reason over the RPC. A
// reason this build does not know is reported as unspecified, the way an
// unrecorded copy is, so it is never mistaken for a drop.
func pendingDropReasonProto(reason string) ternv1.PendingDropReason {
	switch reason {
	case engine.PendingDropReasonDrop:
		return ternv1.PendingDropReason_PENDING_DROP_REASON_DROP
	case engine.PendingDropReasonCancel:
		return ternv1.PendingDropReason_PENDING_DROP_REASON_CANCEL
	default:
		return ternv1.PendingDropReason_PENDING_DROP_REASON_UNSPECIFIED
	}
}

func pendingDropCopyProto(copied engine.PendingDrop) *ternv1.PendingDropCopy {
	out := &ternv1.PendingDropCopy{
		Table:           copied.Table,
		DropId:          copied.DropID,
		Reason:          pendingDropReasonProto(copied.Reason),
		SourceSchema:    copied.SourceSchema,
		SourceTable:     copied.SourceTable,
		ApplyIdentifier: copied.ApplyIdentifier,
		Rows:            copied.Rows,
		Bytes:           copied.Bytes,
	}
	if !copied.QuarantinedAt.IsZero() {
		out.QuarantinedAt = copied.QuarantinedAt.UTC().Format(time.RFC3339Nano)
	}
	return out
}

// ListPendingDrops lists the pending drops quarantine of the server the
// request's target resolves to.
func (r *TargetRouter) ListPendingDrops(ctx context.Context, req *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("list pending drops request is required")
	}
	var response *ternv1.ListPendingDropsResponse
	err := r.routeReadWithAuthRetry(ctx, "list_pending_drops", targetOrDatabase(req.Target, req.Database), req.Type, req.Environment, req.Database,
		func(gen *targetClientGeneration, resolved *inventory.Target) error {
			routedReq := proto.Clone(req).(*ternv1.ListPendingDropsRequest)
			routedReq.Type = resolved.DatabaseType
			routedReq.Target = resolved.Target
			var dispatchErr error
			response, dispatchErr = ListPendingDropsWith(ctx, gen.client, routedReq)
			return dispatchErr
		})
	return response, err
}

// ListPendingDrops asks the remote data plane for its target's pending drops.
func (c *GRPCClient) ListPendingDrops(ctx context.Context, req *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	resp, err := c.client.ListPendingDrops(ctx, req)
	switch status.Code(err) {
	case codes.Unimplemented:
		return nil, fmt.Errorf("remote data plane predates listing pending drops for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropsUnimplemented, err)
	case codes.FailedPrecondition:
		return nil, fmt.Errorf("remote data plane has no pending drops quarantine for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropsUnsupported, err)
	}
	if err != nil {
		return nil, fmt.Errorf("list pending drops for database %s target %s: %w", req.GetDatabase(), req.GetTarget(), err)
	}
	return resp, nil
}

// ListPendingDrops answers for the target the request names. UNIMPLEMENTED is
// left to mean a data plane that predates the RPC, so a target whose engine has
// no quarantine answers FAILED_PRECONDITION.
func (s *Server) ListPendingDrops(ctx context.Context, req *ternv1.ListPendingDropsRequest) (*ternv1.ListPendingDropsResponse, error) {
	resp, err := ListPendingDropsWith(ctx, s.client, req)
	if err != nil {
		code := codes.Internal
		if errors.Is(err, ErrPendingDropsUnsupported) {
			code = codes.FailedPrecondition
		}
		s.logger.WarnContext(ctx, "list pending drops failed",
			"database", req.GetDatabase(), "environment", req.GetEnvironment(), "target", req.GetTarget(), "error", err)
		return nil, status.Error(code, err.Error())
	}
	return resp, nil
}
