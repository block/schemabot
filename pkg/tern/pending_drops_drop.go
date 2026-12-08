package tern

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/inventory"
	"github.com/block/schemabot/pkg/metrics"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/targetauth"
)

// ErrPendingDropDropUnimplemented marks a data plane that predates the
// DropPendingDrop RPC. Upgrading that data plane lets it drop expired copies.
var ErrPendingDropDropUnimplemented = errors.New("data plane predates dropping pending drops")

// PendingDropDropper drops an expired copy from the pending drops quarantine
// of the server a database's target runs on.
type PendingDropDropper interface {
	DropPendingDrop(ctx context.Context, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error)
}

// DropPendingDropWith drops through client, and fails with
// ErrPendingDropsUnsupported when client cannot drop.
func DropPendingDropWith(ctx context.Context, client Client, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	dropper, ok := client.(PendingDropDropper)
	if !ok {
		return nil, fmt.Errorf("tern client %T for database %s cannot drop pending drops: %w", client, req.GetDatabase(), ErrPendingDropsUnsupported)
	}
	return dropper.DropPendingDrop(ctx, req)
}

// dropRefusals maps each refusal an engine's drop returns to the value the
// response reports it as.
var dropRefusals = []struct {
	err     error
	refusal ternv1.DropPendingDropRefusal
}{
	{engine.ErrPendingDropNotFound, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_COPY_NOT_FOUND},
	{engine.ErrPendingDropRecordChanged, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_RECORD_CHANGED},
	{engine.ErrPendingDropAgeUnknown, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_AGE_UNKNOWN},
	{engine.ErrPendingDropNotExpired, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NOT_EXPIRED},
	{engine.ErrPendingDropCleanupRunning, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_RUNNING},
}

func dropRefusalOf(err error) (ternv1.DropPendingDropRefusal, bool) {
	for _, mapped := range dropRefusals {
		if errors.Is(err, mapped.err) {
			return mapped.refusal, true
		}
	}
	return ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_UNSPECIFIED, false
}

// DropPendingDrop drops an expired copy from the quarantine of the server this
// client executes against, through its engine. This deployment's own cleanup
// policy and retention decide whether the copy is due, whatever the caller
// read, so a caller can only delay a drop. An engine with no quarantine fails
// with ErrPendingDropsUnsupported.
func (c *LocalClient) DropPendingDrop(ctx context.Context, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	quarantine, err := c.pendingDropQuarantine("drop pending drop")
	if err != nil {
		return nil, err
	}
	if req.GetTable() == "" {
		return nil, fmt.Errorf("drop pending drop for database %s: table is required", c.config.Database)
	}
	attrs := []any{
		"database", c.config.Database,
		"environment", req.GetEnvironment(),
		"target", req.GetTarget(),
		"quarantine_table", req.GetTable(),
		"drop_id", req.GetDropId(),
	}
	if refusal, refused := c.pendingDropCleanupRefusal(attrs); refused {
		return &ternv1.DropPendingDropResponse{Refusal: refusal}, nil
	}
	retention := c.pendingDropsRetention()
	if retention <= 0 {
		c.logger.Warn("refused to drop pending drop: this deployment reports no valid retention, so it cannot tell whether the copy is due", attrs...)
		return &ternv1.DropPendingDropResponse{Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_OFF}, nil
	}
	result, err := quarantine.DropPendingDrop(ctx, &engine.DropPendingDropRequest{
		Credentials: c.credentials(),
		Database:    c.config.Database,
		Environment: req.GetEnvironment(),
		Table:       req.GetTable(),
		DropID:      req.GetDropId(),
		Retention:   retention,
	})
	if refusal, refused := dropRefusalOf(err); refused {
		c.logger.Info("refused to drop pending drop", append(attrs, "refusal", refusal.String(), "reason", err)...)
		if refusal == ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_RUNNING {
			metrics.RecordPendingDropsCleanupLockSkipped(ctx, c.config.Database, req.GetEnvironment())
		}
		return &ternv1.DropPendingDropResponse{Refusal: refusal}, nil
	}
	if err != nil {
		metrics.RecordPendingDropsCleanupError(ctx, c.config.Database, req.GetEnvironment(), "drop_error")
		return nil, fmt.Errorf("drop pending drop %s for database %s: %w", req.GetTable(), c.config.Database, targetauth.Wrap(err))
	}
	metrics.RecordPendingDropsCleanupDropped(ctx, c.config.Database, req.GetEnvironment())
	if result.RecordKept {
		metrics.RecordPendingDropsCleanupError(ctx, c.config.Database, req.GetEnvironment(), "log_error")
	}
	return &ternv1.DropPendingDropResponse{
		Dropped:       pendingDropCopyProto(result.Dropped),
		LogRecordKept: result.RecordKept,
	}, nil
}

// pendingDropCleanupRefusal returns the refusal this deployment's cleanup
// policy gives every drop, when it gives one. Only a deployment that reaps the
// target drops anything; a dry run logs the copy it would have dropped.
func (c *LocalClient) pendingDropCleanupRefusal(attrs []any) (ternv1.DropPendingDropRefusal, bool) {
	switch cleanup := c.pendingDropsCleanup(); cleanup {
	case ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS:
		return ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_UNSPECIFIED, false
	case ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DRY_RUN:
		c.logger.Info("pending drops cleanup dry run: the copy would be dropped if it is past retention, and is kept", attrs...)
		return ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_DRY_RUN, true
	default:
		c.logger.Info("refused to drop pending drop: this deployment does not reap the target, so the copy stays",
			append(attrs, "cleanup", cleanup.String())...)
		return ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_OFF, true
	}
}

// DropPendingDrop drops on the server the request's target resolves to. It
// routes like a read: a failure the router retries on fresh credentials is an
// authentication failure, which happens before the drop changes anything.
func (r *TargetRouter) DropPendingDrop(ctx context.Context, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("drop pending drop request is required")
	}
	var response *ternv1.DropPendingDropResponse
	err := r.routeReadWithAuthRetry(ctx, "drop_pending_drop", targetOrDatabase(req.Target, req.Database), req.Type, req.Environment, req.Database,
		func(gen *targetClientGeneration, resolved *inventory.Target) error {
			routedReq := proto.Clone(req).(*ternv1.DropPendingDropRequest)
			routedReq.Type = resolved.DatabaseType
			routedReq.Target = resolved.Target
			var dispatchErr error
			response, dispatchErr = DropPendingDropWith(ctx, gen.client, routedReq)
			return dispatchErr
		})
	return response, err
}

// DropPendingDrop asks the remote data plane to drop an expired copy.
func (c *GRPCClient) DropPendingDrop(ctx context.Context, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	resp, err := c.client.DropPendingDrop(ctx, req)
	switch status.Code(err) {
	case codes.Unimplemented:
		return nil, fmt.Errorf("remote data plane predates dropping pending drops for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropDropUnimplemented, err)
	case codes.FailedPrecondition:
		return nil, fmt.Errorf("remote data plane has no pending drops quarantine for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropsUnsupported, err)
	}
	if err != nil {
		return nil, fmt.Errorf("drop pending drop %s for database %s target %s: %w", req.GetTable(), req.GetDatabase(), req.GetTarget(), err)
	}
	return resp, nil
}

// DropPendingDrop answers for the target the request names. UNIMPLEMENTED is
// left to mean a data plane that predates the RPC, so a target whose engine has
// no quarantine answers FAILED_PRECONDITION.
func (s *Server) DropPendingDrop(ctx context.Context, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	resp, err := DropPendingDropWith(ctx, s.client, req)
	if err != nil {
		code := codes.Internal
		if errors.Is(err, ErrPendingDropsUnsupported) {
			code = codes.FailedPrecondition
		}
		s.logger.WarnContext(ctx, "drop pending drop failed",
			"database", req.GetDatabase(), "environment", req.GetEnvironment(), "target", req.GetTarget(), "quarantine_table", req.GetTable(), "error", err)
		return nil, status.Error(code, err.Error())
	}
	return resp, nil
}
