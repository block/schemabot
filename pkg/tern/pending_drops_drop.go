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
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// ErrPendingDropDropUnimplemented marks a data plane that predates the
// DropPendingDrop RPC. It drops nothing until it is upgraded, so its copies
// stay in the quarantine.
var ErrPendingDropDropUnimplemented = errors.New("data plane predates dropping pending drops")

// ErrInvalidPendingDropDropRequest marks a drop request that does not name one
// copy. The caller wrote the input, so it is answered InvalidArgument with its
// reason, apart from a data plane fault.
var ErrInvalidPendingDropDropRequest = errors.New("invalid drop pending drop request")

// validateDropPendingDropRequest rejects a request that does not name the
// copy, its source schema, and its drop, before any target is opened.
func validateDropPendingDropRequest(req *ternv1.DropPendingDropRequest) error {
	switch {
	case req.GetTable() == "":
		return fmt.Errorf("%w: table is required", ErrInvalidPendingDropDropRequest)
	case req.GetSourceNamespace() == "":
		return fmt.Errorf("%w: source_namespace is required for table %s", ErrInvalidPendingDropDropRequest, req.GetTable())
	case req.GetDropId() == "":
		return fmt.Errorf("%w: drop_id is required for table %s", ErrInvalidPendingDropDropRequest, req.GetTable())
	}
	return nil
}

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

// dropRefusals maps each engine refusal to the value the response reports it
// as.
var dropRefusals = []struct {
	err     error
	refusal ternv1.DropPendingDropRefusal
}{
	{engine.ErrPendingDropNotFound, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_COPY_NOT_FOUND},
	{engine.ErrPendingDropRecordChanged, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_RECORD_CHANGED},
	{engine.ErrPendingDropAgeUnknown, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_AGE_UNKNOWN},
	{engine.ErrPendingDropNotExpired, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NOT_EXPIRED},
	{engine.ErrPendingDropCleanupOff, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_OFF},
	{engine.ErrPendingDropCleanupDryRun, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_DRY_RUN},
	{engine.ErrPendingDropCleanupRunning, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_CLEANUP_RUNNING},
	{engine.ErrPendingDropServerChanged, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_SERVER_CHANGED},
	{engine.ErrPendingDropRestored, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_RESTORED},
	{engine.ErrPendingDropNamespaceHoldsOtherObjects, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NAMESPACE_HOLDS_OTHER_OBJECTS},
	{engine.ErrPendingDropHasDependents, ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_COPY_HAS_DEPENDENTS},
}

// dropRefusalOf returns the refusal err reports and the copy it is about, or
// false when err is not a refusal.
func dropRefusalOf(err error) (ternv1.DropPendingDropRefusal, *ternv1.PendingDropCopy, bool) {
	var refused *engine.PendingDropRefusedError
	if !errors.As(err, &refused) {
		return ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_UNSPECIFIED, nil, false
	}
	var about *ternv1.PendingDropCopy
	if refused.Copy.Table != "" {
		about = pendingDropCopyProto(refused.Copy)
	}
	for _, mapped := range dropRefusals {
		if errors.Is(refused.Reason, mapped.err) {
			return mapped.refusal, about, true
		}
	}
	return ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_UNSPECIFIED, nil, false
}

// engineCleanup returns the engine cleanup that says the same as cleanup. An
// unreported cleanup drops nothing.
func engineCleanup(cleanup ternv1.PendingDropsCleanup) engine.PendingDropsCleanup {
	switch cleanup {
	case ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS:
		return engine.PendingDropsCleanupDrops
	case ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DRY_RUN:
		return engine.PendingDropsCleanupDryRun
	case ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_OFF:
		return engine.PendingDropsCleanupOff
	default:
		return engine.PendingDropsCleanupUnreported
	}
}

// DropPendingDrop drops one expired copy from the quarantine of the server
// this client executes against, through its engine, under this deployment's
// own pending drops policy: the retention and expiry its metadata reports,
// never values the caller sends. The expiry policy decides, not the cleanup
// mode, which describes a background cleaner that no longer runs.
// The client cannot see a control plane's leases, so the caller must hold the
// drop's lease for the whole call. A request that names no copy fails with
// ErrInvalidPendingDropDropRequest before the target is opened, and an engine
// with no quarantine fails with ErrPendingDropsUnsupported.
func (c *LocalClient) DropPendingDrop(ctx context.Context, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	if err := validateDropPendingDropRequest(req); err != nil {
		c.logger.Warn("refused to drop a pending drop: the request does not name one copy",
			"database", c.config.Database, "environment", req.GetEnvironment(), "drop_id", req.GetDropId(), "quarantine_table", req.GetTable(), "error", err)
		return nil, err
	}
	quarantine, err := c.pendingDropQuarantine("drop pending drop")
	if err != nil {
		return nil, err
	}
	cleanup := c.pendingDropsExpiry()
	retention := c.pendingDropsRetention()
	if cleanup == ternv1.PendingDropsCleanup_PENDING_DROPS_CLEANUP_DROPS && retention <= 0 {
		// A deployment that drops but reports no retention has no age to
		// tell a copy's expiry against, so it drops nothing.
		c.logger.Warn("refused to drop a pending drop: the deployment drops expired copies but reports no retention",
			"database", c.config.Database, "environment", req.GetEnvironment(), "drop_id", req.GetDropId(), "quarantine_table", req.GetTable())
		return &ternv1.DropPendingDropResponse{Refusal: ternv1.DropPendingDropRefusal_DROP_PENDING_DROP_REFUSAL_NO_RETENTION}, nil
	}
	result, err := quarantine.DropPendingDrop(ctx, &engine.DropPendingDropRequest{
		Credentials:         c.credentials(),
		Database:            c.config.Database,
		Environment:         req.GetEnvironment(),
		SourceNamespace:     req.GetSourceNamespace(),
		QuarantineNamespace: req.GetQuarantineNamespace(),
		Table:               req.GetTable(),
		DropID:              req.GetDropId(),
		Retention:           retention,
		Cleanup:             engineCleanup(cleanup),

		ExpectedServerIdentity: req.GetExpectedServerIdentity(),
	})
	var serverIdentity string
	if result != nil {
		serverIdentity = result.ServerIdentity
	}
	if refusal, about, refused := dropRefusalOf(err); refused {
		c.logger.Info("refused to drop pending drop",
			"database", c.config.Database, "environment", req.GetEnvironment(), "drop_id", req.GetDropId(),
			"quarantine_namespace", req.GetQuarantineNamespace(), "quarantine_table", req.GetTable(), "source_namespace", req.GetSourceNamespace(),
			"refusal", refusal.String(), "reason", err)
		return &ternv1.DropPendingDropResponse{Refusal: refusal, Copy: about, ServerIdentity: serverIdentity, RetentionSeconds: int64(retention.Seconds())}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("drop pending drop %s for database %s: %w", req.GetTable(), c.config.Database, err)
	}
	return &ternv1.DropPendingDropResponse{
		Copy:             pendingDropCopyProto(result.Copy),
		AlreadyDropped:   result.AlreadyDropped,
		LogRecordKept:    result.LogRecordKept,
		ServerIdentity:   serverIdentity,
		RetentionSeconds: int64(retention.Seconds()),
	}, nil
}

// DropPendingDrop drops on the server the request's target resolves to. It
// routes like a read: a failure the router retries on fresh credentials is an
// authentication failure, which happens before the drop changes anything.
func (r *TargetRouter) DropPendingDrop(ctx context.Context, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("drop pending drop request is required")
	}
	if err := validateDropPendingDropRequest(req); err != nil {
		r.logger.Warn("refused to route a pending drop drop: the request does not name one copy",
			"database", req.GetDatabase(), "environment", req.GetEnvironment(), "target", req.GetTarget(), "error", err)
		return nil, err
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
	case codes.InvalidArgument:
		return nil, fmt.Errorf("remote data plane rejected the drop of %s for database %s target %s: %w: %w", req.GetTable(), req.GetDatabase(), req.GetTarget(), ErrInvalidPendingDropDropRequest, err)
	}
	if err != nil {
		return nil, fmt.Errorf("drop pending drop %s for database %s target %s: %w", req.GetTable(), req.GetDatabase(), req.GetTarget(), err)
	}
	return resp, nil
}

// DropPendingDrop answers for the target the request names. UNIMPLEMENTED is
// left to mean a data plane that predates the RPC, so a target whose engine
// has no quarantine answers FAILED_PRECONDITION.
func (s *Server) DropPendingDrop(ctx context.Context, req *ternv1.DropPendingDropRequest) (*ternv1.DropPendingDropResponse, error) {
	resp, err := DropPendingDropWith(ctx, s.client, req)
	if err != nil {
		s.logger.WarnContext(ctx, "drop pending drop failed",
			"database", req.GetDatabase(), "environment", req.GetEnvironment(), "target", req.GetTarget(),
			"drop_id", req.GetDropId(), "quarantine_table", req.GetTable(), "error", err)
		if errors.Is(err, ErrPendingDropsUnsupported) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		// The caller wrote the input this reason is about, and it names no
		// infrastructure, so it goes back as it is.
		if errors.Is(err, ErrInvalidPendingDropDropRequest) {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		// The raw error can name the server's address, account, or driver
		// internals, so the caller is told only where to look.
		return nil, status.Error(codes.Internal, "drop pending drop failed; see data plane logs")
	}
	return resp, nil
}
