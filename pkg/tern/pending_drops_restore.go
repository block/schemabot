package tern

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/block/spirit/pkg/utils"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/block/schemabot/pkg/inventory"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/pendingdrops"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/targetauth"
)

// ErrPendingDropRestoreUnimplemented marks a data plane that predates the
// RestorePendingDrop RPC. Upgrading that data plane lets it restore.
var ErrPendingDropRestoreUnimplemented = errors.New("data plane predates restoring pending drops")

// ErrSourceSchemaNotServed marks a restore whose recorded source schema is not
// one this target's schema overrides allow. The quarantine log proves where a
// copy came from, not that the target may write there, so such a restore is
// refused before it connects.
var ErrSourceSchemaNotServed = errors.New("source schema is not served by this target")

// PendingDropRestorer restores a copy from the pending drops quarantine of the
// server a database's target runs on.
type PendingDropRestorer interface {
	RestorePendingDrop(ctx context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error)
}

// RestorePendingDropWith restores through client, and fails with
// ErrPendingDropsUnsupported when client cannot restore.
func RestorePendingDropWith(ctx context.Context, client Client, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	restorer, ok := client.(PendingDropRestorer)
	if !ok {
		return nil, fmt.Errorf("tern client %T for database %s cannot restore pending drops: %w", client, req.GetDatabase(), ErrPendingDropsUnsupported)
	}
	return restorer.RestorePendingDrop(ctx, req)
}

// restoreRefusals maps each refusal pendingdrops.Restore returns to the value
// the response reports it as.
var restoreRefusals = []struct {
	err     error
	refusal ternv1.RestorePendingDropRefusal
}{
	{pendingdrops.ErrCopyNotFound, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_NOT_FOUND},
	{pendingdrops.ErrCopyNotRecorded, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_NOT_RECORDED},
	{pendingdrops.ErrRecordChanged, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_RECORD_CHANGED},
	{pendingdrops.ErrSourceSchemaMissing, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_SCHEMA_MISSING},
	{pendingdrops.ErrSourceTableExists, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS},
	{pendingdrops.ErrCleanupRunning, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_CLEANUP_RUNNING},
	{pendingdrops.ErrCancelledCopy, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_CANCELLED_COPY},
}

func restoreRefusalOf(err error) (ternv1.RestorePendingDropRefusal, bool) {
	for _, mapped := range restoreRefusals {
		if errors.Is(err, mapped.err) {
			return mapped.refusal, true
		}
	}
	return ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_UNSPECIFIED, false
}

// RestorePendingDrop renames a copy in the MySQL server's pending drops
// quarantine back to its recorded source. It takes the cleanup lock of this
// client's database in the request's environment, the lock the cleaner takes,
// so a cleanup pass cannot drop the copy mid-restore. The caller holds the
// apply target, so no apply runs while it restores.
func (c *LocalClient) RestorePendingDrop(ctx context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	if c.config.Type != storage.DatabaseTypeMySQL {
		return nil, fmt.Errorf("restore pending drop for database %s type %s: %w", c.config.Database, c.config.Type, ErrPendingDropsUnsupported)
	}
	if err := c.checkRestoreSchemaServed(req.GetSourceSchema()); err != nil {
		return nil, fmt.Errorf("restore pending drop %s for database %s: %w", req.GetTable(), c.config.Database, err)
	}
	// The restore qualifies every table it touches, so it connects without a
	// default schema: a source schema dropped since the copy was listed is then
	// reported as a refusal by the restore's own checks, not as a failed connect.
	dsn, err := mysqlDSNWithDatabase(c.config.TargetDSN, "")
	if err != nil {
		return nil, fmt.Errorf("prepare connection to database %s to restore pending drop %s: %w", c.config.Database, req.GetTable(), err)
	}
	db, err := mysqlconn.Open(dsn)
	if err != nil {
		return nil, fmt.Errorf("open database %s to restore pending drop %s: %w", c.config.Database, req.GetTable(), err)
	}
	defer utils.CloseAndLog(db)
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("connect to database %s to restore pending drop %s: %w", c.config.Database, req.GetTable(), targetauth.Wrap(err))
	}
	result, err := pendingdrops.Restore(ctx, db, c.logger, pendingdrops.RestoreRequest{
		Database:        c.config.Database,
		Environment:     req.GetEnvironment(),
		Table:           req.GetTable(),
		SourceSchema:    req.GetSourceSchema(),
		SourceTable:     req.GetSourceTable(),
		ApplyIdentifier: req.GetApplyIdentifier(),
		DropID:          req.GetDropId(),
	})
	if refusal, refused := restoreRefusalOf(err); refused {
		c.logger.Info("refused to restore pending drop",
			"database", c.config.Database, "environment", req.GetEnvironment(), "quarantine_table", req.GetTable(),
			"source_schema", req.GetSourceSchema(), "source_table", req.GetSourceTable(), "apply_id", req.GetApplyIdentifier(),
			"refusal", refusal.String(), "reason", err)
		return &ternv1.RestorePendingDropResponse{Refusal: refusal}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("restore pending drop %s for database %s: %w", req.GetTable(), c.config.Database, err)
	}
	return &ternv1.RestorePendingDropResponse{
		Restored:      pendingDropCopyProto(result.Copy),
		LogRecordKept: result.LogRecordKept,
	}, nil
}

// checkRestoreSchemaServed refuses a source schema outside this target's schema
// overrides. With overrides configured they are a strict allowlist of the
// physical schemas the target serves, and a restore writes into the source
// schema as recorded, so it must be one of them.
func (c *LocalClient) checkRestoreSchemaServed(sourceSchema string) error {
	if len(c.config.SchemaOverrides) == 0 {
		return nil
	}
	if _, served := c.canonicalNamespaceIfMapped(sourceSchema); served {
		return nil
	}
	served := slices.Sorted(maps.Values(c.config.SchemaOverrides))
	c.logger.Warn("refused to restore pending drop into a schema the target's schema overrides do not serve",
		"database", c.config.Database, "source_schema", sourceSchema, "served_schemas", served)
	return fmt.Errorf("schema %q is not one of the schemas %v this target serves: %w", sourceSchema, served, ErrSourceSchemaNotServed)
}

// RestorePendingDrop restores on the server the request's target resolves to.
// It routes like a read: a failure the router retries on fresh credentials is
// an authentication failure, which happens before the restore changes
// anything.
func (r *TargetRouter) RestorePendingDrop(ctx context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("restore pending drop request is required")
	}
	var response *ternv1.RestorePendingDropResponse
	err := r.routeReadWithAuthRetry(ctx, "restore_pending_drop", targetOrDatabase(req.Target, req.Database), req.Type, req.Environment, req.Database,
		func(gen *targetClientGeneration, resolved *inventory.Target) error {
			routedReq := proto.Clone(req).(*ternv1.RestorePendingDropRequest)
			routedReq.Type = resolved.DatabaseType
			routedReq.Target = resolved.Target
			var dispatchErr error
			response, dispatchErr = RestorePendingDropWith(ctx, gen.client, routedReq)
			return dispatchErr
		})
	return response, err
}

// RestorePendingDrop asks the remote data plane to restore a copy.
func (c *GRPCClient) RestorePendingDrop(ctx context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	resp, err := c.client.RestorePendingDrop(ctx, req)
	switch status.Code(err) {
	case codes.Unimplemented:
		return nil, fmt.Errorf("remote data plane predates restoring pending drops for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropRestoreUnimplemented, err)
	case codes.FailedPrecondition:
		return nil, fmt.Errorf("remote data plane has no pending drops quarantine for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropsUnsupported, err)
	case codes.PermissionDenied:
		return nil, fmt.Errorf("remote data plane refused to restore pending drop %s for database %s target %s into schema %s: %w: %w", req.GetTable(), req.GetDatabase(), req.GetTarget(), req.GetSourceSchema(), ErrSourceSchemaNotServed, err)
	}
	if err != nil {
		return nil, fmt.Errorf("restore pending drop %s for database %s target %s: %w", req.GetTable(), req.GetDatabase(), req.GetTarget(), err)
	}
	return resp, nil
}

// RestorePendingDrop answers for the target the request names. UNIMPLEMENTED
// is left to mean a data plane that predates the RPC, so a target whose engine
// has no quarantine answers FAILED_PRECONDITION. A source schema the target's
// overrides do not serve answers PERMISSION_DENIED.
func (s *Server) RestorePendingDrop(ctx context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	resp, err := RestorePendingDropWith(ctx, s.client, req)
	if err != nil {
		code := codes.Internal
		switch {
		case errors.Is(err, ErrPendingDropsUnsupported):
			code = codes.FailedPrecondition
		case errors.Is(err, ErrSourceSchemaNotServed):
			code = codes.PermissionDenied
		}
		s.logger.WarnContext(ctx, "restore pending drop failed",
			"database", req.GetDatabase(), "environment", req.GetEnvironment(), "target", req.GetTarget(), "quarantine_table", req.GetTable(), "error", err)
		return nil, status.Error(code, err.Error())
	}
	return resp, nil
}
