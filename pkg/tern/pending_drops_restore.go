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

// PendingDropRestorer restores a drop from the pending drops quarantine of
// the server a database's target runs on.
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
	{pendingdrops.ErrCopyChanged, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_COPY_CHANGED},
	{pendingdrops.ErrDuplicateCopies, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_DUPLICATE_COPIES},
	{pendingdrops.ErrSourceSchemaMissing, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_SCHEMA_MISSING},
	{pendingdrops.ErrSourceTableExists, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_SOURCE_TABLE_EXISTS},
	{pendingdrops.ErrCleanupRunning, ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_CLEANUP_RUNNING},
}

// restoreRefusalOf returns the refusal err reports and the copy it is about,
// or false when err is not a refusal.
func restoreRefusalOf(err error) (ternv1.RestorePendingDropRefusal, *ternv1.PendingDropCopy, bool) {
	var refused *pendingdrops.RefusedError
	if !errors.As(err, &refused) {
		return ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_UNSPECIFIED, nil, false
	}
	var about *ternv1.PendingDropCopy
	if refused.Copy.Table != "" {
		about = pendingDropCopyProto(refused.Copy)
	}
	for _, mapped := range restoreRefusals {
		if errors.Is(refused.Reason, mapped.err) {
			return mapped.refusal, about, true
		}
	}
	return ternv1.RestorePendingDropRefusal_RESTORE_PENDING_DROP_REFUSAL_UNSPECIFIED, nil, false
}

// RestorePendingDrop checks, or renames back, the copies of a drop in the
// MySQL server's pending drops quarantine that come from schemas this target
// serves. It takes the server's cleanup lock, the one lock every cleaner on
// the server takes whichever database it cleans, so no cleanup pass can drop
// a copy mid-restore. The caller holds the apply target, so no apply runs
// while it restores.
func (c *LocalClient) RestorePendingDrop(ctx context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	if c.config.Type != storage.DatabaseTypeMySQL {
		return nil, fmt.Errorf("restore pending drop for database %s type %s: %w", c.config.Database, c.config.Type, ErrPendingDropsUnsupported)
	}
	// The restore qualifies every table it touches, so it connects without a
	// default schema: a source schema dropped since the drop was listed is
	// then reported as a refusal by the restore's own checks, not as a failed
	// connect.
	dsn, err := mysqlDSNWithDatabase(c.config.TargetDSN, "")
	if err != nil {
		return nil, fmt.Errorf("prepare connection to database %s to restore pending drop %s: %w", c.config.Database, req.GetDropId(), err)
	}
	db, err := mysqlconn.Open(dsn)
	if err != nil {
		return nil, fmt.Errorf("open database %s to restore pending drop %s: %w", c.config.Database, req.GetDropId(), err)
	}
	defer utils.CloseAndLog(db)
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("connect to database %s to restore pending drop %s: %w", c.config.Database, req.GetDropId(), targetauth.Wrap(err))
	}
	serverIdentity, err := pendingdrops.ServerIdentity(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("identify the server of database %s to restore pending drop %s: %w", c.config.Database, req.GetDropId(), err)
	}
	schemas, err := c.restoreSchemas(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the schemas database %s serves to restore pending drop %s: %w", c.config.Database, req.GetDropId(), err)
	}
	if len(schemas) == 0 {
		// An empty list would let the restore write into any schema, so a
		// target that serves none restores nothing.
		return nil, fmt.Errorf("restore pending drop %s for database %s: the target serves no schema to restore into", req.GetDropId(), c.config.Database)
	}
	result, err := pendingdrops.Restore(ctx, db, c.logger, pendingdrops.RestoreRequest{
		Database:    c.config.Database,
		Environment: req.GetEnvironment(),
		DropID:      req.GetDropId(),
		Schemas:     schemas,
		CheckOnly:   req.GetCheckOnly(),
		Tables:      req.GetTables(),
	})
	if refusal, about, refused := restoreRefusalOf(err); refused {
		c.logger.Info("refused to restore pending drop",
			"database", c.config.Database, "environment", req.GetEnvironment(), "drop_id", req.GetDropId(),
			"check_only", req.GetCheckOnly(), "refusal", refusal.String(), "reason", err)
		return &ternv1.RestorePendingDropResponse{Refusal: refusal, RefusedCopy: about, ServerIdentity: serverIdentity}, nil
	}
	if result != nil && result.Incomplete {
		// The raw error can name the server, so it is logged here and the
		// response names only the copy that is still quarantined.
		failed := result.Failed.Table
		c.logger.Error("restored part of a pending drop; the rest is still quarantined and a retry restores it",
			"database", c.config.Database, "environment", req.GetEnvironment(), "drop_id", req.GetDropId(),
			"restored", len(result.Copies), "failed_table", failed, "error", err)
		return &ternv1.RestorePendingDropResponse{
			Copies:          pendingDropCopiesProto(result.Copies),
			Incomplete:      true,
			FailedTable:     failed,
			LogRecordsKept:  result.LogRecordsKept,
			ServerIdentity:  serverIdentity,
			AlreadyRestored: pendingDropCopiesProto(result.AlreadyRestored),
		}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("restore pending drop %s for database %s: %w", req.GetDropId(), c.config.Database, err)
	}
	return &ternv1.RestorePendingDropResponse{
		Copies:          pendingDropCopiesProto(result.Copies),
		LogRecordsKept:  result.LogRecordsKept,
		ServerIdentity:  serverIdentity,
		AlreadyRestored: pendingDropCopiesProto(result.AlreadyRestored),
	}, nil
}

// restoreSchemas returns the source schemas a restore on this target may
// write into, which are the schemas the target serves, since the quarantine
// log proves where a copy came from, not that this target may write there.
// With schema overrides they are the physical schemas the overrides map to.
// Without them they are the ones a pull reads: the database the DSN names, or
// else every schema the target's session can see.
func (c *LocalClient) restoreSchemas(ctx context.Context) ([]string, error) {
	if len(c.config.SchemaOverrides) > 0 {
		return slices.Sorted(maps.Values(c.config.SchemaOverrides)), nil
	}
	database, err := mysqlDSNDatabase(c.config.TargetDSN)
	if err != nil {
		return nil, fmt.Errorf("inspect the target DSN of database %s: %w", c.config.Database, err)
	}
	if database != "" {
		return []string{database}, nil
	}
	return c.listMySQLPullNamespaces(ctx, c.config.TargetDSN)
}

func pendingDropCopiesProto(copies []pendingdrops.Copy) []*ternv1.PendingDropCopy {
	out := make([]*ternv1.PendingDropCopy, 0, len(copies))
	for _, copied := range copies {
		out = append(out, pendingDropCopyProto(copied))
	}
	return out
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

// RestorePendingDrop asks the remote data plane to check or restore a drop.
func (c *GRPCClient) RestorePendingDrop(ctx context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	resp, err := c.client.RestorePendingDrop(ctx, req)
	switch status.Code(err) {
	case codes.Unimplemented:
		return nil, fmt.Errorf("remote data plane predates restoring pending drops for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropRestoreUnimplemented, err)
	case codes.FailedPrecondition:
		return nil, fmt.Errorf("remote data plane has no pending drops quarantine for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropsUnsupported, err)
	}
	if err != nil {
		return nil, fmt.Errorf("restore pending drop %s for database %s target %s: %w", req.GetDropId(), req.GetDatabase(), req.GetTarget(), err)
	}
	return resp, nil
}

// RestorePendingDrop answers for the target the request names. UNIMPLEMENTED
// is left to mean a data plane that predates the RPC, so a target whose engine
// has no quarantine answers FAILED_PRECONDITION.
func (s *Server) RestorePendingDrop(ctx context.Context, req *ternv1.RestorePendingDropRequest) (*ternv1.RestorePendingDropResponse, error) {
	resp, err := RestorePendingDropWith(ctx, s.client, req)
	if err != nil {
		s.logger.WarnContext(ctx, "restore pending drop failed",
			"database", req.GetDatabase(), "environment", req.GetEnvironment(), "target", req.GetTarget(), "drop_id", req.GetDropId(), "error", err)
		if errors.Is(err, ErrPendingDropsUnsupported) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		}
		// The raw error can name the server's address, account, or driver
		// internals, so the caller is told only where to look.
		return nil, status.Error(codes.Internal, "restore pending drop failed; see data plane logs")
	}
	return resp, nil
}
