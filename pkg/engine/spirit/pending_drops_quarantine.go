// pending_drops_quarantine.go implements engine.PendingDropQuarantine: the
// list and restore of the tables Spirit moved into the server's pending drops
// database.
package spirit

import (
	"context"
	"errors"
	"fmt"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/targetauth"
)

var _ engine.PendingDropQuarantine = (*Engine)(nil)

// ListPendingDrops lists the pending drops database of the server creds
// connect to. Only a failed first ping is classified as the target refusing
// the session, so a router retries on fresh credentials only before anything
// was read.
func (e *Engine) ListPendingDrops(ctx context.Context, creds *engine.Credentials) ([]engine.PendingDrop, error) {
	if creds == nil || creds.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to list pending drops")
	}
	db, err := mysqlconn.Open(creds.DSN)
	if err != nil {
		return nil, fmt.Errorf("open the target to list pending drops: %w", err)
	}
	defer utils.CloseAndLog(db)
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("connect to the target to list pending drops: %w", targetauth.Wrap(err))
	}
	copies, err := pendingdrops.List(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("list pending drops: %w", err)
	}
	return pendingDrops(copies), nil
}

// RestorePendingDrop checks, or renames back, the copies of a drop in the
// server's pending drops database that come from the request's schemas, under
// the cleanup lock every cleaner on the server takes. Only a failed first ping
// is classified as the target refusing the session, so a router retries on
// fresh credentials only before anything could have been renamed.
func (e *Engine) RestorePendingDrop(ctx context.Context, req *engine.RestorePendingDropRequest) (*engine.RestorePendingDropResult, error) {
	if req == nil {
		return nil, fmt.Errorf("restore pending drop request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to restore pending drop %s", req.DropID)
	}
	if len(req.Schemas) == 0 {
		// An empty list would let the restore write into any schema, so a
		// request that names none restores nothing.
		return nil, fmt.Errorf("restore pending drop %s for database %s: no schema to restore into", req.DropID, req.Database)
	}
	// The restore qualifies every table it touches, so it connects without a
	// default schema: a source schema dropped since the drop was listed is
	// then reported as a refusal by the restore's own checks, not as a failed
	// connect.
	cfg, err := mysql.ParseDSN(req.Credentials.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse the DSN of database %s to restore pending drop %s: %w", req.Database, req.DropID, err)
	}
	cfg.DBName = ""
	db, err := mysqlconn.Open(cfg.FormatDSN())
	if err != nil {
		return nil, fmt.Errorf("open database %s to restore pending drop %s: %w", req.Database, req.DropID, err)
	}
	defer utils.CloseAndLog(db)
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("connect to database %s to restore pending drop %s: %w", req.Database, req.DropID, targetauth.Wrap(err))
	}
	serverIdentity, err := pendingdrops.ServerIdentity(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("identify the server of database %s to restore pending drop %s: %w", req.Database, req.DropID, err)
	}
	result, err := pendingdrops.Restore(ctx, db, e.logger, pendingdrops.RestoreRequest{
		Database:    req.Database,
		Environment: req.Environment,
		DropID:      req.DropID,
		Schemas:     req.Schemas,
		CheckOnly:   req.CheckOnly,
		Tables:      req.Tables,
	})
	out := &engine.RestorePendingDropResult{ServerIdentity: serverIdentity}
	if result != nil {
		out.Copies = pendingDrops(result.Copies)
		out.Incomplete = result.Incomplete
		out.Failed = pendingDrop(result.Failed)
		out.LogRecordsKept = result.LogRecordsKept
		out.AlreadyRestored = pendingDrops(result.AlreadyRestored)
	}
	if err != nil {
		return out, restoreRefusal(err)
	}
	return out, nil
}

// restoreRefusals maps each refusal pendingdrops.Restore returns to the engine
// refusal that says the same thing.
var restoreRefusals = []struct {
	cause, refusal error
}{
	{pendingdrops.ErrCopyNotFound, engine.ErrPendingDropNotFound},
	{pendingdrops.ErrCopyChanged, engine.ErrPendingDropCopiesChanged},
	{pendingdrops.ErrDuplicateCopies, engine.ErrPendingDropDuplicateCopies},
	{pendingdrops.ErrSourceSchemaMissing, engine.ErrPendingDropSourceSchemaMissing},
	{pendingdrops.ErrSourceTableExists, engine.ErrPendingDropSourceTableExists},
	{pendingdrops.ErrCleanupRunning, engine.ErrPendingDropCleanupRunning},
}

// restoreRefusal returns a refusal as the engine refusal that says the same
// thing, keeping the restore's own error as its cause, and any other error as
// it is.
func restoreRefusal(err error) error {
	var refused *pendingdrops.RefusedError
	if !errors.As(err, &refused) {
		return err
	}
	for _, r := range restoreRefusals {
		if errors.Is(refused.Reason, r.cause) {
			return &engine.PendingDropRefusedError{Reason: r.refusal, Copy: pendingDrop(refused.Copy), Cause: err}
		}
	}
	return err
}

func pendingDrops(copies []pendingdrops.Copy) []engine.PendingDrop {
	out := make([]engine.PendingDrop, 0, len(copies))
	for _, copied := range copies {
		out = append(out, pendingDrop(copied))
	}
	return out
}

func pendingDrop(copied pendingdrops.Copy) engine.PendingDrop {
	return engine.PendingDrop{
		Table:           copied.Table,
		DropID:          copied.DropID,
		QuarantinedAt:   copied.QuarantinedAt,
		SourceSchema:    copied.SourceSchema,
		SourceTable:     copied.SourceTable,
		ApplyIdentifier: copied.ApplyIdentifier,
		Rows:            copied.Rows,
		Bytes:           copied.Bytes,
	}
}
