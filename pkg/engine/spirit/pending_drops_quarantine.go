// pending_drops_quarantine.go implements engine.PendingDropQuarantine: the
// list, restore, and drop of the tables Spirit moved into the server's pending
// drops database.
package spirit

import (
	"context"
	"errors"
	"fmt"

	"github.com/block/spirit/pkg/utils"
	"github.com/go-sql-driver/mysql"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/pendingdrops"
)

var _ engine.PendingDropQuarantine = (*Engine)(nil)

// ListPendingDrops lists the pending drops database of the server creds
// connect to.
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
		return nil, fmt.Errorf("connect to the target to list pending drops: %w", err)
	}
	copies, err := pendingdrops.List(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("list pending drops: %w", err)
	}
	drops := make([]engine.PendingDrop, 0, len(copies))
	for _, copied := range copies {
		drops = append(drops, pendingDrop(copied))
	}
	return drops, nil
}

// RestorePendingDrop renames a copy back to the table its quarantine log
// record names, under the cleanup lock the cleaner takes.
func (e *Engine) RestorePendingDrop(ctx context.Context, req *engine.RestorePendingDropRequest) (*engine.RestorePendingDropResult, error) {
	if req == nil {
		return nil, fmt.Errorf("restore pending drop request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to restore pending drop %s", req.Table)
	}
	// The restore qualifies every table it touches, so it connects without a
	// default schema: a source schema dropped since the copy was listed is then
	// reported as a refusal by the restore's own checks, not as a failed connect.
	cfg, err := mysql.ParseDSN(req.Credentials.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse the DSN of database %s to restore pending drop %s: %w", req.Database, req.Table, err)
	}
	cfg.DBName = ""
	db, err := mysqlconn.Open(cfg.FormatDSN())
	if err != nil {
		return nil, fmt.Errorf("open database %s to restore pending drop %s: %w", req.Database, req.Table, err)
	}
	defer utils.CloseAndLog(db)
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("connect to database %s to restore pending drop %s: %w", req.Database, req.Table, err)
	}
	result, err := pendingdrops.Restore(ctx, db, e.logger, pendingdrops.RestoreRequest{
		Database:        req.Database,
		Environment:     req.Environment,
		Table:           req.Table,
		SourceSchema:    req.SourceSchema,
		SourceTable:     req.SourceTable,
		ApplyIdentifier: req.ApplyIdentifier,
		DropID:          req.DropID,
	})
	if err != nil {
		return nil, quarantineRefusal(err)
	}
	return &engine.RestorePendingDropResult{Restored: pendingDrop(result.Copy), RecordKept: result.LogRecordKept}, nil
}

// DropPendingDrop drops an expired copy and its quarantine log record, under
// the cleanup lock a restore takes.
func (e *Engine) DropPendingDrop(ctx context.Context, req *engine.DropPendingDropRequest) (*engine.DropPendingDropResult, error) {
	if req == nil {
		return nil, fmt.Errorf("drop pending drop request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to drop pending drop %s", req.Table)
	}
	db, err := mysqlconn.Open(req.Credentials.DSN)
	if err != nil {
		return nil, fmt.Errorf("open database %s to drop pending drop %s: %w", req.Database, req.Table, err)
	}
	defer utils.CloseAndLog(db)
	if err := db.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("connect to database %s to drop pending drop %s: %w", req.Database, req.Table, err)
	}
	result, err := pendingdrops.Drop(ctx, db, e.logger, pendingdrops.DropRequest{
		Database:    req.Database,
		Environment: req.Environment,
		Table:       req.Table,
		DropID:      req.DropID,
		Retention:   req.Retention,
	})
	if err != nil {
		return nil, quarantineRefusal(err)
	}
	return &engine.DropPendingDropResult{Dropped: pendingDrop(result.Copy), RecordKept: result.LogRecordKept}, nil
}

// quarantineRefusals maps each refusal pendingdrops.Restore and
// pendingdrops.Drop return to the engine refusal that says the same thing.
var quarantineRefusals = []struct {
	cause, refusal error
}{
	{pendingdrops.ErrCopyNotFound, engine.ErrPendingDropNotFound},
	{pendingdrops.ErrCopyNotRecorded, engine.ErrPendingDropNotRecorded},
	{pendingdrops.ErrRecordChanged, engine.ErrPendingDropRecordChanged},
	{pendingdrops.ErrSourceSchemaMissing, engine.ErrPendingDropSourceSchemaMissing},
	{pendingdrops.ErrSourceTableExists, engine.ErrPendingDropSourceTableExists},
	{pendingdrops.ErrCancelledCopy, engine.ErrPendingDropCancelledCopy},
	{pendingdrops.ErrCleanupRunning, engine.ErrPendingDropCleanupRunning},
	{pendingdrops.ErrCopyAgeUnknown, engine.ErrPendingDropAgeUnknown},
	{pendingdrops.ErrCopyNotExpired, engine.ErrPendingDropNotExpired},
}

// quarantineRefusal wraps a refusal in its engine refusal, keeping the cause,
// and returns any other error as it is.
func quarantineRefusal(err error) error {
	for _, r := range quarantineRefusals {
		if errors.Is(err, r.cause) {
			return fmt.Errorf("%w: %w", r.refusal, err)
		}
	}
	return err
}

func pendingDrop(copied pendingdrops.Copy) engine.PendingDrop {
	return engine.PendingDrop{
		Table:           copied.Table,
		DropID:          copied.DropID,
		Reason:          copied.Reason,
		QuarantinedAt:   copied.QuarantinedAt,
		SourceSchema:    copied.SourceSchema,
		SourceTable:     copied.SourceTable,
		ApplyIdentifier: copied.ApplyIdentifier,
		Rows:            copied.Rows,
		Bytes:           copied.Bytes,
	}
}
