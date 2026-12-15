// pending_drops_quarantine.go implements engine.PendingDropQuarantine: the
// list, restore and drop of the tables Spirit moved into the server's pending
// drops database.
package spirit

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/block/mysql"
	"github.com/block/spirit/pkg/utils"

	"github.com/block/schemabot/pkg/engine"
	"github.com/block/schemabot/pkg/mysqlconn"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/schema"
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
// the server lock every move, drop and settle on it takes. Only a failed first
// ping is classified as the target refusing the session, so a router retries
// on fresh credentials only before anything could have been renamed.
func (e *Engine) RestorePendingDrop(ctx context.Context, req *engine.RestorePendingDropRequest) (*engine.RestorePendingDropResult, error) {
	if req == nil {
		return nil, fmt.Errorf("restore pending drop request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to restore pending drop %s", req.DropID)
	}
	if !req.CheckOnly {
		// A check ignores the request's namespaces, so only a rename refuses
		// one that holds no MySQL copy.
		for _, namespace := range req.QuarantineNamespaces {
			if err := checkMySQLQuarantineNamespace(namespace); err != nil {
				return nil, fmt.Errorf("restore pending drop %s for database %s: %w", req.DropID, req.Database, err)
			}
		}
	}
	// The restore qualifies every table it touches, so it connects without a
	// default schema: a source schema dropped since the drop was listed is
	// then reported as a refusal by the restore's own checks, not as a failed
	// connect.
	cfg, err := mysql.ParseDSN(req.Credentials.DSN)
	if err != nil {
		return nil, fmt.Errorf("parse the DSN of database %s to restore pending drop %s: %w", req.Database, req.DropID, err)
	}
	boundSchema := cfg.DBName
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
	schemas := req.Namespaces
	if len(schemas) == 0 {
		schemas, err = servedSchemas(ctx, db, boundSchema)
		if err != nil {
			return nil, fmt.Errorf("list the schemas database %s serves to restore pending drop %s: %w", req.Database, req.DropID, err)
		}
	}
	if len(schemas) == 0 {
		// An empty list would let the restore write into any schema, so a
		// target that serves none restores nothing.
		return nil, fmt.Errorf("restore pending drop %s for database %s: the target serves no schema to restore into", req.DropID, req.Database)
	}
	result, err := pendingdrops.Restore(ctx, db, e.logger, pendingdrops.RestoreRequest{
		Database:    req.Database,
		Environment: req.Environment,
		DropID:      req.DropID,
		Schemas:     schemas,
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

// DropPendingDrop drops one expired copy from the server's pending drops
// database, under the server lock every move, restore and settle on it
// takes. Only a failed first ping is classified as the target refusing the
// session, so a router retries on fresh credentials only before anything
// could have been dropped.
func (e *Engine) DropPendingDrop(ctx context.Context, req *engine.DropPendingDropRequest) (*engine.DropPendingDropResult, error) {
	if req == nil {
		return nil, fmt.Errorf("drop pending drop request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to drop pending drop %s", req.Table)
	}
	if err := checkMySQLQuarantineNamespace(req.QuarantineNamespace); err != nil {
		return nil, fmt.Errorf("drop pending drop %s for database %s: %w", req.Table, req.Database, err)
	}
	db, serverIdentity, err := openQuarantineServer(ctx, req.Credentials, req.Database, "drop pending drop "+req.Table)
	if err != nil {
		return nil, err
	}
	defer utils.CloseAndLog(db)
	result, err := pendingdrops.Drop(ctx, db, e.logger, pendingdrops.DropRequest{
		Database:     req.Database,
		Environment:  req.Environment,
		SourceSchema: req.SourceNamespace,
		Table:        req.Table,
		DropID:       req.DropID,
		Retention:    req.Retention,
		Cleanup:      cleanupMode(req.Cleanup),

		ExpectedServerIdentity: req.ExpectedServerIdentity,
	})
	out := &engine.DropPendingDropResult{ServerIdentity: serverIdentity}
	if result != nil {
		out.Copy = pendingDrop(result.Copy)
		out.AlreadyDropped = result.AlreadyDropped
		out.LogRecordKept = result.LogRecordKept
	}
	if err != nil {
		return out, dropRefusal(err)
	}
	return out, nil
}

// SettlePendingDrop reads what became of one table's move, under the server
// lock every move, restore and drop on it takes. Only a failed
// first ping is classified as the target refusing the session, so a router
// retries on fresh credentials only before anything could have been written.
func (e *Engine) SettlePendingDrop(ctx context.Context, req *engine.SettlePendingDropRequest) (*engine.SettlePendingDropResult, error) {
	if req == nil {
		return nil, fmt.Errorf("settle pending drop request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to settle the move of %s.%s", req.SourceNamespace, req.SourceTable)
	}
	mode, err := settleMode(req.Mode)
	if err != nil {
		return nil, fmt.Errorf("settle the move of %s.%s: %w", req.SourceNamespace, req.SourceTable, err)
	}
	db, serverIdentity, err := openQuarantineServer(ctx, req.Credentials, req.Database,
		fmt.Sprintf("settle the move of %s.%s", req.SourceNamespace, req.SourceTable))
	if err != nil {
		return nil, err
	}
	defer utils.CloseAndLog(db)
	result, err := pendingdrops.Settle(ctx, db, e.logger, pendingdrops.SettleRequest{
		Database:               req.Database,
		Environment:            req.Environment,
		SourceSchema:           req.SourceNamespace,
		SourceTable:            req.SourceTable,
		DropID:                 req.DropID,
		Mode:                   mode,
		Record:                 req.Record,
		ExpectedServerIdentity: req.ExpectedServerIdentity,
	})
	out := &engine.SettlePendingDropResult{ServerIdentity: serverIdentity}
	if err != nil {
		return out, dropRefusal(err)
	}
	outcome, err := settleOutcome(result.Outcome)
	if err != nil {
		return out, fmt.Errorf("settle the move of %s.%s: %w", req.SourceNamespace, req.SourceTable, err)
	}
	out.Outcome = outcome
	out.Fenced = result.Fenced
	if outcome == engine.PendingDropSettleMoved {
		out.Copy = pendingDrop(result.Copy)
	}
	return out, nil
}

// PrunePendingDropRecords deletes the server's quarantine log records of
// copies the caller has finished with, under the server lock every move,
// restore, drop and settle on it takes. Only a failed first
// ping is classified as the target refusing the session, so a router retries
// on fresh credentials only before anything could have been deleted.
func (e *Engine) PrunePendingDropRecords(ctx context.Context, req *engine.PrunePendingDropRecordsRequest) (*engine.PrunePendingDropRecordsResult, error) {
	if req == nil {
		return nil, fmt.Errorf("prune pending drop records request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to prune %d pending drop records", len(req.Records))
	}
	for i, r := range req.Records {
		if err := checkMySQLQuarantineNamespace(r.QuarantineNamespace); err != nil {
			return nil, fmt.Errorf("prune pending drop records for database %s: record %d, %s: %w", req.Database, i, r.Table, err)
		}
	}
	db, serverIdentity, err := openQuarantineServer(ctx, req.Credentials, req.Database,
		fmt.Sprintf("prune %d pending drop records", len(req.Records)))
	if err != nil {
		return nil, err
	}
	defer utils.CloseAndLog(db)
	records := make([]pendingdrops.PruneRecord, 0, len(req.Records))
	for _, r := range req.Records {
		records = append(records, pendingdrops.PruneRecord{Table: r.Table, DropID: r.DropID})
	}
	result, err := pendingdrops.Prune(ctx, db, e.logger, pendingdrops.PruneRequest{
		Database:    req.Database,
		Environment: req.Environment,
		Records:     records,
		Cleanup:     cleanupMode(req.Cleanup),
	})
	out := &engine.PrunePendingDropRecordsResult{ServerIdentity: serverIdentity}
	if result != nil {
		pruned, convertErr := prunedRecords(result.Records)
		if convertErr != nil {
			return out, fmt.Errorf("prune pending drop records: %w", convertErr)
		}
		out.Records = pruned
	}
	if err != nil {
		return out, dropRefusal(err)
	}
	return out, nil
}

// prunedRecords returns each record a prune reports as the engine reports
// it, with a kept record's reason as the engine refusal that says the same
// thing.
func prunedRecords(records []pendingdrops.PrunedRecord) ([]engine.PrunedPendingDropRecord, error) {
	out := make([]engine.PrunedPendingDropRecord, 0, len(records))
	for _, r := range records {
		pruned := engine.PrunedPendingDropRecord{Record: engine.PendingDropRecord{
			QuarantineNamespace: pendingdrops.Database,
			Table:               r.Record.Table,
			DropID:              r.Record.DropID,
		}}
		switch r.Outcome {
		case pendingdrops.PruneDeleted:
			pruned.Outcome = engine.PendingDropPruneDeleted
		case pendingdrops.PruneAlreadyGone:
			pruned.Outcome = engine.PendingDropPruneAlreadyGone
		case pendingdrops.PruneKept:
			pruned.Outcome = engine.PendingDropPruneKept
			pruned.Reason = dropRefusal(&pendingdrops.RefusedError{Reason: r.Reason})
		default:
			return nil, fmt.Errorf("record %s: unknown prune outcome %s", r.Record.Table, r.Outcome)
		}
		out = append(out, pruned)
	}
	return out, nil
}

// openQuarantineServer opens and pings the server behind credentials for a
// quarantine operation, and reads its identity. The operation qualifies every
// table it touches, so it connects without a default schema: a source schema
// dropped since the move does not fail the connect. Only a failed ping is
// classified as the target refusing the session.
func openQuarantineServer(ctx context.Context, credentials *engine.Credentials, database, operation string) (*sql.DB, string, error) {
	cfg, err := mysql.ParseDSN(credentials.DSN)
	if err != nil {
		return nil, "", fmt.Errorf("parse the DSN of database %s to %s: %w", database, operation, err)
	}
	cfg.DBName = ""
	db, err := mysqlconn.Open(cfg.FormatDSN())
	if err != nil {
		return nil, "", fmt.Errorf("open database %s to %s: %w", database, operation, err)
	}
	if err := db.PingContext(ctx); err != nil {
		utils.CloseAndLog(db)
		return nil, "", fmt.Errorf("connect to database %s to %s: %w", database, operation, targetauth.Wrap(err))
	}
	serverIdentity, err := pendingdrops.ServerIdentity(ctx, db)
	if err != nil {
		utils.CloseAndLog(db)
		return nil, "", fmt.Errorf("identify the server of database %s to %s: %w", database, operation, err)
	}
	return db, serverIdentity, nil
}

// settleMode returns the pendingdrops settle mode that says the same as mode.
func settleMode(mode engine.PendingDropSettleMode) (pendingdrops.SettleMode, error) {
	switch mode {
	case engine.PendingDropSettleResume:
		return pendingdrops.SettleResume, nil
	case engine.PendingDropSettleFinal:
		return pendingdrops.SettleFinal, nil
	default:
		return 0, fmt.Errorf("unknown settle mode %d", int(mode))
	}
}

// settleOutcome returns the engine outcome that says the same as outcome.
func settleOutcome(outcome pendingdrops.SettleOutcome) (engine.PendingDropSettleOutcome, error) {
	switch outcome {
	case pendingdrops.SettleMoved:
		return engine.PendingDropSettleMoved, nil
	case pendingdrops.SettleNeverMoved:
		return engine.PendingDropSettleNeverMoved, nil
	case pendingdrops.SettleMissing:
		return engine.PendingDropSettleMissing, nil
	default:
		return 0, fmt.Errorf("unknown settle outcome %s", outcome)
	}
}

// cleanupMode returns the pendingdrops cleanup mode that says the same as
// cleanup. An unknown value is unreported, which drops nothing.
func cleanupMode(cleanup engine.PendingDropsCleanup) pendingdrops.CleanupMode {
	switch cleanup {
	case engine.PendingDropsCleanupDrops:
		return pendingdrops.CleanupDrops
	case engine.PendingDropsCleanupDryRun:
		return pendingdrops.CleanupDryRun
	case engine.PendingDropsCleanupOff:
		return pendingdrops.CleanupOff
	default:
		return pendingdrops.CleanupUnreported
	}
}

// dropRefusals maps each refusal pendingdrops.Drop and pendingdrops.Prune
// return, and each reason Prune gives for a kept record, to the engine
// refusal that says the same thing.
var dropRefusals = []struct {
	cause, refusal error
}{
	{pendingdrops.ErrCopyNotFound, engine.ErrPendingDropNotFound},
	{pendingdrops.ErrRecordChanged, engine.ErrPendingDropRecordChanged},
	{pendingdrops.ErrCopyAgeUnknown, engine.ErrPendingDropAgeUnknown},
	{pendingdrops.ErrCopyNotExpired, engine.ErrPendingDropNotExpired},
	{pendingdrops.ErrCleanupOff, engine.ErrPendingDropCleanupOff},
	{pendingdrops.ErrCleanupDryRun, engine.ErrPendingDropCleanupDryRun},
	{pendingdrops.ErrCleanupRunning, engine.ErrPendingDropCleanupRunning},
	{pendingdrops.ErrCopyStillPresent, engine.ErrPendingDropCopyPresent},
	{pendingdrops.ErrServerChanged, engine.ErrPendingDropServerChanged},
	{pendingdrops.ErrCopyRestored, engine.ErrPendingDropRestored},
}

// dropRefusal returns a refusal as the engine refusal that says the same
// thing, keeping the drop's own error as its cause, and any other error as it
// is.
func dropRefusal(err error) error {
	var refused *pendingdrops.RefusedError
	if !errors.As(err, &refused) {
		return err
	}
	for _, r := range dropRefusals {
		if errors.Is(refused.Reason, r.cause) {
			return &engine.PendingDropRefusedError{Reason: r.refusal, Copy: pendingDrop(refused.Copy), Cause: err}
		}
	}
	return err
}

// servedSchemas returns the schemas a target serves when the caller names
// none: the schema its DSN is bound to, or else every schema its session can
// see that a schema pull would read, in name order.
func servedSchemas(ctx context.Context, db *sql.DB, boundSchema string) ([]string, error) {
	if boundSchema != "" {
		return []string{boundSchema}, nil
	}
	rows, err := db.QueryContext(ctx, `SELECT schema_name FROM information_schema.schemata ORDER BY schema_name`)
	if err != nil {
		return nil, fmt.Errorf("list schemas: %w", err)
	}
	defer utils.CloseAndLog(rows)
	var schemas []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("scan schema name: %w", err)
		}
		if schema.IsReservedPullNamespaceForDialect(schema.DialectMySQL, name) {
			continue
		}
		schemas = append(schemas, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read schema names: %w", err)
	}
	return schemas, nil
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
	{pendingdrops.ErrRecordChanged, engine.ErrPendingDropRecordChanged},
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

// checkMySQLQuarantineNamespace refuses a quarantine namespace that cannot
// hold a MySQL copy. Every MySQL copy lives in the server's pending drops
// database, so a request names it or, from a caller that predates the field,
// no namespace at all; the copy is then named by its table alone.
func checkMySQLQuarantineNamespace(namespace string) error {
	if namespace == "" || namespace == pendingdrops.Database {
		return nil
	}
	return fmt.Errorf("quarantine namespace %s holds no MySQL copy: every MySQL copy lives in %s", namespace, pendingdrops.Database)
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
		QuarantineNamespace: pendingdrops.Database,
		Table:               copied.Table,
		DropID:              copied.DropID,
		QuarantinedAt:       copied.QuarantinedAt,
		SourceNamespace:     copied.SourceSchema,
		SourceTable:         copied.SourceTable,
		ApplyIdentifier:     copied.ApplyIdentifier,
		Rows:                copied.Rows,
		Bytes:               copied.Bytes,
		Recorded:            copied.Recorded,
	}
}
