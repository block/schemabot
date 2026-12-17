// server_quarantine.go implements engine.PendingDropQuarantine once for every
// dialect: the list, restore, drop, settle and prune of the copies in the
// quarantine of the server behind a target. An engine supplies only how it
// reaches that server; the dialect picks the statements.
package pendingdrops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/block/schemabot/pkg/engine"
)

// Server is how an engine reaches the server behind a target for a quarantine
// operation.
type Server interface {
	// Open connects to the server behind credentials for operation. target
	// and operation name the connection in errors, as in "connect to
	// database shop to drop pending drop refunds". It returns a release that
	// closes what it opened.
	// The operation qualifies every table it touches, so Open connects without
	// a default schema where the engine has one: a source schema dropped since
	// the move does not fail the connect. Only a refused first session is
	// classified as the target refusing it (targetauth.Wrap), so a router
	// retries on fresh credentials only before anything was read or written.
	Open(ctx context.Context, credentials *engine.Credentials, target, operation string) (*sql.DB, func(), error)
	// ServedSchemas returns the schemas a target serves when the caller names
	// none, in name order. A restore writes only into these.
	ServedSchemas(ctx context.Context, db *sql.DB, credentials *engine.Credentials) ([]string, error)
}

// ServerQuarantine is the quarantine of the server behind a target, as the
// engine interface reaches it. Every dialect shares its decisions: which
// requests it refuses before connecting, how it names copies and refusals,
// and what it reports.
type ServerQuarantine struct {
	server  Server
	dialect quarantineDialect
	logger  *slog.Logger
}

var _ engine.PendingDropQuarantine = (*ServerQuarantine)(nil)

// quarantineDialect is what one dialect supplies to a ServerQuarantine: the
// statements that read and change its quarantine, and how a quarantine
// namespace names a copy there.
type quarantineDialect struct {
	list           func(ctx context.Context, db *sql.DB) ([]Copy, error)
	restore        func(ctx context.Context, db *sql.DB, logger *slog.Logger, req RestoreRequest) (*RestoreResult, error)
	drop           func(ctx context.Context, db *sql.DB, logger *slog.Logger, req DropRequest) (*DropResult, error)
	settle         func(ctx context.Context, db *sql.DB, logger *slog.Logger, req SettleRequest) (*SettleResult, error)
	prune          func(ctx context.Context, db *sql.DB, logger *slog.Logger, req PruneRequest) (*PruneResult, error)
	serverIdentity func(ctx context.Context, db *sql.DB) (string, error)
	// namespace returns the quarantine namespace a copy sits in.
	namespace func(copied Copy) string
	// quarantineSchema returns the schema a request's quarantine namespace
	// names to this dialect's statements, or refuses a namespace that cannot
	// hold one of its copies.
	quarantineSchema func(namespace string) (string, error)
}

// NewMySQLServerQuarantine returns the quarantine of the MySQL server that
// server reaches: every copy is a table in the server's pending drops
// database.
func NewMySQLServerQuarantine(server Server, logger *slog.Logger) *ServerQuarantine {
	return &ServerQuarantine{server: server, logger: logger, dialect: quarantineDialect{
		list:           List,
		restore:        Restore,
		drop:           Drop,
		settle:         Settle,
		prune:          Prune,
		serverIdentity: ServerIdentity,
		namespace:      func(Copy) string { return Database },
		quarantineSchema: func(namespace string) (string, error) {
			// A caller that predates the namespace names none, and the copy
			// is then named by its table alone.
			if namespace == "" || namespace == Database {
				return "", nil
			}
			return "", fmt.Errorf("quarantine namespace %s holds no MySQL copy: every MySQL copy lives in %s", namespace, Database)
		},
	}}
}

// NewPostgresServerQuarantine returns the quarantine of the PostgreSQL
// database that server reaches: every copy is the one table in a quarantine
// schema of its own, which is its quarantine namespace. A PostgreSQL target
// reports no server identity, so a request that expects one is refused with
// ErrPendingDropServerChanged.
func NewPostgresServerQuarantine(server Server, logger *slog.Logger) *ServerQuarantine {
	return &ServerQuarantine{server: server, logger: logger, dialect: quarantineDialect{
		list:           ListPostgres,
		restore:        RestorePostgres,
		drop:           DropPostgres,
		settle:         SettlePostgres,
		prune:          PrunePostgres,
		serverIdentity: func(context.Context, *sql.DB) (string, error) { return "", nil },
		namespace:      func(copied Copy) string { return copied.Schema },
		quarantineSchema: func(namespace string) (string, error) {
			// A PostgreSQL copy keeps its source table's name, so only its
			// quarantine schema tells two copies apart.
			if namespace == "" {
				return "", errors.New("a quarantine namespace is required: a PostgreSQL copy is named by its quarantine schema")
			}
			return namespace, nil
		},
	}}
}

// ListPendingDrops lists every copy in the quarantine of the server creds
// reach.
func (q *ServerQuarantine) ListPendingDrops(ctx context.Context, creds *engine.Credentials) ([]engine.PendingDrop, error) {
	if creds == nil || creds.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to list pending drops")
	}
	db, release, err := q.server.Open(ctx, creds, "the target", "list pending drops")
	if err != nil {
		return nil, err
	}
	defer release()
	copies, err := q.dialect.list(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("list pending drops: %w", err)
	}
	return q.pendingDrops(copies), nil
}

// RestorePendingDrop checks, or renames back, the copies of a drop in the
// server's quarantine that come from the request's schemas, under the cleanup
// lock every move, drop and settle on it takes.
func (q *ServerQuarantine) RestorePendingDrop(ctx context.Context, req *engine.RestorePendingDropRequest) (*engine.RestorePendingDropResult, error) {
	if req == nil {
		return nil, fmt.Errorf("restore pending drop request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to restore pending drop %s", req.DropID)
	}
	var quarantineSchemas []string
	if !req.CheckOnly {
		// A check ignores the request's namespaces, so only a rename refuses
		// one that cannot hold a copy.
		var err error
		quarantineSchemas, err = q.quarantineSchemas(req.Tables, req.QuarantineNamespaces)
		if err != nil {
			return nil, fmt.Errorf("restore pending drop %s for database %s: %w", req.DropID, req.Database, err)
		}
	}
	operation := "restore pending drop " + req.DropID
	db, release, err := q.server.Open(ctx, req.Credentials, "database "+req.Database, operation)
	if err != nil {
		return nil, err
	}
	defer release()
	serverIdentity, err := q.dialect.serverIdentity(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("identify the server of database %s to %s: %w", req.Database, operation, err)
	}
	schemas := req.Namespaces
	if len(schemas) == 0 {
		schemas, err = q.server.ServedSchemas(ctx, db, req.Credentials)
		if err != nil {
			return nil, fmt.Errorf("list the schemas database %s serves to %s: %w", req.Database, operation, err)
		}
	}
	if len(schemas) == 0 {
		// An empty list would let the restore write into any schema, so a
		// target that serves none restores nothing.
		return nil, fmt.Errorf("restore pending drop %s for database %s: the target serves no schema to restore into", req.DropID, req.Database)
	}
	result, err := q.dialect.restore(ctx, db, q.logger, RestoreRequest{
		Database:          req.Database,
		Environment:       req.Environment,
		DropID:            req.DropID,
		Schemas:           schemas,
		CheckOnly:         req.CheckOnly,
		Tables:            req.Tables,
		QuarantineSchemas: quarantineSchemas,
	})
	out := &engine.RestorePendingDropResult{ServerIdentity: serverIdentity}
	if result != nil {
		out.Copies = q.pendingDrops(result.Copies)
		out.Incomplete = result.Incomplete
		out.Failed = q.pendingDrop(result.Failed)
		out.LogRecordsKept = result.LogRecordsKept
		out.AlreadyRestored = q.pendingDrops(result.AlreadyRestored)
	}
	if err != nil {
		return out, q.refusal(err, restoreRefusals)
	}
	return out, nil
}

// DropPendingDrop drops one expired copy from the server's quarantine, under
// the cleanup lock every move, restore and settle on it takes.
func (q *ServerQuarantine) DropPendingDrop(ctx context.Context, req *engine.DropPendingDropRequest) (*engine.DropPendingDropResult, error) {
	if req == nil {
		return nil, fmt.Errorf("drop pending drop request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to drop pending drop %s", req.Table)
	}
	quarantineSchema, err := q.dialect.quarantineSchema(req.QuarantineNamespace)
	if err != nil {
		return nil, fmt.Errorf("drop pending drop %s for database %s: %w", req.Table, req.Database, err)
	}
	operation := "drop pending drop " + req.Table
	db, release, err := q.server.Open(ctx, req.Credentials, "database "+req.Database, operation)
	if err != nil {
		return nil, err
	}
	defer release()
	serverIdentity, err := q.dialect.serverIdentity(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("identify the server of database %s to %s: %w", req.Database, operation, err)
	}
	result, err := q.dialect.drop(ctx, db, q.logger, DropRequest{
		Database:         req.Database,
		Environment:      req.Environment,
		SourceSchema:     req.SourceNamespace,
		Table:            req.Table,
		QuarantineSchema: quarantineSchema,
		DropID:           req.DropID,
		Retention:        req.Retention,
		Cleanup:          cleanupMode(req.Cleanup),

		ExpectedServerIdentity: req.ExpectedServerIdentity,
	})
	out := &engine.DropPendingDropResult{ServerIdentity: serverIdentity}
	if result != nil {
		out.Copy = q.pendingDrop(result.Copy)
		out.AlreadyDropped = result.AlreadyDropped
		out.LogRecordKept = result.LogRecordKept
	}
	if err != nil {
		return out, q.refusal(err, dropRefusals)
	}
	return out, nil
}

// SettlePendingDrop reads what became of one table's move, under the cleanup
// lock every move, restore and drop on the server takes.
func (q *ServerQuarantine) SettlePendingDrop(ctx context.Context, req *engine.SettlePendingDropRequest) (*engine.SettlePendingDropResult, error) {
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
	operation := fmt.Sprintf("settle the move of %s.%s", req.SourceNamespace, req.SourceTable)
	db, release, err := q.server.Open(ctx, req.Credentials, "database "+req.Database, operation)
	if err != nil {
		return nil, err
	}
	defer release()
	serverIdentity, err := q.dialect.serverIdentity(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("identify the server of database %s to %s: %w", req.Database, operation, err)
	}
	result, err := q.dialect.settle(ctx, db, q.logger, SettleRequest{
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
		return out, q.refusal(err, dropRefusals)
	}
	outcome, err := settleOutcome(result.Outcome)
	if err != nil {
		return out, fmt.Errorf("settle the move of %s.%s: %w", req.SourceNamespace, req.SourceTable, err)
	}
	out.Outcome = outcome
	out.Fenced = result.Fenced
	if outcome == engine.PendingDropSettleMoved {
		out.Copy = q.pendingDrop(result.Copy)
	}
	return out, nil
}

// PrunePendingDropRecords deletes the server's quarantine log records of
// copies the caller has finished with, under the cleanup lock every move,
// restore, drop and settle on it takes.
func (q *ServerQuarantine) PrunePendingDropRecords(ctx context.Context, req *engine.PrunePendingDropRecordsRequest) (*engine.PrunePendingDropRecordsResult, error) {
	if req == nil {
		return nil, fmt.Errorf("prune pending drop records request is required")
	}
	if req.Credentials == nil || req.Credentials.DSN == "" {
		return nil, fmt.Errorf("DSN credentials required to prune %d pending drop records", len(req.Records))
	}
	records := make([]PruneRecord, 0, len(req.Records))
	for i, r := range req.Records {
		quarantineSchema, err := q.dialect.quarantineSchema(r.QuarantineNamespace)
		if err != nil {
			return nil, fmt.Errorf("prune pending drop records for database %s: record %d, %s: %w", req.Database, i, r.Table, err)
		}
		records = append(records, PruneRecord{Table: r.Table, Schema: quarantineSchema, DropID: r.DropID})
	}
	operation := fmt.Sprintf("prune %d pending drop records", len(req.Records))
	db, release, err := q.server.Open(ctx, req.Credentials, "database "+req.Database, operation)
	if err != nil {
		return nil, err
	}
	defer release()
	serverIdentity, err := q.dialect.serverIdentity(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("identify the server of database %s to %s: %w", req.Database, operation, err)
	}
	result, err := q.dialect.prune(ctx, db, q.logger, PruneRequest{
		Database:    req.Database,
		Environment: req.Environment,
		Records:     records,
		Cleanup:     cleanupMode(req.Cleanup),
	})
	out := &engine.PrunePendingDropRecordsResult{ServerIdentity: serverIdentity}
	if result != nil {
		pruned, convertErr := q.prunedRecords(result.Records)
		if convertErr != nil {
			return out, fmt.Errorf("prune pending drop records: %w", convertErr)
		}
		out.Records = pruned
	}
	if err != nil {
		return out, q.refusal(err, dropRefusals)
	}
	return out, nil
}

// quarantineSchemas returns the schemas a restore's quarantine namespaces
// name to the dialect's statements, one for each table, or none when no
// namespace names one. A caller that predates the namespace names none, and
// each table then has an empty one, which a dialect whose copies need a
// namespace refuses.
func (q *ServerQuarantine) quarantineSchemas(tables, namespaces []string) ([]string, error) {
	schemas := make([]string, 0, len(tables))
	named := false
	for i := range tables {
		var namespace string
		if i < len(namespaces) {
			namespace = namespaces[i]
		}
		quarantineSchema, err := q.dialect.quarantineSchema(namespace)
		if err != nil {
			return nil, err
		}
		named = named || quarantineSchema != ""
		schemas = append(schemas, quarantineSchema)
	}
	if !named {
		return nil, nil
	}
	return schemas, nil
}

// prunedRecords returns each record a prune reports as the engine reports
// it, with a kept record's reason as the engine refusal that says the same
// thing.
func (q *ServerQuarantine) prunedRecords(records []PrunedRecord) ([]engine.PrunedPendingDropRecord, error) {
	out := make([]engine.PrunedPendingDropRecord, 0, len(records))
	for _, r := range records {
		pruned := engine.PrunedPendingDropRecord{Record: engine.PendingDropRecord{
			QuarantineNamespace: q.dialect.namespace(Copy{Schema: r.Record.Schema, Table: r.Record.Table}),
			Table:               r.Record.Table,
			DropID:              r.Record.DropID,
		}}
		switch r.Outcome {
		case PruneDeleted:
			pruned.Outcome = engine.PendingDropPruneDeleted
		case PruneAlreadyGone:
			pruned.Outcome = engine.PendingDropPruneAlreadyGone
		case PruneKept:
			pruned.Outcome = engine.PendingDropPruneKept
			pruned.Reason = q.refusal(&RefusedError{Reason: r.Reason}, dropRefusals)
		default:
			return nil, fmt.Errorf("record %s: unknown prune outcome %s", r.Record.Table, r.Outcome)
		}
		out = append(out, pruned)
	}
	return out, nil
}

// refusal returns a refusal as the engine refusal refusals map it to,
// keeping the statement's own error as its cause, and any other error as it
// is.
func (q *ServerQuarantine) refusal(err error, refusals []mappedRefusal) error {
	var refused *RefusedError
	if !errors.As(err, &refused) {
		return err
	}
	for _, r := range refusals {
		if errors.Is(refused.Reason, r.cause) {
			return &engine.PendingDropRefusedError{Reason: r.refusal, Copy: q.pendingDrop(refused.Copy), Cause: err}
		}
	}
	return err
}

func (q *ServerQuarantine) pendingDrops(copies []Copy) []engine.PendingDrop {
	out := make([]engine.PendingDrop, 0, len(copies))
	for _, copied := range copies {
		out = append(out, q.pendingDrop(copied))
	}
	return out
}

func (q *ServerQuarantine) pendingDrop(copied Copy) engine.PendingDrop {
	return engine.PendingDrop{
		QuarantineNamespace: q.dialect.namespace(copied),
		Table:               copied.Table,
		DropID:              copied.DropID,
		QuarantinedAt:       copied.QuarantinedAt,
		SourceNamespace:     copied.SourceSchema,
		SourceTable:         copied.SourceTable,
		ApplyIdentifier:     copied.ApplyIdentifier,
		Rows:                copied.Rows,
		Bytes:               copied.Bytes,
		Recorded:            copied.Recorded,
		NamespaceObjects:    copied.NamespaceObjects,
		Dependents:          copied.Dependents,
		BlockersReported:    copied.BlockersRead,
	}
}

// mappedRefusal pairs a refusal the statements return with the engine
// refusal that says the same thing.
type mappedRefusal struct {
	cause, refusal error
}

// dropRefusals maps each refusal a drop, settle or prune returns, and each
// reason a prune gives for a kept record, to the engine refusal that says the
// same thing.
var dropRefusals = []mappedRefusal{
	{ErrCopyNotFound, engine.ErrPendingDropNotFound},
	{ErrRecordChanged, engine.ErrPendingDropRecordChanged},
	{ErrCopyAgeUnknown, engine.ErrPendingDropAgeUnknown},
	{ErrCopyNotExpired, engine.ErrPendingDropNotExpired},
	{ErrCleanupOff, engine.ErrPendingDropCleanupOff},
	{ErrCleanupDryRun, engine.ErrPendingDropCleanupDryRun},
	{ErrCleanupRunning, engine.ErrPendingDropCleanupRunning},
	{ErrCopyStillPresent, engine.ErrPendingDropCopyPresent},
	{ErrServerChanged, engine.ErrPendingDropServerChanged},
	{ErrCopyRestored, engine.ErrPendingDropRestored},
	{ErrQuarantineSchemaHoldsOtherObjects, engine.ErrPendingDropNamespaceHoldsOtherObjects},
	{ErrCopyHasDependents, engine.ErrPendingDropHasDependents},
}

// restoreRefusals maps each refusal a restore returns to the engine refusal
// that says the same thing.
var restoreRefusals = []mappedRefusal{
	{ErrCopyNotFound, engine.ErrPendingDropNotFound},
	{ErrCopyChanged, engine.ErrPendingDropCopiesChanged},
	{ErrDuplicateCopies, engine.ErrPendingDropDuplicateCopies},
	{ErrSourceSchemaMissing, engine.ErrPendingDropSourceSchemaMissing},
	{ErrSourceTableExists, engine.ErrPendingDropSourceTableExists},
	{ErrCleanupRunning, engine.ErrPendingDropCleanupRunning},
	{ErrRecordChanged, engine.ErrPendingDropRecordChanged},
}

// settleMode returns the settle mode that says the same as mode.
func settleMode(mode engine.PendingDropSettleMode) (SettleMode, error) {
	switch mode {
	case engine.PendingDropSettleResume:
		return SettleResume, nil
	case engine.PendingDropSettleFinal:
		return SettleFinal, nil
	default:
		return 0, fmt.Errorf("unknown settle mode %d", int(mode))
	}
}

// settleOutcome returns the engine outcome that says the same as outcome.
func settleOutcome(outcome SettleOutcome) (engine.PendingDropSettleOutcome, error) {
	switch outcome {
	case SettleMoved:
		return engine.PendingDropSettleMoved, nil
	case SettleNeverMoved:
		return engine.PendingDropSettleNeverMoved, nil
	case SettleMissing:
		return engine.PendingDropSettleMissing, nil
	default:
		return 0, fmt.Errorf("unknown settle outcome %s", outcome)
	}
}

// cleanupMode returns the cleanup mode that says the same as cleanup. An
// unknown value is unreported, which drops nothing.
func cleanupMode(cleanup engine.PendingDropsCleanup) CleanupMode {
	switch cleanup {
	case engine.PendingDropsCleanupDrops:
		return CleanupDrops
	case engine.PendingDropsCleanupDryRun:
		return CleanupDryRun
	case engine.PendingDropsCleanupOff:
		return CleanupOff
	default:
		return CleanupUnreported
	}
}
