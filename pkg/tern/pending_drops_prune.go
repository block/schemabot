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

// ErrPendingDropPruneUnimplemented marks a data plane that predates the
// PrunePendingDropRecords RPC. It deletes no record until it is upgraded, so
// the records stay in its quarantine log.
var ErrPendingDropPruneUnimplemented = errors.New("data plane predates pruning pending drop records")

// ErrInvalidPendingDropPruneRequest marks a prune that names no record, too
// many, or a record without its table or drop. It is rejected before it is
// routed, and a remote data plane's INVALID_ARGUMENT is wrapped in it, so a
// caller can tell a request to fix from a failure to retry.
var ErrInvalidPendingDropPruneRequest = errors.New("invalid prune pending drop records request")

// PendingDropRecordPruner deletes the quarantine log records of copies the
// caller has finished with, on the server a database's target runs on.
type PendingDropRecordPruner interface {
	PrunePendingDropRecords(ctx context.Context, req *ternv1.PrunePendingDropRecordsRequest) (*ternv1.PrunePendingDropRecordsResponse, error)
}

// PrunePendingDropRecordsWith prunes through client, and fails with
// ErrPendingDropsUnsupported when client cannot prune.
func PrunePendingDropRecordsWith(ctx context.Context, client Client, req *ternv1.PrunePendingDropRecordsRequest) (*ternv1.PrunePendingDropRecordsResponse, error) {
	// The records are checked before the request is routed, so a malformed
	// prune is rejected as such whatever the target.
	if err := validatePruneRecords(req.GetRecords()); err != nil {
		return nil, fmt.Errorf("prune pending drop records for database %s: %w", req.GetDatabase(), err)
	}
	pruner, ok := client.(PendingDropRecordPruner)
	if !ok {
		return nil, fmt.Errorf("tern client %T for database %s cannot prune pending drop records: %w", client, req.GetDatabase(), ErrPendingDropsUnsupported)
	}
	return pruner.PrunePendingDropRecords(ctx, req)
}

// validatePruneRecords rejects a prune that names no record, more than
// engine.MaxPrunePendingDropRecords, or a record without its table or drop.
func validatePruneRecords(records []*ternv1.PendingDropRecord) error {
	switch {
	case len(records) == 0:
		return fmt.Errorf("%w: at least one record is required", ErrInvalidPendingDropPruneRequest)
	case len(records) > engine.MaxPrunePendingDropRecords:
		return fmt.Errorf("%w: %d records named, at most %d are allowed", ErrInvalidPendingDropPruneRequest, len(records), engine.MaxPrunePendingDropRecords)
	}
	for i, record := range records {
		switch {
		case record.GetTable() == "":
			return fmt.Errorf("%w: record %d names no table", ErrInvalidPendingDropPruneRequest, i)
		case record.GetDropId() == "":
			return fmt.Errorf("%w: record %d, %s, names no drop", ErrInvalidPendingDropPruneRequest, i, record.GetTable())
		}
	}
	return nil
}

// pruneRefusals maps each engine refusal of a whole prune to the value the
// response reports it as.
var pruneRefusals = []struct {
	err     error
	refusal ternv1.PrunePendingDropRecordsRefusal
}{
	{engine.ErrPendingDropCleanupOff, ternv1.PrunePendingDropRecordsRefusal_PRUNE_PENDING_DROP_RECORDS_REFUSAL_CLEANUP_OFF},
	{engine.ErrPendingDropCleanupDryRun, ternv1.PrunePendingDropRecordsRefusal_PRUNE_PENDING_DROP_RECORDS_REFUSAL_CLEANUP_DRY_RUN},
	{engine.ErrPendingDropCleanupRunning, ternv1.PrunePendingDropRecordsRefusal_PRUNE_PENDING_DROP_RECORDS_REFUSAL_CLEANUP_RUNNING},
}

// pruneRefusalOf returns the refusal err reports, or false when err is not a
// refusal a prune makes.
func pruneRefusalOf(err error) (ternv1.PrunePendingDropRecordsRefusal, bool) {
	var refused *engine.PendingDropRefusedError
	if !errors.As(err, &refused) {
		return ternv1.PrunePendingDropRecordsRefusal_PRUNE_PENDING_DROP_RECORDS_REFUSAL_UNSPECIFIED, false
	}
	for _, mapped := range pruneRefusals {
		if errors.Is(refused.Reason, mapped.err) {
			return mapped.refusal, true
		}
	}
	return ternv1.PrunePendingDropRecordsRefusal_PRUNE_PENDING_DROP_RECORDS_REFUSAL_UNSPECIFIED, false
}

// keptReasons maps each reason the engine keeps a record for to the value
// the response reports it as.
var keptReasons = []struct {
	err    error
	reason ternv1.PendingDropPruneKeptReason
}{
	{engine.ErrPendingDropRecordChanged, ternv1.PendingDropPruneKeptReason_PENDING_DROP_PRUNE_KEPT_REASON_RECORD_CHANGED},
	{engine.ErrPendingDropCopyPresent, ternv1.PendingDropPruneKeptReason_PENDING_DROP_PRUNE_KEPT_REASON_COPY_PRESENT},
}

// prunedRecordsProto returns each record the engine reports as the response
// reports it. A kept record whose reason the response cannot say is an error,
// so a caller never reads a record as kept for no reason.
func prunedRecordsProto(records []engine.PrunedPendingDropRecord) ([]*ternv1.PrunedPendingDropRecord, error) {
	out := make([]*ternv1.PrunedPendingDropRecord, 0, len(records))
	for _, r := range records {
		pruned := &ternv1.PrunedPendingDropRecord{Record: &ternv1.PendingDropRecord{
			QuarantineNamespace: r.Record.QuarantineNamespace,
			Table:               r.Record.Table,
			DropId:              r.Record.DropID,
		}}
		switch r.Outcome {
		case engine.PendingDropPruneDeleted:
			pruned.Outcome = ternv1.PendingDropPruneOutcome_PENDING_DROP_PRUNE_OUTCOME_DELETED
		case engine.PendingDropPruneAlreadyGone:
			pruned.Outcome = ternv1.PendingDropPruneOutcome_PENDING_DROP_PRUNE_OUTCOME_ALREADY_GONE
		case engine.PendingDropPruneKept:
			reason, ok := keptReasonOf(r.Reason)
			if !ok {
				return nil, fmt.Errorf("record %s was kept for a reason the response cannot report: %w", r.Record.Table, r.Reason)
			}
			pruned.Outcome = ternv1.PendingDropPruneOutcome_PENDING_DROP_PRUNE_OUTCOME_KEPT
			pruned.KeptReason = reason
		default:
			return nil, fmt.Errorf("record %s: unknown prune outcome %d", r.Record.Table, r.Outcome)
		}
		out = append(out, pruned)
	}
	return out, nil
}

// keptReasonOf returns the reason a kept record's err gives, or false when it
// gives none the response can report.
func keptReasonOf(err error) (ternv1.PendingDropPruneKeptReason, bool) {
	for _, mapped := range keptReasons {
		if errors.Is(err, mapped.err) {
			return mapped.reason, true
		}
	}
	return ternv1.PendingDropPruneKeptReason_PENDING_DROP_PRUNE_KEPT_REASON_UNSPECIFIED, false
}

// PrunePendingDropRecords deletes the records of copies the caller has
// finished with from the quarantine log of the server this client executes
// against, through its engine, under this deployment's own expiry as its
// metadata reports it, never a value the caller sends. An engine with no
// quarantine fails with ErrPendingDropsUnsupported.
func (c *LocalClient) PrunePendingDropRecords(ctx context.Context, req *ternv1.PrunePendingDropRecordsRequest) (*ternv1.PrunePendingDropRecordsResponse, error) {
	if err := validatePruneRecords(req.GetRecords()); err != nil {
		return nil, fmt.Errorf("prune pending drop records for database %s: %w", c.config.Database, err)
	}
	quarantine, err := c.pendingDropQuarantine("prune pending drop records")
	if err != nil {
		return nil, err
	}
	records := make([]engine.PendingDropRecord, 0, len(req.GetRecords()))
	for _, r := range req.GetRecords() {
		records = append(records, engine.PendingDropRecord{QuarantineNamespace: r.GetQuarantineNamespace(), Table: r.GetTable(), DropID: r.GetDropId()})
	}
	result, err := quarantine.PrunePendingDropRecords(ctx, &engine.PrunePendingDropRecordsRequest{
		Credentials: c.credentials(),
		Database:    c.config.Database,
		Environment: req.GetEnvironment(),
		Records:     records,
		Cleanup:     engineCleanup(c.pendingDropsExpiry()),
	})
	var serverIdentity string
	if result != nil {
		serverIdentity = result.ServerIdentity
	}
	if refusal, refused := pruneRefusalOf(err); refused {
		c.logger.Info("refused to prune pending drop records",
			"database", c.config.Database, "environment", req.GetEnvironment(), "records", len(records),
			"refusal", refusal.String(), "reason", err)
		return &ternv1.PrunePendingDropRecordsResponse{Refusal: refusal, ServerIdentity: serverIdentity}, nil
	}
	if err != nil {
		return nil, c.prunePartFailed(req, records, result, err)
	}
	if len(result.Records) != len(records) {
		// The response reports every record the request named, so one the
		// engine left out would read as neither deleted nor kept.
		return nil, fmt.Errorf("prune %d pending drop records for database %s: the engine reported %d", len(records), c.config.Database, len(result.Records))
	}
	pruned, err := prunedRecordsProto(result.Records)
	if err != nil {
		c.logger.Warn("pruned pending drop records but cannot report every outcome: the prune's deletions stand and the caller sees it fail",
			"database", c.config.Database, "environment", req.GetEnvironment(), "records", len(records), "error", err)
		return nil, fmt.Errorf("prune %d pending drop records for database %s: %w", len(records), c.config.Database, err)
	}
	return &ternv1.PrunePendingDropRecordsResponse{Records: pruned, ServerIdentity: serverIdentity}, nil
}

// prunePartFailed logs and returns a prune that failed part-way. The records
// the engine finished with keep their outcomes, and the first record it did
// not finish is the one it failed on, so the error and the log name that
// record: a caller can leave it out of its next prune instead of failing on
// it again and again, and the records after it are untouched.
func (c *LocalClient) prunePartFailed(req *ternv1.PrunePendingDropRecordsRequest, records []engine.PendingDropRecord, result *engine.PrunePendingDropRecordsResult, err error) error {
	var finished []engine.PrunedPendingDropRecord
	if result != nil {
		finished = result.Records
	}
	var deleted, kept int
	for _, r := range finished {
		if r.Outcome == engine.PendingDropPruneKept {
			kept++
		} else {
			deleted++
		}
	}
	attrs := []any{"database", c.config.Database, "environment", req.GetEnvironment(), "records", len(records),
		"finished", len(finished), "deleted_or_gone", deleted, "kept", kept, "error", err}
	if len(finished) >= len(records) {
		c.logger.Warn("prune of pending drop records failed after the engine reported every record: the reported outcomes stand", attrs...)
		return fmt.Errorf("prune %d pending drop records for database %s: %w", len(records), c.config.Database, err)
	}
	failed := records[len(finished)]
	attrs = append(attrs, "failed_table", failed.Table, "failed_drop_id", failed.DropID)
	c.logger.Warn("prune of pending drop records failed part-way: the finished records' outcomes stand, the failed record and those after it are untouched", attrs...)
	return fmt.Errorf("prune %d pending drop records for database %s: finished %d, failed on record %s of drop %s: %w",
		len(records), c.config.Database, len(finished), failed.Table, failed.DropID, err)
}

// PrunePendingDropRecords prunes on the server the request's target resolves
// to. It routes like a read: a failure the router retries on fresh
// credentials is an authentication failure, which happens before the prune
// deletes anything.
func (r *TargetRouter) PrunePendingDropRecords(ctx context.Context, req *ternv1.PrunePendingDropRecordsRequest) (*ternv1.PrunePendingDropRecordsResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("prune pending drop records request is required")
	}
	if err := validatePruneRecords(req.GetRecords()); err != nil {
		r.logger.Warn("refused to route a pending drop records prune: the request does not name the records it may prune",
			"database", req.GetDatabase(), "environment", req.GetEnvironment(), "target", req.GetTarget(), "records", len(req.GetRecords()), "error", err)
		return nil, fmt.Errorf("prune pending drop records for database %s: %w", req.GetDatabase(), err)
	}
	var response *ternv1.PrunePendingDropRecordsResponse
	err := r.routeReadWithAuthRetry(ctx, "prune_pending_drop_records", targetOrDatabase(req.Target, req.Database), req.Type, req.Environment, req.Database,
		func(gen *targetClientGeneration, resolved *inventory.Target) error {
			routedReq := proto.Clone(req).(*ternv1.PrunePendingDropRecordsRequest)
			routedReq.Type = resolved.DatabaseType
			routedReq.Target = resolved.Target
			var dispatchErr error
			response, dispatchErr = PrunePendingDropRecordsWith(ctx, gen.client, routedReq)
			return dispatchErr
		})
	return response, err
}

// PrunePendingDropRecords asks the remote data plane to prune records.
func (c *GRPCClient) PrunePendingDropRecords(ctx context.Context, req *ternv1.PrunePendingDropRecordsRequest) (*ternv1.PrunePendingDropRecordsResponse, error) {
	resp, err := c.client.PrunePendingDropRecords(ctx, req)
	switch status.Code(err) {
	case codes.Unimplemented:
		return nil, fmt.Errorf("remote data plane predates pruning pending drop records for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropPruneUnimplemented, err)
	case codes.FailedPrecondition:
		return nil, fmt.Errorf("remote data plane has no pending drops quarantine for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropsUnsupported, err)
	case codes.InvalidArgument:
		return nil, fmt.Errorf("remote data plane rejected the prune of %d pending drop records for database %s target %s: %w: %w", len(req.GetRecords()), req.GetDatabase(), req.GetTarget(), ErrInvalidPendingDropPruneRequest, err)
	}
	if err != nil {
		return nil, fmt.Errorf("prune %d pending drop records for database %s target %s: %w", len(req.GetRecords()), req.GetDatabase(), req.GetTarget(), err)
	}
	return resp, nil
}

// PrunePendingDropRecords answers for the target the request names.
// UNIMPLEMENTED is left to mean a data plane that predates the RPC, so a
// target whose engine has no quarantine answers FAILED_PRECONDITION, and a
// malformed request answers INVALID_ARGUMENT.
func (s *Server) PrunePendingDropRecords(ctx context.Context, req *ternv1.PrunePendingDropRecordsRequest) (*ternv1.PrunePendingDropRecordsResponse, error) {
	resp, err := PrunePendingDropRecordsWith(ctx, s.client, req)
	if err != nil {
		s.logger.WarnContext(ctx, "prune pending drop records failed",
			"database", req.GetDatabase(), "environment", req.GetEnvironment(), "target", req.GetTarget(),
			"records", len(req.GetRecords()), "error", err)
		switch {
		case errors.Is(err, ErrPendingDropsUnsupported):
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		case errors.Is(err, ErrInvalidPendingDropPruneRequest):
			// The validation names only what the caller sent.
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		// The raw error can name the server's address, account, or driver
		// internals, so the caller is told only where to look.
		return nil, status.Error(codes.Internal, "prune pending drop records failed; see data plane logs")
	}
	return resp, nil
}
