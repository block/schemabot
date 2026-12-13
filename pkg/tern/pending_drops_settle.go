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

// ErrPendingDropSettleUnimplemented marks a data plane that predates the
// SettlePendingDrop RPC. It cannot say what became of a move until it is
// upgraded, so the caller leaves the move unsettled meanwhile.
var ErrPendingDropSettleUnimplemented = errors.New("data plane predates settling pending drops")

// errSettleModeUnspecified is a settle that does not say whether it may
// fence, so it is rejected rather than guessed.
var errSettleModeUnspecified = errors.New("settle mode is not resume or final")

// PendingDropSettler settles one table's move into the pending drops
// quarantine of the server a database's target runs on.
type PendingDropSettler interface {
	SettlePendingDrop(ctx context.Context, req *ternv1.SettlePendingDropRequest) (*ternv1.SettlePendingDropResponse, error)
}

// SettlePendingDropWith settles through client, and fails with
// ErrPendingDropsUnsupported when client cannot settle.
func SettlePendingDropWith(ctx context.Context, client Client, req *ternv1.SettlePendingDropRequest) (*ternv1.SettlePendingDropResponse, error) {
	// The mode is checked before the request is routed, so a settle that
	// does not say what it may conclude is rejected as such whatever the
	// target.
	if _, err := engineSettleMode(req.GetMode()); err != nil {
		return nil, fmt.Errorf("settle the move of %s.%s for database %s: %w", req.GetSourceSchema(), req.GetSourceTable(), req.GetDatabase(), err)
	}
	settler, ok := client.(PendingDropSettler)
	if !ok {
		return nil, fmt.Errorf("tern client %T for database %s cannot settle pending drops: %w", client, req.GetDatabase(), ErrPendingDropsUnsupported)
	}
	return settler.SettlePendingDrop(ctx, req)
}

// settleRefusals maps each engine refusal to the value the response reports
// it as.
var settleRefusals = []struct {
	err     error
	refusal ternv1.SettlePendingDropRefusal
}{
	{engine.ErrPendingDropRecordChanged, ternv1.SettlePendingDropRefusal_SETTLE_PENDING_DROP_REFUSAL_RECORD_CHANGED},
	{engine.ErrPendingDropCleanupRunning, ternv1.SettlePendingDropRefusal_SETTLE_PENDING_DROP_REFUSAL_CLEANUP_RUNNING},
}

// settleRefusalOf returns the refusal err reports and the copy it is about,
// or false when err is not a refusal a settle makes.
func settleRefusalOf(err error) (ternv1.SettlePendingDropRefusal, *ternv1.PendingDropCopy, bool) {
	var refused *engine.PendingDropRefusedError
	if !errors.As(err, &refused) {
		return ternv1.SettlePendingDropRefusal_SETTLE_PENDING_DROP_REFUSAL_UNSPECIFIED, nil, false
	}
	var about *ternv1.PendingDropCopy
	if refused.Copy.Table != "" {
		about = pendingDropCopyProto(refused.Copy)
	}
	for _, mapped := range settleRefusals {
		if errors.Is(refused.Reason, mapped.err) {
			return mapped.refusal, about, true
		}
	}
	return ternv1.SettlePendingDropRefusal_SETTLE_PENDING_DROP_REFUSAL_UNSPECIFIED, nil, false
}

// engineSettleMode returns the engine settle mode that says the same as mode.
func engineSettleMode(mode ternv1.SettlePendingDropMode) (engine.PendingDropSettleMode, error) {
	switch mode {
	case ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_RESUME:
		return engine.PendingDropSettleResume, nil
	case ternv1.SettlePendingDropMode_SETTLE_PENDING_DROP_MODE_FINAL:
		return engine.PendingDropSettleFinal, nil
	default:
		return 0, fmt.Errorf("%w: %s", errSettleModeUnspecified, mode)
	}
}

// settleOutcomeProto returns the response outcome that says the same as
// outcome.
func settleOutcomeProto(outcome engine.PendingDropSettleOutcome) (ternv1.SettlePendingDropOutcome, error) {
	switch outcome {
	case engine.PendingDropSettleMoved:
		return ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_MOVED, nil
	case engine.PendingDropSettleNeverMoved:
		return ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_NEVER_MOVED, nil
	case engine.PendingDropSettleMissing:
		return ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_MISSING, nil
	default:
		return ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_UNSPECIFIED, fmt.Errorf("engine reported settle outcome %d, which no response value says", outcome)
	}
}

// SettlePendingDrop reads what became of one table's move on the server this
// client executes against, through its engine. A refusal is the response's,
// not an error. An engine with no quarantine fails with
// ErrPendingDropsUnsupported.
func (c *LocalClient) SettlePendingDrop(ctx context.Context, req *ternv1.SettlePendingDropRequest) (*ternv1.SettlePendingDropResponse, error) {
	quarantine, err := c.pendingDropQuarantine("settle pending drop")
	if err != nil {
		return nil, err
	}
	mode, err := engineSettleMode(req.GetMode())
	if err != nil {
		return nil, fmt.Errorf("settle the move of %s.%s for database %s: %w", req.GetSourceSchema(), req.GetSourceTable(), c.config.Database, err)
	}
	result, err := quarantine.SettlePendingDrop(ctx, &engine.SettlePendingDropRequest{
		Credentials:  c.credentials(),
		Database:     c.config.Database,
		Environment:  req.GetEnvironment(),
		SourceSchema: req.GetSourceSchema(),
		SourceTable:  req.GetSourceTable(),
		OperationKey: req.GetOperationKey(),
		DropID:       req.GetDropId(),
		Mode:         mode,
		Record:       req.GetRecord(),
	})
	var serverIdentity string
	if result != nil {
		serverIdentity = result.ServerIdentity
	}
	if refusal, about, refused := settleRefusalOf(err); refused {
		c.logger.Info("refused to settle pending drop",
			"database", c.config.Database, "environment", req.GetEnvironment(), "drop_id", req.GetDropId(),
			"source_schema", req.GetSourceSchema(), "source_table", req.GetSourceTable(), "mode", req.GetMode().String(),
			"refusal", refusal.String(), "reason", err)
		return &ternv1.SettlePendingDropResponse{Refusal: refusal, RefusedCopy: about, ServerIdentity: serverIdentity}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("settle the move of %s.%s for database %s: %w", req.GetSourceSchema(), req.GetSourceTable(), c.config.Database, err)
	}
	outcome, err := settleOutcomeProto(result.Outcome)
	if err != nil {
		return nil, fmt.Errorf("settle the move of %s.%s for database %s: %w", req.GetSourceSchema(), req.GetSourceTable(), c.config.Database, err)
	}
	resp := &ternv1.SettlePendingDropResponse{Outcome: outcome, Fenced: result.Fenced, ServerIdentity: serverIdentity}
	if outcome == ternv1.SettlePendingDropOutcome_SETTLE_PENDING_DROP_OUTCOME_MOVED {
		resp.Copy = pendingDropCopyProto(result.Copy)
	}
	return resp, nil
}

// SettlePendingDrop settles on the server the request's target resolves to.
// It routes like a read: a failure the router retries on fresh credentials is
// an authentication failure, which happens before the settle changes
// anything.
func (r *TargetRouter) SettlePendingDrop(ctx context.Context, req *ternv1.SettlePendingDropRequest) (*ternv1.SettlePendingDropResponse, error) {
	if req == nil {
		return nil, fmt.Errorf("settle pending drop request is required")
	}
	var response *ternv1.SettlePendingDropResponse
	err := r.routeReadWithAuthRetry(ctx, "settle_pending_drop", targetOrDatabase(req.Target, req.Database), req.Type, req.Environment, req.Database,
		func(gen *targetClientGeneration, resolved *inventory.Target) error {
			routedReq := proto.Clone(req).(*ternv1.SettlePendingDropRequest)
			routedReq.Type = resolved.DatabaseType
			routedReq.Target = resolved.Target
			var dispatchErr error
			response, dispatchErr = SettlePendingDropWith(ctx, gen.client, routedReq)
			return dispatchErr
		})
	return response, err
}

// SettlePendingDrop asks the remote data plane what became of a move.
func (c *GRPCClient) SettlePendingDrop(ctx context.Context, req *ternv1.SettlePendingDropRequest) (*ternv1.SettlePendingDropResponse, error) {
	resp, err := c.client.SettlePendingDrop(ctx, req)
	switch status.Code(err) {
	case codes.Unimplemented:
		return nil, fmt.Errorf("remote data plane predates settling pending drops for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropSettleUnimplemented, err)
	case codes.FailedPrecondition:
		return nil, fmt.Errorf("remote data plane has no pending drops quarantine for database %s target %s: %w: %w", req.GetDatabase(), req.GetTarget(), ErrPendingDropsUnsupported, err)
	}
	if err != nil {
		return nil, fmt.Errorf("settle the move of %s.%s for database %s target %s: %w", req.GetSourceSchema(), req.GetSourceTable(), req.GetDatabase(), req.GetTarget(), err)
	}
	return resp, nil
}

// SettlePendingDrop answers for the target the request names. UNIMPLEMENTED
// is left to mean a data plane that predates the RPC, so a target whose
// engine has no quarantine answers FAILED_PRECONDITION, and a request with no
// mode answers INVALID_ARGUMENT.
func (s *Server) SettlePendingDrop(ctx context.Context, req *ternv1.SettlePendingDropRequest) (*ternv1.SettlePendingDropResponse, error) {
	resp, err := SettlePendingDropWith(ctx, s.client, req)
	if err != nil {
		s.logger.WarnContext(ctx, "settle pending drop failed",
			"database", req.GetDatabase(), "environment", req.GetEnvironment(), "target", req.GetTarget(),
			"drop_id", req.GetDropId(), "source_schema", req.GetSourceSchema(), "source_table", req.GetSourceTable(),
			"mode", req.GetMode().String(), "error", err)
		switch {
		case errors.Is(err, ErrPendingDropsUnsupported):
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		case errors.Is(err, errSettleModeUnspecified):
			return nil, status.Error(codes.InvalidArgument, "settle pending drop: mode must be resume or final")
		}
		// The raw error can name the server's address, account, or driver
		// internals, so the caller is told only where to look.
		return nil, status.Error(codes.Internal, "settle pending drop failed; see data plane logs")
	}
	return resp, nil
}
