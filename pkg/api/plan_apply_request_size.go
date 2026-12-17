package api

import (
	"fmt"

	"github.com/block/schemabot/pkg/engine"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
)

// refuseOversizedApplyRequest refuses a plan whose apply could never be sent to
// its remote data plane. An apply request carries the plan's schema files and
// its changes, so a plan whose request is over the data plane's message size
// limit is refused on every dispatch, and the operator would find out only
// after reviewing and approving it. Refusing here, before the plan is stored,
// gives the remedy while the plan is still under review.
//
// The limit is tern.DefaultMaxRecvMsgBytes, the receive limit of the Tern gRPC
// server serve.Run starts. A deployment that embeds the Tern service in its own
// gRPC server chooses that server's limit, which this server cannot read, so
// this check assumes the default, and the refusal of an oversized dispatch when
// it is sent remains the backstop.
//
// The plan is measured as storePlan would store it from req, planIdentifier,
// changes and shards on route: the primary's plan, or a rollout member's diff
// (refuseMemberOversizedApplyRequest).
func (s *Service) refuseOversizedApplyRequest(req PlanRequest, planIdentifier string, changes []*ternv1.SchemaChange, shards []*ternv1.ShardPlan, route storedPlanRoute) error {
	plan, err := measuredPlanRow(req, planIdentifier, changes, shards, route)
	if err != nil {
		return err
	}
	return s.refuseOversizedPlan(req, plan, route)
}

// measuredPlanRow builds the plan row refuseOversizedPlan measures, the row
// storePlan would store.
func measuredPlanRow(req PlanRequest, planIdentifier string, changes []*ternv1.SchemaChange, shards []*ternv1.ShardPlan, route storedPlanRoute) (*storage.Plan, error) {
	plan, err := planRow(req, planIdentifier, changes, shards, route)
	if err != nil {
		return nil, fmt.Errorf("measure the apply request of plan %s for database %s deployment %q target %q: %w", planIdentifier, req.Database, route.Deployment, route.Target, err)
	}
	return plan, nil
}

// refuseOversizedPlan refuses plan when its largest apply request
// (tern.ApplyRequestSize) is over the data plane's limit less the dispatch
// reserve.
func (s *Service) refuseOversizedPlan(req PlanRequest, plan *storage.Plan, route storedPlanRoute) error {
	limit := s.maxApplyRequestBytes
	if limit <= 0 {
		limit = tern.DefaultMaxRecvMsgBytes
	}
	planIdentifier := plan.PlanIdentifier
	size := tern.ApplyRequestSize(plan)
	if size <= limit-tern.ApplyDispatchReserveBytes {
		return nil
	}
	// A refusal is the plan's deterministic answer for these schema files, not
	// a server fault, so it is a warning.
	s.logger.Warn("plan refused: an apply of it would be over the data plane's message size limit",
		"database", req.Database,
		"environment", req.Environment,
		"deployment", route.Deployment,
		"target", route.Target,
		"repository", req.Repository,
		"pull_request", plan.PullRequest,
		"plan_id", planIdentifier,
		"apply_request_bytes", size,
		"limit_bytes", limit,
		"reserved_bytes", tern.ApplyDispatchReserveBytes)
	return &engine.PlanRefusedError{Err: &engine.OperatorMessage{Message: fmt.Sprintf(
		"An apply of this plan would be refused: its schema files and changes come to %d bytes, and the data plane accepts at most %d bytes per apply request, %d of them kept for what the apply adds when it is sent. %s",
		size, limit, tern.ApplyDispatchReserveBytes, tern.ApplySizeRemedy)}}
}
