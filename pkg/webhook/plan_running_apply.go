package webhook

import (
	"context"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
)

// annotatePlanRunningApply names, on the plan response a PR plan comment is
// built from, the apply that holds the plan's database, and marks the
// statements that apply is already making, so the comment says the change is
// in flight and an apply of the plan is refused until it ends. It reads
// SchemaBot's own storage only: no GitHub call is made for it (AV-15).
//
// The notice only informs. Apply creation reads the active applies again under
// the target lock and is the one that refuses, so a lookup that fails leaves
// the notice off, with a warning that names the database and environment, and
// never fails the plan.
func (h *Handler) annotatePlanRunningApply(ctx context.Context, planReq api.PlanRequest, planResp *apitypes.PlanResponse) {
	if h.service == nil || planResp == nil {
		return
	}
	h.service.AnnotatePlanRunningApply(ctx, planReq, planResp)
}
