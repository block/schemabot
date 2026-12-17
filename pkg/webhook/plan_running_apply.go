package webhook

import (
	"context"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/apitypes"
)

// annotatePlanRunningApply names, on the plan response a PR plan comment is
// built from, the apply that holds the plan's database. It reads SchemaBot's
// own storage only: no GitHub call is made for it (AV-15). A lookup that fails
// leaves the notice off and never fails the plan.
func (h *Handler) annotatePlanRunningApply(ctx context.Context, planReq api.PlanRequest, planResp *apitypes.PlanResponse) {
	if h.service == nil || planResp == nil {
		return
	}
	h.service.AnnotatePlanRunningApply(ctx, planReq, planResp)
}
