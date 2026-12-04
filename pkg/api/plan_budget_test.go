package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// budgetedPlanClient records the deadline each plan arrives with. When stall
// is set, a plan runs until its context ends and then fails the way the
// planner does on its way out: a remote data plane with its own deadline
// status, a local one with the context's error.
type budgetedPlanClient struct {
	mockTernClient
	stall    bool
	deadline time.Time
}

func (c *budgetedPlanClient) Plan(ctx context.Context, req *ternv1.PlanRequest) (*ternv1.PlanResponse, error) {
	c.deadline, _ = ctx.Deadline()
	if !c.stall {
		return c.mockTernClient.Plan(ctx, req)
	}
	<-ctx.Done()
	if c.isRemote {
		return nil, status.Error(codes.DeadlineExceeded, "context deadline exceeded")
	}
	return nil, ctx.Err()
}

// A plan reaches the planner with the whole plan budget, not the default
// deadline of an RPC to a remote data plane, so a schema with many tables can
// finish planning.
func TestHandlePlanGivesThePlannerThePlanBudget(t *testing.T) {
	client := &budgetedPlanClient{mockTernClient: mockTernClient{isRemote: true, planResp: &ternv1.PlanResponse{PlanId: "plan-new"}}}
	svc := withheldDropService(&capturingPlanStore{}, client)

	sent := time.Now()
	rec := postJSON(t, svc.handlePlan, "/api/plan", redactionPlanRequest())

	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.False(t, client.deadline.IsZero(), "the plan carries a deadline")
	assert.WithinDuration(t, sent.Add(apitypes.PlanRequestBudget), client.deadline, time.Minute)
}

// A plan that outlasts its budget answers 504 with the budget it ran out of
// and what to do next, rather than a 500 that reads as a fault in SchemaBot.
// The caller's own request is still live: the budget, not the caller, ended
// the plan.
func TestHandlePlanAnswers504WhenThePlanOutlastsItsBudget(t *testing.T) {
	for _, remote := range []bool{true, false} {
		name := map[bool]string{true: "remote data plane", false: "local data plane"}[remote]
		t.Run(name, func(t *testing.T) {
			client := &budgetedPlanClient{mockTernClient: mockTernClient{isRemote: remote}, stall: true}
			svc := withheldDropService(&capturingPlanStore{}, client)
			svc.planBudget = 50 * time.Millisecond
			logs := captureServiceLogs(svc)

			rec := postJSON(t, svc.handlePlan, "/api/plan", redactionPlanRequest())

			require.NoError(t, t.Context().Err(), "the caller's context outlives the plan's budget")
			require.Equal(t, http.StatusGatewayTimeout, rec.Code, rec.Body.String())
			resp := decodeErrorResponse(t, rec)
			assert.Equal(t, `plan for database "payments" in environment "staging" did not finish within 50ms, the longest a plan may take. `+
				"Retry it, and if it runs out again, contact your SchemaBot operators.", resp.Error)

			line := requireLogLine(t, decodeLogLines(t, logs.Bytes()), "plan did not finish within the plan budget")
			assert.Equal(t, "payments", line["database"])
			assert.Equal(t, "staging", line["environment"])
			assert.Equal(t, "octo/payments", line["repository"])
		})
	}
}
