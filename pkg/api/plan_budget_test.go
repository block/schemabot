package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/tern"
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
				"Retry it. If it runs out again, the cause is in the SchemaBot server log.", resp.Error)

			line := requireLogLine(t, decodeLogLines(t, logs.Bytes()), "plan did not finish within the plan budget")
			assert.Equal(t, "payments", line["database"])
			assert.Equal(t, "staging", line["environment"])
			assert.Equal(t, "octo/payments", line["repository"])
		})
	}
}

// The 504 reaches the caller over a real connection whose server-wide write
// timeout is shorter than the plan budget: the write deadline outlasts the
// budget, so the answer that the plan ran out of time is delivered rather
// than cut off with the connection.
func TestHandlePlanDeliversTheBudget504OverARealConnection(t *testing.T) {
	client := &budgetedPlanClient{mockTernClient: mockTernClient{isRemote: true}, stall: true}
	svc := withheldDropService(&capturingPlanStore{}, client)
	svc.planBudget = 100 * time.Millisecond
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	srv := httptest.NewUnstartedServer(mux)
	srv.Config.WriteTimeout = 20 * time.Millisecond
	srv.Start()
	t.Cleanup(srv.Close)

	body, err := json.Marshal(redactionPlanRequest())
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, srv.URL+"/api/plan", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := srv.Client().Do(req)
	require.NoError(t, err, "the answer arrives instead of a dropped connection")
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	require.Equal(t, http.StatusGatewayTimeout, resp.StatusCode, string(answer))
	var decoded apitypes.ErrorResponse
	require.NoError(t, json.Unmarshal(answer, &decoded))
	assert.Contains(t, decoded.Error, "did not finish within 100ms, the longest a plan may take")
}

// stallingMemberClient answers the primary's plan at once and holds every
// other member's plan until its context ends, the way a member on a slow
// target runs out the budget the primary left.
type stallingMemberClient struct {
	*mockTernClient
}

func (c *stallingMemberClient) PlanDiff(ctx context.Context, _ *ternv1.PlanRequest) (*ternv1.PlanDiffResponse, error) {
	<-ctx.Done()
	return nil, status.Error(codes.DeadlineExceeded, "context deadline exceeded")
}

// A rollout whose primary finishes planning while another member runs out the
// budget answers 504, not a 200 that lists the member for attention: the plan
// did not finish.
func TestHandlePlanAnswers504WhenARolloutMemberOutlastsTheBudget(t *testing.T) {
	client := &stallingMemberClient{mockTernClient: &mockTernClient{isRemote: true, planResp: &ternv1.PlanResponse{PlanId: "plan-primary", Engine: ternv1.Engine_ENGINE_SPIRIT}}}
	svc := New(&mockStorageWithPlanLookup{plans: &recordingPlanStore{}}, narrowingServerConfig(), map[string]tern.Client{
		DefaultDeployment + "/production": client,
	}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	svc.planBudget = 50 * time.Millisecond
	body, err := json.Marshal(apitypes.PlanRequest{
		Database: "payments", Environment: "production", Type: storage.DatabaseTypeMySQL,
		SchemaFiles:    map[string]*apitypes.SchemaFiles{"payments": {Files: map[string]string{"users.sql": "CREATE TABLE users (id bigint primary key)"}}},
		RendersRollout: true,
	})
	require.NoError(t, err)

	w := serveNarrowing(t, svc, "/api/plan", string(body))

	require.Equal(t, http.StatusGatewayTimeout, w.Code, w.Body.String())
	var resp apitypes.ErrorResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	assert.Equal(t, `plan for database "payments" in environment "production" did not finish within 50ms, the longest a plan may take. `+
		"Retry it. If it runs out again, the cause is in the SchemaBot server log.", resp.Error)
}

// stallingFreezeStore holds every freeze listing until its context ends, the
// way a freeze store that has stopped answering does.
type stallingFreezeStore struct {
	storage.FreezeStore
}

func (stallingFreezeStore) List(ctx context.Context, _ string, _ int) (*storage.FreezeListing, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// stallingFreezeStorage is dropTablesStorage with a freeze store that never
// answers.
type stallingFreezeStorage struct {
	*dropTablesStorage
}

func (stallingFreezeStorage) Freezes() storage.FreezeStore { return stallingFreezeStore{} }

// A plan that finishes within its budget reaches the caller even when the
// freeze store stops answering: the freeze lookup shares the plan's budget,
// so it ends before the write deadline and the plan is sent without the
// freezes, which the apply checks again.
func TestHandlePlanDeliversThePlanWhenTheFreezeStoreStalls(t *testing.T) {
	client := &budgetedPlanClient{mockTernClient: mockTernClient{isRemote: true, planResp: &ternv1.PlanResponse{PlanId: "plan-new"}}}
	svc := withheldDropService(&capturingPlanStore{}, client)
	svc.storage = stallingFreezeStorage{dropTablesStorage: svc.storage.(*dropTablesStorage)}
	svc.planBudget = 100 * time.Millisecond
	mux := http.NewServeMux()
	svc.ConfigureRoutes(mux)
	srv := httptest.NewUnstartedServer(mux)
	srv.Config.WriteTimeout = 20 * time.Millisecond
	srv.Start()
	t.Cleanup(srv.Close)

	body, err := json.Marshal(redactionPlanRequest())
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/api/plan", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := srv.Client().Do(req)
	require.NoError(t, err, "the plan arrives instead of waiting on the freeze store")
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	require.Equal(t, http.StatusOK, resp.StatusCode, string(answer))
	var decoded apitypes.PlanResponse
	require.NoError(t, json.Unmarshal(answer, &decoded))
	assert.Equal(t, "plan-new", decoded.PlanID)
	assert.Empty(t, decoded.Freezes)
}
