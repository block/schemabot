package api

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/block/schemabot/pkg/apitypes"
)

// failTernClient leaves the deployment with no client and a remembered build
// failure, as a secrets backend that is down leaves it.
func failTernClient(svc *Service, key string, err error) {
	svc.ternMu.Lock()
	defer svc.ternMu.Unlock()
	delete(svc.ternClients, key)
	now := svc.clock.Now()
	if svc.ternFailures == nil {
		svc.ternFailures = make(map[string]ternResolveFailure)
	}
	svc.ternFailures[key] = ternResolveFailure{err: err, failedAt: now, expiresAt: now.Add(time.Minute)}
}

// A plan whose deployment cannot be reached, or whose client cannot be built
// because a lookup that can succeed later failed, answers 503 with a fixed
// message and keeps engine_unavailable, so the CLI knows to retry. A client
// that no retry can build stays a 500. The cause, which names the address or
// the secret it used, stays in the server log with the deployment.
func TestHandlePlanAnswersFixedMessageWhenDeploymentIsUnavailable(t *testing.T) {
	const wantMessage = `plan failed for database "payments" in environment "staging": SchemaBot could not reach the deployment that serves it. ` +
		`Plan again in a moment. If it keeps failing, whoever runs SchemaBot can find the cause in the server log.`
	tests := []struct {
		name       string
		client     *mockTernClient
		buildErr   error
		wantStatus int
		wantCode   string
		wantLog    string
	}{
		{
			name:       "remote data plane does not answer",
			client:     &mockTernClient{isRemote: true, planErr: status.Error(codes.Unavailable, sensitivePlanFailure)},
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   apitypes.ErrCodeEngineUnavailable,
			wantLog:    "plan failed because the schema change engine is unavailable",
		},
		{
			name:       "client build fails",
			buildErr:   errors.New(sensitivePlanFailure),
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   apitypes.ErrCodeEngineUnavailable,
			wantLog:    "plan failed because the schema change engine is unavailable",
		},
		{
			name:       "client configuration cannot build a client",
			buildErr:   fmt.Errorf("%w: %s", errTernClientConfig, sensitivePlanFailure),
			wantStatus: http.StatusInternalServerError,
			wantLog:    "plan failed",
		},
		{
			name:       "deployment is missing from the server configuration",
			buildErr:   fmt.Errorf("%w: %s", errTernDeploymentNotConfigured, sensitivePlanFailure),
			wantStatus: http.StatusInternalServerError,
			wantLog:    "plan failed",
		},
		{
			name:       "client resolution panicked",
			buildErr:   fmt.Errorf("%s: %w", sensitivePlanFailure, errTernClientPanicked),
			wantStatus: http.StatusInternalServerError,
			wantLog:    "plan failed",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := withheldDropService(&capturingPlanStore{}, tt.client)
			if tt.buildErr != nil {
				failTernClient(svc, DefaultDeployment+"/staging", tt.buildErr)
			}
			logs := captureServiceLogs(svc)

			rec := postJSON(t, svc.handlePlan, "/api/plan", redactionPlanRequest())

			require.Equal(t, tt.wantStatus, rec.Code, rec.Body.String())
			resp := decodeErrorResponse(t, rec)
			assert.Equal(t, tt.wantCode, resp.ErrorCode)
			if tt.wantStatus == http.StatusServiceUnavailable {
				assert.Equal(t, wantMessage, resp.Error)
			} else {
				assert.Equal(t, wantPlanFailedMessage, resp.Error)
			}

			line := requireLogLine(t, decodeLogLines(t, logs.Bytes()), tt.wantLog)
			assert.Equal(t, "payments", line["database"])
			assert.Equal(t, "staging", line["environment"])
			assert.Equal(t, "octo/payments", line["repository"])
			assert.Contains(t, line["error"], "10.0.0.5")
			if tt.wantStatus == http.StatusServiceUnavailable {
				assert.Equal(t, DefaultDeployment, line["deployment"])
			}
		})
	}
}

// An apply whose client cannot be built answers 503 with a fixed message and
// keeps engine_unavailable. The client is resolved before any apply is stored,
// so the message says nothing was recorded, and no apply row exists. The cause
// stays in the server log with the plan, the environment, and the database and
// deployment the plan routes to.
func TestHandleApplyAnswersNotAttemptedWhenClientCannotBeBuilt(t *testing.T) {
	const wantMessage = `apply failed for plan plan-1: SchemaBot could not reach the deployment that runs it. ` +
		`The apply was not attempted and nothing was recorded. Apply again in a moment. ` +
		`If it keeps failing, whoever runs SchemaBot can find the cause in the server log.`
	plan := executeApplyTestPlan()
	plan.Repository = "acme/web"
	plan.PullRequest = 42
	applies := &capturingApplyStore{}
	svc, _ := newQueueApplyTestService(plan, &mockTernClient{}, applies)
	failTernClient(svc, DefaultDeployment+"/staging", errors.New(sensitivePlanFailure))
	logs := captureServiceLogs(svc)

	rec := postJSON(t, svc.handleApply, "/api/apply", ApplyRequest{PlanID: "plan-1", Environment: "staging"})

	require.Equal(t, http.StatusServiceUnavailable, rec.Code, rec.Body.String())
	resp := decodeErrorResponse(t, rec)
	assert.Equal(t, wantMessage, resp.Error)
	assert.Equal(t, apitypes.ErrCodeEngineUnavailable, resp.ErrorCode)
	assert.Nil(t, applies.apply, "no apply is stored when the client cannot be built")

	line := requireLogLine(t, decodeLogLines(t, logs.Bytes()), "apply was not attempted because the schema change engine is unavailable; no apply was recorded")
	assert.Equal(t, "plan-1", line["plan_id"])
	assert.Equal(t, "staging", line["environment"])
	assert.Equal(t, "testdb", line["database"])
	assert.Equal(t, DefaultDeployment, line["deployment"])
	assert.Equal(t, "acme/web", line["repo"])
	assert.Contains(t, line["error"], "10.0.0.5")
}

// A client build failure that repeats on every attempt is not retryable, so an
// apply against it keeps the internal error answer: a configuration that can
// never produce a client, a deployment missing from the server configuration,
// and a resolution that panicked.
func TestHandleApplyKeepsInternalErrorWhenClientBuildFailureIsPermanent(t *testing.T) {
	for name, buildErr := range map[string]error{
		"client configuration cannot build a client":          fmt.Errorf("%w: %s", errTernClientConfig, sensitivePlanFailure),
		"deployment is missing from the server configuration": fmt.Errorf("%w: %s", errTernDeploymentNotConfigured, sensitivePlanFailure),
		"client resolution panicked":                          fmt.Errorf("%s: %w", sensitivePlanFailure, errTernClientPanicked),
	} {
		t.Run(name, func(t *testing.T) {
			applies := &capturingApplyStore{}
			svc, _ := newQueueApplyTestService(executeApplyTestPlan(), &mockTernClient{}, applies)
			failTernClient(svc, DefaultDeployment+"/staging", buildErr)

			rec := postJSON(t, svc.handleApply, "/api/apply", ApplyRequest{PlanID: "plan-1", Environment: "staging"})

			require.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
			resp := decodeErrorResponse(t, rec)
			assert.Equal(t, wantApplyFailedMessage, resp.Error)
			assert.NotEqual(t, apitypes.ErrCodeEngineUnavailable, resp.ErrorCode)
		})
	}
}

// The unavailable answers carry no cause and end in the next action.
func TestUnavailableMessagesEndInTheNextAction(t *testing.T) {
	for name, message := range map[string]string{
		"plan":  planUnavailableMessage("payments", "staging"),
		"apply": applyUnavailableMessage("plan-1"),
	} {
		assert.True(t, strings.HasSuffix(message, "server log."), "%s: %s", name, message)
		assert.NotContains(t, message, ";", name)
	}
}
