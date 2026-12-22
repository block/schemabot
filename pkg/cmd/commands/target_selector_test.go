package commands

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/alecthomas/kong"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
)

func TestPlanAndApplyCmdsParseTarget(t *testing.T) {
	var cli struct {
		Plan  PlanCmd  `cmd:""`
		Apply ApplyCmd `cmd:""`
	}
	parser, err := kong.New(&cli, kong.Vars{"cli_name": "schemabot"})
	require.NoError(t, err)

	_, err = parser.Parse([]string{"plan", "-e", "production", "--target", "payments-002"})
	require.NoError(t, err)
	assert.Equal(t, "payments-002", cli.Plan.Target)

	_, err = parser.Parse([]string{"apply", "-s", ".", "-e", "production", "--target", "prod/payments-002"})
	require.NoError(t, err)
	assert.Equal(t, "prod/payments-002", cli.Apply.Target)
}

// A target names a member of one environment, so planning every environment
// with one is refused before anything is sent.
func TestPlanCmd_TargetRequiresEnvironment(t *testing.T) {
	cmd := PlanCmd{SchemaDir: writeTestSchemaDir(t), Target: "payments-002"}
	err := cmd.Run(&Globals{Endpoint: "http://unreachable.invalid"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "Pass -e")
}

// narrowedPlanServer serves plan from /api/plan, the given active applies from
// /api/status, grants locks and accepts every apply, and records the requests
// the CLI sent and the paths it called. Its status answer follows the server's: an apply's
// deployment is reported only when the request names one, and then only that
// deployment's applies are listed.
type narrowedPlanServer struct {
	mu       sync.Mutex
	planReq  apitypes.PlanRequest
	applyReq apitypes.ApplyRequest
	paths    []string
	// statusDeployments records the deployment filter of each status request.
	statusDeployments []string
}

// statusAppliesFor lists active applies the way /api/status does: filtered by
// deployment and reporting it when the request names one, and with no
// deployment reported otherwise. A fixture's State is the deployment's
// operation state and its ApplyState, when set, the parent's: a request that
// names no deployment reports the parent's state alone.
func statusAppliesFor(deployment string, active []*apitypes.ActiveApplyResponse) []*apitypes.ActiveApplyResponse {
	listed := make([]*apitypes.ActiveApplyResponse, 0, len(active))
	for _, apply := range active {
		reported := *apply
		if deployment == "" {
			reported.Deployment = ""
			if reported.ApplyState != "" {
				reported.State = reported.ApplyState
				reported.ApplyState = ""
			}
		} else if apply.Deployment != deployment {
			continue
		}
		listed = append(listed, &reported)
	}
	return listed
}

func newNarrowedPlanServer(t *testing.T, plan *apitypes.PlanResponse, active ...*apitypes.ActiveApplyResponse) (*narrowedPlanServer, string) {
	t.Helper()
	planBody, err := json.Marshal(plan)
	require.NoError(t, err)
	recorded := &narrowedPlanServer{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		recorded.mu.Lock()
		defer recorded.mu.Unlock()
		recorded.paths = append(recorded.paths, r.URL.Path)
		switch r.URL.Path {
		case "/api/plan":
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&recorded.planReq))
			_, writeErr := w.Write(planBody)
			assert.NoError(t, writeErr)
		case "/api/status":
			recorded.statusDeployments = append(recorded.statusDeployments, r.URL.Query().Get("deployment"))
			assert.NoError(t, json.NewEncoder(w).Encode(apitypes.StatusResponse{Applies: statusAppliesFor(r.URL.Query().Get("deployment"), active)}))
		case "/api/locks/acquire":
			writeTestJSON(t, w, []byte(`{"lock":{"database":"testdb","database_type":"mysql"}}`))
		case "/api/apply":
			assert.NoError(t, json.NewDecoder(r.Body).Decode(&recorded.applyReq))
			_, writeErr := w.Write([]byte(`{"accepted":true,"apply_id":"apply-narrowed"}`))
			assert.NoError(t, writeErr)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return recorded, server.URL
}

// narrowedPlan is a plan the server narrowed to prod/payments-002.
func narrowedPlan(tables ...*apitypes.TableChangeResponse) *apitypes.PlanResponse {
	plan := planWithTablesAndEngine("mysql", tables...)
	plan.PlanID = "plan-narrowed"
	plan.Deployment = "prod"
	plan.Target = "payments-002"
	plan.NarrowedTo = "prod/payments-002"
	return plan
}

// runJSONApply runs cmd, an apply with -o json, and returns what it wrote for
// the person at the terminal, which goes to stderr so stdout stays JSON.
func runJSONApply(t *testing.T, cmd *ApplyCmd, endpoint string) string {
	t.Helper()
	var terminal string
	answer := captureStdout(func() {
		terminal = stripAnsi(captureStderr(t, func() {
			require.NoError(t, cmd.Run(t.Context(), &Globals{Endpoint: endpoint}))
		}))
	})
	assert.True(t, json.Valid([]byte(answer)), "stdout is one JSON value: %q", answer)
	return terminal
}

func targetedApplyCmd(t *testing.T) ApplyCmd {
	return ApplyCmd{
		SchemaDir:   writeTestSchemaDir(t),
		Environment: "production",
		Target:      "payments-002",
		AutoApprove: true,
		NoLock:      true,
		Output:      OutputFormatJSON,
	}
}

// apply --target sends the selector with the plan, then applies the plan to the
// member the server narrowed it to, so the apply cannot run rollout-wide. The
// active schema change preflight runs once the plan names the member's
// deployment, so an apply running on another deployment does not block it.
func TestApplyCmd_TargetNarrowsPlanAndApply(t *testing.T) {
	recorded, endpoint := newNarrowedPlanServer(t, narrowedPlan(createUsers()),
		&apitypes.ActiveApplyResponse{ApplyID: "apply-elsewhere", Database: "testdb", Environment: "production", Deployment: "prod-east", State: "running"})

	cmd := targetedApplyCmd(t)
	out := runJSONApply(t, &cmd, endpoint)

	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.Equal(t, "payments-002", recorded.planReq.Target)
	assert.True(t, recorded.planReq.RendersRollout, "the plan says the CLI renders the rollout")
	assert.Equal(t, "plan-narrowed", recorded.applyReq.PlanID)
	assert.Equal(t, "prod/payments-002", recorded.applyReq.Target)
	assert.Equal(t, []string{"/api/plan", "/api/status", "/api/apply"}, recorded.paths, "a targeted apply checks for active schema changes after planning resolves its member")
	assert.Equal(t, []string{"prod"}, recorded.statusDeployments, "the preflight asks for the member's deployment")
	assert.Equal(t, 1, strings.Count(out, "Target: prod/payments-002 (this plan covers only this rollout member)"), "the narrowing is disclosed once:\n%s", out)
}

// A member with nothing to change still says it was the only member planned,
// so "up-to-date" is not read as covering the whole environment.
func TestApplyCmd_TargetDisclosedWhenMemberIsUpToDate(t *testing.T) {
	plan := narrowedPlan()
	plan.Changes = nil
	recorded, endpoint := newNarrowedPlanServer(t, plan)

	cmd := targetedApplyCmd(t)
	out := runJSONApply(t, &cmd, endpoint)

	assert.Contains(t, out, "No changes. Your schema is up-to-date.\nTarget: prod/payments-002 (this plan covers only this rollout member)")
	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.Equal(t, []string{"/api/plan"}, recorded.paths, "nothing is applied when the member is up to date")
}

// An unsafe change planned for one member is blocked with a retry command that
// keeps --target, so following it re-runs the change on that member and not
// across the whole rollout.
func TestApplyCmd_UnsafeRetryKeepsTarget(t *testing.T) {
	recorded, endpoint := newNarrowedPlanServer(t, narrowedPlan(&apitypes.TableChangeResponse{
		DDL: "DROP TABLE users", ChangeType: "DROP", TableName: "users", IsUnsafe: true,
	}))

	cmd := targetedApplyCmd(t)
	cmd.Output = OutputFormatInteractive
	var runErr error
	out := stripAnsi(captureStdout(func() {
		runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
	}))

	require.ErrorIs(t, runErr, ErrSilent)
	assert.Contains(t, out, "Target: prod/payments-002 (this plan covers only this rollout member)")
	assert.Contains(t, out, "-e production --target payments-002 --allow-unsafe")
	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.NotContains(t, recorded.paths, "/api/apply", "a blocked unsafe change is never applied")
}

// Members of a targets list share one deployment, so a schema change running
// there blocks a targeted apply to any of them. The apply is refused with the
// in-progress guidance before the plan is shown, the lock taken, or anything
// submitted.
// A schema change still queued on the deployment holds it as much as a running
// one does.
func TestApplyCmd_TargetRefusedWhileItsDeploymentHasAnActiveSchemaChange(t *testing.T) {
	cases := []struct {
		state   string
		wantMsg string
		cutover bool
	}{
		{state: "waiting_for_cutover", wantMsg: "A schema change is waiting for cutover.", cutover: true},
		{state: "pending", wantMsg: "A schema change is queued and has not started yet."},
	}
	for _, tc := range cases {
		t.Run(tc.state, func(t *testing.T) {
			recorded, endpoint := newNarrowedPlanServer(t, narrowedPlan(createUsers()),
				&apitypes.ActiveApplyResponse{ApplyID: "apply-running", Database: "testdb", Environment: "production", Deployment: "prod", State: tc.state})

			cmd := targetedApplyCmd(t)
			cmd.NoLock = false
			cmd.Output = OutputFormatInteractive
			var runErr error
			out := stripAnsi(captureStdout(func() {
				runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
			}))

			require.Error(t, runErr)
			assert.Equal(t, "schema change already in progress", runErr.Error())
			assert.Contains(t, out, tc.wantMsg)
			assert.Contains(t, out, "status apply-running")
			if tc.cutover {
				assert.Contains(t, out, "cutover apply-running -e production")
			} else {
				assert.NotContains(t, out, "cutover -e production")
			}
			recorded.mu.Lock()
			defer recorded.mu.Unlock()
			assert.Equal(t, []string{"/api/plan", "/api/status"}, recorded.paths, "nothing is locked or applied while the deployment is busy")
		})
	}
}

// A rollout that has finished on this member's deployment but is still running
// on another still holds the deployment, so a targeted apply is refused before
// the plan is shown, the lock taken, or anything submitted, even though the
// deployment's own operation reads completed.
func TestApplyCmd_TargetRefusedWhileRolloutRunsElsewhereAfterFinishingHere(t *testing.T) {
	recorded, endpoint := newNarrowedPlanServer(t, narrowedPlan(createUsers()),
		&apitypes.ActiveApplyResponse{ApplyID: "apply-rollout", Database: "testdb", Environment: "production", Deployment: "prod", State: "completed", ApplyState: "running"})

	cmd := targetedApplyCmd(t)
	cmd.NoLock = false
	cmd.Output = OutputFormatInteractive
	var runErr error
	out := stripAnsi(captureStdout(func() {
		runErr = cmd.Run(t.Context(), &Globals{Endpoint: endpoint})
	}))

	require.Error(t, runErr)
	assert.Equal(t, "schema change already in progress", runErr.Error())
	assert.Contains(t, out, "status apply-rollout")
	recorded.mu.Lock()
	defer recorded.mu.Unlock()
	assert.Equal(t, []string{"/api/plan", "/api/status"}, recorded.paths, "nothing is locked or applied while the rollout holds the deployment")
}
