package commands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/cmd/cliname"
	"github.com/block/schemabot/pkg/cmd/internal/usermsg"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

const scriptedApplyID = "apply-a1b2c3d4e5f6"

// pollStep is one scripted answer to a progress fetch: an apply state, a whole
// progress response, or an error in its place.
type pollStep struct {
	state    string
	progress *apitypes.ProgressResponse
	err      error
}

// scriptedPoller answers each progress fetch with the next scripted step and
// records every wait instead of sleeping. A watch that polls past the end of
// its script fails the test, which is how a watch that never exits shows up.
func scriptedPoller(t *testing.T, steps ...pollStep) (*progressPoller, *[]time.Duration) {
	t.Helper()
	var waits []time.Duration
	calls := 0
	p := &progressPoller{
		ctx:     t.Context(),
		applyID: scriptedApplyID,
		fetch: func() (*apitypes.ProgressResponse, error) {
			require.Less(t, calls, len(steps), "watch kept polling after its scripted progress ran out")
			step := steps[calls]
			calls++
			if step.err != nil {
				return nil, step.err
			}
			if step.progress != nil {
				return step.progress, nil
			}
			return &apitypes.ProgressResponse{
				ApplyID:     scriptedApplyID,
				Environment: "staging",
				State:       step.state,
				Tables: []*apitypes.TableProgressResponse{
					{TableName: "orders", Status: step.state},
				},
			}, nil
		},
		sleep: func(d time.Duration) { waits = append(waits, d) },
	}
	return p, &waits
}

func transientPollError() error {
	return &client.ConnectionError{Endpoint: "http://schemabot.test", Err: errors.New("dial tcp: connection refused")}
}

func transientSteps(n int) []pollStep {
	steps := make([]pollStep, n)
	for i := range steps {
		steps[i] = pollStep{err: transientPollError()}
	}
	return steps
}

// terminalWatchCases pairs every terminal apply state with whether a
// non-interactive watch exits cleanly for it: only completed does, and every
// other terminal state, in which the schema change is not on the target, fails.
func terminalWatchCases(t *testing.T) map[string]bool {
	t.Helper()
	cases := map[string]bool{state.Apply.Stopped: false}
	for _, s := range state.SettledApplyStates {
		cases[s] = false
	}
	cases[state.Apply.Completed] = true
	for s := range cases {
		require.True(t, state.IsTerminalApplyState(s), "%s must be terminal", s)
	}
	require.Contains(t, cases, state.Apply.Cancelled)
	require.Contains(t, cases, state.Apply.Reverted)
	return cases
}

// requireTerminalWatchExit checks a watch's exit against terminalWatchCases:
// a clean exit, or a failure that the CLI turns into a non-zero status.
func requireTerminalWatchExit(t *testing.T, err error, wantSuccess bool) {
	t.Helper()
	if wantSuccess {
		require.NoError(t, err)
		return
	}
	require.Error(t, err)
	assert.Equal(t, 1, ExitCodeFor(err))
}

// A CI job watching an apply in log mode ends as soon as the apply reaches any
// terminal state, including one an operator caused from elsewhere by
// stopping, cancelling, or reverting it. It prints the outcome summary and
// exits non-zero unless the change completed.
func TestWatchApplyProgressLog_ExitsOnEveryTerminalState(t *testing.T) {
	for terminal, wantSuccess := range terminalWatchCases(t) {
		t.Run(terminal, func(t *testing.T) {
			poller, _ := scriptedPoller(t,
				pollStep{state: state.Apply.Running},
				pollStep{state: terminal},
			)

			var err error
			out := stripANSI(captureOutput(t, func() {
				err = watchApplyProgressLog(poller, time.Hour)
			}))

			requireTerminalWatchExit(t, err, wantSuccess)
			assert.Contains(t, out, "Apply "+terminal+" ")
			assert.Contains(t, out, `tables="`)
		})
	}
}

// Cancelled and reverted tables count toward the summary's table total and
// are named, so the summary of a cancelled apply does not read as zero tables.
func TestLogEmitter_EmitApplySummaryCountsCancelledAndReverted(t *testing.T) {
	e := &logEmitter{applyID: scriptedApplyID}
	tableStates := map[string]*tableLogState{
		"users":    {status: state.Apply.Cancelled},
		"orders":   {status: state.Apply.Cancelled},
		"products": {status: state.Apply.Reverted},
	}

	plain := stripANSI(captureOutput(t, func() {
		e.emitApplySummary(state.Apply.Cancelled, tableStates, time.Now(), time.Time{}, time.Time{}, "")
	}))

	assert.Contains(t, plain, "Apply cancelled")
	assert.Contains(t, plain, `tables="0/3 succeeded"`)
	assert.Contains(t, plain, "cancelled=2")
	assert.Contains(t, plain, "reverted=1")
	assert.NotContains(t, plain, "failed=")
}

// A script consuming the JSON progress stream sees the terminal state as the
// last line and the process exits, with a failing status for an apply that
// was stopped, cancelled, or reverted.
func TestWatchApplyProgressJSON_ExitsOnEveryTerminalState(t *testing.T) {
	for terminal, wantSuccess := range terminalWatchCases(t) {
		t.Run(terminal, func(t *testing.T) {
			poller, waits := scriptedPoller(t,
				pollStep{state: state.Apply.Running},
				pollStep{state: terminal},
			)

			var err error
			out := captureOutput(t, func() {
				err = watchApplyProgressJSON(poller)
			})

			requireTerminalWatchExit(t, err, wantSuccess)
			lines := strings.Split(strings.TrimSpace(out), "\n")
			require.Len(t, lines, 2)
			var last map[string]string
			require.NoError(t, json.Unmarshal([]byte(lines[1]), &last))
			assert.Equal(t, terminal, last["state"])
			assert.Equal(t, []time.Duration{pollInterval}, *waits)
		})
	}
}

// An operator watching after triggering cutover is told when someone else
// cancels or reverts the apply, with the next step, instead of the watch
// polling on. Only a completed apply exits cleanly.
func TestWatchAfterCutover_ExitsOnEveryTerminalState(t *testing.T) {
	cases := []struct {
		state   string
		wantErr string
	}{
		{state: state.Apply.Completed},
		{state: state.Apply.Failed, wantErr: "cutover failed"},
		{state: state.Apply.Stopped, wantErr: "schema change was stopped during cutover"},
		{state: state.Apply.Cancelled, wantErr: "schema change was cancelled during cutover. Start a new apply to retry"},
		{state: state.Apply.Reverted, wantErr: "schema change was reverted after cutover. Start a new apply to make it again"},
	}
	for _, tc := range cases {
		t.Run(tc.state, func(t *testing.T) {
			poller, _ := scriptedPoller(t,
				pollStep{state: state.Apply.CuttingOver},
				pollStep{state: state.Apply.RevertWindow},
				pollStep{state: tc.state},
			)

			var err error
			out := captureOutput(t, func() {
				err = watchAfterCutover(poller, nil)
			})

			if tc.wantErr == "" {
				require.NoError(t, err)
				assert.Contains(t, out, "✓ Complete")
				return
			}
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

// twoDeploymentRollout is an apply on deployments us and eu under
// cutover_policy barrier, started with --defer-cutover, in applyState with
// each deployment's operation in the state given for it.
func twoDeploymentRollout(applyState, us, eu string) *apitypes.ProgressResponse {
	operation := func(deployment, opState string) *apitypes.ProgressOperationResponse {
		return &apitypes.ProgressOperationResponse{
			Deployment:    deployment,
			State:         opState,
			CutoverPolicy: storage.CutoverPolicyBarrier,
			OnFailure:     storage.OnFailureHalt,
			StartedAt:     "2026-09-01T10:00:00Z",
		}
	}
	return &apitypes.ProgressResponse{
		ApplyID:     scriptedApplyID,
		Environment: "staging",
		State:       applyState,
		Options:     map[string]string{"defer_cutover": "true"},
		Operations:  []*apitypes.ProgressOperationResponse{operation("us", us), operation("eu", eu)},
	}
}

// withCutoverRequest records the apply's latest cutover request on progress
// with the given status.
func withCutoverRequest(progress *apitypes.ProgressResponse, status storage.ControlRequestStatus) *apitypes.ProgressResponse {
	progress.ControlRequests = []apitypes.ControlRequestOutcome{{
		Operation: string(storage.ControlOperationCutover),
		Status:    string(status),
		Revision:  1,
	}}
	return progress
}

// withFailedCutoverRequest records the apply's latest cutover request on
// progress as failed at revision, with the server's reason.
func withFailedCutoverRequest(progress *apitypes.ProgressResponse, revision int64, reason string) *apitypes.ProgressResponse {
	progress.ControlRequests = []apitypes.ControlRequestOutcome{{
		Operation:    string(storage.ControlOperationCutover),
		Status:       string(storage.ControlRequestFailed),
		Revision:     revision,
		ErrorMessage: reason,
	}}
	return progress
}

// deferredApply is an apply started with --defer-cutover in applyState whose
// progress names no deployment.
func deferredApply(applyState string) *apitypes.ProgressResponse {
	return &apitypes.ProgressResponse{
		ApplyID:     scriptedApplyID,
		Environment: "staging",
		State:       applyState,
		Options:     map[string]string{"defer_cutover": "true"},
	}
}

// Under an ordered cutover policy each cutover runs one deployment's, and the
// apply then waits for the next deployment's. The watch after a cutover ends
// there and names the command for the next one, rather than polling an apply
// that waits on the operator. An apply still waiting for the requested cutover
// before the drive acts on it reads the same, so the watch keeps waiting until
// it sees that the cutover ran.
func TestWatchAfterCutover_ReturnsWhenTheNextDeploymentWaits(t *testing.T) {
	waiting, cutting, completed := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.CuttingOver, state.ApplyOperation.Completed
	cases := []struct {
		name      string
		before    *apitypes.ProgressResponse
		steps     []pollStep
		wantWaits int
		wantOut   string
	}{
		{
			name:   "the next deployment is named",
			before: twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting),
			steps: []pollStep{
				{progress: twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting)},
				{progress: twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting)},
				{progress: twoDeploymentRollout(state.Apply.WaitingForCutover, completed, waiting)},
			},
			wantWaits: 2,
			wantOut:   "\nTo run the cutover for eu:\n  schemabot cutover " + scriptedApplyID + " -e staging\n",
		},
		{
			name:   "the cutover finished between two polls",
			before: twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting),
			steps: []pollStep{
				{progress: twoDeploymentRollout(state.Apply.WaitingForCutover, completed, waiting)},
			},
			wantWaits: 0,
			wantOut:   "\nTo run the cutover for eu:\n  schemabot cutover " + scriptedApplyID + " -e staging\n",
		},
		{
			name: "the progress names no deployment",
			steps: []pollStep{
				{progress: deferredApply(state.Apply.WaitingForCutover)},
				{progress: deferredApply(state.Apply.CuttingOver)},
				{progress: deferredApply(state.Apply.WaitingForCutover)},
			},
			wantWaits: 2,
			wantOut:   "\nThe next deployment is waiting for its cutover.\nTo run its cutover:\n  schemabot cutover " + scriptedApplyID + " -e staging\n",
		},
		{
			// A poll can name no next deployment while the apply still
			// waits for the requested one, which is not a sign that the
			// cutover ran.
			name:   "a poll names no deployment before the cutover runs",
			before: twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting),
			steps: []pollStep{
				{progress: deferredApply(state.Apply.WaitingForCutover)},
				{progress: twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting)},
				{progress: twoDeploymentRollout(state.Apply.WaitingForCutover, completed, waiting)},
			},
			wantWaits: 2,
			wantOut:   "\nTo run the cutover for eu:\n  schemabot cutover " + scriptedApplyID + " -e staging\n",
		},
		{
			// The request was answered "already in progress": the apply was
			// cutting over before it, so the cutover has started.
			name:   "the apply was cutting over before the request",
			before: twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting),
			steps: []pollStep{
				{progress: twoDeploymentRollout(state.Apply.WaitingForCutover, completed, waiting)},
			},
			wantWaits: 0,
			wantOut:   "\nTo run the cutover for eu:\n  schemabot cutover " + scriptedApplyID + " -e staging\n",
		},
		{
			// Without a read from before the request, the deployment next
			// while the request is still pending is the one requested.
			name: "no read from before the request",
			steps: []pollStep{
				{progress: withCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting), storage.ControlRequestPending)},
				{progress: withCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, completed, waiting), storage.ControlRequestCompleted)},
			},
			wantWaits: 1,
			wantOut:   "\nTo run the cutover for eu:\n  schemabot cutover " + scriptedApplyID + " -e staging\n",
		},
		{
			// A cutover that held a revert window has run, even when the
			// progress names no deployment to tell the turns apart.
			name: "the cutover held a revert window",
			steps: []pollStep{
				{progress: deferredApply(state.Apply.RevertWindow)},
				{progress: deferredApply(state.Apply.WaitingForCutover)},
			},
			wantWaits: 1,
			wantOut: "\nThe revert window is open.\n" +
				"To undo the schema change:\n  schemabot revert " + scriptedApplyID + " -e staging\n" +
				"To keep its changes and close the window:\n  schemabot skip-revert " + scriptedApplyID + " -e staging\n" +
				"\nThe next deployment is waiting for its cutover.\nTo run its cutover:\n  schemabot cutover " + scriptedApplyID + " -e staging\n",
		},
		{
			name: "the next deployment waits for its deploy",
			steps: []pollStep{
				{state: state.Apply.CuttingOver},
				{state: state.Apply.WaitingForDeploy},
			},
			wantWaits: 1,
			wantOut:   "\nThe deploy request for the next deployment is ready for review.\nTo deploy it:\n  schemabot start " + scriptedApplyID + " -e staging\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			poller, waits := scriptedPoller(t, tc.steps...)
			poller.environment = "staging"

			var err error
			out := stripANSI(captureOutput(t, func() {
				err = watchAfterCutover(poller, tc.before)
			}))

			require.NoError(t, err)
			assert.Equal(t, tc.wantOut, out)
			assert.Len(t, *waits, tc.wantWaits)
		})
	}
}

// The watch after a cutover follows the apply to its outcome when the next
// cutover is not the operator's to run. Without --defer-cutover SchemaBot runs
// it itself, and while the one request is still pending its other members
// have yet to run theirs, so an apply waiting for a cutover then is no reason
// to stop.
func TestWatchAfterCutover_FollowsCutoversTheOperatorDoesNotRun(t *testing.T) {
	waiting, cutting, completed := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.CuttingOver, state.ApplyOperation.Completed
	notDeferred := func(applyState, us, eu string) *apitypes.ProgressResponse {
		progress := twoDeploymentRollout(applyState, us, eu)
		progress.Options = nil
		return progress
	}
	cases := []struct {
		name   string
		before *apitypes.ProgressResponse
		steps  []pollStep
	}{
		{
			name:   "the apply was not started with --defer-cutover",
			before: notDeferred(state.Apply.WaitingForCutover, waiting, waiting),
			steps: []pollStep{
				{progress: notDeferred(state.Apply.CuttingOver, cutting, waiting)},
				{progress: notDeferred(state.Apply.WaitingForCutover, completed, waiting)},
				{progress: notDeferred(state.Apply.CuttingOver, completed, cutting)},
				{progress: notDeferred(state.Apply.Completed, completed, completed)},
			},
		},
		{
			name:   "the request released a member that has not run its cutover yet",
			before: twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting),
			steps: []pollStep{
				{progress: withCutoverRequest(twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting), storage.ControlRequestPending)},
				{progress: withCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, completed, waiting), storage.ControlRequestPending)},
				{progress: withCutoverRequest(twoDeploymentRollout(state.Apply.CuttingOver, completed, cutting), storage.ControlRequestPending)},
				{progress: withCutoverRequest(twoDeploymentRollout(state.Apply.Completed, completed, completed), storage.ControlRequestCompleted)},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			poller, waits := scriptedPoller(t, tc.steps...)
			poller.environment = "staging"

			var err error
			out := stripANSI(captureOutput(t, func() {
				err = watchAfterCutover(poller, tc.before)
			}))

			require.NoError(t, err)
			assert.Len(t, *waits, len(tc.steps)-1)
			assert.Equal(t, "\n\n✓ Apply complete! Apply ID: "+scriptedApplyID+"\n", out)
		})
	}
}

// A deployment that fails under on_failure: pause holds the rest of the
// rollout until the operator releases it. The watch after a cutover ends
// there with the release command, rather than polling an apply that will not
// move on its own.
func TestWatchAfterCutover_NamesTheReleaseCommandWhenPaused(t *testing.T) {
	poller, waits := scriptedPoller(t,
		pollStep{state: state.Apply.CuttingOver},
		pollStep{state: state.Apply.Paused},
	)
	poller.environment = "staging"

	var err error
	out := stripANSI(captureOutput(t, func() {
		err = watchAfterCutover(poller, nil)
	}))

	require.EqualError(t, err, "schema change paused after a deployment failed during cutover")
	assert.Equal(t, "\nThe rollout is paused after a deployment failed.\n"+
		"To let the held deployments proceed:\n  schemabot release "+scriptedApplyID+" -e staging\n", out)
	assert.Len(t, *waits, 1)
}

// cutover reads the apply's progress before it sends the request, and the
// watch after it starts from that read. The cutover for us finished before
// the watch's first poll, which reads the same as an apply that has not acted
// on the request yet except for the deployment named next, so only the read
// from before the request tells the watch that eu waits now.
func TestCutoverCmd_WatchStartsFromTheProgressReadBeforeTheRequest(t *testing.T) {
	waiting, completed := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.Completed
	progress := []*apitypes.ProgressResponse{
		twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting),
		twoDeploymentRollout(state.Apply.WaitingForCutover, completed, waiting),
	}
	fetches := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/cutover":
			writeTestJSON(t, w, []byte(`{"accepted":true}`))
		case "/api/progress/apply/" + scriptedApplyID:
			if !assert.Less(t, fetches, len(progress), "the watch kept polling after eu began to wait") {
				writeTestJSON(t, w, []byte(`{"apply_id":"`+scriptedApplyID+`","state":"failed"}`))
				return
			}
			body, err := json.Marshal(progress[fetches])
			require.NoError(t, err)
			fetches++
			writeTestJSON(t, w, body)
		default:
			assert.Fail(t, "unexpected request", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	cmd := CutoverCmd{ControlFlags: ControlFlags{ApplyID: scriptedApplyID, Environment: "staging"}, Watch: true}

	var err error
	out := stripANSI(captureStdout(func() { err = cmd.Run(t.Context(), &Globals{Endpoint: srv.URL}) }))

	require.NoError(t, err)
	assert.Equal(t, len(progress), fetches)
	assert.Contains(t, out, "\nTo run the cutover for eu:\n  schemabot cutover "+scriptedApplyID+" -e staging\n")
}

// A deferred PlanetScale apply holds its revert window after the cutover. The
// watch names the commands that end the window once, however many polls the
// window lasts, and keeps following the apply to its outcome.
func TestWatchAfterCutover_NamesTheRevertWindowCommandsOnce(t *testing.T) {
	poller, _ := scriptedPoller(t,
		pollStep{state: state.Apply.CuttingOver},
		pollStep{state: state.Apply.RevertWindow},
		pollStep{state: state.Apply.RevertWindow},
		pollStep{state: state.Apply.RevertWindow},
		pollStep{state: state.Apply.Completed},
	)
	poller.environment = "staging"

	var err error
	out := stripANSI(captureOutput(t, func() {
		err = watchAfterCutover(poller, nil)
	}))

	require.NoError(t, err)
	revertWindow := "\nThe revert window is open.\n" +
		"To undo the schema change:\n  schemabot revert " + scriptedApplyID + " -e staging\n" +
		"To keep its changes and close the window:\n  schemabot skip-revert " + scriptedApplyID + " -e staging\n"
	assert.Equal(t, 1, strings.Count(out, revertWindow), out)
	assert.Equal(t, 1, strings.Count(out, "The revert window is open."), out)
	assert.Contains(t, out, "✓ Complete")
}

// A watch rides out a run of transient failures one short of the limit,
// backing off on the shared schedule and reporting each retry, then carries
// on watching once progress is readable again.
func TestProgressPoller_ToleratesTransientFailuresBelowLimit(t *testing.T) {
	steps := append(transientSteps(maxConsecutiveProgressFailures-1),
		pollStep{state: state.Apply.Running},
		pollStep{state: state.Apply.Completed},
	)
	poller, waits := scriptedPoller(t, steps...)

	var err error
	stderr := captureStderr(t, func() {
		captureOutput(t, func() {
			err = watchApplyProgressJSON(poller)
		})
	})

	require.NoError(t, err)
	wantWaits := make([]time.Duration, 0, maxConsecutiveProgressFailures)
	for attempt := 1; attempt < maxConsecutiveProgressFailures; attempt++ {
		wantWaits = append(wantWaits, fetchErrorBackoff(attempt))
	}
	wantWaits = append(wantWaits, pollInterval)
	assert.Equal(t, wantWaits, *waits)
	assert.Equal(t, maxConsecutiveProgressFailures-1, strings.Count(stderr, "Progress unavailable"))
	assert.Contains(t, stderr, "Progress unavailable (attempt 1/10), retrying in 4s: cannot connect to http://schemabot.test (is the server running?)")
}

// The failure count is consecutive: a readable poll in the middle of a flaky
// stretch starts the count again, so a long watch over an unreliable network
// is not ended by failures spread across hours.
func TestProgressPoller_SuccessResetsFailureCount(t *testing.T) {
	steps := transientSteps(maxConsecutiveProgressFailures - 1)
	steps = append(steps, pollStep{state: state.Apply.Running})
	steps = append(steps, transientSteps(maxConsecutiveProgressFailures-1)...)
	steps = append(steps, pollStep{state: state.Apply.Completed})
	poller, _ := scriptedPoller(t, steps...)

	var err error
	captureStderr(t, func() {
		captureOutput(t, func() {
			err = watchApplyProgressJSON(poller)
		})
	})

	require.NoError(t, err)
}

// Once the limit of consecutive transient failures is reached the watch ends
// with an error that keeps the cause, claims nothing about an apply it can no
// longer see, and tells the operator how to see it again.
func TestProgressPoller_FailsAfterConsecutiveTransientFailures(t *testing.T) {
	poller, waits := scriptedPoller(t, transientSteps(maxConsecutiveProgressFailures)...)

	var err error
	out := stripANSI(captureOutput(t, func() {
		err = watchApplyProgressLog(poller, time.Hour)
	}))

	require.Error(t, err)
	var connErr *client.ConnectionError
	require.ErrorAs(t, err, &connErr)
	assert.Contains(t, err.Error(), "could not fetch progress for apply "+scriptedApplyID+" after 10 consecutive attempts")
	assert.Contains(t, err.Error(), "this watch does not affect the apply; watch it again with 'schemabot progress "+scriptedApplyID+"'")
	assert.Len(t, *waits, maxConsecutiveProgressFailures-1)
	assert.Equal(t, maxConsecutiveProgressFailures-1, strings.Count(out, "Progress unavailable, retrying"))
	assert.Contains(t, out, `attempt=1/10 retry_in=4s error="cannot connect to http://schemabot.test (is the server running?)"`)
}

func TestIsRetryableFetchError_TransportAndUnstructuredServerErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "server error without API code", err: &client.APIError{Status: http.StatusBadGateway, Message: "bad gateway"}},
		{name: "rate limited by a proxy without API code", err: &client.APIError{Status: http.StatusTooManyRequests, Message: "too many requests"}},
		{name: "response body interrupted", err: fmt.Errorf("read response: %w", io.ErrUnexpectedEOF)},
		{name: "response body read timed out", err: fmt.Errorf("read response: %w", &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded})},
		{name: "response body connection reset", err: fmt.Errorf("read response: %w", &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET})},
		// An HTTP/2 stream reset is neither an EOF nor a net.Error, so the
		// client's body-read error type is what marks it transient.
		{name: "response body cut by an HTTP/2 stream reset", err: &client.ResponseReadError{Err: errors.New("stream error: stream ID 1; INTERNAL_ERROR; received from peer")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.True(t, isRetryableFetchError(tc.err))
		})
	}
}

// Failures the CLI produces on its own side end the watch on the first poll,
// even when they wrap a network error: an operator who cancelled the watch
// means it, and a refused token transport refuses again on every retry.
func TestIsRetryableFetchError_ClientSideFailuresArePermanent(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "operator cancelled", err: context.Canceled},
		{name: "operator cancelled while reading the body", err: &client.ResponseReadError{Err: &net.OpError{Op: "read", Net: "tcp", Err: context.Canceled}}},
		{name: "token refused over plaintext", err: &url.Error{Op: "Get", URL: "http://schemabot.example.test/api/progress/apply/x", Err: client.ErrInsecureTokenTransport}},
		{name: "client error without API code", err: &client.APIError{Status: http.StatusForbidden, Message: "forbidden"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.False(t, isRetryableFetchError(tc.err))
		})
	}
}

// A bearer token that would cross a plaintext connection to a remote host is
// refused before any dial. Retrying cannot change that answer, so the watch
// must end on the first poll with the refusal rather than retrying it.
func TestIsRetryableFetchError_InsecureTokenRefusalIsPermanent(t *testing.T) {
	client.SetAuthToken("probe-token")
	t.Cleanup(func() { client.SetAuthToken("") })

	_, err := client.GetProgress("http://schemabot.example.test", "apply-a1b2c3d4e5f6")

	require.ErrorIs(t, err, client.ErrInsecureTokenTransport)
	assert.False(t, isRetryableFetchError(err), "a token-transport refusal is permanent")
}

// A stopped apply fails the watch, so a script gating on its exit status does
// not carry on as if the schema change had landed, and the error tells the
// operator the command that resumes it.
func TestTerminalWatchExit_StoppedNamesTheResumeCommand(t *testing.T) {
	err := terminalWatchExit(&apitypes.ProgressResponse{ApplyID: scriptedApplyID, Environment: "staging", State: state.Apply.Stopped})

	require.EqualError(t, err, "apply "+scriptedApplyID+" was stopped, so the schema change is not on the target; to resume from where it stopped, run 'schemabot start "+scriptedApplyID+" -e staging'")
	assert.Equal(t, 1, ExitCodeFor(err))
}

// A by-apply-ID watch that is told there is no active schema change never saw
// how the apply ended. Both non-interactive watches fail on it, naming the
// apply and where to look, rather than one exiting cleanly and the other
// polling forever.
func TestWatchApplyProgress_NoActiveChangeFailsTheWatch(t *testing.T) {
	wantErr := "progress for apply " + scriptedApplyID + " reported no active schema change, so this watch cannot tell how the apply ended; check 'schemabot progress " + scriptedApplyID + "'"
	watches := map[string]func(*progressPoller) error{
		"log":  func(p *progressPoller) error { return watchApplyProgressLog(p, time.Hour) },
		"json": watchApplyProgressJSON,
	}
	for name, watch := range watches {
		t.Run(name, func(t *testing.T) {
			poller, waits := scriptedPoller(t,
				pollStep{state: state.Apply.Running},
				pollStep{state: state.NoActiveChange},
			)

			var err error
			captureOutput(t, func() {
				err = watch(poller)
			})

			require.EqualError(t, err, wantErr)
			assert.Len(t, *waits, 1, "the watch ends on the first no_active_change response")
		})
	}
}

func TestIsActiveStatus_CancelledIsInactive(t *testing.T) {
	assert.False(t, isActiveStatus(state.Apply.Cancelled))
}

// A permanent error, such as an apply ID the server does not know, ends the
// watch on the first poll: retrying cannot change the answer.
func TestProgressPoller_FailsImmediatelyOnPermanentError(t *testing.T) {
	notFound := &client.APIError{Status: http.StatusNotFound, ErrorCode: apitypes.ErrCodeNotFound, Message: "apply not found"}
	poller, waits := scriptedPoller(t, pollStep{err: notFound})

	_, err := poller.next(func(progressRetry) { t.Fatal("a permanent error must not be retried") })

	var missing *NotFoundError
	require.ErrorAs(t, err, &missing, "an apply the server does not know is the CLI's own not-found answer")
	assert.Contains(t, missing.Message, `no schema change found for apply "`+scriptedApplyID+`" on this server`)
	assert.Empty(t, *waits)
}

// A rate-limited poll waits at least as long as the server asked, even when
// that is longer than the backoff would have been.
func TestProgressPoller_HonorsServerRetryAfter(t *testing.T) {
	limited := &client.APIError{Status: http.StatusTooManyRequests, ErrorCode: apitypes.ErrCodeRateLimited, Message: "rate limited", RetryAfterSeconds: 45}
	poller, waits := scriptedPoller(t, pollStep{err: limited}, pollStep{state: state.Apply.Running})

	result, err := poller.next(func(progressRetry) {})

	require.NoError(t, err)
	assert.Equal(t, state.Apply.Running, result.State)
	assert.Equal(t, []time.Duration{45 * time.Second}, *waits)
}

// proxyResponse is one scripted answer from whatever sits in front of the
// server: a status, the Retry-After header it sends (empty for none), and its
// body.
type proxyResponse struct {
	status     int
	retryAfter string
	body       string
}

// proxiedProgressPoller is a real progress poller whose fetches go through the
// CLI's HTTP client to a server that answers with each scripted response in
// turn. Waits are recorded instead of slept.
func proxiedProgressPoller(t *testing.T, responses ...proxyResponse) (*progressPoller, *[]time.Duration) {
	t.Helper()
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !assert.Less(t, calls, len(responses), "watch kept polling after its scripted responses ran out") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		resp := responses[calls]
		calls++
		if resp.retryAfter != "" {
			w.Header().Set("Retry-After", resp.retryAfter)
		}
		w.WriteHeader(resp.status)
		_, _ = w.Write([]byte(resp.body))
	}))
	t.Cleanup(srv.Close)

	var waits []time.Duration
	p := newProgressPoller(t.Context(), srv.URL, scriptedApplyID, "")
	p.sleep = func(d time.Duration) { waits = append(waits, d) }
	return p, &waits
}

const (
	proxyRateLimitPage = `<html><body><h1>429 Too Many Requests</h1></body></html>`
	proxyUnavailable   = `<html><body><h1>503 Service Unavailable</h1></body></html>`
	// proxyUnavailableError is how the CLI describes proxyUnavailable: the
	// page's text without its markup.
	proxyUnavailableError = `HTTP 503: the server answered with an HTML page instead of SchemaBot's JSON. The page said: "503 Service Unavailable".`
)

func runningProgressBody() string {
	return `{"apply_id": "` + scriptedApplyID + `", "state": "` + state.Apply.Running + `"}`
}

// A rate limiter in front of the server that refuses a poll with a
// Retry-After header and an HTML page is waited out for as long as it asked,
// not on the shorter fetch-error backoff.
func TestProgressPoller_HonorsProxyRetryAfterHeader(t *testing.T) {
	poller, waits := proxiedProgressPoller(t,
		proxyResponse{status: http.StatusTooManyRequests, retryAfter: "45", body: proxyRateLimitPage},
		proxyResponse{status: http.StatusOK, body: runningProgressBody()},
	)

	result, err := poller.next(func(progressRetry) {})

	require.NoError(t, err)
	assert.Equal(t, state.Apply.Running, result.State)
	assert.Equal(t, []time.Duration{45 * time.Second}, *waits)
}

// A code-less 503 that names no delay is retried on the plain fetch-error
// backoff.
func TestProgressPoller_ProxyUnavailableWithoutRetryAfterUsesBackoff(t *testing.T) {
	poller, waits := proxiedProgressPoller(t,
		proxyResponse{status: http.StatusServiceUnavailable, body: proxyUnavailable},
		proxyResponse{status: http.StatusOK, body: runningProgressBody()},
	)

	result, err := poller.next(func(progressRetry) {})

	require.NoError(t, err)
	assert.Equal(t, state.Apply.Running, result.State)
	assert.Equal(t, []time.Duration{fetchErrorBackoff(1)}, *waits)
}

// A Retry-After header asking for longer than the CLI's bound, whether in
// seconds or as a far-future date, is waited out only up to that bound, so a
// misconfigured proxy cannot park a watch for a day.
func TestProgressPoller_BoundsProxyRetryAfterHeader(t *testing.T) {
	for _, header := range []string{"86400", "Fri, 31 Dec 9999 23:59:59 GMT"} {
		t.Run(header, func(t *testing.T) {
			poller, waits := proxiedProgressPoller(t,
				proxyResponse{status: http.StatusServiceUnavailable, retryAfter: header, body: proxyUnavailable},
				proxyResponse{status: http.StatusOK, body: runningProgressBody()},
			)

			result, err := poller.next(func(progressRetry) {})

			require.NoError(t, err)
			assert.Equal(t, state.Apply.Running, result.State)
			assert.Equal(t, []time.Duration{5 * time.Minute}, *waits)
		})
	}
}

// The retry line says when the watch cut a Retry-After header's delay down to
// the CLI's bound, naming the delay that was asked for, so an operator is not
// left wondering why the watch polls sooner than the server said. A header at
// or within the bound prints the plain retry line. A delay too far out to read
// exactly, such as a far-future date or a count of seconds that overflows, is
// named only as more than a day, so the line never states a figure the server
// did not send.
func TestProgressPoller_RetryLineNamesTheCappedRetryAfterHeader(t *testing.T) {
	tests := []struct {
		name   string
		header string
		wait   time.Duration
		want   string
	}{
		{name: "seconds past the bound", header: "3600", wait: 5 * time.Minute,
			want: "Progress unavailable (attempt 1/10), retrying in 5m0s (server asked for 1h0m0s, capped): "},
		{name: "seconds at a day", header: "86400", wait: 5 * time.Minute,
			want: "Progress unavailable (attempt 1/10), retrying in 5m0s (server asked for 24h0m0s, capped): "},
		{name: "seconds past a day", header: "86401", wait: 5 * time.Minute,
			want: "Progress unavailable (attempt 1/10), retrying in 5m0s (server asked for more than 24h, capped): "},
		{name: "seconds too large to read", header: "99999999999999999999", wait: 5 * time.Minute,
			want: "Progress unavailable (attempt 1/10), retrying in 5m0s (server asked for more than 24h, capped): "},
		{name: "HTTP date past the bound", header: "Fri, 31 Dec 9999 23:59:59 GMT", wait: 5 * time.Minute,
			want: "Progress unavailable (attempt 1/10), retrying in 5m0s (server asked for more than 24h, capped): "},
		{name: "seconds at the bound", header: "300", wait: 5 * time.Minute,
			want: "Progress unavailable (attempt 1/10), retrying in 5m0s: "},
		{name: "seconds within the bound", header: "45", wait: 45 * time.Second,
			want: "Progress unavailable (attempt 1/10), retrying in 45s: "},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			poller, waits := proxiedProgressPoller(t,
				proxyResponse{status: http.StatusServiceUnavailable, retryAfter: tc.header, body: proxyUnavailable},
				proxyResponse{status: http.StatusOK, body: runningProgressBody()},
			)

			var err error
			stderr := captureStderr(t, func() {
				_, err = poller.next(printProgressRetry)
			})

			require.NoError(t, err)
			assert.Equal(t, []time.Duration{tc.wait}, *waits)
			assert.Equal(t, tc.want+proxyUnavailableError+"\n", stderr)
		})
	}
}

// The retry warning prints its cause as plain text on the warning's own line,
// so a server message cannot add a line under it or act on the terminal.
func TestPrintProgressRetry_CauseStaysOnOneLineAsPlainText(t *testing.T) {
	stderr := captureStderr(t, func() {
		printProgressRetry(progressRetry{err: errors.New(hostileRefusalText), attempt: 1, wait: 4 * time.Second})
	})

	for _, r := range hostileRefusalRunes {
		assert.NotContains(t, stderr, r)
	}
	assert.Equal(t, "Progress unavailable (attempt 1/10), retrying in 4s: refused]8;;evil by the server today[2J\n", stderr)
}

// A proxy's error page that spans several lines reaches the retry warning
// through the CLI's HTTP client, which has already removed its control runes
// but kept its line breaks. The warning still prints it on its own line.
func TestPrintProgressRetry_MultiLineServerPageStaysOnOneLine(t *testing.T) {
	poller, _ := proxiedProgressPoller(t,
		proxyResponse{status: http.StatusServiceUnavailable, body: "<html><body>\n<h1>503\x1b[2J Service Unavailable</h1>\n</body></html>"},
		proxyResponse{status: http.StatusOK, body: runningProgressBody()},
	)

	var err error
	stderr := captureStderr(t, func() {
		_, err = poller.next(printProgressRetry)
	})

	require.NoError(t, err)
	assert.Equal(t, "Progress unavailable (attempt 1/10), retrying in 4s: HTTP 503: the server answered with an HTML page instead of SchemaBot's JSON. The page said: \"503[2J Service Unavailable\".\n", stderr)
}

// The log watch reports a capped Retry-After header as its own field, names a
// delay past a day only as more than a day, and leaves the field out when the
// header was within the bound.
func TestProgressPoller_LogRetryNamesTheCappedRetryAfterHeader(t *testing.T) {
	completed := `{"apply_id": "` + scriptedApplyID + `", "state": "` + state.Apply.Completed + `"}`
	for _, tc := range []struct {
		header string
		want   string
	}{
		{header: "3600", want: `attempt=1/10 retry_in=5m0s retry_capped_from=1h0m0s error=`},
		{header: "99999999999999999999", want: `attempt=1/10 retry_in=5m0s retry_capped_from="more than 24h" error=`},
		{header: "45", want: `attempt=1/10 retry_in=45s error=`},
	} {
		t.Run(tc.header, func(t *testing.T) {
			poller, _ := proxiedProgressPoller(t,
				proxyResponse{status: http.StatusServiceUnavailable, retryAfter: tc.header, body: proxyUnavailable},
				proxyResponse{status: http.StatusOK, body: completed},
			)

			var err error
			out := stripANSI(captureOutput(t, func() {
				err = watchApplyProgressLog(poller, time.Hour)
			}))

			require.NoError(t, err)
			assert.Contains(t, out, tc.want)
		})
	}
}

// The capped notice is reported only while the watch polls sooner than the
// header asked. A body delay at least as long as the header's request, which
// the CLI does not bound, means the watch waits the full time and says nothing.
func TestCappedRetryDelay_OnlyWhenTheWaitIsShorterThanAsked(t *testing.T) {
	tests := []struct {
		name        string
		bodySeconds int
		want        time.Duration
	}{
		{name: "header alone", want: time.Hour},
		{name: "body shorter than the header asked", bodySeconds: 600, want: time.Hour},
		{name: "body as long as the header asked", bodySeconds: 3600, want: 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			limited := &client.APIError{
				Status:                   http.StatusTooManyRequests,
				ErrorCode:                apitypes.ErrCodeRateLimited,
				Message:                  "rate limited",
				RetryAfterSeconds:        tc.bodySeconds,
				RetryAfterHeader:         5 * time.Minute,
				RetryAfterHeaderUncapped: time.Hour,
			}
			assert.Equal(t, tc.want, cappedRetryDelay(limited, progressRetryWait(limited, 1)))
		})
	}
}

// When the body and the Retry-After header both name a delay, the watch waits
// for the larger, so it never polls sooner than either asked.
func TestProgressRetryWait_LargerOfBodyAndHeaderDelayWins(t *testing.T) {
	tests := []struct {
		name        string
		bodySeconds int
		header      time.Duration
		want        time.Duration
	}{
		{name: "body longer", bodySeconds: 45, header: 10 * time.Second, want: 45 * time.Second},
		{name: "header longer", bodySeconds: 10, header: 45 * time.Second, want: 45 * time.Second},
		{name: "both shorter than backoff", bodySeconds: 1, header: time.Second, want: fetchErrorBackoff(1)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			limited := &client.APIError{
				Status:            http.StatusTooManyRequests,
				ErrorCode:         apitypes.ErrCodeRateLimited,
				Message:           "rate limited",
				RetryAfterSeconds: tc.bodySeconds,
				RetryAfterHeader:  tc.header,
			}
			assert.Equal(t, tc.want, progressRetryWait(limited, 1))
		})
	}
}

// A watch of an apply the server has no record of ends at once, with no retry,
// on the CLI's own not-found sentence. The sentence names the status command
// under the name this run was invoked as, here a host binary that wraps the
// CLI, whatever command the server's own wording points at.
func TestWatchOfAnUnknownApplyNamesTheRenamedStatusCommand(t *testing.T) {
	previous := cliname.Name()
	cliname.Set("acme schemabot")
	t.Cleanup(func() { cliname.Set(previous) })
	poller, waits := proxiedProgressPoller(t, proxyResponse{
		status: http.StatusNotFound,
		body:   `{"error":"no schema change found for apply \"` + scriptedApplyID + `\" on this server; check the ID against the applies schemabot status lists","error_code":"not_found"}`,
	})

	var err error
	captureOutput(t, func() { err = watchApplyProgressLog(poller, time.Hour) })

	require.Error(t, err)
	message, spoken := usermsg.Of(err)
	require.True(t, spoken, "the not-found answer is SchemaBot's own sentence: %v", err)
	assert.Equal(t, `no schema change found for apply "`+scriptedApplyID+`" on this server; check the ID against the applies acme schemabot status lists.`, message)
	assert.Empty(t, *waits, "an apply the server does not know is not retried")
}
