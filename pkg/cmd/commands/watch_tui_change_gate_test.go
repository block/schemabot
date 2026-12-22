package commands

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/client"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

func freezeRefusedAPIError() *client.APIError {
	return &client.APIError{
		Status:    http.StatusConflict,
		ErrorCode: apitypes.ErrCodeChangeGateRefused,
		Message:   "staging is frozen",
		Blockers:  []apitypes.ChangeGateBlocker{{Gate: "freeze", ID: "freeze-abc", Reason: "SEV-1234 payments latency"}},
	}
}

// waitingWatchModel is a watcher with control keys on, parked in s.
func waitingWatchModel(s string) WatchModel {
	m := NewWatchModel("https://schemabot.example", "inventory2", "staging", true)
	m.applyID = "apply-abc123"
	m.state = s
	m.initialized = true
	return m
}

// pressEnter presses Enter and runs the command it returns through Update, as
// the program would.
func pressEnter(t *testing.T, m WatchModel) WatchModel {
	t.Helper()
	updated, cmd := m.Update(keyEnter)
	require.NotNil(t, cmd, "Enter sent nothing")
	updated, _ = updated.(WatchModel).Update(cmd())
	return updated.(WatchModel)
}

// A freeze refusal of the start key names the exact start command that asks
// for an override, keeps it on screen across polls, and lets Enter try again
// once an approver has approved the request.
func TestWatchModel_FreezeRefusedStartNamesTheOverrideCommand(t *testing.T) {
	original := callStartAPI
	t.Cleanup(func() { callStartAPI = original })
	calls := 0
	callStartAPI = func(_, _, _ string) (*apitypes.StartResponse, error) {
		calls++
		if calls == 1 {
			return nil, freezeRefusedAPIError()
		}
		return &apitypes.StartResponse{Accepted: true, StartedCount: 1}, nil
	}

	m := pressEnter(t, waitingWatchModel(state.Apply.WaitingForDeploy))

	assert.False(t, m.deployTriggered, "a refused start must let Enter try again")
	view := m.View().Content
	assert.Contains(t, view, "staging is frozen. This change did not start.")
	assert.Contains(t, view, "freeze-abc  SEV-1234 payments latency")
	assert.Contains(t, view, `start apply-abc123 -e staging --override "<reason>"`)
	assert.Contains(t, view, changeGateRetryHint)

	// A poll in the same state clears errorMsg but keeps the refusal.
	updated, _ := m.Update(progressMsg{state: state.Apply.WaitingForDeploy})
	m = updated.(WatchModel)
	assert.Contains(t, m.View().Content, `--override "<reason>"`)

	// Enter tries again and clears the refusal while the request is in flight.
	updated, cmd := m.Update(keyEnter)
	m = updated.(WatchModel)
	require.NotNil(t, cmd)
	assert.True(t, m.deployTriggered)
	assert.Empty(t, m.changeGateAnswer)
	result, ok := cmd().(deployResultMsg)
	require.True(t, ok)
	require.NoError(t, result.err)
	assert.Equal(t, 2, calls)
}

// A freeze refusal of the cutover key leaves the watcher out of its cutover
// lock, so the footer shows the refusal rather than a cutover in progress and
// Enter can ask for the cutover again.
func TestWatchModel_FreezeRefusedCutoverCanBeRetried(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	calls := 0
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		calls++
		return nil, freezeRefusedAPIError()
	}

	m := pressEnter(t, waitingWatchModel(state.Apply.WaitingForCutover))

	assert.False(t, m.cutoverTriggered, "a refused cutover did not begin")
	assert.False(t, m.cuttingOver())
	view := m.View().Content
	assert.NotContains(t, view, cutoverInProgressFooter)
	assert.Contains(t, view, "staging is frozen. This cutover did not start.")
	assert.Contains(t, view, `cutover apply-abc123 -e staging --override "<reason>"`)

	m = pressEnter(t, m)
	assert.Equal(t, 2, calls)
}

// The freezes could not be checked, so nothing started: Enter can try again.
func TestWatchModel_ChangeGateUnavailableCutoverCanBeRetried(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		return nil, &client.APIError{Status: http.StatusServiceUnavailable, ErrorCode: apitypes.ErrCodeChangeGateUnavailable}
	}

	m := pressEnter(t, waitingWatchModel(state.Apply.WaitingForCutover))

	assert.False(t, m.cutoverTriggered)
	assert.Contains(t, m.View().Content, "could not check the freezes, so nothing started")
}

// Any other cutover error shows its text and, since the polled state says
// whether the cutover began, does not hold the watcher in its cutover lock.
// The text stays on screen across polls in the same state, until Enter asks
// again.
func TestWatchModel_OtherCutoverErrorShowsTheErrorAndReleasesTheCutoverLock(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		return nil, errors.New("connection reset")
	}

	m := pressEnter(t, waitingWatchModel(state.Apply.WaitingForCutover))
	assert.False(t, m.cutoverTriggered)
	assert.Equal(t, "connection reset", m.errorMsg)

	updated, _ := m.Update(progressMsg{state: state.Apply.WaitingForCutover})
	m = updated.(WatchModel)
	assert.Contains(t, stripANSI(m.View().Content), "✗ The cutover request failed: connection reset. Press Enter to try again.")

	// In a narrow window the error wraps rather than running off the edge, so
	// the next step stays on screen.
	updated, _ = m.Update(tea.WindowSizeMsg{Width: 30, Height: 40})
	assert.Contains(t, stripANSI(updated.(WatchModel).changeGateFooter()), "\nconnection reset. Press Enter\nto try again.")

	// Outside the waiting state the view already draws the error line, so the
	// footer stays empty rather than showing the error twice.
	updated, _ = waitingWatchModel(state.Apply.Running).Update(cutoverResultMsg{err: errors.New("connection reset")})
	running := updated.(WatchModel)
	assert.Equal(t, "connection reset", running.errorMsg)
	assert.Empty(t, running.changeGateAnswer)
}

// The answer to an earlier cutover request can arrive after a later Enter has
// asked for the next one. That late error does not release the later
// request's lock or put its text on screen. The first Enter's own command is
// run late, as the program would run it, so the test fails if Enter stops
// numbering its requests.
func TestWatchModel_LateAnswerToAnEarlierCutoverLeavesTheNextOneLocked(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		return nil, errors.New("connection reset")
	}
	m := waitingWatchModel(state.Apply.WaitingForCutover)
	updated, firstCmd := m.Update(keyEnter) // us; its answer has not arrived
	require.NotNil(t, firstCmd)
	m = updated.(WatchModel)
	updated, _ = m.Update(progressMsg{state: state.Apply.CuttingOver})
	updated, _ = updated.(WatchModel).Update(progressMsg{state: state.Apply.WaitingForCutover})
	updated, _ = updated.(WatchModel).Update(keyEnter) // eu; still pending
	m = updated.(WatchModel)
	require.True(t, m.cutoverTriggered)

	updated, _ = m.Update(firstCmd()) // the late answer to us's request
	m = updated.(WatchModel)

	assert.True(t, m.cutoverTriggered, "eu's request is still pending")
	assert.Empty(t, m.changeGateAnswer)
}

// Once the apply leaves the state the refusal was given in, the refusal no
// longer applies and leaves the screen.
func TestWatchModel_FreezeRefusalClearsWhenTheApplyMovesOn(t *testing.T) {
	m := waitingWatchModel(state.Apply.WaitingForCutover)
	updated, _ := m.Update(cutoverResultMsg{err: freezeRefusedAPIError()})
	m = updated.(WatchModel)
	require.NotEmpty(t, m.changeGateAnswer)

	updated, _ = m.Update(progressMsg{state: state.Apply.CuttingOver})
	m = updated.(WatchModel)
	assert.Empty(t, m.changeGateAnswer)
	assert.NotContains(t, m.View().Content, "is frozen")
}

// A rollout watched in the multi-deployment view shows the refusal too.
func TestWatchModel_MultiDeploymentViewShowsTheFreezeRefusal(t *testing.T) {
	progress := apitypes.ProgressResponse{
		State:       state.Apply.WaitingForCutover,
		ApplyID:     "apply-abc123",
		Database:    "orders",
		Environment: "staging",
		Options:     map[string]string{"defer_cutover": "true"},
		Operations: []*apitypes.ProgressOperationResponse{
			{Deployment: "us-east", Target: "orders-us-east", State: state.ApplyOperation.WaitingForCutover, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
			{Deployment: "eu-west", Target: "orders-eu-west", State: state.ApplyOperation.Running, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
		},
	}
	updated, _ := NewWatchModel("http://localhost:8080", "", "", true).Update(parseProgressResult(&progress))
	updated, _ = updated.(WatchModel).Update(cutoverResultMsg{err: freezeRefusedAPIError()})
	view := updated.(WatchModel).View().Content

	assert.NotContains(t, view, cutoverInProgressFooter)
	assert.Contains(t, view, "staging is frozen. This cutover did not start.")
	assert.Contains(t, view, `cutover apply-abc123 -e staging --override "<reason>"`)
	// As in the single-deployment view, the refusal follows the keys.
	keys := strings.LastIndex(view, "ESC detach")
	require.NotEqual(t, -1, keys)
	assert.Greater(t, strings.Index(view, "staging is frozen"), keys)
}

// A refused start's guidance does not outlive the state it was given in: once
// the apply waits for cutover, Enter asks for a cutover, not a start.
func TestWatchModel_StartRefusalClearsWhenTheApplyWaitsForCutover(t *testing.T) {
	m := waitingWatchModel(state.Apply.WaitingForDeploy)
	updated, _ := m.Update(deployResultMsg{err: freezeRefusedAPIError()})
	m = updated.(WatchModel)
	require.NotEmpty(t, m.changeGateAnswer)

	updated, _ = m.Update(progressMsg{state: state.Apply.WaitingForCutover})
	m = updated.(WatchModel)
	assert.Empty(t, m.changeGateAnswer)
	assert.NotContains(t, m.View().Content, "start apply-abc123")
}

// In an 80-column watch, which cuts wide lines, the override command still
// shows whole on a line of its own.
func TestWatchModel_FreezeRefusalCommandFitsANarrowWatch(t *testing.T) {
	m := waitingWatchModel(state.Apply.WaitingForCutover)
	updated, _ := m.Update(cutoverResultMsg{err: freezeRefusedAPIError()})
	m = updated.(WatchModel)

	var command string
	for _, line := range m.changeGateAnswer {
		if strings.Contains(line, "--override") {
			command = line
		}
	}
	require.NotEmpty(t, command)
	assert.True(t, strings.HasPrefix(strings.TrimSpace(command), "schemabot cutover "), "the command starts its own line: %q", command)
	assert.LessOrEqual(t, len(command), 80)
}

// A poll that spells the refused state another way is the same state, so the
// refusal stays.
func TestWatchModel_FreezeRefusalSurvivesAnotherSpellingOfTheState(t *testing.T) {
	m := waitingWatchModel(state.Apply.WaitingForCutover)
	updated, _ := m.Update(cutoverResultMsg{err: freezeRefusedAPIError()})
	m = updated.(WatchModel)
	require.NotEmpty(t, m.changeGateAnswer)

	updated, _ = m.Update(progressMsg{state: "STATE_" + strings.ToUpper(state.Apply.WaitingForCutover)})
	m = updated.(WatchModel)
	assert.NotEmpty(t, m.changeGateAnswer)
}

// Under the reason override policy the refusal says the command it names runs
// at once, and does not send the watcher to wait for an approver.
func TestWatchModel_FreezeRefusedStartUnderTheReasonPolicy(t *testing.T) {
	original := callStartAPI
	t.Cleanup(func() { callStartAPI = original })
	callStartAPI = func(_, _, _ string) (*apitypes.StartResponse, error) {
		apiErr := freezeRefusedAPIError()
		apiErr.OverrideOnReason = true
		return nil, apiErr
	}

	view := pressEnter(t, waitingWatchModel(state.Apply.WaitingForDeploy)).View().Content

	assert.Contains(t, view, `start apply-abc123 -e staging --override "<reason>"`)
	assert.Contains(t, view, changeGateOnReasonHint)
	assert.NotContains(t, view, "approver")
}

// The watch view of a cancelled apply names each constraint the cancel left,
// from the same progress response the non-watching output reads: the
// single-deployment view without a deployment, the multi-deployment view
// naming the one that holds it.
func TestWatchModel_CancelledApplyNamesLeftConstraints(t *testing.T) {
	left := []apitypes.LeftConstraint{{
		Deployment: "eu-west", Table: "public.users", Name: "users_name_not_null_check",
		Effect:         "rejects writes that break CHECK (name IS NOT NULL)",
		Removal:        `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`,
		StoppedBecause: "apply-2 was created on the same target",
	}}
	single := apitypes.ProgressResponse{State: state.Apply.Cancelled, ApplyID: "apply-abc123", Database: "users", Environment: "staging", LeftConstraints: left}
	updated, _ := NewWatchModel("http://localhost:8080", "", "", true).Update(parseProgressResult(&single))
	view := updated.(WatchModel).View().Content
	assert.Contains(t, view, "Constraint users_name_not_null_check is still on public.users and rejects writes")
	assert.Contains(t, view, "SchemaBot stopped retrying the drop because apply-2 was created on the same target. Drop it with:")
	assert.Contains(t, view, `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`)

	multi := single
	multi.Operations = []*apitypes.ProgressOperationResponse{
		{Deployment: "us-west", Target: "users-us", State: state.ApplyOperation.Cancelled, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
		{Deployment: "eu-west", Target: "users-eu", State: state.ApplyOperation.Cancelled, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
	}
	updated, _ = NewWatchModel("http://localhost:8080", "", "", true).Update(parseProgressResult(&multi))
	view = updated.(WatchModel).View().Content
	assert.Contains(t, view, "Constraint users_name_not_null_check is still on public.users on deployment eu-west and rejects writes")
	assert.Contains(t, view, `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`)
}

// A halt that cancels a sibling's schema change on the same target ends the
// apply failed, and the watcher still names what the cancelled change left,
// on single- and multi-deployment applies.
func TestWatchModel_FailedApplyNamesLeftConstraints(t *testing.T) {
	left := []apitypes.LeftConstraint{{
		Deployment: "eu-west", Table: "public.users", Name: "users_name_not_null_check",
		Effect:   "rejects writes that break CHECK (name IS NOT NULL)",
		Removal:  `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`,
		Retrying: true,
	}}
	single := apitypes.ProgressResponse{State: state.Apply.Failed, ApplyID: "apply-abc123", Database: "users", Environment: "staging", LeftConstraints: left}
	updated, _ := NewWatchModel("http://localhost:8080", "", "", true).Update(parseProgressResult(&single))
	view := updated.(WatchModel).View().Content
	assert.Contains(t, view, "Constraint users_name_not_null_check is still on public.users and rejects writes")
	assert.Contains(t, view, `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`)

	multi := single
	multi.Operations = []*apitypes.ProgressOperationResponse{
		{Deployment: "us-west", Target: "users-us", State: state.ApplyOperation.Failed, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
		{Deployment: "eu-west", Target: "users-eu", State: state.ApplyOperation.Cancelled, CutoverPolicy: storage.CutoverPolicyRolling, OnFailure: storage.OnFailureHalt},
	}
	updated, _ = NewWatchModel("http://localhost:8080", "", "", true).Update(parseProgressResult(&multi))
	view = updated.(WatchModel).View().Content
	assert.Contains(t, view, "Constraint users_name_not_null_check is still on public.users on deployment eu-west and rejects writes")
	assert.Contains(t, view, `ALTER TABLE "public"."users" DROP CONSTRAINT "users_name_not_null_check"`)
}
