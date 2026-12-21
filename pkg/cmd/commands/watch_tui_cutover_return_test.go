package commands

import (
	"errors"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/internal/usermsg"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// watchAtNextCutover is a watcher that asked for a cutover, saw it run, and now
// polls the apply waiting for cutover again, as a rollout that runs one cutover
// per command does between its deployments. It also returns how many cutovers
// the watcher has asked the server for.
func watchAtNextCutover(t *testing.T) (WatchModel, *int) {
	t.Helper()
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	requests := 0
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		requests++
		return &apitypes.ControlResponse{Accepted: true}, nil
	}

	m := pressEnter(t, waitingWatchModel(state.Apply.WaitingForCutover))
	require.Equal(t, 1, requests)

	// Polls that still show the state the key was pressed in leave the
	// watcher waiting for the cutover to begin, so Enter is not sent twice.
	updated, _ := m.Update(progressMsg{state: state.Apply.WaitingForCutover})
	m = updated.(WatchModel)
	require.True(t, m.cuttingOver())
	_, cmd := m.Update(keyEnter)
	require.Nil(t, cmd, "a second Enter before a poll shows the cutover is ignored")

	updated, _ = m.Update(progressMsg{state: state.Apply.CuttingOver})
	m = updated.(WatchModel)
	require.True(t, m.cuttingOver())

	updated, _ = m.Update(progressMsg{state: state.Apply.WaitingForCutover})
	return updated.(WatchModel), &requests
}

// After one deployment's cutover runs and the apply returns to waiting for
// cutover, the watcher offers the next cutover again: it stops showing the
// cutover in progress, offers the stop key, and lets Enter ask for the next.
func TestWatchModel_ReturnToWaitingForCutoverAcceptsTheNextCutover(t *testing.T) {
	m, requests := watchAtNextCutover(t)

	assert.False(t, m.cutoverTriggered)
	assert.False(t, m.cuttingOver())
	assert.True(t, m.stopKeyAvailable())
	view := m.View().Content
	assert.NotContains(t, view, "Cutover triggered, waiting for completion")
	assert.NotContains(t, view, cutoverInProgressFooter)
	assert.Contains(t, view, "Press Enter to proceed with cutover")

	m = pressEnter(t, m)
	assert.Equal(t, 2, *requests)
	assert.True(t, m.cutoverTriggered)
}

// Once the apply is waiting for cutover again, Esc and Ctrl-C detach and the
// stop key stops, as they do before any cutover has been asked for.
func TestWatchModel_ReturnToWaitingForCutoverRestoresDetachAndStop(t *testing.T) {
	for _, key := range []tea.KeyPressMsg{keyEsc, keyCtrlC} {
		t.Run(key.String(), func(t *testing.T) {
			m, _ := watchAtNextCutover(t)

			updated, cmd := m.Update(key)

			assert.True(t, updated.(WatchModel).detached)
			assert.IsType(t, tea.QuitMsg{}, cmd())
		})
	}

	t.Run("stop key", func(t *testing.T) {
		m, _ := watchAtNextCutover(t)

		updated, cmd := m.Update(typed("s"))

		assert.True(t, updated.(WatchModel).stopTriggered)
		assert.NotNil(t, cmd)
	})
}

// pollRollout feeds the watcher one poll of a two-deployment rollout started
// with --defer-cutover, with its cutover request at request, or none when
// request is empty.
func pollRollout(m WatchModel, us, eu string, request storage.ControlRequestStatus) WatchModel {
	progress := twoDeploymentRollout(state.Apply.WaitingForCutover, us, eu)
	if request != "" {
		progress = withCutoverRequest(progress, request)
	}
	updated, _ := m.Update(parseProgressResult(progress))
	return updated.(WatchModel)
}

// A deployment's cutover can start and finish between two polls, so every
// poll shows the apply waiting for cutover. The watcher still tells that us's
// cutover ran, because eu is now the deployment next, and takes Enter, Esc
// and the stop key again. Polls where the request was only accepted, and us
// is still next, keep the watcher waiting for it.
func TestWatchModel_CutoverBetweenPollsAcceptsTheNextCutover(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	requests := 0
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		requests++
		return &apitypes.ControlResponse{Accepted: true}, nil
	}
	waiting, completed := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.Completed
	m := pollRollout(waitingWatchModel(state.Apply.WaitingForCutover), waiting, waiting, "")
	m = pressEnter(t, m)

	m = pollRollout(m, waiting, waiting, storage.ControlRequestCompleted)
	require.True(t, m.cuttingOver(), "an accepted cutover that has not run keeps the watcher waiting for it")

	m = pollRollout(m, completed, waiting, storage.ControlRequestCompleted)
	assert.False(t, m.cuttingOver())
	assert.True(t, m.stopKeyAvailable())
	updated, cmd := m.Update(keyEsc)
	assert.True(t, updated.(WatchModel).detached)
	assert.IsType(t, tea.QuitMsg{}, cmd())

	pressEnter(t, m)
	assert.Equal(t, 2, requests, "Enter asks for eu's cutover")
}

// A cutover the apply refused leaves it waiting for cutover with the request
// failed. The watcher shows why and takes Enter again.
func TestWatchModel_RefusedCutoverShowsWhyAndCanBeRetried(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		return &apitypes.ControlResponse{Accepted: true}, nil
	}
	waiting := state.ApplyOperation.WaitingForCutover
	m := pollRollout(waitingWatchModel(state.Apply.WaitingForCutover), waiting, waiting, "")
	m = pressEnter(t, m)
	m = pollRollout(m, waiting, waiting, storage.ControlRequestPending)

	refused := twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting)
	refused.ControlRequests = []apitypes.ControlRequestOutcome{{
		Operation:    string(storage.ControlOperationCutover),
		Status:       string(storage.ControlRequestFailed),
		Revision:     1,
		ErrorMessage: "a replica is lagging.",
	}}
	updated, _ := m.Update(parseProgressResult(refused))
	m = updated.(WatchModel)

	assert.False(t, m.cuttingOver())
	assert.Contains(t, stripANSI(m.View().Content), "✗ The cutover request failed. A replica is lagging. Press Enter to try again.")
	pressEnter(t, m)
}

// The apply is stored as cutting over while it sends the cutover to the
// schema change, and goes back to waiting for cutover if the cutover is
// refused. A poll that lands in between does not lose the request: the next
// poll still shows why the cutover request failed.
func TestWatchModel_RefusalAfterACuttingOverPollShowsWhy(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		return &apitypes.ControlResponse{Accepted: true}, nil
	}
	waiting, cutting := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.CuttingOver
	m := pollRollout(waitingWatchModel(state.Apply.WaitingForCutover), waiting, waiting, "")
	m = pressEnter(t, m)
	m = pollRollout(m, waiting, waiting, storage.ControlRequestPending)

	updated, _ := m.Update(parseProgressResult(withCutoverRequest(twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting), storage.ControlRequestPending)))
	m = updated.(WatchModel)
	refused := withFailedCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting), 1, "the cutover was refused: a replica is lagging.")
	updated, _ = m.Update(parseProgressResult(refused))
	m = updated.(WatchModel)

	assert.False(t, m.cuttingOver())
	assert.Contains(t, stripANSI(m.View().Content), "✗ The cutover request failed. The cutover was refused: a replica is lagging. Press Enter to try again.")
}

// Once the requested cutover has run and the rollout stops at the next
// deployment's review gate, the watcher is done with that request. A cutover
// another operator asks for later, and the apply refuses, is not reported as
// this watcher's.
func TestWatchModel_AnotherOperatorsLaterRefusalAfterADeployGateIsNotThisCutovers(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		return &apitypes.ControlResponse{Accepted: true}, nil
	}
	waiting, cutting, completed := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.CuttingOver, state.ApplyOperation.Completed
	poll := func(m WatchModel, progress *apitypes.ProgressResponse) WatchModel {
		updated, _ := m.Update(parseProgressResult(progress))
		return updated.(WatchModel)
	}
	m := pollRollout(waitingWatchModel(state.Apply.WaitingForCutover), waiting, waiting, "")
	m = pressEnter(t, m)
	m = poll(m, withCutoverRequest(twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting), storage.ControlRequestPending))
	m = poll(m, withCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForDeploy, completed, state.ApplyOperation.WaitingForDeploy), storage.ControlRequestCompleted))

	laterRequest := withCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, completed, waiting), storage.ControlRequestPending)
	laterRequest.ControlRequests[0].Revision = 2
	m = poll(m, laterRequest)
	m = poll(m, withFailedCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, completed, waiting), 2, "a replica is lagging"))

	assert.Empty(t, m.changeGateAnswer)
	assert.NotContains(t, stripANSI(m.View().Content), "a replica is lagging")
}

// A failed request is a refusal only once the apply is back to waiting for
// cutover. A poll that shows one while the apply is still cutting over leaves
// the footer without a refusal, as the schemabot cutover watch does.
func TestWatchModel_FailedRequestWhileCuttingOverIsNotARefusal(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		return &apitypes.ControlResponse{Accepted: true}, nil
	}
	waiting, cutting := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.CuttingOver
	m := pollRollout(waitingWatchModel(state.Apply.WaitingForCutover), waiting, waiting, "")
	m = pressEnter(t, m)

	updated, _ := m.Update(parseProgressResult(withFailedCutoverRequest(twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting), 1, "a replica is lagging")))
	m = updated.(WatchModel)

	assert.Empty(t, m.changeGateAnswer)
	assert.NotContains(t, stripANSI(m.View().Content), "a replica is lagging")
}

// A cutover whose call fails at Enter never tells the watcher which request
// is its own. A request another operator sends later, and the apply refuses,
// is not reported as this watcher's, and the footer keeps the answer to the
// watcher's own Enter.
func TestWatchModel_AnotherOperatorsRefusalAfterAFailedEnterIsNotThisCutovers(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		return nil, errors.New("connection reset")
	}
	waiting := state.ApplyOperation.WaitingForCutover
	poll := func(m WatchModel, progress *apitypes.ProgressResponse) WatchModel {
		updated, _ := m.Update(parseProgressResult(progress))
		return updated.(WatchModel)
	}
	m := pollRollout(waitingWatchModel(state.Apply.WaitingForCutover), waiting, waiting, "")
	m = pressEnter(t, m)
	require.NotEmpty(t, m.errorMsg, "the failed call is reported")

	m = poll(m, withCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting), storage.ControlRequestPending))
	m = poll(m, withFailedCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting), 1, "a replica is lagging"))

	assert.Empty(t, m.changeGateAnswer)
	assert.NotContains(t, stripANSI(m.View().Content), "a replica is lagging")
}

// A refusal ends the watcher's following of its request. When the apply later
// leaves waiting for cutover and comes back to it, with no cutover asked for
// in between, the footer does not show the old refusal again.
func TestWatchModel_RefusalIsNotShownAgainAfterTheApplyReturnsToWaiting(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		return &apitypes.ControlResponse{Accepted: true}, nil
	}
	waiting, cutting := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.CuttingOver
	poll := func(m WatchModel, progress *apitypes.ProgressResponse) WatchModel {
		updated, _ := m.Update(parseProgressResult(progress))
		return updated.(WatchModel)
	}
	m := pollRollout(waitingWatchModel(state.Apply.WaitingForCutover), waiting, waiting, "")
	m = pressEnter(t, m)
	m = poll(m, withCutoverRequest(twoDeploymentRollout(state.Apply.CuttingOver, cutting, waiting), storage.ControlRequestPending))
	refused := withFailedCutoverRequest(twoDeploymentRollout(state.Apply.WaitingForCutover, waiting, waiting), 1, "a replica is lagging")
	m = poll(m, refused)
	require.NotEmpty(t, m.changeGateAnswer, "the refusal is shown once")

	m = poll(m, withFailedCutoverRequest(twoDeploymentRollout(state.Apply.Stopped, waiting, waiting), 1, "a replica is lagging"))
	require.Empty(t, m.changeGateAnswer, "a stopped apply clears the footer")
	m = poll(m, refused)

	assert.Empty(t, m.changeGateAnswer, "the earlier refusal is not shown again")
}

// A failed request whose reason is empty still says the request failed and
// what to do next, on both surfaces.
func TestCutoverRequestFailedWithoutAReasonKeepsTheLeadIn(t *testing.T) {
	assert.Equal(t, "✗ The cutover request failed", cutoverRequestFailed("✗ The cutover request failed", ""))
	assert.Equal(t, "✗ The cutover request failed", cutoverRequestFailed("✗ The cutover request failed", " . "))

	message, ok := usermsg.Of(failedCutoverRequest("", "schemabot cutover apply-1 -e staging"))
	require.True(t, ok)
	assert.Equal(t, "cutover request failed. To try again, run 'schemabot cutover apply-1 -e staging'.", message)
}
