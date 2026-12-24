package commands

import (
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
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

// A rollout waiting for a deployment's cutover says in the footer that Enter
// runs it, and names the deployment, where this watcher may send it. A watcher
// that may not send controls says nothing about Enter.
func TestWatchModel_RolloutFooterSaysEnterRunsTheNextCutover(t *testing.T) {
	waiting, completed := state.ApplyOperation.WaitingForCutover, state.ApplyOperation.Completed
	m := pollRollout(waitingWatchModel(state.Apply.WaitingForCutover), completed, waiting, "")
	assert.Contains(t, stripANSI(m.View().Content), "Press Enter to run the cutover for eu\n")

	readOnly := NewWatchModel("https://schemabot.example", "inventory2", "staging", false)
	readOnly = pollRollout(readOnly, completed, waiting, "")
	assert.NotContains(t, stripANSI(readOnly.View().Content), "Press Enter")

	// An apply that runs its own cutovers can be polled while it waits for
	// one. Its footer says SchemaBot runs the cutover, so Enter is not offered.
	progress := twoDeploymentRollout(state.Apply.WaitingForCutover, completed, waiting)
	progress.Options = map[string]string{}
	updated, _ := waitingWatchModel(state.Apply.WaitingForCutover).Update(parseProgressResult(progress))
	automatic := stripANSI(updated.(WatchModel).View().Content)
	assert.NotContains(t, automatic, "Press Enter")
	assert.Contains(t, automatic, "No action is needed.")

	// While the deployments still copy, there is no cutover to run, so Enter
	// is not offered either.
	running := twoDeploymentRollout(state.Apply.Running, state.ApplyOperation.Running, state.ApplyOperation.Running)
	updated, _ = waitingWatchModel(state.Apply.Running).Update(parseProgressResult(running))
	assert.NotContains(t, stripANSI(updated.(WatchModel).View().Content), "Press Enter to run")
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
	assert.Contains(t, stripANSI(m.View().Content), "✗ The cutover request failed: a replica is lagging. Press Enter to try again.")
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
	assert.Contains(t, stripANSI(m.View().Content), "✗ The cutover request failed: the cutover was refused: a replica is lagging. Press Enter to try again.")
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
