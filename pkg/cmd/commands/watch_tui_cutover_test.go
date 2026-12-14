package commands

import (
	"errors"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
	"github.com/block/schemabot/pkg/storage"
)

// barrierPoll is a progress poll of an apply on `us` and `eu` under the barrier
// cutover policy with deferred cutover, in the given apply and member states.
func barrierPoll(applyState, us, eu string) progressMsg {
	return parseProgressResult(&apitypes.ProgressResponse{
		State:       applyState,
		ApplyID:     "apply-abc123",
		Database:    "orders",
		Environment: "staging",
		Engine:      "Spirit",
		Options:     map[string]string{"defer_cutover": "true"},
		Operations: []*apitypes.ProgressOperationResponse{
			{Deployment: "us", Target: "orders-us", State: us, CutoverPolicy: storage.CutoverPolicyBarrier, OnFailure: storage.OnFailureHalt},
			{Deployment: "eu", Target: "orders-eu", State: eu, CutoverPolicy: storage.CutoverPolicyBarrier, OnFailure: storage.OnFailureHalt},
		},
	})
}

// poll runs one progress poll through Update.
func poll(m WatchModel, msg progressMsg) WatchModel {
	updated, _ := m.Update(msg)
	return updated.(WatchModel)
}

// stubCutoverAPI counts cutover requests and accepts each one.
func stubCutoverAPI(t *testing.T) *int {
	t.Helper()
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	calls := 0
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		calls++
		return &apitypes.ControlResponse{Accepted: true}, nil
	}
	return &calls
}

// An operator runs `us`'s cutover from the watcher, sees it run, and once the
// apply waits for `eu`'s cutover, Enter sends that one too. Between the two the
// footer offers the keys again, so the operator can stop or detach.
func TestWatchModel_EnterRunsTheNextDeploymentsCutover(t *testing.T) {
	calls := stubCutoverAPI(t)
	waiting := state.ApplyOperation.WaitingForCutover
	m := poll(NewWatchModel("https://schemabot.example", "", "staging", true), barrierPoll(state.Apply.WaitingForCutover, waiting, waiting))

	m = pressEnter(t, m)
	require.True(t, m.cutoverTriggered)
	assert.Equal(t, "us", m.cutoverRequestedFor)

	m = poll(m, barrierPoll(state.Apply.CuttingOver, state.ApplyOperation.CuttingOver, waiting))
	assert.False(t, m.cutoverTriggered, "the cutover is running, so the polled state now speaks for it")
	assert.True(t, m.cuttingOver())

	m = poll(m, barrierPoll(state.Apply.WaitingForCutover, state.ApplyOperation.Completed, waiting))
	assert.False(t, m.cuttingOver())
	assert.True(t, m.stopKeyAvailable(), "waiting for eu's cutover, the stop key acts again")
	assert.NotContains(t, m.View().Content, cutoverInProgressFooter)

	m = pressEnter(t, m)
	assert.Equal(t, 2, *calls, "Enter sends eu's cutover")
	assert.True(t, m.cutoverTriggered)
	assert.Equal(t, "eu", m.cutoverRequestedFor)
}

// Polls taken before the drive picks the request up still read
// waiting_for_cutover with `us` next, so the watcher keeps saying the cutover
// was triggered and keeps ignoring Esc. A poll naming `eu` next shows `us`'s
// cutover finished between two polls.
func TestWatchModel_CutoverRequestOutlivesPollsTakenBeforeItRuns(t *testing.T) {
	stubCutoverAPI(t)
	waiting := state.ApplyOperation.WaitingForCutover
	m := poll(NewWatchModel("https://schemabot.example", "", "staging", true), barrierPoll(state.Apply.WaitingForCutover, waiting, waiting))
	m = pressEnter(t, m)

	m = poll(m, barrierPoll(state.Apply.WaitingForCutover, waiting, waiting))
	assert.True(t, m.cutoverTriggered)
	assert.Contains(t, m.View().Content, cutoverInProgressFooter)
	updated, cmd := m.Update(keyEsc)
	assert.Nil(t, cmd, "Esc does not detach while the requested cutover is pending")
	assert.False(t, updated.(WatchModel).detached)

	m = poll(m, barrierPoll(state.Apply.WaitingForCutover, state.ApplyOperation.Completed, waiting))
	assert.False(t, m.cutoverTriggered)
}

// A refused cutover request of any kind leaves the polled state to say whether
// a cutover is underway, so Enter can ask again.
func TestWatchModel_RefusedCutoverClearsTheCutoverLock(t *testing.T) {
	original := callCutoverAPI
	t.Cleanup(func() { callCutoverAPI = original })
	callCutoverAPI = func(_, _, _ string) (*apitypes.ControlResponse, error) {
		return nil, errors.New("connection reset")
	}

	m := pressEnter(t, waitingWatchModel(state.Apply.WaitingForCutover))

	assert.False(t, m.cutoverTriggered)
	assert.False(t, m.cuttingOver())
	assert.Equal(t, "connection reset", m.errorMsg)
	assert.NotContains(t, m.View().Content, cutoverInProgressFooter)
}

// Once the requested cutover lands in the revert window, Esc and Ctrl-C detach.
func TestWatchModel_DetachDuringTheRevertWindowAfterACutover(t *testing.T) {
	for _, key := range []tea.KeyPressMsg{keyEsc, keyCtrlC} {
		t.Run(key.String(), func(t *testing.T) {
			stubCutoverAPI(t)
			m := pressEnter(t, waitingWatchModel(state.Apply.WaitingForCutover))
			m = poll(m, progressMsg{state: state.Apply.RevertWindow})

			updated, cmd := m.Update(key)
			require.NotNil(t, cmd)
			assert.Equal(t, tea.Quit(), cmd())
			assert.True(t, updated.(WatchModel).detached)
		})
	}
}
