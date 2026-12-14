package commands

import (
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/state"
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
