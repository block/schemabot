package commands

import (
	"strings"
	"testing"

	"github.com/charmbracelet/bubbles/spinner"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
)

// cancellableIndexBuild is a watcher on a PostgreSQL apply building one index
// concurrently: the one step its engine can only cancel, which throws the
// build's work away.
func cancellableIndexBuild(t *testing.T) WatchModel {
	t.Helper()
	m := WatchModel{
		state:       state.Apply.Running,
		applyID:     "apply-a1b2c3d4e5f6",
		environment: "staging",
		tables:      []templates.TableProgress{{TableName: "big1", Status: state.Task.Running}},
		initialized: true,
		spinner:     spinner.New(),
		engine:      "PostgreSQL",
		buildWork:   apitypes.BuildWork{Operation: "concurrent-index-build", ServerPhase: "building index: scanning table"},
		stepsTotal:  1,
	}
	require.Equal(t, "ESC detach • c cancel", stripANSI(m.formatFooter()))
	return m
}

func pressKey(t *testing.T, m WatchModel, msg tea.KeyMsg) (WatchModel, tea.Cmd) {
	t.Helper()
	next, cmd := m.Update(msg)
	return next.(WatchModel), cmd
}

func runeKey(r rune) tea.KeyMsg { return tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{r}} }

// An operator watching a PostgreSQL index build presses c. A cancel cannot be
// resumed and throws the build's work away, so the first c asks, and only a
// second c sends the cancel.
func TestWatcherAsksBeforeCancelling(t *testing.T) {
	m := cancellableIndexBuild(t)

	asked, cmd := pressKey(t, m, runeKey('c'))
	assert.Nil(t, cmd, "one c sends nothing")
	assert.False(t, asked.stopTriggered)
	assert.Contains(t, stripANSI(asked.View()), cancelConfirmationPrompt)

	cancelled, cmd := pressKey(t, asked, runeKey('c'))
	assert.NotNil(t, cmd, "the second c sends the cancel")
	assert.True(t, cancelled.stopTriggered)
	assert.False(t, cancelled.cancelConfirming)
}

// Any other key answers the question with "keep it running" and does nothing
// else, so a stray Enter cannot start a cutover and Esc does not leave the
// watch the operator was answering.
func TestWatcherKeepsTheApplyRunningOnAnyOtherKey(t *testing.T) {
	for name, msg := range map[string]tea.KeyMsg{
		"x":     runeKey('x'),
		"s":     runeKey('s'),
		"Enter": {Type: tea.KeyEnter},
		"Esc":   {Type: tea.KeyEsc},
	} {
		t.Run(name, func(t *testing.T) {
			asked, _ := pressKey(t, cancellableIndexBuild(t), runeKey('c'))
			kept, cmd := pressKey(t, asked, msg)
			assert.Nil(t, cmd)
			assert.False(t, kept.cancelConfirming)
			assert.False(t, kept.stopTriggered)
			assert.False(t, kept.detached)
			assert.Equal(t, "ESC detach • c cancel", stripANSI(kept.formatFooter()))

			again, cmd := pressKey(t, kept, runeKey('c'))
			assert.Nil(t, cmd, "after keeping it running, c asks again")
			assert.True(t, again.cancelConfirming)
		})
	}
}

// When the apply moves past the point a cancel acts on while the watcher is
// asking, the question is withdrawn, so a late second c sends nothing.
func TestWatcherWithdrawsTheQuestionWhenTheApplyMovesOn(t *testing.T) {
	asked, _ := pressKey(t, cancellableIndexBuild(t), runeKey('c'))
	moved, _ := asked.Update(progressMsg{state: state.Apply.Completed, tables: asked.tables})
	assert.False(t, moved.(WatchModel).cancelConfirming)
	_, cmd := pressKey(t, moved.(WatchModel), runeKey('c'))
	assert.Nil(t, cmd)
}

// A stop parks the apply at its checkpoint and can be started again, so s
// still acts on one press.
func TestWatcherStopsOnOnePress(t *testing.T) {
	m := cancellableIndexBuild(t)
	m.engine = "Spirit"
	m.buildWork = apitypes.BuildWork{}
	stopped, cmd := pressKey(t, m, runeKey('s'))
	assert.NotNil(t, cmd)
	assert.True(t, stopped.stopTriggered)
}

// A cancelled apply's screen names a deploy request only for PlanetScale,
// the one engine that has one.
func TestCancelledNextStepByEngine(t *testing.T) {
	assert.Equal(t, "Start a new apply to make the change.", cancelledNextStep("PostgreSQL"))
	assert.Equal(t, "Start a new apply to make the change.", cancelledNextStep("Spirit"))
	assert.Equal(t, "The deploy request has been cancelled. Start a new apply to make the change.", cancelledNextStep("planetscale"))
}

// An apply that has ended cannot be resumed, so its exit context offers the
// progress command as its status.
func TestEndedExitContextOffersStatus(t *testing.T) {
	assert.Equal(t, "\n  Apply ID:  apply-abc123\n  Status:    schemabot progress apply-abc123 -e production\n\n",
		formatEndedExitContext("apply-abc123", "", "production"))
	assert.Equal(t, "\n  Apply ID:  apply-abc123\n  Resume:    schemabot progress apply-abc123 -e production\n\n",
		formatExitContext("apply-abc123", "", "production"))
}

// The question shows whatever footer the apply's state draws: after a
// PlanetScale deployment was started with Enter, the watcher shows its
// deploying line instead of the key footer, and a rollout whose deployments
// all wait for cutover shows no stop key, yet a second c still cancels in
// both, so the question must be on screen.
func TestWatcherShowsTheQuestionWhateverFooterTheStateDraws(t *testing.T) {
	deploying := cancellableIndexBuild(t)
	deploying.engine = "planetscale"
	deploying.buildWork = apitypes.BuildWork{}
	deploying.deployTriggered = true
	deploying.cancelConfirming = true
	assert.Contains(t, stripANSI(deploying.View()), cancelConfirmationPrompt)

	var rollout strings.Builder
	waiting := cancellableIndexBuild(t)
	waiting.cancelConfirming = true
	waiting.writeMultiDeploymentFooter(&rollout, presentation.Apply{State: state.Apply.WaitingForCutover}, false)
	assert.Contains(t, stripANSI(rollout.String()), cancelConfirmationPrompt)
}

// In a narrow terminal the question wraps rather than being cut, so the
// operator still sees how to answer it.
func TestWatcherWrapsTheQuestionToTheWindow(t *testing.T) {
	m := cancellableIndexBuild(t)
	m.windowWidth = 80
	m.cancelConfirming = true
	footer := stripANSI(m.cancelConfirmationFooter())
	for line := range strings.SplitSeq(strings.TrimSpace(footer), "\n") {
		assert.LessOrEqual(t, len([]rune(line)), 80, line)
	}
	assert.Contains(t, strings.Join(strings.Fields(footer), " "), "Press c again to cancel, or any other key to keep it running.")
}
