package commands

import (
	"io"
	"strings"
	"testing"

	tea "charm.land/bubbletea/v2"
	"github.com/block/schemabot/pkg/cmd/internal/termui"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// At every terminal height the wizard's first screen fits the terminal and
// keeps the selected engine in view as the operator moves between engines,
// even when the screen scrolls.
func TestInitWizardKeepsTheSelectedEngineInView(t *testing.T) {
	selected := map[string]string{"mysql": "› MySQL", "postgres": "› PostgreSQL"}
	for height := 8; height <= 40; height++ {
		m := newInitWizard(&InitCmd{}, "default", io.Discard)
		m.styles = termui.New(io.Discard, true)
		m.Update(tea.WindowSizeMsg{Width: 80, Height: height})

		for range 3 {
			view := stripANSI(m.View().Content)
			assert.LessOrEqual(t, len(strings.Split(view, "\n")), height, "height %d: the screen fits the terminal", height)
			assert.Contains(t, view, selected[m.fields[0].value], "height %d: the selected engine is in view", height)
			m.Update(keyDown)
		}
	}
}

// The heading's gradient moves while a screen waits on the operator, and
// stops once the screen has closed, so a finished program schedules nothing.
func TestInitScreensAnimateTheHeadingUntilTheyClose(t *testing.T) {
	styles := termui.New(io.Discard, true)

	wizard := newInitWizard(&InitCmd{}, "default", io.Discard)
	wizard.styles = styles
	before := wizard.View().Content
	_, cmd := wizard.Update(initBrandTickMsg{})
	require.NotNil(t, cmd, "the heading keeps moving")
	assert.Equal(t, 1, wizard.frame)
	assert.NotEqual(t, before, wizard.View().Content)
	wizard.Update(keyEsc)
	_, cmd = wizard.Update(initBrandTickMsg{})
	assert.Nil(t, cmd, "a closed wizard stops the animation")

	start := &initStartChoice{styles: styles}
	require.NotNil(t, start.Init())
	_, cmd = start.Update(initBrandTickMsg{})
	require.NotNil(t, cmd)
	assert.Equal(t, 1, start.frame)
	start.Update(keyEnter)
	_, cmd = start.Update(initBrandTickMsg{})
	assert.Nil(t, cmd, "a confirmed choice stops the animation")

	plain := &initStartChoice{styles: termui.New(io.Discard, false)}
	assert.Nil(t, plain.Init(), "without color nothing moves")
}
