package commands

import (
	"io"
	"strings"
	"testing"

	"github.com/block/schemabot/pkg/cmd/internal/termui"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An operator runs init in a short terminal and chooses a sample. The engine
// screen is taller with the logo than without it, so in a terminal that fits
// only the shorter screen it opens with the one-line heading: every engine
// stays in view and no row of the logo is cut off at the top.
func TestInitStartChoiceDropsTheLogoOnAShortTerminal(t *testing.T) {
	m := &initStartChoice{styles: termui.New(io.Discard, true)}
	m.Update(tea.KeyMsg{Type: tea.KeyDown})
	m.Update(tea.KeyMsg{Type: tea.KeyEnter})
	require.True(t, m.choosingEngine)

	m.Update(tea.WindowSizeMsg{Width: 80, Height: 40})
	tall := stripANSI(m.View())
	assert.Contains(t, tall, "▀", "a tall terminal shows the logo")

	short := len(strings.Split(m.view(m.styles, m.styles.Brand), "\n"))
	require.Less(t, short, len(strings.Split(tall, "\n")))
	m.Update(tea.WindowSizeMsg{Width: 80, Height: short})
	view := stripANSI(m.View())
	assert.NotContains(t, view, "▀")
	assert.Contains(t, view, "SchemaBot  /  get started")
	for _, engine := range sampleEngines {
		assert.Contains(t, view, engine.label)
	}
	assert.LessOrEqual(t, len(strings.Split(view, "\n")), short, "the screen fits the terminal")
}

// An operator runs init in a terminal too narrow for the logo with the name
// beside it. Both screens open with the one-line heading rather than wrapping
// the name onto a line of its own between the drawing's rows.
func TestInitScreensDropTheLogoOnANarrowTerminal(t *testing.T) {
	styles := termui.New(io.Discard, true)

	// The start screen indents the logo two cells.
	start := &initStartChoice{styles: styles}
	fits := lipgloss.Width(styles.Logo("get started")) + 2
	start.Update(tea.WindowSizeMsg{Width: fits, Height: 40})
	assert.Contains(t, stripANSI(start.View()), "▀")
	start.Update(tea.WindowSizeMsg{Width: fits - 1, Height: 40})
	view := stripANSI(start.View())
	assert.NotContains(t, view, "▀")
	assert.Contains(t, view, "SchemaBot  /  get started")

	// The wizard keeps four cells of the terminal for its margins.
	wizard := newInitWizard(&InitCmd{}, "default", io.Discard)
	wizard.styles = styles
	wizard.renderer = styles.Renderer
	fits = lipgloss.Width(styles.Logo("connect")) + 4
	wizard.Update(tea.WindowSizeMsg{Width: fits, Height: 40})
	assert.Contains(t, stripANSI(wizard.View()), "▀")
	wizard.Update(tea.WindowSizeMsg{Width: fits - 1, Height: 40})
	view = stripANSI(wizard.View())
	assert.NotContains(t, view, "▀")
	assert.Contains(t, view, "SchemaBot  /  connect")
}

// At every terminal height the wizard's first screen fits the terminal, shows
// the logo only when nothing has to scroll, and keeps the selected engine in
// view as the operator moves between engines, even when the screen scrolls.
func TestInitWizardKeepsTheSelectedEngineInView(t *testing.T) {
	selected := map[string]string{"mysql": "› MySQL", "postgres": "› PostgreSQL"}
	for height := 8; height <= 40; height++ {
		m := newInitWizard(&InitCmd{}, "default", io.Discard)
		m.styles = termui.New(io.Discard, true)
		m.renderer = m.styles.Renderer
		m.Update(tea.WindowSizeMsg{Width: 80, Height: height})

		for range 3 {
			view := stripANSI(m.View())
			assert.LessOrEqual(t, len(strings.Split(view, "\n")), height, "height %d: the screen fits the terminal", height)
			if strings.Contains(view, "▀") {
				assert.NotContains(t, view, "pgup/pgdown", "height %d: the logo never makes the screen scroll", height)
			}
			assert.Contains(t, view, selected[m.fields[0].value], "height %d: the selected engine is in view", height)
			m.Update(tea.KeyMsg{Type: tea.KeyDown})
		}
	}
}
