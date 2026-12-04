package commands

import (
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/cmd/internal/termui"
)

// newTestInitProgress is a progress display without color whose clock the
// test moves by hand.
func newTestInitProgress(heading string, color bool) (*initProgress, *time.Time) {
	clock := time.Date(2026, 12, 5, 9, 0, 0, 0, time.UTC)
	m := newInitProgress(heading, termui.New(io.Discard, color), func() {})
	m.now = func() time.Time { return clock }
	return m, &clock
}

// The line under a step shows how far its download has come, with a bar
// when the size is known, and goes away when the next step starts.
func TestInitProgressShowsADetailUnderTheCurrentStepOnly(t *testing.T) {
	m, _ := newTestInitProgress("sample database", false)
	m.Update(initStageMsg("Downloading ghcr.io/acme/app:1.0"))
	m.Update(initDetailMsg{text: "1.1 GiB of 2.4 GiB · 45%", fraction: 0.45})
	m.shown = 0.45
	view := trimLineEnds(m.View())
	assert.Contains(t, view, "Downloading ghcr.io/acme/app:1.0\n    └ ━━━━━━━━━─────────── 1.1 GiB of 2.4 GiB · 45%")

	m.Update(initStageMsg("Starting your sample cluster"))
	view = trimLineEnds(m.View())
	assert.NotContains(t, view, "45%")
	assert.Contains(t, view, "✓ Downloading ghcr.io/acme/app:1.0")
}

// A detail without a known size has no bar, only its text.
func TestInitProgressDetailWithoutASizeHasNoBar(t *testing.T) {
	m, _ := newTestInitProgress("sample database", false)
	m.Update(initStageMsg("Downloading ghcr.io/acme/app:1.0"))
	m.Update(initDetailMsg{text: "512 MiB downloaded · 2 of 5 layers", fraction: -1})
	view := trimLineEnds(m.View())
	assert.Contains(t, view, "    └ 512 MiB downloaded · 2 of 5 layers\n")
	assert.NotContains(t, view, "─")
}

// The bar glides toward each reported fraction over a few ticks rather than
// jumping to it.
func TestInitProgressBarEasesTowardTheReportedFraction(t *testing.T) {
	m, _ := newTestInitProgress("sample database", false)
	m.Update(initStageMsg("Downloading ghcr.io/acme/app:1.0"))
	m.Update(initDetailMsg{text: "half", fraction: 0.5})
	m.Update(initTickMsg{})
	assert.InDelta(t, 0.125, m.shown, 0.001, "one tick moves a quarter of the way")
	for range 40 {
		m.Update(initTickMsg{})
	}
	assert.InDelta(t, 0.5, m.shown, 0.001)
}

// Each finished step shows how long it took against the right edge, and the
// running step shows its time once it has run for a second. The trailing
// ellipsis of a step's message goes, since the spinner says it is under way.
func TestInitProgressShowsEachStepsTime(t *testing.T) {
	m, clock := newTestInitProgress("connect and verify", false)
	m.Update(initStageMsg("Checking Docker..."))
	*clock = clock.Add(10 * time.Millisecond)
	m.Update(initStageMsg("Setting up your database connection..."))
	*clock = clock.Add(300 * time.Millisecond)
	m.Update(initStageMsg("Starting SchemaBot..."))
	view := trimLineEnds(m.View())
	assert.Regexp(t, `✓ Checking Docker\n`, view, "a step that took no measurable time shows no time")
	assert.Contains(t, view, "✓ Setting up your database connection")
	assert.NotContains(t, view, "connection...")
	assert.Contains(t, view, "0.3s\n")
	assert.Regexp(t, `⠋ Starting SchemaBot\n`, view, "a step under a second shows no time yet")

	*clock = clock.Add(12 * time.Second)
	view = trimLineEnds(m.View())
	assert.Regexp(t, `⠋ Starting SchemaBot +12s\n`, view)

	lines := strings.Split(view, "\n")
	var timed []string
	for _, line := range lines {
		if strings.HasSuffix(line, "s") && (strings.Contains(line, "✓") || strings.Contains(line, "⠋")) {
			timed = append(timed, line)
		}
	}
	require.Len(t, timed, 2)
	assert.Equal(t, len([]rune(timed[0])), len([]rune(timed[1])), "times line up on the right edge:\n%s", view)
}

// A title wider than the screen is cut with an ellipsis, so the time stays on
// the same line.
func TestInitProgressCutsALongStepTitle(t *testing.T) {
	m, _ := newTestInitProgress("sample database", false)
	m.Update(tea.WindowSizeMsg{Width: 40, Height: 24})
	m.Update(initStageMsg("Downloading ghcr.io/acme/a-very-long-image-name-that-does-not-fit:1.0"))
	for line := range strings.SplitSeq(trimLineEnds(m.View()), "\n") {
		assert.LessOrEqual(t, len([]rune(line)), 40, "line %q is wider than the screen", line)
	}
	assert.Contains(t, m.View(), "…")
}

// What stays on the screen when setup ends is every step with its time, the
// last one marked by how setup ended: done, failed, or stopped by the
// operator.
func TestInitProgressSettlesOnHowSetupEnded(t *testing.T) {
	for _, tc := range []struct {
		name     string
		stopping bool
		err      error
		want     string
	}{
		{name: "done", want: "✓ Reading your live schema"},
		{name: "failed", err: errors.New("boom"), want: "✗ Reading your live schema"},
		{name: "stopped", stopping: true, err: errors.New("cancelled"), want: "■ Reading your live schema"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, clock := newTestInitProgress("connect and verify", false)
			m.Update(initStageMsg("Starting SchemaBot..."))
			*clock = clock.Add(2 * time.Second)
			m.Update(initStageMsg("Reading your live schema..."))
			*clock = clock.Add(1500 * time.Millisecond)
			m.stopping = tc.stopping
			m.Update(initFinishedMsg{err: tc.err})
			view := trimLineEnds(m.View())
			assert.Contains(t, view, "SchemaBot  /  connect and verify")
			assert.Regexp(t, `✓ Starting SchemaBot +2\.0s\n`, view)
			assert.Contains(t, view, tc.want)
			assert.Contains(t, view, "1.5s\n")
			assert.NotContains(t, view, "esc", "the key hints go once setup ends")
		})
	}
}

// A setup that ends before its first step leaves nothing on the screen.
func TestInitProgressWithNoStepsSettlesOnNothing(t *testing.T) {
	m, _ := newTestInitProgress("connect and verify", false)
	m.Update(initFinishedMsg{err: errors.New("cancelled")})
	assert.Empty(t, m.View())
}

// Without color the display is plain text: no escape sequence reaches a
// terminal that cannot show it, and nothing shimmers.
func TestInitProgressWithoutColorIsPlainText(t *testing.T) {
	m, _ := newTestInitProgress("connect and verify", false)
	m.Update(initStageMsg("Reading your live schema..."))
	m.Update(initDetailMsg{text: "half", fraction: 0.5})
	for range 5 {
		m.Update(initTickMsg{})
	}
	assert.NotContains(t, m.View(), "\x1b[")
}

// With color the running step shimmers, and the text under the escapes is
// the step's title unchanged.
func TestInitProgressShimmersTheRunningStep(t *testing.T) {
	m, _ := newTestInitProgress("connect and verify", true)
	m.Update(initStageMsg("Reading your live schema..."))
	first := m.View()
	for range 8 {
		m.Update(initTickMsg{})
	}
	assert.NotEqual(t, first, m.View(), "the running step moves between ticks")
	assert.Contains(t, stripANSI(m.View()), "Reading your live schema")
}

// The cancel key stops the setup, and the display waits for setup to finish
// cleaning up before it closes.
func TestInitProgressCancelKeyShowsStopping(t *testing.T) {
	cancelled := false
	m, _ := newTestInitProgress("connect and verify", false)
	m.cancel = func() { cancelled = true }
	m.Update(initStageMsg("Reading your live schema..."))
	_, cmd := m.Update(tea.KeyMsg{Type: tea.KeyEsc})
	require.True(t, cancelled)
	require.Nil(t, cmd)
	assert.Contains(t, m.View(), "Stopping. Setup finishes cleaning up first.")
}
