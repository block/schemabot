package termui

import (
	"io"
	"regexp"
	"strings"
	"testing"
	"time"

	"charm.land/lipgloss/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var ansi = regexp.MustCompile(`\x1b\[[0-9;]*m`)

func TestElapsed(t *testing.T) {
	for d, want := range map[time.Duration]string{
		0:                       "0.0s",
		340 * time.Millisecond:  "0.3s",
		9940 * time.Millisecond: "9.9s",
		12 * time.Second:        "12s",
		59 * time.Second:        "59s",
		61 * time.Second:        "1m 01s",
		12*time.Minute + 5e9:    "12m 05s",
	} {
		assert.Equal(t, want, Elapsed(d), "%s", d)
	}
}

// Without color every helper returns its text with no escapes, so a pipe or
// NO_COLOR gets plain text.
func TestWithoutColorEverythingIsPlain(t *testing.T) {
	s := New(io.Discard, false)
	assert.Equal(t, "SchemaBot  /  sample database", s.Brand("sample database"))
	assert.Equal(t, "enter continue · esc cancel", s.Keys("enter", "continue", "esc", "cancel"))
	for frame := range 40 {
		assert.Equal(t, "Reading your live schema", s.Shimmer("Reading your live schema", frame))
	}
}

// The shimmer's band crosses the line and then rests: every frame keeps the
// text, and the coloring changes from frame to frame while the band passes.
func TestShimmerMovesAcrossTheText(t *testing.T) {
	s := New(io.Discard, true)
	line := "Reading your live schema"
	seen := map[string]bool{}
	for frame := range len(line) + 2*shimmerWidth {
		out := s.Shimmer(line, frame)
		assert.Equal(t, line, ansi.ReplaceAllString(out, ""))
		seen[out] = true
	}
	assert.Greater(t, len(seen), len(line)/2, "the band moves")
}

func TestBlendEnds(t *testing.T) {
	from, to := parseHex("#000000"), parseHex("#FFFFFF")
	assert.Equal(t, "#000000", blend(from, to, 0).hex())
	assert.Equal(t, "#FFFFFF", blend(from, to, 1).hex())
	assert.Equal(t, "#808080", blend(from, to, 0.5).hex())
}

func TestSpinnerCycles(t *testing.T) {
	assert.Equal(t, Spinner(0), Spinner(1), "the spinner turns once every SpinnerSlowdown ticks")
	assert.NotEqual(t, Spinner(0), Spinner(SpinnerSlowdown))
	assert.Equal(t, Spinner(0), Spinner(10*SpinnerSlowdown))
}

// Plain styles carry no foreground color, since rendering an adaptive color
// asks the terminal for its background even when the output is plain.
func TestPlainStylesHaveNoColor(t *testing.T) {
	s := New(io.Discard, false)
	for _, style := range []lipgloss.Style{s.Accent, s.Success, s.Warning, s.Danger, s.Muted, s.Violet, s.Pink, s.Sky, s.Slate} {
		assert.Equal(t, lipgloss.NoColor{}, style.GetForeground())
	}
}

// Text written through a colorless stream's writer is plain byte for byte:
// bold and resets are stripped along with color.
func TestWriterWithoutColorStripsEveryEscape(t *testing.T) {
	s := New(io.Discard, false)
	var b strings.Builder
	_, err := io.WriteString(s.Writer(&b), s.Success.Bold(true).Render("✓ connected")+" "+lipgloss.NewStyle().Foreground(lipgloss.Color("#FF0000")).Render("red"))
	require.NoError(t, err)
	assert.Equal(t, "✓ connected red", b.String())
}

// The logo is five lines of drawing with the name and the task beside it.
// Without color the drawing cannot be seen, so it is the one-line heading.
// The animated heading reads the same as Brand, and its colors move with
// the frame and come round again after a full cycle. Without color it is
// the plain heading.
func TestAnimatedBrand(t *testing.T) {
	plain := New(io.Discard, false)
	assert.Equal(t, plain.Brand("connect"), plain.AnimatedBrand("connect", 7))

	s := New(io.Discard, true)
	assert.Equal(t, "SchemaBot  /  connect", ansi.ReplaceAllString(s.AnimatedBrand("connect", 0), ""))
	assert.NotEqual(t, s.AnimatedBrand("connect", 0), s.AnimatedBrand("connect", brandCycleTicks/4), "the colors move")
	assert.Equal(t, s.AnimatedBrand("connect", 3), s.AnimatedBrand("connect", 3+brandCycleTicks), "the cycle comes round")
}

// The running marker turns its color through the palette and keeps its
// glyph; without color it is the fixed marker.
func TestRunningMarker(t *testing.T) {
	assert.Equal(t, GlyphRunning, New(io.Discard, false).Running(7))
	s := New(io.Discard, true)
	assert.Equal(t, Spinner(0), ansi.ReplaceAllString(s.Running(0), ""))
	later := 2 * spinnerHueTicks
	colorOf := func(frame int) string { return strings.Replace(s.Running(frame), Spinner(frame), "", 1) }
	assert.NotEqual(t, colorOf(0), colorOf(later), "the color moves on")
}

// The bar fills its share of the cells, with or without color.
func TestBar(t *testing.T) {
	assert.Equal(t, "━━━━━━─────", New(io.Discard, false).Bar(0.55, 11))
	assert.Equal(t, "━━━━━━─────", ansi.ReplaceAllString(New(io.Discard, true).Bar(0.55, 11), ""))
	assert.Equal(t, "───", New(io.Discard, false).Bar(-1, 3))
}
