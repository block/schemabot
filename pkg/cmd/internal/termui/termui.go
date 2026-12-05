// Package termui holds the look the CLI's interactive screens share: one
// palette, the brand heading, key hints, step glyphs, and the shimmer that
// marks the step that is running. Every style comes from a renderer bound to
// the stream it is written to, so a screen without color is plain text with
// no escapes at all.
package termui

import (
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"
	"github.com/muesli/termenv"

	"github.com/block/schemabot/pkg/ui"
)

// The palette, as light and dark pairs, taken from the SchemaBot logo: teal
// for the database, green for the check, slate for the braces, with violet,
// pink, amber and sky beside them so a screen reads in more than one color.
// The dark values are the ones the gradients blend between on a dark
// background.
var (
	accent  = lipgloss.AdaptiveColor{Light: "#0F766E", Dark: "#2DD4BF"}
	success = lipgloss.AdaptiveColor{Light: "#15803D", Dark: "#4ADE80"}
	warning = lipgloss.AdaptiveColor{Light: "#B45309", Dark: "#FBBF24"}
	danger  = lipgloss.AdaptiveColor{Light: "#B91C1C", Dark: "#F87171"}
	muted   = lipgloss.AdaptiveColor{Light: "#59636E", Dark: "#9DA7B3"}
	text    = lipgloss.AdaptiveColor{Light: "#1F2328", Dark: "#E6EDF3"}
	violet  = lipgloss.AdaptiveColor{Light: "#6D28D9", Dark: "#A78BFA"}
	pink    = lipgloss.AdaptiveColor{Light: "#BE185D", Dark: "#F472B6"}
	sky     = lipgloss.AdaptiveColor{Light: "#0369A1", Dark: "#7DD3FC"}
	slate   = lipgloss.AdaptiveColor{Light: "#64748B", Dark: "#94A3B8"}
)

// spinnerHues are the colors the spinner turns through, one full turn every
// few seconds.
var spinnerHues = []lipgloss.AdaptiveColor{accent, sky, violet, pink}

// Styles is the palette bound to one output stream.
type Styles struct {
	Renderer *lipgloss.Renderer
	// Color is whether the stream takes color. Without it every style
	// renders its text unchanged and nothing moves.
	Color bool
	// dark is whether the background is dark, asked once here so a running
	// screen never queries the terminal while it reads keys.
	dark bool

	Accent  lipgloss.Style
	Success lipgloss.Style
	Warning lipgloss.Style
	Danger  lipgloss.Style
	Muted   lipgloss.Style
	Bold    lipgloss.Style
	// Violet, Pink, Sky and Slate color values and labels, so a screen's
	// facts do not all read as white.
	Violet lipgloss.Style
	Pink   lipgloss.Style
	Sky    lipgloss.Style
	Slate  lipgloss.Style
}

// New binds the palette to out. color says whether out takes color; pass
// ui.SupportsColors for the stream, so NO_COLOR and a redirect turn it off.
func New(out io.Writer, color bool) Styles {
	r := lipgloss.NewRenderer(out)
	switch {
	case !color:
		r.SetColorProfile(termenv.Ascii)
	case r.ColorProfile() == termenv.Ascii:
		// The caller found color allowed (FORCE_COLOR, say) where the
		// renderer saw no terminal, so it gets the widely supported 256
		// colors rather than none.
		r.SetColorProfile(termenv.ANSI256)
	}
	if !color {
		// Plain styles carry no color at all. Rendering an adaptive color,
		// even as plain text, asks the terminal for its background first,
		// and that query can wait seconds for an answer.
		plain := r.NewStyle()
		return Styles{
			Renderer: r, Accent: plain, Success: plain, Warning: plain, Danger: plain, Muted: plain,
			Bold: r.NewStyle().Bold(true), Violet: plain, Pink: plain, Sky: plain, Slate: plain,
		}
	}
	return Styles{
		Renderer: r,
		Color:    true,
		dark:     r.HasDarkBackground(),
		Accent:   r.NewStyle().Foreground(accent),
		Success:  r.NewStyle().Foreground(success),
		Warning:  r.NewStyle().Foreground(warning),
		Danger:   r.NewStyle().Foreground(danger),
		Muted:    r.NewStyle().Foreground(muted),
		Bold:     r.NewStyle().Bold(true),
		Violet:   r.NewStyle().Foreground(violet),
		Pink:     r.NewStyle().Foreground(pink),
		Sky:      r.NewStyle().Foreground(sky),
		Slate:    r.NewStyle().Foreground(slate),
	}
}

// ForOutput binds the palette to out, with color when out is a terminal that
// takes it (see ui.SupportsColors). Anything that is not a file, such as a
// test's buffer, gets plain text.
func ForOutput(out io.Writer) Styles {
	f, ok := out.(*os.File)
	return New(out, ok && ui.SupportsColors(f))
}

// Hints renders a screen's key hints from "key action" phrases such as
// "enter continue" and "shift+tab back": the key, the first word, in the
// bold pink and the action muted.
func (s Styles) Hints(phrases ...string) string {
	var pairs []string
	for _, phrase := range phrases {
		key, action, _ := strings.Cut(phrase, " ")
		pairs = append(pairs, key, action)
	}
	return s.Keys(pairs...)
}

// Brand is the one-line heading of a screen: the product name in the logo's
// teal-to-green gradient, then the task the screen is for.
func (s Styles) Brand(task string) string {
	return s.Gradient("SchemaBot", accent, success, true) + s.Slate.Render("  /  ") + s.Violet.Render(task)
}

// Gradient renders text with its color moving from one palette color to
// another across it. Without color it is the text unchanged.
func (s Styles) Gradient(text string, from, to lipgloss.AdaptiveColor, bold bool) string {
	if !s.Color {
		return text
	}
	runes := []rune(text)
	a, z := s.pick(from), s.pick(to)
	var b strings.Builder
	for i, r := range runes {
		t := 0.0
		if len(runes) > 1 {
			t = float64(i) / float64(len(runes)-1)
		}
		b.WriteString(s.Renderer.NewStyle().Bold(bold).Foreground(lipgloss.Color(blend(a, z, t).hex())).Render(string(r)))
	}
	return b.String()
}

// Bar draws how much of something is done as a run of filled cells, teal to
// violet, over a muted track. Without color it is the same cells, so the bar
// still reads.
func (s Styles) Bar(fraction float64, width int) string {
	filled := int(math.Round(max(0, min(1, fraction)) * float64(width)))
	track := s.Muted.Render(strings.Repeat("─", width-filled))
	if !s.Color {
		return strings.Repeat("━", filled) + track
	}
	a, z := s.pick(accent), s.pick(violet)
	var b strings.Builder
	for i := range filled {
		t := float64(i) / float64(max(1, width-1))
		b.WriteString(s.Renderer.NewStyle().Foreground(lipgloss.Color(blend(a, z, t).hex())).Render("━"))
	}
	return b.String() + track
}

// Keys renders key hints such as "enter", "continue", "esc", "cancel": each
// key in bold pink and its action muted, joined by dots.
func (s Styles) Keys(pairs ...string) string {
	var parts []string
	for i := 0; i+1 < len(pairs); i += 2 {
		parts = append(parts, s.Pink.Bold(true).Render(pairs[i])+" "+s.Muted.Render(pairs[i+1]))
	}
	return strings.Join(parts, s.Muted.Render(" · "))
}

// Step glyphs. Each step settles on one of these when it stops moving.
const (
	GlyphDone    = "✓"
	GlyphFailed  = "✗"
	GlyphStopped = "■"
	GlyphPending = "·"
	// GlyphRunning marks the running step where nothing may move, in place
	// of the spinner.
	GlyphRunning = "›"
)

// Spinner is the frame of the running step's spinner at a tick count.
func Spinner(frame int) string {
	frames := []string{"⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"}
	return frames[(frame/SpinnerSlowdown)%len(frames)]
}

// spinnerHueTicks is how many ticks the spinner takes to move from one hue
// to the next.
const spinnerHueTicks = 25

// Running is the marker of the step that is running: the spinner, its color
// turning slowly through the palette. Without color it is GlyphRunning,
// which stands still.
func (s Styles) Running(frame int) string {
	if !s.Color {
		return GlyphRunning
	}
	step := frame / spinnerHueTicks
	from := spinnerHues[step%len(spinnerHues)]
	to := spinnerHues[(step+1)%len(spinnerHues)]
	t := float64(frame%spinnerHueTicks) / spinnerHueTicks
	color := blend(s.pick(from), s.pick(to), t)
	return s.Renderer.NewStyle().Bold(true).Foreground(lipgloss.Color(color.hex())).Render(Spinner(frame))
}

// TickInterval is how often a screen with a running step redraws. The
// shimmer moves one column a tick, and the spinner one frame every
// SpinnerSlowdown ticks.
const (
	TickInterval    = 40 * time.Millisecond
	SpinnerSlowdown = 2
)

// shimmerWidth is how many columns the bright band spans on each side of its
// center, and shimmerRest how many ticks the line rests between passes.
const (
	shimmerWidth = 5
	shimmerRest  = 18
)

// Shimmer renders text with a bright band passing across it, left to right,
// one column a tick, then a short rest. It is how a screen shows which line
// is being worked on. Without color it is the text unchanged.
func (s Styles) Shimmer(line string, frame int) string {
	if !s.Color {
		return line
	}
	runes := []rune(line)
	cycle := len(runes) + 2*shimmerWidth + shimmerRest
	center := frame%cycle - shimmerWidth
	// The band is the text color tinted with the accent, so it reads as
	// light passing over the line.
	base, peak := s.pick(muted), blend(s.pick(text), s.pick(accent), 0.45)
	var b strings.Builder
	for i, r := range runes {
		distance := math.Abs(float64(i - center))
		t := 0.0
		if distance < shimmerWidth {
			// A cosine falloff, so the band has no hard edge.
			t = (1 + math.Cos(math.Pi*distance/shimmerWidth)) / 2
		}
		b.WriteString(s.Renderer.NewStyle().Foreground(lipgloss.Color(blend(base, peak, t).hex())).Render(string(r)))
	}
	return b.String()
}

// Elapsed is a step's duration as it is shown beside the step: tenths of a
// second under ten seconds, whole seconds under a minute, then minutes and
// seconds.
func Elapsed(d time.Duration) string {
	switch {
	case d < 10*time.Second:
		return fmt.Sprintf("%.1fs", d.Seconds())
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	default:
		return fmt.Sprintf("%dm %02ds", int(d.Minutes()), int(d.Seconds())%60)
	}
}

// pick is the half of a light and dark pair that suits the background.
func (s Styles) pick(c lipgloss.AdaptiveColor) rgb {
	if s.dark {
		return parseHex(c.Dark)
	}
	return parseHex(c.Light)
}

type rgb struct{ r, g, b float64 }

func parseHex(h string) rgb {
	var r, g, b uint8
	if _, err := fmt.Sscanf(h, "#%02x%02x%02x", &r, &g, &b); err != nil {
		panic(fmt.Sprintf("termui: palette color %q is not #rrggbb: %v", h, err))
	}
	return rgb{float64(r), float64(g), float64(b)}
}

func blend(from, to rgb, t float64) rgb {
	return rgb{from.r + (to.r-from.r)*t, from.g + (to.g-from.g)*t, from.b + (to.b-from.b)*t}
}

func (c rgb) hex() string {
	return fmt.Sprintf("#%02X%02X%02X", uint8(math.Round(c.r)), uint8(math.Round(c.g)), uint8(math.Round(c.b)))
}
