// Package termui holds the look the CLI's interactive screens share: one
// palette, the brand heading, key hints, step glyphs, and the shimmer that
// marks the step that is running. Every style is bound to the color profile
// of the stream it is written to, so a screen without color is plain text
// with no color escapes at all.
package termui

import (
	"fmt"
	"image/color"
	"io"
	"math"
	"os"
	"strings"
	"sync"
	"time"

	"charm.land/lipgloss/v2"
	"github.com/charmbracelet/colorprofile"

	"github.com/block/schemabot/pkg/ui"
)

// pair is a palette color as its light and dark background halves.
type pair struct{ light, dark string }

// The palette, as light and dark pairs, taken from the SchemaBot logo: teal
// for the database, green for the check, slate for the braces, with violet,
// pink, amber and sky beside them so a screen reads in more than one color.
// The dark values are the ones the gradients blend between on a dark
// background.
var (
	accent  = pair{light: "#0F766E", dark: "#2DD4BF"}
	success = pair{light: "#15803D", dark: "#4ADE80"}
	warning = pair{light: "#B45309", dark: "#FBBF24"}
	danger  = pair{light: "#B91C1C", dark: "#F87171"}
	muted   = pair{light: "#59636E", dark: "#9DA7B3"}
	text    = pair{light: "#1F2328", dark: "#E6EDF3"}
	violet  = pair{light: "#6D28D9", dark: "#A78BFA"}
	pink    = pair{light: "#BE185D", dark: "#F472B6"}
	sky     = pair{light: "#0369A1", dark: "#7DD3FC"}
	slate   = pair{light: "#64748B", dark: "#94A3B8"}
)

// spinnerHues are the colors the spinner turns through, one full turn every
// few seconds.
var spinnerHues = []pair{accent, sky, violet, pink}

// Styles is the palette bound to one output stream.
type Styles struct {
	// Profile is the color profile of the stream. Styles render full color;
	// a screen's program, or Writer, reduces it to this profile on the way
	// out.
	Profile colorprofile.Profile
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
	profile := Profile(out, color)
	if !color {
		// Plain styles carry no color at all, and nothing asks the terminal
		// for its background: that query can wait seconds for an answer.
		plain := lipgloss.NewStyle()
		return Styles{
			Profile: profile, Accent: plain, Success: plain, Warning: plain, Danger: plain, Muted: plain,
			Bold: lipgloss.NewStyle().Bold(true), Violet: plain, Pink: plain, Sky: plain, Slate: plain,
		}
	}
	s := Styles{Profile: profile, Color: true, dark: hasDarkBackground(out)}
	s.Accent = lipgloss.NewStyle().Foreground(s.color(accent))
	s.Success = lipgloss.NewStyle().Foreground(s.color(success))
	s.Warning = lipgloss.NewStyle().Foreground(s.color(warning))
	s.Danger = lipgloss.NewStyle().Foreground(s.color(danger))
	s.Muted = lipgloss.NewStyle().Foreground(s.color(muted))
	s.Bold = lipgloss.NewStyle().Bold(true)
	s.Violet = lipgloss.NewStyle().Foreground(s.color(violet))
	s.Pink = lipgloss.NewStyle().Foreground(s.color(pink))
	s.Sky = lipgloss.NewStyle().Foreground(s.color(sky))
	s.Slate = lipgloss.NewStyle().Foreground(s.color(slate))
	return s
}

// Profile is the color profile for out. color says whether out takes color,
// as for New. Without color it is NoTTY, which strips every style escape,
// bold included, so the text is byte-for-byte plain. Give it to a screen's
// program with tea.WithColorProfile, so the program follows the CLI's color
// decision rather than detecting its own.
func Profile(out io.Writer, color bool) colorprofile.Profile {
	if !color {
		return colorprofile.NoTTY
	}
	profile := colorprofile.Detect(out, os.Environ())
	if profile <= colorprofile.Ascii {
		// The caller found color allowed (FORCE_COLOR, say) where detection
		// saw no terminal, so it gets the widely supported 256 colors rather
		// than none.
		profile = colorprofile.ANSI256
	}
	return profile
}

// ForOutput binds the palette to out, with color when out is a terminal that
// takes it (see ui.SupportsColors). Anything that is not a file, such as a
// test's buffer, gets plain text.
func ForOutput(out io.Writer) Styles {
	f, ok := out.(*os.File)
	return New(out, ok && ui.SupportsColors(f))
}

// Writer wraps w so that what is written through it is reduced to the
// stream's color profile. Text printed outside a screen's program goes
// through it.
func (s Styles) Writer(w io.Writer) io.Writer {
	return &colorprofile.Writer{Forward: w, Profile: s.Profile}
}

// darkBackgrounds caches each stream's answer to the background query, so a
// process asks a terminal once however many screens it styles. On a terminal
// that never replies, the query waits before giving up, and that wait should
// happen once rather than once per screen.
var darkBackgrounds = struct {
	sync.Mutex
	byFd map[uintptr]bool
}{byFd: map[uintptr]bool{}}

// hasDarkBackground asks the terminal behind out for its background. A
// stream that is not a file has no terminal to ask, and gets the dark half,
// which is also what the query answers when the terminal does not reply.
func hasDarkBackground(out io.Writer) bool {
	f, ok := out.(*os.File)
	if !ok {
		return true
	}
	darkBackgrounds.Lock()
	defer darkBackgrounds.Unlock()
	if dark, asked := darkBackgrounds.byFd[f.Fd()]; asked {
		return dark
	}
	dark := lipgloss.HasDarkBackground(os.Stdin, f)
	darkBackgrounds.byFd[f.Fd()] = dark
	return dark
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

// brandCycleTicks is how many ticks the name's gradient takes to flow once
// along it.
const brandCycleTicks = 100

// AnimatedBrand is the Brand heading with its gradient flowing slowly along
// the name, one step a tick, so the screen that opens a command feels alive.
// Without color it is the plain heading, which stands still.
func (s Styles) AnimatedBrand(task string, frame int) string {
	if !s.Color {
		return s.Brand(task)
	}
	runes := []rune("SchemaBot")
	a, z := s.pick(accent), s.pick(success)
	phase := float64(frame%brandCycleTicks) / brandCycleTicks
	var b strings.Builder
	for i, r := range runes {
		position := float64(i) / float64(len(runes)-1)
		// A wave of color along the name. At the first frame it runs from
		// teal to green like Brand's gradient; as the phase moves, the
		// colors flow along the name and come round again.
		t := (1 - math.Cos(math.Pi*position+2*math.Pi*phase)) / 2
		b.WriteString(lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color(blend(a, z, t).hex())).Render(string(r)))
	}
	return b.String() + s.Slate.Render("  /  ") + s.Violet.Render(task)
}

// Gradient renders text with its color moving from one palette color to
// another across it. Without color it is the text unchanged.
func (s Styles) Gradient(text string, from, to pair, bold bool) string {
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
		b.WriteString(lipgloss.NewStyle().Bold(bold).Foreground(lipgloss.Color(blend(a, z, t).hex())).Render(string(r)))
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
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color(blend(a, z, t).hex())).Render("━"))
	}
	return b.String() + track
}

// Keys renders key hints such as "enter", "continue", "esc", "cancel": each
// key in bold pink and its action muted, joined by dots.
func (s Styles) Keys(pairs ...string) string {
	key := s.Pink
	if s.Color {
		// Bold only with color, so plain output stays plain byte for byte.
		key = key.Bold(true)
	}
	var parts []string
	for i := 0; i+1 < len(pairs); i += 2 {
		parts = append(parts, key.Render(pairs[i])+" "+s.Muted.Render(pairs[i+1]))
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
	return lipgloss.NewStyle().Bold(true).Foreground(lipgloss.Color(color.hex())).Render(Spinner(frame))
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
		b.WriteString(lipgloss.NewStyle().Foreground(lipgloss.Color(blend(base, peak, t).hex())).Render(string(r)))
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

// half is the hex of a light and dark pair that suits the background.
func (s Styles) half(c pair) string {
	if s.dark {
		return c.dark
	}
	return c.light
}

// color is the palette color that suits the background.
func (s Styles) color(c pair) color.Color {
	return lipgloss.Color(s.half(c))
}

// pick is the half of a light and dark pair that suits the background, for
// blending.
func (s Styles) pick(c pair) rgb {
	return parseHex(s.half(c))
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
