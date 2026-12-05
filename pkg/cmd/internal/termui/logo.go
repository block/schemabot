package termui

import (
	"strings"

	"github.com/charmbracelet/lipgloss"
)

// The logo is the SchemaBot avatar drawn in the terminal: a teal database
// between slate braces, with a green check beside it. The database is pixel
// art two pixels to a cell, drawn with half blocks: each cell's upper pixel
// is its foreground and its lower pixel its background.
//
// Pixels: '.' is empty; the letters are the shades of the database, light
// on top and dark below, with two lighter bands across it.
var logoDatabase = []string{
	"...LLLLLL...",
	".LLLLLLLLLL.",
	"TLLLLLLLLLLT",
	"TTTTTTTTTTTT",
	"BTTTTTTTTTTB",
	"MBBBBBBBBBBM",
	"MMMMMMMMMMMM",
	"bMMMMMMMMMMb",
	"DbbbbbbbbbbD",
	".KKKKKKKKKK.",
}

var logoShades = map[byte]lipgloss.AdaptiveColor{
	'L': {Light: "#5EEAD4", Dark: "#5EEAD4"},
	'T': {Light: "#2DD4BF", Dark: "#2DD4BF"},
	'B': {Light: "#99F6E4", Dark: "#99F6E4"},
	'M': {Light: "#14B8A6", Dark: "#14B8A6"},
	'b': {Light: "#5EEAD4", Dark: "#5EEAD4"},
	'D': {Light: "#0D9488", Dark: "#0D9488"},
	'K': {Light: "#0F766E", Dark: "#0F766E"},
}

// logoBraces are the slate braces on each side of the database, one row a
// line.
var logoBraces = [][2]string{
	{" ╭─ ", " ─╮ "},
	{" │  ", "  │ "},
	{"─┤  ", "  ├─"},
	{" │  ", "  │ "},
	{" ╰─ ", " ─╯ "},
}

// Indent puts prefix before every line of a block, such as the logo.
func Indent(block, prefix string) string {
	return prefix + strings.ReplaceAll(block, "\n", "\n"+prefix)
}

// Logo is the heading of a screen that opens a command: the logo, with the
// product name and the task beside it. Without color the drawing cannot be
// seen, so it is the one-line Brand heading instead.
func (s Styles) Logo(task string) string {
	if !s.Color {
		return s.Brand(task)
	}
	art := s.logoArt()
	beside := []string{
		"",
		"  " + s.Gradient("SchemaBot", accent, success, true),
		"  " + s.Violet.Render(task),
		"",
		"",
	}
	lines := make([]string, len(art))
	for i, row := range art {
		lines[i] = row + beside[i]
	}
	return strings.Join(lines, "\n")
}

// logoArt draws the braces, the database between them, and the check.
func (s Styles) logoArt() []string {
	rows := make([]string, len(logoBraces))
	for i := range logoBraces {
		var b strings.Builder
		b.WriteString(s.Slate.Bold(true).Render(logoBraces[i][0]))
		b.WriteString(s.logoCells(logoDatabase[2*i], logoDatabase[2*i+1]))
		b.WriteString(s.Slate.Bold(true).Render(logoBraces[i][1]))
		if i == 0 {
			b.WriteString(s.Renderer.NewStyle().Bold(true).
				Foreground(lipgloss.Color("#FFFFFF")).Background(lipgloss.Color("#22C55E")).Render(" ✓ "))
		} else {
			b.WriteString("   ")
		}
		rows[i] = b.String()
	}
	return rows
}

// logoCells draws two rows of pixels as one line of half blocks.
func (s Styles) logoCells(upper, lower string) string {
	var b strings.Builder
	for i := range len(upper) {
		top, bottom := upper[i], lower[i]
		style := s.Renderer.NewStyle()
		switch {
		case top == '.' && bottom == '.':
			b.WriteString(" ")
			continue
		case top == '.':
			b.WriteString(style.Foreground(logoShades[bottom]).Render("▄"))
		case bottom == '.':
			b.WriteString(style.Foreground(logoShades[top]).Render("▀"))
		default:
			b.WriteString(style.Foreground(logoShades[top]).Background(logoShades[bottom]).Render("▀"))
		}
	}
	return b.String()
}
