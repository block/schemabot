package ui

import (
	"os"
	"regexp"
	"strings"
	"unicode"

	"golang.org/x/text/width"
)

// Hyperlinks reports whether OSC 8 hyperlink escapes may be emitted on
// stdout. It is enabled only when stdout is an interactive terminal: in
// pipes, redirects, and CI logs an escape sequence is unreadable bytes, so
// Link falls back to printing the bare URL there and the address is never
// lost. FORCE_HYPERLINK overrides the detection either way — "0" or empty
// disables (for terminals that silently drop the escape, such as tmux
// without hyperlink features enabled), any other value enables.
var Hyperlinks = stdoutSupportsHyperlinks()

func stdoutSupportsHyperlinks() bool {
	if force, ok := os.LookupEnv("FORCE_HYPERLINK"); ok {
		return force != "" && force != "0"
	}
	term := os.Getenv("TERM")
	if term == "dumb" {
		return false
	}
	// Terminal multiplexers swallow the hyperlink escape unless the user has
	// opted into passing it through, leaving the link text with no URL at
	// all. Operators frequently run inside tmux, so print the full URL there
	// and let FORCE_HYPERLINK=1 re-enable links for multiplexers configured
	// to pass them. TERM is checked alongside TMUX because environments like
	// ssh or sudo can strip the TMUX variable while TERM still names the
	// multiplexer.
	if os.Getenv("TMUX") != "" || strings.HasPrefix(term, "screen") || strings.HasPrefix(term, "tmux") {
		return false
	}
	return IsTerminal(os.Stdout)
}

// Link renders text as an OSC 8 hyperlink to url when stdout is an
// interactive terminal. Terminals without hyperlink support ignore the
// escape and show the bare text, so the text must identify the target on its
// own. Everywhere else the full URL is printed instead, so it can still be
// read, copied, and matched by line-oriented tools.
//
// The URL may come from a server response, so both parts are validated
// before being embedded in the escape: a control byte inside either would
// terminate the sequence early and leak the remainder as live terminal
// input. Unsafe values render as the plain URL with control runes stripped,
// so they cannot inject escapes on the plain path either.
func Link(text, url string) string {
	if !Hyperlinks || !osc8SafeURL(url) || containsControl(text) {
		return TerminalSafeLine(url)
	}
	return "\x1b]8;;" + url + "\x1b\\" + text + "\x1b]8;;\x1b\\"
}

// osc8SafeURL reports whether url can be embedded as an OSC 8 URI. The spec
// allows only printable ASCII (bytes 32-126) there; control bytes would end
// the escape early and anything non-ASCII is undefined, so both fall back to
// plain output.
func osc8SafeURL(url string) bool {
	for i := 0; i < len(url); i++ {
		if url[i] < 32 || url[i] > 126 {
			return false
		}
	}
	return true
}

// containsControl reports whether s contains a control rune. Display text may
// be any printable Unicode, but a control rune inside the hyperlink escape
// would corrupt the terminal's parse of it.
func containsControl(s string) bool {
	return strings.ContainsFunc(s, isControl)
}

// TerminalSafeLine is TerminalSafe for a value printed on one line, such as a
// lock owner, an apply's caller, or a URL: the newline and the tab go with the
// other control runes, so the value cannot start a line of its own under the
// one it was printed on or push the rest of the row out of its column.
func TerminalSafeLine(s string) string {
	return strings.Map(func(r rune) rune {
		if isControl(r) {
			return -1
		}
		return r
	}, s)
}

// MaxQuotedFreezeReason bounds, in runes, a freeze reason quoted beside a
// change the freeze holds: in a refusal, a plan, or a stopped apply. The CLI
// and the pull request comment cut it at the same length. The full reason is
// on the freeze.
const MaxQuotedFreezeReason = 150

// ClampLine is TerminalSafeLine cut to at most limit runes, with an ellipsis
// marking that more follows.
func ClampLine(s string, limit int) string {
	s = TerminalSafeLine(s)
	if runes := []rune(s); len(runes) > limit {
		return string(runes[:limit-1]) + "…"
	}
	return s
}

// PrintsAsSent reports whether s prints on one line exactly as it was sent:
// TerminalSafeLine leaves it unchanged, so it holds no control or bidi rune and
// no invalid UTF-8. A command that names a value that does not print as sent
// would show the reader a different value from the one it passes.
func PrintsAsSent(s string) bool {
	return TerminalSafeLine(s) == s
}

// isControl reports whether a terminal acts on r instead of displaying it. That
// is the C0 range, DEL, and the C1 range, which some terminals treat the way
// they treat ESC, plus the bidirectional controls, which reorder the text
// around them so that a line reads differently from what was sent. Other
// invisible runes are not included: the joiners inside an emoji sequence, and
// inside ordinary words in several scripts, change no other text.
func isControl(r rune) bool {
	return unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r)
}

// TerminalSafe removes the control runes from text a server sent, such as an
// error message, so printing it cannot move the cursor, recolor or clear the
// screen, set the window title, plant a hyperlink, or reorder the text around
// it. Newlines and tabs are kept because multi-line error messages rely on
// them. Bytes that are not valid UTF-8 come out as U+FFFD, so the result is not
// byte for byte the input. A value that belongs on one line takes
// TerminalSafeLine instead, and a message printed inside a line takes
// TerminalSafeInline.
func TerminalSafe(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\n' || r == '\t' {
			return r
		}
		if isControl(r) {
			return -1
		}
		return r
	}, s)
}

// TerminalSafeInline is TerminalSafe for a message printed inside a line the
// CLI writes, such as the reason that ends a warning. Each run of white space,
// line breaks included, becomes one space: the words stay apart, and the
// message cannot start a line of its own under the one it was printed on.
func TerminalSafeInline(s string) string {
	return strings.Join(strings.Fields(TerminalSafe(s)), " ")
}

// terminalEscapePattern matches the zero-width escape sequences this CLI
// emits: OSC sequences (hyperlinks) terminated by BEL or ST, and SGR color
// codes.
var terminalEscapePattern = regexp.MustCompile("\x1b\\][^\x07\x1b]*(?:\x07|\x1b\\\\)|\x1b\\[[0-9;]*m")

// VisibleWidth counts the terminal cells a string occupies after stripping
// zero-width terminal escapes, so padded layouts stay aligned around
// colored, hyperlinked, or emoji-bearing values. East Asian wide and
// fullwidth runes occupy two cells, and an emoji variation selector widens
// its narrow base rune to two, matching how terminals render
// emoji-presentation sequences such as "⚠️".
func VisibleWidth(s string) int {
	cells := 0
	prevCells := 0
	for _, r := range terminalEscapePattern.ReplaceAllString(s, "") {
		switch {
		case r == emojiVariationSelector:
			if prevCells == 1 {
				cells++
				prevCells = 2
			}
		case isWideRune(r):
			cells += 2
			prevCells = 2
		default:
			cells++
			prevCells = 1
		}
	}
	return cells
}

// PadVisible right-pads s with spaces until it occupies cells terminal cells,
// so a column of colored, hyperlinked, or emoji-bearing values lines up where
// fmt's byte-counting %-*s would not. A value already at or past cells is
// returned unchanged, so a caller that sized the column from a subset of its
// rows still renders every one of them.
func PadVisible(s string, cells int) string {
	if pad := cells - VisibleWidth(s); pad > 0 {
		return s + strings.Repeat(" ", pad)
	}
	return s
}

// emojiVariationSelector (U+FE0F) is zero width itself but requests emoji
// presentation for the rune it follows, which terminals render two cells
// wide.
const emojiVariationSelector = '\uFE0F'

// isWideRune reports whether a rune occupies two terminal cells on its own,
// such as CJK characters and default-emoji-presentation symbols like "⛔".
func isWideRune(r rune) bool {
	switch width.LookupRune(r).Kind() {
	case width.EastAsianWide, width.EastAsianFullwidth:
		return true
	default:
		return false
	}
}
