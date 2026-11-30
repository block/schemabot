package presentation

import (
	"strings"

	"github.com/block/schemabot/pkg/glyph"
)

// noteLineBreaks maps every character that ends a line to one space.
var noteLineBreaks = strings.NewReplacer(
	"\r\n", " ",
	"\r", " ",
	"\n", " ",
	"\v", " ",
	"\f", " ",
	"\u0085", " ",
	"\u2028", " ",
	"\u2029", " ",
)

// StatementCallouts returns the lines the CLI and the PR comment show beneath
// a planned statement: the catalog-only label when the engine proved the
// statement touches only the catalog (apitypes.LabelsCatalogOnly), then the
// engine's notes about it (apitypes.TableChangeResponse.Notes). The first
// note leads its own ℹ️ line and each later note is a detail of it, rendered
// as a bullet beneath, so one statement's notes read as one callout. They
// render as text outside the statement's SQL, never as comments inside it,
// so the SQL a plan shows is only what the apply runs, whichever engine
// planned it (UX-10). Each line break in a note becomes one space, so a note
// stays on its one line. Other spaces are kept as they are, since an
// identifier in the note can contain several in a row.
func StatementCallouts(catalogOnly bool, notes []string) []string {
	var lines []string
	if catalogOnly {
		lines = append(lines, glyph.Info+" "+CatalogOnlyLabel)
	}
	for i, note := range notes {
		prefix := CalloutDetailPrefix
		if i == 0 {
			prefix = glyph.Info + " "
		}
		lines = append(lines, prefix+noteLineBreaks.Replace(note))
	}
	return lines
}

// CalloutDetailPrefix starts a StatementCallouts line that details the note
// above it: a markdown bullet.
const CalloutDetailPrefix = "- "
