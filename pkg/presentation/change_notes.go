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
// statement touches only the catalog (apitypes.LabelsCatalogOnly), then each
// engine note about it (apitypes.TableChangeResponse.Notes). They render as
// text outside the statement's SQL, never as comments inside it, so the SQL a
// plan shows is only what the apply runs, whichever engine planned it (UX-10).
// Each line break in a note becomes one space, so a note stays on its one
// line. Other spaces are kept as they are, since a quoted identifier in the
// note can contain several in a row.
func StatementCallouts(catalogOnly bool, notes []string) []string {
	var lines []string
	if catalogOnly {
		lines = append(lines, glyph.Info+" "+CatalogOnlyLabel)
	}
	for _, note := range notes {
		lines = append(lines, glyph.Info+" "+noteLineBreaks.Replace(note))
	}
	return lines
}
