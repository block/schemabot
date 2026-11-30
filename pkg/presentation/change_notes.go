package presentation

import "strings"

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

// ChangeNoteLine renders one engine note about a planned change
// (apitypes.TableChangeResponse.Notes) as the SQL comment the CLI and the PR
// comment show above the change's statement. Each line break becomes one
// space, so a note stays on its one comment line and never spills into the
// statement below it. Other spaces are kept as they are, since a quoted
// identifier in the note can contain several in a row.
func ChangeNoteLine(note string) string {
	return "-- " + noteLineBreaks.Replace(note)
}
