package presentation

import "strings"

// ChangeNoteLine renders one engine note about a planned change
// (apitypes.TableChangeResponse.Notes) as the SQL comment the CLI and the PR
// comment show above the change's statement. Whitespace runs, newlines
// included, collapse to one space, so a note stays on its one comment line
// and never spills into the statement below it.
func ChangeNoteLine(note string) string {
	return "-- " + strings.Join(strings.Fields(note), " ")
}
