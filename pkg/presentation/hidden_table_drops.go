package presentation

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
)

// HiddenTableDropLines describes each requested drop across the selected scope.
func HiddenTableDropLines(drops []apitypes.HiddenTableDrop, quote func(string) string) []string {
	var lines []string
	for _, drop := range drops {
		if len(drop.Matches) == 0 {
			lines = append(lines, fmt.Sprintf("Requested hidden table %s is absent across the selected scope. An apply with this list cannot start.", quote(drop.Table)))
			continue
		}
		line := fmt.Sprintf("Drop hidden table %s in namespace %s on %s.", quote(drop.Table), quote(drop.Namespace), quoteHiddenDropMembers(drop.Matches, quote))
		if len(drop.Absent) > 0 {
			line += fmt.Sprintf(" Already absent on %s.", quoteHiddenDropMembers(drop.Absent, quote))
		}
		lines = append(lines, line)
	}
	return lines
}

func quoteHiddenDropMembers(members []string, quote func(string) string) string {
	quoted := make([]string, 0, len(members))
	for _, member := range members {
		quoted = append(quoted, quote(member))
	}
	return strings.Join(quoted, ", ")
}
