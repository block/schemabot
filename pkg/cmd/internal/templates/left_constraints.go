package templates

import (
	"fmt"

	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// writeLeftConstraints prints each constraint a cancelled schema change
// added and could not remove, below the progress box: what it does to
// writes, whether SchemaBot still retries the drop, and the statement that
// drops it.
func writeLeftConstraints(data ProgressData) {
	for _, n := range presentation.ReadLeftConstraints(data.LeftConstraints, ui.TerminalSafeLine) {
		fmt.Printf("\n  %s %s\n     %s %s\n     %s\n", glyph.Attention, ui.TerminalSafeLine(n.Headline), n.Status, n.ActionLabel, ui.TerminalSafeLine(n.Removal))
	}
}
