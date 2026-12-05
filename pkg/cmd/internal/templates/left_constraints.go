package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// LeftConstraintsText is each constraint a cancelled or failed schema change added and
// could not remove, one notice per constraint: what it does to writes,
// whether SchemaBot still retries the drop, and the statement that drops it.
// nameDeployment names each constraint's deployment, for an apply that ran on
// more than one. It is empty when the change left nothing.
func LeftConstraintsText(left []apitypes.LeftConstraint, nameDeployment bool) []string {
	notices := presentation.ReadLeftConstraints(left, presentation.LeftConstraintView{
		Code:           ui.TerminalSafeLine,
		Text:           ui.TerminalSafeLine,
		NameDeployment: nameDeployment,
	})
	text := make([]string, 0, len(notices))
	for _, n := range notices {
		text = append(text, fmt.Sprintf("%s %s\n%s %s\n%s", glyph.Attention, n.Headline, n.Status, n.ActionLabel, ui.TerminalSafeLine(n.Removal)))
	}
	return text
}

// writeLeftConstraints prints each constraint a cancelled or failed schema change
// added and could not remove, below the progress output.
func writeLeftConstraints(data ProgressData, nameDeployment bool) {
	for _, notice := range LeftConstraintsText(data.LeftConstraints, nameDeployment) {
		fmt.Printf("\n  %s\n", strings.ReplaceAll(notice, "\n", "\n     "))
	}
}
