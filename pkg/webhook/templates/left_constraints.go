package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// RenderLeftConstraints renders the section of a PR summary that names each
// constraint a cancelled or failed schema change added and could not remove: what it
// does to writes, whether SchemaBot was still retrying the drop, and the
// statement that drops it. The summary is posted once and not refreshed, so
// it reads as of when it was posted. nameDeployment names each constraint's
// deployment, for an apply that ran on more than one. It renders nothing when
// the change left nothing.
func RenderLeftConstraints(left []apitypes.LeftConstraint, nameDeployment bool) string {
	notices := presentation.ReadLeftConstraints(left, presentation.LeftConstraintView{
		Code:           ui.CodeSpan,
		Text:           escapeProse,
		NameDeployment: nameDeployment,
		Snapshot:       true,
	})
	if len(notices) == 0 {
		return ""
	}
	var sb strings.Builder
	for _, n := range notices {
		fmt.Fprintf(&sb, "\n> %s %s\n> %s %s\n\n", glyph.Attention, n.Headline, n.Status, n.ActionLabel)
		writeFencedBlock(&sb, "sql", n.Removal)
	}
	return sb.String()
}
