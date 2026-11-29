package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
)

// RenderLeftConstraints renders the section of a PR summary that names each
// constraint a cancelled schema change added and could not remove: what it
// does to writes, whether SchemaBot still retries the drop, and the statement
// that drops it. It renders nothing when the change left nothing.
func RenderLeftConstraints(left []apitypes.LeftConstraint) string {
	notices := presentation.ReadLeftConstraints(left, inlineCode)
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
