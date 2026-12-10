package templates

import (
	"fmt"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/glyph"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

// unmanagedNamesShown is how many names of one kind an unmanaged object line
// spells out before it counts the rest, so a database with hundreds of
// functions still gets a summary that fits on a screen. The pull's JSON
// carries every name.
const unmanagedNamesShown = 5

// UnmanagedObjectLines summarizes the objects schema files do not declare,
// one line per kind in the order the pull listed them, such as
// "2 partitions: events_2026_11, events_2026_12".
func UnmanagedObjectLines(objects []apitypes.UnmanagedObject) []string {
	var kinds []string
	names := make(map[string][]string)
	for _, object := range objects {
		// Kinds and names come from the database catalog, so terminal escapes
		// and bidi overrides are stripped before they are printed.
		kind := presentation.StripControlText(object.Kind)
		if _, seen := names[kind]; !seen {
			kinds = append(kinds, kind)
		}
		names[kind] = append(names[kind], presentation.StripControlText(object.Name))
	}
	lines := make([]string, 0, len(kinds))
	for _, kind := range kinds {
		kindNames := names[kind]
		shown := kindNames
		more := ""
		if len(kindNames) > unmanagedNamesShown {
			shown = kindNames[:unmanagedNamesShown]
			more = fmt.Sprintf(" and %d more", len(kindNames)-unmanagedNamesShown)
		}
		lines = append(lines, fmt.Sprintf("%d %s: %s%s", len(kindNames), unmanagedKindLabel(kind, len(kindNames)), strings.Join(shown, ", "), more))
	}
	return lines
}

// unmanagedKindLabel is the kind's name for count objects of it.
func unmanagedKindLabel(kind string, count int) string {
	if count == 1 || strings.HasSuffix(kind, "statistics") {
		return kind
	}
	if strings.HasSuffix(kind, "s") {
		return kind + "es"
	}
	if before, ok := strings.CutSuffix(kind, "y"); ok {
		return before + "ies"
	}
	return kind + "s"
}

// writePulledUnmanagedObjects lists the namespace's objects that schema files
// do not declare, as "--" comments so the output stays valid SQL.
func writePulledUnmanagedObjects(objects []apitypes.UnmanagedObject) {
	if len(objects) == 0 {
		return
	}
	fmt.Println(styled(ANSIYellow(), fmt.Sprintf("-- %s Not in the output: %d %s schema files don't declare. A database built from these files won't have %s:",
		glyph.Attention, len(objects), ui.PluralizeLabel("object", "objects", len(objects)), ui.PluralizeLabel("it", "them", len(objects)))))
	for _, line := range UnmanagedObjectLines(objects) {
		writeCommented(line)
	}
}
