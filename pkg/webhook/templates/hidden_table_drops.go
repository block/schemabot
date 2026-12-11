package templates

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/ui"
)

func writeHiddenTableDrops(sb *strings.Builder, drops []apitypes.HiddenTableDrop) {
	for _, line := range presentation.HiddenTableDropLines(drops, ui.CodeSpan) {
		fmt.Fprintln(sb, line)
		fmt.Fprintln(sb)
	}
}

func hasUnmatchedHiddenTables(drops []apitypes.HiddenTableDrop) bool {
	return slices.ContainsFunc(drops, func(drop apitypes.HiddenTableDrop) bool {
		return len(drop.Matches) == 0
	})
}

func appendHiddenDropFlag(command string, names []string) string {
	if len(names) == 0 {
		return command
	}
	list := strings.Join(names, ",")
	if strings.IndexFunc(list, unicode.IsSpace) >= 0 || strings.ContainsAny(list, `"'`) {
		list = strconv.Quote(list)
	}
	return command + " --drop-hidden-tables " + list
}
