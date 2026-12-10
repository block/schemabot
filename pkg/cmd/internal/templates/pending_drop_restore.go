package templates

import (
	"fmt"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ui"
)

// WritePendingDropRestore writes what a restore renamed back and, on a
// database with several targets, which targets still hold their copy.
func WritePendingDropRestore(resp *apitypes.PendingDropRestoreResponse) {
	var restored, notRestored, noCopy []apitypes.PendingDropRestoreTarget
	var copies []apitypes.PendingDropCopy
	for _, target := range resp.Targets {
		switch target.Outcome {
		case apitypes.PendingDropRestoreRestored:
			restored = append(restored, target)
		case apitypes.PendingDropRestoreNotRestored:
			notRestored = append(notRestored, target)
		case apitypes.PendingDropRestoreNoCopy:
			noCopy = append(noCopy, target)
		}
		copies = append(copies, target.Restored...)
	}
	table := restoredTableName(resp, copies)
	holding := len(restored) + len(notRestored)

	switch {
	case holding <= 1 && len(notRestored) == 0:
		fmt.Printf("Restored %s.\n", table)
	case len(restored) == 0 && holding == 1:
		fmt.Printf("%s was not restored.\n", table)
	case len(restored) == 0:
		fmt.Printf("Restored %s on none of the %d targets that hold a copy.\n", table, holding)
	default:
		fmt.Printf("Restored %s on %d of %d %s.\n", table, len(restored), holding, ui.Pluralize("target", holding))
	}
	if len(notRestored) > 0 {
		fmt.Println("Not restored:")
		width := 0
		for _, target := range notRestored {
			width = max(width, len(restoreTargetLabel(target)))
		}
		for _, target := range notRestored {
			fmt.Printf("  %-*s   %s\n", width, restoreTargetLabel(target), ui.TerminalSafeLine(target.Reason))
		}
	}
	if len(noCopy) > 0 && holding+len(noCopy) > 1 {
		labels := make([]string, 0, len(noCopy))
		for _, target := range noCopy {
			labels = append(labels, restoreTargetLabel(target))
		}
		fmt.Printf("No copy left on %s, so nothing was restored there.\n", strings.Join(labels, ", "))
	}
	if len(notRestored) > 0 {
		fmt.Println("Run the same command again to restore the rest.")
	}
	// A restored copy is a live table again whether or not every target
	// restored one, and the next plan drops it until the file is back.
	if source := restoredSourceTable(copies); source != "" {
		fmt.Printf("Now restore %s.sql in the schema repository. Without it, the next plan drops the table again.\n", source)
	}
}

// restoredTableName names the restored table as schema.table when every copy
// came from one schema, and as the table in its database otherwise, as on a
// database whose targets each use a schema of their own.
func restoredTableName(resp *apitypes.PendingDropRestoreResponse, copies []apitypes.PendingDropCopy) string {
	source := restoredSourceTable(copies)
	if source == "" {
		return ui.TerminalSafeLine(resp.DropID)
	}
	var schemas []string
	for _, copied := range copies {
		if !slices.Contains(schemas, copied.SourceSchema) {
			schemas = append(schemas, copied.SourceSchema)
		}
	}
	if len(schemas) == 1 {
		return ui.TerminalSafeLine(schemas[0] + "." + source)
	}
	return ui.TerminalSafeLine(source + " in " + resp.Database)
}

// restoredSourceTable returns the table the restored copies were dropped
// from. A drop is of one table, so every copy names the same one.
func restoredSourceTable(copies []apitypes.PendingDropCopy) string {
	for _, copied := range copies {
		if copied.SourceTable != "" {
			return ui.TerminalSafeLine(copied.SourceTable)
		}
	}
	return ""
}

func restoreTargetLabel(target apitypes.PendingDropRestoreTarget) string {
	return targetLabel(apitypes.PendingDropsTarget{Deployment: target.Deployment, Target: target.Target})
}
