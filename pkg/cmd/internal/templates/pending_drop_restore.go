package templates

import (
	"fmt"
	"slices"
	"strings"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ui"
)

// WritePendingDropRestore writes what a restore renamed back and, on a
// database with several targets, which targets still hold their copy and which
// an earlier run of the same restore already restored.
func WritePendingDropRestore(resp *apitypes.PendingDropRestoreResponse) {
	var restored, already, notRestored, noCopy []apitypes.PendingDropRestoreTarget
	var copies []apitypes.PendingDropCopy
	for _, target := range resp.Targets {
		switch target.Outcome {
		case apitypes.PendingDropRestoreRestored:
			restored = append(restored, target)
		case apitypes.PendingDropRestoreAlreadyRestored:
			restored = append(restored, target)
			already = append(already, target)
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
	case len(already) > 0 && len(already) == holding:
		fmt.Printf("%s was already restored.\n", table)
	case len(already) > 0:
		writeRetriedRestoreHeadline(table, len(restored)-len(already), len(restored), holding)
	case holding <= 1 && len(notRestored) == 0:
		fmt.Printf("Restored %s.\n", table)
	case holding == 1:
		writeOneTargetLeftHeadline(table, notRestored[0])
	case len(restored) == 0:
		fmt.Printf("Did not restore %s on any of the %d %s checked.\n", table, holding, ui.Pluralize("target", holding))
	default:
		fmt.Printf("Restored %s on %d of %d %s.\n", table, len(restored), holding, ui.Pluralize("target", holding))
	}
	if len(notRestored) > 0 {
		fmt.Println("Not restored:")
		writeNotRestored(notRestored)
	}
	if len(noCopy) > 0 && holding+len(noCopy) > 1 {
		labels := make([]string, 0, len(noCopy))
		for _, target := range noCopy {
			labels = append(labels, restoreTargetLabel(target))
		}
		fmt.Printf("No copy left on %s, so nothing was restored there.\n", strings.Join(labels, ", "))
	}
	if slices.ContainsFunc(notRestored, func(target apitypes.PendingDropRestoreTarget) bool { return len(target.NotRestored) > 0 }) {
		fmt.Println("Run the same command again to restore the rest.")
	}
	// A restored copy is a live table again whether or not every target
	// restored one, and the next plan drops it until the file is back.
	if source := restoredSourceTable(copies); source != "" {
		fmt.Printf("Now restore %s.sql in the schema repository. Without it, the next plan drops the table again.\n", source)
	}
}

// writeOneTargetLeftHeadline writes the headline of a restore whose only
// target holding a copy did not restore all of them. A target that serves
// several schemas holds a copy in each, and can rename some before one fails.
func writeOneTargetLeftHeadline(table string, target apitypes.PendingDropRestoreTarget) {
	renamed := len(target.Restored)
	switch {
	case renamed == 0:
		fmt.Printf("Did not restore %s.\n", table)
	case len(target.NotRestored) == 0:
		fmt.Printf("Restored %s in %d %s.\n", table, renamed, ui.Pluralize("schema", renamed))
	default:
		fmt.Printf("Restored %s in %d of %d schemas.\n", table, renamed, renamed+len(target.NotRestored))
	}
}

// writeNotRestored lists each target that was not restored, the copies it
// still holds, and why. A target whose copy expired after the check holds
// none.
func writeNotRestored(targets []apitypes.PendingDropRestoreTarget) {
	labelWidth, heldWidth := 0, 0
	held := make([]string, len(targets))
	for i, target := range targets {
		names := make([]string, 0, len(target.NotRestored))
		for _, name := range target.NotRestored {
			names = append(names, ui.TerminalSafeLine(name))
		}
		held[i] = strings.Join(names, ", ")
		labelWidth = max(labelWidth, len(restoreTargetLabel(target)))
		heldWidth = max(heldWidth, len(held[i]))
	}
	for i, target := range targets {
		reason := ui.TerminalSafeLine(target.Reason)
		if heldWidth == 0 {
			fmt.Printf("  %-*s   %s\n", labelWidth, restoreTargetLabel(target), reason)
			continue
		}
		fmt.Printf("  %-*s   %-*s   %s\n", labelWidth, restoreTargetLabel(target), heldWidth, held[i], reason)
	}
}

// writeRetriedRestoreHeadline writes the headline of a restore run again after
// an earlier run restored some targets: how many this run renamed back, and
// how many of the targets holding a copy are now restored.
func writeRetriedRestoreHeadline(table string, renamed, restored, holding int) {
	switch {
	case renamed == 0:
		left := holding - restored
		fmt.Printf("Did not restore %s on the %d %s left. %d of %d targets are restored.\n", table, left, ui.Pluralize("target", left), restored, holding)
	case restored < holding:
		fmt.Printf("Restored %s on %d more %s. %d of %d targets are restored.\n", table, renamed, ui.Pluralize("target", renamed), restored, holding)
	case renamed == 1:
		fmt.Printf("Restored %s on the last target. All %d targets are restored.\n", table, holding)
	default:
		fmt.Printf("Restored %s on the %d remaining targets. All %d targets are restored.\n", table, renamed, holding)
	}
}

// restoredTableName names the restored table as schema.table when every copy
// came from one schema, and as the table in its database otherwise, as on a
// database whose targets each use a schema of their own or when no copy was
// restored. It falls back to the drop ID when the response names no table.
func restoredTableName(resp *apitypes.PendingDropRestoreResponse, copies []apitypes.PendingDropCopy) string {
	source := restoredSourceTable(copies)
	if source == "" {
		if resp.SourceTable == "" {
			return ui.TerminalSafeLine(resp.DropID)
		}
		return ui.TerminalSafeLine(resp.SourceTable + " in " + resp.Database)
	}
	var schemas []string
	for _, copied := range copies {
		if !slices.Contains(schemas, copied.SourceNamespace) {
			schemas = append(schemas, copied.SourceNamespace)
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
