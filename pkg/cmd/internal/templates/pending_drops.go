package templates

import (
	"fmt"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/pendingdrops"
	"github.com/block/schemabot/pkg/ui"
)

// WritePendingDrops writes the tables held in the pending drops quarantine of
// each target of a database's environment.
func WritePendingDrops(resp *apitypes.PendingDropsResponse) {
	database := ui.TerminalSafeLine(resp.Database)
	environment := ui.TerminalSafeLine(resp.Environment)
	total := 0
	for _, target := range resp.Targets {
		total += len(target.Copies)
	}
	if total == 0 {
		fmt.Printf("No quarantined tables for %s (%s).\n", database, environment)
		for _, target := range resp.Targets {
			if !target.QuarantineEnabled {
				fmt.Printf("Pending drops is off%s, so DROP TABLE runs as written.\n", targetSuffix(resp, target))
			}
		}
		return
	}

	fmt.Printf("Pending drops for %s (%s): %d %s\n", database, environment, total, ui.PluralizeLabel("quarantined table", "quarantined tables", total))
	for _, target := range resp.Targets {
		fmt.Println()
		if len(resp.Targets) > 1 {
			fmt.Printf("Target %s\n\n", targetLabel(target))
		}
		if !target.QuarantineEnabled {
			fmt.Printf("  Pending drops is off%s, so DROP TABLE runs as written. These tables were quarantined before it was turned off.\n\n", targetSuffix(resp, target))
		}
		if len(target.Copies) == 0 {
			fmt.Println("  No quarantined tables.")
			continue
		}
		for _, copied := range target.Copies {
			writePendingDropCopy(copied, target.Cleanup)
		}
	}

	writeRestoreFooter(resp, database, environment)
}

// writeRestoreFooter says how to restore the listed copies: by drop ID, which
// needs only the environment, and by table name for a copy recorded before
// drop IDs existed. Nothing is said when no copy can be restored.
func writeRestoreFooter(resp *apitypes.PendingDropsResponse, database, environment string) {
	byID, byName := false, false
	for _, target := range resp.Targets {
		for _, copied := range target.Copies {
			switch {
			case copied.SourceTable == "" || copied.Reason == apitypes.PendingDropReasonCancel:
			case copied.DropID != "":
				byID = true
			default:
				byName = true
			}
		}
	}
	if !byID && !byName {
		return
	}
	fmt.Println("To restore a table:")
	if byID {
		fmt.Printf("  schemabot pending-drops restore <id> -e %s\n", environment)
	}
	if byName {
		fmt.Printf("  schemabot pending-drops restore <table> -d %s -e %s\n", database, environment)
	}
}

func writePendingDropCopy(copied apitypes.PendingDropCopy, cleanup string) {
	fmt.Printf("  %s\n", ui.TerminalSafeLine(copied.Table))
	if copied.DropID != "" {
		fmt.Printf("    ID:          %s\n", ui.TerminalSafeLine(copied.DropID))
	}
	switch {
	case copied.Reason == apitypes.PendingDropReasonCancel:
		fmt.Printf("    Source:      %s.%s, left by a cancelled schema change, so it cannot be restored\n", ui.TerminalSafeLine(copied.SourceSchema), ui.TerminalSafeLine(copied.SourceTable))
		fmt.Printf("    Apply:       %s\n", ui.TerminalSafeLine(copied.ApplyID))
	case copied.SourceTable != "":
		fmt.Printf("    Source:      %s.%s\n", ui.TerminalSafeLine(copied.SourceSchema), ui.TerminalSafeLine(copied.SourceTable))
		fmt.Printf("    Apply:       %s\n", ui.TerminalSafeLine(copied.ApplyID))
	default:
		fmt.Println("    Source:      not recorded, so it cannot be restored")
	}
	quarantinedAt, quarantinedOK := parsePendingDropTime(copied.QuarantinedAt)
	if quarantinedOK {
		fmt.Printf("    Quarantined: %s\n", ui.FormatTimeAgo(quarantinedAt))
	} else {
		fmt.Println("    Quarantined: unknown")
	}
	expiresAt, expiresOK := parsePendingDropTime(copied.ExpiresAt)
	switch {
	case !quarantinedOK:
		fmt.Println("    Expires:     never; the name has no timestamp, so the cleaner keeps it")
	case !expiresOK:
		fmt.Println("    Expires:     unknown")
	case !expiresAt.After(ui.NowFunc()):
		fmt.Printf("    Expires:     due now (%s)%s\n", expiresAt.UTC().Format("2006-01-02 15:04 UTC"), dueCleanupNote(cleanup))
	default:
		fmt.Printf("    Expires:     in %s (%s)\n", ui.FormatHumanDuration(expiresAt.Sub(ui.NowFunc())), expiresAt.UTC().Format("2006-01-02 15:04 UTC"))
	}
	fmt.Printf("    Size:        %s %s, %s\n", ui.FormatApproxRows(copied.Rows), ui.Pluralize("row", int(copied.Rows)), ui.FormatApproxBytes(copied.Bytes))
	fmt.Println()
}

func parsePendingDropTime(value string) (time.Time, bool) {
	if value == "" {
		return time.Time{}, false
	}
	at, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		return time.Time{}, false
	}
	return at, true
}

func targetLabel(target apitypes.PendingDropsTarget) string {
	switch {
	case target.Deployment != "" && target.Target != "":
		return ui.TerminalSafeLine(target.Deployment + "/" + target.Target)
	case target.Deployment != "":
		return ui.TerminalSafeLine(target.Deployment)
	case target.Target != "":
		return ui.TerminalSafeLine(target.Target)
	default:
		return "local"
	}
}

func targetSuffix(resp *apitypes.PendingDropsResponse, target apitypes.PendingDropsTarget) string {
	if len(resp.Targets) > 1 {
		return " on target " + targetLabel(target)
	}
	return ""
}

// dueCleanupNote says what the reporting deployment does with a copy whose
// retention has expired. It speaks only for that deployment.
func dueCleanupNote(cleanup string) string {
	switch cleanup {
	case apitypes.PendingDropsCleanupDrops:
		return "; the cleaner drops it on its next pass"
	case apitypes.PendingDropsCleanupDryRun:
		return "; this deployment's cleanup runs in dry-run mode, so it does not drop the table"
	case apitypes.PendingDropsCleanupOff:
		return "; this deployment's cleanup is off, so it does not drop the table"
	default:
		return ""
	}
}

// WritePendingDropRestored reports a restored table and the schema file change
// that keeps the next plan from dropping it again.
func WritePendingDropRestored(resp *apitypes.PendingDropRestoreResponse) {
	source := ui.TerminalSafeLine(resp.SourceSchema + "." + resp.SourceTable)
	fmt.Printf("Restored %s from %s.%s.\n", source, pendingdrops.Database, ui.TerminalSafeLine(resp.Table))
	fmt.Printf("Now restore %s.sql in the schema repository. Without it, the next plan drops the table again.\n", ui.TerminalSafeLine(resp.SourceTable))
	if resp.LogRecordKept {
		fmt.Println("The quarantine log still records the copy. The cleaner deletes that record after retention.")
	}
}
