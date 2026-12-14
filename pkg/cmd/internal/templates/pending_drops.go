package templates

import (
	"fmt"
	"time"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ui"
)

// WritePendingDrops writes the tables held in the pending drops quarantine of
// each target of a database's environment. The quarantine belongs to the
// server, so a target lists every database's copies on its server, and
// targets that share a server list the same copies. Counts are therefore
// given per target and never summed across targets.
func WritePendingDrops(resp *apitypes.PendingDropsResponse) {
	database := ui.TerminalSafeLine(resp.Database)
	environment := ui.TerminalSafeLine(resp.Environment)
	servers := "the server"
	if len(resp.Targets) > 1 {
		servers = "the servers"
	}
	if !anyPendingDropCopies(resp) {
		fmt.Printf("No quarantined tables on %s for %s (%s).\n", servers, database, environment)
		for _, target := range resp.Targets {
			if !target.QuarantineEnabled {
				fmt.Printf("Pending drops is off%s, so DROP TABLE runs as written.\n", targetSuffix(resp, target))
			}
		}
		return
	}

	if len(resp.Targets) == 1 {
		copies := len(resp.Targets[0].Copies)
		fmt.Printf("Pending drops on the server for %s (%s): %d %s\n", database, environment, copies, quarantinedTables(copies))
		fmt.Println("The quarantine belongs to the server, so it can hold other databases' tables.")
	} else {
		fmt.Printf("Pending drops on the servers for %s (%s)\n", database, environment)
		fmt.Println("The quarantine belongs to the server, so it can hold other databases' tables. Targets that share a server list the same tables.")
	}
	for i, target := range resp.Targets {
		// Each copy ends with a blank line, so a target after one that listed
		// copies is already set apart.
		if i == 0 || len(resp.Targets[i-1].Copies) == 0 {
			fmt.Println()
		}
		wroteLine := false
		if len(resp.Targets) > 1 {
			fmt.Printf("Target %s: %d %s\n", targetLabel(target), len(target.Copies), quarantinedTables(len(target.Copies)))
			wroteLine = true
		}
		if !target.QuarantineEnabled {
			fmt.Printf("  Pending drops is off%s, so DROP TABLE runs as written.%s\n", targetSuffix(resp, target), quarantinedBeforeOff(target))
			wroteLine = true
		}
		if wroteLine && len(target.Copies) > 0 {
			fmt.Println()
		}
		for _, copied := range target.Copies {
			writePendingDropCopy(copied, target)
		}
	}
}

func writePendingDropCopy(copied apitypes.PendingDropCopy, target apitypes.PendingDropsTarget) {
	fmt.Printf("  %s\n", ui.TerminalSafeLine(copied.Table))
	if copied.DropID != "" {
		fmt.Printf("    ID:          %s\n", ui.TerminalSafeLine(copied.DropID))
	}
	if copied.SourceTable != "" {
		fmt.Printf("    Source:      %s.%s\n", ui.TerminalSafeLine(copied.SourceSchema), ui.TerminalSafeLine(copied.SourceTable))
		fmt.Printf("    Apply:       %s\n", ui.TerminalSafeLine(copied.ApplyID))
	} else {
		fmt.Println("    Source:      not recorded")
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
		fmt.Println("    Expires:     never. The name has no timestamp, so SchemaBot leaves it for you to drop.")
	case !expiresOK:
		fmt.Println("    Expires:     unknown")
	case !expiresAt.After(ui.NowFunc()):
		fmt.Printf("    Expires:     due now (%s)%s\n", expiresAt.UTC().Format("2006-01-02 15:04 UTC"), dueNote(copied, target))
	default:
		fmt.Printf("    Expires:     in %s (%s)\n", ui.FormatHumanDuration(expiresAt.Sub(ui.NowFunc())), expiresAt.UTC().Format("2006-01-02 15:04 UTC"))
	}
	fmt.Printf("    Size:        %s %s, %s\n", ui.FormatApproxRows(copied.Rows), ui.Pluralize("row", int(copied.Rows)), ui.FormatApproxBytes(copied.Bytes))
	fmt.Println()
}

func anyPendingDropCopies(resp *apitypes.PendingDropsResponse) bool {
	for _, target := range resp.Targets {
		if len(target.Copies) > 0 {
			return true
		}
	}
	return false
}

// quarantinedBeforeOff explains the copies a target whose quarantine is off
// still lists, or returns "" when it lists none.
func quarantinedBeforeOff(target apitypes.PendingDropsTarget) string {
	if len(target.Copies) == 0 {
		return ""
	}
	return " These tables were quarantined before it was turned off."
}

func quarantinedTables(n int) string {
	return ui.PluralizeLabel("quarantined table", "quarantined tables", n)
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

// dueNote says what the reporting deployment does with a copy whose retention
// has expired. A control plane expires a copy it recorded, so the expiry
// policy speaks for it. Any other copy is one only a background cleaner could
// drop, which runs only on an older release.
func dueNote(copied apitypes.PendingDropCopy, target apitypes.PendingDropsTarget) string {
	if copied.Recorded {
		return dueExpiryNote(target.Expiry)
	}
	return dueCleanupNote(target.Cleanup)
}

// dueExpiryNote says what the reporting deployment does with an expired copy
// a control plane recorded. It speaks only for that deployment.
func dueExpiryNote(expiry string) string {
	switch expiry {
	case apitypes.PendingDropsCleanupDrops:
		return ". This deployment drops it with the rest of its drop."
	case apitypes.PendingDropsCleanupDryRun:
		return ". This deployment's expiry runs in dry-run mode, so it keeps the table."
	case apitypes.PendingDropsCleanupOff:
		return ". This deployment does not drop it."
	default:
		return ""
	}
}

// dueCleanupNote says what becomes of an expired copy no control plane
// recorded, from the cleanup mode the reporting deployment gives. An older
// release still runs a cleaner and reports drops or dry run. A current one
// reports off: it does not drop the copy, so the operator has to, unless an
// older release's cleaner still reaches the server. The note speaks only for
// the reporting deployment, since it cannot see what other releases run.
func dueCleanupNote(cleanup string) string {
	switch cleanup {
	case apitypes.PendingDropsCleanupDrops:
		return ". The cleaner drops it on its next pass."
	case apitypes.PendingDropsCleanupDryRun:
		return ". This deployment's cleanup runs in dry-run mode, so it keeps the table."
	case apitypes.PendingDropsCleanupOff:
		return ". This deployment does not drop it, so drop it by hand when you no longer need it."
	default:
		return ""
	}
}
