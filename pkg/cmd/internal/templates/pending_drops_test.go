package templates

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	"github.com/block/schemabot/pkg/ui"
)

func pinPendingDropsNow(t *testing.T) {
	t.Helper()
	original := ui.NowFunc
	ui.NowFunc = func() time.Time { return time.Date(2026, 12, 8, 16, 30, 0, 0, time.UTC) }
	t.Cleanup(func() { ui.NowFunc = original })
}

// An operator reads each copy's source, the apply that made it, when the
// cleaner drops it and how much it holds.
func TestWritePendingDropsListsEachCopy(t *testing.T) {
	pinPendingDropsNow(t)
	out := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{
			Database: "shop", Environment: "staging",
			Targets: []apitypes.PendingDropsTarget{{
				QuarantineEnabled: true,
				Cleanup:           apitypes.PendingDropsCleanupDrops,
				Copies: []apitypes.PendingDropCopy{
					{
						Table: "20261208143022123_users", DropID: "drop-3e9b0c7d21a4f586", QuarantinedAt: "2026-12-08T14:30:22.123Z", ExpiresAt: "2026-12-15T14:30:22Z",
						SourceSchema: "shop", SourceTable: "users", ApplyID: "apply_abc", Rows: 1200, Bytes: 2 << 20,
					},
					{Table: "20261201090000000__orders_new", QuarantinedAt: "2026-12-01T09:00:00Z", ExpiresAt: "2026-12-08T09:00:00Z"},
					{Table: "hand_made"},
				},
			}},
		})
	})
	assert.Contains(t, out, "Pending drops for shop (staging): 3 quarantined tables")
	assert.Contains(t, out, "  20261208143022123_users\n    ID:          drop-3e9b0c7d21a4f586\n    Source:      shop.users\n    Apply:       apply_abc\n    Quarantined: 1 hour ago\n    Expires:     in 6d 22h (2026-12-15 14:30 UTC)\n    Size:        ~1.2k rows, ~2.1 MB\n")
	assert.Contains(t, out, "  20261201090000000__orders_new\n    Source:      not recorded, so it cannot be restored\n")
	assert.Contains(t, out, "    Expires:     due now (2026-12-08 09:00 UTC); the cleaner drops it on its next pass\n")
	assert.Contains(t, out, "  hand_made\n    Source:      not recorded, so it cannot be restored\n    Quarantined: unknown\n    Expires:     never; the name has no timestamp, so the cleaner keeps it\n")
	assert.NotContains(t, out, "RENAME TABLE", "the list never asks for a hand-run rename")
	assert.Contains(t, out, "\nTo restore a table:\n  schemabot pending-drops restore <id> -e staging\n")
	assert.NotContains(t, out, "restore <table>", "every restorable copy has an ID")
	assert.NotContains(t, out, "Target ", "a single target is not labelled")
}

// A copy a cancelled schema change left names the apply that left it and says
// it cannot be restored, so the operator does not try.
func TestWritePendingDropsMarksCancelledCopies(t *testing.T) {
	pinPendingDropsNow(t)
	out := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{
			Database: "shop", Environment: "staging",
			Targets: []apitypes.PendingDropsTarget{{
				QuarantineEnabled: true,
				Cleanup:           apitypes.PendingDropsCleanupDrops,
				Copies: []apitypes.PendingDropCopy{{
					Table: "20261208143022123__orders_new", DropID: "drop-9a1c2e3f4b5d6e7f", Reason: apitypes.PendingDropReasonCancel,
					QuarantinedAt: "2026-12-08T14:30:22.123Z", ExpiresAt: "2026-12-15T14:30:22Z",
					SourceSchema: "shop", SourceTable: "_orders_new", ApplyID: "apply_abc", Rows: 1200, Bytes: 2 << 20,
				}},
			}},
		})
	})
	assert.Contains(t, out, "  20261208143022123__orders_new\n    ID:          drop-9a1c2e3f4b5d6e7f\n    Source:      shop._orders_new, left by a cancelled schema change, so it cannot be restored\n    Apply:       apply_abc\n")
}

// A copy recorded before drop IDs existed is restored by table name, so the
// footer gives that form beside the ID form. A list with nothing restorable
// gives no restore command at all.
func TestWritePendingDropsRestoreFooter(t *testing.T) {
	pinPendingDropsNow(t)
	listed := func(copies ...apitypes.PendingDropCopy) string {
		return captureStdout(t, func() {
			WritePendingDrops(&apitypes.PendingDropsResponse{
				Database: "shop", Environment: "staging",
				Targets: []apitypes.PendingDropsTarget{{QuarantineEnabled: true, Cleanup: apitypes.PendingDropsCleanupDrops, Copies: copies}},
			})
		})
	}
	withID := apitypes.PendingDropCopy{Table: "20261208143022123_users", DropID: "drop-3e9b0c7d21a4f586", SourceSchema: "shop", SourceTable: "users", ApplyID: "apply_abc"}
	withoutID := apitypes.PendingDropCopy{Table: "20261201090000000_orders", SourceSchema: "shop", SourceTable: "orders", ApplyID: "apply_old"}
	cancelled := apitypes.PendingDropCopy{Table: "20261208143022123__orders_new", DropID: "drop-9a1c2e3f4b5d6e7f", Reason: apitypes.PendingDropReasonCancel, SourceSchema: "shop", SourceTable: "_orders_new", ApplyID: "apply_abc"}
	unrecorded := apitypes.PendingDropCopy{Table: "hand_made"}

	assert.Contains(t, listed(withID, withoutID),
		"\nTo restore a table:\n  schemabot pending-drops restore <id> -e staging\n  schemabot pending-drops restore <table> -d shop -e staging\n")
	assert.Contains(t, listed(withoutID), "\nTo restore a table:\n  schemabot pending-drops restore <table> -d shop -e staging\n")
	assert.NotContains(t, listed(cancelled, unrecorded), "To restore a table")
}

// A copy past its retention says what the deployment's cleaner will do with
// it, since a dry-run or absent cleaner keeps it.
func TestDueCleanupNote(t *testing.T) {
	for cleanup, want := range map[string]string{
		apitypes.PendingDropsCleanupDrops:  "; the cleaner drops it on its next pass",
		apitypes.PendingDropsCleanupDryRun: "; this deployment's cleanup runs in dry-run mode, so it does not drop the table",
		apitypes.PendingDropsCleanupOff:    "; this deployment's cleanup is off, so it does not drop the table",
		"":                                 "",
	} {
		assert.Equal(t, want, dueCleanupNote(cleanup), cleanup)
	}
}

// With nothing quarantined, the operator also learns when the quarantine is
// off, because then a DROP TABLE is not recoverable at all.
func TestWritePendingDropsEmpty(t *testing.T) {
	out := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{Database: "shop", Environment: "staging", Targets: []apitypes.PendingDropsTarget{{QuarantineEnabled: false}}})
	})
	assert.Equal(t, "No quarantined tables for shop (staging).\nPending drops is off, so DROP TABLE runs as written.\n", out)
}

// A database with several targets lists each target's copies under its name.
func TestWritePendingDropsLabelsEachTarget(t *testing.T) {
	pinPendingDropsNow(t)
	out := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{Database: "shop", Environment: "staging", Targets: []apitypes.PendingDropsTarget{
			{Deployment: "eu", Target: "shop-eu", QuarantineEnabled: true, Copies: []apitypes.PendingDropCopy{{Table: "hand_made"}}},
			{Deployment: "us", Target: "shop-us", QuarantineEnabled: false},
		}})
	})
	assert.Contains(t, out, "Target eu/shop-eu\n\n  hand_made\n")
	assert.Contains(t, out, "Target us/shop-us\n\n  Pending drops is off on target us/shop-us, so DROP TABLE runs as written.")
	assert.Contains(t, out, "  No quarantined tables.\n")
}

// After a restore, the operator learns which table came back and that its
// schema file must come back too, or the next plan drops it again.
func TestWritePendingDropRestored(t *testing.T) {
	resp := &apitypes.PendingDropRestoreResponse{Database: "shop", Environment: "staging", Table: "20261208143022123_refunds", SourceSchema: "shop", SourceTable: "refunds", ApplyID: "apply_abc"}
	out := captureStdout(t, func() { WritePendingDropRestored(resp) })
	assert.Equal(t, "Restored shop.refunds from _pending_drops.20261208143022123_refunds.\n"+
		"Now restore refunds.sql in the schema repository. Without it, the next plan drops the table again.\n", out)

	resp.LogRecordKept = true
	out = captureStdout(t, func() { WritePendingDropRestored(resp) })
	assert.Contains(t, out, "The quarantine log still records the copy. The cleaner deletes that record after retention.\n")
}
