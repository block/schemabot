package templates

import (
	"time"

	"github.com/block/schemabot/pkg/apitypes"
)

func previewPendingDropsAllOutput() {
	sections := []struct {
		name string
		fn   func()
	}{
		{"ONE TARGET", previewPendingDropsOneTargetOutput},
		{"TARGETS THAT SHARE A SERVER", previewPendingDropsSharedServerOutput},
		{"NOTHING QUARANTINED, QUARANTINE OFF", previewPendingDropsOffOutput},
	}
	printSections(sections)
}

func previewPendingDropCopies() []apitypes.PendingDropCopy {
	retention := 7 * 24 * time.Hour
	recent := previewTime.Add(-time.Hour)
	expired := previewTime.Add(-retention - 2*time.Hour)
	return []apitypes.PendingDropCopy{
		{
			Table:         pendingDropPreviewName(recent, "refunds"),
			DropID:        "drop-3e9b0c7d21a4f586",
			QuarantinedAt: recent.UTC().Format(time.RFC3339),
			ExpiresAt:     recent.Add(retention).UTC().Format(time.RFC3339),
			SourceSchema:  "orders",
			SourceTable:   "refunds",
			ApplyID:       "apply_7f3c9a21",
			Rows:          48200,
			Bytes:         9_400_000,
		},
		{
			Table:         pendingDropPreviewName(expired, "_line_items_new"),
			QuarantinedAt: expired.UTC().Format(time.RFC3339),
			ExpiresAt:     expired.Add(retention).UTC().Format(time.RFC3339),
			Bytes:         16_400,
		},
	}
}

// pendingDropPreviewName names a copy the way the quarantine does: the time
// it was made, to the millisecond, then the source table.
func pendingDropPreviewName(at time.Time, table string) string {
	return at.UTC().Format("20060102150405") + "000_" + table
}

func previewPendingDropsOneTargetOutput() {
	WritePendingDrops(&apitypes.PendingDropsResponse{
		Database:    "orders",
		Environment: "staging",
		Targets: []apitypes.PendingDropsTarget{{
			QuarantineEnabled: true,
			RetentionSeconds:  int64((7 * 24 * time.Hour).Seconds()),
			Cleanup:           apitypes.PendingDropsCleanupDrops,
			Copies:            previewPendingDropCopies(),
		}},
	})
}

func previewPendingDropsSharedServerOutput() {
	copies := previewPendingDropCopies()[:1]
	target := func(name, cleanup string) apitypes.PendingDropsTarget {
		return apitypes.PendingDropsTarget{
			Deployment:        "default",
			Target:            name,
			QuarantineEnabled: true,
			RetentionSeconds:  int64((7 * 24 * time.Hour).Seconds()),
			Cleanup:           cleanup,
			Copies:            copies,
		}
	}
	WritePendingDrops(&apitypes.PendingDropsResponse{
		Database:    "orders",
		Environment: "staging",
		Targets: []apitypes.PendingDropsTarget{
			target("orders-eu", apitypes.PendingDropsCleanupDrops),
			target("orders-us", apitypes.PendingDropsCleanupOff),
		},
	})
}

func previewPendingDropsOffOutput() {
	WritePendingDrops(&apitypes.PendingDropsResponse{
		Database:    "orders",
		Environment: "staging",
		Targets:     []apitypes.PendingDropsTarget{{QuarantineEnabled: false}},
	})
}
