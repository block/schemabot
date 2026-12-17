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
		{"A COPY OTHER OBJECTS KEEP", previewPendingDropsKeptOutput},
		{"NOTHING QUARANTINED, QUARANTINE OFF", previewPendingDropsOffOutput},
		{"RESTORE ON ONE TARGET", previewPendingDropRestoreOneTargetOutput},
		{"RESTORE THAT LEFT TARGETS HOLDING A COPY", previewPendingDropRestorePartialOutput},
		{"RESTORE RUN AGAIN", previewPendingDropRestoreRetryOutput},
		{"RESTORE THAT RENAMED NOTHING", previewPendingDropRestoreNothingOutput},
	}
	printSections(sections)
}

func previewPendingDropCopies() []apitypes.PendingDropCopy {
	retention := 7 * 24 * time.Hour
	recent := previewTime.Add(-time.Hour)
	expired := previewTime.Add(-retention - 2*time.Hour)
	return []apitypes.PendingDropCopy{
		{
			Table:           pendingDropPreviewName(recent, "refunds"),
			DropID:          "drop-3e9b0c7d21a4f586",
			QuarantinedAt:   recent.UTC().Format(time.RFC3339),
			ExpiresAt:       recent.Add(retention).UTC().Format(time.RFC3339),
			SourceNamespace: "orders",
			SourceTable:     "refunds",
			ApplyID:         "apply_7f3c9a21",
			Rows:            48200,
			Bytes:           9_400_000,
			Recorded:        true,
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
			Cleanup:           apitypes.PendingDropsCleanupOff,
			Expiry:            apitypes.PendingDropsCleanupDrops,
			Copies:            previewPendingDropCopies(),
		}},
	})
}

// previewPendingDropsKeptOutput is a PostgreSQL copy past its retention that
// a view depends on and whose quarantine schema holds a table someone added.
func previewPendingDropsKeptOutput() {
	retention := 7 * 24 * time.Hour
	quarantinedAt := previewTime.Add(-retention - 2*time.Hour)
	namespace := "_pending_drops_" + quarantinedAt.UTC().Format("20060102150405") + "000_refunds"
	WritePendingDrops(&apitypes.PendingDropsResponse{
		Database:    "orders",
		Environment: "staging",
		Targets: []apitypes.PendingDropsTarget{{
			QuarantineEnabled: true,
			RetentionSeconds:  int64(retention.Seconds()),
			Cleanup:           apitypes.PendingDropsCleanupOff,
			Expiry:            apitypes.PendingDropsCleanupDrops,
			Copies: []apitypes.PendingDropCopy{{
				QuarantineNamespace: namespace,
				Table:               "refunds",
				DropID:              "drop-3e9b0c7d21a4f586",
				QuarantinedAt:       quarantinedAt.UTC().Format(time.RFC3339),
				ExpiresAt:           quarantinedAt.Add(retention).UTC().Format(time.RFC3339),
				SourceNamespace:     "public",
				SourceTable:         "refunds",
				ApplyID:             "apply_7f3c9a21",
				Rows:                48200,
				Bytes:               9_400_000,
				Recorded:            true,
				DropRefusal:         apitypes.PendingDropRefusalCopyHasDependents,
				NextDropAttemptAt:   previewTime.Add(4 * time.Minute).UTC().Format(time.RFC3339),
				Dependents:          []string{"view public.refund_totals"},
				NamespaceObjects:    []string{"table " + namespace + ".scratch"},
			}},
		}},
	})
}

func previewPendingDropsSharedServerOutput() {
	copies := previewPendingDropCopies()[:1]
	target := func(name, expiry string) apitypes.PendingDropsTarget {
		return apitypes.PendingDropsTarget{
			Deployment:        "default",
			Target:            name,
			QuarantineEnabled: true,
			RetentionSeconds:  int64((7 * 24 * time.Hour).Seconds()),
			Cleanup:           apitypes.PendingDropsCleanupOff,
			Expiry:            expiry,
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

// previewRestoredTarget is a target that renamed its copy of orders.refunds
// back.
func previewRestoredTarget(target, table, outcome string) apitypes.PendingDropRestoreTarget {
	return apitypes.PendingDropRestoreTarget{
		Deployment: "default", Target: target, Outcome: outcome,
		Restored: []apitypes.PendingDropCopy{{Table: table, DropID: "drop-3e9b0c7d21a4f586", SourceNamespace: "orders", SourceTable: "refunds"}},
	}
}

func previewRestoreResponse(complete bool, targets ...apitypes.PendingDropRestoreTarget) *apitypes.PendingDropRestoreResponse {
	return &apitypes.PendingDropRestoreResponse{
		Database: "orders", Environment: "staging", DropID: "drop-3e9b0c7d21a4f586", ApplyID: "apply_7f3c9a21",
		SourceTable: "refunds", Complete: complete, Targets: targets,
	}
}

func previewPendingDropRestoreOneTargetOutput() {
	WritePendingDropRestore(previewRestoreResponse(true,
		previewRestoredTarget("", "20261208143022123_refunds", apitypes.PendingDropRestoreRestored)))
}

func previewPendingDropRestorePartialOutput() {
	WritePendingDropRestore(previewRestoreResponse(false,
		previewRestoredTarget("orders-001", "20261208143022123_refunds", apitypes.PendingDropRestoreRestored),
		apitypes.PendingDropRestoreTarget{Deployment: "default", Target: "orders-002", Outcome: apitypes.PendingDropRestoreNotRestored,
			NotRestored: []string{"20261208143022456_refunds"}, Reason: "the target could not be reached"},
		previewRestoredTarget("orders-003", "20261208143022789_refunds", apitypes.PendingDropRestoreRestored),
		apitypes.PendingDropRestoreTarget{Deployment: "default", Target: "orders-004", Outcome: apitypes.PendingDropRestoreNoCopy},
	))
}

func previewPendingDropRestoreRetryOutput() {
	WritePendingDropRestore(previewRestoreResponse(true,
		previewRestoredTarget("orders-001", "20261208143022123_refunds", apitypes.PendingDropRestoreAlreadyRestored),
		previewRestoredTarget("orders-002", "20261208143022456_refunds", apitypes.PendingDropRestoreRestored),
		previewRestoredTarget("orders-003", "20261208143022789_refunds", apitypes.PendingDropRestoreAlreadyRestored),
	))
}

func previewPendingDropRestoreNothingOutput() {
	WritePendingDropRestore(previewRestoreResponse(false,
		apitypes.PendingDropRestoreTarget{Deployment: "default", Target: "orders-001", Outcome: apitypes.PendingDropRestoreNotRestored,
			NotRestored: []string{"20261208143022123_refunds"}, Reason: "the target could not be reached"},
		apitypes.PendingDropRestoreTarget{Deployment: "default", Target: "orders-002", Outcome: apitypes.PendingDropRestoreNotRestored,
			Reason: "its copy left the quarantine after the check"},
	))
}

func previewPendingDropsOffOutput() {
	WritePendingDrops(&apitypes.PendingDropsResponse{
		Database:    "orders",
		Environment: "staging",
		Targets:     []apitypes.PendingDropsTarget{{QuarantineEnabled: false}},
	})
}
