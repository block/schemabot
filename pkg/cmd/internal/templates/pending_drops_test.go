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

// An operator reads each copy's source, the apply that made it, when it
// expires and how much it holds.
func TestWritePendingDropsListsEachCopy(t *testing.T) {
	pinPendingDropsNow(t)
	out := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{
			Database: "shop", Environment: "staging",
			Targets: []apitypes.PendingDropsTarget{{
				QuarantineEnabled: true,
				Cleanup:           apitypes.PendingDropsCleanupOff,
				Expiry:            apitypes.PendingDropsCleanupDrops,
				Copies: []apitypes.PendingDropCopy{
					{
						Table: "20261208143022123_users", DropID: "drop-3e9b0c7d21a4f586", QuarantinedAt: "2026-12-08T14:30:22.123Z", ExpiresAt: "2026-12-15T14:30:22Z",
						SourceNamespace: "shop", SourceTable: "users", ApplyID: "apply_abc", Rows: 1200, Bytes: 2 << 20, Recorded: true,
					},
					{Table: "20261201090000000__orders_new", QuarantinedAt: "2026-12-01T09:00:00Z", ExpiresAt: "2026-12-08T09:00:00Z"},
					{Table: "hand_made"},
				},
			}},
		})
	})
	assert.Contains(t, out, "Pending drops on the server that hosts shop (staging): 3 quarantined tables\n\n")
	assert.Contains(t, out, "  20261208143022123_users\n    ID:          drop-3e9b0c7d21a4f586\n    Source:      shop.users\n    Apply:       apply_abc\n    Quarantined: 1 hour ago\n    Expires:     in 6d 22h (2026-12-15 14:30 UTC)\n    Size:        ~1.2k rows, ~2.1 MB\n")
	assert.Contains(t, out, "  20261201090000000__orders_new\n    Source:      not recorded\n")
	assert.Contains(t, out, "    Expires:     retention ended 2026-12-08 09:00 UTC. This deployment does not drop it, so drop it by hand when you no longer need it.\n")
	assert.Contains(t, out, "  hand_made\n    Source:      not recorded\n    Quarantined: unknown\n    Expires:     never. The name has no timestamp, so SchemaBot leaves it for you to drop.\n")
	assert.NotContains(t, out, "RENAME TABLE", "the list never asks for a hand-run rename")
	assert.NotContains(t, out, "Target ", "a single target is not labelled")
}

// An expired copy no control plane recorded says what becomes of it: an older
// release's cleaner drops it or keeps it in dry run, and on a current release
// nothing drops it, so the operator is told to.
func TestDueCleanupNote(t *testing.T) {
	for cleanup, want := range map[string]string{
		apitypes.PendingDropsCleanupDrops:  ". The cleaner drops it on its next pass.",
		apitypes.PendingDropsCleanupDryRun: ". This deployment's cleanup runs in dry-run mode, so it keeps the table.",
		apitypes.PendingDropsCleanupOff:    ". This deployment does not drop it, so drop it by hand when you no longer need it.",
		"":                                 "",
	} {
		assert.Equal(t, want, dueCleanupNote(cleanup), cleanup)
	}
}

// A recorded copy past its retention reports the deployment's expiry, which
// drops it, while a copy no control plane recorded reports that nothing does.
func TestWritePendingDropsReportsTheExpiryOfARecordedCopy(t *testing.T) {
	pinPendingDropsNow(t)
	out := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{
			Database: "shop", Environment: "staging",
			Targets: []apitypes.PendingDropsTarget{{
				QuarantineEnabled: true,
				Cleanup:           apitypes.PendingDropsCleanupOff,
				Expiry:            apitypes.PendingDropsCleanupDrops,
				Copies: []apitypes.PendingDropCopy{
					{
						Table: "20261201090000000_users", DropID: "drop-3e9b0c7d21a4f586", QuarantinedAt: "2026-12-01T09:00:00Z", ExpiresAt: "2026-12-08T09:00:00Z",
						SourceNamespace: "shop", SourceTable: "users", ApplyID: "apply_abc", Recorded: true,
					},
					{Table: "20261201080000000__orders_new", QuarantinedAt: "2026-12-01T08:00:00Z", ExpiresAt: "2026-12-08T08:00:00Z"},
				},
			}},
		})
	})
	assert.Contains(t, out, "    Expires:     due now (2026-12-08 09:00 UTC). This deployment drops it with the rest of its drop.\n")
	assert.Contains(t, out, "    Expires:     retention ended 2026-12-08 08:00 UTC. This deployment does not drop it, so drop it by hand when you no longer need it.\n",
		"a copy no control plane recorded reports the cleanup mode, and is not due when nothing will drop it")
}

// A recorded copy past its retention that a view depends on, and whose
// quarantine namespace someone added a table to, is not due: the list names
// both objects, says what each has to do with the copy, and says when the
// next attempt runs once they are gone. After the operator removes them, the
// list says the last attempt was refused but nothing keeps the copy now, so
// the next attempt drops it. A target too old to report what keeps a copy
// never gets that promise: the list keeps the refusal and asks the operator
// to look.
func TestWritePendingDropsNamesWhatKeepsACopy(t *testing.T) {
	pinPendingDropsNow(t)
	copied := apitypes.PendingDropCopy{
		QuarantineNamespace: "_pending_drops_20261201090000000_users", Table: "users", DropID: "drop-3e9b0c7d21a4f586",
		QuarantinedAt: "2026-12-01T09:00:00Z", ExpiresAt: "2026-12-08T09:00:00Z",
		SourceNamespace: "shop", SourceTable: "users", ApplyID: "apply_abc", Recorded: true,
		DropRefusal:       apitypes.PendingDropRefusalCopyHasDependents,
		NextDropAttemptAt: "2026-12-08T16:34:00Z",
		Dependents:        []string{"view public.user_emails"},
		NamespaceObjects:  []string{"table _pending_drops_20261201090000000_users.scratch"},
		BlockersReported:  true,
	}
	list := func(copied apitypes.PendingDropCopy) string {
		return captureStdout(t, func() {
			WritePendingDrops(&apitypes.PendingDropsResponse{
				Database: "shop", Environment: "staging",
				Targets: []apitypes.PendingDropsTarget{{QuarantineEnabled: true, Expiry: apitypes.PendingDropsCleanupDrops, Copies: []apitypes.PendingDropCopy{copied}}},
			})
		})
	}

	out := list(copied)
	assert.Contains(t, out, ""+
		"    Expires:     retention ended 2026-12-08 09:00 UTC. The objects below keep it. Remove them, and the next attempt, at 2026-12-08 16:34 UTC, drops it.\n"+
		"    Kept by:     view public.user_emails, which depends on it\n"+
		"                 table _pending_drops_20261201090000000_users.scratch, which shares its quarantine namespace\n")
	assert.NotContains(t, out, "due now")

	copied.Dependents, copied.NamespaceObjects = nil, nil
	out = list(copied)
	assert.Contains(t, out, "    Expires:     due now (2026-12-08 09:00 UTC). The last attempt to drop it was refused because other objects depended on it. Nothing keeps it now, so the next attempt, at 2026-12-08 16:34 UTC, drops it.\n")
	assert.NotContains(t, out, "Kept by:")

	copied.NextDropAttemptAt = "2026-12-08T16:29:00Z"
	assert.Contains(t, list(copied), "Nothing keeps it now, so this deployment's next pass drops it.\n", "an attempt time already passed is not given")

	copied.NextDropAttemptAt = "2026-12-08T16:34:00Z"
	copied.BlockersReported = false
	out = list(copied)
	assert.Contains(t, out, "    Expires:     retention ended 2026-12-08 09:00 UTC. The last attempt to drop it was refused because other objects depended on it. This deployment does not say which objects, so check for them, remove them, and the next attempt, at 2026-12-08 16:34 UTC, drops it.\n",
		"a target that does not report what keeps a copy never says nothing does")
	assert.NotContains(t, out, "Nothing keeps it now")
}

// A copy still inside its retention that an object already keeps names the
// object, so the operator can remove it before the copy expires.
func TestWritePendingDropsNamesWhatKeepsACopyBeforeItExpires(t *testing.T) {
	pinPendingDropsNow(t)
	out := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{
			Database: "shop", Environment: "staging",
			Targets: []apitypes.PendingDropsTarget{{QuarantineEnabled: true, Expiry: apitypes.PendingDropsCleanupDrops, Copies: []apitypes.PendingDropCopy{{
				QuarantineNamespace: "_pending_drops_20261208150000000_users", Table: "users", DropID: "drop-3e9b0c7d21a4f586",
				QuarantinedAt: "2026-12-08T15:00:00Z", ExpiresAt: "2026-12-15T15:00:00Z", Recorded: true,
				Dependents: []string{"view public.user_emails"},
			}}}},
		})
	})
	assert.Contains(t, out, ""+
		"    Expires:     in 6d 22h (2026-12-15 15:00 UTC)\n"+
		"    Kept by:     view public.user_emails, which depends on it\n")
}

// A recorded copy past its retention says what the deployment's expiry will do
// with it.
func TestDueExpiryNote(t *testing.T) {
	for expiry, want := range map[string]string{
		apitypes.PendingDropsCleanupDrops:  ". This deployment drops it with the rest of its drop.",
		apitypes.PendingDropsCleanupDryRun: ". This deployment's expiry runs in dry-run mode, so it keeps the table.",
		apitypes.PendingDropsCleanupOff:    ". This deployment does not drop it.",
		"":                                 "",
	} {
		assert.Equal(t, want, dueExpiryNote(expiry), expiry)
	}
}

// With nothing quarantined, the operator also learns when the quarantine is
// off, because then a DROP TABLE is not recoverable at all.
func TestWritePendingDropsEmpty(t *testing.T) {
	out := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{Database: "shop", Environment: "staging", Targets: []apitypes.PendingDropsTarget{{QuarantineEnabled: false}}})
	})
	assert.Equal(t, "No quarantined tables on the server that hosts shop (staging).\nPending drops is off, so DROP TABLE runs as written.\n", out)
}

// A database with several targets lists each target's copies under its name
// with that target's own count. Targets can share a server and list the same
// copies, so the heading sums nothing across them.
func TestWritePendingDropsLabelsEachTarget(t *testing.T) {
	pinPendingDropsNow(t)
	out := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{Database: "shop", Environment: "staging", Targets: []apitypes.PendingDropsTarget{
			{Deployment: "eu", Target: "shop-eu", QuarantineEnabled: true, Copies: []apitypes.PendingDropCopy{{Table: "hand_made"}}},
			{Deployment: "us", Target: "shop-us", QuarantineEnabled: false},
		}})
	})
	assert.Contains(t, out, "Pending drops on the servers that host shop (staging)\n\n")
	assert.Contains(t, out, "Target eu/shop-eu: 1 quarantined table\n\n  hand_made\n")
	assert.Contains(t, out, "Target us/shop-us: 0 quarantined tables\n  Pending drops is off on target us/shop-us, so DROP TABLE runs as written.\n")
	assert.NotContains(t, out, "These tables were quarantined", "a target with no copies has none to explain")
}

// Two targets on one server list the same quarantine, so the view says a table
// listed under both is one copy, and an operator neither restores it twice nor
// counts it twice. Targets on different servers get no such line.
func TestWritePendingDropsSaysTargetsOnOneServerShareACopy(t *testing.T) {
	pinPendingDropsNow(t)
	shared := apitypes.PendingDropCopy{Table: "20261208090000000__orders_new", DropID: "drop-orders"}
	sameServer := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{Database: "orders", Environment: "staging", Targets: []apitypes.PendingDropsTarget{
			{Deployment: "eu", Target: "orders-eu", QuarantineEnabled: true, Copies: []apitypes.PendingDropCopy{shared}},
			{Deployment: "us", Target: "orders-us", QuarantineEnabled: true, Copies: []apitypes.PendingDropCopy{shared}},
		}})
	})
	assert.Contains(t, sameServer, "Pending drops on the servers that host orders (staging)\nTargets on the same server list the same tables, so a table listed under two targets is one copy.\n\n")

	otherServers := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{Database: "orders", Environment: "staging", Targets: []apitypes.PendingDropsTarget{
			{Deployment: "eu", Target: "orders-eu", QuarantineEnabled: true, Copies: []apitypes.PendingDropCopy{shared}},
			{Deployment: "us", Target: "orders-us", QuarantineEnabled: true, Copies: []apitypes.PendingDropCopy{{Table: "20261208090000000__orders_new", DropID: "drop-orders-us"}}},
		}})
	})
	assert.NotContains(t, otherServers, "Targets on the same server")
}

// Two copies of refunds sit in quarantine namespaces of their own, so each is
// listed under its namespace and table and the two read apart. A copy from a
// data plane that reports no namespace is listed by its table alone.
func TestWritePendingDropsNamesEachCopyByItsNamespace(t *testing.T) {
	pinPendingDropsNow(t)
	out := captureStdout(t, func() {
		WritePendingDrops(&apitypes.PendingDropsResponse{Database: "shop", Environment: "staging", Targets: []apitypes.PendingDropsTarget{{
			QuarantineEnabled: true,
			Copies: []apitypes.PendingDropCopy{
				{QuarantineNamespace: "_pending_drops_20261208090000000_refunds", Table: "refunds", SourceNamespace: "public", SourceTable: "refunds"},
				{QuarantineNamespace: "_pending_drops_20261207090000000_refunds", Table: "refunds", SourceNamespace: "billing", SourceTable: "refunds"},
				{Table: "hand_made"},
			},
		}}})
	})
	assert.Contains(t, out, "  _pending_drops_20261208090000000_refunds.refunds\n    Source:      public.refunds\n")
	assert.Contains(t, out, "  _pending_drops_20261207090000000_refunds.refunds\n    Source:      billing.refunds\n")
	assert.Contains(t, out, "  hand_made\n")
}
