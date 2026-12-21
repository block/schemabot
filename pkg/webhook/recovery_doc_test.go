package webhook

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
	"github.com/block/schemabot/pkg/storage"
)

// docDuration formats a duration the way docs/webhook-recovery.md writes it:
// the largest whole unit among hours, minutes and seconds, such as "48 hours".
func docDuration(d time.Duration) string {
	unit, n := "second", int(d/time.Second)
	switch {
	case d%time.Hour == 0:
		unit, n = "hour", int(d/time.Hour)
	case d%time.Minute == 0:
		unit, n = "minute", int(d/time.Minute)
	}
	if n != 1 {
		unit += "s"
	}
	return fmt.Sprintf("%d %s", n, unit)
}

// TestWebhookRecoveryDocMatchesDefaults fails when a default that
// docs/webhook-recovery.md quotes changes in code, so an operator tuning from
// the guide is never reading a stale number. Update the guide, not this test,
// when it fails.
func TestWebhookRecoveryDocMatchesDefaults(t *testing.T) {
	raw, err := os.ReadFile("../../docs/webhook-recovery.md")
	require.NoError(t, err)
	doc := strings.Join(strings.Fields(string(raw)), " ") // undo the guide's line wrapping

	leaseRenewal := defaultDurableWebhookLeaseDuration / 3
	retryWaits := fmt.Sprintf("%d, %d and %d minutes",
		int(durableWebhookRetryDelay(2).Minutes()), int(durableWebhookRetryDelay(3).Minutes()), int(durableWebhookRetryDelay(4).Minutes()))
	scanBudget := defaultWebhookReconcileMaxPages * webhookReconcilePageSize
	retentionFloor := api.MinStorageRetentionWebhookEvents - defaultWebhookReconcileGrace - storage.WebhookEventFailedCoverageCoolOff

	tests := []struct {
		name string
		want string // text the guide must contain
	}{
		// The reconciler settings table.
		{"reconcile interval", fmt.Sprintf("| Interval between passes | %s (`defaultWebhookReconcileInterval`) | Fixed |", docDuration(defaultWebhookReconcileInterval))},
		{"reconcile grace", fmt.Sprintf("| Grace period | %s (`defaultWebhookReconcileGrace`) | Fixed |", docDuration(defaultWebhookReconcileGrace))},
		{"reconcile lookback", fmt.Sprintf("| Lookback | %s (`defaultWebhookReconcileLookback`) | `WEBHOOK_RECONCILE_LOOKBACK` |", docDuration(defaultWebhookReconcileLookback))},
		{"reconcile page budget", fmt.Sprintf("| Page budget per repository per pass | %d pages (`defaultWebhookReconcileMaxPages`) of %d pull requests (`webhookReconcilePageSize`) | `WEBHOOK_RECONCILE_MAX_PAGES` |", defaultWebhookReconcileMaxPages, webhookReconcilePageSize)},
		{"reconcile minimum pages", fmt.Sprintf("the smallest budget is %d (`webhook.MinWebhookReconcileMaxPages`)", MinWebhookReconcileMaxPages)},
		{"reconcile scan claim", fmt.Sprintf("held for %s (`defaultWebhookReconcileScanClaim`)", docDuration(defaultWebhookReconcileScanClaim))},
		{"reconcile budget in pull requests", fmt.Sprintf("which is %d at the default", scanBudget)},
		{"reconcile worst-case lag", fmt.Sprintf("%s at the defaults", docDuration(defaultWebhookReconcileInterval+defaultWebhookReconcileGrace))},
		{"retention floor", fmt.Sprintf("past about %d hours", int(retentionFloor.Hours()))},

		// The inbox.
		{"attempts", fmt.Sprintf("a row gets %d attempts (`storage.MaxWebhookEventAttempts`", storage.MaxWebhookEventAttempts)},
		{"first retry wait", fmt.Sprintf("the row waits %s (`durableWebhookRetryBaseDelay`", docDuration(durableWebhookRetryBaseDelay))},
		{"later retry waits", retryWaits},
		{"uncharged refusal window", fmt.Sprintf("up to %s (`unchargedRefusalWindow`", docDuration(unchargedRefusalWindow))},
		{"poll interval", fmt.Sprintf("an interval of %s (`defaultDurableWebhookPollInterval`", docDuration(defaultDurableWebhookPollInterval))},
		{"lease", fmt.Sprintf("The lease lasts %s (`defaultDurableWebhookLeaseDuration`", docDuration(defaultDurableWebhookLeaseDuration))},
		{"lease renewal", fmt.Sprintf("renews it every %s", docDuration(leaseRenewal))},
		{"failed redelivery cover", fmt.Sprintf("For %s (`storage.WebhookEventFailedCoverageCoolOff`)", docDuration(storage.WebhookEventFailedCoverageCoolOff))},
		{"redelivery window", fmt.Sprintf("%s (`api.MinStorageRetentionWebhookEvents`", docDuration(api.MinStorageRetentionWebhookEvents))},
		{"check suite grace", fmt.Sprintf("the wait of %s (`defaultCheckSuiteRecoveryGrace`", docDuration(defaultCheckSuiteRecoveryGrace))},
		{"recovery reopens", fmt.Sprintf("After %d reopens (`maxSynthesizedRecoveryReopens`", maxSynthesizedRecoveryReopens)},
		{"inbox sampling", fmt.Sprintf("sampled every %s (`api.WebhookInboxMetricsInterval`", docDuration(api.WebhookInboxMetricsInterval))},
		{"poll cadence", fmt.Sprintf("about the %s poll cadence", docDuration(defaultDurableWebhookPollInterval))},

		// Restatements outside the settings: the layer table, the check_suite
		// section and the metrics tables.
		{"layer table check suite", fmt.Sprintf("| About %s after the push |", docDuration(defaultCheckSuiteRecoveryGrace))},
		{"layer table reconciler", fmt.Sprintf("| Every %s, over a %d hour window |", docDuration(defaultWebhookReconcileInterval), int(defaultWebhookReconcileLookback.Hours()))},
		{"check suite diagram", fmt.Sprintf("not claimable for %s", docDuration(defaultCheckSuiteRecoveryGrace))},
		{"check suite against reconciler", fmt.Sprintf("in minutes instead of up to %d.", int((defaultWebhookReconcileInterval + defaultWebhookReconcileGrace).Minutes()))},
		{"failed cover in metrics", fmt.Sprintf("aged out of its %d minute cover", int(storage.WebhookEventFailedCoverageCoolOff.Minutes()))},
		{"scan passes in metrics", fmt.Sprintf("waits passes times %s", docDuration(defaultWebhookReconcileInterval))},
	}
	wants := make([]string, 0, len(tests))
	for _, tt := range tests {
		wants = append(wants, tt.want)
		t.Run(tt.name, func(t *testing.T) {
			assert.Contains(t, doc, tt.want, "docs/webhook-recovery.md is out of step with the code; update the guide")
		})
	}
	t.Run("every duration is pinned", func(t *testing.T) {
		assert.Empty(t, unpinnedDurations(doc, wants),
			"docs/webhook-recovery.md states a duration this test does not check; add a row for it above")
	})
}

// docDurationPattern finds a duration the guide states: "30 minutes",
// "48 hour window", or a bare bound such as "up to 45".
var docDurationPattern = regexp.MustCompile(`\b\d+ (?:second|minute|hour|day)s?\b|\bup to \d+\b`)

// unpinnedDurations returns each duration in doc that no want covers, so a
// restated default cannot drift while the row that pins it is updated.
func unpinnedDurations(doc string, wants []string) []string {
	pinned := make([]bool, len(doc))
	for _, want := range wants {
		markOccurrences(pinned, doc, want)
	}
	var unpinned []string
	for _, span := range docDurationPattern.FindAllStringIndex(doc, -1) {
		if !pinned[span[0]] || !pinned[span[1]-1] {
			unpinned = append(unpinned, doc[span[0]:span[1]])
		}
	}
	return unpinned
}

// markOccurrences sets pinned for every byte of each occurrence of want in doc.
func markOccurrences(pinned []bool, doc, want string) {
	for from := 0; ; {
		i := strings.Index(doc[from:], want)
		if i < 0 {
			return
		}
		start := from + i
		for j := start; j < start+len(want); j++ {
			pinned[j] = true
		}
		from = start + 1
	}
}
