package webhook

import (
	"strings"
	"testing"

	"github.com/block/schemabot/pkg/storage"
	"github.com/stretchr/testify/assert"
)

func TestPendingDatabaseEvidence(t *testing.T) {
	pending := &storage.Check{Environment: "qa", DatabaseName: "orders", DatabaseType: "mysql", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true}
	marker := pendingDatabaseMarker([]*storage.Check{pending}, "payments")
	assert.Equal(t, pendingDatabaseDetails{Environment: "qa", Tenant: "payments", Databases: []string{"orders"}}, readPendingDatabaseMarker(marker, "qa"))
	assert.Empty(t, readPendingDatabaseMarker(marker, "staging").Databases)
	assert.Empty(t, readPendingDatabaseMarker(strings.TrimSuffix(marker, " -->\n"), "qa").Databases)
	blocked := *pending
	blocked.BlockingReason = "reconciliation required"
	for _, other := range []*storage.Check{
		&blocked,
		{Status: checkStatusInProgress},
		{DatabaseType: aggregateSentinel, DatabaseName: "tenant", Conclusion: checkConclusionActionRequired},
		{Environment: "qa", DatabaseName: "bad|name", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true},
	} {
		assert.Empty(t, pendingDatabaseMarker([]*storage.Check{pending, other}, ""))
	}
}

func TestPendingDatabaseMarkerWithPrerequisite(t *testing.T) {
	render := aggregateRender{Conclusion: checkConclusionActionRequired, Contributions: []*storage.Check{
		{Environment: "qa", DatabaseName: "orders", DatabaseType: "mysql", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true},
	}}
	_, summary := render.text()
	assert.Contains(t, summary, pendingMarkerPrefix)
	render.PrerequisiteNotice = "Waiting for sandbox."
	_, summary = render.text()
	assert.Contains(t, summary, render.PrerequisiteNotice)
	assert.NotContains(t, summary, pendingMarkerPrefix)
}
