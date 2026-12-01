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
	for _, other := range []*storage.Check{
		{Status: checkStatusInProgress},
		{DatabaseType: aggregateSentinel, DatabaseName: "tenant", Conclusion: checkConclusionActionRequired},
		{Environment: "qa", DatabaseName: "bad|name", Status: checkStatusCompleted, Conclusion: checkConclusionActionRequired, HasChanges: true},
	} {
		assert.Empty(t, pendingDatabaseMarker([]*storage.Check{pending, other}, ""))
	}
}
