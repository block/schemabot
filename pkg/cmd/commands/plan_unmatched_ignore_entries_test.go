package commands

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

// An ignore_namespaces entry no directory matched is a useless entry to warn
// about unless the plan reports it kept a managed namespace out of the notice:
// then it excluded something. A data plane that reports nothing keeps the
// warning for every such entry.
func TestUnmatchedIgnoreEntriesLeavesOutEntriesThePlanSaysExcludedSomething(t *testing.T) {
	configured := []string{"ns85", "typo", "tenant_{env}"}

	assert.Equal(t, []string{"ns85", "typo", "tenant_staging"},
		unmatchedIgnoreEntries(configured, "staging", nil, &apitypes.PlanResponse{}),
		"a plan that reports nothing keeps every entry without a directory")
	assert.Equal(t, []string{"ns85", "typo", "tenant_staging"},
		unmatchedIgnoreEntries(configured, "staging", nil, nil))
	assert.Equal(t, []string{"typo", "tenant_staging"},
		unmatchedIgnoreEntries(configured, "staging", nil, &apitypes.PlanResponse{IgnoredManagedNamespaces: []string{"ns85"}}),
		"an entry that kept a managed namespace out is not warned about")
	assert.Equal(t, []string{"typo"},
		unmatchedIgnoreEntries(configured, "staging", []string{"ns85"}, &apitypes.PlanResponse{IgnoredManagedNamespaces: []string{"tenant_staging"}}),
		"an entry that matched a directory, or kept a namespace out, is left out")
}
