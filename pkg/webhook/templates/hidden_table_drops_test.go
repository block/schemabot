package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

func TestHiddenTableDropConfirmationRequiresFreshUnsafeConsent(t *testing.T) {
	plan := unsafeConsentPlan("staging")
	plan.ScopedDatabase = plan.Database
	plan.PendingManualConfirmation = true
	plan.IsLocked = true
	plan.HiddenTableDrops = []apitypes.HiddenTableDrop{{
		Table: "_events_old", Namespace: plan.Database, Matches: []string{"primary"},
	}}

	comment := RenderPlanComment(*plan)
	assert.Contains(t, comment, "confirm manually with `--allow-unsafe`")
	assert.Contains(t, fencedCommands(t, comment), "schemabot apply-confirm -e staging -d payments")
	assert.NotContains(t, fencedCommands(t, comment), "schemabot apply-confirm -e staging -d payments --allow-unsafe")
}
