package api

import (
	"testing"

	"github.com/stretchr/testify/assert"

	ternv1 "github.com/block/schemabot/pkg/proto/ternv1"
)

// A rollback's stored plan states whether the engine can apply it to some of
// a namespace's shards first exactly as the diff it was built from does.
func TestRollbackPlanFromDiffKeepsTheShardSubsetCapability(t *testing.T) {
	for _, applies := range []bool{true, false} {
		plan := rollbackPlanFromDiff(&ternv1.PlanDiffResponse{AppliesShardSubsets: applies})
		assert.Equal(t, applies, plan.GetAppliesShardSubsets())
		assert.NotEmpty(t, plan.GetPlanId(), "the rollback plan gets its own identifier")
	}
}
