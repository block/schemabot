//go:build integration

package webhook

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/api"
)

// A pull request's staging and production checks both passed on an earlier
// plan. An operator then comments a plan of production narrowed to shard -80.
// The narrowing is refused, either because production rolls out to several
// targets or because the engine applies a schema change to every shard
// together. Either way the comment answers with the refusal, and production's
// check stays as the earlier plan of every shard recorded it, because a plan
// narrowed to some shards never speaks for the environment (MG-12).
func TestE2EShardNarrowedPlanRefusalLeavesTheEnvironmentCheck(t *testing.T) {
	tests := []struct {
		name    string
		targets []api.TargetEntry
		refusal string
	}{
		{
			name:    "several targets",
			targets: []api.TargetEntry{{Target: "orders-001", Namespaces: []string{"ns_0"}}, {Target: "orders-002", Namespaces: []string{"ns_1"}}},
			refusal: "has 2 targets in `production`, so a plan of it cannot be narrowed to shards",
		},
		{
			name:    "engine applies every shard together",
			targets: []api.TargetEntry{{Target: "orders-001", Namespaces: []string{"ns_0", "ns_1"}}},
			refusal: "applies a schema change to every shard together, so the plan cannot be narrowed to shard `-80`",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := newMultiEnvPlanHarness(t, tt.targets, &namespaceSelectingTernClient{}, nil)
			p.seedPassingChecks(t, "staging", "production")

			body := p.comment(t, "schemabot plan -e production --shard=-80")

			assert.Contains(t, body, tt.refusal)
			byEnv := p.checksByEnv(t)
			require.Contains(t, byEnv, "production")
			assert.Equal(t, checkConclusionSuccess, byEnv["production"].Conclusion, "the refused narrowed plan records no check state")
			assert.Empty(t, p.publishedAggregates(), "the refused narrowed plan recomputes no aggregate")
		})
	}
}
