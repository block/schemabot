package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/block/schemabot/pkg/state"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// A rollout where one deployment failed while another is still copying is in
// the running_degraded state. The CLI names a running apply "Running" and the PR
// comment names it "In Progress", and each surface keeps its own word. Both
// carry the degraded qualifier, so an operator watching the same rollout from
// the terminal and from the PR reads that a deployment has failed on both, and a
// healthy running apply carries it on neither (UX-5).
func TestDegradedRolloutStateReadsTheSameOnEverySurface(t *testing.T) {
	for _, tc := range []struct {
		name     string
		state    string
		degraded bool
	}{
		{name: "a healthy running apply", state: state.Apply.Running, degraded: false},
		{name: "a running apply with a failed deployment", state: state.Apply.RunningDegraded, degraded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := ansiEscape.ReplaceAllString(FormatProgressState(tc.state), "")
			pr := webhooktemplates.RenderApplyStatusComment(webhooktemplates.ApplyStatusCommentData{
				ApplyID: "apply-5e6f7a8b", Database: "shop", Environment: "staging", State: tc.state,
			})

			if tc.degraded {
				assert.Contains(t, cli, presentation.DegradedQualifier, "the CLI says the rollout is degraded")
				assert.Contains(t, pr, "**Status**: In Progress "+presentation.DegradedQualifier, "the PR comment says the rollout is degraded")
				return
			}
			assert.NotContains(t, cli, presentation.DegradedQualifier, "the CLI does not call a healthy apply degraded")
			assert.NotContains(t, pr, presentation.DegradedQualifier, "the PR comment does not call a healthy apply degraded")
		})
	}
}
