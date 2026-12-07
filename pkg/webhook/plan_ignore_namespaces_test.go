package webhook

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
	ghclient "github.com/block/schemabot/pkg/github"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// An operator retires namespace ns85 on the primary target and ns58 on another
// rollout target, deletes both directories, and keeps both under
// ignore_namespaces. The plan comment lists both among the excluded
// namespaces, beside the one whose directory an entry removed, and only the
// typo that kept nothing out is left for the warning.
func TestExcludedNamespacesListsNamespacesRetiredOnAnyTarget(t *testing.T) {
	schemaResult := &ghclient.SchemaRequestResult{
		IgnoredNamespaces: []string{"scratch"},
		IgnoreNamespaces:  []string{"scratch", "ns85", "ns58", "ns5"},
	}
	planResp := &apitypes.PlanResponse{IgnoredManagedNamespaces: []string{"ns85"}}
	drift := &templates.DeploymentDriftData{IgnoredManagedNamespaces: []string{"ns58", "ns85"}}

	excluded := excludedNamespaces(schemaResult, planResp, drift)
	assert.Equal(t, []string{"ns58", "ns85", "scratch"}, excluded)
	assert.Equal(t, []string{"ns85", "scratch"}, excludedNamespaces(schemaResult, planResp, nil))
}

// An apply command's comment lists the same excluded namespaces as the plan
// comment on the PR, including one retired only on another rollout target,
// so the two comments never disagree about what config withholds.
func TestApplyCommandCommentListsNamespacesRetiredOnAnotherTarget(t *testing.T) {
	h := &Handler{logger: slog.Default()}
	schemaResult := &ghclient.SchemaRequestResult{
		Database:          "testdb",
		IgnoredNamespaces: []string{"scratch"},
		IgnoreNamespaces:  []string{"scratch", "ns58"},
	}
	planResp := &apitypes.PlanResponse{PlanID: "plan-1"}
	rollout := &templates.DeploymentDriftData{IgnoredManagedNamespaces: []string{"ns58"}}

	plan := h.planCommentData(schemaResult, planResp, rollout, "staging", "", "jdoe")
	apply := h.commandPlanCommentData(schemaResult, planResp, rollout, "staging", "jdoe", CommandResult{})
	assert.Equal(t, []string{"ns58", "scratch"}, apply.IgnoredNamespaces)
	assert.Equal(t, plan.IgnoredNamespaces, apply.IgnoredNamespaces)
}
