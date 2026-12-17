package commands

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

// The plan of a rollout whose targets were each planned against their own live
// schema lists every target's advisory findings, not only the primary's, and
// names the targets that raised a finding only some of them did. That is the
// list the PR comment points to when it leaves findings out to fit.
func TestWritePlanBody_IndependentRolloutListsEveryTargetsLint(t *testing.T) {
	plan := &apitypes.PlanResponse{
		PlanID:   "plan-rollout",
		Database: "orders",
		Engine:   "mysql",
		Changes:  addColumnTo("region"),
		LintResults: []*apitypes.LintViolationResponse{
			{Table: "orders", Message: "Column `region` has no index", Severity: "warning"},
		},
		Rollout: &apitypes.PlanRolloutResponse{
			Members:     2,
			Independent: true,
			Groups: []*apitypes.PlanMemberGroupResponse{
				{Members: paymentsTargets(1, 1), Primary: true, Changes: addColumnTo("region")},
				{Members: paymentsTargets(2, 2), Changes: addColumnTo("tier")},
			},
			LintResults: []*apitypes.LintViolationResponse{
				{Table: "accounts", Message: "Column `note` uses collation `utf8mb4_general_ci`", Severity: "warning", Targets: paymentsTargets(2, 2)},
				{Table: "orders", Message: "Column `region` has no index", Severity: "warning"},
			},
		},
	}

	out := stripAnsi(captureStdout(func() { writePlanBody(plan, "", false) }))

	assert.Contains(t, out, "Lint Warnings (2):", "%s", out)
	assert.Contains(t, out, "  • accounts on target prod/payments-002: Column `note` uses collation `utf8mb4_general_ci`\n", "%s", out)
	assert.Contains(t, out, "  • orders: Column `region` has no index\n", "%s", out)
}
