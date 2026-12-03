package templates

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A plan with nothing to run still lists its lint findings under the
// no-changes line, so a dropped enum label that stays on the type is not
// hidden behind a plan that reads as matching the file. The locked apply
// comment leaves them out, as it does on a plan with changes.
func TestRenderPlanComment_LintWarningsShownOnNoChanges(t *testing.T) {
	data := PlanCommentData{
		Database: "testapp", Environment: "staging", DatabaseType: "postgres",
		LintViolations: []LintViolationData{{
			Table:      "order_status",
			LinterName: "enum_label_kept",
			Message:    "PostgreSQL cannot drop an enum label, so label 'paid' stays on enum type \"public\".\"order_status\"",
		}},
	}
	out := RenderPlanComment(data)
	assert.Contains(t, out, "✅ **No schema changes detected**")
	assert.Contains(t, out, "**Lint Warnings**: 1 advisory finding")
	assert.Contains(t, out, "label 'paid' stays on enum type")

	data.IsLocked = true
	assert.NotContains(t, RenderPlanComment(data), "Lint Warnings")
}

func enumLabelKeptFinding(targets ...string) LintViolationData {
	return LintViolationData{
		Table:      "order_status",
		LinterName: "enum_label_kept",
		Message:    "PostgreSQL cannot drop an enum label, so label 'paid' stays on enum type \"public\".\"order_status\"",
		Targets:    targets,
	}
}

// A rollout whose targets are all at the desired schema still shows a finding
// another target raised, such as a dropped enum label only that target's type
// still carries, and names the target it is on.
func TestRenderPlanComment_OtherTargetsLintShownWhenNoTargetHasWork(t *testing.T) {
	data := PlanCommentData{
		Database: "testapp", Environment: "staging", DatabaseType: "postgres",
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: []DeploymentDriftEntry{
				{Deployment: "primary", Target: "orders_1", Primary: true, Class: "planned"},
				{Deployment: "primary", Target: "orders_2", Class: "planned"},
			},
			Plans: []DeploymentPlanGroup{
				{Members: []string{"primary/orders_1", "primary/orders_2"}, Primary: true,
					LintViolations: []LintViolationData{enumLabelKeptFinding("primary/orders_2")}},
			},
		},
	}
	out := RenderPlanComment(data)
	assert.Contains(t, out, "✅ **No schema changes detected**")
	_, lint, found := strings.Cut(out, "**Lint Warnings**: 1 advisory finding")
	require.True(t, found, out)
	assert.Contains(t, lint, "label 'paid' stays on enum type")
	assert.Contains(t, lint, "`primary/orders_2`")
	assert.NotContains(t, lint, "`primary/orders_1`")
}

// A kept enum label describes the target's live schema, not its plan, so a
// target with no work still counts when deciding whether every target carries
// it: when only the target with work keeps the label, the finding names it.
func TestRenderPlanComment_KeptEnumLabelNamesItsTargetWhenOnlySomeTargetsHaveWork(t *testing.T) {
	work := []KeyspaceChangeData{{Keyspace: "public", Statements: []string{`ALTER TABLE "orders" ADD COLUMN "note" text;`}}}
	data := PlanCommentData{
		Database: "testapp", Environment: "staging", DatabaseType: "postgres",
		Changes: work,
		DeploymentDrift: &DeploymentDriftData{
			Computed: true, Clean: true, Independent: true,
			Deployments: []DeploymentDriftEntry{
				{Deployment: "primary", Target: "orders_1", Primary: true, Class: "planned"},
				{Deployment: "primary", Target: "orders_2", Class: "planned"},
			},
			Plans: []DeploymentPlanGroup{
				{Members: []string{"primary/orders_1"}, Primary: true, Changes: work,
					LintViolations: []LintViolationData{enumLabelKeptFinding()}},
				{Members: []string{"primary/orders_2"}},
			},
		},
	}
	out := RenderPlanComment(data)
	_, lint, found := strings.Cut(out, "**Lint Warnings**: 1 advisory finding")
	require.True(t, found, out)
	assert.Contains(t, lint, "on target `primary/orders_1`", out)
	assert.NotContains(t, lint, "`primary/orders_2`", out)
}

// A multi-environment comment with no work anywhere still shows each
// environment's findings, under the environment's name when they differ and
// once when every environment raised the same ones.
func TestRenderMultiEnvPlanComment_LintShownWhenNoEnvironmentHasWork(t *testing.T) {
	plans := func(staging, production []LintViolationData) MultiEnvPlanCommentData {
		return MultiEnvPlanCommentData{
			Database: "testapp", DatabaseType: "postgres",
			Environments: []string{"staging", "production"},
			Plans: map[string]*PlanCommentData{
				"staging":    {Environment: "staging", LintViolations: staging},
				"production": {Environment: "production", LintViolations: production},
			},
		}
	}

	out := RenderMultiEnvPlanComment(plans([]LintViolationData{enumLabelKeptFinding()}, nil))
	assert.Contains(t, out, "✅ **No schema changes detected** for any environment.")
	_, lint, found := strings.Cut(out, "**Staging**")
	require.True(t, found, out)
	assert.Contains(t, lint, "**Lint Warnings**: 1 advisory finding")
	assert.Contains(t, lint, "label 'paid' stays on enum type")
	assert.NotContains(t, out, "**Production**")

	both := []LintViolationData{enumLabelKeptFinding()}
	out = RenderMultiEnvPlanComment(plans(both, both))
	assert.Equal(t, 1, strings.Count(out, "**Lint Warnings**"), out)
	assert.NotContains(t, out, "**Staging**")
}

// An environment with nothing to run beside one with changes keeps its own
// findings in its section.
func TestRenderMultiEnvPlanComment_UnchangedEnvironmentKeepsItsLint(t *testing.T) {
	production := greenfieldPlan("production", "orders", 1)
	data := MultiEnvPlanCommentData{
		Database: "testapp", DatabaseType: "postgres",
		Environments: []string{"staging", "production"},
		Plans: map[string]*PlanCommentData{
			"staging":    {Environment: "staging", LintViolations: []LintViolationData{enumLabelKeptFinding()}},
			"production": &production,
		},
	}
	out := RenderMultiEnvPlanComment(data)
	staging, _, found := strings.Cut(out, "### Production")
	require.True(t, found, out)
	_, staging, found = strings.Cut(staging, "### Staging")
	require.True(t, found, out)
	assert.Contains(t, staging, "No schema changes")
	assert.Contains(t, staging, "**Lint Warnings**: 1 advisory finding")
	assert.Contains(t, staging, "label 'paid' stays on enum type")
}

// An undeclared invalid index is about what a target's live schema holds, as a
// kept enum label is, so a rollout shows it only on the targets that raised it.
func TestDescribesLiveSchema(t *testing.T) {
	assert.True(t, describesLiveSchema(LintViolationData{LinterName: enumLabelKeptLinter}))
	assert.True(t, describesLiveSchema(LintViolationData{LinterName: invalidIndexUndeclaredLinter}))
	assert.False(t, describesLiveSchema(LintViolationData{LinterName: "unsafe_drop"}))
}
