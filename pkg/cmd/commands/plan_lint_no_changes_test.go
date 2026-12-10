package commands

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

// A plan with nothing to run still prints its lint findings after the
// no-changes message, in both the plan and apply layouts, so a dropped enum
// label that stays on the type is not hidden behind a clean result.
func TestWritePlanBody_LintWarningsShownOnNoChanges(t *testing.T) {
	const message = "PostgreSQL cannot drop an enum label, so label 'paid' stays on enum type \"order_status\""
	noChanges := &apitypes.PlanResponse{Engine: "postgres", LintResults: []*apitypes.LintViolationResponse{{
		Table: "order_status", Linter: "enum_label_kept", Severity: "warning", Message: message,
	}}}
	for name, isApply := range map[string]bool{"plan": false, "apply": true} {
		t.Run(name, func(t *testing.T) {
			out := stripAnsi(captureStdout(func() { writePlanBody(noChanges, "", isApply) }))
			noChangesAt := strings.Index(out, "No schema changes detected")
			warningAt := strings.Index(out, "label 'paid' stays on enum type")
			assert.GreaterOrEqual(t, noChangesAt, 0, "no-changes message missing:\n%s", out)
			assert.Greater(t, warningAt, noChangesAt, "warning follows the no-changes message:\n%s", out)
		})
	}
}
