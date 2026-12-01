package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"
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
			Message:    "PostgreSQL cannot drop an enum label, so label 'paid' stays on enum type \"order_status\"",
		}},
	}
	out := RenderPlanComment(data)
	assert.Contains(t, out, "✅ **No schema changes detected**")
	assert.Contains(t, out, "**Lint Warnings**: 1 advisory finding")
	assert.Contains(t, out, "label 'paid' stays on enum type")

	data.IsLocked = true
	assert.NotContains(t, RenderPlanComment(data), "Lint Warnings")
}
