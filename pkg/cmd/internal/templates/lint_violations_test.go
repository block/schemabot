package templates

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/apitypes"
)

// The CLI plan lists a lint finding's advice indented under the finding. Advice
// that runs over several lines keeps every line under its finding, so the
// second line is not read as the start of something else.
func TestWriteLintViolations_MultiLineAdviceStaysIndented(t *testing.T) {
	out := captureStdout(t, func() {
		WriteLintViolations([]apitypes.LintViolationResponse{{
			Table:      "orders",
			Message:    `Primary key column "id" uses "integer"`,
			Suggestion: "Change column \"id\" to a supported column type\nsuch as \"bigint\".\n",
		}})
	})
	assert.Contains(t, out, "  • orders: Primary key column \"id\" uses \"integer\"\n")
	assert.Contains(t, out, "    Change column \"id\" to a supported column type\n    such as \"bigint\".\n")
	assert.NotContains(t, out, "\n    \n", "a trailing newline in the advice must not leave an empty indented line")
}
