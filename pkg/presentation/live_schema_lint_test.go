package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// An undeclared invalid index is about what a target's live schema holds, as a
// kept enum label is, so a rollout shows it only on the targets that raised it.
// A finding about a planned change is not.
func TestLintDescribesLiveSchema(t *testing.T) {
	assert.True(t, LintDescribesLiveSchema(LinterEnumLabelKept))
	assert.True(t, LintDescribesLiveSchema(LinterInvalidIndexUndeclared))
	assert.False(t, LintDescribesLiveSchema("unsafe_drop"))
}
