package presentation

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A refused change's cause lists the objects in the way before its remedy,
// so a cause longer than an error's bound still renders whole, remedy
// included, and only a flood past the cause's own bound is cut.
func TestInlineBlockedCauseKeepsTheRemedy(t *testing.T) {
	names := strings.Repeat(`"public"."daily_revenue_by_region", `, 14)
	cause := "it changes the type of a column that views " + names + "read; outside SchemaBot, in one transaction, drop them, change the column, and recreate them, then plan again"
	assert.Greater(t, len([]rune(cause)), MaxErrorLen)
	assert.Equal(t, cause, InlineBlockedCause(cause))
	assert.True(t, strings.HasSuffix(InlineError(cause), "…"), "an error's bound would cut the remedy")

	flood := strings.Repeat("x", MaxBlockedCauseLen+50)
	assert.LessOrEqual(t, len([]rune(InlineBlockedCause(flood))), MaxBlockedCauseLen)
}
