package postgres

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/engine"
)

// A render that stops on a table for a reason other than the table's shape,
// such as a catalog the renderer could not read, stays an internal failure:
// pulling again may succeed, and skip_unrepresentable_tables would not help.
// Only a refusal every table owes to its shape is answered as the request's
// own outcome.
func TestIncompleteBaselineRefusesOnlyShapeRefusals(t *testing.T) {
	renderErr := errors.New("render namespace app")
	inherited := &tableRefusal{namespace: "app", table: "click_events", detail: "d", reason: "schema files cannot describe its table inheritance", cause: errInheritedTable}
	unreadable := &tableRefusal{namespace: "app", table: "orders", detail: "d", reason: "r", cause: errors.New("read catalog row")}

	err := incompleteBaselineError(renderErr, []error{inherited})
	refusal, ok := errors.AsType[*engine.PlanRefusedError](err)
	require.True(t, ok, "a shape refusal is the request's own outcome: %v", err)
	text, _ := refusal.AuthoredText()
	assert.Contains(t, text, "app.click_events (schema files cannot describe its table inheritance)")

	err = incompleteBaselineError(renderErr, []error{inherited, unreadable})
	assert.Same(t, renderErr, err, "a refusal that is not about the table's shape keeps the render's own error")
	_, ok = errors.AsType[*engine.PlanRefusedError](err)
	assert.False(t, ok)
}
