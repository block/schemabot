package commands

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/cmd/internal/templates"
	"github.com/block/schemabot/pkg/ui"
	webhooktemplates "github.com/block/schemabot/pkg/webhook/templates"
)

// TestPreviewPlanDisclosuresSelectIndividually verifies each plan-comment
// disclosure preview is selectable on its own, not only inside the "all"
// listings, so an operator checking a rendering can ask for just that one.
func TestPreviewPlanDisclosuresSelectIndividually(t *testing.T) {
	tests := []struct {
		previewType templates.PreviewType
		want        string
	}{
		{templates.PreviewCommentPlanIgnoredNamespaces, "excluded from this plan by `ignore_namespaces`"},
		{templates.PreviewCommentPlanExemptTables, "kept because their names mark them as archives"},
		{templates.PreviewCommentPlanUnmanagedNamespace, "Tables in `orders` are no longer managed by SchemaBot (no schema directory): `line_items`, `orders`"},
		{templates.PreviewCommentPlanRollbackBlockers, "- `audit_log`: unlogged tables cannot be rendered as a desired schema"},
		{templates.PreviewCommentPlanUnmanagedSchema, "- `services/inventory/schema` declares database `inventory`"},
		{templates.PreviewCommentPlanIgnoreTables, "excluded by `ignore_tables`: `flyway_schema_history`"},
		{templates.PreviewCommentPlanIgnoreTablesSharded, "Tables in 8 namespaces (`testapp_01`, `testapp_02`, `testapp_03`, and 5 more) excluded by `ignore_tables`: `flyway_schema_history`"},
		{templates.PreviewCommentPlanDropTables, "DROP TABLE `_events_old`;"},
		{templates.PreviewCommentPlanDropTablesUnmatched, "`drop_tables` entry `_events_olds` names no table on the target"},
		{templates.PreviewCommentPlanWhoCanApply, "- Operators: `acme/testapp-operators`"},
	}
	for _, tt := range tests {
		t.Run(string(tt.previewType), func(t *testing.T) {
			var runErr error
			out := captureStdout(func() {
				cmd := &PreviewCmd{Type: string(tt.previewType)}
				runErr = cmd.Run(&Globals{})
			})
			require.NoError(t, runErr)
			assert.Contains(t, out, tt.want)
		})
	}
}

// A live TUI preview replays a scenario that never ends, so pressing Esc is
// how the preview finishes. That is a success for the preview, not an operator
// leaving an apply behind, so it exits 0; any other watch result is kept.
func TestPreviewTUI_LeavingTheLivePreviewSucceeds(t *testing.T) {
	assert.NoError(t, previewWatchExit(detachedFromWatch()))
	assert.NoError(t, previewWatchExit(nil))
	assert.Equal(t, 1, ExitCodeFor(previewWatchExit(ErrSilent)), "a watch that could not follow the scenario still fails")
}

// A preview pins the clocks only while it renders. Whatever clocks were in
// place before it, even ones another caller installed, are back afterward,
// however many previews run in the process.
func TestPreviewRestoresTheClocks(t *testing.T) {
	sentinel := time.Date(2001, 2, 3, 4, 5, 6, 0, time.UTC)
	prevTimestamp, prevNow, prevUINow := webhooktemplates.TimestampFunc, webhooktemplates.NowFunc, ui.NowFunc
	t.Cleanup(func() {
		webhooktemplates.TimestampFunc, webhooktemplates.NowFunc, ui.NowFunc = prevTimestamp, prevNow, prevUINow
	})
	webhooktemplates.TimestampFunc = func() string { return "sentinel timestamp" }
	webhooktemplates.NowFunc = func() time.Time { return sentinel }
	ui.NowFunc = func() time.Time { return sentinel }

	for range 2 {
		var runErr error
		captureStdout(func() { runErr = (&PreviewCmd{Type: string(templates.PreviewCommentPlanDropTables)}).Run(&Globals{}) })
		require.NoError(t, runErr)
	}

	assert.Equal(t, "sentinel timestamp", webhooktemplates.TimestampFunc())
	assert.Equal(t, sentinel, webhooktemplates.NowFunc())
	assert.Equal(t, sentinel, ui.NowFunc())
}
