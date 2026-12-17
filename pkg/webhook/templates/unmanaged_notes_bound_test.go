package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// unmanagedConfigs returns n distinct unmanaged schema configs.
func unmanagedConfigs(n int) []UnmanagedSchemaConfigNoticeData {
	out := make([]UnmanagedSchemaConfigNoticeData, n)
	for i := range out {
		out[i] = UnmanagedSchemaConfigNoticeData{
			Database:   fmt.Sprintf("database_%04d", i),
			SchemaPath: fmt.Sprintf("services/team_%04d/service_%04d/schema", i, i),
		}
	}
	return out
}

// A PR can declare any number of unmanaged schema configs, and GitHub rejects
// a comment over its size limit. The notice therefore names a fixed number of
// configs and counts the rest, so it never reaches the oversized-comment
// replacement that would hide every path from the operator.
func TestRenderUnmanagedSchemaConfigsNoticeBoundsTheList(t *testing.T) {
	t.Run("names a fixed number of configs and counts the rest", func(t *testing.T) {
		const extra = 3
		many := unmanagedConfigs(maxUnmanagedConfigsInNotes + extra)

		body := RenderUnmanagedSchemaConfigsNotice([]string{"staging", "production"}, many)

		assert.Equal(t, maxUnmanagedConfigsInNotes, strings.Count(body, "declares database"))
		assert.Contains(t, body, "declares database `database_0019`\n- and 3 more\n\nThese schema changes will **not** be planned")
		for _, cfg := range many[maxUnmanagedConfigsInNotes:] {
			assert.NotContains(t, body, cfg.SchemaPath)
		}
	})

	t.Run("names every config when there are exactly as many as the bound", func(t *testing.T) {
		body := RenderUnmanagedSchemaConfigsNotice(nil, unmanagedConfigs(maxUnmanagedConfigsInNotes))

		assert.Equal(t, maxUnmanagedConfigsInNotes, strings.Count(body, "declares database"))
		assert.NotContains(t, body, " more\n")
	})

	t.Run("a PR declaring thousands of configs stays under the comment limit", func(t *testing.T) {
		body := RenderUnmanagedSchemaConfigsNotice([]string{"staging", "production"}, unmanagedConfigs(2000))

		assert.LessOrEqual(t, len(body), commentBodyLimit)
		assert.Contains(t, body, "- and 1980 more\n")
	})
}

// The plan note is appended after the plan is fitted, and the fit reserves its
// size. A PR declaring thousands of unmanaged configs must not let the note eat
// the DDL budget, so the plan keeps its DDL and the comment stays under the
// limit.
func TestRenderUnmanagedSchemaPlanNoteBoundsTheList(t *testing.T) {
	t.Run("names a fixed number of configs and counts the rest", func(t *testing.T) {
		const extra = 3
		many := unmanagedConfigs(maxUnmanagedConfigsInNotes + extra)

		note := RenderUnmanagedSchemaPlanNote([]string{"staging"}, many)

		assert.Equal(t, maxUnmanagedConfigsInNotes, strings.Count(note, "declares database"))
		assert.True(t, strings.HasSuffix(note, "declares database `database_0019`\n- and 3 more\n"), note)
		for _, cfg := range many[maxUnmanagedConfigsInNotes:] {
			assert.NotContains(t, note, cfg.SchemaPath)
		}
	})

	t.Run("names every config when there are exactly as many as the bound", func(t *testing.T) {
		note := RenderUnmanagedSchemaPlanNote([]string{"staging"}, unmanagedConfigs(maxUnmanagedConfigsInNotes))

		assert.Equal(t, maxUnmanagedConfigsInNotes, strings.Count(note, "declares database"))
		assert.NotContains(t, note, " more\n")
	})

	t.Run("a plan beside thousands of unmanaged configs keeps its DDL under the comment limit", func(t *testing.T) {
		plan := planData()
		data := multiEnvPlanData(map[string]*PlanCommentData{"staging": &plan})
		data.UnmanagedSchema = unmanagedConfigs(2000)
		data.UnmanagedEnvironments = []string{"staging"}

		rendered := RenderMultiEnvPlanComment(data)

		assert.LessOrEqual(t, len(rendered), commentBodyLimit)
		assert.Contains(t, rendered, "ADD COLUMN `email`")
		assert.Contains(t, rendered, "- and 1980 more\n")
		assert.True(t, strings.HasSuffix(rendered, "\n\n"+testAgentHintFooter))
	})
}
