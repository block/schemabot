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
		many := unmanagedConfigs(maxUnmanagedConfigsListed + extra)

		body := RenderUnmanagedSchemaConfigsNotice([]string{"staging", "production"}, many)

		assert.Equal(t, maxUnmanagedConfigsListed, strings.Count(body, "declares database"))
		assert.Contains(t, body, "declares database `database_0019`\n"+fmt.Sprintf(unmanagedConfigsOmittedLine, 3)+"\nThese schema changes will **not** be planned")
		for _, cfg := range many[maxUnmanagedConfigsListed:] {
			assert.NotContains(t, body, cfg.SchemaPath)
		}
	})

	t.Run("names every config when there are exactly as many as the bound", func(t *testing.T) {
		body := RenderUnmanagedSchemaConfigsNotice(nil, unmanagedConfigs(maxUnmanagedConfigsListed))

		assert.Equal(t, maxUnmanagedConfigsListed, strings.Count(body, "declares database"))
		assert.NotContains(t, body, "- and ")
	})

	t.Run("a PR declaring thousands of configs stays under the comment limit", func(t *testing.T) {
		body := RenderUnmanagedSchemaConfigsNotice([]string{"staging", "production"}, unmanagedConfigs(2000))

		assert.LessOrEqual(t, len(body), commentBodyLimit)
		assert.Contains(t, body, fmt.Sprintf(unmanagedConfigsOmittedLine, 1980))
	})

	t.Run("long database names are counted once the list passes its byte bound", func(t *testing.T) {
		body := RenderUnmanagedSchemaConfigsNotice([]string{"staging"}, longNamedUnmanagedConfigs(maxUnmanagedConfigsListed))

		assert.LessOrEqual(t, len(body), commentBodyLimit)
		assert.Equal(t, 4, strings.Count(body, "declares database"))
		assert.Contains(t, body, fmt.Sprintf(unmanagedConfigsOmittedLine, maxUnmanagedConfigsListed-4)+"\nThese schema changes will **not** be planned")
	})
}

// longNamedUnmanagedConfigs returns n configs whose database names are 4,000
// characters long, so the byte bound, not the count, decides how many a list
// names: four lines fit in maxUnmanagedConfigsListBytes and a fifth does not.
func longNamedUnmanagedConfigs(n int) []UnmanagedSchemaConfigNoticeData {
	out := unmanagedConfigs(n)
	for i := range out {
		out[i].Database = strings.Repeat("d", 4000)
	}
	return out
}

// The plan note is appended after the plan is fitted, and the fit reserves its
// size. A PR declaring thousands of unmanaged configs must not let the note eat
// the DDL budget, so the plan keeps its DDL and the comment stays under the
// limit.
func TestRenderUnmanagedSchemaPlanNoteBoundsTheList(t *testing.T) {
	t.Run("names a fixed number of configs and counts the rest", func(t *testing.T) {
		const extra = 3
		many := unmanagedConfigs(maxUnmanagedConfigsListed + extra)

		note := RenderUnmanagedSchemaPlanNote([]string{"staging"}, many)

		assert.Equal(t, maxUnmanagedConfigsListed, strings.Count(note, "declares database"))
		assert.True(t, strings.HasSuffix(note, "declares database `database_0019`\n"+fmt.Sprintf(unmanagedConfigsOmittedLine, 3)), note)
		for _, cfg := range many[maxUnmanagedConfigsListed:] {
			assert.NotContains(t, note, cfg.SchemaPath)
		}
	})

	t.Run("names every config when there are exactly as many as the bound", func(t *testing.T) {
		note := RenderUnmanagedSchemaPlanNote([]string{"staging"}, unmanagedConfigs(maxUnmanagedConfigsListed))

		assert.Equal(t, maxUnmanagedConfigsListed, strings.Count(note, "declares database"))
		assert.NotContains(t, note, "- and ")
	})

	t.Run("a plan beside thousands of unmanaged configs keeps its DDL under the comment limit", func(t *testing.T) {
		plan := planData()
		data := multiEnvPlanData(map[string]*PlanCommentData{"staging": &plan})
		data.UnmanagedSchema = unmanagedConfigs(2000)
		data.UnmanagedEnvironments = []string{"staging"}

		rendered := RenderMultiEnvPlanComment(data)

		assert.LessOrEqual(t, len(rendered), commentBodyLimit)
		assert.Contains(t, rendered, "ADD COLUMN `email`")
		assert.Contains(t, rendered, fmt.Sprintf(unmanagedConfigsOmittedLine, 1980))
		assert.True(t, strings.HasSuffix(rendered, "\n\n"+testAgentHintFooter))
	})

	t.Run("a plan beside configs with long database names keeps its DDL under the comment limit", func(t *testing.T) {
		plan := planData()
		data := multiEnvPlanData(map[string]*PlanCommentData{"staging": &plan})
		data.UnmanagedSchema = longNamedUnmanagedConfigs(maxUnmanagedConfigsListed)
		data.UnmanagedEnvironments = []string{"staging"}

		rendered := RenderMultiEnvPlanComment(data)

		assert.LessOrEqual(t, len(rendered), commentBodyLimit)
		assert.Contains(t, rendered, "ADD COLUMN `email`")
		assert.Equal(t, 4, strings.Count(rendered, "declares database `ddd"))
		assert.Contains(t, rendered, fmt.Sprintf(unmanagedConfigsOmittedLine, maxUnmanagedConfigsListed-4))
	})
}
