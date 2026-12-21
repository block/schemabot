package templates

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// A PR can declare any number of unmanaged schema configs, and GitHub rejects a
// Check Run whose text is over its limit. The passing summary therefore names
// a fixed number of configs and counts the rest.
func TestRenderUnmanagedSchemaPassingCheckBoundsTheList(t *testing.T) {
	configs := func(n int) []UnmanagedSchemaConfigNoticeData {
		out := make([]UnmanagedSchemaConfigNoticeData, n)
		for i := range out {
			out[i] = UnmanagedSchemaConfigNoticeData{
				Database:   fmt.Sprintf("db%d", i),
				SchemaPath: fmt.Sprintf("services/svc%d/schema", i),
			}
		}
		return out
	}

	t.Run("names a fixed number of configs and counts the rest", func(t *testing.T) {
		const extra = 3
		many := configs(maxUnmanagedConfigsListed + extra)

		_, summary := RenderUnmanagedSchemaPassingCheck("production", many)

		var want strings.Builder
		want.WriteString("This PR changes schema only under paths SchemaBot does not manage in `production`, so there is nothing to plan or apply in `production`:\n\n")
		for _, cfg := range many[:maxUnmanagedConfigsListed] {
			fmt.Fprintf(&want, "- `%s` declares database `%s`\n", cfg.SchemaPath, cfg.Database)
		}
		fmt.Fprintf(&want, unmanagedConfigsOmittedLine, 3)
		assert.Equal(t, want.String(), summary)
		for _, cfg := range many[maxUnmanagedConfigsListed:] {
			assert.NotContains(t, summary, cfg.SchemaPath)
			assert.NotContains(t, summary, "`"+cfg.Database+"`")
		}
	})

	// The names come from the PR with no length limit, so twenty long ones
	// alone would pass GitHub's Check Run text limit. The summary names the
	// configs that fit its byte bound and counts the rest, and a config too long
	// to fit on its own is counted rather than named.
	t.Run("counts configs whose names would take it past its byte bound", func(t *testing.T) {
		long := strings.Repeat("x", 3300)
		configs := make([]UnmanagedSchemaConfigNoticeData, maxUnmanagedConfigsListed)
		for i := range configs {
			configs[i] = UnmanagedSchemaConfigNoticeData{Database: fmt.Sprintf("%s_%02d", long, i), SchemaPath: fmt.Sprintf("services/svc%02d/schema", i)}
		}

		_, summary := RenderUnmanagedSchemaPassingCheck("production", configs)

		named := strings.Count(summary, "declares database")
		assert.LessOrEqual(t, len(summary), maxUnmanagedConfigsSummaryBytes+len(fmt.Sprintf(unmanagedConfigsOmittedLine, maxUnmanagedConfigsListed)))
		assert.Equal(t, 4, named, "four 3.3 KB lines fit in 16 KiB, a fifth does not")
		assert.True(t, strings.HasSuffix(summary, fmt.Sprintf(unmanagedConfigsOmittedLine, maxUnmanagedConfigsListed-named)), summary[len(summary)-40:])

		huge := []UnmanagedSchemaConfigNoticeData{{Database: strings.Repeat("y", 70000), SchemaPath: "services/huge/schema"}}
		_, summary = RenderUnmanagedSchemaPassingCheck("production", huge)

		assert.NotContains(t, summary, "services/huge/schema")
		assert.True(t, strings.HasSuffix(summary, ":\n\n"+fmt.Sprintf(unmanagedConfigsOmittedLine, 1)), "a config too long to fit is counted")
	})

	t.Run("names a config whose line ends the summary exactly on its byte bound", func(t *testing.T) {
		_, header := RenderUnmanagedSchemaPassingCheck("production", nil)
		lineWithoutName := len("- `a` declares database ``\n")
		onTheBound := []UnmanagedSchemaConfigNoticeData{{
			Database:   strings.Repeat("d", maxUnmanagedConfigsSummaryBytes-len(header)-lineWithoutName),
			SchemaPath: "a",
		}}

		_, summary := RenderUnmanagedSchemaPassingCheck("production", onTheBound)

		assert.Len(t, summary, maxUnmanagedConfigsSummaryBytes)
		assert.Equal(t, 1, strings.Count(summary, "declares database"))
		assert.NotContains(t, summary, "- and ")

		onTheBound[0].Database += "d"
		_, summary = RenderUnmanagedSchemaPassingCheck("production", onTheBound)

		assert.NotContains(t, summary, "declares database", "one byte past the bound is counted")
	})

	t.Run("names every config when there are exactly as many as the bound", func(t *testing.T) {
		_, summary := RenderUnmanagedSchemaPassingCheck("", configs(maxUnmanagedConfigsListed))

		assert.Equal(t, maxUnmanagedConfigsListed, strings.Count(summary, "declares database"))
		assert.NotContains(t, summary, "- and ")
	})
}
