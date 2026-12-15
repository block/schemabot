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
		want.WriteString("- and 3 more\n")
		assert.Equal(t, want.String(), summary)
		for _, cfg := range many[maxUnmanagedConfigsListed:] {
			assert.NotContains(t, summary, cfg.SchemaPath)
			assert.NotContains(t, summary, "`"+cfg.Database+"`")
		}
	})

	t.Run("names every config when there are exactly as many as the bound", func(t *testing.T) {
		_, summary := RenderUnmanagedSchemaPassingCheck("", configs(maxUnmanagedConfigsListed))

		assert.Equal(t, maxUnmanagedConfigsListed, strings.Count(summary, "declares database"))
		assert.NotContains(t, summary, " more\n")
	})
}
