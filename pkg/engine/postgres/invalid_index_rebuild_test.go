package postgres

import (
	"testing"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/stretchr/testify/assert"
)

// A create that rebuilds an index an unfinished concurrent build left invalid
// tells the reviewer it replaces that entry. A unique index also says the
// build fails while rows repeat its key, naming the key's columns when every
// element is a plain column.
func TestTableChangesNotesAnInvalidIndexRebuild(t *testing.T) {
	cases := []struct {
		name     string
		sql      string
		advisory schemadiff.AdvisoryKind
		want     []string
	}{
		{
			name:     "unique index",
			sql:      "CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON public.events (org_id, name)",
			advisory: schemadiff.AdvisoryInvalidIndexRebuild,
			want: []string{
				`Rebuilds invalid index "public"."events_name_key": once no build is running on it, the apply drops the invalid copy and builds it again.`,
				`The build fails while rows repeat its key ("org_id", "name").`,
			},
		},
		{
			name:     "unique expression index",
			sql:      "CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON public.events (lower(name))",
			advisory: schemadiff.AdvisoryInvalidIndexRebuild,
			want: []string{
				`Rebuilds invalid index "public"."events_name_key": once no build is running on it, the apply drops the invalid copy and builds it again.`,
				`The build fails while rows repeat its key.`,
			},
		},
		{
			name:     "plain index",
			sql:      "CREATE INDEX CONCURRENTLY events_name_key ON public.events (name)",
			advisory: schemadiff.AdvisoryInvalidIndexRebuild,
			want:     []string{`Rebuilds invalid index "public"."events_name_key": once no build is running on it, the apply drops the invalid copy and builds it again.`},
		},
		{
			name:     "invalid index the desired schema does not declare",
			sql:      "CREATE INDEX CONCURRENTLY events_name_key ON public.events (name)",
			advisory: schemadiff.AdvisoryInvalidIndexUndeclared,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			report := existingTableReport(tc.sql)
			report.Schema = "public"
			report.Table = "events"
			report.Advisories = []schemadiff.Advisory{{Kind: tc.advisory, Index: "events_name_key"}}

			assert.Equal(t, tc.want, planOrders(t, report).Notes)
		})
	}
}

// A create of an index other than the invalid one carries no note.
func TestTableChangesNotesOnlyTheRebuiltIndex(t *testing.T) {
	report := existingTableReport("CREATE INDEX CONCURRENTLY events_org_idx ON public.events (org_id)")
	report.Schema = "public"
	report.Table = "events"
	report.Advisories = []schemadiff.Advisory{{Kind: schemadiff.AdvisoryInvalidIndexRebuild, Index: "events_name_key"}}

	assert.Empty(t, planOrders(t, report).Notes)
}
