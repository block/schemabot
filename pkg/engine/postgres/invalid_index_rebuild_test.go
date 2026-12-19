package postgres

import (
	"strings"
	"testing"

	"github.com/block/pg-sprite/pkg/schemadiff"
	"github.com/stretchr/testify/assert"
)

// A create that rebuilds an index an unfinished concurrent build left invalid
// tells the reviewer it replaces that entry, naming the index in code as it
// would be pasted into SQL. A unique index also says the build fails while
// rows repeat its key, naming the key's columns when every element is a
// plain column.
func TestTableChangesNotesAnInvalidIndexRebuild(t *testing.T) {
	cases := []struct {
		name     string
		sql      string
		index    string
		advisory schemadiff.AdvisoryKind
		want     []string
	}{
		{
			name:     "unique index",
			sql:      "CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON public.events (org_id, name)",
			advisory: schemadiff.AdvisoryInvalidIndexRebuild,
			want: note(
				"Rebuilds invalid index `public.events_name_key`:",
				"Once no build is running on it, the apply drops the invalid copy and builds it again.",
				"The build fails while rows repeat its key (`org_id`, `name`).",
			),
		},
		{
			name:     "unique expression index",
			sql:      "CREATE UNIQUE INDEX CONCURRENTLY events_name_key ON public.events (lower(name))",
			advisory: schemadiff.AdvisoryInvalidIndexRebuild,
			want: note(
				"Rebuilds invalid index `public.events_name_key`:",
				"Once no build is running on it, the apply drops the invalid copy and builds it again.",
				"The build fails while rows repeat its key.",
			),
		},
		{
			name:     "plain index",
			sql:      "CREATE INDEX CONCURRENTLY events_name_key ON public.events (name)",
			advisory: schemadiff.AdvisoryInvalidIndexRebuild,
			want: note(
				"Rebuilds invalid index `public.events_name_key`:",
				"Once no build is running on it, the apply drops the invalid copy and builds it again.",
			),
		},
		{
			name:     "names PostgreSQL quotes",
			sql:      `CREATE UNIQUE INDEX CONCURRENTLY "Events_Key" ON public.events ("Name", "select")`,
			index:    "Events_Key",
			advisory: schemadiff.AdvisoryInvalidIndexRebuild,
			want: note(
				"Rebuilds invalid index `public.\"Events_Key\"`:",
				"Once no build is running on it, the apply drops the invalid copy and builds it again.",
				"The build fails while rows repeat its key (`\"Name\"`, `\"select\"`).",
			),
		},
		{
			name:     "name with a character that does not print",
			sql:      "CREATE INDEX CONCURRENTLY \"events\nkey\" ON public.events (name)",
			index:    "events\nkey",
			advisory: schemadiff.AdvisoryInvalidIndexRebuild,
			want: note(
				"Rebuilds invalid index `public.U&\"events\\000akey\"`:",
				"Once no build is running on it, the apply drops the invalid copy and builds it again.",
			),
		},
		{
			name:     "name with a run of spaces",
			sql:      `CREATE UNIQUE INDEX CONCURRENTLY "events  key" ON public.events ("first  name")`,
			index:    "events  key",
			advisory: schemadiff.AdvisoryInvalidIndexRebuild,
			want: note(
				"Rebuilds invalid index `public.U&\"events\\0020\\0020key\"`:",
				"Once no build is running on it, the apply drops the invalid copy and builds it again.",
				"The build fails while rows repeat its key (`U&\"first\\0020\\0020name\"`).",
			),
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
			index := tc.index
			if index == "" {
				index = "events_name_key"
			}
			report.Advisories = []schemadiff.Advisory{{Kind: tc.advisory, Index: index}}

			assert.Equal(t, append([]string{concurrentIndexNote}, tc.want...), planOrders(t, report).Notes,
				"the build's note leads, then any rebuild note")
		})
	}
}

// note is the one note a rebuild carries: its heading, then each detail on a
// line of its own.
func note(lines ...string) []string {
	return []string{strings.Join(lines, "\n")}
}

// A create of an index other than the invalid one carries no rebuild note,
// only the note every concurrent build carries.
func TestTableChangesNotesOnlyTheRebuiltIndex(t *testing.T) {
	report := existingTableReport("CREATE INDEX CONCURRENTLY events_org_idx ON public.events (org_id)")
	report.Schema = "public"
	report.Table = "events"
	report.Advisories = []schemadiff.Advisory{{Kind: schemadiff.AdvisoryInvalidIndexRebuild, Index: "events_name_key"}}

	assert.Equal(t, []string{concurrentIndexNote}, planOrders(t, report).Notes)
}
