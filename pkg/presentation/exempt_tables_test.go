package presentation

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/block/schemabot/pkg/engine"
)

// Each exemption reason an engine reports is stated once, in its own words,
// so a disclosure never repeats the reason it already gave. A reason that
// names a setting leaves the setting for the surface to format as code.
func TestExemptTablesCause(t *testing.T) {
	assert.Equal(t, ExemptCause{Text: "excluded by", Setting: "ignore_tables"},
		ExemptTablesCause(engine.ExemptReasonIgnoreTables))
	assert.Equal(t, ExemptCause{Text: "skipped for their leading underscore"},
		ExemptTablesCause(engine.ExemptReasonLeadingUnderscore))
	assert.Equal(t, ExemptCause{Text: "kept because their names mark them as archives"},
		ExemptTablesCause(engine.ExemptReasonArchiveNaming))
	assert.Equal(t, ExemptCause{Text: "left in place", Unrecognized: "retention policy"},
		ExemptTablesCause("retention policy"),
		"a reason SchemaBot has no wording for is still shown, after a statement that stays true")
}

// The way forward names the directory the reader can restore. A namespace whose
// name carries the plan's environment came from a templated directory, so the
// sentence names the namespace instead of a directory nothing was called.
func TestUnmanagedNamespaceActionNamesTheDirectoryOrTheTemplate(t *testing.T) {
	plain := func(name string) string { return name }
	const rest = " to keep managing them, or keep it with only a schema.sql holding -- This namespace is empty. Add CREATE TABLE declarations here. to plan their drop."

	assert.Equal(t, "Restore ns85/"+rest, UnmanagedNamespaceAction("ns85", "development", plain))
	assert.Equal(t, "Restore ns85/"+rest, UnmanagedNamespaceAction("ns85", "", plain), "no known environment keeps the directory wording")
	assert.Equal(t, "Restore the schema directory that declared nsx_development"+rest, UnmanagedNamespaceAction("nsx_development", "development", plain))
	assert.Equal(t, "Restore nsx_development/"+rest, UnmanagedNamespaceAction("nsx_development", "staging", plain),
		"a name that does not carry this plan's environment is a plain directory")
}

// exemption is one namespace's exempt tables, as a plan reports them.
type exemption struct {
	namespace, reason string
	tables            []string
}

// groupedNamespaces runs GroupExemptNamespaces and returns each run's
// namespaces, so a case reads as the lines a disclosure would show.
func groupedNamespaces(groups []exemption) [][]string {
	var out [][]string
	for _, run := range GroupExemptNamespaces(groups, func(e exemption) (string, []string) { return e.reason, e.tables }) {
		var names []string
		for _, e := range run {
			names = append(names, e.namespace)
		}
		out = append(out, names)
	}
	return out
}

// Only namespaces that exempt exactly the same tables, in the same order, for
// the same reason share a line. Any other difference keeps a line of its own,
// a namespace SchemaBot no longer manages never shares one, and lines come
// out in the order the plan first reported each exemption.
func TestGroupExemptNamespacesMergesOnlyIdenticalExemptions(t *testing.T) {
	const ignore = engine.ExemptReasonIgnoreTables
	cases := []struct {
		name   string
		groups []exemption
		want   [][]string
	}{
		{"identical tables share a line",
			[]exemption{{"a", ignore, []string{"x", "y"}}, {"b", ignore, []string{"x", "y"}}},
			[][]string{{"a", "b"}}},
		{"a different reason keeps its own line",
			[]exemption{{"a", ignore, []string{"x"}}, {"b", engine.ExemptReasonArchiveNaming, []string{"x"}}},
			[][]string{{"a"}, {"b"}}},
		{"the same tables in another order keep their own line",
			[]exemption{{"a", ignore, []string{"x", "y"}}, {"b", ignore, []string{"y", "x"}}},
			[][]string{{"a"}, {"b"}}},
		{"tables that differ only in case keep their own line",
			[]exemption{{"a", ignore, []string{"X"}}, {"b", ignore, []string{"x"}}},
			[][]string{{"a"}, {"b"}}},
		{"a duplicated table keeps its own line",
			[]exemption{{"a", ignore, []string{"x", "x"}}, {"b", ignore, []string{"x"}}},
			[][]string{{"a"}, {"b"}}},
		{"a table name holding the old separator cannot pose as two tables",
			[]exemption{{"a", ignore, []string{"p\x00q"}}, {"b", ignore, []string{"p", "q"}}},
			[][]string{{"a"}, {"b"}}},
		{"an empty table name is not the same as no tables",
			[]exemption{{"a", ignore, nil}, {"b", ignore, []string{""}}},
			[][]string{{"a"}, {"b"}}},
		{"unmanaged namespaces never share a line",
			[]exemption{{"a", engine.ExemptReasonUnmanagedNamespace, []string{"x"}}, {"b", engine.ExemptReasonUnmanagedNamespace, []string{"x"}}},
			[][]string{{"a"}, {"b"}}},
		{"lines keep the order each exemption was first reported in",
			[]exemption{{"a", ignore, []string{"x"}}, {"b", ignore, []string{"y"}}, {"c", ignore, []string{"x"}}},
			[][]string{{"a", "c"}, {"b"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, groupedNamespaces(tc.groups))
		})
	}
}

// The label names one namespace outright, names up to three of several, and
// past three counts the rest and reports that the surface must list them all.
func TestExemptNamespacesLabelNamesThreeAndCountsTheRest(t *testing.T) {
	code := func(name string) string { return "[" + name + "]" }
	assert.Equal(t, "[a]", ExemptNamespacesLabel([]string{"a"}, code))
	assert.Equal(t, "3 namespaces ([a], [b], [c])", ExemptNamespacesLabel([]string{"a", "b", "c"}, code))
	assert.False(t, ExemptNamespacesUnnamed([]string{"a", "b", "c"}))
	assert.Equal(t, "5 namespaces ([a], [b], [c], and 2 more)", ExemptNamespacesLabel([]string{"a", "b", "c", "d", "e"}, code))
	assert.True(t, ExemptNamespacesUnnamed([]string{"a", "b", "c", "d"}))
}
