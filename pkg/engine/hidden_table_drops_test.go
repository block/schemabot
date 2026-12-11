package engine

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNormalizeHiddenTableDropsAcceptsExactNames(t *testing.T) {
	maxLengthName := "_" + strings.Repeat("é", 63)
	names := []string{"_foo_old", "_FOO_NEW", "_foo_new", "_foo_chkpnt", maxLengthName, "_foo_old"}

	normalized, err := NormalizeHiddenTableDrops(names)

	require.NoError(t, err)
	require.Equal(t, []string{"_FOO_NEW", "_foo_chkpnt", "_foo_new", "_foo_old", maxLengthName}, normalized)
}

func TestNormalizeHiddenTableDropsRejectsMalformedNames(t *testing.T) {
	for _, tt := range []struct {
		scenario string
		name     string
	}{
		{"missing hidden prefix", "foo"},
		{"empty", ""},
		{"leading space", " _foo"},
		{"trailing space", "_foo "},
		{"comma", "_foo,bar"},
		{"dot", "_foo.bar"},
		{"slash", "_foo/bar"},
		{"backslash", `_foo\bar`},
		{"star", "_foo*"},
		{"percent", "_foo%"},
		{"question mark", "_foo?"},
		{"brackets", "_foo[ab]"},
		{"newline", "_foo\nbar"},
		{"NUL", "_foo\x00bar"},
		{"invalid UTF-8", "_foo\xff"},
		{"65 runes", "_" + strings.Repeat("é", 64)},
	} {
		t.Run(tt.scenario, func(t *testing.T) {
			_, err := NormalizeHiddenTableDrops([]string{tt.name})
			require.ErrorContains(t, err, "--drop-hidden-tables requires exact table names")
		})
	}
}

func TestNormalizeHiddenTableDropsRejectsCutoverSentinel(t *testing.T) {
	for _, name := range []string{"_spirit_sentinel", "_SPIRIT_SENTINEL"} {
		t.Run(name, func(t *testing.T) {
			_, err := NormalizeHiddenTableDrops([]string{name})
			require.ErrorContains(t, err, "holds a deferred cutover")
		})
	}
}
