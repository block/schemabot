package templates

import (
	"fmt"
	"strings"
	"testing"
	"unicode"

	"github.com/block/schemabot/pkg/presentation"
	"github.com/stretchr/testify/require"
)

// sanitizerSeeds are shared starting points for both sanitizer fuzz targets:
// representative connection errors, markup-hostile text, and control
// characters positioned where stripping them could join surrounding text.
var sanitizerSeeds = []string{
	"failed to connect to user=app_writer database=orders host=db.internal: password authentication failed",
	"connect postgres://app:hunter2@db.internal/orders failed",
	"dial tcp: lookup db.internal on 10.0.0.2:53: no such host",
	"Error 1045 (28000): Access denied for user 'app_writer'@'10.20.30.40' (using password: YES)",
	"password=p@ss:word host=db.internal:5432",
	"cannot read `/etc/schemabot/ca/bundle.pem`",
	"fence breakout ```\n# not a heading",
	"``\x01`",
	"red\x1b[31malert re\u202enamed.txt\u202c",
	"recopy chunk `account_token` >= \"tok_a3rb\" AND `account_token` < \"tok_a4bj\": context deadline exceeded",
	"Duplicate entry 'ada@example.com' for key 'users.email'",
	strings.Repeat("x", maxCommentErrorLen-20) + " `id` = \"secret-value\"",
	strings.Repeat("é", maxCommentErrorLen+100),
	strings.Repeat("x", maxCommentErrorLen-10) + " /etc/schemabot/ca/bundle.pem",
}

// requireNoPartialMarker fails when the text contains a redaction marker
// prefix that is not part of a complete marker — a partial marker means a
// redaction was cut apart and could read as a leaked value.
func requireNoPartialMarker(t *testing.T, got string) {
	t.Helper()
	require.Equal(t, strings.Count(got, presentation.RedactionMarker), strings.Count(got, "[endpoint"),
		"partial redaction marker in %q", got)
	require.Equal(t, strings.Count(got, presentation.RowValueMarker), strings.Count(got, "[value"),
		"partial row value marker in %q", got)
}

// FuzzSanitizeCommentError checks the structural guarantees the comment
// error sanitizer must hold for arbitrary engine error text rendered in a
// public PR comment: bounded rune length, no control or format characters
// beyond newline and tab, and never a partially emitted redaction marker.
func FuzzSanitizeCommentError(f *testing.F) {
	for _, seed := range sanitizerSeeds {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in string) {
		if strings.Contains(in, "[endpoint") || strings.Contains(in, "[value") {
			return // marker integrity is only guaranteed when the input carries no marker fragments of its own
		}
		got := sanitizeCommentError(in)
		require.LessOrEqual(t, len([]rune(got)), maxCommentErrorLen, "output length in runes")
		for _, r := range got {
			if r == '\n' || r == '\t' {
				continue
			}
			if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
				require.FailNow(t, fmt.Sprintf("control or format character %q in %q", r, got))
			}
		}
		requireNoPartialMarker(t, got)
	})
}

// FuzzSanitizeLogText checks the structural guarantees the log line
// sanitizer must hold for arbitrary engine log text inside the section's
// fenced code block: no fence marker that would close the block, one line
// only, no control or format characters beyond tab, and never a partially
// emitted redaction marker.
func FuzzSanitizeLogText(f *testing.F) {
	for _, seed := range sanitizerSeeds {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in string) {
		if strings.Contains(in, "[endpoint") || strings.Contains(in, "[value") {
			return // marker integrity is only guaranteed when the input carries no marker fragments of its own
		}
		got := sanitizeLogText(in)
		require.NotContains(t, got, "```", "fence marker")
		require.False(t, strings.ContainsAny(got, "\n\r"), "line break in %q", got)
		for _, r := range got {
			if r == '\t' {
				continue
			}
			if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
				require.FailNow(t, fmt.Sprintf("control or format character %q in %q", r, got))
			}
		}
		requireNoPartialMarker(t, got)
	})
}
