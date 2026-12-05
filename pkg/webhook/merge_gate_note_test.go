package webhook

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/block/schemabot/pkg/storage"
	"github.com/block/schemabot/pkg/webhook/templates"
)

// The note lands in the aggregate check's Change column, which any reader of
// the PR sees, so it names the person who drove the apply and never the
// machine the CLI ran on.
func TestMergeGateNoteNamesThePersonNotTheMachine(t *testing.T) {
	req := func(requestedBy string) *storage.MergeGateRequest {
		return &storage.MergeGateRequest{
			DatabaseName:    "testapp",
			Environment:     "staging",
			ApplyIdentifier: "apply-a1b2c3d4",
			RequestedBy:     requestedBy,
		}
	}

	t.Run("CLI caller", func(t *testing.T) {
		assert.Equal(t,
			"re-planned: schema for testapp in staging changed (apply apply-a1b2c3d4 by `armand` from the CLI)",
			mergeGateNote(req("cli:armand@workstation-7.example.local")))
	})

	t.Run("PR command caller", func(t *testing.T) {
		assert.Equal(t,
			"re-planned: schema for testapp in staging changed (apply apply-a1b2c3d4 by `octocat`)",
			mergeGateNote(req("github:octocat@acme/shop#42")))
	})

	t.Run("no recorded caller", func(t *testing.T) {
		assert.Equal(t,
			"re-planned: schema for testapp in staging changed (apply apply-a1b2c3d4)",
			mergeGateNote(req("")))
	})
}

// The stored change summary is cut to the column width. A requester's name is
// caller-supplied text that renders as a code span, and a cut through the span
// would leave its text outside it, where a link in the name becomes active in
// the aggregate check. The requester therefore appears whole or not at all, and
// no span is ever left open, whatever the lengths of the plan's own summary and
// of the names around the requester.
func TestMergeGateRefreshNoteNeverCutsTheRequesterSpan(t *testing.T) {
	for _, requestedBy := range []string{
		"cli:[click](https://example.org)@host",
		"cli:[click](https://example.org)" + strings.Repeat("x", 100) + "@host",
	} {
		for _, dbNameLen := range []int{8, 120, 200, 230} {
			for summaryLen := 0; summaryLen <= 300; summaryLen += 7 {
				req := &storage.MergeGateRequest{
					DatabaseName:    strings.Repeat("d", dbNameLen),
					Environment:     "staging",
					ApplyIdentifier: "apply-a1b2c3d4",
					RequestedBy:     requestedBy,
				}
				summary := strings.Repeat("s", summaryLen)

				got := appendRefreshNote(summary, mergeGateNote(req))

				require.LessOrEqual(t, utf8.RuneCountInString(got), maxDriftSummaryLen)
				require.Equal(t, -1, openCodeSpanStart([]rune(got)), "no code span is left open: %q", got)
				require.Zero(t, strings.Count(got, "`")%2, "backticks are balanced: %q", got)
				if strings.Contains(got, "click") {
					require.Contains(t, got, templates.CallerMarkdown(requestedBy), "the requester is whole inside its span: %q", got)
				}
			}
		}
	}

	t.Run("a requester that fits is kept and the plan summary gives way", func(t *testing.T) {
		req := &storage.MergeGateRequest{DatabaseName: "testapp", Environment: "staging", ApplyIdentifier: "apply-a1b2c3d4", RequestedBy: "cli:armand@host"}
		got := appendRefreshNote(strings.Repeat("s", 400), mergeGateNote(req))

		assert.Contains(t, got, "by `armand` from the CLI)")
		assert.Contains(t, got, "…"+refreshNoteSeparator+"re-planned: schema for testapp")
	})
}

func TestClampSummaryCell(t *testing.T) {
	t.Run("short text is unchanged", func(t *testing.T) {
		assert.Equal(t, "a `b` c", clampSummaryCell("a `b` c", 20))
	})

	t.Run("a cut outside any span keeps the text", func(t *testing.T) {
		assert.Equal(t, "abcd…", clampSummaryCell("abcdefghij", 5))
	})

	t.Run("a cut inside a span drops the whole span", func(t *testing.T) {
		assert.Equal(t, "see…", clampSummaryCell("see `[x](https://example.org)` end", 15))
	})

	t.Run("a cut inside a delimiter run drops the span", func(t *testing.T) {
		assert.Equal(t, "see…", clampSummaryCell("see ``a`b`` end", 6))
	})

	t.Run("a closed span before the cut is kept", func(t *testing.T) {
		assert.Equal(t, "`a` bc…", clampSummaryCell("`a` bcdefgh", 7))
	})

	t.Run("an escaped backtick opens no span", func(t *testing.T) {
		assert.Equal(t, "a \\`b c…", clampSummaryCell("a \\`b cdefgh", 8))
	})
}
